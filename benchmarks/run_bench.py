import argparse
import base64
import concurrent.futures
import http.client
import json
import os
import platform
import shutil
import signal
import statistics
import subprocess
import tarfile
import tempfile
import time
import urllib.request


ETCD_VERSION = "v3.5.21"
ETCD_URL = (
    f"https://github.com/etcd-io/etcd/releases/download/{ETCD_VERSION}/"
    f"etcd-{ETCD_VERSION}-linux-amd64.tar.gz"
)


def ensure_etcd(etcd_dir):
    etcd_bin = os.path.join(etcd_dir, "etcd")
    if os.path.isfile(etcd_bin) and os.access(etcd_bin, os.X_OK):
        return etcd_bin
    os.makedirs(etcd_dir, exist_ok=True)
    tgz_path = os.path.join(etcd_dir, f"etcd-{ETCD_VERSION}.tar.gz")
    if not os.path.isfile(tgz_path):
        urllib.request.urlretrieve(ETCD_URL, tgz_path)
    with tarfile.open(tgz_path, "r:gz") as tf:
        for member in tf.getmembers():
            base = os.path.basename(member.name)
            if base in ("etcd", "etcdctl"):
                src = tf.extractfile(member)
                dst = os.path.join(etcd_dir, base)
                with open(dst, "wb") as out:
                    shutil.copyfileobj(src, out)
                os.chmod(dst, 0o755)
    return etcd_bin


def read_rss_kb(pid):
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except Exception:
        return 0
    return 0


def cluster_rss_mb(procs):
    vals = [read_rss_kb(p.pid) for p in procs if p.poll() is None]
    if not vals:
        return 0.0, 0.0
    tot = sum(vals) / 1024.0
    return round(tot / len(vals), 2), round(tot, 2)


def percentile(svals, pct):
    if not svals:
        return 0.0
    idx = int((pct / 100.0) * (len(svals) - 1))
    return svals[max(0, min(idx, len(svals) - 1))]


def summarize(lats, elapsed):
    s = sorted(lats)
    ops = len(s)
    return {
        "ops": ops,
        "elapsed_s": round(elapsed, 3),
        "ops_per_sec": round(ops / elapsed, 1) if elapsed > 0 else 0.0,
        "p50_ms": round(percentile(s, 50), 3),
        "p95_ms": round(percentile(s, 95), 3),
        "p99_ms": round(percentile(s, 99), 3),
        "avg_ms": round(statistics.mean(s), 3) if s else 0.0,
    }


def b64(s):
    return base64.b64encode(s.encode("utf-8")).decode("ascii")


def worker_rainkv(host, port, mode, wid, count):
    conn = http.client.HTTPConnection(host, port, timeout=15.0)
    hdrs = {"Content-Type": "application/json", "Connection": "keep-alive"}
    lats = []
    try:
        for j in range(count):
            idx = wid * 100000 + j
            t0 = time.perf_counter()
            if mode == "put":
                body = json.dumps({"value": f"v_{idx:08d}"})
                conn.request("PUT", f"/v1/kv/bk_{idx % 128}", body=body, headers=hdrs)
            elif mode == "get":
                conn.request("GET", f"/v1/kv/bk_{idx % 128}", headers={"Connection": "keep-alive"})
            elif mode == "cas":
                prev_v = "init" if j == 0 else f"c_{j - 1}"
                next_v = f"c_{j}"
                body = json.dumps({"key": f"ck_{wid}", "expected_value": prev_v, "value": next_v})
                conn.request("POST", "/v1/cas", body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            t1 = time.perf_counter()
            if resp.status != 200:
                raise RuntimeError(f"rainkv {mode} st={resp.status} raw={raw!r}")
            if mode == "cas":
                d = json.loads(raw)
                if not d.get("swapped"):
                    raise RuntimeError(f"rainkv cas mismatch: {d}")
            lats.append((t1 - t0) * 1000.0)
    finally:
        conn.close()
    return lats


def worker_etcd(host, port, mode, wid, count):
    conn = http.client.HTTPConnection(host, port, timeout=15.0)
    hdrs = {"Content-Type": "application/json", "Connection": "keep-alive"}
    lats = []
    try:
        for j in range(count):
            idx = wid * 100000 + j
            t0 = time.perf_counter()
            if mode == "put":
                body = json.dumps({"key": b64(f"bk_{idx % 128}"), "value": b64(f"v_{idx:08d}")})
                conn.request("POST", "/v3/kv/put", body=body, headers=hdrs)
            elif mode == "get":
                body = json.dumps({"key": b64(f"bk_{idx % 128}")})
                conn.request("POST", "/v3/kv/range", body=body, headers=hdrs)
            elif mode == "cas":
                prev_v = "init" if j == 0 else f"c_{j - 1}"
                next_v = f"c_{j}"
                kb = b64(f"ck_{wid}")
                body = json.dumps({
                    "compare": [{"target": "VALUE", "key": kb, "value": b64(prev_v)}],
                    "success": [{"requestPut": {"key": kb, "value": b64(next_v)}}],
                })
                conn.request("POST", "/v3/kv/txn", body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            t1 = time.perf_counter()
            if resp.status != 200:
                raise RuntimeError(f"etcd {mode} st={resp.status} raw={raw!r}")
            if mode == "cas":
                d = json.loads(raw)
                if not d.get("succeeded"):
                    raise RuntimeError(f"etcd cas mismatch: {d}")
            lats.append((t1 - t0) * 1000.0)
    finally:
        conn.close()
    return lats


def run_par(fn, host, port, mode, workers, total_ops):
    per = max(1, total_ops // workers)
    t0 = time.perf_counter()
    lats = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(fn, host, port, mode, w, per) for w in range(workers)]
        for f in futs:
            lats.extend(f.result())
    return summarize(lats, time.perf_counter() - t0)


def bench_rainkv_cluster(bin_path, node_count, base_raft, base_http):
    workdir = tempfile.mkdtemp(prefix=f"bench_rk_{node_count}_")
    procs = []
    peer_args = []
    for i in range(node_count):
        peer_args.extend(["--peer", f"{i + 1}=127.0.0.1:{base_raft + i}=127.0.0.1:{base_http + i}"])
    try:
        t0 = time.perf_counter()
        for i in range(node_count):
            ddir = os.path.join(workdir, f"n{i + 1}")
            os.makedirs(ddir, exist_ok=True)
            cmd = [
                bin_path, "server",
                "--id", str(i + 1),
                "--data", ddir,
                "--http", f"127.0.0.1:{base_http + i}",
                "--tick-ms", "40",
                "--snap-threshold", "4096",
            ] + peer_args
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        leader_port = None
        deadline = time.time() + 15.0
        while time.time() < deadline and leader_port is None:
            for i in range(node_count):
                try:
                    c = http.client.HTTPConnection("127.0.0.1", base_http + i, timeout=0.5)
                    c.request("GET", "/v1/status")
                    r = c.getresponse()
                    d = json.loads(r.read())
                    c.close()
                    if d.get("role") == "leader" and d.get("commit_index", 0) >= 1:
                        leader_port = base_http + i
                        break
                except Exception:
                    pass
            if leader_port is None:
                time.sleep(0.01)
        if leader_port is None:
            raise RuntimeError("rainkv failed to elect leader")
        cold_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        time.sleep(0.25)
        idle_avg, idle_tot = cluster_rss_mb(procs)

        worker_rainkv("127.0.0.1", leader_port, "put", 0, 128)
        for w in range(8):
            c = http.client.HTTPConnection("127.0.0.1", leader_port, timeout=5.0)
            c.request("PUT", f"/v1/kv/ck_{w}", body=json.dumps({"value": "init"}), headers={"Content-Type": "application/json"})
            c.getresponse().read()
            c.close()

        get_sweep = {}
        for c_n, n_ops in [(1, 800), (4, 1600), (8, 2400), (16, 3200), (32, 3200)]:
            get_sweep[str(c_n)] = run_par(worker_rainkv, "127.0.0.1", leader_port, "get", c_n, n_ops)

        put_sweep = {}
        for c_n, n_ops in [(1, 400), (4, 800), (8, 1200), (16, 1600), (32, 1600)]:
            put_sweep[str(c_n)] = run_par(worker_rainkv, "127.0.0.1", leader_port, "put", c_n, n_ops)

        cas_c1 = run_par(worker_rainkv, "127.0.0.1", leader_port, "cas", 1, 400)
        for w in range(8):
            c = http.client.HTTPConnection("127.0.0.1", leader_port, timeout=5.0)
            c.request("PUT", f"/v1/kv/ck_{w}", body=json.dumps({"value": "init"}), headers={"Content-Type": "application/json"})
            c.getresponse().read()
            c.close()
        cas_c8 = run_par(worker_rainkv, "127.0.0.1", leader_port, "cas", 8, 800)

        load_avg, load_tot = cluster_rss_mb(procs)
        return {
            "nodes": node_count,
            "binary_bytes": os.path.getsize(bin_path),
            "cold_start_ms": cold_ms,
            "idle_rss_avg_mb": idle_avg,
            "idle_rss_total_mb": idle_tot,
            "load_rss_avg_mb": load_avg,
            "load_rss_total_mb": load_tot,
            "get": get_sweep,
            "put": put_sweep,
            "cas": {"1": cas_c1, "8": cas_c8},
        }
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=5.0)
            except Exception:
                p.kill()
        shutil.rmtree(workdir, ignore_errors=True)


def bench_etcd_cluster(etcd_bin, node_count=3, base_peer=29001, base_client=29101):
    workdir = tempfile.mkdtemp(prefix=f"bench_et_{node_count}_")
    procs = []
    init_cluster = ",".join(f"e{i + 1}=http://127.0.0.1:{base_peer + i}" for i in range(node_count))
    try:
        t0 = time.perf_counter()
        for i in range(node_count):
            ddir = os.path.join(workdir, f"e{i + 1}")
            cmd = [
                etcd_bin,
                "--name", f"e{i + 1}",
                "--data-dir", ddir,
                "--listen-peer-urls", f"http://127.0.0.1:{base_peer + i}",
                "--initial-advertise-peer-urls", f"http://127.0.0.1:{base_peer + i}",
                "--listen-client-urls", f"http://127.0.0.1:{base_client + i}",
                "--advertise-client-urls", f"http://127.0.0.1:{base_client + i}",
                "--initial-cluster", init_cluster,
                "--initial-cluster-state", "new",
                "--initial-cluster-token", f"bench-et-{node_count}",
                "--log-level", "error",
            ]
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        leader_port = None
        deadline = time.time() + 20.0
        while time.time() < deadline and leader_port is None:
            for i in range(node_count):
                try:
                    c = http.client.HTTPConnection("127.0.0.1", base_client + i, timeout=0.5)
                    c.request("POST", "/v3/maintenance/status", body="{}", headers={"Content-Type": "application/json"})
                    r = c.getresponse()
                    raw = r.read()
                    c.close()
                    if r.status == 200:
                        d = json.loads(raw)
                        if d.get("leader") and d.get("leader") == d.get("header", {}).get("member_id"):
                            leader_port = base_client + i
                            break
                except Exception:
                    pass
            if leader_port is None:
                time.sleep(0.02)
        if leader_port is None:
            raise RuntimeError("etcd failed to elect leader")
        cold_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        time.sleep(0.25)
        idle_avg, idle_tot = cluster_rss_mb(procs)

        worker_etcd("127.0.0.1", leader_port, "put", 0, 128)
        for w in range(8):
            c = http.client.HTTPConnection("127.0.0.1", leader_port, timeout=5.0)
            c.request("POST", "/v3/kv/put", body=json.dumps({"key": b64(f"ck_{w}"), "value": b64("init")}), headers={"Content-Type": "application/json"})
            c.getresponse().read()
            c.close()

        get_sweep = {}
        for c_n, n_ops in [(1, 800), (4, 1600), (8, 2400), (16, 3200), (32, 3200)]:
            get_sweep[str(c_n)] = run_par(worker_etcd, "127.0.0.1", leader_port, "get", c_n, n_ops)

        put_sweep = {}
        for c_n, n_ops in [(1, 400), (4, 800), (8, 1200), (16, 1600), (32, 1600)]:
            put_sweep[str(c_n)] = run_par(worker_etcd, "127.0.0.1", leader_port, "put", c_n, n_ops)

        cas_c1 = run_par(worker_etcd, "127.0.0.1", leader_port, "cas", 1, 400)
        for w in range(8):
            c = http.client.HTTPConnection("127.0.0.1", leader_port, timeout=5.0)
            c.request("POST", "/v3/kv/put", body=json.dumps({"key": b64(f"ck_{w}"), "value": b64("init")}), headers={"Content-Type": "application/json"})
            c.getresponse().read()
            c.close()
        cas_c8 = run_par(worker_etcd, "127.0.0.1", leader_port, "cas", 8, 800)

        load_avg, load_tot = cluster_rss_mb(procs)
        return {
            "nodes": node_count,
            "binary_bytes": os.path.getsize(etcd_bin),
            "cold_start_ms": cold_ms,
            "idle_rss_avg_mb": idle_avg,
            "idle_rss_total_mb": idle_tot,
            "load_rss_avg_mb": load_avg,
            "load_rss_total_mb": load_tot,
            "get": get_sweep,
            "put": put_sweep,
            "cas": {"1": cas_c1, "8": cas_c8},
        }
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=5.0)
            except Exception:
                p.kill()
        shutil.rmtree(workdir, ignore_errors=True)


def fmt_sz(b):
    if b >= 1024 * 1024:
        return f"{b / (1024 * 1024):.2f} MB"
    return f"{b / 1024:.0f} KB"


def fmt_op(d):
    return f"{d['ops_per_sec']} ops/s (p50 {d['p50_ms']} ms, p99 {d['p99_ms']} ms)"


def print_table(rk3, et3, rk5):
    rows = [
        ("Binary size", fmt_sz(rk3["binary_bytes"]), fmt_sz(et3["binary_bytes"]), fmt_sz(rk5["binary_bytes"])),
        ("Cold start -> leader", f"{rk3['cold_start_ms']} ms", f"{et3['cold_start_ms']} ms", f"{rk5['cold_start_ms']} ms"),
        ("Idle RSS (avg / total)", f"{rk3['idle_rss_avg_mb']} / {rk3['idle_rss_total_mb']} MB", f"{et3['idle_rss_avg_mb']} / {et3['idle_rss_total_mb']} MB", f"{rk5['idle_rss_avg_mb']} / {rk5['idle_rss_total_mb']} MB"),
        ("Post-load RSS (avg / total)", f"{rk3['load_rss_avg_mb']} / {rk3['load_rss_total_mb']} MB", f"{et3['load_rss_avg_mb']} / {et3['load_rss_total_mb']} MB", f"{rk5['load_rss_avg_mb']} / {rk5['load_rss_total_mb']} MB"),
    ]
    for c in ["1", "4", "8", "16", "32"]:
        rows.append((f"Linearizable GET (c={c})", fmt_op(rk3["get"][c]), fmt_op(et3["get"][c]), fmt_op(rk5["get"][c])))
    for c in ["1", "4", "8", "16", "32"]:
        rows.append((f"Linearizable PUT (c={c})", fmt_op(rk3["put"][c]), fmt_op(et3["put"][c]), fmt_op(rk5["put"][c])))
    for c in ["1", "8"]:
        rows.append((f"Atomic CAS (c={c})", fmt_op(rk3["cas"][c]), fmt_op(et3["cas"][c]), fmt_op(rk5["cas"][c])))
    print("| Metric | `rainkv` (3-node) | `etcd` " + ETCD_VERSION + " (3-node) | `rainkv` (5-node) |")
    print("| --- | --- | --- | --- |")
    for m, a, b, c in rows:
        print(f"| {m} | {a} | {b} | {c} |")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rainkv-bin", required=True)
    ap.add_argument("--etcd-dir", default="/tmp/rainkv_bench_etcd")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    etcd_bin = ensure_etcd(args.etcd_dir)
    rk3 = bench_rainkv_cluster(args.rainkv_bin, 3, 27001, 28001)
    et3 = bench_etcd_cluster(etcd_bin, 3, 29001, 29101)
    rk5 = bench_rainkv_cluster(args.rainkv_bin, 5, 27101, 28101)
    if args.json:
        print(json.dumps({"rainkv_3node": rk3, "etcd_3node": et3, "rainkv_5node": rk5, "etcd_version": ETCD_VERSION, "kernel": platform.release()}, indent=2))
    else:
        print_table(rk3, et3, rk5)


if __name__ == "__main__":
    main()
