import argparse
import base64
import concurrent.futures
import http.client
import json
import os
import shutil
import signal
import statistics
import subprocess
import sys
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
                    parts = line.split()
                    return int(parts[1])
    except Exception:
        return 0
    return 0


def cluster_rss_mb(procs):
    vals = [read_rss_kb(p.pid) for p in procs if p.poll() is None]
    if not vals:
        return 0.0, 0.0
    total_mb = sum(vals) / 1024.0
    avg_mb = total_mb / len(vals)
    return round(avg_mb, 2), round(total_mb, 2)


def percentile(sorted_vals, pct):
    if not sorted_vals:
        return 0.0
    idx = int((pct / 100.0) * (len(sorted_vals) - 1))
    return sorted_vals[max(0, min(idx, len(sorted_vals) - 1))]


def summarize_latencies(lat_ms, elapsed_s):
    s = sorted(lat_ms)
    ops = len(s)
    return {
        "ops": ops,
        "elapsed_s": round(elapsed_s, 3),
        "ops_per_sec": round(ops / elapsed_s, 1) if elapsed_s > 0 else 0.0,
        "p50_ms": round(percentile(s, 50), 3),
        "p99_ms": round(percentile(s, 99), 3),
        "avg_ms": round(statistics.mean(s), 3) if s else 0.0,
    }


def b64(s):
    return base64.b64encode(s.encode("utf-8")).decode("ascii")


def bench_worker_rainkv(host, port, mode, start_i, count):
    conn = http.client.HTTPConnection(host, port, timeout=10.0)
    hdrs = {"Content-Type": "application/json", "Connection": "keep-alive"}
    lats = []
    try:
        for j in range(count):
            idx = start_i + j
            t0 = time.perf_counter()
            if mode == "put":
                body = json.dumps({"value": f"v_{idx:08d}"})
                conn.request("PUT", f"/v1/kv/bench_k_{idx % 64}", body=body, headers=hdrs)
            elif mode == "get":
                conn.request("GET", f"/v1/kv/bench_k_{idx % 64}", headers={"Connection": "keep-alive"})
            elif mode == "cas":
                prev_v = "init" if j == 0 else f"c_{j - 1}"
                next_v = f"c_{j}"
                body = json.dumps(
                    {
                        "key": f"cas_k_{start_i}",
                        "expected_value": prev_v,
                        "value": next_v,
                    }
                )
                conn.request("POST", "/v1/cas", body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            t1 = time.perf_counter()
            if resp.status != 200:
                raise RuntimeError(f"rainkv {mode} status={resp.status} body={raw!r}")
            if mode == "cas":
                d = json.loads(raw)
                if not d.get("swapped"):
                    raise RuntimeError(f"rainkv cas not swapped: {d}")
            lats.append((t1 - t0) * 1000.0)
    finally:
        conn.close()
    return lats


def bench_worker_etcd(host, port, mode, start_i, count):
    conn = http.client.HTTPConnection(host, port, timeout=10.0)
    hdrs = {"Content-Type": "application/json", "Connection": "keep-alive"}
    lats = []
    try:
        for j in range(count):
            idx = start_i + j
            t0 = time.perf_counter()
            if mode == "put":
                body = json.dumps({"key": b64(f"bench_k_{idx % 64}"), "value": b64(f"v_{idx:08d}")})
                conn.request("POST", "/v3/kv/put", body=body, headers=hdrs)
            elif mode == "get":
                body = json.dumps({"key": b64(f"bench_k_{idx % 64}")})
                conn.request("POST", "/v3/kv/range", body=body, headers=hdrs)
            elif mode == "cas":
                prev_v = "init" if j == 0 else f"c_{j - 1}"
                next_v = f"c_{j}"
                kb = b64(f"cas_k_{start_i}")
                body = json.dumps(
                    {
                        "compare": [{"target": "VALUE", "key": kb, "value": b64(prev_v)}],
                        "success": [{"requestPut": {"key": kb, "value": b64(next_v)}}],
                    }
                )
                conn.request("POST", "/v3/kv/txn", body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            t1 = time.perf_counter()
            if resp.status != 200:
                raise RuntimeError(f"etcd {mode} status={resp.status} body={raw!r}")
            if mode == "cas":
                d = json.loads(raw)
                if not d.get("succeeded"):
                    raise RuntimeError(f"etcd cas failed: {d}")
            lats.append((t1 - t0) * 1000.0)
    finally:
        conn.close()
    return lats


def run_parallel(worker_fn, host, port, mode, workers, total_ops):
    per = max(1, total_ops // workers)
    t0 = time.perf_counter()
    all_lats = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [
            ex.submit(worker_fn, host, port, mode, w * per, per)
            for w in range(workers)
        ]
        for f in futs:
            all_lats.extend(f.result())
    elapsed = time.perf_counter() - t0
    return summarize_latencies(all_lats, elapsed)


def benchmark_rainkv(bin_path, ops_seq, ops_conc, workers):
    workdir = tempfile.mkdtemp(prefix="bench_rainkv_")
    procs = []
    base_raft = 27001
    base_http = 28001
    peer_args = []
    for i in range(3):
        peer_args.extend(
            ["--peer", f"{i + 1}=127.0.0.1:{base_raft + i}=127.0.0.1:{base_http + i}"]
        )
    try:
        t_boot = time.perf_counter()
        for i in range(3):
            ddir = os.path.join(workdir, f"n{i + 1}")
            os.makedirs(ddir, exist_ok=True)
            cmd = [
                bin_path,
                "server",
                "--id",
                str(i + 1),
                "--data",
                ddir,
                "--http",
                f"127.0.0.1:{base_http + i}",
                "--tick-ms",
                "40",
                "--snap-threshold",
                "2048",
            ] + peer_args
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        leader_port = None
        deadline = time.time() + 15.0
        while time.time() < deadline and leader_port is None:
            for i in range(3):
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
            raise RuntimeError("rainkv cluster failed to elect leader")
        cold_start_ms = round((time.perf_counter() - t_boot) * 1000.0, 1)
        time.sleep(0.2)
        idle_avg_mb, idle_tot_mb = cluster_rss_mb(procs)

        bench_worker_rainkv("127.0.0.1", leader_port, "put", 0, 64)
        c = http.client.HTTPConnection("127.0.0.1", leader_port, timeout=5.0)
        c.request(
            "PUT",
            "/v1/kv/cas_k_0",
            body=json.dumps({"value": "init"}),
            headers={"Content-Type": "application/json"},
        )
        r = c.getresponse()
        r.read()
        c.close()

        put_c1 = run_parallel(bench_worker_rainkv, "127.0.0.1", leader_port, "put", 1, ops_seq)
        put_c8 = run_parallel(bench_worker_rainkv, "127.0.0.1", leader_port, "put", workers, ops_conc)
        get_c1 = run_parallel(bench_worker_rainkv, "127.0.0.1", leader_port, "get", 1, ops_seq)
        get_c8 = run_parallel(bench_worker_rainkv, "127.0.0.1", leader_port, "get", workers, ops_conc)
        cas_c1 = run_parallel(bench_worker_rainkv, "127.0.0.1", leader_port, "cas", 1, ops_seq)
        load_avg_mb, load_tot_mb = cluster_rss_mb(procs)

        return {
            "binary_bytes": os.path.getsize(bin_path),
            "cold_start_ms": cold_start_ms,
            "idle_rss_avg_mb": idle_avg_mb,
            "idle_rss_total_mb": idle_tot_mb,
            "load_rss_avg_mb": load_avg_mb,
            "load_rss_total_mb": load_tot_mb,
            "put_c1": put_c1,
            "put_c8": put_c8,
            "get_c1": get_c1,
            "get_c8": get_c8,
            "cas_c1": cas_c1,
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


def benchmark_etcd(etcd_bin, ops_seq, ops_conc, workers):
    workdir = tempfile.mkdtemp(prefix="bench_etcd_")
    procs = []
    base_peer = 29001
    base_client = 29101
    init_cluster = ",".join(
        f"e{i + 1}=http://127.0.0.1:{base_peer + i}" for i in range(3)
    )
    try:
        t_boot = time.perf_counter()
        for i in range(3):
            ddir = os.path.join(workdir, f"e{i + 1}")
            cmd = [
                etcd_bin,
                "--name",
                f"e{i + 1}",
                "--data-dir",
                ddir,
                "--listen-peer-urls",
                f"http://127.0.0.1:{base_peer + i}",
                "--initial-advertise-peer-urls",
                f"http://127.0.0.1:{base_peer + i}",
                "--listen-client-urls",
                f"http://127.0.0.1:{base_client + i}",
                "--advertise-client-urls",
                f"http://127.0.0.1:{base_client + i}",
                "--initial-cluster",
                init_cluster,
                "--initial-cluster-state",
                "new",
                "--initial-cluster-token",
                "bench-etcd-cluster",
                "--log-level",
                "error",
            ]
            procs.append(subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        leader_port = None
        deadline = time.time() + 20.0
        while time.time() < deadline and leader_port is None:
            for i in range(3):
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
            raise RuntimeError("etcd cluster failed to elect leader")
        cold_start_ms = round((time.perf_counter() - t_boot) * 1000.0, 1)
        time.sleep(0.2)
        idle_avg_mb, idle_tot_mb = cluster_rss_mb(procs)

        bench_worker_etcd("127.0.0.1", leader_port, "put", 0, 64)
        c = http.client.HTTPConnection("127.0.0.1", leader_port, timeout=5.0)
        c.request(
            "POST",
            "/v3/kv/put",
            body=json.dumps({"key": b64("cas_k_0"), "value": b64("init")}),
            headers={"Content-Type": "application/json"},
        )
        r = c.getresponse()
        r.read()
        c.close()

        put_c1 = run_parallel(bench_worker_etcd, "127.0.0.1", leader_port, "put", 1, ops_seq)
        put_c8 = run_parallel(bench_worker_etcd, "127.0.0.1", leader_port, "put", workers, ops_conc)
        get_c1 = run_parallel(bench_worker_etcd, "127.0.0.1", leader_port, "get", 1, ops_seq)
        get_c8 = run_parallel(bench_worker_etcd, "127.0.0.1", leader_port, "get", workers, ops_conc)
        cas_c1 = run_parallel(bench_worker_etcd, "127.0.0.1", leader_port, "cas", 1, ops_seq)
        load_avg_mb, load_tot_mb = cluster_rss_mb(procs)

        return {
            "binary_bytes": os.path.getsize(etcd_bin),
            "cold_start_ms": cold_start_ms,
            "idle_rss_avg_mb": idle_avg_mb,
            "idle_rss_total_mb": idle_tot_mb,
            "load_rss_avg_mb": load_avg_mb,
            "load_rss_total_mb": load_tot_mb,
            "put_c1": put_c1,
            "put_c8": put_c8,
            "get_c1": get_c1,
            "get_c8": get_c8,
            "cas_c1": cas_c1,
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


def print_table(rk, et, workers):
    def fmt_sz(b):
        if b >= 1024 * 1024:
            return f"{b / (1024 * 1024):.2f} MB"
        return f"{b / 1024:.0f} KB"

    rows = [
        ("Binary size", fmt_sz(rk["binary_bytes"]), fmt_sz(et["binary_bytes"])),
        ("3-node cold start -> leader", f"{rk['cold_start_ms']} ms", f"{et['cold_start_ms']} ms"),
        ("Idle RSS (avg / 3-node)", f"{rk['idle_rss_avg_mb']} MB / {rk['idle_rss_total_mb']} MB", f"{et['idle_rss_avg_mb']} MB / {et['idle_rss_total_mb']} MB"),
        ("Post-load RSS (avg / 3-node)", f"{rk['load_rss_avg_mb']} MB / {rk['load_rss_total_mb']} MB", f"{et['load_rss_avg_mb']} MB / {et['load_rss_total_mb']} MB"),
        ("Linearizable PUT (c=1)", f"{rk['put_c1']['ops_per_sec']} ops/s (p50 {rk['put_c1']['p50_ms']} ms, p99 {rk['put_c1']['p99_ms']} ms)", f"{et['put_c1']['ops_per_sec']} ops/s (p50 {et['put_c1']['p50_ms']} ms, p99 {et['put_c1']['p99_ms']} ms)"),
        (f"Linearizable PUT (c={workers})", f"{rk['put_c8']['ops_per_sec']} ops/s (p50 {rk['put_c8']['p50_ms']} ms, p99 {rk['put_c8']['p99_ms']} ms)", f"{et['put_c8']['ops_per_sec']} ops/s (p50 {et['put_c8']['p50_ms']} ms, p99 {et['put_c8']['p99_ms']} ms)"),
        ("Linearizable GET (c=1)", f"{rk['get_c1']['ops_per_sec']} ops/s (p50 {rk['get_c1']['p50_ms']} ms, p99 {rk['get_c1']['p99_ms']} ms)", f"{et['get_c1']['ops_per_sec']} ops/s (p50 {et['get_c1']['p50_ms']} ms, p99 {et['get_c1']['p99_ms']} ms)"),
        (f"Linearizable GET (c={workers})", f"{rk['get_c8']['ops_per_sec']} ops/s (p50 {rk['get_c8']['p50_ms']} ms, p99 {rk['get_c8']['p99_ms']} ms)", f"{et['get_c8']['ops_per_sec']} ops/s (p50 {et['get_c8']['p50_ms']} ms, p99 {et['get_c8']['p99_ms']} ms)"),
        ("Atomic CAS (c=1)", f"{rk['cas_c1']['ops_per_sec']} ops/s (p50 {rk['cas_c1']['p50_ms']} ms, p99 {rk['cas_c1']['p99_ms']} ms)", f"{et['cas_c1']['ops_per_sec']} ops/s (p50 {et['cas_c1']['p50_ms']} ms, p99 {et['cas_c1']['p99_ms']} ms)"),
    ]
    print("| Metric | `rainkv` (`--release`) | `etcd` (`" + ETCD_VERSION + "`) |")
    print("| --- | --- | --- |")
    for m, a, b in rows:
        print(f"| {m} | {a} | {b} |")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rainkv-bin", required=True)
    ap.add_argument("--etcd-dir", default="/tmp/rainkv_bench_etcd")
    ap.add_argument("--ops-seq", type=int, default=400)
    ap.add_argument("--ops-conc", type=int, default=800)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    etcd_bin = ensure_etcd(args.etcd_dir)
    rk = benchmark_rainkv(args.rainkv_bin, args.ops_seq, args.ops_conc, args.workers)
    et = benchmark_etcd(etcd_bin, args.ops_seq, args.ops_conc, args.workers)
    if args.json:
        print(json.dumps({"rainkv": rk, "etcd": et, "etcd_version": ETCD_VERSION}, indent=2))
    else:
        print_table(rk, et, args.workers)


if __name__ == "__main__":
    main()
