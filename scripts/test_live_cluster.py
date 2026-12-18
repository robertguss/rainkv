import argparse
import http.client
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time


def http_raw(host, port, method, path, body=None, timeout=5.0):
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        headers = {}
        if body is not None:
            headers["Content-Type"] = "application/json"
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8", errors="replace")
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, hdrs, raw
    finally:
        conn.close()


def run_cli(bin_path, args, env, check=True, timeout=15.0):
    proc = subprocess.run(
        [bin_path] + args,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"cli failed rc={proc.returncode} args={args} stdout={proc.stdout!r} stderr={proc.stderr!r}"
        )
    return proc


def check_clean_stderr(label, text):
    bad_markers = [
        "AddressSanitizer",
        "LeakSanitizer",
        "UndefinedBehaviorSanitizer",
        "runtime error:",
        "rain leak",
        "ERROR: ",
    ]
    for m in bad_markers:
        if m in text:
            raise RuntimeError(f"sanitizer/leak failure in {label}:\n{text}")


class Cluster:
    def __init__(self, bin_path, workdir, base_raft=17001, base_http=18001, snap_threshold=16):
        self.bin_path = bin_path
        self.workdir = workdir
        self.base_raft = base_raft
        self.base_http = base_http
        self.snap_threshold = snap_threshold
        self.procs = {}
        self.log_files = {}
        self.env = os.environ.copy()
        self.env["RAIN_CHECK_LEAKS"] = "1"
        self.endpoints = ",".join(f"127.0.0.1:{self.base_http + i}" for i in range(3))

    def peer_args(self):
        out = []
        for i in range(3):
            nid = i + 1
            out.extend([
                "--peer",
                f"{nid}=127.0.0.1:{self.base_raft + i}=127.0.0.1:{self.base_http + i}",
            ])
        return out

    def start_node(self, nid):
        idx = nid - 1
        ddir = os.path.join(self.workdir, f"n{nid}")
        os.makedirs(ddir, exist_ok=True)
        log_path = os.path.join(self.workdir, f"n{nid}.log")
        lf = open(log_path, "ab")
        cmd = [
            self.bin_path,
            "server",
            "--id",
            str(nid),
            "--data",
            ddir,
            "--http",
            f"127.0.0.1:{self.base_http + idx}",
            "--tick-ms",
            "40",
            "--snap-threshold",
            str(self.snap_threshold),
        ] + self.peer_args()
        p = subprocess.Popen(cmd, stdout=lf, stderr=lf, env=self.env)
        self.procs[nid] = p
        self.log_files[nid] = (lf, log_path)

    def kill_node(self, nid):
        p = self.procs.get(nid)
        if p is not None and p.poll() is None:
            p.send_signal(signal.SIGKILL)
            p.wait(timeout=5.0)
        lf_pair = self.log_files.get(nid)
        if lf_pair is not None:
            lf_pair[0].close()

    def stop_all_graceful(self):
        for nid, p in list(self.procs.items()):
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for nid, p in list(self.procs.items()):
            rc = p.wait(timeout=10.0)
            lf, log_path = self.log_files[nid]
            if not lf.closed:
                lf.close()
            with open(log_path, "r", encoding="utf-8", errors="replace") as rf:
                logs = rf.read()
            if rc != 0:
                raise RuntimeError(f"node {nid} exited with rc={rc}:\n{logs}")
            check_clean_stderr(f"node {nid}", logs)

    def force_cleanup(self):
        for nid, p in list(self.procs.items()):
            if p.poll() is None:
                try:
                    p.send_signal(signal.SIGKILL)
                    p.wait(timeout=3.0)
                except Exception:
                    pass
        for nid, lf_pair in list(self.log_files.items()):
            if not lf_pair[0].closed:
                lf_pair[0].close()

    def get_status(self, nid):
        port = self.base_http + (nid - 1)
        st, _, raw = http_raw("127.0.0.1", port, "GET", "/v1/status", timeout=2.0)
        if st != 200:
            raise RuntimeError(f"status {nid} returned {st}: {raw}")
        return json.loads(raw)

    def wait_for_leader(self, alive_ids=None, timeout=15.0):
        if alive_ids is None:
            alive_ids = [1, 2, 3]
        deadline = time.time() + timeout
        while time.time() < deadline:
            leaders = []
            statuses = {}
            for nid in alive_ids:
                try:
                    s = self.get_status(nid)
                    statuses[nid] = s
                    if s.get("role") == "leader":
                        leaders.append((nid, s.get("term", 0)))
                except Exception:
                    pass
            if len(leaders) == 1 and len(statuses) == len(alive_ids):
                lid, lterm = leaders[0]
                all_same = all(
                    statuses[n].get("term") == lterm and statuses[n].get("leader_id") == lid
                    for n in alive_ids
                )
                if all_same and statuses[lid].get("commit_index", 0) >= 1:
                    return lid, statuses
            time.sleep(0.1)
        raise RuntimeError(f"timed out waiting for leader among {alive_ids}")

    def wait_converged(self, alive_ids, min_commit=1, timeout=15.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                statuses = {nid: self.get_status(nid) for nid in alive_ids}
                commits = {s["commit_index"] for s in statuses.values()}
                applied = {s["last_applied"] for s in statuses.values()}
                revs = {s["revision"] for s in statuses.values()}
                leaders = [n for n, s in statuses.items() if s["role"] == "leader"]
                if (
                    len(leaders) == 1
                    and len(commits) == 1
                    and len(applied) == 1
                    and len(revs) == 1
                    and next(iter(commits)) >= min_commit
                    and next(iter(applied)) == next(iter(commits))
                ):
                    return leaders[0], statuses
            except Exception:
                pass
            time.sleep(0.1)
        raise RuntimeError(f"cluster failed to converge for {alive_ids}")


def run_suite(bin_path):
    workdir = tempfile.mkdtemp(prefix="rainkv_live_")
    cl = Cluster(bin_path, workdir)
    try:
        v = run_cli(bin_path, ["--version"], cl.env)
        assert "rainkv 0.1.0-dev" in v.stdout, v.stdout
        check_clean_stderr("cli --version", v.stderr)

        for nid in [1, 2, 3]:
            cl.start_node(nid)

        leader, statuses = cl.wait_for_leader()
        followers = [n for n in [1, 2, 3] if n != leader]
        print(f"OK boot: leader=node{leader} term={statuses[leader]['term']}")

        r = run_cli(bin_path, ["put", "/cfg/b", "two", "--endpoints", cl.endpoints], cl.env)
        check_clean_stderr("cli put b", r.stderr)
        r = run_cli(bin_path, ["put", "/cfg/a", "one", "--endpoints", cl.endpoints], cl.env)
        check_clean_stderr("cli put a", r.stderr)

        g = json.loads(run_cli(bin_path, ["get", "/cfg/a", "--endpoints", cl.endpoints], cl.env).stdout)
        assert g["value"] == "one", g

        ls = json.loads(run_cli(bin_path, ["list", "/cfg/", "--endpoints", cl.endpoints], cl.env).stdout)
        assert ls["keys"] == ["/cfg/a", "/cfg/b"], ls

        cas_miss = json.loads(
            run_cli(bin_path, ["cas", "/cfg/b", "wrong", "nope", "--endpoints", cl.endpoints], cl.env).stdout
        )
        assert cas_miss["swapped"] is False, cas_miss
        cas_hit = json.loads(
            run_cli(bin_path, ["cas", "/cfg/b", "two", "two_v2", "--endpoints", cl.endpoints], cl.env).stdout
        )
        assert cas_hit["swapped"] is True, cas_hit
        gb = json.loads(run_cli(bin_path, ["get", "/cfg/b", "--endpoints", cl.endpoints], cl.env).stdout)
        assert gb["value"] == "two_v2", gb

        d = json.loads(run_cli(bin_path, ["del", "/cfg/a", "--endpoints", cl.endpoints], cl.env).stdout)
        assert d["deleted"] is True, d
        ga_miss = run_cli(bin_path, ["get", "/cfg/a", "--endpoints", cl.endpoints], cl.env, check=False)
        assert ga_miss.returncode != 0 and "not_found" in ga_miss.stdout, (ga_miss.returncode, ga_miss.stdout)
        print("OK crud+list+cas+del")

        fol_port = cl.base_http + (followers[0] - 1)
        ldr_addr = f"127.0.0.1:{cl.base_http + (leader - 1)}"
        st, hdrs, raw = http_raw("127.0.0.1", fol_port, "PUT", "/v1/kv/redir_key", json.dumps({"value": "x"}))
        assert st == 307, (st, hdrs, raw)
        assert hdrs.get("x-rainkv-leader") == ldr_addr, hdrs
        assert hdrs.get("location") == f"http://{ldr_addr}/v1/kv/redir_key", hdrs
        assert json.loads(raw)["leader"] == ldr_addr, raw

        fol_ep = f"127.0.0.1:{fol_port}"
        run_cli(bin_path, ["put", "redir_key", "via_follower", "--endpoints", fol_ep], cl.env)
        gr = json.loads(run_cli(bin_path, ["get", "redir_key", "--endpoints", fol_ep], cl.env).stdout)
        assert gr["value"] == "via_follower", gr
        print("OK follower 307 redirect + transparent CLI redirect")

        lg = json.loads(run_cli(bin_path, ["lease", "grant", "1200", "--endpoints", cl.endpoints], cl.env).stdout)
        lid = lg["lease_id"]
        run_cli(
            bin_path,
            ["put", "/ephemeral/k", "alive", "--lease", str(lid), "--endpoints", cl.endpoints],
            cl.env,
        )
        time.sleep(0.5)
        run_cli(
            bin_path,
            ["lease", "keepalive", str(lid), "--ttl-ms", "1200", "--endpoints", cl.endpoints],
            cl.env,
        )
        time.sleep(0.8)
        ge = json.loads(run_cli(bin_path, ["get", "/ephemeral/k", "--endpoints", cl.endpoints], cl.env).stdout)
        assert ge["value"] == "alive", ge
        expired = False
        exp_deadline = time.time() + 4.0
        while time.time() < exp_deadline:
            probe = run_cli(
                bin_path,
                ["get", "/ephemeral/k", "--endpoints", cl.endpoints],
                cl.env,
                check=False,
            )
            if probe.returncode != 0 and "not_found" in probe.stdout:
                expired = True
                break
            time.sleep(0.15)
        assert expired, "lease-attached key did not expire"
        print("OK lease grant + keepalive + Raft-replicated TTL expiry")

        cur_rev = cl.get_status(followers[0])["revision"]
        watch_proc = subprocess.Popen(
            [
                bin_path,
                "watch",
                "/watch/",
                "--from-rev",
                str(cur_rev + 1),
                "--count",
                "3",
                "--endpoints",
                fol_ep,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=cl.env,
        )
        time.sleep(0.25)
        run_cli(bin_path, ["put", "/watch/1", "w1", "--endpoints", cl.endpoints], cl.env)
        run_cli(bin_path, ["put", "/watch/2", "w2", "--endpoints", cl.endpoints], cl.env)
        run_cli(bin_path, ["del", "/watch/1", "--endpoints", cl.endpoints], cl.env)
        w_out, w_err = watch_proc.communicate(timeout=10.0)
        assert watch_proc.returncode == 0, (watch_proc.returncode, w_out, w_err)
        check_clean_stderr("cli watch", w_err)
        w_events = [json.loads(line) for line in w_out.strip().splitlines() if line.strip()]
        assert len(w_events) == 3, w_events
        assert [e["type"] for e in w_events] == ["PUT", "PUT", "DELETE"], w_events
        assert [e["key"] for e in w_events] == ["/watch/1", "/watch/2", "/watch/1"], w_events
        assert w_events[0]["revision"] < w_events[1]["revision"] < w_events[2]["revision"], w_events
        print("OK live SSE /v1/watch streaming from follower")

        acked = {}
        for i in range(10):
            k = f"/chaos/k_{i}"
            vstr = f"val_{i}"
            run_cli(bin_path, ["put", k, vstr, "--endpoints", cl.endpoints], cl.env)
            acked[k] = vstr

        leader1, _ = cl.wait_for_leader()
        print(f"KILL -9 active leader node{leader1}")
        cl.kill_node(leader1)
        survivors1 = [n for n in [1, 2, 3] if n != leader1]

        for i in range(10, 35):
            k = f"/chaos/k_{i}"
            vstr = f"val_{i}"
            run_cli(bin_path, ["put", k, vstr, "--endpoints", cl.endpoints], cl.env)
            acked[k] = vstr

        leader2, st_surv = cl.wait_for_leader(survivors1)
        assert leader2 != leader1
        assert st_surv[leader2]["snap_index"] > 0, st_surv[leader2]
        print(f"OK failover #1: new leader=node{leader2} snap_index={st_surv[leader2]['snap_index']}")

        cl.start_node(leader1)
        leader2, st_rejoin = cl.wait_converged([1, 2, 3], min_commit=st_surv[leader2]["commit_index"])
        assert st_rejoin[leader1]["snap_index"] > 0, st_rejoin[leader1]
        print(f"OK restart+InstallSnapshot catch-up: node{leader1} snap_index={st_rejoin[leader1]['snap_index']}")

        print(f"KILL -9 active leader node{leader2}")
        cl.kill_node(leader2)
        for i in range(35, 45):
            k = f"/chaos/k_{i}"
            vstr = f"val_{i}"
            run_cli(bin_path, ["put", k, vstr, "--endpoints", cl.endpoints], cl.env)
            acked[k] = vstr

        cl.start_node(leader2)
        leader3, st_final = cl.wait_converged([1, 2, 3], min_commit=st_rejoin[leader2]["commit_index"] + 10)
        print(
            f"OK failover #2 + full 3-node convergence: leader=node{leader3} "
            f"commit={st_final[leader3]['commit_index']} rev={st_final[leader3]['revision']}"
        )

        for k, expected in acked.items():
            got = json.loads(run_cli(bin_path, ["get", k, "--endpoints", cl.endpoints], cl.env).stdout)
            assert got["value"] == expected, (k, expected, got)
        print(f"OK durability: {len(acked)}/{len(acked)} acknowledged writes verified intact")

        cl.stop_all_graceful()
        print("OK graceful SIGTERM shutdown: 0 leaks, 0 ASan/UBSan errors")
    except Exception:
        cl.force_cleanup()
        raise
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    args = ap.parse_args()
    run_suite(args.bin)


if __name__ == "__main__":
    main()
