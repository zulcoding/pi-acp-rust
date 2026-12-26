#!/usr/bin/env bash
# Benchmark initialize latency + RSS against fake-pi (no model/network).
# Usage: scripts/bench.sh [path-to-binary]
set -euo pipefail
BIN="${1:-target/release/pi-acp-rust}"
export PI_ACP_RUST_PI_BIN="$(pwd)/tests/fake-pi.py"
chmod +x tests/fake-pi.py
python3 - "$BIN" <<'PY'
import json, subprocess, sys, time, os
bin_path = sys.argv[1]
times = []
rss_kb = 0
for _ in range(20):
    t0 = time.perf_counter()
    p = subprocess.Popen([bin_path], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    p.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                              "params": {"protocolVersion": 1}}) + "\n")
    p.stdin.flush()
    line = p.stdout.readline()
    times.append((time.perf_counter() - t0) * 1000)
    assert json.loads(line)["result"]["protocolVersion"] == 1, line
    with open(f"/proc/{p.pid}/status") as f:
        for row in f:
            if row.startswith("VmRSS:"):
                rss_kb = max(rss_kb, int(row.split()[1]))
    p.kill(); p.wait()
times.sort()
print(f"initialize ms: min={times[0]:.2f} median={times[len(times)//2]:.2f} max={times[-1]:.2f}")
print(f"RSS: {rss_kb/1024:.2f} MiB")
print(f"binary size: {os.path.getsize(bin_path)/1024:.0f} KiB")
PY
