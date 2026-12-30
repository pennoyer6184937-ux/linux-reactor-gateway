#!/usr/bin/env bash
set -euo pipefail

SRC="/mnt/e/嵌入式/projects/linux-reactor-gateway"
REL="/home/wws/build/gateway_release"
PROF="/home/wws/build/gateway_prof"
EVID="$SRC/evidence"
mkdir -p "$EVID"
REPORT="$EVID/benchmark_report.txt"

exec > >(tee "$REPORT") 2>&1

echo "================================================================"
echo "Linux Multi-Reactor Telemetry Gateway - Real Benchmark Report"
echo "Date: $(date '+%Y-%m-%d %H:%M:%S %Z')"
echo "Kernel: $(uname -a)"
echo "CPU cores: $(nproc), ulimit -n: $(ulimit -n), somaxconn: $(cat /proc/sys/net/core/somaxconn)"
echo "Compiler: $(g++ --version | head -n 1)"
echo "================================================================"

run_exp() {
  local name="$1"
  local port="$2"
  local threads="$3"
  local idle_ms="$4"
  shift 4
  echo ""
  echo ">>> [$name] threads=$threads idle_ms=$idle_ms port=$port"
  "$REL/telemetry_gateway" --port "$port" --threads "$threads" --idle-ms "$idle_ms" > "/tmp/gw_${port}.log" 2>&1 &
  local gw_pid=$!
  sleep 0.35
  local cpu_before
  cpu_before=$(awk '{print $14+$15}' "/proc/$gw_pid/stat")
  local t0
  t0=$(date +%s%N)

  "$REL/gateway_bench" --ip 127.0.0.1 --port "$port" "$@"

  local t1
  t1=$(date +%s%N)
  local cpu_after
  cpu_after=$(awk '{print $14+$15}' "/proc/$gw_pid/stat")
  local clk_tck
  clk_tck=$(getconf CLK_TCK)
  local wall_s
  wall_s=$(awk -v a="$t0" -v b="$t1" 'BEGIN{printf "%.3f", (b-a)/1e9}')
  local cpu_pct
  cpu_pct=$(awk -v c0="$cpu_before" -v c1="$cpu_after" -v hz="$clk_tck" -v w="$wall_s" 'BEGIN{printf "%.1f", ((c1-c0)/hz)/w*100.0}')

  kill -TERM "$gw_pid"
  wait "$gw_pid" || true
  echo "[SERVER_CPU] wall_s=$wall_s server_cpu_pct=${cpu_pct}%"
  cat "/tmp/gw_${port}.log"
  rm -f "/tmp/gw_${port}.log"
}

# Exp 1A: 1-thread saturation benchmark (1000 conns, 128B frames)
run_exp "EXP1A_1THREAD_MAX_1000CONNS" 21081 1 30000 --mode throughput --conns 1000 --workers 4 --duration 8 --target-qps 0

# Exp 1B: 4-thread saturation benchmark (1000 conns, 128B frames)
run_exp "EXP1B_4THREAD_MAX_1000CONNS" 21082 4 30000 --mode throughput --conns 1000 --workers 4 --duration 8 --target-qps 0

# Exp 1C: 4-thread steady paced 20,000 QPS (1000 conns, 128B frames -> P99 latency check)
run_exp "EXP1C_4THREAD_20KQPS_1000CONNS" 21083 4 30000 --mode throughput --conns 1000 --workers 4 --duration 8 --target-qps 20000

# Exp 2A: Baseline 900 normal conns paced at 20,000 QPS (0% slow)
run_exp "EXP2A_NORMAL_900_BASELINE" 21084 4 30000 --mode throughput --conns 900 --workers 4 --duration 8 --target-qps 20000

# Exp 2B: Fault injection 1000 conns (900 normal @ 20k QPS + 100 slow BIG_REPLY consumers = 10% slow)
run_exp "EXP2B_SLOW_10PCT_INJECTION" 21085 4 30000 --mode slow --conns 1000 --slow-pct 10 --workers 4 --duration 8 --target-qps 20000

# Exp 3: 1000 silent connections -> 15s timerfd idle eviction + FD recovery verification
echo ""
echo ">>> [EXP3_1000_IDLE_15S_EVICTION] threads=4 idle_ms=15000 port=21086"
"$REL/telemetry_gateway" --port 21086 --threads 4 --idle-ms 15000 --stats-ms 5000 > /tmp/gw_21086.log 2>&1 &
GW_PID=$!
sleep 0.35
"$REL/gateway_bench" --ip 127.0.0.1 --port 21086 --mode idle --conns 1000 --duration 18
sleep 0.5
FD_AFTER=$(ls -1 "/proc/$GW_PID/fd" | wc -l)
echo "[IDLE_FD_LIVE_CHECK] pid=$GW_PID fd_after_evict=$FD_AFTER"
kill -TERM "$GW_PID"
wait "$GW_PID" || true
cat /tmp/gw_21086.log
rm -f /tmp/gw_21086.log

# Exp 4: CPU hotspot profiling with gprof (-O2 -pg)
echo ""
echo ">>> [EXP4_CPU_HOTSPOT_PROFILE] building -O2 -pg and profiling 5s high-load burst"
mkdir -p "$PROF"
g++ -std=c++17 -O2 -pg -DOS_LINUX -DTIMER_EXPIRATION=0 -DNOLOG \
  -I"$SRC/src/include" \
  "$SRC"/src/core/*.cpp "$SRC"/src/log/logger.cpp \
  "$SRC"/src/gateway/telemetry_protocol.cpp "$SRC"/src/gateway/telemetry_gateway.cpp "$SRC"/src/gateway/gateway_main.cpp \
  -pthread -o "$PROF/telemetry_gateway_pg"
(
  cd "$PROF"
  rm -f gmon.out
  ./telemetry_gateway_pg --port 21087 --threads 4 --idle-ms 30000 > /tmp/gw_pg.log 2>&1 &
  PG_PID=$!
  sleep 0.35
  "$REL/gateway_bench" --ip 127.0.0.1 --port 21087 --mode throughput --conns 500 --workers 4 --duration 5 --target-qps 0
  kill -TERM "$PG_PID"
  wait "$PG_PID" || true
  echo "--- gprof Top 15 CPU Hotspots ---"
  gprof -b -p ./telemetry_gateway_pg gmon.out > /tmp/gprof_flat.txt
  head -n 22 /tmp/gprof_flat.txt
  rm -f /tmp/gprof_flat.txt
)

echo ""
echo "ALL_BENCHMARKS_COMPLETED_OK"
