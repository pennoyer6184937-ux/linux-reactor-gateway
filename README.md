# Linux Multi-Reactor Embedded Device Telemetry Gateway (C++17)

High-concurrency embedded device telemetry gateway built in modern **C++17** on **Linux (`epoll` ET + `eventfd` + `timerfd` + `signalfd`)**, hardened and extended from the lightweight open-source [YukunJ/Turtle](https://github.com/YukunJ/Turtle) networking framework.

## Key Engineering Highlights

1. **7 Production-Grade Core Fixes on Multi-Reactor Engine (`src/core/`)**
   - Replaced busy-wait `EAGAIN` `Send()` loop with non-blocking `MSG_NOSIGNAL` + dynamic `EPOLLOUT` async write draining.
   - Fixed `Looper::RefreshConnection()` silent `std::map::insert()` UAF bug, same-millisecond `Timer` comparator collision (monotonic `id_`), `CLOCK_MONOTONIC` wall-clock jump safety, and `0ms` accidental `timerfd` disarm bug.
   - Fixed `epoll_wait` `EINTR` exit bug, `ThreadPool::Exit()` lost-wakeup race, `Buffer` O(1) read-cursor `Consume()`, and `Logger` static destruction order data race (caught & verified zero-warning by TSan).
   - Added `eventfd` cross-thread task dispatch (`RunInLoop`/`QueueInLoop`) and monotonic `conn_id` deferred deletion preventing FD-reuse mis-eviction.

2. **Compact 128B Binary Telemetry Protocol (`src/gateway/telemetry_protocol.*`)**
   - Wire frame: `Magic(2B) + Version(1B) + Type(1B) + Flags(2B) + PayloadLen(2B, <=16KB) + DeviceID(4B) + Seq(4B) + TimestampUs(8B) + Payload + IEEE CRC32(4B)`.
   - Incremental parser defending against half-packets (byte-by-byte verified), 100-frame sticky packets, bad CRC32, and fail-fast oversized payload attacks before body buffering.

3. **Three-Tier Backpressure & Idle Timeout Eviction**
   - High watermark `256 KB` pauses `EPOLLIN`, low watermark `64 KB` resumes `EPOLLIN` + triggers safe ET read check, hard limit `1 MB` disconnects stalled clients to prevent OOM.
   - `timerfd` 15s idle eviction cleanly reclaims 100% of FDs back to baseline.

## Real Linux 6.18 Benchmark Results (`evidence/benchmark_report.txt`)

- **Sanitizers**: `Release (-O3)`, `ASan + UBSan + LSan`, `TSan` — **10/10 tests PASS, 0 warnings, 0 leaks, 0 races**.
- **1000 Persistent Conns (128B CRC32 frames, max saturation)**:
  - 1 Sub-Reactor thread: **83,960.5 QPS**, P99 = `14.68 ms`, 0 errors
  - 4 Sub-Reactor threads: **445,836.5 QPS** (**5.31×** scaling), P99 = **`3.66 ms`**, `VmHWM = 12.9 MB`, 0 errors
- **1000 Conns @ 20,000 QPS Steady**: P50 = **`0.048 ms`**, P99 = **`0.160 ms`**, Server CPU `32.6%`.
- **10% Slow-Consumer Injection (900 normal + 100 stalled big-reply clients)**: **100/100** slow clients paused at 256KB HWM; normal client P99 changed only `+0.037 ms` (`0.153 → 0.190 ms`); Server `VmHWM` bounded at **`39.1 MB`** (zero OOM).
- **1000 Silent Connections (15s timeout)**: **1000/1000** evicted within 54 ms (`14,983–15,037 ms`), `/proc/<pid>/fd` returned cleanly from `1020` to baseline `20`.
- **`gprof` CPU Profiling**: Identified top hotspots `DecodeFrame` (`34.9%`) and per-packet `RefreshSingleTimer` (`21.7%`).

## Quick Build & Run (Linux / WSL2)

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
./build/protocol_test
./build/core_regression_test
bash scripts/run_benchmarks.sh
```
