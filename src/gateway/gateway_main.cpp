/**
 * @file gateway_main.cpp
 * Standalone executable for the Multi-Reactor Telemetry Gateway with signalfd graceful shutdown
 * and periodic /proc observability (FD count, VmRSS, VmHWM, QPS, backpressure stats).
 */

#include <pthread.h>
#include <signal.h>
#include <sys/signalfd.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>

#include "gateway/telemetry_gateway.h"

using namespace TURTLE_SERVER::gateway;

static void PrintUsage(const char *prog) {
  std::cerr << "Usage: " << prog
            << " [--port 20080] [--threads 4] [--idle-ms 15000]"
               " [--hwm 262144] [--lwm 65536] [--max-wbuf 1048576] [--stats-ms 0]\n";
}

int main(int argc, char **argv) {
  GatewayConfig cfg;
  int stats_interval_ms = 0;

  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    auto next_u64 = [&](uint64_t &dst) {
      if (i + 1 >= argc) {
        PrintUsage(argv[0]);
        std::exit(1);
      }
      dst = std::strtoull(argv[++i], nullptr, 10);
    };
    if (arg == "--port") {
      uint64_t v = 0;
      next_u64(v);
      cfg.port = static_cast<uint16_t>(v);
    } else if (arg == "--threads") {
      uint64_t v = 0;
      next_u64(v);
      cfg.reactor_threads = static_cast<int>(v);
    } else if (arg == "--idle-ms") {
      next_u64(cfg.idle_timeout_ms);
    } else if (arg == "--hwm") {
      uint64_t v = 0;
      next_u64(v);
      cfg.backpressure.high_water_mark = static_cast<size_t>(v);
    } else if (arg == "--lwm") {
      uint64_t v = 0;
      next_u64(v);
      cfg.backpressure.low_water_mark = static_cast<size_t>(v);
    } else if (arg == "--max-wbuf") {
      uint64_t v = 0;
      next_u64(v);
      cfg.backpressure.max_write_buffer = static_cast<size_t>(v);
    } else if (arg == "--stats-ms") {
      uint64_t v = 0;
      next_u64(v);
      stats_interval_ms = static_cast<int>(v);
    } else if (arg == "-h" || arg == "--help") {
      PrintUsage(argv[0]);
      return 0;
    }
  }

  // Mask SIGINT/SIGTERM before spawning any Reactor threads so signalfd handles shutdown deterministically
  sigset_t mask;
  sigemptyset(&mask);
  sigaddset(&mask, SIGINT);
  sigaddset(&mask, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &mask, nullptr);
  int sfd = signalfd(-1, &mask, SFD_CLOEXEC);

  TelemetryGateway gw(cfg);
  std::atomic<bool> shutting_down{false};

  std::cout << "[GATEWAY_READY] port=" << cfg.port << " threads=" << cfg.reactor_threads
            << " idle_ms=" << cfg.idle_timeout_ms << " hwm=" << cfg.backpressure.high_water_mark
            << " lwm=" << cfg.backpressure.low_water_mark
            << " max_wbuf=" << cfg.backpressure.max_write_buffer
            << " fd_base=" << TelemetryGateway::ReadProcessFdCount()
            << " rss_kb=" << TelemetryGateway::ReadProcessRssKb() << std::endl;

  std::thread sig_thread([&]() {
    struct signalfd_siginfo info {};
    ssize_t n = read(sfd, &info, sizeof(info));
    (void)n;
    shutting_down.store(true, std::memory_order_release);
    gw.Stop();
  });

  std::thread stats_thread;
  if (stats_interval_ms > 0) {
    stats_thread = std::thread([&]() {
      uint64_t prev_frames = 0;
      while (!shutting_down.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(stats_interval_ms));
        if (shutting_down.load(std::memory_order_acquire)) {
          break;
        }
        const auto &m = gw.Metrics();
        const uint64_t cur_frames = m.frames_ok.load(std::memory_order_relaxed);
        const uint64_t delta = cur_frames - prev_frames;
        prev_frames = cur_frames;
        std::cout << "[STATS] active=" << gw.ActiveConnections()
                  << " accepted=" << m.total_accepted.load(std::memory_order_relaxed)
                  << " closed=" << m.total_closed.load(std::memory_order_relaxed)
                  << " frames=" << cur_frames << " delta_frames=" << delta
                  << " proto_err=" << m.protocol_errors.load(std::memory_order_relaxed)
                  << " bp_pauses=" << m.backpressure_pauses.load(std::memory_order_relaxed)
                  << " hard_cap_evicts=" << m.hard_cap_evicts.load(std::memory_order_relaxed)
                  << " fd=" << TelemetryGateway::ReadProcessFdCount()
                  << " rss_kb=" << TelemetryGateway::ReadProcessRssKb()
                  << " hwm_kb=" << TelemetryGateway::ReadProcessHwmKb() << std::endl;
      }
    });
  }

  gw.Run();
  shutting_down.store(true, std::memory_order_release);

  if (stats_thread.joinable()) {
    stats_thread.join();
  }
  if (sig_thread.joinable()) {
    // If Run() exited without signal, send ourselves SIGTERM to wake sig_thread
    kill(getpid(), SIGTERM);
    sig_thread.join();
  }
  close(sfd);

  const auto &m = gw.Metrics();
  std::cout << "[GATEWAY_SUMMARY] accepted=" << m.total_accepted.load()
            << " closed=" << m.total_closed.load()
            << " active=" << gw.ActiveConnections()
            << " frames_ok=" << m.frames_ok.load()
            << " proto_err=" << m.protocol_errors.load()
            << " bp_pauses=" << m.backpressure_pauses.load()
            << " hard_cap_evicts=" << m.hard_cap_evicts.load()
            << " fd_final=" << TelemetryGateway::ReadProcessFdCount()
            << " rss_kb=" << TelemetryGateway::ReadProcessRssKb()
            << " hwm_kb=" << TelemetryGateway::ReadProcessHwmKb() << std::endl;
  return 0;
}
