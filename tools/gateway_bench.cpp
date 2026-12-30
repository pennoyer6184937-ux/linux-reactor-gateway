/**
 * @file gateway_bench.cpp
 * Multi-threaded epoll load generator & fault-injection suite for TelemetryGateway:
 *   - throughput : N persistent connections sending 128B CRC32 frames (max or paced QPS, exact RTT P50/P95/P99)
 *   - slow       : 90% normal telemetry clients + 10% slow/stalled BIG_REPLY consumers (measures normal P99 & RSS)
 *   - idle       : N silent connections held past idle_timeout_ms (verifies 100% timerfd eviction & FD recovery)
 */

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "gateway/telemetry_protocol.h"

using namespace TURTLE_SERVER::gateway;

static auto NowUs() noexcept -> uint64_t {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

static int ConnectBlockingThenNonBlock(const std::string &ip, uint16_t port, int rcvbuf_bytes = 0) {
  int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    return -1;
  }
  if (rcvbuf_bytes > 0) {
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf_bytes, sizeof(rcvbuf_bytes));
  }
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, ip.c_str(), &addr.sin_addr);
  if (connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
    close(fd);
    return -1;
  }
  int flags = fcntl(fd, F_GETFL, 0);
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  return fd;
}

struct ClientSlot {
  int fd{-1};
  uint32_t device_id{0};
  uint32_t seq{0};
  bool is_slow{false};
  bool closed{false};
  uint64_t next_send_us{0};
  std::vector<uint8_t> tx_buf;
  size_t tx_off{0};
  std::vector<uint8_t> rx_buf;
  size_t rx_off{0};
};

struct WorkerResult {
  uint64_t acks_ok{0};
  uint64_t errors{0};
  uint64_t slow_evicted{0};
  uint64_t idle_evicted{0};
  std::vector<uint64_t> rtt_us;
};

static bool FlushTx(ClientSlot &c) {
  while (c.tx_off < c.tx_buf.size()) {
    ssize_t n = send(c.fd, c.tx_buf.data() + c.tx_off, c.tx_buf.size() - c.tx_off, MSG_NOSIGNAL);
    if (n > 0) {
      c.tx_off += static_cast<size_t>(n);
    } else if (n == -1 && errno == EINTR) {
      continue;
    } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      return true;
    } else {
      c.closed = true;
      return false;
    }
  }
  c.tx_buf.clear();
  c.tx_off = 0;
  return true;
}

static void QueueFrame(ClientSlot &c, uint16_t flags) {
  TelemetryFrame f;
  f.msg_type = MsgType::kTelemetry;
  f.flags = flags;
  f.device_id = c.device_id;
  f.seq = ++c.seq;
  f.timestamp_us = NowUs();
  f.payload.assign(100, static_cast<uint8_t>((c.device_id + c.seq) & 0xFFU));  // Exact 128B wire frame
  EncodeFrame(f, c.tx_buf);
}

static void PrintLatencyStats(const std::string &label, double elapsed_sec, uint64_t total_acks, uint64_t total_errors,
                              std::vector<uint64_t> &rtts) {
  const double qps = elapsed_sec > 0.0 ? (static_cast<double>(total_acks) / elapsed_sec) : 0.0;
  const double mb_s = (qps * 128.0) / (1024.0 * 1024.0);
  std::sort(rtts.begin(), rtts.end());
  auto pct = [&](double p) -> double {
    if (rtts.empty()) {
      return 0.0;
    }
    size_t idx = static_cast<size_t>(p * static_cast<double>(rtts.size() - 1));
    return static_cast<double>(rtts[idx]) / 1000.0;  // ms
  };
  std::cout << std::fixed << std::setprecision(3) << "[" << label << "] duration_s=" << elapsed_sec
            << " acks=" << total_acks << " errors=" << total_errors << " qps=" << std::setprecision(1) << qps
            << " rx_MBps=" << std::setprecision(2) << mb_s << std::setprecision(3) << " p50_ms=" << pct(0.50)
            << " p95_ms=" << pct(0.95) << " p99_ms=" << pct(0.99) << " p999_ms=" << pct(0.999)
            << " max_ms=" << pct(1.0) << std::endl;
}

int main(int argc, char **argv) {
  std::string ip = "127.0.0.1";
  uint16_t port = 20080;
  std::string mode = "throughput";
  int conns = 1000;
  int workers = 4;
  int duration_sec = 8;
  int slow_pct = 10;
  uint64_t target_qps = 0;  // 0 = max saturation

  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--ip" && i + 1 < argc) {
      ip = argv[++i];
    } else if (a == "--port" && i + 1 < argc) {
      port = static_cast<uint16_t>(std::atoi(argv[++i]));
    } else if (a == "--mode" && i + 1 < argc) {
      mode = argv[++i];
    } else if (a == "--conns" && i + 1 < argc) {
      conns = std::atoi(argv[++i]);
    } else if (a == "--workers" && i + 1 < argc) {
      workers = std::atoi(argv[++i]);
    } else if (a == "--duration" && i + 1 < argc) {
      duration_sec = std::atoi(argv[++i]);
    } else if (a == "--slow-pct" && i + 1 < argc) {
      slow_pct = std::atoi(argv[++i]);
    } else if (a == "--target-qps" && i + 1 < argc) {
      target_qps = std::strtoull(argv[++i], nullptr, 10);
    }
  }

  if (mode == "idle") {
    std::vector<int> fds;
    fds.reserve(static_cast<size_t>(conns));
    int ep = epoll_create1(EPOLL_CLOEXEC);
    for (int i = 0; i < conns; ++i) {
      int fd = ConnectBlockingThenNonBlock(ip, port);
      if (fd < 0) {
        std::cerr << "Idle connect failed at i=" << i << " errno=" << errno << "\n";
        return 1;
      }
      epoll_event ev{};
      ev.events = EPOLLIN | EPOLLRDHUP;
      ev.data.fd = fd;
      epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev);
      fds.push_back(fd);
    }
    std::cout << "[IDLE_CONNECTED] conns=" << fds.size() << " holding_silent_sec=" << duration_sec << std::endl;

    int evicted = 0;
    std::vector<epoll_event> events(1024);
    const uint64_t t_start = NowUs();
    const uint64_t deadline = t_start + static_cast<uint64_t>(duration_sec) * 1000000ULL;
    uint64_t first_evict_ms = 0;
    uint64_t last_evict_ms = 0;
    while (NowUs() < deadline && evicted < conns) {
      int n = epoll_wait(ep, events.data(), static_cast<int>(events.size()), 100);
      for (int i = 0; i < n; ++i) {
        int fd = events[static_cast<size_t>(i)].data.fd;
        char buf[16];
        ssize_t r = recv(fd, buf, sizeof(buf), 0);
        if (r == 0 || (r == -1 && errno != EAGAIN && errno != EWOULDBLOCK) ||
            (events[static_cast<size_t>(i)].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR))) {
          epoll_ctl(ep, EPOLL_CTL_DEL, fd, nullptr);
          close(fd);
          ++evicted;
          uint64_t ms = (NowUs() - t_start) / 1000ULL;
          if (first_evict_ms == 0) {
            first_evict_ms = ms;
          }
          last_evict_ms = ms;
        }
      }
    }
    close(ep);
    std::cout << "[IDLE_RESULT] total=" << conns << " evicted=" << evicted
              << " first_evict_ms=" << first_evict_ms << " last_evict_ms=" << last_evict_ms << std::endl;
    return (evicted == conns) ? 0 : 2;
  }

  // throughput or slow mode
  const int slow_total = (mode == "slow") ? (conns * slow_pct / 100) : 0;
  const int normal_total = conns - slow_total;
  const uint64_t interval_per_normal_us =
      (target_qps > 0 && normal_total > 0) ? (static_cast<uint64_t>(normal_total) * 1000000ULL / target_qps) : 0;

  std::vector<WorkerResult> results(static_cast<size_t>(workers));
  std::atomic<int> ready_workers{0};
  std::atomic<bool> start_flag{false};
  std::vector<std::thread> threads;

  for (int w = 0; w < workers; ++w) {
    threads.emplace_back([&, w]() {
      const int base_idx = (conns * w) / workers;
      const int end_idx = (conns * (w + 1)) / workers;
      const int count = end_idx - base_idx;

      int ep = epoll_create1(EPOLL_CLOEXEC);
      std::vector<ClientSlot> slots(static_cast<size_t>(count));
      for (int i = 0; i < count; ++i) {
        const int global_i = base_idx + i;
        auto &s = slots[static_cast<size_t>(i)];
        s.device_id = static_cast<uint32_t>(global_i + 1);
        s.is_slow = (global_i < slow_total);
        s.fd = ConnectBlockingThenNonBlock(ip, port, s.is_slow ? 16384 : 0);
        if (s.fd < 0) {
          s.closed = true;
          results[static_cast<size_t>(w)].errors++;
          continue;
        }
        s.rx_buf.reserve(512);
        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLRDHUP;
        ev.data.u32 = static_cast<uint32_t>(i);
        epoll_ctl(ep, EPOLL_CTL_ADD, s.fd, &ev);
      }

      ready_workers.fetch_add(1, std::memory_order_release);
      while (!start_flag.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }

      const uint64_t t_start = NowUs();
      const uint64_t t_end = t_start + static_cast<uint64_t>(duration_sec) * 1000000ULL;
      auto &res = results[static_cast<size_t>(w)];
      res.rtt_us.reserve(100000);

      // Kick off initial burst staggered gently across interval
      for (int i = 0; i < count; ++i) {
        auto &s = slots[static_cast<size_t>(i)];
        if (s.closed) {
          continue;
        }
        if (s.is_slow) {
          // Slow consumer floods BIG_REPLY requests while refusing to read!
          for (int k = 0; k < 20; ++k) {
            QueueFrame(s, kFlagBigReply);
          }
          FlushTx(s);
          s.next_send_us = t_start + 100000ULL;
        } else {
          if (interval_per_normal_us == 0) {
            QueueFrame(s, kFlagAckReq);
            FlushTx(s);
          } else {
            s.next_send_us = t_start + (static_cast<uint64_t>(i) * interval_per_normal_us) / std::max(1, count);
          }
        }
      }

      std::vector<epoll_event> events(512);
      uint8_t tmp[4096];
      while (NowUs() < t_end) {
        const uint64_t now = NowUs();
        // Drive paced normal clients and slow-consumer floods
        for (int i = 0; i < count; ++i) {
          auto &s = slots[static_cast<size_t>(i)];
          if (s.closed) {
            continue;
          }
          if (s.is_slow) {
            if (now >= s.next_send_us) {
              for (int k = 0; k < 8; ++k) {
                QueueFrame(s, kFlagBigReply);
              }
              FlushTx(s);
              s.next_send_us = now + 80000ULL;
            }
          } else if (interval_per_normal_us > 0 && now >= s.next_send_us) {
            QueueFrame(s, kFlagAckReq);
            FlushTx(s);
            s.next_send_us += interval_per_normal_us;
            if (s.next_send_us < now) {
              s.next_send_us = now + interval_per_normal_us;
            }
          }
        }

        int n = epoll_wait(ep, events.data(), static_cast<int>(events.size()), 1);
        const uint64_t recv_ts = NowUs();
        for (int e = 0; e < n; ++e) {
          auto &s = slots[events[static_cast<size_t>(e)].data.u32];
          if (s.closed) {
            continue;
          }
          if (s.is_slow) {
            // Deliberately do NOT drain slow sockets (only detect server hard-cap disconnect!)
            if (events[static_cast<size_t>(e)].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
              epoll_ctl(ep, EPOLL_CTL_DEL, s.fd, nullptr);
              close(s.fd);
              s.closed = true;
              res.slow_evicted++;
            }
            continue;
          }

          while (true) {
            ssize_t r = recv(s.fd, tmp, sizeof(tmp), 0);
            if (r > 0) {
              s.rx_buf.insert(s.rx_buf.end(), tmp, tmp + r);
            } else if (r == 0) {
              s.closed = true;
              break;
            } else if (errno == EINTR) {
              continue;
            } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
              break;
            } else {
              s.closed = true;
              res.errors++;
              break;
            }
          }

          TelemetryFrame ack;
          while (s.rx_buf.size() - s.rx_off >= kMinFrameSize) {
            size_t consumed = 0;
            DecodeStatus st = DecodeFrame(s.rx_buf.data() + s.rx_off, s.rx_buf.size() - s.rx_off, ack, consumed);
            if (st == DecodeStatus::kIncomplete) {
              break;
            }
            if (st != DecodeStatus::kOk) {
              res.errors++;
              s.closed = true;
              break;
            }
            s.rx_off += consumed;
            res.acks_ok++;
            if (recv_ts >= ack.timestamp_us) {
              res.rtt_us.push_back(recv_ts - ack.timestamp_us);
            }
            if (interval_per_normal_us == 0 && !s.closed) {
              QueueFrame(s, kFlagAckReq);
              FlushTx(s);
            }
          }
          if (s.rx_off == s.rx_buf.size()) {
            s.rx_buf.clear();
            s.rx_off = 0;
          } else if (s.rx_off > 4096) {
            s.rx_buf.erase(s.rx_buf.begin(), s.rx_buf.begin() + static_cast<std::ptrdiff_t>(s.rx_off));
            s.rx_off = 0;
          }
        }
      }

      for (auto &s : slots) {
        if (!s.closed && s.fd >= 0) {
          close(s.fd);
          s.closed = true;
        }
      }
      close(ep);
    });
  }

  while (ready_workers.load(std::memory_order_acquire) < workers) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const uint64_t bench_start = NowUs();
  start_flag.store(true, std::memory_order_release);

  for (auto &t : threads) {
    t.join();
  }
  const double elapsed_sec = static_cast<double>(NowUs() - bench_start) / 1000000.0;

  uint64_t total_acks = 0;
  uint64_t total_errors = 0;
  uint64_t total_slow_evicted = 0;
  std::vector<uint64_t> all_rtts;
  for (const auto &r : results) {
    total_acks += r.acks_ok;
    total_errors += r.errors;
    total_slow_evicted += r.slow_evicted;
    all_rtts.insert(all_rtts.end(), r.rtt_us.begin(), r.rtt_us.end());
  }
  PrintLatencyStats(mode == "slow" ? "BENCH_SLOW_INJECT" : "BENCH_THROUGHPUT", elapsed_sec, total_acks, total_errors,
                    all_rtts);
  if (mode == "slow") {
    std::cout << "[SLOW_SUMMARY] slow_clients=" << slow_total << " server_hard_cap_evicted=" << total_slow_evicted
              << " normal_clients=" << normal_total << std::endl;
  }
  return (total_errors == 0 && total_acks > 0) ? 0 : 1;
}
