/**
 * @file core_regression_test.cpp
 * Regression & sanitizer verification suite for the hardened Multi-Reactor core engine:
 *  1. Buffer O(1) read-cursor Consume() & compaction
 *  2. Timer same-millisecond 200-entry collision fix + monotonic clock
 *  3. RefreshConnection repeated refresh (verifies UAF bug fix) + timeout eviction
 *  4. Async EPOLLOUT non-blocking write + high/low watermark backpressure + hard-limit OOM defense
 *  5. Multi-client concurrent echo + graceful Stop() (clean under ASan/UBSan & TSan)
 */

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "core/turtle_server.h"

#undef assert
#define assert(expr)                                                                                 \
  do {                                                                                               \
    if (!(expr)) {                                                                                   \
      std::cerr << "[FAIL] " << __FILE__ << ":" << __LINE__ << " assertion failed: " #expr << "\n";  \
      std::abort();                                                                                  \
    }                                                                                                \
  } while (0)

using namespace TURTLE_SERVER;

static int ConnectLoopback(uint16_t port, int rcvbuf_bytes = 0) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  assert(fd >= 0);
  if (rcvbuf_bytes > 0) {
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf_bytes, sizeof(rcvbuf_bytes));
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  int rc = connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr));
  assert(rc == 0);
  return fd;
}

static void SendAll(int fd, const void *buf, size_t len) {
  const auto *p = static_cast<const uint8_t *>(buf);
  size_t off = 0;
  while (off < len) {
    ssize_t n = send(fd, p + off, len - off, MSG_NOSIGNAL);
    assert(n > 0);
    off += static_cast<size_t>(n);
  }
}

static void RecvExact(int fd, void *buf, size_t len) {
  auto *p = static_cast<uint8_t *>(buf);
  size_t off = 0;
  while (off < len) {
    ssize_t n = recv(fd, p + off, len - off, 0);
    assert(n > 0);
    off += static_cast<size_t>(n);
  }
}

static void TestBufferCursor() {
  Buffer b(64);
  std::string payload(10000, 'A');
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<char>('A' + (i % 26));
  }
  b.Append(payload);
  assert(b.Size() == 10000);
  size_t consumed = 0;
  while (b.Size() > 0) {
    size_t step = std::min<size_t>(333, b.Size());
    assert(std::memcmp(b.Data(), payload.data() + consumed, step) == 0);
    b.Consume(step);
    consumed += step;
  }
  assert(consumed == 10000 && b.Size() == 0);
  std::cout << "[PASS] TestBufferCursor (O(1) consume & compaction)\n";
}

static void TestTimerSameMsCollision() {
  Timer timer;
  int fired = 0;
  // Insert 200 timers with identical expiration delay (many share exact same ms timestamp)
  for (int i = 0; i < 200; ++i) {
    auto *t = timer.AddSingleTimer(20, [&fired]() { ++fired; });
    assert(t != nullptr);
  }
  assert(timer.TimerCount() == 200);
  std::this_thread::sleep_for(std::chrono::milliseconds(45));
  auto expired = timer.PruneExpiredTimer();
  assert(expired.size() == 200);
  for (auto &t : expired) {
    t->Run();
  }
  assert(fired == 200 && timer.TimerCount() == 0);
  std::cout << "[PASS] TestTimerSameMsCollision (200/200 timers fired, 0 lost)\n";
}

static void TestRefreshAndEviction() {
  const uint16_t port = 22181;
  std::atomic<int> closed_count{0};
  NetAddress addr("127.0.0.1", port);
  TurtleServer server(addr, 2, 250);  // 250ms idle timeout
  server
      .OnHandle([](Connection *conn) {
        auto [n, peer_closed] = conn->Recv();
        if (peer_closed) {
          conn->GetLooper()->DeleteConnectionIfId(conn->GetFd(), conn->GetConnId());
          return;
        }
        if (n > 0) {
          conn->SendData(conn->Read(), conn->GetReadBufferSize());
          conn->ClearReadBuffer();
        }
      })
      .OnClose([&closed_count](Connection *) { closed_count.fetch_add(1, std::memory_order_relaxed); });

  std::thread srv_thread([&server]() { server.Begin(); });
  std::this_thread::sleep_for(std::chrono::milliseconds(80));

  int fd = ConnectLoopback(port);
  // Keep refreshing connection 10 times every 60ms (total 600ms > 250ms timeout!)
  // Original Turtle had a UAF bug here because timers_mapping_.insert() failed silently.
  for (int i = 0; i < 10; ++i) {
    std::string msg = "ping_" + std::to_string(i);
    SendAll(fd, msg.data(), msg.size());
    std::string resp(msg.size(), '\0');
    RecvExact(fd, resp.data(), resp.size());
    assert(resp == msg);
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
  }
  assert(closed_count.load() == 0);

  // Now go silent > 250ms and verify timerfd evicts the idle connection
  std::this_thread::sleep_for(std::chrono::milliseconds(450));
  char tmp = 0;
  ssize_t r = recv(fd, &tmp, 1, 0);
  assert(r == 0 || (r == -1 && (errno == ECONNRESET)));
  close(fd);

  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  assert(closed_count.load() == 1);
  assert(server.TotalConnections() == 0);

  server.Stop();
  srv_thread.join();
  std::cout << "[PASS] TestRefreshAndEviction (10x refresh UAF-free + idle eviction verified)\n";
}

static void TestSlowConsumerBackpressureAndNonBlocking() {
  const uint16_t port = 22182;
  std::atomic<uint64_t> bp_pauses{0};
  std::atomic<uint64_t> bp_resumed{0};
  std::atomic<int> closed_count{0};
  NetAddress addr("127.0.0.1", port);
  // Single sub-reactor thread! Proves slow client NEVER blocks fast client on the same thread!
  TurtleServer server(addr, 1, 0);
  BackpressureConfig cfg;
  cfg.high_water_mark = 64 * 1024;    // 64 KB -> pause EPOLLIN
  cfg.low_water_mark = 16 * 1024;     // 16 KB -> resume EPOLLIN
  cfg.max_write_buffer = 512 * 1024;  // 512 KB hard cap -> auto disconnect
  server.SetBackpressureConfig(cfg);

  std::atomic<size_t> burst_bytes_queued{0};
  const std::string big_reply(64 * 1024, 'Z');  // 64 KB chunk
  server
      .OnHandle([&big_reply, &bp_pauses, &bp_resumed, &burst_bytes_queued](Connection *conn) {
        auto [n, peer_closed] = conn->Recv();
        if (peer_closed) {
          conn->GetLooper()->DeleteConnectionIfId(conn->GetFd(), conn->GetConnId());
          return;
        }
        if (n > 0) {
          std::string req = conn->ReadAsString();
          conn->ClearReadBuffer();
          if (req.find("BURST") != std::string::npos) {
            // Send chunks until high watermark triggers (without exceeding 512KB hard cap)
            for (int k = 0; k < 48; ++k) {
              if (!conn->SendData(big_reply.data(), big_reply.size())) {
                return;
              }
              burst_bytes_queued.fetch_add(big_reply.size(), std::memory_order_release);
              if (conn->IsReadPaused()) {
                bp_pauses.fetch_add(1, std::memory_order_relaxed);
                break;
              }
            }
          } else if (req.find("OVERFLOW") != std::string::npos) {
            // Keep pushing beyond hard limit (512KB) to verify OOM hard-cap disconnect
            for (int k = 0; k < 128; ++k) {
              if (!conn->SendData(big_reply.data(), big_reply.size())) {
                return;
              }
            }
          } else if (req.find("PING") != std::string::npos) {
            if (!conn->IsReadPaused()) {
              bp_resumed.fetch_add(1, std::memory_order_relaxed);
            }
            conn->SendData("OK", 2);
          } else {
            conn->SendData("OK", 2);
          }
        }
      })
      .OnClose([&closed_count](Connection *) { closed_count.fetch_add(1, std::memory_order_relaxed); });

  std::thread srv_thread([&server]() { server.Begin(); });
  std::this_thread::sleep_for(std::chrono::milliseconds(80));

  // 1) Slow client with bounded SO_RCVBUF (set before connect() so TCP window scale stays small)
  int slow_fd = ConnectLoopback(port, 16384);
  int fast_fd = ConnectLoopback(port);

  SendAll(slow_fd, "BURST", 5);
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  assert(bp_pauses.load() >= 1);

  // Fast client on the EXACT SAME single Sub-Reactor thread MUST stay responsive!
  for (int i = 0; i < 20; ++i) {
    SendAll(fast_fd, "FAST", 4);
    char ok[2] = {};
    RecvExact(fast_fd, ok, 2);
    assert(ok[0] == 'O' && ok[1] == 'K');
  }

  // Drain the EXACT number of bytes queued for slow_fd so server write_buffer drops to 0 and resumes EPOLLIN
  int big_rcv = 262144;
  setsockopt(slow_fd, SOL_SOCKET, SO_RCVBUF, &big_rcv, sizeof(big_rcv));
  const size_t expected_bytes = burst_bytes_queued.load(std::memory_order_acquire);
  assert(expected_bytes > 0);
  std::vector<char> drain_buf(65536);
  size_t drained = 0;
  struct timeval tv {};
  tv.tv_sec = 5;
  tv.tv_usec = 0;
  setsockopt(slow_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  while (drained < expected_bytes) {
    ssize_t r = recv(slow_fd, drain_buf.data(), std::min(drain_buf.size(), expected_bytes - drained), 0);
    assert(r > 0);
    drained += static_cast<size_t>(r);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(30));

  // Send PING on recovered slow_fd -> MUST get "OK" back (proves EPOLLIN resumed!)
  SendAll(slow_fd, "PING", 4);
  char ok2[2] = {};
  RecvExact(slow_fd, ok2, 2);
  assert(ok2[0] == 'O' && ok2[1] == 'K' && bp_resumed.load() >= 1);

  // 2) Stalled client that triggers 512KB max_write_buffer hard cap -> server disconnects it
  int oom_fd = ConnectLoopback(port, 16384);
  int closed_before = closed_count.load();
  SendAll(oom_fd, "OVERFLOW", 8);
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  assert(closed_count.load() == closed_before + 1);

  close(oom_fd);
  close(slow_fd);
  close(fast_fd);
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  assert(server.TotalConnections() == 0);

  server.Stop();
  srv_thread.join();
  std::cout << "[PASS] TestSlowConsumerBackpressureAndNonBlocking (bp_pauses=" << bp_pauses.load()
            << ", bp_resumed=" << bp_resumed.load() << ", oom_hard_cap_evicted=1, fast_client=20/20 OK)\n";
}

static void TestConcurrentEchoAndGracefulStop() {
  const uint16_t port = 22183;
  NetAddress addr("127.0.0.1", port);
  TurtleServer server(addr, 4, 5000);
  server.OnHandle([](Connection *conn) {
    auto [n, peer_closed] = conn->Recv();
    if (peer_closed) {
      conn->GetLooper()->DeleteConnectionIfId(conn->GetFd(), conn->GetConnId());
      return;
    }
    if (n > 0) {
      conn->SendData(conn->Read(), conn->GetReadBufferSize());
      conn->ClearReadBuffer();
    }
  });

  std::thread srv_thread([&server]() { server.Begin(); });
  std::this_thread::sleep_for(std::chrono::milliseconds(80));

  constexpr int kClients = 64;
  std::vector<std::thread> clients;
  clients.reserve(kClients);
  for (int c = 0; c < kClients; ++c) {
    clients.emplace_back([c, port]() {
      int fd = ConnectLoopback(port);
      for (int i = 0; i < 20; ++i) {
        std::string payload = "client_" + std::to_string(c) + "_msg_" + std::to_string(i);
        SendAll(fd, payload.data(), payload.size());
        std::string resp(payload.size(), '\0');
        RecvExact(fd, resp.data(), resp.size());
        assert(resp == payload);
      }
      close(fd);
    });
  }
  for (auto &t : clients) {
    t.join();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  assert(server.TotalConnections() == 0);

  server.Stop();
  srv_thread.join();
  std::cout << "[PASS] TestConcurrentEchoAndGracefulStop (64 concurrent clients x 20 msgs, 0 remaining conns)\n";
}

int main() {
  TestBufferCursor();
  TestTimerSameMsCollision();
  TestRefreshAndEviction();
  TestSlowConsumerBackpressureAndNonBlocking();
  TestConcurrentEchoAndGracefulStop();
  std::cout << "ALL_CORE_REGRESSION_TESTS_PASSED\n";
  return 0;
}
