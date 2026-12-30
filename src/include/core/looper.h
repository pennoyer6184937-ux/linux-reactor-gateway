/**
 * @file looper.h
 * Single-threaded event loop ("One Loop Per Thread") with eventfd cross-thread wakeup,
 * deferred safe connection destruction, and collision-free timerfd timeout eviction.
 */

#ifndef SRC_INCLUDE_CORE_LOOPER_H_
#define SRC_INCLUDE_CORE_LOOPER_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>  // NOLINT
#include <thread>  // NOLINT
#include <vector>

#include "core/timer.h"
#include "core/utils.h"

namespace TURTLE_SERVER {

static constexpr int TIMEOUT = 1000;
static constexpr uint64_t INACTIVE_TIMEOUT = 15000;

class Poller;
class Connection;

class Looper {
 public:
  explicit Looper(uint64_t timer_expiration = 0);
  ~Looper();

  NON_COPYABLE(Looper);

  void Loop();

  void AddAcceptor(Connection *acceptor_conn);
  void AddConnection(std::unique_ptr<Connection> new_conn);
  void UpdateConnection(Connection *conn);

  auto RefreshConnection(int fd) noexcept -> bool;
  auto DeleteConnection(int fd) noexcept -> bool;
  auto DeleteConnectionIfId(int fd, uint64_t conn_id) noexcept -> bool;
  void TriggerReadIfAlive(int fd, uint64_t conn_id);

  // Cross-thread safe task dispatch via eventfd
  void RunInLoop(std::function<void()> fn);
  void QueueInLoop(std::function<void()> fn);
  auto IsInLoopThread() const noexcept -> bool;

  void SetExit() noexcept;
  auto ConnectionCount() const noexcept -> size_t;

 private:
  void Wakeup() noexcept;
  void HandleWakeup();
  void DoPendingFunctors();
  void AddConnectionInLoop(std::unique_ptr<Connection> new_conn);
  auto RefreshConnectionInLoop(int fd) noexcept -> bool;
  auto DeleteConnectionInLoop(int fd, uint64_t expected_conn_id, bool check_id) noexcept -> bool;

  std::unique_ptr<Poller> poller_;
  int wakeup_fd_{-1};
  std::unique_ptr<Connection> wakeup_conn_;

  std::atomic<bool> exit_{false};
  std::atomic<bool> loop_started_{false};
  std::thread::id loop_thread_id_{};

  std::mutex pending_mtx_;
  std::vector<std::function<void()>> pending_functors_;

  // Accessed strictly on loop thread once Loop() starts
  std::map<int, std::unique_ptr<Connection>> connections_;
  std::map<int, Timer::SingleTimer *> timers_mapping_;
  std::vector<std::unique_ptr<Connection>> pending_deletes_;
  std::atomic<size_t> conn_count_{0};

  Timer timer_{};
  bool use_timer_{false};
  uint64_t timer_expiration_{0};
};
}  // namespace TURTLE_SERVER
#endif  // SRC_INCLUDE_CORE_LOOPER_H_
