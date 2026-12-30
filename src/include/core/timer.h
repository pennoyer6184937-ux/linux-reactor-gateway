/**
 * @file timer.h
 * Monotonic timerfd + ordered timer queue with unique timer IDs (collision-free).
 */

#ifndef SRC_INCLUDE_CORE_TIMER_H_
#define SRC_INCLUDE_CORE_TIMER_H_

#include <sys/timerfd.h>

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <vector>

#include "core/utils.h"

namespace TURTLE_SERVER {

class Connection;

// Monotonic milliseconds (CLOCK_MONOTONIC / steady_clock — immune to NTP wall-clock jumps)
auto NowSteadyMs() noexcept -> uint64_t;
auto NowSinceEpoch() noexcept -> uint64_t;
auto FromNow(uint64_t timestamp_ms) noexcept -> uint64_t;
auto FromNowInTimeSpec(uint64_t timestamp_ms) noexcept -> struct timespec;
void ResetTimerFd(int timer_fd, struct timespec ts);

/**
 * Single-threaded timer owned exclusively by one Looper.
 */
class Timer {
 public:
  class SingleTimer {
   public:
    SingleTimer(uint64_t id, uint64_t expire_from_now_ms, std::function<void()> callback) noexcept;

    auto GetId() const noexcept -> uint64_t;
    auto WhenExpire() const noexcept -> uint64_t;
    auto Expired(uint64_t now_ms) const noexcept -> bool;
    auto Expired() const noexcept -> bool;
    void Run() noexcept;
    auto GetCallback() const noexcept -> const std::function<void()> &;

   private:
    uint64_t id_;
    uint64_t expire_time_;
    std::function<void()> callback_{nullptr};
  };

  Timer();
  ~Timer() = default;
  NON_COPYABLE(Timer);

  auto GetTimerConnection() -> Connection *;
  auto GetTimerFd() const noexcept -> int;

  auto AddSingleTimer(uint64_t expire_from_now_ms, std::function<void()> callback) noexcept -> SingleTimer *;
  auto RemoveSingleTimer(SingleTimer *single_timer) noexcept -> bool;
  auto RefreshSingleTimer(SingleTimer *single_timer, uint64_t expire_from_now_ms) noexcept -> SingleTimer *;

  auto NextExpireTime() const noexcept -> uint64_t;
  auto TimerCount() const noexcept -> size_t;
  auto PruneExpiredTimer() noexcept -> std::vector<std::unique_ptr<SingleTimer>>;

 private:
  struct SingleTimerComparator {
    auto operator()(const SingleTimer *lhs, const SingleTimer *rhs) const noexcept -> bool;
  };

  void ArmNextLocked() noexcept;
  void HandleRead();

  int timer_fd_{-1};
  uint64_t next_id_{1};
  uint64_t next_expire_{0};
  std::unique_ptr<Connection> timer_conn_;
  std::map<SingleTimer *, std::unique_ptr<SingleTimer>, SingleTimerComparator> timer_queue_;
};

}  // namespace TURTLE_SERVER

#endif  // SRC_INCLUDE_CORE_TIMER_H_
