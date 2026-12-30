/**
 * @file timer.cpp
 * Monotonic timerfd + collision-free ordered timer queue (fixes clock jump,
 * same-ms key collision, and 0ms timerfd accidental disarm bugs).
 */

#include "core/timer.h"

#include <unistd.h>

#include <cerrno>
#include <chrono>  // NOLINT
#include <cstdlib>
#include <cstring>
#include <utility>

#include "core/connection.h"
#include "core/poller.h"
#include "core/socket.h"
#include "log/logger.h"

namespace TURTLE_SERVER {

static constexpr uint64_t MILLS_IN_SECOND = 1000;
static constexpr uint64_t NANOS_IN_MILL = 1000 * 1000;

auto NowSteadyMs() noexcept -> uint64_t {
  auto now = std::chrono::steady_clock::now();
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count());
}

auto NowSinceEpoch() noexcept -> uint64_t { return NowSteadyMs(); }

auto FromNow(uint64_t timestamp_ms) noexcept -> uint64_t {
  const uint64_t now = NowSteadyMs();
  return (timestamp_ms > now) ? (timestamp_ms - now) : 0;
}

auto FromNowInTimeSpec(uint64_t timestamp_ms) noexcept -> struct timespec {
  const uint64_t from_now_mills = FromNow(timestamp_ms);
  struct timespec ts {};
  if (from_now_mills == 0) {
    // CRITICAL: {0, 0} disarms timerfd! Use 1us to trigger immediately when already due.
    ts.tv_sec = 0;
    ts.tv_nsec = 1000;
    return ts;
  }
  ts.tv_sec = static_cast<time_t>(from_now_mills / MILLS_IN_SECOND);
  ts.tv_nsec = static_cast<int64_t>((from_now_mills % MILLS_IN_SECOND) * NANOS_IN_MILL);
  return ts;
}

void ResetTimerFd(int timer_fd, struct timespec ts) {
  struct itimerspec new_value {};
  new_value.it_value = ts;
  int ret = timerfd_settime(timer_fd, 0, &new_value, nullptr);
  if (ret < 0) {
    LOG_ERROR("ResetTimerFd(): timerfd_settime failed errno=" + std::to_string(errno));
  }
}

/* ---------- SingleTimer ------------ */
Timer::SingleTimer::SingleTimer(uint64_t id, uint64_t expire_from_now_ms, std::function<void()> callback) noexcept
    : id_(id), expire_time_(NowSteadyMs() + expire_from_now_ms), callback_(std::move(callback)) {}

auto Timer::SingleTimer::GetId() const noexcept -> uint64_t { return id_; }

auto Timer::SingleTimer::WhenExpire() const noexcept -> uint64_t { return expire_time_; }

auto Timer::SingleTimer::Expired(uint64_t now_ms) const noexcept -> bool { return now_ms >= expire_time_; }

auto Timer::SingleTimer::Expired() const noexcept -> bool { return Expired(NowSteadyMs()); }

void Timer::SingleTimer::Run() noexcept {
  if (callback_) {
    callback_();
  }
}

auto Timer::SingleTimer::GetCallback() const noexcept -> const std::function<void()> & { return callback_; }

/* ------------ Timer --------------- */
Timer::Timer() : timer_fd_(timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC)) {
  if (timer_fd_ < 0) {
    LOG_FATAL("Timer(): timerfd_create fails");
    exit(EXIT_FAILURE);
  }
  timer_conn_ = std::make_unique<Connection>(std::make_unique<Socket>(timer_fd_));
  timer_conn_->SetEvents(POLL_READ | POLL_ET);
  timer_conn_->SetCallback([this](Connection *) { HandleRead(); });
}

auto Timer::GetTimerConnection() -> Connection * { return timer_conn_.get(); }

auto Timer::GetTimerFd() const noexcept -> int { return timer_fd_; }

void Timer::ArmNextLocked() noexcept {
  const uint64_t new_next_expire = NextExpireTime();
  if (new_next_expire == 0) {
    if (next_expire_ != 0) {
      next_expire_ = 0;
      struct timespec disarm {};  // {0, 0} disarms when queue is empty
      ResetTimerFd(timer_fd_, disarm);
    }
    return;
  }
  if (new_next_expire != next_expire_) {
    next_expire_ = new_next_expire;
    ResetTimerFd(timer_fd_, FromNowInTimeSpec(new_next_expire));
  }
}

auto Timer::AddSingleTimer(uint64_t expire_from_now_ms, std::function<void()> callback) noexcept
    -> Timer::SingleTimer * {
  auto new_timer = std::make_unique<SingleTimer>(next_id_++, expire_from_now_ms, std::move(callback));
  auto *raw_timer = new_timer.get();
  timer_queue_.emplace(raw_timer, std::move(new_timer));
  ArmNextLocked();
  return raw_timer;
}

auto Timer::RemoveSingleTimer(Timer::SingleTimer *single_timer) noexcept -> bool {
  if (single_timer == nullptr) {
    return false;
  }
  auto it = timer_queue_.find(single_timer);
  if (it != timer_queue_.end()) {
    timer_queue_.erase(it);
    ArmNextLocked();
    return true;
  }
  return false;
}

auto Timer::RefreshSingleTimer(Timer::SingleTimer *single_timer, uint64_t expire_from_now_ms) noexcept
    -> Timer::SingleTimer * {
  if (single_timer == nullptr) {
    return nullptr;
  }
  auto it = timer_queue_.find(single_timer);
  if (it == timer_queue_.end()) {
    return nullptr;
  }
  auto cb = it->first->GetCallback();
  timer_queue_.erase(it);
  auto new_timer = std::make_unique<SingleTimer>(next_id_++, expire_from_now_ms, std::move(cb));
  auto *raw_new_timer = new_timer.get();
  timer_queue_.emplace(raw_new_timer, std::move(new_timer));
  ArmNextLocked();
  return raw_new_timer;
}

auto Timer::NextExpireTime() const noexcept -> uint64_t {
  if (timer_queue_.empty()) {
    return 0;
  }
  return timer_queue_.begin()->first->WhenExpire();
}

auto Timer::TimerCount() const noexcept -> size_t { return timer_queue_.size(); }

auto Timer::PruneExpiredTimer() noexcept -> std::vector<std::unique_ptr<SingleTimer>> {
  std::vector<std::unique_ptr<SingleTimer>> expired;
  const uint64_t now_ms = NowSteadyMs();
  auto it = timer_queue_.begin();
  while (it != timer_queue_.end() && it->first->Expired(now_ms)) {
    expired.push_back(std::move(it->second));
    it = timer_queue_.erase(it);
  }
  // Always re-arm next timerfd after a timer firing (even if timestamp equals old next_expire_)
  next_expire_ = 0;
  ArmNextLocked();
  return expired;
}

void Timer::HandleRead() {
  uint64_t expired_count = 0;
  while (true) {
    ssize_t n = read(timer_fd_, &expired_count, sizeof(expired_count));
    if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      break;
    }
    if (n == -1 && errno == EINTR) {
      continue;
    }
    if (n <= 0) {
      break;
    }
  }
  auto expired_timers = PruneExpiredTimer();
  for (const auto &single_expired : expired_timers) {
    single_expired->Run();
  }
}

auto Timer::SingleTimerComparator::operator()(const SingleTimer *lhs, const SingleTimer *rhs) const noexcept -> bool {
  if (lhs->WhenExpire() != rhs->WhenExpire()) {
    return lhs->WhenExpire() < rhs->WhenExpire();
  }
  return lhs->GetId() < rhs->GetId();
}

}  // namespace TURTLE_SERVER
