/**
 * @file looper.cpp
 * Single-threaded event loop with eventfd cross-thread wakeup, deferred safe connection
 * destruction, FD-reuse protection (conn_id), and RefreshConnection UAF fix.
 */

#include "core/looper.h"

#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <utility>

#include "core/connection.h"
#include "core/poller.h"
#include "core/socket.h"
#include "log/logger.h"

namespace TURTLE_SERVER {

Looper::Looper(uint64_t timer_expiration)
    : poller_(std::make_unique<Poller>()),
      wakeup_fd_(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)),
      use_timer_(timer_expiration != 0),
      timer_expiration_(timer_expiration) {
  if (wakeup_fd_ < 0) {
    LOG_FATAL("Looper(): eventfd() failed");
    exit(EXIT_FAILURE);
  }
  wakeup_conn_ = std::make_unique<Connection>(std::make_unique<Socket>(wakeup_fd_));
  wakeup_conn_->SetEvents(POLL_READ | POLL_ET);
  wakeup_conn_->SetCallback([this](Connection *) { HandleWakeup(); });
  poller_->AddConnection(wakeup_conn_.get());

  if (use_timer_) {
    poller_->AddConnection(timer_.GetTimerConnection());
  }
}

Looper::~Looper() {
  connections_.clear();
  timers_mapping_.clear();
  pending_deletes_.clear();
}

void Looper::Loop() {
  loop_thread_id_ = std::this_thread::get_id();
  loop_started_.store(true, std::memory_order_release);

  // Execute any connections/tasks queued before Loop() entered epoll_wait
  DoPendingFunctors();

  while (!exit_.load(std::memory_order_acquire)) {
    auto ready_connections = poller_->Poll(TIMEOUT);
    Connection *timer_conn = nullptr;
    for (auto *conn : ready_connections) {
      if (conn == timer_.GetTimerConnection()) {
        timer_conn = conn;
        continue;
      }
      if (conn == wakeup_conn_.get()) {
        HandleWakeup();
        continue;
      }
      if (!conn->IsClosed()) {
        conn->HandleEvent();
      }
    }
    if (timer_conn != nullptr) {
      timer_conn->HandleEvent();
    }
    DoPendingFunctors();
    pending_deletes_.clear();
  }
  DoPendingFunctors();
  pending_deletes_.clear();
}

auto Looper::IsInLoopThread() const noexcept -> bool {
  return loop_started_.load(std::memory_order_acquire) && std::this_thread::get_id() == loop_thread_id_;
}

void Looper::Wakeup() noexcept {
  uint64_t one = 1;
  ssize_t n = write(wakeup_fd_, &one, sizeof(one));
  (void)n;
}

void Looper::HandleWakeup() {
  uint64_t cnt = 0;
  while (true) {
    ssize_t n = read(wakeup_fd_, &cnt, sizeof(cnt));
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
}

void Looper::RunInLoop(std::function<void()> fn) {
  if (IsInLoopThread()) {
    fn();
  } else {
    QueueInLoop(std::move(fn));
  }
}

void Looper::QueueInLoop(std::function<void()> fn) {
  {
    std::lock_guard<std::mutex> lock(pending_mtx_);
    pending_functors_.push_back(std::move(fn));
  }
  Wakeup();
}

void Looper::DoPendingFunctors() {
  std::vector<std::function<void()>> functors;
  {
    std::lock_guard<std::mutex> lock(pending_mtx_);
    functors.swap(pending_functors_);
  }
  for (auto &fn : functors) {
    if (fn) {
      fn();
    }
  }
}

void Looper::AddAcceptor(Connection *acceptor_conn) { poller_->AddConnection(acceptor_conn); }

void Looper::AddConnection(std::unique_ptr<Connection> new_conn) {
  if (IsInLoopThread()) {
    AddConnectionInLoop(std::move(new_conn));
    return;
  }
  // Wrap unique_ptr in shared_ptr so std::function stays copyable (C++17)
  auto shared_conn = std::make_shared<std::unique_ptr<Connection>>(std::move(new_conn));
  QueueInLoop([this, shared_conn]() mutable {
    if (*shared_conn) {
      AddConnectionInLoop(std::move(*shared_conn));
    }
  });
}

void Looper::AddConnectionInLoop(std::unique_ptr<Connection> new_conn) {
  int fd = new_conn->GetFd();
  uint64_t cid = new_conn->GetConnId();
  new_conn->SetLooper(this);
  poller_->AddConnection(new_conn.get());
  connections_[fd] = std::move(new_conn);
  conn_count_.store(connections_.size(), std::memory_order_release);

  if (use_timer_) {
    auto *single_timer = timer_.AddSingleTimer(timer_expiration_, [this, fd, cid]() {
      LOG_INFO("client fd=" + std::to_string(fd) + " cid=" + std::to_string(cid) + " expired, evicting");
      DeleteConnectionInLoop(fd, cid, true);
    });
    timers_mapping_[fd] = single_timer;
  }
}

void Looper::UpdateConnection(Connection *conn) {
  if (conn == nullptr) {
    return;
  }
  if (IsInLoopThread()) {
    poller_->UpdateConnection(conn);
  } else {
    int fd = conn->GetFd();
    uint64_t cid = conn->GetConnId();
    QueueInLoop([this, fd, cid]() {
      auto it = connections_.find(fd);
      if (it != connections_.end() && it->second->GetConnId() == cid && !it->second->IsClosed()) {
        poller_->UpdateConnection(it->second.get());
      }
    });
  }
}

auto Looper::RefreshConnection(int fd) noexcept -> bool {
  if (!use_timer_) {
    return false;
  }
  if (IsInLoopThread()) {
    return RefreshConnectionInLoop(fd);
  }
  QueueInLoop([this, fd]() { RefreshConnectionInLoop(fd); });
  return true;
}

auto Looper::RefreshConnectionInLoop(int fd) noexcept -> bool {
  if (!use_timer_) {
    return false;
  }
  auto it = timers_mapping_.find(fd);
  if (it != timers_mapping_.end()) {
    auto *new_timer = timer_.RefreshSingleTimer(it->second, timer_expiration_);
    if (new_timer != nullptr) {
      // BUGFIX: overwrite existing pointer instead of std::map::insert() which silently fails on duplicate keys!
      it->second = new_timer;
      return true;
    }
  }
  return false;
}

auto Looper::DeleteConnection(int fd) noexcept -> bool {
  if (IsInLoopThread()) {
    return DeleteConnectionInLoop(fd, 0, false);
  }
  QueueInLoop([this, fd]() { DeleteConnectionInLoop(fd, 0, false); });
  return true;
}

auto Looper::DeleteConnectionIfId(int fd, uint64_t conn_id) noexcept -> bool {
  if (IsInLoopThread()) {
    return DeleteConnectionInLoop(fd, conn_id, true);
  }
  QueueInLoop([this, fd, conn_id]() { DeleteConnectionInLoop(fd, conn_id, true); });
  return true;
}

auto Looper::DeleteConnectionInLoop(int fd, uint64_t expected_conn_id, bool check_id) noexcept -> bool {
  auto it = connections_.find(fd);
  if (it == connections_.end()) {
    return false;
  }
  if (check_id && it->second->GetConnId() != expected_conn_id) {
    // FD was already reused by a newer connection; ignore stale delete/timeout!
    return false;
  }
  auto conn = std::move(it->second);
  connections_.erase(it);
  conn_count_.store(connections_.size(), std::memory_order_release);

  conn->MarkClosed();
  conn->NotifyCloseOnce();
  poller_->RemoveConnection(conn.get());

  if (use_timer_) {
    auto timer_it = timers_mapping_.find(fd);
    if (timer_it != timers_mapping_.end()) {
      timer_.RemoveSingleTimer(timer_it->second);
      timers_mapping_.erase(timer_it);
    }
  }

  // Defer actual Connection & Socket destruction until the end of the current Loop() batch
  pending_deletes_.push_back(std::move(conn));
  return true;
}

void Looper::TriggerReadIfAlive(int fd, uint64_t conn_id) {
  auto it = connections_.find(fd);
  if (it != connections_.end() && it->second->GetConnId() == conn_id && !it->second->IsClosed() &&
      !it->second->IsReadPaused()) {
    auto cb = it->second->GetCallback();
    if (cb) {
      cb();
    }
  }
}

void Looper::SetExit() noexcept {
  exit_.store(true, std::memory_order_release);
  Wakeup();
}

auto Looper::ConnectionCount() const noexcept -> size_t { return conn_count_.load(std::memory_order_acquire); }

}  // namespace TURTLE_SERVER
