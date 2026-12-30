/**
 * @file poller.cpp
 * Linux epoll implementation supporting ADD/MOD/DEL, dynamic growth, and EINTR resilience.
 */

#include "core/poller.h"

#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>

#include "core/connection.h"
#include "log/logger.h"

namespace TURTLE_SERVER {

#ifdef OS_LINUX
Poller::Poller(uint64_t poll_size) : poll_events_(poll_size > 0 ? poll_size : DEFAULT_EVENTS_LISTENED) {
  poll_fd_ = epoll_create1(EPOLL_CLOEXEC);
  if (poll_fd_ == -1) {
    perror("Poller: epoll_create1() error");
    exit(EXIT_FAILURE);
  }
}
#elif OS_MAC
Poller::Poller(uint64_t poll_size) : poll_events_(poll_size > 0 ? poll_size : DEFAULT_EVENTS_LISTENED) {
  poll_fd_ = kqueue();
  if (poll_fd_ == -1) {
    LOG_ERROR("Poller: kqueue() error");
    exit(EXIT_FAILURE);
  }
}
#endif

Poller::~Poller() {
  if (poll_fd_ != -1) {
    close(poll_fd_);
    poll_fd_ = -1;
  }
}

#ifdef OS_LINUX
void Poller::AddConnection(Connection *conn) {
  assert(conn != nullptr && conn->GetFd() != -1 && "cannot AddConnection() with an invalid fd");
  struct epoll_event event {};
  event.data.ptr = conn;
  event.events = conn->GetEvents();
  int ret_val = epoll_ctl(poll_fd_, EPOLL_CTL_ADD, conn->GetFd(), &event);
  if (ret_val == -1) {
    LOG_ERROR("Poller: epoll_ctl ADD failed fd=" + std::to_string(conn->GetFd()) +
              " errno=" + std::to_string(errno));
  }
}

void Poller::UpdateConnection(Connection *conn) {
  if (conn == nullptr || conn->GetFd() == -1) {
    return;
  }
  struct epoll_event event {};
  event.data.ptr = conn;
  event.events = conn->GetEvents();
  int ret_val = epoll_ctl(poll_fd_, EPOLL_CTL_MOD, conn->GetFd(), &event);
  if (ret_val == -1 && errno != ENOENT && errno != EBADF) {
    LOG_ERROR("Poller: epoll_ctl MOD failed fd=" + std::to_string(conn->GetFd()) +
              " errno=" + std::to_string(errno));
  }
}

void Poller::RemoveConnection(Connection *conn) noexcept {
  if (conn == nullptr || conn->GetFd() == -1) {
    return;
  }
  int ret_val = epoll_ctl(poll_fd_, EPOLL_CTL_DEL, conn->GetFd(), nullptr);
  if (ret_val == -1 && errno != ENOENT && errno != EBADF) {
    LOG_WARNING("Poller: epoll_ctl DEL failed fd=" + std::to_string(conn->GetFd()) +
                " errno=" + std::to_string(errno));
  }
}

auto Poller::Poll(int timeout) -> std::vector<Connection *> {
  std::vector<Connection *> events_happen;
  int ready = epoll_wait(poll_fd_, poll_events_.data(), static_cast<int>(poll_events_.size()), timeout);
  if (ready == -1) {
    if (errno == EINTR) {
      return events_happen;
    }
    LOG_ERROR("Poller: epoll_wait() error errno=" + std::to_string(errno));
    return events_happen;
  }
  events_happen.reserve(static_cast<size_t>(ready));
  for (int i = 0; i < ready; i++) {
    auto *ready_connection = reinterpret_cast<Connection *>(poll_events_[static_cast<size_t>(i)].data.ptr);
    ready_connection->SetRevents(poll_events_[static_cast<size_t>(i)].events);
    events_happen.emplace_back(ready_connection);
  }
  if (static_cast<size_t>(ready) == poll_events_.size() && poll_events_.size() < 65536) {
    poll_events_.resize(poll_events_.size() * 2);
  }
  return events_happen;
}
#endif

auto Poller::GetPollSize() const noexcept -> uint64_t { return poll_events_.size(); }
}  // namespace TURTLE_SERVER
