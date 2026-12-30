/**
 * @file poller.h
 * Linux epoll wrapper supporting ADD/MOD/DEL, dynamic event array growth, and EINTR handling.
 */
#ifndef SRC_INCLUDE_CORE_POLLER_H_
#define SRC_INCLUDE_CORE_POLLER_H_

#ifdef OS_LINUX
#include <sys/epoll.h>
#elif OS_MAC
#include <sys/event.h>
#endif

#include <cstdint>
#include <vector>

#include "core/utils.h"

namespace TURTLE_SERVER {

static constexpr int DEFAULT_EVENTS_LISTENED = 1024;

#ifdef OS_LINUX
static constexpr uint32_t POLL_ADD = EPOLL_CTL_ADD;
static constexpr uint32_t POLL_READ = EPOLLIN;
static constexpr uint32_t POLL_WRITE = EPOLLOUT;
static constexpr uint32_t POLL_ET = EPOLLET;
static constexpr uint32_t POLL_RDHUP = EPOLLRDHUP;
#elif OS_MAC
static constexpr uint32_t POLL_ADD = EVFILT_READ;
static constexpr uint32_t POLL_READ = EV_ADD;
static constexpr uint32_t POLL_WRITE = 0;
static constexpr uint32_t POLL_ET = EV_CLEAR;
static constexpr uint32_t POLL_RDHUP = 0;
#endif

class Connection;

class Poller {
 public:
  explicit Poller(uint64_t poll_size = DEFAULT_EVENTS_LISTENED);
  ~Poller();

  NON_COPYABLE(Poller);

  void AddConnection(Connection *conn);
  void UpdateConnection(Connection *conn);
  void RemoveConnection(Connection *conn) noexcept;

  // timeout in milliseconds; EINTR returns empty without aborting process
  auto Poll(int timeout = -1) -> std::vector<Connection *>;

  auto GetPollSize() const noexcept -> uint64_t;

 private:
  int poll_fd_{-1};
#ifdef OS_LINUX
  std::vector<struct epoll_event> poll_events_;
#elif OS_MAC
  std::vector<struct kevent> poll_events_;
#endif
};
}  // namespace TURTLE_SERVER
#endif  // SRC_INCLUDE_CORE_POLLER_H_
