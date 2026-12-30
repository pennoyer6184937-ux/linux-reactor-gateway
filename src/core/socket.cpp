/**
 * @file socket.cpp
 * RAII TCP socket implementation using SOMAXCONN, accept4(SOCK_NONBLOCK|SOCK_CLOEXEC), and TCP_NODELAY.
 */
#include "core/socket.h"

#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <stdexcept>
#include <utility>

#include "core/net_address.h"
#include "log/logger.h"

namespace TURTLE_SERVER {

static constexpr int BACK_LOG = SOMAXCONN;

Socket::Socket(int fd) noexcept : fd_(fd) {}

Socket::Socket(Socket &&other) noexcept {
  fd_ = other.fd_;
  other.fd_ = -1;
}

auto Socket::operator=(Socket &&other) noexcept -> Socket & {
  if (this != &other) {
    if (fd_ != -1) {
      close(fd_);
    }
    fd_ = other.fd_;
    other.fd_ = -1;
  }
  return *this;
}

Socket::~Socket() {
  if (fd_ != -1) {
    close(fd_);
    fd_ = -1;
  }
}

auto Socket::GetFd() const noexcept -> int { return fd_; }

void Socket::Connect(NetAddress &server_address) {
  if (fd_ == -1) {
    CreateByProtocol(server_address.GetProtocol());
  }
  if (connect(fd_, server_address.YieldAddr(), *server_address.YieldAddrLen()) == -1) {
    LOG_ERROR("Socket: Connect() error");
    throw std::logic_error("Socket: Connect() error");
  }
}

void Socket::Bind(NetAddress &server_address, bool set_reusable) {
  if (fd_ == -1) {
    CreateByProtocol(server_address.GetProtocol());
  }
  if (set_reusable) {
    SetReusable();
  }
  if (bind(fd_, server_address.YieldAddr(), *server_address.YieldAddrLen()) == -1) {
    LOG_ERROR("Socket: Bind() error");
    throw std::logic_error("Socket: Bind() error");
  }
}

void Socket::Listen() {
  assert(fd_ != -1 && "cannot Listen() with an invalid fd");
  if (listen(fd_, BACK_LOG) == -1) {
    LOG_ERROR("Socket: Listen() error");
    throw std::logic_error("Socket: Listen() error");
  }
}

auto Socket::Accept(NetAddress &client_address) -> int {
  assert(fd_ != -1 && "cannot Accept() with an invalid fd");
#ifdef OS_LINUX
  int client_fd = accept4(fd_, client_address.YieldAddr(), client_address.YieldAddrLen(),
                          SOCK_NONBLOCK | SOCK_CLOEXEC);
#else
  int client_fd = accept(fd_, client_address.YieldAddr(), client_address.YieldAddrLen());
#endif
  if (client_fd == -1 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
    LOG_WARNING("Socket: Accept() error errno=" + std::to_string(errno));
  }
  return client_fd;
}

void Socket::SetReusable() {
  assert(fd_ != -1 && "cannot SetReusable() with an invalid fd");
  int yes = 1;
  if (setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes) == -1 ||
      setsockopt(fd_, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof yes) == -1) {
    LOG_ERROR("Socket: SetReusable() error");
    throw std::logic_error("Socket: SetReusable() error");
  }
}

void Socket::SetNonBlocking() {
  assert(fd_ != -1 && "cannot SetNonBlocking() with an invalid fd");
  int flags = fcntl(fd_, F_GETFL, 0);
  if (flags == -1 || fcntl(fd_, F_SETFL, flags | O_NONBLOCK) == -1) {
    LOG_ERROR("Socket: SetNonBlocking() error");
    throw std::logic_error("Socket: SetNonBlocking() error");
  }
}

void Socket::SetTcpNoDelay(bool on) {
  assert(fd_ != -1 && "cannot SetTcpNoDelay() with an invalid fd");
  int opt = on ? 1 : 0;
  if (setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt)) == -1) {
    LOG_WARNING("Socket: SetTcpNoDelay() failed");
  }
}

auto Socket::GetAttrs() -> int {
  assert(fd_ != -1 && "cannot GetAttrs() with an invalid fd");
  return fcntl(fd_, F_GETFL, 0);
}

void Socket::CreateByProtocol(Protocol protocol) {
  int flags = SOCK_STREAM;
#ifdef OS_LINUX
  flags |= SOCK_CLOEXEC;
#endif
  if (protocol == Protocol::Ipv4) {
    fd_ = socket(AF_INET, flags, 0);
  } else {
    fd_ = socket(AF_INET6, flags, 0);
  }
  if (fd_ == -1) {
    LOG_ERROR("Socket: socket() error");
    throw std::logic_error("Socket: socket() error");
  }
}
}  // namespace TURTLE_SERVER
