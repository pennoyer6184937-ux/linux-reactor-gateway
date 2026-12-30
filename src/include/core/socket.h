/**
 * @file socket.h
 * RAII TCP socket wrapper supporting non-blocking I/O, accept4, and TCP_NODELAY.
 */

#ifndef SRC_INCLUDE_CORE_SOCKET_H_
#define SRC_INCLUDE_CORE_SOCKET_H_

#include "core/utils.h"

namespace TURTLE_SERVER {

class NetAddress;
enum class Protocol;

class Socket {
 public:
  Socket() noexcept = default;
  explicit Socket(int fd) noexcept;

  NON_COPYABLE(Socket);

  Socket(Socket &&other) noexcept;
  auto operator=(Socket &&other) noexcept -> Socket &;

  ~Socket();

  auto GetFd() const noexcept -> int;

  void Connect(NetAddress &server_address);  // NOLINT
  void Bind(NetAddress &server_address, bool set_reusable = true);  // NOLINT
  void Listen();
  auto Accept(NetAddress &client_address) -> int;  // NOLINT

  void SetReusable();
  void SetNonBlocking();
  void SetTcpNoDelay(bool on = true);
  auto GetAttrs() -> int;

 private:
  void CreateByProtocol(Protocol protocol);

  int fd_{-1};
};
}  // namespace TURTLE_SERVER
#endif  // SRC_INCLUDE_CORE_SOCKET_H_
