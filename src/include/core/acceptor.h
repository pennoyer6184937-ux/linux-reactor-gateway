/**
 * @file acceptor.h
 * Main-Reactor acceptor with non-blocking batch accept, TCP_NODELAY, and round-robin dispatch.
 */
#ifndef SRC_INCLUDE_CORE_ACCEPTOR_H_
#define SRC_INCLUDE_CORE_ACCEPTOR_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "core/connection.h"
#include "core/utils.h"

namespace TURTLE_SERVER {

class NetAddress;
class Looper;

class Acceptor {
 public:
  Acceptor(Looper *listener, std::vector<Looper *> reactors, NetAddress server_address);
  ~Acceptor() = default;

  NON_COPYABLE(Acceptor);

  void BaseAcceptCallback(Connection *server_conn);
  void BaseHandleCallback(Connection *client_conn);

  void SetCustomAcceptCallback(std::function<void(Connection *)> custom_accept_callback);
  void SetCustomHandleCallback(std::function<void(Connection *)> custom_handle_callback);
  void SetCustomCloseCallback(std::function<void(Connection *)> custom_close_callback);
  void SetBackpressureConfig(BackpressureConfig cfg) noexcept;

  auto GetCustomAcceptCallback() const noexcept -> std::function<void(Connection *)>;
  auto GetCustomHandleCallback() const noexcept -> std::function<void(Connection *)>;
  auto GetAcceptorConnection() noexcept -> Connection *;

 private:
  std::vector<Looper *> reactors_;
  std::unique_ptr<Connection> acceptor_conn;
  std::function<void(Connection *)> custom_accept_callback_{};
  std::function<void(Connection *)> custom_handle_callback_{};
  std::function<void(Connection *)> custom_close_callback_{};
  BackpressureConfig bp_cfg_{};
  size_t next_reactor_idx_{0};
  std::atomic<uint64_t> next_conn_id_{1};
};

}  // namespace TURTLE_SERVER

#endif  // SRC_INCLUDE_CORE_ACCEPTOR_H_
