/**
 * @file acceptor.cpp
 * Main-Reactor acceptor: batch non-blocking accept4, TCP_NODELAY, monotonic conn_id,
 * and deterministic round-robin dispatch to Sub-Reactors via eventfd.
 */
#include "core/acceptor.h"

#include <cerrno>
#include <utility>

#include "core/connection.h"
#include "core/looper.h"
#include "core/net_address.h"
#include "core/poller.h"
#include "core/socket.h"
#include "log/logger.h"

namespace TURTLE_SERVER {

static constexpr int MAX_ACCEPT_PER_ROUND = 64;

Acceptor::Acceptor(Looper *listener, std::vector<Looper *> reactors, NetAddress server_address)
    : reactors_(std::move(reactors)) {
  auto acceptor_sock = std::make_unique<Socket>();
  acceptor_sock->Bind(server_address, true);
  acceptor_sock->SetNonBlocking();
  acceptor_sock->Listen();
  acceptor_conn = std::make_unique<Connection>(std::move(acceptor_sock));
  acceptor_conn->SetEvents(POLL_READ);  // LT for listener
  acceptor_conn->SetLooper(listener);
  listener->AddAcceptor(acceptor_conn.get());
  SetCustomAcceptCallback([](Connection *) {});
  SetCustomHandleCallback([](Connection *) {});
}

void Acceptor::BaseAcceptCallback(Connection *server_conn) {
  for (int accepted = 0; accepted < MAX_ACCEPT_PER_ROUND; ++accepted) {
    NetAddress client_address;
    int accept_fd = server_conn->GetSocket()->Accept(client_address);
    if (accept_fd == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        break;
      }
      if (errno == EINTR) {
        continue;
      }
      break;
    }
    auto client_sock = std::make_unique<Socket>(accept_fd);
    client_sock->SetNonBlocking();
    client_sock->SetTcpNoDelay(true);
    const uint64_t cid = next_conn_id_.fetch_add(1, std::memory_order_relaxed);
    auto client_connection = std::make_unique<Connection>(std::move(client_sock), cid);
    client_connection->SetEvents(POLL_READ | POLL_ET | POLL_RDHUP);
    client_connection->SetBackpressureConfig(bp_cfg_);
    client_connection->SetCallback(GetCustomHandleCallback());
    if (custom_close_callback_) {
      client_connection->SetCloseCallback(custom_close_callback_);
    }

    const size_t idx = next_reactor_idx_++ % reactors_.size();
    LOG_INFO("new client fd=" + std::to_string(client_connection->GetFd()) + " cid=" + std::to_string(cid) +
             " -> reactor " + std::to_string(idx));
    client_connection->SetLooper(reactors_[idx]);
    if (custom_accept_callback_) {
      custom_accept_callback_(client_connection.get());
    }
    reactors_[idx]->AddConnection(std::move(client_connection));
  }
}

void Acceptor::BaseHandleCallback(Connection *client_conn) {
  int fd = client_conn->GetFd();
  if (client_conn->GetLooper() != nullptr) {
    client_conn->GetLooper()->RefreshConnection(fd);
  }
}

void Acceptor::SetCustomAcceptCallback(std::function<void(Connection *)> custom_accept_callback) {
  custom_accept_callback_ = std::move(custom_accept_callback);
  acceptor_conn->SetCallback([this](Connection *server_conn) { BaseAcceptCallback(server_conn); });
}

void Acceptor::SetCustomHandleCallback(std::function<void(Connection *)> custom_handle_callback) {
  custom_handle_callback_ = [this, callback = std::move(custom_handle_callback)](Connection *client_conn) {
    BaseHandleCallback(client_conn);
    if (callback) {
      callback(client_conn);
    }
  };
}

void Acceptor::SetCustomCloseCallback(std::function<void(Connection *)> custom_close_callback) {
  custom_close_callback_ = std::move(custom_close_callback);
}

void Acceptor::SetBackpressureConfig(BackpressureConfig cfg) noexcept { bp_cfg_ = cfg; }

auto Acceptor::GetCustomAcceptCallback() const noexcept -> std::function<void(Connection *)> {
  return custom_accept_callback_;
}

auto Acceptor::GetCustomHandleCallback() const noexcept -> std::function<void(Connection *)> {
  return custom_handle_callback_;
}

auto Acceptor::GetAcceptorConnection() noexcept -> Connection * { return acceptor_conn.get(); }

}  // namespace TURTLE_SERVER
