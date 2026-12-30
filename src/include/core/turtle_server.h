/**
 * @file turtle_server.h
 * Main-Reactor + Sub-Reactors server wrapper with graceful Stop(), SIGPIPE ignore, and backpressure hooks.
 */
#ifndef SRC_INCLUDE_CORE_TURTLE_SERVER_H_
#define SRC_INCLUDE_CORE_TURTLE_SERVER_H_

#include <csignal>
#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

#include "core/acceptor.h"
#include "core/buffer.h"
#include "core/cache.h"
#include "core/connection.h"
#include "core/looper.h"
#include "core/net_address.h"
#include "core/poller.h"
#include "core/socket.h"
#include "core/thread_pool.h"
#include "core/utils.h"

namespace TURTLE_SERVER {

class TurtleServer {
 public:
  TurtleServer(NetAddress server_address,
               int concurrency = static_cast<int>(std::thread::hardware_concurrency()) - 1,
               uint64_t timer_expiration_ms = TIMER_EXPIRATION)
      : pool_(std::make_unique<ThreadPool>(concurrency)), listener_(std::make_unique<Looper>()) {
    std::signal(SIGPIPE, SIG_IGN);
    for (size_t i = 0; i < pool_->GetSize(); i++) {
      reactors_.push_back(std::make_unique<Looper>(timer_expiration_ms));
    }
    for (auto &reactor : reactors_) {
      pool_->SubmitTask([r = reactor.get()] { r->Loop(); });
    }
    std::vector<Looper *> raw_reactors;
    raw_reactors.reserve(reactors_.size());
    std::transform(reactors_.begin(), reactors_.end(), std::back_inserter(raw_reactors),
                   [](auto &uni_ptr) { return uni_ptr.get(); });
    acceptor_ = std::make_unique<Acceptor>(listener_.get(), raw_reactors, server_address);
  }

  virtual ~TurtleServer() { Stop(); }

  auto OnAccept(std::function<void(Connection *)> on_accept) -> TurtleServer & {
    acceptor_->SetCustomAcceptCallback(std::move(on_accept));
    return *this;
  }

  auto OnHandle(std::function<void(Connection *)> on_handle) -> TurtleServer & {
    acceptor_->SetCustomHandleCallback(std::move(on_handle));
    on_handle_set_ = true;
    return *this;
  }

  auto OnClose(std::function<void(Connection *)> on_close) -> TurtleServer & {
    acceptor_->SetCustomCloseCallback(std::move(on_close));
    return *this;
  }

  auto SetBackpressureConfig(BackpressureConfig cfg) -> TurtleServer & {
    acceptor_->SetBackpressureConfig(cfg);
    return *this;
  }

  void Begin() {
    if (!on_handle_set_) {
      throw std::logic_error("Please specify OnHandle callback function before starts");
    }
    listener_->Loop();
  }

  void Stop() noexcept {
    if (listener_) {
      listener_->SetExit();
    }
    for (auto &reactor : reactors_) {
      if (reactor) {
        reactor->SetExit();
      }
    }
  }

  auto TotalConnections() const noexcept -> size_t {
    size_t total = 0;
    for (const auto &reactor : reactors_) {
      total += reactor->ConnectionCount();
    }
    return total;
  }

 private:
  bool on_handle_set_{false};
  std::unique_ptr<Acceptor> acceptor_;
  std::vector<std::unique_ptr<Looper>> reactors_;
  std::unique_ptr<ThreadPool> pool_;
  std::unique_ptr<Looper> listener_;
};
}  // namespace TURTLE_SERVER

#endif  // SRC_INCLUDE_CORE_TURTLE_SERVER_H_
