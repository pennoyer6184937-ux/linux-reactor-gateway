/**
 * @file thread_pool.cpp
 * Fixed-size thread pool with mutex-protected exit_ (fixes lost-wakeup race).
 */

#include "core/thread_pool.h"

namespace TURTLE_SERVER {

ThreadPool::ThreadPool(int size) {
  size = std::max(size, MIN_NUM_THREADS_IN_POOL);
  for (auto i = 0; i < size; i++) {
    threads_.emplace_back([this]() {
      while (true) {
        std::function<void()> next_task;
        {
          std::unique_lock<std::mutex> lock(mtx_);
          cv_.wait(lock, [this]() { return exit_ || !tasks_.empty(); });
          if (exit_ && tasks_.empty()) {
            return;
          }
          next_task = std::move(tasks_.front());
          tasks_.pop();
        }
        next_task();
      }
    });
  }
}

ThreadPool::~ThreadPool() {
  Exit();
  for (auto &worker : threads_) {
    if (worker.joinable()) {
      worker.join();
    }
  }
}

void ThreadPool::Exit() {
  {
    std::lock_guard<std::mutex> lock(mtx_);
    exit_ = true;
  }
  cv_.notify_all();
}

auto ThreadPool::GetSize() -> size_t { return threads_.size(); }

}  // namespace TURTLE_SERVER
