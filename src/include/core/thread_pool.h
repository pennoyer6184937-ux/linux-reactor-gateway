/**
 * @file thread_pool.h
 * Fixed-size thread pool with race-free shutdown (locks mutex before setting exit_).
 */

#ifndef SRC_INCLUDE_CORE_THREAD_POOL_H_
#define SRC_INCLUDE_CORE_THREAD_POOL_H_

#include <algorithm>
#include <atomic>
#include <condition_variable>  // NOLINT
#include <functional>
#include <future>  // NOLINT
#include <memory>
#include <mutex>  // NOLINT
#include <queue>
#include <stdexcept>
#include <thread>  // NOLINT
#include <utility>
#include <vector>

#include "core/utils.h"

namespace TURTLE_SERVER {

static constexpr int MIN_NUM_THREADS_IN_POOL = 1;

class ThreadPool {
 public:
  explicit ThreadPool(int size = static_cast<int>(std::thread::hardware_concurrency()) - 1);
  ~ThreadPool();

  NON_COPYABLE(ThreadPool);

  template <typename F, typename... Args>
  decltype(auto) SubmitTask(F &&new_task, Args &&...args);

  void Exit();
  auto GetSize() -> size_t;

 private:
  std::vector<std::thread> threads_;
  std::queue<std::function<void()>> tasks_;
  std::mutex mtx_;
  std::condition_variable cv_;
  bool exit_{false};
};

template <typename F, typename... Args>
auto ThreadPool::SubmitTask(F &&new_task, Args &&...args) -> decltype(auto) {
  using return_type = std::invoke_result_t<F, Args...>;
  auto packaged_new_task = std::make_shared<std::packaged_task<return_type()>>(
      std::bind(std::forward<F>(new_task), std::forward<Args>(args)...));
  auto fut = packaged_new_task->get_future();
  {
    std::unique_lock<std::mutex> lock(mtx_);
    if (exit_) {
      throw std::runtime_error("ThreadPool: SubmitTask() called while already exit_ being true");
    }
    tasks_.emplace([packaged_new_task]() { (*packaged_new_task)(); });
  }
  cv_.notify_one();
  return fut;
}
}  // namespace TURTLE_SERVER

#endif  // SRC_INCLUDE_CORE_THREAD_POOL_H_
