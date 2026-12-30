/**
 * @file logger.cpp
 * Thread-safe async logger (fixes std::localtime data race with localtime_r
 * and protects last_flush_ under mutex).
 */

#include "log/logger.h"

#include <ctime>
#include <filesystem>
#include <fstream>

namespace TURTLE_SERVER {

const char *log_level_names[] = {"INFO: ", "WARNING: ", "ERROR: ", "FATAL: "};

auto GetCurrentTime() -> std::chrono::milliseconds {
  using namespace std::chrono;  // NOLINT
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch());
}

auto GetCurrentDate() -> std::string {
  auto t = std::time(nullptr);
  struct tm tm_buf {};
  localtime_r(&t, &tm_buf);
  std::ostringstream stream;
  stream << std::put_time(&tm_buf, "%d%b%Y");
  return stream.str();
}

void PrintToScreen(const std::deque<Logger::Log> &logs) {
  std::for_each(logs.begin(), logs.end(), [](const auto &log) { std::cout << log; });
}

struct StreamWriter {
  std::fstream f_;

  explicit StreamWriter(const std::string &path = LOG_PATH) {
    f_.open(path + "_" + GetCurrentDate(), std::fstream::out | std::fstream::trunc);
  }

  ~StreamWriter() {
    if (f_.is_open()) {
      f_.flush();
      f_.close();
    }
  }

  void WriteLogs(const std::deque<Logger::Log> &logs) {
    std::for_each(logs.begin(), logs.end(), [this](auto &log) { f_ << log; });
    f_.flush();
  }
};

void PrintToFile(const std::deque<Logger::Log> &logs) {
  static StreamWriter stream_writer;
  stream_writer.WriteLogs(logs);
}

auto MakeOwnedFileStrategy() -> std::function<void(const std::deque<Logger::Log> &)> {
  auto writer = std::make_shared<StreamWriter>();
  return [writer](const std::deque<Logger::Log> &logs) { writer->WriteLogs(logs); };
}

Logger::Log::Log(LogLevel log_level, const std::string &log_msg) noexcept {
  auto t = std::time(nullptr);
  struct tm tm_buf {};
  localtime_r(&t, &tm_buf);
  std::ostringstream stream;
  stream << std::put_time(&tm_buf, "[%d %b %Y %H:%M:%S]") << log_level_names[static_cast<int>(log_level)] << log_msg
         << '\n';
  stamped_msg_ = stream.str();
}

void Logger::LogMsg(LogLevel log_level, const std::string &msg) noexcept {
  auto log = Logger::Log(log_level, msg);
  GetInstance().PushLog(std::move(log));
}

auto Logger::GetInstance() noexcept -> Logger & {
  // Owned writer inside log_strategy_ ensures ~Logger() joins log_writer_ BEFORE closing the file
  static Logger single_logger{MakeOwnedFileStrategy()};
  return single_logger;
}

Logger::Logger(const std::function<void(const std::deque<Log> &logs)> &log_strategy) {
  log_strategy_ = log_strategy;
  last_flush_ = GetCurrentTime();
  log_writer_ = std::thread(&Logger::LogWriting, this);
}

Logger::~Logger() {
  {
    std::lock_guard<std::mutex> lock(mtx_);
    done_ = true;
  }
  cv_.notify_one();
  if (log_writer_.joinable()) {
    log_writer_.join();
  }
}

void Logger::PushLog(Logger::Log &&log) {
  using std::chrono::milliseconds;
  bool should_notify = false;
  {
    std::unique_lock<std::mutex> lock(mtx_);
    queue_.push_back(std::move(log));
    milliseconds now = GetCurrentTime();
    if ((now - last_flush_) > REFRESH_THRESHOLD || queue_.size() > COUNT_THRESHOLD) {
      should_notify = true;
    }
  }
  if (should_notify) {
    cv_.notify_one();
  }
}

void Logger::LogWriting() {
  std::deque<Logger::Log> writer_queue;
  while (true) {
    std::unique_lock<std::mutex> lock(mtx_);
    cv_.wait_for(lock, std::chrono::milliseconds(50), [this]() {
      return done_ || queue_.size() > COUNT_THRESHOLD ||
             (GetCurrentTime() - last_flush_ > REFRESH_THRESHOLD && !queue_.empty());
    });
    if (!queue_.empty()) {
      writer_queue.swap(queue_);
      last_flush_ = GetCurrentTime();
      lock.unlock();
      log_strategy_(writer_queue);
      writer_queue.clear();
    } else if (done_) {
      return;
    }
  }
}

}  // namespace TURTLE_SERVER
