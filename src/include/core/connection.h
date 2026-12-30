/**
 * @file connection.h
 * Non-blocking TCP connection with async EPOLLOUT write draining and high/low watermark backpressure.
 */

#ifndef SRC_INCLUDE_CORE_CONNECTION_H_
#define SRC_INCLUDE_CORE_CONNECTION_H_

#include <sys/types.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "core/buffer.h"
#include "core/socket.h"
#include "core/utils.h"

namespace TURTLE_SERVER {

constexpr static int TEMP_BUF_SIZE = 4096;

struct BackpressureConfig {
  size_t high_water_mark = 256 * 1024;   // 256 KB: pause EPOLLIN
  size_t low_water_mark = 64 * 1024;     // 64 KB: resume EPOLLIN
  size_t max_write_buffer = 1024 * 1024; // 1 MB: hard limit -> disconnect
};

class Looper;

class Connection {
 public:
  explicit Connection(std::unique_ptr<Socket> socket, uint64_t conn_id = 0);
  ~Connection() = default;

  NON_COPYABLE(Connection);

  auto GetFd() const noexcept -> int;
  auto GetSocket() noexcept -> Socket *;
  auto GetConnId() const noexcept -> uint64_t;
  void SetConnId(uint64_t id) noexcept;

  /* Poller event state */
  void SetEvents(uint32_t events);
  auto GetEvents() const noexcept -> uint32_t;
  void SetRevents(uint32_t revents);
  auto GetRevents() const noexcept -> uint32_t;

  /* Callbacks */
  void SetCallback(const std::function<void(Connection *)> &callback);
  void SetCloseCallback(std::function<void(Connection *)> callback);
  auto GetCallback() noexcept -> std::function<void()>;

  // Unified epoll event dispatcher (handles EPOLLERR/HUP, EPOLLIN/RDHUP, EPOLLOUT)
  void HandleEvent();

  /* Buffer access */
  auto FindAndPopTill(const std::string &target) -> std::optional<std::string>;
  auto GetReadBufferSize() const noexcept -> size_t;
  auto GetWriteBufferSize() const noexcept -> size_t;
  void WriteToReadBuffer(const unsigned char *buf, size_t size);
  void WriteToWriteBuffer(const unsigned char *buf, size_t size);
  void WriteToReadBuffer(const std::string &str);
  void WriteToWriteBuffer(const std::string &str);
  void WriteToWriteBuffer(std::vector<unsigned char> &&other_buf);

  auto Read() const noexcept -> const unsigned char *;
  auto ReadAsString() const noexcept -> std::string;
  void ConsumeReadBuffer(size_t n) noexcept;
  void ClearReadBuffer() noexcept;
  void ClearWriteBuffer() noexcept;

  /* Non-blocking I/O */
  auto Recv() -> std::pair<ssize_t, bool>;

  // Non-blocking async send with MSG_NOSIGNAL + EPOLLOUT + watermark backpressure.
  // Returns false if write buffer hits hard limit or fatal socket error occurs.
  auto SendData(const void *data, size_t len) -> bool;

  // Compatibility wrapper: flushes write_buffer_ asynchronously without busy-waiting
  void Send();

  // Called on EPOLLOUT to drain pending write_buffer_
  void HandleWrite();

  /* Backpressure configuration & observability */
  void SetBackpressureConfig(BackpressureConfig cfg) noexcept;
  auto IsReadPaused() const noexcept -> bool;
  auto IsWriting() const noexcept -> bool;
  auto GetBackpressurePauseCount() const noexcept -> uint64_t;
  auto IsClosed() const noexcept -> bool;
  void MarkClosed() noexcept;
  void NotifyCloseOnce();

  void SetLooper(Looper *looper) noexcept;
  auto GetLooper() noexcept -> Looper *;

 private:
  void EnableWriting();
  void DisableWriting();
  void PauseReading();
  void ResumeReading();
  void SyncPollerEvents();
  void TriggerClose();

  Looper *owner_looper_{nullptr};
  std::unique_ptr<Socket> socket_;
  std::unique_ptr<Buffer> read_buffer_;
  std::unique_ptr<Buffer> write_buffer_;
  uint64_t conn_id_{0};
  uint32_t events_{0};
  uint32_t revents_{0};
  bool writing_{false};
  bool read_paused_{false};
  bool closed_{false};
  bool close_notified_{false};
  uint64_t bp_pause_count_{0};
  BackpressureConfig bp_cfg_{};
  std::function<void()> callback_{nullptr};
  std::function<void(Connection *)> close_callback_{nullptr};
};

}  // namespace TURTLE_SERVER
#endif  // SRC_INCLUDE_CORE_CONNECTION_H_
