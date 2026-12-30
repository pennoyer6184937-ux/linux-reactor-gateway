/**
 * @file connection.cpp
 * Non-blocking TCP connection with async EPOLLOUT draining, MSG_NOSIGNAL,
 * and high/low watermark backpressure (replaces busy-wait EAGAIN send loop).
 */

#include "core/connection.h"

#include <sys/socket.h>

#include <cerrno>
#include <cstring>

#include "core/looper.h"
#include "core/poller.h"
#include "log/logger.h"

namespace TURTLE_SERVER {

Connection::Connection(std::unique_ptr<Socket> socket, uint64_t conn_id)
    : socket_(std::move(socket)),
      read_buffer_(std::make_unique<Buffer>()),
      write_buffer_(std::make_unique<Buffer>()),
      conn_id_(conn_id) {}

auto Connection::GetFd() const noexcept -> int { return socket_->GetFd(); }

auto Connection::GetSocket() noexcept -> Socket * { return socket_.get(); }

auto Connection::GetConnId() const noexcept -> uint64_t { return conn_id_; }

void Connection::SetConnId(uint64_t id) noexcept { conn_id_ = id; }

void Connection::SetEvents(uint32_t events) { events_ = events; }

auto Connection::GetEvents() const noexcept -> uint32_t { return events_; }

void Connection::SetRevents(uint32_t revents) { revents_ = revents; }

auto Connection::GetRevents() const noexcept -> uint32_t { return revents_; }

void Connection::SetCallback(const std::function<void(Connection *)> &callback) {
  callback_ = [callback, this] {
    if (callback) {
      callback(this);
    }
  };
}

void Connection::SetCloseCallback(std::function<void(Connection *)> callback) {
  close_callback_ = std::move(callback);
}

auto Connection::GetCallback() noexcept -> std::function<void()> { return callback_; }

void Connection::HandleEvent() {
  if (closed_) {
    return;
  }
#ifdef OS_LINUX
  const uint32_t rev = revents_;
  if ((rev & EPOLLERR) || ((rev & EPOLLHUP) && !(rev & EPOLLIN))) {
    TriggerClose();
    return;
  }
  if (rev & EPOLLOUT) {
    HandleWrite();
    if (closed_) {
      return;
    }
  }
  if (rev & (EPOLLIN | EPOLLPRI | EPOLLRDHUP)) {
    if (callback_) {
      callback_();
    }
  }
#else
  if (callback_) {
    callback_();
  }
#endif
}

auto Connection::FindAndPopTill(const std::string &target) -> std::optional<std::string> {
  return read_buffer_->FindAndPopTill(target);
}

auto Connection::GetReadBufferSize() const noexcept -> size_t { return read_buffer_->Size(); }

auto Connection::GetWriteBufferSize() const noexcept -> size_t { return write_buffer_->Size(); }

void Connection::WriteToReadBuffer(const unsigned char *buf, size_t size) { read_buffer_->Append(buf, size); }

void Connection::WriteToWriteBuffer(const unsigned char *buf, size_t size) { write_buffer_->Append(buf, size); }

void Connection::WriteToReadBuffer(const std::string &str) { read_buffer_->Append(str); }

void Connection::WriteToWriteBuffer(const std::string &str) { write_buffer_->Append(str); }

void Connection::WriteToWriteBuffer(std::vector<unsigned char> &&other_buf) {
  write_buffer_->Append(std::move(other_buf));
}

auto Connection::Read() const noexcept -> const unsigned char * { return read_buffer_->Data(); }

auto Connection::ReadAsString() const noexcept -> std::string {
  auto str_view = read_buffer_->ToStringView();
  return {str_view.begin(), str_view.end()};
}

void Connection::ConsumeReadBuffer(size_t n) noexcept { read_buffer_->Consume(n); }

void Connection::ClearReadBuffer() noexcept { read_buffer_->Clear(); }

void Connection::ClearWriteBuffer() noexcept { write_buffer_->Clear(); }

auto Connection::Recv() -> std::pair<ssize_t, bool> {
  int from_fd = GetFd();
  ssize_t total_read = 0;
  unsigned char buf[TEMP_BUF_SIZE];
  while (true) {
    ssize_t curr_read = recv(from_fd, buf, sizeof(buf), 0);
    if (curr_read > 0) {
      total_read += curr_read;
      WriteToReadBuffer(buf, static_cast<size_t>(curr_read));
    } else if (curr_read == 0) {
      return {total_read, true};
    } else if (errno == EINTR) {
      continue;
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
      break;
    } else {
      LOG_WARNING("Connection::Recv() error fd=" + std::to_string(from_fd) + " errno=" + std::to_string(errno));
      return {total_read, true};
    }
  }
  return {total_read, false};
}

auto Connection::SendData(const void *data, size_t len) -> bool {
  if (closed_ || len == 0) {
    return !closed_;
  }
  const auto *bytes = static_cast<const unsigned char *>(data);
  size_t offset = 0;

  // Fast path: write directly if queue is empty and not currently waiting on EPOLLOUT
  if (!writing_ && write_buffer_->Size() == 0) {
    while (offset < len) {
      ssize_t n = send(GetFd(), bytes + offset, len - offset, MSG_NOSIGNAL);
      if (n > 0) {
        offset += static_cast<size_t>(n);
      } else if (n == -1 && errno == EINTR) {
        continue;
      } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        break;
      } else {
        TriggerClose();
        return false;
      }
    }
  }

  const size_t remaining = len - offset;
  if (remaining == 0) {
    return true;
  }

  // Hard limit protection against OOM caused by slow/stalled consumers
  if (write_buffer_->Size() + remaining > bp_cfg_.max_write_buffer) {
    LOG_WARNING("Connection fd=" + std::to_string(GetFd()) + " write buffer exceeded hard limit (" +
                std::to_string(bp_cfg_.max_write_buffer) + " B), disconnecting");
    TriggerClose();
    return false;
  }

  write_buffer_->Append(bytes + offset, remaining);
  EnableWriting();

  // High-watermark backpressure: pause reading until send queue drains below low watermark
  if (!read_paused_ && write_buffer_->Size() >= bp_cfg_.high_water_mark) {
    PauseReading();
  }
  return true;
}

void Connection::Send() {
  if (closed_ || write_buffer_->Size() == 0) {
    return;
  }
  HandleWrite();
  if (!closed_ && write_buffer_->Size() > 0) {
    EnableWriting();
    if (!read_paused_ && write_buffer_->Size() >= bp_cfg_.high_water_mark) {
      PauseReading();
    }
  }
}

void Connection::HandleWrite() {
  if (closed_) {
    return;
  }
  while (write_buffer_->Size() > 0) {
    ssize_t n = send(GetFd(), write_buffer_->Data(), write_buffer_->Size(), MSG_NOSIGNAL);
    if (n > 0) {
      write_buffer_->Consume(static_cast<size_t>(n));
    } else if (n == -1 && errno == EINTR) {
      continue;
    } else if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      break;
    } else {
      TriggerClose();
      return;
    }
  }

  if (write_buffer_->Size() == 0 && writing_) {
    DisableWriting();
  }

  // Low-watermark recovery: resume EPOLLIN and process any buffered inbound data
  if (read_paused_ && write_buffer_->Size() <= bp_cfg_.low_water_mark) {
    ResumeReading();
  }
}

void Connection::SetBackpressureConfig(BackpressureConfig cfg) noexcept { bp_cfg_ = cfg; }

auto Connection::IsReadPaused() const noexcept -> bool { return read_paused_; }

auto Connection::IsWriting() const noexcept -> bool { return writing_; }

auto Connection::GetBackpressurePauseCount() const noexcept -> uint64_t { return bp_pause_count_; }

auto Connection::IsClosed() const noexcept -> bool { return closed_; }

void Connection::MarkClosed() noexcept { closed_ = true; }

void Connection::NotifyCloseOnce() {
  if (!close_notified_) {
    close_notified_ = true;
    if (close_callback_) {
      auto cb = close_callback_;
      cb(this);
    }
  }
}

void Connection::SetLooper(Looper *looper) noexcept { owner_looper_ = looper; }

auto Connection::GetLooper() noexcept -> Looper * { return owner_looper_; }

void Connection::EnableWriting() {
  if (!writing_) {
    writing_ = true;
    events_ |= POLL_WRITE;
    SyncPollerEvents();
  }
}

void Connection::DisableWriting() {
  if (writing_) {
    writing_ = false;
    events_ &= ~POLL_WRITE;
    SyncPollerEvents();
  }
}

void Connection::PauseReading() {
  if (!read_paused_) {
    read_paused_ = true;
    bp_pause_count_++;
    events_ &= ~POLL_READ;
    SyncPollerEvents();
  }
}

void Connection::ResumeReading() {
  if (read_paused_) {
    read_paused_ = false;
    events_ |= POLL_READ;
    SyncPollerEvents();
    if (owner_looper_ != nullptr && !closed_) {
      int fd = GetFd();
      uint64_t cid = conn_id_;
      Looper *looper = owner_looper_;
      looper->QueueInLoop([looper, fd, cid]() { looper->TriggerReadIfAlive(fd, cid); });
    }
  }
}

void Connection::SyncPollerEvents() {
  if (owner_looper_ != nullptr && !closed_) {
    owner_looper_->UpdateConnection(this);
  }
}

void Connection::TriggerClose() {
  if (closed_) {
    return;
  }
  closed_ = true;
  NotifyCloseOnce();
  if (owner_looper_ != nullptr) {
    owner_looper_->DeleteConnectionIfId(GetFd(), conn_id_);
  }
}

}  // namespace TURTLE_SERVER
