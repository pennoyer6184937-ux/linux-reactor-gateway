/**
 * @file buffer.cpp
 * Zero-shift read-cursor byte buffer implementation.
 */

#include "core/buffer.h"

#include <algorithm>
#include <cstring>

namespace TURTLE_SERVER {

static constexpr size_t COMPACT_THRESHOLD = 4096;

Buffer::Buffer(size_t initial_capacity) { buf_.reserve(initial_capacity); }

void Buffer::Append(const unsigned char *new_char_data, size_t data_size) {
  if (data_size == 0) {
    return;
  }
  CompactIfNeeded();
  buf_.insert(buf_.end(), new_char_data, new_char_data + data_size);
}

void Buffer::Append(const void *new_data, size_t data_size) {
  Append(static_cast<const unsigned char *>(new_data), data_size);
}

void Buffer::Append(const std::string &new_str_data) {
  Append(reinterpret_cast<const unsigned char *>(new_str_data.data()), new_str_data.size());
}

void Buffer::Append(std::vector<unsigned char> &&other_buffer) {
  if (other_buffer.empty()) {
    return;
  }
  CompactIfNeeded();
  buf_.insert(buf_.end(), std::make_move_iterator(other_buffer.begin()), std::make_move_iterator(other_buffer.end()));
}

void Buffer::AppendHead(const unsigned char *new_char_data, size_t data_size) {
  if (data_size == 0) {
    return;
  }
  if (read_index_ >= data_size) {
    read_index_ -= data_size;
    std::memcpy(buf_.data() + read_index_, new_char_data, data_size);
  } else {
    buf_.insert(buf_.begin() + static_cast<std::ptrdiff_t>(read_index_), new_char_data, new_char_data + data_size);
  }
}

void Buffer::AppendHead(const std::string &new_str_data) {
  AppendHead(reinterpret_cast<const unsigned char *>(new_str_data.data()), new_str_data.size());
}

auto Buffer::FindAndPopTill(const std::string &target) -> std::optional<std::string> {
  std::optional<std::string> res = std::nullopt;
  auto curr_content = ToStringView();
  auto pos = curr_content.find(target);
  if (pos != std::string::npos) {
    res = std::string(curr_content.substr(0, pos + target.size()));
    Consume(pos + target.size());
  }
  return res;
}

void Buffer::Consume(size_t n) noexcept {
  const size_t avail = Size();
  if (n >= avail) {
    Clear();
    return;
  }
  read_index_ += n;
  if (read_index_ >= COMPACT_THRESHOLD && read_index_ * 2 >= buf_.size()) {
    const size_t remaining = buf_.size() - read_index_;
    std::memmove(buf_.data(), buf_.data() + read_index_, remaining);
    buf_.resize(remaining);
    read_index_ = 0;
  }
}

void Buffer::CompactIfNeeded() {
  if (read_index_ == 0) {
    return;
  }
  if (read_index_ == buf_.size()) {
    buf_.clear();
    read_index_ = 0;
    return;
  }
  if (read_index_ >= COMPACT_THRESHOLD && read_index_ * 2 >= buf_.size()) {
    const size_t remaining = buf_.size() - read_index_;
    std::memmove(buf_.data(), buf_.data() + read_index_, remaining);
    buf_.resize(remaining);
    read_index_ = 0;
  }
}

auto Buffer::Size() const noexcept -> size_t { return buf_.size() - read_index_; }

auto Buffer::Capacity() const noexcept -> size_t { return buf_.capacity(); }

auto Buffer::Data() const noexcept -> const unsigned char * { return buf_.data() + read_index_; }

auto Buffer::ToStringView() const noexcept -> std::string_view {
  return {reinterpret_cast<const char *>(Data()), Size()};
}

void Buffer::Clear() noexcept {
  buf_.clear();
  read_index_ = 0;
}

}  // namespace TURTLE_SERVER
