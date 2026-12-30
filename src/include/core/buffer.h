/**
 * @file buffer.h
 * Zero-shift read-cursor byte buffer for non-blocking TCP I/O and binary framing.
 */

#ifndef SRC_INCLUDE_CORE_BUFFER_H_
#define SRC_INCLUDE_CORE_BUFFER_H_

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "core/utils.h"

namespace TURTLE_SERVER {

static constexpr size_t INITIAL_BUFFER_CAPACITY = 4096;

class Buffer {
 public:
  explicit Buffer(size_t initial_capacity = INITIAL_BUFFER_CAPACITY);

  ~Buffer() = default;

  Buffer(const Buffer &other) = default;
  auto operator=(const Buffer &other) -> Buffer & = default;

  NON_MOVEABLE(Buffer);

  void Append(const unsigned char *new_char_data, size_t data_size);
  void Append(const void *new_data, size_t data_size);
  void Append(const std::string &new_str_data);
  void Append(std::vector<unsigned char> &&other_buffer);

  void AppendHead(const unsigned char *new_char_data, size_t data_size);
  void AppendHead(const std::string &new_str_data);

  auto FindAndPopTill(const std::string &target) -> std::optional<std::string>;

  // O(1) cursor advance for binary framing & async write draining (avoids per-frame memmove)
  void Consume(size_t n) noexcept;

  auto Size() const noexcept -> size_t;
  auto Capacity() const noexcept -> size_t;
  auto Data() const noexcept -> const unsigned char *;
  auto ToStringView() const noexcept -> std::string_view;

  void Clear() noexcept;

 private:
  void CompactIfNeeded();

  std::vector<unsigned char> buf_;
  size_t read_index_{0};
};

}  // namespace TURTLE_SERVER
#endif  // SRC_INCLUDE_CORE_BUFFER_H_
