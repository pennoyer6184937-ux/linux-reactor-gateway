/**
 * @file telemetry_protocol.cpp
 * Table-driven IEEE 802.3 CRC32 and zero-copy incremental binary telemetry codec.
 */

#include "gateway/telemetry_protocol.h"

#include <cstring>

namespace TURTLE_SERVER {
namespace gateway {

namespace {

struct Crc32Table {
  uint32_t entries[256]{};
  Crc32Table() {
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int bit = 0; bit < 8; ++bit) {
        c = (c & 1U) ? (0xEDB88320U ^ (c >> 1U)) : (c >> 1U);
      }
      entries[i] = c;
    }
  }
};

const Crc32Table kCrcTable{};

inline void PutBe16(uint8_t *p, uint16_t v) noexcept {
  p[0] = static_cast<uint8_t>((v >> 8U) & 0xFFU);
  p[1] = static_cast<uint8_t>(v & 0xFFU);
}

inline void PutBe32(uint8_t *p, uint32_t v) noexcept {
  p[0] = static_cast<uint8_t>((v >> 24U) & 0xFFU);
  p[1] = static_cast<uint8_t>((v >> 16U) & 0xFFU);
  p[2] = static_cast<uint8_t>((v >> 8U) & 0xFFU);
  p[3] = static_cast<uint8_t>(v & 0xFFU);
}

inline void PutBe64(uint8_t *p, uint64_t v) noexcept {
  PutBe32(p, static_cast<uint32_t>((v >> 32U) & 0xFFFFFFFFULL));
  PutBe32(p + 4, static_cast<uint32_t>(v & 0xFFFFFFFFULL));
}

inline auto GetBe16(const uint8_t *p) noexcept -> uint16_t {
  return static_cast<uint16_t>((static_cast<uint16_t>(p[0]) << 8U) | static_cast<uint16_t>(p[1]));
}

inline auto GetBe32(const uint8_t *p) noexcept -> uint32_t {
  return (static_cast<uint32_t>(p[0]) << 24U) | (static_cast<uint32_t>(p[1]) << 16U) |
         (static_cast<uint32_t>(p[2]) << 8U) | static_cast<uint32_t>(p[3]);
}

inline auto GetBe64(const uint8_t *p) noexcept -> uint64_t {
  return (static_cast<uint64_t>(GetBe32(p)) << 32U) | static_cast<uint64_t>(GetBe32(p + 4));
}

}  // namespace

auto ComputeCrc32(const uint8_t *data, size_t len) noexcept -> uint32_t {
  uint32_t crc = 0xFFFFFFFFU;
  for (size_t i = 0; i < len; ++i) {
    crc = kCrcTable.entries[(crc ^ data[i]) & 0xFFU] ^ (crc >> 8U);
  }
  return crc ^ 0xFFFFFFFFU;
}

void EncodeFrame(const TelemetryFrame &frame, std::vector<uint8_t> &out) {
  const uint16_t payload_len = static_cast<uint16_t>(frame.payload.size());
  const size_t total = kHeaderSize + payload_len + kCrcSize;
  const size_t base = out.size();
  out.resize(base + total);
  uint8_t *p = out.data() + base;

  PutBe16(p + 0, kFrameMagic);
  p[2] = frame.version;
  p[3] = static_cast<uint8_t>(frame.msg_type);
  PutBe16(p + 4, frame.flags);
  PutBe16(p + 6, payload_len);
  PutBe32(p + 8, frame.device_id);
  PutBe32(p + 12, frame.seq);
  PutBe64(p + 16, frame.timestamp_us);
  if (payload_len > 0) {
    std::memcpy(p + kHeaderSize, frame.payload.data(), payload_len);
  }
  const uint32_t crc = ComputeCrc32(p, kHeaderSize + payload_len);
  PutBe32(p + kHeaderSize + payload_len, crc);
}

void EncodeAckFrame(uint32_t device_id, uint32_t seq, uint64_t timestamp_us, uint8_t out_28b[kMinFrameSize]) {
  PutBe16(out_28b + 0, kFrameMagic);
  out_28b[2] = kProtocolVersion;
  out_28b[3] = static_cast<uint8_t>(MsgType::kAck);
  PutBe16(out_28b + 4, 0);
  PutBe16(out_28b + 6, 0);
  PutBe32(out_28b + 8, device_id);
  PutBe32(out_28b + 12, seq);
  PutBe64(out_28b + 16, timestamp_us);
  const uint32_t crc = ComputeCrc32(out_28b, kHeaderSize);
  PutBe32(out_28b + kHeaderSize, crc);
}

auto DecodeFrame(const uint8_t *data, size_t len, TelemetryFrame &out, size_t &consumed) -> DecodeStatus {
  consumed = 0;
  if (len < 2) {
    return DecodeStatus::kIncomplete;
  }
  // Fail fast on bad magic before waiting for full header
  const uint16_t magic = GetBe16(data);
  if (magic != kFrameMagic) {
    return DecodeStatus::kBadMagic;
  }
  if (len < kHeaderSize) {
    return DecodeStatus::kIncomplete;
  }
  const uint8_t version = data[2];
  if (version != kProtocolVersion) {
    return DecodeStatus::kBadVersion;
  }
  // Fail fast on oversized payload_len before buffering body (anti-OOM defense!)
  const uint16_t payload_len = GetBe16(data + 6);
  if (payload_len > kMaxPayloadLen) {
    return DecodeStatus::kOversized;
  }

  const size_t total = kHeaderSize + static_cast<size_t>(payload_len) + kCrcSize;
  if (len < total) {
    return DecodeStatus::kIncomplete;
  }

  const uint32_t expected_crc = GetBe32(data + kHeaderSize + payload_len);
  const uint32_t actual_crc = ComputeCrc32(data, kHeaderSize + payload_len);
  if (expected_crc != actual_crc) {
    return DecodeStatus::kBadCrc;
  }

  out.version = version;
  out.msg_type = static_cast<MsgType>(data[3]);
  out.flags = GetBe16(data + 4);
  out.device_id = GetBe32(data + 8);
  out.seq = GetBe32(data + 12);
  out.timestamp_us = GetBe64(data + 16);
  out.payload.assign(data + kHeaderSize, data + kHeaderSize + payload_len);
  consumed = total;
  return DecodeStatus::kOk;
}

auto DecodeStatusToString(DecodeStatus st) noexcept -> const char * {
  switch (st) {
    case DecodeStatus::kOk:
      return "OK";
    case DecodeStatus::kIncomplete:
      return "INCOMPLETE";
    case DecodeStatus::kBadMagic:
      return "BAD_MAGIC";
    case DecodeStatus::kBadVersion:
      return "BAD_VERSION";
    case DecodeStatus::kOversized:
      return "OVERSIZED";
    case DecodeStatus::kBadCrc:
      return "BAD_CRC";
  }
  return "UNKNOWN";
}

}  // namespace gateway
}  // namespace TURTLE_SERVER
