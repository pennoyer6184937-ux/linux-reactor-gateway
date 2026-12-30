/**
 * @file telemetry_protocol.h
 * Compact binary telemetry framing protocol (24B header + payload + 4B IEEE CRC32).
 *
 * Wire format (big-endian / network byte order):
 *   Offset  Size  Field
 *   0       2     magic        (0x5452 = "TR")
 *   2       1     version      (1)
 *   3       1     msg_type     (1=TELEMETRY, 2=HEARTBEAT, 3=ACK, 4=ERROR)
 *   4       2     flags        (bit0=ACK_REQ, bit1=BIG_REPLY)
 *   6       2     payload_len  (0 .. kMaxPayloadLen = 16384)
 *   8       4     device_id
 *   12      4     seq
 *   16      8     timestamp_us (client monotonic timestamp for RTT measurement)
 *   24      N     payload
 *   24+N    4     crc32        (IEEE 802.3 CRC32 over bytes [0 .. 24+N-1])
 *
 * Note: payload_len = 100 yields an exact 128-byte telemetry frame on the wire.
 */

#ifndef SRC_INCLUDE_GATEWAY_TELEMETRY_PROTOCOL_H_
#define SRC_INCLUDE_GATEWAY_TELEMETRY_PROTOCOL_H_

#include <cstddef>
#include <cstdint>
#include <vector>

namespace TURTLE_SERVER {
namespace gateway {

static constexpr uint16_t kFrameMagic = 0x5452;  // 'T','R'
static constexpr uint8_t kProtocolVersion = 1;
static constexpr size_t kHeaderSize = 24;
static constexpr size_t kCrcSize = 4;
static constexpr size_t kMinFrameSize = kHeaderSize + kCrcSize;  // 28 bytes
static constexpr uint16_t kMaxPayloadLen = 16384;                // 16 KB hard anti-OOM limit

enum class MsgType : uint8_t {
  kTelemetry = 1,
  kHeartbeat = 2,
  kAck = 3,
  kError = 4,
};

static constexpr uint16_t kFlagAckReq = 0x0001;
static constexpr uint16_t kFlagBigReply = 0x0002;

struct TelemetryFrame {
  uint8_t version{kProtocolVersion};
  MsgType msg_type{MsgType::kTelemetry};
  uint16_t flags{kFlagAckReq};
  uint32_t device_id{0};
  uint32_t seq{0};
  uint64_t timestamp_us{0};
  std::vector<uint8_t> payload;
};

enum class DecodeStatus {
  kOk = 0,
  kIncomplete,
  kBadMagic,
  kBadVersion,
  kOversized,
  kBadCrc,
};

auto ComputeCrc32(const uint8_t *data, size_t len) noexcept -> uint32_t;

// Encodes a frame directly into an output byte vector (appends or overwrites).
void EncodeFrame(const TelemetryFrame &frame, std::vector<uint8_t> &out);

// Fast stack-buffer encoder for compact ACK frames (28B total, zero heap allocs).
void EncodeAckFrame(uint32_t device_id, uint32_t seq, uint64_t timestamp_us, uint8_t out_28b[kMinFrameSize]);

// Incremental parser handling half-packets, sticky packets, bad magic, oversized payloads, and bad CRC32.
// On kOk, `consumed` is set to the exact wire frame length and `out` is populated.
auto DecodeFrame(const uint8_t *data, size_t len, TelemetryFrame &out, size_t &consumed) -> DecodeStatus;

auto DecodeStatusToString(DecodeStatus st) noexcept -> const char *;

}  // namespace gateway
}  // namespace TURTLE_SERVER

#endif  // SRC_INCLUDE_GATEWAY_TELEMETRY_PROTOCOL_H_
