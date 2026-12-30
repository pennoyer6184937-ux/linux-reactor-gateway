/**
 * @file protocol_test.cpp
 * Comprehensive unit tests for binary telemetry framing:
 *  - 128B round-trip encode/decode
 *  - Byte-by-byte half-packet trickle decoding
 *  - 100-frame sticky-packet batch decoding
 *  - Corrupted CRC32 rejection
 *  - Bad magic rejection
 *  - Oversized payload_len anti-OOM rejection (fail-fast before body arrives)
 *  - Live gateway TCP half/sticky/malicious-frame defense test
 */

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <thread>
#include <vector>

#include "gateway/telemetry_gateway.h"
#include "gateway/telemetry_protocol.h"

#undef assert
#define assert(expr)                                                                                 \
  do {                                                                                               \
    if (!(expr)) {                                                                                   \
      std::cerr << "[FAIL] " << __FILE__ << ":" << __LINE__ << " assertion failed: " #expr << "\n";  \
      std::abort();                                                                                  \
    }                                                                                                \
  } while (0)

using namespace TURTLE_SERVER::gateway;

static void TestRoundTrip128B() {
  TelemetryFrame in;
  in.msg_type = MsgType::kTelemetry;
  in.flags = kFlagAckReq;
  in.device_id = 0x10203040U;
  in.seq = 42;
  in.timestamp_us = 1234567890123ULL;
  in.payload = std::vector<uint8_t>(100, 0xAB);

  std::vector<uint8_t> wire;
  EncodeFrame(in, wire);
  assert(wire.size() == 128);  // 24B header + 100B payload + 4B CRC32

  TelemetryFrame out;
  size_t consumed = 0;
  assert(DecodeFrame(wire.data(), wire.size(), out, consumed) == DecodeStatus::kOk);
  assert(consumed == 128);
  assert(out.device_id == in.device_id && out.seq == in.seq && out.timestamp_us == in.timestamp_us);
  assert(out.payload == in.payload);
  std::cout << "[PASS] TestRoundTrip128B (exact 128B wire frame verified)\n";
}

static void TestHalfPacketByteByByte() {
  TelemetryFrame in;
  in.device_id = 7;
  in.seq = 99;
  in.payload = std::vector<uint8_t>(100, 0x3C);
  std::vector<uint8_t> wire;
  EncodeFrame(in, wire);

  std::vector<uint8_t> rx;
  TelemetryFrame out;
  size_t consumed = 0;
  for (size_t i = 0; i < wire.size() - 1; ++i) {
    rx.push_back(wire[i]);
    assert(DecodeFrame(rx.data(), rx.size(), out, consumed) == DecodeStatus::kIncomplete);
    assert(consumed == 0);
  }
  rx.push_back(wire.back());
  assert(DecodeFrame(rx.data(), rx.size(), out, consumed) == DecodeStatus::kOk);
  assert(consumed == wire.size() && out.seq == 99);
  std::cout << "[PASS] TestHalfPacketByteByByte (127 incomplete steps -> exact decode on byte 128)\n";
}

static void TestSticky100Frames() {
  std::vector<uint8_t> glued;
  for (uint32_t i = 1; i <= 100; ++i) {
    TelemetryFrame f;
    f.device_id = 1000 + i;
    f.seq = i;
    f.payload = std::vector<uint8_t>(100, static_cast<uint8_t>(i & 0xFFU));
    EncodeFrame(f, glued);
  }
  assert(glued.size() == 12800);

  size_t off = 0;
  uint32_t count = 0;
  while (off < glued.size()) {
    TelemetryFrame out;
    size_t consumed = 0;
    assert(DecodeFrame(glued.data() + off, glued.size() - off, out, consumed) == DecodeStatus::kOk);
    ++count;
    assert(out.seq == count && out.device_id == 1000 + count);
    off += consumed;
  }
  assert(count == 100 && off == glued.size());
  std::cout << "[PASS] TestSticky100Frames (100 glued frames / 12,800B decoded 100%)\n";
}

static void TestMaliciousAndCorruptFrames() {
  TelemetryFrame in;
  in.device_id = 1;
  in.seq = 1;
  in.payload = std::vector<uint8_t>(32, 0x11);
  std::vector<uint8_t> wire;
  EncodeFrame(in, wire);

  TelemetryFrame out;
  size_t consumed = 0;

  // 1) Corrupt 1 bit in payload -> kBadCrc
  auto bad_crc = wire;
  bad_crc[30] ^= 0x01;
  assert(DecodeFrame(bad_crc.data(), bad_crc.size(), out, consumed) == DecodeStatus::kBadCrc);

  // 2) Bad magic -> kBadMagic even with just 2 bytes
  uint8_t bad_magic[2] = {0xDE, 0xAD};
  assert(DecodeFrame(bad_magic, 2, out, consumed) == DecodeStatus::kBadMagic);

  // 3) Malicious oversized payload_len = 65000 -> rejected IMMEDIATELY at 24B header!
  std::vector<uint8_t> oversized(kHeaderSize, 0);
  oversized[0] = 0x54;
  oversized[1] = 0x52;
  oversized[2] = kProtocolVersion;
  oversized[3] = static_cast<uint8_t>(MsgType::kTelemetry);
  oversized[6] = 0xFD;
  oversized[7] = 0xE8;  // 65000 > 16384
  assert(DecodeFrame(oversized.data(), oversized.size(), out, consumed) == DecodeStatus::kOversized);
  std::cout << "[PASS] TestMaliciousAndCorruptFrames (bad CRC, bad magic, oversized 65KB attack rejected)\n";
}

static int Connect(uint16_t port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  assert(fd >= 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  assert(connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0);
  return fd;
}

static void TestLiveGatewayHalfStickyAndAttack() {
  GatewayConfig cfg;
  cfg.bind_ip = "127.0.0.1";
  cfg.port = 22191;
  cfg.reactor_threads = 2;
  cfg.idle_timeout_ms = 5000;
  TelemetryGateway gw(cfg);
  std::thread t([&gw]() { gw.Run(); });
  std::this_thread::sleep_for(std::chrono::milliseconds(80));

  // Client 1: sends 1 half-packet split across 3 TCP sends + 10 sticky frames in 1 send
  int fd1 = Connect(cfg.port);
  TelemetryFrame f0;
  f0.device_id = 1;
  f0.seq = 1;
  f0.timestamp_us = 111;
  f0.payload = std::vector<uint8_t>(100, 0x77);
  std::vector<uint8_t> w0;
  EncodeFrame(f0, w0);
  assert(send(fd1, w0.data(), 10, MSG_NOSIGNAL) == 10);
  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  assert(send(fd1, w0.data() + 10, 50, MSG_NOSIGNAL) == 50);
  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  assert(send(fd1, w0.data() + 60, 68, MSG_NOSIGNAL) == 68);

  uint8_t ack_buf[kMinFrameSize];
  size_t got = 0;
  while (got < sizeof(ack_buf)) {
    ssize_t r = recv(fd1, ack_buf + got, sizeof(ack_buf) - got, 0);
    assert(r > 0);
    got += static_cast<size_t>(r);
  }
  TelemetryFrame ack;
  size_t consumed = 0;
  assert(DecodeFrame(ack_buf, sizeof(ack_buf), ack, consumed) == DecodeStatus::kOk);
  assert(ack.msg_type == MsgType::kAck && ack.seq == 1 && ack.timestamp_us == 111);

  // Send 10 glued frames in a single write
  std::vector<uint8_t> glued;
  for (uint32_t s = 2; s <= 11; ++s) {
    TelemetryFrame fi;
    fi.device_id = 1;
    fi.seq = s;
    fi.timestamp_us = 100 + s;
    fi.payload = std::vector<uint8_t>(100, 0x22);
    EncodeFrame(fi, glued);
  }
  assert(send(fd1, glued.data(), glued.size(), MSG_NOSIGNAL) == static_cast<ssize_t>(glued.size()));
  std::vector<uint8_t> acks(10 * kMinFrameSize);
  got = 0;
  while (got < acks.size()) {
    ssize_t r = recv(fd1, acks.data() + got, acks.size() - got, 0);
    assert(r > 0);
    got += static_cast<size_t>(r);
  }
  for (uint32_t i = 0; i < 10; ++i) {
    assert(DecodeFrame(acks.data() + i * kMinFrameSize, kMinFrameSize, ack, consumed) == DecodeStatus::kOk);
    assert(ack.seq == i + 2);
  }

  // Client 2: sends malicious oversized header -> gateway MUST immediately close fd2
  int fd2 = Connect(cfg.port);
  std::vector<uint8_t> attack(kHeaderSize, 0);
  attack[0] = 0x54;
  attack[1] = 0x52;
  attack[2] = kProtocolVersion;
  attack[3] = static_cast<uint8_t>(MsgType::kTelemetry);
  attack[6] = 0xFF;
  attack[7] = 0xFF;  // 65535 > 16384
  assert(send(fd2, attack.data(), attack.size(), MSG_NOSIGNAL) == static_cast<ssize_t>(attack.size()));
  char dummy = 0;
  ssize_t r2 = recv(fd2, &dummy, 1, 0);
  assert(r2 == 0 || (r2 == -1 && errno == ECONNRESET));
  close(fd2);
  close(fd1);

  std::this_thread::sleep_for(std::chrono::milliseconds(60));
  assert(gw.Metrics().frames_ok.load() == 11);
  assert(gw.Metrics().protocol_errors.load() == 1);
  assert(gw.ActiveConnections() == 0);

  gw.Stop();
  t.join();
  std::cout << "[PASS] TestLiveGatewayHalfStickyAndAttack (11/11 frames + 1 oversized attack evicted)\n";
}

int main() {
  TestRoundTrip128B();
  TestHalfPacketByteByByte();
  TestSticky100Frames();
  TestMaliciousAndCorruptFrames();
  TestLiveGatewayHalfStickyAndAttack();
  std::cout << "ALL_PROTOCOL_TESTS_PASSED\n";
  return 0;
}
