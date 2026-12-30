/**
 * @file telemetry_gateway.h
 * High-concurrency Multi-Reactor embedded device telemetry gateway.
 */

#ifndef SRC_INCLUDE_GATEWAY_TELEMETRY_GATEWAY_H_
#define SRC_INCLUDE_GATEWAY_TELEMETRY_GATEWAY_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "core/turtle_server.h"
#include "gateway/telemetry_protocol.h"

namespace TURTLE_SERVER {
namespace gateway {

struct GatewayConfig {
  std::string bind_ip = "0.0.0.0";
  uint16_t port = 20080;
  int reactor_threads = 4;
  uint64_t idle_timeout_ms = 15000;
  BackpressureConfig backpressure{};
  size_t big_reply_payload_bytes = 16384;  // 16 KB reply for slow-consumer fault injection
};

struct GatewayMetrics {
  std::atomic<uint64_t> total_accepted{0};
  std::atomic<uint64_t> total_closed{0};
  std::atomic<uint64_t> frames_ok{0};
  std::atomic<uint64_t> heartbeats_ok{0};
  std::atomic<uint64_t> bytes_rx{0};
  std::atomic<uint64_t> bytes_tx{0};
  std::atomic<uint64_t> protocol_errors{0};
  std::atomic<uint64_t> hard_cap_evicts{0};
  std::atomic<uint64_t> backpressure_pauses{0};
};

class TelemetryGateway {
 public:
  explicit TelemetryGateway(GatewayConfig cfg);
  ~TelemetryGateway();

  NON_COPYABLE(TelemetryGateway);

  void Run();
  void Stop() noexcept;

  auto ActiveConnections() const noexcept -> size_t;
  auto Metrics() const noexcept -> const GatewayMetrics &;

  static auto ReadProcessFdCount() noexcept -> int;
  static auto ReadProcessRssKb() noexcept -> long;
  static auto ReadProcessHwmKb() noexcept -> long;

 private:
  void OnConnectionRead(Connection *conn);
  void OnConnectionClose(Connection *conn);

  GatewayConfig cfg_;
  GatewayMetrics metrics_;
  std::vector<uint8_t> big_reply_frame_;
  std::unique_ptr<TurtleServer> server_;
};

}  // namespace gateway
}  // namespace TURTLE_SERVER

#endif  // SRC_INCLUDE_GATEWAY_TELEMETRY_GATEWAY_H_
