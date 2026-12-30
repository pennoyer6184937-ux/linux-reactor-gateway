/**
 * @file telemetry_gateway.cpp
 * Multi-Reactor telemetry gateway implementation with incremental binary framing,
 * backpressure observability, and Linux /proc metrics helpers.
 */

#include "gateway/telemetry_gateway.h"

#include <dirent.h>

#include <fstream>
#include <sstream>

#include "log/logger.h"

namespace TURTLE_SERVER {
namespace gateway {

TelemetryGateway::TelemetryGateway(GatewayConfig cfg) : cfg_(std::move(cfg)) {
  // Pre-build reusable big-reply template frame for slow-consumer stress testing
  TelemetryFrame tmpl;
  tmpl.msg_type = MsgType::kAck;
  tmpl.flags = kFlagBigReply;
  tmpl.payload.assign(std::min<size_t>(cfg_.big_reply_payload_bytes, kMaxPayloadLen), 0x5A);
  EncodeFrame(tmpl, big_reply_frame_);

  NetAddress addr(cfg_.bind_ip.c_str(), cfg_.port);
  server_ = std::make_unique<TurtleServer>(addr, cfg_.reactor_threads, cfg_.idle_timeout_ms);
  server_->SetBackpressureConfig(cfg_.backpressure);
  server_->OnAccept([this](Connection *) { metrics_.total_accepted.fetch_add(1, std::memory_order_relaxed); });
  server_->OnHandle([this](Connection *conn) { OnConnectionRead(conn); });
  server_->OnClose([this](Connection *conn) { OnConnectionClose(conn); });
}

TelemetryGateway::~TelemetryGateway() { Stop(); }

void TelemetryGateway::Run() { server_->Begin(); }

void TelemetryGateway::Stop() noexcept {
  if (server_) {
    server_->Stop();
  }
}

auto TelemetryGateway::ActiveConnections() const noexcept -> size_t {
  return server_ ? server_->TotalConnections() : 0;
}

auto TelemetryGateway::Metrics() const noexcept -> const GatewayMetrics & { return metrics_; }

void TelemetryGateway::OnConnectionRead(Connection *conn) {
  auto [bytes_read, peer_closed] = conn->Recv();
  if (bytes_read > 0) {
    metrics_.bytes_rx.fetch_add(static_cast<uint64_t>(bytes_read), std::memory_order_relaxed);
  }

  // Incremental frame decoding loop (handles sticky packets & stops cleanly on half-packets)
  TelemetryFrame frame;
  while (conn->GetReadBufferSize() > 0 && !conn->IsClosed()) {
    size_t consumed = 0;
    DecodeStatus st = DecodeFrame(conn->Read(), conn->GetReadBufferSize(), frame, consumed);
    if (st == DecodeStatus::kIncomplete) {
      break;
    }
    if (st != DecodeStatus::kOk) {
      metrics_.protocol_errors.fetch_add(1, std::memory_order_relaxed);
      LOG_WARNING(std::string("Gateway protocol error fd=") + std::to_string(conn->GetFd()) +
                  " reason=" + DecodeStatusToString(st));
      conn->GetLooper()->DeleteConnectionIfId(conn->GetFd(), conn->GetConnId());
      return;
    }

    conn->ConsumeReadBuffer(consumed);
    metrics_.frames_ok.fetch_add(1, std::memory_order_relaxed);
    if (frame.msg_type == MsgType::kHeartbeat) {
      metrics_.heartbeats_ok.fetch_add(1, std::memory_order_relaxed);
    }

    const uint64_t bp_before = conn->GetBackpressurePauseCount();
    bool sent_ok = true;
    if ((frame.flags & kFlagBigReply) != 0) {
      // Send 2 x 16KB = 32KB snapshot reply to exercise slow-consumer backpressure
      for (int i = 0; i < 2 && sent_ok; ++i) {
        sent_ok = conn->SendData(big_reply_frame_.data(), big_reply_frame_.size());
        if (sent_ok) {
          metrics_.bytes_tx.fetch_add(big_reply_frame_.size(), std::memory_order_relaxed);
        }
      }
    } else if ((frame.flags & kFlagAckReq) != 0 || frame.msg_type == MsgType::kHeartbeat) {
      uint8_t ack[kMinFrameSize];
      EncodeAckFrame(frame.device_id, frame.seq, frame.timestamp_us, ack);
      sent_ok = conn->SendData(ack, sizeof(ack));
      if (sent_ok) {
        metrics_.bytes_tx.fetch_add(sizeof(ack), std::memory_order_relaxed);
      }
    }

    const uint64_t bp_after = conn->GetBackpressurePauseCount();
    if (bp_after > bp_before) {
      metrics_.backpressure_pauses.fetch_add(bp_after - bp_before, std::memory_order_relaxed);
    }

    if (!sent_ok) {
      metrics_.hard_cap_evicts.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    if (conn->IsReadPaused()) {
      // Stop parsing further frames until write buffer drains below low watermark
      break;
    }
  }

  if (peer_closed && !conn->IsClosed()) {
    conn->GetLooper()->DeleteConnectionIfId(conn->GetFd(), conn->GetConnId());
  }
}

void TelemetryGateway::OnConnectionClose(Connection *) {
  metrics_.total_closed.fetch_add(1, std::memory_order_relaxed);
}

auto TelemetryGateway::ReadProcessFdCount() noexcept -> int {
  DIR *dir = opendir("/proc/self/fd");
  if (dir == nullptr) {
    return -1;
  }
  int count = 0;
  while (readdir(dir) != nullptr) {
    ++count;
  }
  closedir(dir);
  // Exclude ".", "..", and the opendir fd itself
  return count > 3 ? (count - 3) : 0;
}

static auto ReadProcStatusKb(const char *prefix) noexcept -> long {
  std::ifstream f("/proc/self/status");
  std::string line;
  const std::string key(prefix);
  while (std::getline(f, line)) {
    if (line.rfind(key, 0) == 0) {
      std::istringstream iss(line.substr(key.size()));
      long val = 0;
      if (iss >> val) {
        return val;
      }
    }
  }
  return -1;
}

auto TelemetryGateway::ReadProcessRssKb() noexcept -> long { return ReadProcStatusKb("VmRSS:"); }

auto TelemetryGateway::ReadProcessHwmKb() noexcept -> long { return ReadProcStatusKb("VmHWM:"); }

}  // namespace gateway
}  // namespace TURTLE_SERVER
