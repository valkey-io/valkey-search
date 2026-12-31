/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_COORDINATOR_SERVER_H_
#define VALKEYSEARCH_SRC_COORDINATOR_SERVER_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "grpcpp/server.h"
#include "grpcpp/server_context.h"
#include "grpcpp/support/server_callback.h"
#include "grpcpp/support/status.h"
#include "src/coordinator/coordinator.grpc.pb.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/query/search.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::coordinator {

struct RemoteResponderSearch;

// Callback invoked by SearchOneArm when one arm has completed (success or
// failure). The caller is responsible for finishing whatever wraps the
// operation (the gRPC reactor for single-arm, the multi-arm completion
// counter for multi-arm).
using ArmCompletionCallback = absl::AnyInvocable<void(grpc::Status)>;

// Holds an arm's completion callback while the arm waits for the main thread.
// RunByMain drops the callback without running it once shutdown starts; the
// holder then completes the arm with UNAVAILABLE, so the arm still completes
// exactly once.
class CompleteArmOnDrop {
 public:
  explicit CompleteArmOnDrop(ArmCompletionCallback on_done)
      : on_done_(std::move(on_done)) {}
  CompleteArmOnDrop(CompleteArmOnDrop&& other) noexcept
      : on_done_(std::exchange(other.on_done_, nullptr)) {}
  CompleteArmOnDrop& operator=(CompleteArmOnDrop&&) = delete;
  ~CompleteArmOnDrop() {
    if (on_done_) {
      std::exchange(on_done_, nullptr)(grpc::Status(
          grpc::StatusCode::UNAVAILABLE, "the server is shutting down"));
    }
  }
  // Takes the callback back; the holder then completes nothing.
  ArmCompletionCallback Release() { return std::exchange(on_done_, nullptr); }

 private:
  ArmCompletionCallback on_done_;
};

// Sends shard replies inline or on a pool, per background-shard-reply.
class ShardReplyDispatcher {
 public:
  explicit ShardReplyDispatcher(vmsdk::ThreadPool* pool) : pool_(pool) {}
  void Dispatch(std::unique_ptr<RemoteResponderSearch> operation);
  // Replies queued on the pool but not started yet (approximate).
  size_t QueuedCount() const { return queued_.load(std::memory_order_relaxed); }

 private:
  vmsdk::ThreadPool* pool_;
  std::atomic<size_t> queued_{0};
};

class Service final : public Coordinator::CallbackService {
 public:
  Service(vmsdk::UniqueValkeyDetachedThreadSafeContext detached_ctx,
          vmsdk::ThreadPool* reader_thread_pool)
      : detached_ctx_(std::move(detached_ctx)),
        reader_thread_pool_(reader_thread_pool),
        reply_dispatcher_(reader_thread_pool) {}
  Service(const Service&) = delete;
  Service& operator=(const Service&) = delete;

  ~Service() override = default;

  static std::pair<grpc::Status, coordinator::InfoIndexPartitionResponse>
  GenerateInfoResponse(const coordinator::InfoIndexPartitionRequest& request);

  grpc::ServerUnaryReactor* GetGlobalMetadata(
      grpc::CallbackServerContext* context,
      const GetGlobalMetadataRequest* request,
      GetGlobalMetadataResponse* response) override;

  grpc::ServerUnaryReactor* SearchIndexPartition(
      grpc::CallbackServerContext* context,
      const SearchIndexPartitionRequest* request,
      SearchIndexPartitionResponse* response) override;

  grpc::ServerUnaryReactor* MultiSearchIndexPartition(
      grpc::CallbackServerContext* context,
      const MultiSearchIndexPartitionRequest* request,
      MultiSearchIndexPartitionResponse* response) override;

  grpc::ServerUnaryReactor* InfoIndexPartition(
      grpc::CallbackServerContext* context,
      const InfoIndexPartitionRequest* request,
      InfoIndexPartitionResponse* response) override;

  size_t QueuedShardReplyCount() const {
    return reply_dispatcher_.QueuedCount();
  }

 private:
  static grpc::Status PerformSlotConsistencyCheck(
      uint64_t expected_slot_fingerprint);

  static grpc::Status PerformIndexConsistencyCheck(
      const IndexFingerprintVersion& expected_fingerprint_version,
      const std::shared_ptr<IndexSchema>& schema);

  // Runs a single-arm search asynchronously. On completion, fills `response`
  // and invokes `on_done`. `on_done` is responsible for finishing whatever
  // wraps the operation (the gRPC reactor for single-arm, the multi-arm
  // completion counter for multi-arm).
  //
  // `multi_arm` says this is one arm of a multi-arm (FT.HYBRID) request, which
  // makes a search failure hard even when the caller allowed partial results:
  // a shard that answers one arm but not the other would contribute one-sided
  // documents to the coordinator's fusion. See RemoteResponderSearch.
  void SearchOneArm(grpc::CallbackServerContext* context,
                    const SearchIndexPartitionRequest& request,
                    SearchIndexPartitionResponse* response,
                    ArmCompletionCallback on_done, bool multi_arm = false);

  // ResourceExhausted when the reader thread pool's queue is at the
  // configured limit.
  absl::Status CheckReaderQueueDepth() const;

  void EnqueueSearchRequest(
      std::unique_ptr<RemoteResponderSearch> vector_search_parameters,
      vmsdk::ThreadPool* reader_thread_pool, ValkeyModuleCtx* detached_ctx,
      SearchIndexPartitionResponse* response,
      std::unique_ptr<vmsdk::StopWatch> latency_sample,
      ArmCompletionCallback on_done);

  vmsdk::UniqueValkeyDetachedThreadSafeContext detached_ctx_;
  vmsdk::ThreadPool* reader_thread_pool_;
  ShardReplyDispatcher reply_dispatcher_;
};

class Server {
 public:
  virtual uint16_t GetPort() const = 0;
  // Shard replies queued on the reader pool; they are not search load.
  virtual size_t QueuedShardReplyCount() const = 0;
  virtual ~Server() = default;
};

class ServerImpl final : public Server {
 public:
  static std::unique_ptr<Server> Create(ValkeyModuleCtx* ctx,
                                        vmsdk::ThreadPool* reader_thread_pool,
                                        uint16_t port);
  ServerImpl(const ServerImpl&) = delete;
  ServerImpl& operator=(const ServerImpl&) = delete;
  uint16_t GetPort() const override { return port_; }
  size_t QueuedShardReplyCount() const override {
    return coordinator_service_->QueuedShardReplyCount();
  }

 private:
  ServerImpl(std::unique_ptr<Service> coordinator_service,
             std::unique_ptr<grpc::Server> server, uint16_t port);

  std::unique_ptr<Service> coordinator_service_{nullptr};
  std::unique_ptr<grpc::Server> server_{nullptr};
  uint16_t port_;
};

}  // namespace valkey_search::coordinator

#endif  // VALKEYSEARCH_SRC_COORDINATOR_SERVER_H_
