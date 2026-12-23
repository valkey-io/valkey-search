/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/coordinator/server.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/base/optimization.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "grpc/grpc.h"
#include "grpcpp/completion_queue.h"
#include "grpcpp/health_check_service_interface.h"
#include "grpcpp/security/server_credentials.h"
#include "grpcpp/server_builder.h"
#include "grpcpp/server_context.h"
#include "grpcpp/support/server_callback.h"
#include "grpcpp/support/status.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/coordinator/grpc_suspender.h"
#include "src/coordinator/metadata_manager.h"
#include "src/coordinator/search_converter.h"
#include "src/coordinator/util.h"
#include "src/index_schema.h"
#include "src/indexes/vector_base.h"
#include "src/metrics.h"
#include "src/query/search.h"
#include "src/schema_manager.h"
#include "src/valkey_search.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/latency_sampler.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::coordinator {

CONTROLLED_SIZE_T(ForceRemoteFailCount, 0);
// Test only: serve searches as a shard that predates content_limit would.
CONTROLLED_BOOLEAN(ForceIgnoreContentLimit, false);
CONTROLLED_SIZE_T(ForceIndexNotFoundError, 0);
CONTROLLED_BOOLEAN(ForceServerQueueDepthExceeded, false);

grpc::ServerUnaryReactor *Service::GetGlobalMetadata(
    grpc::CallbackServerContext *context,
    const GetGlobalMetadataRequest *request,
    GetGlobalMetadataResponse *response) {
  GRPCSuspensionGuard guard(GRPCSuspender::Instance());
  auto latency_sample = SAMPLE_EVERY_N(100);
  grpc::ServerUnaryReactor *reactor = context->DefaultReactor();
  if (!MetadataManager::IsInitialized()) {
    reactor->Finish(grpc::Status(grpc::StatusCode::INTERNAL,
                                 "MetadataManager is not initialized"));
    Metrics::GetStats().coordinator_server_get_global_metadata_failure_cnt++;
    Metrics::GetStats()
        .coordinator_server_get_global_metadata_failure_latency.SubmitSample(
            std::move(latency_sample));
    return reactor;
  }
  vmsdk::RunByMain([reactor, response,
                    latency_sample = std::move(latency_sample)]() mutable {
    response->set_allocated_metadata(const_cast<GlobalMetadata *>(
        MetadataManager::Instance().GetGlobalMetadata().release()));
    reactor->Finish(grpc::Status::OK);
    Metrics::GetStats().coordinator_server_get_global_metadata_success_cnt++;
    Metrics::GetStats()
        .coordinator_server_get_global_metadata_success_latency.SubmitSample(
            std::move(latency_sample));
  });
  return reactor;
}

void RecordSearchMetrics(bool failure,
                         std::unique_ptr<vmsdk::StopWatch> sample) {
  if (failure) {
    Metrics::GetStats().coordinator_server_search_index_partition_failure_cnt++;
    Metrics::GetStats()
        .coordinator_server_search_index_partition_failure_latency.SubmitSample(
            std::move(sample));
  } else {
    Metrics::GetStats().coordinator_server_search_index_partition_success_cnt++;
    Metrics::GetStats()
        .coordinator_server_search_index_partition_success_latency.SubmitSample(
            std::move(sample));
  }
}

// `bounded_content` is set for a request carrying content_limit, where a
// neighbor without content was deliberately left key and score only; it is
// marked so the coordinator can tell it from a result with empty content.
void SerializeNeighbors(SearchIndexPartitionResponse *response,
                        const std::vector<indexes::Neighbor> &neighbors,
                        bool bounded_content) {
  for (const auto &neighbor : neighbors) {
    auto *neighbor_proto = response->add_neighbors();
    neighbor_proto->set_key(std::move(*neighbor.external_id));
    neighbor_proto->set_score(neighbor.score);
    neighbor_proto->set_distance(neighbor.distance);
    if (!neighbor.attribute_contents) {
      neighbor_proto->set_content_omitted(bounded_content);
    } else {
      const auto &attribute_contents = neighbor.attribute_contents.value();
      for (const auto &[identifier, record] : attribute_contents) {
        auto contents = neighbor_proto->add_attribute_contents();
        contents->set_identifier(identifier);
        contents->set_content(vmsdk::ToStringView(record.value.get()));
      }
    }
  }
}

// SearchParameters subclass for remote responder (remote shard in fanout).
// Handles in-flight retry completion by processing neighbors and invoking the
// on_done callback supplied by the wrapping handler. on_done is responsible
// for finishing the gRPC reactor (single-arm) or decrementing the multi-arm
// completion counter and finishing when the last arm reports.
//
// on_done is held through a shared_ptr, not by value: the callback is
// move-only, and EnqueueSearchRequest must keep a handle on it so it can
// still finish the call when the operation is never scheduled (see there).
// It is invoked exactly once -- here, or by EnqueueSearchRequest, never both.
class RemoteResponderSearch : public query::SearchParameters {
 public:
  SearchIndexPartitionResponse *response{nullptr};
  std::shared_ptr<ArmCompletionCallback> on_done;
  std::unique_ptr<vmsdk::StopWatch> latency_sample;
  size_t total_count{0};
  // True when this operation is one arm of a multi-arm (FT.HYBRID) request.
  // A multi-arm shard must answer every arm or none: if it reported one arm's
  // failure as an empty-but-OK result, that shard's documents would enter the
  // coordinator's fusion from the sibling arm only, and their fused score
  // would be wrong with no error anywhere to say so. So partial-results
  // tolerance, which is about losing a whole shard, does not apply per arm.
  bool multi_arm{false};
  // Sends replies for main-thread completions; owned by Service.
  ShardReplyDispatcher *reply_dispatcher{nullptr};
  void QueryCompleteBackground(
      std::unique_ptr<SearchParameters> self) override {
    CHECK(!vmsdk::IsMainThread());
    CHECK(NoProcessingRequired());
    SendReply();
  }

  void QueryCompleteMainThread(
      std::unique_ptr<SearchParameters> self) override {
    CHECK(vmsdk::IsMainThread());
    CHECK(!NoProcessingRequired());
    CHECK(this == self.get());
    CHECK(reply_dispatcher != nullptr);
    // Nothing here needs main, so the dispatcher may free it off main.
    reply_dispatcher->Dispatch(std::unique_ptr<RemoteResponderSearch>(
        static_cast<RemoteResponderSearch *>(self.release())));
  }

  // Serializes the result and finishes the gRPC arm.
  void SendReply() {
    if (!search_result.status.ok() && (!enable_partial_results || multi_arm)) {
      (*on_done)(ToGrpcStatus(search_result.status));
      RecordSearchMetrics(true, std::move(latency_sample));
      return;
    }
    if (cancellation_token.IsCancelled()) {
      (*on_done)({grpc::StatusCode::DEADLINE_EXCEEDED,
                  std::string(query::kTimeoutMsg)});
      RecordSearchMetrics(true, std::move(latency_sample));
      return;
    }
    SerializeNeighbors(response, search_result.neighbors,
                       content_limit.has_value());
    response->set_total_count(search_result.total_count);
    response->set_sortby_keyed_by_lookup_key(sortby_by_lookup_key);
    (*on_done)(grpc::Status::OK);
    RecordSearchMetrics(false, std::move(latency_sample));
  }
};

namespace {
// Pool task: sends the reply, then frees the operation on the pool thread.
class ShardReplyTask {
 public:
  ShardReplyTask(std::unique_ptr<RemoteResponderSearch> operation,
                 std::atomic<size_t> *queued)
      : operation_(std::move(operation)), queued_(queued) {}

  void operator()() {
    // Decrement first: once the reply is sent, Service may be destroyed.
    queued_->fetch_sub(1, std::memory_order_relaxed);
    operation_->SendReply();
    operation_.reset();
  }

 private:
  std::unique_ptr<RemoteResponderSearch> operation_;
  std::atomic<size_t> *queued_;
};

// A reply queued on the reader pool during a write phase waits behind searches
// parked on the index mutex. Offload only when no write is running or queued.
bool PoolCanTakeReply(const RemoteResponderSearch &operation) {
  auto *writer_pool = ValkeySearch::Instance().GetWriterThreadPool();
  if (writer_pool != nullptr && writer_pool->QueueSize() > 0) {
    return false;
  }
  return operation.index_schema != nullptr &&
         !operation.index_schema->GetTimeSlicedMutex().InWritePhase();
}
}  // namespace

void ShardReplyDispatcher::Dispatch(
    std::unique_ptr<RemoteResponderSearch> operation) {
  // A one-thread pool is also running the searches, so a reply queued there
  // waits behind them while main sits idle. Reply inline instead.
  if (pool_ == nullptr || pool_->Size() <= 1 ||
      !options::GetBackgroundShardReply().GetValue()) {
    operation->SendReply();
    return;
  }
  if (!PoolCanTakeReply(*operation)) {
    operation->SendReply();
    return;
  }
  queued_.fetch_add(1, std::memory_order_relaxed);
  // kMax runs the reply ahead of queued searches: a reply behind a deep search
  // queue can miss the client's gRPC deadline after the search already ran.
  auto refused = vmsdk::ScheduleOrReturn(
      *pool_, ShardReplyTask(std::move(operation), &queued_),
      vmsdk::ThreadPool::Priority::kMax);
  if (refused) {
    (*refused)();
  }
}

grpc::Status Service::PerformSlotConsistencyCheck(
    uint64_t expected_slot_fingerprint) {
  // compare slot fingerprint
  // use the cached cluster map for now, refreshing the cluster map would need
  // the client to execute commands at that node, will use new core api in the
  // future
  auto cluster_map = ValkeySearch::Instance().GetClusterMap();
  CHECK(cluster_map);
  auto current_node_shard = cluster_map->GetCurrentNodeShard();
  CHECK(current_node_shard);
  uint64_t my_shard_slot_fingerprint = current_node_shard->slots_fingerprint;
  if (my_shard_slot_fingerprint != expected_slot_fingerprint) {
    return {grpc::StatusCode::FAILED_PRECONDITION, "Slot fingerprint mismatch"};
  }
  return grpc::Status::OK;
}

grpc::Status Service::PerformIndexConsistencyCheck(
    const IndexFingerprintVersion &expected_fingerprint_version,
    const std::shared_ptr<IndexSchema> &schema) {
  if (schema->GetFingerprint() != expected_fingerprint_version.fingerprint() ||
      schema->GetVersion() != expected_fingerprint_version.version()) {
    return {grpc::StatusCode::FAILED_PRECONDITION, "Slot fingerprint mismatch"};
  }
  return grpc::Status::OK;
}

void Service::EnqueueSearchRequest(
    std::unique_ptr<RemoteResponderSearch> search_operation,
    vmsdk::ThreadPool *reader_thread_pool, ValkeyModuleCtx *detached_ctx,
    SearchIndexPartitionResponse *response,
    std::unique_ptr<vmsdk::StopWatch> latency_sample,
    ArmCompletionCallback on_done) {
  search_operation->response = response;
  search_operation->latency_sample = std::move(latency_sample);
  search_operation->reply_dispatcher = &reply_dispatcher_;
  // Keep a handle on the (move-only) completion callback. The operation is
  // about to be moved into SearchAsync, so on failure it is gone and cannot be
  // asked for its callback back; sharing it is what lets this frame finish the
  // call itself.
  auto shared_on_done =
      std::make_shared<ArmCompletionCallback>(std::move(on_done));
  search_operation->on_done = shared_on_done;
  auto status =
      query::SearchAsync(std::move(search_operation), reader_thread_pool,
                         query::SearchMode::kRemote);
  if (!status.ok()) {
    // The reader thread pool refused the task (it is in stop mode), so the
    // operation was destroyed without running and nothing else will ever
    // complete this arm. Terminate it here instead of leaving the caller's
    // reactor -- or, for multi-arm, the completion counter -- unfinished until
    // the client's deadline expires. Never touch `search_operation` here: it
    // was moved from.
    VMSDK_LOG(WARNING, detached_ctx)
        << "Failed to enqueue search request: " << status.message();
    RecordSearchMetrics(true, nullptr);
    (*shared_on_done)(ToGrpcStatus(status));
  }
}

absl::Status Service::CheckReaderQueueDepth() const {
  // Reject partition requests when the reader thread pool is overloaded.
  // Without this, coordinators keep sending work to an already-saturated node
  // while its pair in the shard sits idle. Queued replies are not search load,
  // so leave them out.
  auto configured_limit = options::GetMaxQueryQueueDepth().GetValue();
  if (configured_limit > 0) {
    size_t queued = reader_thread_pool_->QueueSize();
    size_t replies = reply_dispatcher_.QueuedCount();
    size_t searches = queued > replies ? queued - replies : 0;
    if (ForceServerQueueDepthExceeded.GetValue() ||
        searches >= static_cast<size_t>(configured_limit)) {
      return absl::ResourceExhaustedError(query::kQueueDepthMsg);
    }
  }
  return absl::OkStatus();
}

DEV_INTEGER_COUNTER(grpc, search_index_rpc_requests);

void Service::SearchOneArm(grpc::CallbackServerContext *context,
                           const SearchIndexPartitionRequest &request,
                           SearchIndexPartitionResponse *response,
                           ArmCompletionCallback on_done, bool multi_arm) {
  search_index_rpc_requests.Increment();
  auto latency_sample = SAMPLE_EVERY_N(100);
  auto StatusWrapper = [&]() -> absl::Status {
    auto search_operation = std::make_unique<RemoteResponderSearch>();
    VMSDK_RETURN_IF_ERROR(GRPCSearchRequestToParameters(
        request, context, search_operation.get()));
    if (ForceIgnoreContentLimit.GetValue()) {
      search_operation->content_limit.reset();
    }
    search_operation->multi_arm = multi_arm;

    // perform index consistency check (index fingerprint/version), required
    auto schema = SchemaManager::Instance()
                      .GetIndexSchema(search_operation->db_num,
                                      search_operation->index_schema_name)
                      .value();
    VMSDK_RETURN_IF_ERROR(ToAbslStatus(PerformIndexConsistencyCheck(
        request.index_fingerprint_version(), schema)));

    if (request.enable_consistency()) {
      // Perform slot consistency check
      VMSDK_RETURN_IF_ERROR(ToAbslStatus(
          PerformSlotConsistencyCheck(request.slot_fingerprint())));
    }
    // Consistency checks passed, now enqueue the search
    VMSDK_RETURN_IF_ERROR(CheckReaderQueueDepth());
    // Apply queued MULTI/EXEC writes first, as a local query does. The queue
    // belongs to the main thread, so only writes not yet applied cost a hop.
    if (ABSL_PREDICT_FALSE(
            search_operation->index_schema->HasQueuedMultiMutations())) {
      vmsdk::RunByMain([this, search_operation = std::move(search_operation),
                        response, latency_sample = std::move(latency_sample),
                        completion =
                            CompleteArmOnDrop(std::move(on_done))]() mutable {
        ArmCompletionCallback on_done = completion.Release();
        search_operation->index_schema->EnsureMultiQueueAppliedFromEventLoop();
        // The wait for the main thread may have filled the reader queue.
        if (auto status = CheckReaderQueueDepth(); !status.ok()) {
          RecordSearchMetrics(true, std::move(latency_sample));
          on_done(ToGrpcStatus(status));
          return;
        }
        EnqueueSearchRequest(std::move(search_operation), reader_thread_pool_,
                             detached_ctx_.get(), response,
                             std::move(latency_sample), std::move(on_done));
      });
      return absl::OkStatus();
    }
    EnqueueSearchRequest(std::move(search_operation), reader_thread_pool_,
                         detached_ctx_.get(), response,
                         std::move(latency_sample), std::move(on_done));
    return absl::OkStatus();
  };
  auto status = StatusWrapper();
  if (!status.ok()) {
    RecordSearchMetrics(true, std::move(latency_sample));
    if (on_done) {
      on_done(ToGrpcStatus(status));
    }
  }
}

grpc::ServerUnaryReactor *Service::SearchIndexPartition(
    grpc::CallbackServerContext *context,
    const SearchIndexPartitionRequest *request,
    SearchIndexPartitionResponse *response) {
  GRPCSuspensionGuard guard(GRPCSuspender::Instance());
  grpc::ServerUnaryReactor *reactor = context->DefaultReactor();
  SearchOneArm(context, *request, response,
               [reactor](grpc::Status s) { reactor->Finish(s); });
  return reactor;
}

grpc::ServerUnaryReactor *Service::MultiSearchIndexPartition(
    grpc::CallbackServerContext *context,
    const MultiSearchIndexPartitionRequest *request,
    MultiSearchIndexPartitionResponse *response) {
  GRPCSuspensionGuard guard(GRPCSuspender::Instance());
  grpc::ServerUnaryReactor *reactor = context->DefaultReactor();
  const int n = request->sub_requests_size();

  if (n == 0) {
    reactor->Finish(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                                 "MultiSearch with no arms"));
    return reactor;
  }

  // 1. Validate cross-arm field equality against sub_requests[0].
  const auto &head = request->sub_requests(0);
  for (int i = 1; i < n; ++i) {
    const auto &sub = request->sub_requests(i);
    if (sub.db_num() != head.db_num() ||
        sub.index_schema_name() != head.index_schema_name() ||
        sub.index_fingerprint_version().fingerprint() !=
            head.index_fingerprint_version().fingerprint() ||
        sub.index_fingerprint_version().version() !=
            head.index_fingerprint_version().version() ||
        sub.slot_fingerprint() != head.slot_fingerprint() ||
        sub.timeout_ms() != head.timeout_ms()) {
      reactor->Finish(grpc::Status(
          grpc::StatusCode::INVALID_ARGUMENT,
          "MultiSearch sub-requests must share db_num, index_schema_name, "
          "index_fingerprint_version, slot_fingerprint, and timeout_ms"));
      return reactor;
    }
  }

  // 2. Pre-allocate per-arm response slots so they can be filled concurrently.
  for (int i = 0; i < n; ++i) {
    response->add_sub_responses();
  }

  // 3. Shared completion bookkeeping: held alive by each per-arm callback's
  //    shared_ptr capture; the reactor finishes when the last arm completes.
  struct Completion {
    grpc::ServerUnaryReactor *reactor{nullptr};
    std::atomic<int> remaining;
    absl::Mutex mu;
    // First arm error, if any. A per-arm internal failure is a transport-level
    // error and must be reported as the reactor's gRPC status (not swallowed as
    // OK), so gRPC interceptors and node failure counters observe it.
    grpc::Status first_error ABSL_GUARDED_BY(mu);
  };
  auto completion = std::make_shared<Completion>();
  completion->reactor = reactor;
  completion->remaining.store(n, std::memory_order_relaxed);

  // 4. Dispatch each arm in parallel via SearchOneArm.
  for (int i = 0; i < n; ++i) {
    auto *sub_resp = response->mutable_sub_responses(i);
    SearchOneArm(
        context, request->sub_requests(i), sub_resp->mutable_response(),
        [sub_resp, completion, i](grpc::Status s) {
          if (s.ok()) {
            s = ToGrpcStatus(
                query::ForcedMultiArmFailure(static_cast<size_t>(i)));
          }
          sub_resp->set_grpc_code(static_cast<uint32_t>(s.error_code()));
          if (!s.ok()) {
            sub_resp->set_error_message(s.error_message());
            absl::MutexLock lock(&completion->mu);
            if (completion->first_error.ok()) {
              completion->first_error = s;
            }
          }
          if (completion->remaining.fetch_sub(1, std::memory_order_acq_rel) ==
              1) {
            grpc::Status final_status;
            {
              absl::MutexLock lock(&completion->mu);
              final_status = completion->first_error;
            }
            completion->reactor->Finish(final_status);
          }
        },
        /*multi_arm=*/true);
  }
  return reactor;
}

std::pair<grpc::Status, coordinator::InfoIndexPartitionResponse>
Service::GenerateInfoResponse(
    const coordinator::InfoIndexPartitionRequest &request) {
  vmsdk::VerifyMainThread();
  uint32_t db_num = request.db_num();
  std::string index_name = request.index_name();
  coordinator::InfoIndexPartitionResponse response;
  // test path: simulate index not found error
  if (ForceIndexNotFoundError.GetValue() > 0) {
    ForceIndexNotFoundError.Decrement();
    std::string test_error_str =
        "Test Error: Index " + index_name + " not found";
    response.set_exists(false);
    response.set_index_name(index_name);
    response.set_error(test_error_str);
    response.set_error_type(coordinator::FanoutErrorType::INDEX_NAME_ERROR);
    grpc::Status error_status(grpc::StatusCode::NOT_FOUND, test_error_str);
    return std::make_pair(error_status, response);
  }
  auto status_or_schema =
      SchemaManager::Instance().GetIndexSchema(db_num, index_name);
  if (!status_or_schema.ok()) {
    response.set_exists(false);
    response.set_index_name(index_name);
    response.set_error(status_or_schema.status().ToString());
    response.set_error_type(coordinator::FanoutErrorType::INDEX_NAME_ERROR);
    grpc::Status error_status(grpc::StatusCode::NOT_FOUND,
                              status_or_schema.status().ToString());
    return std::make_pair(error_status, response);
  }
  auto schema = std::move(status_or_schema.value());

  auto set_inconsistent_error = [&]() {
    response.set_exists(true);
    response.set_index_name(index_name);
    response.set_error(
        "Index fingerprint/version or slot fingerprint mismatch");
    response.set_error_type(
        coordinator::FanoutErrorType::INCONSISTENT_STATE_ERROR);
    VMSDK_LOG_EVERY_N_SEC(NOTICE, nullptr, 1)
        << "Fingerprint, version or slot "
           "fingerprint mismatch at server.cc";
    grpc::Status error_status(
        grpc::StatusCode::FAILED_PRECONDITION,
        "Cluster not in a consistent state, please retry.");
    return std::make_pair(error_status, response);
  };

  // perform index consistency check (index fingerprint/version), required
  if (!request.has_index_fingerprint_version()) {
    return set_inconsistent_error();
  } else {
    auto consistency_status = PerformIndexConsistencyCheck(
        request.index_fingerprint_version(), schema);
    if (!consistency_status.ok()) {
      return set_inconsistent_error();
    }
  }

  // perform slot consistency check if in CONSISTENT mode only
  if (request.require_consistency()) {
    auto slot_consistency_status =
        PerformSlotConsistencyCheck(request.slot_fingerprint());
    if (!slot_consistency_status.ok()) {
      return set_inconsistent_error();
    }
  }

  schema->EnsureMultiQueueAppliedFromEventLoop();
  IndexSchema::InfoIndexPartitionData data =
      schema->GetInfoIndexPartitionData();

  response.set_exists(true);
  response.set_index_name(index_name);
  response.set_db_num(db_num);
  response.set_num_docs(data.num_docs);
  response.set_num_records(data.num_records);
  response.set_hash_indexing_failures(data.hash_indexing_failures);
  response.set_backfill_scanned_count(data.backfill_scanned_count);
  response.set_backfill_db_size(data.backfill_db_size);
  response.set_backfill_inqueue_tasks(data.backfill_inqueue_tasks);
  response.set_backfill_complete_percent(data.backfill_complete_percent);
  response.set_backfill_in_progress(data.backfill_in_progress);
  response.set_mutation_queue_size(data.mutation_queue_size);
  response.set_recent_mutations_queue_delay(data.recent_mutations_queue_delay);
  response.set_state(data.state);
  for (const auto &[alias, attr] : schema->GetAttributes()) {
    auto *attr_info = response.add_attributes();
    attr_info->set_identifier(attr.GetIdentifier());
    attr_info->set_alias(alias);
    attr_info->set_user_indexed_memory(schema->GetSize(alias));
    attr_info->set_num_records(attr.GetIndex()->GetTrackedKeyCount());
  }
  return std::make_pair(grpc::Status::OK, response);
}

grpc::ServerUnaryReactor *Service::InfoIndexPartition(
    grpc::CallbackServerContext *context,
    const InfoIndexPartitionRequest *request,
    InfoIndexPartitionResponse *response) {
  GRPCSuspensionGuard guard(GRPCSuspender::Instance());
  auto latency_sample = SAMPLE_EVERY_N(100);
  grpc::ServerUnaryReactor *reactor = context->DefaultReactor();
  // simulate grpc failure for testing only
  if (ForceRemoteFailCount.GetValue() > 0) {
    ForceRemoteFailCount.Decrement();
    reactor->Finish(grpc::Status(grpc::StatusCode::UNAVAILABLE,
                                 "Simulated remote failure for testing"));
    return reactor;
  }
  vmsdk::RunByMain([reactor, response, request,
                    latency_sample = std::move(latency_sample)]() mutable {
    auto [status, info_response] = Service::GenerateInfoResponse(*request);
    *response = std::move(info_response);
    reactor->Finish(status);
  });
  return reactor;
}

ServerImpl::ServerImpl(std::unique_ptr<Service> coordinator_service,
                       std::unique_ptr<grpc::Server> server, uint16_t port)
    : coordinator_service_(std::move(coordinator_service)),
      server_(std::move(server)),
      port_(port) {}

std::unique_ptr<Server> ServerImpl::Create(
    ValkeyModuleCtx *ctx, vmsdk::ThreadPool *reader_thread_pool,
    uint16_t port) {
  std::string server_address = absl::StrCat("[::]:", port);
  grpc::EnableDefaultHealthCheckService(true);
  std::shared_ptr<grpc::ServerCredentials> creds =
      grpc::InsecureServerCredentials();
  auto coordinator_service = std::make_unique<Service>(
      vmsdk::MakeUniqueValkeyDetachedThreadSafeContext(ctx),
      reader_thread_pool);
  grpc::ServerBuilder builder;
  builder.AddListeningPort(server_address, creds);
  // Set the SO_REUSEADDR option
  builder.AddChannelArgument(GRPC_ARG_ALLOW_REUSEPORT, 1);
  builder.RegisterService(coordinator_service.get());
  builder.AddChannelArgument(GRPC_ARG_MINIMAL_STACK, 1);
  builder.AddChannelArgument(GRPC_ARG_OPTIMIZATION_TARGET, "latency");
  builder.AddChannelArgument(GRPC_ARG_TCP_TX_ZEROCOPY_ENABLED, 1);
  auto server = builder.BuildAndStart();
  if (server == nullptr) {
    VMSDK_LOG(WARNING, ctx)
        << "Failed to start Coordinator Server on port " << port;
    for (size_t attempt = 2; attempt <= 10; ++attempt) {
      std::string lsof_cmd =
          "lsof -i :" + std::to_string(port) + " 2>/dev/null";
      FILE *pipe = popen(lsof_cmd.c_str(), "r");
      if (pipe) {
        char buffer[256];
        VMSDK_LOG(WARNING, ctx)
            << "Diagnosing other usage with this shell command:";
        VMSDK_LOG(WARNING, ctx) << ">> lsof -i: " << port;
        while (fgets(buffer, sizeof(buffer), pipe)) {
          std::string line(buffer);
          if (!line.empty() && line.back() == '\n') {
            line.pop_back();
          }
          VMSDK_LOG(WARNING, ctx) << ">> " << line;
        }
        VMSDK_LOG(WARNING, ctx) << ">> <end of lsof output>";
        pclose(pipe);
      } else {
        VMSDK_LOG(WARNING, ctx) << "Could not check port " << port << " usage";
      }
      std::this_thread::sleep_for(
          std::chrono::milliseconds(100 * attempt));  // backoff
      VMSDK_LOG(WARNING, ctx)
          << "Retrying to start Coordinator Server (attempt " << attempt << ")";
      server = builder.BuildAndStart();
      if (server != nullptr) {
        VMSDK_LOG(NOTICE, ctx)
            << "Successfully started Coordinator Server on " << server_address
            << " after " << attempt << " attempts";
        break;
      }
    }
    VMSDK_LOG(WARNING, ctx)
        << "Failed to start Coordinator Server on " << server_address;
    return nullptr;
  }
  VMSDK_LOG(NOTICE, ctx) << "Coordinator Server listening on "
                         << server_address;
  return std::unique_ptr<Server>(
      new ServerImpl(std::move(coordinator_service), std::move(server), port));
}

}  // namespace valkey_search::coordinator
