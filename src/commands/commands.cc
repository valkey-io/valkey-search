/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/commands/commands.h"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <vector>

#include "fanout.h"
#include "ft_create_parser.h"
#include "src/acl.h"
#include "src/commands/ft_search.h"
#include "src/metrics.h"
#include "src/query/fanout.h"
#include "src/query/multi_search.h"
#include "src/query/search.h"
#include "src/schema_manager.h"
#include "src/valkey_search.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/blocked_client.h"
#include "vmsdk/src/cluster_map.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/utils.h"

namespace valkey_search {

// Number of in-flight query operations (FT.SEARCH / FT.AGGREGATE), reported as
// the count of currently-live SearchParameters objects. A SearchParameters is
// alive for the whole duration of a (possibly asynchronous) query - while
// queued on the reader thread pool, awaiting main-thread completion, or pending
// background cleanup - and holds the shared_ptr to the IndexSchema it queries.
// Exposed as a developer-visible INFO field (search_async_queries_in_flight) so
// tests can wait for the system to become idle before shutting the server down,
// avoiding spurious leak reports from in-flight query state at process exit.
static vmsdk::info_field::Integer async_queries_in_flight(
    "query", "async_queries_in_flight",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([]() -> long long {
      return query::GetSearchParametersInFlight();
    }));

namespace async {

struct Result {
  cancel::Token cancellation_token;
  absl::Status status;
  std::unique_ptr<QueryCommand> parameters;
};

int Timeout(ValkeyModuleCtx *ctx, [[maybe_unused]] ValkeyModuleString **argv,
            [[maybe_unused]] int argc) {
  return ValkeyModule_ReplyWithError(ctx, query::kTimeoutMsg.data());
}

int Reply(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
  auto *parameters = static_cast<QueryCommand *>(
      ValkeyModule_GetBlockedClientPrivateData(ctx));
  CHECK(parameters != nullptr);

  // Check if operation failed first to get the actual error message
  if (!parameters->search_result.status.ok()) {
    ++Metrics::GetStats().query_failed_requests_cnt;
    return ValkeyModule_ReplyWithError(
        ctx, parameters->search_result.status.message().data());
  }
  // Check if operation was cancelled and partial results are disabled
  if (!parameters->enable_partial_results &&
      parameters->cancellation_token.IsCancelled()) {
    ++Metrics::GetStats().query_failed_requests_cnt;
    return ValkeyModule_ReplyWithError(ctx, query::kTimeoutMsg.data());
  }
  parameters->SendReply(ctx, parameters->search_result);
  return VALKEYMODULE_OK;
}

void Free([[maybe_unused]] ValkeyModuleCtx *ctx, void *privdata) {
  auto *parameters = static_cast<QueryCommand *>(privdata);
  if (parameters->adopted_by_cursor) {
    return;  // Now owned by the cursor table.
  }
  // Some things can only be cleaned up on the main thread.
  // We need to do this here.
  parameters->ReleaseMainThreadState();
  ValkeySearch::Instance().ScheduleSearchResultCleanup(
      [parameters]() { delete parameters; });
}

}  // namespace async

CONTROLLED_BOOLEAN(ForceReplicasOnly, false);
DEV_INTEGER_COUNTER(stats, single_slot_queries);

// Duck-typed over Cmd: only requires an `index_schema` member. Used by
// ExecuteCommand<Cmd>; declared before that template so its body is visible
// at the template's point of instantiation.
template <typename Cmd>
bool IsSingleSlotQueryRoutedToLocalNode(ValkeyModuleCtx *ctx,
                                        const Cmd &parameters) {
  if (!parameters.index_schema) {
    return false;
  }

  const auto &single_slot_number =
      parameters.index_schema->GetSingleSlotNumber();
  if (!single_slot_number.has_value()) {
    return false;
  }

  const auto cluster_map = ValkeySearch::Instance().GetOrRefreshClusterMap(ctx);
  return cluster_map && cluster_map->IOwnSlot(*single_slot_number);
}

// Duck-typed over Cmd: only requires an `index_schema` member. Used by
// ExecuteCommand<Cmd>; declared before that template so its body is visible
// at the template's point of instantiation.
template <typename Cmd>
std::vector<vmsdk::cluster_map::NodeInfo> ComputeSearchTargetsT(
    ValkeyModuleCtx *ctx, const Cmd &parameters) {
  auto mode = ForceReplicasOnly.GetValue()
                  ? vmsdk::cluster_map::FanoutTargetMode::kOneReplicaPerShard
                  : vmsdk::cluster_map::FanoutTargetMode::kRandom;
  auto cluster_map = ValkeySearch::Instance().GetOrRefreshClusterMap(ctx);
  const auto &single_slot_number =
      parameters.index_schema->GetSingleSlotNumber();
  if (single_slot_number.has_value()) {
    single_slot_queries.Increment();
    return cluster_map->GetTargetsForSlot(
        mode, query::fanout::IsSystemUnderLowUtilization(),
        *single_slot_number);
  } else {
    return cluster_map->GetTargets(
        mode, query::fanout::IsSystemUnderLowUtilization());
  }
}

CONTROLLED_BOOLEAN(ForceInvalidIndexFingerprint, false);
CONTROLLED_BOOLEAN(ForceQueueDepthExceeded, false);

// Generic dispatch shared by FT.SEARCH, FT.AGGREGATE, FT.HYBRID. Cmd-specific
// behavior lives in the static hooks: Cmd::ParseAfterIndex, ExecuteSyncLocal,
// DispatchLocalAsync, DispatchFanoutAsync.
template <typename Cmd>
absl::Status ExecuteCommand(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                            int argc, std::unique_ptr<Cmd> parameters) {
  auto status = [&]() -> absl::Status {
    auto &schema_manager = SchemaManager::Instance();
    vmsdk::ArgsIterator itr{argv + 1, argc - 1};
    VMSDK_RETURN_IF_ERROR(
        vmsdk::ParseParamValue(itr, parameters->index_schema_name));

    uint32_t db_num = ValkeyModule_GetSelectedDb(ctx);
    parameters->db_num = db_num;

    VMSDK_ASSIGN_OR_RETURN(
        parameters->index_schema,
        schema_manager.GetIndexSchema(db_num, parameters->index_schema_name));
    parameters->timeout_ms =
        parameters->index_schema->GetQueryTimeoutMs().value_or(
            options::GetDefaultTimeoutMs().GetValue());
    VMSDK_RETURN_IF_ERROR(Cmd::ParseAfterIndex(*parameters, itr));
    parameters->cancellation_token =
        cancel::Make(parameters->timeout_ms, nullptr);
    VMSDK_RETURN_IF_ERROR(
        AclPrefixCheck(ctx, acl::KeyAccess::kRead,
                       parameters->index_schema->GetKeyPrefixes()));

    parameters->index_schema->ProcessMultiQueue();

    const bool inside_multi_exec = vmsdk::MultiOrLua(ctx);
    const bool do_fanout = ValkeySearch::Instance().UsingCoordinator() &&
                           ValkeySearch::Instance().IsCluster() &&
                           !parameters->local_only;

    if (ABSL_PREDICT_FALSE(inside_multi_exec && do_fanout) &&
        !IsSingleSlotQueryRoutedToLocalNode(ctx, *parameters)) {
      return absl::InvalidArgumentError(
          "MULTI/EXEC or Lua script are not supported in CME mode unless the "
          "query targets a single-slot index on the local node.");
    }

    if (ABSL_PREDICT_FALSE(!ValkeySearch::Instance().SupportParallelQueries() ||
                           inside_multi_exec)) {
      return Cmd::ExecuteSyncLocal(ctx, std::move(parameters));
    }

    std::vector<vmsdk::cluster_map::NodeInfo> search_targets;
    if (do_fanout) {
      search_targets = ComputeSearchTargetsT(ctx, *parameters);
      if (search_targets.empty()) {
        return absl::InternalError("No available nodes to execute the query");
      }
    }

    // Reject queries before creating a blocked client if the reader thread
    // pool queue is too deep. Covers both fanout and single-node paths.
    // No scaling factor needed — each node protects its own queue via the
    // server-side check in coordinator/server.cc.
    // Queued shard replies are not search load, so leave them out.
    auto configured_limit = options::GetMaxQueryQueueDepth().GetValue();
    if (configured_limit > 0) {
      size_t queued =
          ValkeySearch::Instance().GetReaderThreadPool()->QueueSize();
      auto *server = ValkeySearch::Instance().GetCoordinatorServer();
      size_t replies = server ? server->QueuedShardReplyCount() : 0;
      size_t searches = queued > replies ? queued - replies : 0;
      if (ForceQueueDepthExceeded.GetValue() ||
          searches >= static_cast<size_t>(configured_limit)) {
        return absl::ResourceExhaustedError(query::kQueueDepthMsg);
      }
    }

    if (do_fanout) {
      // get index fingerprint and version
      if (ForceInvalidIndexFingerprint.GetValue()) {
        // test only: simulate invalid index fingerprint and version
        parameters->index_fingerprint_version.set_fingerprint(404);
        parameters->index_fingerprint_version.set_version(404);
      } else {
        parameters->index_fingerprint_version.set_fingerprint(
            parameters->index_schema->GetFingerprint());
        parameters->index_fingerprint_version.set_version(
            parameters->index_schema->GetVersion());
      }

      return Cmd::DispatchFanoutAsync(
          ctx, std::move(parameters), search_targets,
          ValkeySearch::Instance().GetCoordinatorClientPool(),
          ValkeySearch::Instance().GetReaderThreadPool());
    }
    return Cmd::DispatchLocalAsync(
        ctx, std::move(parameters),
        ValkeySearch::Instance().GetReaderThreadPool());
  }();
  if (!status.ok()) {
    ++Metrics::GetStats().query_failed_requests_cnt;
  }
  return status;
}

void QueryCommand::ReleaseMainThreadState() {
  index_schema = nullptr;
  // return_attributes holds ValkeyModuleStrings retained from client argv.
  // Must be freed on the main thread to avoid racing with freeClientArgv().
  return_attributes.clear();
  score_as = nullptr;
}

// ----- Static hooks on QueryCommand consumed by ExecuteCommand -----

absl::Status QueryCommand::ParseAfterIndex(QueryCommand &cmd,
                                           vmsdk::ArgsIterator &itr) {
  VMSDK_RETURN_IF_ERROR(
      vmsdk::ParseParamValue(itr, cmd.parse_vars.query_string));
  VMSDK_RETURN_IF_ERROR(cmd.ParseCommand(itr));
  cmd.parse_vars.ClearAtEndOfParse();
  return absl::OkStatus();
}

absl::Status QueryCommand::ExecuteSyncLocal(ValkeyModuleCtx *ctx,
                                            std::unique_ptr<QueryCommand> cmd) {
  const absl::Time deadline = absl::Now() + absl::Milliseconds(cmd->timeout_ms);
  VMSDK_RETURN_IF_ERROR(query::Search(*cmd, query::SearchMode::kLocal));
  if (!cmd->search_result.status.ok()) {
    ValkeyModule_ReplyWithError(ctx,
                                cmd->search_result.status.message().data());
    ++Metrics::GetStats().query_failed_requests_cnt;
    return absl::OkStatus();
  }
  if (!cmd->enable_partial_results && cmd->cancellation_token.IsCancelled()) {
    ValkeyModule_ReplyWithError(ctx, query::kTimeoutMsg.data());
    ++Metrics::GetStats().query_failed_requests_cnt;
    return absl::OkStatus();
  }
  // SendReply revalidates text predicates against a key's index unlocked,
  // which is only correct and safe once its in-flight mutation is applied.
  // A synchronous reply cannot park this query, so block here, bounded by
  // its timeout.
  if (cmd->GetContentProcessing() == query::kContentionCheckRequired &&
      !cmd->index_schema->WaitForContendedKeys(cmd->search_result.neighbors,
                                               deadline)) {
    ValkeyModule_ReplyWithError(ctx, query::kTimeoutMsg.data());
    ++Metrics::GetStats().query_failed_requests_cnt;
    return absl::OkStatus();
  }
  cmd->SendReply(ctx, cmd->search_result);
  // The SORTBY fallback candidates are no longer needed: free them off the main
  // thread, as ResolveContent does, and before a cursor can adopt the command.
  if (!cmd->search_result.sortby_candidates.empty()) {
    ValkeySearch::Instance().ScheduleUtilityTask(
        [candidates = std::move(cmd->search_result.sortby_candidates)]() {});
    cmd->search_result.sortby_candidates.clear();
  }
  if (cmd->adopted_by_cursor) {
    cmd.release();  // Now owned by the cursor table.
    return absl::OkStatus();
  }
  ValkeySearch::Instance().ScheduleSearchResultCleanup(
      [neighbors = std::move(cmd->search_result.neighbors)]() mutable {
        // destructor runs when lambda completes
      });
  return absl::OkStatus();
}

absl::Status QueryCommand::DispatchLocalAsync(ValkeyModuleCtx *ctx,
                                              std::unique_ptr<QueryCommand> cmd,
                                              vmsdk::ThreadPool *pool) {
  cmd->blocked_client = vmsdk::BlockedClient(ctx, async::Reply, async::Timeout,
                                             async::Free, cmd->timeout_ms);
  cmd->blocked_client->MeasureTimeStart();
  return query::SearchAsync(std::move(cmd), pool, query::SearchMode::kLocal);
}

size_t QueryCommand::ContentNeededEnd(const query::SearchResult &result) const {
  return result.GetSerializationRange(*this).end_index;
}

void QueryCommand::RestartWithFullContent(
    std::unique_ptr<query::SearchParameters> self) const {
  CHECK(self.get() == this);
  vmsdk::VerifyMainThread();
  auto &command = static_cast<QueryCommand &>(*self);
  // The restart may use only the time left, at least 1 ms: its shards start
  // their own timeouts when the request arrives.
  if (auto remaining = command.cancellation_token.RemainingMs()) {
    command.timeout_ms = std::max<uint64_t>(1, *remaining);
  }
  // Round 1's local search; its results are gone.
  command.local_responder_.reset();
  // Current targets: a slot that moved since round 1 is searched on its new
  // owner.
  auto ctx = vmsdk::MakeUniqueValkeyThreadSafeContext(nullptr);
  auto search_targets = ComputeSearchTargetsT(ctx.get(), command);
  if (search_targets.empty()) {
    command.search_result.status =
        absl::InternalError("No available nodes to execute the query");
    command.QueryCompleteMainThread(std::move(self));
    return;
  }
  auto status = query::fanout::PerformSearchFanoutAsync(
      ctx.get(), search_targets,
      ValkeySearch::Instance().GetCoordinatorClientPool(), std::move(self),
      ValkeySearch::Instance().GetReaderThreadPool(),
      query::fanout::ContentBounding::kDisabled);
  if (!status.ok()) {
    VMSDK_LOG_EVERY_N_SEC(WARNING, nullptr, 1)
        << "Failed to restart FT.SEARCH with full content: "
        << status.message();
  }
}

absl::Status QueryCommand::DispatchFanoutAsync(
    ValkeyModuleCtx *ctx, std::unique_ptr<QueryCommand> cmd,
    std::vector<vmsdk::cluster_map::NodeInfo> &search_targets,
    coordinator::ClientPool *client_pool, vmsdk::ThreadPool *pool) {
  cmd->blocked_client = vmsdk::BlockedClient(ctx, async::Reply, async::Timeout,
                                             async::Free, cmd->timeout_ms);
  cmd->blocked_client->MeasureTimeStart();
  return query::fanout::PerformSearchFanoutAsync(
      ctx, search_targets, client_pool, std::move(cmd), pool);
}

absl::Status QueryCommand::Execute(ValkeyModuleCtx *ctx,
                                   ValkeyModuleString **argv, int argc,
                                   std::unique_ptr<QueryCommand> parameters) {
  return ExecuteCommand<QueryCommand>(ctx, argv, argc, std::move(parameters));
}

// Explicit instantiations for the two Cmd types we ship: QueryCommand
// (FT.SEARCH, FT.AGGREGATE) and MultiSearchParameters (FT.HYBRID).
template absl::Status ExecuteCommand<QueryCommand>(
    ValkeyModuleCtx *, ValkeyModuleString **, int,
    std::unique_ptr<QueryCommand>);
template absl::Status ExecuteCommand<query::MultiSearchParameters>(
    ValkeyModuleCtx *, ValkeyModuleString **, int,
    std::unique_ptr<query::MultiSearchParameters>);

void QueryCommand::QueryCompleteImpl(
    std::unique_ptr<SearchParameters> parameters) {
  blocked_client->SetReplyPrivateData(parameters.release());
  blocked_client->UnblockClient();
}

void QueryCommand::QueryCompleteBackground(
    std::unique_ptr<SearchParameters> parameters) {
  CHECK(!vmsdk::IsMainThread());
  QueryCompleteImpl(std::move(parameters));
}

void QueryCommand::QueryCompleteMainThread(
    std::unique_ptr<SearchParameters> parameters) {
  CHECK(vmsdk::IsMainThread());
  QueryCompleteImpl(std::move(parameters));
}

}  // namespace valkey_search
