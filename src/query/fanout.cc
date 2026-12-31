/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/fanout.h"

#include <netinet/in.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "grpcpp/support/status.h"
#include "src/attribute_data_type.h"
#include "src/commands/ft_aggregate_parser.h"
#include "src/coordinator/client_pool.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/coordinator/search_converter.h"
#include "src/coordinator/util.h"
#include "src/index_schema.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/vector_base.h"
#include "src/metrics.h"
#include "src/query/fanout_content_bounding.h"
#include "src/query/multi_search.h"
#include "src/query/search.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search.h"
#include "valkey_search_options.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::query::fanout {

CONTROLLED_BOOLEAN(ForceInvalidSlotFingerprint, false);

struct NeighborComparator {
  // Selects the shard-local tie order so coordinator top-K agrees with it.
  explicit NeighborComparator(const SearchParameters &params)
      : prefer_smaller_key(params.knn && params.knn->PreferSmallerKey()) {}

  bool prefer_smaller_key;
  // Keeps the worst retained hit at the root of the merge heap.
  bool operator()(const indexes::Neighbor &a,
                  const indexes::Neighbor &b) const {
    // Max heap on distance, to pop off the furthest vector during KNN
    // aggregation. Hybrid text=>[KNN] sets score to text relevance, so key on
    // distance (not score) to evict correctly. Non-vector queries all have
    // distance 0 and are never evicted (see AddResult), falling to the
    // tie-break.
    if (a.distance != b.distance) {
      return a.distance < b.distance;
    }
    // Secondary sort: by key for consistent ordering when distances are equal.
    // The full string compare is required because for external keys there is no
    // guarantee of the stability of the InternedStringPtr across invocations.
    // Some indexes order equal distances by ascending key. Keep
    // the largest tied key at the heap root so it is evicted first.
    if (prefer_smaller_key) return a.external_id->Str() < b.external_id->Str();
    return a.external_id->Str() > b.external_id->Str();
  }
};

namespace {

// Removes the neighbors without content from position `first` on.
void DropKeyOnlyFrom(std::vector<indexes::Neighbor> &neighbors, size_t first) {
  first = std::min(first, neighbors.size());
  neighbors.erase(std::remove_if(neighbors.begin() + first, neighbors.end(),
                                 [](const indexes::Neighbor &neighbor) {
                                   return !neighbor.attribute_contents;
                                 }),
                  neighbors.end());
}

}  // namespace

// SearchPartitionResultsTracker is a thread-safe class that tracks the results
// of a query fanout. It aggregates the results from multiple nodes and returns
// the top k results to the callback.
struct SearchPartitionResultsTracker {
  absl::Mutex mutex;
  // Holds the LocalResponderSearch after it completes, keeping its
  // SearchParameters fields (return_attributes, sortby_parameter, etc.) alive.
  // Neighbors moved from the local search into `results` contain RecordsMap
  // entries whose string_view keys point into those fields. Without this, the
  // LocalResponderSearch would be destroyed immediately after adding its
  // results to the tracker, leaving dangling string_view keys that are read
  // when the priority queue reallocates (triggering absl::flat_hash_map rehash
  // on move).
  //
  // Since there can only be a single LocalResponder, this doesn't need a lock.
  //
  std::unique_ptr<SearchParameters> local_responder_;
  const NeighborComparator order;
  std::priority_queue<indexes::Neighbor, std::vector<indexes::Neighbor>,
                      NeighborComparator>
      results ABSL_GUARDED_BY(mutex);
  int outstanding_requests ABSL_GUARDED_BY(mutex);
  std::unique_ptr<SearchParameters> parameters ABSL_GUARDED_BY(mutex);
  // Error tracking
  std::atomic_bool consistency_failed{false};
  std::atomic<size_t> accumulated_total_count{0};
  std::atomic_bool has_successful_node{false};  // Whether any node succeeded
  absl::Status node_error ABSL_GUARDED_BY(mutex);

  // Silent mode (FT.HYBRID multi-arm fanout): when meta_tracker_ is set, the
  // destructor reports this arm's merged result to the meta-tracker instead of
  // unblocking a client directly. arm_index_ identifies which arm this tracker
  // serves.
  std::shared_ptr<query::MultiSearchTracker> meta_tracker_;
  size_t arm_index_{0};

  // Records the replies' content sizes and where the winners came from, if
  // this query is sampled for bounded content planning
  // (fanout_content_bounding.h).
  std::shared_ptr<const FanoutSampler> sampler;
  // For a sampled query: the target index of each remote address and of the
  // local shard, and the target each merged result came from.
  absl::flat_hash_map<std::string, size_t> target_of_address;
  size_t local_target{SIZE_MAX};
  absl::flat_hash_map<std::string, size_t> origin ABSL_GUARDED_BY(mutex);
  // Round 1 of a bounded content fan-out: the shards were bounded to content
  // for their first results, and the merge settles whether to restart
  // (SettleBoundedRoundOne).
  bool bounded_round_one{false};

  SearchPartitionResultsTracker(int outstanding_requests, int k,
                                std::unique_ptr<SearchParameters> parameters)
      : order(*parameters),
        results(order),
        outstanding_requests(outstanding_requests),
        parameters(std::move(parameters)) {}

  // Fatal errors win over earlier transport failures and partial results.
  bool IsFatalError(const absl::Status &status) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) {
    return parameters->knn && parameters->knn->IsFatal(status);
  }

  // Local and remote responders use the same error precedence.
  void RecordError(const absl::Status &status)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) {
    if (node_error.ok() || IsFatalError(status)) {
      node_error = status;
    }
  }

  void HandleResponse(coordinator::SearchIndexPartitionResponse &response,
                      const std::string &address, const grpc::Status &status) {
    if (!status.ok()) {
      absl::MutexLock lock(&mutex);
      RecordError(ToAbslStatus(status));
      if (parameters->enable_consistency &&
          status.error_code() == grpc::FAILED_PRECONDITION) {
        consistency_failed.store(true);
      }
      // Cancel for consistency failures or when partial results are disabled
      bool should_cancel =
          consistency_failed.load() || !parameters->enable_partial_results;
      if (should_cancel) {
        parameters->cancellation_token.Cancel();
      }
      VMSDK_LOG_EVERY_N_SEC(DEBUG, nullptr, 1)
          << "Error during handling of FT.SEARCH on node " << address
          << ", Error code: " << status.error_code();
      return;
    }
    // Success case
    has_successful_node.store(true);
    absl::MutexLock lock(&mutex);
    accumulated_total_count.fetch_add(response.total_count(),
                                      std::memory_order_relaxed);
    size_t target = SIZE_MAX;
    if (sampler) {
      sampler->RecordReply(response);
      if (auto it = target_of_address.find(address);
          it != target_of_address.end()) {
        target = it->second;
      }
    }
    std::optional<std::string> refile_to;
    if (!response.sortby_keyed_by_lookup_key()) {
      refile_to = OldShardSortByRefileKey(*parameters);
    }
    while (response.neighbors_size() > 0) {
      auto neighbor_entry = std::unique_ptr<coordinator::NeighborEntry>(
          response.mutable_neighbors()->ReleaseLast());
      // A result past the request's content_limit comes as key and score
      // only (bounded content fan-out): it has no attribute_contents at all.
      std::optional<RecordsMap> attribute_contents;
      if (!neighbor_entry->content_omitted()) {
        auto &contents = attribute_contents.emplace();
        for (const auto &attribute_content :
             neighbor_entry->attribute_contents()) {
          auto identifier =
              vmsdk::MakeUniqueValkeyString(attribute_content.identifier());
          auto identifier_view = vmsdk::ToStringView(identifier.get());
          contents.emplace(identifier_view,
                           RecordsMapValue(std::move(identifier),
                                           vmsdk::MakeUniqueValkeyString(
                                               attribute_content.content())));
        }
        if (refile_to.has_value()) {
          RefileAliasSortByValue(contents, *refile_to,
                                 parameters->sortby_parameter->field);
        }
      }
      if (target != SIZE_MAX) {
        origin.emplace(neighbor_entry->key(), target);
      }
      indexes::Neighbor neighbor{
          StringInternStore::Intern(neighbor_entry->key()),
          neighbor_entry->distance(), std::move(attribute_contents)};
      // Single-VR model: the VR distance is carried in Neighbor::distance
      // above. Cluster merge concatenates per-shard matches; the merged set is
      // ordered like any non-vector result.
      // The wire format is unchanged; a compound-OR match with no VR distance
      // is transmitted as a +inf distance, so reconstruct has_vr_distance from
      // the bit pattern rather than adding a proto field. Only +inf is the
      // marker, since no radius includes a +inf distance; an IP distance of
      // -inf is a VR distance and is kept. Compare the bits: -ffast-math makes
      // float comparisons with infinity unreliable.
      neighbor.has_vr_distance =
          std::bit_cast<uint32_t>(neighbor_entry->distance()) !=
          std::bit_cast<uint32_t>(indexes::scoring::PositiveInf());
      neighbor.score = neighbor_entry->score();
      AddResult(neighbor);
    }
  }

  // The local shard's results.
  void AddResults(std::vector<indexes::Neighbor> &neighbors) {
    absl::MutexLock lock(&mutex);
    for (auto &neighbor : neighbors) {
      if (sampler && local_target != SIZE_MAX) {
        origin.emplace(neighbor.external_id->Str(), local_target);
      }
      AddResult(neighbor);
    }
  }

  void AddTotalCount(size_t count) {
    accumulated_total_count.fetch_add(count, std::memory_order_relaxed);
  }

  // Merges one hit, using the index tie order when the global heap is full.
  void AddResult(indexes::Neighbor &neighbor)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) {
    // For non-vector queries, we can add the result directly.
    if (parameters->IsNonVectorQuery()) {
      results.emplace(std::move(neighbor));
      return;
    }
    if (results.size() < parameters->k) {
      results.emplace(std::move(neighbor));
    } else if (order.prefer_smaller_key
                   ? order(neighbor, results.top())
                   : neighbor.distance < results.top().distance) {
      results.emplace(std::move(neighbor));
      results.pop();
    }
  }

  // Counts the merged results the command needs by the target that returned
  // them, for the sampled query's winner load.
  void RecordWinners() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) {
    const auto *command = parameters->bounded_content();
    if (command == nullptr) {
      return;
    }
    const auto &result = parameters->search_result;
    const size_t needed =
        std::min(command->ContentNeededEnd(result), result.neighbors.size());
    absl::InlinedVector<size_t, 16> winners(sampler->target_count(), 0);
    for (size_t i = 0; i < needed; ++i) {
      auto it = origin.find(result.neighbors[i].external_id->Str());
      if (it != origin.end() && it->second < winners.size()) {
        ++winners[it->second];
      }
    }
    sampler->RecordWinners(winners, options::GetFanoutContentRefetchRatio());
  }

  // Settles a bounded round 1 from its merged, ranked result. Returns true
  // when a result the command needs came without content and there is time
  // to restart the query with full content. Otherwise the query completes
  // from round 1, its key-only results dropped (they matched, so they stay
  // counted): past what the reply needs when it is covered; from the first
  // missing one on when out of time.
  bool SettleBoundedRoundOne() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex) {
    auto &result = parameters->search_result;
    auto &neighbors = result.neighbors;
    const size_t needed =
        std::min(parameters->bounded_content()->ContentNeededEnd(result),
                 neighbors.size());
    if (std::all_of(neighbors.begin(), neighbors.begin() + needed,
                    [](const indexes::Neighbor &neighbor) {
                      return neighbor.attribute_contents.has_value();
                    })) {
      DropKeyOnlyFrom(neighbors, needed);
      return false;
    }
    auto &stats = Metrics::GetStats();
    // Checked now: polling would not reach the deadline at a checkpoint
    // reached once per query.
    if (parameters->cancellation_token.IsCancelledNow()) {
      ++stats.bounded_content_restart_timeouts;
      // A partial reply of the results ranked ahead of the first one missing
      // content: lower-ranked results must not take the missing one's place.
      neighbors.erase(std::find_if(neighbors.begin(), neighbors.end(),
                                   [](const indexes::Neighbor &neighbor) {
                                     return !neighbor.attribute_contents;
                                   }),
                      neighbors.end());
      return false;
    }
    ++stats.bounded_content_restarts;
    // Its neighbors may refer into round 1's local search.
    result = SearchResult();
    return true;
  }

  ~SearchPartitionResultsTracker() {
    // Use an optional lock so the silent-mode path can release it before
    // invoking the meta-tracker (which may run a heavy Finalize synchronously).
    std::optional<absl::MutexLock> lock_holder;
    lock_holder.emplace(&mutex);
    absl::Status status;
    if (consistency_failed) {
      // Consistency failures always take precedence
      status = absl::FailedPreconditionError(kFailedPreconditionMsg);
    } else if (!node_error.ok() &&
               (!parameters->enable_partial_results ||
                !has_successful_node.load() || IsFatalError(node_error))) {
      status = node_error;
    } else {
      // No errors detected - success case
      std::vector<indexes::Neighbor> neighbors;
      neighbors.resize(results.size());
      size_t i = neighbors.size();
      while (!results.empty()) {
        CHECK(i != 0);
        neighbors[--i] =
            std::move(const_cast<indexes::Neighbor &>(results.top()));
        results.pop();
      }
      CHECK(i == 0);
      // Note: We do not sort neighbors here because we do not have the content
      // of the local shard yet. In the SendReply function, we will sort the all
      // neighbors based on the content if sorting is required.
      // SearchResult construction automatically applies trimming based on LIMIT
      // offset count IF the command allows it (ie - it does not require
      // complete results). A bounded round 1 keeps the offset: the results
      // it skips must carry content too, and a sampled query counts them.
      parameters->search_result =
          SearchResult(accumulated_total_count, std::move(neighbors),
                       *parameters, !bounded_round_one && !sampler);
      status = absl::OkStatus();
      if (sampler) {
        RecordWinners();
      }
      if (bounded_round_one && SettleBoundedRoundOne()) {
        // Restarted: the query completes from the restart, not from here.
        auto self = std::move(parameters);
        lock_holder.reset();
        vmsdk::RunByMain([self = std::move(self)]() mutable {
          const auto *command = self->bounded_content();
          command->RestartWithFullContent(std::move(self));
        });
        return;
      }
      if (bounded_round_one || sampler) {
        // Kept whole to be inspected: now the shape the reply path expects.
        parameters->search_result.ApplyOffset(*parameters);
      }
    }
    parameters->search_result.status = status;
    // Silent mode: hand this arm's merged result to the meta-tracker rather
    // than unblocking a client. Move the result and the per-arm
    // SearchParameters out so the meta-tracker can retain them (the neighbors
    // may hold string_view keys into the local-responder chain).
    if (meta_tracker_ != nullptr) {
      auto meta = std::move(meta_tracker_);
      size_t arm_index = arm_index_;
      // Copied out with the rest, before the lock is dropped: the meta-tracker
      // fails the whole query on it even when partial results are allowed.
      const bool arm_consistency_failed = consistency_failed.load();
      auto result = std::move(parameters->search_result);
      auto self_params = std::move(parameters);
      // Release the lock before invoking OnArmComplete: it may run Finalize ->
      // FuseAndReply synchronously, which should not happen under our mutex.
      lock_holder.reset();
      meta->OnArmComplete(arm_index, std::move(result), std::move(self_params),
                          arm_consistency_failed);
      return;
    }
    // The destructor runs on whichever thread drops the last shared_ptr
    // reference. If remote shards complete first and the local shard (which
    // completes on the main thread via content resolution) drops the last
    // reference, we'll be on the main thread here.
    if (vmsdk::IsMainThread()) {
      parameters->QueryCompleteMainThread(std::move(parameters));
    } else {
      parameters->QueryCompleteBackground(std::move(parameters));
    }
  }
};

// SearchParameters subclass for local responder (local shard in fanout).
// Handles in-flight retry completion by adding results to the tracker.
class LocalResponderSearch : public query::SearchParameters {
 public:
  std::shared_ptr<SearchPartitionResultsTracker> tracker;

  void QueryCompleteMainThread(
      std::unique_ptr<SearchParameters> self) override {
    CHECK(vmsdk::IsMainThread());
    QueryCompleteImpl(std::move(self));
  }

  void QueryCompleteBackground(
      std::unique_ptr<SearchParameters> self) override {
    CHECK(!vmsdk::IsMainThread());
    QueryCompleteImpl(std::move(self));
  }

 private:
  void QueryCompleteImpl(std::unique_ptr<SearchParameters> self) {
    if (search_result.status.ok()) {
      tracker->has_successful_node.store(true);
      tracker->AddResults(search_result.neighbors);
      tracker->AddTotalCount(search_result.total_count);
    } else {
      {
        absl::MutexLock lock(&tracker->mutex);
        tracker->RecordError(search_result.status);
      }
      // Only add results if partial results are enabled
      if (enable_partial_results) {
        tracker->AddResults(search_result.neighbors);
        tracker->AddTotalCount(search_result.total_count);
      }
      VMSDK_LOG_EVERY_N_SEC(DEBUG, nullptr, 1)
          << "Error during local handling of the search operation";
    }
    // Stash `self` (the LocalResponderSearch) in the tracker so that its
    // SearchParameters fields outlive the Neighbor entries moved into
    // `results` above. Those entries' RecordsMaps contain string_view keys
    // that reference data owned by this SearchParameters object.
    //
    // We must break the circular reference first: this LocalResponderSearch
    // holds a shared_ptr to the tracker, so storing `self` in the tracker
    // would create a cycle (tracker -> self -> tracker). Copy the shared_ptr
    // to a local, clear the member, then stash.
    auto tracker_copy = tracker;
    tracker.reset();
    absl::MutexLock lock(&tracker_copy->mutex);
    tracker_copy->parameters->local_responder_ = std::move(self);
  }
};

void PerformRemoteSearchRequest(
    std::unique_ptr<coordinator::SearchIndexPartitionRequest> request,
    const std::string &address,
    coordinator::ClientPool *coordinator_client_pool,
    std::shared_ptr<SearchPartitionResultsTracker> tracker) {
  auto client = coordinator_client_pool->GetClient(address);

  client->SearchIndexPartition(
      std::move(request),
      [tracker, address](
          grpc::Status status,
          coordinator::SearchIndexPartitionResponse &response) mutable {
        tracker->HandleResponse(response, address, status);
      });
}

void PerformRemoteSearchRequestAsync(
    std::unique_ptr<coordinator::SearchIndexPartitionRequest> request,
    const std::string &address,
    coordinator::ClientPool *coordinator_client_pool,
    std::shared_ptr<SearchPartitionResultsTracker> tracker,
    vmsdk::ThreadPool *thread_pool) {
  thread_pool->Schedule(
      [coordinator_client_pool, address, request = std::move(request),
       tracker]() mutable {
        PerformRemoteSearchRequest(std::move(request), address,
                                   coordinator_client_pool, tracker);
      },
      vmsdk::ThreadPool::Priority::kHigh);
}

absl::Status PerformSearchFanoutAsync(
    ValkeyModuleCtx *ctx,
    std::vector<vmsdk::cluster_map::NodeInfo> &search_targets,
    coordinator::ClientPool *coordinator_client_pool,
    std::unique_ptr<SearchParameters> parameters,
    vmsdk::ThreadPool *thread_pool, ContentBounding bounding) {
  // Queue depth admission check is in commands.cc (before BlockedClient
  // creation) so that returning an error doesn't crash the blocked client.
  auto content = bounding == ContentBounding::kAllowed
                     ? DecideFanoutContent(*parameters, search_targets)
                     : FanoutContentDecision{};
  auto request = coordinator::ParametersToGRPCSearchRequest(*parameters);
  uint64_t index_size = parameters->index_schema->GetDbKeyInfoSize();
  uint32_t min_index_size =
      options::GetFanoutUniformityMinIndexSize().GetValue();
  if (content.plan) {
    // Bounded round 1: K candidates from every shard, content for the first
    // E_i of them (set per target below).
    ++Metrics::GetStats().bounded_content_queries;
    request->mutable_limit()->set_first_index(0);
    request->mutable_limit()->set_number(content.plan->candidate_limit);
  } else if (parameters->IsNonVectorQuery()) {
    // For non-vector queries, we optimize network traffic by reducing the
    // per-shard fetch limit. Instead of fetching K from every shard, we
    // calculate a limit based on the distribution profile to cover (offset +
    // limit) results across the cluster.
    uint64_t K = parameters->limit.first_index + parameters->limit.number;
    // For queries requiring complete results (e.g., with SORTBY), we must
    // fetch K results from each shard to guarantee global correctness.
    // Also, for small indices (below the configured threshold), we skip the
    // optimization.
    if (index_size < min_index_size || parameters->RequiresCompleteResults()) {
      request->mutable_limit()->set_first_index(0);
      request->mutable_limit()->set_number(K);
    } else {
      size_t N = search_targets.size();
      // The 'fanout-data-uniformity-percent' (U) represents the user's data
      // distribution profile. 100 means data is perfectly balanced (Uniform); 0
      // means data is heavily skewed.
      uint32_t U = options::GetFanoutDataUniformity().GetValue();
      // 1. Calculate the 'fair_share_limit' (The Base).
      // This is the minimum results needed per shard if data is perfectly
      // uniform. We use ceiling division (K + N - 1) / N to ensure the total
      // sum across N shards is at least K.
      uint64_t fair_share_limit = (K + N - 1) / N;
      // 2. Calculate the 'skew_gap' (The Buffer).
      // The extra results needed if data is skewed. The maximum gap is K -
      // fair_share_limit.
      uint64_t skew_gap = K - fair_share_limit;
      // 3. Apply the 'Uniformity' (U) to the gap.
      // - If U = 100 (Uniform): 0% gap added. Limit = fair_share_limit.
      // - If U = 0 (Skewed): 100% gap added. Limit = K.
      // Note: Currently, U is set to 0 by default and is a Dev config.
      uint64_t optimized_limit =
          fair_share_limit + ((100 - U) * skew_gap / 100);
      request->mutable_limit()->set_first_index(0);
      request->mutable_limit()->set_number(optimized_limit);
    }
  } else {
    // Vector searches: Use k as the limit to find top k results. In worst case,
    // all top k results are from a single shard, so no need to fetch more than
    // k.
    request->mutable_limit()->set_first_index(0);
    request->mutable_limit()->set_number(parameters->k);
  }
  auto tracker = std::make_shared<SearchPartitionResultsTracker>(
      search_targets.size(), parameters->k, std::move(parameters));
  tracker->sampler = std::move(content.sampler);
  if (tracker->sampler) {
    for (size_t i = 0; i < search_targets.size(); ++i) {
      const auto &node = search_targets[i];
      if (node.is_local) {
        tracker->local_target = i;
      } else {
        tracker->target_of_address[coordinator::FormatAddressWithPort(
            node.socket_address.primary_endpoint,
            coordinator::GetCoordinatorPort(node.socket_address.port))] = i;
      }
    }
  }
  tracker->bounded_round_one = content.plan.has_value();
  // The content limit for target `i`, when round 1 is bounded.
  auto content_limit_of = [&](size_t i) -> std::optional<uint64_t> {
    if (!content.plan) {
      return std::nullopt;
    }
    return content.plan->content_limits[i];
  };
  std::optional<uint64_t> local_content_limit;
  bool has_local_target = false;
  for (size_t i = 0; i < search_targets.size(); ++i) {
    const auto &node = search_targets[i];
    if (node.is_local) {
      // Defer the local target enqueue, since it will own the parameters from
      // then on.
      has_local_target = true;
      local_content_limit = content_limit_of(i);
      continue;
    }
    auto request_copy =
        std::make_unique<coordinator::SearchIndexPartitionRequest>();
    request_copy->CopyFrom(*request);

    if (ForceInvalidSlotFingerprint.GetValue()) {
      // test only: set an invalid slot fingerprint and force failure
      request_copy->set_slot_fingerprint(0);
    } else if (node.shard != nullptr) {
      // avoid accessing node.shard if it is not valid in unit tests
      request_copy->set_slot_fingerprint(node.shard->slots_fingerprint);
    }
    if (auto limit = content_limit_of(i)) {
      request_copy->set_content_limit(*limit);
    }

    // At 30 requests, it takes ~600 micros to enqueue all the requests.
    // Putting this into the background thread pool will save us time on
    // machines with multiple cores.
    std::string target_address = coordinator::FormatAddressWithPort(
        node.socket_address.primary_endpoint,
        coordinator::GetCoordinatorPort(node.socket_address.port));
    if (search_targets.size() >=
            valkey_search::options::GetAsyncFanoutThreshold().GetValue() &&
        thread_pool->Size() > 1) {
      PerformRemoteSearchRequestAsync(std::move(request_copy), target_address,
                                      coordinator_client_pool, tracker,
                                      thread_pool);
    } else {
      PerformRemoteSearchRequest(std::move(request_copy), target_address,
                                 coordinator_client_pool, tracker);
    }
  }
  if (has_local_target) {
    auto local_parameters = std::make_unique<LocalResponderSearch>();
    VMSDK_RETURN_IF_ERROR(coordinator::GRPCSearchRequestToParameters(
        *request, nullptr, local_parameters.get()));
    local_parameters->content_limit = local_content_limit;
    local_parameters->tracker = tracker;
    VMSDK_RETURN_IF_ERROR(query::SearchAsync(std::move(local_parameters),
                                             thread_pool, SearchMode::kLocal))
        << "Failed to handle FT.SEARCH locally during fan-out";
  }
  return absl::OkStatus();
}

// ---------------------------------------------------------------------------
// FT.HYBRID multi-arm fanout.
// ---------------------------------------------------------------------------

// Local shard answers every arm or none, like a remote shard.
class LocalMultiArmGate {
 public:
  explicit LocalMultiArmGate(
      std::vector<std::shared_ptr<SearchPartitionResultsTracker>> trackers,
      bool consistent)
      : trackers_(std::move(trackers)),
        arms_(trackers_.size()),
        remaining_(trackers_.size()),
        consistent_(consistent) {}

  // `arm` is null for an arm that never ran.
  void Report(size_t arm_index, std::unique_ptr<SearchParameters> arm,
              const absl::Status &status) {
    CHECK(arm != nullptr || !status.ok());
    std::vector<std::shared_ptr<SearchPartitionResultsTracker>> trackers;
    std::vector<std::unique_ptr<SearchParameters>> arms;
    absl::Status first_error;
    {
      absl::MutexLock lock(&mutex_);
      if (PreferArmError(first_error_.code(), status.code(), consistent_)) {
        first_error_ = status;
      }
      arms_[arm_index] = std::move(arm);
      CHECK(remaining_ > 0);
      if (--remaining_ > 0) {
        return;
      }
      trackers = std::move(trackers_);
      arms = std::move(arms_);
      first_error = first_error_;
    }
    // Runs unlocked: dropping `trackers` may run fusion.
    for (size_t i = 0; i < trackers.size(); ++i) {
      auto &tracker = trackers[i];
      if (first_error.ok()) {
        tracker->has_successful_node.store(true);
        tracker->AddResults(arms[i]->search_result.neighbors);
        tracker->AddTotalCount(arms[i]->search_result.total_count);
      } else {
        // Same path as a failed remote shard.
        coordinator::SearchIndexPartitionResponse empty;
        tracker->HandleResponse(empty, "local", ToGrpcStatus(first_error));
      }
      if (arms[i] != nullptr) {
        // Keeps the arm alive; its neighbors point into it.
        absl::MutexLock lock(&tracker->mutex);
        tracker->parameters->local_responder_ = std::move(arms[i]);
      }
    }
  }

 private:
  absl::Mutex mutex_;
  std::vector<std::shared_ptr<SearchPartitionResultsTracker>> trackers_
      ABSL_GUARDED_BY(mutex_);
  std::vector<std::unique_ptr<SearchParameters>> arms_ ABSL_GUARDED_BY(mutex_);
  size_t remaining_ ABSL_GUARDED_BY(mutex_);
  absl::Status first_error_ ABSL_GUARDED_BY(mutex_);
  const bool consistent_;
};

// A local multi-arm search arm; reports to the gate, not its tracker.
class LocalMultiArmResponder : public query::SearchParameters {
 public:
  std::shared_ptr<LocalMultiArmGate> gate;
  size_t arm_index{0};

  void QueryCompleteMainThread(
      std::unique_ptr<SearchParameters> self) override {
    CHECK(vmsdk::IsMainThread());
    QueryCompleteImpl(std::move(self));
  }

  void QueryCompleteBackground(
      std::unique_ptr<SearchParameters> self) override {
    CHECK(!vmsdk::IsMainThread());
    QueryCompleteImpl(std::move(self));
  }

 private:
  void QueryCompleteImpl(std::unique_ptr<SearchParameters> self) {
    // Keep neighbors: real failures can carry partial results.
    if (search_result.status.ok()) {
      search_result.status = ForcedMultiArmFailure(arm_index);
    }
    // Release our gate ref to avoid a reference cycle.
    auto gate_copy = std::move(gate);
    const absl::Status status = search_result.status;
    gate_copy->Report(arm_index, std::move(self), status);
  }
};

// Demuxes one shard's MultiSearchIndexPartitionResponse into the per-arm
// trackers. sub_responses[i] feeds per_arm_trackers[i].
void PerformRemoteMultiSearchRequest(
    std::unique_ptr<coordinator::MultiSearchIndexPartitionRequest> request,
    const std::string &address,
    coordinator::ClientPool *coordinator_client_pool,
    std::vector<std::shared_ptr<SearchPartitionResultsTracker>>
        per_arm_trackers) {
  auto client = coordinator_client_pool->GetClient(address);
  client->MultiSearchIndexPartition(
      std::move(request),
      [per_arm_trackers = std::move(per_arm_trackers), address](
          grpc::Status status,
          coordinator::MultiSearchIndexPartitionResponse &response) mutable {
        const int num_arms = static_cast<int>(per_arm_trackers.size());
        if (!status.ok()) {
          // RPC-level failure applies to every arm.
          for (int i = 0; i < num_arms; ++i) {
            coordinator::SearchIndexPartitionResponse empty;
            per_arm_trackers[i]->HandleResponse(empty, address, status);
          }
          return;
        }
        for (int i = 0; i < num_arms; ++i) {
          if (i < response.sub_responses_size()) {
            auto *sub = response.mutable_sub_responses(i);
            grpc::Status arm_status =
                sub->grpc_code() == 0
                    ? grpc::Status::OK
                    : grpc::Status(
                          static_cast<grpc::StatusCode>(sub->grpc_code()),
                          sub->error_message());
            per_arm_trackers[i]->HandleResponse(*sub->mutable_response(),
                                                address, arm_status);
          } else {
            // Missing sub-response — treat as an internal error for that arm.
            coordinator::SearchIndexPartitionResponse empty;
            per_arm_trackers[i]->HandleResponse(
                empty, address,
                grpc::Status(grpc::StatusCode::INTERNAL,
                             "Missing sub-response for arm"));
          }
        }
      });
}

void PerformRemoteMultiSearchRequestAsync(
    std::unique_ptr<coordinator::MultiSearchIndexPartitionRequest> request,
    const std::string &address,
    coordinator::ClientPool *coordinator_client_pool,
    std::vector<std::shared_ptr<SearchPartitionResultsTracker>>
        per_arm_trackers,
    vmsdk::ThreadPool *thread_pool) {
  thread_pool->Schedule(
      [coordinator_client_pool, address, request = std::move(request),
       per_arm_trackers = std::move(per_arm_trackers)]() mutable {
        PerformRemoteMultiSearchRequest(std::move(request), address,
                                        coordinator_client_pool,
                                        std::move(per_arm_trackers));
      },
      vmsdk::ThreadPool::Priority::kHigh);
}

// Mirror the aggregate's resolved LOAD clause onto a per-arm shard request.
//
// The shard, not the coordinator, performs a hybrid arm's content fetch -- the
// coordinator cannot read keys it does not own -- so the shard is where the
// LOAD projection has to be applied. An arm carries none of its own: it is a
// search, not a pipeline. An empty return_parameters list is the wire's
// spelling for "every field", so without this a named LOAD came back with the
// whole record, putting columns the caller never asked for in the reply and
// the raw vector blob on the network. The local path narrows at its
// post-fusion resolver instead (see ft_hybrid.cc).
//
// AggregateParameters has three states and this maps two of them; the third,
// "nothing from the database", cannot be spelled here. Setting no_content
// would say it, but it also turns off the shard's own content resolution, and
// with it the mutation revalidation every arm depends on. That case is handled
// at the coordinator instead, by dropping the content after the arms report.
void ApplyAggregateProjection(const aggregate::AggregateParameters &agg,
                              coordinator::SearchIndexPartitionRequest *req) {
  // `LOAD *` asks for the whole record *and* whatever fields the pipeline
  // stages named, so the flag travels on its own and the list below is sent
  // alongside it rather than instead of it.
  req->set_all_content(agg.all_content);
  if (agg.return_attributes.empty()) {
    return;
  }
  req->clear_return_parameters();
  for (const auto &attr : agg.return_attributes) {
    auto *p = req->add_return_parameters();
    p->set_identifier(vmsdk::ToStringView(attr.identifier.get()));
    // The alias the shard reads is the *source* attribute alias, never the
    // renamed output alias -- same rule as ParametersToGRPCSearchRequest.
    p->set_alias(vmsdk::ToStringView(attr.attribute_alias
                                         ? attr.attribute_alias.get()
                                         : attr.identifier.get()));
  }
}

absl::Status PerformMultiSearchFanoutAsync(
    ValkeyModuleCtx *ctx,
    std::vector<vmsdk::cluster_map::NodeInfo> &search_targets,
    coordinator::ClientPool *coordinator_client_pool,
    std::unique_ptr<query::MultiSearchParameters> parameters,
    vmsdk::ThreadPool *thread_pool) {
  const size_t num_arms = parameters->arms.size();
  const size_t num_shards = search_targets.size();
  CHECK(num_arms > 0);

  // Build a per-arm gRPC request template and set its per-shard fetch limit.
  // The fusion window bounds how many results per arm actually matter; fetch
  // at least that many. Vector arms fetch their own k.
  const uint32_t window = parameters->fusion.window;
  std::vector<std::unique_ptr<coordinator::SearchIndexPartitionRequest>>
      arm_requests;
  arm_requests.reserve(num_arms);
  for (size_t i = 0; i < num_arms; ++i) {
    auto &arm = *parameters->arms[i];
    // ExecuteCommand populates the envelope's index fingerprint / slot
    // fingerprint just before fanout — AFTER the arms were built at parse
    // time. Propagate them now so the per-arm consistency check on each shard
    // matches. (Mirror of the cancellation_token propagation below.)
    arm.index_fingerprint_version = parameters->index_fingerprint_version;
    arm.slot_fingerprint = parameters->slot_fingerprint;
    arm.enable_partial_results = parameters->enable_partial_results;
    arm.enable_consistency = parameters->enable_consistency;
    auto req = coordinator::ParametersToGRPCSearchRequest(arm);
    if (parameters->agg != nullptr) {
      ApplyAggregateProjection(*parameters->agg, req.get());
    }
    uint64_t per_shard_limit;
    if (arm.IsNonVectorQuery()) {
      per_shard_limit = std::max<uint64_t>(window, 10);
    } else {
      // Vector arm: fetch top-k from each shard (worst case all k from one).
      per_shard_limit = std::max<uint64_t>(arm.k, window);
    }
    req->mutable_limit()->set_first_index(0);
    req->mutable_limit()->set_number(per_shard_limit);
    // Widen the COORDINATOR-side arm limit to effectively unlimited. The
    // per-arm SearchPartitionResultsTracker trims its merged-across-shards
    // result to arm.limit (times a buffer multiplier); leaving it bounded
    // would drop union members that came from later shards. The fusion
    // window caps fusion-stage participants; the aggregate-pipeline LIMIT
    // caps the final reply size. (See TestFtHybridClusterFunctionMerge —
    // "all of each arm's results reach the coordinator and merge".)
    arm.limit.first_index = 0;
    arm.limit.number = std::numeric_limits<uint64_t>::max();
    arm_requests.push_back(std::move(req));
  }

  // Each arm gets its own copy of the query's token.
  const cancel::Token query_token = parameters->cancellation_token;

  // Move arms out and build the meta-tracker (keeps per_arm_results sized to
  // num_arms).
  std::vector<std::unique_ptr<MultiArmShim>> arms = std::move(parameters->arms);
  parameters->arms.clear();
  parameters->arms.resize(num_arms);
  auto meta_tracker =
      std::make_shared<query::MultiSearchTracker>(std::move(parameters));

  // One silent per-arm tracker; each reports to the meta-tracker on completion.
  std::vector<std::shared_ptr<SearchPartitionResultsTracker>> per_arm_trackers;
  per_arm_trackers.reserve(num_arms);
  for (size_t i = 0; i < num_arms; ++i) {
    arms[i]->cancellation_token = query_token;
    int k = arms[i]->k;
    auto t = std::make_shared<SearchPartitionResultsTracker>(
        static_cast<int>(num_shards), k, std::move(arms[i]));
    t->meta_tracker_ = meta_tracker;
    t->arm_index_ = i;
    per_arm_trackers.push_back(std::move(t));
  }

  // Dispatch one MultiSearchIndexPartition RPC per remote shard.
  bool has_local_target = false;
  for (auto &node : search_targets) {
    if (node.is_local) {
      has_local_target = true;
      continue;
    }
    auto multi_req =
        std::make_unique<coordinator::MultiSearchIndexPartitionRequest>();
    for (size_t i = 0; i < num_arms; ++i) {
      auto *sub = multi_req->add_sub_requests();
      sub->CopyFrom(*arm_requests[i]);
      if (ForceInvalidSlotFingerprint.GetValue()) {
        sub->set_slot_fingerprint(0);
      } else if (node.shard != nullptr) {
        sub->set_slot_fingerprint(node.shard->slots_fingerprint);
      }
    }
    std::string target_address = coordinator::FormatAddressWithPort(
        node.socket_address.primary_endpoint,
        coordinator::GetCoordinatorPort(node.socket_address.port));
    if (search_targets.size() >=
            valkey_search::options::GetAsyncFanoutThreshold().GetValue() &&
        thread_pool->Size() > 1) {
      PerformRemoteMultiSearchRequestAsync(std::move(multi_req), target_address,
                                           coordinator_client_pool,
                                           per_arm_trackers, thread_pool);
    } else {
      PerformRemoteMultiSearchRequest(std::move(multi_req), target_address,
                                      coordinator_client_pool,
                                      per_arm_trackers);
    }
  }

  // Local shard: run each arm, reporting through one gate.
  if (has_local_target) {
    // Every arm must be accounted for, so nothing in this loop returns early.
    // A failed arm is reported to the gate, so it still counts down.
    auto gate = std::make_shared<LocalMultiArmGate>(
        per_arm_trackers, arm_requests.front()->enable_consistency());
    for (size_t i = 0; i < num_arms; ++i) {
      auto local_parameters = std::make_unique<LocalMultiArmResponder>();
      auto convert = coordinator::GRPCSearchRequestToParameters(
          *arm_requests[i], nullptr, local_parameters.get());
      if (!convert.ok()) {
        gate->Report(i, nullptr, convert);
        continue;
      }
      local_parameters->gate = gate;
      local_parameters->arm_index = i;
      auto status = query::SearchAsync(std::move(local_parameters), thread_pool,
                                       SearchMode::kLocal);
      if (!status.ok()) {
        VMSDK_LOG_EVERY_N_SEC(WARNING, nullptr, 1)
            << "Failed to handle FT.HYBRID arm locally during fan-out: "
            << status.message();
        gate->Report(i, nullptr, status);
      }
    }
  }
  return absl::OkStatus();
}

bool IsSystemUnderLowUtilization() {
  // Get the configured threshold (queue wait time in milliseconds)
  double threshold = static_cast<double>(
      valkey_search::options::GetLocalFanoutQueueWaitThreshold().GetValue());

  auto &valkey_search_instance = ValkeySearch::Instance();
  auto reader_pool = valkey_search_instance.GetReaderThreadPool();

  if (!reader_pool) {
    return false;
  }

  // Get recent queue wait time (not global average)
  auto queue_wait_result = reader_pool->GetRecentQueueWaitTime();
  if (!queue_wait_result.ok()) {
    // If we can't get queue wait time, assume high utilization for safety
    return false;
  }

  double queue_wait_time = queue_wait_result.value();
  // System is under low utilization if queue wait time is below threshold
  return queue_wait_time < threshold;
}

}  // namespace valkey_search::query::fanout
