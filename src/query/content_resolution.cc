/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/content_resolution.h"

#include <optional>
#include <string>
#include <utility>

#include "src/commands/ft_search.h"
#include "src/index_schema.h"
#include "src/query/response_generator.h"
#include "src/query/search.h"
#include "src/valkey_search.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/scoped_thread_cpu_monitor.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"

namespace valkey_search::query {

// Keep the HASH string alive across the worker hop. Only the main thread
// touches Valkey objects. Re-entering ResolveContent checks for a newer write,
// cancellation or index deletion before any cached distance can be consumed.
bool DeferSparseRescore(std::unique_ptr<SearchParameters> &owner,
                        SearchParameters &arm,
                        const std::vector<indexes::Neighbor> &neighbors) {
  if (!arm.is_sparse_query || !owner->search_result.status.ok() ||
      arm.index_schema->MaxObservedAttributeBytes() <=
          indexes::Sparse::kMaxInlineRecordBytes ||
      owner->cancellation_token.IsCancelled()) {
    return false;
  }
  for (const auto &hit : neighbors) {
    if (hit.attribute_contents.has_value()) {
      continue;
    }
    auto seq =
        arm.index_schema->TryGetDbMutationSequenceNumber(hit.external_id);
    if (!seq || *seq == hit.sequence_number) {
      continue;
    }
    if (arm.sparse_rescores) {
      auto cached = arm.sparse_rescores->find(hit.external_id);
      if (cached != arm.sparse_rescores->end() &&
          cached->second.sequence == *seq) {
        continue;
      }
    }
    auto field = arm.index_schema->GetIdentifier(arm.attribute_alias);
    if (!field.ok()) {
      continue;
    }
    auto ctx = vmsdk::MakeUniqueValkeyThreadSafeContext(nullptr);
    vmsdk::ValkeySelectDbGuard select(ctx.get(), arm.db_num);
    auto name = vmsdk::MakeUniqueValkeyString(hit.external_id->Str());
    auto key = vmsdk::MakeUniqueValkeyOpenKey(
        ctx.get(), name.get(),
        VALKEYMODULE_OPEN_KEY_NOEXPIRE | VALKEYMODULE_READ);
    const auto &type = arm.index_schema->GetAttributeDataType();
    if (!key || !type.IsProperType(key.get())) {
      continue;
    }
    auto value =
        type.GetAttribute(ctx.get(), key.get(), hit.external_id->Str(), *field);
    if (!value.ok()) {
      continue;
    }
    auto bytes = vmsdk::ToStringView(value->get());
    if (bytes.size() <= indexes::Sparse::kMaxInlineRecordBytes) {
      continue;
    }
    // Hold one large value at a time, even if every retained hit changed.
    auto pending =
        std::make_shared<std::unique_ptr<SearchParameters>>(std::move(owner));
    auto *pool = ValkeySearch::Instance().GetReaderThreadPool();
    if (pool &&
        pool->Schedule(
            [pending, &arm, id = hit.external_id, version = *seq, bytes,
             snapshot = std::move(*value)]() mutable {
              auto result = indexes::Sparse::RecomputeDistance(
                  bytes, arm.sparse_query, &arm.cancellation_token);
              BACKGROUND_PAUSEPOINT("sparse_rescore_complete");
              vmsdk::RunByMain([pending, &arm, id, version,
                                result = std::move(result),
                                snapshot = std::move(snapshot)]() mutable {
                snapshot.reset();
                if (!arm.sparse_rescores) {
                  arm.sparse_rescores = std::make_unique<
                      InternedStringHashMap<SearchParameters::SparseRescore>>();
                }
                arm.sparse_rescores->insert_or_assign(
                    id, SearchParameters::SparseRescore{version,
                                                        std::move(result)});
                ResolveContent(std::move(*pending));
              });
            },
            vmsdk::ThreadPool::Priority::kHigh)) {
      return true;
    }
    owner = std::move(*pending);
    owner->search_result.status = absl::UnavailableError(kShuttingDownMsg);
    owner->QueryCompleteMainThread(std::move(owner));
    return true;
  }
  return false;
}

void ResolveContent(std::unique_ptr<SearchParameters> params) {
  vmsdk::VerifyMainThread();
  vmsdk::ScopedThreadCPUMonitor cpu_monitor(
      params->content_resolution_cpu_time_usec);
  // 1. Check cancellation
  if (params->cancellation_token.IsCancelled()) {
    params->QueryCompleteMainThread(std::move(params));
    return;
  }

  // 2. Check if index is dropped
  if (params->index_schema->IsMarkedDestructing()) {
    params->search_result.status = GenerateIndexNotFoundError(
        params->index_schema->GetDBNum(), params->index_schema->GetName());
    params->QueryCompleteMainThread(std::move(params));
    return;
  }

  // 3. If kContentionCheckRequired, check for in-flight mutations
  if (params->GetContentProcessing() == kContentionCheckRequired) {
    if (params->index_schema->PerformKeyContentionCheck(
            params->search_result.neighbors, std::move(params))) {
      // Contention found — params has been moved into the mutation queue.
      // ConsumeTrackedMutatedAttribute will call ResolveContent again
      // via RunByMain when the mutation completes.
      return;
    }
    // If PerformKeyContentionCheck returns false, params is still valid (not
    // moved). Fall through to content fetch.
  }

  // 4. Content fetch + filter via ProcessNeighborsForReply.
  //
  // A caller that wants no content still comes through here for the checks
  // above -- FT.HYBRID runs the contention check whatever its LOAD clause
  // asked for -- but there is nothing to fetch for it.
  //
  // NOCONTENT alone is not enough to skip the fetch: a SORTBY has to read the
  // sort field off each document even when the reply carries only keys, which
  // is what NoProcessingRequired() adds. Testing `no_content` here instead
  // left the sort nothing to compare, so a sorted NOCONTENT search came back
  // in arbitrary order -- the defect #1217 fixed, reintroduced from this side.
  if (params->NoProcessingRequired()) {
    params->QueryCompleteMainThread(std::move(params));
    return;
  }
  if (DeferSparseRescore(params, *params, params->search_result.neighbors)) {
    return;
  }
  auto ctx = vmsdk::MakeUniqueValkeyThreadSafeContext(nullptr);
  const auto &attribute_data_type =
      params->index_schema->GetAttributeDataType();
  size_t original_size = params->search_result.neighbors.size();

  std::optional<std::string> vector_identifier = std::nullopt;
  if (!params->attribute_alias.empty()) {
    auto id = params->index_schema->GetIdentifier(params->attribute_alias);
    if (id.ok()) {
      vector_identifier = *id;
    }
  }

  auto status = query::ProcessNeighborsForReply(ctx.get(), attribute_data_type,
                                                params->search_result.neighbors,
                                                *params, vector_identifier);
  if (!status.ok()) {
    params->search_result.status = status;
    params->QueryCompleteMainThread(std::move(params));
    return;
  }

  // 5. Adjust search_result.total_count for removed neighbors
  size_t removed = original_size - params->search_result.neighbors.size();
  if (params->search_result.total_count > removed) {
    params->search_result.total_count -= removed;
  } else {
    params->search_result.total_count = 0;
  }

  // 6. Apply INKEYS post-filter (shard-local in cluster mode)
  if (params->inkeys.has_value()) {
    ApplyInkeysFilter(params->search_result, *params->inkeys);
  }

  // 7. Call QueryCompleteMainThread
  params->QueryCompleteMainThread(std::move(params));
}

}  // namespace valkey_search::query
