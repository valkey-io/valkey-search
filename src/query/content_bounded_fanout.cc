/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/content_bounded_fanout.h"

#include <algorithm>
#include <cstdint>
#include <utility>
#include <vector>

#include "absl/random/random.h"
#include "src/indexes/vector_base.h"
#include "src/query/fanout_content_limit.h"
#include "src/query/fanout_statistics.h"
#include "src/query/search.h"
#include "src/utils/cancel.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/cluster_map.h"

namespace valkey_search::query::fanout {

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

FanoutContentDecision PlanBoundedContentFanout(
    const SearchParameters &parameters,
    const std::vector<vmsdk::cluster_map::NodeInfo> &targets) {
  if (!options::GetFanoutBoundedContent().GetValue() || targets.size() < 2 ||
      !FanoutContentPlanner::IsEligible(parameters)) {
    return {};
  }
  // A shard keeps at most this many results for content resolution, so a
  // larger bound saves nothing; it would only grow the estimator's work.
  if (FanoutContentPlanner::CandidateLimit(parameters) >
      options::GetMaxNonVectorSearchResultsFetched().GetValue()) {
    return {};
  }
  auto stats = FanoutStatistics::Instance().For(parameters.index_schema);
  const RefetchRateEstimator estimator(options::GetFanoutContentRefetchRatio());
  const ContentSizeGate gate(
      stats->content_sizes(),
      static_cast<uint64_t>(options::GetFanoutContentMinBytes().GetValue()));
  auto plan = FanoutContentPlanner(estimator, gate).Plan(parameters, targets);
  thread_local absl::BitGen gen;
  return {std::move(plan),
          ContentSizeSampler::MaybeCreate(std::move(stats),
                                          ProjectionKey(parameters), gen)};
}

RoundOneOutcome FinishRoundOne(SearchResult &result,
                               const BoundedContentCapable &command,
                               cancel::Token &token) {
  auto &neighbors = result.neighbors;
  const size_t needed =
      std::min(command.ContentNeededEnd(result), neighbors.size());
  const bool complete =
      std::all_of(neighbors.begin(), neighbors.begin() + needed,
                  [](const indexes::Neighbor &neighbor) {
                    return neighbor.attribute_contents.has_value();
                  });
  if (complete) {
    // Past what the reply needs, a key-only result cannot stand in for one
    // the reply drops; the reply path would only count it as removed.
    DropKeyOnlyFrom(neighbors, needed);
    return RoundOneOutcome::kComplete;
  }
  // Checked now: polling would not reach the deadline at a checkpoint reached
  // once per query.
  if (token.IsCancelledNow()) {
    DropKeyOnlyFrom(neighbors, 0);
    return RoundOneOutcome::kTimedOut;
  }
  return RoundOneOutcome::kRestart;
}

}  // namespace valkey_search::query::fanout
