/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

// Bounded content fan-out: execution (valkey-search#1324).
//
// Round 1 is the ordinary fan-out, except that each shard returns content for
// only its first E_i of K candidates (fanout_content_limit.h). Once the shards
// have replied, the coordinator checks the merged, ranked results: when every
// result the command needs carries content, the query completes as usual.
// Otherwise it is restarted once with full content from every shard, the
// current cluster topology and the time left
// (BoundedContentCapable::RestartWithFullContent). The restart never bounds
// content, so nothing can be missing from it and it cannot restart again: its
// result is the single-round one.

#ifndef VALKEYSEARCH_SRC_QUERY_CONTENT_BOUNDED_FANOUT_H_
#define VALKEYSEARCH_SRC_QUERY_CONTENT_BOUNDED_FANOUT_H_

#include <memory>
#include <optional>
#include <vector>

#include "src/query/fanout_content_limit.h"
#include "src/query/fanout_statistics.h"
#include "src/query/search.h"
#include "src/utils/cancel.h"
#include "vmsdk/src/cluster_map.h"

namespace valkey_search::query::fanout {

// How a fan-out handles content.
struct FanoutContentDecision {
  // Set to bound per-shard content in round 1; unset for the single-round
  // fan-out (disabled, not eligible, or not worth it).
  std::optional<BoundedContentPlan> plan;
  // Set when the fan-out, whichever it is, records its replies' content sizes
  // for later planning (fanout_statistics.h).
  std::shared_ptr<const ContentSizeSampler> sampler;
};

// How to fan `parameters` out to `targets`.
FanoutContentDecision PlanBoundedContentFanout(
    const SearchParameters &parameters,
    const std::vector<vmsdk::cluster_map::NodeInfo> &targets);

enum class RoundOneOutcome {
  kComplete,  // Every needed result carries content.
  kTimedOut,  // Some do not, and the query is out of time: no restart.
  kRestart,   // Some do not: re-run the query with full content.
};

// Settles a bounded round 1 from its merged, ranked `result`. Results without
// content are removed from `result` past what `command` needs (kComplete),
// or all of them (kTimedOut): they matched, so they stay counted. On kRestart
// `result` is left as it is, to be discarded.
RoundOneOutcome FinishRoundOne(SearchResult &result,
                               const BoundedContentCapable &command,
                               cancel::Token &token);

}  // namespace valkey_search::query::fanout

#endif  // VALKEYSEARCH_SRC_QUERY_CONTENT_BOUNDED_FANOUT_H_
