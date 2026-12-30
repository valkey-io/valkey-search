/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_QUERY_RESPONSE_GENERATOR_H_
#define VALKEYSEARCH_SRC_QUERY_RESPONSE_GENERATOR_H_

#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "src/attribute_data_type.h"
#include "src/indexes/vector_base.h"
#include "src/query/search.h"
#include "src/utils/string_interning.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::options {

/// Return the configuration entry that allows the caller to control the
/// maximum content size for a record in the search response
vmsdk::config::Number &GetMaxSearchResultRecordSize();

/// Return the configuration entry that allows the caller to control the
/// maximum number of fields in the content of the search response
vmsdk::config::Number &GetMaxSearchResultFieldsCount();

}  // namespace valkey_search::options
namespace valkey_search::query {

// Check if this node owns the slot for the given key in cluster mode
bool CheckSlotOwnership(ValkeyModuleCtx *ctx, absl::string_view key);

// Result of a main-thread content-fetch revalidation of a neighbor.
struct FilterVerification {
  bool matches{false};
  // Present only when the neighbor was reached via the mutation-walk
  // (db_seq != sequence_number) and the caller asked for a score: the
  // document's score recomputed through the same Scorer seam ScoreTextQuery
  // uses, so it is on the same scale as the shard-side score. nullopt on the
  // fast (no-mutation) path and wherever Neighbor.score is a KNN distance,
  // which must never be overwritten with a relevance score.
  std::optional<float> recomputed_score;
  // Set when a mutated survivor's current VECTOR_RANGE distance was checked.
  // A missing value means it now matches only through another branch.
  bool vector_range_distance_recomputed{false};
  std::optional<float> recomputed_vector_range_distance;
  // Replaces the neighbor's EXPLAINSCORE tree alongside recomputed_score.
  std::unique_ptr<indexes::scoring::ScoreExplanation> recomputed_explanation;
};

// Re-checks `n` against the predicate in `parameters` using `records`, the
// content just fetched for it, and recomputes its score when the document
// changed since the search scored it. A document that has not been mutated
// since then returns a match with no recomputed values, which is the common
// case and costs one integer compare.
//
// `query_ctx` is built here on the first mutated document and reused for the
// rest of the reply. Runs on the main thread and never takes the time-sliced
// mutex.
FilterVerification VerifyFilter(
    const query::SearchParameters &parameters, const RecordsMap &records,
    const indexes::Neighbor &n,
    std::unique_ptr<query::QueryContext> &query_ctx);

// Bounded content fan-out: moves the `head` results the coordinator is most
// likely to keep to the front, in order: for a KNN query the nearest, for any
// other the most relevant (ties by key). Only the head gets content, and a
// filtered KNN returns its results ordered by relevance, not distance.
void RankHeadFirst(std::vector<indexes::Neighbor> &neighbors,
                   const query::SearchParameters &parameters, size_t head);

// Bounded content fan-out: moves every result past the `head` whose document
// changed since the search (or left the index) into the head, and returns the
// new head size. The head is checked for in-flight writes, re-verified and
// re-scored as the single-round reply is; a changed result left in the tail
// would go back with the score it had before the write, and could be ranked
// out of a window it now belongs in without the coordinator noticing.
size_t MoveChangedIntoHead(std::vector<indexes::Neighbor> &neighbors,
                           const query::SearchParameters &parameters,
                           size_t head);

// Adds all local content for neighbors to the list of neighbors.
// Skipping neighbors if one of the following:
// Neighbor already contained in the attribute content map.
// Neighbor without any attribute content.
// Neighbor not comply to the pre-filter expression.
//
// Only the first `head_limit` neighbors are processed (bounded content
// fan-out); the rest are left in place, in order and without content, and are
// neither fetched nor removed.
void ProcessNeighborsForReply(
    ValkeyModuleCtx *ctx, const AttributeDataType &attribute_data_type,
    std::vector<indexes::Neighbor> &neighbors,
    const query::SearchParameters &parameters,
    const std::optional<std::string> &vector_identifier,
    size_t head_limit = std::numeric_limits<size_t>::max());

}  // namespace valkey_search::query

#endif  // VALKEYSEARCH_SRC_QUERY_RESPONSE_GENERATOR_H_
