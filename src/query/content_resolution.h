/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEY_SEARCH_SRC_QUERY_CONTENT_RESOLUTION_H_
#define VALKEY_SEARCH_SRC_QUERY_CONTENT_RESOLUTION_H_

#include <memory>
#include <vector>

#include "src/indexes/vector_base.h"

namespace valkey_search::query {

struct SearchParameters;

// Retains a large changed HASH value and resumes the owner on the main thread
// after a reader scores it. The arm and neighbors must belong to owner.
bool DeferSparseRescore(std::unique_ptr<SearchParameters> &owner,
                        SearchParameters &arm,
                        const std::vector<indexes::Neighbor> &neighbors);

// Entry point — called on main thread after search completes.
// Handles contention checking (registering with mutation queue if needed),
// content fetching via ProcessNeighborsForReply, and final completion.
void ResolveContent(std::unique_ptr<SearchParameters> params);

}  // namespace valkey_search::query

#endif  // VALKEY_SEARCH_SRC_QUERY_CONTENT_RESOLUTION_H_
