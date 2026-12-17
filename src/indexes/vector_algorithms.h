/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHMS_H_
#define VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHMS_H_

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"

namespace valkey_search::indexes {

// Every vector algorithm. This is the only list of them: adding an algorithm
// means adding it here.
absl::Span<const VectorAlgorithm *const> VectorAlgorithms();

// Looks an algorithm up by its FT.CREATE name, ignoring case.
absl::StatusOr<const VectorAlgorithm *> FindVectorAlgorithm(
    absl::string_view name);

// Looks an algorithm up by the VectorIndex.algorithm case it owns.
absl::StatusOr<const VectorAlgorithm *> FindVectorAlgorithm(
    data_model::VectorIndex::AlgorithmCase proto_case);

}  // namespace valkey_search::indexes

#endif  // VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHMS_H_
