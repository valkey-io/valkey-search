/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHM_REGISTRY_H_
#define VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHM_REGISTRY_H_

#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"

namespace valkey_search::indexes {

/// Singleton registry of the vector algorithms.
///
/// Its constructor is the only list of algorithms: adding an algorithm means
/// adding it there. Algorithms are immutable and live for the whole process.
class VectorAlgorithmRegistry {
 public:
  static const VectorAlgorithmRegistry &Instance();

  /// Every registered algorithm.
  absl::Span<const VectorAlgorithm *const> All() const { return algorithms_; }

  /// Looks an algorithm up by its FT.CREATE name, ignoring case. Fails with
  /// the FT.CREATE error for an unknown name.
  absl::StatusOr<const VectorAlgorithm *> Find(absl::string_view name) const;

  /// Looks an algorithm up by the VectorIndex.algorithm case it owns. Fails
  /// with "Unsupported algorithm." for an unknown case.
  absl::StatusOr<const VectorAlgorithm *> Find(
      data_model::VectorIndex::AlgorithmCase proto_case) const;

  // Non-copyable, non-movable
  VectorAlgorithmRegistry(const VectorAlgorithmRegistry &) = delete;
  VectorAlgorithmRegistry &operator=(const VectorAlgorithmRegistry &) = delete;

 private:
  VectorAlgorithmRegistry();

  std::vector<const VectorAlgorithm *> algorithms_;
  absl::flat_hash_map<absl::string_view, const VectorAlgorithm *> by_name_;
};

}  // namespace valkey_search::indexes

#endif  // VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHM_REGISTRY_H_
