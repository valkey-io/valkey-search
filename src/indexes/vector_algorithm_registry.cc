/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/vector_algorithm_registry.h"

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"
#include "src/indexes/vector_flat_algorithm.h"
#include "src/indexes/vector_hnsw_algorithm.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::indexes {

const VectorAlgorithmRegistry &VectorAlgorithmRegistry::Instance() {
  static const VectorAlgorithmRegistry instance;
  return instance;
}

VectorAlgorithmRegistry::VectorAlgorithmRegistry()
    : algorithms_{
          &HnswVectorAlgorithm(),
          &FlatVectorAlgorithm(),
      } {
  for (const VectorAlgorithm *algorithm : algorithms_) {
    by_name_.emplace(algorithm->Name(), algorithm);
  }
}

absl::StatusOr<const VectorAlgorithm *> VectorAlgorithmRegistry::Find(
    absl::string_view name) const {
  // Same lookup, and errors, as the other FT.CREATE enum arguments.
  return vmsdk::ToEnum(name, by_name_);
}

absl::StatusOr<const VectorAlgorithm *> VectorAlgorithmRegistry::Find(
    data_model::VectorIndex::AlgorithmCase proto_case) const {
  for (const VectorAlgorithm *algorithm : algorithms_) {
    if (algorithm->ProtoCase() == proto_case) {
      return algorithm;
    }
  }
  return absl::InvalidArgumentError("Unsupported algorithm.");
}

}  // namespace valkey_search::indexes
