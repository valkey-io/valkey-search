/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/vector_algorithms.h"

#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"
#include "src/indexes/vector_flat_algorithm.h"
#include "src/indexes/vector_hnsw_algorithm.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::indexes {

absl::Span<const VectorAlgorithm *const> VectorAlgorithms() {
  static const VectorAlgorithm *const kAlgorithms[] = {
      &HnswVectorAlgorithm(),
      &FlatVectorAlgorithm(),
  };
  return kAlgorithms;
}

absl::StatusOr<const VectorAlgorithm *> FindVectorAlgorithm(
    absl::string_view name) {
  static const absl::NoDestructor<
      absl::flat_hash_map<absl::string_view, const VectorAlgorithm *>>
      by_name([] {
        absl::flat_hash_map<absl::string_view, const VectorAlgorithm *> map;
        for (const VectorAlgorithm *algorithm : VectorAlgorithms()) {
          map.emplace(algorithm->Name(), algorithm);
        }
        return map;
      }());
  // Same lookup, and errors, as the other FT.CREATE enum arguments.
  return vmsdk::ToEnum(name, *by_name);
}

absl::StatusOr<const VectorAlgorithm *> FindVectorAlgorithm(
    data_model::VectorIndex::AlgorithmCase proto_case) {
  for (const VectorAlgorithm *algorithm : VectorAlgorithms()) {
    if (algorithm->ProtoCase() == proto_case) {
      return algorithm;
    }
  }
  return absl::InvalidArgumentError("Unsupported algorithm.");
}

}  // namespace valkey_search::indexes
