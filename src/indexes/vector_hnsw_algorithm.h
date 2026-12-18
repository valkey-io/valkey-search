/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_VECTOR_HNSW_ALGORITHM_H_
#define VALKEYSEARCH_SRC_INDEXES_VECTOR_HNSW_ALGORITHM_H_

#include <cstddef>
#include <memory>

#include "absl/status/status.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"
#include "vmsdk/src/module_config.h"

namespace valkey_search {
namespace options {

/// Return the maximum M parameter value allowed for HNSW algorithm.
vmsdk::config::Number &GetMaxM();

/// Return the maximum EF construction parameter value allowed for HNSW
/// algorithm.
vmsdk::config::Number &GetMaxEfConstruction();

/// Return the maximum EF runtime parameter value allowed for HNSW algorithm.
vmsdk::config::Number &GetMaxEfRuntime();

}  // namespace options

namespace indexes {

constexpr int kDefaultM{16};
constexpr int kDefaultEFConstruction{200};
constexpr int kDefaultEFRuntime{10};

struct HNSWParameters : public FTCreateVectorParameters {
  // Tightly connected with internal dimensionality of the data
  // strongly affects the memory consumption
  int m{kDefaultM};
  int ef_construction{kDefaultEFConstruction};
  size_t ef_runtime{kDefaultEFRuntime};
  absl::Status Verify() const;
  std::unique_ptr<data_model::VectorIndex> ToProto() const;
};

// The HNSW entry in VectorAlgorithmRegistry.
const VectorAlgorithm &HnswVectorAlgorithm();

}  // namespace indexes
}  // namespace valkey_search

#endif  // VALKEYSEARCH_SRC_INDEXES_VECTOR_HNSW_ALGORITHM_H_
