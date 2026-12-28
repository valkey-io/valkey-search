/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_VECTOR_FLAT_ALGORITHM_H_
#define VALKEYSEARCH_SRC_INDEXES_VECTOR_FLAT_ALGORITHM_H_

#include <cstdint>
#include <memory>

#include "absl/status/status.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"

namespace valkey_search::indexes {

constexpr int kDefaultBlockSize{1024};

struct FlatParameters : public FTCreateVectorParameters {
  // Block size holds the amount of vectors in a contiguous array. This is
  // useful when the index is dynamic with respect to addition and deletion.
  uint32_t block_size{kDefaultBlockSize};
  absl::Status Verify() const;
  std::unique_ptr<data_model::VectorIndex> ToProto() const;
};

// The FLAT entry in VectorAlgorithmRegistry.
const VectorAlgorithm &FlatVectorAlgorithm();

}  // namespace valkey_search::indexes

#endif  // VALKEYSEARCH_SRC_INDEXES_VECTOR_FLAT_ALGORITHM_H_
