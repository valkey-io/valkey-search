/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/vector_algorithms.h"

#include "absl/status/status.h"
#include "gmock/gmock.h"
#include "google/protobuf/descriptor.h"
#include "gtest/gtest.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"
#include "src/indexes/vector_flat_algorithm.h"
#include "src/indexes/vector_hnsw_algorithm.h"

namespace valkey_search::indexes {
namespace {

TEST(VectorAlgorithmsTest, EveryProtoAlgorithmHasExactlyOneEntry) {
  const google::protobuf::OneofDescriptor *oneof =
      data_model::VectorIndex::descriptor()->FindOneofByName("algorithm");
  ASSERT_NE(oneof, nullptr);
  EXPECT_EQ(VectorAlgorithms().size(),
            static_cast<size_t>(oneof->field_count()));
  for (int i = 0; i < oneof->field_count(); ++i) {
    const auto proto_case = static_cast<data_model::VectorIndex::AlgorithmCase>(
        oneof->field(i)->number());
    int entries = 0;
    for (const VectorAlgorithm *algorithm : VectorAlgorithms()) {
      entries += algorithm->ProtoCase() == proto_case;
    }
    EXPECT_EQ(entries, 1) << oneof->field(i)->name();
    auto found = FindVectorAlgorithm(proto_case);
    ASSERT_TRUE(found.ok()) << oneof->field(i)->name();
    EXPECT_EQ((*found)->ProtoCase(), proto_case);
  }
}

TEST(VectorAlgorithmsTest, FindsByNameIgnoringCase) {
  auto hnsw = FindVectorAlgorithm("hnsw");
  ASSERT_TRUE(hnsw.ok());
  EXPECT_EQ(*hnsw, &HnswVectorAlgorithm());
  auto flat = FindVectorAlgorithm("FLAT");
  ASSERT_TRUE(flat.ok());
  EXPECT_EQ(*flat, &FlatVectorAlgorithm());
}

TEST(VectorAlgorithmsTest, UnknownNameKeepsTheFtCreateError) {
  EXPECT_EQ(FindVectorAlgorithm("IVF").status(),
            absl::InvalidArgumentError("Unknown argument `IVF`"));
  EXPECT_EQ(FindVectorAlgorithm("").status(),
            absl::InvalidArgumentError("Argument value is empty"));
}

TEST(VectorAlgorithmsTest, UnsetAlgorithmIsUnsupported) {
  EXPECT_EQ(
      FindVectorAlgorithm(data_model::VectorIndex::ALGORITHM_NOT_SET).status(),
      absl::InvalidArgumentError("Unsupported algorithm."));
}

}  // namespace
}  // namespace valkey_search::indexes
