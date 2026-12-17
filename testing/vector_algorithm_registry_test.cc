/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/vector_algorithm_registry.h"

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

TEST(VectorAlgorithmRegistryTest, EveryProtoAlgorithmHasExactlyOneEntry) {
  const google::protobuf::OneofDescriptor *oneof =
      data_model::VectorIndex::descriptor()->FindOneofByName("algorithm");
  ASSERT_NE(oneof, nullptr);
  EXPECT_EQ(VectorAlgorithmRegistry::Instance().All().size(),
            static_cast<size_t>(oneof->field_count()));
  for (int i = 0; i < oneof->field_count(); ++i) {
    const auto proto_case = static_cast<data_model::VectorIndex::AlgorithmCase>(
        oneof->field(i)->number());
    int entries = 0;
    for (const VectorAlgorithm *algorithm :
         VectorAlgorithmRegistry::Instance().All()) {
      entries += algorithm->ProtoCase() == proto_case;
    }
    EXPECT_EQ(entries, 1) << oneof->field(i)->name();
    auto found = VectorAlgorithmRegistry::Instance().Find(proto_case);
    ASSERT_TRUE(found.ok()) << oneof->field(i)->name();
    EXPECT_EQ((*found)->ProtoCase(), proto_case);
  }
}

TEST(VectorAlgorithmRegistryTest, FindsByNameIgnoringCase) {
  auto hnsw = VectorAlgorithmRegistry::Instance().Find("hnsw");
  ASSERT_TRUE(hnsw.ok());
  EXPECT_EQ(*hnsw, &HnswVectorAlgorithm());
  auto flat = VectorAlgorithmRegistry::Instance().Find("FLAT");
  ASSERT_TRUE(flat.ok());
  EXPECT_EQ(*flat, &FlatVectorAlgorithm());
}

TEST(VectorAlgorithmRegistryTest, UnknownNameKeepsTheFtCreateError) {
  EXPECT_EQ(VectorAlgorithmRegistry::Instance().Find("IVF").status(),
            absl::InvalidArgumentError("Unknown argument `IVF`"));
  EXPECT_EQ(VectorAlgorithmRegistry::Instance().Find("").status(),
            absl::InvalidArgumentError("Argument value is empty"));
}

TEST(VectorAlgorithmRegistryTest, UnsetAlgorithmIsUnsupported) {
  EXPECT_EQ(VectorAlgorithmRegistry::Instance()
                .Find(data_model::VectorIndex::ALGORITHM_NOT_SET)
                .status(),
            absl::InvalidArgumentError("Unsupported algorithm."));
}

}  // namespace
}  // namespace valkey_search::indexes
