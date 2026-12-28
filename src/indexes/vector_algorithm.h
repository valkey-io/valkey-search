/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHM_H_
#define VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHM_H_

#include <memory>
#include <optional>
#include <type_traits>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "src/attribute_data_type.h"
#include "src/index_schema.pb.h"
#include "src/indexes/bfloat16.h"
#include "src/indexes/fp16.h"
#include "src/indexes/vector_base.h"
#include "src/rdb_serialization.h"
#include "vmsdk/src/command_parser.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {
namespace options {

/// Return the maximum number of dimensions allowed for vector indices.
vmsdk::config::Number &GetMaxDimensions();

}  // namespace options

namespace indexes {

// A vector algorithm, such as HNSW or FLAT. Each algorithm has one instance,
// listed in VectorAlgorithmRegistry (vector_algorithm_registry.h). FT.CREATE,
// index creation and RDB load reach an algorithm only through this interface;
// the index itself is a VectorBase.
class VectorAlgorithm {
 public:
  virtual ~VectorAlgorithm() = default;

  // The FT.CREATE name, also reported by FT.INFO, e.g. "HNSW".
  virtual absl::string_view Name() const = 0;
  // The VectorIndex.algorithm case this algorithm owns.
  virtual data_model::VectorIndex::AlgorithmCase ProtoCase() const = 0;

  // Parses an attribute's parameter block, shared parameters included, and
  // returns the checked VectorIndex.
  virtual absl::StatusOr<std::unique_ptr<data_model::VectorIndex>>
  ParseParameters(vmsdk::ArgsIterator &itr) const = 0;

  // Builds an empty index.
  virtual absl::StatusOr<std::shared_ptr<VectorBase>> Create(
      const data_model::VectorIndex &vector_index_proto,
      absl::string_view attribute_identifier,
      data_model::AttributeDataType attribute_data_type, int db_num) const = 0;

  // Builds an index from its RDB section. See VectorBase for `key_labels`.
  virtual absl::StatusOr<std::shared_ptr<VectorBase>> LoadFromRDB(
      ValkeyModuleCtx *ctx, const AttributeDataType *attribute_data_type,
      const data_model::VectorIndex &vector_index_proto,
      absl::string_view attribute_identifier,
      SupplementalContentChunkIter &&iter, int db_num,
      TrackedKeys *key_labels) const = 0;
};

constexpr absl::string_view kDimensionsParam{"DIM"};
constexpr absl::string_view kDistanceMetricParam{"DISTANCE_METRIC"};
constexpr absl::string_view kDataTypeParam{"TYPE"};
constexpr absl::string_view kInitialCapParam{"INITIAL_CAP"};
constexpr int kDefaultInitialCap{10 * 1024};
constexpr int kMaxInitialCap{10000000};

// The parameters every vector algorithm takes. An algorithm's parameter struct
// derives from it.
struct FTCreateVectorParameters {
  std::optional<int> dimensions;
  data_model::DistanceMetric distance_metric{
      data_model::DistanceMetric::DISTANCE_METRIC_UNSPECIFIED};
  data_model::VectorDataType vector_data_type{
      data_model::VectorDataType::VECTOR_DATA_TYPE_UNSPECIFIED};
  int initial_cap{kDefaultInitialCap};
  absl::Status Verify() const;
  std::unique_ptr<data_model::VectorIndex> ToProto() const;
};

// Adds the shared parameters to an algorithm's parser.
template <typename P>
void AddSharedVectorParamParsers(vmsdk::KeyValueParser<P> &parser) {
  parser.AddParamParser(kDimensionsParam, GENERATE_VALUE_PARSER(P, dimensions));
  parser.AddParamParser(
      kDataTypeParam,
      GENERATE_ENUM_PARSER(P, vector_data_type, *kVectorDataTypeByStr));
  parser.AddParamParser(
      kDistanceMetricParam,
      GENERATE_ENUM_PARSER(P, distance_metric, *kDistanceMetricByStr));
  parser.AddParamParser(kInitialCapParam,
                        GENERATE_VALUE_PARSER(P, initial_cap));
}

// Calls `fn` with a `T*` null tag for the storage type T that `type` names.
// BFLOAT16 also requires a SIMD-safe BF16 path on this CPU.
template <typename Fn>
absl::StatusOr<std::shared_ptr<VectorBase>> ForVectorDataType(
    data_model::VectorDataType type, Fn &&fn) {
  switch (type) {
    case data_model::VECTOR_DATA_TYPE_FLOAT32:
      return fn(static_cast<float *>(nullptr));
    case data_model::VECTOR_DATA_TYPE_FLOAT16:
      return fn(static_cast<float16 *>(nullptr));
    case data_model::VECTOR_DATA_TYPE_BFLOAT16:
      VMSDK_RETURN_IF_ERROR(CheckSimsimdBf16Capability());
      return fn(static_cast<bfloat16 *>(nullptr));
    default:
      return absl::InvalidArgumentError("Unsupported vector data type.");
  }
}

// VectorAlgorithm::Create for an index class template AlgoT<T>.
template <template <typename> class AlgoT>
absl::StatusOr<std::shared_ptr<VectorBase>> CreateForVectorDataType(
    const data_model::VectorIndex &vector_index_proto,
    absl::string_view attribute_identifier,
    data_model::AttributeDataType attribute_data_type, int db_num) {
  return ForVectorDataType(
      vector_index_proto.vector_data_type(),
      [&](auto *tag) -> absl::StatusOr<std::shared_ptr<VectorBase>> {
        using T = std::remove_pointer_t<decltype(tag)>;
        return AlgoT<T>::Create(vector_index_proto, attribute_identifier,
                                attribute_data_type, db_num);
      });
}

// VectorAlgorithm::LoadFromRDB for an index class template AlgoT<T>.
template <template <typename> class AlgoT>
absl::StatusOr<std::shared_ptr<VectorBase>> LoadForVectorDataType(
    ValkeyModuleCtx *ctx, const AttributeDataType *attribute_data_type,
    const data_model::VectorIndex &vector_index_proto,
    absl::string_view attribute_identifier, SupplementalContentChunkIter &&iter,
    int db_num, TrackedKeys *key_labels) {
  return ForVectorDataType(
      vector_index_proto.vector_data_type(),
      [&](auto *tag) -> absl::StatusOr<std::shared_ptr<VectorBase>> {
        using T = std::remove_pointer_t<decltype(tag)>;
        return AlgoT<T>::LoadFromRDB(ctx, attribute_data_type,
                                     vector_index_proto, attribute_identifier,
                                     std::move(iter), db_num, key_labels);
      });
}

}  // namespace indexes
}  // namespace valkey_search

#endif  // VALKEYSEARCH_SRC_INDEXES_VECTOR_ALGORITHM_H_
