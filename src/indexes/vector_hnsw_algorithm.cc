/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/vector_hnsw_algorithm.h"

#include <memory>

#include "absl/base/no_destructor.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "src/attribute_data_type.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"
#include "src/indexes/vector_base.h"
#include "src/indexes/vector_hnsw.h"
#include "src/rdb_serialization.h"
#include "vmsdk/src/command_parser.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {
namespace {

constexpr absl::string_view kMParam{"M"};
constexpr absl::string_view kEfConstructionParam{"EF_CONSTRUCTION"};
constexpr absl::string_view kEfRuntimeParam{"EF_RUNTIME"};
constexpr absl::string_view kMaxMConfig{"max-vector-m"};
constexpr absl::string_view kMaxEfConstructionConfig{
    "max-vector-ef-construction"};
constexpr absl::string_view kMaxEfRuntimeConfig{"max-vector-ef-runtime"};
constexpr int kMaxM{2000000};
constexpr int kMaxEfConstruction{1000000};
constexpr int kMaxEfRuntime{1000000};

/// Register the "--max-m" flag. Controls the max M parameter for HNSW
/// algorithm.
static auto max_m =
    vmsdk::config::NumberBuilder(kMaxMConfig,  // name
                                 kMaxM,        // default size
                                 2,            // min size
                                 kMaxM)        // max size
        .WithValidationCallback(CHECK_RANGE(1, kMaxM, kMaxMConfig))
        .Build();

/// Register the "--max-ef-construction" flag. Controls the max EF construction
/// parameter for HNSW algorithm.
static auto max_ef_construction =
    vmsdk::config::NumberBuilder(kMaxEfConstructionConfig,  // name
                                 kMaxEfConstruction,        // default size
                                 1,                         // min size
                                 kMaxEfConstruction)        // max size
        .WithValidationCallback(
            CHECK_RANGE(1, kMaxEfConstruction, kMaxEfConstructionConfig))
        .Build();

/// Register the "--max-ef-runtime" flag. Controls the max EF runtime parameter
/// for HNSW algorithm.
static auto max_ef_runtime =
    vmsdk::config::NumberBuilder(kMaxEfRuntimeConfig,  // name
                                 kMaxEfRuntime,        // default size
                                 1,                    // min size
                                 kMaxEfRuntime)        // max size
        .WithValidationCallback(
            CHECK_RANGE(1, kMaxEfRuntime, kMaxEfRuntimeConfig))
        .Build();

}  // namespace

namespace options {

vmsdk::config::Number &GetMaxM() {
  return dynamic_cast<vmsdk::config::Number &>(*max_m);
}

vmsdk::config::Number &GetMaxEfConstruction() {
  return dynamic_cast<vmsdk::config::Number &>(*max_ef_construction);
}

vmsdk::config::Number &GetMaxEfRuntime() {
  return dynamic_cast<vmsdk::config::Number &>(*max_ef_runtime);
}

}  // namespace options

namespace indexes {
namespace {

vmsdk::KeyValueParser<HNSWParameters> CreateHNSWParser() {
  vmsdk::KeyValueParser<HNSWParameters> parser;
  AddSharedVectorParamParsers(parser);
  parser.AddParamParser(kMParam, GENERATE_VALUE_PARSER(HNSWParameters, m));
  parser.AddParamParser(kEfConstructionParam,
                        GENERATE_VALUE_PARSER(HNSWParameters, ef_construction));
  parser.AddParamParser(kEfRuntimeParam,
                        GENERATE_VALUE_PARSER(HNSWParameters, ef_runtime));
  return parser;
}

class HnswAlgorithm : public VectorAlgorithm {
 public:
  absl::string_view Name() const override { return "HNSW"; }
  data_model::VectorIndex::AlgorithmCase ProtoCase() const override {
    return data_model::VectorIndex::kHnswAlgorithm;
  }
  absl::StatusOr<std::unique_ptr<data_model::VectorIndex>> ParseParameters(
      vmsdk::ArgsIterator &itr) const override {
    static const absl::NoDestructor<vmsdk::KeyValueParser<HNSWParameters>>
        parser(CreateHNSWParser());
    HNSWParameters parameters;
    VMSDK_RETURN_IF_ERROR(parser->Parse(parameters, itr));
    VMSDK_RETURN_IF_ERROR(parameters.Verify());
    return parameters.ToProto();
  }
  absl::StatusOr<std::shared_ptr<VectorBase>> Create(
      const data_model::VectorIndex &vector_index_proto,
      absl::string_view attribute_identifier,
      data_model::AttributeDataType attribute_data_type,
      int db_num) const override {
    return CreateForVectorDataType<VectorHNSW>(
        vector_index_proto, attribute_identifier, attribute_data_type, db_num);
  }
  absl::StatusOr<std::shared_ptr<VectorBase>> LoadFromRDB(
      ValkeyModuleCtx *ctx, const AttributeDataType *attribute_data_type,
      const data_model::VectorIndex &vector_index_proto,
      absl::string_view attribute_identifier,
      SupplementalContentChunkIter &&iter, int db_num,
      TrackedKeys *key_labels) const override {
    return LoadForVectorDataType<VectorHNSW>(
        ctx, attribute_data_type, vector_index_proto, attribute_identifier,
        std::move(iter), db_num, key_labels);
  }
};

}  // namespace

std::unique_ptr<data_model::VectorIndex> HNSWParameters::ToProto() const {
  auto vector_index_proto = FTCreateVectorParameters::ToProto();
  auto hnsw_algorithm_proto = std::make_unique<data_model::HNSWAlgorithm>();
  hnsw_algorithm_proto->set_m(m);
  hnsw_algorithm_proto->set_ef_construction(ef_construction);
  hnsw_algorithm_proto->set_ef_runtime(ef_runtime);
  vector_index_proto->set_allocated_hnsw_algorithm(
      hnsw_algorithm_proto.release());
  return vector_index_proto;
}

absl::Status HNSWParameters::Verify() const {
  VMSDK_RETURN_IF_ERROR(FTCreateVectorParameters::Verify());
  const auto max_m_value = options::GetMaxM().GetValue();
  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(m, 2, max_m_value))
      << kMParam
      << " must be a positive integer greater than 2 and cannot exceed "
      << max_m_value << ".";

  const auto max_ef_construction_value =
      options::GetMaxEfConstruction().GetValue();
  VMSDK_RETURN_IF_ERROR(
      vmsdk::VerifyRange(ef_construction, 1, max_ef_construction_value))
      << kEfConstructionParam
      << " must be a positive integer greater than 0 and cannot exceed "
      << max_ef_construction_value << ".";
  const auto max_ef_runtime_value = options::GetMaxEfRuntime().GetValue();
  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(ef_runtime, 1, max_ef_runtime_value))
      << kEfRuntimeParam
      << " must be a positive integer greater than 0 and cannot exceed "
      << max_ef_runtime_value << ".";
  return absl::OkStatus();
}

const VectorAlgorithm &HnswVectorAlgorithm() {
  static const absl::NoDestructor<HnswAlgorithm> algorithm;
  return *algorithm;
}

}  // namespace indexes
}  // namespace valkey_search
