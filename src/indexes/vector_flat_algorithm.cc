/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/vector_flat_algorithm.h"

#include <memory>

#include "absl/base/no_destructor.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "src/attribute_data_type.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"
#include "src/indexes/vector_base.h"
#include "src/indexes/vector_flat.h"
#include "src/rdb_serialization.h"
#include "vmsdk/src/command_parser.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::indexes {
namespace {

constexpr absl::string_view kBlockSizeParam{"BLOCK_SIZE"};
constexpr int kMaxBlockSize{10000000};

vmsdk::KeyValueParser<FlatParameters> CreateFlatParamParser() {
  vmsdk::KeyValueParser<FlatParameters> parser;
  AddSharedVectorParamParsers(parser);
  parser.AddParamParser(kBlockSizeParam,
                        GENERATE_VALUE_PARSER(FlatParameters, block_size));
  return parser;
}

class FlatAlgorithm : public VectorAlgorithm {
 public:
  absl::string_view Name() const override { return "FLAT"; }
  data_model::VectorIndex::AlgorithmCase ProtoCase() const override {
    return data_model::VectorIndex::kFlatAlgorithm;
  }
  absl::StatusOr<std::unique_ptr<data_model::VectorIndex>> ParseParameters(
      vmsdk::ArgsIterator &itr) const override {
    static const absl::NoDestructor<vmsdk::KeyValueParser<FlatParameters>>
        parser(CreateFlatParamParser());
    FlatParameters parameters;
    VMSDK_RETURN_IF_ERROR(parser->Parse(parameters, itr));
    VMSDK_RETURN_IF_ERROR(parameters.Verify());
    return parameters.ToProto();
  }
  absl::StatusOr<std::shared_ptr<VectorBase>> Create(
      const data_model::VectorIndex &vector_index_proto,
      absl::string_view attribute_identifier,
      data_model::AttributeDataType attribute_data_type,
      int db_num) const override {
    return CreateForVectorDataType<VectorFlat>(
        vector_index_proto, attribute_identifier, attribute_data_type, db_num);
  }
  absl::StatusOr<std::shared_ptr<VectorBase>> LoadFromRDB(
      ValkeyModuleCtx *ctx, const AttributeDataType *attribute_data_type,
      const data_model::VectorIndex &vector_index_proto,
      absl::string_view attribute_identifier,
      SupplementalContentChunkIter &&iter, int db_num,
      TrackedKeys *key_labels) const override {
    return LoadForVectorDataType<VectorFlat>(
        ctx, attribute_data_type, vector_index_proto, attribute_identifier,
        std::move(iter), db_num, key_labels);
  }
};

}  // namespace

absl::Status FlatParameters::Verify() const {
  VMSDK_RETURN_IF_ERROR(FTCreateVectorParameters::Verify());
  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(block_size, 1, kMaxBlockSize))
      << kBlockSizeParam
      << " must be a positive integer greater than 0 and cannot exceed "
      << kMaxBlockSize << ".";
  return absl::OkStatus();
}

std::unique_ptr<data_model::VectorIndex> FlatParameters::ToProto() const {
  auto vector_index_proto = FTCreateVectorParameters::ToProto();
  auto flat_algorithm_proto = std::make_unique<data_model::FlatAlgorithm>();
  flat_algorithm_proto->set_block_size(block_size);
  vector_index_proto->set_allocated_flat_algorithm(
      flat_algorithm_proto.release());
  return vector_index_proto;
}

const VectorAlgorithm &FlatVectorAlgorithm() {
  static const absl::NoDestructor<FlatAlgorithm> algorithm;
  return *algorithm;
}

}  // namespace valkey_search::indexes
