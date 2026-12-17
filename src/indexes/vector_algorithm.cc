/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/vector_algorithm.h"

#include <memory>

#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include "src/index_schema.pb.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/utils.h"

namespace valkey_search {
namespace {

constexpr absl::string_view kMaxDimensionsConfig{"max-vector-dimensions"};
constexpr int kDefaultDimensionsCountLimit{32768};
constexpr int kMaxDimensionsCount{64000};

/// Register the "--max-dimensions" flag. Controls the max dimensions for vector
/// indices.
static auto max_dimensions =
    vmsdk::config::NumberBuilder(kMaxDimensionsConfig,          // name
                                 kDefaultDimensionsCountLimit,  // default size
                                 1,                             // min size
                                 kMaxDimensionsCount)           // max size
        .WithValidationCallback(
            CHECK_RANGE(1, kMaxDimensionsCount, kMaxDimensionsConfig))
        .Build();

}  // namespace

namespace options {

vmsdk::config::Number &GetMaxDimensions() {
  return dynamic_cast<vmsdk::config::Number &>(*max_dimensions);
}

}  // namespace options

namespace indexes {

std::unique_ptr<data_model::VectorIndex> FTCreateVectorParameters::ToProto()
    const {
  auto vector_index_proto = std::make_unique<data_model::VectorIndex>();
  vector_index_proto->set_dimension_count(dimensions.value());
  vector_index_proto->set_distance_metric(distance_metric);
  vector_index_proto->set_vector_data_type(vector_data_type);
  vector_index_proto->set_initial_cap(initial_cap);
  return vector_index_proto;
}

absl::Status FTCreateVectorParameters::Verify() const {
  if (!dimensions) {
    return absl::InvalidArgumentError("Missing dimensions parameter.");
  }
  const auto max_dimensions_value = options::GetMaxDimensions().GetValue();
  VMSDK_RETURN_IF_ERROR(
      vmsdk::VerifyRange(dimensions.value(), 1, max_dimensions_value))
      << "The dimensions value must be a positive integer greater than 0 and "
         "less than or equal to "
      << max_dimensions_value << ".";

  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(initial_cap, 1, kMaxInitialCap))
      << kInitialCapParam
      << " must be a positive integer greater than 0 and cannot exceed "
      << kMaxInitialCap << ".";
  FTCreateVectorParameters default_values;
  if (vector_data_type == default_values.vector_data_type) {
    return absl::InvalidArgumentError("Missing vector TYPE parameter.");
  }
  if (distance_metric == default_values.distance_metric) {
    return absl::InvalidArgumentError("Missing DISTANCE_METRIC parameter.");
  }
  return absl::OkStatus();
}

}  // namespace indexes
}  // namespace valkey_search
