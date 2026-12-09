/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */
#include "src/commands/ft_create_parser.h"

#include <sys/types.h>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <set>
#include <string>

#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "src/attribute_data_type.h"
#include "src/index_schema.h"
#include "src/index_schema.pb.h"
#include "src/indexes/index_base.h"
#include "src/indexes/svs_limits.h"
#include "src/indexes/text/language.h"
#include "src/indexes/text/language_registry.h"
#include "src/indexes/vector_base.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/command_parser.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {
namespace {

constexpr absl::string_view kInitialCapParam{"INITIAL_CAP"};
constexpr absl::string_view kBlockSizeParam{"BLOCK_SIZE"};
constexpr absl::string_view kMParam{"M"};
constexpr absl::string_view kEfConstructionParam{"EF_CONSTRUCTION"};
constexpr absl::string_view kEfRuntimeParam{"EF_RUNTIME"};
constexpr absl::string_view kGraphMaxDegreeParam{"GRAPH_MAX_DEGREE"};
constexpr absl::string_view kConstructionWindowSizeParam{
    "CONSTRUCTION_WINDOW_SIZE"};
constexpr absl::string_view kSearchWindowSizeParam{"SEARCH_WINDOW_SIZE"};
constexpr absl::string_view kAlphaParam{"ALPHA"};
constexpr absl::string_view kTrainingThresholdParam{"TRAINING_THRESHOLD"};
constexpr absl::string_view kCompressionParam{"COMPRESSION"};

const absl::NoDestructor<
    absl::flat_hash_map<absl::string_view, data_model::SVSCompressionType>>
    kSVSCompressionByStr({
        {"NONE", data_model::SVS_COMPRESSION_NONE},
        {"FP16", data_model::SVS_COMPRESSION_FP16},
        {"SQ8", data_model::SVS_COMPRESSION_SQ8},
    });

constexpr absl::string_view kDimensionsParam{"DIM"};
constexpr absl::string_view kDistanceMetricParam{"DISTANCE_METRIC"};
constexpr absl::string_view kDataTypeParam{"TYPE"};
constexpr absl::string_view kPrefixParam{"PREFIX"};
constexpr absl::string_view kFilterParam{"FILTER"};
constexpr absl::string_view kLanguageParam{"LANGUAGE"};
constexpr absl::string_view kLanguageFieldParam{"LANGUAGE_FIELD"};
constexpr absl::string_view kScoreFieldParam{"SCORE_FIELD"};
constexpr absl::string_view kPayloadFieldParam{"PAYLOAD_FIELD"};
const absl::string_view kAsParam{"AS"};
const absl::string_view kOnParam{"ON"};
const absl::string_view kSeparatorParam{"SEPARATOR"};
const absl::string_view kCaseSensitiveParam{"CASESENSITIVE"};
const absl::string_view kScoreParam{"SCORE"};
constexpr absl::string_view kSchemaParam{"SCHEMA"};
constexpr absl::string_view kSkipInitialScan("SKIPINITIALSCAN");
constexpr absl::string_view kNoHlParam{"NOHL"};
constexpr absl::string_view kSortableParam{"SORTABLE"};
constexpr absl::string_view kUnfParam{"UNF"};
constexpr absl::string_view kQueryTimeoutParam{"QUERY_TIMEOUT"};
constexpr size_t kDefaultAttributesCountLimit{1000};
constexpr int kDefaultDimensionsCountLimit{32768};
constexpr int kDefaultPrefixesCountLimit{8};
constexpr int kDefaultTagFieldLenLimit{256};
constexpr int kDefaultNumericFieldLenLimit{128};
constexpr size_t kMaxAttributesCount{10000};
constexpr int kMaxDimensionsCount{64000};
constexpr int kMaxInitialCap{10000000};
constexpr int kMaxBlockSize{10000000};
constexpr int kMaxM{2000000};
constexpr int kMaxEfConstruction{1000000};
constexpr int kMaxEfRuntime{1000000};
constexpr int kMaxPrefixesCount{16};
constexpr int kMaxTagFieldLen{10000};
constexpr int kMaxNumericFieldLen{256};
constexpr int kTimeoutMs{50000};
constexpr int kMinTimeoutMs{1};
constexpr int kMaxTimeoutMs{60000};
constexpr size_t kMaxTextFieldsCount{64};

constexpr absl::string_view kMaxPrefixesConfig{"max-prefixes"};
constexpr absl::string_view kMaxTagFieldLenConfig{"max-tag-field-length"};
constexpr absl::string_view kMaxNumericFieldLenConfig{
    "max-numeric-field-length"};
constexpr absl::string_view kMaxAttributesConfig{"max-attributes"};
constexpr absl::string_view kMaxVectorAttributesConfig{"max-vector-attributes"};
constexpr absl::string_view kMaxDimensionsConfig{"max-vector-dimensions"};
constexpr absl::string_view kMaxMConfig{"max-vector-m"};
constexpr absl::string_view kMaxEfConstructionConfig{
    "max-vector-ef-construction"};
constexpr absl::string_view kMaxEfRuntimeConfig{"max-vector-ef-runtime"};
constexpr absl::string_view kDefaultTimeoutMs{"default-timeout-ms"};

// FullText variables
constexpr absl::string_view kTextParam{"TEXT"};
constexpr absl::string_view kPunctuationParam{"PUNCTUATION"};
constexpr absl::string_view kWithOffsetsParam{"WITHOFFSETS"};
constexpr absl::string_view kNoOffsetsParam{"NOOFFSETS"};
constexpr absl::string_view kWithSuffixTrieParam{"WITHSUFFIXTRIE"};
constexpr absl::string_view kNoSuffixTrieParam{"NOSUFFIXTRIE"};
constexpr absl::string_view kNoStopWordsParam{"NOSTOPWORDS"};
constexpr absl::string_view kStopWordsParam{"STOPWORDS"};
constexpr absl::string_view kNoStemParam{"NOSTEM"};
constexpr absl::string_view kMinStemSizeParam{"MINSTEMSIZE"};
constexpr absl::string_view kWeight("WEIGHT");

/// Register the "--max-prefixes" flag. Controls the max number of prefixes per
/// index.
static auto max_prefixes =
    vmsdk::config::NumberBuilder(kMaxPrefixesConfig,          // name
                                 kDefaultPrefixesCountLimit,  // default size
                                 1,                           // min size
                                 kMaxPrefixesCount)           // max size
        .WithValidationCallback(
            CHECK_RANGE(1, kMaxPrefixesCount, kMaxPrefixesConfig))
        .Build();

/// Register the "--max-tag-field-length" flag. Controls the max length of a tag
/// field.
static auto max_tag_field_len =
    vmsdk::config::NumberBuilder(kMaxTagFieldLenConfig,     // name
                                 kDefaultTagFieldLenLimit,  // default size
                                 1,                         // min size
                                 kMaxTagFieldLen)           // max size
        .WithValidationCallback(
            CHECK_RANGE(1, kMaxTagFieldLen, kMaxTagFieldLenConfig))
        .Build();

/// Register the "--max-numeric-field-length" flag. Controls the max length of a
/// numeric field.
static auto max_numeric_field_len =
    vmsdk::config::NumberBuilder(kMaxNumericFieldLenConfig,     // name
                                 kDefaultNumericFieldLenLimit,  // default size
                                 1,                             // min size
                                 kMaxNumericFieldLen)           // max size
        .WithValidationCallback(
            CHECK_RANGE(1, kMaxNumericFieldLen, kMaxNumericFieldLenConfig))
        .Build();

/// Register the "--max-attributes" flag. Controls the max number of attributes
/// per index.
static auto max_attributes =
    vmsdk::config::NumberBuilder(kMaxAttributesConfig,          // name
                                 kDefaultAttributesCountLimit,  // default size
                                 1,                             // min size
                                 kMaxAttributesCount)           // max size
        .WithValidationCallback(
            CHECK_RANGE(1, kMaxAttributesCount, kMaxAttributesConfig))
        .Build();

/// Register the "--max-vector-attributes" flag. Controls the max number of
/// attributes per index.
/// This is a legacy incorrectly named configuration. left intact for backward
/// compatibility. But it's deprecated.
static auto max_vector_attributes =
    vmsdk::config::NumberBuilder(kMaxVectorAttributesConfig,    // name
                                 kDefaultAttributesCountLimit,  // default size
                                 1,                             // min size
                                 kMaxAttributesCount)           // max size
        .WithValidationCallback(
            CHECK_RANGE(1, kMaxAttributesCount, kMaxVectorAttributesConfig))
        .Build();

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

/// Register the "--default-timeout-ms" flag. Controls the default timeout
/// in milliseconds for FT.SEARCH.
static auto default_timeout_ms =
    vmsdk::config::NumberBuilder(kDefaultTimeoutMs,  // name
                                 kTimeoutMs,         // default timeout
                                 kMinTimeoutMs,      // min timeout
                                 kMaxTimeoutMs)      // max timeout
        .Build();

const absl::NoDestructor<
    absl::flat_hash_map<absl::string_view, data_model::Language>>
    kLanguageByStr({{"ENGLISH", data_model::LANGUAGE_ENGLISH},
                    {"FRENCH", data_model::LANGUAGE_FRENCH},
                    {"GERMAN", data_model::LANGUAGE_GERMAN},
                    {"SPANISH", data_model::LANGUAGE_SPANISH},
                    {"ITALIAN", data_model::LANGUAGE_ITALIAN},
                    {"PORTUGUESE", data_model::LANGUAGE_PORTUGUESE},
                    {"RUSSIAN", data_model::LANGUAGE_RUSSIAN},
                    {"SWEDISH", data_model::LANGUAGE_SWEDISH},
                    {"TURKISH", data_model::LANGUAGE_TURKISH},
                    {"DUTCH", data_model::LANGUAGE_DUTCH},
                    {"INDONESIAN", data_model::LANGUAGE_INDONESIAN},
                    {"ARABIC", data_model::LANGUAGE_ARABIC}});
const absl::NoDestructor<
    absl::flat_hash_map<absl::string_view, data_model::AttributeDataType>>
    kOnDataTypeByStr({{"HASH", data_model::ATTRIBUTE_DATA_TYPE_HASH},
                      {"JSON", data_model::ATTRIBUTE_DATA_TYPE_JSON}});
// PREFIX <count> <prefix>...: parsed from the flexible pre-SCHEMA ordering
// loop, so it may appear anywhere before SCHEMA relative to the other
// options. `seen` tracks whether a PREFIX clause has been consumed; the
// caller uses it after the loop to enforce that a hash-tagged index has one,
// which cannot be decided here because an iteration without PREFIX is normal.
absl::Status ParsePrefixes(vmsdk::ArgsIterator &itr,
                           data_model::IndexSchema &index_schema_proto,
                           std::optional<absl::string_view> index_hash_tag,
                           bool &seen) {
  uint32_t prefixes_cnt{0};
  VMSDK_ASSIGN_OR_RETURN(
      auto res, vmsdk::ParseParam(kPrefixParam, false, itr, prefixes_cnt));
  if (!res) {
    return absl::OkStatus();
  }
  // A second PREFIX clause is rejected rather than appended: accumulating
  // would let repeated clauses slip past the max-prefixes bound checked
  // below, and "PREFIX 1 a: PREFIX 1 b:" is far more likely a typo for
  // "PREFIX 2 a: b:" than a deliberate union. This input was already an
  // error before PREFIX joined the ordering loop, just a more confusing one
  // ("Unexpected parameter `PREFIX`, expecting `SCHEMA`").
  if (seen) {
    return absl::InvalidArgumentError(
        absl::StrCat("`", kPrefixParam, "` specified multiple times"));
  }
  seen = true;
  if (prefixes_cnt > (uint32_t)itr.DistanceEnd()) {
    return absl::InvalidArgumentError(
        absl::StrCat("Bad arguments for PREFIX: `", prefixes_cnt,
                     "` is outside acceptable bounds"));
  }
  // Check if the number of prefixes exceeds the configured maximum
  const auto max_prefixes = options::GetMaxPrefixes().GetValue();
  VMSDK_RETURN_IF_ERROR(
      vmsdk::VerifyRange(prefixes_cnt, std::nullopt, max_prefixes))
      << "Number of prefixes (" << prefixes_cnt
      << ") exceeds the maximum allowed (" << max_prefixes << ")";
  //
  // Parse prefixes and ensure they match the index hash tag constraints
  //
  for (uint32_t i = 0; i < prefixes_cnt; ++i) {
    VMSDK_ASSIGN_OR_RETURN(auto itr_arg, itr.Get());
    auto this_tag = vmsdk::ParseHashTag(vmsdk::ToStringView(itr_arg));
    if (index_hash_tag.has_value()) {
      if (!this_tag.has_value() || this_tag.value() != index_hash_tag.value()) {
        return absl::InvalidArgumentError(
            "All PREFIX arguments must contain the same hash tag as the index");
      }
    } else if (this_tag.has_value()) {
      return absl::InvalidArgumentError(
          "PREFIX argument(s) must not contain a hash tag");
    }
    index_schema_proto.add_subscribed_key_prefixes(
        std::string(vmsdk::ToStringView(itr_arg)));
    itr.Next();
  }
  return absl::OkStatus();
}
std::string NotSupportedParamErrorMsg(absl::string_view param) {
  return absl::StrCat("The parameter `", param, "` is not supported");
}
// FILTER <expression>: an index-level predicate evaluated against each
// candidate key during ingestion. Like the other pre-SCHEMA options this is
// parsed from the flexible ordering loop, so it may appear anywhere before
// SCHEMA rather than only immediately after PREFIX.
absl::Status ParseFilter(vmsdk::ArgsIterator &itr,
                         data_model::IndexSchema &index_schema_proto) {
  VMSDK_ASSIGN_OR_RETURN(auto res,
                         vmsdk::IsParamKeyMatch(kFilterParam, false, itr));
  if (!res) {
    return absl::OkStatus();
  }
  absl::string_view filter_expr;
  VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, filter_expr));
  if (filter_expr.empty()) {
    return absl::InvalidArgumentError("FILTER expression cannot be empty");
  }
  index_schema_proto.set_filter(std::string(filter_expr));
  return absl::OkStatus();
}

absl::Status ParseLanguage(vmsdk::ArgsIterator &itr,
                           data_model::IndexSchema &index_schema_proto) {
  data_model::Language language{data_model::Language::LANGUAGE_ENGLISH};
  VMSDK_ASSIGN_OR_RETURN(auto res, ParseParam(kLanguageParam, false, itr,
                                              language, *kLanguageByStr));
  if (res) {
    index_schema_proto.set_language(language);
  }
  VMSDK_ASSIGN_OR_RETURN(
      res, vmsdk::IsParamKeyMatch(kLanguageFieldParam, false, itr));
  if (res) {
    return absl::InvalidArgumentError(
        NotSupportedParamErrorMsg(kLanguageFieldParam));
  }
  return absl::OkStatus();
}
absl::Status ParseScore(vmsdk::ArgsIterator &itr,
                        data_model::IndexSchema &index_schema_proto) {
  float score{IndexSchema::kDefaultDocumentScore};
  VMSDK_ASSIGN_OR_RETURN(auto res,
                         vmsdk::ParseParam(kScoreParam, false, itr, score));
  if (res) {
    if (score < 0.0 || score > 1.0) {
      return absl::InvalidArgumentError(
          absl::StrCat("`", kScoreParam, "` parameter with a value `", score,
                       "` is not supported. The value must be between "
                       "0.0 and 1.0"));
    }
    index_schema_proto.set_score(score);
  }
  // Parse SCORE_FIELD: the name of the document field whose numeric value
  // is used as the document's custom score. Only one per index.
  std::string score_field;
  VMSDK_ASSIGN_OR_RETURN(
      res, vmsdk::ParseParam(kScoreFieldParam, false, itr, score_field));
  if (res) {
    index_schema_proto.set_score_field(score_field);
  }
  return absl::OkStatus();
}

absl::Status ParseQueryTimeout(vmsdk::ArgsIterator &itr,
                               data_model::IndexSchema &index_schema_proto) {
  uint32_t timeout_ms = 0;
  VMSDK_ASSIGN_OR_RETURN(
      auto res, vmsdk::ParseParam(kQueryTimeoutParam, false, itr, timeout_ms));
  if (!res) {
    return absl::OkStatus();
  }
  if (timeout_ms < kMinTimeoutMs || timeout_ms > kMaxTimeoutMs) {
    return absl::InvalidArgumentError(
        absl::StrCat(kQueryTimeoutParam,
                     " must be a positive integer greater than 0 and cannot "
                     "exceed ",
                     kMaxTimeoutMs, "."));
  }
  index_schema_proto.set_query_timeout_ms(timeout_ms);
  return absl::OkStatus();
}

vmsdk::KeyValueParser<HNSWParameters> CreateHNSWParser() {
  vmsdk::KeyValueParser<HNSWParameters> parser;
  parser.AddParamParser(kDimensionsParam,
                        GENERATE_VALUE_PARSER(HNSWParameters, dimensions));
  parser.AddParamParser(kDataTypeParam,
                        GENERATE_ENUM_PARSER(HNSWParameters, vector_data_type,
                                             *indexes::kVectorDataTypeByStr));
  parser.AddParamParser(kDistanceMetricParam,
                        GENERATE_ENUM_PARSER(HNSWParameters, distance_metric,
                                             *indexes::kDistanceMetricByStr));
  parser.AddParamParser(kInitialCapParam,
                        GENERATE_VALUE_PARSER(HNSWParameters, initial_cap));
  parser.AddParamParser(kMParam, GENERATE_VALUE_PARSER(HNSWParameters, m));
  parser.AddParamParser(kEfConstructionParam,
                        GENERATE_VALUE_PARSER(HNSWParameters, ef_construction));
  parser.AddParamParser(kEfRuntimeParam,
                        GENERATE_VALUE_PARSER(HNSWParameters, ef_runtime));
  return parser;
}
vmsdk::KeyValueParser<SVSVamanaParameters> CreateSVSParser() {
  vmsdk::KeyValueParser<SVSVamanaParameters> parser;
  parser.AddParamParser(kDimensionsParam,
                        GENERATE_VALUE_PARSER(SVSVamanaParameters, dimensions));
  parser.AddParamParser(
      kDataTypeParam,
      GENERATE_ENUM_PARSER(SVSVamanaParameters, vector_data_type,
                           *indexes::kVectorDataTypeByStr));
  parser.AddParamParser(
      kDistanceMetricParam,
      GENERATE_ENUM_PARSER(SVSVamanaParameters, distance_metric,
                           *indexes::kDistanceMetricByStr));
  parser.AddParamParser(
      kInitialCapParam,
      GENERATE_VALUE_PARSER(SVSVamanaParameters, initial_cap));
  parser.AddParamParser(
      kGraphMaxDegreeParam,
      GENERATE_VALUE_PARSER(SVSVamanaParameters, graph_max_degree));
  parser.AddParamParser(
      kConstructionWindowSizeParam,
      GENERATE_VALUE_PARSER(SVSVamanaParameters, construction_window_size));
  parser.AddParamParser(
      kSearchWindowSizeParam,
      GENERATE_VALUE_PARSER(SVSVamanaParameters, search_window_size));
  parser.AddParamParser(kAlphaParam,
                        GENERATE_VALUE_PARSER(SVSVamanaParameters, alpha));
  parser.AddParamParser(
      kTrainingThresholdParam,
      GENERATE_VALUE_PARSER(SVSVamanaParameters, training_threshold));
  parser.AddParamParser(kCompressionParam,
                        GENERATE_ENUM_PARSER(SVSVamanaParameters, compression,
                                             *kSVSCompressionByStr));
  return parser;
}
vmsdk::KeyValueParser<FlatParameters> CreateFlatParamParser() {
  vmsdk::KeyValueParser<FlatParameters> parser;
  parser.AddParamParser(kDimensionsParam,
                        GENERATE_VALUE_PARSER(FlatParameters, dimensions));
  parser.AddParamParser(kDataTypeParam,
                        GENERATE_ENUM_PARSER(FlatParameters, vector_data_type,
                                             *indexes::kVectorDataTypeByStr));
  parser.AddParamParser(kDistanceMetricParam,
                        GENERATE_ENUM_PARSER(FlatParameters, distance_metric,
                                             *indexes::kDistanceMetricByStr));
  parser.AddParamParser(kInitialCapParam,
                        GENERATE_VALUE_PARSER(FlatParameters, initial_cap));
  parser.AddParamParser(kBlockSizeParam,
                        GENERATE_VALUE_PARSER(FlatParameters, block_size));
  return parser;
}
absl::Status ParseVector(vmsdk::ArgsIterator &itr,
                         data_model::Index &index_proto) {
  absl::string_view algo_str;
  VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, algo_str));
  data_model::VectorIndex::AlgorithmCase algo{
      data_model::VectorIndex::ALGORITHM_NOT_SET};
  VMSDK_ASSIGN_OR_RETURN(algo,
                         vmsdk::ToEnum(algo_str, *indexes::kVectorAlgoByStr));
  uint32_t params_num;
  VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, params_num));
  if (params_num > static_cast<uint32_t>(itr.DistanceEnd() + 1)) {
    return absl::InvalidArgumentError(
        absl::StrCat("Expected ", params_num, " parameters for ",
                     absl::AsciiStrToUpper(algo_str), " but got ",
                     itr.DistanceEnd(), " parameters."));
  }
  VMSDK_ASSIGN_OR_RETURN(auto vector_itr, itr.SubIterator(params_num));
  if (algo == data_model::VectorIndex::kHnswAlgorithm) {
    static auto parser = CreateHNSWParser();
    HNSWParameters parameters;
    VMSDK_RETURN_IF_ERROR(parser.Parse(parameters, vector_itr));
    VMSDK_RETURN_IF_ERROR(parameters.Verify());
    index_proto.set_allocated_vector_index(parameters.ToProto().release());
  } else if (algo == data_model::VectorIndex::kSvsVamanaAlgorithm) {
    static auto parser = CreateSVSParser();
    SVSVamanaParameters parameters;
    VMSDK_RETURN_IF_ERROR(parser.Parse(parameters, vector_itr));
    VMSDK_RETURN_IF_ERROR(parameters.Verify());
    index_proto.set_allocated_vector_index(parameters.ToProto().release());
  } else {
    static auto parser = CreateFlatParamParser();
    FlatParameters parameters;
    VMSDK_RETURN_IF_ERROR(parser.Parse(parameters, vector_itr));
    VMSDK_RETURN_IF_ERROR(parameters.Verify());
    index_proto.set_allocated_vector_index(parameters.ToProto().release());
  }
  itr.Next(params_num);
  return absl::OkStatus();
}
absl::Status ParseNumeric(vmsdk::ArgsIterator &itr,
                          data_model::Index &index_proto,
                          absl::string_view attribute_identifier) {
  const auto max_numeric_identifier_len =
      options::GetMaxNumericFieldLen().GetValue();
  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(
      attribute_identifier.length(), std::nullopt, max_numeric_identifier_len))
      << "A numeric field can have a maximum length of "
      << max_numeric_identifier_len << ".";
  auto numeric_index_proto = std::make_unique<data_model::NumericIndex>();
  index_proto.set_allocated_numeric_index(numeric_index_proto.release());
  return absl::OkStatus();
}
vmsdk::KeyValueParser<FTCreateTagParameters> CreateTagParser() {
  vmsdk::KeyValueParser<FTCreateTagParameters> parser;
  parser.AddParamParser(
      kSeparatorParam,
      std::make_unique<vmsdk::ParamParser<FTCreateTagParameters>>(
          [](FTCreateTagParameters &params,
             vmsdk::ArgsIterator &itr) -> absl::Status {
            VMSDK_RETURN_IF_ERROR(
                vmsdk::ParseParamValue(itr, params.separator));
            params.explicit_separator = true;
            return absl::OkStatus();
          }));
  parser.AddParamParser(
      kCaseSensitiveParam,
      GENERATE_FLAG_PARSER(FTCreateTagParameters, case_sensitive));
  return parser;
}
absl::Status ParseTag(vmsdk::ArgsIterator &itr, data_model::Index &index_proto,
                      absl::string_view attribute_identifier) {
  const auto max_tag_identifier_len = options::GetMaxTagFieldLen().GetValue();
  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(
      attribute_identifier.length(), std::nullopt, max_tag_identifier_len))
      << "A tag field can have a maximum length of " << max_tag_identifier_len
      << ".";
  auto tag_index_proto = std::make_unique<data_model::TagIndex>();
  static auto parser = CreateTagParser();
  FTCreateTagParameters parameters;
  VMSDK_RETURN_IF_ERROR(parser.Parse(parameters, itr, false));
  if (parameters.separator.length() != 1) {
    return absl::InvalidArgumentError(
        absl::StrCat("The separator must be a single character, but got `",
                     parameters.separator, "`"));
  }
  tag_index_proto->set_separator(parameters.separator);
  tag_index_proto->set_explicit_separator(parameters.explicit_separator);
  tag_index_proto->set_case_sensitive(parameters.case_sensitive);
  index_proto.set_allocated_tag_index(tag_index_proto.release());
  return absl::OkStatus();
}

vmsdk::KeyValueParser<PerFieldTextParams> CreateTextFieldParser() {
  vmsdk::KeyValueParser<PerFieldTextParams> parser;
  // Field-level parameters only: WITHSUFFIXTRIE, NOSUFFIXTRIE, NOSTEM, WEIGHT
  parser.AddParamParser(
      kWithSuffixTrieParam,
      GENERATE_FLAG_PARSER(PerFieldTextParams, with_suffix_trie));
  parser.AddParamParser(
      kNoSuffixTrieParam,
      GENERATE_NEGATIVE_FLAG_PARSER(PerFieldTextParams, with_suffix_trie));
  parser.AddParamParser(kNoStemParam,
                        GENERATE_FLAG_PARSER(PerFieldTextParams, no_stem));
  parser.AddParamParser(kWeight,
                        GENERATE_VALUE_PARSER(PerFieldTextParams, weight));
  return parser;
}

absl::Status ParseStopWords(vmsdk::ArgsIterator &itr,
                            PerIndexTextParams &params) {
  uint32_t count;
  VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, count));
  params.stop_words.emplace();
  if (count == 0) {
    return absl::OkStatus();
  }

  // Check if we have enough arguments remaining
  if (static_cast<uint32_t>(itr.DistanceEnd()) < count) {
    return absl::OutOfRangeError(
        "Missing argument for STOPWORDS. The count does not match the number "
        "of arguments provided for STOPWORDS");
  }

  for (uint32_t i = 0; i < count; ++i) {
    std::string word;
    VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, word));
    params.stop_words->push_back(std::move(word));
  }
  return absl::OkStatus();
}

vmsdk::KeyValueParser<PerIndexTextParams> CreateSchemaTextParser() {
  vmsdk::KeyValueParser<PerIndexTextParams> parser;

  parser.AddParamParser(kPunctuationParam,
                        GENERATE_VALUE_PARSER(PerIndexTextParams, punctuation));

  parser.AddParamParser(kWithOffsetsParam,
                        GENERATE_FLAG_PARSER(PerIndexTextParams, with_offsets));

  parser.AddParamParser(kNoOffsetsParam, GENERATE_NEGATIVE_FLAG_PARSER(
                                             PerIndexTextParams, with_offsets));

  parser.AddParamParser(kNoStemParam,
                        GENERATE_FLAG_PARSER(PerIndexTextParams, no_stem));

  parser.AddParamParser(kNoStopWordsParam, GENERATE_EMPLACE_PARSER(
                                               PerIndexTextParams, stop_words));

  parser.AddParamParser(
      kStopWordsParam, std::make_unique<vmsdk::ParamParser<PerIndexTextParams>>(
                           [](PerIndexTextParams &params,
                              vmsdk::ArgsIterator &itr) -> absl::Status {
                             VMSDK_RETURN_IF_ERROR(ParseStopWords(itr, params));
                             return absl::OkStatus();
                           }));

  parser.AddParamParser(
      kMinStemSizeParam,
      std::make_unique<vmsdk::ParamParser<PerIndexTextParams>>(
          [](PerIndexTextParams &params,
             vmsdk::ArgsIterator &itr) -> absl::Status {
            int min_stem_size;
            VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, min_stem_size));
            if (min_stem_size <= 0) {
              return absl::InvalidArgumentError("MINSTEMSIZE must be positive");
            }
            params.min_stem_size = min_stem_size;
            return absl::OkStatus();
          }));

  return parser;
}

absl::Status ParseText(vmsdk::ArgsIterator &itr, data_model::Index &index_proto,
                       const PerIndexTextParams &schema_text_defaults) {
  // Start with field-specific defaults, then parse field-level parameters
  PerFieldTextParams field_params;
  field_params.with_suffix_trie = false;
  field_params.no_stem = schema_text_defaults.no_stem;  // Can be overridden

  // Parse field-level parameters (WITHSUFFIXTRIE, NOSUFFIXTRIE, NOSTEM, WEIGHT)
  static auto field_parser = CreateTextFieldParser();
  VMSDK_RETURN_IF_ERROR(field_parser.Parse(field_params, itr, false));

  // Create and populate the TextIndex object (field-specific parameters only)
  auto text_index_proto = std::make_unique<data_model::TextIndex>();
  text_index_proto->set_with_suffix_trie(field_params.with_suffix_trie);
  text_index_proto->set_no_stem(field_params.no_stem);
  text_index_proto->set_weight(field_params.weight);

  // Set the text_index in the index_proto
  index_proto.set_allocated_text_index(text_index_proto.release());

  if (field_params.weight != 1.0) {
    return absl::InvalidArgumentError(
        "The `WEIGHT` clause with a value other than `1.0` is not supported.");
  }

  return absl::OkStatus();
}

absl::StatusOr<indexes::IndexerType> ParseIndexerType(
    vmsdk::ArgsIterator &itr) {
  absl::string_view index_type_str;
  VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, index_type_str));
  VMSDK_ASSIGN_OR_RETURN(auto index_type,
                         vmsdk::ToEnum<indexes::IndexerType>(
                             index_type_str, *indexes::kIndexerTypeByStr));
  return index_type;
}

absl::Status ValidateAttributeAlias(absl::string_view alias) {
  for (const char ch : alias) {
    if (indexes::text::kAsciiPunctuation.find(ch) != std::string::npos) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Attribute alias `", alias, "` contains invalid character `",
          std::string(1, ch), "`"));
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<data_model::Attribute *> ParseAttributeArgs(
    vmsdk::ArgsIterator &itr, absl::string_view attribute_identifier,
    data_model::IndexSchema &index_schema_proto,
    const PerIndexTextParams &schema_text_defaults) {
  auto attribute_proto = index_schema_proto.add_attributes();
  attribute_proto->set_identifier(attribute_identifier);
  VMSDK_ASSIGN_OR_RETURN(auto res,
                         vmsdk::ParseParam(kAsParam, false, itr,
                                           *attribute_proto->mutable_alias()));
  if (!res) {
    attribute_proto->set_alias(attribute_proto->identifier());
  }
  VMSDK_RETURN_IF_ERROR(ValidateAttributeAlias(attribute_proto->alias()));
  VMSDK_ASSIGN_OR_RETURN(auto index_type, ParseIndexerType(itr));
  auto index_proto = std::make_unique<data_model::Index>();
  switch (index_type) {
    case indexes::IndexerType::kVector:
      VMSDK_RETURN_IF_ERROR(ParseVector(itr, *index_proto));
      break;
    case indexes::IndexerType::kTag:
      VMSDK_RETURN_IF_ERROR(ParseTag(itr, *index_proto, attribute_identifier));
      break;
    case indexes::IndexerType::kNumeric:
      VMSDK_RETURN_IF_ERROR(
          ParseNumeric(itr, *index_proto, attribute_identifier));
      break;
    case indexes::IndexerType::kText:
      VMSDK_RETURN_IF_ERROR(ParseText(itr, *index_proto, schema_text_defaults));
      break;
    default:
      CHECK(false);
      break;
  }

  // UNF is only recognized directly after SORTABLE, as in Redis
  if (vmsdk::IsParamNext(kSortableParam, itr)) {
    attribute_proto->set_sortable(true);
    if (vmsdk::IsParamNext(kUnfParam, itr)) {
      attribute_proto->set_unf(true);
    }
  }

  attribute_proto->set_allocated_index(index_proto.release());
  return attribute_proto;
}

bool HasVectorIndex(const data_model::IndexSchema &index_schema_proto) {
  for (const auto &attribute : index_schema_proto.attributes()) {
    const auto &index = attribute.index();
    if (index.index_type_case() ==
        data_model::Index::IndexTypeCase::kVectorIndex) {
      return true;
    }
  }
  return false;
}

}  // namespace
absl::StatusOr<data_model::IndexSchema> ParseFTCreateArgs(
    ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
  // Get configuration values
  // The incorrectly named max_vector_attributes is kept for backward
  // compatibility.
  const auto max_attributes_value =
      options::GetMaxVectorAttributes().WasSet()
          ? options::GetMaxVectorAttributes().GetValue()
          : options::GetMaxAttributes().GetValue();

  data_model::IndexSchema index_schema_proto;
  // Set default language
  index_schema_proto.set_language(data_model::LANGUAGE_ENGLISH);

  vmsdk::ArgsIterator itr{argv, argc};
  VMSDK_RETURN_IF_ERROR(
      vmsdk::ParseParamValue(itr, *index_schema_proto.mutable_name()));
  data_model::AttributeDataType on_data_type{
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH};
  VMSDK_ASSIGN_OR_RETURN(auto res, ParseParam(kOnParam, false, itr,
                                              on_data_type, *kOnDataTypeByStr));
  if (on_data_type == data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_JSON &&
      !IsJsonModuleSupported(ctx)) {
    return absl::InvalidArgumentError("JSON module is not loaded.");
  }
  index_schema_proto.set_attribute_data_type(on_data_type);
  const auto index_hash_tag = vmsdk::ParseHashTag(index_schema_proto.name());
  bool prefix_seen = false;

  // Parse schema-level text parameters before SCHEMA
  PerIndexTextParams schema_text_defaults;
  // Initialize with defaults for each parse call
  schema_text_defaults.min_stem_size = kDefaultMinStemSize;
  schema_text_defaults.with_offsets = true;
  schema_text_defaults.no_stem = false;
  schema_text_defaults.language = data_model::LANGUAGE_ENGLISH;

  // Parse pre-SCHEMA parameters in flexible order
  static auto schema_text_parser = CreateSchemaTextParser();

  while (itr.HasNext()) {
    // Peek at the next parameter to see if it's SCHEMA
    VMSDK_ASSIGN_OR_RETURN(auto next_arg, itr.Get());
    absl::string_view next_param = vmsdk::ToStringView(next_arg);

    // If we encounter SCHEMA, break out of the loop
    if (absl::EqualsIgnoreCase(next_param, kSchemaParam)) {
      break;
    }

    // Track current position to detect if no parameter was consumed
    auto initial_distance = itr.DistanceEnd();

    // Try PREFIX parameter
    VMSDK_RETURN_IF_ERROR(
        ParsePrefixes(itr, index_schema_proto, index_hash_tag, prefix_seen));

    // Try SCORE parameter
    VMSDK_RETURN_IF_ERROR(ParseScore(itr, index_schema_proto));

    // Try LANGUAGE parameter
    VMSDK_RETURN_IF_ERROR(ParseLanguage(itr, index_schema_proto));

    // Try FILTER parameter
    VMSDK_RETURN_IF_ERROR(ParseFilter(itr, index_schema_proto));

    VMSDK_ASSIGN_OR_RETURN(
        res, vmsdk::IsParamKeyMatch(kSkipInitialScan, false, itr));
    if (res) {
      index_schema_proto.set_skip_initial_scan(true);
    }

    // Highlighting is not supported, so NOHL is accepted and the match
    // result deliberately discarded
    VMSDK_ASSIGN_OR_RETURN(res, vmsdk::IsParamKeyMatch(kNoHlParam, false, itr));

    // Try unsupported field parameters
    VMSDK_ASSIGN_OR_RETURN(
        res, vmsdk::IsParamKeyMatch(kPayloadFieldParam, false, itr));
    if (res) {
      return absl::InvalidArgumentError(
          NotSupportedParamErrorMsg(kPayloadFieldParam));
    }

    VMSDK_RETURN_IF_ERROR(ParseQueryTimeout(itr, index_schema_proto));

    // Try schema text parameters using the KeyValue parser
    VMSDK_RETURN_IF_ERROR(
        schema_text_parser.Parse(schema_text_defaults, itr, false));

    // If no parameter was recognized and consumed, break to avoid infinite loop
    if (itr.DistanceEnd() == initial_distance) {
      break;
    }
  }

  // A hash-tagged index must restrict itself to keys carrying the same tag,
  // so it requires a PREFIX clause. Checked here rather than in
  // ParsePrefixes() because that now runs once per loop iteration, where an
  // absent PREFIX is normal. Keyed on whether a clause was seen, not on
  // whether any prefix was collected, so `PREFIX 0` keeps behaving as it did.
  if (index_hash_tag.has_value() && !prefix_seen) {
    return absl::InvalidArgumentError(
        "PREFIX parameter is required for hash-tagged indexes");
  }

  // Validate global text parameters
  if (schema_text_defaults.punctuation.has_value() &&
      schema_text_defaults.punctuation->empty()) {
    return absl::InvalidArgumentError("PUNCTUATION string cannot be empty");
  }

  // updating the local schema_text_defaults with language for consistency
  schema_text_defaults.language = index_schema_proto.language();

  // Apply punctuation: use user-provided value or per-language defaults
  if (!schema_text_defaults.punctuation.has_value()) {
    index_schema_proto.set_punctuation(
        indexes::text::LanguageRegistry::Instance()
            .Get(schema_text_defaults.language)
            ->GetDefaultPunctuation());
  } else {
    index_schema_proto.set_punctuation(*schema_text_defaults.punctuation);
  }

  // Apply global text defaults to the schema
  index_schema_proto.set_with_offsets(schema_text_defaults.with_offsets);
  index_schema_proto.set_min_stem_size(schema_text_defaults.min_stem_size);

  // Add stop words to the schema
  if (!schema_text_defaults.stop_words.has_value()) {
    for (const auto &w : indexes::text::LanguageRegistry::Instance()
                             .Get(index_schema_proto.language())
                             ->GetDefaultStopWords()) {
      index_schema_proto.add_stop_words(w);
    }
  } else {
    for (const auto &w : *schema_text_defaults.stop_words) {
      index_schema_proto.add_stop_words(w);
    }
  }

  absl::string_view schema;
  VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, schema));
  if (!absl::EqualsIgnoreCase(schema, kSchemaParam)) {
    return absl::InvalidArgumentError(absl::StrCat(
        "Unexpected parameter `", schema, "`, expecting `", kSchemaParam, "`"));
  }
  if (!itr.HasNext()) {
    return absl::InvalidArgumentError(
        "Index schema must have at least one attribute");
  }
  // Uniqueness is keyed on the attribute alias (the AS name), not the source
  // identifier. This matches RediSearch, which allows the same source field to
  // be indexed multiple times under distinct aliases (e.g. once as TEXT and
  // once as TAG). See issue #1195.
  std::set<absl::string_view> attribute_aliases;
  size_t text_fields_count = 0;
  while (itr.HasNext()) {
    absl::string_view attribute_identifier;
    VMSDK_RETURN_IF_ERROR(vmsdk::ParseParamValue(itr, attribute_identifier));
    VMSDK_ASSIGN_OR_RETURN(
        auto attribute,
        ParseAttributeArgs(itr, attribute_identifier, index_schema_proto,
                           schema_text_defaults),
        _.SetPrepend() << "Invalid field type for field `"
                       << attribute_identifier << "`: ");
    if (attribute_aliases.find(attribute->alias()) != attribute_aliases.end()) {
      return absl::InvalidArgumentError(
          absl::StrCat("Duplicate field in schema - ", attribute->alias()));
    }
    VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(
        attribute_aliases.size() + 1, std::nullopt, max_attributes_value))
        << "The maximum number of attributes cannot exceed "
        << max_attributes_value << ".";
    if (attribute->index().index_type_case() ==
        data_model::Index::IndexTypeCase::kTextIndex) {
      VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(
          text_fields_count + 1, std::nullopt, kMaxTextFieldsCount))
          << "The maximum number of text fields cannot exceed "
          << kMaxTextFieldsCount << ".";
      ++text_fields_count;
    }

    attribute_aliases.insert(attribute->alias());
  }
  return index_schema_proto;
}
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

absl::Status SVSVamanaParameters::Verify() const {
  VMSDK_RETURN_IF_ERROR(FTCreateVectorParameters::Verify());
  if (vector_data_type == data_model::VECTOR_DATA_TYPE_BFLOAT16) {
    return absl::InvalidArgumentError(
        "BFLOAT16 wire format is not supported for SVS_VAMANA; use "
        "ALGORITHM HNSW for BFLOAT16 storage, or COMPRESSION FP16 for "
        "compressed FP16 storage inside SVS.");
  }
  // SQ8 calibrates its quantization range from the vectors it compresses, so
  // the index stays uncompressed until it holds TRAINING_THRESHOLD vectors.
  // The other compressions don't train.
  if (training_threshold.has_value()) {
    if (compression != data_model::SVS_COMPRESSION_SQ8) {
      return absl::InvalidArgumentError(absl::StrCat(
          kTrainingThresholdParam, " only applies to COMPRESSION SQ8."));
    }
    VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(*training_threshold,
                                             kMinSVSTrainingThreshold,
                                             kMaxSVSTrainingThreshold))
        << kTrainingThresholdParam << " must be an integer of at least "
        << kMinSVSTrainingThreshold << " and cannot exceed "
        << kMaxSVSTrainingThreshold << ".";
  }
  // ALPHA sentinel (-1.0) means "use SVS's metric-specific default".
  // Any user-supplied value must be finite and in range for the metric:
  // [1.0, kMaxSVSAlphaL2] for L2, (0, 1.0] for IP and COSINE.
  // Both tests compare bit patterns because -ffast-math folds
  // isnan/isfinite and lets NaN compare equal to the sentinel.
  const auto alpha_bits = std::bit_cast<uint32_t>(alpha);
  if (alpha_bits != std::bit_cast<uint32_t>(kDefaultSVSAlphaSentinel)) {
    const bool is_non_finite = (alpha_bits & 0x7F800000u) == 0x7F800000u;
    if (distance_metric == data_model::DISTANCE_METRIC_L2) {
      if (is_non_finite || alpha < 1.0f || alpha > indexes::kMaxSVSAlphaL2) {
        return absl::InvalidArgumentError(
            absl::StrFormat("%s must be in [1.0, %.1f] for DISTANCE_METRIC L2.",
                            kAlphaParam, indexes::kMaxSVSAlphaL2));
      }
    } else if (is_non_finite || alpha <= 0.0f || alpha > 1.0f) {
      return absl::InvalidArgumentError(absl::StrCat(
          kAlphaParam,
          " must be in (0, 1.0] for DISTANCE_METRIC IP and COSINE."));
    }
  }
  VMSDK_RETURN_IF_ERROR(
      vmsdk::VerifyRange(graph_max_degree, 2, indexes::kMaxSVSGraphMaxDegree))
      << kGraphMaxDegreeParam
      << " must be an integer of at least 2 and cannot exceed "
      << indexes::kMaxSVSGraphMaxDegree << ".";
  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(
      construction_window_size, 1, indexes::kMaxSVSConstructionWindowSize))
      << kConstructionWindowSizeParam
      << " must be a positive integer greater than 0 and cannot exceed "
      << indexes::kMaxSVSConstructionWindowSize << ".";
  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(search_window_size, 1,
                                           indexes::kMaxSVSSearchWindowSize))
      << kSearchWindowSizeParam
      << " must be a positive integer greater than 0 and cannot exceed "
      << indexes::kMaxSVSSearchWindowSize << ".";
  if (construction_window_size < graph_max_degree) {
    return absl::InvalidArgumentError(absl::StrCat(
        kConstructionWindowSizeParam, " (", construction_window_size,
        ") must be >= ", kGraphMaxDegreeParam, " (", graph_max_degree, ")."));
  }
  return absl::OkStatus();
}

std::unique_ptr<data_model::VectorIndex> SVSVamanaParameters::ToProto() const {
  auto vector_index_proto = FTCreateVectorParameters::ToProto();
  auto svs_algorithm_proto = std::make_unique<data_model::SVSVamanaAlgorithm>();
  svs_algorithm_proto->set_graph_max_degree(graph_max_degree);
  svs_algorithm_proto->set_construction_window_size(construction_window_size);
  svs_algorithm_proto->set_search_window_size(search_window_size);
  svs_algorithm_proto->set_alpha(alpha);
  svs_algorithm_proto->set_compression(compression);
  if (compression == data_model::SVS_COMPRESSION_SQ8) {
    svs_algorithm_proto->set_training_threshold(
        training_threshold.value_or(kDefaultSVSTrainingThreshold));
  }
  vector_index_proto->set_allocated_svs_vamana_algorithm(
      svs_algorithm_proto.release());
  return vector_index_proto;
}

namespace options {

vmsdk::config::Number &GetMaxPrefixes() {
  return dynamic_cast<vmsdk::config::Number &>(*max_prefixes);
}

vmsdk::config::Number &GetMaxTagFieldLen() {
  return dynamic_cast<vmsdk::config::Number &>(*max_tag_field_len);
}

vmsdk::config::Number &GetMaxNumericFieldLen() {
  return dynamic_cast<vmsdk::config::Number &>(*max_numeric_field_len);
}

vmsdk::config::Number &GetMaxAttributes() {
  return dynamic_cast<vmsdk::config::Number &>(*max_attributes);
}

vmsdk::config::Number &GetMaxVectorAttributes() {
  return dynamic_cast<vmsdk::config::Number &>(*max_vector_attributes);
}

vmsdk::config::Number &GetMaxDimensions() {
  return dynamic_cast<vmsdk::config::Number &>(*max_dimensions);
}

vmsdk::config::Number &GetMaxM() {
  return dynamic_cast<vmsdk::config::Number &>(*max_m);
}

vmsdk::config::Number &GetMaxEfConstruction() {
  return dynamic_cast<vmsdk::config::Number &>(*max_ef_construction);
}

vmsdk::config::Number &GetMaxEfRuntime() {
  return dynamic_cast<vmsdk::config::Number &>(*max_ef_runtime);
}

vmsdk::config::Number &GetDefaultTimeoutMs() {
  return dynamic_cast<vmsdk::config::Number &>(*default_timeout_ms);
}
}  // namespace options
}  // namespace valkey_search
