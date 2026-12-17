/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_COMMANDS_FT_CREATE_PARSER_H_
#define VALKEYSEARCH_SRC_COMMANDS_FT_CREATE_PARSER_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_algorithm.h"
#include "src/indexes/vector_flat_algorithm.h"
#include "src/indexes/vector_hnsw_algorithm.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

static constexpr uint32_t kDefaultMinStemSize = 4;

struct FTCreateTagParameters {
  absl::string_view separator{","};
  bool explicit_separator{false};
  bool case_sensitive{false};
};

// Vector parameters are defined with their algorithms
// (src/indexes/vector_*_algorithm.h) and re-exported for existing callers.
using indexes::FlatParameters;
using indexes::FTCreateVectorParameters;
using indexes::HNSWParameters;
using indexes::kDefaultBlockSize;
using indexes::kDefaultEFConstruction;
using indexes::kDefaultEFRuntime;
using indexes::kDefaultInitialCap;
using indexes::kDefaultM;

// Global text parameters (per-index) - populated in IndexSchema
struct PerIndexTextParams {
  // nullopt indicates apply language defaults after parsing
  // a value (including empty string) indicates user set this explicitly
  std::optional<std::string> punctuation;
  bool with_offsets{true};
  bool no_stem{false};
  // nullopt means "apply language defaults after parsing"; a value means "user
  // set this explicitly" (including an empty vector for NOSTOPWORDS).
  std::optional<std::vector<std::string>> stop_words;
  data_model::Language language{data_model::LANGUAGE_ENGLISH};
  int min_stem_size{4};
};

// Field-specific text parameters (per text field) - populated in TextIndex
struct PerFieldTextParams {
  bool with_suffix_trie{false};
  bool no_stem{false};  // Can be overridden per field
  double weight{1.0};   // Default weight for the field
};

namespace options {

/// Return the maximum number of prefixes allowed per index.
vmsdk::config::Number& GetMaxPrefixes();

/// Return the maximum length of a tag field.
vmsdk::config::Number& GetMaxTagFieldLen();

/// Return the maximum length of a numeric field.
vmsdk::config::Number& GetMaxNumericFieldLen();

/// Return the maximum number of attributes allowed per index.
vmsdk::config::Number& GetMaxAttributes();
vmsdk::config::Number& GetMaxVectorAttributes();

/// Return the current default timeout in milliseconds for FT.CREATE
vmsdk::config::Number& GetDefaultTimeoutMs();

}  // namespace options

absl::StatusOr<data_model::IndexSchema> ParseFTCreateArgs(
    ValkeyModuleCtx* ctx, ValkeyModuleString** argv, int argc);
}  // namespace valkey_search
#endif  // VALKEYSEARCH_SRC_COMMANDS_FT_CREATE_PARSER_H_
