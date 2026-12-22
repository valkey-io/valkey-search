/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_COMMANDS_FT_SEARCH_PARSER_H_
#define VALKEYSEARCH_SRC_COMMANDS_FT_SEARCH_PARSER_H_

#include <optional>
#include <string>

#include "absl/container/inlined_vector.h"
#include "absl/strings/string_view.h"
#include "results_reply.h"
#include "src/commands/commands.h"
#include "src/query/search.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {
namespace options {
vmsdk::config::Number &GetMaxKnn();
vmsdk::config::Number &GetMaxTimeoutMs();
}  // namespace options

absl::Status VerifyQueryString(query::SearchParameters &parameters);

//
// Data Unique to the FT.SEARCH command
//
struct SearchCommand : public QueryCommand {
  SearchCommand(int db_num) : QueryCommand(db_num) {}
  absl::Status ParseCommand(vmsdk::ArgsIterator &itr) override;
  void SendReply(ValkeyModuleCtx *ctx,
                 query::SearchResult &search_result) override;
  absl::Status PostParseQueryString() override;
  // By default, FT.SEARCH does not require complete results and can be
  // optimized with LIMIT based trimming. Implement the correct logic here to
  // return true when those clauses are present.
  bool RequiresCompleteResults() const override {
    return sortby_parameter.has_value() || inkeys.has_value();
  }

  // The FT.SEARCH reply is the merged top results' content and nothing else,
  // so its fan-out may bound per-shard content.
  const query::BoundedContentCapable *bounded_content() const override {
    return this;
  }

  query::SerializationRange GetSerializationRange() const;

  ResultsReply::Columns ReplyColumns() const;

  void ReplyRows(ValkeyModuleCtx *ctx, ResultsReply &reply,
                 const query::SearchResult &search_result, size_t start,
                 size_t end) const;

  bool with_sort_keys{false};
  bool with_scores{false};

  // True when the last RETURN clause was `RETURN 0`; folded into no_content
  // after parsing (ParseCommand).
  // This is separate from SearchParameters.no_content during parsing
  // as there can be many or none return clause, and only the last RETURN is
  // effective
  bool return_no_fields{false};

  // Returns true if this is a standalone vector range query (no KNN).
  bool IsVectorRangeQuery() const {
    return IsNonVectorQuery() && has_vector_range;
  }

 private:
  // Settings shared by every row of a reply.
  struct RowFormat {
    bool has_relevance{false};
    bool sort_by_vec_score{false};
    bool nil_absent_sort_key{false};
    char sort_key_prefix{0};
    std::optional<query::SortByKey> sortby_key;
    // The single VR distance field name (query::GetVrScoreFieldName).
    // Empty unless the query named the distance ($yield_distance_as or AS).
    std::string vr_field;
  };
  // RESP3 sort keys always follow Redis Search.
  RowFormat GetRowFormat(int resp_version) const;
  // Returns false for a nil sort key. A distance is formatted into buffer.
  bool SortKey(const indexes::Neighbor &neighbor, const RowFormat &format,
               std::string &buffer, char &prefix,
               absl::string_view &value) const;
  // One RETURN field of a document, as replied: the name, then the value.
  struct ReturnField {
    absl::string_view name;
    absl::string_view value;
    // The value is the neighbor's distance, formatted when replied.
    bool is_distance{false};
  };
  using ReturnFields = absl::InlinedVector<ReturnField, 8>;
  // The RETURN fields this document has, in RETURN order. With unique_names,
  // a name belongs to its first RETURN field even if the document lacks it,
  // like Redis Search. Views into the command and the neighbor, valid while
  // both are.
  ReturnFields CollectReturnFields(const indexes::Neighbor &neighbor,
                                   const RowFormat &format,
                                   bool unique_names) const;
  class RowFields;
  // Replies the name/value pairs, see ResultsReply::Fields. A map skips a field
  // named like the distance.
  void ReplyAttributes(ValkeyModuleCtx *ctx, const indexes::Neighbor &neighbor,
                       const RowFormat &format, bool as_map) const;
  // Same as the public ReplyRows, with the row format computed once by the
  // caller: GetRowFormat() counts compatibility uses.
  void ReplyRows(ValkeyModuleCtx *ctx, ResultsReply &reply,
                 const query::SearchResult &search_result, size_t start,
                 size_t end, const RowFormat &format) const;
};

}  // namespace valkey_search
#endif  // VALKEYSEARCH_SRC_COMMANDS_FT_SEARCH_PARSER_H_
