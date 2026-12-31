/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/commands/ft_search.h"

#include <strings.h>

#include <algorithm>
#include <cstddef>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/time/clock.h"
#include "src/commands/commands.h"
#include "src/commands/ft_search_parser.h"
#include "src/indexes/index_base.h"
#include "src/indexes/vector_base.h"
#include "src/metrics.h"
#include "src/query/response_generator.h"
#include "src/query/search.h"
#include "src/valkey_search_options.h"
#include "value.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

namespace {
// A standalone/compound VR neighbor carries its distance in Neighbor::distance.
// A non-VR OR-branch match that lies outside the radius carries no VR distance;
// SearchVectorRangeQuery marks it with has_vr_distance=false (the distance
// float then holds a sort-last sentinel). Gate the yielded-distance field,
// sorting, and sort keys on the flag rather than the float, which is unreliable
// under -ffast-math (-ffinite-math-only folds infinity comparisons away).
inline bool HasVrDistance(const indexes::Neighbor &neighbor) {
  return neighbor.has_vr_distance;
}

// FT.SEARCH idx "*=>[KNN 10 @vec $BLOB AS score]" PARAMS 2 BLOB
// "\x12\xa9\xf5\x6c" DIALECT 2

// Replies a bulk string straight from a buffer. ValkeyModule_ReplyWithString
// would need a ValkeyModuleString, allocated and freed per element.
void ReplyWithStringView(ValkeyModuleCtx *ctx, absl::string_view str) {
  ValkeyModule_ReplyWithStringBuffer(ctx, str.data(), str.size());
}

void ReplyAvailNeighbors(ValkeyModuleCtx *ctx,
                         const query::SearchResult &search_result,
                         const query::SearchParameters &parameters) {
  if (parameters.IsNonVectorQuery()) {
    ValkeyModule_ReplyWithLongLong(ctx, search_result.total_count);
  } else {
    ValkeyModule_ReplyWithLongLong(
        ctx,
        std::min(search_result.total_count, static_cast<size_t>(parameters.k)));
  }
}

void ReplyScoreTopLevel(ValkeyModuleCtx *ctx, float score);

void ReplyScore(ValkeyModuleCtx *ctx, ValkeyModuleString &score_as,
                const indexes::Neighbor &neighbor) {
  ValkeyModule_ReplyWithString(ctx, &score_as);
  // The score_as field carries the vector distance (Redis' __<field>_score).
  // For pure vector queries Neighbor.score == distance; for hybrid text=>[KNN]
  // queries Neighbor.score is the text relevance while distance stays here.
  auto score_value = expr::FormatDouble(neighbor.distance);
  ReplyWithStringView(ctx, score_value);
}

// Reply with just the score value as a top-level element (Redis WITHSCORES
// format: score appears between document ID and attributes array).
void ReplyScoreTopLevel(ValkeyModuleCtx *ctx, float score) {
  auto score_value = expr::FormatDouble(score);
  ReplyWithStringView(ctx, score_value);
}

// A node with children is `[line, [children...]]`, a leaf its bare line, every
// line a simple string, as the reference replies.
// A line carries query and document words. A simple string ends at CR or LF
// and is replied as a C string, so those and NUL become spaces.
void ReplyExplanationLine(ValkeyModuleCtx *ctx, std::string line) {
  std::replace_if(
      line.begin(), line.end(),
      [](char c) { return c == '\r' || c == '\n' || c == '\0'; }, ' ');
  ValkeyModule_ReplyWithSimpleString(ctx, line.c_str());
}

void ReplyScoreExplanation(ValkeyModuleCtx *ctx,
                           const indexes::scoring::ScoreExplanation &node) {
  if (node.children.empty()) {
    ReplyExplanationLine(ctx, node.line);
    return;
  }
  ValkeyModule_ReplyWithArray(ctx, 2);
  ReplyExplanationLine(ctx, node.line);
  ValkeyModule_ReplyWithArray(ctx, node.children.size());
  for (const auto &child : node.children) {
    ReplyScoreExplanation(ctx, child);
  }
}

// If the SORTBY field matches the VR distance alias, returns the formatted
// distance for this neighbor (to be emitted with the numeric '#' prefix for
// WITHSORTKEYS). Returns std::nullopt when the SORTBY field is not the VR
// alias or the neighbor has no VR distance (has_vr_distance is false), so
// callers fall back to GetSortKeyValue(). vr_field is the single VR score
// field name (empty when the query has no VR predicate).
std::optional<std::string> GetVrSortKeyValue(const indexes::Neighbor &neighbor,
                                             const SearchCommand &command,
                                             const std::string &vr_field) {
  if (!command.sortby_parameter.has_value()) {
    return std::nullopt;
  }
  if (vr_field.empty() || vr_field != command.sortby_parameter->field) {
    return std::nullopt;
  }
  if (!HasVrDistance(neighbor)) {
    return std::nullopt;
  }
  return expr::FormatDouble(neighbor.distance);
}

// WITHSORTKEYS prefixes each sort key by the SORTBY field's declared type:
// '#' for NUMERIC fields, '$' for everything else (RediSearch-compatible).
bool IsSortByFieldNumeric(const SearchCommand &command,
                          const bool sort_by_vec_score) {
  // sort by vector is considered special numeric but cannot be determined from
  // IndexerType
  if (sort_by_vec_score) {
    return true;
  }
  if (!command.sortby_parameter.has_value()) {
    return false;
  }
  // The VR distance alias (from GetVrScoreFieldName) is a synthesized numeric
  // distance, not a stored attribute, so treat it as numeric for the
  // WITHSORTKEYS type prefix.
  const std::string vr_field = query::GetVrScoreFieldName(command);
  if (!vr_field.empty() && vr_field == command.sortby_parameter->field) {
    return true;
  }
  auto idx = command.index_schema->GetIndex(command.sortby_parameter->field);
  return idx.ok() &&
         idx.value()->GetIndexerType() == indexes::IndexerType::kNumeric;
}

// Returns std::nullopt when the query has no SORTBY or the document lacks the
// sort field.
std::optional<std::string> GetSortKeyValue(const indexes::Neighbor &neighbor,
                                           const query::SortByKey &sortby_key) {
  if (!neighbor.attribute_contents.has_value()) {
    return std::nullopt;
  }

  auto it = sortby_key.Find(*neighbor.attribute_contents);
  if (it == neighbor.attribute_contents->end()) {
    return std::nullopt;
  }

  return std::string(vmsdk::ToStringView(it->second.value.get()));
}

template <typename Comparator>
void PerformSortingOnRelevantPortion(std::vector<indexes::Neighbor> &neighbors,
                                     const SearchCommand &parameters,
                                     Comparator &&comparator) {
  auto amountToKeep = parameters.limit.first_index + parameters.limit.number;
  if (amountToKeep >= neighbors.size()) {
    std::stable_sort(neighbors.begin(), neighbors.end(), comparator);
  } else {
    std::partial_sort(neighbors.begin(), neighbors.begin() + amountToKeep,
                      neighbors.end(), comparator);
  }
}

}  // namespace

// Apply sorting to neighbors based on attribute values in attribute_contents
void ApplySorting(std::vector<indexes::Neighbor> &neighbors,
                  const SearchCommand &parameters,
                  const query::SortByKey &sortby_key) {
  if (!parameters.sortby_parameter.has_value() || neighbors.empty()) {
    return;
  }

  auto sortby = parameters.sortby_parameter.value();

  // If sorting by the vector range distance alias, sort directly by the
  // precomputed Neighbor::distance rather than looking it up in
  // attribute_contents. Single-VR model: at most one VR field per query.
  const std::string vr_field = query::GetVrScoreFieldName(parameters);
  if (!vr_field.empty() && vr_field == sortby.field) {
    auto distance_compare = [&](const indexes::Neighbor &a,
                                const indexes::Neighbor &b) -> bool {
      // A neighbor with no VR distance (a non-VR OR-branch match outside the
      // radius) must sort after all matched neighbors, in both ascending and
      // descending order.
      const bool a_unmatched = !HasVrDistance(a);
      const bool b_unmatched = !HasVrDistance(b);
      if (a_unmatched || b_unmatched) {
        return !a_unmatched && b_unmatched;
      }
      if (a.distance < b.distance) {
        return sortby.order == query::SortOrder::kAscending;
      }
      if (a.distance > b.distance) {
        return sortby.order == query::SortOrder::kDescending;
      }
      // Tie-break on key ascending for a deterministic order.
      return a.external_id->Str() < b.external_id->Str();
    };
    PerformSortingOnRelevantPortion(neighbors, parameters, distance_compare);
    return;
  }
  // A SORTBY on the vector score field (the KNN distance, reported via
  // score_as) orders by Neighbor.distance directly: the distance is a
  // synthesized reply field, not a stored attribute, so it is not present in
  // attribute_contents. Default order is ascending (nearest first).
  const bool is_vector_score =
      parameters.score_as &&
      sortby.field == vmsdk::ToStringView(parameters.score_as.get());

  // Check if field is a declared numeric attribute
  auto index_result = parameters.index_schema->GetIndex(sortby.field);
  bool is_numeric =
      index_result.ok() &&
      index_result.value()->GetIndexerType() == indexes::IndexerType::kNumeric;
  auto compare = [&](const indexes::Neighbor &a,
                     const indexes::Neighbor &b) -> bool {
    if (is_vector_score) {
      if (a.distance != b.distance) {
        return sortby.order == query::SortOrder::kAscending
                   ? a.distance < b.distance
                   : a.distance > b.distance;
      }
      // Tie-break on key ascending for a deterministic order.
      return a.external_id->Str() < b.external_id->Str();
    }
    if (!a.attribute_contents.has_value() ||
        !b.attribute_contents.has_value()) {
      return false;
    }

    auto it_a = sortby_key.Find(*a.attribute_contents);
    auto it_b = sortby_key.Find(*b.attribute_contents);

    if (it_a == a.attribute_contents->end()) {
      return false;
    }
    if (it_b == b.attribute_contents->end()) {
      return true;
    }

    auto str_a = vmsdk::ToStringView(it_a->second.value.get());
    auto str_b = vmsdk::ToStringView(it_b->second.value.get());

    expr::Value val_a, val_b;
    if (is_numeric) {
      // An unparsable value (NaN indexed before 1.3.0) sorts last.
      auto num_a = vmsdk::To<double>(str_a);
      if (!num_a.ok()) {
        return false;
      }
      auto num_b = vmsdk::To<double>(str_b);
      if (!num_b.ok()) {
        return true;
      }
      val_a = expr::Value(*num_a);
      val_b = expr::Value(*num_b);
    } else {
      val_a = expr::Value(str_a);
      val_b = expr::Value(str_b);
    }

    auto cmp = expr::Compare(val_a, val_b);
    if (cmp == expr::Ordering::kLESS) {
      return sortby.order == query::SortOrder::kAscending;
    }
    if (cmp == expr::Ordering::kGREATER) {
      return sortby.order == query::SortOrder::kDescending;
    }
    return false;
  };

  PerformSortingOnRelevantPortion(neighbors, parameters, compare);
}

// Process neighbors for both vector and non-vector queries
absl::Status ProcessNeighborsForQuery(ValkeyModuleCtx *ctx,
                                      query::SearchResult &search_result,
                                      SearchCommand &command) {
  size_t original_size = search_result.neighbors.size();

  std::optional<std::string> vector_identifier = std::nullopt;

  if (command.IsVectorQuery()) {
    VMSDK_ASSIGN_OR_RETURN(
        vector_identifier,
        command.index_schema->GetIdentifier(command.attribute_alias));
  }
  // Handle vector queries

  query::ProcessNeighborsForReply(
      ctx, command.index_schema->GetAttributeDataType(),
      search_result.neighbors, command, vector_identifier);
  // Adjust total count based on neighbors removed during processing
  // due to filtering or missing attributes.
  search_result.total_count -= (original_size - search_result.neighbors.size());

  return absl::OkStatus();
}

namespace {

// The rows of an FT.SEARCH ... WITHCURSOR not yet read by the client.
class CursorSearchResult : public Cursor {
 public:
  CursorSearchResult(std::unique_ptr<SearchCommand> command, size_t next,
                     size_t end)
      : Cursor(command->index_schema_name, command->index_schema,
               *command->cursor_options),
        command_(std::move(command)),
        next_(next),
        end_(end) {
    command_->adopted_by_cursor = true;
    // Don't keep a dropped index alive; READ supplies the live schema.
    command_->index_schema = nullptr;
    // The query itself is over; only its saved output is still held.
    command_->DeclareOperationTerminated();
    // The rows already replied, the ones LIMIT skipped, and anything past the
    // LIMIT window are never read again.
    auto &neighbors = command_->search_result.neighbors;
    ReleaseRows(0, next_);
    ReleaseRows(end_, neighbors.size());
  }
  size_t RemainingRows() const override { return end_ - next_; }
  void ReplyRows(ValkeyModuleCtx *ctx,
                 const std::shared_ptr<IndexSchema> &index_schema,
                 size_t count) override {
    size_t n = std::min(count, RemainingRows());
    ValkeyModule_ReplyWithArray(ctx, n + 1);
    ValkeyModule_ReplyWithLongLong(ctx, static_cast<long long>(n));
    command_->index_schema = index_schema;
    command_->ReplyRows(ctx, command_->search_result, next_, next_ + n);
    command_->index_schema = nullptr;
    // Hand back what the rows just replied were holding, rather than keeping
    // it until the whole cursor is destroyed.
    ReleaseRows(next_, next_ + n);
    next_ += n;
  }
  void ReleaseMainThreadState() override { command_->ReleaseMainThreadState(); }

 private:
  // Frees the key and the fetched content of the neighbors in [begin, end).
  void ReleaseRows(size_t begin, size_t end) {
    auto &neighbors = command_->search_result.neighbors;
    for (size_t i = begin; i < end; ++i) {
      neighbors[i] = indexes::Neighbor();
    }
  }

  std::unique_ptr<SearchCommand> command_;
  size_t next_;
  size_t end_;
};

}  // namespace

SearchCommand::RowFormat SearchCommand::GetRowFormat() const {
  RowFormat format;
  format.has_relevance = ScoreIsRelevance();
  // The vector-distance sort key is numeric ('#').
  format.sort_by_vec_score =
      !IsNonVectorQuery() && sortby_parameter.has_value() && score_as &&
      sortby_parameter->field == vmsdk::ToStringView(score_as.get());
  if (with_sort_keys && !no_content) {
    format.sort_key_prefix = VALKEY_SEARCH_COMPATIBILITY_FIX(
        1, 3, 0, "ft_search_sortkey_type_prefix",
        [&]() -> std::string {
          return IsSortByFieldNumeric(*this, format.sort_by_vec_score) ? "#"
                                                                       : "$";
        },
        [&]() -> std::string { return "#"; });
    // Issue #1353 item 5.
    format.nil_absent_sort_key = VALKEY_SEARCH_COMPATIBILITY_FIX(
        1, 3, 0, "ft_search_sortkey_nil", [&]() { return true; },
        [&]() { return false; });
  }
  if (sortby_parameter.has_value()) {
    format.sortby_key.emplace(*index_schema, sortby_parameter->field);
  }
  if (IsVectorRangeQuery()) {
    format.vr_field = query::GetVrScoreFieldName(*this);
  }
  return format;
}

size_t SearchCommand::RowElementCount() const {
  size_t count = 1;  // Document ID
  if (with_scores) {
    ++count;
  }
  if (!no_content) {
    if (with_sort_keys) {
      ++count;
    }
    ++count;  // Fields array
  }
  return count;
}

SearchCommand::ReturnFields SearchCommand::CollectReturnFields(
    const indexes::Neighbor &neighbor, const RowFormat &format) const {
  const bool is_vector = !IsNonVectorQuery();
  const auto &contents = neighbor.attribute_contents.value();
  ReturnFields fields;
  for (const auto &return_attribute : return_attributes) {
    absl::string_view ret_id =
        vmsdk::ToStringView(return_attribute.identifier.get());
    if (is_vector && vmsdk::ToStringView(score_as.get()) == ret_id) {
      fields.push_back(
          {.name = vmsdk::ToStringView(return_attribute.alias.get()),
           .is_distance = true});
      continue;
    }
    if (!format.vr_field.empty() && ret_id == format.vr_field) {
      if (HasVrDistance(neighbor)) {
        fields.push_back(
            {.name = vmsdk::ToStringView(return_attribute.alias.get()),
             .is_distance = true});
      }
      continue;
    }
    auto it = contents.find(ret_id);
    if (it != contents.end()) {
      fields.push_back(
          {.name = vmsdk::ToStringView(return_attribute.alias.get()),
           .value = vmsdk::ToStringView(it->second.value.get())});
    }
  }
  return fields;
}

size_t SearchCommand::ReplyRowElements(ValkeyModuleCtx *ctx,
                                       const indexes::Neighbor &neighbor,
                                       const RowFormat &format) const {
  // Document ID
  ReplyWithStringView(ctx, *neighbor.external_id);
  size_t elements = 1;

  // Score as top-level element when WITHSCORES is specified
  if (with_scores) {
    // EXPLAINSCORE pairs the score with its explanation. An explanation is
    // absent when scoring is off, or from a shard that predates the option.
    if (explain_score) {
      ValkeyModule_ReplyWithArray(ctx, 2);
    }
    ReplyScoreTopLevel(ctx, format.has_relevance ? neighbor.score : 0.0f);
    if (explain_score) {
      if (neighbor.score_explanation) {
        ReplyScoreExplanation(ctx, *neighbor.score_explanation);
      } else {
        ValkeyModule_ReplyWithEmptyArray(ctx);
      }
    }
    ++elements;
  }
  if (no_content) {
    return elements;
  }

  // Prefix the sort key: '#' for NUMERIC fields, '$' for string fields
  // (RediSearch-compatible). A SORTBY on the VR distance alias must emit the
  // formatted distance (Neighbor::distance) with the numeric '#' prefix; it
  // is not in attribute_contents, so GetSortKeyValue() would return "".
  if (with_sort_keys) {
    std::optional<std::string> vr_value =
        GetVrSortKeyValue(neighbor, *this, format.vr_field);
    std::optional<std::string> value;
    std::string prefix = format.sort_key_prefix;
    if (vr_value.has_value()) {
      value = std::move(vr_value);
      prefix = "#";
    } else if (format.sort_by_vec_score) {
      value = expr::FormatDouble(neighbor.distance);
    } else if (format.sortby_key.has_value()) {
      value = GetSortKeyValue(neighbor, *format.sortby_key);
    }
    if (!value.has_value() && format.nil_absent_sort_key) {
      ValkeyModule_ReplyWithNull(ctx);
    } else {
      ReplyWithStringView(ctx, prefix + value.value_or(""));
    }
    ++elements;
  }

  // Vector queries also reply the distance, as the score_as field. A
  // standalone/compound VR query (no KNN) instead reports its distance under
  // the $yield_distance_as (or AS) name (format.vr_field), and only for a
  // neighbor that carries a VR distance (not a non-VR OR-branch match outside
  // the radius).
  const bool is_vector = !IsNonVectorQuery();
  const bool emit_vr_field =
      !format.vr_field.empty() && HasVrDistance(neighbor);
  const auto &contents = neighbor.attribute_contents.value();
  if (return_attributes.empty()) {
    ValkeyModule_ReplyWithArray(ctx, 2 * contents.size() + (is_vector ? 2 : 0) +
                                         (emit_vr_field ? 2 : 0));
    if (is_vector) {
      ReplyScore(ctx, *score_as, neighbor);
    }
    if (emit_vr_field) {
      ReplyWithStringView(ctx, format.vr_field);
      auto score_value = expr::FormatDouble(neighbor.distance);
      ReplyWithStringView(ctx, score_value);
    }
    for (const auto &attribute_content : contents) {
      ValkeyModule_ReplyWithString(ctx,
                                   attribute_content.second.GetIdentifier());
      ValkeyModule_ReplyWithString(ctx, attribute_content.second.value.get());
    }
  } else {
    const ReturnFields fields = CollectReturnFields(neighbor, format);
    ValkeyModule_ReplyWithArray(ctx, 2 * fields.size());
    for (const auto &field : fields) {
      ReplyWithStringView(ctx, field.name);
      if (field.is_distance) {
        auto score_value = expr::FormatDouble(neighbor.distance);
        ReplyWithStringView(ctx, score_value);
      } else {
        ReplyWithStringView(ctx, field.value);
      }
    }
  }
  return elements + 1;
}

void SearchCommand::ReplyRows(ValkeyModuleCtx *ctx,
                              const query::SearchResult &search_result,
                              size_t start, size_t end) const {
  ReplyRows(ctx, search_result, start, end, GetRowFormat());
}

void SearchCommand::ReplyRows(ValkeyModuleCtx *ctx,
                              const query::SearchResult &search_result,
                              size_t start, size_t end,
                              const RowFormat &format) const {
  for (auto i = start; i < end; ++i) {
    ValkeyModule_ReplyWithArray(ctx, RowElementCount());
    [[maybe_unused]] size_t replied =
        ReplyRowElements(ctx, search_result.neighbors[i], format);
    DCHECK_EQ(replied, RowElementCount());
  }
}

// Without a cursor the reply is [total, row elements...], with each row's
// elements inline. With WITHCURSOR it is [total, [row...], cursor_id].
// SendReply respects the Limit, see https://valkey.io/commands/ft.search/
void SearchCommand::SendReply(ValkeyModuleCtx *ctx,
                              query::SearchResult &search_result) {
  // Increment success counter.
  ++Metrics::GetStats().query_successful_requests_cnt;

  if (query::ShouldReturnNoResults(*this)) {
    ValkeyModule_ReplyWithArray(ctx, cursor_options ? 3 : 1);
    ValkeyModule_ReplyWithLongLong(ctx, search_result.total_count);
    if (cursor_options) {
      ValkeyModule_ReplyWithArray(ctx, 0);
      ValkeyModule_ReplyWithLongLong(ctx, 0);
    }
    return;
  }

  // NOCONTENT without SORTBY: skip content resolution entirely. A SORTBY
  // still needs the sort field resolved to order the reply (regression #1215),
  // so fall through to content resolution when sortby is present.
  const bool skip_content = no_content && !sortby_parameter.has_value();
  if (!skip_content) {
    auto status = ProcessNeighborsForQuery(ctx, search_result, *this);
    if (!status.ok()) {
      ++Metrics::GetStats().query_failed_requests_cnt;
      ValkeyModule_ReplyWithError(ctx, status.message().data());
      return;
    }
  }

  // INKEYS post-filter + sort
  if (inkeys.has_value()) {
    ApplyInkeysFilter(search_result, *inkeys);
  }
  const auto format = GetRowFormat();
  if (!skip_content && format.sortby_key.has_value()) {
    ApplySorting(search_result.neighbors, *this, *format.sortby_key);
  }

  auto range = search_result.GetSerializationRange(*this);
  if (!cursor_options) {
    const size_t expected = 1 + range.count() * RowElementCount();
    ValkeyModule_ReplyWithArray(ctx, expected);
    ReplyAvailNeighbors(ctx, search_result, *this);
    size_t elements = 1;
    for (auto i = range.start_index; i < range.end_index; ++i) {
      elements += ReplyRowElements(ctx, search_result.neighbors[i], format);
    }
    DCHECK_EQ(elements, expected);
    return;
  }

  const size_t count =
      std::min(static_cast<size_t>(cursor_options->count), range.count());
  ValkeyModule_ReplyWithArray(ctx, 3);
  ReplyAvailNeighbors(ctx, search_result, *this);
  ValkeyModule_ReplyWithArray(ctx, count);
  ReplyRows(ctx, search_result, range.start_index, range.start_index + count,
            format);
  if (count == range.count()) {
    ValkeyModule_ReplyWithLongLong(ctx, 0);
    return;
  }
  // The cursor keeps this command, including its search_result.
  CHECK(&search_result == &this->search_result);
  auto cursor = std::make_unique<CursorSearchResult>(
      std::unique_ptr<SearchCommand>(this), range.start_index + count,
      range.end_index);
  auto id =
      CursorTable::Instance().Insert(std::move(cursor), db_num, absl::Now());
  ValkeyModule_ReplyWithLongLong(ctx, static_cast<long long>(id));
}

absl::Status FTSearchCmd(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                         int argc) {
  return QueryCommand::Execute(ctx, argv, argc,
                               std::unique_ptr<QueryCommand>(new SearchCommand(
                                   ValkeyModule_GetSelectedDb(ctx))));
}

}  // namespace valkey_search
