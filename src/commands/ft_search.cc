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
#include "results_reply.h"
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

// A fanout sums shard counts, so a vector query's total is capped at k.
size_t TotalResults(const query::SearchResult &search_result,
                    const query::SearchParameters &parameters) {
  if (parameters.IsNonVectorQuery()) {
    return search_result.total_count;
  }
  return std::min(search_result.total_count, static_cast<size_t>(parameters.k));
}

void ReplyScore(ValkeyModuleCtx *ctx, ValkeyModuleString &score_as,
                const indexes::Neighbor &neighbor) {
  ValkeyModule_ReplyWithString(ctx, &score_as);
  // The score_as field carries the vector distance (Redis' __<field>_score).
  // For pure vector queries Neighbor.score == distance; for hybrid text=>[KNN]
  // queries Neighbor.score is the text relevance while distance stays here.
  auto score_value = expr::FormatDouble(neighbor.distance);
  ReplyWithStringView(ctx, score_value);
}

// Whether the sort key is the neighbor's VR distance (SORTBY on the VR alias).
bool IsVrSortKey(const indexes::Neighbor &neighbor,
                 const SearchCommand &command, const std::string &vr_field) {
  return command.sortby_parameter.has_value() && !vr_field.empty() &&
         vr_field == command.sortby_parameter->field && HasVrDistance(neighbor);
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
std::optional<absl::string_view> GetSortKeyValue(
    const indexes::Neighbor &neighbor, const query::SortByKey &sortby_key) {
  if (!neighbor.attribute_contents.has_value()) {
    return std::nullopt;
  }

  auto it = sortby_key.Find(*neighbor.attribute_contents);
  if (it == neighbor.attribute_contents->end()) {
    return std::nullopt;
  }

  return vmsdk::ToStringView(it->second.value.get());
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
    // RESP3 reports total_results 0, like Redis Search.
    auto reply = ResultsReply::Create(ctx, ResultsReply::Layout::kRows,
                                      command_->ReplyColumns());
    reply->Begin(0, n);
    command_->index_schema = index_schema;
    command_->ReplyRows(ctx, *reply, command_->search_result, next_, next_ + n);
    command_->index_schema = nullptr;
    reply->End();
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

SearchCommand::RowFormat SearchCommand::GetRowFormat(int resp_version) const {
  const bool resp3 = resp_version == ResultsReply::kResp3;
  RowFormat format;
  format.has_relevance = ScoreIsRelevance();
  // The vector-distance sort key is numeric ('#').
  format.sort_by_vec_score =
      !IsNonVectorQuery() && sortby_parameter.has_value() && score_as &&
      sortby_parameter->field == vmsdk::ToStringView(score_as.get());
  // RESP2 omits the sort key under NOCONTENT; skipping keeps compat counters.
  if (with_sort_keys && (resp3 || !no_content)) {
    auto type_prefix = [&]() {
      return IsSortByFieldNumeric(*this, format.sort_by_vec_score) ? '#' : '$';
    };
    // RESP3 has no legacy clients, so it always follows Redis Search.
    format.sort_key_prefix = resp3
                                 ? type_prefix()
                                 : VALKEY_SEARCH_COMPATIBILITY_FIX(
                                       1, 3, 0, "ft_search_sortkey_type_prefix",
                                       type_prefix, [&]() { return '#'; });
    // Issue #1353 item 5.
    format.nil_absent_sort_key =
        resp3 || VALKEY_SEARCH_COMPATIBILITY_FIX(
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

bool SearchCommand::SortKey(const indexes::Neighbor &neighbor,
                            const RowFormat &format, std::string &buffer,
                            char &prefix, absl::string_view &value) const {
  prefix = format.sort_key_prefix;
  if (format.sort_by_vec_score ||
      IsVrSortKey(neighbor, *this, format.vr_field)) {
    buffer = expr::FormatDouble(neighbor.distance);
    value = buffer;
    return true;
  }
  std::optional<absl::string_view> field_value;
  if (format.sortby_key.has_value()) {
    field_value = GetSortKeyValue(neighbor, *format.sortby_key);
  }
  value = field_value.value_or("");
  return field_value.has_value() || !format.nil_absent_sort_key;
}

SearchCommand::ReturnFields SearchCommand::CollectReturnFields(
    const indexes::Neighbor &neighbor, const RowFormat &format,
    bool unique_names) const {
  const bool is_vector = !IsNonVectorQuery();
  const auto &contents = neighbor.attribute_contents.value();
  ReturnFields fields;
  for (auto itr = return_attributes.begin(); itr != return_attributes.end();
       ++itr) {
    const auto &return_attribute = *itr;
    absl::string_view ret_id =
        vmsdk::ToStringView(return_attribute.identifier.get());
    absl::string_view name = vmsdk::ToStringView(return_attribute.alias.get());
    if (unique_names &&
        std::any_of(return_attributes.begin(), itr, [&](const auto &earlier) {
          return vmsdk::ToStringView(earlier.alias.get()) == name;
        })) {
      continue;
    }
    if (is_vector && vmsdk::ToStringView(score_as.get()) == ret_id) {
      fields.push_back({.name = name, .is_distance = true});
      continue;
    }
    if (!format.vr_field.empty() && ret_id == format.vr_field) {
      if (HasVrDistance(neighbor)) {
        fields.push_back({.name = name, .is_distance = true});
      }
      continue;
    }
    auto it = contents.find(ret_id);
    if (it != contents.end()) {
      fields.push_back(
          {.name = name, .value = vmsdk::ToStringView(it->second.value.get())});
    }
  }
  return fields;
}

void SearchCommand::ReplyAttributes(ValkeyModuleCtx *ctx,
                                    const indexes::Neighbor &neighbor,
                                    const RowFormat &format,
                                    bool as_map) const {
  auto reply_header = [&](size_t pairs) {
    if (as_map) {
      ValkeyModule_ReplyWithMap(ctx, pairs);
    } else {
      ValkeyModule_ReplyWithArray(ctx, 2 * pairs);
    }
  };
  if (!return_attributes.empty()) {
    const ReturnFields fields = CollectReturnFields(neighbor, format, as_map);
    reply_header(fields.size());
    for (const auto &field : fields) {
      ReplyWithStringView(ctx, field.name);
      if (field.is_distance) {
        auto score_value = expr::FormatDouble(neighbor.distance);
        ReplyWithStringView(ctx, score_value);
      } else {
        ReplyWithStringView(ctx, field.value);
      }
    }
    return;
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
  // A map can't repeat the distance's name; Redis Search drops the field.
  auto skipped = [&](absl::string_view name) {
    return as_map &&
           ((is_vector && name == vmsdk::ToStringView(score_as.get())) ||
            (emit_vr_field && name == format.vr_field));
  };
  size_t pairs = contents.size() + is_vector + emit_vr_field;
  if (as_map) {
    for (const auto &attribute_content : contents) {
      pairs -= skipped(attribute_content.first);
    }
  }
  reply_header(pairs);
  if (is_vector) {
    ReplyScore(ctx, *score_as, neighbor);
  }
  if (emit_vr_field) {
    ReplyWithStringView(ctx, format.vr_field);
    auto score_value = expr::FormatDouble(neighbor.distance);
    ReplyWithStringView(ctx, score_value);
  }
  for (const auto &attribute_content : contents) {
    if (skipped(attribute_content.first)) {
      continue;
    }
    ValkeyModule_ReplyWithString(ctx, attribute_content.second.GetIdentifier());
    ValkeyModule_ReplyWithString(ctx, attribute_content.second.value.get());
  }
}

class SearchCommand::RowFields : public ResultsReply::Fields {
 public:
  RowFields(const SearchCommand &command, const indexes::Neighbor &neighbor,
            const RowFormat &format)
      : command_(command), neighbor_(neighbor), format_(format) {}
  void Reply(ValkeyModuleCtx *ctx, bool as_map) const override {
    command_.ReplyAttributes(ctx, neighbor_, format_, as_map);
  }

 private:
  const SearchCommand &command_;
  const indexes::Neighbor &neighbor_;
  const RowFormat &format_;
};

ResultsReply::Columns SearchCommand::ReplyColumns() const {
  return {.id = true,
          .score = with_scores,
          .sort_key = with_sort_keys,
          .fields = !no_content};
}

void SearchCommand::ReplyRows(ValkeyModuleCtx *ctx, ResultsReply &reply,
                              const query::SearchResult &search_result,
                              size_t start, size_t end) const {
  ReplyRows(ctx, reply, search_result, start, end,
            GetRowFormat(reply.RespVersion()));
}

void SearchCommand::ReplyRows(ValkeyModuleCtx *ctx, ResultsReply &reply,
                              const query::SearchResult &search_result,
                              size_t start, size_t end,
                              const RowFormat &format) const {
  std::string sort_key_buffer;
  for (auto i = start; i < end; ++i) {
    const auto &neighbor = search_result.neighbors[i];
    RowFields fields(*this, neighbor, format);
    ResultsReply::Row row;
    row.id = neighbor.external_id->Str();
    row.score = format.has_relevance ? neighbor.score : 0.0;
    if (with_sort_keys) {
      row.sort_key_nil = !SortKey(neighbor, format, sort_key_buffer,
                                  row.sort_key_prefix, row.sort_key);
    }
    row.fields = &fields;
    reply.AddRow(row);
  }
}

// SendReply respects the Limit, see https://valkey.io/commands/ft.search/
void SearchCommand::SendReply(ValkeyModuleCtx *ctx,
                              query::SearchResult &search_result) {
  // Increment success counter.
  ++Metrics::GetStats().query_successful_requests_cnt;

  auto reply =
      ResultsReply::Create(ctx,
                           cursor_options ? ResultsReply::Layout::kSearchCursor
                                          : ResultsReply::Layout::kSearch,
                           ReplyColumns());
  if (query::ShouldReturnNoResults(*this)) {
    reply->Begin(TotalResults(search_result, *this), 0);
    reply->End();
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
  const auto format = GetRowFormat(reply->RespVersion());
  if (!skip_content && format.sortby_key.has_value()) {
    ApplySorting(search_result.neighbors, *this, *format.sortby_key);
  }

  auto range = search_result.GetSerializationRange(*this);
  // WITHCURSOR replies at most COUNT rows now and keeps the rest in a cursor.
  const size_t count =
      cursor_options
          ? std::min(static_cast<size_t>(cursor_options->count), range.count())
          : range.count();
  reply->Begin(TotalResults(search_result, *this), count);
  ReplyRows(ctx, *reply, search_result, range.start_index,
            range.start_index + count, format);
  if (count == range.count()) {
    reply->End();
    return;
  }
  // The cursor keeps this command, including its search_result.
  CHECK(&search_result == &this->search_result);
  auto cursor = std::make_unique<CursorSearchResult>(
      std::unique_ptr<SearchCommand>(this), range.start_index + count,
      range.end_index);
  auto id =
      CursorTable::Instance().Insert(std::move(cursor), db_num, absl::Now());
  reply->End(id);
}

absl::Status FTSearchCmd(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                         int argc) {
  return QueryCommand::Execute(ctx, argv, argc,
                               std::unique_ptr<QueryCommand>(new SearchCommand(
                                   ValkeyModule_GetSelectedDb(ctx))));
}

}  // namespace valkey_search
