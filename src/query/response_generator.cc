/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/response_generator.h"

#include <algorithm>
#include <optional>
#include <string>
#include <utility>

#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "src/attribute_data_type.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/tag.h"
#include "src/indexes/text/text_index.h"
#include "src/indexes/vector_base.h"
#include "src/metrics.h"
#include "src/query/predicate.h"
#include "src/query/query_context.h"
#include "src/query/search.h"
#include "src/valkey_search.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::options {

constexpr absl::string_view kMaxSearchResultRecordSizeConfig{
    "max-search-result-record-size"};
constexpr int kMaxSearchResultRecordSize{10 * 1024 * 1024};  // 10MB
constexpr int kMinSearchResultRecordSize{100};
constexpr absl::string_view kMaxSearchResultFieldsCountConfig{
    "max-search-result-fields-count"};
constexpr int kMaxSearchResultFieldsCount{1000};

/// Register the "--max-search-result-record-size" flag. Controls the max
/// content size for a record in the search response
static auto max_search_result_record_size =
    vmsdk::config::NumberBuilder(
        kMaxSearchResultRecordSizeConfig,  // name
        kMaxSearchResultRecordSize / 2,    // default size
        kMinSearchResultRecordSize,        // min size
        kMaxSearchResultRecordSize)        // max size
        .WithValidationCallback(CHECK_RANGE(kMinSearchResultRecordSize,
                                            kMaxSearchResultRecordSize,
                                            kMaxSearchResultRecordSizeConfig))
        .Build();

/// Register the "--max-search-result-fields-count" flag. Controls the max
/// number of fields in the content of the search response
static auto max_search_result_fields_count =
    vmsdk::config::NumberBuilder(
        kMaxSearchResultFieldsCountConfig,  // name
        kMaxSearchResultFieldsCount / 2,    // default size
        1,                                  // min size
        kMaxSearchResultFieldsCount)        // max size
        .WithValidationCallback(CHECK_RANGE(1, kMaxSearchResultFieldsCount,
                                            kMaxSearchResultFieldsCountConfig))
        .Build();

vmsdk::config::Number &GetMaxSearchResultRecordSize() {
  return dynamic_cast<vmsdk::config::Number &>(*max_search_result_record_size);
}
vmsdk::config::Number &GetMaxSearchResultFieldsCount() {
  return dynamic_cast<vmsdk::config::Number &>(*max_search_result_fields_count);
}

}  // namespace valkey_search::options

namespace valkey_search::query {

// Revalidates a mutated document against the fetched record (tags, numerics,
// vector range) and the text index (text). Runs on the main thread, so text
// goes through a main-thread QueryContext and never the time-sliced mutex.
class PredicateEvaluator : public query::Evaluator {
 public:
  PredicateEvaluator(const RecordsMap &records, InternedStringPtr target_key,
                     QueryContext &query_ctx, QueryOperations query_operations,
                     const IndexSchema &index_schema)
      : Evaluator(query_operations),
        records_(records),
        target_key_(std::move(target_key)),
        query_ctx_(query_ctx),
        index_schema_(index_schema) {}

  const InternedStringPtr &GetTargetKey() const override { return target_key_; }

  EvaluationResult EvaluateTags(const query::TagPredicate &predicate) override {
    auto tags = ReadRecordTags(records_, predicate);
    return predicate.Evaluate(tags ? &*tags : nullptr,
                              predicate.GetIndex()->IsCaseSensitive());
  }

  EvaluationResult EvaluateNumeric(
      const query::NumericPredicate &predicate) override {
    auto identifier = predicate.GetRetainedIdentifier();
    auto it = records_.find(vmsdk::ToStringView(identifier.get()));
    if (it == records_.end()) {
      return EvaluationResult(false);
    }
    auto out_numeric =
        vmsdk::To<double>(vmsdk::ToStringView(it->second.value.get()));
    if (!out_numeric.ok()) {
      return EvaluationResult(false);
    }
    return predicate.Evaluate(&out_numeric.value());
  }

  EvaluationResult EvaluateText(const query::TextPredicate &predicate,
                                bool require_positions) override {
    return query::EvaluateTextLeaf(
        query_ctx_, predicate, target_key_, require_positions,
        [this] { return query_ctx_.PerKeyTextIndex(target_key_); });
  }

  EvaluationResult EvaluateVectorRange(
      const query::VectorRangePredicate &predicate) override {
    auto query_vector = predicate.GetQueryVector();
    if (query_vector.empty()) {
      return EvaluationResult(false);
    }
    auto index = index_schema_.GetIndex(predicate.GetAlias());
    if (!index.ok()) {
      return EvaluationResult(false);
    }
    auto *vector_index = dynamic_cast<indexes::VectorBase *>(index->get());
    if (!vector_index) {
      return EvaluationResult(false);
    }
    // Judges the vector as fetched into records_ (like the tag/numeric checks
    // above), not via the index: this runs post-lock on the main thread, so
    // the lock-free index accessors would race writer threads.
    auto distance = vector_index->RecomputeRangeDistance(
        index_schema_.GetAttributeDataType(), records_, query_vector);
    if (!distance.ok() ||
        *distance > static_cast<float>(predicate.GetRadius())) {
      return EvaluationResult(false);
    }
    return {true, *distance};
  }

 private:
  const RecordsMap &records_;
  InternedStringPtr target_key_;
  QueryContext &query_ctx_;
  const IndexSchema &index_schema_;
};

DEV_INTEGER_COUNTER(query, predicate_revalidation);

// Contract: a query with a text predicate reaches here only after the key
// contention check (GetContentProcessing() == kContentionCheckRequired for
// FT.SEARCH, ArmGate for FT.HYBRID), so `n` has no in-flight mutation. That is
// what lets the text walk read the key's own tree unlocked and use a
// PostingValue after its word's bucket is released: only a mutation of this
// key could free either.
FilterVerification VerifyFilter(const query::SearchParameters &parameters,
                                const RecordsMap &records,
                                const indexes::Neighbor &n,
                                std::unique_ptr<QueryContext> &query_ctx) {
  auto predicate = parameters.filter_parse_results.root_predicate.get();
  // Match-all has no filter to recheck, but its score can still change.
  if (predicate == nullptr && !parameters.ScoreIsRelevance()) {
    return {true, std::nullopt};
  }
  auto db_seq =
      parameters.index_schema->TryGetDbMutationSequenceNumber(n.external_id);
  if (!db_seq.has_value()) {
    // The index stopped tracking the key between the search and this
    // revalidation. A deleting mutation erases its entry, and so does an
    // index-level FILTER that now rejects the document -- which leaves the
    // key readable, so the content fetch above succeeded and we are the first
    // to notice. Either way the document is no longer a member of the index,
    // so it does not match and the caller drops it.
    return {false, std::nullopt};
  }
  if (*db_seq == n.sequence_number) {
    return {true, std::nullopt};
  }
  predicate_revalidation.Increment();

  const IndexSchema &index_schema = *parameters.index_schema;
  // One context per reply: leaves resolve on the first mutated document and are
  // reused for the rest.
  if (!query_ctx) {
    query_ctx = std::make_unique<QueryContext>(
        index_schema, indexes::scoring::GetScorer(parameters.scorer),
        LockMode::kShortLocks);
  }
  PredicateEvaluator evaluator(records, n.external_id, *query_ctx,
                               parameters.filter_parse_results.query_operations,
                               index_schema);
  // A null predicate is a match-all query: every document matches.
  EvaluationResult result = predicate != nullptr
                                ? predicate->Evaluate(evaluator)
                                : EvaluationResult(true);
  FilterVerification verification{.matches = result.matches};
  if (!result.matches) {
    return verification;
  }

  if (const auto *vr = GetVectorRangePredicate(parameters); vr != nullptr) {
    verification.vector_range_distance_recomputed = true;
    if (result.HasVrScore()) {
      verification.recomputed_vector_range_distance = result.vr_distance;
    } else {
      // An OR may have short-circuited through another matching child. Check
      // the range leaf independently so a current in-range vector gains its
      // distance and a current out-of-range vector loses a stale one.
      auto range_result = evaluator.EvaluateVectorRange(*vr);
      if (range_result.matches && range_result.HasVrScore()) {
        verification.recomputed_vector_range_distance =
            range_result.vr_distance;
      }
    }
  }

  // The document changed between shard-side scoring and this content fetch, so
  // its carried Neighbor.score is stale; recompute it through the same Scorer
  // seam ScoreTextQuery uses.
  if (parameters.ScoreIsRelevance()) {
    // nullopt (empty corpus / non-match) degrades to 0 rather than dropping the
    // already-admitted document.
    if (n.score_explanation) {
      // One walk scores and explains, so the explanation adds up to the
      // score; its recorder carries the rescore's expansion words to it. With
      // scoring now off, the explanation is dropped with the score.
      indexes::scoring::ExpansionWordRecorder expansion_words;
      query_ctx->SetExpansionWords(&expansion_words);
      auto explanation = std::make_unique<indexes::scoring::ScoreExplanation>();
      auto score = ExplainDocumentScore(
          parameters, BorrowedInternedStringPtr(n.external_id), *query_ctx,
          &records, *explanation);
      query_ctx->SetExpansionWords(nullptr);
      verification.recomputed_score = score.value_or(0.0f);
      if (score) verification.recomputed_explanation = std::move(explanation);
    } else {
      verification.recomputed_score =
          RecomputeDocumentScore(predicate, n.external_id, *query_ctx, records)
              .value_or(0.0f);
    }
  }
  return verification;
}

// Check if this node owns the slot for the given key in cluster mode
bool CheckSlotOwnership(ValkeyModuleCtx *ctx, absl::string_view key) {
  // In standalone mode, we own all keys.
  if (!ValkeySearch::Instance().IsCluster()) {
    return true;
  }
  auto cluster_map = ValkeySearch::Instance().GetOrRefreshClusterMap(ctx);
  auto key_str = vmsdk::MakeUniqueValkeyString(key);
  unsigned int slot = ValkeyModule_ClusterKeySlot(key_str.get());
  return cluster_map->IOwnSlot(static_cast<uint16_t>(slot));
}

// A document's SORTBY value and the name it is filed under.
struct SortByContent {
  std::string lookup_key;
  vmsdk::UniqueValkeyString value;
};

absl::StatusOr<RecordsMap> GetContent(
    ValkeyModuleCtx *ctx, const AttributeDataType &attribute_data_type,
    const query::SearchParameters &parameters,
    const indexes::Neighbor &neighbor,
    const std::optional<std::string> &vector_identifier,
    std::unique_ptr<query::QueryContext> &query_ctx,
    std::optional<SortByContent> &out_sortby_content,
    FilterVerification *out_verification = nullptr) {
  auto key = neighbor.external_id->Str();
  const bool is_json = attribute_data_type.ToProto() ==
                       data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_JSON;
  // A whole-record request is spelled differently per key type. On JSON it is
  // the root document, which is an identifier like any other (`$`) and so can
  // be asked for alongside named paths. On HASH it is every field, which the
  // fetch expresses by asking for no identifier in particular -- so the named
  // list is dropped there, since fetching everything already covers it.
  const bool fetch_whole_hash = parameters.all_content && !is_json;
  absl::flat_hash_set<absl::string_view> identifiers;
  if (!fetch_whole_hash) {
    if (parameters.all_content) {
      identifiers.insert(kJsonRootElementQuery);
    }
    for (const auto &return_attribute : parameters.return_attributes) {
      identifiers.insert(
          vmsdk::ToStringView(return_attribute.identifier.get()));
    }
    for (const auto &filter_identifier :
         parameters.filter_parse_results.filter_identifiers) {
      identifiers.insert(filter_identifier);
    }
  }
  vmsdk::ValkeySelectDbGuard select_db_guard(ctx, parameters.db_num);
  // Resolve the sortby field to its identifier so it can be sorted on even
  // when it is not one of the fields being returned. Skipped for a whole-hash
  // fetch, which already covers every field.
  std::string sortby_identifier;
  if (parameters.sortby_parameter.has_value()) {
    auto schema_identifier = parameters.index_schema->GetIdentifier(
        parameters.sortby_parameter->field);
    sortby_identifier = schema_identifier.ok()
                            ? *schema_identifier
                            : parameters.sortby_parameter->field;
    if (!fetch_whole_hash) {
      identifiers.insert(sortby_identifier);
    }
  }
  auto key_str = vmsdk::MakeUniqueValkeyString(key);
  // NOEXPIRE prevents lazy expiry deletion which could cause
  // server.also_propagate.numops == 0 crash. The key handle is reused
  // by FetchAllAttributes to avoid a redundant second open.
  auto key_obj = vmsdk::MakeUniqueValkeyOpenKey(
      ctx, key_str.get(), VALKEYMODULE_OPEN_KEY_NOEXPIRE | VALKEYMODULE_READ);
  if (!key_obj) {
    return absl::NotFoundError("Key not found");
  }
  mstime_t expire = ValkeyModule_GetExpire(key_obj.get());
  if (expire != VALKEYMODULE_NO_EXPIRE && expire <= 0) {
    return absl::NotFoundError("Key expired");
  }
  VMSDK_ASSIGN_OR_RETURN(auto content,
                         attribute_data_type.FetchAllAttributes(
                             ctx, vector_identifier, key_obj.get(),
                             neighbor.external_id->Str(), identifiers));
  if (!parameters.filter_parse_results.filter_identifiers.empty()) {
    auto verification = VerifyFilter(parameters, content, neighbor, query_ctx);
    if (!verification.matches) {
      return absl::NotFoundError("Verify filter failed");
    }
    if (out_verification != nullptr) {
      *out_verification = std::move(verification);
    }
  }
  // Every other fetch is projected below, filter or not.
  if (fetch_whole_hash) {
    // The whole hash was fetched, and the whole hash is what was asked for.
    return content;
  }
  RecordsMap return_content;
  if (parameters.all_content) {
    // JSON: the whole record is the root document, and only that. Anything
    // else fetched alongside it was fetched to be evaluated, not returned --
    // a filter identifier, say -- and is dropped here the same way a named
    // fetch drops what it did not name.
    auto itr = content.find(kJsonRootElementQuery);
    if (itr != content.end()) {
      // The identifier has to outlive `content`, which owns the one the fetch
      // produced and drops it on the way out of this function. A raw pointer
      // into it would dangle, so name the column from a string that lives as
      // long as the module does.
      static const vmsdk::UniqueValkeyString kJsonRootElementQueryString =
          vmsdk::MakeUniqueValkeyString(kJsonRootElementQuery);
      // Retained, not moved: a field defined on `$` itself is looked up
      // in `content` again below.
      return_content.emplace(kJsonRootElementQuery,
                             RecordsMapValue(kJsonRootElementQueryString.get(),
                                             vmsdk::RetainUniqueValkeyString(
                                                 itr->second.value.get())));
    }
  }
  for (auto &return_attribute : parameters.return_attributes) {
    auto itr =
        content.find(vmsdk::ToStringView(return_attribute.identifier.get()));
    if (itr == content.end()) {
      continue;
    }
    auto id_str =
        vmsdk::RetainUniqueValkeyString(return_attribute.identifier.get());
    auto id_view = vmsdk::ToStringView(id_str.get());
    return_content.emplace(
        id_view, RecordsMapValue(
                     std::move(id_str),
                     vmsdk::RetainUniqueValkeyString(itr->second.value.get())));
  }

  if (parameters.sortby_parameter.has_value()) {
    auto itr = content.find(sortby_identifier);
    if (itr != content.end()) {
      if (parameters.all_content) {
        // Reached by JSON only. RediSearch shows the sort field under its
        // alias in a whole record, so this copy is returned and counted.
        return_content.emplace(
            parameters.sortby_parameter->field,
            RecordsMapValue(
                vmsdk::MakeUniqueValkeyString(
                    parameters.sortby_parameter->field),
                vmsdk::RetainUniqueValkeyString(itr->second.value.get())));
      } else {
        // Must match SortByKey, except for an older coordinator, which reads
        // HASH by alias.
        std::string sortby_key;
        if (is_json || !parameters.sortby_by_lookup_key) {
          sortby_key = parameters.sortby_parameter->field;
        } else {
          sortby_key = std::move(sortby_identifier);
        }
        out_sortby_content.emplace(SortByContent{
            .lookup_key = std::move(sortby_key),
            .value = vmsdk::RetainUniqueValkeyString(itr->second.value.get())});
      }
    }
  }

  return return_content;
}

// Adds the SORTBY value to a fetched row.
void FileSortByContent(RecordsMap &content, SortByContent sortby_content) {
  auto owned_key = vmsdk::MakeUniqueValkeyString(sortby_content.lookup_key);
  auto key_view = vmsdk::ToStringView(owned_key.get());
  content.emplace(key_view, RecordsMapValue(std::move(owned_key),
                                            std::move(sortby_content.value)));
}

// The distance from the query to the vector this document holds now, or an
// error if it holds no usable one.
//
// The content already fetched for the reply usually carries the vector, but a
// RETURN clause that did not ask for the vector field leaves it out. Reading it
// again for that case costs one key open, and only for a document that was
// actually mutated -- asking for the vector up front would pull a full vector
// per row through every KNN reply that names its columns.
absl::StatusOr<float> RecomputeCurrentDistance(
    ValkeyModuleCtx *ctx, const AttributeDataType &attribute_data_type,
    const query::SearchParameters &parameters, absl::string_view key,
    const std::string &vector_identifier, const RecordsMap &fetched,
    const indexes::VectorBase &vector_index) {
  if (fetched.contains(vector_identifier)) {
    return vector_index.RecomputeDistance(attribute_data_type, fetched,
                                          parameters.query);
  }
  vmsdk::ValkeySelectDbGuard select_db_guard(ctx, parameters.db_num);
  auto key_str = vmsdk::MakeUniqueValkeyString(key);
  auto key_obj = vmsdk::MakeUniqueValkeyOpenKey(
      ctx, key_str.get(), VALKEYMODULE_OPEN_KEY_NOEXPIRE | VALKEYMODULE_READ);
  if (!key_obj) {
    return absl::NotFoundError("Key not found");
  }
  // Inserted rather than brace-initialized on purpose.
  // `want{vector_identifier}` deduces std::initializer_list<std::string> --
  // copying the element is an exact match, so it beats the user-defined
  // conversion to string_view -- and the set ends up viewing a copy inside the
  // list's backing array, which dies at the end of the statement. Insert
  // converts to string_view first, so the view is of `vector_identifier`,
  // which outlives the fetch.
  absl::flat_hash_set<absl::string_view> want;
  want.insert(vector_identifier);
  VMSDK_ASSIGN_OR_RETURN(auto records,
                         attribute_data_type.FetchAllAttributes(
                             ctx, vector_identifier, key_obj.get(), key, want));
  return vector_index.RecomputeDistance(attribute_data_type, records,
                                        parameters.query);
}

void RankHeadFirst(std::vector<indexes::Neighbor> &neighbors,
                   const query::SearchParameters &parameters, size_t head) {
  const auto head_end = neighbors.begin() + std::min(head, neighbors.size());
  // A KNN query's results are the K nearest, whatever the reply then orders
  // them by (a tag=>[KNN] query orders by relevance): the coordinator keeps
  // the K nearest. Any other query's are its most relevant.
  if (parameters.IsVectorQuery()) {
    std::partial_sort(neighbors.begin(), head_end, neighbors.end(),
                      query::RanksBeforeByDistance());
  } else {
    std::partial_sort(neighbors.begin(), head_end, neighbors.end(),
                      query::RanksBeforeByRelevance());
  }
}

size_t MoveChangedIntoHead(std::vector<indexes::Neighbor> &neighbors,
                           const query::SearchParameters &parameters,
                           size_t head) {
  const auto &index_schema = *parameters.index_schema;
  // A key the index no longer tracks has no sequence number: it left the
  // index, and the head's checks drop it, as the single-round reply does.
  const auto changed_end = std::stable_partition(
      neighbors.begin() + std::min(head, neighbors.size()), neighbors.end(),
      [&index_schema](const indexes::Neighbor &neighbor) {
        return index_schema.TryGetDbMutationSequenceNumber(
                   neighbor.external_id) != neighbor.sequence_number;
      });
  return static_cast<size_t>(changed_end - neighbors.begin());
}

// Adds all local content for neighbors to the list of neighbors.
//
// Any neighbors already contained in the attribute content map will be skipped.
// Any data not found locally will be skipped.
void ProcessNeighborsForReply(
    ValkeyModuleCtx *ctx, const AttributeDataType &attribute_data_type,
    std::vector<indexes::Neighbor> &neighbors,
    const query::SearchParameters &parameters,
    const std::optional<std::string> &vector_identifier, size_t head_limit) {
  // Everything below -- fetch, revalidation, removal, re-ranking -- applies to
  // the head only; the tail is left exactly as it came in.
  const auto head_end =
      neighbors.begin() + std::min(head_limit, neighbors.size());
  const auto max_content_size =
      options::GetMaxSearchResultRecordSize().GetValue();
  const auto max_content_fields =
      options::GetMaxSearchResultFieldsCount().GetValue();
  // Set when a neighbor's score was recomputed on the main thread because its
  // document mutated between shard-side scoring and this content fetch. Any
  // such recompute means the carried scores are no longer globally ordered, so
  // the survivors must be re-ranked below.
  bool any_score_recomputed = false;
  // The same for a vector query, whose Neighbor.score is a KNN distance rather
  // than a relevance score and so is refreshed against the document's current
  // vector instead of through the Scorer.
  bool any_distance_recomputed = false;
  // A query is ordered by its KNN distance only when the distance is all it
  // ranks on: a `text=>[KNN ...]` query reports a distance but orders by text
  // relevance, which ApplyHybridTextScore put in Neighbor.score. A VSIM arm
  // carrying a text FILTER has the same shape but not the same meaning -- its
  // filter decides membership only, so its score stays the distance, which is
  // exactly what vector_score_only says and what ApplyHybridTextScore and
  // TrimResults already read. This mirrors the coordinator's own
  // per_arm_score_is_distance in ft_hybrid_parser.cc.
  const bool ranks_on_distance = !parameters.ScoreIsRelevance();
  indexes::VectorBase *vector_index = nullptr;
  if (!parameters.IsNonVectorQuery() && vector_identifier.has_value() &&
      parameters.index_schema != nullptr) {
    auto index = parameters.index_schema->GetIndex(parameters.attribute_alias);
    if (index.ok()) {
      vector_index = dynamic_cast<indexes::VectorBase *>(index->get());
    }
  }
  // Lazily built by VerifyFilter on the first mutated document and reused for
  // the rest of the reply, so leaf resolution runs once instead of once per
  // recomputed document.
  std::unique_ptr<query::QueryContext> query_ctx;
  for (auto it = neighbors.begin(); it != head_end; ++it) {
    auto &neighbor = *it;
    // Remote neighbors (from fanout) always have attribute_contents populated,
    // so they skip this entire block. Only local neighbors without content
    // reach the slot ownership check below.
    if (neighbor.attribute_contents.has_value()) {
      continue;
    }
    // Check slot ownership for local neighbors before fetching content.
    // Remote neighbors are never checked since they always have content.
    if (!CheckSlotOwnership(ctx, neighbor.external_id->Str())) {
      // Skip this neighbor - we don't own its slot.
      continue;
    }
    FilterVerification verification;
    std::optional<SortByContent> sortby_content;
    auto content =
        GetContent(ctx, attribute_data_type, parameters, neighbor,
                   vector_identifier, query_ctx, sortby_content, &verification);
    if (!content.ok()) {
      continue;
    }
    // Apply the fresh, scale-consistent score (only set when Neighbor.score is
    // a relevance, never when it is a KNN distance).
    if (verification.recomputed_score.has_value()) {
      neighbor.score = *verification.recomputed_score;
      any_score_recomputed = true;
    }
    if (verification.recomputed_score.has_value() &&
        neighbor.score_explanation) {
      neighbor.score_explanation =
          std::move(verification.recomputed_explanation);
    }
    // VECTOR_RANGE is a non-vector query, but its yielded distance becomes
    // stale across the same mutation window as a KNN distance. Revalidation
    // independently checks the current range leaf so an OR-only survivor can
    // either gain or lose the yielded distance.
    if (verification.vector_range_distance_recomputed) {
      neighbor.has_vr_distance =
          verification.recomputed_vector_range_distance.has_value();
      neighbor.distance =
          verification.recomputed_vector_range_distance.value_or(
              indexes::scoring::PositiveInf());
    }
    // A vector query's distance is stale for the same reason and is refreshed
    // the same way, against the vector the document holds now rather than the
    // one the index was carrying when the search ran.
    if (vector_index != nullptr) {
      auto db_seq = parameters.index_schema->TryGetDbMutationSequenceNumber(
          neighbor.external_id);
      if (!db_seq.has_value()) {
        // As in VerifyFilter: the index no longer tracks this key, so it is
        // not a member of the index any more. A query carrying a filter has
        // already dropped it there; an unfiltered vector query reaches it
        // here. Leave the neighbor without content and the pass below erases
        // it, which is also what keeps total_count in step.
        continue;
      }
      if (*db_seq != neighbor.sequence_number) {
        auto distance = RecomputeCurrentDistance(
            ctx, attribute_data_type, parameters, neighbor.external_id->Str(),
            *vector_identifier, content.value(), *vector_index);
        // No usable current vector: drop it, as above.
        if (!distance.ok()) {
          continue;
        }
        neighbor.distance = *distance;
        // For a query ranked on the distance the two are the same number;
        // where they are not, Neighbor.score is a relevance the distance
        // must not overwrite.
        if (ranks_on_distance) {
          neighbor.score = *distance;
        }
        any_distance_recomputed = true;
      }
    }

    // Check content size before assigning

    size_t total_size = 0;
    bool size_exceeded = false;
    if (content.value().size() > max_content_fields) {
      ++Metrics::GetStats().query_result_record_dropped_cnt;
      VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
          << "Content field number exceeds configured limit of "
          << max_content_fields << " for neighbor with ID: "
          << vmsdk::config::RedactIfNeeded((*neighbor.external_id).Str());
      continue;
    }

    for (const auto &item : content.value()) {
      total_size += item.first.size();
      total_size += vmsdk::ToStringView(item.second.value.get()).size();
      if (total_size > max_content_size) {
        ++Metrics::GetStats().query_result_record_dropped_cnt;
        VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
            << "Content size exceeds configured limit of " << max_content_size
            << " bytes for neighbor with ID: "
            << vmsdk::config::RedactIfNeeded((*neighbor.external_id).Str());
        size_exceeded = true;
        break;
      }
    }

    // Only assign content if it's within size limit
    if (!size_exceeded) {
      // Filed after the limits: the sort entry is not a RETURN field.
      if (sortby_content.has_value()) {
        FileSortByContent(content.value(), *std::move(sortby_content));
      }
      neighbor.attribute_contents = std::move(content.value());
    }
  }
  // Remove all head entries that don't have content now.
  // TODO: incorporate a retry in case of removal.
  const auto survivors_end = std::remove_if(
      neighbors.begin(), head_end, [](const indexes::Neighbor &neighbor) {
        return !neighbor.attribute_contents.has_value();
      });
  const auto kept_head = neighbors.erase(survivors_end, head_end);

  // Re-rank survivors when any score was recomputed: a document mutated
  // between shard-side scoring and this content fetch, so VerifyFilter
  // recomputed its score through the same Scorer seam (RecomputeDocumentScore)
  // and wrote it to Neighbor.score. That fresh score can reorder the survivors
  // relative to the stale ones. The general ordering of merged cluster results
  // is handled earlier in SearchResult::TrimResults; this block only handles
  // post-recompute reordering, which happens after that sort.
  // Not for queries ranked on distance: there Neighbor.score holds the distance
  // (lower is better) and is re-ranked by the block below instead. Skipped
  // when SORTBY is present (explicit ordering wins).
  if (any_score_recomputed && !neighbors.empty() && !ranks_on_distance &&
      !parameters.sortby_parameter.has_value()) {
    std::stable_sort(neighbors.begin(), kept_head,
                     query::RanksBeforeByRelevance());
  }

  // And the same for a refreshed distance, which sorts the other way: a KNN
  // reply is nearest-first. An explicit SORTBY is left alone, as above -- it
  // runs later, in the reply path, and already reads the distance this block
  // has just corrected.
  if (any_distance_recomputed && !neighbors.empty() && ranks_on_distance &&
      !parameters.sortby_parameter.has_value()) {
    std::stable_sort(neighbors.begin(), kept_head,
                     query::RanksBeforeByDistance());
  }
}

}  // namespace valkey_search::query
