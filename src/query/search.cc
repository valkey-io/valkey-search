/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/search.h"

#include <absl/strings/str_split.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/container/inlined_vector.h"
#include "absl/functional/function_ref.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "src/attribute_data_type.h"
#include "src/expr/value.h"
#include "src/indexes/index_base.h"
#include "src/indexes/numeric.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/sparse.h"
#include "src/indexes/tag.h"
#include "src/indexes/text.h"
#include "src/indexes/text/fuzzy.h"
#include "src/indexes/text/orproximity.h"
#include "src/indexes/text/posting.h"
#include "src/indexes/text/proximity.h"
#include "src/indexes/text/rax_wrapper.h"
#include "src/indexes/text/text_fetcher.h"
#include "src/indexes/text/text_index.h"
#include "src/indexes/universal_set_fetcher.h"
#include "src/indexes/vector_base.h"
#include "src/metrics.h"
#include "src/query/content_resolution.h"
#include "src/query/planner.h"
#include "src/query/predicate.h"
#include "src/valkey_search.h"
#include "src/valkey_search_options.h"
#include "third_party/hnswlib/hnswlib.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/latency_sampler.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/scoped_thread_cpu_monitor.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/time_sliced_mrmw_mutex.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::query {

namespace {
// Process-global count of live SearchParameters objects. See
// GetSearchParametersInFlight() in the header for the rationale.
std::atomic<int64_t> &SearchParametersInFlightCounter() {
  static std::atomic<int64_t> counter{0};
  return counter;
}

// Initial reserve size for neighbor/key vectors when an exact count is
// unavailable or very large. Acts as a cap to avoid over-allocating on wide
// queries while still reducing re-allocations for typical result sets.
constexpr size_t kInitialNeighborReserveSize = 5000;

}  // namespace

int64_t GetSearchParametersInFlight() {
  return SearchParametersInFlightCounter().load(std::memory_order_relaxed);
}

namespace detail {
SearchParametersInFlightGuard::SearchParametersInFlightGuard() {
  SearchParametersInFlightCounter().fetch_add(1, std::memory_order_relaxed);
}
SearchParametersInFlightGuard::SearchParametersInFlightGuard(
    const SearchParametersInFlightGuard &) {
  SearchParametersInFlightCounter().fetch_add(1, std::memory_order_relaxed);
}
SearchParametersInFlightGuard::SearchParametersInFlightGuard(
    SearchParametersInFlightGuard &&) noexcept {
  SearchParametersInFlightCounter().fetch_add(1, std::memory_order_relaxed);
}
SearchParametersInFlightGuard::~SearchParametersInFlightGuard() { Terminate(); }
void SearchParametersInFlightGuard::Terminate() {
  if (!terminated_) {
    terminated_ = true;
    SearchParametersInFlightCounter().fetch_sub(1, std::memory_order_relaxed);
  }
}
}  // namespace detail

// Query operation counters
DEV_INTEGER_COUNTER(query_stats, query_text_term_count);
DEV_INTEGER_COUNTER(query_stats, query_text_prefix_count);
DEV_INTEGER_COUNTER(query_stats, query_text_suffix_count);
DEV_INTEGER_COUNTER(query_stats, query_text_fuzzy_count);
DEV_INTEGER_COUNTER(query_stats, query_text_proximity_count);
DEV_INTEGER_COUNTER(query_stats, query_numeric_count);
DEV_INTEGER_COUNTER(query_stats, query_tag_count);
DEV_INTEGER_COUNTER(query_stats, nonvector_results_fetched_limited_count);
// Queries containing VECTOR_RANGE that a shard truncated at
// search.max-nonvector-search-results-fetched, counted once per query when an
// additional match proved the truncation.
static vmsdk::info_field::Integer vector_range_results_fetched_limited_count(
    "query", "vector_range_results_fetched_limited_count",
    vmsdk::info_field::IntegerBuilder().App());
// HNSW VECTOR_RANGE searches answered by an exact scan, one counter per reason.
DEV_INTEGER_COUNTER(query_stats, vector_range_exact_fallback_cap_zero_count);
DEV_INTEGER_COUNTER(query_stats,
                    vector_range_exact_fallback_cosine_full_radius_count);
DEV_INTEGER_COUNTER(query_stats,
                    vector_range_exact_fallback_non_finite_distance_count);
DEV_INTEGER_COUNTER(query_stats,
                    vector_range_exact_fallback_shell_filled_count);

static vmsdk::info_field::Integer *VectorRangeFallbackCounter(
    indexes::RangeFallback fallback) {
  switch (fallback) {
    case indexes::RangeFallback::kNone:
      return nullptr;
    case indexes::RangeFallback::kCapZero:
      return &vector_range_exact_fallback_cap_zero_count;
    case indexes::RangeFallback::kCosineFullRadius:
      return &vector_range_exact_fallback_cosine_full_radius_count;
    case indexes::RangeFallback::kNonFiniteDistance:
      return &vector_range_exact_fallback_non_finite_distance_count;
    case indexes::RangeFallback::kShellFilled:
      return &vector_range_exact_fallback_shell_filled_count;
  }
  return nullptr;
}

static void RecordVectorRangeFallback(indexes::RangeFallback fallback) {
  if (auto *counter = VectorRangeFallbackCounter(fallback)) {
    counter->Increment();
  }
}

class InlineVectorFilter : public hnswlib::BaseFilterFunctor {
 public:
  InlineVectorFilter(
      query::Predicate *filter_predicate, indexes::VectorBase *vector_index,
      query::QueryContext &query_ctx, QueryOperations query_operations,
      const IndexSchema &index_schema,
      const std::optional<absl::flat_hash_set<std::string>> &inkeys)
      : filter_predicate_(filter_predicate),
        vector_index_(vector_index),
        evaluator_(query_ctx, query_operations, index_schema,
                   /*source_resolves_text=*/false),
        inkeys_(inkeys) {}
  ~InlineVectorFilter() override = default;

  bool operator()(hnswlib::labeltype id) override {
    BACKGROUND_PAUSEPOINT("search_inline_filter");
    auto key = vector_index_->GetKeyDuringSearch(id);
    if (!key.ok()) {
      return false;
    }
    // Reject candidates outside INKEYS to avoid silently dropping in-set docs
    // that rank outside the global top-K.
    if (inkeys_.has_value() && !inkeys_->contains((*key)->Str())) {
      return false;
    }
    if (filter_predicate_ == nullptr) {
      return true;
    }
    return evaluator_.Evaluate(*filter_predicate_, *key);
  }

 private:
  query::Predicate *filter_predicate_;
  indexes::VectorBase *vector_index_;
  indexes::PrefilterEvaluator evaluator_;
  const std::optional<absl::flat_hash_set<std::string>> &inkeys_;
};

// Adapter that wraps a pre-computed vector of Neighbor keys into the
// EntriesFetcherBase interface. Used when EvaluateFilterAsPrimary resolves a
// VectorRange predicate via the vector index's SearchRange method instead of
// falling back to a universal set scan.
class VectorRangeFetcher : public indexes::EntriesFetcherBase {
 public:
  explicit VectorRangeFetcher(std::vector<indexes::Neighbor> neighbors)
      : neighbors_(std::move(neighbors)) {}

  size_t Size() const override { return neighbors_.size(); }
  std::unique_ptr<indexes::EntriesFetcherIteratorBase> Begin() override {
    return std::make_unique<Iterator>(neighbors_);
  }

 private:
  class Iterator : public indexes::EntriesFetcherIteratorBase {
   public:
    explicit Iterator(const std::vector<indexes::Neighbor> &neighbors)
        : neighbors_(neighbors), idx_(0) {}
    bool Done() const override { return idx_ >= neighbors_.size(); }
    void Next() override { ++idx_; }
    const InternedStringPtr &operator*() const override {
      return neighbors_[idx_].external_id;
    }

   private:
    const std::vector<indexes::Neighbor> &neighbors_;
    size_t idx_;
  };

  std::vector<indexes::Neighbor> neighbors_;
};

// Presents INKEYS directly as the candidate source. Unlike an inline HNSW
// filter, this makes work proportional to the caller's restricted set rather
// than to the graph size.
class InkeysFetcher : public indexes::EntriesFetcherBase {
 public:
  using Keys = absl::flat_hash_set<std::string>;

  explicit InkeysFetcher(const Keys &inkeys) : inkeys_(inkeys) {}

  size_t Size() const override { return inkeys_.size(); }
  std::unique_ptr<indexes::EntriesFetcherIteratorBase> Begin() override {
    return std::make_unique<Iterator>(inkeys_);
  }

 private:
  class Iterator : public indexes::EntriesFetcherIteratorBase {
   public:
    explicit Iterator(const Keys &keys)
        : current_(keys.begin()), end_(keys.end()) {
      LoadKey();
    }
    bool Done() const override { return current_ == end_; }
    void Next() override {
      ++current_;
      LoadKey();
    }
    const InternedStringPtr &operator*() const override { return key_; }

   private:
    void LoadKey() {
      key_ = current_ == end_ ? InternedStringPtr{}
                              : StringInternStore::Intern(*current_);
    }

    Keys::const_iterator current_;
    const Keys::const_iterator end_;
    InternedStringPtr key_;
  };

  const Keys &inkeys_;
};

absl::StatusOr<std::vector<indexes::Neighbor>> PerformVectorSearch(
    indexes::VectorBase *vector_index, const SearchParameters &parameters,
    query::QueryContext &query_ctx) {
  std::unique_ptr<InlineVectorFilter> inline_filter;
  // Fold INKEYS into candidate selection so in-set docs outside global top-K
  // aren't silently dropped by post-filtering.
  if (parameters.filter_parse_results.root_predicate != nullptr ||
      parameters.inkeys.has_value()) {
    inline_filter = std::make_unique<InlineVectorFilter>(
        parameters.filter_parse_results.root_predicate.get(), vector_index,
        query_ctx, parameters.filter_parse_results.query_operations,
        *parameters.index_schema, parameters.inkeys);
    VMSDK_LOG(DEBUG, nullptr) << "Performing vector search with inline filter";
  }
  // Search dispatches virtually on VectorBase, so neither the storage type
  // (float / float16 / bfloat16) nor the ANN algorithm appears here. Only the
  // latency metric still depends on the algorithm.
  auto latency_sample = SAMPLE_EVERY_N(100);
  auto res = vector_index->Search(parameters.query, parameters.k,
                                  parameters.cancellation_token,
                                  std::move(inline_filter), parameters.ef,
                                  parameters.enable_partial_results);
  switch (vector_index->GetIndexerType()) {
    case indexes::IndexerType::kHNSW:
      Metrics::GetStats().hnsw_vector_index_search_latency.SubmitSample(
          std::move(latency_sample));
      break;
    case indexes::IndexerType::kFlat:
      Metrics::GetStats().flat_vector_index_search_latency.SubmitSample(
          std::move(latency_sample));
      break;
    default:
      CHECK(false) << "Unsupported indexer type: "
                   << (int)vector_index->GetIndexerType();
  }
  return res;
}

void AppendQueue(
    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> &dest,
    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> &src) {
  while (!src.empty()) {
    dest.push(std::move(src.front()));
    src.pop();
  }
}

inline PredicateType EvaluateAsComposedPredicate(
    const Predicate *composed_predicate, bool negate) {
  auto predicate_type = composed_predicate->GetType();

  if (!negate) {
    return predicate_type;
  }
  if (predicate_type == PredicateType::kComposedAnd) {
    return PredicateType::kComposedOr;
  }
  return PredicateType::kComposedAnd;
}

// Helper fn to identify if query is not fully solved after the entries fetcher
// search, meaning it requires prefilter evaluation Prefiltering is needed when
// query contains an AND with numeric or tag predicates.
// It is also needed when negate or a vector range predicate is involved.
inline bool IsUnsolvedQuery(QueryOperations query_operations,
                            bool is_match_all) {
  if (is_match_all) {
    return false;
  }
  return query_operations & (QueryOperations::kContainsNumeric |
                             QueryOperations::kContainsTag) &&
             query_operations & QueryOperations::kContainsAnd ||
         (query_operations & QueryOperations::kContainsNegate) ||
         (query_operations & QueryOperations::kContainsVectorRange);
}

// Helper fn to identify if deduplication is needed.
// (1) OR operations need deduplication.
// (2) Any TAG operations need deduplication.
// (3) Non-text negation needs deduplication (uses NegateEntriesFetcher)
inline bool NeedsDeduplication(QueryOperations query_operations) {
  bool has_or = query_operations & QueryOperations::kContainsOr;
  bool has_tag = query_operations & QueryOperations::kContainsTag;
  bool has_negate = query_operations & QueryOperations::kContainsNegate;
  bool has_text = query_operations & QueryOperations::kContainsText;
  // Text + negate doesn't need dedup (handled by prefilter evaluation)
  if (has_text && has_negate) {
    return false;
  }
  return has_or || has_tag || has_negate;
}

// Whether evaluating `predicate` as a primary candidate source can reach a
// non-negated VECTOR_RANGE leaf and call SearchRange.
bool MayExecuteVectorRange(const Predicate *predicate, bool negate) {
  if (predicate->GetType() == PredicateType::kComposedAnd ||
      predicate->GetType() == PredicateType::kComposedOr) {
    auto *composed = static_cast<const ComposedPredicate *>(predicate);
    return std::any_of(composed->GetChildren().begin(),
                       composed->GetChildren().end(),
                       [negate](const auto &child) {
                         return MayExecuteVectorRange(child.get(), negate);
                       });
  }
  if (predicate->GetType() == PredicateType::kNegate) {
    auto *negated = static_cast<const NegatePredicate *>(predicate);
    return MayExecuteVectorRange(negated->GetPredicate(), !negate);
  }
  return !negate && predicate->GetType() == PredicateType::kVectorRange;
}

struct PrimaryFilterEstimate {
  size_t size{0};
  bool executes_vector_range{false};
  // An HNSW walk's cost follows the matches it finds, so a probe capped at a
  // sibling's size stays cheap. A FLAT scan visits every vector regardless,
  // which already costs more than checking that sibling's candidates.
  bool range_probe_is_cheap{false};
};

// Estimates the candidate count without running SearchRange. Tag and numeric
// searches only construct their lightweight fetchers; text already exposes an
// estimate. The result is used solely to decide whether a VECTOR_RANGE-bearing
// subtree can beat an already-materialized sibling of an AND.
PrimaryFilterEstimate EstimatePrimaryFilter(const SearchParameters &parameters,
                                            const Predicate *predicate,
                                            bool negate) {
  const IndexSchema *index_schema = parameters.index_schema.get();
  const bool is_vec_query = parameters.IsVectorQuery();
  if (predicate->GetType() == PredicateType::kComposedAnd ||
      predicate->GetType() == PredicateType::kComposedOr) {
    auto *composed = static_cast<const ComposedPredicate *>(predicate);
    const PredicateType effective_type =
        EvaluateAsComposedPredicate(composed, negate);
    size_t estimate =
        effective_type == PredicateType::kComposedAnd ? SIZE_MAX : 0;
    bool executes_vector_range = false;
    bool range_probe_is_cheap = false;
    for (const auto &child : composed->GetChildren()) {
      auto child_estimate =
          EstimatePrimaryFilter(parameters, child.get(), negate);
      executes_vector_range |= child_estimate.executes_vector_range;
      range_probe_is_cheap |= child_estimate.range_probe_is_cheap;
      if (effective_type == PredicateType::kComposedAnd) {
        estimate = std::min(estimate, child_estimate.size);
      } else if (child_estimate.size > SIZE_MAX - estimate) {
        estimate = SIZE_MAX;
      } else {
        estimate += child_estimate.size;
      }
    }
    return {estimate, executes_vector_range, range_probe_is_cheap};
  }
  if (predicate->GetType() == PredicateType::kTag) {
    auto *tag = static_cast<const TagPredicate *>(predicate);
    return {tag->GetIndex()->Search(*tag, negate)->Size(), false};
  }
  if (predicate->GetType() == PredicateType::kNumeric) {
    auto *numeric = static_cast<const NumericPredicate *>(predicate);
    return {numeric->GetIndex()->Search(*numeric, negate)->Size(), false};
  }
  if (predicate->GetType() == PredicateType::kText) {
    auto *text = static_cast<const TextPredicate *>(predicate);
    return {text->EstimateSize(is_vec_query), false};
  }
  if (predicate->GetType() == PredicateType::kNegate) {
    auto *negated = static_cast<const NegatePredicate *>(predicate);
    return EstimatePrimaryFilter(parameters, negated->GetPredicate(), !negate);
  }
  CHECK(predicate->GetType() == PredicateType::kVectorRange);
  CHECK(index_schema != nullptr) << "IndexSchema required for vector range";
  if (!negate) {
    auto *vr = static_cast<const VectorRangePredicate *>(predicate);
    auto index_result = index_schema->GetIndex(vr->GetAlias());
    if (index_result.ok()) {
      auto *vector_index =
          dynamic_cast<indexes::VectorBase *>(index_result.value().get());
      if (vector_index != nullptr && !vr->GetQueryVector().empty()) {
        return {vector_index->GetTrackedKeyCount(), true,
                vector_index->GetIndexerType() == indexes::IndexerType::kHNSW};
      }
    }
  }
  // Negated or invalid VECTOR_RANGE evaluation uses the universal fetcher.
  return {indexes::UniversalSetFetcher(index_schema).Size(), false};
}

// Builds TextIterator for text predicates. Returns pair of iterator and
// estimated size.
// or_weight_multiplier lands on this node only; children are built with 1.0f.
std::pair<std::unique_ptr<indexes::text::TextIterator>, size_t>
BuildTextIterator(const Predicate *predicate, bool negate,
                  bool require_positions, bool is_vec_query,
                  const indexes::scoring::Scorer *scorer,
                  float or_weight_multiplier = 1.0f) {
  if (predicate->GetType() == PredicateType::kComposedAnd ||
      predicate->GetType() == PredicateType::kComposedOr) {
    auto composed_predicate =
        dynamic_cast<const ComposedPredicate *>(predicate);
    auto predicate_type =
        EvaluateAsComposedPredicate(composed_predicate, negate);
    auto slop = composed_predicate->GetSlop();
    bool inorder = composed_predicate->GetInorder();
    bool child_require_positions = slop.has_value() || inorder;
    if (predicate_type == PredicateType::kComposedAnd) {
      absl::InlinedVector<std::unique_ptr<indexes::text::TextIterator>,
                          indexes::text::kProximityTermsInlineCapacity>
          iterators;
      size_t min_size = SIZE_MAX;
      for (const auto &child : composed_predicate->GetChildren()) {
        auto [iter, size] = BuildTextIterator(
            child.get(), negate, child_require_positions, is_vec_query, scorer);
        if (iter) {
          iterators.push_back(std::move(iter));
          min_size = std::min(min_size, size);
        }
      }
      // The Composed AND only has non text predicates, return null
      // to have the caller handle it.
      if (iterators.empty()) {
        return {nullptr, 0};
      }
      bool skip_positional = !child_require_positions;
      size_t total_size = min_size == SIZE_MAX ? 0 : min_size;
      return {std::make_unique<indexes::text::ProximityIterator>(
                  std::move(iterators), slop, inorder, skip_positional,
                  composed_predicate->GetWeight() * or_weight_multiplier),
              total_size};
    } else {
      absl::InlinedVector<std::unique_ptr<indexes::text::TextIterator>,
                          indexes::text::kProximityTermsInlineCapacity>
          iterators;
      size_t total_size = 0;
      bool has_non_text = false;
      for (const auto &child : composed_predicate->GetChildren()) {
        auto [iter, size] = BuildTextIterator(
            child.get(), negate, child_require_positions, is_vec_query, scorer);
        if (iter) {
          iterators.push_back(std::move(iter));
          total_size += size;
        } else {
          has_non_text = true;
        }
      }
      // If the Composed OR has any non text predicate, we cannot
      // build a text iterator.
      if (iterators.empty() || has_non_text) {
        return {nullptr, 0};
      }
      return {std::make_unique<indexes::text::OrProximityIterator>(
                  std::move(iterators),
                  composed_predicate->GetWeight() * or_weight_multiplier),
              total_size};
    }
  }
  if (predicate->GetType() == PredicateType::kText) {
    auto text_predicate = dynamic_cast<const TextPredicate *>(predicate);
    auto text_index = text_predicate->GetTextIndexSchema()->GetTextIndex();
    auto field_mask = text_predicate->GetFieldMask();
    size_t size = text_predicate->EstimateSize(is_vec_query);
    // Stamp the query-selected scorer so TermPredicate::BuildTextIterator can
    // build a scored TermIterator without a hardcoded scorer.
    text_predicate->SetScorer(scorer);
    auto result = text_predicate->BuildTextIterator(
        text_index, field_mask, require_positions, or_weight_multiplier);
    return {std::move(result), size};
  }
  if (predicate->GetType() == PredicateType::kNegate) {
    // Cannot build text iterator for negation - return null
    return {nullptr, 0};
  }
  // Numeric/Tag/VectorRange - not text predicates
  return {nullptr, 0};
}

size_t EvaluateFilterAsPrimary(
    const SearchParameters &parameters, const Predicate *predicate,
    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> &entries_fetchers,
    bool negate, float or_weight_multiplier, bool *truncated,
    size_t range_probe_limit) {
  if (truncated != nullptr) {
    *truncated = false;
  }
  const QueryOperations query_operations =
      parameters.filter_parse_results.query_operations;
  const IndexSchema *index_schema = parameters.index_schema.get();
  const bool is_vec_query = parameters.IsVectorQuery();

  // Always use universal set when query has text + negate
  if ((query_operations & QueryOperations::kContainsText) &&
      (query_operations & QueryOperations::kContainsNegate)) {
    CHECK(index_schema != nullptr) << "IndexSchema required for text+negate";
    auto universal_fetcher =
        std::make_unique<indexes::UniversalSetFetcher>(index_schema);
    size_t size = universal_fetcher->Size();
    entries_fetchers.push(std::move(universal_fetcher));
    return size;
  }

  if (predicate->GetType() == PredicateType::kComposedAnd ||
      predicate->GetType() == PredicateType::kComposedOr) {
    auto composed_predicate =
        dynamic_cast<const ComposedPredicate *>(predicate);
    auto predicate_type =
        EvaluateAsComposedPredicate(composed_predicate, negate);
    if (predicate_type == PredicateType::kComposedAnd) {
      auto [text_iter, size] = BuildTextIterator(
          composed_predicate, negate, false, is_vec_query,
          indexes::scoring::GetScorer(parameters.scorer), or_weight_multiplier);
      if (text_iter) {
        entries_fetchers.push(
            std::make_unique<indexes::text::TextIteratorFetcher>(
                std::move(text_iter), size));
        return size;
      }
      size_t min_size = SIZE_MAX;
      size_t best_child_index = SIZE_MAX;
      bool best_truncated = false;
      std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> best_fetchers;
      auto consider_child =
          [&](size_t child_index, size_t child_size, bool child_truncated,
              std::queue<std::unique_ptr<indexes::EntriesFetcherBase>>
                  child_fetchers) {
            if (min_size == SIZE_MAX || (best_truncated && !child_truncated) ||
                (best_truncated == child_truncated &&
                 (child_size < min_size || (child_size == min_size &&
                                            child_index < best_child_index)))) {
              min_size = child_size;
              best_child_index = child_index;
              best_truncated = child_truncated;
              best_fetchers = std::move(child_fetchers);
            }
          };

      // SearchRange materializes every matching vector. Defer the one child
      // subtree that can execute it while a cheap recursive estimate is
      // compared with the other AND siblings. The parser permits at most one
      // VECTOR_RANGE predicate per query.
      const Predicate *deferred_vector_range_child = nullptr;
      size_t deferred_vector_range_child_index = SIZE_MAX;
      size_t deferred_vector_range_estimate = SIZE_MAX;
      bool deferred_range_probe_is_cheap = false;
      const auto &children = composed_predicate->GetChildren();
      for (size_t child_index = 0; child_index < children.size();
           ++child_index) {
        const auto &child = children[child_index];
        if (parameters.has_vector_range &&
            MayExecuteVectorRange(child.get(), negate)) {
          auto estimate =
              EstimatePrimaryFilter(parameters, child.get(), negate);
          if (estimate.executes_vector_range) {
            deferred_vector_range_child = child.get();
            deferred_vector_range_child_index = child_index;
            deferred_vector_range_estimate = estimate.size;
            deferred_range_probe_is_cheap = estimate.range_probe_is_cheap;
            continue;
          }
        }
        std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> child_fetchers;
        bool child_truncated = false;
        size_t child_size = EvaluateFilterAsPrimary(
            parameters, child.get(), child_fetchers, negate,
            or_weight_multiplier, &child_truncated, range_probe_limit);
        consider_child(child_index, child_size, child_truncated,
                       std::move(child_fetchers));
      }
      if (deferred_vector_range_child != nullptr) {
        // The estimate is an upper bound: a small radius can match far fewer
        // keys than the field holds. When it cannot rule the range out, run it
        // in full. Otherwise, for HNSW, probe it capped at the best complete
        // sibling's size: the walk stops once it has more matches than that
        // sibling, so a broad radius costs little and a narrow one can still
        // win. A FLAT scan costs a distance per vector either way, more than
        // checking the sibling, so it is skipped.
        const bool run_in_full = min_size == SIZE_MAX || best_truncated ||
                                 deferred_vector_range_estimate <= min_size;
        // An empty sibling already decides the AND.
        if (run_in_full || (deferred_range_probe_is_cheap && min_size > 0)) {
          const size_t child_limit =
              run_in_full ? range_probe_limit
                          : std::min(range_probe_limit, min_size);
          std::queue<std::unique_ptr<indexes::EntriesFetcherBase>>
              child_fetchers;
          bool child_truncated = false;
          size_t child_size = EvaluateFilterAsPrimary(
              parameters, deferred_vector_range_child, child_fetchers, negate,
              or_weight_multiplier, &child_truncated, child_limit);
          consider_child(deferred_vector_range_child_index, child_size,
                         child_truncated, std::move(child_fetchers));
        }
      }
      if (truncated != nullptr) {
        *truncated = best_truncated;
      }
      AppendQueue(entries_fetchers, best_fetchers);
      return min_size;
    } else {
      // Per-child fetchers union the OR by concatenation + dedup and the drain
      // loop sums the branch scores, so the group weight rides down instead of
      // onto a composite iterator.
      const float child_multiplier =
          or_weight_multiplier * composed_predicate->GetWeight();
      size_t total_size = 0;
      bool any_child_truncated = false;
      for (const auto &child : composed_predicate->GetChildren()) {
        std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> child_fetchers;
        bool child_truncated = false;
        size_t child_size = EvaluateFilterAsPrimary(
            parameters, child.get(), child_fetchers, negate, child_multiplier,
            &child_truncated, range_probe_limit);
        AppendQueue(entries_fetchers, child_fetchers);
        total_size += child_size;
        any_child_truncated |= child_truncated;
      }
      if (truncated != nullptr) {
        *truncated = any_child_truncated;
      }
      return total_size;
    }
  }
  if (predicate->GetType() == PredicateType::kTag) {
    auto tag_predicate = dynamic_cast<const TagPredicate *>(predicate);
    auto fetcher = tag_predicate->GetIndex()->Search(*tag_predicate, negate);
    size_t size = fetcher->Size();
    entries_fetchers.push(std::move(fetcher));
    return size;
  }
  if (predicate->GetType() == PredicateType::kNumeric) {
    auto numeric_predicate = dynamic_cast<const NumericPredicate *>(predicate);
    auto fetcher =
        numeric_predicate->GetIndex()->Search(*numeric_predicate, negate);
    size_t size = fetcher->Size();
    entries_fetchers.push(std::move(fetcher));
    return size;
  }
  if (predicate->GetType() == PredicateType::kText) {
    auto text_predicate = dynamic_cast<const TextPredicate *>(predicate);
    size_t size = text_predicate->EstimateSize(is_vec_query);
    auto fetcher = std::make_unique<indexes::Text::EntriesFetcher>(
        size, text_predicate->GetTextIndexSchema()->GetTextIndex(),
        text_predicate->GetFieldMask(), false, or_weight_multiplier);
    fetcher->predicate_ = text_predicate;
    // Stamp the query-selected scorer so the TermIterator built lazily in
    // EntriesFetcher::Begin() is scored (not the unscored stub).
    text_predicate->SetScorer(indexes::scoring::GetScorer(parameters.scorer));
    entries_fetchers.push(std::move(fetcher));
    return size;
  }
  if (predicate->GetType() == PredicateType::kNegate) {
    auto negate_predicate = dynamic_cast<const NegatePredicate *>(predicate);
    size_t result = EvaluateFilterAsPrimary(
        parameters, negate_predicate->GetPredicate(), entries_fetchers, !negate,
        or_weight_multiplier, truncated, range_probe_limit);
    return result;
  }
  if (predicate->GetType() == PredicateType::kVectorRange) {
    // Only reached for compound queries, the single-VR fast path in
    // SearchVectorRangeQuery() bypasses EvaluateFilterAsPrimary entirely.
    // Non-negated: use SearchRange for a tight candidate set.
    // Negated: fall through to universal set (need keys outside the radius).
    auto *vr_pred = dynamic_cast<const VectorRangePredicate *>(predicate);
    CHECK(vr_pred != nullptr);
    CHECK(parameters.index_schema != nullptr)
        << "IndexSchema required for vector range";
    if (!negate) {
      auto index_result =
          parameters.index_schema->GetIndex(vr_pred->GetAlias());
      if (index_result.ok()) {
        auto *vector_index =
            dynamic_cast<indexes::VectorBase *>(index_result.value().get());
        if (vector_index != nullptr && !vr_pred->GetQueryVector().empty()) {
          indexes::RangeQuery range{
              .radius = static_cast<float>(vr_pred->GetRadius()),
              .epsilon = vr_pred->GetSearchEpsilon(),
              .ef_runtime = vr_pred->GetEfRuntime()};
          if (range_probe_limit != SIZE_MAX) {
            range.probe_limit = range_probe_limit;
          }
          auto range_result = vector_index->SearchRange(
              vr_pred->GetQueryVector(), range, parameters.cancellation_token);
          if (range_result.ok()) {
            RecordVectorRangeFallback(range_result->fallback);
            if (truncated != nullptr) {
              *truncated = range_result->truncated;
            }
            auto fetcher = std::make_unique<VectorRangeFetcher>(
                std::move(range_result->neighbors));
            size_t size = fetcher->Size();
            entries_fetchers.push(std::move(fetcher));
            return size;
          }
        }
      }
    }
    // Fallback: negation, or if index lookup / SearchRange fails.
    // Use universal set so the predicate evaluator checks every key.
    auto universal_fetcher = std::make_unique<indexes::UniversalSetFetcher>(
        parameters.index_schema.get());
    size_t size = universal_fetcher->Size();
    entries_fetchers.push(std::move(universal_fetcher));
    return size;
  }
  CHECK(false);
}

struct PrefilteredKey {
  std::string key;
  float distance;
};

void EvaluatePrefilteredKeys(
    const SearchParameters &parameters,
    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> &entries_fetchers,
    absl::AnyInvocable<bool(const InternedStringPtr &,
                            absl::flat_hash_set<const char *> &)>
        appender,
    size_t max_keys, bool stop_on_fetch_limit, query::QueryContext &query_ctx) {
  // If there was a union operation, we need to handle deduplication.
  // This implementation skips deduplication (flat_hash_set usage) if not needed
  // for performance.
  bool needs_dedup =
      NeedsDeduplication(parameters.filter_parse_results.query_operations);
  absl::flat_hash_set<const char *> result_keys;
  if (needs_dedup) {
    result_keys.reserve(max_keys);
  }
  // Skip per-key predicate re-evaluation when the query is fully solved by the
  // entries fetchers and only yields valid keys. The non-vector path only
  // reaches here for unsolved queries but this check benefits the hybrid
  // pre-filter path. Note we don't score during this drain on purpose because
  // the vast majority of keys are expected to be filtered out or miss the
  // final KNN top-k.
  const bool requires_prefilter_evaluation =
      IsUnsolvedQuery(parameters.filter_parse_results.query_operations,
                      parameters.filter_parse_results.is_match_all);
  indexes::PrefilterEvaluator key_evaluator(
      query_ctx, parameters.filter_parse_results.query_operations,
      *parameters.index_schema, /*source_resolves_text=*/true);
  while (!entries_fetchers.empty()) {
    auto fetcher = std::move(entries_fetchers.front());
    entries_fetchers.pop();
    auto iterator = fetcher->Begin();
    while (!iterator->Done()) {
      if (parameters.cancellation_token.IsCancelled()) {
        return;
      }
      const auto &key = **iterator;
      // 1. Skip if already processed (only if dedup is needed)
      if (needs_dedup && result_keys.contains(key->Str().data())) {
        iterator->Next();
        continue;
      }
      // 2. Skip keys not in the INKEYS set (when specified).
      if (parameters.inkeys.has_value() &&
          !parameters.inkeys->contains(key->Str())) {
        iterator->Next();
        continue;
      }
      bool matched = true;
      if (requires_prefilter_evaluation) {
        BACKGROUND_PAUSEPOINT("search_prefilter_eval");
        // 3. Evaluate predicate
        matched = key_evaluator.Evaluate(
            *parameters.filter_parse_results.root_predicate, key);
      }
      if (matched) {
        bool result = appender(key, result_keys);
        if (needs_dedup && result) {
          result_keys.insert(key->Str().data());
        }
        // For non-vector queries that exceed the fetch limit, return early
        if (stop_on_fetch_limit && !result) {
          return;
        }
      }
      iterator->Next();
    }
  }
}

std::priority_queue<std::pair<float, hnswlib::labeltype>>
CalcBestMatchingPrefilteredKeys(
    const SearchParameters &parameters,
    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> &entries_fetchers,
    indexes::VectorBase *vector_index, size_t qualified_entries,
    query::QueryContext &query_ctx) {
  std::priority_queue<std::pair<float, hnswlib::labeltype>> results;
  float query_magnitude = indexes::kDefaultMagnitude;
  if (vector_index->GetNormalize()) {
    query_magnitude = indexes::CalcReciprocalMagnitude(
        parameters.query, vector_index->GetVectorDataType());
  }
  auto results_appender =
      [&results, &parameters, vector_index, query_magnitude](
          const InternedStringPtr &key,
          absl::flat_hash_set<const char *> &top_keys) -> bool {
    return vector_index->AddPrefilteredKey(parameters.query, query_magnitude,
                                           key, parameters.k, results,
                                           top_keys);
  };
  EvaluatePrefilteredKeys(parameters, entries_fetchers,
                          std::move(results_appender), qualified_entries,
                          /*stop_on_fetch_limit=*/false, query_ctx);
  return results;
}

// For pure-vector queries with INKEYS: compute K nearest within the set,
// not the global top-K filtered by INKEYS (which silently drops in-set docs
// outside the global top-K).
std::priority_queue<std::pair<float, hnswlib::labeltype>>
CalcBestMatchingInkeys(const SearchParameters &parameters,
                       indexes::VectorBase *vector_index) {
  std::priority_queue<std::pair<float, hnswlib::labeltype>> results;
  CHECK(parameters.inkeys.has_value());
  float query_magnitude = indexes::kDefaultMagnitude;
  if (vector_index->GetNormalize()) {
    query_magnitude = indexes::CalcReciprocalMagnitude(
        parameters.query, vector_index->GetVectorDataType());
  }
  // Passed for API compatibility with AddPrefilteredKey, dedup is a no-op here
  // since INKEYS are already unique (flat_hash_set, iterated once).
  absl::flat_hash_set<const char *> top_keys;
  for (const auto &key_str : *parameters.inkeys) {
    if (parameters.cancellation_token.IsCancelled()) {
      break;
    }
    InternedStringPtr key = StringInternStore::Intern(key_str);
    vector_index->AddPrefilteredKey(parameters.query, query_magnitude, key,
                                    parameters.k, results, top_keys);
  }
  return results;
}

SortByKey::SortByKey(const IndexSchema &schema,
                     absl::string_view sortby_alias) {
  if (schema.GetAttributeDataType().ToProto() ==
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_JSON) {
    lookup_key = std::string(sortby_alias);
  } else {
    auto resolved = schema.GetIdentifier(sortby_alias);
    // A non-attribute name (KNN score, VR distance) is never read from the map.
    lookup_key =
        resolved.ok() ? *std::move(resolved) : std::string(sortby_alias);
  }
}

void RefileAliasSortByValue(RecordsMap &contents, absl::string_view lookup_key,
                            absl::string_view alias) {
  if (contents.contains(lookup_key)) {
    return;
  }
  auto alias_it = contents.find(alias);
  if (alias_it == contents.end()) {
    return;
  }
  // Copied, not retained: the coordinator runs this off the main thread.
  auto owned_key = vmsdk::MakeUniqueValkeyString(lookup_key);
  auto key_view = vmsdk::ToStringView(owned_key.get());
  contents.emplace(
      key_view,
      RecordsMapValue(std::move(owned_key),
                      vmsdk::MakeUniqueValkeyString(
                          vmsdk::ToStringView(alias_it->second.value.get()))));
}

std::optional<std::string> OldShardSortByRefileKey(
    const SearchParameters &parameters) {
  if (!parameters.sortby_parameter.has_value() || parameters.all_content) {
    return std::nullopt;
  }
  // JSON uses the alias on every version.
  SortByKey key(*parameters.index_schema, parameters.sortby_parameter->field);
  if (key.lookup_key == parameters.sortby_parameter->field) {
    return std::nullopt;
  }
  for (const auto &attribute : parameters.return_attributes) {
    const auto identifier = vmsdk::ToStringView(attribute.identifier.get());
    // Fetched by the shard itself, so absent means not in the key.
    if (identifier == key.lookup_key) {
      return std::nullopt;
    }
    // The alias entry may be that returned field's value, not the sort value.
    if (identifier == parameters.sortby_parameter->field) {
      return std::nullopt;
    }
  }
  return std::move(key.lookup_key);
}

namespace {

// Whether the KNN index pre-fill must give each row its SORTBY value.
bool KnnPrefillNeedsSortKey(const SearchParameters &parameters) {
  if (parameters.IsNonVectorQuery() || parameters.no_content ||
      parameters.all_content || parameters.return_attributes.empty() ||
      !parameters.sortby_parameter.has_value()) {
    return false;
  }
  // An older coordinator cannot read this value, and under the alias it could
  // take another RETURN attribute's slot.
  if (!parameters.sortby_by_lookup_key) {
    return false;
  }
  // Sorted from Neighbor::distance, not from attribute_contents.
  const std::string &field = parameters.sortby_parameter->field;
  if ((parameters.score_as &&
       field == vmsdk::ToStringView(parameters.score_as.get())) ||
      field == GetVrScoreFieldName(parameters)) {
    return false;
  }
  return true;
}

}  // namespace

// Adds requested attributes available in the indexes; leaves sparse blobs and
// other uncached content for the main-thread HASH/JSON fetch.
absl::StatusOr<std::vector<indexes::Neighbor>> MaybeAddIndexedContent(
    absl::StatusOr<std::vector<indexes::Neighbor>> results,
    const SearchParameters &parameters) {
  if (!results.ok()) {
    return results;
  }
  // `all_content` cannot be served from the indexes: the whole record is every
  // field for a HASH and the `$` root document for JSON, and neither is
  // reconstructible from the indexed attributes alone. Serving the named
  // subset here would populate attribute_contents and make the main-thread
  // fetch skip the neighbor entirely, dropping the rest of the record.
  if (parameters.no_content || parameters.all_content ||
      parameters.return_attributes.empty()) {
    return results;
  }
  struct AttributeInfo {
    absl::string_view identifier;
    indexes::IndexBase *index;
    // When the index has no value for the row, the key has none it accepted
    // either, and reading it would only change how RETURN numbers print.
    bool sort_only{false};
  };
  std::vector<AttributeInfo> attributes;
  std::optional<SortByKey> sortby_key;
  if (KnnPrefillNeedsSortKey(parameters)) {
    const std::string &sortby_field = parameters.sortby_parameter->field;
    sortby_key.emplace(*parameters.index_schema, sortby_field);
    auto index = parameters.index_schema->GetIndex(sortby_field);
    // The parser and the shard's fingerprint check make this unreachable.
    DCHECK(index.ok()) << index.status();
    if (!index.ok()) {
      return results;
    }
    // A row keeps one entry per field, from the first RETURN attribute on it.
    auto first_on_field = std::find_if(
        parameters.return_attributes.begin(),
        parameters.return_attributes.end(), [&](const ReturnAttribute &attr) {
          return attr.identifier.get() &&
                 vmsdk::ToStringView(attr.identifier.get()) ==
                     sortby_key->lookup_key;
        });
    if (first_on_field == parameters.return_attributes.end()) {
      attributes.push_back(AttributeInfo{.identifier = sortby_key->lookup_key,
                                         .index = index.value().get(),
                                         .sort_only = true});
    } else if (first_on_field->attribute_alias.get()) {
      auto returned_index = parameters.index_schema->GetIndex(
          vmsdk::ToStringView(first_on_field->attribute_alias.get()));
      const auto sort_type = index.value()->GetIndexerType();
      // Another index on the same field, a NUMERIC for a TAG sort say, keeps
      // different text than the sort attribute's own.
      if (!returned_index.ok() ||
          returned_index.value()->GetIndexerType() != sort_type) {
        return results;
      }
    }
  }
  for (auto &attribute : parameters.return_attributes) {
    if (!attribute.attribute_alias.get()) {
      // Any attribute that is not indexed will result in all attributes being
      // fetched from the main thread for consistency.
      return results;
    }
    auto index = parameters.index_schema->GetIndex(
        vmsdk::ToStringView(attribute.attribute_alias.get()));
    if (!index.ok()) {
      return results;
    }
    attributes.push_back(AttributeInfo{
        .identifier = vmsdk::ToStringView(attribute.identifier.get()),
        .index = index.value().get()});
  }
  for (auto &neighbor : *results) {
    if (neighbor.attribute_contents.has_value()) {
      continue;
    }
    neighbor.attribute_contents = RecordsMap();
    bool any_value_missing = false;
    for (auto &attribute_info : attributes) {
      vmsdk::UniqueValkeyString attribute_value = nullptr;
      switch (attribute_info.index->GetIndexerType()) {
        case indexes::IndexerType::kTag: {
          auto tag_index = dynamic_cast<indexes::Tag *>(attribute_info.index);
          auto tag_value_ptr = tag_index->GetRawValue(neighbor.external_id);
          if (tag_value_ptr) {
            attribute_value = vmsdk::MakeUniqueValkeyString(*tag_value_ptr);
          }
          break;
        }
        case indexes::IndexerType::kNumeric: {
          auto *numeric_index =
              dynamic_cast<indexes::Numeric *>(attribute_info.index);
          const auto *numeric = numeric_index->GetValue(neighbor.external_id);
          if (numeric != nullptr) {
            attribute_value =
                vmsdk::MakeUniqueValkeyString(expr::FormatDouble(*numeric));
          }
          break;
        }
        case indexes::IndexerType::kVector:
        case indexes::IndexerType::kHNSW:
        case indexes::IndexerType::kFlat: {
          const auto attribute_data_type =
              parameters.index_schema->GetAttributeDataType().ToProto();
          if (attribute_data_type ==
              data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_JSON) {
            // RediSearch materializes a JSON vector attribute from the
            // document, so the caller gets back exactly what they stored. The
            // index only holds a copy converted to the attribute's storage
            // type, which for FLOAT16/BFLOAT16 is lossy -- serving it here
            // would answer a different question than RediSearch does. Fall
            // through to the main-thread key fetch, the same way a text
            // attribute does.
            any_value_missing = true;
            break;
          }
          // Serving the indexed copy is only correct when it is byte-identical
          // to what the caller stored, which holds for HASH alone: there the
          // stored bytes are the blob the caller supplied. Assert rather than
          // assume, so a third attribute data type cannot silently inherit the
          // HASH path and start handing back a converted vector.
          CHECK(attribute_data_type ==
                data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH)
              << "Unsupported attribute data type for vector content "
                 "materialization: "
              << static_cast<int>(attribute_data_type);
          const auto *vector_index =
              dynamic_cast<const indexes::VectorBase *>(attribute_info.index);
          auto vector =
              vector_index->GetVectorDuringSearch(neighbor.external_id);
          if (vector.ok()) {
            attribute_value =
                vmsdk::UniqueValkeyString(ValkeyModule_CreateString(
                    nullptr, vector->data(), vector->size()));
          } else {
            VMSDK_LOG_EVERY_N_SEC(WARNING, nullptr, 1)
                << "Failed to get vector value during fetching through index "
                   "contents: "
                << vector.status();
          }
          break;
        }
        case indexes::IndexerType::kSparse:
        case indexes::IndexerType::kText: {
          // Text indexes don't store retrievable raw values
          any_value_missing = true;
          break;
        }
        default:
          CHECK(false) << "Unsupported indexer type: "
                       << (int)attribute_info.index->GetIndexerType();
      }

      if (attribute_value != nullptr) {
        auto identifier =
            vmsdk::MakeUniqueValkeyString(attribute_info.identifier);
        auto identifier_view = vmsdk::ToStringView(identifier.get());
        neighbor.attribute_contents->emplace(
            identifier_view,
            RecordsMapValue(std::move(identifier), std::move(attribute_value)));
      } else if (!attribute_info.sort_only) {
        // Mark this neighbor as needing content retrieval via the main thread
        // (e.g. the attribute value may exist but not be indexed due to type
        // mismatch).
        any_value_missing = true;
        break;
      }
    }
    if (any_value_missing) {
      neighbor.attribute_contents = std::nullopt;
    }
  }
  return results;
}

// Forward declaration: defined below, near CountVectorRangePredicates. Applies
// fn to every VectorRangePredicate node in the tree (DFS).
static absl::Status ForEachVectorRangePredicate(
    Predicate *predicate,
    absl::FunctionRef<absl::Status(VectorRangePredicate *)> fn);

// Handle Vector Range queries (no KNN). When the VectorRange predicate is the
// whole query, delegates to the vector index's SearchRange (see
// VectorHNSW::SearchRange and VectorFlat::SearchRange). Otherwise the predicate
// tree is evaluated per key over the entries fetched for it.
absl::StatusOr<std::vector<indexes::Neighbor>> SearchVectorRangeQuery(
    const SearchParameters &parameters, QueryContext &query_ctx) {
  // The type check is not redundant with has_vector_range: a negated VR
  // query has has_vector_range == true but root->GetType() == kNegate.
  if (!parameters.inkeys.has_value() && parameters.has_vector_range &&
      parameters.filter_parse_results.root_predicate != nullptr &&
      parameters.filter_parse_results.root_predicate->GetType() ==
          PredicateType::kVectorRange) {
    const auto *vr_pred = static_cast<const VectorRangePredicate *>(
        parameters.filter_parse_results.root_predicate.get());
    auto index_result = parameters.index_schema->GetIndex(vr_pred->GetAlias());
    if (index_result.ok()) {
      auto *vector_index =
          dynamic_cast<indexes::VectorBase *>(index_result.value().get());
      if (vector_index != nullptr) {
        const indexes::RangeQuery range{
            .radius = static_cast<float>(vr_pred->GetRadius()),
            .epsilon = vr_pred->GetSearchEpsilon(),
            .ef_runtime = vr_pred->GetEfRuntime()};
        VMSDK_ASSIGN_OR_RETURN(
            auto range_result,
            vector_index->SearchRange(vr_pred->GetQueryVector(), range,
                                      parameters.cancellation_token));
        RecordVectorRangeFallback(range_result.fallback);
        if (range_result.truncated) {
          vector_range_results_fetched_limited_count.Increment();
        }
        // Key order keeps SORTBY ties and FT.AGGREGATE working sets
        // deterministic regardless of scan order.
        std::sort(range_result.neighbors.begin(), range_result.neighbors.end(),
                  [](const indexes::Neighbor &a, const indexes::Neighbor &b) {
                    return a.external_id->Str() < b.external_id->Str();
                  });
        return std::move(range_result.neighbors);
      }
    }
  }

  // Non-fast-path queries evaluate the full predicate tree per candidate.
  // INKEYS is already the smallest complete source for a query restricted to
  // that set, so do not traverse HNSW or broad sibling fetchers first.
  std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> entries_fetchers;
  size_t qualified_entries = 0;
  bool child_truncated = false;
  const bool direct_inkeys = parameters.inkeys.has_value();
  if (direct_inkeys) {
    auto inkeys_fetcher = std::make_unique<InkeysFetcher>(*parameters.inkeys);
    qualified_entries = inkeys_fetcher->Size();
    entries_fetchers.push(std::move(inkeys_fetcher));
  } else if (parameters.filter_parse_results.is_match_all) {
    auto universal_fetcher = std::make_unique<indexes::UniversalSetFetcher>(
        parameters.index_schema.get());
    qualified_entries = universal_fetcher->Size();
    entries_fetchers.push(std::move(universal_fetcher));
  } else {
    qualified_entries = EvaluateFilterAsPrimary(
        parameters, parameters.filter_parse_results.root_predicate.get(),
        entries_fetchers, false, /*or_weight_multiplier=*/1.0f,
        &child_truncated);
  }

  const size_t max_results = static_cast<size_t>(
      options::GetMaxNonVectorSearchResultsFetched().GetValue());
  std::vector<indexes::Neighbor> neighbors;
  neighbors.reserve(
      std::min({qualified_entries, kInitialNeighborReserveSize, max_results}));
  bool final_truncated = false;
  bool cancelled = false;

  // Deduplication setup
  bool needs_dedup =
      NeedsDeduplication(parameters.filter_parse_results.query_operations);
  absl::flat_hash_set<const char *> result_keys;
  if (needs_dedup) {
    result_keys.reserve(std::min(
        {qualified_entries, kInitialNeighborReserveSize, max_results}));
  }

  // TODO: this drain duplicates EvaluatePrefilteredKeys; it exists only
  // because the appender there cannot see the EvaluationResult the VR distance
  // rides on. Fold it in when the drain loops are unified.
  indexes::PrefilterEvaluator key_evaluator(
      query_ctx, parameters.filter_parse_results.query_operations,
      *parameters.index_schema,
      /*source_resolves_text=*/!direct_inkeys);

  // Resolve the single VR predicate and index once. In a compound OR, an
  // EvaluateFull short-circuit on any non-VR child (text, tag, or numeric)
  // leaves a matched doc without its VR distance (HasVrScore() == false) even
  // when it lies within the radius; Redisearch yields the distance regardless
  // of which branch matched, so recompute it per key below. The recompute only
  // runs when HasVrScore() is false, so gating on has_vector_range is cheap.
  const VectorRangePredicate *vr_predicate =
      GetVectorRangePredicate(parameters);
  indexes::VectorBase *vr_vector_index = nullptr;
  if (vr_predicate != nullptr) {
    auto index_result =
        parameters.index_schema->GetIndex(vr_predicate->GetAlias());
    if (index_result.ok()) {
      vr_vector_index =
          dynamic_cast<indexes::VectorBase *>(index_result.value().get());
    }
  }

  while (!entries_fetchers.empty()) {
    auto fetcher = std::move(entries_fetchers.front());
    entries_fetchers.pop();
    auto iterator = fetcher->Begin();
    while (!iterator->Done()) {
      const auto &key = **iterator;
      // INKEYS is fanned to every shard, so direct candidates include keys
      // that do not belong to this local index. Exclude them before evaluating
      // negation, which would otherwise turn a missing VECTOR_RANGE value into
      // a match and later violate the Neighbor membership invariant.
      if (direct_inkeys &&
          !parameters.index_schema->GetIndexKeyInfo().contains(key)) {
        iterator->Next();
        if (parameters.cancellation_token.IsCancelled()) {
          cancelled = true;
          break;
        }
        continue;
      }
      // Keys outside INKEYS are skipped before they can take a slot under the
      // cap, as in EvaluatePrefilteredKeys.
      if ((needs_dedup && result_keys.contains(key->Str().data())) ||
          (parameters.inkeys.has_value() &&
           !parameters.inkeys->contains(key->Str()))) {
        iterator->Next();
        if (parameters.cancellation_token.IsCancelled()) {
          cancelled = true;
          break;
        }
        continue;
      }
      BACKGROUND_PAUSEPOINT("search_prefilter_eval");
      auto eval_result = key_evaluator.EvaluateFull(
          *parameters.filter_parse_results.root_predicate, key);
      if (eval_result.matches) {
        if (neighbors.size() >= max_results) {
          final_truncated = true;
          break;
        }
        // Single-VR model: EvaluateFull propagates the matched VectorRange
        // distance up through AND/OR composition, so write it straight into
        // Neighbor::distance. When the match came through a non-VR OR branch
        // (e.g. the text child in "@body:world | @v:[VECTOR_RANGE ...]"), the
        // VR child was never evaluated, so recompute the distance directly for
        // this key: Redisearch yields the distance for every returned doc that
        // lies within the radius, regardless of which branch matched. A key
        // that is outside the radius (or not tracked in the vector index) has
        // no VR distance: mark has_vr_distance=false so it sorts after all
        // genuine VR matches and carries no yielded distance, matching a
        // text-only match with no vdist. The +inf sentinel in the float is the
        // cross-shard marker (fanout.cc); other readers use has_vr_distance.
        float distance;
        bool has_vr_distance = true;
        if (eval_result.HasVrScore()) {
          distance = eval_result.vr_distance;
        } else if (vr_vector_index != nullptr) {
          auto within = vr_vector_index->IsWithinVectorRange(
              key, vr_predicate->GetQueryVector(),
              static_cast<float>(vr_predicate->GetRadius()));
          if (within.ok() && within->has_value()) {
            distance = within->value();
          } else {
            distance = indexes::scoring::PositiveInf();
            has_vr_distance = false;
          }
        } else {
          distance = indexes::scoring::PositiveInf();
          has_vr_distance = false;
        }
        neighbors.emplace_back(key, distance);
        neighbors.back().has_vr_distance = has_vr_distance;
        if (needs_dedup) {
          result_keys.insert(key->Str().data());
        }
      }
      iterator->Next();
      if (parameters.cancellation_token.IsCancelled()) {
        cancelled = true;
        break;
      }
    }
    if (cancelled || final_truncated) {
      break;
    }
  }

  if (child_truncated || final_truncated) {
    vector_range_results_fetched_limited_count.Increment();
  }

  // Key order keeps SORTBY ties and FT.AGGREGATE working sets deterministic
  // regardless of scan order.
  std::sort(neighbors.begin(), neighbors.end(),
            [](const indexes::Neighbor &a, const indexes::Neighbor &b) {
              return a.external_id->Str() < b.external_id->Str();
            });

  return neighbors;
}

// Final guard before a score reaches Neighbor.score.
// IsNaN (not std::isnan) because the build uses -ffast-math.
float SanitizeScore(float score) {
  return indexes::scoring::IsNaN(score) ? 0.0f : score;
}

// Per-document scoring state around the query-scoped context.
struct ScoreContext {
  QueryContext &query_ctx;
  // Main thread only: the fetched record, which supplies tag membership.
  const RecordsMap *records = nullptr;

  // The current document's own tree, fetched on the first expansion leaf that
  // misses its representative and reused by the rest of that document's walk.
  struct PerKeyIndex {
    InternedStringPtr key;
    const indexes::text::TextIndex *index = nullptr;
    bool fetched = false;
  };
  PerKeyIndex per_key;

  void BeginDocument() { per_key = {}; }
  const indexes::text::TextIndex *PerKeyTextIndex(
      BorrowedInternedStringPtr key) {
    if (!per_key.fetched) {
      per_key.fetched = true;
      per_key.key = key.Materialize();
      per_key.index = query_ctx.PerKeyTextIndex(per_key.key);
    }
    return per_key.index;
  }
};

std::optional<float> ScoreNode(const Predicate *predicate,
                               BorrowedInternedStringPtr key,
                               ScoreContext &score_ctx) {
  CHECK(predicate != nullptr);

  switch (predicate->GetType()) {
    case PredicateType::kComposedAnd: {
      auto composed = static_cast<const ComposedPredicate *>(predicate);
      float sum = 0.0f;
      for (const auto &child : composed->GetChildren()) {
        auto child_score = ScoreNode(child.get(), key, score_ctx);
        // AND: every child must match, otherwise the document does not match
        // this group and contributes nothing from it.
        if (!child_score) return std::nullopt;
        sum += *child_score;
      }
      return predicate->GetWeight() * sum;
    }
    case PredicateType::kComposedOr: {
      auto composed = static_cast<const ComposedPredicate *>(predicate);
      float sum = 0.0f;
      bool matched = false;
      for (const auto &child : composed->GetChildren()) {
        auto child_score = ScoreNode(child.get(), key, score_ctx);
        // OR: any matching child contributes; non-matching children are
        // skipped.
        if (child_score) {
          matched = true;
          sum += *child_score;
        }
      }
      if (!matched) return std::nullopt;
      return predicate->GetWeight() * sum;
    }
    case PredicateType::kText: {
      ResolvedLeaf &resolved = score_ctx.query_ctx.GetOrResolve(predicate);
      // Expansion leaf: ONE matched word's BM25, never the sum. The field gate
      // matters on both routes: without it a word the doc carries only in
      // another field would supply the idf and tf.
      if (auto *expansion = std::get_if<ExpansionLeaf>(&resolved)) {
        if (expansion->representative) {
          if (auto entry =
                  score_ctx.query_ctx.Probe(expansion->representative->term,
                                            key, expansion->field_mask)) {
            return score_ctx.query_ctx.ScoreLeaf(
                {.idf = expansion->representative->idf,
                 .term_frequency = entry->doc_stats.tf,
                 .doc_len = entry->doc_stats.doc_len,
                 .leaf_weight = predicate->GetWeight()});
          }
        }
        // The document passed the filter, so it carries some other matched
        // term: find one in the document's own tree rather than scoring 0.
        const auto *per_key_index = score_ctx.PerKeyTextIndex(key);
        if (per_key_index == nullptr) return std::nullopt;
        auto match = score_ctx.query_ctx.FindExpansionMatch(
            *expansion, *static_cast<const ExpansionPredicate *>(predicate),
            *per_key_index, score_ctx.per_key.key);
        if (!match) return std::nullopt;
        return score_ctx.query_ctx.ScoreLeaf(
            {.idf = match->idf,
             .term_frequency = match->entry.doc_stats.tf,
             .doc_len = match->entry.doc_stats.doc_len,
             .leaf_weight = predicate->GetWeight()});
      }

      const auto &leaf = std::get<TermLeaf>(resolved);
      if (leaf.groups.empty()) return std::nullopt;

      // Term leaf: one BM25 term per group, summed. The document matches if
      // any group has it in a queried field. doc_len rides on the posting
      // entry, so the probe that yields tf yields it too.
      float total = 0.0f;
      bool matched = false;
      uint32_t doc_len = 0;
      for (const TermGroup &group : leaf.groups) {
        uint32_t tf = 0;
        for (const auto &word : group.words) {
          if (auto entry =
                  score_ctx.query_ctx.Probe(word, key, group.field_mask)) {
            tf += entry->doc_stats.tf;
            doc_len = entry->doc_stats.doc_len;
          }
        }
        if (tf == 0) continue;
        matched = true;
        total += score_ctx.query_ctx.ScoreLeaf(
            {.idf = group.idf,
             .term_frequency = tf,
             .doc_len = doc_len,
             .leaf_weight = predicate->GetWeight()});
      }
      return matched ? std::optional<float>(total) : std::nullopt;
    }
    // A numeric range match is a filter, never a ranker: it carries no IDF, no
    // term frequency, and no doc-length component, so under BM25STD it
    // contributes nothing (Redis reports "Irrelevant token -> score is 0").
    // Returning 0 leaves ordering unchanged whether or not a numeric clause is
    // present — a numeric candidate only reaches here because the pre-filter
    // admitted it, so there is no nullopt (non-match) path.
    case PredicateType::kNumeric:
      return 0.0f;
    // A tag value is scored as a BM25 term with F ≡ 1 (term frequency is not
    // counted): IDF over the per-tag-value document count, normalized by the
    // document's TEXT length, honoring $weight. A union (`{red|blue}`) sums the
    // terms for every matched value the document carries. Doc-length inputs
    // come from the index's TEXT field; on a text-less index avg_doc_len is 0
    // and ScoreLeaf returns 0 (a well-defined score, not Redis's nan).
    case PredicateType::kTag: {
      const auto &leaf =
          std::get<TagLeaf>(score_ctx.query_ctx.GetOrResolve(predicate));
      if (leaf.tag_values.empty() && leaf.tag_prefixes.empty()) return 0.0f;
      const auto *tag_pred = static_cast<const TagPredicate *>(predicate);
      const indexes::Tag *tag_index = tag_pred->GetIndex();

      const uint32_t doc_len = score_ctx.query_ctx.DocLen(key);

      // Membership from the bag in the read phase, from the fetched record's
      // tags on the main thread (TagLeaf::Value).
      std::optional<absl::flat_hash_set<absl::string_view>> doc_tags;
      if (score_ctx.records != nullptr) {
        doc_tags = ReadRecordTags(*score_ctx.records, *tag_pred);
        if (!doc_tags) return 0.0f;
      }
      const bool case_sensitive = tag_index->IsCaseSensitive();
      auto carries = [&](const TagLeaf::Value &value) {
        if (!doc_tags) return value.bag->contains(key);
        for (absl::string_view tag : *doc_tags) {
          if (case_sensitive ? tag == value.value
                             : absl::EqualsIgnoreCase(tag, value.value)) {
            return true;
          }
        }
        return false;
      };

      // Sum the BM25 term (F ≡ 1) for each resolved value the document carries.
      // An untracked key is in no bag and scores 0.
      float sum = 0.0f;
      for (const auto &value : leaf.tag_values) {
        if (!carries(value)) continue;
        sum += score_ctx.query_ctx.ScoreLeaf(
            {.idf = value.idf,
             .term_frequency = 1,
             .doc_len = doc_len,
             .leaf_weight = predicate->GetWeight()});
      }
      // Each prefix contributes ONE matched value (the doc's first), never the
      // sum; a union still sums.
      for (absl::string_view prefix : leaf.tag_prefixes) {
        const size_t dt =
            score_ctx.query_ctx.TagPrefixDocCount(*tag_index, prefix, key);
        if (dt == 0) continue;
        sum += score_ctx.query_ctx.ScoreLeaf(
            {.idf = score_ctx.query_ctx.Idf(dt),
             .term_frequency = 1,
             .doc_len = doc_len,
             .leaf_weight = predicate->GetWeight()});
      }
      return sum;
    }
    // Vector range and negate are filters; they never affect text relevance.
    case PredicateType::kVectorRange:
    // kNegate is a filter already applied by the pre-filter, and kNone has no
    // term occurrence to score; neither contributes to relevance.
    case PredicateType::kNegate:
    case PredicateType::kNone:
      return 0.0f;
  }
  return 0.0f;
}

// Scores one admitted document: the ScoreNode walk composed with the document
// score, sanitized. nullopt when ScoreNode re-derives a non-match; callers
// score 0 rather than drop the document.
std::optional<float> ScoreDocument(const Predicate *root_predicate,
                                   BorrowedInternedStringPtr key,
                                   ScoreContext &score_ctx) {
  QueryContext &query_ctx = score_ctx.query_ctx;
  score_ctx.BeginDocument();
  std::optional<float> sum;
  if (root_predicate != nullptr) {
    sum = ScoreNode(root_predicate, key, score_ctx);
  } else {
    // Match-all (`*`): Redis scores the wildcard as a single BM25 leaf with a
    // constant IDF (1.0) and term frequency (1), normalized by the document's
    // text length. On a text-less index avg_doc_len is 0 and ScoreLeaf
    // returns a well-defined 0.
    sum = query_ctx.ScoreLeaf({.idf = 1.0f,
                               .term_frequency = 1,
                               .doc_len = query_ctx.DocLen(key),
                               .leaf_weight = 1.0f});
  }
  if (!sum) return std::nullopt;
  return SanitizeScore(
      query_ctx.Scorer()->ComposeDocumentScore(*sum, query_ctx.DocScore(key)));
}

void ScoreTextQuery(const Predicate *root_predicate,
                    std::vector<indexes::BorrowedNeighbor> &candidates,
                    QueryContext &query_ctx) {
  if (candidates.empty() || options::IsScoringDisabled()) return;

  // Candidates came from this index, so total_docs should be > 0; degrade to
  // "no scores" rather than aborting if the invariant ever breaks. Candidates
  // keep their initial 0.0 score.
  if (query_ctx.Stats().total_docs == 0) return;
  ScoreContext score_ctx{query_ctx};

  std::vector<indexes::BorrowedNeighbor> scored;
  scored.reserve(candidates.size());
  for (const auto &candidate : candidates) {
    // Non-owning view: scoring runs under the shared index lock, so the
    // InternedString outlives the loop and no ref-count churn is needed.
    const BorrowedInternedStringPtr &key = candidate.key;
    scored.push_back(
        {candidate.key, 0.0f,
         ScoreDocument(root_predicate, key, score_ctx).value_or(0.0f)});
  }

  candidates = std::move(scored);
}

// Sets Neighbor.score to the relevance ScoreTextQuery computes for non-vector
// candidates, via a thin BorrowedNeighbor adapter; ScoreTextQuery preserves
// order, so the scores map back by index. Neighbor.distance is left untouched.
static void ApplyRelevanceScore(const SearchParameters &parameters,
                                std::vector<indexes::Neighbor> &neighbors,
                                QueryContext &query_ctx) {
  std::vector<indexes::BorrowedNeighbor> borrowed;
  borrowed.reserve(neighbors.size());
  for (const auto &neighbor : neighbors) {
    borrowed.push_back(
        {BorrowedInternedStringPtr(neighbor.external_id), 0.0f, 0.0f});
  }
  ScoreTextQuery(parameters.filter_parse_results.root_predicate.get(), borrowed,
                 query_ctx);
  for (size_t i = 0; i < neighbors.size(); ++i) {
    neighbors[i].score = borrowed[i].score;
  }
}

// Applies relevance scoring to KNN neighbors when the vector query also carries
// a text or tag predicate (a hybrid `text=>[KNN]` or `tag=>[KNN]` query).
// Neighbor.distance is left untouched (still reported via the score_as field);
// only Neighbor.score is set to the relevance, mirroring Redis WITHSCORES. Pure
// vector queries and vector queries filtered only by numeric predicates keep
// the KNN distance as their score.
void ApplyHybridTextScore(const SearchParameters &parameters,
                          std::vector<indexes::Neighbor> &neighbors,
                          QueryContext &query_ctx) {
  if (!parameters.ScoreIsRelevance() || neighbors.empty()) {
    return;
  }
  ApplyRelevanceScore(parameters, neighbors, query_ctx);
}

std::optional<absl::flat_hash_set<absl::string_view>> ReadRecordTags(
    const RecordsMap &records, const TagPredicate &predicate) {
  auto record = records.find(
      vmsdk::ToStringView(predicate.GetRetainedIdentifier().get()));
  if (record == records.end()) return std::nullopt;
  // Tokenized as the index tokenizes stored values, so membership agrees with
  // the index's.
  return indexes::Tag::ParseRecordTags(
      vmsdk::ToStringView(record->second.value.get()),
      predicate.GetIndex()->GetSeparator());
}

std::optional<float> RecomputeDocumentScore(const Predicate *root_predicate,
                                            const InternedStringPtr &key,
                                            QueryContext &query_ctx,
                                            const RecordsMap &records) {
  CHECK(query_ctx.ShortLocks());
  if (options::IsScoringDisabled() || query_ctx.Stats().total_docs == 0) {
    return std::nullopt;
  }
  ScoreContext score_ctx{query_ctx, &records};
  return ScoreDocument(root_predicate, BorrowedInternedStringPtr(key),
                       score_ctx);
}

absl::StatusOr<std::vector<indexes::BorrowedNeighbor>> DoSearchNonVector(
    const SearchParameters &parameters)
    ABSL_SHARED_LOCKS_REQUIRED(parameters.index_schema->GetTimeSlicedMutex()) {
  const IndexSchema &index_schema = *parameters.index_schema;
  const auto text_index_schema = index_schema.GetTextIndexSchema();

  const auto *scorer = indexes::scoring::GetScorer(parameters.scorer);
  // In-iterator scoring captures only the text iterator's score/weight, so it
  // is valid solely for genuinely pure-text queries. Any query that also
  // contains a numeric, tag, or negation predicate -- including mixed OR
  // compositions that IsUnsolvedQuery leaves on the entries-fetcher path --
  // must be scored via ScoreTextQuery below so both enclosing and leaf
  // predicate weights survive.
  const bool has_non_text_predicate =
      parameters.filter_parse_results.query_operations &
      (QueryOperations::kContainsNumeric | QueryOperations::kContainsTag |
       QueryOperations::kContainsNegate);

  // In-iterator scoring runs only for pure text queries over a non-empty text
  // index; match-all is excluded because its universal-set scan carries no
  // TextIterator. Everything else is scored by the extra step below, which the
  // kill switch short-circuits inside ScoreTextQuery.
  const bool score_in_drain = !options::IsScoringDisabled() &&
                              !has_non_text_predicate && text_index_schema &&
                              text_index_schema->GetTrackedKeyCount() > 0 &&
                              !parameters.filter_parse_results.is_match_all;
  // Cannot skip evaluation if the query contains unsolved composed operations.
  const bool requires_prefilter_evaluation =
      IsUnsolvedQuery(parameters.filter_parse_results.query_operations,
                      parameters.filter_parse_results.is_match_all);
  // Shared by the prefilter walk and the extra-step scoring below, so a leaf
  // either phase resolves is a hash hit for the other. The drain-scored path
  // uses neither.
  std::optional<QueryContext> query_ctx;
  if (requires_prefilter_evaluation || !score_in_drain) {
    query_ctx.emplace(index_schema, scorer);
  }

  std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> entries_fetchers;
  size_t qualified_entries = 0;
  if (parameters.filter_parse_results.is_match_all) {
    auto universal_fetcher =
        std::make_unique<indexes::UniversalSetFetcher>(&index_schema);
    qualified_entries = universal_fetcher->Size();
    entries_fetchers.push(std::move(universal_fetcher));
  } else {
    qualified_entries = EvaluateFilterAsPrimary(
        parameters, parameters.filter_parse_results.root_predicate.get(),
        entries_fetchers, false);
  }

  // Get the config for maximum number of keys to accumulate before content
  // fetching
  const size_t max_keys = static_cast<size_t>(
      options::GetMaxNonVectorSearchResultsFetched().GetValue());
  std::vector<indexes::BorrowedNeighbor> borrowed;
  borrowed.reserve(std::min(qualified_entries, kInitialNeighborReserveSize));
  bool fetch_limited = false;
  auto results_appender =
      [&borrowed, max_keys, &fetch_limited](
          const InternedStringPtr &key,
          absl::flat_hash_set<const char *> &top_keys) -> bool {
    if (borrowed.size() >= max_keys) {
      fetch_limited = true;
      return false;
    }
    borrowed.push_back({.key = BorrowedInternedStringPtr(key),
                        .distance = 0.0f,
                        .score = 0.0f});
    return true;
  };
  // TODO: Unify code path to rely on de-dup and unsolved checking
  // in EvaluatePrefilteredKeys
  if (!requires_prefilter_evaluation) {
    bool needs_dedup =
        NeedsDeduplication(parameters.filter_parse_results.query_operations);
    // Key -> slot in `borrowed`, so every OR branch matching a doc adds its
    // score to the one entry instead of the repeats being dropped. Only
    // pure-text OR accumulates: score_in_drain excludes tag/numeric/negate, so
    // the other dedup user (tag) adds 0 and is scored by the extra step.
    absl::flat_hash_map<const char *, size_t> seen_at;
    if (needs_dedup) {
      seen_at.reserve(std::min(qualified_entries, kInitialNeighborReserveSize));
    }
    while (!entries_fetchers.empty()) {
      auto fetcher = std::move(entries_fetchers.front());
      entries_fetchers.pop();
      auto iterator = fetcher->Begin();
      while (!iterator->Done()) {
        const auto &key = **iterator;
        BACKGROUND_PAUSEPOINT("search_entries_fetcher");
        // Skip keys not in the INKEYS set (when specified).
        if (parameters.inkeys.has_value() &&
            !parameters.inkeys->contains(key->Str())) {
          iterator->Next();
          continue;
        }
        // Read before dedup: a repeat sighting is another branch's match.
        float raw = 0.0f;
        if (score_in_drain) {
          if (auto *text_iter = iterator->GetTextIterator()) {
            raw = text_iter->GetScore();
          }
        }
        if (needs_dedup) {
          // try_emplace records the slot the push_back below will fill, so on
          // the max_keys break the index is left one past the end. Safe only
          // because that break is mirrored by the outer loop and nothing reads
          // seen_at afterward.
          auto [it, inserted] =
              seen_at.try_emplace(key->Str().data(), borrowed.size());
          if (!inserted) {
            borrowed[it->second].score += raw;
            iterator->Next();
            continue;
          }
        }
        // Check if we've reached the limit
        if (borrowed.size() >= max_keys) {
          nonvector_results_fetched_limited_count.Increment();
          break;
        }
        borrowed.push_back({.key = BorrowedInternedStringPtr(key),
                            .distance = 0.0f,
                            .score = raw});
        iterator->Next();
        if (parameters.cancellation_token.IsCancelled()) {
          break;
        }
      }
      if (borrowed.size() >= max_keys ||
          parameters.cancellation_token.IsCancelled()) {
        break;
      }
    }
    // `score` held the raw branch sum: compose once so the result matches the
    // composite iterator exactly, without relying on compose being additive.
    if (score_in_drain) {
      for (auto &neighbor : borrowed) {
        neighbor.score = scorer->ComposeDocumentScore(
            neighbor.score,
            parameters.index_schema->GetDocumentScore(neighbor.key));
      }
    }
  } else {
    // Combined (text + numeric/tag/negate) queries take the prefilter path and
    // are scored in the extra step below, since in-iterator scoring only works
    // for pure text queries.
    EvaluatePrefilteredKeys(parameters, entries_fetchers,
                            std::move(results_appender), qualified_entries,
                            /*stop_on_fetch_limit=*/true, *query_ctx);
  }
  if (fetch_limited) {
    nonvector_results_fetched_limited_count.Increment();
  }
  // Extra step scoring: everything the drain loop did not score, i.e. combined
  // (text + numeric/tag/negate) queries and match-all, which reaches
  // ScoreTextQuery's null-predicate wildcard branch.
  if (!borrowed.empty() && !score_in_drain) {
    ScoreTextQuery(parameters.filter_parse_results.root_predicate.get(),
                   borrowed, *query_ctx);
  }
  return borrowed;
}

// Converts a pure vector arm's raw distances into the similarity that fusion
// and the per-arm score alias both report.
//
// Every other arm carries a relevance score where higher is better (a text
// arm's BM25 value), so this is what puts all arms on one footing: fusion can
// then read Neighbor::score uniformly, LINEAR can sum the arms directly, and a
// COMBINE FUNCTION expression sees the same number the user sees through
// YIELD_SCORE_AS.
//
// The mapping depends on the metric, and these are the three Redis uses --
// measured against the 8.4 query engine rather than derived, by reading the
// distance FT.SEARCH reports for a document and the similarity the same
// document's arm reports through FT.HYBRID:
//
//   L2      1 / (1 + d)   d >= 0, so this is in (0, 1]
//   IP      (1 + d) / 2   d = 1 - dot, unbounded below, so this is unbounded
//   COSINE  1 - d / 2     d in [0, 2], so this is in [0, 1]
//
// A single formula for all three was wrong in two ways. Inner-product
// distances go well below -1 -- -499 for a document whose dot product with the
// query is 500 -- which drove `1 / (1 + d)` through its pole and into the
// guard, so the three best matches all reported 0 while the worst reported 1,
// inverting the arm. And for cosine the two formulas agree at d of 0 and 1 but
// not at 2, where opposed vectors should score 0 and scored 1/3.
//
// The guard is kept for L2, where a negative distance should not arise and a
// pole is not worth risking on a float error.
void ConvertVectorArmScoresToSimilarity(std::vector<indexes::Neighbor> &ns,
                                        data_model::DistanceMetric metric) {
  for (auto &n : ns) {
    const double d = static_cast<double>(n.distance);
    double similarity;
    switch (metric) {
      case data_model::DISTANCE_METRIC_IP:
        similarity = (1.0 + d) / 2.0;
        break;
      case data_model::DISTANCE_METRIC_COSINE:
        similarity = 1.0 - d / 2.0;
        break;
      default:
        similarity = d > -1.0 ? 1.0 / (1.0 + d) : 0.0;
        break;
    }
    n.score = static_cast<float>(similarity);
  }
}

namespace {
class DenseKnnQuery final : public KnnQuery {
 public:
  explicit DenseKnnQuery(std::shared_ptr<indexes::VectorBase> index)
      : index_(std::move(index)) {}

  absl::Status Validate(SearchParameters &,
                        absl::string_view blob) const override {
    if (blob.size() != static_cast<size_t>(index_->GetVectorDataSize())) {
      return absl::InvalidArgumentError(
          absl::StrCat("query vector blob size (", blob.size(),
                       ") does not match index's expected size (",
                       index_->GetVectorDataSize(), ")."));
    }
    return absl::OkStatus();
  }
  // Dense indexes consume the query blob directly.
  absl::Status Decode(SearchParameters &) override { return absl::OkStatus(); }
  bool PreferSmallerKey() const override { return false; }
  bool IsFatal(const absl::Status &) const override { return false; }
  void ToSimilarity(std::vector<indexes::Neighbor> &hits) const override {
    ConvertVectorArmScoresToSimilarity(hits, index_->GetDistanceMetric());
  }
  absl::StatusOr<float> RecomputeDistance(
      const AttributeDataType &type, const RecordsMap &records,
      absl::string_view, absl::string_view query) const override {
    return index_->RecomputeDistance(type, records, query);
  }
  absl::StatusOr<std::vector<indexes::Neighbor>> Search(
      const SearchParameters &parameters,
      vmsdk::ReaderMutexLock &lock) const override;

 private:
  std::shared_ptr<indexes::VectorBase> index_;
};

class SparseKnnQuery final : public KnnQuery {
 public:
  explicit SparseKnnQuery(std::shared_ptr<indexes::Sparse> index)
      : index_(std::move(index)) {}

  absl::Status Validate(SearchParameters &params,
                        absl::string_view blob) const override {
    VMSDK_RETURN_IF_ERROR(indexes::Sparse::CheckQuerySize(
        blob, params.parse_vars.knn_budget.sparse_bytes_left));
    if (params.ef.has_value() || !params.parse_vars.ef_string.empty() ||
        params.hybrid_policy != HybridPolicy::kAuto ||
        !params.parse_vars.hybrid_policy_string.empty()) {
      return absl::InvalidArgumentError(
          "SPARSE does not support EF_RUNTIME or HYBRID_POLICY");
    }
    params.vector_score_only = true;
    return absl::OkStatus();
  }
  // Validate before empty INKEYS can mask malformed input on a shard.
  absl::Status Decode(SearchParameters &params) override {
    VMSDK_ASSIGN_OR_RETURN(
        entries_,
        indexes::Sparse::Decode(params.query, &params.cancellation_token));
    return absl::OkStatus();
  }
  bool PreferSmallerKey() const override { return true; }
  // Missing or malformed documents drop out. Invalid queries and score
  // overflow invalidate the ranking even when partial results are allowed.
  bool IsFatal(const absl::Status &status) const override {
    return absl::IsInvalidArgument(status);
  }
  void ToSimilarity(std::vector<indexes::Neighbor> &hits) const override {
    for (auto &hit : hits) hit.score = -hit.distance;
  }
  absl::StatusOr<float> RecomputeDistance(const AttributeDataType &,
                                          const RecordsMap &records,
                                          absl::string_view identifier,
                                          absl::string_view) const override {
    auto it = records.find(identifier);
    if (it == records.end() || !it->second.value) {
      return absl::NotFoundError("Sparse field not found");
    }
    return indexes::Sparse::RecomputeDistance(
        vmsdk::ToStringView(it->second.value.get()), entries_);
  }
  absl::StatusOr<std::vector<indexes::Neighbor>> Search(
      const SearchParameters &parameters,
      vmsdk::ReaderMutexLock &) const override;

 private:
  std::shared_ptr<indexes::Sparse> index_;
  std::vector<indexes::Sparse::Entry> entries_;
};

// Choose filtered candidates or postings without changing the ranking.
absl::StatusOr<std::vector<indexes::Neighbor>> SparseKnnQuery::Search(
    const SearchParameters &parameters, vmsdk::ReaderMutexLock &) const {
  QueryContext query_ctx(*parameters.index_schema,
                         indexes::scoring::GetScorer(parameters.scorer));
  // Sparse postings establish vector overlap only. Text predicates must
  // still be evaluated for each candidate, including children of an AND.
  indexes::PrefilterEvaluator evaluator(
      query_ctx, parameters.filter_parse_results.query_operations,
      *parameters.index_schema, /*source_resolves_text=*/false);
  auto filter = [&](const InternedStringPtr &key) -> bool {
    if (parameters.inkeys && !parameters.inkeys->contains(key->Str())) {
      return false;
    }
    auto *predicate = parameters.filter_parse_results.root_predicate.get();
    return !predicate || evaluator.Evaluate(*predicate, key);
  };
  auto &cancellation = parameters.cancellation_token;
  std::vector<InternedStringPtr> candidates;
  bool use_prefilter = false;
  auto *predicate = parameters.filter_parse_results.root_predicate.get();
  const auto operations = parameters.filter_parse_results.query_operations;
  // Negated TAG fetchers enumerate the tag dictionary while being created;
  // vector-range fetchers may run a search. Avoid paying that cost merely to
  // estimate a plan that could be rejected. The posting path handles both.
  const bool cheap_estimate =
      !(operations & QueryOperations::kContainsNegate) &&
      !(operations & QueryOperations::kContainsVectorRange);
  if (predicate && cheap_estimate) {
    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> fetchers;
    auto estimate =
        EvaluateFilterAsPrimary(parameters, predicate, fetchers, false);
    VMSDK_ASSIGN_OR_RETURN(
        use_prefilter,
        index_->PreferPrefilter(entries_, estimate, &cancellation));
    if (use_prefilter) {
      EvaluatePrefilteredKeys(
          parameters, fetchers,
          [&](const InternedStringPtr &key, auto &) {
            candidates.push_back(key);
            return true;
          },
          estimate, false, query_ctx);
    }
  } else if (!predicate && parameters.inkeys) {
    VMSDK_ASSIGN_OR_RETURN(
        use_prefilter, index_->PreferPrefilter(
                           entries_, parameters.inkeys->size(), &cancellation));
    if (use_prefilter) {
      candidates.reserve(parameters.inkeys->size());
      for (const auto &key : *parameters.inkeys) {
        if (cancellation.IsCancelled()) {
          return absl::DeadlineExceededError("Sparse prefilter cancelled");
        }
        candidates.push_back(StringInternStore::Intern(key));
      }
    }
  }
  if (cancellation.IsCancelled()) {
    return absl::DeadlineExceededError("Sparse prefilter cancelled");
  }
  if (use_prefilter) {
    // The enumerator has already applied the complete predicate and INKEYS.
    return index_->Search(
        entries_, parameters.k, cancellation, [](const auto &) { return true; },
        &candidates, parameters.enable_partial_results);
  }
  return index_->Search(entries_, parameters.k, cancellation, filter, nullptr,
                        parameters.enable_partial_results);
}

// Run the dense index directly or prefilter its candidates.
absl::StatusOr<std::vector<indexes::Neighbor>> DenseKnnQuery::Search(
    const SearchParameters &parameters, vmsdk::ReaderMutexLock &lock) const {
  auto *vector_index = index_.get();
  QueryContext query_ctx(*parameters.index_schema,
                         indexes::scoring::GetScorer(parameters.scorer));
  const bool has_filter =
      parameters.filter_parse_results.root_predicate != nullptr;
  if (!has_filter && !parameters.inkeys.has_value()) {
    return PerformVectorSearch(vector_index, parameters, query_ctx);
  }

  std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> entries_fetchers;
  size_t qualified_entries =
      parameters.inkeys.has_value() ? parameters.inkeys->size() : 0;
  if (has_filter) {
    qualified_entries = EvaluateFilterAsPrimary(
        parameters, parameters.filter_parse_results.root_predicate.get(),
        entries_fetchers, false);
  }

  if (UsePreFiltering(qualified_entries, vector_index, parameters)) {
    VMSDK_LOG(DEBUG, nullptr)
        << "Using pre-filter query execution, qualified entries="
        << qualified_entries;
    // Do an exact nearest neighbour search on the reduced search space.
    ++Metrics::GetStats().query_prefiltering_requests_cnt;
    std::priority_queue<std::pair<float, hnswlib::labeltype>> results;
    if (has_filter) {
      results = CalcBestMatchingPrefilteredKeys(parameters, entries_fetchers,
                                                vector_index, qualified_entries,
                                                query_ctx);
    } else {
      results = CalcBestMatchingInkeys(parameters, vector_index);
    }

    VMSDK_ASSIGN_OR_RETURN(auto neighbors, vector_index->CreateReply(results));
    ApplyHybridTextScore(parameters, neighbors, query_ctx);
    return neighbors;
  }
  ++Metrics::GetStats().query_inline_filtering_requests_cnt;
  lock.SetMayProlong();
  VMSDK_ASSIGN_OR_RETURN(
      auto neighbors, PerformVectorSearch(vector_index, parameters, query_ctx));
  ApplyHybridTextScore(parameters, neighbors, query_ctx);
  return neighbors;
}

}  // namespace

// Resolve the field once at the KNN boundary, including shard-local requests.
std::shared_ptr<KnnQuery> KnnQuery::Create(
    const std::shared_ptr<indexes::IndexBase> &index) {
  if (auto dense = std::dynamic_pointer_cast<indexes::VectorBase>(index)) {
    return std::make_shared<DenseKnnQuery>(std::move(dense));
  }
  if (auto sparse = std::dynamic_pointer_cast<indexes::Sparse>(index)) {
    return std::make_shared<SparseKnnQuery>(std::move(sparse));
  }
  return nullptr;
}

// Check if no results should be returned based on query parameters.
// This handles two cases:
// 1. Any query with limit number == 0
// 2. Vector queries with limit first_index >= k
bool ShouldReturnNoResults(const SearchParameters &parameters) {
  return (parameters.IsVectorQuery() &&
          parameters.limit.first_index >=
              static_cast<uint64_t>(parameters.k)) ||
         parameters.limit.number == 0;
}

int64_t GetNonVectorResultsFetchedLimitedCount() {
  return nonvector_results_fetched_limited_count.Get();
}

int64_t GetVectorRangeResultsFetchedLimitedCount() {
  return vector_range_results_fetched_limited_count.Get();
}

int64_t GetVectorRangeFallbackCount(indexes::RangeFallback fallback) {
  const auto *counter = VectorRangeFallbackCounter(fallback);
  return counter == nullptr ? 0 : counter->Get();
}

SearchResult::SearchResult()
    : total_count(0), is_limited_with_buffer(false), is_offsetted(false) {}

SearchResult::SearchResult(size_t total_count,
                           std::vector<indexes::Neighbor> neighbors,
                           const SearchParameters &parameters,
                           bool trim_offset_in_background)
    : total_count(total_count),
      is_limited_with_buffer(false),
      is_offsetted(false) {
  this->neighbors = std::move(neighbors);
  if (ShouldReturnNoResults(parameters)) {
    this->neighbors.clear();
    return;
  }
  if (!parameters.RequiresCompleteResults()) {
    TrimResults(this->neighbors, parameters, trim_offset_in_background);
  }
}

SearchResult::SearchResult(size_t total_count,
                           std::vector<indexes::BorrowedNeighbor> borrowed,
                           const SearchParameters &parameters,
                           bool trim_offset_in_background)
    : total_count(total_count),
      is_limited_with_buffer(false),
      is_offsetted(false) {
  if (ShouldReturnNoResults(parameters)) {
    return;
  }
  if (!parameters.RequiresCompleteResults()) {
    TrimResults(borrowed, parameters, trim_offset_in_background);
  }
  // Materialize only the survivors into owning Neighbor vector.
  neighbors.reserve(borrowed.size());
  for (auto &b : borrowed) {
    neighbors.emplace_back(b.key.Materialize(), b.distance, b.score);
  }
}

template <typename T>
void SearchResult::TrimResults(std::vector<T> &vec,
                               const SearchParameters &parameters,
                               bool trim_offset_in_background) {
  SerializationRange range = GetSerializationRange(parameters, vec.size());
  size_t max_needed = static_cast<size_t>(
      range.end_index * options::GetSearchResultBufferMultiplier());
  // Sort by score descending. For non-vector results (BorrowedNeighbor), use
  // partial_sort to only order the elements we'll actually keep.
  if constexpr (std::is_same_v<T, indexes::BorrowedNeighbor>) {
    auto cmp = [](const indexes::BorrowedNeighbor &a,
                  const indexes::BorrowedNeighbor &b) {
      if (a.score != b.score) {
        return a.score > b.score;
      }
      // Tie-break on key ascending for a deterministic result order.
      return a.key->Str() < b.key->Str();
    };
    size_t sort_limit = std::min(max_needed, vec.size());
    if (sort_limit < vec.size()) {
      std::partial_sort(vec.begin(), vec.begin() + sort_limit, vec.end(), cmp);
    } else {
      std::sort(vec.begin(), vec.end(), cmp);
    }
  } else if (parameters.ScoreIsRelevance()) {
    // Three cases sort by score descending here:
    //   - Cluster-merge non-vector path: the merged Neighbor vector is drained
    //     from the fanout heap ascending and never sorted.
    //   - VECTOR_RANGE queries: scored like any other non-vector query.
    //   - Hybrid `text=>[KNN]` / `tag=>[KNN]`: KNN produces neighbors ordered
    //     by distance, but the query score is the relevance (set by
    //     ApplyHybridTextScore), so re-rank by it to match Redis. The vector
    //     distance is preserved on Neighbor.distance and still reported via
    //     the score_as field.
    //
    // A VSIM arm carrying a text pre-filter is excluded. Its score is the
    // distance, not a relevance, so sorting by score descending would return
    // the FARTHEST matches -- which is exactly what it did before this guard.
    // Content resolution later drops some neighbors, but drops preserve
    // relative order, so this ordering survives. Pure vector queries (no text
    // or tag predicate) fall through and keep their distance-ascending order.
    std::stable_sort(
        vec.begin(), vec.end(),
        [](const indexes::Neighbor &a, const indexes::Neighbor &b) {
          if (a.score != b.score) {
            return a.score > b.score;
          }
          // Tie-break on key ascending for a deterministic order.
          return a.external_id->Str() < b.external_id->Str();
        });
  }
  // In standalone mode, we can optimize by trimming from front first.
  // In cluster mode on remote searches on individual shards, we cannot trim
  // from the front yet because each shard produces X results. However, the
  // coordinator (after merging) WILL trim from the front and back in the
  // background thread to avoid memory bloat with large offsets / limit counts
  // before returning to the main thread.
  if (!ValkeySearch::Instance().IsCluster() || trim_offset_in_background) {
    this->is_offsetted = true;
    // Trim from front (apply offset)
    if (range.start_index > 0 && range.start_index < vec.size()) {
      vec.erase(vec.begin(), vec.begin() + range.start_index);
      // After trimming from the front, we no longer have an offset.
      // We only need (end_index - start_index) items.
      size_t actual_count = range.end_index - range.start_index;
      max_needed = static_cast<size_t>(
          actual_count * options::GetSearchResultBufferMultiplier());
    } else if (range.start_index >= vec.size()) {
      vec.clear();
      return;
    }
  }
  // If we don't need to limit, return early.
  if (vec.size() <= max_needed) {
    return;
  }
  // Apply limiting with buffer
  this->is_limited_with_buffer = true;
  vec.erase(vec.begin() + max_needed, vec.end());
}

// Determine the range of neighbors to serialize in the response.
SerializationRange SearchResult::GetSerializationRange(
    const SearchParameters &parameters,
    std::optional<size_t> override_size) const {
  CHECK(!ShouldReturnNoResults(parameters));
  size_t sz = override_size.value_or(neighbors.size());
  // Determine start_index
  size_t start_index = 0;
  // If we have already offsetted, start_index is 0.
  if (!is_offsetted) {
    if (parameters.IsVectorQuery()) {
      CHECK_GT(parameters.k, parameters.limit.first_index);
    }
    start_index =
        std::min(sz, static_cast<size_t>(parameters.limit.first_index));
  }
  // Determine end_index logic
  size_t limit_count = static_cast<size_t>(parameters.limit.number);
  size_t count;
  if (parameters.IsNonVectorQuery()) {
    count = std::min(limit_count, sz);
  } else {
    count = std::min({static_cast<size_t>(parameters.k), limit_count, sz});
  }
  size_t end_index = std::min(start_index + count, sz);
  return {start_index, end_index};
}

// Executes one shard search, validating sparse input before empty-result
// shortcuts and reusing the decoded query for planning and scoring.
absl::Status Search(SearchParameters &parameters, SearchMode search_mode) {
  if (parameters.IsVectorQuery()) {
    if (!parameters.knn) {
      VMSDK_ASSIGN_OR_RETURN(auto index, parameters.index_schema->GetIndex(
                                             parameters.attribute_alias));
      parameters.knn = KnnQuery::Create(index);
      if (!parameters.knn) {
        return absl::InvalidArgumentError(absl::StrCat(
            parameters.attribute_alias, " is not a Vector index "));
      }
    }
    VMSDK_RETURN_IF_ERROR(parameters.knn->Decode(parameters));
  }
  // Reject already-cancelled queries before acquiring the time-slice mutex.
  // Without this, expired queries that sat in the queue still acquire a reader
  // slot and waste mutex time before discovering they're cancelled deep in the
  // iteration loop. Return OkStatus with empty results (same as what the
  // iteration loop produces when it discovers cancellation mid-search) so the
  // coordinator tracker counts this as a "successful" node with 0 results —
  // enabling partial results from other shards that did complete.
  if (parameters.cancellation_token.IsCancelled()) {
    return absl::OkStatus();
  }
  // INKEYS with an empty set means no keys can match.
  // Short-circuit before acquiring the lock to avoid unnecessary contention.
  if (parameters.inkeys.has_value() && parameters.inkeys->empty()) {
    parameters.search_result =
        SearchResult(0, std::vector<indexes::Neighbor>{}, parameters);
    return absl::OkStatus();
  }
  vmsdk::ReaderMutexLock lock(&parameters.index_schema->GetTimeSlicedMutex());
  ++Metrics::GetStats().time_slice_queries;
  // Handle OOM for search requests, defends against request
  // coming from the coordinator
  if (search_mode == SearchMode::kRemote) {
    auto ctx = vmsdk::MakeUniqueValkeyThreadSafeContext(nullptr);
    auto ctx_flags = ValkeyModule_GetContextFlags(ctx.get());
    if (ctx_flags & VALKEYMODULE_CTX_FLAGS_OOM) {
      return absl::ResourceExhaustedError(kOOMMsg);
    }
  }
  if (parameters.IsNonVectorQuery()) {
    // Standalone vector range queries (no KNN) are routed through a dedicated
    // path that computes and stores distances.
    if (parameters.has_vector_range) {
      // Shared by the prefilter walk and the relevance pass, as in
      // DoSearchNonVector.
      QueryContext query_ctx(*parameters.index_schema,
                             indexes::scoring::GetScorer(parameters.scorer));
      VMSDK_ASSIGN_OR_RETURN(auto neighbors,
                             SearchVectorRangeQuery(parameters, query_ctx));
      // The VR leaf scores 0 (ScoreNode), a plain VR query scores 0, a
      // compound one takes its other leaves' relevance, as Redis reports.
      ApplyRelevanceScore(parameters, neighbors, query_ctx);
      size_t total_count = neighbors.size();
      parameters.search_result =
          SearchResult(total_count, std::move(neighbors), parameters);
    } else {
      VMSDK_ASSIGN_OR_RETURN(auto borrowed, DoSearchNonVector(parameters));
      size_t total_count = borrowed.size();
      parameters.search_result =
          SearchResult(total_count, std::move(borrowed), parameters);
    }
  } else {
    VMSDK_ASSIGN_OR_RETURN(auto neighbors,
                           parameters.knn->Search(parameters, lock));
    VMSDK_ASSIGN_OR_RETURN(
        auto result, MaybeAddIndexedContent(std::move(neighbors), parameters));
    size_t total_count = result.size();
    parameters.search_result =
        SearchResult(total_count, std::move(result), parameters);
  }
  parameters.index_schema->PopulateIndexMutationSequenceNumbers(
      parameters.search_result.neighbors);
  return absl::OkStatus();
}

// Lives here so both fanout.cc and server.cc can use it.
CONTROLLED_INT(ForceMultiArmFailure, -1);

absl::Status ForcedMultiArmFailure(size_t arm_index) {
  const int forced = ForceMultiArmFailure.GetValue();
  if (forced < 0 || static_cast<size_t>(forced) != arm_index) {
    return absl::OkStatus();
  }
  return absl::InternalError("Forced multi-arm failure");
}

namespace {
// Returns the remote partition CPU time metric for a remote search, else null.
vmsdk::ShardedAtomic<uint64_t> *RemoteCPUTimeAccumulator(
    SearchMode search_mode) {
  return search_mode == SearchMode::kRemote
             ? &Metrics::GetStats()
                    .coordinator_server_search_index_partition_cpu_time_usec
             : nullptr;
}
}  // namespace

absl::Status SearchAsync(std::unique_ptr<SearchParameters> parameters,
                         vmsdk::ThreadPool *thread_pool,
                         SearchMode search_mode) {
  // The parameters are parked in a holder shared between this frame and the
  // scheduled task. ThreadPool::Schedule refuses -- and destroys -- the task
  // once the pool is in stop mode; because the holder outlives the task, a
  // refusal hands the parameters back here instead of dropping them (and the
  // completion callback they carry) inside a task that never runs. On the
  // accepted path the task moves them out of the holder on its single run, so
  // they are owned in exactly one place at any time.
  auto holder = std::make_shared<std::unique_ptr<SearchParameters>>(
      std::move(parameters));
  const bool scheduled = thread_pool->Schedule(
      [holder, search_mode]() mutable {
        std::unique_ptr<SearchParameters> parameters = std::move(*holder);
        vmsdk::ScopedThreadCPUMonitor remote_cpu_monitor(
            RemoteCPUTimeAccumulator(search_mode));
        auto res = Search(*parameters, search_mode);
        BACKGROUND_PAUSEPOINT("background_search_completing");
        parameters->search_result.status = res;
        switch (parameters->GetContentProcessing()) {
          case ContentProcessing::kNoContent:
            parameters->QueryCompleteBackground(std::move(parameters));
            break;
          case ContentProcessing::kContentRequired:
          case ContentProcessing::kContentionCheckRequired:
            parameters->content_resolution_cpu_time_usec =
                RemoteCPUTimeAccumulator(search_mode);
            vmsdk::RunByMain([parameters = std::move(parameters)]() mutable {
              ResolveContent(std::move(parameters));
            });
            break;
          default:
            CHECK(false) << "Unknown content processing mode";
        }
      },
      vmsdk::ThreadPool::Priority::kHigh);
  if (!scheduled) {
    // Reclaim and destroy the parameters here; the caller is told the search
    // will never run so it can terminate whatever is waiting on it. Unavailable
    // is deliberate: the only way Schedule refuses is a pool in stop mode, i.e.
    // this node is shutting down, which the coordinator maps to gRPC
    // UNAVAILABLE ("retry elsewhere") rather than a query defect.
    parameters = std::move(*holder);
    return absl::UnavailableError(kShuttingDownMsg);
  }
  return absl::OkStatus();
}

bool SearchParameters::ScoreIsRelevance() const {
  // Tag leaves are relevance-scored too, so tag=>[KNN] must rank by them.
  return IsNonVectorQuery() ||
         (!vector_score_only &&
          (filter_parse_results.query_operations &
           (QueryOperations::kContainsText | QueryOperations::kContainsTag)));
}

// Increment query operation metrics based on query operations flags.
// File-internal helper function.
void IncrementQueryOperationMetrics(QueryOperations query_operations) {
  // High-level query type metrics
  if (query_operations & QueryOperations::kContainsText) {
    ++Metrics::GetStats().query_text_requests_cnt;
  }
  if (query_operations & QueryOperations::kContainsNumeric) {
    query_numeric_count.Increment();
  }
  if (query_operations & QueryOperations::kContainsTag) {
    query_tag_count.Increment();
  }
  // Text operation type metrics
  if (query_operations & QueryOperations::kContainsTextTerm) {
    query_text_term_count.Increment();
  }
  if (query_operations & QueryOperations::kContainsTextPrefix) {
    query_text_prefix_count.Increment();
  }
  if (query_operations & QueryOperations::kContainsTextSuffix) {
    query_text_suffix_count.Increment();
  }
  if (query_operations & QueryOperations::kContainsTextFuzzy) {
    query_text_fuzzy_count.Increment();
  }
  if (query_operations & QueryOperations::kContainsProximity) {
    query_text_proximity_count.Increment();
  }
}

// Apply fn to every VectorRangePredicate node in the predicate tree (DFS).
// Returns the first non-OK status from fn, or OkStatus.
static absl::Status ForEachVectorRangePredicate(
    Predicate *predicate,
    absl::FunctionRef<absl::Status(VectorRangePredicate *)> fn) {
  if (!predicate) return absl::OkStatus();
  switch (predicate->GetType()) {
    case PredicateType::kVectorRange:
      return fn(static_cast<VectorRangePredicate *>(predicate));
    case PredicateType::kComposedAnd:
    case PredicateType::kComposedOr: {
      auto *composed = static_cast<ComposedPredicate *>(predicate);
      for (const auto &child : composed->GetChildren()) {
        VMSDK_RETURN_IF_ERROR(ForEachVectorRangePredicate(child.get(), fn));
      }
      return absl::OkStatus();
    }
    case PredicateType::kNegate: {
      auto *negate = static_cast<NegatePredicate *>(predicate);
      return ForEachVectorRangePredicate(
          const_cast<Predicate *>(negate->GetPredicate()), fn);
    }
    default:
      return absl::OkStatus();
  }
}

// Count VectorRangePredicate nodes in the tree (DFS). Used at parse time to
// reject unsupported multi-VR queries (single-VR only).
size_t CountVectorRangePredicates(const Predicate *predicate) {
  size_t count = 0;
  // Safe const_cast: ForEachVectorRangePredicate takes a mutable tree for
  // callers that update predicates, but this counting callback only reads.
  ForEachVectorRangePredicate(const_cast<Predicate *>(predicate),
                              [&](VectorRangePredicate *) -> absl::Status {
                                ++count;
                                return absl::OkStatus();
                              })
      .IgnoreError();
  return count;
}

const VectorRangePredicate *GetVectorRangePredicate(
    const SearchParameters &parameters) {
  if (!parameters.has_vector_range ||
      !parameters.filter_parse_results.root_predicate) {
    return nullptr;
  }
  const VectorRangePredicate *result = nullptr;
  ForEachVectorRangePredicate(
      parameters.filter_parse_results.root_predicate.get(),
      [&](VectorRangePredicate *vr) -> absl::Status {
        if (result == nullptr) {
          result = vr;
        }
        return absl::OkStatus();
      })
      .IgnoreError();
  return result;
}

// Return the score field name for the single VR predicate in the query: the
// name given by $yield_distance_as (or AS) if set, otherwise "". Returns ""
// when the query has no VR predicate. Single-VR only: the first VR predicate
// found is authoritative.
//
// Redisearch parity: a VECTOR_RANGE distance is surfaced ONLY under an explicit
// name. Without it there is no default "__<alias>_score"
// field — Redisearch emits none (not by default, and not even when the client
// explicitly passes RETURN "__<alias>_score"). Returning "" here suppresses the
// field everywhere it is gated on a non-empty name (ft_search reply/SORTBY,
// ft_aggregate registration/write), keeping the distance a pure filter unless
// yielded via an alias.
std::string GetVrScoreFieldName(const SearchParameters &parameters) {
  const auto *vr = GetVectorRangePredicate(parameters);
  if (vr == nullptr || !vr->GetScoreAs().has_value()) {
    return "";
  }
  return vr->GetScoreAs().value();
}

absl::StatusOr<absl::string_view> SubstituteParam(
    query::SearchParameters &parameters, absl::string_view source) {
  if (source.empty() || source[0] != '$') {
    return source;
  } else {
    source.remove_prefix(1);
    auto itr = parameters.parse_vars.params.find(source);
    if (itr == parameters.parse_vars.params.end()) {
      return absl::NotFoundError(
          absl::StrCat("Parameter ", source, " not found."));
    } else {
      itr->second.first++;
      return itr->second.second;
    }
  }
}

absl::Status ParseKnnInner(query::SearchParameters &parameters,
                           std::string_view filter) {
  absl::InlinedVector<absl::string_view, 8> params =
      absl::StrSplit(filter, ' ', absl::SkipEmpty());
  if (params.empty()) {
    return absl::InvalidArgumentError("Missing parameters");
  }
  // TODO - need some investment to consolidate this with the common parsing
  // functionality
  if (!absl::EqualsIgnoreCase(params[0], "KNN")) {
    return absl::InvalidArgumentError(
        absl::StrCat("`", params[0], "`. Expecting `KNN`"));
  }
  if (params.size() == 1) {
    return absl::InvalidArgumentError("KNN argument is missing");
  }
  parameters.parse_vars.k_string = params[1];
  if (params.size() == 2) {
    return absl::InvalidArgumentError("Vector field argument is missing");
  }
  if (params[2].data()[0] != '@' || params[2].size() == 1) {
    return absl::InvalidArgumentError(
        absl::StrCat("Unexpected argument `", params[2],
                     "`. Expecting a vector field name, starting with '@'"));
  }
  parameters.attribute_alias =
      absl::string_view(params[2].data() + 1, params[2].size() - 1);
  if (params.size() == 3) {
    return absl::InvalidArgumentError("Blob attribute argument is missing");
  }
  parameters.parse_vars.query_vector_string = params[3];

  size_t i = 4;
  while (i < params.size()) {
    if (absl::EqualsIgnoreCase(params[i], "EF_RUNTIME")) {
      i++;
      if (i == params.size()) {
        return absl::InvalidArgumentError("EF_RUNTIME argument is missing");
      }
      parameters.parse_vars.ef_string = params[i++];
    } else if (absl::EqualsIgnoreCase(params[i], "HYBRID_POLICY")) {
      i++;
      if (i == params.size()) {
        return absl::InvalidArgumentError("HYBRID_POLICY argument is missing");
      }
      if (!parameters.parse_vars.hybrid_policy_string.empty()) {
        return absl::InvalidArgumentError(
            "HYBRID_POLICY was specified more than once");
      }
      parameters.parse_vars.hybrid_policy_string = params[i++];
    } else if (absl::EqualsIgnoreCase(params[i], kAsParam)) {
      i++;
      if (i == params.size()) {
        return absl::InvalidArgumentError("AS argument is missing");
      }
      parameters.parse_vars.score_as_string = params[i++];
    } else {
      return absl::InvalidArgumentError(
          absl::StrCat("Unexpected argument `", params[i], "`"));
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<size_t> FindOpenSquareBracket(absl::string_view input) {
  for (size_t position = 0; position < input.size(); ++position) {
    if (input[position] == '[') {
      return position;
    }
    if (!std::isspace(input[position])) {
      return absl::InvalidArgumentError(
          absl::StrCat("Expecting '[' got '", input.substr(position, 1), "'"));
    }
  }
  return absl::InvalidArgumentError("Missing opening bracket");
}

absl::StatusOr<size_t> FindCloseSquareBracket(absl::string_view input) {
  for (auto position = input.size(); position > 0; --position) {
    if (input[position - 1] == ']') {
      return position - 1;
    }
    if (!std::isspace(input[position - 1])) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Expecting ']' got '", input.substr(position - 1, 1), "'"));
    }
  }
  if (input[0] == ']') {
    return 0;
  }
  return absl::InvalidArgumentError("Missing closing bracket");
}

absl::Status query::SearchParameters::ParseFilter() {
  if ((inorder || slop.has_value()) && !index_schema->HasTextOffsets()) {
    return absl::InvalidArgumentError("Index does not support offsets");
  }
  TextParsingOptions options{
      .verbatim = verbatim, .inorder = inorder, .slop = slop};
  FilterParser parser(*index_schema, parse_vars.filter_expression, options);
  VMSDK_ASSIGN_OR_RETURN(filter_parse_results, parser.Parse(),
                         _.SetPrepend()
                             << "Invalid filter expression: `"
                             << parse_vars.filter_expression << "`. ");
  return absl::OkStatus();
}

absl::Status ParseKNN(query::SearchParameters &parameters,
                      absl::string_view filter_str) {
  if (filter_str.empty()) {
    return absl::InvalidArgumentError("Vector query clause is missing");
  }
  VMSDK_ASSIGN_OR_RETURN(auto close_position,
                         FindCloseSquareBracket(filter_str));
  size_t position = 0;
  VMSDK_ASSIGN_OR_RETURN(
      auto open_position,
      FindOpenSquareBracket(absl::string_view(filter_str.data() + position,
                                              close_position - position)));
  position += open_position;
  return ParseKnnInner(parameters,
                       absl::string_view(filter_str.data() + position + 1,
                                         close_position - position - 1));
}

//
// Scans for the vector filter delimiter `=>` that is followed by `[` (after
// optional whitespace). This distinguishes the vector KNN delimiter from QMA
// blocks which use `=> {`.
//
size_t FindVectorDelimiter(absl::string_view expr) {
  size_t pos = 0;
  while ((pos = expr.find(kVectorFilterDelimiter, pos)) !=
         absl::string_view::npos) {
    // Skip whitespace after =>
    size_t after = pos + kVectorFilterDelimiter.size();
    while (after < expr.size() && std::isspace(expr[after])) {
      after++;
    }
    if (after < expr.size() && expr[after] == '[') {
      return pos;  // This is the vector delimiter
    }
    pos += kVectorFilterDelimiter.size();  // Continue searching
  }
  return absl::string_view::npos;  // No vector delimiter found
}

//
// We don't have values for the $ substitution yet. so we break the parsing into
// two pieces
//
absl::Status query::SearchParameters::PreParseQueryString() {
  // Validate the query string's length.
  if (parse_vars.query_string.length() > options::GetQueryStringBytes()) {
    return absl::InvalidArgumentError(
        absl::StrCat("Query string is too long, max length is ",
                     options::GetQueryStringBytes(), " bytes."));
  }
  auto query_string = absl::string_view(parse_vars.query_string);
  VMSDK_LOG(DEBUG, nullptr)
      << "Query: '" << vmsdk::config::RedactIfNeeded(parse_vars.query_string)
      << "'";
  auto pos = FindVectorDelimiter(query_string);
  absl::string_view vector_filter;
  // If the delimiter is not found (ie - non vector query), treat the whole
  // string as pre-filter.
  if (pos == absl::string_view::npos) {
    parse_vars.filter_expression = absl::StripAsciiWhitespace(query_string);
  } else {
    parse_vars.filter_expression =
        absl::StripAsciiWhitespace(query_string.substr(0, pos));
    vector_filter = absl::StripAsciiWhitespace(
        query_string.substr(pos + kVectorFilterDelimiter.size()));
  }
  VMSDK_RETURN_IF_ERROR(ParseFilter());
  if (!filter_parse_results.root_predicate && vector_filter.empty() &&
      !filter_parse_results.is_match_all) {
    // Return an error if no valid pre-filter and no vector filter is provided.
    return absl::InvalidArgumentError("Invalid query string syntax");
  }
  // Optionally parse the vector filter if it exists.
  if (!vector_filter.empty()) {
    if (filter_parse_results.root_predicate) {
      ++Metrics::GetStats().query_hybrid_requests_cnt;
    } else {
      // Pure vector query
      ++Metrics::GetStats().query_vector_requests_cnt;
    }
    VMSDK_RETURN_IF_ERROR(ParseKNN(*this, vector_filter)).SetPrepend()
        << "Error parsing vector similarity parameters: `" << vector_filter
        << "`. ";
    // Validate the index exists and is a vector index.
    VMSDK_ASSIGN_OR_RETURN(auto index, index_schema->GetIndex(attribute_alias));
    knn = KnnQuery::Create(index);
    if (!knn) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Index field `", attribute_alias, "` is not a Vector index "));
    }
    if (parse_vars.score_as_string.empty()) {
      VMSDK_ASSIGN_OR_RETURN(
          score_as, index_schema->DefaultReplyScoreAs(attribute_alias));
    } else {
      score_as = vmsdk::MakeUniqueValkeyString(parse_vars.score_as_string);
    }
  }

  // Pure non-vector query (no vector filter)
  if (vector_filter.empty() && filter_parse_results.root_predicate) {
    ++Metrics::GetStats().query_nonvector_requests_cnt;
  }

  // Detect VectorRangePredicate nodes in the filter tree. Single-VR model:
  // the matched distance is carried in Neighbor::distance, not a score-slot
  // side channel. Reject unsupported VR query shapes here, where both the VR
  // count and the KNN state (attribute_alias set by ParseKNN) are known.
  if (filter_parse_results.root_predicate) {
    const size_t vr_count =
        CountVectorRangePredicates(filter_parse_results.root_predicate.get());
    has_vector_range = vr_count > 0;

    // A KNN query with a VECTOR_RANGE predicate in its pre-filter is not
    // supported. A KNN query has attribute_alias set (IsVectorQuery),
    // so any VR predicate here lives in the pre-filter component.
    if (vr_count > 0 && IsVectorQuery()) {
      return absl::InvalidArgumentError(
          "VECTOR_RANGE predicates are not supported in the filter of a KNN "
          "query");
    }
    // More than one VECTOR_RANGE predicate is not supported: each neighbor
    // carries exactly one VR distance (Neighbor::distance).
    if (vr_count > 1) {
      return absl::InvalidArgumentError(
          "Only a single VECTOR_RANGE predicate is supported per query");
    }

    if (has_vector_range) {
      auto validate = ForEachVectorRangePredicate(
          filter_parse_results.root_predicate.get(),
          [&](VectorRangePredicate *vr_pred) -> absl::Status {
            VMSDK_ASSIGN_OR_RETURN(
                auto index, index_schema->GetIndex(vr_pred->GetAlias()),
                _.SetPrepend() << "Vector range field validation failed: ");
            if (index->GetIndexerType() != indexes::IndexerType::kHNSW &&
                index->GetIndexerType() != indexes::IndexerType::kFlat) {
              return absl::InvalidArgumentError(
                  absl::StrCat("'", vr_pred->GetAlias(),
                               "' is not indexed as a vector field"));
            }
            return absl::OkStatus();
          });
      VMSDK_RETURN_IF_ERROR(validate);
    }
  }
  return absl::OkStatus();
}

// Resolves query parameters and validates index-specific options. Sparse
// payloads are size-checked before copying; cancellable decoding runs later.
absl::Status PostParseVectorParameters(query::SearchParameters &parameters) {
  VMSDK_ASSIGN_OR_RETURN(
      auto k_string,
      SubstituteParam(parameters, parameters.parse_vars.k_string));
  VMSDK_ASSIGN_OR_RETURN(parameters.k, vmsdk::To<unsigned>(k_string));

  VMSDK_ASSIGN_OR_RETURN(
      auto query_blob,
      SubstituteParam(parameters, parameters.parse_vars.query_vector_string));

  VMSDK_RETURN_IF_ERROR(parameters.knn->Validate(parameters, query_blob));
  parameters.query = query_blob;
  if (!parameters.parse_vars.ef_string.empty()) {
    VMSDK_ASSIGN_OR_RETURN(
        auto ef_string,
        SubstituteParam(parameters, parameters.parse_vars.ef_string));
    VMSDK_ASSIGN_OR_RETURN(parameters.ef, vmsdk::To<unsigned>(ef_string));
  }

  if (!parameters.parse_vars.hybrid_policy_string.empty()) {
    if (!parameters.filter_parse_results.root_predicate &&
        !parameters.inkeys.has_value()) {
      return absl::InvalidArgumentError(
          "hybrid query attributes were sent for a non-hybrid query");
    }
    VMSDK_ASSIGN_OR_RETURN(
        auto hybrid_policy_string,
        SubstituteParam(parameters,
                        parameters.parse_vars.hybrid_policy_string));
    if (absl::EqualsIgnoreCase(hybrid_policy_string, "BATCHES")) {
      parameters.hybrid_policy = HybridPolicy::kBatches;
    } else if (absl::EqualsIgnoreCase(hybrid_policy_string, "ADHOC_BF")) {
      parameters.hybrid_policy = HybridPolicy::kAdHocBruteForce;
    } else {
      return absl::InvalidArgumentError("invalid hybrid policy was given");
    }
  }

  if (!parameters.parse_vars.score_as_string.empty()) {
    VMSDK_ASSIGN_OR_RETURN(
        auto score_as_string,
        SubstituteParam(parameters, parameters.parse_vars.score_as_string));
    parameters.score_as = vmsdk::MakeUniqueValkeyString(score_as_string);
  }
  return absl::OkStatus();
}

absl::Status PostParseVectorRangeParameters(
    query::SearchParameters &parameters) {
  return ForEachVectorRangePredicate(
      parameters.filter_parse_results.root_predicate.get(),
      [&](VectorRangePredicate *vr_pred) -> absl::Status {
        // Resolve the radius $param if the radius was specified as a parameter.
        if (!vr_pred->GetRadiusParamName().empty()) {
          auto radius_param_key =
              absl::StrCat("$", vr_pred->GetRadiusParamName());
          VMSDK_ASSIGN_OR_RETURN(
              auto radius_string, SubstituteParam(parameters, radius_param_key),
              _.SetPrepend()
                  << "Error resolving vector range radius parameter: ");
          double radius;
          // SimpleAtod accepts "nan", which no distance is within and which
          // the filter parser already rejects as a literal radius. IsNaN
          // reads the bits, since the build uses -ffast-math.
          if (!absl::SimpleAtod(std::string(radius_string), &radius) ||
              indexes::scoring::IsNaN(static_cast<float>(radius))) {
            return absl::InvalidArgumentError(
                absl::StrCat("VECTOR_RANGE radius '", radius_string,
                             "' is not a valid number"));
          }
          if (radius < 0) {
            return absl::InvalidArgumentError(
                "VECTOR_RANGE radius must be non-negative");
          }
          vr_pred->SetRadius(radius);
        }

        // Resolve EF_RUNTIME if it was specified as a $param. The coordinator
        // fans out the resolved value.
        if (!vr_pred->GetEfRuntimeParamName().empty()) {
          VMSDK_ASSIGN_OR_RETURN(
              auto ef_string,
              SubstituteParam(
                  parameters,
                  absl::StrCat("$", vr_pred->GetEfRuntimeParamName())),
              _.SetPrepend()
                  << "Error resolving vector range EF_RUNTIME parameter: ");
          VMSDK_ASSIGN_OR_RETURN(auto ef_runtime,
                                 ParseVectorRangeEfRuntime(ef_string));
          vr_pred->SetEfRuntime(ef_runtime);
        }

        // Resolve the vector blob parameter from PARAMS.
        auto blob_param_key = absl::StrCat("$", vr_pred->GetVectorParamName());
        VMSDK_ASSIGN_OR_RETURN(
            auto resolved_blob, SubstituteParam(parameters, blob_param_key),
            _.SetPrepend() << "Error resolving vector range blob parameter: ");

        // Validate vector blob dimensions match the index.
        VMSDK_ASSIGN_OR_RETURN(
            auto index, parameters.index_schema->GetIndex(vr_pred->GetAlias()));
        auto *vector_index = dynamic_cast<indexes::VectorBase *>(index.get());
        if (static_cast<int>(resolved_blob.size()) !=
            vector_index->GetVectorDataSize()) {
          return absl::InvalidArgumentError(
              absl::StrCat("Vector blob size (", resolved_blob.size(),
                           ") does not match index dimensions (",
                           vector_index->GetVectorDataSize(), ")"));
        }

        vr_pred->SetQueryVector(std::string(resolved_blob));
        return absl::OkStatus();
      });
}

absl::Status query::SearchParameters::PostParseQueryString() {
  if (IsVectorQuery()) {
    VMSDK_RETURN_IF_ERROR(PostParseVectorParameters(*this)).SetPrepend()
        << "Error parsing vector similarity parameters: ";
  }

  // Resolve PARAMS for any vector range predicates in the filter tree.
  if (has_vector_range) {
    VMSDK_RETURN_IF_ERROR(PostParseVectorRangeParameters(*this)).SetPrepend()
        << "Error parsing vector range parameters: ";
  }

  // Counted after any re-parse, so the counters describe the tree that runs.
  IncrementQueryOperationMetrics(filter_parse_results.query_operations);
  return absl::OkStatus();
}

ContentProcessing SearchParameters::GetContentProcessing() const {
  if (NoProcessingRequired()) {
    return kNoContent;
  }
  // Currently, ContentAvailable isn't detected. Future use case.
  // Revalidation reads the text index to evaluate a text predicate and to
  // rescore a tag predicate (document length), so either must wait for
  // in-flight mutations to be indexed.
  const QueryOperations ops = filter_parse_results.query_operations;
  const bool rescores_tag =
      (ops & QueryOperations::kContainsTag) && ScoreIsRelevance();
  if ((ops & QueryOperations::kContainsText) ||
      (rescores_tag && index_schema->GetTextIndexSchema())) {
    return kContentionCheckRequired;
  }
  return kContentRequired;
}

}  // namespace valkey_search::query
