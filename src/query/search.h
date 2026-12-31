/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_QUERY_SEARCH_H_
#define VALKEYSEARCH_SRC_QUERY_SEARCH_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "src/attribute_data_type.h"
#include "src/commands/filter_parser.h"
#include "src/index_schema.h"
#include "src/indexes/index_base.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/sparse.h"
#include "src/indexes/vector_base.h"
#include "src/query/predicate.h"
#include "src/query/query_context.h"
#include "src/utils/cancel.h"
#include "src/valkey_search_options.h"
#include "third_party/hnswlib/hnswlib.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/sharded_atomic.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/time_sliced_mrmw_mutex.h"

namespace valkey_search::query {

enum class SearchMode {
  kLocal,  // Search executed on local node/instance
  kRemote  // Search executed as part of distributed operation (from
           // coordinator)
};

enum class SortOrder { kAscending, kDescending };

enum class HybridPolicy {
  kAuto,
  kBatches,
  kAdHocBruteForce,
};

struct SortByParameter {
  std::string field;
  SortOrder order{SortOrder::kAscending};
};

// HASH files the SORTBY value under the hash field, since the alias may be
// another attribute's field; JSON under the alias, as a whole record shows it.
// Gotcha: a JSON path without `$` equal to the alias then shows it in RETURN.
struct SortByKey {
  SortByKey(const IndexSchema &schema, absl::string_view sortby_alias);

  std::string lookup_key;

  RecordsMap::const_iterator Find(const RecordsMap &contents) const {
    return contents.find(lookup_key);
  }
};

// Copies a row's SORTBY value from the alias to lookup_key, for rows from a
// shard that predates sortby_keyed_by_lookup_key.
void RefileAliasSortByValue(RecordsMap &contents, absl::string_view lookup_key,
                            absl::string_view alias);

constexpr int64_t kTimeoutMS{50000};
constexpr size_t kMaxTimeoutMs{60000};
constexpr absl::string_view kOOMMsg{
    "OOM command not allowed when used memory > 'maxmemory'"};
constexpr absl::string_view kFailedPreconditionMsg{
    "Index or slot consistency check failed"};
constexpr absl::string_view kTimeoutMsg{
    "Search operation cancelled due to timeout"};
constexpr absl::string_view kQueueDepthMsg{"Search query queue depth exceeded"};
// Reported when the reader thread pool refuses to schedule a search because it
// has entered stop mode (this node is shutting down).
constexpr absl::string_view kShuttingDownMsg{
    "Search request rejected: the reader thread pool is shutting down"};
constexpr uint32_t kDialect{2};

// Parser keywords
constexpr absl::string_view kParamsParam{"PARAMS"};
constexpr absl::string_view kDialectParam{"DIALECT"};
constexpr absl::string_view kLimitParam{"LIMIT"};
constexpr absl::string_view kNoContentParam{"NOCONTENT"};
constexpr absl::string_view kReturnParam{"RETURN"};
constexpr absl::string_view kSortByParam{"SORTBY"};
constexpr absl::string_view kTimeoutParam{"TIMEOUT"};
constexpr absl::string_view kAsParam{"AS"};
constexpr absl::string_view kLocalOnly{"LOCALONLY"};
constexpr absl::string_view kAllShards{"ALLSHARDS"};
constexpr absl::string_view kSomeShards{"SOMESHARDS"};
constexpr absl::string_view kConsistent{"CONSISTENT"};
constexpr absl::string_view kInconsistent{"INCONSISTENT"};
constexpr absl::string_view kWithSortKeysParam{"WITHSORTKEYS"};
constexpr absl::string_view kWithScoresParam{"WITHSCORES"};
constexpr absl::string_view kVectorFilterDelimiter{"=>"};
constexpr absl::string_view kSlop{"SLOP"};
constexpr absl::string_view kScorer{"SCORER"};
constexpr absl::string_view kInorder{"INORDER"};
constexpr absl::string_view kVerbatim{"VERBATIM"};
constexpr absl::string_view kInkeysParam{"INKEYS"};

struct LimitParameter {
  uint64_t first_index{0};
  uint64_t number{10};
};

struct ReturnAttribute {
  vmsdk::UniqueValkeyString identifier;
  vmsdk::UniqueValkeyString attribute_alias;
  vmsdk::UniqueValkeyString alias;
};

inline std::ostream &operator<<(std::ostream &os, const ReturnAttribute &r) {
  os << vmsdk::ToStringView(r.identifier.get());
  if (r.alias) {
    os << "[alias: " << vmsdk::ToStringView(r.alias.get()) << ']';
  }
  return os;
}

struct SearchParameters;

// One KNN arm. The coordinator validates options and keeps the ranking policy.
// Each executing shard decodes its own query once, before any early return.
class KnnQuery {
 public:
  // Hybrid arms consume one command budget, including repeated PARAMS.
  struct Budget {
    size_t sparse_bytes_left{indexes::Sparse::kMaxVectorBytes};
  };

  static std::shared_ptr<KnnQuery> Create(
      const std::shared_ptr<indexes::IndexBase> &index);
  virtual ~KnnQuery() = default;
  virtual absl::Status Validate(SearchParameters &params,
                                absl::string_view blob) const = 0;
  virtual absl::Status Decode(SearchParameters &params) = 0;
  virtual absl::StatusOr<std::vector<indexes::Neighbor>> Search(
      const SearchParameters &params, vmsdk::ReaderMutexLock &lock) const = 0;
  virtual absl::StatusOr<float> RecomputeDistance(
      const AttributeDataType &type, const RecordsMap &records,
      absl::string_view identifier, absl::string_view query) const = 0;
  virtual void ToSimilarity(std::vector<indexes::Neighbor> &hits) const = 0;
  virtual bool PreferSmallerKey() const = 0;
  virtual bool IsFatal(const absl::Status &status) const = 0;
};

struct SerializationRange;

// The two orders results are ranked in: by relevance, highest score first, or
// by distance, nearest first. Ties go by key ascending, so a sort by either is
// total and deterministic. (The cluster merge's KNN cut is a heap that keeps
// the first of equally distant results to arrive, so an exact tie at a
// shard's content limit can cost a bounded query its restart -- never its
// result.) Function objects, so sorts inline them.
struct RanksBeforeByRelevance {
  bool operator()(const indexes::Neighbor &a,
                  const indexes::Neighbor &b) const {
    if (a.score != b.score) {
      return a.score > b.score;
    }
    return a.external_id->Str() < b.external_id->Str();
  }
};
struct RanksBeforeByDistance {
  bool operator()(const indexes::Neighbor &a,
                  const indexes::Neighbor &b) const {
    if (a.distance != b.distance) {
      return a.distance < b.distance;
    }
    return a.external_id->Str() < b.external_id->Str();
  }
};

//
// The output of the query pipeline
//
struct SearchResult {
  absl::Status status;
  size_t total_count;
  std::vector<indexes::Neighbor> neighbors;
  // True if neighbors were limited using LIMIT count with a buffer multiplier.
  bool is_limited_with_buffer;
  // True if neighbors were offset using LIMIT first_index.
  bool is_offsetted;

  // Constructor with automatic trimming based on query requirements
  SearchResult(size_t total_count, std::vector<indexes::Neighbor> neighbors,
               const SearchParameters &parameters,
               bool trim_offset_in_background = false);
  // Constructor for borrowed results — trims then materializes survivors.
  SearchResult(size_t total_count,
               std::vector<indexes::BorrowedNeighbor> borrowed,
               const SearchParameters &parameters,
               bool trim_offset_in_background = false);
  // Get the range of neighbors to serialize in response.
  SerializationRange GetSerializationRange(
      const SearchParameters &parameters,
      std::optional<size_t> override_size = std::nullopt) const;
  // Drops the neighbors before the LIMIT offset, as construction does when
  // asked to trim it; for a result kept whole to be inspected first. No-op
  // once applied.
  void ApplyOffset(const SearchParameters &parameters);

  SearchResult();

 private:
  template <typename T>
  void TrimResults(std::vector<T> &vec, const SearchParameters &parameters,
                   bool trim_offset_in_background);
};

//
// Describes the Content Processing that a query requires. Each
// of these cases has different implications for how the query is processed
// and whether it can run exclusively in the background or needs to fetch data
// using the mainthread.
//
enum ContentProcessing {
  //
  // These first two cases do not require any validation of mutation, nor
  // any content be fetched from the database. Thus the entire processing
  // can be done on the background thread and the notification of completion
  // is called from a background thread. QueryCompleteBackground
  //
  kNoContent,         // No Content needed.
  kContentAvailable,  // Content needed, but can be sourced by indexes
                      // (reserved)
  //
  // These two cases require content only available to the mainthread.
  // Completion is done from the mainthread. QueryCompletedMainThread
  // Because a switch to the mainthread is required, the keys must be
  // revalidated in case of a mutation. The difference between the two
  // cases is whether that validation process could contend with mutations
  // from a background thread.
  //
  kContentRequired,          // Content, but no contention check is needed
  kContentionCheckRequired,  // Content and contention check is required.
};

// Returns the process-global count of currently-live SearchParameters objects
// (including all derived query/aggregate command types). A SearchParameters is
// alive for the entire duration of a (possibly asynchronous) query operation -
// while it is queued on the reader thread pool, awaiting main-thread
// completion, or pending background cleanup - and it holds a shared_ptr to the
// IndexSchema it queries. Tests use this (via the developer-visible INFO field
// search_async_queries_in_flight) to wait until all query operations have
// drained before shutting the server down, so that an in-flight query does not
// leave the index reachable-but-unreleased and get reported as a leak at
// process exit under ASAN.
int64_t GetSearchParametersInFlight();

namespace detail {
// RAII counter for GetSearchParametersInFlight(). Held as a member of
// SearchParameters so that *every* constructor (including the defaulted move
// constructor) increments the count and the destructor decrements it exactly
// once, regardless of how the object was created.
class SearchParametersInFlightGuard {
 public:
  SearchParametersInFlightGuard();
  SearchParametersInFlightGuard(const SearchParametersInFlightGuard &);
  SearchParametersInFlightGuard(SearchParametersInFlightGuard &&) noexcept;
  SearchParametersInFlightGuard &operator=(
      const SearchParametersInFlightGuard &) = default;
  SearchParametersInFlightGuard &operator=(
      SearchParametersInFlightGuard &&) noexcept = default;
  ~SearchParametersInFlightGuard();
  // Drops this object out of the count early, for an operation whose query is
  // over while the object itself lives on (a cursor holding its output). The
  // flag keeps the destructor from decrementing the count a second time.
  void Terminate();

 private:
  bool terminated_{false};
};
}  // namespace detail

// Implemented by a command whose cluster fan-out may bound per-shard content
// (valkey-search#1324): each shard then sends content for only its first E_i
// results, and the command is re-run once with full content when the merged
// results it needs are not all covered (query/fanout_content_bounding.h).
class BoundedContentCapable {
 public:
  virtual ~BoundedContentCapable() = default;
  // How many of `result`'s merged, ranked neighbors, from the first, must
  // carry content for the reply.
  virtual size_t ContentNeededEnd(const SearchResult &result) const = 0;
  // Re-runs `self`'s fan-out, on the main thread, with full content from
  // every shard, the current cluster topology and the time left, and
  // completes it as usual. Never bounds content again.
  virtual void RestartWithFullContent(
      std::unique_ptr<SearchParameters> self) const = 0;
};

struct SearchParameters {
  mutable cancel::Token cancellation_token;
  virtual ~SearchParameters() = default;
  uint32_t db_num{0};
  std::shared_ptr<IndexSchema> index_schema;
  std::string index_schema_name;
  std::string attribute_alias;
  vmsdk::UniqueValkeyString score_as;
  std::string query;
  std::shared_ptr<KnnQuery> knn;
  // In fanout only the local responder holds the decoded query for local hits.
  const KnnQuery *ExecutedKnn() const {
    return local_responder_ ? local_responder_->knn.get() : knn.get();
  }
  uint32_t dialect{kDialect};
  uint32_t db_num_{0};
  bool local_only{false};
  bool enable_partial_results{options::GetPreferPartialResults().GetValue()};
  bool enable_consistency{options::GetPreferConsistentResults().GetValue()};
  int k{0};
  std::optional<unsigned> ef;
  HybridPolicy hybrid_policy{HybridPolicy::kAuto};
  LimitParameter limit;
  std::optional<absl::flat_hash_set<std::string>> inkeys;
  uint64_t timeout_ms{0};
  bool no_content{false};
  // True when the caller asked for the whole record, alongside whatever
  // `return_attributes` names:
  //
  //   all_content  return_attributes   fetched
  //   -----------  -----------------   -------------------------------------
  //   false        empty               nothing   (NOCONTENT, RETURN 0, LOAD 0)
  //   false        list                just that list
  //   true         empty               the whole record   (LOAD *)
  //   true         list                the whole record *and* that list
  //
  // The last row is why this is a flag rather than "the list is empty". The
  // two key types spell a whole-record fetch differently: a HASH fetch asks
  // for no identifier in particular and the scan keeps every field, while a
  // JSON fetch must name the root `$` explicitly. So on JSON the root can sit
  // in the identifier list next to the named paths a pipeline stage needs,
  // and both are fetched together; on HASH the named list is redundant.
  //
  // FT.AGGREGATE sets this from `LOAD *`. FT.SEARCH derives it in
  // PostParseQueryString, where a bare search means the whole record.
  bool all_content{false};
  // Set on deserialized fanout requests when the originating command's
  // derived parameters require content processing despite no_content.
  bool force_content_processing{false};
  // False when the coordinator predates accepts_sortby_lookup_key.
  bool sortby_by_lookup_key{true};
  // Bounded content fan-out, shard side: when set, results are still ranked
  // and returned up to the limit, but content is resolved only for the first
  // `content_limit` of them. See query/fanout_content_bounding.h.
  std::optional<uint64_t> content_limit;
  FilterParseResults filter_parse_results;
  // True when the filter tree contains a (single) VectorRangePredicate. In the
  // single-VR model the matched distance is carried in Neighbor::distance;
  // there is no per-predicate score-slot side channel.
  bool has_vector_range{false};
  std::vector<ReturnAttribute> return_attributes;
  bool inorder{false};
  std::optional<uint32_t> slop;
  bool verbatim{false};
  // Seeded from the `default-scorer` config; an explicit SCORER overrides it.
  indexes::scoring::ScorerType scorer{static_cast<indexes::scoring::ScorerType>(
      options::GetDefaultScorer().GetValue())};
  coordinator::IndexFingerprintVersion index_fingerprint_version;
  uint64_t slot_fingerprint{0};
  SearchResult search_result;
  // CPU time metric charged by ResolveContent; null for local searches.
  vmsdk::ShardedAtomic<uint64_t> *content_resolution_cpu_time_usec{nullptr};
  struct ParseTimeVariables {
    // Members of this struct are only valid during the parsing of
    // VectorSearchParameters on the mainthread. They get cleared
    // at the end of the parse to ensure no dangling pointers.
    absl::string_view query_string;
    // The filter (non-vector) portion of query_string.
    absl::string_view filter_expression;
    absl::string_view score_as_string;
    absl::string_view query_vector_string;
    KnnQuery::Budget knn_budget;
    absl::string_view k_string;
    absl::string_view ef_string;
    absl::string_view hybrid_policy_string;
    //
    // A Map of param names to values. The target of the map is a pair
    // that is the string of the value AND a reference count so that we can
    // detect unused parameters.
    // Marked mutable so that const parsing functions can bump the ref-count
    mutable absl::flat_hash_map<absl::string_view,
                                std::pair<int, absl::string_view>>
        params;
    void ClearAtEndOfParse() {
      query_string = absl::string_view();
      filter_expression = absl::string_view();
      score_as_string = absl::string_view();
      query_vector_string = absl::string_view();
      k_string = absl::string_view();
      ef_string = absl::string_view();
      hybrid_policy_string = absl::string_view();
      params.clear();
    }
  } parse_vars;
  // Set for a VSIM arm carrying a FILTER: the filter decides which documents
  // the vector search considers and must not touch the score, so the hybrid
  // text score is suppressed even when the filter holds a text predicate. See
  // ApplyHybridTextScore.
  bool vector_score_only{false};
  bool IsNonVectorQuery() const { return attribute_alias.empty(); }
  bool IsVectorQuery() const { return !IsNonVectorQuery(); }
  // True when Neighbor.score is a relevance score, false when it is a KNN
  // distance.
  bool ScoreIsRelevance() const;
  // Indicates whether the search requires complete results (neighbors/keys) to
  // be able to return correct results. An example of this is when sorting on a
  // particular field is needed on the results. This should be overridden in
  // derived classes if needed. The default implementation returns false.
  virtual bool RequiresCompleteResults() const {
    return sortby_parameter.has_value() || inkeys.has_value();
  }

  // Non-null for a command whose cluster fan-out may bound per-shard content.
  // Opt-in: commands that post-process the full candidate set keep the
  // default.
  virtual const BoundedContentCapable *bounded_content() const {
    return nullptr;
  }

  // True when the search needs no post-search processing: a NOCONTENT reply
  // where nothing (e.g. SORTBY) requires loading and reordering the full result
  // set first. When true, the query can complete on the background thread and
  // skip content loading.
  virtual bool NoProcessingRequired() const {
    return !force_content_processing && no_content &&
           !sortby_parameter.has_value();
  }

  virtual absl::Status PreParseQueryString();
  // Parses filter_expression into filter_parse_results; may run again once a
  // command has read VERBATIM / INORDER / SLOP.
  absl::Status ParseFilter();
  virtual absl::Status PostParseQueryString();
  // Virtual so specialized parameter types (e.g. FT.HYBRID's fused-result
  // resolver) can force a particular content-processing mode.
  virtual ContentProcessing GetContentProcessing() const;

  // The sortby parameter, populated by FT.SEARCH SORTBY clause or
  // deserialized from gRPC requests. Available to all query operations.
  std::optional<SortByParameter> sortby_parameter;
  //
  // Called when the query is complete and results are ready to be sent back to
  // the client.
  //
  // Note form the parameter, that ownership is specifically passed back to the
  // caller. Paranoid implementations of these functions could start with
  // the code: CHECK(this == self.get());
  //
  // Before handing `self` to another thread, release main-only state.
  //
  virtual void QueryCompleteBackground(
      std::unique_ptr<SearchParameters> self) = 0;
  virtual void QueryCompleteMainThread(
      std::unique_ptr<SearchParameters> self) = 0;

  // Tracks how many times this query has been blocked during content
  // resolution due to contention with in-flight mutations.
  unsigned int content_resolution_blocked_{0};

  // In CME, when a LocalResponderSearch is used, the neighbors of that
  // operation get moved into this operation. But the neighbors has string_view
  // references into the return_attributes of the owning operation. So in order
  // to avoid a use-after-free we retain the LocalResponderSearch until this
  // operation is destroyed.
  std::unique_ptr<SearchParameters> local_responder_;

  SearchParameters() = default;
  SearchParameters(uint64_t timeout_ms, cancel::Token token, uint32_t db_num)
      : timeout_ms(timeout_ms),
        cancellation_token(std::move(token)),
        db_num_(db_num) {}

  SearchParameters(SearchParameters &&) = default;

  // Declares the query operation finished, so that it no longer counts in
  // GetSearchParametersInFlight() even though this object is still alive.
  void DeclareOperationTerminated() { in_flight_guard_.Terminate(); }

 private:
  // Keeps GetSearchParametersInFlight() in sync with this object's lifetime.
  // Declared last so it is destroyed first; its position does not otherwise
  // matter since construction/destruction of any SearchParameters adjusts the
  // count by exactly one.
  detail::SearchParametersInFlightGuard in_flight_guard_;
};

// Indicates the range of neighbors to serialize in a search response.
struct SerializationRange {
  size_t start_index;
  size_t end_index;
  size_t count() const { return end_index - start_index; }
  static SerializationRange All() {
    return {0, std::numeric_limits<size_t>::max()};
  }
  auto operator<=>(const SerializationRange &other) const = default;
};

// Callback to be called when the search is done.
using SearchResponseCallback =
    absl::AnyInvocable<void(absl::Status, std::unique_ptr<SearchParameters>)>;

absl::Status Search(SearchParameters &parameters, SearchMode search_mode);

// Schedules `parameters` on `thread_pool`; the search and its completion run
// on a pool worker. Returns UnavailableError (kShuttingDownMsg) if the pool
// refuses the task because it is in stop mode: in that case the search will
// never run and nothing will call the parameters' completion path, so the
// caller owns terminating whatever is waiting on the query. `parameters` is
// consumed either way.
absl::Status SearchAsync(std::unique_ptr<SearchParameters> parameters,
                         vmsdk::ThreadPool *thread_pool,
                         SearchMode search_mode);

// All arms on a shard share one status. A recoverable failure must not mask
// an invalid ranking or a required consistency check, in either callback order.
inline bool PreferArmError(absl::StatusCode current, absl::StatusCode next,
                           bool consistent) {
  auto priority = [consistent](absl::StatusCode code) {
    if (consistent && code == absl::StatusCode::kFailedPrecondition) {
      return 3;
    }
    if (code == absl::StatusCode::kInvalidArgument) {
      return 2;
    }
    return code == absl::StatusCode::kOk ? 0 : 1;
  };
  return priority(next) > priority(current);
}

// Test-only: returns an error if arm `arm_index` is forced to fail, else OK.
absl::Status ForcedMultiArmFailure(size_t arm_index);

absl::StatusOr<std::vector<indexes::Neighbor>> MaybeAddIndexedContent(
    absl::StatusOr<std::vector<indexes::Neighbor>> results,
    const SearchParameters &parameters);

class Predicate;
// Defined in the header to support testing
size_t EvaluateFilterAsPrimary(
    const SearchParameters &parameters, const Predicate *predicate,
    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> &entries_fetchers,
    bool negate, float or_weight_multiplier = 1.0f, bool *truncated = nullptr,
    size_t range_probe_limit = SIZE_MAX)
    ABSL_SHARED_LOCKS_REQUIRED(parameters.index_schema->GetTimeSlicedMutex());

// Defined in the header to support testing
absl::StatusOr<std::vector<indexes::Neighbor>> PerformVectorSearch(
    indexes::VectorBase *vector_index, const SearchParameters &parameters,
    QueryContext &query_ctx);

// Vector Range query (no KNN): returns the keys matching the filter, with the
// VR distance in Neighbor::distance, in key order. A query that is only the VR
// predicate and has no INKEYS delegates to VectorBase::SearchRange. INKEYS is
// evaluated directly as the complete candidate set; other compound queries
// evaluate the full predicate tree per fetched key.
absl::StatusOr<std::vector<indexes::Neighbor>> SearchVectorRangeQuery(
    const SearchParameters &parameters, QueryContext &query_ctx)
    ABSL_SHARED_LOCKS_REQUIRED(parameters.index_schema->GetTimeSlicedMutex());

std::priority_queue<std::pair<float, hnswlib::labeltype>>
CalcBestMatchingPrefilteredKeys(
    const SearchParameters &parameters,
    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> &entries_fetchers,
    indexes::VectorBase *vector_index, size_t qualified_entries,
    QueryContext &query_ctx);

// Returns the single VECTOR_RANGE predicate in `parameters`, or nullptr.
const VectorRangePredicate *GetVectorRangePredicate(
    const SearchParameters &parameters);

// Returns the distance score field name for the single VR predicate in the
// query: the $yield_distance_as (or AS) name if set, otherwise "" (empty).
// Redisearch parity: a VECTOR_RANGE distance is surfaced ONLY under an explicit
// alias — there is no default "__<alias>_score" field — so an empty name here
// suppresses the field wherever emission is gated on a non-empty name. Also
// returns "" when the query has no VR predicate.
std::string GetVrScoreFieldName(const SearchParameters &parameters);

// The name to re-file an older shard's SORTBY values under, or nullopt. A whole
// hash, or a RETURN of the sort field, already has the field, and an
// alias-named entry there is a real field.
std::optional<std::string> OldShardSortByRefileKey(
    const SearchParameters &parameters);

// Count the number of VectorRangePredicate nodes in the predicate tree. Used
// at parse time to reject unsupported multi-VR queries (single-VR only).
// Returns 0 when predicate is null.
size_t CountVectorRangePredicates(const Predicate *predicate);

// Check if no results should be returned based on limit parameters
bool ShouldReturnNoResults(const SearchParameters &parameters);

// INFO counters, for behavioral tests: the non-vector fetch-cap counter, the
// VECTOR_RANGE truncation counter, and the HNSW range exact-scan counter for
// `fallback` (0 for kNone).
int64_t GetNonVectorResultsFetchedLimitedCount();
int64_t GetVectorRangeResultsFetchedLimitedCount();
int64_t GetVectorRangeFallbackCount(indexes::RangeFallback fallback);

// Scans for the vector filter delimiter `=>` that is followed by `[` (after
// optional whitespace). Returns the position of `=>` or npos if not found.
// Exposed for testing.
size_t FindVectorDelimiter(absl::string_view expr);

// Scores admitted candidates in place by walking the predicate tree per
// document. Sorting and trimming to the requested limit happen later in
// SearchResult::TrimResults. `query_ctx` is the query's, so leaves resolved
// while filtering are reused here.
void ScoreTextQuery(const Predicate *root_predicate,
                    std::vector<indexes::BorrowedNeighbor> &candidates,
                    QueryContext &query_ctx);

// A revalidated document's tags for the predicate's field, read from the
// fetched record rather than the index, which may not reflect the mutation yet.
// nullopt when the record has no such field.
std::optional<absl::flat_hash_set<absl::string_view>> ReadRecordTags(
    const RecordsMap &records, const TagPredicate &predicate);

// Main-thread rescoring of one revalidated document, through the same ScoreNode
// walk ScoreTextQuery runs so the result is on the shard-side scale.
// `query_ctx` must be in kShortLocks: this runs outside any time-sliced read
// phase and never acquires that mutex. nullopt when ScoreNode re-derives a
// non-match; callers score 0 rather than drop the document.
std::optional<float> RecomputeDocumentScore(const Predicate *root_predicate,
                                            const InternedStringPtr &key,
                                            QueryContext &query_ctx,
                                            const RecordsMap &records);

}  // namespace valkey_search::query
#endif  // VALKEYSEARCH_SRC_QUERY_SEARCH_H_
