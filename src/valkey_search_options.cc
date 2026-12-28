/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */
#include "valkey_search_options.h"

#include <string_view>
#include <vector>

#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "src/indexes/svs_limits.h"
#include "valkey_search.h"
#include "version.h"
#include "vmsdk/src/concurrency.h"
#include "vmsdk/src/huge_page_allocation.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/thread_pool.h"

namespace valkey_search {
namespace options {

constexpr uint32_t kHNSWDefaultBlockSize{10240};
constexpr uint32_t kHNSWMinimumBlockSize{0};
constexpr uint32_t kDefaultFTInfoTimeoutMs{5000};
constexpr uint32_t kMinimumFTInfoTimeoutMs{100};
constexpr uint32_t kMaximumFTInfoTimeoutMs{300000};
constexpr uint32_t kDefaultFTInfoRpcTimeoutMs{2500};
constexpr uint32_t kMinimumFTInfoRpcTimeoutMs{100};
constexpr uint32_t kMaximumFTInfoRpcTimeoutMs{300000};

namespace {

/// Check that the new value for configuration item `hnsw-block-size` confirms
/// to the allowed values.
absl::Status ValidateHNSWBlockSize(long long new_value) {
  if (new_value < kHNSWMinimumBlockSize || new_value > UINT32_MAX) {
    return absl::InvalidArgumentError(
        absl::StrFormat("Block size must be between %u and %u",
                        kHNSWMinimumBlockSize, UINT32_MAX));
  }
  return absl::OkStatus();
}

/// Resize `pool` to match its new value
void UpdateThreadPoolCount(vmsdk::ThreadPool *pool, long long new_value) {
  if (!pool) {
    return;
  }
  pool->Resize(new_value);
}

absl::Status ValidateLogLevel(const int value) {
  if (value >= static_cast<int>(LogLevel::kWarning) &&
      value <= static_cast<int>(LogLevel::kDebug)) {
    return absl::OkStatus();
  }
  return absl::OutOfRangeError(
      absl::StrFormat("Log level of: %d is out of range", value));
}

}  // namespace

// Configuration entries
namespace config = vmsdk::config;

/// Register the "--query-string-bytes" flag. Controls the length of the query
/// string of the FT.SEARCH cmd.
constexpr absl::string_view kQueryStringBytesConfig{"query-string-bytes"};
constexpr uint32_t kDefaultQueryStringBytes{10240};
constexpr uint32_t kMinimumQueryStringBytes{1};
static auto query_string_bytes =
    config::NumberBuilder(kQueryStringBytesConfig,   // name
                          kDefaultQueryStringBytes,  // default size
                          kMinimumQueryStringBytes,  // min size
                          UINT_MAX)                  // max size
        .Build();

/// Register the "--cursor-max-count" flag. The largest COUNT accepted by
/// WITHCURSOR and FT.CURSOR READ.
constexpr absl::string_view kCursorMaxCountConfig{"cursor-max-count"};
static auto cursor_max_count =
    config::NumberBuilder(kCursorMaxCountConfig,  // name
                          100000,                 // default
                          1,                      // min
                          INT64_MAX)              // max
        .Build();

/// Register the "--max-regex-pattern-bytes" flag. The longest REGEX pattern
/// (in bytes) accepted by FT._LIST.
constexpr absl::string_view kMaxRegexPatternBytesConfig{
    "max-regex-pattern-bytes"};
static auto max_regex_pattern_bytes =
    config::NumberBuilder(kMaxRegexPatternBytesConfig,  // name
                          1024,                         // default
                          1,                            // min
                          1 << 20)                      // max
        .Build();

/// Register the "--cursor-max-idle-ms" flag. The largest MAXIDLE accepted by
/// WITHCURSOR.
constexpr absl::string_view kCursorMaxIdleMsConfig{"cursor-max-idle-ms"};
static auto cursor_max_idle_ms =
    config::NumberBuilder(kCursorMaxIdleMsConfig,  // name
                          INT64_MAX,               // default
                          1,                       // min
                          INT64_MAX)               // max
        .Build();

constexpr absl::string_view kHNSWBlockSizeConfig{"hnsw-block-size"};
static auto hnsw_block_size =
    config::NumberBuilder(kHNSWBlockSizeConfig,   // name
                          kHNSWDefaultBlockSize,  // default size
                          kHNSWMinimumBlockSize,  // min size
                          UINT_MAX)               // max size
        .WithValidationCallback(ValidateHNSWBlockSize)
        .Build();

static const int64_t kDefaultThreadsCount = vmsdk::GetPhysicalCPUCoresCount();
constexpr uint32_t kMaxThreadsCount{1024};

/// Register the "--reader-threads" flag. Controls the readers thread pool
constexpr absl::string_view kReaderThreadsConfig{"reader-threads"};
static auto reader_threads_count =
    config::NumberBuilder(kReaderThreadsConfig,  // name
                          kDefaultThreadsCount,  // default size
                          1,                     // min size
                          kMaxThreadsCount)      // max size
        .WithModifyCallback(                     // set an "On-Modify" callback
            [](auto new_value) {
              UpdateThreadPoolCount(
                  ValkeySearch::Instance().GetReaderThreadPool(), new_value);
            })
        .Build();

/// Register the "--writer-threads" flag. Controls the writer thread pool
constexpr absl::string_view kWriterThreadsConfig{"writer-threads"};
static auto writer_threads_count =
    config::NumberBuilder(kWriterThreadsConfig,  // name
                          kDefaultThreadsCount,  // default size
                          1,                     // min size
                          kMaxThreadsCount)      // max size
        .WithModifyCallback(                     // set an "On-Modify" callback
            [](auto new_value) {
              UpdateThreadPoolCount(
                  ValkeySearch::Instance().GetWriterThreadPool(), new_value);
            })
        .Build();

/// Register the "--svs-maintenance-threads" flag: how many threads SVS_VAMANA
/// maintenance (consolidation, compaction, SQ8 conversion) may use at once,
/// across all indexes. 0 follows --writer-threads; 1 runs it single-threaded.
constexpr absl::string_view kSvsMaintenanceThreadsConfig{
    "svs-maintenance-threads"};
static auto svs_maintenance_threads =
    config::NumberBuilder(kSvsMaintenanceThreadsConfig,  // name
                          0,                             // default
                          0,                             // min
                          kMaxThreadsCount)              // max
        .Build();

/// Register the "--svs-sq8-rerank-candidates" flag: on a converted
/// SVS_VAMANA SQ8 index, a KNN search asks SVS for this many candidates, or k
/// if larger, and re-ranks them with exact distances from the stored vectors
/// before returning the top k. 0 turns it off. At most the SVS search window
/// bound, since the search window is raised to the candidate count.
constexpr absl::string_view kSvsSq8RerankCandidatesConfig{
    "svs-sq8-rerank-candidates"};
static auto svs_sq8_rerank_candidates =
    config::NumberBuilder(kSvsSq8RerankCandidatesConfig,     // name
                          20,                                // default
                          0,                                 // min
                          indexes::kMaxSVSSearchWindowSize)  // max
        .Build();

/// Register the "--utility-threads" flag. Controls the utility thread pool
constexpr absl::string_view kUtilityThreadsConfig{"utility-threads"};
static auto utility_threads_count =
    config::NumberBuilder(kUtilityThreadsConfig,  // name
                          1,                      // default size (1 thread)
                          1,                      // min size
                          kMaxThreadsCount)       // max size
        .WithModifyCallback(                      // set an "On-Modify" callback
            [](auto new_value) {
              UpdateThreadPoolCount(
                  ValkeySearch::Instance().GetUtilityThreadPool(), new_value);
            })
        .Build();

/// Register the "--max-worker-suspension-secs" flag.
/// Controls the resumption of the worker thread pool:
///   - If max-worker-suspension-secs > 0, resume the workers either when the
///     fork is died or after max-worker-suspension-secs seconds passed.
///   - If max-worker-suspension-secs <= 0, resume the workers when the fork
///     is born.
constexpr absl::string_view kMaxWorkerSuspensionSecs{
    "max-worker-suspension-secs"};
static auto max_worker_suspension_secs =
    config::Number(kMaxWorkerSuspensionSecs,  // name
                   60,                        // default value
                   0,                         // min value
                   3600);                     // max value

/// Should this instance use coordinator?
constexpr absl::string_view kUseCoordinator{"use-coordinator"};
static auto use_coordinator = config::BooleanBuilder(kUseCoordinator, false)
                                  .Hidden()  // can only be set during start-up
                                  .Build();

// Enable vector sharing
constexpr absl::string_view kEnableVectorSharing{"enable-vector-sharing"};
static auto enable_vector_sharing =
    config::BooleanBuilder(kEnableVectorSharing, true).Hidden().Build();

// Not allowing replace delete is aligned with RediSearch
constexpr absl::string_view kHNSWAllowReplaceDeleted{
    "hnsw-allow-replace-deleted"};
static auto hnsw_allow_replace_deleted =
    config::BooleanBuilder(kHNSWAllowReplaceDeleted, false)  // default false
        .Dev()
        .Build();

constexpr absl::string_view kHNSWValidationEnable{"hnsw-validation-enable"};
static auto hnsw_validation_enable =
    config::BooleanBuilder(kHNSWValidationEnable, true)  // default true
        .Dev()
        .Build();

/// Allocate HNSW / FLAT vector index memory (graph and vector storage) in
/// units of transparent huge pages.
/// Takes effect only when the server provides the external memory accounting
/// APIs (Valkey 9.2+), and only for memory allocated after the change. Huge
/// pages are best effort: with the host THP mode set to "always", Valkey
/// disables THP for the process unless "disable-thp no" is set.
constexpr absl::string_view kVectorChunkHugePages{"vector-chunk-huge-pages"};
static auto vector_chunk_huge_pages =
    config::BooleanBuilder(kVectorChunkHugePages, true)  // default true
        .WithModifyCallback([](auto new_value) {
          vmsdk::SetHugePageAllocationEnabled(new_value);
        })
        .Build();

// Register an enumerator for the log level
static const std::vector<std::string_view> kLogLevelNames = {
    VALKEYMODULE_LOGLEVEL_WARNING,
    VALKEYMODULE_LOGLEVEL_NOTICE,
    VALKEYMODULE_LOGLEVEL_VERBOSE,
    VALKEYMODULE_LOGLEVEL_DEBUG,
};

static const std::vector<int> kLogLevelValues = {
    static_cast<int>(LogLevel::kWarning), static_cast<int>(LogLevel::kNotice),
    static_cast<int>(LogLevel::kVerbose), static_cast<int>(LogLevel::kDebug)};

/// Should this instance skip loading index data from RDB?
constexpr absl::string_view kReIndexVectorRDBLoad{"skip-rdb-load"};
static auto rdb_load_skip_index =
    config::BooleanBuilder(kReIndexVectorRDBLoad, false).Build();

/// Should this instance skip corrupted internal update?
constexpr absl::string_view kSkipCorruptedAOFEntries{
    "skip-corrupted-internal-update-entries"};
static auto skip_corrupted_internal_update_entries =
    config::BooleanBuilder(kSkipCorruptedAOFEntries, false).Build();

/// Control the modules log level verbosity
constexpr absl::string_view kLogLevel{"log-level"};
static auto log_level =
    config::EnumBuilder(kLogLevel, static_cast<int>(LogLevel::kNotice),
                        kLogLevelNames, kLogLevelValues)
        .WithModifyCallback([](int value) {
          auto res = ValidateLogLevel(value);
          if (!res.ok()) {
            VMSDK_LOG(WARNING, nullptr)
                << "Invalid value: '" << value << "' provided to enum: '"
                << kLogLevel << "'. " << res.message();
            return;
          }
          // "value" is already validated using "ValidateLogLevel" callback
          // below
          auto log_level_str = kLogLevelNames[value];
          res = vmsdk::InitLogging(nullptr, log_level_str.data());
          if (!res.ok()) {
            VMSDK_LOG(WARNING, nullptr)
                << "Failed to initialize log with new value: " << log_level_str
                << ". " << res.message();
          }
        })
        .WithValidationCallback(ValidateLogLevel)
        .Build();

/// Scorer used by FT.SEARCH when the query omits SCORER.
constexpr absl::string_view kDefaultScorer{"default-scorer"};
/// Enumerators come from the scorer registry, so a scorer that is not yet
/// selectable via SCORER cannot be selected through this config either.
static auto default_scorer = [] {
  std::vector<std::string_view> names;
  std::vector<int> values;
  for (const auto &[name, type] : *indexes::scoring::kScorerByStr) {
    names.push_back(name);
    values.push_back(static_cast<int>(type));
  }
  return config::EnumBuilder(
             kDefaultScorer,
             static_cast<int>(indexes::scoring::ScorerType::kBm25Std), names,
             values)
      .Build();
}();

/// Kill switch for relevance scoring. When set, both scoring paths are skipped
/// (in-iterator for pure-text queries and the extra step for combined,
/// match-all, hybrid, and recompute) and every result keeps a 0 score.
constexpr absl::string_view kScoringDisabled{"scoring-disabled"};
static auto scoring_disabled = config::BooleanBuilder(kScoringDisabled, false)
                                   .Dev()  // can only be set in debug mode
                                   .Build();

/// Prefer partial results by default of not
/// If set to true, search will use SOMESHARDS if user does not explicitly
/// provide an option in the command
constexpr absl::string_view kEnablePartialResults{"enable-partial-results"};
static config::Boolean prefer_partial_results(kEnablePartialResults, true);

/// Prefer consistenct results by default of not
/// If set to true, search will use CONSISTENT if user does not explicitly
/// provide an option in the command
constexpr absl::string_view kEnableConsistentResults{
    "enable-consistent-results"};
static config::Boolean prefer_consistent_results(kEnableConsistentResults,
                                                 false);

/// Maximum reader thread pool queue depth before rejecting new queries.
/// When the queue exceeds this threshold, FT.SEARCH is rejected before fan-out
/// to prevent cascading timeouts. 0 = unlimited (disabled).
constexpr absl::string_view kMaxQueryQueueDepth{"max-query-queue-depth"};
constexpr int kDefaultMaxQueryQueueDepth{100000};
static auto max_query_queue_depth =
    config::NumberBuilder(kMaxQueryQueueDepth, kDefaultMaxQueryQueueDepth, 0,
                          INT_MAX)
        .Build();

/// Enable search result background cleanup
/// If set to true, search result cleanup will be scheduled on background thread
constexpr absl::string_view kSearchResultBackgroundCleanup{
    "search-result-background-cleanup"};
static config::Boolean search_result_background_cleanup(
    kSearchResultBackgroundCleanup, false);

/// Enable background shard reply
/// If set to true, a shard sends its fanout reply from a reader thread once the
/// main thread has fetched the content, instead of from the main thread.
constexpr absl::string_view kBackgroundShardReply{"background-shard-reply"};
static config::Boolean background_shard_reply(kBackgroundShardReply, true);

/// Configure the weight for high priority tasks in thread pools (0-100)
/// Low priority weight = 100 - high_priority_weight
constexpr absl::string_view kHighPriorityWeight{"high-priority-weight"};
static auto high_priority_weight =
    config::NumberBuilder(kHighPriorityWeight, 100, 0,
                          100)  // Default 100%, range 0-100
        .WithModifyCallback([](auto new_value) {
          // Update reader and writer thread pools only
          auto reader_pool = ValkeySearch::Instance().GetReaderThreadPool();
          auto writer_pool = ValkeySearch::Instance().GetWriterThreadPool();
          if (reader_pool) {
            reader_pool->SetHighPriorityWeight(new_value);
          }
          if (writer_pool) {
            writer_pool->SetHighPriorityWeight(new_value);
          }
        })
        .Build();

/// Register the "--ft-info-timeout-ms" flag. Controls the timeout for FT.INFO
/// operations
constexpr absl::string_view kFTInfoTimeoutMsConfig{"ft-info-timeout-ms"};
static auto ft_info_timeout_ms =
    vmsdk::config::NumberBuilder(
        kFTInfoTimeoutMsConfig,   // name
        kDefaultFTInfoTimeoutMs,  // default timeout (5 seconds)
        kMinimumFTInfoTimeoutMs,  // min timeout (100ms)
        kMaximumFTInfoTimeoutMs)  // max timeout (5 minutes)
        .Dev()                    // can only be set in debug mode
        .Build();

/// Register the "--ft-info-rpc-timeout-ms" flag. Controls the timeout for
/// FT.INFO operations
constexpr absl::string_view kFTInfoRpcTimeoutMsConfig{"ft-info-rpc-timeout-ms"};
static auto ft_info_rpc_timeout_ms =
    vmsdk::config::NumberBuilder(
        kFTInfoRpcTimeoutMsConfig,   // name
        kDefaultFTInfoRpcTimeoutMs,  // default timeout (2.5 seconds)
        kMinimumFTInfoRpcTimeoutMs,  // min timeout (100ms)
        kMaximumFTInfoRpcTimeoutMs)  // max timeout (5 minutes)
        .Dev()                       // can only be set in debug mode
        .Build();

/// Register the "--local-fanout-queue-wait-threshold" flag. Controls the queue
/// wait time threshold (in milliseconds) below which local node is preferred in
/// fanout operations
constexpr absl::string_view kLocalFanoutQueueWaitThresholdConfig{
    "local-fanout-queue-wait-threshold"};
constexpr uint32_t kDefaultLocalFanoutQueueWaitThreshold{
    50};  // 50ms queue wait time
constexpr uint32_t kMinimumLocalFanoutQueueWaitThreshold{
    0};  // 0ms queue wait time
constexpr uint32_t kMaximumLocalFanoutQueueWaitThreshold{
    10000};  // 10 seconds queue wait time
static auto local_fanout_queue_wait_threshold =
    vmsdk::config::NumberBuilder(
        kLocalFanoutQueueWaitThresholdConfig,   // name
        kDefaultLocalFanoutQueueWaitThreshold,  // default threshold (50ms)
        kMinimumLocalFanoutQueueWaitThreshold,  // min threshold (0ms)
        kMaximumLocalFanoutQueueWaitThreshold)  // max threshold (10s)
        .Build();

/// Register the "--thread-pool-wait-time-samples" flag. Controls the size of
/// the circular buffer for tracking queue wait times in thread pools
constexpr absl::string_view kThreadPoolWaitTimeSamplesConfig{
    "thread-pool-wait-time-samples"};
constexpr uint32_t kDefaultThreadPoolWaitTimeSamples{100};  // 100 samples
constexpr uint32_t kMinimumThreadPoolWaitTimeSamples{10};  // 10 samples minimum
constexpr uint32_t kMaximumThreadPoolWaitTimeSamples{
    10000};  // 10k samples maximum
static auto thread_pool_wait_time_samples =
    vmsdk::config::NumberBuilder(
        kThreadPoolWaitTimeSamplesConfig,   // name
        kDefaultThreadPoolWaitTimeSamples,  // default size (100)
        kMinimumThreadPoolWaitTimeSamples,  // min size (10)
        kMaximumThreadPoolWaitTimeSamples)  // max size (10k)
        .WithModifyCallback([](uint32_t new_size) {
          // Update thread pools when sample queue size changes
          auto &instance = ValkeySearch::Instance();
          if (auto reader_pool = instance.GetReaderThreadPool()) {
            reader_pool->ResizeSampleQueue(new_size);
          }
          if (auto writer_pool = instance.GetWriterThreadPool()) {
            writer_pool->ResizeSampleQueue(new_size);
          }
          if (auto utility_pool = instance.GetUtilityThreadPool()) {
            utility_pool->ResizeSampleQueue(new_size);
          }
        })
        .Build();

/// Register the "--max-term-expansions" flag. Controls the maximum number of
/// words to search in text operations (prefix, suffix, fuzzy) to limit memory
/// usage
constexpr absl::string_view kMaxTermExpansionsConfig{"max-term-expansions"};
constexpr uint32_t kDefaultMaxTermExpansions{200};     // Default 200 words
constexpr uint32_t kMinimumMaxTermExpansions{1};       // At least 1 word
constexpr uint32_t kMaximumMaxTermExpansions{100000};  // Max 100k words
static auto max_term_expansions =
    config::NumberBuilder(kMaxTermExpansionsConfig,   // name
                          kDefaultMaxTermExpansions,  // default limit (200)
                          kMinimumMaxTermExpansions,  // min limit (1)
                          kMaximumMaxTermExpansions)  // max limit (100k)
        .Build();

/// Register the "--max-combine-window" flag. Caps COMBINE ... WINDOW on
/// FT.HYBRID. WINDOW decides how many of each arm's results take part in
/// fusion, and in cluster mode it also sets each shard's fetch limit, so a
/// large value costs memory at the coordinator and work on every shard.
/// Dev-only: the default is far above anything a legitimate query asks for,
/// and lowering it is a debugging and investigation tool rather than a
/// deployment knob.
///
/// It is a ceiling on every window, not only an explicitly supplied one: the
/// parser resolves `WINDOW 0` -- and COMBINE FUNCTION's implicit default --
/// to this value rather than leaving a zero sentinel for the fanout to turn
/// into a per-shard fetch limit of 10.
constexpr absl::string_view kMaxCombineWindowConfig{"max-combine-window"};
constexpr uint32_t kDefaultMaxCombineWindow{1000000};
constexpr uint32_t kMinimumMaxCombineWindow{1};
static auto max_combine_window =
    config::NumberBuilder(kMaxCombineWindowConfig,   // name
                          kDefaultMaxCombineWindow,  // default limit (1M)
                          kMinimumMaxCombineWindow,  // min limit (1)
                          UINT_MAX)                  // max limit
        .Dev()                                       // debug mode only
        .Build();

/// Register the "--max-group-key-expansion" flag. A GROUPBY over a multi-value
/// field puts the record in one group per element, so a record with several
/// such key fields expands to the product of their lengths.
constexpr absl::string_view kMaxGroupKeyExpansionConfig{
    "max-group-key-expansion"};
constexpr uint32_t kDefaultMaxGroupKeyExpansion{1 << 16};
constexpr uint32_t kMinimumMaxGroupKeyExpansion{1};
static auto max_group_key_expansion =
    config::NumberBuilder(kMaxGroupKeyExpansionConfig,   // name
                          kDefaultMaxGroupKeyExpansion,  // default limit (64k)
                          kMinimumMaxGroupKeyExpansion,  // min limit (1)
                          UINT_MAX)                      // max limit
        .Build();

/// Register the "--tag-min-prefix-length" flag. Controls the minimum number
/// of characters required before trailing '*' in TAG wildcard queries.
/// The length excludes the '*' character itself.
constexpr absl::string_view kTagMinPrefixLengthConfig{"tag-min-prefix-length"};
constexpr uint32_t kDefaultTagMinPrefixLength{2};
constexpr uint32_t kMinimumTagMinPrefixLength{0};
static auto tag_min_prefix_length =
    config::NumberBuilder(kTagMinPrefixLengthConfig,   // name
                          kDefaultTagMinPrefixLength,  // default limit (2)
                          kMinimumTagMinPrefixLength,  // min limit (0)
                          UINT_MAX)                    // max limit
        .Build();

/// Register the "--prefiltering-threshold-ratio" flag
/// Controls when pre-filtering is used vs inline-filtering for hybrid queries
constexpr absl::string_view kPrefilteringThresholdRatioConfig{
    "prefiltering-threshold-ratio"};
constexpr double kDefaultPrefilteringThresholdRatio{0.001};
constexpr double kMinimumPrefilteringThresholdRatio{0.0};
constexpr double kMaximumPrefilteringThresholdRatio{1.0};

static auto prefiltering_threshold_ratio_config =
    config::DoubleBuilder(kPrefilteringThresholdRatioConfig,
                          kDefaultPrefilteringThresholdRatio,
                          kMinimumPrefilteringThresholdRatio,
                          kMaximumPrefilteringThresholdRatio)
        .Dev()  // can only be set in debug mode
        .Build();

/// Register the "search-result-buffer-multiplier" flag
constexpr absl::string_view kSearchResultBufferMultiplierConfig{
    "search-result-buffer-multiplier"};
constexpr double kDefaultSearchResultBufferMultiplier{1.5};
constexpr double kMinimumSearchResultBufferMultiplier{1.0};
constexpr double kMaximumSearchResultBufferMultiplier{1000.0};

static auto search_result_buffer_multiplier_config =
    config::DoubleBuilder(kSearchResultBufferMultiplierConfig,
                          kDefaultSearchResultBufferMultiplier,
                          kMinimumSearchResultBufferMultiplier,
                          kMaximumSearchResultBufferMultiplier)
        .Build();

double GetSearchResultBufferMultiplier() {
  return search_result_buffer_multiplier_config->GetValue();
}

double GetPrefilteringThresholdRatio() {
  return prefiltering_threshold_ratio_config->GetValue();
}

/// Register the "drain-mutation-queue-on-load" flag
/// Drain the mutation queue after RDB load
constexpr absl::string_view kDrainMutationQueueOnLoadConfig{
    "drain-mutation-queue-on-load"};
static auto drain_mutation_queue_on_load =
    config::BooleanBuilder(kDrainMutationQueueOnLoadConfig, true)
        .Dev()  // can only be set in debug mode
        .Build();

/// Register the "max-mutation-queue-size-on-restore" parameter
/// Limit the mutation queue size during RDB restore to prevent memory spikes
constexpr absl::string_view kMaxMutationQueueSizeOnRestoreConfig{
    "max-mutation-queue-size-on-restore"};
constexpr uint32_t kDefaultMaxMutationQueueSizeOnRestore{10000};
constexpr uint32_t kMinimumMaxMutationQueueSizeOnRestore{1};
constexpr uint32_t kMaximumMaxMutationQueueSizeOnRestore{1000000};
static auto max_mutation_queue_size_on_restore =
    config::NumberBuilder(kMaxMutationQueueSizeOnRestoreConfig,
                          kDefaultMaxMutationQueueSizeOnRestore,
                          kMinimumMaxMutationQueueSizeOnRestore,
                          kMaximumMaxMutationQueueSizeOnRestore)
        .Build();

/// Register the "drain-mutation-queue-on-save" flag
/// Drain the mutation queue before RDB save
constexpr absl::string_view kDrainMutationQueueOnSaveConfig{
    "drain-mutation-queue-on-save"};
static auto drain_mutation_queue_on_save =
    config::BooleanBuilder(kDrainMutationQueueOnSaveConfig, false).Build();

/// Register the "fanout-data-uniformity" flag
/// U = uniformity (0-100): 100 = uniform distribution, 0 = all data in one
/// shard Formula: limit_per_shard = ceil(K/N) + ((100-U) * (K - ceil(K/N)) /
/// 100) Where ceil(K/N) is calculated as (K + N - 1) / N using integer
/// division. By default, uniformity is disabled (U=0), we assume all data is in
/// one shard.
constexpr absl::string_view kFanoutDataUniformityConfig{
    "fanout-data-uniformity"};
constexpr uint32_t kDefaultFanoutDataUniformity{0};
constexpr uint32_t kMinimumFanoutDataUniformity{0};
constexpr uint32_t kMaximumFanoutDataUniformity{100};
static auto fanout_data_uniformity =
    config::NumberBuilder(
        kFanoutDataUniformityConfig, kDefaultFanoutDataUniformity,
        kMinimumFanoutDataUniformity, kMaximumFanoutDataUniformity)
        .Dev()  // can only be set in debug mode
        .Build();

/// Register the "fanout-uniformity-min-index-size" flag
/// Minimum index size before applying uniformity logic
constexpr absl::string_view kFanoutUniformityMinIndexSizeConfig{
    "fanout-uniformity-min-index-size"};
constexpr uint32_t kDefaultFanoutUniformityMinIndexSize{10000};
constexpr uint32_t kMinimumFanoutUniformityMinIndexSize{0};
constexpr uint32_t kMaximumFanoutUniformityMinIndexSize{UINT32_MAX};
static auto fanout_uniformity_min_index_size =
    config::NumberBuilder(kFanoutUniformityMinIndexSizeConfig,
                          kDefaultFanoutUniformityMinIndexSize,
                          kMinimumFanoutUniformityMinIndexSize,
                          kMaximumFanoutUniformityMinIndexSize)
        .Dev()  // can only be set in debug mode
        .Build();

/// Register the "fanout-bounded-content" flag.
/// Bounded content fan-out (valkey-search#1324): a cluster FT.SEARCH that
/// returns content asks each shard for K candidates but content for only an
/// estimated share of them, and restarts the query once with full content when
/// a winner arrived without it. Applied only to queries whose content is large
/// enough to pay for that round (fanout-content-min-bytes). See
/// query/fanout_content_bounding.h.
constexpr absl::string_view kFanoutBoundedContentConfig{
    "fanout-bounded-content"};
static auto fanout_bounded_content =
    config::BooleanBuilder(kFanoutBoundedContentConfig, true).Build();

/// Register the "fanout-content-refetch-ratio" flag.
/// Bounded content fan-out: the target fraction of bounded queries that may
/// restart with full content. 0 never restarts (content for all K, as without
/// bounding); higher values move less content at the cost of more restarts.
constexpr absl::string_view kFanoutContentRefetchRatioConfig{
    "fanout-content-refetch-ratio"};
constexpr double kDefaultFanoutContentRefetchRatio{0.1};
constexpr double kMinimumFanoutContentRefetchRatio{0.0};
constexpr double kMaximumFanoutContentRefetchRatio{1.0};
static auto fanout_content_refetch_ratio =
    config::DoubleBuilder(
        kFanoutContentRefetchRatioConfig, kDefaultFanoutContentRefetchRatio,
        kMinimumFanoutContentRefetchRatio, kMaximumFanoutContentRefetchRatio)
        .Build();

/// Register the "fanout-content-min-bytes" flag.
/// Bounded content fan-out: the least average content per result, in bytes,
/// at which a query is bounded. Smaller content saves too little to pay for a
/// possible restart. 0 bounds every eligible query.
constexpr absl::string_view kFanoutContentMinBytesConfig{
    "fanout-content-min-bytes"};
constexpr uint32_t kDefaultFanoutContentMinBytes{1024};
constexpr uint32_t kMaximumFanoutContentMinBytes{1u << 30};
static auto fanout_content_min_bytes =
    config::NumberBuilder(kFanoutContentMinBytesConfig,
                          kDefaultFanoutContentMinBytes, 0,
                          kMaximumFanoutContentMinBytes)
        .Build();

/// Register the "--async-fanout-threshold" flag. Controls the threshold
/// for async fanout operations (minimum number of targets to use async)
constexpr absl::string_view kAsyncFanoutThresholdConfig{
    "async-fanout-threshold"};
constexpr uint32_t kDefaultAsyncFanoutThreshold{1};      // 1 target
constexpr uint32_t kMinimumAsyncFanoutThreshold{1};      // At least 1 target
constexpr uint32_t kMaximumAsyncFanoutThreshold{10000};  // Max 10k targets
static auto async_fanout_threshold =
    vmsdk::config::NumberBuilder(
        kAsyncFanoutThresholdConfig,   // name
        kDefaultAsyncFanoutThreshold,  // default threshold (1)
        kMinimumAsyncFanoutThreshold,  // min threshold (1)
        kMaximumAsyncFanoutThreshold)  // max threshold (10k)
        .Build();

constexpr absl::string_view kRaxTargetMutexPoolSizeConfig{
    "text-rax-target-mutex-pool-size"};
constexpr uint32_t kDefaultRaxTargetMutexPoolSize{256};
constexpr uint32_t kMinimumRaxTargetMutexPoolSize{1};
constexpr uint32_t kMaximumRaxTargetMutexPoolSize{65536};
static auto rax_target_mutex_pool_size =
    config::NumberBuilder(
        kRaxTargetMutexPoolSizeConfig, kDefaultRaxTargetMutexPoolSize,
        kMinimumRaxTargetMutexPoolSize, kMaximumRaxTargetMutexPoolSize)
        .Dev()  // can only be set in debug mode
        .Build();

/// Register the "--max-nonvector-search-results-fetched" flag. Controls the
/// maximum number of results retained in background threads before content
/// fetching on non-vector (numeric/tag/text/VECTOR_RANGE) query paths. This
/// controls potential OOM by limiting the result set size before expensive
/// content fetching from the keyspace.
/// Note: If queries use LIMIT with a large offset (e.g., LIMIT offset count
/// where offset + count exceeds this value), consider increasing this config
/// to ensure all paginated results are accessible.
constexpr absl::string_view kMaxNonVectorSearchResultsFetchedConfig{
    "max-nonvector-search-results-fetched"};
constexpr uint32_t kDefaultMaxNonVectorSearchResultsFetched{
    100000};  // 100K keys default
constexpr uint32_t kMinimumMaxNonVectorSearchResultsFetched{0};
constexpr uint32_t kMaximumMaxNonVectorSearchResultsFetched{UINT32_MAX};
static auto max_nonvector_search_results_fetched =
    vmsdk::config::NumberBuilder(
        kMaxNonVectorSearchResultsFetchedConfig,   // name
        kDefaultMaxNonVectorSearchResultsFetched,  // default limit (100K)
        kMinimumMaxNonVectorSearchResultsFetched,  // min limit (0)
        kMaximumMaxNonVectorSearchResultsFetched)  // UINT32_MAX
        .Build();

/// Register the "--query-string-depth" flag. Controls the depth of the query
/// string parsing from the FT.SEARCH cmd.
constexpr absl::string_view kQueryStringDepthConfig{"query-string-depth"};
constexpr uint32_t kDefaultQueryStringDepth{1000};
constexpr uint32_t kMinimumQueryStringDepth{1};
static auto query_string_depth =
    config::NumberBuilder(kQueryStringDepthConfig,   // name
                          kDefaultQueryStringDepth,  // default size
                          kMinimumQueryStringDepth,  // min size
                          UINT_MAX)                  // max size
        .WithValidationCallback(CHECK_RANGE(kMinimumQueryStringDepth, UINT_MAX,
                                            kQueryStringDepthConfig))
        .Build();

/// Register the "--vector-unshare-batch-size" flag. Controls the batch size
/// of vector records unshared per server cron tick.
constexpr absl::string_view kVectorUnshareBatchSizeConfig{
    "vector-unshare-batch-size"};
constexpr uint32_t kDefaultVectorUnshareBatchSize{1024 * 10};
constexpr uint32_t kMinimumVectorUnshareBatchSize{1};
static auto vector_unshare_batch_size =
    config::NumberBuilder(kVectorUnshareBatchSizeConfig,
                          kDefaultVectorUnshareBatchSize,
                          kMinimumVectorUnshareBatchSize, UINT_MAX)
        .Build();

uint32_t GetQueryStringBytes() { return query_string_bytes->GetValue(); }

vmsdk::config::Number &GetHNSWBlockSize() {
  return dynamic_cast<vmsdk::config::Number &>(*hnsw_block_size);
}

vmsdk::config::Number &GetReaderThreadCount() {
  return dynamic_cast<vmsdk::config::Number &>(*reader_threads_count);
}

vmsdk::config::Number &GetWriterThreadCount() {
  return dynamic_cast<vmsdk::config::Number &>(*writer_threads_count);
}

vmsdk::config::Number &GetSvsMaintenanceThreads() {
  return dynamic_cast<vmsdk::config::Number &>(*svs_maintenance_threads);
}

vmsdk::config::Number &GetSvsSq8RerankCandidates() {
  return dynamic_cast<vmsdk::config::Number &>(*svs_sq8_rerank_candidates);
}

vmsdk::config::Number &GetUtilityThreadCount() {
  return dynamic_cast<vmsdk::config::Number &>(*utility_threads_count);
}

vmsdk::config::Number &GetMaxWorkerSuspensionSecs() {
  return max_worker_suspension_secs;
}

const vmsdk::config::Boolean &GetUseCoordinator() {
  return dynamic_cast<const vmsdk::config::Boolean &>(*use_coordinator);
}

const vmsdk::config::Boolean &GetEnableVectorSharing() {
  return dynamic_cast<const vmsdk::config::Boolean &>(*enable_vector_sharing);
}

const vmsdk::config::Boolean &GetSkipIndexLoad() {
  return dynamic_cast<const vmsdk::config::Boolean &>(*rdb_load_skip_index);
}

vmsdk::config::Boolean &GetSkipIndexLoadMutable() {
  return dynamic_cast<vmsdk::config::Boolean &>(*rdb_load_skip_index);
}

const vmsdk::config::Boolean &GetSkipCorruptedInternalUpdateEntries() {
  return dynamic_cast<const vmsdk::config::Boolean &>(
      *skip_corrupted_internal_update_entries);
}

vmsdk::config::Enum &GetLogLevel() {
  return dynamic_cast<vmsdk::config::Enum &>(*log_level);
}

const config::Boolean &GetHNSWAllowReplaceDeleted() {
  return dynamic_cast<const config::Boolean &>(*hnsw_allow_replace_deleted);
}

config::Boolean &GetHNSWAllowReplaceDeletedMutable() {
  return dynamic_cast<config::Boolean &>(*hnsw_allow_replace_deleted);
}

const config::Boolean &GetHNSWValidationEnable() {
  return dynamic_cast<const config::Boolean &>(*hnsw_validation_enable);
}

config::Boolean &GetHNSWValidationEnableMutable() {
  return dynamic_cast<config::Boolean &>(*hnsw_validation_enable);
}

absl::Status Reset() {
  VMSDK_RETURN_IF_ERROR(use_coordinator->SetValue(false));
  VMSDK_RETURN_IF_ERROR(rdb_load_skip_index->SetValue(false));
  VMSDK_RETURN_IF_ERROR(enable_vector_sharing->SetValue(true));
  VMSDK_RETURN_IF_ERROR(
      vector_unshare_batch_size->SetValue(kDefaultVectorUnshareBatchSize));
  return absl::OkStatus();
}

config::Enum &GetDefaultScorer() {
  return dynamic_cast<config::Enum &>(*default_scorer);
}

bool IsScoringDisabled() { return scoring_disabled->GetValue(); }

const vmsdk::config::Boolean &GetPreferPartialResults() {
  return static_cast<vmsdk::config::Boolean &>(prefer_partial_results);
}

const vmsdk::config::Boolean &GetPreferConsistentResults() {
  return static_cast<vmsdk::config::Boolean &>(prefer_consistent_results);
}

vmsdk::config::Number &GetMaxQueryQueueDepth() {
  return dynamic_cast<vmsdk::config::Number &>(*max_query_queue_depth);
}

const vmsdk::config::Boolean &GetSearchResultBackgroundCleanup() {
  return static_cast<vmsdk::config::Boolean &>(
      search_result_background_cleanup);
}

const vmsdk::config::Boolean &GetBackgroundShardReply() {
  return static_cast<vmsdk::config::Boolean &>(background_shard_reply);
}

vmsdk::config::Number &GetHighPriorityWeight() {
  return dynamic_cast<vmsdk::config::Number &>(*high_priority_weight);
}

vmsdk::config::Number &GetFTInfoTimeoutMs() {
  return dynamic_cast<vmsdk::config::Number &>(*ft_info_timeout_ms);
}

vmsdk::config::Number &GetFTInfoRpcTimeoutMs() {
  return dynamic_cast<vmsdk::config::Number &>(*ft_info_rpc_timeout_ms);
}

vmsdk::config::Number &GetLocalFanoutQueueWaitThreshold() {
  return dynamic_cast<vmsdk::config::Number &>(
      *local_fanout_queue_wait_threshold);
}

vmsdk::config::Number &GetThreadPoolWaitTimeSamples() {
  return dynamic_cast<vmsdk::config::Number &>(*thread_pool_wait_time_samples);
}

vmsdk::config::Number &GetMaxTermExpansions() {
  return dynamic_cast<vmsdk::config::Number &>(*max_term_expansions);
}

vmsdk::config::Number &GetCursorMaxCount() {
  return dynamic_cast<vmsdk::config::Number &>(*cursor_max_count);
}

vmsdk::config::Number &GetMaxRegexPatternBytes() {
  return dynamic_cast<vmsdk::config::Number &>(*max_regex_pattern_bytes);
}

vmsdk::config::Number &GetCursorMaxIdleMs() {
  return dynamic_cast<vmsdk::config::Number &>(*cursor_max_idle_ms);
}

vmsdk::config::Number &GetMaxCombineWindow() {
  return dynamic_cast<vmsdk::config::Number &>(*max_combine_window);
}

vmsdk::config::Number &GetMaxGroupKeyExpansion() {
  return dynamic_cast<vmsdk::config::Number &>(*max_group_key_expansion);
}

vmsdk::config::Number &GetTagMinPrefixLength() {
  return dynamic_cast<vmsdk::config::Number &>(*tag_min_prefix_length);
}

const vmsdk::config::Boolean &GetDrainMutationQueueOnSave() {
  return dynamic_cast<const vmsdk::config::Boolean &>(
      *drain_mutation_queue_on_save);
}

const vmsdk::config::Boolean &GetDrainMutationQueueOnLoad() {
  return dynamic_cast<const vmsdk::config::Boolean &>(
      *drain_mutation_queue_on_load);
}

vmsdk::config::Number &GetFanoutDataUniformity() {
  return dynamic_cast<vmsdk::config::Number &>(*fanout_data_uniformity);
}

vmsdk::config::Number &GetFanoutUniformityMinIndexSize() {
  return dynamic_cast<vmsdk::config::Number &>(
      *fanout_uniformity_min_index_size);
}

vmsdk::config::Number &GetMaxMutationQueueSizeOnRestore() {
  return dynamic_cast<vmsdk::config::Number &>(
      *max_mutation_queue_size_on_restore);
}

const vmsdk::config::Boolean &GetFanoutBoundedContent() {
  return dynamic_cast<const vmsdk::config::Boolean &>(*fanout_bounded_content);
}

double GetFanoutContentRefetchRatio() {
  return fanout_content_refetch_ratio->GetValue();
}

vmsdk::config::Number &GetFanoutContentMinBytes() {
  return dynamic_cast<vmsdk::config::Number &>(*fanout_content_min_bytes);
}

vmsdk::config::Number &GetAsyncFanoutThreshold() {
  return dynamic_cast<vmsdk::config::Number &>(*async_fanout_threshold);
}

config::Number &GetRaxTargetMutexPoolSize() {
  return dynamic_cast<config::Number &>(*rax_target_mutex_pool_size);
}

vmsdk::config::Number &GetMaxNonVectorSearchResultsFetched() {
  return dynamic_cast<vmsdk::config::Number &>(
      *max_nonvector_search_results_fetched);
}

vmsdk::config::Number &GetQueryStringDepth() {
  return dynamic_cast<vmsdk::config::Number &>(*query_string_depth);
}

/// Register the "--mutation-weight-vector" flag. Controls the weight multiplier
/// for vector index types in mutation queue entries (scale: 100 = 1.0x)
constexpr absl::string_view kMutationWeightVectorConfig{
    "mutation-weight-vector"};
constexpr uint32_t kDefaultMutationWeightVector{130};
constexpr uint32_t kMinimumMutationWeight{0};
constexpr uint32_t kMaximumMutationWeight{10000};
static auto mutation_weight_vector =
    config::NumberBuilder(kMutationWeightVectorConfig,
                          kDefaultMutationWeightVector, kMinimumMutationWeight,
                          kMaximumMutationWeight)
        .Dev()
        .Build();

/// Register the "--mutation-weight-text" flag. Controls the weight multiplier
/// for text index types in mutation queue entries (scale: 100 = 1.0x)
constexpr absl::string_view kMutationWeightTextConfig{"mutation-weight-text"};
constexpr uint32_t kDefaultMutationWeightText{550};
static auto mutation_weight_text =
    config::NumberBuilder(kMutationWeightTextConfig, kDefaultMutationWeightText,
                          kMinimumMutationWeight, kMaximumMutationWeight)
        .Dev()
        .Build();

/// Register the "--mutation-weight-numeric" flag. Controls the weight
/// multiplier for numeric index types in mutation queue entries
/// (scale: 100 = 1.0x)
constexpr absl::string_view kMutationWeightNumericConfig{
    "mutation-weight-numeric"};
constexpr uint32_t kDefaultMutationWeightNumeric{430};
static auto mutation_weight_numeric =
    config::NumberBuilder(kMutationWeightNumericConfig,
                          kDefaultMutationWeightNumeric, kMinimumMutationWeight,
                          kMaximumMutationWeight)
        .Dev()
        .Build();

/// Register the "--mutation-weight-tag" flag. Controls the weight multiplier
/// for tag index types in mutation queue entries (scale: 100 = 1.0x)
constexpr absl::string_view kMutationWeightTagConfig{"mutation-weight-tag"};
constexpr uint32_t kDefaultMutationWeightTag{330};
static auto mutation_weight_tag =
    config::NumberBuilder(kMutationWeightTagConfig, kDefaultMutationWeightTag,
                          kMinimumMutationWeight, kMaximumMutationWeight)
        .Dev()
        .Build();

config::Number &GetMutationWeightVector() {
  return dynamic_cast<config::Number &>(*mutation_weight_vector);
}

config::Number &GetMutationWeightText() {
  return dynamic_cast<config::Number &>(*mutation_weight_text);
}

config::Number &GetMutationWeightNumeric() {
  return dynamic_cast<config::Number &>(*mutation_weight_numeric);
}

config::Number &GetMutationWeightTag() {
  return dynamic_cast<config::Number &>(*mutation_weight_tag);
}

config::Number &GetVectorUnshareBatchSize() {
  return dynamic_cast<config::Number &>(*vector_unshare_batch_size);
}

/// Register the "emulate-release" flag (see COMPATIBILITY.md).
/// Default: current major.0.0 (SemVer-preserving when no opt-in).
/// Min:     1.0.0 (oldest release whose behavior we can emulate).
/// Max:     normally pinned to the running module version (can't emulate the
///          future), but the upper bound is lifted while `debug-mode` is on so
///          tests/dev sessions can pin to an unreleased version. The configured
///          max stays at logical infinity for the type; the runtime check below
///          enforces the production ceiling.
constexpr absl::string_view kEmulateReleaseConfig{"emulate-release"};
constexpr vmsdk::ValkeyVersion kEmulateReleaseMin{1, 0, 0};
constexpr vmsdk::ValkeyVersion kEmulateReleaseMaxInfinity{0xFFFF, 0xFF, 0xFF};

static absl::Status ValidateEmulateRelease(vmsdk::ValkeyVersion v) {
  if (!config::IsDebugModeEnabled() && v > kModuleVersion) {
    return absl::OutOfRangeError(absl::StrFormat(
        "%s must be <= %s unless %s is enabled", kEmulateReleaseConfig,
        kModuleVersion.ToString(), config::kDebugMode));
  }
  return absl::OkStatus();
}

static auto emulate_release_config =
    config::VersionBuilder(kEmulateReleaseConfig,
                           vmsdk::ValkeyVersion(kModuleVersion.Major(), 0, 0),
                           kEmulateReleaseMin, kEmulateReleaseMaxInfinity)
        .WithValidationCallback(ValidateEmulateRelease)
        .Build();

config::Version &GetEmulateRelease() {
  return dynamic_cast<config::Version &>(*emulate_release_config);
}

thread_local vmsdk::ValkeyVersion ScopedMinimumRelease::minimum_{0, 0, 0};

bool EnabledInVersion(vmsdk::ValkeyVersion version) {
  return version <= ScopedMinimumRelease::Minimum() ||
         GetEmulateRelease().GetValue() >= version;
}

std::map<std::string, std::atomic<long long>> CompatibilityUsageMap;

// Serializes inserts into CompatibilityUsageMap against each other and against
// the INFO walk below. Increments of an existing entry do not take it.
static absl::Mutex compatibility_usage_mutex;

std::map<std::string, std::atomic<long long>>::iterator
RegisterCompatibilityUsage(absl::string_view label) {
  absl::MutexLock lock(&compatibility_usage_mutex);
  return CompatibilityUsageMap.try_emplace(std::string(label), 0).first;
}

static vmsdk::info_field::String compatibility_usage(
    "compatibility", "compatibility_usage",
    vmsdk::info_field::StringBuilder().App().ComputedString(
        []() -> std::string {
          absl::MutexLock lock(&compatibility_usage_mutex);
          std::string result;
          for (const auto &[label, count] : CompatibilityUsageMap) {
            if (!result.empty()) {
              result += ',';
            }
            absl::StrAppend(&result, label, "=",
                            count.load(std::memory_order_relaxed));
          }
          return result;
        }));

}  // namespace options
}  // namespace valkey_search
