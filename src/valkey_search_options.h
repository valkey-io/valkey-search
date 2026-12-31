/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */
#pragma once

#include <algorithm>
#include <atomic>
#include <map>
#include <string>

#include "absl/strings/string_view.h"
#include "vmsdk/src/info.h"  // IWYU pragma: keep
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/utils.h"

namespace valkey_search {
namespace options {

namespace config = vmsdk::config;

/// Return the value of the Query String Bytes configuration
uint32_t GetQueryStringBytes();

/// Return the value of the Query String Bytes configuration
uint32_t GetQueryStringBytes();

/// Return a mutable reference to the HNSW resize configuration parameter
config::Number &GetHNSWBlockSize();

/// Return the configuration entry that allows the caller to control the
/// number of reader threads
config::Number &GetReaderThreadCount();

/// Return the configuration entry that allows the caller to control the
/// number of writer threads
config::Number &GetWriterThreadCount();

/// Return the configuration entry that allows the caller to control the
/// number of utility threads
config::Number &GetUtilityThreadCount();

/// Return the configuration entry for search result background cleanup
const config::Boolean &GetSearchResultBackgroundCleanup();

/// Return the configuration entry for background shard reply
const config::Boolean &GetBackgroundShardReply();

/// Return the max time in seconds that the worker thread pool is
/// suspended after fork started
config::Number &GetMaxWorkerSuspensionSecs();

/// Return an immutable reference to the "use-coordinator" flag
const config::Boolean &GetUseCoordinator();

/// Return an immutable reference to the "coordinator-tls" flag
const config::Boolean &GetCoordinatorTls();

/// Return an immutable reference to the "enable-vector-sharing" flag
const config::Boolean &GetEnableVectorSharing();

/// Return the configuration entry for skipping vector index RDB loading
const config::Boolean &GetSkipIndexLoad();

/// Return a mutable reference for testing
config::Boolean &GetSkipIndexLoadMutable();

/// Return the configuration entry for skipping corrupted AOF entries
const config::Boolean &GetSkipCorruptedInternalUpdateEntries();

/// Return the log level
config::Enum &GetLogLevel();

/// Return the scorer FT.SEARCH uses when the query omits SCORER
config::Enum &GetDefaultScorer();

/// Return true when the scoring kill switch is engaged
bool IsScoringDisabled();

/// Return the configuration entry for HNSW allow_replace_deleted flag
const config::Boolean &GetHNSWAllowReplaceDeleted();

/// Return a mutable reference for testing
config::Boolean &GetHNSWAllowReplaceDeletedMutable();

/// Return the configuration entry for the HNSW load-time validation kill switch
const config::Boolean &GetHNSWValidationEnable();

/// Return a mutable reference for testing
config::Boolean &GetHNSWValidationEnableMutable();

/// Reset the state of the options (mainly needed for testing)
absl::Status Reset();

/// Default option of delivering partial results when timeout occurs
const config::Boolean &GetPreferPartialResults();

/// Maximum query queue depth before rejecting new queries (0 = unlimited)
config::Number &GetMaxQueryQueueDepth();

/// Default option of delivering consistent results when timeout occurs
const config::Boolean &GetPreferConsistentResults();

/// Return the configuration entry for high priority weight in thread pools
config::Number &GetHighPriorityWeight();

/// Return the timeout for ft.info fanout command
config::Number &GetFTInfoTimeoutMs();

/// Return the rpc timeout for ft.info fanout command
config::Number &GetFTInfoRpcTimeoutMs();

/// Return the queue wait threshold for preferring local node in fanout
/// (milliseconds)
config::Number &GetLocalFanoutQueueWaitThreshold();

/// Return the sample queue size for thread pool wait time tracking
config::Number &GetThreadPoolWaitTimeSamples();

/// Return the maximum number of words to search in text operations (prefix,
/// suffix, fuzzy)
config::Number &GetMaxTermExpansions();

/// Return the largest COUNT accepted by WITHCURSOR and FT.CURSOR READ
config::Number &GetCursorMaxCount();

/// Return the longest REGEX pattern (bytes) accepted by FT._LIST
config::Number &GetMaxRegexPatternBytes();

/// Return the largest MAXIDLE (milliseconds) accepted by WITHCURSOR
config::Number &GetCursorMaxIdleMs();

/// Return the maximum value FT.HYBRID accepts for COMBINE ... WINDOW
config::Number &GetMaxCombineWindow();

/// Return the maximum number of group keys one record may expand to when
/// GROUPBY is given multi-value fields
config::Number &GetMaxGroupKeyExpansion();

/// Return the minimum TAG prefix length for wildcard queries (excluding '*')
config::Number &GetTagMinPrefixLength();

/// Return the search result buffer multiplier value
double GetSearchResultBufferMultiplier();

/// Return the prefiltering threshold ratio value
double GetPrefilteringThresholdRatio();

/// Return the configuration entry for draining mutation queue on save
const config::Boolean &GetDrainMutationQueueOnSave();

/// Return the configuration entry for draining mutation queue on load
const config::Boolean &GetDrainMutationQueueOnLoad();

/// Return the fanout data uniformity configuration (0-100)
config::Number &GetFanoutDataUniformity();

/// Return the minimum index size for applying fanout uniformity logic
config::Number &GetFanoutUniformityMinIndexSize();

/// Return the configuration entry for max mutation queue size during restore
config::Number &GetMaxMutationQueueSizeOnRestore();

/// Return the configuration entry for RDB write v2
const config::Boolean &GetRdbWriteV2();

/// Return the configuration entry for RDB read v2
const config::Boolean &GetRdbReadV2();

/// Return the dev flag that accepts index schemas from outside the module, from
/// cluster metadata or the RDB, without validating them.
config::Boolean &GetSkipIndexSchemaValidation();

/// Return whether cluster FT.SEARCH bounds per-shard content
/// (valkey-search#1324)
const config::Boolean &GetFanoutBoundedContent();

/// Return the target fraction of bounded-content queries that may restart
double GetFanoutContentRefetchRatio();

/// Return the least average content bytes per result at which a query is
/// bounded
config::Number &GetFanoutContentMinBytes();

/// Return the threshold for async fanout operations
config::Number &GetAsyncFanoutThreshold();

/// Return the pool size for per-word Postings bucket mutexes
config::Number &GetRaxTargetMutexPoolSize();

/// Return the maximum number of keys to accumulate before content fetching
config::Number &GetMaxNonVectorSearchResultsFetched();

/// Return the mutation weight for vector index types
config::Number &GetMutationWeightVector();

/// Return the mutation weight for text index types
config::Number &GetMutationWeightText();

/// Return the mutation weight for numeric index types
config::Number &GetMutationWeightNumeric();

/// Return the mutation weight for tag index types
config::Number &GetMutationWeightTag();

/// Return the recursion depth of the query string from FT.SEARCH and
/// FT.AGGREGATE commands
config::Number &GetQueryStringDepth();

/// Return the configuration entry for vector unshare batch size
config::Number &GetVectorUnshareBatchSize();

/// Return the configuration entry that controls compatibility-bug emulation.
/// See COMPATIBILITY.md for the semantics.
config::Version &GetEmulateRelease();

/// Return true if search.emulate-release >= version, or version is no later
/// than the ScopedMinimumRelease alive on this thread. Use this at sites that
/// gate the compatible vs legacy behavior of a fix described in
/// COMPATIBILITY.md.
bool EnabledInVersion(vmsdk::ValkeyVersion version);

/// While one is alive on this thread, the code running emulates at least
/// `minimum`, whatever search.emulate-release says: every fix up to that
/// release is enabled, and later fixes still follow the setting. A command new
/// in 1.3.0 (FT.CREATE FILTER, FT.HYBRID) has no older release to emulate, so
/// it opens one with 1.3.0 around compiling and evaluating its expressions and
/// around writing its reply. Nested guards keep the highest minimum.
class ScopedMinimumRelease {
 public:
  explicit ScopedMinimumRelease(vmsdk::ValkeyVersion minimum)
      : saved_(minimum_) {
    minimum_ = std::max(minimum_, minimum);
  }
  ~ScopedMinimumRelease() { minimum_ = saved_; }
  ScopedMinimumRelease(const ScopedMinimumRelease &) = delete;
  ScopedMinimumRelease &operator=(const ScopedMinimumRelease &) = delete;
  static vmsdk::ValkeyVersion Minimum() { return minimum_; }

 private:
  vmsdk::ValkeyVersion saved_;
  static thread_local vmsdk::ValkeyVersion minimum_;
};

/// Convenience overload — the constexpr ValkeyVersion ctor lets the compiler
/// fold the comparand at every call site.
inline bool EnabledInVersion(int major, int minor, int patch) {
  return EnabledInVersion(vmsdk::ValkeyVersion(major, minor, patch));
}

// Set while code that already ran for this command runs again (a re-parse),
// so its compatibility counters count the command once, not once per run.
inline thread_local bool compat_counters_suppressed = false;

// Usage count of each compatibility-fix legacy branch, keyed by the label given
// to VALKEY_SEARCH_COMPATIBILITY_FIX. Reported as the single INFO field
// compatibility_usage. Inserts are serialized by an internal mutex; the counts
// themselves are updated without it.
extern std::map<std::string, std::atomic<long long>> CompatibilityUsageMap;

// Return the entry for `label` in CompatibilityUsageMap, inserting it with a
// count of 0 if absent. Takes the map's mutex.
std::map<std::string, std::atomic<long long>>::iterator
RegisterCompatibilityUsage(absl::string_view label);

}  // namespace options
}  // namespace valkey_search

// Compatibility-defect fix gate. See COMPATIBILITY.md ("Compatibility
// Defects"). Selects between the corrected and legacy implementations of a
// compatibility-bug fix based on the runtime value of search.emulate-release:
//
//   * emulate-release >= major.minor.patch  -> run `fixed_fn()`
//   * otherwise                             -> run `old_fn()` and bump the
//                                              count for `label` in
//                                              CompatibilityUsageMap, unless
//                                              compat_counters_suppressed.
//
// Both callables must be nullary and return the same type (void is allowed).
// `label` must be a string literal. The first time a call site counts a use of
// the legacy branch, it inserts `label` into CompatibilityUsageMap (under the
// map's mutex) and keeps the iterator in a function-local static; later uses
// only do an atomic increment. The fixed branch never touches the map. All
// counts are reported in the single INFO field
// compatibility:compatibility_usage as a comma-separated list of label=count.
//
// Usage:
//   auto result = VALKEY_SEARCH_COMPATIBILITY_FIX(
//       1, 2, 2, "ft_search_attr_order_pre_1_2_2",
//       [&] { return new_path(args); },
//       [&] { return old_path(args); });
//   // Surfaces in compatibility_usage as: ft_search_attr_order_pre_1_2_2=<n>
#define VALKEY_SEARCH_COMPATIBILITY_FIX(major, minor, patch, label, fixed_fn, \
                                        old_fn)                               \
  ([&]() {                                                                    \
    static constexpr ::vmsdk::ValkeyVersion kVsCompatFixVersion{              \
        (major), (minor), (patch)};                                           \
    if (::valkey_search::options::EnabledInVersion(kVsCompatFixVersion)) {    \
      return (fixed_fn)();                                                    \
    }                                                                         \
    if (!::valkey_search::options::compat_counters_suppressed) {              \
      static const auto kVsCompatFixUsage =                                   \
          ::valkey_search::options::RegisterCompatibilityUsage(label);        \
      kVsCompatFixUsage->second.fetch_add(1, std::memory_order_relaxed);      \
    }                                                                         \
    return (old_fn)();                                                        \
  })()
