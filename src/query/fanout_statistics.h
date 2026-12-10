/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

// Bounded content fan-out: what the coordinator learns about an index from
// its fan-outs, to plan the next ones (valkey-search#1324).
//
// Bounding content saves the content a shard leaves out, and costs a restart
// when a winner arrives without it. So the coordinator learns, per index, from
// a sample of its fan-outs:
//   - per projection (RETURN list), the content bytes per result: bounding
//     pays only when that content is large (ContentSizeGate);
//   - per query shape (the query without its literal terms and values), how
//     unevenly the winners spread over the shards, relative to the binomial
//     model the content limits come from. Shard-local scoring statistics and
//     uneven data can concentrate a shape's winners on one shard, so the
//     limits are scaled up until a restart is needed only as often as the
//     target rate (ObservedLoadEstimator, fanout_content_limit.h).

#ifndef VALKEYSEARCH_SRC_QUERY_FANOUT_STATISTICS_H_
#define VALKEYSEARCH_SRC_QUERY_FANOUT_STATISTICS_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"
#include "absl/random/bit_gen_ref.h"
#include "absl/synchronization/mutex.h"
#include "absl/types/span.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/query/search.h"

namespace valkey_search::query::fanout {

// Identifies what a query returns: its RETURN list, in order. Queries
// returning every field share one key.
uint64_t ProjectionKey(const SearchParameters &parameters);

// Identifies a query's shape: the structure of its filter (the kind of each
// node, terms and values left out), and the vector field of a KNN query.
// `@title:hello` and `@title:world` share a shape; `@title:hello*` does not.
uint64_t QueryShapeKey(const SearchParameters &parameters);

// Whether a record for a key would be kept.
enum class Tracking {
  kTracked,  // The key has a value.
  kNew,      // It has none yet, and there is room to start one.
  kFull,     // It has none, and the key cap is reached.
};

// Per-key values for at most kMaxKeys keys; a key past the cap is not
// tracked, so the planner never acts on it. Thread-safe: replies are recorded
// from gRPC threads.
template <typename Value>
class CappedStatsMap {
 public:
  static constexpr size_t kMaxKeys = 32;

  Tracking TrackingOf(uint64_t key) const {
    absl::ReaderMutexLock lock(&mutex_);
    return TrackingOfLocked(key);
  }

  std::optional<Value> Get(uint64_t key) const {
    absl::ReaderMutexLock lock(&mutex_);
    auto it = values_.find(key);
    if (it == values_.end()) {
      return std::nullopt;
    }
    return it->second;
  }

  // Starts `key` at `first` while there is room, or applies `update` to its
  // value once it is tracked.
  template <typename Update>
  void Record(uint64_t key, const Value &first, Update update) {
    absl::MutexLock lock(&mutex_);
    switch (TrackingOfLocked(key)) {
      case Tracking::kTracked:
        update(values_.at(key));
        break;
      case Tracking::kNew:
        values_.emplace(key, first);
        break;
      case Tracking::kFull:
        break;
    }
  }

 private:
  Tracking TrackingOfLocked(uint64_t key) const
      ABSL_SHARED_LOCKS_REQUIRED(mutex_) {
    if (values_.contains(key)) {
      return Tracking::kTracked;
    }
    return values_.size() < kMaxKeys ? Tracking::kNew : Tracking::kFull;
  }

  mutable absl::Mutex mutex_;
  absl::flat_hash_map<uint64_t, Value> values_ ABSL_GUARDED_BY(mutex_);
};

// A running average of the content bytes per result, per projection.
class ContentSizeStats {
 public:
  static constexpr size_t kMaxProjections = CappedStatsMap<double>::kMaxKeys;

  Tracking TrackingOf(uint64_t projection) const {
    return averages_.TrackingOf(projection);
  }
  // nullopt until a reply carrying content has been recorded.
  std::optional<uint64_t> AverageBytes(uint64_t projection) const;
  void Record(uint64_t projection, uint64_t bytes_per_result);

 private:
  CappedStatsMap<double> averages_;
};

// Per query shape, the factor by which the binomial content limits must grow
// for at most a target fraction of its queries to find a shard holding more
// winners than its limit. Tracked as an online quantile of each sampled
// query's winner load: the most, over the shards, of the shard's winners over
// its binomial limit.
class WinnerLoadStats {
 public:
  struct Load {
    uint32_t samples;
    double scale;  // At least 1: the binomial limits, or more.
  };

  Tracking TrackingOf(uint64_t shape) const { return loads_.TrackingOf(shape); }
  // nullopt until a sample has been recorded.
  std::optional<Load> Get(uint64_t shape) const { return loads_.Get(shape); }
  // Moves the scale toward the (1 - target_rate) quantile of the winner load.
  void Record(uint64_t shape, double winner_load, double target_rate);

 private:
  CappedStatsMap<Load> loads_;
};

// What the coordinator learns about one index from its fan-outs.
class IndexFanoutStats {
 public:
  ContentSizeStats &content_sizes() { return content_sizes_; }
  const ContentSizeStats &content_sizes() const { return content_sizes_; }
  WinnerLoadStats &winner_loads() { return winner_loads_; }
  const WinnerLoadStats &winner_loads() const { return winner_loads_; }

 private:
  ContentSizeStats content_sizes_;
  WinnerLoadStats winner_loads_;
};

// The statistics of every index the coordinator fans out for. An index that is
// dropped and recreated is a new IndexSchema, so it starts with fresh
// statistics.
class FanoutStatistics {
 public:
  static FanoutStatistics &Instance();

  // The statistics of `schema`, created on first use.
  std::shared_ptr<IndexFanoutStats> For(
      const std::shared_ptr<IndexSchema> &schema);

 private:
  struct Entry {
    std::weak_ptr<IndexSchema> schema;
    std::shared_ptr<IndexFanoutStats> stats;
  };
  absl::Mutex mutex_;
  absl::flat_hash_map<const IndexSchema *, Entry> entries_
      ABSL_GUARDED_BY(mutex_);
};

// How many samples a query shape needs before its winner load is trusted.
size_t WarmupSamples();

// Records one sampled fan-out into its index's statistics.
class FanoutSampler {
 public:
  // Once warmed up, a query is recorded with probability 1 / kSampleInterval.
  static constexpr uint64_t kSampleInterval = 16;

  struct Keys {
    uint64_t projection;
    uint64_t shape;
  };

  // Whether this query is to be recorded:
  //   - always while its projection has no content size, or its shape has
  //     fewer than WarmupSamples() samples, so every query can qualify;
  //   - at random, 1 in kSampleInterval, after that: a draw, not a shared
  //     counter, so a fixed order of queries cannot keep skipping one;
  //   - never once neither statistic can track it, as nothing would be kept.
  static bool ShouldSample(const IndexFanoutStats &stats, Keys keys,
                           absl::BitGenRef gen);

  // `binomial_limits`: the content limit the binomial model gives each target,
  // against which the winner load is measured.
  FanoutSampler(std::shared_ptr<IndexFanoutStats> stats, Keys keys,
                absl::InlinedVector<uint64_t, 16> binomial_limits)
      : stats_(std::move(stats)),
        keys_(keys),
        binomial_limits_(std::move(binomial_limits)) {}

  size_t target_count() const { return binomial_limits_.size(); }

  // Records the average content bytes of the results that carry content.
  void RecordReply(
      const coordinator::SearchIndexPartitionResponse &response) const;

  // Records the winner load of `winners_per_target`, the reply's results
  // counted by the target that returned them.
  void RecordWinners(absl::Span<const size_t> winners_per_target,
                     double target_rate) const;

 private:
  const std::shared_ptr<IndexFanoutStats> stats_;
  const Keys keys_;
  const absl::InlinedVector<uint64_t, 16> binomial_limits_;
};

}  // namespace valkey_search::query::fanout

#endif  // VALKEYSEARCH_SRC_QUERY_FANOUT_STATISTICS_H_
