/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

// Bounded content fan-out: what the coordinator learns about an index from
// its fan-outs, to plan the next ones (valkey-search#1324).
//
// Bounding content saves the content a shard leaves out, and may cost a
// second round. It pays only when that content is large, which depends on the
// index and on what the query returns. So the coordinator keeps, per index
// and per projection (RETURN list), a running average of the content bytes
// per result, sampled from the shards' replies. The planner bounds a query
// only when that average is large enough (ContentSizeGate,
// fanout_content_limit.h).

#ifndef VALKEYSEARCH_SRC_QUERY_FANOUT_STATISTICS_H_
#define VALKEYSEARCH_SRC_QUERY_FANOUT_STATISTICS_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/random/bit_gen_ref.h"
#include "absl/synchronization/mutex.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/query/search.h"

namespace valkey_search::query::fanout {

// Identifies what a query returns: its RETURN list, in order. Queries
// returning every field share one key.
uint64_t ProjectionKey(const SearchParameters &parameters);

// A running average of the content bytes per result, per projection.
// Thread-safe: replies are recorded from gRPC threads.
class ContentSizeStats {
 public:
  // Projections past this many are not tracked, so never bounded.
  static constexpr size_t kMaxProjections = 32;

  // Whether a record for a projection would be kept.
  enum class Tracking {
    kTracked,  // It has an average.
    kNew,      // It has none yet, and there is room to start one.
    kFull,     // It has none, and the projection cap is reached.
  };
  Tracking TrackingOf(uint64_t projection) const;

  // nullopt until a reply carrying content has been recorded.
  std::optional<uint64_t> AverageBytes(uint64_t projection) const;
  void Record(uint64_t projection, uint64_t bytes_per_result);

 private:
  Tracking TrackingOfLocked(uint64_t projection) const
      ABSL_SHARED_LOCKS_REQUIRED(mutex_);

  mutable absl::Mutex mutex_;
  absl::flat_hash_map<uint64_t, double> averages_ ABSL_GUARDED_BY(mutex_);
};

// What the coordinator learns about one index from its fan-outs.
class IndexFanoutStats {
 public:
  ContentSizeStats &content_sizes() { return content_sizes_; }
  const ContentSizeStats &content_sizes() const { return content_sizes_; }

 private:
  ContentSizeStats content_sizes_;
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

// Records the content sizes in one fan-out's shard replies into its index's
// statistics.
class ContentSizeSampler {
 public:
  // Once its projection has an average, a query is recorded with probability
  // 1 / kSampleInterval.
  static constexpr uint64_t kSampleInterval = 16;

  // A sampler if this query is to be recorded, nullptr otherwise:
  //   - always while its projection has no average, so every query shape can
  //     qualify for bounding;
  //   - at random, 1 in kSampleInterval, once it has one: a draw, not a shared
  //     counter, so a fixed order of query shapes cannot keep skipping one;
  //   - never once the projection cap is reached, as nothing would be kept.
  static std::shared_ptr<const ContentSizeSampler> MaybeCreate(
      std::shared_ptr<IndexFanoutStats> stats, uint64_t projection,
      absl::BitGenRef gen);

  ContentSizeSampler(std::shared_ptr<IndexFanoutStats> stats,
                     uint64_t projection)
      : stats_(std::move(stats)), projection_(projection) {}

  // Records the average content bytes of the results that carry content.
  void Record(const coordinator::SearchIndexPartitionResponse &response) const;

 private:
  const std::shared_ptr<IndexFanoutStats> stats_;
  const uint64_t projection_;
};

}  // namespace valkey_search::query::fanout

#endif  // VALKEYSEARCH_SRC_QUERY_FANOUT_STATISTICS_H_
