/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

// Bounded content fan-out: what a coordinator learns about one index's query
// shapes from a sample of their fan-outs (valkey-search#1324). Owned by the
// IndexSchema, so a dropped or recreated index starts fresh. Policy lives in
// fanout_content_bounding.h; this is the data it learns from.

#ifndef VALKEYSEARCH_SRC_QUERY_FANOUT_SHAPE_STATS_H_
#define VALKEYSEARCH_SRC_QUERY_FANOUT_SHAPE_STATS_H_

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/synchronization/mutex.h"

namespace valkey_search::query::fanout {

// Per query shape (fanout_content_bounding.h, QueryShapeKey), for at most
// kMaxShapes shapes; recording a new shape when full evicts the least
// recently recorded one. Thread-safe: replies are recorded from gRPC threads.
class ShapeStats {
 public:
  static constexpr size_t kMaxShapes = 32;

  struct Shape {
    // Sampled fan-outs whose winners were recorded.
    uint32_t samples{0};
    // The factor by which the binomial content limits must grow for at most
    // the target fraction of the shape's queries to find a shard holding more
    // winners than its limit: an online quantile of the winner load, >= 1.
    double winner_scale{1.0};
    // Running average of the results a shard returns: what the single-round
    // fan-out sends content for. Unset until a reply is recorded.
    std::optional<double> results_per_shard;
    // Running average of the content bytes per result that carries content;
    // unset until a reply with content is recorded.
    std::optional<double> content_bytes;
  };

  std::optional<Shape> Get(uint64_t key) const {
    absl::ReaderMutexLock lock(&mutex_);
    auto it = shapes_.find(key);
    if (it == shapes_.end()) {
      return std::nullopt;
    }
    return it->second.shape;
  }

  bool IsFull() const {
    absl::ReaderMutexLock lock(&mutex_);
    return shapes_.size() >= kMaxShapes;
  }

  // One shard's reply: `results` of them, `bytes_per_result` the average
  // content of those carrying content (unset if none did).
  void RecordReply(uint64_t key, size_t results,
                   std::optional<double> bytes_per_result) {
    absl::MutexLock lock(&mutex_);
    Shape &shape = Touch(key).shape;
    Average(shape.results_per_shard, static_cast<double>(results));
    if (bytes_per_result.has_value()) {
      Average(shape.content_bytes, *bytes_per_result);
    }
  }

  // One sampled query's winner load: the most, over the shards, of a shard's
  // winners over its binomial limit. Moves the scale toward the
  // (1 - target_rate) quantile: up by (1 - rate) when the load exceeds it,
  // down by rate when not, which settles where it does for a `target_rate`
  // fraction of the queries.
  void RecordWinnerLoad(uint64_t key, double winner_load, double target_rate) {
    absl::MutexLock lock(&mutex_);
    auto &shape = Touch(key).shape;
    const double exceeded = winner_load > shape.winner_scale ? 1.0 : 0.0;
    shape.winner_scale =
        std::max(1.0, shape.winner_scale *
                          std::exp(kLoadStep * (exceeded - target_rate)));
    ++shape.samples;
  }

 private:
  // Weight of a new sample in a running average: recent replies dominate
  // within a few dozen samples, and one odd reply moves it little.
  static constexpr double kNewSampleWeight = 1.0 / 8;
  // Step of the online quantile, in log scale: a few dozen samples move the
  // scale by orders of magnitude, one by at most ~20%.
  static constexpr double kLoadStep = 0.2;

  struct Entry {
    Shape shape;
    uint64_t last_recorded{0};
  };

  // The first sample sets the average.
  static void Average(std::optional<double> &average, double sample) {
    average = average.has_value()
                  ? *average + (sample - *average) * kNewSampleWeight
                  : sample;
  }

  // The entry for `key`, created if new, evicting the least recently
  // recorded shape when full.
  Entry &Touch(uint64_t key) ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
    auto it = shapes_.find(key);
    if (it == shapes_.end()) {
      if (shapes_.size() >= kMaxShapes) {
        shapes_.erase(std::min_element(
            shapes_.begin(), shapes_.end(), [](const auto &a, const auto &b) {
              return a.second.last_recorded < b.second.last_recorded;
            }));
      }
      it = shapes_.emplace(key, Entry{}).first;
    }
    it->second.last_recorded = ++clock_;
    return it->second;
  }

  mutable absl::Mutex mutex_;
  absl::flat_hash_map<uint64_t, Entry> shapes_ ABSL_GUARDED_BY(mutex_);
  uint64_t clock_ ABSL_GUARDED_BY(mutex_) = 0;
};

}  // namespace valkey_search::query::fanout

#endif  // VALKEYSEARCH_SRC_QUERY_FANOUT_SHAPE_STATS_H_
