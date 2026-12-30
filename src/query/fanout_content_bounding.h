/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

// Bounded content fan-out: planning (valkey-search#1324).
//
// A fanned-out query bounded to K results (KNN K, or LIMIT offset+count) needs
// all K from one shard in the worst case, so every shard returns up to K
// results with content, and the coordinator keeps K. Bounded content asks
// every shard for its K candidates (keys and scores) but content for only its
// first E_i. The coordinator still ranks every candidate; if a result it needs
// arrived without content, the query is restarted once with full content
// (fanout.cc), so the reply is the single-round one. A low E_i costs latency
// on some queries, never correctness.
//
// E_i. Keys hash to slots, so a winner lands on shard i with probability p_i,
// its share of the slots, and a shard's winners follow Binomial(K, p_i). E_i
// is the smallest limit keeping the chance that any shard holds more winners
// than its limit at or below the target restart rate. Shard-local scoring
// statistics and uneven data can concentrate a shape's winners on one shard,
// so each query shape's learned winner scale raises the limits until restarts
// are about as rare as intended (ShapeStats).
//
// Whether to bound. Bounding saves the content a shard leaves out of what it
// would have sent; a restart costs a full fan-out. A query is bounded only
// when its shape is learned, its results carry enough content to matter, and
// the content moved, counting restarts, is less than the single-round path's.
// Both are counted in the results shards actually return, not K: a selective
// query returning a few results per shard has nothing to leave out.

#ifndef VALKEYSEARCH_SRC_QUERY_FANOUT_CONTENT_BOUNDING_H_
#define VALKEYSEARCH_SRC_QUERY_FANOUT_CONTENT_BOUNDING_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "absl/container/inlined_vector.h"
#include "absl/random/bit_gen_ref.h"
#include "absl/types/span.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/query/fanout_shape_stats.h"
#include "src/query/search.h"
#include "vmsdk/src/cluster_map.h"

namespace valkey_search::query::fanout {

// Identifies a query's shape: what decides how many results its shards return
// and how they spread. The filter's structure (each node's kind, and the
// fields it applies to, terms and values left out), the vector field of a KNN
// query, and the RETURN list, which decides its content. `@title:hello` and
// `@title:world` share a shape; `@title:hello*` and `hello` do not.
uint64_t QueryShapeKey(const SearchParameters &parameters);

// K: KNN K, or LIMIT offset+count.
uint64_t CandidateLimit(const SearchParameters &parameters);

using ShardLimits = absl::InlinedVector<uint64_t, 16>;

// The content limit E_i of each of `targets`: the smallest keeping the chance
// of a restart at or below `restart_rate`, from their slot shares, then
// raised by `winner_scale`. Each is in [ceil(K * p_i), K]; 0 for a target
// owning no slots.
ShardLimits ContentLimits(
    uint64_t candidate_limit,
    absl::Span<const vmsdk::cluster_map::NodeInfo> targets, double restart_rate,
    double winner_scale = 1.0);

struct BoundingPolicy {
  // Target fraction of bounded queries that restart.
  double restart_rate;
  // Results carrying fewer content bytes on average are not worth bounding.
  uint64_t min_content_bytes;
  // Samples a shape needs before its learning is trusted.
  size_t warmup_samples;
};

struct BoundedContentPlan {
  uint64_t candidate_limit;    // K: candidates (keys and scores) per shard.
  ShardLimits content_limits;  // E_i per target, in target order.
};

// The plan for bounding `parameters`' fan-out to `targets`, or nullopt for
// the single-round fan-out: the query is not eligible, its shape `shape` is
// not learned yet, its content is too small, or bounding would not move less
// content than the single round, counting restarts.
std::optional<BoundedContentPlan> PlanBoundedContent(
    const SearchParameters &parameters,
    absl::Span<const vmsdk::cluster_map::NodeInfo> targets,
    const ShapeStats &stats, uint64_t shape, const BoundingPolicy &policy);

// Records one sampled fan-out into its index's ShapeStats.
class FanoutSampler {
 public:
  // Once a shape is learned, a query is recorded with probability
  // 1 / kSampleInterval.
  static constexpr uint64_t kSampleInterval = 16;

  // Whether this query is to be recorded:
  //   - always while its shape is new or has fewer than `warmup_samples`
  //     samples, so every shape can be learned;
  //   - at random, 1 in kSampleInterval, once learned: a draw, not a shared
  //     counter, so a fixed order of queries cannot keep skipping one;
  //   - also at random for a new shape once the stats are full, so a stream
  //     of one-off shapes costs no more than a learned one.
  static bool ShouldSample(const ShapeStats &stats, uint64_t shape,
                           size_t warmup_samples, absl::BitGenRef gen);

  // `binomial_limits`: the content limit the binomial model gives each target,
  // against which the winner load is measured.
  FanoutSampler(std::shared_ptr<ShapeStats> stats, uint64_t shape,
                ShardLimits binomial_limits)
      : stats_(std::move(stats)),
        shape_(shape),
        binomial_limits_(std::move(binomial_limits)) {}

  size_t target_count() const { return binomial_limits_.size(); }

  // Records how many results a shard returned and their content size.
  void RecordReply(
      const coordinator::SearchIndexPartitionResponse &response) const;

  // Records the winner load of `winners_per_target`: the results the command
  // needs, counted by the target that returned them.
  void RecordWinners(absl::Span<const size_t> winners_per_target,
                     double target_rate) const;

 private:
  const std::shared_ptr<ShapeStats> stats_;
  const uint64_t shape_;
  const ShardLimits binomial_limits_;
};

// How a fan-out handles content.
struct FanoutContentDecision {
  // Set to bound per-shard content in round 1; unset for the single round.
  std::optional<BoundedContentPlan> plan;
  // Set when the fan-out, either kind, is recorded for later planning.
  std::shared_ptr<const FanoutSampler> sampler;
};

// How to fan `parameters` out to `targets`, from the settings and what its
// index has learned.
FanoutContentDecision DecideFanoutContent(
    const SearchParameters &parameters,
    const std::vector<vmsdk::cluster_map::NodeInfo> &targets);

}  // namespace valkey_search::query::fanout

#endif  // VALKEYSEARCH_SRC_QUERY_FANOUT_CONTENT_BOUNDING_H_
