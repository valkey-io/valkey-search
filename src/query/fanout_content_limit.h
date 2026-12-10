/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

// Bounded content fan-out: planning (valkey-search#1324).
//
// A fanned-out query bounded to K results (KNN K, or LIMIT offset+count) needs
// all K from one shard in the worst case, so today every shard returns K
// results with content: N * K records moved to keep K. Bounded content asks
// every shard for K candidates (keys and scores) but content for only its
// first E_i. The coordinator still ranks every candidate; if a winner arrived
// without content, the query is restarted once with full content, so the
// result is the single-round one (content_bounded_fanout.h). A low E_i
// therefore costs latency on some queries, never correctness.
//
// How E_i is chosen. Keys hash to slots, so a global winner lands on shard i
// with probability p_i, the shard's share of the slots, and the number of
// winners on that shard is Binomial(K, p_i). A query needs the second round
// when any shard holds more winners than its E_i. The estimator picks the
// smallest E_i that keeps the chance of that at or below a target refetch
// rate alpha, split evenly over the shards (alpha / N each, so the sum over
// shards is at most alpha). Small clusters get E_i close to K, where a second
// round would cost more than it saves; large clusters get E_i close to K * p_i.
//
// Winners do not always follow the slots: shard-local scoring statistics and
// uneven data can concentrate a query's winners on one shard. So each query
// shape's observed winner load scales the limits up until a restart is needed
// about as rarely as alpha intends (ObservedLoadEstimator).
//
// Whether to bound at all. The content a shard leaves out is what bounding
// saves; a restart, a full fan-out, is what it may cost. A query is bounded
// only when its results, for what it returns, have been seen to carry enough
// content (ContentSizeGate), its shape's winner load is known
// (ObservedLoadGate), and the content moved, counting the restarts, is less
// than the single-round path's (FanoutContentPlanner).
//
// This file is policy only: no I/O, unit-tested directly.

#ifndef VALKEYSEARCH_SRC_QUERY_FANOUT_CONTENT_LIMIT_H_
#define VALKEYSEARCH_SRC_QUERY_FANOUT_CONTENT_LIMIT_H_

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <optional>

#include "absl/container/inlined_vector.h"
#include "absl/types/span.h"
#include "src/query/fanout_statistics.h"
#include "src/query/search.h"
#include "vmsdk/src/cluster_map.h"

namespace valkey_search::query::fanout {

struct EstimateInput {
  uint64_t candidate_limit;                // K
  absl::Span<const double> shard_weights;  // p_i: each target's share
};

// Chooses each shard's content limit E_i. Implementations write one value per
// shard weight into `limits`, each in [ceil(K * p_i), K].
//
// The extension point for other policies; an adaptive one would wrap a base
// estimator and correct its input or output per index.
class ContentLimitEstimator {
 public:
  virtual ~ContentLimitEstimator() = default;
  virtual void Estimate(const EstimateInput &input,
                        absl::Span<uint64_t> limits) const = 0;
};

// The smallest E_i per shard that keeps the query-level chance of a refetch
// round at or below `target_refetch_rate` (see the file comment). 0 never
// refetches (every E_i = K); 1 is the most aggressive setting, still at or
// above each shard's mean share.
class RefetchRateEstimator final : public ContentLimitEstimator {
 public:
  explicit RefetchRateEstimator(double target_refetch_rate);
  void Estimate(const EstimateInput &input,
                absl::Span<uint64_t> limits) const override;

 private:
  double target_refetch_rate_;
};

// Raises a base estimator's limits by the factor a query shape's winners have
// been seen to need (WinnerLoadStats), capped at K and never below the base:
// where winners concentrate on one shard, the limits grow until a restart is
// needed about as rarely as the model intends.
class ObservedLoadEstimator final : public ContentLimitEstimator {
 public:
  ObservedLoadEstimator(const ContentLimitEstimator &base, double scale)
      : base_(base), scale_(scale) {}
  void Estimate(const EstimateInput &input,
                absl::Span<uint64_t> limits) const override;

 private:
  const ContentLimitEstimator &base_;
  const double scale_;
};

// Decides whether bounding content can pay for a possible second round.
class BoundingGate {
 public:
  virtual ~BoundingGate() = default;
  virtual bool ShouldBound(const SearchParameters &parameters) const = 0;
};

// Bounds a query when its results, for its projection, have been seen to
// carry at least `min_content_bytes` of content on average. A projection not
// seen yet is not bounded. 0 bounds every query.
class ContentSizeGate final : public BoundingGate {
 public:
  ContentSizeGate(const ContentSizeStats &stats, uint64_t min_content_bytes)
      : stats_(stats), min_content_bytes_(min_content_bytes) {}
  bool ShouldBound(const SearchParameters &parameters) const override;

 private:
  const ContentSizeStats &stats_;
  const uint64_t min_content_bytes_;
};

// Bounds a query once its shape's winner load is known from at least
// `min_samples` samples; 0 bounds every query.
class ObservedLoadGate final : public BoundingGate {
 public:
  ObservedLoadGate(const WinnerLoadStats &stats, size_t min_samples)
      : stats_(stats), min_samples_(min_samples) {}
  bool ShouldBound(const SearchParameters &parameters) const override;

 private:
  const WinnerLoadStats &stats_;
  const size_t min_samples_;
};

// Bounds a query only when every one of its gates does.
class AllOfGates final : public BoundingGate {
 public:
  explicit AllOfGates(std::initializer_list<const BoundingGate *> gates)
      : gates_(gates) {}
  bool ShouldBound(const SearchParameters &parameters) const override;

 private:
  absl::InlinedVector<const BoundingGate *, 4> gates_;
};

using ShardLimits = absl::InlinedVector<uint64_t, 16>;

struct BoundedContentPlan {
  uint64_t candidate_limit;    // K: candidates (keys and scores) per shard.
  ShardLimits content_limits;  // E_i per target, in target order.
};

// Decides whether a fan-out bounds per-shard content, and with what limits.
class FanoutContentPlanner {
 public:
  // `restart_rate`: the fraction of bounded queries expected to restart, each
  // costing a full fan-out.
  FanoutContentPlanner(const ContentLimitEstimator &estimator,
                       const BoundingGate &gate, double restart_rate = 0)
      : estimator_(estimator), gate_(gate), restart_rate_(restart_rate) {}

  // A plan for fanning `parameters` out to `targets`, or nullopt when the
  // query takes the single-round path: it is not eligible, the gate does not
  // bound it, or it would not move less content than the single-round path,
  // counting the restarts.
  std::optional<BoundedContentPlan> Plan(
      const SearchParameters &parameters,
      absl::Span<const vmsdk::cluster_map::NodeInfo> targets) const;

  // Whether the query's shape allows bounding content at all.
  static bool IsEligible(const SearchParameters &parameters);

  // K for an eligible query: KNN K, or LIMIT offset+count.
  static uint64_t CandidateLimit(const SearchParameters &parameters);

  // `estimator`'s content limit for each of `targets`, from their slot shares.
  static ShardLimits Estimate(
      const ContentLimitEstimator &estimator, uint64_t candidate_limit,
      absl::Span<const vmsdk::cluster_map::NodeInfo> targets);

 private:
  const ContentLimitEstimator &estimator_;
  const BoundingGate &gate_;
  const double restart_rate_;
};

}  // namespace valkey_search::query::fanout

#endif  // VALKEYSEARCH_SRC_QUERY_FANOUT_CONTENT_LIMIT_H_
