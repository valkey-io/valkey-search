/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/fanout_content_bounding.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <typeinfo>
#include <utility>
#include <vector>

#include "absl/hash/hash.h"
#include "absl/random/bit_gen_ref.h"
#include "absl/random/distributions.h"
#include "absl/random/random.h"
#include "absl/types/span.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/query/fanout_shape_stats.h"
#include "src/query/predicate.h"
#include "src/query/search.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/cluster_map.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::query::fanout {

namespace {

CONTROLLED_SIZE_T(BoundedContentWarmupSamples, 8);

// The shape of the filter tree under `node`: each node's concrete kind and the
// fields it applies to, terms and values left out.
uint64_t FilterShape(const Predicate *node) {
  if (node == nullptr) {
    return 0;
  }
  // The concrete class tells a term from a prefix, suffix or fuzzy match; the
  // type tells AND from OR, which share a class.
  uint64_t shape = absl::HashOf(typeid(*node).hash_code(),
                                static_cast<int>(node->GetType()));
  switch (node->GetType()) {
    case PredicateType::kComposedAnd:
    case PredicateType::kComposedOr: {
      const auto &composed = static_cast<const ComposedPredicate &>(*node);
      shape = absl::HashOf(shape, composed.GetSlop(), composed.GetInorder());
      for (const auto &child : composed.GetChildren()) {
        shape = absl::HashOf(shape, FilterShape(child.get()));
      }
      return shape;
    }
    case PredicateType::kNegate:
      return absl::HashOf(
          shape,
          FilterShape(
              static_cast<const NegatePredicate &>(*node).GetPredicate()));
    case PredicateType::kNumeric:
      return absl::HashOf(
          shape, static_cast<const NumericPredicate &>(*node).GetIdentifier());
    case PredicateType::kTag:
      return absl::HashOf(
          shape, static_cast<const TagPredicate &>(*node).GetIdentifier());
    case PredicateType::kVectorRange:
      return absl::HashOf(
          shape,
          static_cast<const VectorRangePredicate &>(*node).GetIdentifier());
    case PredicateType::kText:
      return absl::HashOf(
          shape, static_cast<const TextPredicate &>(*node).GetFieldMask());
    case PredicateType::kNone:
      return shape;
  }
  return shape;
}

// The smallest e >= ceil(K * p) with P(X > e) <= tolerance, X ~ Bin(K, p).
//
// Two passes over the binomial terms from ceil(K * p) + 1 upward, each built
// from the previous by the ratio pmf(x+1) / pmf(x) = (K-x)/(x+1) * p/(1-p):
// the first sums the tail above ceil(K * p), the second subtracts terms until
// the tail is within tolerance. Past the mean the terms only shrink, so the
// first pass stops once they no longer change the sum -- about nine standard
// deviations in. No allocation; one lgamma-based term per call.
uint64_t SmallestSafeLimit(uint64_t k, double p, double tolerance) {
  if (p <= 0.0) {
    return 0;
  }
  const double kd = static_cast<double>(k);
  const uint64_t mean_share =
      std::min(k, static_cast<uint64_t>(std::ceil(kd * p - 1e-9)));
  if (p >= 1.0 || tolerance <= 0.0 || mean_share >= k) {
    return k;
  }
  const double odds = p / (1.0 - p);
  const double x0 = static_cast<double>(mean_share + 1);
  const double first_term =
      std::exp(std::lgamma(kd + 1.0) - std::lgamma(x0 + 1.0) -
               std::lgamma(kd - x0 + 1.0) + x0 * std::log(p) +
               (kd - x0) * std::log1p(-p));
  double tail = 0.0;
  double term = first_term;
  for (uint64_t x = mean_share + 1; x <= k && term > 0.0; ++x) {
    tail += term;
    if (term < tail * std::numeric_limits<double>::epsilon()) {
      break;
    }
    term *= static_cast<double>(k - x) / static_cast<double>(x + 1) * odds;
  }
  uint64_t limit = mean_share;
  term = first_term;
  while (tail > tolerance && limit < k) {
    ++limit;
    tail -= term;
    term *=
        static_cast<double>(k - limit) / static_cast<double>(limit + 1) * odds;
  }
  return limit;
}

// Each target's share of the slots the targets own. Equal shares when a
// target's slot ownership is unknown.
absl::InlinedVector<double, 16> ShardWeights(
    absl::Span<const vmsdk::cluster_map::NodeInfo> targets) {
  absl::InlinedVector<double, 16> weights(targets.size(), 0.0);
  double total = 0.0;
  for (size_t i = 0; i < targets.size(); ++i) {
    if (targets[i].shard == nullptr) {
      total = 0.0;
      break;
    }
    for (const auto &[start, end] : targets[i].shard->owned_slots) {
      weights[i] += static_cast<double>(end) - static_cast<double>(start) + 1;
    }
    total += weights[i];
  }
  if (total <= 0.0) {
    std::fill(weights.begin(), weights.end(),
              1.0 / static_cast<double>(targets.size()));
    return weights;
  }
  for (auto &weight : weights) {
    weight /= total;
  }
  return weights;
}

// Whether the query's shape allows bounding content at all.
bool IsEligible(const SearchParameters &parameters) {
  // NOCONTENT moves no content, so there is nothing to bound. SORTBY / INKEYS
  // order or filter on content the coordinator does not have for a key-only
  // candidate, so every candidate needs its content.
  return !parameters.no_content && !parameters.RequiresCompleteResults() &&
         parameters.bounded_content() != nullptr &&
         !ShouldReturnNoResults(parameters) && CandidateLimit(parameters) > 0;
}

}  // namespace

uint64_t QueryShapeKey(const SearchParameters &parameters) {
  uint64_t key = absl::HashOf(
      FilterShape(parameters.filter_parse_results.root_predicate.get()),
      parameters.attribute_alias, parameters.return_attributes.size());
  for (const auto &attribute : parameters.return_attributes) {
    key = absl::HashOf(key, vmsdk::ToStringView(attribute.identifier.get()));
  }
  return key;
}

uint64_t CandidateLimit(const SearchParameters &parameters) {
  if (parameters.IsVectorQuery()) {
    return parameters.k > 0 ? static_cast<uint64_t>(parameters.k) : 0;
  }
  const uint64_t offset = parameters.limit.first_index;
  const uint64_t count = parameters.limit.number;
  return count > std::numeric_limits<uint64_t>::max() - offset
             ? std::numeric_limits<uint64_t>::max()
             : offset + count;
}

ShardLimits ContentLimits(
    uint64_t candidate_limit,
    absl::Span<const vmsdk::cluster_map::NodeInfo> targets, double restart_rate,
    double winner_scale) {
  ShardLimits limits(targets.size());
  if (targets.empty()) {
    return limits;
  }
  const auto weights = ShardWeights(targets);
  // Split evenly over the shards, so the query-level rate is at most this.
  const double per_shard_tolerance =
      std::clamp(restart_rate, 0.0, 1.0) / static_cast<double>(targets.size());
  // Shards usually own equal shares; compute each distinct share once.
  std::optional<double> last_weight;
  uint64_t last_limit = 0;
  for (size_t i = 0; i < limits.size(); ++i) {
    if (last_weight != weights[i]) {
      last_limit =
          SmallestSafeLimit(candidate_limit, weights[i], per_shard_tolerance);
      last_weight = weights[i];
    }
    // Clamped before the conversion, so a large scale cannot overflow it.
    const double scaled = std::clamp(
        std::ceil(static_cast<double>(last_limit) * winner_scale - 1e-9),
        static_cast<double>(last_limit), static_cast<double>(candidate_limit));
    limits[i] = static_cast<uint64_t>(scaled);
  }
  return limits;
}

std::optional<BoundedContentPlan> PlanBoundedContent(
    const SearchParameters &parameters,
    absl::Span<const vmsdk::cluster_map::NodeInfo> targets,
    const ShapeStats &stats, uint64_t shape, const BoundingPolicy &policy) {
  if (targets.size() < 2 || !IsEligible(parameters)) {
    return std::nullopt;
  }
  const auto learned = stats.Get(shape);
  if (policy.warmup_samples > 0 &&
      (!learned || learned->samples < policy.warmup_samples)) {
    return std::nullopt;
  }
  if (policy.min_content_bytes > 0 &&
      (!learned || !learned->content_bytes ||
       *learned->content_bytes <
           static_cast<double>(policy.min_content_bytes))) {
    return std::nullopt;
  }
  BoundedContentPlan plan{CandidateLimit(parameters), {}};
  plan.content_limits =
      ContentLimits(plan.candidate_limit, targets, policy.restart_rate,
                    learned ? learned->winner_scale : 1.0);
  // Content moved, in results per shard: the single round sends content for
  // what each shard returns, up to K; a bounded round for at most E_i of them,
  // plus a full fan-out for the queries that restart.
  const double k = static_cast<double>(plan.candidate_limit);
  const double returned = learned && learned->results_per_shard
                              ? std::min(k, *learned->results_per_shard)
                              : k;
  const double single_round = static_cast<double>(targets.size()) * returned;
  double bounded = single_round * policy.restart_rate;
  for (uint64_t limit : plan.content_limits) {
    bounded += std::min(static_cast<double>(limit), returned);
  }
  if (bounded >= single_round) {
    return std::nullopt;
  }
  return plan;
}

bool FanoutSampler::ShouldSample(const ShapeStats &stats, uint64_t shape,
                                 size_t warmup_samples, absl::BitGenRef gen) {
  const auto learned = stats.Get(shape);
  const bool learning =
      learned ? learned->samples < warmup_samples : !stats.IsFull();
  return learning || absl::Bernoulli(gen, 1.0 / kSampleInterval);
}

void FanoutSampler::RecordReply(
    const coordinator::SearchIndexPartitionResponse &response) const {
  uint64_t bytes = 0;
  uint64_t with_content = 0;
  for (const auto &entry : response.neighbors()) {
    if (entry.content_omitted()) {
      continue;
    }
    ++with_content;
    for (const auto &content : entry.attribute_contents()) {
      bytes += content.identifier().size() + content.content().size();
    }
  }
  std::optional<double> bytes_per_result;
  if (with_content > 0) {
    bytes_per_result =
        static_cast<double>(bytes) / static_cast<double>(with_content);
  }
  stats_->RecordReply(shape_, response.neighbors_size(), bytes_per_result);
}

void FanoutSampler::RecordWinners(absl::Span<const size_t> winners_per_target,
                                  double target_rate) const {
  double winner_load = 0;
  for (size_t i = 0; i < winners_per_target.size(); ++i) {
    if (winners_per_target[i] == 0) {
      continue;
    }
    // A target given no limit (no slots in the map it was planned with, so a
    // stale one) is measured as if it had 1: its load stays finite, and so
    // does the scale learned from it.
    const uint64_t limit = std::max<uint64_t>(binomial_limits_[i], 1);
    winner_load =
        std::max(winner_load, static_cast<double>(winners_per_target[i]) /
                                  static_cast<double>(limit));
  }
  stats_->RecordWinnerLoad(shape_, winner_load, target_rate);
}

FanoutContentDecision DecideFanoutContent(
    const SearchParameters &parameters,
    const std::vector<vmsdk::cluster_map::NodeInfo> &targets) {
  if (!options::GetFanoutBoundedContent().GetValue() || targets.size() < 2 ||
      !IsEligible(parameters)) {
    return {};
  }
  // A shard keeps at most this many non-vector results for content
  // resolution, so a larger bound saves nothing; it would only grow the
  // estimator's work. KNN K is bounded where it is parsed.
  const uint64_t k = CandidateLimit(parameters);
  if (parameters.IsNonVectorQuery() &&
      k > options::GetMaxNonVectorSearchResultsFetched().GetValue()) {
    return {};
  }
  const std::shared_ptr<ShapeStats> &stats =
      parameters.index_schema->GetFanoutShapeStats();
  const uint64_t shape = QueryShapeKey(parameters);
  const BoundingPolicy policy{
      options::GetFanoutContentRefetchRatio(),
      static_cast<uint64_t>(options::GetFanoutContentMinBytes().GetValue()),
      BoundedContentWarmupSamples.GetValue()};
  FanoutContentDecision decision{
      PlanBoundedContent(parameters, targets, *stats, shape, policy), nullptr};
  thread_local absl::BitGen gen;
  if (FanoutSampler::ShouldSample(*stats, shape, policy.warmup_samples, gen)) {
    // The winner load is measured against the binomial limits, bounded or
    // not, so a shape is learned before it is ever bounded.
    decision.sampler = std::make_shared<const FanoutSampler>(
        stats, shape, ContentLimits(k, targets, policy.restart_rate));
  }
  return decision;
}

}  // namespace valkey_search::query::fanout
