/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/fanout_statistics.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <typeinfo>
#include <utility>

#include "absl/hash/hash.h"
#include "absl/random/bit_gen_ref.h"
#include "absl/random/distributions.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/query/predicate.h"
#include "src/query/search.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::query::fanout {

namespace {

// Weight of a new sample in the running average: recent replies dominate
// within a few dozen samples, and one odd reply moves it little.
constexpr double kNewSampleWeight = 1.0 / 8;

// Step of the online quantile, in log scale: a few dozen samples move the
// scale by orders of magnitude, while one sample moves it by at most ~20%.
constexpr double kLoadStep = 0.2;

CONTROLLED_SIZE_T(BoundedContentWarmupSamples, 8);

// The shape of the filter tree under `node`: each node's concrete kind and
// what it is applied to, terms and values left out.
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
    case PredicateType::kNone:
      return shape;
  }
  return shape;
}

}  // namespace

size_t WarmupSamples() { return BoundedContentWarmupSamples.GetValue(); }

uint64_t QueryShapeKey(const SearchParameters &parameters) {
  return absl::HashOf(
      FilterShape(parameters.filter_parse_results.root_predicate.get()),
      parameters.IsVectorQuery(), parameters.attribute_alias);
}

uint64_t ProjectionKey(const SearchParameters &parameters) {
  uint64_t key = absl::HashOf(parameters.return_attributes.size());
  for (const auto &attribute : parameters.return_attributes) {
    key = absl::HashOf(key, vmsdk::ToStringView(attribute.identifier.get()));
  }
  return key;
}

std::optional<uint64_t> ContentSizeStats::AverageBytes(
    uint64_t projection) const {
  auto average = averages_.Get(projection);
  if (!average) {
    return std::nullopt;
  }
  return static_cast<uint64_t>(*average);
}

void ContentSizeStats::Record(uint64_t projection, uint64_t bytes_per_result) {
  const double sample = static_cast<double>(bytes_per_result);
  averages_.Record(projection, sample, [sample](double &average) {
    average += (sample - average) * kNewSampleWeight;
  });
}

void WinnerLoadStats::Record(uint64_t shape, double winner_load,
                             double target_rate) {
  // A query needs a restart when its load exceeds the scale: step up by
  // (1 - rate) when it does and down by rate when it does not, which settles
  // where it does for a `target_rate` fraction of the queries.
  auto step = [winner_load, target_rate](Load &load) {
    const double exceeded = winner_load > load.scale ? 1.0 : 0.0;
    load.scale = std::max(
        1.0, load.scale * std::exp(kLoadStep * (exceeded - target_rate)));
    ++load.samples;
  };
  Load first{0, 1.0};
  step(first);
  loads_.Record(shape, first, step);
}

FanoutStatistics &FanoutStatistics::Instance() {
  static auto *instance = new FanoutStatistics();
  return *instance;
}

std::shared_ptr<IndexFanoutStats> FanoutStatistics::For(
    const std::shared_ptr<IndexSchema> &schema) {
  {
    absl::ReaderMutexLock lock(&mutex_);
    auto it = entries_.find(schema.get());
    if (it != entries_.end() && it->second.schema.lock() == schema) {
      return it->second.stats;
    }
  }
  absl::MutexLock lock(&mutex_);
  auto it = entries_.find(schema.get());
  if (it != entries_.end() && it->second.schema.lock() == schema) {
    return it->second.stats;
  }
  // A new index, or a new one at a dropped index's address. Entries of
  // dropped indexes go now, so the map holds no more than the live indexes.
  absl::erase_if(entries_, [](const auto &entry) {
    return entry.second.schema.expired();
  });
  auto stats = std::make_shared<IndexFanoutStats>();
  entries_[schema.get()] = Entry{schema, stats};
  return stats;
}

bool FanoutSampler::ShouldSample(const IndexFanoutStats &stats, Keys keys,
                                 absl::BitGenRef gen) {
  const Tracking size = stats.content_sizes().TrackingOf(keys.projection);
  const Tracking load = stats.winner_loads().TrackingOf(keys.shape);
  if (size == Tracking::kFull && load == Tracking::kFull) {
    return false;
  }
  if (size == Tracking::kNew || load == Tracking::kNew) {
    return true;
  }
  const auto loads = stats.winner_loads().Get(keys.shape);
  if (loads.has_value() && loads->samples < WarmupSamples()) {
    return true;
  }
  return absl::Bernoulli(gen, 1.0 / kSampleInterval);
}

void FanoutSampler::RecordReply(
    const coordinator::SearchIndexPartitionResponse &response) const {
  uint64_t bytes = 0;
  uint64_t results = 0;
  for (const auto &entry : response.neighbors()) {
    if (entry.content_omitted()) {
      continue;
    }
    ++results;
    for (const auto &content : entry.attribute_contents()) {
      bytes += content.identifier().size() + content.content().size();
    }
  }
  if (results > 0) {
    stats_->content_sizes().Record(keys_.projection, bytes / results);
  }
}

void FanoutSampler::RecordWinners(absl::Span<const size_t> winners_per_target,
                                  double target_rate) const {
  double winner_load = 0;
  for (size_t i = 0; i < winners_per_target.size(); ++i) {
    if (winners_per_target[i] == 0) {
      continue;
    }
    const uint64_t limit = binomial_limits_[i];
    winner_load = std::max(
        winner_load, limit == 0 ? std::numeric_limits<double>::infinity()
                                : static_cast<double>(winners_per_target[i]) /
                                      static_cast<double>(limit));
  }
  stats_->winner_loads().Record(keys_.shape, winner_load, target_rate);
}

}  // namespace valkey_search::query::fanout
