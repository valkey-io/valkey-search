/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/fanout_statistics.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>

#include "absl/hash/hash.h"
#include "absl/random/bit_gen_ref.h"
#include "absl/random/distributions.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/query/search.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::query::fanout {

namespace {

// Weight of a new sample in the running average: recent replies dominate
// within a few dozen samples, and one odd reply moves it little.
constexpr double kNewSampleWeight = 1.0 / 8;

}  // namespace

uint64_t ProjectionKey(const SearchParameters &parameters) {
  uint64_t key = absl::HashOf(parameters.return_attributes.size());
  for (const auto &attribute : parameters.return_attributes) {
    key = absl::HashOf(key, vmsdk::ToStringView(attribute.identifier.get()));
  }
  return key;
}

ContentSizeStats::Tracking ContentSizeStats::TrackingOf(
    uint64_t projection) const {
  absl::ReaderMutexLock lock(&mutex_);
  return TrackingOfLocked(projection);
}

ContentSizeStats::Tracking ContentSizeStats::TrackingOfLocked(
    uint64_t projection) const {
  if (averages_.contains(projection)) {
    return Tracking::kTracked;
  }
  return averages_.size() < kMaxProjections ? Tracking::kNew : Tracking::kFull;
}

std::optional<uint64_t> ContentSizeStats::AverageBytes(
    uint64_t projection) const {
  absl::ReaderMutexLock lock(&mutex_);
  auto it = averages_.find(projection);
  if (it == averages_.end()) {
    return std::nullopt;
  }
  return static_cast<uint64_t>(it->second);
}

void ContentSizeStats::Record(uint64_t projection, uint64_t bytes_per_result) {
  const double sample = static_cast<double>(bytes_per_result);
  absl::MutexLock lock(&mutex_);
  switch (TrackingOfLocked(projection)) {
    case Tracking::kTracked: {
      double &average = averages_.at(projection);
      average += (sample - average) * kNewSampleWeight;
      break;
    }
    case Tracking::kNew:
      averages_.emplace(projection, sample);
      break;
    case Tracking::kFull:
      break;
  }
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

std::shared_ptr<const ContentSizeSampler> ContentSizeSampler::MaybeCreate(
    std::shared_ptr<IndexFanoutStats> stats, uint64_t projection,
    absl::BitGenRef gen) {
  switch (stats->content_sizes().TrackingOf(projection)) {
    case ContentSizeStats::Tracking::kFull:
      return nullptr;
    case ContentSizeStats::Tracking::kTracked:
      if (!absl::Bernoulli(gen, 1.0 / kSampleInterval)) {
        return nullptr;
      }
      break;
    case ContentSizeStats::Tracking::kNew:
      break;
  }
  return std::make_shared<const ContentSizeSampler>(std::move(stats),
                                                    projection);
}

void ContentSizeSampler::Record(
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
    stats_->content_sizes().Record(projection_, bytes / results);
  }
}

}  // namespace valkey_search::query::fanout
