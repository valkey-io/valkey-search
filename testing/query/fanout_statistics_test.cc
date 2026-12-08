/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/fanout_statistics.h"

#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "absl/random/mock_distributions.h"
#include "absl/random/mocking_bit_gen.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/query/search.h"
#include "testing/common.h"
#include "vmsdk/src/managed_pointers.h"

namespace valkey_search::query::fanout {
namespace {

using ::testing::_;
using ::testing::Return;

// Search parameters and index schemas use the module mock.
class FanoutStatisticsTest : public ValkeySearchTest {
 protected:
  static UnitTestSearchParameters Returning(
      const std::vector<std::string> &fields) {
    UnitTestSearchParameters parameters;
    for (const auto &field : fields) {
      parameters.return_attributes.push_back(
          {vmsdk::MakeUniqueValkeyString(field),
           vmsdk::MakeUniqueValkeyString(field), nullptr});
    }
    return parameters;
  }

  static void AddEntry(coordinator::SearchIndexPartitionResponse &response,
                       const std::vector<std::string> &values,
                       bool content_omitted = false) {
    auto *entry = response.add_neighbors();
    entry->set_content_omitted(content_omitted);
    for (const auto &value : values) {
      auto *content = entry->add_attribute_contents();
      content->set_identifier("f");
      content->set_content(value);
    }
  }
};

TEST_F(FanoutStatisticsTest, ProjectionKeyFollowsTheReturnList) {
  EXPECT_EQ(ProjectionKey(Returning({})), ProjectionKey(Returning({})));
  EXPECT_EQ(ProjectionKey(Returning({"a", "b"})),
            ProjectionKey(Returning({"a", "b"})));
  EXPECT_NE(ProjectionKey(Returning({})), ProjectionKey(Returning({"a"})));
  EXPECT_NE(ProjectionKey(Returning({"a"})), ProjectionKey(Returning({"b"})));
  EXPECT_NE(ProjectionKey(Returning({"a"})),
            ProjectionKey(Returning({"a", "b"})));
}

TEST_F(FanoutStatisticsTest, AverageIsUnknownUntilRecorded) {
  ContentSizeStats stats;
  EXPECT_FALSE(stats.AverageBytes(1).has_value());
  stats.Record(1, 100);
  EXPECT_EQ(stats.AverageBytes(1), 100u);
  EXPECT_FALSE(stats.AverageBytes(2).has_value());  // Projections apart.
}

TEST_F(FanoutStatisticsTest, AverageMovesToASteadySize) {
  ContentSizeStats stats;
  stats.Record(1, 100);
  stats.Record(1, 1000);
  const uint64_t after_one = *stats.AverageBytes(1);
  EXPECT_GT(after_one, 100u);
  EXPECT_LT(after_one, 1000u);  // One reply moves it only part of the way.
  for (int i = 0; i < 100; ++i) {
    stats.Record(1, 1000);
  }
  EXPECT_GE(*stats.AverageBytes(1), 990u);
}

TEST_F(FanoutStatisticsTest, ProjectionsPastTheCapAreNotTracked) {
  ContentSizeStats stats;
  for (uint64_t projection = 0; projection < ContentSizeStats::kMaxProjections;
       ++projection) {
    stats.Record(projection, 10);
  }
  stats.Record(ContentSizeStats::kMaxProjections, 10);
  EXPECT_FALSE(
      stats.AverageBytes(ContentSizeStats::kMaxProjections).has_value());
  stats.Record(0, 10);  // A tracked projection still records.
  EXPECT_EQ(stats.AverageBytes(0), 10u);
}

TEST_F(FanoutStatisticsTest, SamplerAveragesOnlyResultsWithContent) {
  auto stats = std::make_shared<IndexFanoutStats>();
  coordinator::SearchIndexPartitionResponse response;
  AddEntry(response, {std::string(99, 'x')});  // 1 + 99 bytes
  AddEntry(response, {std::string(9, 'x'), std::string(89, 'x')});  // 100
  AddEntry(response, {}, /*content_omitted=*/true);  // Not counted.
  ContentSizeSampler(stats, 7).Record(response);
  EXPECT_EQ(stats->content_sizes().AverageBytes(7), 100u);
}

TEST_F(FanoutStatisticsTest, SamplerIgnoresAReplyWithoutContent) {
  auto stats = std::make_shared<IndexFanoutStats>();
  coordinator::SearchIndexPartitionResponse response;
  AddEntry(response, {}, /*content_omitted=*/true);
  ContentSizeSampler(stats, 7).Record(response);
  EXPECT_FALSE(stats->content_sizes().AverageBytes(7).has_value());
}

TEST_F(FanoutStatisticsTest, AProjectionWithoutAnAverageIsAlwaysSampled) {
  auto stats = std::make_shared<IndexFanoutStats>();
  absl::MockingBitGen gen;
  ON_CALL(absl::MockBernoulli(), Call(gen, _)).WillByDefault(Return(false));
  // Not left to the draw: a shape never sampled could never be bounded.
  EXPECT_NE(ContentSizeSampler::MaybeCreate(stats, 1, gen), nullptr);
  stats->content_sizes().Record(1, 100);
  EXPECT_EQ(ContentSizeSampler::MaybeCreate(stats, 1, gen), nullptr);
}

TEST_F(FanoutStatisticsTest, NothingIsSampledPastTheProjectionCap) {
  auto stats = std::make_shared<IndexFanoutStats>();
  for (uint64_t projection = 0; projection < ContentSizeStats::kMaxProjections;
       ++projection) {
    stats->content_sizes().Record(projection, 10);
  }
  absl::MockingBitGen gen;
  EXPECT_CALL(absl::MockBernoulli(), Call(gen, _)).Times(0);
  // Its records would be dropped, so recording would be pure cost.
  EXPECT_EQ(ContentSizeSampler::MaybeCreate(
                stats, ContentSizeStats::kMaxProjections, gen),
            nullptr);
}

TEST_F(FanoutStatisticsTest, AFixedQueryOrderCannotStarveAShape) {
  // Two shapes strictly alternating: with a shared every-Nth counter, one of
  // them would never be sampled again.
  auto stats = std::make_shared<IndexFanoutStats>();
  stats->content_sizes().Record(1, 100);
  stats->content_sizes().Record(2, 100);
  std::mt19937_64 gen(42);
  constexpr int kQueriesPerShape = 1600;
  int sampled[3] = {0, 0, 0};
  for (int i = 0; i < kQueriesPerShape; ++i) {
    for (uint64_t projection : {1, 2}) {
      sampled[projection] +=
          ContentSizeSampler::MaybeCreate(stats, projection, gen) != nullptr;
    }
  }
  constexpr int kExpected =
      kQueriesPerShape / ContentSizeSampler::kSampleInterval;
  for (uint64_t projection : {1, 2}) {
    EXPECT_GT(sampled[projection], kExpected / 2) << projection;
    EXPECT_LT(sampled[projection], kExpected * 2) << projection;
  }
}

TEST_F(FanoutStatisticsTest, EachIndexHasItsOwnStatistics) {
  std::shared_ptr<IndexSchema> first = CreateIndexSchema("first").value();
  std::shared_ptr<IndexSchema> second = CreateIndexSchema("second").value();
  auto &registry = FanoutStatistics::Instance();
  EXPECT_EQ(registry.For(first), registry.For(first));
  EXPECT_NE(registry.For(first), registry.For(second));
}

TEST_F(FanoutStatisticsTest, ARecreatedIndexStartsFresh) {
  auto &registry = FanoutStatistics::Instance();
  std::shared_ptr<IndexSchema> index = CreateIndexSchema("dropped").value();
  registry.For(index)->content_sizes().Record(0, 100);
  index.reset();
  index = CreateIndexSchema("recreated").value();
  EXPECT_FALSE(
      registry.For(index)->content_sizes().AverageBytes(0).has_value());
}

}  // namespace
}  // namespace valkey_search::query::fanout
