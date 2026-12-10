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

#include "absl/container/flat_hash_set.h"
#include "absl/container/inlined_vector.h"
#include "absl/random/mock_distributions.h"
#include "absl/random/mocking_bit_gen.h"
#include "absl/strings/string_view.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/query/predicate.h"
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

std::unique_ptr<Predicate> Numeric(absl::string_view field, double start,
                                   double end) {
  return std::make_unique<NumericPredicate>(nullptr, field, field, start, true,
                                            end, true);
}

std::unique_ptr<Predicate> Tag(absl::string_view field, absl::string_view tag) {
  const absl::flat_hash_set<absl::string_view> tags{tag};
  return std::make_unique<TagPredicate>(nullptr, field, field, tag, tags);
}

std::unique_ptr<Predicate> Composed(LogicalOperator op,
                                    std::unique_ptr<Predicate> a,
                                    std::unique_ptr<Predicate> b) {
  std::vector<std::unique_ptr<Predicate>> children;
  children.push_back(std::move(a));
  children.push_back(std::move(b));
  return std::make_unique<ComposedPredicate>(op, std::move(children));
}

uint64_t ShapeOf(std::unique_ptr<Predicate> root,
                 absl::string_view vector_field = "") {
  UnitTestSearchParameters parameters;
  parameters.filter_parse_results.root_predicate = std::move(root);
  parameters.attribute_alias = std::string(vector_field);
  return QueryShapeKey(parameters);
}

TEST_F(FanoutStatisticsTest, QueryShapeLeavesOutValuesButNotStructure) {
  // The values differ, the shape does not.
  EXPECT_EQ(ShapeOf(Numeric("price", 1, 10)),
            ShapeOf(Numeric("price", 100, 500)));
  EXPECT_EQ(ShapeOf(Tag("color", "red")), ShapeOf(Tag("color", "blue")));
  // A different field, kind of match, operator or vector field does.
  EXPECT_NE(ShapeOf(Numeric("price", 1, 10)),
            ShapeOf(Numeric("rating", 1, 10)));
  EXPECT_NE(ShapeOf(Numeric("price", 1, 10)), ShapeOf(Tag("price", "1")));
  EXPECT_NE(ShapeOf(Composed(LogicalOperator::kAnd, Numeric("price", 1, 10),
                             Tag("color", "red"))),
            ShapeOf(Composed(LogicalOperator::kOr, Numeric("price", 1, 10),
                             Tag("color", "red"))));
  EXPECT_NE(ShapeOf(Numeric("price", 1, 10), "vec"),
            ShapeOf(Numeric("price", 1, 10), "other_vec"));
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

FanoutSampler MakeSampler(std::shared_ptr<IndexFanoutStats> stats,
                          absl::InlinedVector<uint64_t, 16> binomial_limits = {
                              8, 8}) {
  return FanoutSampler(std::move(stats), {/*projection=*/7, /*shape=*/9},
                       std::move(binomial_limits));
}

// Both statistics tracked and past warm-up: only the draw decides.
void Warm(IndexFanoutStats &stats, FanoutSampler::Keys keys) {
  stats.content_sizes().Record(keys.projection, 100);
  for (size_t i = 0; i < WarmupSamples(); ++i) {
    stats.winner_loads().Record(keys.shape, 1.0, 0.1);
  }
}

TEST_F(FanoutStatisticsTest, SamplerAveragesOnlyResultsWithContent) {
  auto stats = std::make_shared<IndexFanoutStats>();
  coordinator::SearchIndexPartitionResponse response;
  AddEntry(response, {std::string(99, 'x')});  // 1 + 99 bytes
  AddEntry(response, {std::string(9, 'x'), std::string(89, 'x')});  // 100
  AddEntry(response, {}, /*content_omitted=*/true);  // Not counted.
  MakeSampler(stats).RecordReply(response);
  EXPECT_EQ(stats->content_sizes().AverageBytes(7), 100u);
}

TEST_F(FanoutStatisticsTest, SamplerIgnoresAReplyWithoutContent) {
  auto stats = std::make_shared<IndexFanoutStats>();
  coordinator::SearchIndexPartitionResponse response;
  AddEntry(response, {}, /*content_omitted=*/true);
  MakeSampler(stats).RecordReply(response);
  EXPECT_FALSE(stats->content_sizes().AverageBytes(7).has_value());
}

TEST_F(FanoutStatisticsTest, WinnerLoadIsTheMostLoadedShardOverItsLimit) {
  auto stats = std::make_shared<IndexFanoutStats>();
  // 12 winners against a limit of 8 is a load of 1.5, above the scale of 1:
  // the scale steps up.
  MakeSampler(stats).RecordWinners({12, 4}, 0.1);
  auto load = stats->winner_loads().Get(9);
  ASSERT_TRUE(load.has_value());
  EXPECT_EQ(load->samples, 1u);
  EXPECT_GT(load->scale, 1.0);
}

TEST_F(FanoutStatisticsTest, WinnersOnAShardWithoutALimitAlwaysExceedIt) {
  auto stats = std::make_shared<IndexFanoutStats>();
  auto sampler = MakeSampler(stats, {10, 0});
  for (int i = 0; i < 20; ++i) {
    sampler.RecordWinners({9, 1}, 0.1);
  }
  // Every sample exceeds any finite scale, so it keeps growing.
  EXPECT_GT(stats->winner_loads().Get(9)->scale, 10.0);
}

TEST_F(FanoutStatisticsTest, ScaleSettlesWhereTheTargetFractionExceedsIt) {
  // A load of 3 for 20% of the queries, 1 otherwise: the 90th percentile is
  // 3, so with a 10% target the scale settles around 3.
  WinnerLoadStats stats;
  for (int i = 0; i < 2000; ++i) {
    stats.Record(1, i % 5 == 0 ? 3.0 : 1.0, 0.1);
  }
  const double scale = stats.Get(1)->scale;
  EXPECT_GT(scale, 2.5);
  EXPECT_LT(scale, 4.0);
}

TEST_F(FanoutStatisticsTest, ScaleNeverDropsBelowTheBinomialLimits) {
  WinnerLoadStats stats;
  for (int i = 0; i < 100; ++i) {
    stats.Record(1, 0.0, 0.1);
  }
  EXPECT_EQ(stats.Get(1)->scale, 1.0);
}

TEST_F(FanoutStatisticsTest, AnUnlearnedQueryIsAlwaysSampled) {
  auto stats = std::make_shared<IndexFanoutStats>();
  absl::MockingBitGen gen;
  EXPECT_CALL(absl::MockBernoulli(), Call(gen, _))
      .WillRepeatedly(Return(false));
  const FanoutSampler::Keys keys{1, 2};
  // Not left to the draw: a query never sampled could never be bounded.
  EXPECT_TRUE(FanoutSampler::ShouldSample(*stats, keys, gen));
  // Its shape still warming up: sampled whatever the draw says.
  stats->content_sizes().Record(keys.projection, 100);
  stats->winner_loads().Record(keys.shape, 1.0, 0.1);
  if (WarmupSamples() > 1) {
    EXPECT_TRUE(FanoutSampler::ShouldSample(*stats, keys, gen));
  }
  Warm(*stats, keys);
  EXPECT_FALSE(FanoutSampler::ShouldSample(*stats, keys, gen));
}

TEST_F(FanoutStatisticsTest, NothingIsSampledPastBothCaps) {
  auto stats = std::make_shared<IndexFanoutStats>();
  for (uint64_t key = 0; key < ContentSizeStats::kMaxProjections; ++key) {
    stats->content_sizes().Record(key, 10);
    stats->winner_loads().Record(key, 1.0, 0.1);
  }
  absl::MockingBitGen gen;
  EXPECT_CALL(absl::MockBernoulli(), Call(gen, _)).Times(0);
  // Its records would be dropped, so recording would be pure cost.
  const uint64_t untracked = ContentSizeStats::kMaxProjections;
  EXPECT_FALSE(
      FanoutSampler::ShouldSample(*stats, {untracked, untracked}, gen));
}

TEST_F(FanoutStatisticsTest, AFixedQueryOrderCannotStarveAShape) {
  // Two queries strictly alternating: with a shared every-Nth counter, one of
  // them would never be sampled again.
  auto stats = std::make_shared<IndexFanoutStats>();
  const FanoutSampler::Keys keys[] = {{1, 1}, {2, 2}};
  for (const auto &key : keys) {
    Warm(*stats, key);
  }
  std::mt19937_64 gen(42);
  constexpr int kQueriesPerShape = 1600;
  int sampled[2] = {0, 0};
  for (int i = 0; i < kQueriesPerShape; ++i) {
    for (int q = 0; q < 2; ++q) {
      sampled[q] += FanoutSampler::ShouldSample(*stats, keys[q], gen);
    }
  }
  constexpr int kExpected = kQueriesPerShape / FanoutSampler::kSampleInterval;
  for (int q = 0; q < 2; ++q) {
    EXPECT_GT(sampled[q], kExpected / 2) << q;
    EXPECT_LT(sampled[q], kExpected * 2) << q;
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
