/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/fanout_content_bounding.h"

#include <cmath>
#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "absl/random/mock_distributions.h"
#include "absl/random/mocking_bit_gen.h"
#include "absl/strings/string_view.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/query/fanout_shape_stats.h"
#include "src/query/predicate.h"
#include "src/query/search.h"
#include "testing/common.h"
#include "vmsdk/src/cluster_map.h"
#include "vmsdk/src/managed_pointers.h"

namespace valkey_search::query::fanout {
namespace {

using ::testing::_;
using ::testing::Each;
using ::testing::ElementsAre;
using ::testing::Return;

std::vector<vmsdk::cluster_map::NodeInfo> Targets(size_t n) {
  return std::vector<vmsdk::cluster_map::NodeInfo>(n);
}

// ---------------------------------------------------------------------------
// ContentLimits
// ---------------------------------------------------------------------------

TEST(ContentLimitsTest, EqualSharesMatchExactBinomial) {
  struct Case {
    double rate;
    uint64_t k;
    size_t shards;
    uint64_t limit;
  };
  // Checked against an exact binomial computation. Rate 0 never restarts, so
  // every shard sends content for all K; rate 1 still stays above the mean
  // share of K / N.
  for (const Case &c : std::vector<Case>{{0.10, 10, 2, 8},
                                         {0.10, 10, 4, 5},
                                         {0.01, 10, 2, 9},
                                         {0.01, 10, 4, 7},
                                         {0.10, 100, 2, 58},
                                         {0.10, 100, 4, 34},
                                         {0.0, 100, 8, 100},
                                         {1.0, 100, 4, 28}}) {
    EXPECT_THAT(ContentLimits(c.k, Targets(c.shards), c.rate), Each(c.limit))
        << c.rate << " " << c.k << " " << c.shards;
  }
}

TEST(ContentLimitsTest, StayBetweenTheMeanShareAndK) {
  for (double rate : {0.001, 0.01, 0.1, 0.5, 1.0}) {
    for (uint64_t k : {1u, 2u, 7u, 10u, 100u, 1000u, 100000u}) {
      for (size_t n : {2u, 3u, 8u, 64u, 500u}) {
        const auto mean_share = static_cast<uint64_t>(
            std::ceil(static_cast<double>(k) / static_cast<double>(n) - 1e-9));
        for (uint64_t limit : ContentLimits(k, Targets(n), rate)) {
          EXPECT_GE(limit, mean_share) << rate << " " << k << " " << n;
          EXPECT_LE(limit, k) << rate << " " << k << " " << n;
        }
      }
    }
  }
}

TEST(ContentLimitsTest, FollowSlotOwnership) {
  vmsdk::cluster_map::ShardInfo big, small, none;
  big.owned_slots = {{0, 12287}};
  small.owned_slots = {{12288, 16383}};
  auto targets = Targets(3);
  targets[0].shard = &big;
  targets[1].shard = &small;
  targets[2].shard = &none;  // Owns no slots, so holds no winners.
  const auto limits = ContentLimits(100, targets, 0.1);
  EXPECT_GE(limits[0], 75u);
  EXPECT_GE(limits[1], 25u);
  EXPECT_GT(limits[0], limits[1]);
  EXPECT_EQ(limits[2], 0u);
  // A target whose ownership is unknown: equal shares for all.
  targets[2].shard = nullptr;
  EXPECT_THAT(ContentLimits(10, targets, 0.1),
              Each(ContentLimits(10, Targets(3), 0.1)[0]));
}

TEST(ContentLimitsTest, WinnerScaleRaisesLimitsUpToK) {
  EXPECT_THAT(ContentLimits(10, Targets(4), 0.1, 1.0), Each(5));
  EXPECT_THAT(ContentLimits(10, Targets(4), 0.1, 1.6), Each(8));  // 5 x 1.6
  EXPECT_THAT(ContentLimits(10, Targets(4), 0.1, 50), Each(10));
}

// ---------------------------------------------------------------------------
// PlanBoundedContent
// ---------------------------------------------------------------------------

// FT.SEARCH opts in; the base parameters do not.
class BoundableSearchParameters : public UnitTestSearchParameters,
                                  public BoundedContentCapable {
 public:
  const BoundedContentCapable *bounded_content() const override {
    return supports ? this : nullptr;
  }
  size_t ContentNeededEnd(const SearchResult &) const override { return 0; }
  void RestartWithFullContent(
      std::unique_ptr<SearchParameters>) const override {}
  bool supports{true};
};

std::unique_ptr<BoundableSearchParameters> TextSearch(uint64_t offset,
                                                      uint64_t count) {
  auto parameters = std::make_unique<BoundableSearchParameters>();
  parameters->limit = LimitParameter{offset, count};
  return parameters;
}

std::unique_ptr<BoundableSearchParameters> KnnSearch(int k, uint64_t offset) {
  auto parameters = TextSearch(offset, 10);
  parameters->attribute_alias = "vec";
  parameters->k = k;
  return parameters;
}

// Search parameters use the module mock.
class PlanBoundedContentTest : public ValkeySearchTest {
 protected:
  // Bounds anything eligible, before anything is learned.
  static constexpr BoundingPolicy kEager{0.1, 0, 0};

  std::optional<BoundedContentPlan> Plan(
      const SearchParameters &parameters, size_t shards,
      const BoundingPolicy &policy = kEager) {
    return PlanBoundedContent(parameters, Targets(shards), stats_, kShape,
                              policy);
  }

  static constexpr uint64_t kShape = 7;
  ShapeStats stats_;
};

TEST_F(PlanBoundedContentTest, AsksForKCandidatesWithContentForE) {
  auto plan = Plan(*TextSearch(0, 10), 4);
  ASSERT_TRUE(plan.has_value());
  EXPECT_EQ(plan->candidate_limit, 10u);
  EXPECT_THAT(plan->content_limits, ElementsAre(5, 5, 5, 5));
  // K counts the offset's results, which must carry content too; KNN uses K.
  EXPECT_EQ(Plan(*TextSearch(5, 10), 4)->candidate_limit, 15u);
  EXPECT_EQ(Plan(*KnnSearch(20, 0), 4)->candidate_limit, 20u);
}

TEST_F(PlanBoundedContentTest, IneligibleQueriesTakeTheSingleRound) {
  std::vector<std::unique_ptr<BoundableSearchParameters>> ineligible;
  ineligible.push_back(TextSearch(0, 10));
  ineligible.back()->no_content = true;  // No content to bound.
  ineligible.push_back(TextSearch(0, 10));
  ineligible.back()->sortby_parameter = SortByParameter{};  // Needs all.
  ineligible.push_back(TextSearch(0, 10));
  ineligible.back()->inkeys.emplace();  // Needs all.
  ineligible.push_back(TextSearch(0, 10));
  ineligible.back()->supports = false;     // Command not opted in.
  ineligible.push_back(TextSearch(0, 0));  // Nothing to return.
  ineligible.push_back(KnnSearch(5, 5));   // Offset past K.
  for (size_t i = 0; i < ineligible.size(); ++i) {
    EXPECT_FALSE(Plan(*ineligible[i], 4)) << i;
  }
  EXPECT_FALSE(Plan(*TextSearch(0, 10), 1));  // One target: no fan-out.
}

TEST_F(PlanBoundedContentTest, WaitsUntilTheShapeIsLearned) {
  auto search = TextSearch(0, 10);
  const BoundingPolicy warmup{0.1, 0, /*warmup_samples=*/2};
  EXPECT_FALSE(Plan(*search, 4, warmup));
  stats_.RecordWinnerLoad(kShape, 1.0, 0.1);
  EXPECT_FALSE(Plan(*search, 4, warmup));
  stats_.RecordWinnerLoad(kShape, 1.0, 0.1);
  EXPECT_TRUE(Plan(*search, 4, warmup));
}

TEST_F(PlanBoundedContentTest, BoundsOnlyContentSeenLarge) {
  auto search = TextSearch(0, 10);
  const BoundingPolicy large{0.1, /*min_content_bytes=*/1024, 0};
  EXPECT_FALSE(Plan(*search, 4, large));  // Not seen yet.
  stats_.RecordReply(kShape, 10, std::nullopt);
  EXPECT_FALSE(Plan(*search, 4, large));  // Seen, but without content.
  stats_.RecordReply(kShape, 10, 1023);
  EXPECT_FALSE(Plan(*search, 4, large));
  stats_.RecordReply(kShape, 10, 1 << 20);
  EXPECT_TRUE(Plan(*search, 4, large));
}

TEST_F(PlanBoundedContentTest, BoundsOnlyWhenItMovesLessContent) {
  struct Case {
    // What each shard is seen to return, and the winner scale.
    double returned;
    double scale;
    bool bounded;
  };
  // K = 10 over 4 shards, E = 5 per shard unscaled, a 10% restart rate.
  for (const Case &c : std::vector<Case>{
           // Content for 4 x 5 instead of 4 x 10, plus 10% of 40 restarted.
           {10, 1.0, true},
           // The shards send 6 each: 20 + 2.4 < 24.
           {6, 1.0, true},
           // 5 each: E already covers them, nothing is left out.
           {5, 1.0, false},
           // A selective query, ~1 each: nothing to leave out, only restarts.
           {1, 1.0, false},
           // E scaled to 9 of 10 (5 x 1.7) saves 4, and restarts cost 4.
           {10, 1.7, false},
       }) {
    ShapeStats stats;
    stats.RecordReply(kShape, static_cast<size_t>(c.returned), std::nullopt);
    while (stats.Get(kShape)->winner_scale < c.scale) {
      stats.RecordWinnerLoad(kShape, 1e9, 0.1);
    }
    const BoundingPolicy policy{0.1, 0, 0};
    const auto plan = PlanBoundedContent(*TextSearch(0, 10), Targets(4), stats,
                                         kShape, policy);
    EXPECT_EQ(plan.has_value(), c.bounded) << c.returned << " " << c.scale;
  }
}

// ---------------------------------------------------------------------------
// Learning: ShapeStats and FanoutSampler
// ---------------------------------------------------------------------------

TEST(ShapeStatsTest, WinnerScaleSettlesAtTheTargetQuantile) {
  // A load of 3 for 20% of the queries, 1 otherwise: the 90th percentile is
  // 3, so with a 10% target the scale settles around 3.
  ShapeStats stats;
  for (int i = 0; i < 2000; ++i) {
    stats.RecordWinnerLoad(1, i % 5 == 0 ? 3.0 : 1.0, 0.1);
  }
  EXPECT_GT(stats.Get(1)->winner_scale, 2.5);
  EXPECT_LT(stats.Get(1)->winner_scale, 4.0);
  EXPECT_EQ(stats.Get(1)->samples, 2000u);
  // Never below the binomial limits.
  for (int i = 0; i < 100; ++i) {
    stats.RecordWinnerLoad(2, 0.0, 0.1);
  }
  EXPECT_EQ(stats.Get(2)->winner_scale, 1.0);
}

TEST(ShapeStatsTest, AFullTableMakesRoomForANewShape) {
  ShapeStats stats;
  for (uint64_t shape = 0; shape < ShapeStats::kMaxShapes; ++shape) {
    stats.RecordReply(shape, 1, std::nullopt);
  }
  EXPECT_TRUE(stats.IsFull());
  stats.RecordReply(0, 1, std::nullopt);  // 0 is recent again; 1 is oldest.
  stats.RecordReply(ShapeStats::kMaxShapes, 1, std::nullopt);
  EXPECT_TRUE(stats.Get(ShapeStats::kMaxShapes).has_value());
  EXPECT_TRUE(stats.Get(0).has_value());
  EXPECT_FALSE(stats.Get(1).has_value());
}

void AddEntry(coordinator::SearchIndexPartitionResponse &response,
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

TEST(FanoutSamplerTest, RecordsResultsAndTheContentOfThoseCarryingIt) {
  auto stats = std::make_shared<ShapeStats>();
  const FanoutSampler sampler(stats, /*shape=*/9, {8, 8});
  coordinator::SearchIndexPartitionResponse response;
  AddEntry(response, {std::string(99, 'x')});                       // 100
  AddEntry(response, {std::string(9, 'x'), std::string(89, 'x')});  // 100
  AddEntry(response, {}, /*content_omitted=*/true);
  sampler.RecordReply(response);
  EXPECT_EQ(stats->Get(9)->results_per_shard, 3.0);  // Key-only ones count.
  EXPECT_EQ(stats->Get(9)->content_bytes, 100.0);
  // A reply without content leaves the content size as it was.
  coordinator::SearchIndexPartitionResponse key_only;
  AddEntry(key_only, {}, /*content_omitted=*/true);
  sampler.RecordReply(key_only);
  EXPECT_EQ(stats->Get(9)->content_bytes, 100.0);
  EXPECT_LT(stats->Get(9)->results_per_shard, 3.0);
}

TEST(FanoutSamplerTest, WinnerLoadIsTheMostLoadedShardOverItsLimit) {
  auto stats = std::make_shared<ShapeStats>();
  // 12 winners against a limit of 8 is a load of 1.5, above the scale of 1.
  FanoutSampler(stats, 1, {8, 8}).RecordWinners({12, 4}, 0.1);
  EXPECT_GT(stats->Get(1)->winner_scale, 1.0);
  // A shard planned with no content limit (a stale slot map) that holds
  // winners counts as limited to 1: the scale settles at its 9 winners
  // instead of growing without bound, and can come back down.
  const FanoutSampler no_limit(stats, 2, {10, 0});
  for (int i = 0; i < 200; ++i) {
    no_limit.RecordWinners({1, 9}, 0.1);
  }
  EXPECT_GT(stats->Get(2)->winner_scale, 8.0);
  EXPECT_LT(stats->Get(2)->winner_scale, 12.0);
}

TEST(FanoutSamplerTest, LearnsEveryShapeThenDraws) {
  ShapeStats stats;
  absl::MockingBitGen gen;
  EXPECT_CALL(absl::MockBernoulli(), Call(gen, _))
      .WillRepeatedly(Return(false));
  // New, then warming up: sampled whatever the draw says.
  EXPECT_TRUE(FanoutSampler::ShouldSample(stats, 1, 2, gen));
  stats.RecordWinnerLoad(1, 1.0, 0.1);
  EXPECT_TRUE(FanoutSampler::ShouldSample(stats, 1, 2, gen));
  // Learned: the draw decides.
  stats.RecordWinnerLoad(1, 1.0, 0.1);
  EXPECT_FALSE(FanoutSampler::ShouldSample(stats, 1, 2, gen));
  // A new shape once full: the draw decides too, so one-off shapes cannot
  // make every query a sample.
  for (uint64_t shape = 2; shape <= ShapeStats::kMaxShapes; ++shape) {
    stats.RecordWinnerLoad(shape, 1.0, 0.1);
  }
  EXPECT_FALSE(FanoutSampler::ShouldSample(stats, 1000, 2, gen));
}

TEST(FanoutSamplerTest, AFixedQueryOrderCannotStarveAShape) {
  // Two queries strictly alternating: with a shared every-Nth counter, one of
  // them would never be sampled again.
  ShapeStats stats;
  for (uint64_t shape : {1, 2}) {
    stats.RecordWinnerLoad(shape, 1.0, 0.1);
  }
  std::mt19937_64 gen(42);
  constexpr int kQueriesPerShape = 1600;
  int sampled[2] = {0, 0};
  for (int i = 0; i < kQueriesPerShape; ++i) {
    for (int q = 0; q < 2; ++q) {
      sampled[q] += FanoutSampler::ShouldSample(stats, q + 1, 1, gen);
    }
  }
  constexpr int kExpected = kQueriesPerShape / FanoutSampler::kSampleInterval;
  for (int q = 0; q < 2; ++q) {
    EXPECT_GT(sampled[q], kExpected / 2) << q;
    EXPECT_LT(sampled[q], kExpected * 2) << q;
  }
}

// ---------------------------------------------------------------------------
// QueryShapeKey
// ---------------------------------------------------------------------------

std::unique_ptr<Predicate> Numeric(absl::string_view field, double start,
                                   double end) {
  return std::make_unique<NumericPredicate>(nullptr, field, field, start, true,
                                            end, true);
}

std::unique_ptr<Predicate> Tag(absl::string_view field, absl::string_view tag) {
  const absl::flat_hash_set<absl::string_view> tags{tag};
  return std::make_unique<TagPredicate>(nullptr, field, field, tag, tags);
}

std::unique_ptr<Predicate> Term(FieldMaskPredicate fields,
                                absl::string_view term) {
  return std::make_unique<TermPredicate>(nullptr, fields, std::string(term),
                                         false);
}

std::unique_ptr<Predicate> Composed(LogicalOperator op,
                                    std::unique_ptr<Predicate> a,
                                    std::unique_ptr<Predicate> b) {
  std::vector<std::unique_ptr<Predicate>> children;
  children.push_back(std::move(a));
  children.push_back(std::move(b));
  return std::make_unique<ComposedPredicate>(op, std::move(children));
}

// Search parameters use the module mock.
class QueryShapeKeyTest : public ValkeySearchTest {
 protected:
  static uint64_t ShapeOf(std::unique_ptr<Predicate> root,
                          absl::string_view vector_field = "",
                          const std::vector<std::string> &returned = {}) {
    UnitTestSearchParameters parameters;
    parameters.filter_parse_results.root_predicate = std::move(root);
    parameters.attribute_alias = std::string(vector_field);
    for (const auto &field : returned) {
      parameters.return_attributes.push_back(
          {vmsdk::MakeUniqueValkeyString(field),
           vmsdk::MakeUniqueValkeyString(field), nullptr});
    }
    return QueryShapeKey(parameters);
  }
};

TEST_F(QueryShapeKeyTest, LeavesOutValuesButNotWhatShapesTheResults) {
  // The values differ, the shape does not.
  EXPECT_EQ(ShapeOf(Numeric("price", 1, 10)),
            ShapeOf(Numeric("price", 100, 500)));
  EXPECT_EQ(ShapeOf(Tag("color", "red")), ShapeOf(Tag("color", "blue")));
  EXPECT_EQ(ShapeOf(Term(1, "hello")), ShapeOf(Term(1, "world")));
  // A different field, kind of match, operator, vector field or RETURN list
  // does.
  EXPECT_NE(ShapeOf(Numeric("price", 1, 10)),
            ShapeOf(Numeric("rating", 1, 10)));
  EXPECT_NE(ShapeOf(Numeric("price", 1, 10)), ShapeOf(Tag("price", "1")));
  EXPECT_NE(ShapeOf(Term(1, "hello")), ShapeOf(Term(~0ull, "hello")));
  EXPECT_NE(ShapeOf(Composed(LogicalOperator::kAnd, Numeric("price", 1, 10),
                             Tag("color", "red"))),
            ShapeOf(Composed(LogicalOperator::kOr, Numeric("price", 1, 10),
                             Tag("color", "red"))));
  EXPECT_NE(ShapeOf(Numeric("price", 1, 10), "vec"),
            ShapeOf(Numeric("price", 1, 10), "other_vec"));
  EXPECT_NE(ShapeOf(Numeric("price", 1, 10), "", {"a"}),
            ShapeOf(Numeric("price", 1, 10), "", {"a", "b"}));
}

}  // namespace
}  // namespace valkey_search::query::fanout
