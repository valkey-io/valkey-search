/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/fanout.h"

#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "gmock/gmock.h"
#include "grpcpp/support/status.h"
#include "gtest/gtest.h"
#include "src/coordinator/client.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/coordinator/util.h"
#include "src/query/fanout_content_bounding.h"
#include "src/query/search.h"
#include "src/utils/cancel.h"
#include "src/valkey_search_options.h"
#include "testing/common.h"
#include "testing/coordinator/common.h"
#include "vmsdk/src/cluster_map.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/thread_pool.h"

namespace valkey_search::query::fanout {
namespace {

using ::testing::_;

// An FT.SEARCH-like command that records its completion, or its restart,
// instead of replying to a client.
class CapturingSearch : public UnitTestSearchParameters,
                        public BoundedContentCapable {
 public:
  CapturingSearch(std::unique_ptr<SearchParameters> *completed,
                  std::unique_ptr<SearchParameters> *restarted)
      : completed_(completed), restarted_(restarted) {}
  const BoundedContentCapable *bounded_content() const override { return this; }
  size_t ContentNeededEnd(const SearchResult &result) const override {
    return result.GetSerializationRange(*this).end_index;
  }
  void RestartWithFullContent(
      std::unique_ptr<SearchParameters> self) const override {
    *restarted_ = std::move(self);
  }
  void QueryCompleteMainThread(
      std::unique_ptr<SearchParameters> self) override {
    *completed_ = std::move(self);
  }
  void QueryCompleteBackground(
      std::unique_ptr<SearchParameters> self) override {
    *completed_ = std::move(self);
  }

 private:
  std::unique_ptr<SearchParameters> *completed_;
  std::unique_ptr<SearchParameters> *restarted_;
};

// Adds `count` results scored from `top` down, the first `with_content` of
// them with content, as a shard bounded to that many would reply.
coordinator::SearchIndexPartitionResponse ShardReply(const std::string &prefix,
                                                     int count, float top,
                                                     int with_content) {
  coordinator::SearchIndexPartitionResponse response;
  for (int i = 0; i < count; ++i) {
    auto *entry = response.add_neighbors();
    entry->set_key(prefix + std::to_string(i));
    entry->set_score(top - i);
    if (i < with_content) {
      auto *content = entry->add_attribute_contents();
      content->set_identifier("f");
      content->set_content(entry->key());
    } else {
      entry->set_content_omitted(true);
    }
  }
  response.set_total_count(count);
  return response;
}

class BoundedContentFanoutTest : public ValkeySearchTest {
 protected:
  static constexpr int kShards = 2;
  // K = 10 over two equal shards: each is bounded to content for 8.
  static constexpr uint64_t kLimit = 10;
  static constexpr int kBounded = 8;

  void SetUp() override {
    ValkeySearchTest::SetUp();
    auto &enabled = const_cast<vmsdk::config::Boolean &>(
        options::GetFanoutBoundedContent());
    was_enabled_ = enabled.GetValue();
    VMSDK_EXPECT_OK(enabled.SetValue(true));
    auto &min_bytes = options::GetFanoutContentMinBytes();
    default_min_bytes_ = min_bytes.GetValue();
    // The test documents are tiny; bound them regardless of size.
    VMSDK_EXPECT_OK(min_bytes.SetValue(0));
    // And from the first query, without waiting for the shape's winner load.
    auto warmup = vmsdk::debug::ControlledGet("BoundedContentWarmupSamples");
    ASSERT_TRUE(warmup.ok()) << warmup.status();
    default_warmup_ = *warmup;
    VMSDK_EXPECT_OK(
        vmsdk::debug::ControlledSet("BoundedContentWarmupSamples", "0"));
    for (int shard = 0; shard < kShards; ++shard) {
      vmsdk::cluster_map::NodeInfo node;
      node.socket_address.primary_endpoint = "10.0.0." + std::to_string(shard);
      node.socket_address.port = 6379;
      targets_.push_back(node);
      clients_[shard] = std::make_shared<coordinator::MockClient>();
      const std::string address = coordinator::FormatAddressWithPort(
          node.socket_address.primary_endpoint,
          coordinator::GetCoordinatorPort(node.socket_address.port));
      ON_CALL(pool_, GetClient(absl::string_view(address)))
          .WillByDefault(testing::Return(clients_[shard]));
      ON_CALL(*clients_[shard], SearchIndexPartition(_, _))
          .WillByDefault([this, shard](auto request, auto done) {
            searches_[shard].push_back({std::move(request), std::move(done)});
          });
    }
  }

  void TearDown() override {
    // Their index schemas unsubscribe from the keyspace event manager as they
    // are destroyed, so they must go before the fixture tears it down.
    completed_.reset();
    restarted_.reset();
    for (auto &pending : searches_) {
      pending.clear();
    }
    VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("BoundedContentWarmupSamples",
                                                default_warmup_));
    VMSDK_EXPECT_OK(
        options::GetFanoutContentMinBytes().SetValue(default_min_bytes_));
    VMSDK_EXPECT_OK(
        const_cast<vmsdk::config::Boolean &>(options::GetFanoutBoundedContent())
            .SetValue(was_enabled_));
    ValkeySearchTest::TearDown();
  }

  std::unique_ptr<CapturingSearch> MakeSearch(uint64_t offset, uint64_t count,
                                              bool partial_results = false) {
    auto search = std::make_unique<CapturingSearch>(&completed_, &restarted_);
    search->index_schema = CreateIndexSchema("bounded").value();
    search->limit = LimitParameter{offset, count};
    search->enable_partial_results = partial_results;
    return search;
  }

  void Start(std::unique_ptr<SearchParameters> search,
             ContentBounding bounding = ContentBounding::kAllowed) {
    VMSDK_EXPECT_OK(PerformSearchFanoutAsync(
        nullptr, targets_, &pool_, std::move(search), &thread_pool_, bounding));
  }

  void Reply(int shard, coordinator::SearchIndexPartitionResponse response,
             grpc::Status status = grpc::Status::OK) {
    ASSERT_FALSE(searches_[shard].empty());
    auto call = std::move(searches_[shard].front());
    searches_[shard].erase(searches_[shard].begin());
    call.done(status, response);
  }

  // The keys the completed query replies with, in order.
  std::vector<std::string> Keys() const {
    std::vector<std::string> keys;
    const auto &result = completed_->search_result;
    const auto range = result.GetSerializationRange(*completed_);
    for (size_t i = range.start_index; i < range.end_index; ++i) {
      keys.push_back(std::string(*result.neighbors[i].external_id));
    }
    return keys;
  }

  // Whether every neighbor the completed query replies with has content.
  bool AllHaveContent() const {
    for (const auto &neighbor : completed_->search_result.neighbors) {
      if (!neighbor.attribute_contents.has_value()) {
        return false;
      }
    }
    return true;
  }

  struct Pending {
    std::unique_ptr<coordinator::SearchIndexPartitionRequest> request;
    coordinator::SearchIndexPartitionCallback done;
  };

  testing::NiceMock<coordinator::MockClientPool> pool_;
  // One thread: requests go out synchronously, as the tests assume.
  vmsdk::ThreadPool thread_pool_{"bounded-fanout-test", 1};
  std::shared_ptr<coordinator::MockClient> clients_[kShards];
  std::vector<vmsdk::cluster_map::NodeInfo> targets_;
  std::vector<Pending> searches_[kShards];
  std::unique_ptr<SearchParameters> completed_;
  std::unique_ptr<SearchParameters> restarted_;
  bool was_enabled_{false};
  long long default_min_bytes_{0};
  std::string default_warmup_;
};

TEST_F(BoundedContentFanoutTest, SortBySaturatesShardLimit) {
  constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
  auto search = MakeSearch(2, kMax - 1);
  search->sortby_parameter = SortByParameter{.field = "price"};
  Start(std::move(search));
  for (int shard = 0; shard < kShards; ++shard) {
    ASSERT_EQ(searches_[shard].size(), 1u);
    const auto &limit = searches_[shard][0].request->limit();
    EXPECT_EQ(limit.first_index(), 0u);
    EXPECT_EQ(limit.number(), kMax);
    Reply(shard, {});
  }
}

TEST_F(BoundedContentFanoutTest, UniformityScalesLargeLimitWithoutOverflow) {
  auto &min_size = options::GetFanoutUniformityMinIndexSize();
  auto &uniformity = options::GetFanoutDataUniformity();
  const auto old_min_size = min_size.GetValue();
  const auto old_uniformity = uniformity.GetValue();
  const bool old_debug_mode = vmsdk::config::IsDebugModeEnabled();
  SetDebugMode(true);
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(uniformity.SetValue(old_uniformity));
    VMSDK_EXPECT_OK(min_size.SetValue(old_min_size));
    SetDebugMode(old_debug_mode);
  };
  VMSDK_EXPECT_OK(min_size.SetValue(0));
  VMSDK_EXPECT_OK(uniformity.SetValue(50));
  constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
  Start(MakeSearch(2, kMax));

  // Two shards need ceil(kMax / 2) each, plus half the remaining gap.
  constexpr uint64_t kExpected = (kMax / 2 + 1) + kMax / 4;
  for (int shard = 0; shard < kShards; ++shard) {
    ASSERT_EQ(searches_[shard].size(), 1u);
    EXPECT_EQ(searches_[shard][0].request->limit().number(), kExpected);
    Reply(shard, {});
  }
}

TEST_F(BoundedContentFanoutTest, CoveredWindowCompletesWithoutRestart) {
  Start(MakeSearch(0, kLimit));
  for (int shard = 0; shard < kShards; ++shard) {
    ASSERT_EQ(searches_[shard].size(), 1u);
    EXPECT_EQ(searches_[shard][0].request->limit().number(), kLimit);
    EXPECT_EQ(searches_[shard][0].request->content_limit(), kBounded);
  }
  // The two shards interleave, so the top 10 are their first 5 each, all
  // with content; their key-only tails are past the window.
  Reply(0, ShardReply("a", kLimit, 100, kBounded));
  Reply(1, ShardReply("b", kLimit, 99.5, kBounded));

  EXPECT_EQ(restarted_, nullptr);
  ASSERT_NE(completed_, nullptr);
  EXPECT_TRUE(completed_->search_result.status.ok());
  EXPECT_TRUE(AllHaveContent());
  EXPECT_EQ(Keys(), (std::vector<std::string>{"a0", "b0", "a1", "b1", "a2",
                                              "b2", "a3", "b3", "a4", "b4"}));
  EXPECT_EQ(completed_->search_result.total_count, 2 * kLimit);
}

TEST_F(BoundedContentFanoutTest, WinnerWithoutContentRestarts) {
  Start(MakeSearch(0, kLimit));
  // All 10 winners are on shard a, and its last 2 came without content.
  Reply(0, ShardReply("a", kLimit, 100, kBounded));
  Reply(1, ShardReply("b", kLimit, 50, kBounded));

  EXPECT_EQ(completed_, nullptr);
  ASSERT_NE(restarted_, nullptr);
  // Round 1's results are discarded, not carried into the restart.
  EXPECT_TRUE(restarted_->search_result.neighbors.empty());
}

TEST_F(BoundedContentFanoutTest, EmptyContentIsNotMissingContent) {
  Start(MakeSearch(0, kLimit));
  // Every winner is on shard a, its last 2 with no attributes and no omission
  // mark: valid empty content, as a document missing the returned fields, or
  // a shard predating content_limit, sends.
  auto reply = ShardReply("a", kLimit, 100, kLimit);
  for (int i = kBounded; i < static_cast<int>(kLimit); ++i) {
    reply.mutable_neighbors(i)->clear_attribute_contents();
  }
  Reply(0, std::move(reply));
  Reply(1, ShardReply("b", kLimit, 50, kBounded));

  EXPECT_EQ(restarted_, nullptr);
  ASSERT_NE(completed_, nullptr);
  EXPECT_TRUE(AllHaveContent());
}

TEST_F(BoundedContentFanoutTest, ResultInsideTheOffsetMustHaveContentToo) {
  // Shard a owns one slot, so it is bounded to content for its first result
  // only. Its second ranks inside the offset of LIMIT 5 5, while the window
  // itself is all shard b's, with content.
  vmsdk::cluster_map::ShardInfo small, large;
  small.owned_slots = {{0, 0}};
  large.owned_slots = {{1, 16383}};
  targets_[0].shard = &small;
  targets_[1].shard = &large;
  auto search = MakeSearch(5, 5);
  // A coordinator runs in cluster mode, where the merge keeps the offset's
  // results instead of trimming them (SearchResult::TrimResults).
  ON_CALL(*kMockValkeyModule, GetContextFlags(_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_CLUSTER));
  Start(std::move(search));
  ASSERT_EQ(searches_[0].size(), 1u);
  const int a_bounded = searches_[0][0].request->content_limit();
  ASSERT_LT(a_bounded, 2);
  Reply(0, ShardReply("a", 2, 100, a_bounded));
  Reply(1, ShardReply("b", kLimit, 98, kLimit));

  // Skipped by the offset, but it must still be valid to take up its place.
  EXPECT_EQ(completed_, nullptr);
  EXPECT_NE(restarted_, nullptr);
}

TEST_F(BoundedContentFanoutTest, OutOfTimeCompletesWithoutRestart) {
  auto search = MakeSearch(0, kLimit, /*partial_results=*/true);
  search->cancellation_token = cancel::MakeForTesting([] { return true; });
  Start(std::move(search));
  Reply(0, ShardReply("a", kLimit, 100, kBounded));
  Reply(1, ShardReply("b", kLimit, 50, kBounded));

  // No time for a restart: a partial reply of the 8 results ranked ahead of
  // a's first key-only one -- not b's, which rank below it -- the key-only
  // ones still counted, as they matched.
  EXPECT_EQ(restarted_, nullptr);
  ASSERT_NE(completed_, nullptr);
  EXPECT_TRUE(AllHaveContent());
  EXPECT_EQ(Keys(), (std::vector<std::string>{"a0", "a1", "a2", "a3", "a4",
                                              "a5", "a6", "a7"}));
  EXPECT_EQ(completed_->search_result.total_count, 2 * kLimit);
}

TEST_F(BoundedContentFanoutTest, RestartedFanoutNeverBoundsContent) {
  Start(MakeSearch(0, kLimit), ContentBounding::kDisabled);
  for (int shard = 0; shard < kShards; ++shard) {
    ASSERT_EQ(searches_[shard].size(), 1u);
    EXPECT_FALSE(searches_[shard][0].request->has_content_limit());
  }
  // Even replies lacking content complete it: it cannot restart again.
  Reply(0, ShardReply("a", kLimit, 100, kBounded));
  Reply(1, ShardReply("b", kLimit, 50, kBounded));
  EXPECT_EQ(restarted_, nullptr);
  EXPECT_NE(completed_, nullptr);
}

TEST_F(BoundedContentFanoutTest, FailedShardFailsWithoutRestart) {
  Start(MakeSearch(0, kLimit));
  Reply(0, ShardReply("a", kLimit, 100, kBounded));
  Reply(1, {}, grpc::Status(grpc::StatusCode::UNAVAILABLE, "down"));

  EXPECT_EQ(restarted_, nullptr);
  ASSERT_NE(completed_, nullptr);
  EXPECT_FALSE(completed_->search_result.status.ok());
}

TEST_F(BoundedContentFanoutTest, SingleRoundQueryLearnsItsShape) {
  // Still warming up, so not bounded: the query runs single-round, and the
  // index learns its shape from it. Its winners, all on shard a, are measured
  // against the binomial limit of 8; each shard returned 10 results.
  VMSDK_EXPECT_OK(
      vmsdk::debug::ControlledSet("BoundedContentWarmupSamples", "8"));
  auto search = MakeSearch(0, kLimit);
  auto index = search->index_schema;
  const uint64_t shape = QueryShapeKey(*search);
  Start(std::move(search));
  EXPECT_FALSE(searches_[0][0].request->has_content_limit());
  Reply(0, ShardReply("a", kLimit, 100, kLimit));
  Reply(1, ShardReply("b", kLimit, 50, kLimit));

  ASSERT_NE(completed_, nullptr);
  auto learned = index->GetFanoutShapeStats()->Get(shape);
  ASSERT_TRUE(learned.has_value());
  EXPECT_EQ(learned->samples, 1u);
  EXPECT_GT(learned->winner_scale, 1.0);  // 10 winners over a limit of 8.
  EXPECT_EQ(learned->results_per_shard, static_cast<double>(kLimit));
  EXPECT_TRUE(learned->content_bytes.has_value());
}

TEST_F(BoundedContentFanoutTest, NoBoundBeyondTheResultsCap) {
  auto search = MakeSearch(0, kLimit);
  EXPECT_TRUE(DecideFanoutContent(*search, targets_).plan.has_value());
  // A shard resolves content for at most this many results anyway.
  search->limit = LimitParameter{
      0, options::GetMaxNonVectorSearchResultsFetched().GetValue() + 1ull};
  EXPECT_FALSE(DecideFanoutContent(*search, targets_).plan.has_value());
}

}  // namespace
}  // namespace valkey_search::query::fanout
