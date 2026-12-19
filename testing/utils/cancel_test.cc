/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/utils/cancel.h"

#include <atomic>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/testing_infra/module.h"
#include "vmsdk/src/testing_infra/utils.h"

namespace valkey_search {
namespace {

constexpr long long kOneHourMs = 60LL * 60 * 1000;

void SetModuleArgs(const char *args) {
  auto argv = vmsdk::ToValkeyStringVector(args);
  VMSDK_EXPECT_OK(
      vmsdk::config::ModuleConfigManager::Instance().ParseAndLoadArgv(
          nullptr, argv.data(), argv.size()));
  for (auto *arg : argv) {
    TestValkeyModule_FreeString(nullptr, arg);
  }
}

long long ForceCancels() {
  ValkeyModuleInfoCtx info_ctx;
  vmsdk::info_field::DoSection(&info_ctx, "test-counters",
                               /*for_crash_report=*/0);
  const std::string info = info_ctx.info_capture.GetInfo();
  const std::string field = "test-counter-ForceCancels: ";
  const auto pos = info.find(field);
  EXPECT_NE(pos, std::string::npos) << info;
  return pos == std::string::npos
             ? -1
             : std::atoll(info.c_str() + pos + field.size());
}

// Starts the threads together; each polls its own copy of the token once.
void PollOnceConcurrently(cancel::Token &token, int threads) {
  std::atomic<int> ready{0};
  std::vector<std::thread> pollers;
  for (int i = 0; i < threads; ++i) {
    pollers.emplace_back([&, copy = token]() mutable {
      ready.fetch_add(1);
      while (ready.load() < threads) {
      }
      EXPECT_TRUE(copy.IsCancelled());
    });
  }
  for (auto &poller : pollers) {
    poller.join();
  }
}

class CancelTest : public vmsdk::ValkeyTest {
 protected:
  void SetUp() override {
    vmsdk::ValkeyTest::SetUp();
    auto poll_frequency = vmsdk::debug::ControlledGet("TimeoutPollFrequency");
    ASSERT_TRUE(poll_frequency.ok()) << poll_frequency.status();
    saved_poll_frequency_ = *poll_frequency;
    auto force_timeout = vmsdk::debug::ControlledGet("ForceTimeout");
    ASSERT_TRUE(force_timeout.ok()) << force_timeout.status();
    saved_force_timeout_ = *force_timeout;
    SetModuleArgs("--info-developer-visible yes");
  }

  void TearDown() override {
    SetModuleArgs("--info-developer-visible no");
    VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("TimeoutPollFrequency",
                                                saved_poll_frequency_));
    VMSDK_EXPECT_OK(
        vmsdk::debug::ControlledSet("ForceTimeout", saved_force_timeout_));
    vmsdk::ValkeyTest::TearDown();
  }

  std::string saved_poll_frequency_;
  std::string saved_force_timeout_;
};

// Threads poll their own copies of one token while another cancels it (#1427).
// TSAN reports a data race here if the shared stop state is not thread-safe.
TEST_F(CancelTest, ConcurrentPollersSeeCancel) {
  VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("TimeoutPollFrequency", "1"));
  auto token = cancel::Make(kOneHourMs, nullptr);
  constexpr int kPollers = 2;
  std::atomic<int> polling{0};
  std::vector<std::thread> pollers;
  for (int i = 0; i < kPollers; ++i) {
    pollers.emplace_back([&, copy = token]() mutable {
      copy.IsCancelled();
      polling.fetch_add(1);
      while (!copy.IsCancelled()) {
      }
    });
  }
  // Cancel only once both threads are polling, so a poll races the cancel.
  while (polling.load() < kPollers) {
  }
  token.Cancel();
  for (auto &poller : pollers) {
    poller.join();
  }
  EXPECT_TRUE(token.IsCancelled());
}

// Two threads that see one forced timeout count it once.
TEST_F(CancelTest, ConcurrentForcedTimeoutCountedOnce) {
  VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("TimeoutPollFrequency", "0"));
  VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("ForceTimeout", "yes"));
  constexpr int kTokens = 1000;
  const long long before = ForceCancels();
  for (int i = 0; i < kTokens; ++i) {
    auto token = cancel::Make(kOneHourMs, nullptr);
    PollOnceConcurrently(token, 2);
    EXPECT_TRUE(token.IsCancelled());
  }
  EXPECT_EQ(ForceCancels() - before, kTokens);
}

// Each token checks for a timeout within TimeoutPollFrequency + 1 polls.
TEST_F(CancelTest, ForcedTimeoutLandsWithinPollFrequency) {
  VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("TimeoutPollFrequency", "10"));
  VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("ForceTimeout", "yes"));
  for (int i = 0; i < 3; ++i) {
    auto token = cancel::Make(kOneHourMs, nullptr);
    int polls = 1;
    while (!token.IsCancelled()) {
      ++polls;
      ASSERT_LE(polls, 11);
    }
  }
}

// A copy shares the token's cancellation but counts its own polls.
TEST_F(CancelTest, CopiesShareCancelAndCountOwnPolls) {
  VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("TimeoutPollFrequency", "10"));
  auto token = cancel::Make(kOneHourMs, nullptr);
  for (int i = 0; i < 10; ++i) {
    EXPECT_FALSE(token.IsCancelled());
  }
  // Copied after 10 polls: the copy still starts its own count at 0.
  cancel::Token copy = token;
  VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("ForceTimeout", "yes"));
  // The clone's first poll does not check: its counter is its own.
  EXPECT_FALSE(copy.IsCancelled());
  // The token's 11th poll checks, and the clone sees the cancel.
  EXPECT_TRUE(token.IsCancelled());
  EXPECT_TRUE(copy.IsCancelled());

  auto other = cancel::Make(kOneHourMs, nullptr);
  cancel::Token(other).Cancel();
  EXPECT_TRUE(other.IsCancelled());
}

// A checkpoint reached once must see the deadline even when the poll counter
// is far from its next check.
TEST_F(CancelTest, IsCancelledNowSeesADeadlineThatPollingWouldNotYet) {
  ON_CALL(*kMockValkeyModule, Milliseconds())
      .WillByDefault(testing::Return(1000));
  auto token = cancel::Make(/*timeout_ms=*/100, nullptr);
  ON_CALL(*kMockValkeyModule, Milliseconds())
      .WillByDefault(testing::Return(1100));
  EXPECT_FALSE(token.IsCancelled());
  EXPECT_TRUE(token.IsCancelledNow());
  EXPECT_TRUE(token.IsCancelled());  // Stays cancelled.
}

TEST_F(CancelTest, RemainingMsCountsDownAndStopsAtZero) {
  ON_CALL(*kMockValkeyModule, Milliseconds())
      .WillByDefault(testing::Return(1000));
  auto token = cancel::Make(/*timeout_ms=*/100, nullptr);
  ON_CALL(*kMockValkeyModule, Milliseconds())
      .WillByDefault(testing::Return(1040));
  EXPECT_EQ(token.RemainingMs(), 60u);
  ON_CALL(*kMockValkeyModule, Milliseconds())
      .WillByDefault(testing::Return(1500));
  EXPECT_EQ(token.RemainingMs(), 0u);
  EXPECT_FALSE(cancel::Token().RemainingMs().has_value());
}

}  // namespace
}  // namespace valkey_search
