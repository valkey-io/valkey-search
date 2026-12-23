/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/utils/cancel.h"

#include <limits>
#include <utility>

#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {
namespace cancel {

CONTROLLED_SIZE_T(TimeoutPollFrequency, 100);
CONTROLLED_BOOLEAN(ForceTimeout, false);

static vmsdk::info_field::Integer Timeouts(
    "timeouts", "cancel-timeouts", vmsdk::info_field::IntegerBuilder().Dev());

TEST_COUNTER(gRPCCancels);
TEST_COUNTER(ForceCancels);

namespace {

// Tokens are made and polled on worker and gRPC threads, where
// ValkeyModule_Milliseconds is unsafe: Valkey's ustime() caches the time of day
// in unsynchronized statics.
long long NowMs() { return absl::ToUnixMillis(absl::Now()); }

// Only the call that stops `stop` counts it and returns true.
bool StopAndCount(std::stop_source &stop, vmsdk::info_field::Integer &counter) {
  if (!stop.request_stop()) {
    return false;
  }
  counter.Increment(1);
  return true;
}

}  // namespace

Token::Token() noexcept
    : poll_frequency_(std::numeric_limits<size_t>::max()),
      stop_(std::nostopstate),
      deadline_ms_(std::numeric_limits<long long>::max()),
      context_(nullptr) {}

Token::Token(long long deadline_ms, grpc::CallbackServerContext *context,
             size_t poll_frequency, std::function<bool()> check_for_testing)
    : poll_frequency_(poll_frequency),
      deadline_ms_(deadline_ms),
      context_(context),
      check_for_testing_(std::move(check_for_testing)) {}

Token::Token(const Token &other)
    : poll_frequency_(other.poll_frequency_),
      stop_(other.stop_),
      deadline_ms_(other.deadline_ms_),
      context_(other.context_),
      check_for_testing_(other.check_for_testing_) {}

// Copy first, then move: a throwing copy leaves *this unchanged.
Token &Token::operator=(const Token &other) {
  Token copy(other);
  *this = std::move(copy);
  return *this;
}

bool Token::CheckSources() {
  if (check_for_testing_) {
    if (check_for_testing_()) {
      stop_.request_stop();
    }
  } else if (!stop_.stop_requested()) {
    if (NowMs() >= deadline_ms_) {
      if (StopAndCount(stop_, Timeouts)) {
        VMSDK_LOG(DEBUG, nullptr)
            << "CANCEL: Timeout reached, cancelling operation";
      }
    } else if (context_ && context_->IsCancelled()) {
      if (StopAndCount(stop_, gRPCCancels)) {
        VMSDK_LOG(DEBUG, nullptr) << "CANCEL: gRPC context cancelled";
      }
    } else if (ForceTimeout.GetValue()) {
      if (StopAndCount(stop_, ForceCancels)) {
        VMSDK_LOG(WARNING, nullptr) << "CANCEL: Timeout forced";
      }
    } else if (!vmsdk::IsMainThread()) {
      PAUSEPOINT("Cancel");
    }
  }
  return stop_.stop_requested();
}

std::optional<uint64_t> Token::RemainingMs() const {
  if (deadline_ms_ == std::numeric_limits<long long>::max()) {
    return std::nullopt;
  }
  const long long remaining = deadline_ms_ - NowMs();
  return remaining > 0 ? static_cast<uint64_t>(remaining) : 0;
}

Token Make(long long timeout_ms, grpc::CallbackServerContext *context) {
  long long deadline_ms = timeout_ms + NowMs();
  return Token(deadline_ms, context, TimeoutPollFrequency.GetValue(),
               /*check_for_testing=*/nullptr);
}

Token MakeForTesting(std::function<bool()> check) {
  return Token(std::numeric_limits<long long>::max(), nullptr,
               /*poll_frequency=*/0, std::move(check));
}

}  // namespace cancel
}  // namespace valkey_search
