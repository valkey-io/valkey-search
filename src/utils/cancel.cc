/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/utils/cancel.h"

#include <atomic>

#include "absl/base/attributes.h"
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

//
// A Concrete implementation of Token that can be used to cancel
// operations based on a timeout and optionally a gRPC server handle
//
struct TokenImpl : public Base {
  TokenImpl(long long deadline_ms, grpc::CallbackServerContext *context)
      : deadline_ms_(deadline_ms), context_(context) {}

  void Cancel() override { cancelled_.store(true, std::memory_order_relaxed); }

  bool IsCancelled() override {
    // A relaxed load and store, not a fetch_add: threads that share a token
    // (the FT.HYBRID arms) may lose a poll, which only delays the next check.
    const size_t polls = polls_.load(std::memory_order_relaxed) + 1;
    if (polls <= TimeoutPollFrequency.GetValue()) {
      polls_.store(polls, std::memory_order_relaxed);
      return cancelled_.load(std::memory_order_relaxed);
    }
    polls_.store(0, std::memory_order_relaxed);
    return CheckSources();
  }

  // Out of line so that the common path above needs no stack frame.
  ABSL_ATTRIBUTE_NOINLINE bool CheckSources() {
    if (!cancelled_.load(std::memory_order_relaxed)) {
      if (ValkeyModule_Milliseconds() >= deadline_ms_) {
        if (CancelAndCount(Timeouts)) {
          VMSDK_LOG(DEBUG, nullptr)
              << "CANCEL: Timeout reached, cancelling operation";
        }
      } else if (context_ && context_->IsCancelled()) {
        if (CancelAndCount(gRPCCancels)) {
          VMSDK_LOG(DEBUG, nullptr) << "CANCEL: gRPC context cancelled";
        }
      } else if (ForceTimeout.GetValue()) {
        if (CancelAndCount(ForceCancels)) {
          VMSDK_LOG(WARNING, nullptr) << "CANCEL: Timeout forced";
        }
      } else if (!vmsdk::IsMainThread()) {
        PAUSEPOINT("Cancel");
      }
    }
    return cancelled_.load(std::memory_order_relaxed);
  }

  // Only the call that cancels the token counts it and returns true.
  bool CancelAndCount(vmsdk::info_field::Integer &counter) {
    if (cancelled_.exchange(true, std::memory_order_relaxed)) {
      return false;
    }
    counter.Increment(1);
    return true;
  }

  // Relaxed is enough: the flag publishes no other data.
  std::atomic<bool> cancelled_{false};  // Once cancelled, stay cancelled

  long long deadline_ms_;
  grpc::CallbackServerContext *context_;
  std::atomic<size_t> polls_{0};
};

Token Make(long long timeout_ms, grpc::CallbackServerContext *context) {
  long long deadline_ms = timeout_ms + ValkeyModule_Milliseconds();
  return std::make_shared<TokenImpl>(deadline_ms, context);
}

}  // namespace cancel
}  // namespace valkey_search
