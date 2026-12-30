/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_UTILS_CANCEL_H_
#define VALKEYSEARCH_SRC_UTILS_CANCEL_H_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <stop_token>

#include "absl/base/attributes.h"
#include "grpcpp/server_context.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {
namespace cancel {

//
// Long running query operations need to be cancellable.
// Every query object holds a Token. The query should periodically check if
// the operation has been cancelled, and if so, it should stop processing as
// soon as possible.
//
// IsCancelled() is cheap on most calls: it checks the deadline, the gRPC
// context and the debug controls only once every TimeoutPollFrequency + 1
// calls. A copy of a token shares its cancellation but counts its own polls,
// so each holder, and each thread that polls, keeps its own copy.
//
class Token {
 public:
  // A token with no deadline and no stop state: it never reports cancelled,
  // and Cancel() has no effect. Make() returns a token that can be cancelled.
  Token() noexcept;
  // A copy, made or assigned, shares the stop state and starts its own poll
  // counter. A move keeps the counter: the token stays with the same holder.
  Token(const Token &other);
  Token &operator=(const Token &other);
  Token(Token &&) = default;
  Token &operator=(Token &&) = default;

  bool IsCancelled() {
    if (++polls_ <= poll_frequency_) {
      return stop_.stop_requested();
    }
    polls_ = 0;
    return CheckSources();
  }

  void Cancel() { stop_.request_stop(); }

  // Like IsCancelled(), but checks the deadline and the other sources on this
  // call. For checkpoints reached once, such as a fan-out round completing,
  // where polling would not reach the check.
  bool IsCancelledNow() {
    polls_ = 0;
    return CheckSources();
  }

  // Milliseconds left before the deadline, 0 once it has passed; nullopt for a
  // token without one.
  std::optional<uint64_t> RemainingMs() const;

 private:
  friend Token Make(long long timeout_ms, grpc::CallbackServerContext *context);
  friend Token MakeForTesting(std::function<bool()> check);
  Token(long long deadline_ms, grpc::CallbackServerContext *context,
        size_t poll_frequency, std::function<bool()> check_for_testing);

  // Out of line so that IsCancelled() needs no stack frame.
  ABSL_ATTRIBUTE_NOINLINE bool CheckSources();

  // The fields IsCancelled() reads come first and together.
  size_t polls_ = 0;
  size_t poll_frequency_;
  std::stop_source stop_;  // Shared by a token and its copies
  long long deadline_ms_;
  grpc::CallbackServerContext *context_;
  std::function<bool()> check_for_testing_;
};

//
// Make a Cancellation Token based on a timeout and optionally a rGPC server
// context
//
Token Make(long long timeout_ms, grpc::CallbackServerContext *context);

//
// Make a token for tests: it calls `check` on every poll and is cancelled once
// `check` returns true. It has no deadline and skips the gRPC, ForceTimeout
// and PAUSEPOINT checks.
//
Token MakeForTesting(std::function<bool()> check);

}  // namespace cancel
}  // namespace valkey_search

#endif
