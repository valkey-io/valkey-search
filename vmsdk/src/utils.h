/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VMSDK_SRC_UTILS_H_
#define VMSDK_SRC_UTILS_H_
#include <absl/strings/str_format.h>

#include <cstdint>
#include <optional>
#include <string>
#include <utility>

#include "absl/functional/any_invocable.h"
#include "absl/log/check.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace vmsdk {

class StopWatch {
 public:
  StopWatch() { Reset(); }
  ~StopWatch() = default;
  void Reset() { start_time_ = absl::Now(); }
  absl::Duration Duration() const { return absl::Now() - start_time_; }

 private:
  absl::Time start_time_;
};
// Timer creation from background threads is not safe. The event loop of Redis/
// Valkey releases the GIL, and during this period also checks the timer data
// structure for the next pending timer, meaning there is no way to safely
// create a timer from a background thread.
//
// This function creates a timer from a background thread by creating a task
// that is added to the event loop, which then creates the timer.
int StartTimerFromBackgroundThread(ValkeyModuleCtx *ctx, mstime_t period,
                                   ValkeyModuleTimerProc callback, void *data);
struct TimerDeletionTask {
  ValkeyModuleCtx *ctx;
  ValkeyModuleTimerID timer_id;
  absl::AnyInvocable<void(void *)> user_data_deleter;
};
int StopTimerFromBackgroundThread(
    ValkeyModuleCtx *ctx, ValkeyModuleTimerID timer_id,
    absl::AnyInvocable<void(void *)> user_data_deleter);

bool verifyLoadedOnlyOnce();
void TrackCurrentAsMainThread();
bool IsMainThread();
inline void VerifyMainThread() { CHECK(IsMainThread()); }

void MarkAsShuttingDown();
bool IsShuttingDown();

// Execute and free any RunByMain() callbacks that were enqueued to the event
// loop but never invoked (e.g., because shutdown began and the event loop is
// no longer running). Must be called on the main thread after
// MarkAsShuttingDown() and after every thread that can call RunByMain() has
// been joined, so no new callbacks can race in.
void DrainPendingMainCallbacks();

// MainThreadAccessGuard ensures that all access to the underlying data
// structure is done on the main thread.
template <typename T>
class MainThreadAccessGuard {
 public:
  MainThreadAccessGuard() = default;
  MainThreadAccessGuard(const T &var) : var_(var) {}
  MainThreadAccessGuard(T &&var) noexcept : var_(std::move(var)) {}
  MainThreadAccessGuard &operator=(MainThreadAccessGuard<T> const &other) {
    VerifyMainThread();
    var_ = other.var_;
    return *this;
  }
  MainThreadAccessGuard &operator=(MainThreadAccessGuard<T> &&other) noexcept {
    VerifyMainThread();
    var_ = std::move(other.var_);
    return *this;
  }
  T &Get() {
    VerifyMainThread();
    return var_;
  }
  const T &Get() const {
    VerifyMainThread();
    return var_;
  }

 private:
  T var_;
};

int RunByMain(absl::AnyInvocable<void()> fn, bool force_async = false);

std::string WrongArity(absl::string_view cmd);

inline std::ostream &operator<<(std::ostream &os, ValkeyModuleString *s) {
  return os << (*(std::string *)s);
}

//
// Parse out a hash tag from a string view
//
std::optional<absl::string_view> ParseHashTag(absl::string_view);

// The DB number in the tag that opens `name`, "{<digits>}", when the digits
// fit in an int32_t, the most databases Valkey allows. Otherwise nullopt.
// coordinator::ObjName::Encode and Decode use it for the "{<db>}<name>" id.
std::optional<uint32_t> ParseDbTag(absl::string_view name);

bool IsRealUserClient(ValkeyModuleCtx *ctx);
bool MultiOrLua(ValkeyModuleCtx *ctx);

// Returns true if the node is currently a replica (the context's SLAVE flag is
// set). Roles can change at runtime, so callers running asynchronously should
// recheck this on the main thread immediately before acting.
bool IsReplica(ValkeyModuleCtx *ctx);

size_t DisplayAsSIBytes(size_t value, char *buffer, size_t buffer_size);

std::string PrintableBytes(absl::string_view sv);
// Replies `s` as a RESP simple string, with CR and LF written as `\r` and
// `\n`, as Redis does: a raw CR LF would end the string early.
void ReplyWithSimpleString(ValkeyModuleCtx *ctx, const std::string &s);
std::string StringToHex(std::string_view s);

// IEEE 802.3 CRC-32, bit-compatible with zlib's crc32(): reflected polynomial
// 0xEDB88320, init and final xor 0xFFFFFFFF. Not CRC-32C (absl::crc32c_t).
// Pass a previous result as `crc` to extend it over more data.
uint32_t Crc32(absl::string_view data, uint32_t crc = 0);

#ifdef __linux__
// realpath(3), without calling libc's realpath: the module defines realpath
// itself (vmsdk/src/memory_allocation_c_api.cc) and delegates here, since its
// own name binds to that definition and would recurse. With a buffer, the
// result is written there, which must hold PATH_MAX bytes. With nullptr, the
// result is allocated with strdup and must be released with free().
char *RealPath(const char *path, char *resolved_path);
#endif

// Checks if a numeric value falls within an optional inclusive range [min,
// max]. The range is inclusive: a value is considered valid if min <= value <=
// max. If either boundary is not specified (`std::nullopt`), that check is
// skipped.
absl::Status VerifyRange(long long num_value, std::optional<long long> min,
                         std::optional<long long> max);
std::optional<std::string> JsonUnquote(absl::string_view sv);

//
// Class for Valkey Version
//
class ValkeyVersion {
 public:
  constexpr ValkeyVersion(uint16_t major, uint8_t minor, uint8_t patch)
      : version_((static_cast<unsigned>(major) << 16) |
                 (static_cast<unsigned>(minor) << 8) |
                 static_cast<unsigned>(patch)) {}
  constexpr ValkeyVersion(int version) : version_(version) {}
  unsigned Major() const { return (version_ >> 16) & 0xFFFF; }
  unsigned Minor() const { return (version_ >> 8) & 0xFF; }
  unsigned Patch() const { return (version_) & 0xFF; }
  operator unsigned() const { return version_; }
  std::string ToString() const {
    return absl::StrFormat("%d.%d.%d", Major(), Minor(), Patch());
  }
  int ToInt() const { return version_; }

  auto operator<=>(const ValkeyVersion &other) const = default;

  template <typename Sink>
  friend void AbslStringify(Sink &sink, const ValkeyVersion &sv) {
    absl::Format(&sink, "%d.%d.%d", sv.Major(), sv.Minor(), sv.Patch());
  }

  // Parse exactly "<major>.<minor>.<patch>". Rejects any other shape (including
  // bare integers, which would otherwise collide with the implicit int ctor)
  // and rejects components out of their declared bit-widths.
  static absl::StatusOr<ValkeyVersion> FromString(absl::string_view text);

 private:
  unsigned version_;
};

inline std::ostream &operator<<(std::ostream &os, const ValkeyVersion &sv) {
  return os << sv.ToString();
}

struct JsonQuotedStringView {
  absl::string_view view_;
  friend std::ostream &operator<<(std::ostream &os,
                                  const JsonQuotedStringView &js);
};

#define VMSDK_NON_COPYABLE(ClassName)    \
  ClassName(const ClassName &) = delete; \
  ClassName &operator=(const ClassName &) = delete

#define VMSDK_NON_MOVABLE(ClassName) \
  ClassName(ClassName &&) = delete;  \
  ClassName &operator=(ClassName &&) = delete

#define VMSDK_NON_COPYABLE_NON_MOVABLE(ClassName) \
  VMSDK_NON_COPYABLE(ClassName);                  \
  VMSDK_NON_MOVABLE(ClassName)

struct SocketAddress {
  std::string primary_endpoint;
  uint16_t port{0};

  auto operator<=>(const SocketAddress &) const = default;
};

// ValkeySelectDbGuard allows for selecting into the specified DB number while
// ensuring the DB is selected back to the previous DB afterwards.
class ValkeySelectDbGuard {
 public:
  ValkeySelectDbGuard(ValkeyModuleCtx *ctx, int db_index) : ctx_(ctx) {
    old_db_ = ValkeyModule_GetSelectedDb(ctx_);
    if (old_db_ != db_index) {
      if (ValkeyModule_SelectDb(ctx_, db_index) == VALKEYMODULE_OK) {
        switched_ = true;
      }
    }
  }

  ~ValkeySelectDbGuard() {
    if (switched_) {
      ValkeyModule_SelectDb(ctx_, old_db_);
    }
  }

  ValkeySelectDbGuard(const ValkeySelectDbGuard &) = delete;
  ValkeySelectDbGuard &operator=(const ValkeySelectDbGuard &) = delete;

 private:
  ValkeyModuleCtx *ctx_;
  int old_db_;
  bool switched_ = false;
};

template <typename T>
struct DestructByMainThread {
  void operator()(T *ptr) const {
    if (!ptr) {
      return;
    }
    vmsdk::RunByMain([ptr]() { delete ptr; });
  }
};

}  // namespace vmsdk

// Hash specialization for SocketAddress
namespace std {
template <>
struct hash<vmsdk::SocketAddress> {
  size_t operator()(const vmsdk::SocketAddress &addr) const {
    size_t h1 = std::hash<std::string>{}(addr.primary_endpoint);
    size_t h2 = std::hash<uint16_t>{}(addr.port);
    return h1 ^ (h2 << 1);
  }
};
}  // namespace std

#endif  // VMSDK_SRC_UTILS_H_
