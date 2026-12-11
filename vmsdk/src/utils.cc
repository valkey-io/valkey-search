/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "vmsdk/src/utils.h"

#ifdef __linux__
#include <fcntl.h>
#include <unistd.h>
#endif

#include <array>
#include <cerrno>
#include <climits>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <iomanip>
#include <string>
#include <utility>
#include <vector>

#include "absl/algorithm/container.h"
#include "absl/container/flat_hash_set.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace vmsdk {
namespace {
static bool set_main_thread = false;
thread_local static bool is_main_thread = false;

// Tracks every RunByMain() callback that has been allocated and handed to
// ValkeyModule_EventLoopAddOneShot() but not yet invoked. RunAnyInvocable()
// removes its own entry before deleting. DrainPendingMainCallbacks() deletes
// whatever is still here at shutdown.
absl::Mutex outstanding_callbacks_mu;
absl::flat_hash_set<absl::AnyInvocable<void()> *> outstanding_callbacks
    ABSL_GUARDED_BY(outstanding_callbacks_mu);

void RunAnyInvocable(void *invocable) {
  absl::AnyInvocable<void()> *fn = (absl::AnyInvocable<void()> *)invocable;
  {
    absl::MutexLock lock(&outstanding_callbacks_mu);
    if (outstanding_callbacks.erase(fn) == 0) {
      return;
    }
  }
  (*fn)();
  delete fn;
}
}  // namespace

int StartTimerFromBackgroundThread(ValkeyModuleCtx *ctx, mstime_t period,
                                   ValkeyModuleTimerProc callback, void *data) {
  return RunByMain([ctx, period, callback, data]() mutable {
    ValkeyModule_CreateTimer(ctx, period, callback, data);
  });
}

int StopTimerFromBackgroundThread(
    ValkeyModuleCtx *ctx, ValkeyModuleTimerID timer_id,
    absl::AnyInvocable<void(void *)> user_data_deleter) {
  return RunByMain([ctx, timer_id,
                    user_data_deleter =
                        std::move(user_data_deleter)]() mutable {
    void *timer_data;
    if (ValkeyModule_StopTimer(ctx, timer_id, &timer_data) == VALKEYMODULE_OK) {
      if (user_data_deleter) {
        user_data_deleter(timer_data);
      }
    }
  });
}

bool verifyLoadedOnlyOnce() {
  static bool prev_loaded = false;
  if (prev_loaded) {
    return false;
  }
  prev_loaded = true;
  return true;
}

void TrackCurrentAsMainThread() {
  CHECK(!set_main_thread);
  is_main_thread = true;
  set_main_thread = true;
}

bool IsMainThread() { return is_main_thread; }

static std::atomic<bool> shutting_down{false};

void MarkAsShuttingDown() { shutting_down.store(true); }

bool IsShuttingDown() { return shutting_down.load(); }

int RunByMain(absl::AnyInvocable<void()> fn, bool force_async) {
  if (IsMainThread() && (!force_async || IsShuttingDown())) {
    fn();
    return VALKEYMODULE_OK;
  }
  // During shutdown the event loop is no longer processing one-shot
  // callbacks.
  if (IsShuttingDown()) {
    VMSDK_LOG(DEBUG, nullptr) << "RunByMain: dropping callback during shutdown";
    return VALKEYMODULE_OK;
  }
  auto call_by_main = new absl::AnyInvocable<void()>(std::move(fn));
  // Register the pointer *before* enqueueing so the drain path at shutdown
  // can free it if the event loop never processes it. Once
  // EventLoopAddOneShot succeeds, ownership is conceptually shared: whoever
  // gets there first (RunAnyInvocable or DrainPendingMainCallbacks) removes
  // the entry and deletes the object.
  {
    absl::MutexLock lock(&outstanding_callbacks_mu);
    outstanding_callbacks.insert(call_by_main);
  }
  return ValkeyModule_EventLoopAddOneShot(RunAnyInvocable, call_by_main);
}

void DrainPendingMainCallbacks() {
  VerifyMainThread();
  while (true) {
    absl::flat_hash_set<absl::AnyInvocable<void()> *> callbacks_to_run;
    {
      absl::MutexLock lock(&outstanding_callbacks_mu);
      if (outstanding_callbacks.empty()) {
        break;
      }
      callbacks_to_run = std::move(outstanding_callbacks);
      outstanding_callbacks.clear();
    }
    for (absl::AnyInvocable<void()> *fn : callbacks_to_run) {
      if (fn) {
        (*fn)();
        delete fn;
      }
    }
  }
}

std::string WrongArity(absl::string_view cmd) {
  return absl::StrCat("ERR wrong number of arguments for '", cmd, "' command");
}

bool IsRealUserClient(ValkeyModuleCtx *ctx) {
  auto client_id = ValkeyModule_GetClientId(ctx);
  if (client_id == 0) {
    return false;
  }
  if (ValkeyModule_IsAOFClient(client_id)) {
    return false;
  }
  if ((ValkeyModule_GetContextFlags(ctx) & VALKEYMODULE_CTX_FLAGS_REPLICATED)) {
    return false;
  }
  return true;
}

bool IsReadOnly(ValkeyModuleCtx *ctx) {
  const auto client_id = ValkeyModule_GetClientId(ctx);
  if (client_id == 0) {
    return false;
  }

  ValkeyModuleClientInfo client_info = VALKEYMODULE_CLIENTINFO_INITIALIZER_V1;
  return ValkeyModule_GetClientInfoById(&client_info, client_id) ==
             VALKEYMODULE_OK &&
         (client_info.flags & VALKEYMODULE_CLIENTINFO_FLAG_READONLY) != 0;
}

bool MultiOrLua(ValkeyModuleCtx *ctx) {
  return (ValkeyModule_GetContextFlags(ctx) &
          (VALKEYMODULE_CTX_FLAGS_MULTI | VALKEYMODULE_CTX_FLAGS_LUA)) != 0;
}

bool IsReplica(ValkeyModuleCtx *ctx) {
  return (ValkeyModule_GetContextFlags(ctx) & VALKEYMODULE_CTX_FLAGS_SLAVE) !=
         0;
}

std::optional<absl::string_view> ParseHashTag(absl::string_view s) {
  auto start = s.find('{');
  // Does a left bracket exist and is NOT the last character
  if (start == absl::string_view::npos || (start + 1) == s.size()) {
    return std::nullopt;
  }
  auto end = s.find('}', start + 1);
  if (end == absl::string_view::npos) {
    return std::nullopt;
  }
  auto tag_size = end - (start + 1);
  if (tag_size == 0) {
    return std::nullopt;
  }
  return s.substr(start + 1, tag_size);
}

std::optional<uint32_t> ParseDbTag(absl::string_view name) {
  auto end = name.find('}');
  if (!absl::StartsWith(name, "{") || end == absl::string_view::npos) {
    return std::nullopt;
  }
  auto tag = name.substr(1, end - 1);
  int32_t db_num;
  if (!absl::c_all_of(tag, absl::ascii_isdigit) ||
      !absl::SimpleAtoi(tag, &db_num)) {
    return std::nullopt;
  }
  return static_cast<uint32_t>(db_num);
}

//
// This is done "C" style to avoid memory allocations, so that it
// can be part of a crash dump.
//
size_t DisplayAsSIBytes(size_t bytes, char *buffer, size_t buffer_size) {
  double value = bytes;
  const size_t Ki = 1024;
  const size_t Mi = 1024 * Ki;
  const size_t Gi = 1024 * Mi;
  const size_t Ti = 1024 * Gi;
  const size_t Pi = 1024 * Ti;

  if (bytes >= Pi) {
    return snprintf(buffer, buffer_size, "%.2fPiB", value / Pi);
  } else if (bytes >= Ti) {
    return snprintf(buffer, buffer_size, "%.2fTiB", value / Ti);
  } else if (bytes >= Gi) {
    return snprintf(buffer, buffer_size, "%.2fGiB", value / Gi);
  } else if (bytes >= Mi) {
    return snprintf(buffer, buffer_size, "%.2fMiB", value / Mi);
  } else if (bytes >= Ki) {
    return snprintf(buffer, buffer_size, "%.2fKiB", value / Ki);
  } else {
    return snprintf(buffer, buffer_size, "%ld", bytes);
  }
}

absl::Status VerifyRange(long long num_value, std::optional<long long> min,
                         std::optional<long long> max) {
  if (min.has_value() && num_value < min.value()) {
    return absl::OutOfRangeError("Invalid range: Value below minimum");
  }
  if (max.has_value() && max.value() < num_value) {
    return absl::OutOfRangeError("Invalid range: Value above maximum");
  }
  return absl::OkStatus();
}

std::ostream &operator<<(std::ostream &os, const JsonQuotedStringView &s) {
  os << '"';
  for (auto itr = s.view_.begin(); itr != s.view_.end(); ++itr) {
    unsigned char c = *itr;
    switch (c) {
      case '"':
        os << "\\\"";
        break;
      case '\\':
        os << "\\\\";
        break;
      case '/':
        os << "/";
        break;
      case '\n':
        os << "\\n";
        break;
      case '\t':
        os << "\\t";
        break;
      case '\r':
        os << "\\r";
        break;
      case '\f':
        os << "\\f";
        break;
      case '\b':
        os << "\\b";
        break;
      default:
        if (c > 0x1f && c < 0x80) {
          os << c;
        } else {
          uint16_t codepoint;
          if (c <= 0x1f) {
            codepoint = int(c);
          } else if ((c & 0b11100000) == 0b11000000) {
            // Start of 2 byte sequence
            itr++;
            if (itr == s.view_.end() || ((*itr) & 0b11000000) != 0b10000000) {
              VMSDK_LOG(DEBUG, nullptr) << "Invalid Json Encode";
              codepoint = 0xFFFF;
            } else {
              codepoint = ((c & 0b11111) << 6) | ((*itr) & 0b00111111);
            }
          } else if ((c & 0b11110000) == 0b11100000) {
            // Start of 3 byte sequence
            ++itr;
            if (itr == s.view_.end() || ((*itr) & 0b11000000) != 0b10000000) {
              VMSDK_LOG(DEBUG, nullptr) << "Invalid Json Encode";
              codepoint = 0xffff;
            } else {
              unsigned char d = *itr;
              ++itr;
              if (itr == s.view_.end() || ((*itr) & 0b11000000) != 0b10000000) {
                VMSDK_LOG(DEBUG, nullptr) << "Invalid Json Encode";
                codepoint = 0xFFFF;
              } else {
                codepoint = ((c & 0b00001111) << 12) | ((d & 0b00111111) << 6) |
                            ((*itr) & 0b00111111);
              }
            }
          } else {
            VMSDK_LOG(DEBUG, nullptr) << "Invalid Json Encode";
            codepoint = 0xFFFF;
          }
          os << "\\u" << std::hex << std::setfill('0') << std::setw(4)
             << codepoint;
        }
        break;
    }
  }
  return os << '"';
}

std::optional<std::string> JsonUnquote(absl::string_view sv) {
  std::string result;
  result.reserve(sv.length());

  for (auto itr = sv.begin(); itr != sv.end(); ++itr) {
    if (*itr != '\\') {
      result += *itr;
    } else {
      ++itr;
      if (itr == sv.end()) {
        VMSDK_LOG(DEBUG, nullptr) << "Invalid JSON (\\ at end)";
        return std::nullopt;
      }
      switch (*itr) {
        case 'b':
          result += '\b';
          break;
        case 'n':
          result += '\n';
          break;
        case 'f':
          result += '\f';
          break;
        case '"':
          result += '"';
          break;
        case '\\':
          result += '\\';
          break;
        case 't':
          result += '\t';
          break;
        case 'r':
          result += '\r';
          break;
        case '/':
          result += '/';
          break;
        case 'u': {
          unsigned unicode = 0;
          for (auto unichar = 0; unichar < 4; ++unichar) {
            itr++;
            if (itr == sv.end()) {
              VMSDK_LOG(DEBUG, nullptr) << "Invalid JSON (Short unicode)";
              return std::nullopt;
            }
            char c = *itr;
            if (c >= '0' && c <= '9') {
              unicode = (unicode << 4) | (*itr - '0');
            } else if (c >= 'a' && c <= 'f') {
              unicode = (unicode << 4) | (*itr - 'a' + 10);
            } else if (c >= 'A' && c <= 'F') {
              unicode = (unicode << 4) | (*itr - 'A' + 10);
            } else {
              VMSDK_LOG(DEBUG, nullptr)
                  << "Invalid JSON (invalid unicode char)";
              return std::nullopt;
            }
          }
          if (unicode < 0x100) {
            result += char(unicode);
          } else if (unicode < 0x1000) {
            result += char(0b11000000 | (unicode >> 6));
            result += char(0b10000000 | (unicode & 0b111111));
          } else {
            result += char(0b11100000) | (unicode >> 12);
            result += char(0b10000000) | ((unicode >> 6) & 0b111111);
            result += char(0b10000000) | (unicode & 0b111111);
          }
          break;
        }
      }
    }
  }
  return result;
}

static const char *hex_chars = "0123456789abcdef";

std::string PrintableBytes(absl::string_view sv) {
  std::string result;
  for (const auto &c : sv) {
    if (std::isprint(c)) {
      if (c == '\\') {
        result += c;
      }
      result += c;
    } else {
      result += '\\';
      switch (c) {
        case '\n':
          result += 'n';
          break;
        case '\r':
          result += 'r';
          break;
        case '\t':
          result += 't';
          break;
        default:
          result += hex_chars[(c >> 4) & 0xf];
          result += hex_chars[c & 0xf];
          break;
      }
    }
  }
  return result;
}

absl::StatusOr<ValkeyVersion> ValkeyVersion::FromString(
    absl::string_view text) {
  std::vector<absl::string_view> parts = absl::StrSplit(text, '.');
  if (parts.size() != 3) {
    return absl::InvalidArgumentError(absl::StrCat(
        "Invalid version '", text, "': expected '<major>.<minor>.<patch>'"));
  }
  unsigned components[3];
  const unsigned limits[3] = {0xFFFF, 0xFF, 0xFF};
  const char *labels[3] = {"major", "minor", "patch"};
  for (int i = 0; i < 3; ++i) {
    if (parts[i].empty() || !absl::SimpleAtoi(parts[i], &components[i])) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Invalid version '", text, "': ", labels[i], " is not a number"));
    }
    if (components[i] > limits[i]) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Invalid version '", text, "': ", labels[i], " out of range"));
    }
  }
  return ValkeyVersion(static_cast<uint16_t>(components[0]),
                       static_cast<uint8_t>(components[1]),
                       static_cast<uint8_t>(components[2]));
}

std::string StringToHex(std::string_view s) {
  std::string result;
  for (auto &c : s) {
    if (&c != s.begin()) {
      result += ' ';
    }
    result += hex_chars[(c >> 4) & 0xF];
    result += hex_chars[c & 0xF];
  }
  return result;
}

uint32_t Crc32(absl::string_view data, uint32_t crc) {
  static constexpr auto kTable = [] {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int k = 0; k < 8; ++k) {
        c = (c >> 1) ^ ((c & 1) ? 0xEDB88320 : 0);
      }
      table[i] = c;
    }
    return table;
  }();
  crc = ~crc;
  for (unsigned char b : data) {
    crc = kTable[(crc ^ b) & 0xFF] ^ (crc >> 8);
  }
  return ~crc;
}

#ifdef __linux__
// The kernel resolves the path: opening with O_PATH and reading back
// /proc/self/fd/<n> yields the fully resolved path, symlinks and .. included,
// with no allocation. That is what lets the module's own realpath be built on
// this. It cannot call libc's realpath, which is the name it defines; glibc's
// fortified __realpath_chk would avoid the recursion, but musl has no such
// symbol, and depending on it would mean Alpine builds carry gcompat for that
// one name. /proc is not a new dependency: thread_group_cpu_monitor.cc already
// walks /proc/self/task.
//
// With nullptr the result is resolved on the stack and returned via strdup.
// Linked into the module, that is the module's own strdup, allocating from
// ValkeyModule_Alloc -- so the caller's eventual free() is the module's too,
// as with getcwd(nullptr, 0). Linked into a test, both are libc's.
char *RealPath(const char *path, char *resolved_path) {
  char stack_buffer[PATH_MAX];
  char *out = resolved_path != nullptr ? resolved_path : stack_buffer;

  const int fd = open(path, O_PATH | O_CLOEXEC);
  if (fd < 0) {
    return nullptr;
  }
  char fd_path[sizeof("/proc/self/fd/") + 3 * sizeof(int)];
  snprintf(fd_path, sizeof(fd_path), "/proc/self/fd/%d", fd);

  const ssize_t len = readlink(fd_path, out, PATH_MAX);
  const int saved_errno = errno;
  close(fd);
  if (len < 0) {
    errno = saved_errno;
    return nullptr;
  }
  if (len >= PATH_MAX) {
    // Truncated: readlink does not report how much it dropped.
    errno = ENAMETOOLONG;
    return nullptr;
  }
  out[len] = '\0';
  if (resolved_path != nullptr) {
    return resolved_path;
  }
  char *copy = strdup(stack_buffer);
  if (copy == nullptr) {
    errno = ENOMEM;
  }
  return copy;
}
#endif

}  // namespace vmsdk
