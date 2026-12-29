/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_UTILS_PROTO_VALIDATION_H_
#define VALKEYSEARCH_SRC_UTILS_PROTO_VALIDATION_H_

// Checks for protobufs that arrive from outside the module (RDB load,
// replication, cluster peers). A failed check names the field by its message
// type and its name in the .proto file, logs that at WARNING, and returns it
// as an InvalidArgument status. Neither carries the field's value: it may be
// user data.
//
// Use the checks through PROTOBUF_VALIDATE_FIELD, which names the field for
// them:
//
//   PROTOBUF_VALIDATE_FIELD(ValidateRange, hnsw, m, 2, max_m);
//
// checks hnsw.m() and, on failure, reports `HNSWAlgorithm.m`.

#include <cstdint>
#include <functional>
#include <type_traits>

#include "absl/container/flat_hash_set.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "google/protobuf/generated_enum_reflection.h"
#include "google/protobuf/message.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/status/status_macros.h"

// Runs check(field, msg.field(), args...) and returns its error, if any.
#define PROTOBUF_VALIDATE_FIELD(check, msg, field, ...)           \
  VMSDK_RETURN_IF_ERROR(::valkey_search::proto_validation::check( \
      {(msg), #field}, (msg).field() __VA_OPT__(, ) __VA_ARGS__))

namespace valkey_search::proto_validation {

// A field of a message, named for failure messages. An empty name stands for
// the message as a whole.
struct Field {
  const google::protobuf::Message &msg;
  absl::string_view name;
};

inline absl::Status Invalid(const Field &field, absl::string_view reason) {
  auto message =
      absl::StrCat("Invalid ", field.msg.GetDescriptor()->name(),
                   field.name.empty() ? "" : ".", field.name, ": ", reason);
  VMSDK_LOG(WARNING, nullptr) << message;
  return absl::InvalidArgumentError(message);
}

// A known enumerator other than *_UNSPECIFIED (0), which a valid message never
// holds. allow_unspecified admits 0 where older versions left a field unset.
template <typename E>
absl::Status ValidateEnum(const Field &field, E value,
                          bool allow_unspecified = false) {
  if (google::protobuf::GetEnumDescriptor<E>()->FindValueByNumber(value) ==
      nullptr) {
    return Invalid(field, "unknown value");
  }
  if (value == 0 && !allow_unspecified) {
    return Invalid(field, "unspecified");
  }
  return absl::OkStatus();
}

template <typename T>
absl::Status ValidateRange(const Field &field, T value,
                           std::type_identity_t<T> min,
                           std::type_identity_t<T> max) {
  // Written so that NaN, which compares false with everything, fails.
  if (!(min <= value && value <= max)) {
    return Invalid(field, absl::StrCat("outside [", min, ", ", max, "]"));
  }
  return absl::OkStatus();
}

// Number of elements of a repeated field.
template <typename R>
absl::Status ValidateCount(const Field &field, const R &values, int64_t min,
                           int64_t max) {
  return ValidateRange<int64_t>(field, values.size(), min, max);
}

inline absl::Status ValidateLength(const Field &field, absl::string_view value,
                                   int64_t min, int64_t max) {
  return ValidateRange<int64_t>(field, value.size(), min, max);
}

// Runs a check shared with command parsing, check(value, args...). Its error
// message is reported as the reason, so it must not include the value.
template <typename V, typename F, typename... Args>
absl::Status ValidateWith(const Field &field, const V &value, F &&check,
                          Args &&...args) {
  auto status = std::invoke(check, value, args...);
  return status.ok() ? status : Invalid(field, status.message());
}

// ValidateWith, for each element of a repeated field.
template <typename R, typename F, typename... Args>
absl::Status ValidateEach(const Field &field, const R &values, F &&check,
                          Args &&...args) {
  for (const auto &value : values) {
    VMSDK_RETURN_IF_ERROR(ValidateWith(field, value, check, args...));
  }
  return absl::OkStatus();
}

// No two elements of a repeated field share key(element), named key_name.
template <typename R, typename K>
absl::Status ValidateUnique(const Field &field, const R &values, K &&key,
                            absl::string_view key_name) {
  absl::flat_hash_set<absl::string_view> seen;
  for (const auto &value : values) {
    if (!seen.insert(std::invoke(key, value)).second) {
      return Invalid(field, absl::StrCat("duplicate ", key_name));
    }
  }
  return absl::OkStatus();
}

}  // namespace valkey_search::proto_validation

#endif  // VALKEYSEARCH_SRC_UTILS_PROTO_VALIDATION_H_
