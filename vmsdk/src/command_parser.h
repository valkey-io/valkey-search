/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VMSDK_SRC_PARAM_PARSER_H_
#define VMSDK_SRC_PARAM_PARSER_H_

#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "absl/algorithm/container.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace vmsdk {

class ArgsIterator {
 public:
  ArgsIterator(ValkeyModuleString **argv, int argc)
      : argv_(argv), argc_(argc) {}
  absl::StatusOr<ArgsIterator> SubIterator(int distance) const {
    if (distance <= 0) {
      return absl::InvalidArgumentError("distance must be positive");
    }
    if (itr_ + distance > argc_) {
      return absl::OutOfRangeError("Missing argument");
    }
    return ArgsIterator(argv_ + itr_, distance);
  }
  absl::StatusOr<ValkeyModuleString *> Get() const {
    if (itr_ >= argc_) {
      return absl::OutOfRangeError("Missing argument");
    }
    return argv_[itr_];
  }
  absl::StatusOr<absl::string_view> GetStringView() const {
    VMSDK_ASSIGN_OR_RETURN(auto r, Get());
    return vmsdk::ToStringView(r);
  }

  ArgsIterator &Next(int steps = 1) {
    itr_ += steps;
    return *this;
  }

  absl::StatusOr<ValkeyModuleString *> PopNext(int steps = 1) {
    VMSDK_ASSIGN_OR_RETURN(auto current, Get());
    Next(steps);
    return current;
  }

  bool PopIfNextIgnoreCase(absl::string_view word) {
    auto next = Get();
    if (!next.ok() ||
        !absl::EqualsIgnoreCase(vmsdk::ToStringView(next.value()), word)) {
      return false;
    } else {
      itr_++;
      return true;
    }
  }

  int DistanceEnd() { return argc_ > itr_ ? argc_ - itr_ : 0; }
  int DistanceStart() { return argc_ - DistanceEnd(); }
  bool HasNext() { return DistanceEnd() > 0; }
  int Position() const { return itr_; }

 private:
  int itr_{0};
  ValkeyModuleString **argv_;
  int argc_;
};

template <typename T>
inline absl::Status ParseParamValue(ArgsIterator &itr, T &value) {
  VMSDK_ASSIGN_OR_RETURN(auto value_rs, itr.Get());
  VMSDK_ASSIGN_OR_RETURN(value, vmsdk::To<T>(value_rs));
  itr.Next();
  return absl::OkStatus();
}

template <typename T>
inline absl::Status ParseParamValue(ArgsIterator &itr,
                                    std::optional<T> &value) {
  VMSDK_ASSIGN_OR_RETURN(auto value_rs, itr.Get());
  VMSDK_ASSIGN_OR_RETURN(value, vmsdk::To<T>(value_rs));
  itr.Next();
  return absl::OkStatus();
}

inline absl::Status ParseParamValue(ArgsIterator &itr,
                                    UniqueValkeyString &value) {
  VMSDK_ASSIGN_OR_RETURN(auto value_rs, itr.Get());
  value = RetainUniqueValkeyString(value_rs);
  itr.Next();
  return absl::OkStatus();
}

inline absl::StatusOr<bool> IsParamKeyMatch(absl::string_view key,
                                            bool mandatory, ArgsIterator &itr) {
  if (!mandatory && itr.DistanceEnd() == 0) {
    return false;
  }
  VMSDK_ASSIGN_OR_RETURN(auto key_in, itr.Get());
  auto key_in_str = vmsdk::ToStringView(key_in);
  if (!absl::EqualsIgnoreCase(key_in_str, key)) {
    if (mandatory) {
      return absl::InvalidArgumentError(
          absl::StrCat("Unknown argument `", key_in_str, "` at position ",
                       itr.DistanceStart()));
    }
    return false;
  }
  itr.Next();
  return true;
}

inline bool IsParamNext(absl::string_view key, ArgsIterator &itr) {
  auto r = IsParamKeyMatch(key, false, itr);
  CHECK(r.ok());
  return *r;
}

template <typename T>
inline absl::StatusOr<bool> ParseParam(absl::string_view key, bool mandatory,
                                       ArgsIterator &itr, T &value) {
  VMSDK_ASSIGN_OR_RETURN(auto res, IsParamKeyMatch(key, mandatory, itr));
  if (!res) {
    return false;
  }
  VMSDK_RETURN_IF_ERROR(ParseParamValue(itr, value)).SetPrepend()
      << "Bad arguments for " << key << ": ";
  return true;
}

template <typename T>
inline absl::StatusOr<bool> ParseParam(
    absl::string_view key, bool mandatory, ArgsIterator &itr, T &value,
    const absl::flat_hash_map<absl::string_view, T> &enum_by_str) {
  absl::string_view tmp;
  VMSDK_ASSIGN_OR_RETURN(auto res, ParseParam(key, mandatory, itr, tmp));
  if (res) {
    VMSDK_ASSIGN_OR_RETURN(value, ToEnum<T>(tmp, enum_by_str),
                           _.SetPrepend()
                               << "Bad arguments for " << key << ": ");
  }
  return res;
}

template <typename T>
class ParamParser {
 public:
  explicit ParamParser(
      absl::AnyInvocable<absl::Status(T &, ArgsIterator &) const> parse_fn)
      : parse_fn_(std::move(parse_fn)) {}

  absl::Status Parse(T &value, ArgsIterator &itr) const {
    return parse_fn_(value, itr);
  }

 private:
  absl::AnyInvocable<absl::Status(T &, ArgsIterator &) const> parse_fn_;
};

template <typename T>
absl::Status ParseEnumParam(
    T &value, ArgsIterator &itr,
    const absl::flat_hash_map<absl::string_view, T> *enum_by_str) {
  absl::string_view str;
  VMSDK_RETURN_IF_ERROR(ParseParamValue(itr, str));
  VMSDK_ASSIGN_OR_RETURN(value, ToEnum<T>(str, *enum_by_str));
  return absl::OkStatus();
}

#define GENERATE_VALUE_PARSER(type, field_name)                        \
  std::make_unique<::vmsdk::ParamParser<type>>(                        \
      [](type &value, ::vmsdk::ArgsIterator &itr) -> absl::Status {    \
        VMSDK_RETURN_IF_ERROR(ParseParamValue(itr, value.field_name)); \
        return absl::OkStatus();                                       \
      })

#define GENERATE_ENUM_PARSER(type, field_name, enum_by_str)            \
  std::make_unique<::vmsdk::ParamParser<type>>(                        \
      [enum_by_str_ptr = &enum_by_str](                                \
          type &value, ::vmsdk::ArgsIterator &itr) -> absl::Status {   \
        return ParseEnumParam(value.field_name, itr, enum_by_str_ptr); \
      })

#define GENERATE_FLAG_PARSER(type, field_name)                      \
  std::make_unique<::vmsdk::ParamParser<type>>(                     \
      [](type &value, ::vmsdk::ArgsIterator &itr) -> absl::Status { \
        value.field_name = true;                                    \
        return absl::OkStatus();                                    \
      })

#define GENERATE_NEGATIVE_FLAG_PARSER(type, field_name)             \
  std::make_unique<::vmsdk::ParamParser<type>>(                     \
      [](type &value, ::vmsdk::ArgsIterator &itr) -> absl::Status { \
        value.field_name = false;                                   \
        return absl::OkStatus();                                    \
      })

#define GENERATE_EMPLACE_PARSER(type, field_name)                   \
  std::make_unique<::vmsdk::ParamParser<type>>(                     \
      [](type &value, ::vmsdk::ArgsIterator &itr) -> absl::Status { \
        value.field_name.emplace();                                 \
        return absl::OkStatus();                                    \
      })

// Steps over the arguments of one clause, after its keyword, without reading
// them into the command. Its error is never shown: PreParse stops there, and
// the clause's parser reports the same arguments.
using ArgsSkipper = absl::AnyInvocable<absl::Status(ArgsIterator &) const>;

inline absl::Status SkipArgs(ArgsIterator &itr, int count) {
  if (itr.DistanceEnd() < count) {
    return absl::OutOfRangeError("Missing argument");
  }
  itr.Next(count);
  return absl::OkStatus();
}

inline ArgsSkipper SkipArgs(int count) {
  return [count](ArgsIterator &itr) { return SkipArgs(itr, count); };
}

// Skips `<count> <arg>...`.
inline absl::Status SkipCountedArgs(ArgsIterator &itr) {
  uint32_t count{0};
  VMSDK_RETURN_IF_ERROR(ParseParamValue(itr, count));
  if (static_cast<uint32_t>(itr.DistanceEnd()) < count) {
    return absl::OutOfRangeError("Missing argument");
  }
  itr.Next(count);
  return absl::OkStatus();
}

// Where KeyValueParser::PreParse stopped, the error of the pre-parser it
// stopped at, if any, whether it read to the end, and the positions of the
// pre-parser clauses it read.
struct PreParsed {
  int end{0};
  absl::Status status;
  bool complete{false};
  absl::InlinedVector<int, 1> read;
};

template <typename T>
class KeyValueParser {
 public:
  // `skip` is required once the table has a pre-parser.
  void AddParamParser(absl::string_view param,
                      std::unique_ptr<ParamParser<T>> parser,
                      ArgsSkipper skip = nullptr) {
    AddClause(param, std::move(parser), std::move(skip), false);
  }
  // Whether PreParse reads a pre-parser clause it reaches; one it does not is
  // skipped there and read by Parse where it is written.
  using ShouldPreParse = absl::AnyInvocable<bool(const T &) const>;
  // A clause that PreParse reads and Parse skips, for values other clauses
  // need while they parse, wherever the clause is written.
  void AddPreParser(absl::string_view param,
                    std::unique_ptr<ParamParser<T>> parser, ArgsSkipper skip,
                    ShouldPreParse should_pre_parse = nullptr) {
    AddClause(param, std::move(parser), std::move(skip), true,
              std::move(should_pre_parse));
  }
  // `pre_parsed` is what PreParse returned. A pre-parser clause it read is
  // skipped; the one it failed at reports that error here, so errors come in
  // argument order; any other is read here.
  absl::Status Parse(T &value, ArgsIterator &itr,
                     bool error_on_unknown_param = true,
                     const PreParsed &pre_parsed = {}) const {
    while (itr.DistanceEnd() > 0) {
      VMSDK_ASSIGN_OR_RETURN(auto key_rs, itr.Get());
      auto key = ToStringView(key_rs);
      const Clause *clause = Find(key);
      if (clause == nullptr) {
        if (error_on_unknown_param) {
          return absl::InvalidArgumentError(
              absl::StrCat("Unexpected argument `", key, "`"));
        }
        return absl::OkStatus();
      }
      const int position = itr.Position();
      itr.Next();
      if (clause->pre_parse &&
          absl::c_linear_search(pre_parsed.read, position)) {
        VMSDK_RETURN_IF_ERROR(clause->skip(itr));
      } else if (clause->pre_parse && position == pre_parsed.end &&
                 !pre_parsed.status.ok()) {
        return pre_parsed.status;
      } else {
        VMSDK_RETURN_IF_ERROR(ParseClause(*clause, key, value, itr));
      }
    }
    return absl::OkStatus();
  }
  // Runs the pre-parsers and skips every other clause, leaving `itr` where it
  // stops: at the end, an unknown keyword, a clause too short to skip, or a
  // pre-parser that fails. Parse reports each of those when it gets there.
  PreParsed PreParse(T &value, ArgsIterator &itr) const {
    PreParsed result;
    while (itr.DistanceEnd() > 0) {
      auto key = ToStringView(itr.Get().value());
      const Clause *clause = Find(key);
      if (clause == nullptr || !clause->skip) {
        break;
      }
      ArgsIterator next = itr;
      next.Next();
      if (clause->pre_parse &&
          (!clause->should_pre_parse || clause->should_pre_parse(value))) {
        auto status = ParseClause(*clause, key, value, next);
        if (!status.ok()) {
          result.end = itr.Position();
          result.status = std::move(status);
          return result;
        }
        result.read.push_back(itr.Position());
      } else if (!clause->skip(next).ok()) {
        break;
      }
      itr = next;
    }
    result.end = itr.Position();
    result.complete = itr.DistanceEnd() == 0;
    return result;
  }

 private:
  struct Clause {
    std::unique_ptr<ParamParser<T>> parser;
    ArgsSkipper skip;
    bool pre_parse{false};
    ShouldPreParse should_pre_parse;
  };
  static absl::Status ParseClause(const Clause &clause, absl::string_view key,
                                  T &value, ArgsIterator &itr) {
    VMSDK_RETURN_IF_ERROR(clause.parser->Parse(value, itr)).SetPrepend()
        << "Error parsing value for the parameter `" << key << "` - ";
    return absl::OkStatus();
  }
  void AddClause(absl::string_view param,
                 std::unique_ptr<ParamParser<T>> parser, ArgsSkipper skip,
                 bool pre_parse, ShouldPreParse should_pre_parse = nullptr) {
#ifdef DEBUG
    // Verify that the parameter name is in upper case.
    CHECK(!std::any_of(param.begin(), param.end(),
                       [](unsigned char c) { return std::islower(c); }));
#endif
    // PreParse stops at a clause it cannot skip, so a pre-parser written after
    // one would be read only after the clauses ahead of it.
    has_pre_parser_ |= pre_parse;
    has_unskippable_clause_ |= skip == nullptr;
    CHECK(!has_pre_parser_ || !has_unskippable_clause_)
        << "Every clause of a table with a pre-parser needs a skipper: "
        << param;
    param_parsers_[std::string(param)] =
        Clause{std::move(parser), std::move(skip), pre_parse,
               std::move(should_pre_parse)};
  }
  const Clause *Find(absl::string_view key) const {
    auto itr = param_parsers_.find(key);
    if (itr == param_parsers_.end()) {
      // Late uppercase the input string is an optimization.
      itr = param_parsers_.find(absl::AsciiStrToUpper(key));
      if (itr == param_parsers_.end()) {
        return nullptr;
      }
    }
    return &itr->second;
  }
  absl::flat_hash_map<std::string, Clause> param_parsers_;
  bool has_pre_parser_{false};
  bool has_unskippable_clause_{false};
};

template <typename T>
inline absl::StatusOr<bool> ParseParam(absl::string_view key, bool mandatory,
                                       ArgsIterator &itr,
                                       const ParamParser<T> &value_parser,
                                       T &value) {
  VMSDK_ASSIGN_OR_RETURN(auto res, IsParamKeyMatch(key, mandatory, itr));
  if (!res) {
    return false;
  }
  VMSDK_RETURN_IF_ERROR(value_parser.Parse(value, itr)).SetPrepend()
      << "Bad arguments for " << key << ": ";
  return true;
}

}  // namespace vmsdk
#endif  // VMSDK_SRC_PARAM_PARSER_H_
