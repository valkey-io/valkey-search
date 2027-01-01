/*
 * Copyright Valkey Contributors.
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 */

#include "src/expr/value.h"

#include <charconv>
#include <cmath>
#include <ctime>
#include <iomanip>
#include <limits>
#include <sstream>
#include <system_error>

#include "absl/strings/ascii.h"
#include "absl/strings/str_cat.h"
#include "src/valkey_search_options.h"  // VALKEY_SEARCH_COMPATIBILITY_FIX
#include "vmsdk/src/valkey_module_api/valkey_module.h"

// #define DBG std::cerr
#define DBG 0 && std::cerr
namespace valkey_search {
namespace expr {

static const uint64_t kSignBitMask = 0x8000000000000000ull;
static const uint64_t kExponentMask = 0x7FF0000000000000ull;

// Canonicalizes a double's bit pattern for unambiguous, lossless
// serialization and hashing: every NaN collapses to one bit pattern and
// -0.0 maps to +0.0, matching the equivalences CompareDoubles() already
// treats as equal.
uint64_t CanonicalDoubleBits(double d) {
  uint64_t v = *(uint64_t*)&d;
  if (std::isnan(d)) {
    return kExponentMask | 1;
  }
  if (v == kSignBitMask) {
    return 0;
  }
  return v;
}

// Redisearch has no string form for an array and compares it as the empty
// string -- `@array == ""` is true there, for an empty and a populated array
// alike. Matching that keeps string comparisons against an array compatible.
static constexpr absl::string_view kArrayAsString{""};

// Unused by any other element encoding's first byte.
static constexpr char kDoubleTag = '\0';

Value::Value(double d) { value_ = d; }

bool Value::IsNil() const { return std::get_if<Nil>(&value_); }

bool Value::IsMissing() const {
  auto nil = std::get_if<Nil>(&value_);
  return nil && nil->IsMissing();
}

bool Value::IsError() const {
  auto nil = std::get_if<Nil>(&value_);
  return nil && nil->IsError();
}

bool Value::IsNull() const {
  auto nil = std::get_if<Nil>(&value_);
  return nil && nil->IsNull();
}

bool Value::IsBool() const { return std::get_if<bool>(&value_); }

bool Value::IsDouble() const { return std::get_if<double>(&value_); }

bool Value::IsString() const {
  return std::get_if<absl::string_view>(&value_) ||
         std::get_if<std::string>(&value_);
}

bool Value::IsArray() const { return std::holds_alternative<Array>(value_); }

size_t Value::ArraySize() const {
  if (auto vec_ptr = std::get_if<Array>(&value_)) {
    return (*vec_ptr)->size();
  }
  return 0;
}

bool Value::IsEmptyArray() const {
  if (auto vec_ptr = std::get_if<Array>(&value_)) {
    return (*vec_ptr)->empty();
  }
  return false;
}

Value::Nil Value::GetNil() const { return std::get<Nil>(value_); }

bool Value::GetBool() const { return std::get<bool>(value_); }

double Value::GetDouble() const { return std::get<double>(value_); }

absl::string_view Value::GetStringView() const {
  if (auto result = std::get_if<std::string>(&value_)) {
    return *result;
  } else {
    return std::get<absl::string_view>(value_);
  }
}

std::optional<Value::Nil> Value::AsNil() const {
  if (auto result = std::get_if<Nil>(&value_)) {
    return *result;
  }
  return std::nullopt;
}

std::string FormatDouble(double d) {
  if (std::isnan(d)) {
    if (std::signbit(d)) {
      return "-nan";
    } else {
      return "nan";
    }
  }
  char storage[32];
  // Redisearch splits on integrality, and so does this. Integers print in
  // fixed notation: "%.12g" would turn an epoch-millisecond 1700000000123
  // into "1.70000000012e+12" (the #1262 precision loss), and shortest-
  // round-trip to_chars would shorten 1700000000 to "1.7e+09". Above 2^53
  // integrality is an artifact of the binary representation, and the fixed
  // expansion of a value like 1e300 would not fit storage, so the fixed path
  // stops at 1e17 -- still well past epoch microseconds.
  if (!std::isinf(d) && d == std::floor(d) && std::fabs(d) < 1e17) {
    auto [ptr, ec] = std::to_chars(storage, storage + sizeof(storage), d,
                                   std::chars_format::fixed, 0);
    CHECK(ec == std::errc()) << "to_chars failed formatting integral double "
                             << d << ": " << std::make_error_code(ec).message();
    return {storage, ptr};
  }
  // Everything else takes Redisearch's 12 significant digits. to_chars would
  // render sqrt(50) as 7.0710678118654755 where Redisearch says
  // 7.07106781187, and that difference reaches the reply.
  size_t output_chars = snprintf(storage, sizeof(storage), "%.12g", d);
  CHECK(output_chars < sizeof(storage))
      << "FormatDouble overflowed formatting " << d;
  return {storage, output_chars};
}

std::optional<bool> Value::AsBool() const {
  if (auto result = std::get_if<bool>(&value_)) {
    return *result;
  }
  if (auto result = std::get_if<double>(&value_)) {
    if (std::isnan(*result)) {
      return true;
    }
    return !(*result == 0.0);
  }
  if (IsArray()) {
    // Redisearch reads an array as truthy; empty follows the string rule below.
    return !IsEmptyArray();
  }
  // 1.2.1 fix: non-empty strings are truthy (matches Redisearch). Pre-1.2.1
  // every non-numeric value (Nil, both string variants) evaluated to false.
  // Both string variants share the same counter via a common literal.
  absl::string_view sv;
  if (auto p = std::get_if<absl::string_view>(&value_)) {
    sv = *p;
  } else if (auto p = std::get_if<std::string>(&value_)) {
    sv = *p;
  } else {
    return false;  // Nil
  }
  return VALKEY_SEARCH_COMPATIBILITY_FIX(
      1, 2, 1, "asbool_string_truthy",
      [&] { return !sv.empty(); },  // new: JS-style truthiness
      [&] { return false; });       // legacy: always false
}

std::optional<double> Value::AsDouble() const {
  absl::string_view sv;
  if (auto result = std::get_if<bool>(&value_)) {
    return *result;
  } else if (auto result = std::get_if<double>(&value_)) {
    return *result;
  } else if (auto result = std::get_if<std::string>(&value_)) {
    sv = *result;
  } else if (auto result = std::get_if<absl::string_view>(&value_)) {
    sv = *result;
  } else {
    return std::nullopt;
  }
  // 1.3.0 fix: an empty string is not a number. strtod("") consumes nothing
  // and returns 0.0 (which passes the end-of-string check below), so before
  // 1.3.0 AsDouble("") == 0 -- making abs("")/timefmt("")/(0)==("") diverge
  // from Redisearch, which treats "" as non-numeric (nan / nil / not-equal).
  // Gate per COMPATIBILITY.md.
  if (sv.empty()) {
    return VALKEY_SEARCH_COMPATIBILITY_FIX(
        1, 3, 0, "empty_string_not_numeric",
        [&]() -> std::optional<double> { return std::nullopt; },
        [&]() -> std::optional<double> { return 0.0; });
  }
  char* end{nullptr};
  double val = std::strtod(sv.begin(), &end);
  if (end != sv.end() || std::isnan(val)) {
    return std::nullopt;
  } else {
    return val;
  }
}

std::optional<int64_t> Value::AsInteger() const {
  auto d = AsDouble();
  if (d) {
    return int64_t(*d);
  }
  return std::nullopt;
}

std::optional<absl::string_view> Value::AsStringView() const {
  if (auto result = std::get_if<bool>(&value_)) {
    return *result ? "1" : "0";
  } else if (auto result = std::get_if<double>(&value_)) {
    if (!storage_) {
      storage_ = FormatDouble(*result);
    }
    return absl::string_view(*storage_);
  } else if (auto result = std::get_if<absl::string_view>(&value_)) {
    return *result;
  } else if (auto result = std::get_if<std::string>(&value_)) {
    return absl::string_view(*result);
  } else if (std::holds_alternative<Array>(value_)) {
    return kArrayAsString;
  } else {
    return std::nullopt;
  }
}

std::optional<std::string> Value::AsString() const {
  if (auto result = std::get_if<bool>(&value_)) {
    return std::string(*result ? "1" : "0");
  } else if (auto result = std::get_if<double>(&value_)) {
    return FormatDouble(*result);
  } else if (auto result = std::get_if<absl::string_view>(&value_)) {
    return std::string(*result);
  } else if (auto result = std::get_if<std::string>(&value_)) {
    return *result;
  } else if (std::holds_alternative<Array>(value_)) {
    return std::string(kArrayAsString);
  } else {
    return std::nullopt;
  }
}

std::optional<Value::Array> Value::AsArray() const {
  if (auto result = std::get_if<Array>(&value_)) {
    return *result;
  }
  return std::nullopt;
}

std::string Value::Serialize() const {
  if (IsNil()) {
    return "";
  }
  if (IsArray()) {
    auto arr = GetArray();
    std::string result = "[";
    for (size_t i = 0; i < arr->size(); ++i) {
      if (i > 0) {
        absl::StrAppend(&result, ",");
      }
      const auto& elem = (*arr)[i];
      if (elem.IsString()) {
        auto sv = elem.GetStringView();
        absl::StrAppend(&result, "\"");
        for (char c : sv) {
          if (c == '"' || c == '\\') {
            result += '\\';
          }
          result += c;
        }
        absl::StrAppend(&result, "\"");
      } else if (elem.IsArray()) {
        absl::StrAppend(&result, elem.Serialize());
      } else if (elem.IsNil()) {
        absl::StrAppend(&result, "null");
      } else if (elem.IsBool()) {
        absl::StrAppend(&result, elem.GetBool() ? "true" : "false");
      } else if (elem.IsDouble()) {
        // %.12g (used by AsStringView()) loses precision and collapses -0.0
        // with 0.0 and all NaNs together; append the canonicalized 8-byte bit
        // pattern instead so nested doubles hash unambiguously and losslessly.
        result += kDoubleTag;
        uint64_t bits = CanonicalDoubleBits(elem.GetDouble());
        result.append(reinterpret_cast<const char*>(&bits), sizeof(bits));
      } else {
        absl::StrAppend(&result, *elem.AsStringView());
      }
    }
    absl::StrAppend(&result, "]");
    return result;
  }
  // Scalar: bool/double/string
  auto sv = AsStringView();
  if (sv.has_value()) {
    return std::string(*sv);
  }
  return "";
}

Value::Array Value::GetArray() const { return std::get<Array>(value_); }

Value Value::GetArrayElement(size_t index) const {
  auto arr = GetArray();

  CHECK(index < arr->size())
      << "GetArrayElement called with index out of range: " << index
      << ". Array size = " << arr->size();

  return (*arr)[index];
}

std::ostream& operator<<(std::ostream& os, const Value& v) {
  if (v.IsNil()) {
    return os << "Nil(" << v.AsNil().value().GetReason() << ")";
  } else if (v.IsBool()) {
    return os << "Bool(" << std::boolalpha << v.AsBool().value() << ")";
  } else if (v.IsDouble()) {
    return os << "Dble(" << std::setprecision(10) << v.AsDouble().value()
              << ")";
  } else if (v.IsString()) {
    // IsString() guarantees AsStringView() succeeds.
    return os << "'" << *v.AsStringView() << "'";
  } else if (v.IsArray()) {
    // GroupKey streams its elements, and expanding a multi-value key puts
    // arrays here, so this has to render rather than abort. Elements recurse,
    // which also covers nested arrays.
    auto array = v.GetArray();
    os << '[';
    for (size_t i = 0; i < array->size(); ++i) {
      if (i > 0) {
        os << ',';
      }
      os << (*array)[i];
    }
    return os << ']';
  }
  CHECK(false);
}

static Ordering CompareDoubles(double l, double r) {
  // NaN is unordered. Other values compare as sign-magnitude integers, with
  // -0 equal to 0.
  if (std::isnan(l) || std::isnan(r)) {
    return Ordering::kUNORDERED;
  }
  union {
    double d;
    int64_t i;
    uint64_t u;
  } ld{}, rd{};
  ld.d = l;
  rd.d = r;
  // Kill negative zero
  if (ld.u == kSignBitMask) {
    ld.u = 0;
  }
  if (rd.u == kSignBitMask) {
    rd.u = 0;
  }
  if ((ld.i ^ rd.i) < 0) {
    // Signs differ. this is the easy case.
    return (ld.i < 0) ? Ordering::kLESS : Ordering::kGREATER;
  }
  if (ld.i < 0) {
    // Signs Same and Negative, convert to 2's complement
    ld.u = -ld.u;
    rd.u = -rd.u;
  }
  return ld.u == rd.u ? Ordering::kEQUAL
                      : (ld.u < rd.u ? Ordering::kLESS : Ordering::kGREATER);
}

// Todo, does this handle UTF-8 Correctly?
static Ordering CompareStrings(const absl::string_view l,
                               const absl::string_view r) {
  if (l < r) {
    return Ordering::kLESS;
  } else if (l == r) {
    return Ordering::kEQUAL;
  } else {
    return Ordering::kGREATER;
  }
}

Ordering Compare(const Value& l, const Value& r) {
  // First equivalent types

  if (l.IsNil() || r.IsNil()) {
    return (l.IsNil() && r.IsNil()) ? Ordering::kEQUAL : Ordering::kUNORDERED;
  }

  if (l.IsDouble() && r.IsDouble()) {
    return CompareDoubles(l.GetDouble(), r.GetDouble());
  }

  if (l.IsString() && r.IsString()) {
    return CompareStrings(l.GetStringView(), r.GetStringView());
  }

  // Array comparisons
  if (l.IsArray() && r.IsArray()) {
    // Lexicographic comparison for array-array
    auto lvec = l.GetArray();
    auto rvec = r.GetArray();

    // Compare element-by-element until mismatch found
    size_t min_size = std::min(lvec->size(), rvec->size());
    for (size_t i = 0; i < min_size; ++i) {
      Ordering cmp = Compare((*lvec)[i], (*rvec)[i]);
      if (cmp != Ordering::kEQUAL) {
        return cmp;
      }
    }

    // All elements equal, compare by length
    if (lvec->size() < rvec->size()) {
      return Ordering::kLESS;
    } else if (lvec->size() > rvec->size()) {
      return Ordering::kGREATER;
    }
    return Ordering::kEQUAL;
  }
  // Array vs scalar falls through to the string comparison below, where the
  // array compares as kArrayAsString -- what Redisearch does.

  // Need to handle non-equivalent types.
  // Prefer to promote to double unless that fails.
  auto ld = l.AsDouble();
  auto rd = r.AsDouble();
  if (ld && rd) {
    return CompareDoubles(ld.value(), rd.value());
  }

  // Nil cases were filtered above; both sides have a string representation.
  return CompareStrings(*l.AsStringView(), *r.AsStringView());
}

// Vector error message generation functions

static std::string MakeLengthMismatchError(size_t length1, size_t length2) {
  return "Length mismatch: vectors have lengths " + std::to_string(length1) +
         " and " + std::to_string(length2);
}

static std::string MakeIndexOutOfBoundsError(int64_t index, size_t length) {
  return "Index out of bounds: index " + std::to_string(index) +
         ", vector length " + std::to_string(length);
}

static std::string MakeElementError(size_t index, const std::string& reason) {
  return "Element error at index " + std::to_string(index) + ": " + reason;
}

// Vector operation helper functions

Value ApplyToElements(const Value::Array vec,
                      std::function<Value(const Value&)> func) {
  auto result = std::make_shared<std::vector<Value>>();
  result->reserve(vec->size());

  for (size_t i = 0; i < vec->size(); ++i) {
    Value elem_result = func((*vec)[i]);
    if (elem_result.IsNil()) {
      // Propagate error with index information
      std::string error_msg =
          MakeElementError(i, elem_result.GetNil().GetReason());
      return Value(Value::Nil(error_msg));
    }
    result->push_back(std::move(elem_result));
  }

  return Value(result);
}

Value ApplyWithScalar(const Value::Array vec, const Value& scalar,
                      std::function<Value(const Value&, const Value&)> func,
                      bool scalar_on_left) {
  auto result = std::make_shared<std::vector<Value>>();
  result->reserve(vec->size());

  for (size_t i = 0; i < vec->size(); ++i) {
    Value elem_result =
        scalar_on_left ? func(scalar, (*vec)[i]) : func((*vec)[i], scalar);
    if (elem_result.IsNil()) {
      // Propagate error with index information
      std::string error_msg =
          MakeElementError(i, elem_result.GetNil().GetReason());
      return Value(Value::Nil(error_msg));
    }
    result->push_back(std::move(elem_result));
  }

  return Value(result);
}

Value ApplyElementWise(const Value::Array vec1, const Value::Array vec2,
                       std::function<Value(const Value&, const Value&)> func) {
  if (vec1->size() != vec2->size()) {
    std::string error_msg = MakeLengthMismatchError(vec1->size(), vec2->size());
    return Value(Value::Nil(error_msg));
  }

  auto result = std::make_shared<std::vector<Value>>();
  result->reserve(vec1->size());

  for (size_t i = 0; i < vec1->size(); ++i) {
    Value elem_result = func((*vec1)[i], (*vec2)[i]);
    if (elem_result.IsNil()) {
      // Propagate error with index information
      std::string error_msg =
          MakeElementError(i, elem_result.GetNil().GetReason());
      return Value(Value::Nil(error_msg));
    }
    result->push_back(std::move(elem_result));
  }

  return Value(result);
}

Value FuncAdd(const Value& l, const Value& r) {
  // Case 1: Both scalars (existing behavior)
  if (!l.IsArray() && !r.IsArray()) {
    auto lv = l.AsDouble();
    auto rv = r.AsDouble();
    if (lv && rv) {
      return Value(lv.value() + rv.value());
    } else {
      return Value(Value::Nil("Add requires numeric operands"));
    }
  }

  // Case 2: Left is vector, right is scalar (broadcast)
  if (l.IsArray() && !r.IsArray()) {
    return ApplyWithScalar(l.GetArray(), r, FuncAdd, false);
  }

  // Case 3: Left is scalar, right is vector (broadcast)
  if (!l.IsArray() && r.IsArray()) {
    return ApplyWithScalar(r.GetArray(), l, FuncAdd, true);
  }

  // Case 4: Both are vectors (element-wise)
  return ApplyElementWise(l.GetArray(), r.GetArray(), FuncAdd);
}

Value FuncSub(const Value& l, const Value& r) {
  // Case 1: Both scalars (existing behavior)
  if (!l.IsArray() && !r.IsArray()) {
    auto lv = l.AsDouble();
    auto rv = r.AsDouble();
    if (lv && rv) {
      return Value(lv.value() - rv.value());
    } else {
      return Value(Value::Nil("Subtract requires numeric operands"));
    }
  }

  // Case 2: Left is vector, right is scalar (broadcast)
  if (l.IsArray() && !r.IsArray()) {
    return ApplyWithScalar(l.GetArray(), r, FuncSub, false);
  }

  // Case 3: Left is scalar, right is vector (broadcast)
  if (!l.IsArray() && r.IsArray()) {
    return ApplyWithScalar(r.GetArray(), l, FuncSub, true);
  }

  // Case 4: Both are vectors (element-wise)
  return ApplyElementWise(l.GetArray(), r.GetArray(), FuncSub);
}

Value FuncMul(const Value& l, const Value& r) {
  // Case 1: Both scalars (existing behavior)
  if (!l.IsArray() && !r.IsArray()) {
    auto lv = l.AsDouble();
    auto rv = r.AsDouble();
    if (lv && rv) {
      return Value(lv.value() * rv.value());
    } else {
      return Value(Value::Nil("Multiply requires numeric operands"));
    }
  }

  // Case 2: Left is vector, right is scalar (broadcast)
  if (l.IsArray() && !r.IsArray()) {
    return ApplyWithScalar(l.GetArray(), r, FuncMul, false);
  }

  // Case 3: Left is scalar, right is vector (broadcast)
  if (!l.IsArray() && r.IsArray()) {
    return ApplyWithScalar(r.GetArray(), l, FuncMul, true);
  }

  // Case 4: Both are vectors (element-wise)
  return ApplyElementWise(l.GetArray(), r.GetArray(), FuncMul);
}

Value FuncDiv(const Value& l, const Value& r) {
  // Case 1: Both scalars (existing behavior)
  if (!l.IsArray() && !r.IsArray()) {
    auto lv = l.AsDouble();
    auto rv = r.AsDouble();
    if (!lv || !rv) {
      return Value(Value::Nil("Divide requires numeric operands"));
    }
    // Redisearch returns IEEE 754 division semantics for divide-by-zero:
    // positive/0 -> +inf, negative/0 -> -inf, 0/0 -> NaN. Valkey-search 1.2.x
    // and earlier collapsed all divide-by-zero cases to a plain NaN, which is
    // observably different from Redisearch. Gate the fixed behavior behind
    // search.emulate-release per COMPATIBILITY.md.
    return VALKEY_SEARCH_COMPATIBILITY_FIX(
        1, 3, 0, "ft_aggregate_divide_by_zero",
        [&] { return Value(lv.value() / rv.value()); },
        [&] {
          if (rv.value() == 0) {
            return Value(std::nan(""));
          }
          return Value(lv.value() / rv.value());
        });
  }

  // Case 2: Left is vector, right is scalar (broadcast)
  if (l.IsArray() && !r.IsArray()) {
    return ApplyWithScalar(l.GetArray(), r, FuncDiv, false);
  }

  // Case 3: Left is scalar, right is vector (broadcast)
  if (!l.IsArray() && r.IsArray()) {
    return ApplyWithScalar(r.GetArray(), l, FuncDiv, true);
  }

  // Case 4: Both are vectors (element-wise)
  return ApplyElementWise(l.GetArray(), r.GetArray(), FuncDiv);
}

Value FuncPower(const Value& l, const Value& r) {
  // Case 1: Both scalars (existing behavior)
  if (!l.IsArray() && !r.IsArray()) {
    auto lv = l.AsDouble();
    auto rv = r.AsDouble();
    if (lv && rv) {
      return Value(std::pow(lv.value(), rv.value()));
    } else {
      return Value(Value::Nil("Power requires numeric operands"));
    }
  }

  // Case 2: Left is vector, right is scalar (broadcast)
  if (l.IsArray() && !r.IsArray()) {
    return ApplyWithScalar(l.GetArray(), r, FuncPower, false);
  }

  // Case 3: Left is scalar, right is vector (broadcast)
  if (!l.IsArray() && r.IsArray()) {
    return ApplyWithScalar(r.GetArray(), l, FuncPower, true);
  }

  // Case 4: Both are vectors (element-wise)
  return ApplyElementWise(l.GetArray(), r.GetArray(), FuncPower);
}

Value FuncLt(const Value& l, const Value& r) { return Value(l < r); }

Value FuncLe(const Value& l, const Value& r) { return Value(l <= r); }

Value FuncEq(const Value& l, const Value& r) { return Value(l == r); }

Value FuncNe(const Value& l, const Value& r) { return Value(l != r); }

Value FuncGt(const Value& l, const Value& r) { return Value(l > r); }

Value FuncGe(const Value& l, const Value& r) { return Value(l >= r); }

// FT.CREATE FILTER compiles the type-specific FilterFuncNum* / FilterFuncStr*
// further below whenever an operand is a number or a string, which is almost
// always; these generic versions remain for vector operands. The typed ones
// differ in one respect measured since: a failed number conversion is an
// error that rejects the document, even under a negation.
//
// Filter comparison semantics (matches Redisearch FT.CREATE FILTER): a
// comparison that involves a missing field is FALSE, not "unknown". The
// document is simply not admitted, and a negation of that comparison is true
// -- `!(@absent == 'x')` admits every key, while both `@absent == 'x'` and
// `@absent != 'x'` admit none. Two-valued, so nothing propagates and the
// operators are order-insensitive.
//
// Measured against redis:latest (search 81000), which is the compatibility
// reference. RediSearch 2.10.20 answered these with three-valued SQL NULL
// logic instead, keeping the document on a missing operand; Redis changed it,
// and this follows the current engine. FT.CREATE FILTER has never shipped, so
// there is no released behavior to preserve behind search.emulate-release.
//
// The guard is on IsNil() specifically, not on Compare()==kUNORDERED:
// kUNORDERED also arises from NaN (e.g. inf - inf, or a division by zero),
// which is a real computed value rather than a missing field and keeps the
// ordinary comparison behavior. For all non-Nil operands these fall through
// to the same operators as APPLY -- which is what Redisearch does: it answers
// an unordered comparison as though the operands were equal (== and <= and >=
// true, != and < and > false). Both engine versions agree on that, which is
// why the "filter num <op> nan" cases in HARD_NUM_FILTER_EXPRS were unaffected
// by the reference switch. (A NUMERIC field whose stored value is literally
// "nan" cannot be used to test it: both engines treat that as invalid data and
// drop the whole key from the index before any query can observe it.)
static bool EitherNil(const Value& l, const Value& r) {
  return l.IsNil() || r.IsNil();
}

// True when one operand is a runtime number and the other is a string that is
// not one. Redisearch answers that pair as IEEE-unordered -- != is true and
// every other comparison is false -- rather than falling back to a byte-order
// comparison of the two, which is what Compare() would do.
//
// Only a bare numeric literal or a number-returning function (strlen, abs, ...)
// is a runtime number here. A NUMERIC-declared field is not: its value reaches
// the filter as the raw bytes, so `@a > @b` over two NUMERIC fields is a string
// comparison on both engines while `@a > 5` is numeric.
//
// This cannot be folded into Compare() as a kUNORDERED result. NaN produces
// kUNORDERED too, and there Redisearch answers as though the operands were
// equal (== true, != false) -- the opposite mapping, pinned by the
// "filter num <op> nan" compatibility cases.
static bool NumberVersusNonNumericString(const Value& l, const Value& r) {
  auto one_way = [](const Value& num, const Value& str) {
    return num.IsDouble() && str.IsString() && !str.AsDouble().has_value();
  };
  return one_way(l, r) || one_way(r, l);
}

Value FilterFuncEq(const Value& l, const Value& r) {
  if (EitherNil(l, r)) {
    return Value(false);
  }
  if (NumberVersusNonNumericString(l, r)) {
    return Value(false);
  }
  return Value(l == r);
}

Value FilterFuncNe(const Value& l, const Value& r) {
  if (EitherNil(l, r)) {
    return Value(false);
  }
  if (NumberVersusNonNumericString(l, r)) {
    return Value(true);
  }
  return Value(l != r);
}

Value FilterFuncLt(const Value& l, const Value& r) {
  if (EitherNil(l, r)) {
    return Value(false);
  }
  if (NumberVersusNonNumericString(l, r)) {
    return Value(false);
  }
  return Value(l < r);
}

Value FilterFuncLe(const Value& l, const Value& r) {
  if (EitherNil(l, r)) {
    return Value(false);
  }
  if (NumberVersusNonNumericString(l, r)) {
    return Value(false);
  }
  return Value(l <= r);
}

Value FilterFuncGt(const Value& l, const Value& r) {
  if (EitherNil(l, r)) {
    return Value(false);
  }
  if (NumberVersusNonNumericString(l, r)) {
    return Value(false);
  }
  return Value(l > r);
}

Value FilterFuncGe(const Value& l, const Value& r) {
  if (EitherNil(l, r)) {
    return Value(false);
  }
  if (NumberVersusNonNumericString(l, r)) {
    return Value(false);
  }
  return Value(l >= r);
}

// The type-specific comparisons, which the compiler picks when an operand's
// type decides how to compare: as numbers when either operand is a number,
// else as strings. Redisearch semantics, measured on Redis 8:
//
//  - Neither operand is converted to a string for a numeric comparison. A
//    string that does not convert to a number is an error for < <= > >=
//    ("Error converting string"), and answers == false and != true.
//  - A null -- lower() of a number -- orders below every other value and
//    equals another null.
//  - A missing field, or an expression that evaluated to nothing, keeps the
//    generic answers: false under FILTER, an unordered compare under APPLY.
//
// An array keeps the generic comparison: Redisearch compares only its first
// element, which is a known difference (known_differences.md).
static bool IsLt(Ordering o) { return o == Ordering::kLESS; }
static bool IsLe(Ordering o) { return o != Ordering::kGREATER; }
static bool IsEq(Ordering o) {
  return o == Ordering::kEQUAL || o == Ordering::kUNORDERED;
}
static bool IsNe(Ordering o) {
  return o == Ordering::kLESS || o == Ordering::kGREATER;
}
static bool IsGt(Ordering o) { return o == Ordering::kGREATER; }
static bool IsGe(Ordering o) { return o != Ordering::kLESS; }

// The answer to a numeric comparison with an operand that is not a number.
enum class Mismatch { kError, kFalse, kTrue };

std::optional<Ordering> CompareNulls(const Value& l, const Value& r) {
  if (l.IsNull() && r.IsNull()) {
    return Ordering::kEQUAL;
  }
  if (l.IsNull()) {
    return Ordering::kLESS;
  }
  if (r.IsNull()) {
    return Ordering::kGREATER;
  }
  return std::nullopt;
}

template <bool filter, bool numeric, bool (*holds)(Ordering), Mismatch mismatch>
static Value TypedCompare(const Value& l, const Value& r) {
  const bool l_nothing = l.IsNil() && !l.IsNull();
  const bool r_nothing = r.IsNil() && !r.IsNull();
  if (l_nothing || r_nothing) {
    if (filter) {
      return Value(false);
    }
    return Value(holds(l_nothing && r_nothing ? Ordering::kEQUAL
                                              : Ordering::kUNORDERED));
  }
  if (auto ordering = CompareNulls(l, r)) {
    return Value(holds(*ordering));
  }
  if (!numeric) {
    return Value(holds(CompareStrings(*l.AsStringView(), *r.AsStringView())));
  }
  if (l.IsArray() || r.IsArray()) {
    return Value(holds(Compare(l, r)));
  }
  auto ld = l.AsDouble();
  auto rd = r.AsDouble();
  if (!ld || !rd) {
    switch (mismatch) {
      case Mismatch::kError:
        return Value::Error("Error converting string");
      case Mismatch::kFalse:
        return Value(false);
      case Mismatch::kTrue:
        return Value(true);
    }
  }
  return Value(holds(CompareDoubles(*ld, *rd)));
}

#define TYPED_COMPARISONS(prefix, filter, kind, numeric)                \
  Value prefix##kind##Lt(const Value& l, const Value& r) {              \
    return TypedCompare<filter, numeric, IsLt, Mismatch::kError>(l, r); \
  }                                                                     \
  Value prefix##kind##Le(const Value& l, const Value& r) {              \
    return TypedCompare<filter, numeric, IsLe, Mismatch::kError>(l, r); \
  }                                                                     \
  Value prefix##kind##Eq(const Value& l, const Value& r) {              \
    return TypedCompare<filter, numeric, IsEq, Mismatch::kFalse>(l, r); \
  }                                                                     \
  Value prefix##kind##Ne(const Value& l, const Value& r) {              \
    return TypedCompare<filter, numeric, IsNe, Mismatch::kTrue>(l, r);  \
  }                                                                     \
  Value prefix##kind##Gt(const Value& l, const Value& r) {              \
    return TypedCompare<filter, numeric, IsGt, Mismatch::kError>(l, r); \
  }                                                                     \
  Value prefix##kind##Ge(const Value& l, const Value& r) {              \
    return TypedCompare<filter, numeric, IsGe, Mismatch::kError>(l, r); \
  }

TYPED_COMPARISONS(Func, false, Num, true)
TYPED_COMPARISONS(Func, false, Str, false)
TYPED_COMPARISONS(FilterFunc, true, Num, true)
TYPED_COMPARISONS(FilterFunc, true, Str, false)

#undef TYPED_COMPARISONS

Value FuncLor(const Value& l, const Value& r) {
  DBG << "FuncLor: " << l << " || " << r << "\n";
  auto lv = l.AsBool();
  auto rv = r.AsBool();
  if (lv && rv) {
    return Value(lv.value() || rv.value());
  } else {
    return Value(Value::Nil("lor requires booleans"));
  }
}

Value FuncLand(const Value& l, const Value& r) {
  DBG << "FuncLand: " << l << " && " << r << "\n";
  auto lv = l.AsBool();
  auto rv = r.AsBool();
  if (lv && rv) {
    DBG << "FuncLand -> " << lv.value() << " && " << rv.value() << " -> "
        << Value(lv.value() && rv.value()) << "\n";
    return Value(lv.value() && rv.value());
  } else {
    return Value(Value::Nil("land requires booleans"));
  }
}

// Shared "AsDouble failed" return path for unary numeric functions.
// Pre-1.2.1 path: always returns Nil. 1.2.1 fix: returns NaN for inputs
// that aren't Nil (typically a non-numeric string like "a"), matching
// Redisearch's NaN-on-coercion-failure semantics. Nil-typed inputs still
// propagate as Nil regardless of emulate-release, so layered expressions
// like `abs(@missing_field)` keep clean Nil propagation.
static Value NumericUnaryNil(const Value& o, const char* fname) {
  if (o.IsNil()) {
    return Value(Value::Nil(fname));
  }
  return VALKEY_SEARCH_COMPATIBILITY_FIX(
      1, 2, 1, "numeric_unary_nan_on_unparsable",
      [&] { return Value(std::nan("")); },        // new: NaN propagation
      [&] { return Value(Value::Nil(fname)); });  // legacy: Nil
}

Value FuncFloor(const Value& o) {
  auto d = o.AsDouble();
  if (!d) {
    return NumericUnaryNil(o, "floor couldn't convert to a double");
  }
  return Value(std::floor(*d));
}

Value FuncCeil(const Value& o) {
  auto d = o.AsDouble();
  if (!d) {
    return NumericUnaryNil(o, "ceil couldn't convert to a double");
  }
  return Value(std::ceil(*d));
}

Value FuncAbs(const Value& o) {
  auto d = o.AsDouble();
  if (!d) {
    return NumericUnaryNil(o, "abs couldn't convert to a double");
  }
  return Value(std::abs(*d));
}

Value FuncLog(const Value& o) {
  auto d = o.AsDouble();
  if (!d) {
    return NumericUnaryNil(o, "log couldn't convert to a double");
  }
  return Value(std::log(*d));
}

Value FuncLog2(const Value& o) {
  auto d = o.AsDouble();
  if (!d) {
    return NumericUnaryNil(o, "log2 couldn't convert to a double");
  }
  return Value(std::log2(*d));
}

Value FuncExp(const Value& o) {
  auto d = o.AsDouble();
  if (!d) {
    return NumericUnaryNil(o, "exp couldn't convert to a double");
  }
  return Value(std::exp(*d));
}

Value FuncSqrt(const Value& o) {
  auto d = o.AsDouble();
  if (!d) {
    return NumericUnaryNil(o, "sqrt couldn't convert to a double");
  }
  return Value(std::sqrt(*d));
}

Value FuncStrlen(const Value& o) {
  if (o.IsNil()) {
    return Value(Value::Nil("strlen of nil"));
  }
  if (o.IsArray()) {
    return ApplyToElements(o.GetArray(), FuncStrlen);
  }
  auto os = o.AsStringView();
  if (!os) {
    return Value(Value::Nil("strlen: operand has no string representation"));
  }
  return Value(double(os->size()));
}

Value FuncStartswith(const Value& l, const Value& r) {
  bool l_is_vec = l.IsArray();
  bool r_is_vec = r.IsArray();

  // Case 1: Left is vector, right is scalar (broadcast)
  if (l_is_vec && !r_is_vec) {
    return ApplyWithScalar(l.GetArray(), r, FuncStartswith, false);
  }

  // Case 2: Left is scalar, right is vector (broadcast)
  if (!l_is_vec && r_is_vec) {
    return ApplyWithScalar(r.GetArray(), l, FuncStartswith, true);
  }

  // Case 3: Both are vectors (element-wise)
  if (l_is_vec && r_is_vec) {
    return ApplyElementWise(l.GetArray(), r.GetArray(), FuncStartswith);
  }

  // Case 4: Both scalars (existing behavior)
  if (l.IsNil() || r.IsNil()) {
    return Value(Value::Nil("startswith with nil"));
  }
  auto ls = l.AsStringView();
  auto rs = r.AsStringView();
  if (!ls || !rs) {
    return Value(
        Value::Nil("startswith: operand has no string representation"));
  }
  if (rs->size() > ls->size()) {
    return Value(false);
  } else {
    return Value(ls->substr(0, rs->size()) == *rs);
  }
}

Value FuncContains(const Value& l, const Value& r) {
  bool l_is_vec = l.IsArray();
  bool r_is_vec = r.IsArray();

  // Case 1: Left is vector, right is scalar (broadcast)
  if (l_is_vec && !r_is_vec) {
    return ApplyWithScalar(l.GetArray(), r, FuncContains, false);
  }

  // Case 2: Left is scalar, right is vector (broadcast)
  if (!l_is_vec && r_is_vec) {
    return ApplyWithScalar(r.GetArray(), l, FuncContains, true);
  }

  // Case 3: Both are vectors (element-wise)
  if (l_is_vec && r_is_vec) {
    return ApplyElementWise(l.GetArray(), r.GetArray(), FuncContains);
  }

  // Case 4: Both scalars (existing behavior)
  if (l.IsNil() || r.IsNil()) {
    return Value(Value::Nil("contains with nil"));
  }
  auto ls = l.AsStringView();
  auto rs = r.AsStringView();
  if (!ls || !rs) {
    return Value(Value::Nil("contains: operand has no string representation"));
  }
  size_t count = 0;
  size_t pos = 0;
  if (rs->size() == 0) {
    return Value(double(ls->size() + 1));
  } else {
    while ((pos = ls->find(*rs, pos)) != std::string::npos) {
      count++;
      pos += rs->size();
    }
    return Value(double(count));
  }
}

Value FuncSubstr(const Value& l, const Value& m, const Value& r) {
  if (l.IsNil()) {
    return Value(Value::Nil("substr of nil"));
  }
  if (l.IsArray() || m.IsArray() || r.IsArray()) {
    return Value(Value::Nil("SUBSTR does not accept lists as parameters"));
  }
  auto ls = l.AsStringView();
  auto offset_p = m.AsInteger();
  auto length_p = r.AsInteger();
  if (!ls) {
    return Value(Value::Nil("substr: source has no string representation"));
  }
  if (offset_p && length_p) {
    int64_t offset = *offset_p >= 0 ? *offset_p : *offset_p + ls->size();
    if (offset > static_cast<int64_t>(ls->size()) || offset < 0 ||
        *length_p == 0) {
      return Value("");
    } else {
      if (*length_p >= 0) {
        return Value(std::string(ls->substr(offset, *length_p)));
      } else {
        int64_t len = (ls->size() - offset) + *length_p;
        if (len < 0) {
          return Value("");
        } else {
          return Value(std::string(ls->substr(offset, len)));
        }
      }
    }
  } else {
    return Value(Value::Nil("substr requires numbers for offset and length"));
  }
}

// Versions of the string functions that, like Redisearch, never turn a number
// into a string: a number where a string belongs is an error that fails the
// query, except that lower() and upper() answer null. substr() also rejects a
// string where its offset and length belong.
static bool IsNumber(const Value& v) { return v.IsDouble() || v.IsBool(); }

static Value NotA(const char* expected, size_t index, const char* fname) {
  return Value::Error(absl::StrCat("Invalid type for argument ", index,
                                   " in function '", fname, "': expected ",
                                   expected));
}

Value FuncStrlenTyped(const Value& o) {
  return IsNumber(o) ? NotA("a string", 0, "strlen") : FuncStrlen(o);
}

Value FuncStartswithTyped(const Value& l, const Value& r) {
  if (IsNumber(l)) {
    return NotA("a string", 0, "startswith");
  }
  if (IsNumber(r)) {
    return NotA("a string", 1, "startswith");
  }
  return FuncStartswith(l, r);
}

Value FuncContainsTyped(const Value& l, const Value& r) {
  if (IsNumber(l)) {
    return NotA("a string", 0, "contains");
  }
  if (IsNumber(r)) {
    return NotA("a string", 1, "contains");
  }
  return FuncContains(l, r);
}

Value FuncSubstrTyped(const Value& l, const Value& m, const Value& r) {
  if (IsNumber(l)) {
    return NotA("a string", 0, "substr");
  }
  if (m.IsString()) {
    return NotA("a number", 1, "substr");
  }
  if (r.IsString()) {
    return NotA("a number", 2, "substr");
  }
  return FuncSubstr(l, m, r);
}

Value FuncLowerTyped(const Value& o) {
  return IsNumber(o) ? Value::Null() : FuncLower(o);
}

Value FuncUpperTyped(const Value& o) {
  return IsNumber(o) ? Value::Null() : FuncUpper(o);
}

Value FuncLower(const Value& o) {
  // 1.2.1 fix: refuse non-string inputs (matches Redisearch — lower(0) → Nil).
  // Pre-1.2.1: passed numeric/bool through via AsStringView, returning
  // their string form unchanged.
  if (!o.IsString() && VALKEY_SEARCH_COMPATIBILITY_FIX(
                           1, 2, 1, "lower_non_string_to_nil",
                           [] { return true; }, [] { return false; })) {
    return Value(Value::Nil("lower: operand is not a string"));
  }
  auto os = o.AsStringView();
  if (!os) {
    return Value(Value::Nil("lower: operand has no string representation"));
  }
  // Maps ASCII bytes only. Other bytes, valid UTF-8 or not, are copied as-is.
  return Value(absl::AsciiStrToLower(*os));
}

Value FuncUpper(const Value& o) {
  // See FuncLower above for rationale.
  if (!o.IsString() && VALKEY_SEARCH_COMPATIBILITY_FIX(
                           1, 2, 1, "upper_non_string_to_nil",
                           [] { return true; }, [] { return false; })) {
    return Value(Value::Nil("upper: operand is not a string"));
  }
  auto os = o.AsStringView();
  if (!os) {
    return Value(Value::Nil("upper: operand has no string representation"));
  }
  return Value(absl::AsciiStrToUpper(*os));
}

// 1.2.1 fix shared by all date functions: pre-epoch (negative) timestamps
// return Nil instead of computing a (negative) calendar value. Returns true
// when the new (Nil) behavior should be taken; false to fall through to the
// legacy path. Single counter for all date functions.
static bool DateNegativeTsReturnsNil() {
  return VALKEY_SEARCH_COMPATIBILITY_FIX(
      1, 2, 1, "date_fn_negative_ts_to_nil", [] { return true; },
      [] { return false; });
}

Value FuncConcat(const absl::InlinedVector<Value, 4>& values) {
  for (auto& v : values) {
    if (v.IsNil()) {
      return Value(Value::Nil("concat with nil"));
    }
  }
  std::string result;
  for (auto& v : values) {
    auto s = v.AsStringView();
    if (!s) {
      return Value(Value::Nil("concat: operand has no string representation"));
    }
    result.append(*s);
  }
  return Value(std::move(result));
}

// Converts a timestamp to UTC calendar time. Returns false when the timestamp
// can't be represented: NaN, out of range for time_t, or with a year that
// doesn't fit in an int. In the last case gmtime_r fails without filling in
// all the fields, so the contents of `tm` must not be used.
static bool TimestampToTm(double timestamp, struct ::tm& tm) {
  // The minimum is a power of two, so it converts to double exactly.
  constexpr double kMin =
      static_cast<double>(std::numeric_limits<time_t>::min());
  if (!(timestamp >= kMin && timestamp < -kMin)) {
    return false;
  }
  time_t time = static_cast<time_t>(timestamp);
  return ::gmtime_r(&time, &tm) != nullptr;
}

// Macro for the date-component extractors that still depend on gmtime_r.
// Guards: timestamp must be a finite number. The negative-timestamp guard
// is the 1.2.1 fix (gated via DateNegativeTsReturnsNil); the finite guard
// is always-on UB hardening — restoring it under emulate-release would
// re-introduce UB at the (time_t) cast / gmtime_r partial-write on
// overflow.
#define TIME_FUNCTION(funcname, field, adjustment)               \
  Value funcname(const Value& timestamp) {                       \
    auto ts = timestamp.AsDouble();                              \
    if (!ts) {                                                   \
      return Value(Value::Nil("timestamp not a number"));        \
    }                                                            \
    if (std::isnan(*ts) || std::isinf(*ts)) {                    \
      return Value(Value::Nil("timestamp is not finite"));       \
    }                                                            \
    if (*ts < 0 && DateNegativeTsReturnsNil()) {                 \
      return Value(Value::Nil("timestamp is before the epoch")); \
    }                                                            \
    struct ::tm tm = {};                                         \
    if (!TimestampToTm(*ts, tm)) {                               \
      return Value(Value::Nil("timestamp is out of range"));     \
    }                                                            \
    return Value(double(tm.field + (adjustment)));               \
  }

TIME_FUNCTION(FuncDayofmonth, tm_mday, 0)
TIME_FUNCTION(FuncDayofyear, tm_yday, 0)
TIME_FUNCTION(FuncMonthofyear, tm_mon, 0)
TIME_FUNCTION(FuncYear, tm_year, 1900)

// Pure-arithmetic dayofweek: avoids gmtime_r entirely. Jan 1 1970 (ts=0)
// was a Thursday — POSIX day index 4 (0=Sun..6=Sat).
Value FuncDayofweek(const Value& o) {
  auto tsd = o.AsDouble();
  if (!tsd) {
    return Value(Value::Nil("dayofweek: timestamp not a number"));
  }
  // Always-on UB hardening: pure-arithmetic implementation propagates
  // NaN/inf into UB at the int64 cast below, so refuse them here.
  if (std::isnan(*tsd) || std::isinf(*tsd)) {
    return Value(Value::Nil("dayofweek: timestamp is not finite"));
  }
  // 1.2.1 fix: pre-epoch → Nil.
  if (*tsd < 0 && DateNegativeTsReturnsNil()) {
    return Value(Value::Nil("dayofweek: timestamp is before the epoch"));
  }
  int64_t days = static_cast<int64_t>(std::floor(*tsd / 86400.0));
  // Floored modulo: works correctly even when the < 0 guard is relaxed.
  int64_t r = ((days + 4) % 7 + 7) % 7;
  return Value(double(r));
}

Value FuncTimefmt(const Value& ts, const Value& fmt) {
  auto timestampd = ts.AsDouble();
  if (!timestampd) {
    return Value(Value::Nil("timefmt: timestamp was not a number"));
  }
  if (std::isinf(*timestampd)) {
    return Value(Value::Nil("timefmt: timestamp is not finite"));
  }
  // Note: unlike the component extractors (month/day/hour/…), timefmt
  // happily formats pre-epoch (negative) timestamps to match Redisearch.
  auto fmtstr = fmt.AsStringView();
  if (!fmtstr) {
    return Value(Value::Nil("timefmt: format has no string representation"));
  }
  // A format whose first byte is NUL is empty as far as strftime is concerned:
  // it takes a NUL-terminated C string, so the value is truncated to nothing.
  // A raw vector blob reaches here that way. Treat it as the empty format
  // rather than letting it fall through to the loop below, which cannot tell
  // "produced no output" from "buffer too small" and would grow forever.
  if (fmtstr->empty() || (*fmtstr)[0] == 0) {
    // 1.2.1 fix: empty format → Nil (matches Redisearch).
    // Pre-1.2.1: returned an empty string as a fast-path.
    return VALKEY_SEARCH_COMPATIBILITY_FIX(
        1, 2, 1, "timefmt_empty_format_to_nil",
        [] { return Value(Value::Nil("timefmt: empty format string")); },
        [] { return Value(""); });
  }
  // strftime needs a NUL-terminated format string. AsStringView() may return
  // a view into storage that isn't NUL-terminated (e.g. a substring), so copy.
  std::string fmt_z(*fmtstr);
  struct tm tm = {};
  if (!TimestampToTm(*timestampd, tm)) {
    return Value(Value::Nil("timefmt: timestamp is out of range"));
  }

  // strftime() returns 0 both when the buffer is too small and when the format
  // legitimately produces no output, and the two are indistinguishable. The
  // guard above rules out the reachable case, but any other zero-output format
  // would still send an unbounded doubling loop into an OOM kill. Cap the
  // growth and report no output instead.
  static constexpr size_t kMaxTimefmtResult = 1 << 20;
  std::string result;
  result.resize(100);
  size_t result_bytes = 0;
  while ((result_bytes = strftime(result.data(), result.size(), fmt_z.c_str(),
                                  &tm)) == 0) {
    if (result.size() >= kMaxTimefmtResult) {
      return Value(Value::Nil("timefmt: format produced no output"));
    }
    result.resize(result.size() * 2);
  }
  result.resize(result_bytes);
  return Value(std::move(result));
}

Value FuncParsetime(const Value& str, const Value& fmt) {
  auto timestr = str.AsString();  // Ensure 0 terminated
  auto fmtstr = fmt.AsString();
  if (!timestr || !fmtstr) {
    return Value(Value::Nil("parsetime: operand has no string representation"));
  }
  // Zero-init is always-on: reverting it would restore an uninitialized-tm
  // read (UB). Without zero-init the result was nondeterministic, so no
  // user could have depended on it.
  struct tm tm = {};
  char* res = ::strptime(timestr->data(), fmtstr->data(), &tm);
  if (res == nullptr) {
    // 1.2.1 fix: strptime returning NULL → Nil (matches Redisearch).
    // Pre-1.2.1: ignored the NULL return and fed the zeroed tm to mktime,
    // producing a constant -2209075200 (Dec 31 1899 UTC). That happened to
    // line up with how Redisearch handles _successful_ no-op parses, but
    // differs for failed parses.
    if (VALKEY_SEARCH_COMPATIBILITY_FIX(
            1, 2, 1, "parsetime_format_mismatch_to_nil", [] { return true; },
            [] { return false; })) {
      return Value(Value::Nil("parsetime: format mismatch"));
    }
  }
  tm.tm_isdst = -1;  // Don't try to figure out DST, just use UTC
  return Value(double(::mktime(&tm)));
}

// Month-rounding: still needs gmtime_r/mktime because month boundaries
// are not a fixed period (28/29/30/31 days). The finite guard is always-on
// UB hardening; the negative-ts guard is the 1.2.1 fix.
Value FuncMonth(const Value& o) {
  auto tsd = o.AsDouble();
  if (!tsd) {
    return Value(Value::Nil("month: timestamp not a number"));
  }
  if (std::isnan(*tsd) || std::isinf(*tsd)) {
    return Value(Value::Nil("month: timestamp is not finite"));
  }
  if (*tsd < 0 && DateNegativeTsReturnsNil()) {
    return Value(Value::Nil("month: timestamp is before the epoch"));
  }
  struct tm tm = {};
  if (!TimestampToTm(*tsd, tm)) {
    return Value(Value::Nil("month: timestamp is out of range"));
  }
  tm.tm_sec = 0;
  tm.tm_min = 0;
  tm.tm_hour = 0;
  // 1.2.1 fix: tm_mday=1 (first day of the month, matches Redisearch).
  // Pre-1.2.1: tm_mday=0 which mktime rolls back to the last day of the
  // previous month — off by 86400 seconds.
  tm.tm_mday = VALKEY_SEARCH_COMPATIBILITY_FIX(
      1, 2, 1, "month_mday_off_by_one",
      [] { return 1; },   // new: first of the month
      [] { return 0; });  // legacy: rolled back one day
  return Value(double(::mktime(&tm)));
}

// Fixed-period rounding: pure arithmetic, no gmtime_r/mktime, no UB on
// non-finite inputs. Matches Redisearch's arithmetic-style implementation
// (which is why minute(+inf) returns NaN there).
//
// `notnum`, `notfinite`, `negative` are static-storage string literals
// supplied by each caller — Value::Nil holds a non-owning const char*.
static Value RoundToPeriod(const Value& o, double period, const char* notnum,
                           const char* notfinite, const char* negative) {
  auto tsd = o.AsDouble();
  if (!tsd) {
    return Value(Value::Nil(notnum));
  }
  if (std::isnan(*tsd) || std::isinf(*tsd)) {
    return Value(Value::Nil(notfinite));
  }
  // 1.2.1 fix: pre-epoch → Nil.
  if (*tsd < 0 && DateNegativeTsReturnsNil()) {
    return Value(Value::Nil(negative));
  }
  // floor (not trunc) so negative timestamps still round correctly when
  // the < 0 guard is relaxed under emulate-release < 1.2.1.
  return Value(std::floor(*tsd / period) * period);
}

Value FuncDay(const Value& o) {
  return RoundToPeriod(o, 86400.0, "day: timestamp not a number",
                       "day: timestamp is not finite",
                       "day: timestamp is before the epoch");
}
Value FuncHour(const Value& o) {
  return RoundToPeriod(o, 3600.0, "hour: timestamp not a number",
                       "hour: timestamp is not finite",
                       "hour: timestamp is before the epoch");
}
Value FuncMinute(const Value& o) {
  return RoundToPeriod(o, 60.0, "minute: timestamp not a number",
                       "minute: timestamp is not finite",
                       "minute: timestamp is before the epoch");
}

// Vector-specific functions

Value FuncArrayLen(const Value& vec) {
  if (!vec.IsArray()) {
    return Value(Value::Nil("vectorlen: operand is not a vector"));
  }
  return Value(static_cast<double>(vec.ArraySize()));
}

Value FuncArrayAt(const Value& vec, const Value& index) {
  if (!vec.IsArray()) {
    return Value(Value::Nil("vectorat: first operand is not a vector"));
  }

  auto idx = index.AsInteger();
  if (!idx) {
    return Value(Value::Nil("vectorat: index is not an integer"));
  }

  size_t vec_size = vec.ArraySize();
  if (*idx < 0 || static_cast<size_t>(*idx) >= vec_size) {
    return Value(Value::Nil(MakeIndexOutOfBoundsError(*idx, vec_size)));
  }

  return vec.GetArrayElement(static_cast<size_t>(*idx));
}

Value FuncIsArray(const Value& val) { return Value(val.IsArray()); }

Value FuncFlatten(const Value& vec, const Value& depth) {
  if (!vec.IsArray()) {
    return Value(Value::Nil("flatten: first operand is not a vector"));
  }

  auto depth_int = depth.AsInteger();
  if (!depth_int) {
    return Value(Value::Nil("flatten: depth is not an integer"));
  }

  if (*depth_int <= 0) {
    return vec;
  }

  auto result = std::make_shared<std::vector<Value>>();
  auto input_vec = vec.GetArray();

  for (const auto& elem : *input_vec) {
    if (elem.IsArray() && *depth_int > 0) {
      // Recursively flatten nested vectors
      Value flattened =
          FuncFlatten(elem, Value(static_cast<double>(*depth_int - 1)));
      if (flattened.IsNil()) {
        return flattened;  // Propagate error
      }
      auto flattened_vec = flattened.GetArray();
      result->insert(result->end(), flattened_vec->begin(),
                     flattened_vec->end());
    } else {
      result->push_back(elem);
    }
  }

  return Value(result);
}

Value DeserializeValueFromResp(ValkeyModuleCallReply* reply) {
  if (reply == nullptr) {
    return Value(Value::Nil("null reply"));
  }

  int reply_type = ValkeyModule_CallReplyType(reply);

  switch (reply_type) {
    case VALKEYMODULE_REPLY_NULL: {
      return Value(Value::Nil("null"));
    }

    case VALKEYMODULE_REPLY_INTEGER: {
      long long val = ValkeyModule_CallReplyInteger(reply);
      return Value(static_cast<double>(val));
    }

    case VALKEYMODULE_REPLY_STRING: {
      size_t len;
      const char* str = ValkeyModule_CallReplyStringPtr(reply, &len);
      if (str == nullptr) {
        return Value(Value::Nil("invalid string"));
      }
      return Value(std::string(str, len));
    }

    case VALKEYMODULE_REPLY_ARRAY: {
      size_t array_len = ValkeyModule_CallReplyLength(reply);
      auto vec = std::make_shared<std::vector<Value>>();
      vec->reserve(array_len);

      for (size_t i = 0; i < array_len; ++i) {
        ValkeyModuleCallReply* elem =
            ValkeyModule_CallReplyArrayElement(reply, i);
        vec->push_back(DeserializeValueFromResp(elem));
      }

      return Value(vec);
    }

    case VALKEYMODULE_REPLY_ERROR: {
      size_t len;
      const char* err = ValkeyModule_CallReplyStringPtr(reply, &len);
      if (err == nullptr) {
        return Value(Value::Nil("error"));
      }
      return Value(Value::Nil(err));
    }

    default: {
      return Value(Value::Nil("unsupported reply type"));
    }
  }
}

}  // namespace expr
}  // namespace valkey_search
