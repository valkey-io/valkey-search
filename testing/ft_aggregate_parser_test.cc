/*
 * Copyright Valkey Contributors.
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 */

#include "src/commands/ft_aggregate_parser.h"

#include <cstdlib>
#include <iostream>
#include <limits>
#include <map>
#include <string>
#include <vector>

#include "absl/strings/str_cat.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_flat.h"
#include "src/query/predicate.h"
#include "src/valkey_search_options.h"
#include "testing/common.h"
#include "vmsdk/src/testing_infra/utils.h"
#include "vmsdk/src/type_conversions.h"

namespace {
bool IsVerbose() {
  static const bool enabled = (std::getenv("TEST_VERBOSE") != nullptr);
  return enabled;
}
}  // namespace

std::ostream &operator<<(std::ostream &os, ValkeyModuleString *s) {
  return os << "S=" << *(std::string *)s;
}

namespace valkey_search {
namespace aggregate {

struct FakeIndexInterface : public IndexInterface {
  std::map<std::string, indexes::IndexerType> fields_;
  absl::StatusOr<indexes::IndexerType> GetFieldType(
      absl::string_view fld_name) const override {
    std::string field_name(fld_name);
    if (IsVerbose()) {
      std::cout << "Fake make reference " << field_name << "\n";
    }
    auto itr = fields_.find(field_name);
    if (itr == fields_.end()) {
      return absl::NotFoundError(
          absl::StrCat("Unknown field ", fld_name, " in index."));
    } else {
      return itr->second;
    }
  }
  absl::StatusOr<std::string> GetIdentifier(
      absl::string_view alias) const override {
    if (IsVerbose()) {
      std::cout << "Fake get identifier for " << alias << "\n";
    }
    VMSDK_ASSIGN_OR_RETURN([[maybe_unused]] auto type, GetFieldType(alias));
    return std::string(alias);
  }
  absl::StatusOr<std::string> GetAlias(
      absl::string_view identifier) const override {
    if (IsVerbose()) {
      std::cout << "Fake get alias for " << identifier << "\n";
    }
    auto itr = fields_.find(std::string(identifier));
    if (itr == fields_.end()) {
      return absl::NotFoundError(
          absl::StrCat("Unknown identifier ", identifier, " in index."));
    } else {
      return itr->first;
    }
  }
};

struct AggregateTest : public vmsdk::ValkeyTest {
  void SetUp() override {
    fake_index.fields_ = {
        {"n1", indexes::IndexerType::kNumeric},
        {"n2", indexes::IndexerType::kNumeric},
    };
    vmsdk::ValkeyTest::SetUp();
  }
  void TearDown() override { vmsdk::ValkeyTest::TearDown(); }
  FakeIndexInterface fake_index;
};

static struct TimeoutTestValue {
  std::string text_;
  std::optional<size_t> value_;
} TimeoutCases[]{{"", query::kTimeoutMS},
                 {"TIMEOUT", std::nullopt},
                 {"TimeOut 1", 1},
                 {"Timeout 0", 0},
                 {"Timeout 60000", 60000},
                 {"Timeout 60001", 60001},
                 {"Timeout fred", std::nullopt}};

static struct DialectTestValue {
  std::string text_;
  std::optional<size_t> value_;
} DialectCases[]{{"", query::kDialect},
                 {"DIALecT", std::nullopt},
                 {"Dialect 0", 0},
                 {"Dialect 1", 1},
                 {"Dialect 2", 2},
                 {"Dialect 3", 3},
                 {"Dialect 4", 4},
                 {"Dialect 5", 5},
                 {"Dialect fred", std::nullopt}};

static struct LoadsTestValue {
  std::string text_;
  std::optional<std::vector<std::string>> value_;
} LoadCases[]{
    {"", std::vector<std::string>{}},
    {"load *", std::vector<std::string>{"*"}},
    {"LOAD 55", std::nullopt},
    {"LOAD 0", std::vector<std::string>{}},
    {"LOAD 1 x", std::vector<std::string>{"x"}},
    {"LOAD 2 x", std::nullopt},
    {"LOAD 2 x y", std::vector<std::string>{"x", "y"}},
};

static struct InorderTestValue {
  std::string text_;
  bool value_;
} InorderCases[]{{"", false}, {"INORDER", true}};

static struct SlopTestValue {
  std::string text_;
  std::optional<size_t> value_;
} SlopCases[]{{"", std::nullopt}, {"SLOP", std::nullopt},
              {"SLOP 0", 0},      {"SLOP 1", 1},
              {"SLOP 10", 10},    {"SLOP fred", std::nullopt}};

static struct VerbatimTestValue {
  std::string text_;
  bool value_;
} VerbatimCases[]{{"", false}, {"VERBATIM", true}};

static void DoPrefaceTestCase(FakeIndexInterface *fake_index, std::string test,
                              TimeoutTestValue timeout_test,
                              DialectTestValue dialect_test,
                              LoadsTestValue loads_test,
                              InorderTestValue inorder_test,
                              SlopTestValue slop_test,
                              VerbatimTestValue verbatim_test) {
  if (IsVerbose()) {
    std::cerr << "Running test: '" << test << "'\n";
  }
  auto argv = vmsdk::ToValkeyStringVector(test);
  vmsdk::ArgsIterator itr(argv.data(), argv.size());

  AggregateParameters params(0);
  params.timeout_ms = query::kTimeoutMS;
  params.parse_vars_.index_interface_ = fake_index;

  auto parser = CreateAggregateParser();

  auto result = parser.Parse(params, itr);
  if (timeout_test.value_ && dialect_test.value_ && loads_test.value_ &&
      slop_test.value_) {
    EXPECT_TRUE(result.ok()) << " Status: " << result;
    EXPECT_EQ(params.timeout_ms, *timeout_test.value_);
    EXPECT_EQ(params.dialect, *dialect_test.value_);
    EXPECT_TRUE(loads_test.value_);
    if (loads_test.value_ == std::vector<std::string>{"*"}) {
      EXPECT_TRUE(params.loadall_);
      EXPECT_TRUE(params.loads_.empty());
    } else {
      EXPECT_FALSE(params.loadall_);
      EXPECT_EQ(params.loads_.size(), loads_test.value_->size());
      for (auto i = 0; i < loads_test.value_->size(); ++i) {
        EXPECT_EQ(loads_test.value_->at(i), params.loads_[i].identifier);
        // No AS clause in these cases (and the rename gate is off by default),
        // so the output alias mirrors the identifier.
        EXPECT_EQ(params.loads_[i].alias, params.loads_[i].identifier);
      }
    }
    EXPECT_EQ(params.inorder, inorder_test.value_);
    EXPECT_EQ(params.slop, slop_test.value_);
    EXPECT_EQ(params.verbatim, verbatim_test.value_);
  } else {
    if (!timeout_test.value_) {
      EXPECT_EQ(params.timeout_ms, query::kTimeoutMS);
    }
    if (!dialect_test.value_) {
      EXPECT_EQ(params.dialect, query::kDialect);
    }
  }
  // Need to manually free the string vector
  for (auto arg : argv) {
    ValkeyModule_FreeString(nullptr, arg);
  }
}

TEST_F(AggregateTest, PrefaceParserTest) {
  for (const auto &timeout_test : TimeoutCases) {
    for (const auto &dialect_test : DialectCases) {
      for (const auto &loads_test : LoadCases) {
        for (const auto &inorder_test : InorderCases) {
          for (const auto &slop_test : SlopCases) {
            for (const auto &verbatim_test : VerbatimCases) {
              std::string test = timeout_test.text_ + " " + dialect_test.text_ +
                                 " " + loads_test.text_ + " " +
                                 inorder_test.text_ + " " + slop_test.text_ +
                                 " " + verbatim_test.text_;
              DoPrefaceTestCase(&fake_index, test, timeout_test, dialect_test,
                                loads_test, inorder_test, slop_test,
                                verbatim_test);
            }
          }
        }
      }
    }
  }
}

TEST_F(AggregateTest, WithCursorParserTest) {
  struct CursorValue {
    int64_t count;
    int64_t max_idle_ms;
  };
  struct {
    std::string text;
    bool ok;
    std::optional<CursorValue> cursor;
    size_t stages;
  } test_cases[] = {
      {"LIMIT 0 5", true, std::nullopt, 1},
      {"WITHCURSOR", true, CursorValue{1000, 300000}, 0},
      {"withcursor count 5", true, CursorValue{5, 300000}, 0},
      {"WITHCURSOR MAXIDLE 10 COUNT 7", true, CursorValue{7, 10}, 0},
      {"WITHCURSOR COUNT 5 LIMIT 0 5", true, CursorValue{5, 300000}, 1},
      {"LIMIT 0 5 WITHCURSOR COUNT 5 SORTBY 1 @n1", true,
       CursorValue{5, 300000}, 2},
      {"WITHCURSOR COUNT 1 WITHCURSOR COUNT 3", true, CursorValue{3, 300000},
       0},
      {"WITHCURSOR COUNT 1 WITHCURSOR", true, CursorValue{1000, 300000}, 0},
      {"WITHCURSOR COUNT 100000", true, CursorValue{100000, 300000}, 0},
      {"WITHCURSOR COUNT", false, std::nullopt, 0},
      {"WITHCURSOR COUNT x", false, std::nullopt, 0},
      {"WITHCURSOR COUNT 0", false, std::nullopt, 0},
      {"WITHCURSOR COUNT -1", false, std::nullopt, 0},
      {"WITHCURSOR COUNT 100001", false, std::nullopt, 0},
      {"WITHCURSOR MAXIDLE", false, std::nullopt, 0},
      {"WITHCURSOR MAXIDLE 0", false, std::nullopt, 0},
  };
  for (auto &tc : test_cases) {
    auto argv = vmsdk::ToValkeyStringVector(tc.text);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());
    AggregateParameters params(0);
    params.parse_vars_.index_interface_ = &fake_index;
    auto result = CreateAggregateParser().Parse(params, itr);
    EXPECT_EQ(result.ok(), tc.ok) << tc.text << " Status: " << result;
    if (tc.ok) {
      ASSERT_EQ(params.cursor_options.has_value(), tc.cursor.has_value())
          << tc.text;
      if (tc.cursor) {
        EXPECT_EQ(params.cursor_options->count, tc.cursor->count) << tc.text;
        EXPECT_EQ(params.cursor_options->max_idle,
                  absl::Milliseconds(tc.cursor->max_idle_ms))
            << tc.text;
      }
      EXPECT_EQ(params.stages_.size(), tc.stages) << tc.text;
    }
    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
  }
}

TEST_F(AggregateTest, WithCursorMaxIdleConfigTest) {
  auto &max_idle = options::GetCursorMaxIdleMs();
  VMSDK_EXPECT_OK(max_idle.SetValue(100));
  for (auto [text, ok, expected_ms] : {std::tuple{"WITHCURSOR", true, 100},
                                       {"WITHCURSOR MAXIDLE 100", true, 100},
                                       {"WITHCURSOR MAXIDLE 101", false, 0}}) {
    auto argv = vmsdk::ToValkeyStringVector(text);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());
    AggregateParameters params(0);
    params.parse_vars_.index_interface_ = &fake_index;
    auto result = CreateAggregateParser().Parse(params, itr);
    EXPECT_EQ(result.ok(), ok) << text << " Status: " << result;
    if (ok) {
      EXPECT_EQ(params.cursor_options->max_idle,
                absl::Milliseconds(expected_ms));
    }
    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
  }
  VMSDK_EXPECT_OK(max_idle.SetValue(INT64_MAX));
}

struct TestStage {
  const char *stage_in_;
  const char *stage_out_;
  // Expected error message, checked when the stage is parsed on its own.
  absl::string_view error_;
};
static constexpr const char *kQuantileRangeError =
    "Error parsing value for the parameter `GROUPBY` - QUANTILE: quantile "
    "value must be between 0.0 and 1.0";
static constexpr const char *kQuantileLiteralError =
    "Error parsing value for the parameter `GROUPBY` - QUANTILE: quantile "
    "value must be a numeric literal";
static std::vector<TestStage> TestStages{
    {"bogus", nullptr},
    {"LiMiT", nullptr},
    {"LIMIT 10", nullptr},
    {"LIMIT fred", nullptr},
    {"LIMIT 0 10", "LIMIT: 0 10"},
    {"LIMIT 0 10 fred", nullptr},
    {"FiLTER", nullptr},
    {"FILTER fred", nullptr},
    {"FILTER @fred", nullptr},
    {"FILTER @n1 + @n2", nullptr},
    {"FILTER @n1", "FILTER: @n1"},
    // The dump shows the bound the clause itself parsed. ResolveSortByBounds
    // raises it afterwards from a neighbouring LIMIT, which is why a SORTBY
    // no longer truncates a wider page; what is printed here is the default
    // it starts from.
    {"SORtBY 1 @n1", "SORTBY: ASC:@n1 MAX:10"},
    {"SORTBY 2 @n1 ASC", "SORTBY: ASC:@n1 MAX:10"},
    {"SORTBY 2 @n1 DESC", "SORTBY: DESC:@n1 MAX:10"},
    {"SORTBY", nullptr},
    {"SORTBY 1", nullptr},
    {"SOrTBY 2 @n1", nullptr},
    {"SORTBY 1 @n1 MAX", nullptr},
    {"SORTBY 1 @n1 max 5", "SORTBY: ASC:@n1 MAX:5"},
    {"SOrTBY 2 @n1 max", nullptr},
    {"GrOUPBY 0", "GROUPBY"},
    {"GROUPBY 0 REDUCE COUNT 0 AS c", "GROUPBY COUNT() => c"},
    {"GROUPBY 0 @n1", nullptr},
    {"GROUPBY -1", nullptr},
    {"GROUPBY 1", nullptr},
    {"GROUPBY 1 fred", nullptr},
    {"GROUPBY 1 @n1", "GROUPBY @n1"},
    {"GROUPBY 1 @n1 REDUCE", nullptr},
    {"GROUPBY 1 @n1 REDUCE COUNT", nullptr},
    {"GROUPBY 1 @n1 REDUCE COUNT 0", "GROUPBY @n1 COUNT() => COUNT()"},
    {"GROUPBY 1 @n1 REDUCE COUNT 0 AS Y", "GROUPBY @n1 COUNT() => Y"},
    {"GROUPBY 1 @n1 REDUCE MIN 1 @n2 as Z", "GROUPBY @n1 MIN(@n2) => Z"},
    {"GROUPBY 1 @n1 REDUCE TOLIST 1 @n2",
     "GROUPBY @n1 TOLIST(@n2) => TOLIST(@n2)"},
    {"GROUPBY 1 @n1 REDUCE TOLIST 1 @n2 AS items",
     "GROUPBY @n1 TOLIST(@n2) => items"},
    {"GROUPBY 1 @n1 REDUCE TOLIST 0", nullptr},
    {"GROUPBY 1 @n1 REDUCE TOLIST 2 @n1 @n2", nullptr},
    {"GROUPBY 1 @n1 REDUCE QUANTILE", nullptr},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 0", nullptr,
     "Error parsing value for the parameter `GROUPBY` - incorrect number of "
     "arguments (0) to reducer QUANTILE"},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 1", nullptr},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 1 @n2", nullptr,
     "Error parsing value for the parameter `GROUPBY` - incorrect number of "
     "arguments (1) to reducer QUANTILE"},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2", nullptr},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 0.5",
     "GROUPBY @n1 QUANTILE(@n2,0.5) => QUANTILE(@n2,0.5)"},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 0.5 AS median",
     "GROUPBY @n1 QUANTILE(@n2,0.5) => median"},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 0.0 AS min",
     "GROUPBY @n1 QUANTILE(@n2,0.0) => min"},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 1.0 AS max",
     "GROUPBY @n1 QUANTILE(@n2,1.0) => max"},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 0.99 AS p99",
     "GROUPBY @n1 QUANTILE(@n2,0.99) => p99"},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 3 @n2 0.5 extra", nullptr,
     "Error parsing value for the parameter `GROUPBY` - incorrect number of "
     "arguments (3) to reducer QUANTILE"},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 -0.1", nullptr, kQuantileRangeError},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 1.1", nullptr, kQuantileRangeError},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 -10", nullptr, kQuantileRangeError},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 10", nullptr, kQuantileRangeError},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 nan", nullptr, kQuantileRangeError},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 inf", nullptr, kQuantileRangeError},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 -inf", nullptr, kQuantileRangeError},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 abc", nullptr, kQuantileLiteralError},
    {"GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 ''", nullptr, kQuantileLiteralError},
    {"GROUPBY 1 @n1 REDUCE COUNT_DISTINCTISH 1 @n2",
     "GROUPBY @n1 COUNT_DISTINCTISH(@n2) => COUNT_DISTINCTISH(@n2)"},
    {"GROUPBY 1 @n1 REDUCE COUNT_DISTINCTISH 0", nullptr},
    {"GROUPBY 1 @n1 REDUCE COUNT_DISTINCTISH 2 @n1 @n2", nullptr},
    {"apply", nullptr},
    {"apply x", nullptr},
    {"apply @n1", nullptr},
    {"apply @n1 xx", nullptr},
    {"APPLY @n1 as freddy", "APPLY: freddy := @n1"},
};

static void DoStageTest(FakeIndexInterface *fake_index,
                        std::vector<size_t> indexes) {
  std::string text;
  bool any_bad = false;
  for (auto ix : indexes) {
    text += " ";
    text += TestStages[ix].stage_in_;
    any_bad |= TestStages[ix].stage_out_ == nullptr;
  }
  if (IsVerbose()) {
    std::cout << "Doing case " << text << "\n";
  }
  auto argv = vmsdk::ToValkeyStringVector(text);
  vmsdk::ArgsIterator itr(argv.data(), argv.size());

  AggregateParameters params(0);
  params.timeout_ms = 0;
  params.parse_vars_.index_interface_ = fake_index;

  auto parser = CreateAggregateParser();
  auto result = parser.Parse(params, itr);
  if (any_bad) {
    if (IsVerbose()) {
      std::cout << "Failed status: " << result << "\n";
    }
    EXPECT_FALSE(result.ok());
    if (indexes.size() == 1 && !TestStages[indexes[0]].error_.empty()) {
      EXPECT_EQ(result.message(), TestStages[indexes[0]].error_) << text;
    }
  } else {
    EXPECT_TRUE(result.ok());
    EXPECT_EQ(params.stages_.size(), indexes.size());
    for (auto i = 0; i < std::min(params.stages_.size(), indexes.size()); ++i) {
      std::ostringstream os;
      params.stages_[i]->Dump(os);
      EXPECT_EQ(os.str(), TestStages[indexes[i]].stage_out_);
    }
  }
  // Need to manually free the string vector
  for (auto arg : argv) {
    ValkeyModule_FreeString(nullptr, arg);
  }
}

TEST_F(AggregateTest, StageParserTest) {
  for (size_t i = 0; i < TestStages.size(); ++i) {
    DoStageTest(&fake_index, std::vector<size_t>{i});
    for (size_t j = 0; j < TestStages.size(); ++j) {
      DoStageTest(&fake_index, std::vector<size_t>{i, j});
      // Sample 3-stage combinations across all stage positions
      size_t k = (i + j) % TestStages.size();
      DoStageTest(&fake_index, std::vector<size_t>{i, j, k});
    }
  }
}

// TestStages above covers the legacy auto-generated REDUCE name, which is what
// the default emulate-release selects. Both forms have to stay reachable; see
// COMPATIBILITY.md.
TEST_F(AggregateTest, DefaultReducerAliasFollowsEmulateRelease) {
  // Mixed-case field: the compatible form lowercases the args too, not just
  // the reducer name.
  fake_index.fields_["N3"] = indexes::IndexerType::kNumeric;
  auto dump = [&](absl::string_view stage) {
    auto argv = vmsdk::ToValkeyStringVector(stage);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());
    AggregateParameters params(0);
    params.timeout_ms = 0;
    params.parse_vars_.index_interface_ = &fake_index;
    auto parser = CreateAggregateParser();
    std::ostringstream os;
    if (parser.Parse(params, itr).ok() && !params.stages_.empty()) {
      params.stages_[0]->Dump(os);
    }
    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
    return os.str();
  };

  const auto saved = options::GetEmulateRelease().GetValue();
  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue({1, 2, 0}));
  EXPECT_EQ(dump("GROUPBY 1 @n1 REDUCE MIN 1 @n2"),
            "GROUPBY @n1 MIN(@n2) => MIN(@n2)");
  EXPECT_EQ(dump("GROUPBY 1 @n1 REDUCE QUANTILE 2 @n2 0.5"),
            "GROUPBY @n1 QUANTILE(@n2,0.5) => QUANTILE(@n2,0.5)");

  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue({1, 3, 0}));
  EXPECT_EQ(dump("GROUPBY 1 @n1 REDUCE COUNT 0"),
            "GROUPBY @n1 COUNT() => __generated_aliascount");
  EXPECT_EQ(dump("GROUPBY 1 @n1 REDUCE MAX 1 @N3"),
            "GROUPBY @n1 MAX(@N3) => __generated_aliasmaxn3");
  EXPECT_EQ(dump("GROUPBY 1 @n1 REDUCE QUANTILE 2 @N3 0.5"),
            "GROUPBY @n1 QUANTILE(@N3,0.5) => __generated_aliasquantilen3,0.5");
  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue(saved));
}

// Every column knows the type of the values it holds, so an expression that
// reads it can be typed at compile time. A stage that writes a column sets its
// type from what it writes; a reference keeps the type the column had when the
// reference was compiled.
TEST_F(AggregateTest, ColumnResultTypes) {
  using Type = expr::Expression::Type;
  fake_index.fields_["t1"] = indexes::IndexerType::kTag;
  fake_index.fields_["v1"] = indexes::IndexerType::kHNSW;
  auto argv = vmsdk::ToValkeyStringVector(
      "APPLY @n1 AS a APPLY lower(@t1) AS b APPLY @v1 AS v "
      "APPLY @a AS before APPLY lower(@t1) AS a APPLY @a AS after "
      "GROUPBY 2 @b @before REDUCE COUNT 0 AS cnt REDUCE SUM 1 @before AS s "
      "REDUCE TOLIST 1 @b AS tl REDUCE RANDOM_SAMPLE 2 @b 3 AS rs "
      "REDUCE FIRST_VALUE 1 @b AS fv REDUCE QUANTILE 2 @before 0.5 AS q "
      "APPLY @cnt+1 AS c1");
  vmsdk::ArgsIterator itr(argv.data(), argv.size());
  AggregateParameters params(0);
  params.timeout_ms = 0;
  params.parse_vars_.index_interface_ = &fake_index;
  auto parser = CreateAggregateParser();
  auto status = parser.Parse(params, itr);
  ASSERT_TRUE(status.ok()) << status;
  auto type_of = [&](const std::string &name) {
    return params
        .record_info_by_index_[params.record_indexes_by_alias_.at(name)]
        .result_type_;
  };
  EXPECT_EQ(type_of("n1"), Type::kNumber);
  EXPECT_EQ(type_of("t1"), Type::kString);
  EXPECT_EQ(type_of("v1"), Type::kVector);
  EXPECT_EQ(type_of("b"), Type::kString);
  EXPECT_EQ(type_of("v"), Type::kVector);
  EXPECT_EQ(type_of("a"), Type::kString);  // rewritten by APPLY lower(@t1) AS a
  EXPECT_EQ(type_of("before"), Type::kNumber);
  EXPECT_EQ(type_of("after"), Type::kString);
  EXPECT_EQ(type_of("cnt"), Type::kNumber);
  EXPECT_EQ(type_of("q"), Type::kNumber);
  EXPECT_EQ(type_of("s"), Type::kNumber);
  EXPECT_EQ(type_of("tl"), Type::kArray);
  EXPECT_EQ(type_of("rs"), Type::kArray);
  EXPECT_EQ(type_of("fv"), Type::kString);
  EXPECT_EQ(type_of("c1"), Type::kNumber);
  for (auto arg : argv) {
    ValkeyModule_FreeString(nullptr, arg);
  }
}

TEST_F(AggregateTest, EmptyApplyAndFilterExpressionsAreRejected) {
  for (absl::string_view test_case :
       {"FILTER ''", "FILTER ' '", "APPLY '' AS r", "APPLY ' ' AS r"}) {
    auto argv = vmsdk::ToValkeyStringVector(test_case);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());

    AggregateParameters params(0);
    params.timeout_ms = 0;
    params.parse_vars_.index_interface_ = &fake_index;

    auto parser = CreateAggregateParser();
    auto result = parser.Parse(params, itr);

    EXPECT_FALSE(result.ok()) << "Parser unexpectedly accepted: " << test_case;

    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
  }
}

TEST_F(AggregateTest, AddScoresFlagParses) {
  for (const bool given : {true, false}) {
    auto argv = vmsdk::ToValkeyStringVector(given ? "ADDSCORES LOAD 1 @n1"
                                                  : "LOAD 1 @n1");
    vmsdk::ArgsIterator itr(argv.data(), argv.size());
    AggregateParameters params(0);
    params.parse_vars_.index_interface_ = &fake_index;
    auto parser = CreateAggregateParser();
    ASSERT_TRUE(parser.Parse(params, itr).ok());
    EXPECT_EQ(params.addscores_, given);
    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
  }
}

TEST_F(AggregateTest, ParamsClauseTakesWholePairs) {
  static constexpr absl::string_view kOddError =
      "Error parsing value for the parameter `PARAMS` - Parameter count must "
      "be an even number.";
  struct {
    std::string text;
    bool ok;
    size_t params;
    size_t stages;
  } test_cases[] = {
      {"PARAMS 0", true, 0, 0},
      {"PARAMS 2 a 1", true, 1, 0},
      {"PARAMS 4 a 1 b 2 LIMIT 0 5", true, 2, 1},
      {"PARAMS 1 a", false, 0, 0},
      {"PARAMS 3 a 1 b", false, 0, 0},
      {"PARAMS 3 a 1 b 2", false, 0, 0},
      {"PARAMS 3 a b c LIMIT 0 10", false, 0, 0},
      // The error is reported where PARAMS is written.
      {"LIMIT 0 5 PARAMS 5 a 1 b 2 c", false, 0, 1},
  };
  auto parser = CreateAggregateParser();
  for (auto &tc : test_cases) {
    auto argv = vmsdk::ToValkeyStringVector(tc.text);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());
    AggregateParameters params(0);
    params.parse_vars_.index_interface_ = &fake_index;
    vmsdk::ArgsIterator pre_itr = itr;
    auto pre_parsed = parser.PreParse(params, pre_itr);
    auto result = parser.Parse(params, itr, true, pre_parsed);
    EXPECT_EQ(result.ok(), tc.ok) << tc.text << " Status: " << result;
    if (!tc.ok) {
      EXPECT_EQ(result.message(), kOddError) << tc.text;
    }
    EXPECT_EQ(params.parse_vars.params.size(), tc.params) << tc.text;
    EXPECT_EQ(params.stages_.size(), tc.stages) << tc.text;
    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
  }
}

// A skipper that stops short of, or past, where its parser stops makes the
// pre-parse miss or misread a PARAMS clause written after the clause.
TEST_F(AggregateTest, PreParseSkipsEachClauseAsItsParserReadsIt) {
  const char *clauses[] = {
      "DIALECT 2",
      "TIMEOUT 10",
      "ADDSCORES",
      "SLOP 1",
      "INORDER",
      "VERBATIM",
      "SCORER BM25STD",
      "LOAD *",
      "LOAD 3 @n1 AS PARAMS",
      "APPLY @n1+1 AS PARAMS",
      "FILTER @n1>0",
      "GROUPBY 1 @n1 REDUCE COUNT 0 AS PARAMS REDUCE SUM 1 @n2",
      "LIMIT 0 5",
      "SORTBY 2 @n1 DESC MAX 3",
      "SORTBY 1 @n1 ASC",
      "WITHCURSOR COUNT 5 MAXIDLE 100",
  };
  auto parser = CreateAggregateParser();
  for (auto clause : clauses) {
    auto text = absl::StrCat(clause, " PARAMS 2 x 1");
    auto argv = vmsdk::ToValkeyStringVector(text);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());
    AggregateParameters params(0);
    params.parse_vars_.index_interface_ = &fake_index;
    vmsdk::ArgsIterator pre_itr = itr;
    auto pre_parsed = parser.PreParse(params, pre_itr);
    EXPECT_TRUE(pre_parsed.status.ok()) << text << ": " << pre_parsed.status;
    EXPECT_EQ(pre_itr.DistanceEnd(), 0) << text;
    EXPECT_TRUE(params.parse_vars.params.contains("x")) << text;
    auto status = parser.Parse(params, itr, true, pre_parsed);
    EXPECT_TRUE(status.ok()) << text << ": " << status;
    EXPECT_EQ(itr.DistanceEnd(), 0) << text;
    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
  }
}

// Redis takes one PARAMS clause. From 1.3.0 a second one is an error, reported
// where it is written; before, its parameters were added to the first's.
TEST_F(AggregateTest, RepeatedParamsFollowsEmulateRelease) {
  auto parser = CreateAggregateParser();
  auto run = [&](absl::string_view text, AggregateParameters &params) {
    auto argv = vmsdk::ToValkeyStringVector(text);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());
    params.parse_vars_.index_interface_ = &fake_index;
    vmsdk::ArgsIterator pre_itr = itr;
    auto pre_parsed = parser.PreParse(params, pre_itr);
    auto status = parser.Parse(params, itr, true, pre_parsed);
    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
    return status;
  };
  const auto saved = options::GetEmulateRelease().GetValue();
  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue({1, 2, 0}));
  {
    AggregateParameters params(0);
    VMSDK_EXPECT_OK(run("PARAMS 2 a 1 PARAMS 2 b 2", params));
    EXPECT_EQ(params.parse_vars.params.size(), 2);
  }
  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue({1, 3, 0}));
  struct {
    absl::string_view text;
    absl::string_view error;
  } test_cases[] = {
      {"PARAMS 2 a 1 PARAMS 2 b 2",
       "Error parsing value for the parameter `PARAMS` - Multiple PARAMS "
       "are not allowed. Parameters can be defined only once"},
      {"PARAMS 0 PARAMS 2 b 2",
       "Error parsing value for the parameter `PARAMS` - Multiple PARAMS "
       "are not allowed. Parameters can be defined only once"},
      {"PARAMS 2 a 1 LIMIT a b PARAMS 2 b 2",
       "Error parsing value for the parameter `LIMIT` - `a` is not a "
       "valid numeric value"},
      // The error of a PARAMS that fails part way is its own.
      {"PARAMS 4 a 1 b- 2",
       "Error parsing value for the parameter `PARAMS` - Parameter name "
       "`b-` contains an invalid character."},
  };
  for (auto &tc : test_cases) {
    AggregateParameters params(0);
    EXPECT_EQ(run(tc.text, params).message(), tc.error) << tc.text;
  }
  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue(saved));
}

// GetParam must return a value that owns its bytes: the params map views the
// command's argv, which is freed before a WITHCURSOR reply is sent.
TEST_F(AggregateTest, GetParamReturnsOwnedCopy) {
  AggregateParameters params(0);
  std::string argv_value = "param-value";
  params.parse_vars.params["p"] = {0, argv_value};
  auto value = params.GetParam("p");
  VMSDK_EXPECT_OK(value);
  // Simulate argv being freed and its memory reused.
  argv_value.replace(0, argv_value.size(), argv_value.size(), 'X');
  EXPECT_EQ(value->AsString(), "param-value");
}

TEST_F(AggregateTest, GetSerializationRange_NoStages) {
  AggregateParameters params(0);
  auto range = params.GetSerializationRange();
  EXPECT_EQ(range, query::SerializationRange::All());
}

TEST_F(AggregateTest, GetSerializationRange_WithLimitStage) {
  AggregateParameters params(0);
  auto limit = std::make_unique<Limit>();
  limit->offset_ = 10;
  limit->limit_ = 20;
  params.stages_.push_back(std::move(limit));

  auto range = params.GetSerializationRange();
  EXPECT_EQ(range.start_index, 10u);
  EXPECT_EQ(range.end_index, 30u);
}

TEST_F(AggregateTest, GetSerializationRange_WithApplyStage) {
  AggregateParameters params(0);
  auto apply = std::make_unique<Apply>();
  params.stages_.push_back(std::move(apply));

  auto range = params.GetSerializationRange();
  EXPECT_EQ(range, query::SerializationRange::All());
}

TEST_F(AggregateTest, GetSerializationRange_WithFilterStage) {
  AggregateParameters params(0);
  auto filter = std::make_unique<Filter>();
  params.stages_.push_back(std::move(filter));

  auto range = params.GetSerializationRange();
  EXPECT_EQ(range, query::SerializationRange::All());
}

TEST_F(AggregateTest, GetSerializationRange_WithSortByStage) {
  AggregateParameters params(0);
  auto sortby = std::make_unique<SortBy>();
  params.stages_.push_back(std::move(sortby));

  auto range = params.GetSerializationRange();
  EXPECT_EQ(range, query::SerializationRange::All());
}

TEST_F(AggregateTest, GetSerializationRange_WithGroupByStage) {
  AggregateParameters params(0);
  auto groupby = std::make_unique<GroupBy>();
  params.stages_.push_back(std::move(groupby));

  auto range = params.GetSerializationRange();
  EXPECT_EQ(range, query::SerializationRange::All());
}

TEST_F(AggregateTest, GetSerializationRange_LimitBeforeOtherStages) {
  AggregateParameters params(0);
  auto limit = std::make_unique<Limit>();
  limit->offset_ = 5;
  limit->limit_ = 15;
  params.stages_.push_back(std::move(limit));

  auto filter = std::make_unique<Filter>();
  params.stages_.push_back(std::move(filter));

  auto range = params.GetSerializationRange();
  EXPECT_EQ(range.start_index, 5u);
  EXPECT_EQ(range.end_index, 20u);
}

TEST_F(AggregateTest, GetSerializationRange_OtherStagesBeforeLimit) {
  AggregateParameters params(0);
  auto filter = std::make_unique<Filter>();
  params.stages_.push_back(std::move(filter));

  auto limit = std::make_unique<Limit>();
  limit->offset_ = 0;
  limit->limit_ = 100;
  params.stages_.push_back(std::move(limit));

  auto range = params.GetSerializationRange();
  EXPECT_EQ(range, query::SerializationRange::All());
}

TEST_F(AggregateTest, ExpressionDepthAtLimit) {
  auto &depth = options::GetQueryStringDepth();
  auto original = depth.GetValue();
#ifdef SAN_BUILD
  // A sanitizer's larger stack frames overflow the stack before the parser's
  // recursion reaches the default limit, so test a smaller one.
  VMSDK_EXPECT_OK(depth.SetValue(500));
#endif
  auto limit = depth.GetValue();
  std::string deep_expr(limit - 1, '(');
  deep_expr += "1";
  deep_expr += std::string(limit - 1, ')');

  AggregateParameters params(0);
  EXPECT_TRUE(expr::Expression::Compile(params, deep_expr).ok());
  VMSDK_EXPECT_OK(depth.SetValue(original));
}

TEST_F(AggregateTest, ExpressionDepthExceedsLimit) {
  auto &depth = options::GetQueryStringDepth();
  auto original = depth.GetValue();
#ifdef SAN_BUILD
  // A sanitizer's larger stack frames overflow the stack before the parser's
  // recursion reaches the default limit, so test a smaller one.
  VMSDK_EXPECT_OK(depth.SetValue(500));
#endif
  auto limit = depth.GetValue();
  std::string deep_expr(limit, '(');
  deep_expr += "1";
  deep_expr += std::string(limit, ')');

  AggregateParameters params(0);
  auto result = expr::Expression::Compile(params, deep_expr);
  EXPECT_FALSE(result.ok());
  EXPECT_TRUE(absl::IsInvalidArgument(result.status()));
  VMSDK_EXPECT_OK(depth.SetValue(original));
}

// ---------------------------------------------------------------------------
// ParseCommand registration tests for VR score fields (task 3.2)
// ---------------------------------------------------------------------------

// Helper: build a 3-float (12-byte) blob string for dimension-3 vector indexes.
static std::string MakeBlob3() {
  std::vector<float> v = {0.1f, 0.2f, 0.3f};
  return std::string(reinterpret_cast<const char *>(v.data()),
                     v.size() * sizeof(float));
}

class ParseCommandRegistrationTest : public ValkeySearchTest {
 protected:
  // Creates a schema with one 3-dim flat vector field named `vec_alias`.
  std::shared_ptr<MockIndexSchema> MakeSchemaWithVec(
      absl::string_view vec_alias) {
    auto schema = CreateIndexSchema("test_schema", &fake_ctx_).value();
    EXPECT_CALL(*schema, GetIdentifier(::testing::_))
        .Times(::testing::AnyNumber())
        .WillRepeatedly([&schema](absl::string_view field) {
          return schema->IndexSchema::GetIdentifier(field);
        });
    data_model::VectorIndex proto;
    proto.set_dimension_count(3);
    proto.set_initial_cap(100);
    proto.set_vector_data_type(
        data_model::VectorDataType::VECTOR_DATA_TYPE_FLOAT32);
    auto flat = std::make_unique<data_model::FlatAlgorithm>();
    flat->set_block_size(100);
    proto.set_allocated_flat_algorithm(flat.release());
    auto idx = indexes::VectorFlat<float>::Create(
                   proto, std::string(vec_alias) + "_id",
                   data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
                   .value();
    VMSDK_EXPECT_OK(schema->AddIndex(vec_alias, vec_alias, idx));
    return schema;
  }

  // Runs ParseCommand on `params` and returns whether it succeeded.
  bool RunParseCommand(AggregateParameters &params) {
    vmsdk::ArgsIterator itr(nullptr, 0);
    params.PreParseCommand(itr);
    auto status = params.ParseCommand(itr);
    if (!status.ok()) {
      ADD_FAILURE() << "ParseCommand failed: " << status;
      return false;
    }
    return true;
  }

  // Runs ParseCommand and returns the resulting status without adding a test
  // failure on error — used to assert that a query is rejected.
  absl::Status RunParseCommandStatus(AggregateParameters &params,
                                     absl::string_view args = "") {
    auto argv = vmsdk::ToValkeyStringVector(args);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());
    params.PreParseCommand(itr);
    auto status = params.ParseCommand(itr);
    for (auto arg : argv) {
      ValkeyModule_FreeString(nullptr, arg);
    }
    return status;
  }
};

// Non-vector query with one VR predicate: score_as set to VR alias, only one
// extra attribute registered at index 1.
TEST_F(ParseCommandRegistrationTest, NonVectorOneVrPredicate) {
  auto schema = MakeSchemaWithVec("vec");
  AggregateParameters params(0);
  params.index_schema = schema;
  params.parse_vars.query_string =
      "@vec:[VECTOR_RANGE 0.5 $blob]=>{$yield_distance_as: my_dist}";
  std::string blob = MakeBlob3();
  params.parse_vars.params["blob"] = {1, absl::string_view(blob)};

  ASSERT_TRUE(RunParseCommand(params));

  EXPECT_EQ(vmsdk::ToStringView(params.score_as.get()), "my_dist");

  auto it = params.record_indexes_by_alias_.find("my_dist");
  ASSERT_NE(it, params.record_indexes_by_alias_.end());
  EXPECT_EQ(it->second, 1u);

  EXPECT_EQ(params.vr_score_field_name_, "my_dist");
}

// A `$name` score alias whose value is `__key` is rejected, with the error
// #1806 gives the literal `AS __key` (#1775); until #1806 merges, the literal
// form still aborts. Before, seeding the columns aborted.
TEST_F(ParseCommandRegistrationTest, ParamScoreAliasNamedKeyIsRejected) {
  auto schema = MakeSchemaWithVec("vec");
  AggregateParameters params(0);
  params.index_schema = schema;
  params.parse_vars.query_string = "*=>[KNN 3 @vec $blob AS $a]";
  std::string blob = MakeBlob3();
  params.parse_vars.params["blob"] = {1, absl::string_view(blob)};
  params.parse_vars.params["a"] = {1, "__key"};
  EXPECT_EQ(RunParseCommandStatus(params).message(),
            "Score name `__key` attempts to redefine the reserved `__key` "
            "field");
}

// The `$name` alias is looked up only once every PARAMS clause is read, so a
// bad clause that stops the pre-parse ahead of PARAMS is what is reported.
TEST_F(ParseCommandRegistrationTest, ParamScoreAliasWaitsForBadClause) {
  auto schema = MakeSchemaWithVec("vec");
  std::string blob = MakeBlob3();
  struct {
    absl::string_view args;
    absl::string_view error;
  } test_cases[] = {
      {"FOO PARAMS 2 al d", "Unexpected argument `FOO`"},
      {"TIMEOUT PARAMS 2 al d",
       "Error parsing value for the parameter `TIMEOUT` - `PARAMS` is not a "
       "valid numeric value"},
      {"",
       "Error parsing vector similarity parameters: Parameter al not "
       "found."},
  };
  for (auto &tc : test_cases) {
    AggregateParameters params(0);
    params.index_schema = schema;
    params.parse_vars.query_string = "*=>[KNN 3 @vec $blob AS $al]";
    params.parse_vars.params["blob"] = {1, absl::string_view(blob)};
    EXPECT_EQ(RunParseCommandStatus(params, tc.args).message(), tc.error)
        << tc.args;
  }
}

// Non-vector query with two VR predicates: rejected in the single-VR model.
TEST_F(ParseCommandRegistrationTest, NonVectorTwoVrPredicatesRejected) {
  auto schema = MakeSchemaWithVec("vec");
  AggregateParameters params(0);
  params.index_schema = schema;
  params.parse_vars.query_string =
      "(@vec:[VECTOR_RANGE 0.5 $b1]=>{$yield_distance_as: d1} "
      "@vec:[VECTOR_RANGE 1.0 $b2]=>{$yield_distance_as: d2})";
  std::string b1 = MakeBlob3();
  std::string b2 = MakeBlob3();
  params.parse_vars.params["b1"] = {1, absl::string_view(b1)};
  params.parse_vars.params["b2"] = {1, absl::string_view(b2)};

  // More than one VECTOR_RANGE predicate is unsupported for RC1.
  auto status = RunParseCommandStatus(params);
  EXPECT_FALSE(status.ok());
  EXPECT_THAT(std::string(status.message()),
              testing::HasSubstr("single VECTOR_RANGE predicate"));
}

// KNN query with one VR predicate in the filter: rejected in the single-VR
// model (VECTOR_RANGE is not supported in a KNN pre-filter).
TEST_F(ParseCommandRegistrationTest, KnnWithOneVrPredicateRejected) {
  auto schema = MakeSchemaWithVec("vec");
  AggregateParameters params(0);
  params.index_schema = schema;
  params.parse_vars.query_string =
      "@vec:[VECTOR_RANGE 0.5 $vrblob]=>{$yield_distance_as: vr_dist}"
      "=>[KNN 5 @vec $kblob AS knn_dist]";
  std::string vrblob = MakeBlob3();
  std::string kblob = MakeBlob3();
  params.parse_vars.params["vrblob"] = {1, absl::string_view(vrblob)};
  params.parse_vars.params["kblob"] = {1, absl::string_view(kblob)};
  params.parse_vars.score_as_string = "knn_dist";

  auto status = RunParseCommandStatus(params);
  EXPECT_FALSE(status.ok());
  EXPECT_THAT(std::string(status.message()),
              testing::HasSubstr("not supported in the filter of a KNN"));
}

// KNN query with no VR predicate: vr_score_field_name_ remains empty.
TEST_F(ParseCommandRegistrationTest, KnnWithNoVrPredicate) {
  auto schema = MakeSchemaWithVec("vec");
  AggregateParameters params(0);
  params.index_schema = schema;
  params.parse_vars.query_string = "*=>[KNN 5 @vec $kblob AS knn_dist]";
  std::string kblob = MakeBlob3();
  params.parse_vars.params["kblob"] = {1, absl::string_view(kblob)};
  params.parse_vars.score_as_string = "knn_dist";

  ASSERT_TRUE(RunParseCommand(params));

  EXPECT_EQ(vmsdk::ToStringView(params.score_as.get()), "knn_dist");
  EXPECT_TRUE(params.vr_score_field_name_.empty());
}

// A NaN radius given as a $param is rejected like any other non-number, as
// the literal form already is. SimpleAtod accepts "nan", and a NaN radius
// matched every document. A -inf radius stays rejected as negative.
TEST_F(ParseCommandRegistrationTest, VectorRangeNanRadiusParamRejected) {
  auto schema = MakeSchemaWithVec("vec");
  std::string blob = MakeBlob3();
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"nan", "VECTOR_RANGE radius 'nan' is not a valid number"},
      {"-nan", "VECTOR_RANGE radius '-nan' is not a valid number"},
      {"NaN", "VECTOR_RANGE radius 'NaN' is not a valid number"},
      {"-inf", "VECTOR_RANGE radius must be non-negative"},
      {"-1e400", "VECTOR_RANGE radius must be non-negative"}};
  for (const auto &[radius, error] : cases) {
    AggregateParameters params(0);
    params.index_schema = schema;
    params.parse_vars.query_string = "@vec:[VECTOR_RANGE $r $blob]";
    params.parse_vars.params["r"] = {1, absl::string_view(radius)};
    params.parse_vars.params["blob"] = {1, absl::string_view(blob)};
    auto status = RunParseCommandStatus(params);
    EXPECT_FALSE(status.ok()) << radius;
    EXPECT_THAT(std::string(status.message()), testing::HasSubstr(error))
        << radius;
  }
}

// An infinite radius, or one too large for a float, is stored as the largest
// float, given as a literal or as a $param. It matches every finite distance
// but not the +inf that stands for a non-finite one.
TEST_F(ParseCommandRegistrationTest, VectorRangeInfiniteRadiusIsLargestFloat) {
  auto schema = MakeSchemaWithVec("vec");
  std::string blob = MakeBlob3();
  const double kMaxFloat = std::numeric_limits<float>::max();
  const std::vector<std::pair<std::string, double>> cases = {
      {"inf", kMaxFloat}, {"1e400", kMaxFloat}, {"3.4e38", 3.4e38}};
  for (const auto &[radius, expected] : cases) {
    for (bool literal : {true, false}) {
      const std::string query = literal
                                    ? "@vec:[VECTOR_RANGE " + radius + " $blob]"
                                    : "@vec:[VECTOR_RANGE $r $blob]";
      AggregateParameters params(0);
      params.index_schema = schema;
      params.parse_vars.query_string = query;
      if (!literal) {
        params.parse_vars.params["r"] = {1, absl::string_view(radius)};
      }
      params.parse_vars.params["blob"] = {1, absl::string_view(blob)};
      ASSERT_TRUE(RunParseCommand(params)) << radius;
      auto *vr = dynamic_cast<const query::VectorRangePredicate *>(
          params.filter_parse_results.root_predicate.get());
      ASSERT_NE(vr, nullptr) << radius;
      EXPECT_EQ(vr->GetRadius(), expected)
          << radius << (literal ? " literal" : " $param");
    }
  }
}

}  // namespace aggregate
}  // namespace valkey_search
