/*
 * Copyright Valkey Contributors.
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 */

#include "src/commands/ft_aggregate_exec.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <memory>
#include <random>

#include "absl/strings/str_cat.h"
#include "gtest/gtest.h"
#include "src/attribute_data_type.h"
#include "src/commands/ft_aggregate_parser.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/vector_base.h"
#include "src/utils/cancel.h"
#include "src/utils/hyperloglog_counter.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search_options.h"
#include "testing/common.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/testing_infra/utils.h"
#include "vmsdk/src/type_conversions.h"

namespace {
bool IsVerbose() {
  static const bool enabled = (std::getenv("TEST_VERBOSE") != nullptr);
  return enabled;
}
}  // namespace

namespace valkey_search {
namespace aggregate {

static double CalculateGKQuantile(const std::vector<double> &sorted_values,
                                  double quantile) {
  size_t n = sorted_values.size();
  if (n == 0) return std::numeric_limits<double>::quiet_NaN();
  if (n == 1) return sorted_values[0];

  double t = std::ceil(quantile * n);
  double max_val = kQuantileEpsilon * 2.0 * t;
  t += std::floor(max_val / 2.0);

  size_t rank = 0;
  for (size_t i = 0; i < n; ++i) {
    rank += 1;
    if (rank >= static_cast<size_t>(t)) {
      return sorted_values[i];
    }
  }

  return sorted_values[n - 1];
}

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

static std::unique_ptr<Record> RecordNOfM(size_t n, size_t m) {
  auto rec = std::make_unique<Record>(2);
  rec->fields_[0] = expr::Value(double(n));
  rec->fields_[1] = expr::Value(double(m));
  return rec;
}

static RecordSet MakeData(size_t m) {
  RecordSet result(nullptr);
  for (auto i = 0; i < m; ++i) {
    result.emplace_back(RecordNOfM(i, m));
  }
  return result;
}

struct AggregateExecTest : public vmsdk::ValkeyTest {
  void SetUp() override {
    fakeIndex.fields_ = {
        {"n1", indexes::IndexerType::kNumeric},
        {"n2", indexes::IndexerType::kNumeric},
        {"n3", indexes::IndexerType::kNumeric},
    };
    vmsdk::ValkeyTest::SetUp();
  }
  void TearDown() override { vmsdk::ValkeyTest::TearDown(); }
  FakeIndexInterface fakeIndex;

  std::unique_ptr<AggregateParameters> MakeStages(absl::string_view test) {
    auto argv = vmsdk::ToValkeyStringVector(test);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());

    auto params = std::make_unique<AggregateParameters>(0);
    params->parse_vars_.index_interface_ = &fakeIndex;
    EXPECT_EQ(params->AddRecordAttribute("n1", "n1", "n1",
                                         indexes::IndexerType::kNumeric,
                                         expr::Expression::Type::kNumber),
              0);
    EXPECT_EQ(params->AddRecordAttribute("n2", "n2", "n2",
                                         indexes::IndexerType::kNumeric,
                                         expr::Expression::Type::kNumber),
              1);
    // params->attr_record_indexes_["n1"] = 0;
    // params->attr_record_indexes_["n2"] = 1;

    auto parser = CreateAggregateParser();

    auto result = parser.Parse(*params, itr);
    EXPECT_TRUE(result.ok()) << " Status is: " << result << "\n";

    // Free the allocated ValkeyModuleStrings to avoid memory leaks
    for (auto *str : argv) {
      ValkeyModule_FreeString(nullptr, str);
    }
    return params;
  }

  // Helper for FirstValue tests that need n3 attribute
  std::unique_ptr<AggregateParameters> MakeStagesWithN3(
      absl::string_view test) {
    auto argv = vmsdk::ToValkeyStringVector(test);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());

    auto params = std::make_unique<AggregateParameters>(0);
    params->parse_vars_.index_interface_ = &fakeIndex;
    EXPECT_EQ(params->AddRecordAttribute("n1", "n1", "n1",
                                         indexes::IndexerType::kNumeric,
                                         expr::Expression::Type::kNumber),
              0);
    EXPECT_EQ(params->AddRecordAttribute("n2", "n2", "n2",
                                         indexes::IndexerType::kNumeric,
                                         expr::Expression::Type::kNumber),
              1);
    EXPECT_EQ(params->AddRecordAttribute("n3", "n3", "n3",
                                         indexes::IndexerType::kNumeric,
                                         expr::Expression::Type::kNumber),
              2);

    auto parser = CreateAggregateParser();

    auto result = parser.Parse(*params, itr);
    EXPECT_TRUE(result.ok()) << " Status is: " << result << "\n";

    // Free the allocated ValkeyModuleStrings to avoid memory leaks
    for (auto *str : argv) {
      ValkeyModule_FreeString(nullptr, str);
    }
    return params;
  }

  // Variant that returns the parse status instead of asserting success, for
  // exercising error paths.
  absl::Status TryParseStages(absl::string_view test) {
    auto argv = vmsdk::ToValkeyStringVector(test);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());

    AggregateParameters params(0);
    params.parse_vars_.index_interface_ = &fakeIndex;
    // Two numeric columns so the parsed stages can resolve both @n1 and @n2.
    params.AddRecordAttribute("n1", "n1", "n1", indexes::IndexerType::kNumeric,
                              expr::Expression::Type::kNumber);
    params.AddRecordAttribute("n2", "n2", "n2", indexes::IndexerType::kNumeric,
                              expr::Expression::Type::kNumber);

    auto parser = CreateAggregateParser();
    auto status = parser.Parse(params, itr);

    for (auto *str : argv) {
      ValkeyModule_FreeString(nullptr, str);
    }
    return status;
  }
};

TEST_F(AggregateExecTest, LimitTest) {
  std::cerr << "LimitTest\n";
  auto param = MakeStages("LIMIT 1 2");
  auto records = MakeData(4);
  for (auto &r : records) {
    std::cerr << *r << "\n";
  }
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 2);
  std::cerr << "Results:\n";
  for (auto &r : records) {
    std::cerr << *r << "\n";
  }
  EXPECT_EQ(*records[0], *RecordNOfM(1, 4));
  EXPECT_EQ(*records[1], *RecordNOfM(2, 4));
}

TEST_F(AggregateExecTest, FilterTest) {
  std::cerr << "FilterTest\n";
  auto param = MakeStages("FILTER @n1==1");
  auto records = MakeData(4);
  for (auto &r : records) {
    std::cerr << *r << "\n";
  }
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  std::cerr << "Results:\n";
  for (auto &r : records) {
    std::cerr << *r << "\n";
  }
  EXPECT_EQ(*records[0], *RecordNOfM(1, 4));
}

TEST_F(AggregateExecTest, ApplyTest) {
  std::cerr << "ApplyTest\n";
  auto param = MakeStages("APPLY @n1+1 as fred");
  auto records = MakeData(2);
  for (auto &r : records) {
    std::cerr << *r << "\n";
  }
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 2);
  std::cerr << "Results:\n";
  for (auto &r : records) {
    std::cerr << *r << "\n";
  }
  auto r0 = RecordNOfM(0, 2);
  r0->fields_.resize(3);
  r0->fields_[2] = expr::Value(double(1.0));
  auto r1 = RecordNOfM(1, 2);
  r1->fields_.resize(3);
  r1->fields_[2] = expr::Value(double(2.0));
  EXPECT_EQ(*records[0], *r0);
  EXPECT_EQ(*records[1], *r1);
}

// An evaluation error fails the query, as in Redisearch, from 1.3.0 on. That
// includes a reducer argument or sort key, which Redisearch allows only as a
// field name and valkey-search allows as an expression.
TEST_F(AggregateExecTest, EvaluationErrorFailsTheStage) {
  const auto saved = options::GetEmulateRelease().GetValue();
  for (absl::string_view stage :
       {"APPLY strlen(@n1) AS x", "FILTER strlen(@n1)",
        "GROUPBY 0 REDUCE SUM 1 strlen(@n1) AS s", "SORTBY 1 strlen(@n1)",
        // No two records tie on @n1, so a comparator would never need the
        // second key; it fails all the same.
        "SORTBY 4 @n1 ASC strlen(@n1) ASC"}) {
    // One record too: SORTBY has nothing to compare it with. Twenty is more
    // than SORTBY's default MAX, which takes its bounded-heap path.
    for (size_t count : {1, 2, 20}) {
      VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue({1, 3, 0}));
      auto records = MakeData(count);
      auto status = MakeStages(stage)->stages_[0]->Execute(records);
      EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument)
          << stage << " over " << count;
      EXPECT_NE(status.message().find("strlen"), absl::string_view::npos)
          << status;

      VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue({1, 2, 0}));
      records = MakeData(count);
      VMSDK_EXPECT_OK(MakeStages(stage)->stages_[0]->Execute(records));
    }
  }
  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue(saved));
}

// A null (lower() of a number) is a value that orders below every other one:
// first ASC, last DESC. A missing value goes last either way. Measured on
// Redis 8 with nulls mixed with strings and with numbers.
TEST_F(AggregateExecTest, SortOrdersNullsFirstAndMissingLast) {
  struct Case {
    std::vector<expr::Value> input;
    std::vector<std::string> asc, desc;  // sort keys, as printed below
  };
  auto name = [](const expr::Value &v) -> std::string {
    if (v.IsNull()) {
      return "null";
    }
    if (v.IsNil()) {
      return "missing";
    }
    return std::string(*v.AsStringView());
  };
  std::vector<Case> cases = {
      {{expr::Value("b"), expr::Value::Null(), expr::Value("a"),
        expr::Value::Missing(), expr::Value("c"), expr::Value::Null()},
       {"null", "null", "a", "b", "c", "missing"},
       {"c", "b", "a", "null", "null", "missing"}},
      {{expr::Value(3.0), expr::Value::Null(), expr::Value(1.0),
        expr::Value::Missing(), expr::Value(2.0)},
       {"null", "1", "2", "3", "missing"},
       {"3", "2", "1", "null", "missing"}},
  };
  for (auto &c : cases) {
    for (bool asc : {true, false}) {
      RecordSet records(nullptr);
      for (auto &v : c.input) {
        auto rec = std::make_unique<Record>(2);
        rec->fields_[0] = v;
        rec->fields_[1] = expr::Value(0.0);
        records.emplace_back(std::move(rec));
      }
      auto param = MakeStages(asc ? "SORTBY 2 @n1 ASC" : "SORTBY 2 @n1 DESC");
      VMSDK_EXPECT_OK(param->stages_[0]->Execute(records));
      std::vector<std::string> got;
      for (auto &r : records) {
        got.push_back(name(r->fields_[0]));
      }
      EXPECT_EQ(got, asc ? c.asc : c.desc);
    }
  }
}

TEST_F(AggregateExecTest, SortTest) {
  struct Testcase {
    std::string text_;
    std::vector<size_t> order_;
    bool ordered;
    std::vector<size_t> max_order_;
  };
  Testcase testcases[]{
      {"Sortby 2 @n1 desc", {1, 0}, true, {9, 8}},
      {"sortby 2 @n1 asc", {0, 1}, true, {0, 1}},
      {"sortby 2 @n2 asc", {0, 1}, false, {0, 1}},
      {"sortby 2 @n2 desc", {0, 1}, false, {0, 1}},
      {"sortby 4 @n1 desc @n2 asc", {1, 0}, true, {9, 8}},
      {"sortby 4 @n1 asc  @n2 asc", {0, 1}, true, {0, 1}},
      {"sortby 4 @n1 desc @n2 desc", {1, 0}, true, {9, 8}},
      {"sortby 4 @n1 asc  @n2 desc", {0, 1}, true, {0, 1}},
      {"sortby 4 @n2 asc  @n1 asc", {0, 1}, false, {0, 1}},
      {"sortby 4 @n2 asc  @n1 desc", {1, 0}, false, {9, 8}},
      {"sortby 4 @n2 desc @n1 asc", {0, 1}, false, {0, 1}},
      {"sortby 4 @n2 desc @n1 desc", {1, 0}, false, {9, 8}},

  };
  for (auto do_max : {false, true}) {
    for (auto &tc : testcases) {
      std::string text = tc.text_;
      size_t input_count = tc.order_.size();
      auto order = tc.order_;
      if (do_max) {
        text += " MAX ";
        text += std::to_string(tc.max_order_.size());
        input_count = 10;
        order = tc.max_order_;
      }
      std::cerr << "SortTest: " << text << "\n";
      auto param = MakeStages(text);
      auto records = MakeData(input_count);
      for (auto &r : records) {
        std::cerr << *r << "\n";
      }
      EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
      EXPECT_EQ(records.size(), order.size());
      std::cerr << "Results:\n";
      for (auto &r : records) {
        std::cerr << *r << "\n";
      }
      if (!do_max || tc.ordered) {
        for (auto i = 0; i < order.size(); ++i) {
          EXPECT_EQ(*records[i], *RecordNOfM(order[i], input_count));
        }
      }
    }
  }
}

static double NaNValue() { return std::numeric_limits<double>::quiet_NaN(); }

static bool IsNaNValue(const expr::Value &v) {
  return v.IsDouble() && std::isnan(v.GetDouble());
}

// Record i holds NaN when i % 3 == 1, else the number (i * 37) % 101.
static RecordSet MakeDataWithNaNs(size_t m, std::vector<double> &numbers) {
  RecordSet result(nullptr);
  numbers.clear();
  for (size_t i = 0; i < m; ++i) {
    auto rec = std::make_unique<Record>(2);
    if (i % 3 == 1) {
      rec->fields_[0] = expr::Value(NaNValue());
    } else {
      const double n = double((i * 37) % 101);
      rec->fields_[0] = expr::Value(n);
      numbers.push_back(n);
    }
    rec->fields_[1] = expr::Value(double(i));
    result.emplace_back(std::move(rec));
  }
  return result;
}

// A NaN sort key sorts after every number in both directions.
TEST_F(AggregateExecTest, SortPutsNaNLast) {
  for (size_t m : {8, 100}) {
    for (bool desc : {false, true}) {
      for (bool use_max : {false, true}) {
        std::vector<double> numbers;
        auto records = MakeDataWithNaNs(m, numbers);
        const size_t nan_count = m - numbers.size();
        std::string text = absl::StrCat("SORTBY 2 @n1 ", desc ? "DESC" : "ASC");
        // MAX >= record count takes the stable_sort path, else the heap path.
        const size_t keep = use_max ? numbers.size() + nan_count / 2 : m;
        absl::StrAppend(&text, " MAX ", keep);
        SCOPED_TRACE(absl::StrCat(text, " over ", m, " records"));
        auto param = MakeStages(text);
        VMSDK_EXPECT_OK(param->stages_[0]->Execute(records));
        ASSERT_EQ(records.size(), keep);
        std::sort(numbers.begin(), numbers.end());
        if (desc) {
          std::reverse(numbers.begin(), numbers.end());
        }
        for (size_t i = 0; i < records.size(); ++i) {
          const auto &v = records[i]->fields_[0];
          if (i < numbers.size()) {
            ASSERT_FALSE(IsNaNValue(v)) << "position " << i;
            EXPECT_EQ(v.GetDouble(), numbers[i]) << "position " << i;
          } else {
            EXPECT_TRUE(IsNaNValue(v)) << "position " << i;
          }
        }
      }
    }
  }
}

TEST_F(AggregateExecTest, GroupTest) {
  struct Testcase {
    std::string text_;
    size_t m;
    size_t num_groups;
  };
  Testcase testcases[]{
      {"groupby 1 @n1", 2, 2},
      {"groupby 2 @n1 @n2", 2, 2},
      {"groupby 1 @n2", 2, 1},
  };
  for (auto &tc : testcases) {
    std::cerr << "GroupTest: " << tc.text_ << "\n";
    auto param = MakeStages(tc.text_);
    auto records = MakeData(tc.m);
    for (auto &r : records) {
      std::cerr << *r << "\n";
    }
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), tc.num_groups);
    std::cerr << "Results:\n";
    for (auto &r : records) {
      std::cerr << *r << "\n";
    }
  }
}

// GROUPBY 0 reduces every record into one group, and like Redisearch emits no
// group at all when there is no input.
TEST_F(AggregateExecTest, GroupByZeroTest) {
  {
    auto param =
        MakeStages("groupby 0 reduce count 0 as c reduce sum 1 @n1 as s");
    auto records = MakeData(4);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    ASSERT_EQ(records.size(), 1);
    auto record = records.pop_front();
    EXPECT_EQ(record->fields_.at(2), expr::Value(4.0));
    EXPECT_EQ(record->fields_.at(3), expr::Value(6.0));
  }
  {
    auto param = MakeStages("groupby 0 reduce count 0 as c");
    RecordSet records(nullptr);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 0);
  }
}

TEST_F(AggregateExecTest, GroupByArrayKeyExpandsTest) {
  // An array group key is a multi-value field: the record joins one group per
  // element, and one per combination when both key fields hold arrays.
  auto make_record = [](std::vector<double> n1, std::vector<double> n2) {
    auto rec = std::make_unique<Record>(2);
    auto to_value = [](const std::vector<double> &elems) {
      std::vector<expr::Value> arr;
      arr.reserve(elems.size());
      for (double e : elems) {
        arr.emplace_back(e);
      }
      return expr::Value(std::move(arr));
    };
    rec->fields_[0] = to_value(n1);
    rec->fields_[1] = to_value(n2);
    return rec;
  };

  // {1,2} and {2,3} share the element 2, so the two records join three
  // distinct groups: 1, 2 and 3.
  {
    auto param = MakeStages("groupby 1 @n1 reduce count 0");
    RecordSet records(nullptr);
    records.emplace_back(make_record({1.0, 2.0}, {0.0}));
    records.emplace_back(make_record({2.0, 3.0}, {0.0}));
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 3);
  }
  // Two array keys expand to the product of their elements.
  {
    auto param = MakeStages("groupby 2 @n1 @n2 reduce count 0");
    RecordSet records(nullptr);
    records.emplace_back(make_record({1.0, 2.0}, {10.0, 20.0, 30.0}));
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 6);
  }
  // An empty array has no element to group into and keys as nil.
  {
    auto param = MakeStages("groupby 1 @n1 reduce count 0");
    RecordSet records(nullptr);
    records.emplace_back(make_record({}, {0.0}));
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    EXPECT_TRUE(record->fields_.at(0).IsNil());
  }
  // Reducer arguments are not expanded: they still see the whole array.
  {
    auto param = MakeStages("groupby 1 @n1 reduce tolist 1 @n1 as items");
    RecordSet records(nullptr);
    records.emplace_back(make_record({1.0, 2.0}, {0.0}));
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 2);
    auto record = records.pop_front();
    EXPECT_TRUE(record->fields_.at(0).IsDouble());
    EXPECT_EQ(record->fields_.at(2).ArraySize(), 2);
  }
}

// Two array keys whose product exceeds max-group-key-expansion must be
// refused rather than expanded.
TEST_F(AggregateExecTest, GroupByArrayKeyExpansionLimitTest) {
  auto to_value = [](const std::vector<double> &elems) {
    std::vector<expr::Value> arr;
    arr.reserve(elems.size());
    for (double e : elems) {
      arr.emplace_back(e);
    }
    return expr::Value(std::move(arr));
  };
  auto make_record = [&](const std::vector<double> &n1,
                         const std::vector<double> &n2) {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = to_value(n1);
    rec->fields_[1] = to_value(n2);
    return rec;
  };

  auto &limit = options::GetMaxGroupKeyExpansion();
  const auto saved = limit.GetValue();
  VMSDK_EXPECT_OK(limit.SetValue(5));

  {
    // 3 * 3 = 9 > 5.
    auto param = MakeStages("groupby 2 @n1 @n2 reduce count 0");
    RecordSet records(nullptr);
    records.emplace_back(make_record({1.0, 2.0, 3.0}, {10.0, 20.0, 30.0}));
    auto status = param->stages_[0]->Execute(records);
    EXPECT_TRUE(absl::IsResourceExhausted(status)) << status;
  }
  {
    // 2 * 2 = 4 <= 5, so this one is still allowed through.
    auto param = MakeStages("groupby 2 @n1 @n2 reduce count 0");
    RecordSet records(nullptr);
    records.emplace_back(make_record({1.0, 2.0}, {10.0, 20.0}));
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 4);
  }
  {
    // Exactly at the limit: 5 * 1 = 5 is not over it.
    auto param = MakeStages("groupby 2 @n1 @n2 reduce count 0");
    RecordSet records(nullptr);
    records.emplace_back(make_record({1.0, 2.0, 3.0, 4.0, 5.0}, {10.0}));
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 5);
  }

  VMSDK_EXPECT_OK(limit.SetValue(saved));
}

TEST_F(AggregateExecTest, ReducerTest) {
  struct Testcase {
    std::string text_;
    size_t m;
    std::vector<double> values_;
  };
  Testcase testcases[]{
      {"groupby 1 @n2 reduce count 0", 4, {4}},
      {"groupby 1 @n2 reduce min 1 @n1", 4, {0}},
      {"groupby 1 @n2 reduce min 1 @n1 reduce count 0", 4, {0, 4}},
      {"groupby 1 @n2 reduce max 1 @n1", 4, {3}},
      {"groupby 1 @n2 reduce sum 1 @n1", 4, {6}},
      {"groupby 1 @n2 reduce stddev 1 @n1", 4, {1.2909944487358056}},
      {"groupby 1 @n2 reduce count_distinct 1 @n1", 4, {4}},
      {"groupby 1 @n2 reduce avg 1 @n1", 4, {1.5}}};
  for (auto &tc : testcases) {
    std::cerr << "GroupTest: " << tc.text_ << "\n";
    auto param = MakeStages(tc.text_);
    auto records = MakeData(tc.m);
    for (auto &r : records) {
      std::cerr << *r << "\n";
    }
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    std::cerr << "Result: " << *record << "\n";
    for (auto i = 0; i < tc.values_.size(); ++i) {
      EXPECT_TRUE(record->fields_.at(i + 2).IsDouble());
      EXPECT_NEAR(*(record->fields_.at(i + 2).AsDouble()), tc.values_[i], .001);
    }
  }
}
// Regression test for issue #1251: re-using an output name for a different
// field must not corrupt the column bookkeeping (the original defect sized
// records from record_indexes_by_alias_, which undercounted, so populating a
// later column wrote out of bounds).
//
// Upstream resolved #1251 by letting the re-bind shadow: two columns, with the
// name resolving to the second. This branch collapses on the output name
// instead, which matches Redisearch -- `LOAD 4 @n1 @n2 AS n1` returns a single
// n1 column holding n1's value (the first claim wins), and an APPLY that
// re-uses a loaded field's name overwrites that column in place rather than
// emitting the name twice. A LOAD clause that actually provokes this collision
// is rejected outright by the parser; see test_aggregate_load_as.py.
TEST_F(AggregateExecTest, OutputNameReuseCollapsesOntoOneColumn) {
  auto params = std::make_unique<AggregateParameters>(0);
  params->parse_vars_.index_interface_ = &fakeIndex;

  EXPECT_EQ(params->AddRecordAttribute("n1", "n1", "n1",
                                       indexes::IndexerType::kNumeric,
                                       expr::Expression::Type::kNumber),
            0);
  // Re-using the output name n1 for a different field resolves to the column
  // already emitting that name; no second n1 column is created.
  EXPECT_EQ(params->AddRecordAttribute("n2", "n1", "n1",
                                       indexes::IndexerType::kNumeric,
                                       expr::Expression::Type::kNumber),
            0);
  EXPECT_EQ(params->record_info_by_index_.size(), 1);
  ASSERT_TRUE(params->record_indexes_by_alias_.contains("n1"));
  EXPECT_EQ(params->record_indexes_by_alias_.at("n1"), 0);
  EXPECT_EQ(params->record_info_by_index_[0].identifier_, "n1");

  // A distinct output name over the same field gets a column of its own, so
  // record_info_by_index_ -- what records are sized by -- stays the count of
  // columns actually emitted.
  EXPECT_EQ(params->AddRecordAttribute("n1", "n1", "alias_of_n1",
                                       indexes::IndexerType::kNumeric,
                                       expr::Expression::Type::kNumber),
            1);
  EXPECT_EQ(params->record_info_by_index_.size(), 2);
  EXPECT_EQ(params->record_info_by_index_[1].identifier_, "n1");
  EXPECT_EQ(params->record_indexes_by_alias_.at("alias_of_n1"), 1);

  // Re-adding a pair currently in effect is idempotent -- no new column.
  EXPECT_EQ(params->AddRecordAttribute("n1", "n1", "n1",
                                       indexes::IndexerType::kNumeric,
                                       expr::Expression::Type::kNumber),
            0);
  EXPECT_EQ(params->record_info_by_index_.size(), 2);
}

TEST_F(AggregateExecTest, ToListReducerTest) {
  // Basic collection: 4 distinct values (0, 1, 2, 3) grouped by n2
  {
    auto param = MakeStages("groupby 1 @n2 reduce tolist 1 @n1 as items");
    auto records = MakeData(4);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto &result = record->fields_.at(2);
    EXPECT_TRUE(result.IsArray());
    EXPECT_EQ(result.ArraySize(), 4);
  }
  // Deduplication: multiple records in the same group with repeated reducer
  // values — TOLIST must return each distinct value exactly once.
  {
    auto param = MakeStages("groupby 1 @n1 reduce tolist 1 @n2 as items");
    // All 5 records share n1=0 (one group). n2 values: 1, 2, 1, 3, 2.
    // Expected distinct set after dedup: {1, 2, 3} → ArraySize == 3.
    RecordSet records(nullptr);
    for (double n2 : {1.0, 2.0, 1.0, 3.0, 2.0}) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(0.0);  // n1 = 0 (group key)
      rec->fields_[1] = expr::Value(n2);   // n2 = reducer field
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    // Only one group (all records share n1=0)
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto &result = record->fields_.at(2);
    EXPECT_TRUE(result.IsArray());
    // Duplicates (1 and 2) collapsed → 3 distinct values
    EXPECT_EQ(result.ArraySize(), 3);
  }
  // Array flattening: if the reducer field value is itself an array, its
  // elements are collected individually (one level of flattening).
  {
    auto param = MakeStages("groupby 1 @n2 reduce tolist 1 @n1 as items");
    // Two records share n2=0 (one group). n1 is an array [10.0, 20.0] for
    // the first and [20.0, 30.0] for the second.
    // After one-level flatten + dedup: {10, 20, 30} → ArraySize == 3.
    RecordSet records(nullptr);
    auto make_array_record = [](std::vector<double> elems, double group_key) {
      auto rec = std::make_unique<Record>(2);
      std::vector<expr::Value> arr;
      arr.reserve(elems.size());
      for (double e : elems) {
        arr.emplace_back(e);
      }
      rec->fields_[0] = expr::Value(std::move(arr));  // n1 = array
      rec->fields_[1] = expr::Value(group_key);       // n2 = group key
      return rec;
    };
    records.emplace_back(make_array_record({10.0, 20.0}, 0.0));
    records.emplace_back(make_array_record({20.0, 30.0}, 0.0));
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto &result = record->fields_.at(2);
    EXPECT_TRUE(result.IsArray());
    // Elements: 10, 20 (from first record) + 30 (new from second; 20 deduped)
    EXPECT_EQ(result.ArraySize(), 3);
  }
  // TOLIST alongside another reducer in the same GROUPBY
  {
    auto param =
        MakeStages("groupby 1 @n2 reduce tolist 1 @n1 as items reduce count 0");
    auto records = MakeData(4);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    // First reducer output (index 2) is the TOLIST vector
    EXPECT_TRUE(record->fields_.at(2).IsArray());
    EXPECT_EQ(record->fields_.at(2).ArraySize(), 4);
    // Second reducer output (index 3) is the COUNT double
    EXPECT_TRUE(record->fields_.at(3).IsDouble());
    EXPECT_NEAR(*(record->fields_.at(3).AsDouble()), 4.0, .001);
  }
}

// Helper: create a record with a specific n1 value and constant n2 group key.
static std::unique_ptr<Record> RecordWithValue(expr::Value n1, double group) {
  auto rec = std::make_unique<Record>(2);
  rec->fields_[0] = std::move(n1);
  rec->fields_[1] = expr::Value(group);
  return rec;
}

// Helper: create records where n1 has duplicate values.
static RecordSet MakeDuplicateData(size_t distinct, size_t repeats) {
  RecordSet result(nullptr);
  for (size_t r = 0; r < repeats; ++r) {
    for (size_t i = 0; i < distinct; ++i) {
      result.emplace_back(RecordNOfM(i, 1));
    }
  }
  return result;
}

// STDDEV must not lose the spread of values that share a large offset.
TEST_F(AggregateExecTest, StddevReducerPrecisionTest) {
  auto stddev = [&](const std::vector<double> &n1) {
    auto param = MakeStages("groupby 1 @n2 reduce stddev 1 @n1");
    RecordSet records(nullptr);
    for (double v : n1) {
      records.emplace_back(RecordWithValue(expr::Value(v), 0));
    }
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    EXPECT_TRUE(record->fields_.at(2).IsDouble());
    return *record->fields_.at(2).AsDouble();
  };
  EXPECT_DOUBLE_EQ(stddev({1e9, 1e9 + 1}), std::sqrt(0.5));
  EXPECT_DOUBLE_EQ(stddev({1e15, 1e15 + 2, 1e15 + 4}), 2.0);
}

TEST_F(AggregateExecTest, CountDistinctishSmallDataset) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  auto records = MakeData(4);
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  // The estimate is deterministic; these 4 values set 4 distinct registers.
  EXPECT_EQ(*(record->fields_.at(2).AsDouble()), 4);
}

TEST_F(AggregateExecTest, CountDistinctishLargeDataset) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  auto records = MakeData(1000);
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  // The estimate is deterministic for the 1000 doubles' bit patterns.
  EXPECT_EQ(*(record->fields_.at(2).AsDouble()), 999);
}

TEST_F(AggregateExecTest, CountDistinctishDuplicates) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  auto records = MakeDuplicateData(10, 5);
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  // 10 distinct values regardless of duplicates
  EXPECT_EQ(*(record->fields_.at(2).AsDouble()), 10);
}

TEST_F(AggregateExecTest, CountDistinctishNilValues) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  RecordSet records(nullptr);
  // 3 real values + 2 nils
  records.emplace_back(RecordWithValue(expr::Value(1.0), 1));
  records.emplace_back(RecordWithValue(expr::Value(), 1));
  records.emplace_back(RecordWithValue(expr::Value(2.0), 1));
  records.emplace_back(RecordWithValue(expr::Value(), 1));
  records.emplace_back(RecordWithValue(expr::Value(3.0), 1));
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  // 3 distinct non-nil values
  EXPECT_EQ(*(record->fields_.at(2).AsDouble()), 3);
}

TEST_F(AggregateExecTest, CountDistinctishEmptyGroup) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  auto records = MakeData(0);
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  // Empty input produces no groups
  EXPECT_EQ(records.size(), 0);
}

TEST_F(AggregateExecTest, CountDistinctishAllNilGroup) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  RecordSet records(nullptr);
  records.emplace_back(RecordWithValue(expr::Value(), 1));
  records.emplace_back(RecordWithValue(expr::Value(), 1));
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  // All values are nil, so no register is set.
  EXPECT_EQ(*(record->fields_.at(2).AsDouble()), 0);
}

TEST_F(AggregateExecTest, CountDistinctishSingleValue) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  auto records = MakeData(1);
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  double estimate = *(record->fields_.at(2).AsDouble());
  EXPECT_EQ(estimate, 1);
}

// Every group holds one sketch, so its 12 KB dense registers must be
// allocated only for groups with many distinct values.
TEST_F(AggregateExecTest, CountDistinctishSmallGroupSize) {
  EXPECT_LE(sizeof(HyperLogLog), 64);
}

// Values 0..n-1 set 1023, 1024 and 1025 registers at n = 1055, 1056 and
// 1058, around the switch from the sparse to the dense representation; at
// n = 2668 a register lowered by a colliding value would give 2665. The
// expected values are the dense sketch's estimates.
TEST_F(AggregateExecTest, CountDistinctishSparseToDense) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  for (auto [n, expected] :
       std::vector<std::pair<size_t, double>>{{1055, 1056},
                                              {1056, 1057},
                                              {1058, 1058},
                                              {2668, 2666},
                                              {100000, 100079}}) {
    auto records = MakeData(n);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    ASSERT_EQ(records.size(), 1);
    EXPECT_EQ(*records.pop_front()->fields_.at(2).AsDouble(), expected) << n;
    records = MakeDuplicateData(n, 3);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    ASSERT_EQ(records.size(), 1);
    EXPECT_EQ(*records.pop_front()->fields_.at(2).AsDouble(), expected) << n;
  }
}

TEST_F(AggregateExecTest, CountDistinctishMultipleReducers) {
  auto param = MakeStages(
      "groupby 1 @n2 reduce count_distinctish 1 @n1"
      " reduce count_distinctish 1 @n2");
  auto records = MakeData(4);
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  // First reducer: count_distinctish of n1 (4 distinct values: 0,1,2,3)
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  EXPECT_EQ(*(record->fields_.at(2).AsDouble()), 4);
  // Second reducer: count_distinctish of n2 (1 distinct value: 4)
  EXPECT_TRUE(record->fields_.at(3).IsDouble());
  EXPECT_EQ(*(record->fields_.at(3).AsDouble()), 1);
}

TEST_F(AggregateExecTest, CountDistinctishVsCountDistinct) {
  auto param_distinctish =
      MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  auto param_distinct = MakeStages("groupby 1 @n2 reduce count_distinct 1 @n1");
  auto records_ish = MakeData(20);
  auto records_exact = MakeData(20);
  EXPECT_TRUE((param_distinctish->stages_[0]->Execute(records_ish)).ok());
  EXPECT_TRUE((param_distinct->stages_[0]->Execute(records_exact)).ok());
  EXPECT_EQ(records_ish.size(), 1);
  EXPECT_EQ(records_exact.size(), 1);
  auto rec_ish = records_ish.pop_front();
  auto rec_exact = records_exact.pop_front();
  double approx = *(rec_ish->fields_.at(2).AsDouble());
  double exact = *(rec_exact->fields_.at(2).AsDouble());
  // COUNT_DISTINCT should be exactly 20
  EXPECT_EQ(exact, 20);
  EXPECT_EQ(approx, exact);
}

TEST_F(AggregateExecTest, CountDistinctishArrayValues) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  using expr::Value;
  RecordSet records(nullptr);
  // Each array counts as one value: [1,2], [2,1], [1,2], "x" are 3 distinct.
  records.emplace_back(RecordWithValue(Value({Value(1.0), Value(2.0)}), 1));
  records.emplace_back(RecordWithValue(Value({Value(2.0), Value(1.0)}), 1));
  records.emplace_back(RecordWithValue(Value({Value(1.0), Value(2.0)}), 1));
  records.emplace_back(RecordWithValue(Value("x"), 1));
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  EXPECT_EQ(*(record->fields_.at(2).AsDouble()), 3);
}

// -0.0 and +0.0 are the same double value and must count as one distinct
// value; two different NaN bit patterns must also collapse to one distinct
// value (NaN has no canonical textual form, so only the bit-pattern
// canonicalization makes this deterministic).
TEST_F(AggregateExecTest, CountDistinctishZeroAndNanCanonicalization) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  using expr::Value;
  RecordSet records(nullptr);
  records.emplace_back(RecordWithValue(Value(0.0), 1));
  records.emplace_back(RecordWithValue(Value(-0.0), 1));
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  EXPECT_EQ(*(records.pop_front()->fields_.at(2).AsDouble()), 1);

  uint64_t nan_bits_a = 0x7FF8000000000001ull;
  uint64_t nan_bits_b = 0x7FFFFFFFFFFFFFFFull;
  RecordSet nan_records(nullptr);
  nan_records.emplace_back(
      RecordWithValue(Value(std::bit_cast<double>(nan_bits_a)), 1));
  nan_records.emplace_back(
      RecordWithValue(Value(std::bit_cast<double>(nan_bits_b)), 1));
  EXPECT_TRUE((param->stages_[0]->Execute(nan_records)).ok());
  EXPECT_EQ(nan_records.size(), 1);
  EXPECT_EQ(*(nan_records.pop_front()->fields_.at(2).AsDouble()), 1);
}

// Values that render identically as text must not collide: array [1,2] vs
// string "[1,2]", and bool true vs string "1".
TEST_F(AggregateExecTest, CountDistinctishMixedTypesDoNotCollide) {
  auto param = MakeStages("groupby 1 @n2 reduce count_distinctish 1 @n1");
  using expr::Value;
  RecordSet array_vs_string(nullptr);
  array_vs_string.emplace_back(
      RecordWithValue(Value({Value(1.0), Value(2.0)}), 1));
  array_vs_string.emplace_back(RecordWithValue(Value("[1,2]"), 1));
  EXPECT_TRUE((param->stages_[0]->Execute(array_vs_string)).ok());
  EXPECT_EQ(array_vs_string.size(), 1);
  EXPECT_EQ(*(array_vs_string.pop_front()->fields_.at(2).AsDouble()), 2);

  RecordSet bool_vs_string(nullptr);
  bool_vs_string.emplace_back(RecordWithValue(Value(true), 1));
  bool_vs_string.emplace_back(RecordWithValue(Value("1"), 1));
  EXPECT_TRUE((param->stages_[0]->Execute(bool_vs_string)).ok());
  EXPECT_EQ(bool_vs_string.size(), 1);
  EXPECT_EQ(*(bool_vs_string.pop_front()->fields_.at(2).AsDouble()), 2);
}

/*
TEST_F(AggregateExecTest, testHash) {
  GroupKey key1({expr::Value(1.0), expr::Value(2.0)});
  GroupKey key2({expr::Value(true), expr::Value(), expr::Value(2.0)});
  std::cerr << (key1 == key2) << "\n";
  std::cerr << "Key1: " << key1 << " Key2: " << key2 << "\n";
  EXPECT_TRUE(absl::VerifyTypeImplementsAbslHashCorrectly({
      GroupKey{{expr::Value(0.0)}},
      GroupKey{{expr::Value(1.0), expr::Value(2.0)}},
      GroupKey{{expr::Value("a"), expr::Value("b")}},
      GroupKey{{expr::Value("a"), expr::Value(), expr::Value(2.0)}},
      GroupKey{{expr::Value(true), expr::Value()}},
      GroupKey{{expr::Value(false), expr::Value("1.2")}},
  }));
}
*/
// ---------------------------------------------------------------------------
// CreateRecordsFromNeighbors tests (task 4.2)
// ---------------------------------------------------------------------------

class CreateRecordsFromNeighborsTest : public ValkeySearchTest {
 protected:
  // Build an AggregateParameters with __key at 0, score_as at 1, and the
  // single VR field registered at index 2 (KNN layout) or reusing the score
  // column (non-vector layout). vr_name is the single VR distance field.
  std::unique_ptr<AggregateParameters> MakeParams(
      absl::string_view score_name, const std::string &vr_name,
      bool register_vr_column = true) {
    auto params = std::make_unique<AggregateParameters>(0);

    auto schema = CreateIndexSchema("test_schema", &fake_ctx_).value();
    params->index_schema = schema;

    params->AddRecordAttribute("__key", "__key", "__key",
                               indexes::IndexerType::kNone,
                               expr::Expression::Type::kString);
    params->AddRecordAttribute(score_name, score_name, score_name,
                               indexes::IndexerType::kNone,
                               expr::Expression::Type::kNumber);
    if (register_vr_column && !vr_name.empty()) {
      params->AddRecordAttribute(vr_name, vr_name, vr_name,
                                 indexes::IndexerType::kNone,
                                 expr::Expression::Type::kNumber);
    }
    params->vr_score_field_name_ = vr_name;
    return params;
  }

  indexes::Neighbor MakeNeighbor(absl::string_view key, float distance) {
    auto interned = StringInternStore::Intern(std::string(key));
    return indexes::Neighbor(interned, distance);
  }

  indexes::Neighbor MakeNeighbor(absl::string_view key, float distance,
                                 float score) {
    auto interned = StringInternStore::Intern(std::string(key));
    return indexes::Neighbor(interned, distance, score);
  }
};

// Single VR predicate, neighbor carries its distance in Neighbor::distance:
// the registered VR record field is set to that distance.
TEST_F(CreateRecordsFromNeighborsTest, SingleVrDistancePopulated) {
  // Non-vector VR query layout: the VR field IS the score column, so it lives
  // at index 1 and carries Neighbor::distance.
  auto params = MakeParams("d1", "d1", /*register_vr_column=*/false);
  // index layout: 0=__key, 1=d1 (== score column)

  std::vector<indexes::Neighbor> neighbors;
  neighbors.push_back(MakeNeighbor("k1", 1.5f));

  RecordSet records(params.get());
  VMSDK_EXPECT_OK(
      CreateRecordsFromNeighbors(neighbors, *params, 0, 1, records));

  ASSERT_EQ(records.size(), 1u);
  auto &rec = records.front();

  auto d1_idx = params->record_indexes_by_alias_.at("d1");
  ASSERT_TRUE(rec->fields_.at(d1_idx).IsDouble());
  EXPECT_FLOAT_EQ(static_cast<float>(*rec->fields_.at(d1_idx).AsDouble()),
                  1.5f);
}

// A non-VR OR-branch match outside the radius carries no VR distance
// (has_vr_distance == false); the VR record field is left nil.
TEST_F(CreateRecordsFromNeighborsTest, UnmatchedVrLeavesFieldNil) {
  auto params = MakeParams("__score", "d1");
  // index layout: 0=__key, 1=__score, 2=d1

  std::vector<indexes::Neighbor> neighbors;
  neighbors.push_back(MakeNeighbor("k1", indexes::scoring::PositiveInf()));
  neighbors.back().has_vr_distance = false;

  RecordSet records(params.get());
  VMSDK_EXPECT_OK(
      CreateRecordsFromNeighbors(neighbors, *params, 0, 1, records));

  ASSERT_EQ(records.size(), 1u);
  auto &rec = records.front();
  auto d1_idx = params->record_indexes_by_alias_.at("d1");
  EXPECT_TRUE(rec->fields_.at(d1_idx).IsNil());
}

// Vector query: the score column carries Neighbor::distance, not
// Neighbor::score, even with ADDSCORES set.
TEST_F(CreateRecordsFromNeighborsTest, VectorQueryScoreColumnUsesDistance) {
  auto params = MakeParams("__score", "");
  params->attribute_alias = "vector";
  params->addscores_ = true;

  std::vector<indexes::Neighbor> neighbors;
  neighbors.push_back(MakeNeighbor("k1", 1.5f, 7.0f));

  RecordSet records(params.get());
  VMSDK_EXPECT_OK(
      CreateRecordsFromNeighbors(neighbors, *params, 0, 1, records));

  ASSERT_EQ(records.size(), 1u);
  auto &rec = records.front();
  ASSERT_TRUE(rec->fields_.at(1).IsDouble());
  EXPECT_FLOAT_EQ(static_cast<float>(*rec->fields_.at(1).AsDouble()), 1.5f);
}

// Non-vector query with ADDSCORES: the score column carries Neighbor::score
// while the VR field still carries Neighbor::distance.
TEST_F(CreateRecordsFromNeighborsTest, AddScoresScoreColumnUsesScore) {
  auto params = MakeParams("__score", "d1");
  params->addscores_ = true;
  // index layout: 0=__key, 1=__score, 2=d1

  std::vector<indexes::Neighbor> neighbors;
  neighbors.push_back(MakeNeighbor("k1", 1.5f, 7.0f));

  RecordSet records(params.get());
  VMSDK_EXPECT_OK(
      CreateRecordsFromNeighbors(neighbors, *params, 0, 1, records));

  ASSERT_EQ(records.size(), 1u);
  auto &rec = records.front();
  ASSERT_TRUE(rec->fields_.at(1).IsDouble());
  EXPECT_FLOAT_EQ(static_cast<float>(*rec->fields_.at(1).AsDouble()), 7.0f);
  auto d1_idx = params->record_indexes_by_alias_.at("d1");
  ASSERT_TRUE(rec->fields_.at(d1_idx).IsDouble());
  EXPECT_FLOAT_EQ(static_cast<float>(*rec->fields_.at(d1_idx).AsDouble()),
                  1.5f);
}

TEST_F(AggregateExecTest, FirstValueReducerTest) {
  struct Testcase {
    std::string text_;
    size_t m;
    std::vector<double> values_;
    bool should_succeed;
  };
  Testcase testcases[]{
      // Simple mode: returns first record's value.
      {"groupby 1 @n2 reduce first_value 1 @n1", 4, {0}, true},
      // Sorted ASC: returns value from record with minimum comparison value.
      {"groupby 1 @n2 reduce first_value 3 @n1 BY @n1", 4, {0}, true},
      // Sorted ASC explicit: same result.
      {"groupby 1 @n2 reduce first_value 4 @n1 BY @n1 ASC", 4, {0}, true},
      // Sorted DESC: returns value from record with maximum comparison value.
      {"groupby 1 @n2 reduce first_value 4 @n1 BY @n1 DESC", 4, {3}, true},
      // Case-insensitive BY keyword.
      {"groupby 1 @n2 reduce first_value 3 @n1 by @n1", 4, {0}, true},
      // Case-insensitive direction.
      {"groupby 1 @n2 reduce first_value 4 @n1 BY @n1 desc", 4, {3}, true},
      // Invalid: nargs=2 (BY with no sort field) — parse error.
      {"groupby 1 @n2 reduce first_value 2 @n1 BY", 4, {}, false},
      // Invalid: unrecognised keyword instead of BY — parse error.
      {"groupby 1 @n2 reduce first_value 3 @n1 WITH @n1", 4, {}, false},
      // Invalid: unrecognised direction — parse error.
      {"groupby 1 @n2 reduce first_value 4 @n1 BY @n1 UP", 4, {}, false},
  };

  for (auto &tc : testcases) {
    std::cerr << "FirstValueReducerTest: " << tc.text_ << "\n";
    if (!tc.should_succeed) {
      // Parse errors are now surfaced at parse time, not execution time.
      auto argv = vmsdk::ToValkeyStringVector(tc.text_);
      vmsdk::ArgsIterator itr(argv.data(), argv.size());
      auto params = std::make_unique<AggregateParameters>(0);
      params->parse_vars_.index_interface_ = &fakeIndex;
      params->AddRecordAttribute("n1", "n1", "n1",
                                 indexes::IndexerType::kNumeric,
                                 expr::Expression::Type::kNumber);
      params->AddRecordAttribute("n2", "n2", "n2",
                                 indexes::IndexerType::kNumeric,
                                 expr::Expression::Type::kNumber);
      auto parser = CreateAggregateParser();
      auto result = parser.Parse(*params, itr);
      EXPECT_FALSE(result.ok()) << tc.text_ << ": expected parse failure";
      for (auto *str : argv) {
        ValkeyModule_FreeString(nullptr, str);
      }
      continue;
    }
    auto param = MakeStages(tc.text_);
    auto records = MakeData(tc.m);
    auto status = param->stages_[0]->Execute(records);
    EXPECT_TRUE(status.ok()) << tc.text_ << ": " << status;
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    std::cerr << "Result: " << *record << "\n";
    for (size_t i = 0; i < tc.values_.size(); ++i) {
      EXPECT_TRUE(record->fields_.at(i + 2).IsDouble());
      EXPECT_NEAR(*(record->fields_.at(i + 2).AsDouble()), tc.values_[i], .001);
    }
  }
}

TEST_F(AggregateExecTest, FirstValueReducerEdgeCasesTest) {
  // Empty group produces no results.
  {
    std::cerr << "FirstValueReducerEdgeCasesTest: empty group\n";
    auto param = MakeStages("groupby 1 @n2 reduce first_value 1 @n1");
    RecordSet empty_records(nullptr);
    EXPECT_TRUE(param->stages_[0]->Execute(empty_records).ok());
    EXPECT_EQ(empty_records.size(), 0);
  }

  // All nil comparison values: result is nil.
  {
    std::cerr << "FirstValueReducerEdgeCasesTest: all nil comparison values\n";
    auto param =
        MakeStages("groupby 1 @n2 reduce first_value 4 @n1 BY @n1 ASC");
    RecordSet records(nullptr);
    for (size_t i = 0; i < 4; ++i) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value();
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE(param->stages_[0]->Execute(records).ok());
    ASSERT_EQ(records.size(), 1);
    auto result = records.pop_front();
    std::cerr << "Result: " << *result << "\n";
    EXPECT_TRUE(result->fields_.at(2).IsNil());
  }

  // Nil return value is preserved when that record has the optimal comparison.
  {
    std::cerr << "FirstValueReducerEdgeCasesTest: nil return value preserved\n";
    auto param =
        MakeStages("groupby 1 @n2 reduce first_value 4 @n1 BY @n2 ASC");
    RecordSet records(nullptr);
    // Same group key (n2=1.0) ties on the BY comparison, first-encountered
    // wins, so r1's nil n1 must be preserved rather than overwritten by r2.
    auto r1 = std::make_unique<Record>(2);
    r1->fields_[0] = expr::Value();
    r1->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(r1));
    auto r2 = std::make_unique<Record>(2);
    r2->fields_[0] = expr::Value(100.0);
    r2->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(r2));
    EXPECT_TRUE(param->stages_[0]->Execute(records).ok());
    ASSERT_EQ(records.size(), 1);
    std::cerr << "Results:\n";
    for (auto &rec : records) {
      std::cerr << *rec << "\n";
    }
    // The single group (n2=1.0) should have its first_value result be nil.
    auto &rec = records.front();
    ASSERT_TRUE(rec->fields_.at(1).IsDouble());
    EXPECT_EQ(*rec->fields_.at(1).AsDouble(), 1.0);
    EXPECT_TRUE(rec->fields_.at(2).IsNil());
  }

  // Tie-breaking: first encountered record wins (ASC).
  {
    std::cerr << "FirstValueReducerEdgeCasesTest: tie-breaking ASC\n";
    auto param =
        MakeStages("groupby 1 @n2 reduce first_value 4 @n1 BY @n1 ASC");
    RecordSet records(nullptr);
    for (double v : {10.0, 10.0, 50.0}) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(v);
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE(param->stages_[0]->Execute(records).ok());
    ASSERT_EQ(records.size(), 1);
    auto result = records.pop_front();
    std::cerr << "Result: " << *result << "\n";
    EXPECT_NEAR(*result->fields_.at(2).AsDouble(), 10.0, 0.001);
  }

  // Tie-breaking: first encountered record wins (DESC).
  {
    std::cerr << "FirstValueReducerEdgeCasesTest: tie-breaking DESC\n";
    auto param =
        MakeStages("groupby 1 @n2 reduce first_value 4 @n1 BY @n1 DESC");
    RecordSet records(nullptr);
    for (double v : {50.0, 100.0, 100.0}) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(v);
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE(param->stages_[0]->Execute(records).ok());
    ASSERT_EQ(records.size(), 1);
    auto result = records.pop_front();
    std::cerr << "Result: " << *result << "\n";
    EXPECT_NEAR(*result->fields_.at(2).AsDouble(), 100.0, 0.001);
  }

  // Mixed nil/non-nil comparison values: nils are skipped.
  {
    std::cerr << "FirstValueReducerEdgeCasesTest: mixed nil/non-nil\n";
    auto param =
        MakeStages("groupby 1 @n2 reduce first_value 4 @n1 BY @n1 ASC");
    RecordSet records(nullptr);
    // nil, 50, nil, 100 — minimum non-nil is 50.
    for (auto v : {std::optional<double>{}, std::optional<double>{50.0},
                   std::optional<double>{}, std::optional<double>{100.0}}) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = v ? expr::Value(*v) : expr::Value();
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE(param->stages_[0]->Execute(records).ok());
    ASSERT_EQ(records.size(), 1);
    auto result = records.pop_front();
    std::cerr << "Result: " << *result << "\n";
    EXPECT_NEAR(*result->fields_.at(2).AsDouble(), 50.0, 0.001);
  }

  // Simple mode: a nil first record's value must be returned, not skipped.
  {
    std::cerr
        << "FirstValueReducerEdgeCasesTest: simple mode nil first value\n";
    auto param = MakeStages("groupby 1 @n2 reduce first_value 1 @n1");
    RecordSet records(nullptr);
    // First record's @n1 is nil; subsequent records have non-nil values.
    // The reducer must return nil (the first record's value) and not let later
    // records overwrite it.
    auto r1 = std::make_unique<Record>(2);
    r1->fields_[0] = expr::Value();
    r1->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(r1));
    for (double v : {50.0, 100.0}) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(v);
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE(param->stages_[0]->Execute(records).ok());
    ASSERT_EQ(records.size(), 1);
    auto result = records.pop_front();
    std::cerr << "Result: " << *result << "\n";
    EXPECT_TRUE(result->fields_.at(2).IsNil());
  }
}

TEST_F(AggregateExecTest, FirstValueReducerAscDescDistinctOutputTest) {
  std::cerr << "FirstValueReducerAscDescDistinctOutputTest\n";
  // Two opposite-direction reducers without AS must get distinct output slots.
  auto param = MakeStages(
      "groupby 1 @n2 "
      "reduce first_value 4 @n1 BY @n1 ASC "
      "reduce first_value 4 @n1 BY @n1 DESC");
  auto records = MakeData(4);
  auto status = param->stages_[0]->Execute(records);
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  std::cerr << "Result: " << *record << "\n";
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  EXPECT_NEAR(*record->fields_.at(2).AsDouble(), 0.0, .001);
  ASSERT_GE(record->fields_.size(), 4u);
  EXPECT_TRUE(record->fields_.at(3).IsDouble());
  EXPECT_NEAR(*record->fields_.at(3).AsDouble(), 3.0, .001);
}

TEST_F(AggregateExecTest, QuantileReducerTest) {
  struct Testcase {
    std::string text_;
    size_t m;
    std::vector<double> values_;
  };
  Testcase testcases[]{
      {"groupby 1 @n2 reduce quantile 2 @n1 0.5", 5, {2.0}},
      {"groupby 1 @n2 reduce quantile 2 @n1 0.5", 4, {1.0}},
      {"groupby 1 @n2 reduce quantile 2 @n1 0.0", 4, {0.0}},
      {"groupby 1 @n2 reduce quantile 2 @n1 1.0", 4, {3.0}},
      {"groupby 1 @n2 reduce quantile 2 @n1 0.25", 4, {0.0}},
      {"groupby 1 @n2 reduce quantile 2 @n1 0.75", 4, {2.0}},
      {"groupby 1 @n2 reduce quantile 2 @n1 0.99", 4, {3.0}},
      {"groupby 1 @n2 reduce quantile 2 @n1 0.5", 1, {0.0}},
      {"groupby 1 @n2 reduce quantile 2 @n1 0.5 reduce quantile 2 @n1 0.99",
       4,
       {1.0, 3.0}},
  };
  for (auto &tc : testcases) {
    if (IsVerbose()) {
      std::cerr << "QuantileReducerTest: " << tc.text_ << "\n";
    }
    auto param = MakeStages(tc.text_);
    auto records = MakeData(tc.m);
    for (auto &r : records) {
      if (IsVerbose()) {
        std::cerr << *r << "\n";
      }
    }
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    if (IsVerbose()) {
      std::cerr << "Result: " << *record << "\n";
    }
    for (auto i = 0; i < tc.values_.size(); ++i) {
      EXPECT_TRUE(record->fields_.at(i + 2).IsDouble());
      EXPECT_NEAR(*(record->fields_.at(i + 2).AsDouble()), tc.values_[i], .001);
    }
  }
}

TEST_F(AggregateExecTest, QuantileNilHandlingTest) {
  if (IsVerbose()) {
    std::cerr << "QuantileNilHandlingTest\n";
  }

  RecordSet records(nullptr);
  {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = expr::Value(1.0);
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }
  {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = expr::Value();
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }
  {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = expr::Value(3.0);
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }
  {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = expr::Value(5.0);
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }

  auto param = MakeStages("groupby 1 @n2 reduce quantile 2 @n1 0.5");
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  if (IsVerbose()) {
    std::cerr << "Result: " << *record << "\n";
  }

  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  EXPECT_NEAR(*(record->fields_.at(2).AsDouble()), 3.0, .001);
}

TEST_F(AggregateExecTest, QuantileAllNilTest) {
  if (IsVerbose()) {
    std::cerr << "QuantileAllNilTest\n";
  }

  RecordSet records(nullptr);
  for (int i = 0; i < 3; ++i) {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = expr::Value();
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }

  auto param = MakeStages("groupby 1 @n2 reduce quantile 2 @n1 0.5");
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  if (IsVerbose()) {
    std::cerr << "Result: " << *record << "\n";
  }

  // Redisearch answers nan for a group with no numeric value.
  ASSERT_TRUE(record->fields_.at(2).IsDouble());
  EXPECT_TRUE(std::isnan(*record->fields_.at(2).AsDouble()));
}

TEST_F(AggregateExecTest, QuantileDuplicateValuesTest) {
  if (IsVerbose()) {
    std::cerr << "QuantileDuplicateValuesTest\n";
  }

  RecordSet records(nullptr);
  std::vector<double> values = {5.0, 5.0, 10.0, 10.0, 15.0};
  for (auto val : values) {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = expr::Value(val);
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }

  auto param = MakeStages("groupby 1 @n2 reduce quantile 2 @n1 0.5");
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  if (IsVerbose()) {
    std::cerr << "Result: " << *record << "\n";
  }

  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  EXPECT_NEAR(*(record->fields_.at(2).AsDouble()), 10.0, .001);
}

TEST_F(AggregateExecTest, QuantileNegativeNumbersTest) {
  if (IsVerbose()) {
    std::cerr << "QuantileNegativeNumbersTest\n";
  }

  RecordSet records(nullptr);
  std::vector<double> values = {-10.0, -5.0, 0.0, 5.0, 10.0};
  for (auto val : values) {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = expr::Value(val);
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }

  auto param = MakeStages("groupby 1 @n2 reduce quantile 2 @n1 0.5");
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  if (IsVerbose()) {
    std::cerr << "Result: " << *record << "\n";
  }

  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  EXPECT_NEAR(*(record->fields_.at(2).AsDouble()), 0.0, .001);
}

TEST_F(AggregateExecTest, QuantileRangeValidationProperty) {
  if (IsVerbose()) {
    std::cerr << "QuantileRangeValidationProperty\n";
  }

  // Test with 50 iterations of invalid quantile values
  std::mt19937 rng(43);
  std::uniform_int_distribution<int> dist_offset(0, 99);

  for (int iteration = 0; iteration < 50; ++iteration) {
    double quantile;
    if (iteration % 2 == 0) {
      // Generate values less than 0
      quantile = -1.0 - dist_offset(rng) / 10.0;
    } else {
      // Generate values greater than 1
      quantile = 1.1 + dist_offset(rng) / 10.0;
    }

    // Attempt to parse QUANTILE reducer with invalid quantile — should fail
    std::string query =
        "groupby 1 @n2 reduce quantile 2 @n1 " + std::to_string(quantile);
    auto argv = vmsdk::ToValkeyStringVector(query);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());

    auto params = std::make_unique<AggregateParameters>(0);
    params->parse_vars_.index_interface_ = &fakeIndex;
    params->AddRecordAttribute("n1", "n1", "n1", indexes::IndexerType::kNumeric,
                               expr::Expression::Type::kNumber);
    params->AddRecordAttribute("n2", "n2", "n2", indexes::IndexerType::kNumeric,
                               expr::Expression::Type::kNumber);

    auto parser = CreateAggregateParser();
    auto result = parser.Parse(*params, itr);

    EXPECT_FALSE(result.ok())
        << "Iteration " << iteration << ": quantile=" << quantile
        << " should be rejected at parse time";

    for (auto *str : argv) {
      ValkeyModule_FreeString(nullptr, str);
    }
  }
}

TEST_F(AggregateExecTest, NilValueExclusionProperty) {
  if (IsVerbose()) {
    std::cerr << "NilValueExclusionProperty\n";
  }

  // Test with 100 iterations of datasets with random nil values
  std::mt19937 rng(44);
  std::uniform_int_distribution<size_t> dist_count(5, 30);
  std::uniform_int_distribution<int> dist_q(0, 100);
  std::uniform_int_distribution<int> dist_nil(0, 9);
  std::uniform_int_distribution<int> dist_val(-500, 499);

  for (int iteration = 0; iteration < 100; ++iteration) {
    // Generate random dataset size (5 to 30 values)
    size_t total_count = dist_count(rng);

    // Generate random quantile (0.0 to 1.0)
    double quantile = dist_q(rng) / 100.0;

    // Generate random values with some nils
    std::vector<double> numeric_values;
    RecordSet records(nullptr);

    for (size_t i = 0; i < total_count; ++i) {
      auto rec = std::make_unique<Record>(2);

      // 30% chance of nil value
      if (dist_nil(rng) < 3) {
        rec->fields_[0] = expr::Value();  // nil
      } else {
        double val = dist_val(rng);
        rec->fields_[0] = expr::Value(val);
        numeric_values.push_back(val);
      }

      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }

    if (numeric_values.empty()) {
      continue;
    }

    std::string query =
        "groupby 1 @n2 reduce quantile 2 @n1 " + std::to_string(quantile);
    auto param = MakeStages(query);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();

    double actual_quantile = std::stod(std::to_string(quantile));
    std::sort(numeric_values.begin(), numeric_values.end());
    double expected = CalculateGKQuantile(numeric_values, actual_quantile);

    EXPECT_TRUE(record->fields_.at(2).IsDouble())
        << "Iteration " << iteration << ": quantile=" << quantile
        << ", total_count=" << total_count
        << ", numeric_count=" << numeric_values.size();
    EXPECT_NEAR(*(record->fields_.at(2).AsDouble()), expected, 0.001)
        << "Iteration " << iteration << ": quantile=" << quantile
        << ", total_count=" << total_count
        << ", numeric_count=" << numeric_values.size();
  }
}

TEST_F(AggregateExecTest, NonNumericValueHandlingProperty) {
  if (IsVerbose()) {
    std::cerr << "NonNumericValueHandlingProperty\n";
  }

  // Test with 50 iterations of datasets with non-numeric string values
  std::mt19937 rng(45);
  std::uniform_int_distribution<size_t> dist_count(5, 20);
  std::uniform_int_distribution<int> dist_q(0, 100);
  std::uniform_int_distribution<int> dist_type(0, 9);
  std::uniform_int_distribution<int> dist_val(-500, 499);

  for (int iteration = 0; iteration < 50; ++iteration) {
    // Generate random dataset size (5 to 20 values)
    size_t total_count = dist_count(rng);

    // Generate random quantile (0.0 to 1.0)
    double quantile = dist_q(rng) / 100.0;

    // Generate random values with some non-numeric strings
    // Note: booleans are converted to 0/1 by AsDouble(), so they count as
    // numeric
    std::vector<double> numeric_values;
    RecordSet records(nullptr);

    for (size_t i = 0; i < total_count; ++i) {
      auto rec = std::make_unique<Record>(2);

      int value_type = dist_type(rng);
      if (value_type < 7) {
        // 70% numeric values
        double val = dist_val(rng);
        rec->fields_[0] = expr::Value(val);
        numeric_values.push_back(val);
      } else {
        // 30% non-numeric string values (should be treated as nil)
        rec->fields_[0] = expr::Value("not_a_number");
      }

      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }

    // Skip if all values are non-numeric
    if (numeric_values.empty()) {
      continue;
    }

    // Execute QUANTILE reducer
    std::string query =
        "groupby 1 @n2 reduce quantile 2 @n1 " + std::to_string(quantile);
    auto param = MakeStages(query);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();

    // Calculate expected result using only numeric values with GK algorithm
    // Use the quantile value that was actually parsed to avoid floating point
    // precision mismatches
    double actual_quantile = std::stod(std::to_string(quantile));
    std::sort(numeric_values.begin(), numeric_values.end());
    double expected = CalculateGKQuantile(numeric_values, actual_quantile);

    // Verify result matches expected (non-numeric strings should be excluded)
    EXPECT_TRUE(record->fields_.at(2).IsDouble())
        << "Iteration " << iteration << ": quantile=" << quantile
        << ", total_count=" << total_count
        << ", numeric_count=" << numeric_values.size();
    EXPECT_NEAR(*(record->fields_.at(2).AsDouble()), expected, 0.001)
        << "Iteration " << iteration << ": quantile=" << quantile
        << ", total_count=" << total_count
        << ", numeric_count=" << numeric_values.size();
  }
}

TEST_F(AggregateExecTest, ArgumentCountValidationProperty) {
  if (IsVerbose()) {
    std::cerr << "ArgumentCountValidationProperty\n";
  }

  // Test with various invalid argument counts
  struct InvalidArgTestCase {
    std::string query;
    std::string description;
  };

  std::vector<InvalidArgTestCase> testcases = {
      // nargs=0 (too few arguments - no property, no quantile)
      {"groupby 1 @n2 reduce quantile 0", "nargs=0 (no arguments)"},
      // nargs=1 (missing quantile value)
      {"groupby 1 @n2 reduce quantile 1 @n1", "nargs=1 (missing quantile)"},
      // nargs=3 (too many arguments)
      {"groupby 1 @n2 reduce quantile 3 @n1 0.5 extra",
       "nargs=3 (too many arguments)"},
      // nargs=4 (way too many arguments)
      {"groupby 1 @n2 reduce quantile 4 @n1 0.5 extra1 extra2",
       "nargs=4 (way too many arguments)"},
  };

  for (const auto &tc : testcases) {
    if (IsVerbose()) {
      std::cerr << "Testing: " << tc.description << "\n";
    }

    auto argv = vmsdk::ToValkeyStringVector(tc.query);
    vmsdk::ArgsIterator itr(argv.data(), argv.size());

    auto params = std::make_unique<AggregateParameters>(0);
    params->parse_vars_.index_interface_ = &fakeIndex;
    EXPECT_EQ(params->AddRecordAttribute("n1", "n1", "n1",
                                         indexes::IndexerType::kNumeric,
                                         expr::Expression::Type::kNumber),
              0);
    EXPECT_EQ(params->AddRecordAttribute("n2", "n2", "n2",
                                         indexes::IndexerType::kNumeric,
                                         expr::Expression::Type::kNumber),
              1);

    auto parser = CreateAggregateParser();
    auto result = parser.Parse(*params, itr);

    // Parser should return an error for invalid argument count
    EXPECT_FALSE(result.ok())
        << "Expected parser error for " << tc.description << " but got success";

    if (!result.ok()) {
      if (IsVerbose()) {
        std::cerr << "Got expected error: " << result << "\n";
      }
      // Verify error message mentions incorrect number of arguments
      std::string error_msg = std::string(result.message());
      EXPECT_TRUE(error_msg.find("incorrect number of arguments") !=
                      std::string::npos ||
                  error_msg.find("argument") != std::string::npos)
          << "Error message should mention arguments: " << error_msg;
    }

    // Free the allocated ValkeyModuleStrings to avoid memory leaks
    for (auto *str : argv) {
      ValkeyModule_FreeString(nullptr, str);
    }
  }

  // Also test that valid argument count (nargs=2) works correctly
  if (IsVerbose()) {
    std::cerr << "Testing: valid nargs=2\n";
  }
  auto param = MakeStages("groupby 1 @n2 reduce quantile 2 @n1 0.5");
  auto records = MakeData(4);
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  if (IsVerbose()) {
    std::cerr << "Valid nargs=2 test passed\n";
  }
}

TEST_F(AggregateExecTest, MultipleReducerIndependenceProperty) {
  if (IsVerbose()) {
    std::cerr << "MultipleReducerIndependenceProperty\n";
  }

  // Test with 100 iterations of random scenarios
  std::mt19937 rng(45);
  std::uniform_int_distribution<size_t> dist_n(5, 50);
  std::uniform_int_distribution<int> dist_q(0, 80);
  std::uniform_int_distribution<int> dist_val(-500, 499);

  int successful_iterations = 0;
  for (int iteration = 0; iteration < 100 && successful_iterations < 100;
       ++iteration) {
    // Generate random dataset size (5 to 50 values)
    size_t n = dist_n(rng);

    // Generate two different random quantiles (avoid 0.0 and 1.0 for now)
    double quantile1 = 0.1 + dist_q(rng) / 100.0;  // 0.1 to 0.9
    double quantile2 = 0.1 + dist_q(rng) / 100.0;  // 0.1 to 0.9

    // Ensure quantiles are different enough
    if (std::abs(quantile1 - quantile2) < 0.05) {
      continue;  // Skip if quantiles are too similar
    }

    // Generate random values
    std::vector<double> values;
    for (size_t i = 0; i < n; ++i) {
      values.push_back(dist_val(rng));  // Values from -500 to 499
    }

    // Test: Multiple reducers on same property with different quantiles
    RecordSet records_same_prop(nullptr);
    for (size_t i = 0; i < n; ++i) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(values[i]);  // @n1
      rec->fields_[1] = expr::Value(1.0);        // @n2 (groupby key)
      records_same_prop.emplace_back(std::move(rec));
    }

    // Format quantiles with limited precision to avoid parsing issues
    char q1_str[32], q2_str[32];
    snprintf(q1_str, sizeof(q1_str), "%.2f", quantile1);
    snprintf(q2_str, sizeof(q2_str), "%.2f", quantile2);

    // Execute query with two QUANTILE reducers on same property
    std::string query_same_prop =
        std::string("groupby 1 @n2 reduce quantile 2 @n1 ") + q1_str +
        " reduce quantile 2 @n1 " + q2_str;
    auto param_same_prop = MakeStages(query_same_prop);
    auto exec_result = param_same_prop->stages_[0]->Execute(records_same_prop);
    if (!exec_result.ok()) {
      ADD_FAILURE() << "Iteration " << iteration
                    << ": Execute failed: " << exec_result;
      continue;
    }

    if (records_same_prop.size() != 1) {
      ADD_FAILURE() << "Iteration " << iteration
                    << ": Expected 1 result record, got "
                    << records_same_prop.size();
      continue;
    }

    auto record_same_prop = records_same_prop.pop_front();

    // Check field count
    if (record_same_prop->fields_.size() != 4) {
      ADD_FAILURE() << "Iteration " << iteration << ": Unexpected field count: "
                    << record_same_prop->fields_.size() << " (expected 4)"
                    << "\nQuery was: " << query_same_prop;
      continue;
    }

    // Calculate expected results independently using GK algorithm
    std::vector<double> sorted_values = values;
    std::sort(sorted_values.begin(), sorted_values.end());

    double expected1 = CalculateGKQuantile(sorted_values, std::stod(q1_str));
    double expected2 = CalculateGKQuantile(sorted_values, std::stod(q2_str));

    // Verify results
    EXPECT_TRUE(record_same_prop->fields_.at(2).IsDouble())
        << "Iteration " << iteration
        << ": First reducer result should be double";
    EXPECT_TRUE(record_same_prop->fields_.at(3).IsDouble())
        << "Iteration " << iteration
        << ": Second reducer result should be double";

    if (!record_same_prop->fields_.at(2).IsDouble() ||
        !record_same_prop->fields_.at(3).IsDouble()) {
      continue;  // Skip comparison if types are wrong
    }

    double result1 = *(record_same_prop->fields_.at(2).AsDouble());
    double result2 = *(record_same_prop->fields_.at(3).AsDouble());

    EXPECT_NEAR(result1, expected1, 0.01)
        << "Iteration " << iteration << ": First reducer result mismatch"
        << " (quantile1=" << q1_str << ", n=" << n << ")";
    EXPECT_NEAR(result2, expected2, 0.01)
        << "Iteration " << iteration << ": Second reducer result mismatch"
        << " (quantile2=" << q2_str << ", n=" << n << ")";

    successful_iterations++;
  }

  EXPECT_GE(successful_iterations, 80)
      << "Expected at least 80 successful iterations, got "
      << successful_iterations;
  if (IsVerbose()) {
    std::cerr << "MultipleReducerIndependenceProperty completed "
              << successful_iterations << " successful iterations\n";
  }
}

TEST_F(AggregateExecTest, NumericPrecisionConsistencyProperty) {
  if (IsVerbose()) {
    std::cerr << "NumericPrecisionConsistencyProperty\n";
  }

  // Test with 100 iterations focusing on numeric precision edge cases
  std::mt19937 rng(46);
  std::uniform_int_distribution<size_t> dist_n(2, 30);
  std::uniform_int_distribution<int> dist_q(0, 100);
  std::uniform_int_distribution<int> dist_type(0, 9);
  std::uniform_int_distribution<int> dist_small(0, 999);
  std::uniform_int_distribution<int> dist_large(0, 999);
  std::uniform_int_distribution<int> dist_decimal(0, 9999);
  std::uniform_int_distribution<int> dist_regular(-500, 499);

  for (int iteration = 0; iteration < 100; ++iteration) {
    // Generate random dataset size (2 to 30 values)
    size_t n = dist_n(rng);

    // Generate random quantile (0.0 to 1.0)
    double quantile = dist_q(rng) / 100.0;

    // Generate values with various numeric characteristics
    std::vector<double> values;
    for (size_t i = 0; i < n; ++i) {
      double val;
      int type = dist_type(rng);

      if (type < 3) {
        // Very small numbers (testing precision near zero)
        val = dist_small(rng) / 1000000.0;  // 0.000001 to 0.001
      } else if (type < 6) {
        // Very large numbers (testing large value precision)
        val = dist_large(rng) * 1000000.0;  // Up to billions
      } else if (type < 8) {
        // Numbers with many decimal places
        val = dist_decimal(rng) / 1000.0;  // 0.000 to 9.999
      } else {
        // Regular numbers
        val = dist_regular(rng);  // -500 to 499
      }

      values.push_back(val);
    }

    // Create records
    RecordSet records(nullptr);
    for (auto val : values) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(val);
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }

    // Execute QUANTILE reducer
    std::string query =
        "groupby 1 @n2 reduce quantile 2 @n1 " + std::to_string(quantile);
    auto param = MakeStages(query);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();

    // Calculate expected result using GK algorithm with double precision
    // Use the quantile value that was actually parsed to avoid floating point
    // precision mismatches
    double actual_quantile = std::stod(std::to_string(quantile));
    std::sort(values.begin(), values.end());
    double expected = CalculateGKQuantile(values, actual_quantile);

    // Verify result matches expected with double precision
    EXPECT_TRUE(record->fields_.at(2).IsDouble())
        << "Iteration " << iteration << ": quantile=" << quantile
        << ", n=" << n;

    double result = *(record->fields_.at(2).AsDouble());

    // For double precision, we expect exact match or very close (within machine
    // epsilon) Using relative error tolerance for large numbers, absolute for
    // small
    double tolerance = std::max(std::abs(expected) * 1e-10, 1e-10);
    EXPECT_NEAR(result, expected, tolerance)
        << "Iteration " << iteration << ": quantile=" << quantile << ", n=" << n
        << ", expected=" << expected << ", result=" << result;

    // Verify the result is a valid double (not NaN or infinity for normal
    // inputs)
    EXPECT_FALSE(std::isnan(result))
        << "Iteration " << iteration << ": Result should not be NaN";
    EXPECT_FALSE(std::isinf(result))
        << "Iteration " << iteration
        << ": Result should not be infinity for normal inputs";
  }

  // Test edge cases: infinity and very large numbers
  {
    RecordSet records(nullptr);
    std::vector<double> edge_values = {1.0, 2.0, 3.0, 1e308,
                                       std::numeric_limits<double>::infinity()};

    for (auto val : edge_values) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(val);
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }

    std::string query = "groupby 1 @n2 reduce quantile 2 @n1 0.5";
    auto param = MakeStages(query);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();

    // Should handle large numbers gracefully (may result in infinity, which is
    // valid IEEE 754)
    EXPECT_TRUE(record->fields_.at(2).IsDouble());
  }

  if (IsVerbose()) {
    std::cerr
        << "NumericPrecisionConsistencyProperty completed 100 iterations\n";
  }
}

TEST_F(AggregateExecTest, QuantileStringNumericValueTest) {
  if (IsVerbose()) {
    std::cerr << "QuantileStringNumericValueTest\n";
  }

  // Test that string values that look like numbers are parsed
  RecordSet records(nullptr);
  for (int i = 0; i < 5; ++i) {
    auto rec = std::make_unique<Record>(2);
    // Use string representation of numbers
    rec->fields_[0] = expr::Value(std::to_string(double(i)));
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }

  auto param = MakeStages("groupby 1 @n2 reduce quantile 2 @n1 0.5");
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  // String numbers should be parsed and produce a valid result
  EXPECT_TRUE(record->fields_.at(2).IsDouble());
  double result = *(record->fields_.at(2).AsDouble());
  // Median of {0,1,2,3,4} should be ~2
  EXPECT_NEAR(result, 2.0, 1.0);
}

TEST_F(AggregateExecTest, QuantileArrayValueTest) {
  // Array elements join the sample one level deep, as in Redisearch: nil,
  // non-numeric and nested-array elements contribute nothing, so the sample
  // is {1, 2, 3, 5}.
  RecordSet records(nullptr);
  using Elements = std::vector<expr::Value>;
  for (auto &value :
       {expr::Value(Elements{expr::Value(5.0), expr::Value("3"), expr::Value(),
                             expr::Value("abc")}),
        expr::Value(1.0),
        expr::Value(Elements{expr::Value(Elements{expr::Value(100.0)}),
                             expr::Value(2.0)})}) {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = value;
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }

  auto param = MakeStages(
      "groupby 1 @n2 reduce quantile 2 @n1 0 reduce quantile 2 @n1 0.5 "
      "reduce quantile 2 @n1 0.75 reduce quantile 2 @n1 1");
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  ASSERT_EQ(records.size(), 1);
  auto record = records.pop_front();
  if (IsVerbose()) {
    std::cerr << "Result: " << *record << "\n";
  }
  std::vector<double> expected{1.0, 2.0, 3.0, 5.0};
  for (size_t i = 0; i < expected.size(); ++i) {
    ASSERT_TRUE(record->fields_.at(i + 2).IsDouble());
    EXPECT_EQ(*record->fields_.at(i + 2).AsDouble(), expected[i]);
  }
}

// Regression test for the Compress() zombie-parent bug.
// Before the fix, each Compress() pass deleted at most one sample because
// merged (g==0) samples were used as merge targets, reviving them.  After the
// fix, a single pass must delete all consecutively-mergeable samples.
TEST_F(AggregateExecTest, CompressBoundedSampleCount) {
  if (IsVerbose()) {
    std::cerr << "CompressBoundedSampleCount\n";
  }

  // Insert enough values to trigger many Flush()+Compress() cycles.
  // With EPSILON=0.01 the GK bound is O((1/ε)·log(ε·N)) ≈ 700 samples for
  // N=100 000.  The buggy implementation retained ~N samples; the fixed one
  // must stay well below N.
  const size_t kN = 100000;
  // kDefaultBufferSize is 500; each flush triggers a compress.
  // We drive inserts through the public ProcessRecord path via Execute().
  // To keep the test self-contained we use a large single group.
  RecordSet records(nullptr);
  for (size_t i = 0; i < kN; ++i) {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] = expr::Value(static_cast<double>(i));
    rec->fields_[1] = expr::Value(1.0);  // single group key
    records.emplace_back(std::move(rec));
  }

  auto param = MakeStages("groupby 1 @n2 reduce quantile 2 @n1 0.5");
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();

  // The median of [0, N) is N/2.  Allow 1% relative error (EPSILON).
  ASSERT_TRUE(record->fields_.at(2).IsDouble());
  double result = *(record->fields_.at(2).AsDouble());
  double expected = static_cast<double>(kN) / 2.0;
  EXPECT_NEAR(result, expected, expected * 0.01)
      << "Median of [0," << kN << ") should be within 1% of " << expected;

  if (IsVerbose()) {
    std::cerr << "CompressBoundedSampleCount passed, median=" << result << "\n";
  }
}

// Regression test: Compress() must keep the sample count bounded relative to
// inserts, not merely produce a correct answer.
TEST_F(AggregateExecTest, QuantileCompressBoundsSampleMemory) {
  const size_t kN = 100000;
  QuantileStats *stats = nullptr;
  auto reducer = MakeQuantileReducer(0.5, stats);
  ASSERT_NE(stats, nullptr);
  auto instance = reducer->MakeInstance();

  ArgVector args(1);
  for (size_t i = 0; i < kN; ++i) {
    args[0] = expr::Value(static_cast<double>(i));
    instance->ProcessRecord(args);
  }
  // Force a final flush+compress so samples_merged reflects the whole input.
  instance->GetResult();

  EXPECT_EQ(stats->insert_count, kN);
  // insert_count - samples_merged is the live sample count left after
  // compression; the GK bound for EPSILON=0.01 keeps this well under 1500,
  // whereas a no-op Compress() leaves samples_merged at 0 (live count ==
  // insert_count), failing this bound.
  EXPECT_LT(stats->insert_count - stats->samples_merged, 1500)
      << "insert_count=" << stats->insert_count
      << " samples_merged=" << stats->samples_merged;
}

// Distance from rank ceil(q * n) to the ranks `value` occupies in `sorted`.
static double QuantileRankError(const std::vector<double> &sorted, double value,
                                double q) {
  auto lo = std::lower_bound(sorted.begin(), sorted.end(), value);
  auto hi = std::upper_bound(sorted.begin(), sorted.end(), value);
  EXPECT_NE(lo, hi) << value << " is not an input value";
  double first = static_cast<double>(lo - sorted.begin()) + 1;
  double last = static_cast<double>(hi - sorted.begin());
  double target = std::max(1.0, std::ceil(q * sorted.size()));
  return std::max({0.0, first - target, target - last});
}

// Fisher-Yates shuffle driven by a 64-bit LCG, so that the same order can be
// generated outside C++ to load it into Redis.
static void LcgShuffle(std::vector<double> &values, uint64_t seed) {
  for (size_t i = values.size() - 1; i > 0; --i) {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    std::swap(values[i], values[(seed >> 33) % (i + 1)]);
  }
}

// Once the buffer has been flushed the result depends on the input order.
// The expected values are what Redis 8.10.2 returns when fed the same order
// (@v holds the value, @o its position):
//   FT.AGGREGATE idx * LOAD 2 @v @o SORTBY 2 @o ASC MAX 10000
//     GROUPBY 0 REDUCE QUANTILE 2 @v <q> AS r ...
TEST_F(AggregateExecTest, QuantileMatchesRedisForUnsortedInput) {
  const size_t kN = 10000;
  const std::vector<std::string> kQs = {"0.001", "0.01", "0.05", "0.1", "0.25",
                                        "0.5",   "0.75", "0.9",  "0.99"};
  std::vector<double> sorted(kN);
  for (size_t i = 0; i < kN; ++i) {
    sorted[i] = static_cast<double>(i);
  }
  std::vector<double> descending(sorted.rbegin(), sorted.rend());
  std::vector<double> shuffled = sorted;
  LcgShuffle(shuffled, 1);
  struct {
    const char *name;
    const std::vector<double> &values;
    std::vector<double> expected;
  } cases[] = {
      {"descending",
       descending,
       {10, 101, 497, 997, 2518, 5018, 7518, 9019, 9844}},
      {"shuffled", shuffled, {10, 100, 501, 999, 2484, 5019, 7474, 9053, 9803}},
  };
  std::string query = "groupby 1 @n2";
  for (const auto &q : kQs) {
    query += " reduce quantile 2 @n1 " + q;
  }
  for (const auto &tc : cases) {
    RecordSet records(nullptr);
    for (double v : tc.values) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(v);
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }
    auto param = MakeStages(query);
    ASSERT_TRUE(param->stages_[0]->Execute(records).ok());
    ASSERT_EQ(records.size(), 1);
    auto record = records.pop_front();
    for (size_t i = 0; i < kQs.size(); ++i) {
      double result = record->fields_.at(2 + i).AsDouble().value_or(-1);
      EXPECT_EQ(result, tc.expected[i]) << tc.name << " q=" << kQs[i];
      EXPECT_LE(QuantileRankError(sorted, result, std::stod(kQs[i])),
                kQuantileEpsilon * kN)
          << tc.name << " q=" << kQs[i];
    }
  }
}

// The biased-quantile guarantee: the returned value's rank is within
// ε·rank of the target rank, checked against exact ranks of the sorted input.
// The +1 absorbs integer ranks where ε·rank < 1.
TEST_F(AggregateExecTest, QuantileRankErrorWithinBiasedBound) {
  const std::vector<double> kQs = {0, 0.001, 0.01, 0.1, 0.5, 0.9, 0.99, 1};
  for (size_t n : {1000, 10000}) {
    std::mt19937 rng(n);
    std::vector<std::pair<const char *, std::vector<double>>> cases;
    std::vector<double> v(n);
    for (size_t i = 0; i < n; ++i) v[i] = i;
    cases.emplace_back("ascending", v);
    cases.emplace_back("descending", std::vector<double>(v.rbegin(), v.rend()));
    std::shuffle(v.begin(), v.end(), rng);
    cases.emplace_back("shuffled", v);
    for (size_t i = 0; i < n; ++i) v[i] = i % 10;
    std::shuffle(v.begin(), v.end(), rng);
    cases.emplace_back("duplicates", v);

    for (const auto &[name, values] : cases) {
      std::vector<double> sorted = values;
      std::sort(sorted.begin(), sorted.end());
      for (double q : kQs) {
        QuantileStats *stats = nullptr;
        auto reducer = MakeQuantileReducer(q, stats);
        auto instance = reducer->MakeInstance();
        ArgVector args(1);
        for (double x : values) {
          args[0] = expr::Value(x);
          instance->ProcessRecord(args);
        }
        ASSERT_GT(stats->flush_merge_count, 0) << name << " n=" << n;
        auto result = instance->GetResult();
        ASSERT_TRUE(result.IsDouble()) << name << " n=" << n << " q=" << q;
        double target = std::max(1.0, std::ceil(q * n));
        EXPECT_LE(QuantileRankError(sorted, *result.AsDouble(), q),
                  kQuantileEpsilon * target + 1)
            << name << " n=" << n << " q=" << q;
      }
    }
  }
}

TEST_F(AggregateExecTest, QuantileInstrumentationPathCoverage) {
  if (IsVerbose()) {
    std::cerr << "QuantileInstrumentationPathCoverage\n";
  }

  // Create a QuantileReducer via the factory to inspect stats after execution.
  QuantileStats *stats = nullptr;
  auto reducer = MakeQuantileReducer(0.5, stats);
  ASSERT_NE(stats, nullptr);

  // Create an instance and feed it values directly.
  auto instance = reducer->MakeInstance();

  // Initially all counters should be zero.
  EXPECT_EQ(stats->flush_initial_count, 0);
  EXPECT_EQ(stats->flush_merge_count, 0);
  EXPECT_EQ(stats->compress_count, 0);
  EXPECT_EQ(stats->insert_count, 0);
  EXPECT_EQ(stats->samples_merged, 0);

  // Insert enough values to trigger the first flush and compress.
  // kDefaultBufferSize is 500, so inserting 500 values triggers flush+compress.
  ArgVector args(1);
  for (int i = 0; i < 500; ++i) {
    args[0] = expr::Value(static_cast<double>(i));
    instance->ProcessRecord(args);
  }

  EXPECT_EQ(stats->insert_count, 500);
  EXPECT_EQ(stats->flush_initial_count, 1);
  EXPECT_EQ(stats->flush_merge_count, 0);
  EXPECT_EQ(stats->compress_count, 1);

  // Insert another batch to trigger a merge flush and second compress.
  for (int i = 500; i < 1000; ++i) {
    args[0] = expr::Value(static_cast<double>(i));
    instance->ProcessRecord(args);
  }

  EXPECT_EQ(stats->insert_count, 1000);
  EXPECT_EQ(stats->flush_initial_count, 1);
  EXPECT_EQ(stats->flush_merge_count, 1);
  EXPECT_GE(stats->compress_count, 2);

  // Verify compression actually merged some samples.
  EXPECT_GT(stats->samples_merged, 0)
      << "Compression should have merged at least some samples";

  // Verify the result is still correct.
  auto result = instance->GetResult();
  ASSERT_TRUE(result.IsDouble());
  double median = *result.AsDouble();
  double expected = 500.0;  // Median of [0, 1000) ≈ 500
  EXPECT_NEAR(median, expected, expected * kQuantileEpsilon)
      << "Median should be within epsilon of " << expected;

  if (IsVerbose()) {
    std::cerr << "QuantileInstrumentationPathCoverage passed: "
              << "flushes(init=" << stats->flush_initial_count
              << ", merge=" << stats->flush_merge_count
              << "), compress=" << stats->compress_count
              << ", inserts=" << stats->insert_count
              << ", merged=" << stats->samples_merged << "\n";
  }
}

// Extracts the elements from a RANDOM_SAMPLE reducer result (Value::Array).
static std::vector<expr::Value> GetSampleArray(const expr::Value &value) {
  EXPECT_TRUE(value.IsArray()) << "Expected vector Value";
  if (!value.IsArray()) {
    return {};
  }
  auto vec = value.GetArray();
  return std::vector<expr::Value>(vec->begin(), vec->end());
}

// Checks that every element in `sample` appears in `allowed`.
static void ExpectAllElementsIn(const std::vector<expr::Value> &sample,
                                const std::vector<std::string> &allowed) {
  for (const auto &elem : sample) {
    std::string elem_str = elem.AsString().value();
    EXPECT_TRUE(std::find(allowed.begin(), allowed.end(), elem_str) !=
                allowed.end())
        << "Sample element \"" << elem_str << "\" not in allowed set";
  }
}

TEST_F(AggregateExecTest, RandomSampleBasicTest) {
  // Edge case: empty record set produces no groups
  {
    auto param = MakeStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 5");
    RecordSet records(nullptr);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 0);
  }

  // Edge case: single value in group
  {
    auto param = MakeStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 5");
    auto records = MakeData(1);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto sample = GetSampleArray(record->fields_.at(2));
    EXPECT_EQ(sample.size(), 1);
    EXPECT_EQ(sample[0].AsString(), expr::Value(0.0).AsString());
  }

  // Sampled values must come from the input set
  {
    auto param = MakeStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 3");
    auto records = MakeData(5);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto sample = GetSampleArray(record->fields_.at(2));
    std::vector<std::string> allowed;
    for (int i = 0; i < 5; ++i) {
      allowed.push_back(expr::Value(double(i)).AsString().value());
    }
    ExpectAllElementsIn(sample, allowed);
  }

  // Sample size == group size: all elements selected
  {
    auto param = MakeStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 4");
    auto records = MakeData(4);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto sample = GetSampleArray(record->fields_.at(2));
    EXPECT_EQ(sample.size(), 4);
    std::vector<std::string> all_values;
    for (int i = 0; i < 4; ++i) {
      all_values.push_back(expr::Value(double(i)).AsString().value());
    }
    ExpectAllElementsIn(sample, all_values);
  }

  // Sample size > group size: all elements selected, no duplicates
  {
    auto param = MakeStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 10");
    auto records = MakeData(4);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto sample = GetSampleArray(record->fields_.at(2));
    EXPECT_EQ(sample.size(), 4);
    std::vector<std::string> all_values;
    for (int i = 0; i < 4; ++i) {
      all_values.push_back(expr::Value(double(i)).AsString().value());
    }
    ExpectAllElementsIn(sample, all_values);
  }
}

TEST_F(AggregateExecTest, RandomSampleNilHandlingTest) {
  // Mixed nil and non-nil: only non-nil values should be sampled
  auto param = MakeStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 3");
  RecordSet records(nullptr);
  // 3 non-nil values at indices 0, 2, 4
  for (int i = 0; i < 5; ++i) {
    auto rec = std::make_unique<Record>(2);
    rec->fields_[0] =
        (i % 2 == 0) ? expr::Value(double(i)) : expr::Value();  // nil
    rec->fields_[1] = expr::Value(1.0);
    records.emplace_back(std::move(rec));
  }
  EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
  EXPECT_EQ(records.size(), 1);
  auto record = records.pop_front();
  auto sample = GetSampleArray(record->fields_.at(2));
  EXPECT_EQ(sample.size(), 3);
  std::vector<std::string> allowed;
  for (int i : {0, 2, 4}) {
    allowed.push_back(expr::Value(double(i)).AsString().value());
  }
  ExpectAllElementsIn(sample, allowed);
}

TEST_F(AggregateExecTest, RandomSampleTypeHandlingTest) {
  // String values: type is preserved in output
  {
    auto param = MakeStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 3");
    RecordSet records(nullptr);
    std::vector<std::string> allowed;
    for (int i = 0; i < 5; ++i) {
      auto rec = std::make_unique<Record>(2);
      std::string val = std::string("str") + std::to_string(i);
      allowed.push_back(val);
      rec->fields_[0] = expr::Value(std::move(val));
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto sample = GetSampleArray(record->fields_.at(2));
    EXPECT_EQ(sample.size(), 3);
    ExpectAllElementsIn(sample, allowed);
  }

  // Mixed types: no nil in output, types preserved
  {
    auto param = MakeStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 4");
    RecordSet records(nullptr);
    std::vector<std::string> allowed;
    for (int i = 0; i < 6; ++i) {
      auto rec = std::make_unique<Record>(2);
      if (i % 2 == 0) {
        rec->fields_[0] = expr::Value(double(i));
        allowed.push_back(expr::Value(double(i)).AsString().value());
      } else {
        std::string val = std::string("str") + std::to_string(i);
        allowed.push_back(val);
        rec->fields_[0] = expr::Value(std::move(val));
      }
      rec->fields_[1] = expr::Value(1.0);
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto sample = GetSampleArray(record->fields_.at(2));
    EXPECT_EQ(sample.size(), 4);
    ExpectAllElementsIn(sample, allowed);
  }
}

TEST_F(AggregateExecTest, RandomSampleMultipleReducersTest) {
  {
    auto param = MakeStages(
        "groupby 1 @n2 "
        "reduce RANDOM_SAMPLE 2 @n1 3 "
        "reduce RANDOM_SAMPLE 2 @n1 2");
    auto records = MakeData(5);
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 1);
    auto record = records.pop_front();
    auto sample1 = GetSampleArray(record->fields_.at(2));
    auto sample2 = GetSampleArray(record->fields_.at(3));
    EXPECT_EQ(sample1.size(), 3);
    EXPECT_EQ(sample2.size(), 2);
    std::vector<std::string> allowed;
    for (int i = 0; i < 5; ++i) {
      allowed.push_back(expr::Value(double(i)).AsString().value());
    }
    ExpectAllElementsIn(sample1, allowed);
    ExpectAllElementsIn(sample2, allowed);
  }
}

TEST_F(AggregateExecTest, RandomSampleGroupByTest) {
  {
    auto param = MakeStages("groupby 1 @n1 reduce RANDOM_SAMPLE 2 @n2 2");
    RecordSet records(nullptr);
    // 6 records, 3 groups (n1 values 0,1,2), each group has 2 records
    for (int i = 0; i < 6; ++i) {
      auto rec = std::make_unique<Record>(2);
      rec->fields_[0] = expr::Value(double(i % 3));  // 3 groups
      rec->fields_[1] = expr::Value(double(i));
      records.emplace_back(std::move(rec));
    }
    EXPECT_TRUE((param->stages_[0]->Execute(records)).ok());
    EXPECT_EQ(records.size(), 3);
    for (auto &rec : records) {
      auto sample = GetSampleArray(rec->fields_.at(2));
      EXPECT_EQ(sample.size(), 2);
    }
  }
}

TEST_F(AggregateExecTest, RandomSampleParseErrorsTest) {
  // Negative sample size is rejected at parse time.
  {
    auto status = TryParseStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 -5");
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  }

  // Sample size above kMaxSampleSize is rejected.
  {
    auto status =
        TryParseStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 1001");
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kOutOfRange);
  }

  // Non-integer sample size is rejected.
  {
    auto status =
        TryParseStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 1.5");
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  }

  // Wrong argument count (1 instead of 2) is rejected.
  {
    auto status = TryParseStages("groupby 1 @n2 reduce RANDOM_SAMPLE 1 @n1");
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kOutOfRange);
  }

  // Sample size zero is accepted (empty sample is a valid result).
  {
    auto status = TryParseStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 0");
    EXPECT_TRUE(status.ok()) << status;
  }

  // Sample size at the upper bound is accepted.
  {
    auto status =
        TryParseStages("groupby 1 @n2 reduce RANDOM_SAMPLE 2 @n1 1000");
    EXPECT_TRUE(status.ok()) << status;
  }

  // Extra declared arguments beyond 2 are rejected (RANDOM_SAMPLE is
  // fixed-arity 2).
  {
    auto status =
        TryParseStages("groupby 1 @n2 reduce RANDOM_SAMPLE 3 @n1 5 extra");
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kOutOfRange);
  }
}

// ---------------------------------------------------------------------
// The score column beats a stored field of the same name
// ---------------------------------------------------------------------

// StringInternStore::Intern and IndexSchema construction both need the
// main-thread context this fixture establishes.
class NeighborRecordTest : public ValkeySearchTest {
 protected:
  // A neighbor whose stored content carries a field literally named
  // `__score`, which is what `LOAD *` fetches and what the score column would
  // otherwise be overwritten by.
  static indexes::Neighbor NeighborWithFields(
      absl::string_view key, float score,
      const std::vector<std::pair<absl::string_view, absl::string_view>>
          &fields) {
    RecordsMap contents;
    for (const auto &[name, value] : fields) {
      auto identifier = vmsdk::MakeUniqueValkeyString(name);
      auto identifier_view = vmsdk::ToStringView(identifier.get());
      contents.emplace(identifier_view,
                       RecordsMapValue(std::move(identifier),
                                       vmsdk::MakeUniqueValkeyString(value)));
    }
    return indexes::Neighbor(StringInternStore::Intern(key), score,
                             std::move(contents));
  }
};

TEST_F(NeighborRecordTest, LoadAllDoesNotOverwriteTheScoreColumn) {
  auto index_schema = CreateVectorHNSWSchema("index_schema_key", &fake_ctx_);
  ASSERT_TRUE(index_schema.ok()) << index_schema.status();

  AggregateParameters params(0);
  params.index_schema = *index_schema;
  // IsVectorQuery() is `!attribute_alias.empty()`, so this is what makes the
  // score column exist at all.
  params.attribute_alias = "vector";
  params.load_key = true;
  params.loadall_ = true;
  params.no_content = false;
  ASSERT_EQ(params.AddRecordAttribute("__key", "__key", "__key",
                                      indexes::IndexerType::kNone,
                                      expr::Expression::Type::kString),
            AggregateParameters::kKeyColumn);
  ASSERT_EQ(params.AddRecordAttribute("__score", "__score", "__score",
                                      indexes::IndexerType::kNone,
                                      expr::Expression::Type::kNumber),
            AggregateParameters::kScoreColumn);

  std::vector<indexes::Neighbor> neighbors;
  neighbors.push_back(NeighborWithFields(
      "doc:1", 0.25f, {{"__score", "stored"}, {"price", "42"}}));

  RecordSet records(&params);
  VMSDK_EXPECT_OK(CreateRecordsFromNeighbors(
      neighbors, params, AggregateParameters::kKeyColumn,
      AggregateParameters::kScoreColumn, records));

  ASSERT_EQ(records.size(), 1);
  const Record &rec = *records[0];
  // The distance survives: the fetched `__score` field did not land in the
  // column.
  const expr::Value &score = rec.fields_[AggregateParameters::kScoreColumn];
  ASSERT_TRUE(score.IsDouble()) << "score column holds " << score;
  EXPECT_DOUBLE_EQ(*score.AsDouble(), 0.25);

  // And the losing value is dropped rather than emitted a second time:
  // `record_identifiers_` holds `__score`, so step 2 of the conversion skips
  // it. `price` is not a column, so it does pass through.
  for (const auto &extra : rec.extra_fields_) {
    EXPECT_NE(extra.first, "__score");
  }
  EXPECT_EQ(rec.extra_fields_.size(), 1);
}

// ---------------------------------------------------------------------------
// In-stage cancellation
//
// The pipeline used to consult the cancellation token only between stages, so
// a timeout could not take effect until the stage in flight had drained the
// whole record set. These tests drive the stages directly -- no between-stage
// check is involved -- so a cancelled status can only come from a poll inside
// the stage's own record loop.
// ---------------------------------------------------------------------------

namespace {

// Large enough that a stage polls many times before it ends.
constexpr size_t kBigRecordCount = 3000;

RecordSet MakeDataFor(const AggregateParameters *params, size_t m) {
  RecordSet result(params);
  for (size_t i = 0; i < m; ++i) {
    result.emplace_back(RecordNOfM(i, m));
  }
  return result;
}

void ExpectCancelled(const absl::Status &status) {
  EXPECT_TRUE(absl::IsCancelled(status)) << "status is: " << status;
  // The same error the between-stage check produces: a caller must not be able
  // to tell where in the pipeline the cancellation landed.
  EXPECT_EQ(status.message(), "Aggregate operation cancelled due to timeout");
}

}  // namespace

struct AggregateCancelTest : public AggregateExecTest {};

TEST_F(AggregateCancelTest, ApplyStopsMidStage) {
  auto param = MakeStages("APPLY @n1+1 as fred");
  auto token = std::make_shared<PollCountingToken>(0);
  param->cancellation_token = token->token();
  auto records = MakeDataFor(param.get(), kBigRecordCount);
  ExpectCancelled(param->stages_[0]->Execute(records));
  // Stopped inside the loop rather than after draining the input.
  EXPECT_EQ(token->polls(), 1);
}

TEST_F(AggregateCancelTest, FilterStopsMidStage) {
  auto param = MakeStages("FILTER @n1>=0");
  auto token = std::make_shared<PollCountingToken>(1);
  param->cancellation_token = token->token();
  auto records = MakeDataFor(param.get(), kBigRecordCount);
  ExpectCancelled(param->stages_[0]->Execute(records));
  EXPECT_EQ(token->polls(), 2);
}

TEST_F(AggregateCancelTest, GroupByStopsMidStage) {
  auto param = MakeStages("GROUPBY 1 @n1 REDUCE COUNT 0 AS cnt");
  auto token = std::make_shared<PollCountingToken>(0);
  param->cancellation_token = token->token();
  auto records = MakeDataFor(param.get(), kBigRecordCount);
  ExpectCancelled(param->stages_[0]->Execute(records));
  EXPECT_EQ(token->polls(), 1);
}

TEST_F(AggregateCancelTest, SortByHeapPathStopsMidStage) {
  // The default MAX is 10, so this takes the bounded-heap path. Cancel at poll
  // 101: the heap has filled and rejected 90 records, and holds 10.
  auto param = MakeStages("SORTBY 2 @n1 ASC");
  auto token = std::make_shared<PollCountingToken>(100);
  param->cancellation_token = token->token();
  auto records = MakeDataFor(param.get(), kBigRecordCount);
  ExpectCancelled(param->stages_[0]->Execute(records));
  EXPECT_EQ(token->polls(), 101);
  // Cancelling must not leak the raw pointers the heap holds: the drain hands
  // every one of them back under a unique_ptr. The rejected records are gone.
  EXPECT_EQ(records.size(), kBigRecordCount - 100 + 10);
}

TEST_F(AggregateCancelTest, SortByStableSortPathChecksItsBounds) {
  // A MAX above the input size takes the std::stable_sort path, which cannot
  // be interrupted. It is only as responsive as its two end points.
  auto param = MakeStages("SORTBY 2 @n1 ASC MAX 100000");
  auto token = std::make_shared<PollCountingToken>(0);
  param->cancellation_token = token->token();
  auto records = MakeDataFor(param.get(), kBigRecordCount);
  ExpectCancelled(param->stages_[0]->Execute(records));
  EXPECT_EQ(token->polls(), 1);
}

// Everything above must cost the uncancelled path -- plain FT.AGGREGATE's, and
// FT.HYBRID's -- nothing but the poll itself: the same records, in the same
// order, out of every stage.
TEST_F(AggregateCancelTest, UncancelledPipelineIsUnchanged) {
  auto param = MakeStages(
      "APPLY @n1+1 as fred FILTER @fred>1 SORTBY 2 @n1 DESC MAX 100000");
  // Never cancels, however often it is polled.
  auto token =
      std::make_shared<PollCountingToken>(std::numeric_limits<size_t>::max());
  param->cancellation_token = token->token();
  auto records = MakeDataFor(param.get(), kBigRecordCount);
  for (auto &stage : param->stages_) {
    VMSDK_EXPECT_OK(stage->Execute(records));
  }
  // @n1 == 0 fails the filter; the rest come back descending.
  ASSERT_EQ(records.size(), kBigRecordCount - 1);
  for (size_t i = 0; i < records.size(); ++i) {
    ASSERT_TRUE(records[i]->fields_[0].IsDouble());
    EXPECT_DOUBLE_EQ(*records[i]->fields_[0].AsDouble(),
                     double(kBigRecordCount - 1 - i));
  }
  EXPECT_GT(token->polls(), 0u);
}

// The stages must stay usable with a default token: FT.AGGREGATE builds its
// parameters with no timeout in some paths, and the unit tests above this one
// pass no parameters at all.
TEST_F(AggregateCancelTest, DefaultTokenIsNotCancellable) {
  auto param = MakeStages("FILTER @n1>=0");
  auto records = MakeDataFor(param.get(), kBigRecordCount);
  VMSDK_EXPECT_OK(param->stages_[0]->Execute(records));
  EXPECT_EQ(records.size(), kBigRecordCount);

  auto no_params = MakeData(kBigRecordCount);
  VMSDK_EXPECT_OK(param->stages_[0]->Execute(no_params));
  EXPECT_EQ(no_params.size(), kBigRecordCount);
}

}  // namespace aggregate
}  // namespace valkey_search
