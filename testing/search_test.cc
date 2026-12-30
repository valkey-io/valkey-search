/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/search.h"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "src/attribute_data_type.h"
#include "src/commands/filter_parser.h"
#include "src/coordinator/search_converter.h"
#include "src/index_schema.pb.h"
#include "src/indexes/index_base.h"
#include "src/indexes/numeric.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/tag.h"
#include "src/indexes/text.h"
#include "src/indexes/text/rax_wrapper.h"
#include "src/indexes/vector_base.h"
#include "src/indexes/vector_flat.h"
#include "src/indexes/vector_hnsw.h"
#include "src/metrics.h"
#include "src/query/predicate.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search_options.h"
#include "testing/common.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search {

namespace {

using testing::_;
using testing::TestParamInfo;
using testing::ValuesIn;
using ::valkey_search::indexes::IndexerType;

const char kIndexSchemaName[] = "index_schema_name";
const char kVectorAttributeAlias[] = "vector";
const uint32_t kDialect = 2;
const char kScoreAs[] = "__vector_score";
const int kVectorDimensions = 100;
const size_t kEfRuntime = 30;

auto VectorToStr = [](const std::vector<float> &v) {
  return absl::string_view((char *)v.data(), v.size() * sizeof(float));
};

class MockNumeric : public indexes::Numeric {
 public:
  MockNumeric(const data_model::NumericIndex &numeric_index_proto)
      : indexes::Numeric(numeric_index_proto) {}
  MOCK_METHOD(std::unique_ptr<indexes::Numeric::EntriesFetcher>, Search,
              (const query::NumericPredicate &predicate, bool negate),
              (const, override));
};

class TestedNumericEntriesFetcherIterator
    : public indexes::EntriesFetcherIteratorBase {
 public:
  TestedNumericEntriesFetcherIterator(std::vector<InternedStringPtr> &keys)
      : keys_(std::move(keys)), it_(keys_.begin()) {}
  bool Done() const override { return it_ == keys_.end(); }
  void Next() override { ++it_; }
  const InternedStringPtr &operator*() const override { return *it_; }

 private:
  std::vector<InternedStringPtr> keys_;
  std::vector<InternedStringPtr>::const_iterator it_;
};
// Mock Numeric EntriesFetcher.
// It fetches keys in the range provided at construction time. For example, when
// key_range <1, 3> is provided, it will fetch keys "1", "2", "3".
class TestedNumericEntriesFetcher : public indexes::Numeric::EntriesFetcher {
 public:
  TestedNumericEntriesFetcher(indexes::Numeric::EntriesRange &entries_range,
                              std::pair<size_t, size_t> key_range)
      : indexes::Numeric::EntriesFetcher(
            entries_range, key_range.second - key_range.first + 1),
        key_range_(key_range) {}
  TestedNumericEntriesFetcher(indexes::Numeric::EntriesRange &entries_range,
                              size_t size)
      : indexes::Numeric::EntriesFetcher(entries_range, size) {
    key_range_ = std::make_pair(0, size - 1);
  }
  size_t Size() const override {
    return key_range_.second - key_range_.first + 1;
  }
  size_t GetId() const { return Size(); }

  std::unique_ptr<indexes::EntriesFetcherIteratorBase> Begin() override {
    std::vector<InternedStringPtr> keys;
    for (size_t i = key_range_.first; i <= key_range_.second; ++i) {
      auto interned_key = StringInternStore::Intern(std::to_string(i));
      keys.push_back(interned_key);
    }

    return std::make_unique<TestedNumericEntriesFetcherIterator>(keys);
  }

 private:
  std::pair<size_t, size_t> key_range_;
};

class MockTag : public indexes::Tag {
 public:
  MockTag(const data_model::TagIndex &tag_index_proto)
      : indexes::Tag(tag_index_proto) {}
  MOCK_METHOD(std::unique_ptr<indexes::EntriesFetcherBase>, Search,
              (const query::TagPredicate &predicate, bool negate),
              (const, override));
};

class TestedTagEntriesFetcher : public indexes::Tag::EntriesFetcher {
 public:
  explicit TestedTagEntriesFetcher(size_t size)
      : indexes::Tag::EntriesFetcher(/*matched_slots=*/{},
                                     /*extras=*/{},
                                     /*size=*/size),
        size_(size) {}

  size_t Size() const override { return size_; }
  size_t GetId() const { return size_; }

 private:
  size_t size_;
};

struct EvaluateFilterAsPrimaryTestCase {
  std::string test_name;
  std::string filter;
  size_t evaluate_size{0};
  std::vector<size_t> fetcher_ids;
  std::string expected_tree_structure;
};

class EvaluateFilterAsPrimaryTest
    : public ValkeySearchTestWithParam<EvaluateFilterAsPrimaryTestCase> {};

void InitIndexSchema(MockIndexSchema *index_schema) {
  data_model::NumericIndex numeric_index_proto;

  EXPECT_CALL(*index_schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());

  auto numeric_index_100_10 =
      std::make_shared<MockNumeric>(numeric_index_proto);
  auto numeric_index_100_30 =
      std::make_shared<MockNumeric>(numeric_index_proto);
  VMSDK_EXPECT_OK(index_schema->AddIndex(
      "numeric_index_100_10", "numeric_index_100_10", numeric_index_100_10));
  VMSDK_EXPECT_OK(index_schema->AddIndex(
      "numeric_index_100_30", "numeric_index_100_30", numeric_index_100_30));
  auto numeric_index_100_20 =
      std::make_shared<MockNumeric>(numeric_index_proto);
  auto numeric_index_100_40 =
      std::make_shared<MockNumeric>(numeric_index_proto);
  VMSDK_EXPECT_OK(index_schema->AddIndex(
      "numeric_index_100_20", "numeric_index_100_20", numeric_index_100_20));
  VMSDK_EXPECT_OK(index_schema->AddIndex(
      "numeric_index_100_40", "numeric_index_100_40", numeric_index_100_40));
  static indexes::Numeric::EntriesRange entries_range;

  EXPECT_CALL(*numeric_index_100_10, Search(_, false)).WillRepeatedly([]() {
    return std::make_unique<TestedNumericEntriesFetcher>(entries_range, 10);
  });
  EXPECT_CALL(*numeric_index_100_10, Search(_, true)).WillRepeatedly([]() {
    return std::make_unique<TestedNumericEntriesFetcher>(entries_range, 90);
  });
  EXPECT_CALL(*numeric_index_100_30, Search(_, false)).WillRepeatedly([]() {
    return std::make_unique<TestedNumericEntriesFetcher>(entries_range, 30);
  });
  EXPECT_CALL(*numeric_index_100_30, Search(_, true)).WillRepeatedly([]() {
    return std::make_unique<TestedNumericEntriesFetcher>(entries_range, 70);
  });
  EXPECT_CALL(*numeric_index_100_20, Search(_, false)).WillRepeatedly([]() {
    return std::make_unique<TestedNumericEntriesFetcher>(entries_range, 20);
  });
  EXPECT_CALL(*numeric_index_100_20, Search(_, true)).WillRepeatedly([]() {
    return std::make_unique<TestedNumericEntriesFetcher>(entries_range, 80);
  });
  EXPECT_CALL(*numeric_index_100_40, Search(_, false)).WillRepeatedly([]() {
    return std::make_unique<TestedNumericEntriesFetcher>(entries_range, 40);
  });
  EXPECT_CALL(*numeric_index_100_40, Search(_, true)).WillRepeatedly([]() {
    return std::make_unique<TestedNumericEntriesFetcher>(entries_range, 60);
  });

  data_model::TagIndex tag_index_proto;
  tag_index_proto.set_separator(",");
  tag_index_proto.set_case_sensitive(false);
  auto tag_index_100_15 = std::make_shared<MockTag>(tag_index_proto);

  VMSDK_EXPECT_OK(index_schema->AddIndex("tag_index_100_15", "tag_index_100_15",
                                         tag_index_100_15));
  EXPECT_CALL(*tag_index_100_15, Search(_, false)).WillRepeatedly([]() {
    return std::make_unique<TestedTagEntriesFetcher>(15);
  });
  EXPECT_CALL(*tag_index_100_15, Search(_, true)).WillRepeatedly([]() {
    return std::make_unique<TestedTagEntriesFetcher>(85);
  });
}

TEST_P(EvaluateFilterAsPrimaryTest, ParseParams) {
  const EvaluateFilterAsPrimaryTestCase &test_case = GetParam();
  auto index_schema = CreateIndexSchema(kIndexSchemaName).value();
  InitIndexSchema(index_schema.get());
  TextParsingOptions options{};
  FilterParser parser(*index_schema, test_case.filter, options);
  auto filter_parse_results = parser.Parse();

  // Generate the actual predicate tree structure
  std::string actual_tree =
      PrintPredicateTree(filter_parse_results.value().root_predicate.get());

  // Compare expected vs actual tree structure
  EXPECT_EQ(actual_tree, test_case.expected_tree_structure)
      << "Tree structure mismatch for filter: " << test_case.filter;

  std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> entries_fetchers;
  UnitTestSearchParameters params;
  params.index_schema = index_schema;
  params.filter_parse_results = std::move(filter_parse_results.value());
  params.attribute_alias = "";  // Makes is_vec_query = false
  vmsdk::ReaderMutexLock lock(&params.index_schema->GetTimeSlicedMutex());
  EXPECT_EQ(EvaluateFilterAsPrimary(
                params, params.filter_parse_results.root_predicate.get(),
                entries_fetchers, false),
            test_case.evaluate_size);

  EXPECT_EQ(entries_fetchers.size(), test_case.fetcher_ids.size());
  std::vector<size_t> actual_fetcher_ids;
  while (!entries_fetchers.empty()) {
    auto entry_fetcher = std::move(entries_fetchers.front());
    entries_fetchers.pop();
    auto numeric_fetcher =
        dynamic_cast<const TestedNumericEntriesFetcher *>(entry_fetcher.get());
    if (numeric_fetcher) {
      actual_fetcher_ids.push_back(numeric_fetcher->GetId());
    } else {
      auto tag_fetcher =
          dynamic_cast<const TestedTagEntriesFetcher *>(entry_fetcher.get());
      if (tag_fetcher) {
        actual_fetcher_ids.push_back(tag_fetcher->GetId());
      } else {
        FAIL();
      }
    }
  }
  std::sort(actual_fetcher_ids.begin(), actual_fetcher_ids.end());
  std::vector<size_t> expected_fetcher_ids = test_case.fetcher_ids;
  std::sort(expected_fetcher_ids.begin(), expected_fetcher_ids.end());
  EXPECT_EQ(actual_fetcher_ids, expected_fetcher_ids);
}

INSTANTIATE_TEST_SUITE_P(
    EvaluateFilterAsPrimaryTests, EvaluateFilterAsPrimaryTest,
    ValuesIn<EvaluateFilterAsPrimaryTestCase>({
        {
            .test_name = "single_numeric_10",
            .filter = "@numeric_index_100_10:[1.0 2.0]",
            .evaluate_size = 10,
            .fetcher_ids = {10},
            .expected_tree_structure = "NUMERIC(numeric_index_100_10)\n",
        },
        {
            .test_name = "single_numeric_30",
            .filter = "@numeric_index_100_30:[1.0 2.0]",
            .evaluate_size = 30,
            .fetcher_ids = {30},
            .expected_tree_structure = "NUMERIC(numeric_index_100_30)\n",
        },
        {
            .test_name = "two_numerics_and",
            .filter = "@numeric_index_100_30:[1.0 2.0] "
                      "@numeric_index_100_10:[3.0 4.0]",
            .evaluate_size = 10,
            .fetcher_ids = {10},
            .expected_tree_structure = "AND{\n"

                                       "  NUMERIC(numeric_index_100_30)\n"
                                       "  NUMERIC(numeric_index_100_10)\n"
                                       "}\n",
        },
        {
            .test_name = "two_numerics_or",
            .filter = "@numeric_index_100_30:[1.0 2.0] |"
                      "@numeric_index_100_10:[3.0 4.0]",
            .evaluate_size = 40,
            .fetcher_ids = {10, 30},
            .expected_tree_structure = "OR{\n"
                                       "  NUMERIC(numeric_index_100_30)\n"
                                       "  NUMERIC(numeric_index_100_10)\n"
                                       "}\n",
        },
        {
            .test_name = "single_numeric_negate_10",
            .filter = "-@numeric_index_100_10:[1.0 2.0]",
            .evaluate_size = 90,
            .fetcher_ids = {90},
            .expected_tree_structure = "NOT{\n"
                                       "  NUMERIC(numeric_index_100_10)\n"
                                       "}\n",
        },
        {
            .test_name = "single_numeric_negate_30",
            .filter = "-@numeric_index_100_30:[1.0 2.0]",
            .evaluate_size = 70,
            .fetcher_ids = {70},
            .expected_tree_structure = "NOT{\n"
                                       "  NUMERIC(numeric_index_100_30)\n"
                                       "}\n",
        },
        {
            .test_name = "negate_two_numerics_or",
            .filter = "-(@numeric_index_100_30:[1.0 2.0] |"
                      "@numeric_index_100_10:[3.0 4.0])",
            .evaluate_size = 70,
            .fetcher_ids = {70},
            .expected_tree_structure = "NOT{\n"
                                       "  OR{\n"
                                       "    NUMERIC(numeric_index_100_30)\n"
                                       "    NUMERIC(numeric_index_100_10)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "negate_two_numerics_and",
            .filter = "-(@numeric_index_100_30:[1.0 2.0] "
                      "@numeric_index_100_10:[3.0 4.0])",
            .evaluate_size = 160,
            .fetcher_ids = {70, 90},
            .expected_tree_structure = "NOT{\n"
                                       "  AND{\n"
                                       "    NUMERIC(numeric_index_100_30)\n"
                                       "    NUMERIC(numeric_index_100_10)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "double_negate_two_numerics_or",
            .filter = "-(-(@numeric_index_100_30:[1.0 2.0] |"
                      "@numeric_index_100_10:[3.0 4.0]))",
            .evaluate_size = 40,
            .fetcher_ids = {10, 30},
            .expected_tree_structure = "NOT{\n"
                                       "  NOT{\n"
                                       "    OR{\n"
                                       "      NUMERIC(numeric_index_100_30)\n"
                                       "      NUMERIC(numeric_index_100_10)\n"
                                       "    }\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "highly_nested_and_or_mix",
            .filter = "@tag_index_100_15:{tag1} @tag_index_100_15:{tag2} "
                      "(@numeric_index_100_10:[1.0 2.0] | "
                      "@tag_index_100_15:{tag3} | "
                      "@numeric_index_100_30:[3.0 4.0] | "
                      "@numeric_index_100_20:[3.0 4.0] | "
                      "@numeric_index_100_40:[3.0 4.0] )",
            .evaluate_size = 15,
            .fetcher_ids = {15},
            .expected_tree_structure = "AND{\n"
                                       "  TAG(tag_index_100_15)\n"
                                       "  TAG(tag_index_100_15)\n"
                                       "  OR{\n"
                                       "    NUMERIC(numeric_index_100_10)\n"
                                       "    TAG(tag_index_100_15)\n"
                                       "    NUMERIC(numeric_index_100_30)\n"
                                       "    NUMERIC(numeric_index_100_20)\n"
                                       "    NUMERIC(numeric_index_100_40)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "deeply_nested_with_negation",
            .filter = "@numeric_index_100_30:[1.0 2.0] "
                      "(-(@tag_index_100_15:{tag1} | "
                      "(@numeric_index_100_10:[3.0 4.0] "
                      "@tag_index_100_15:{tag2})))",
            .evaluate_size = 30,
            .fetcher_ids = {30},
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(numeric_index_100_30)\n"
                                       "  NOT{\n"
                                       "    OR{\n"
                                       "      TAG(tag_index_100_15)\n"
                                       "      AND{\n"
                                       "        NUMERIC(numeric_index_100_10)\n"
                                       "        TAG(tag_index_100_15)\n"
                                       "      }\n"
                                       "    }\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "triple_nested_or_and_mix",
            .filter = "(@tag_index_100_15:{tag1} | "
                      "(@numeric_index_100_30:[1.0 2.0] "
                      "(@tag_index_100_15:{tag2} | "
                      "@numeric_index_100_10:[5.0 6.0])))",
            .evaluate_size = 40,
            .fetcher_ids = {15, 15, 10},
            .expected_tree_structure = "OR{\n"
                                       "  TAG(tag_index_100_15)\n"
                                       "  AND{\n"
                                       "    NUMERIC(numeric_index_100_30)\n"
                                       "    OR{\n"
                                       "      TAG(tag_index_100_15)\n"
                                       "      NUMERIC(numeric_index_100_10)\n"
                                       "    }\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "complex_multilevel_nesting",
            .filter = "-(@tag_index_100_15:{tag1} "
                      "(-(@numeric_index_100_30:[1.0 2.0] | "
                      "@numeric_index_100_10:[3.0 4.0]) | "
                      "@tag_index_100_15:{tag2}))",
            .evaluate_size = 125,
            .fetcher_ids = {10, 30, 85},
            .expected_tree_structure =
                "NOT{\n"
                "  AND{\n"
                "    TAG(tag_index_100_15)\n"
                "    OR{\n"
                "      NOT{\n"
                "        OR{\n"
                "          NUMERIC(numeric_index_100_30)\n"
                "          NUMERIC(numeric_index_100_10)\n"
                "        }\n"
                "      }\n"
                "      TAG(tag_index_100_15)\n"
                "    }\n"
                "  }\n"
                "}\n",
        },
    }),
    [](const TestParamInfo<EvaluateFilterAsPrimaryTestCase> &info) {
      return info.param.test_name;
    });

std::shared_ptr<MockIndexSchema> CreateIndexSchemaWithMultipleAttributes(
    const IndexerType vector_indexer_type = indexes::IndexerType::kHNSW,
    data_model::DistanceMetric distance_metric =
        data_model::DISTANCE_METRIC_L2) {
  auto index_schema = CreateIndexSchema(kIndexSchemaName).value();
  EXPECT_CALL(*index_schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());

  // Add vector index
  std::shared_ptr<indexes::VectorBase> vector_index;
  if (vector_indexer_type == IndexerType::kHNSW) {
    vector_index =
        indexes::VectorHNSW<float>::Create(
            CreateHNSWVectorIndexProto(kVectorDimensions, distance_metric, 1000,
                                       10, 300, 30),
            "vector_attribute_identifier",
            data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
            .value();
  } else {
    vector_index =
        indexes::VectorFlat<float>::Create(
            CreateFlatVectorIndexProto(kVectorDimensions, distance_metric, 1000,
                                       250),
            "vector_attribute_identifier",
            data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
            .value();
  }
  VMSDK_EXPECT_OK(index_schema->AddIndex(kVectorAttributeAlias,
                                         kVectorAttributeAlias, vector_index));

  // Add numeric index
  data_model::NumericIndex numeric_index_proto;
  auto numeric_index = std::make_shared<indexes::Numeric>(numeric_index_proto);
  VMSDK_EXPECT_OK(index_schema->AddIndex("numeric", "numeric", numeric_index));

  // Add tag index
  data_model::TagIndex tag_index_proto;
  tag_index_proto.set_separator(",");
  tag_index_proto.set_case_sensitive(false);
  auto tag_index = std::make_shared<indexes::Tag>(tag_index_proto);
  VMSDK_EXPECT_OK(index_schema->AddIndex("tag", "tag", tag_index));

  // Add records
  size_t num_records = 150;
  auto vectors =
      DeterministicallyGenerateVectors(num_records, kVectorDimensions, 10.0);
  for (size_t i = 0; i < num_records; ++i) {
    auto key = std::to_string(i);

    // Add record to vector index
    std::string vector = std::string((char *)vectors[i].data(),
                                     vectors[i].size() * sizeof(float));
    auto interned_key = StringInternStore::Intern(key);
    index_schema->SetIndexMutationSequenceNumber(interned_key, i);

    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*vector_index, interned_key, vector));

    // Add record to numeric index
    auto numeric_value = std::to_string(i);
    VMSDK_EXPECT_OK(
        testing_infra::AddRecord(*numeric_index, interned_key, numeric_value));

    // Add record to tag index
    std::string tag_value = "LT10000";
    if (i < 5) {
      tag_value += ",LT5";
    }
    if (i < 3) {
      tag_value += ",LT3";
    }
    VMSDK_EXPECT_OK(
        testing_infra::AddRecord(*tag_index, interned_key, tag_value));
  }

  return index_schema;
}

struct LocalSearchTestCase {
  std::string test_name;
  int k;  // The number of neighbors to return.
  std::string filter;
  size_t expected_neighbors_size;
  bool is_vector_search_query = true;
};

class LocalSearchTest
    : public ValkeySearchTestWithParam<
          std::tuple<data_model::DistanceMetric, LocalSearchTestCase>> {};

TEST_P(LocalSearchTest, LocalSearchTest) {
  const auto &param = GetParam();
  data_model::DistanceMetric distance_metric = std::get<0>(param);
  const LocalSearchTestCase &test_case = std::get<1>(param);
  auto index_schema = CreateIndexSchemaWithMultipleAttributes(
      indexes::IndexerType::kFlat, distance_metric);
  UnitTestSearchParameters params;
  params.index_schema_name = kIndexSchemaName;
  if (test_case.is_vector_search_query) {
    params.attribute_alias = kVectorAttributeAlias;
  }
  params.score_as = vmsdk::MakeUniqueValkeyString(kScoreAs);
  params.dialect = kDialect;
  params.k = test_case.k;
  params.ef = kEfRuntime;
  std::vector<float> query_vector(kVectorDimensions, 1.0);
  params.query = VectorToStr(query_vector);
  TextParsingOptions options{};
  FilterParser parser(*index_schema, test_case.filter, options);
  params.filter_parse_results = std::move(parser.Parse().value());
  params.index_schema = index_schema;

  auto prefiltering_requests =
      Metrics::GetStats().query_prefiltering_requests_cnt.load();
  auto time_slice_queries = Metrics::GetStats().time_slice_queries.load();
  auto status = Search(params, valkey_search::query::SearchMode::kLocal);

  if (test_case.is_vector_search_query) {
    EXPECT_EQ(prefiltering_requests + 1,
              Metrics::GetStats().query_prefiltering_requests_cnt.load());
  }

  EXPECT_EQ(time_slice_queries + 1,
            Metrics::GetStats().time_slice_queries.load());
  VMSDK_EXPECT_OK(status);
  EXPECT_EQ(params.search_result.neighbors.size(),
            test_case.expected_neighbors_size);
  if (test_case.is_vector_search_query &&
      !params.search_result.neighbors.empty()) {
    if (distance_metric == data_model::DISTANCE_METRIC_COSINE) {
      for (const auto &neighbor : params.search_result.neighbors) {
        EXPECT_GE(neighbor.distance, 0.0f);
        EXPECT_LE(neighbor.distance, 2.0f);
      }
    }
  }
}

INSTANTIATE_TEST_SUITE_P(
    LocalSearchTests, LocalSearchTest,
    testing::Combine(
        testing::ValuesIn({data_model::DISTANCE_METRIC_L2,
                           data_model::DISTANCE_METRIC_COSINE}),
        testing::ValuesIn<LocalSearchTestCase>({
            {
                .test_name = "numeric_filter_k_eligible_candidates",
                .k = 10,
                .filter = "@numeric:[10 20]",
                .expected_neighbors_size = 10,
            },
            {
                .test_name = "numeric_filter_less_than_k_eligible_candidates",
                .k = 10,
                .filter = "@numeric:[99 99]",
                .expected_neighbors_size = 1,
            },
            {
                .test_name = "numeric_filter_no_eligible_candidates",
                .k = 10,
                .filter = "@numeric:[10000 20000]",
                .expected_neighbors_size = 0,
            },
            {
                .test_name = "tag_filter_k_eligible_candidates",
                .k = 5,
                .filter = "@tag:{LT5}",
                .expected_neighbors_size = 5,
            },
            {
                .test_name = "tag_filter_less_than_k_eligible_candidates",
                .k = 5,
                .filter = "@tag:{LT3}",
                .expected_neighbors_size = 3,
            },
            {
                .test_name = "tag_filter_all_candidates_eligible",
                .k = 10,
                .filter = "@tag:{Lt*}",
                .expected_neighbors_size = 10,
            },
            {
                .test_name = "tag_filter_no_eligible_candidates",
                .k = 10,
                .filter = "@tag:{random}",
                .expected_neighbors_size = 0,
            },
            {
                .test_name = "non_vector_numeric_filter_eligible_candidates",
                .filter = "@numeric:[1 10]",
                .expected_neighbors_size = 10,
                .is_vector_search_query = false,
            },
            {
                .test_name = "non_vector_numeric_and_tag_filter",
                .filter = "@numeric:[1 10] @tag:{LT5}",
                .expected_neighbors_size = 4,
                .is_vector_search_query = false,
            },
            {
                .test_name = "non_vector_numeric_or_numeric_filter",
                .filter = "@numeric:[1 10] | @numeric:[21 25]",
                .expected_neighbors_size = 15,
                .is_vector_search_query = false,
            },
        })),
    [](const testing::TestParamInfo<
        std::tuple<data_model::DistanceMetric, LocalSearchTestCase>> &info) {
      return (std::get<0>(info.param) == data_model::DISTANCE_METRIC_L2
                  ? "L2_"
                  : "COSINE_") +
             std::get<1>(info.param).test_name;
    });

TEST_F(ValkeySearchTest,
       HybridPolicyTakesPriorityOverInkeysWithAndWithoutFilter) {
  auto index_schema = CreateIndexSchemaWithMultipleAttributes(
      indexes::IndexerType::kHNSW, data_model::DISTANCE_METRIC_L2);
  UnitTestSearchParameters params;
  params.index_schema_name = kIndexSchemaName;
  params.index_schema = index_schema;
  params.attribute_alias = kVectorAttributeAlias;
  params.score_as = vmsdk::MakeUniqueValkeyString(kScoreAs);
  params.dialect = kDialect;
  params.k = 5;
  std::vector<float> query_vector(kVectorDimensions, 1.0f);
  params.query = VectorToStr(query_vector);
  TextParsingOptions options{};
  FilterParser parser(*index_schema, "@tag:{LT5}", options);
  params.filter_parse_results = std::move(parser.Parse().value());
  params.inkeys = absl::flat_hash_set<std::string>{"0", "1"};

  auto expect_inkeys_results = [&]() {
    ASSERT_EQ(params.search_result.neighbors.size(), 2);
    for (const auto &neighbor : params.search_result.neighbors) {
      EXPECT_TRUE(
          params.inkeys->contains(std::string(neighbor.external_id->Str())));
    }
  };

  auto run_policy = [&](query::HybridPolicy policy, bool expect_prefilter) {
    params.hybrid_policy = policy;
    auto prefiltering_requests =
        Metrics::GetStats().query_prefiltering_requests_cnt.load();
    auto inline_filtering_requests =
        Metrics::GetStats().query_inline_filtering_requests_cnt.load();
    VMSDK_EXPECT_OK(Search(params, query::SearchMode::kLocal));
    expect_inkeys_results();
    EXPECT_EQ(Metrics::GetStats().query_prefiltering_requests_cnt.load(),
              prefiltering_requests + expect_prefilter);
    EXPECT_EQ(Metrics::GetStats().query_inline_filtering_requests_cnt.load(),
              inline_filtering_requests + !expect_prefilter);
  };

  for (bool with_filter : {true, false}) {
    if (!with_filter) {
      params.filter_parse_results = FilterParseResults{};
    }
    run_policy(query::HybridPolicy::kAuto, true);
    run_policy(query::HybridPolicy::kBatches, false);
    run_policy(query::HybridPolicy::kAdHocBruteForce, true);
  }
}

// A hybrid `text=>[KNN]` query must rank by the text relevance score, not by
// the vector distance. Both docs contain "cat": "short" is a one-word document
// (high BM25) but far from the query vector; "long" buries "cat" in a long
// document (low BM25) yet sits exactly on the query vector (distance 0). By KNN
// distance alone "long" would rank first; by text score "short" wins. The
// result order must follow the text score.
TEST_F(ValkeySearchTest, HybridQueryRanksByTextScoreNotVectorDistance) {
  auto schema = CreateIndexSchema(kIndexSchemaName).value();
  EXPECT_CALL(*schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());

  auto vector_index =
      indexes::VectorFlat<float>::Create(
          CreateFlatVectorIndexProto(kVectorDimensions,
                                     data_model::DISTANCE_METRIC_L2, 1000, 250),
          "vector_attribute_identifier",
          data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
          .value();
  VMSDK_EXPECT_OK(schema->AddIndex(kVectorAttributeAlias, kVectorAttributeAlias,
                                   vector_index));

  schema->CreateTextIndexSchema();
  auto text_schema = schema->GetTextIndexSchema();
  auto text = std::make_shared<indexes::Text>(
      CreateTextIndexProto(/*with_suffix_trie=*/true, /*no_stem=*/true, 1.0),
      text_schema);
  VMSDK_EXPECT_OK(schema->AddIndex("text", "text", text));

  auto add_doc = [&](const std::string &key, const std::string &content,
                     float vec_value) {
    auto interned = StringInternStore::Intern(key);
    std::vector<float> vec(kVectorDimensions, vec_value);
    std::string raw_vec((char *)vec.data(), vec.size() * sizeof(float));
    VMSDK_EXPECT_OK(vector_index->AddRecord(
        interned,
        testing_infra::MakeVectorAttributeData(
            interned, StringInternStore::Intern(kVectorAttributeAlias),
            raw_vec)));
    VMSDK_EXPECT_OK(text->AddRecord(
        interned, AttributeData(vmsdk::MakeUniqueValkeyString(content))));
    text_schema->CommitKeyData(interned);
    schema->SetIndexMutationSequenceNumber(interned, 0);
  };
  // "short": short doc (high BM25 for "cat"), far from the query vector.
  add_doc("short", "cat", 5.0f);
  // "long": long doc (low BM25 for "cat"), exactly on the query vector.
  add_doc("long", "cat dog bird fish tree stone river cloud", 1.0f);

  UnitTestSearchParameters params;
  params.index_schema_name = kIndexSchemaName;
  params.index_schema = schema;
  params.attribute_alias = kVectorAttributeAlias;
  params.score_as = vmsdk::MakeUniqueValkeyString(kScoreAs);
  params.dialect = kDialect;
  params.k = 2;
  params.ef = kEfRuntime;
  std::vector<float> query_vector(kVectorDimensions, 1.0f);
  params.query = VectorToStr(query_vector);
  TextParsingOptions options{};
  FilterParser parser(*schema, "@text:cat", options);
  params.filter_parse_results = std::move(parser.Parse().value());

  VMSDK_EXPECT_OK(Search(params, valkey_search::query::SearchMode::kLocal));

  const auto &neighbors = params.search_result.neighbors;
  ASSERT_EQ(neighbors.size(), 2u);
  // Ranked by text score: "short" (higher BM25) before "long".
  EXPECT_EQ(neighbors[0].external_id->Str(), "short");
  EXPECT_EQ(neighbors[1].external_id->Str(), "long");
  // The winner has the higher text score but the LARGER vector distance,
  // confirming distance is not the ranking key.
  EXPECT_GT(neighbors[0].score, neighbors[1].score);
  EXPECT_GT(neighbors[0].distance, neighbors[1].distance);
}

struct FetchFilteredKeysTestCase {
  std::string test_name;
  std::string filter;
  std::vector<std::pair<size_t, size_t>> fetched_key_ranges;
  std::unordered_set<std::string> expected_keys;
};

class FetchFilteredKeysTest
    : public ValkeySearchTestWithParam<FetchFilteredKeysTestCase> {};

TEST_P(FetchFilteredKeysTest, ParseParams) {
  auto index_schema = CreateIndexSchemaWithMultipleAttributes();
  auto vector_index = dynamic_cast<indexes::VectorBase *>(
      index_schema->GetIndex(kVectorAttributeAlias)->get());
  const FetchFilteredKeysTestCase &test_case = GetParam();
  UnitTestSearchParameters params;
  params.index_schema = index_schema;
  TextParsingOptions options{};
  FilterParser parser(*index_schema, test_case.filter, options);
  params.filter_parse_results = std::move(parser.Parse().value());
  params.k = 100;
  auto vectors = DeterministicallyGenerateVectors(1, kVectorDimensions, 10.0);
  params.query =
      std::string((char *)vectors[0].data(), vectors[0].size() * sizeof(float));
  std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> entries_fetchers;
  indexes::Numeric::EntriesRange entries_range;
  for (auto key_range : test_case.fetched_key_ranges) {
    entries_fetchers.push(std::make_unique<TestedNumericEntriesFetcher>(
        entries_range, std::make_pair(key_range.first, key_range.second)));
  }
  query::QueryContext query_ctx(
      *index_schema,
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std));
  auto results = CalcBestMatchingPrefilteredKeys(params, entries_fetchers,
                                                 vector_index, 0, query_ctx);
  auto neighbors = vector_index->CreateReply(results).value();
  EXPECT_EQ(neighbors.size(), test_case.expected_keys.size());
  for (auto it = neighbors.begin(); it != neighbors.end(); ++it) {
    EXPECT_TRUE(
        test_case.expected_keys.contains(std::string(*it->external_id)));
  }
}

INSTANTIATE_TEST_SUITE_P(
    FetchFilteredKeysTests, FetchFilteredKeysTest,
    ValuesIn<FetchFilteredKeysTestCase>({
        {
            .test_name = "base_predicate",
            .filter = "@numeric:[0 4]",
            .fetched_key_ranges = {{0, 4}},
            .expected_keys = {"0", "1", "2", "3", "4"},
        },
        {
            .test_name = "or_predicate",
            .filter = "@numeric:[0 4] | @numeric:[1 6]",
            .fetched_key_ranges = {{0, 4}, {1, 6}},
            .expected_keys = {"0", "1", "2", "3", "4", "5", "6"},
        },
        {
            .test_name = "and_predicate",
            .filter = "@numeric:[0 4] @numeric:[1 6]",
            // Only the entries_fetcher for the smaller set is returned from
            // EvaluateFilterAsPrimary.
            .fetched_key_ranges = {{0, 4}},
            .expected_keys = {"1", "2", "3", "4"},
        },
        // Cases that should not happen. A solved query skips prefilter
        // evaluation, so a fetcher disagreeing with the predicate drives the
        // result: key 0 is returned even though it is outside [1 5].
        {
            .test_name = "base_predicate_mismatch_with_fetched_key_range",
            .filter = "@numeric:[1 5]",
            .fetched_key_ranges = {{0, 4}},
            .expected_keys = {"0", "1", "2", "3", "4"},
        },
    }),
    [](const TestParamInfo<FetchFilteredKeysTestCase> &info) {
      return info.param.test_name;
    });

struct SearchTestCase {
  std::string test_name;
  std::string filter;
  int k;  // The number of neighbors to return.
  std::unordered_set<std::string> expected_keys;
};

class SearchTest : public ValkeySearchTestWithParam<
                       std::tuple<IndexerType, SearchTestCase>> {};

TEST_P(SearchTest, ParseParams) {
  const auto &param = GetParam();
  IndexerType indexer_type = std::get<0>(param);
  SearchTestCase test_case = std::get<1>(param);
  UnitTestSearchParameters params;
  params.index_schema = CreateIndexSchemaWithMultipleAttributes(indexer_type);
  params.index_schema_name = kIndexSchemaName;
  params.attribute_alias = kVectorAttributeAlias;
  params.score_as = vmsdk::MakeUniqueValkeyString(kScoreAs);
  params.dialect = kDialect;
  params.k = test_case.k;
  params.ef = kEfRuntime;
  std::vector<float> query_vector(kVectorDimensions, 0.0);
  params.query = VectorToStr(query_vector);
  if (!test_case.filter.empty()) {
    TextParsingOptions options{};
    FilterParser parser(*params.index_schema, test_case.filter, options);
    params.filter_parse_results = std::move(parser.Parse().value());
  }
  auto status = Search(params, query::SearchMode::kLocal);
  VMSDK_EXPECT_OK(status);
#ifndef SAN_BUILD
  EXPECT_EQ(params.search_result.neighbors.size(),
            test_case.expected_keys.size());
#endif

  for (auto &neighbor : params.search_result.neighbors) {
    EXPECT_TRUE(
        test_case.expected_keys.contains(std::string(*neighbor.external_id)));
  }
}

INSTANTIATE_TEST_SUITE_P(
    SearchTests, SearchTest,
    testing::Combine(
        ValuesIn({IndexerType::kHNSW, IndexerType::kFlat}),
        ValuesIn<SearchTestCase>(
            // Note that the vectors are generated such that vectors with lower
            // indices are closer to the query vector. Hence, the nearest
            // neighbors are expected to be the first k vectors that match the
            // filter.
            {{
                 .test_name = "no_filter",
                 .filter = "",
                 .k = 5,
                 .expected_keys = {"0", "1", "2", "3", "4"},
             },
             {
                 .test_name = "prefix_match_filter",
                 .filter = "@tag:{lT*}",
                 .k = 5,
                 .expected_keys = {"0", "1", "2", "3", "4"},
             },
             {
                 .test_name = "numeric_filter_all_candidates_eligible",
                 .filter = "@numeric:[0 10000]",
                 .k = 5,
                 .expected_keys = {"0", "1", "2", "3", "4"},
             },
             {
                 .test_name = "numeric_filter_k_eligible_candidates",
                 .filter = "@numeric:[0 4]",
                 .k = 5,
                 .expected_keys = {"0", "1", "2", "3", "4"},
             },
             {
                 .test_name = "numeric_filter_less_than_k_eligible_candidates",
                 .filter = "@numeric:[0 2]",
                 .k = 5,
                 .expected_keys = {"0", "1", "2"},
             },
             {
                 .test_name = "numeric_filter_no_eligible_candidates",
                 .filter = "@numeric:[10000 20000]",
                 .k = 5,
                 .expected_keys = {},
             },
             {
                 .test_name = "tag_filter_all_candidates_eligible",
                 .filter = "@tag:{LT10000}",
                 .k = 5,
                 .expected_keys = {"0", "1", "2", "3", "4"},
             },
             {
                 .test_name = "tag_filter_k_eligible_candidates",
                 .filter = "@tag:{LT5}",
                 .k = 5,
                 .expected_keys = {"0", "1", "2", "3", "4"},
             },
             {
                 .test_name = "tag_filter_less_than_k_eligible_candidates",
                 .filter = "@tag:{LT3}",
                 .k = 5,
                 .expected_keys = {"0", "1", "2"},
             },
             {
                 .test_name = "tag_filter_no_eligible_candidates",
                 .filter = "@tag:{random}",
                 .k = 5,
                 .expected_keys = {},
             },
             {
                 .test_name = "or_filter",
                 .filter = "@numeric:[4 100] | @tag:{LT5}",
                 .k = 5,
                 .expected_keys = {"0", "1", "2", "3", "4"},
             },
             {
                 .test_name = "and_filter",
                 .filter = "@numeric:[4 100] @tag:{LT5}",
                 .k = 5,
                 .expected_keys = {"4"},
             },
             // TODO: Add tests where vector, numeric and tag
             // indexes are not aligned.
             {
                 .test_name = "numeric_negate_filter",
                 .filter = "-@numeric:[0 100]",
                 .k = 5,
                 .expected_keys = {"101", "102", "103", "104", "105"},
             },
             {
                 .test_name = "tag_negate_filter",
                 .filter = "-@tag:{LT5}",
                 .k = 5,
                 .expected_keys = {"5", "6", "7", "8", "9"},
             },
             {
                 .test_name = "composite_filter_with_negate",
                 .filter = "-@numeric:[4 100] @tag:{LT5}",
                 .k = 5,
                 .expected_keys = {"0", "1", "2", "3"},
             }})),
    [](const TestParamInfo<std::tuple<IndexerType, SearchTestCase>> &info) {
      std::string test_name = std::get<1>(info.param).test_name;
      test_name +=
          (std::get<0>(info.param) == IndexerType::kHNSW) ? "_hnsw" : "_flat";
      return test_name;
    });

struct IndexedContentTestCase {
  struct TestReturnAttribute {
    std::string identifier;
    std::string alias;
  };
  struct TestIndex {
    std::string attribute_alias;
    std::string attribute_identifier;
    IndexerType indexer_type;
    absl::flat_hash_map<std::string, std::string> contents;
  };
  struct TestNeighbor {
    std::string external_id;
    float score{0.0f};
    std::optional<absl::flat_hash_map<std::string, std::string>>
        attribute_contents;
    indexes::Neighbor ToIndexesNeighbor() const {
      auto string_interned_external_id = StringInternStore::Intern(external_id);
      auto result = indexes::Neighbor{string_interned_external_id, score};
      if (attribute_contents.has_value()) {
        result.attribute_contents = RecordsMap();
        for (auto &attribute : *attribute_contents) {
          result.attribute_contents->emplace(
              attribute.first,
              RecordsMapValue(vmsdk::MakeUniqueValkeyString(attribute.first),
                              vmsdk::MakeUniqueValkeyString(attribute.second)));
        }
      }
      return result;
    }
    static TestNeighbor FromIndexesNeighbor(const indexes::Neighbor &neighbor) {
      TestNeighbor result;
      result.external_id = std::string(*neighbor.external_id);
      result.score = neighbor.score;
      if (neighbor.attribute_contents.has_value()) {
        result.attribute_contents =
            absl::flat_hash_map<std::string, std::string>();
        for (auto &attribute : *neighbor.attribute_contents) {
          result.attribute_contents->emplace(
              attribute.first,
              vmsdk::ToStringView(attribute.second.value.get()));
        }
      }
      return result;
    }
    bool operator==(const TestNeighbor &other) const {
      if (external_id != other.external_id || score != other.score) {
        return false;
      }
      if (attribute_contents.has_value() !=
          other.attribute_contents.has_value()) {
        return false;
      }
      if (!attribute_contents.has_value()) {
        return true;
      }
      if (attribute_contents->size() != other.attribute_contents->size()) {
        return false;
      }
      for (auto &attribute : *attribute_contents) {
        auto it = other.attribute_contents->find(attribute.first);
        if (it == other.attribute_contents->end() ||
            it->second != attribute.second) {
          return false;
        }
      }
      return true;
    }
  };
  std::string test_name;
  bool no_content;
  std::vector<TestReturnAttribute> return_attributes;
  std::vector<TestIndex> indexes;
  absl::StatusOr<std::vector<TestNeighbor>> input;
  absl::StatusOr<std::vector<TestNeighbor>> expected_output;
};

class IndexedContentTest
    : public ValkeySearchTestWithParam<
          std::tuple<data_model::DistanceMetric, IndexedContentTestCase>> {};

TEST_P(IndexedContentTest, MaybeAddIndexedContentTest) {
  auto index_schema = CreateIndexSchema("test_schema").value();
  auto distance_metric = std::get<0>(GetParam());
  auto test_case = std::get<1>(GetParam());
  for (auto &index : test_case.indexes) {
    std::shared_ptr<indexes::IndexBase> index_base;
    switch (index.indexer_type) {
      case IndexerType::kHNSW: {
        data_model::VectorIndex vector_index_proto = CreateHNSWVectorIndexProto(
            kVectorDimensions, distance_metric, 1000, 10, 300, 30);
        auto vector_index =
            indexes::VectorHNSW<float>::Create(
                vector_index_proto, "attribute_identifier_1",
                data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
                .value();
        VMSDK_EXPECT_OK(index_schema->AddIndex(
            index.attribute_alias, index.attribute_identifier, vector_index));
        index_base = vector_index;
        break;
      }
      case IndexerType::kFlat: {
        data_model::VectorIndex vector_index_proto = CreateFlatVectorIndexProto(
            kVectorDimensions, distance_metric, 1000, 250);
        auto flat_index =
            indexes::VectorFlat<float>::Create(
                vector_index_proto, "attribute_identifier_1",
                data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
                .value();
        VMSDK_EXPECT_OK(index_schema->AddIndex(
            index.attribute_alias, index.attribute_identifier, flat_index));
        index_base = flat_index;
        break;
      }
      case IndexerType::kTag: {
        data_model::TagIndex tag_index_proto;
        tag_index_proto.set_separator(",");
        tag_index_proto.set_case_sensitive(false);
        auto tag_index = std::make_shared<indexes::Tag>(tag_index_proto);
        VMSDK_EXPECT_OK(index_schema->AddIndex(
            index.attribute_alias, index.attribute_identifier, tag_index));
        index_base = tag_index;
        break;
      }
      case IndexerType::kNumeric: {
        data_model::NumericIndex numeric_index_proto;
        auto numeric_index =
            std::make_shared<indexes::Numeric>(numeric_index_proto);
        VMSDK_EXPECT_OK(index_schema->AddIndex(
            index.attribute_alias, index.attribute_identifier, numeric_index));
        index_base = numeric_index;
        break;
      }
      default:
        CHECK(false);
    }
    for (auto &content : index.contents) {
      auto key = StringInternStore::Intern(content.first);
      auto value = content.second;
      auto *vector_base = dynamic_cast<indexes::VectorBase *>(index_base.get());
      if (vector_base) {
        VMSDK_EXPECT_OK(
            testing_infra::AddVectorRecord(*vector_base, key, value));
      } else {
        VMSDK_EXPECT_OK(testing_infra::AddRecord(*index_base, key, value));
      }
    }
  }

  UnitTestSearchParameters parameters;
  parameters.index_schema = index_schema;
  for (auto &attribute : test_case.return_attributes) {
    auto identifier = vmsdk::MakeUniqueValkeyString(attribute.identifier);
    auto alias = vmsdk::MakeUniqueValkeyString(attribute.alias);
    parameters.return_attributes.push_back(query::ReturnAttribute{
        .identifier = std::move(identifier), .alias = std::move(alias)});
  }
  parameters.no_content = test_case.no_content;

  absl::StatusOr<std::vector<indexes::Neighbor>> got;
  if (test_case.input.ok()) {
    absl::StatusOr<std::vector<indexes::Neighbor>> neighbors =
        std::vector<indexes::Neighbor>();
    for (auto &neighbor : test_case.input.value()) {
      neighbors->push_back(neighbor.ToIndexesNeighbor());
    }
    got = query::MaybeAddIndexedContent(std::move(neighbors), parameters);
  } else {
    got = query::MaybeAddIndexedContent(test_case.input.status(), parameters);
  }

  if (!got.ok()) {
    EXPECT_EQ(got.status(), test_case.expected_output.status());
  } else {
    VMSDK_EXPECT_OK(test_case.expected_output);
    EXPECT_EQ(got->size(), test_case.expected_output->size());
#ifndef TESTING_TMP_DISABLED
    for (size_t i = 0; i < got->size(); ++i) {
      EXPECT_EQ(IndexedContentTestCase::TestNeighbor::FromIndexesNeighbor(
                    got.value()[i]),
                test_case.expected_output.value()[i]);
    }
#endif  // TESTING_TMP_DISABLED
  }
}

class KnnSortByPrefillTest : public ValkeySearchTest {};

// Collision schema: attribute b's field is a, attribute c's field is b.
TEST_F(KnnSortByPrefillTest, OldCoordinatorGetsNoSortValueFromTheIndex) {
  auto index_schema = CreateIndexSchema("test_schema").value();
  data_model::NumericIndex numeric_index_proto;
  auto b_index = std::make_shared<indexes::Numeric>(numeric_index_proto);
  auto c_index = std::make_shared<indexes::Numeric>(numeric_index_proto);
  VMSDK_EXPECT_OK(index_schema->AddIndex("b", "a", b_index));
  VMSDK_EXPECT_OK(index_schema->AddIndex("c", "b", c_index));
  // The mock returns the alias unchanged by default.
  EXPECT_CALL(*index_schema, GetIdentifier(testing::_))
      .WillRepeatedly([&](absl::string_view alias) {
        return index_schema->IndexSchema::GetIdentifier(alias);
      });
  auto key = StringInternStore::Intern("k1");
  VMSDK_EXPECT_OK(testing_infra::AddRecord(*b_index, key, "7"));
  VMSDK_EXPECT_OK(testing_infra::AddRecord(*c_index, key, "500"));

  for (bool new_coordinator : {true, false}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema = index_schema;
    parameters.attribute_alias = "v";
    parameters.sortby_parameter = query::SortByParameter{.field = "b"};
    parameters.sortby_by_lookup_key = new_coordinator;
    parameters.return_attributes.push_back(query::ReturnAttribute{
        .identifier = vmsdk::MakeUniqueValkeyString("b"),
        .attribute_alias = vmsdk::MakeUniqueValkeyString("c"),
        .alias = vmsdk::MakeUniqueValkeyString("c")});
    std::vector<indexes::Neighbor> neighbors;
    neighbors.push_back(indexes::Neighbor{key, 0.1});
    auto got = query::MaybeAddIndexedContent(std::move(neighbors), parameters);
    VMSDK_EXPECT_OK(got);
    ASSERT_EQ(got->size(), 1);
    ASSERT_TRUE((*got)[0].attribute_contents.has_value());
    std::unordered_map<std::string, std::string> expected{{"b", "500"}};
    if (new_coordinator) {
      expected.emplace("a", "7");
    }
    EXPECT_EQ(ToStringMap(*(*got)[0].attribute_contents), expected)
        << "new_coordinator=" << new_coordinator;
  }
}

// The index never holds TEXT, so those rows are read from the key to sort.
TEST_F(KnnSortByPrefillTest, OnlySortValuesTheIndexCannotHoldAreReadFromKey) {
  auto index_schema = CreateIndexSchema("test_schema").value();
  data_model::NumericIndex numeric_index_proto;
  auto n_index = std::make_shared<indexes::Numeric>(numeric_index_proto);
  auto s_index = std::make_shared<indexes::Numeric>(numeric_index_proto);
  VMSDK_EXPECT_OK(index_schema->AddIndex("n", "n", n_index));
  VMSDK_EXPECT_OK(index_schema->AddIndex("s", "s", s_index));
  index_schema->CreateTextIndexSchema();
  VMSDK_EXPECT_OK(
      index_schema->AddIndex("t", "t",
                             std::make_shared<indexes::Text>(
                                 CreateTextIndexProto(/*with_suffix_trie=*/true,
                                                      /*no_stem=*/true, 1.0),
                                 index_schema->GetTextIndexSchema())));
  EXPECT_CALL(*index_schema, GetIdentifier(testing::_))
      .WillRepeatedly([&](absl::string_view alias) {
        return index_schema->IndexSchema::GetIdentifier(alias);
      });
  auto with_s = StringInternStore::Intern("with_s");
  auto without_s = StringInternStore::Intern("without_s");
  VMSDK_EXPECT_OK(testing_infra::AddRecord(*n_index, with_s, "1"));
  VMSDK_EXPECT_OK(testing_infra::AddRecord(*n_index, without_s, "2"));
  VMSDK_EXPECT_OK(testing_infra::AddRecord(*s_index, with_s, "7"));

  for (const std::string sortby : {"s", "t"}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema = index_schema;
    parameters.attribute_alias = "v";
    parameters.sortby_parameter = query::SortByParameter{.field = sortby};
    parameters.sortby_by_lookup_key = true;
    parameters.return_attributes.push_back(query::ReturnAttribute{
        .identifier = vmsdk::MakeUniqueValkeyString("n"),
        .attribute_alias = vmsdk::MakeUniqueValkeyString("n"),
        .alias = vmsdk::MakeUniqueValkeyString("n")});
    std::vector<indexes::Neighbor> neighbors;
    neighbors.push_back(indexes::Neighbor{with_s, 0.1});
    neighbors.push_back(indexes::Neighbor{without_s, 0.2});
    auto got = query::MaybeAddIndexedContent(std::move(neighbors), parameters);
    VMSDK_EXPECT_OK(got);
    ASSERT_EQ(got->size(), 2);
    if (sortby == "s") {
      ASSERT_TRUE((*got)[0].attribute_contents.has_value());
      ASSERT_TRUE((*got)[1].attribute_contents.has_value());
      std::unordered_map<std::string, std::string> with{{"n", "1"}, {"s", "7"}};
      std::unordered_map<std::string, std::string> without{{"n", "2"}};
      EXPECT_EQ(ToStringMap(*(*got)[0].attribute_contents), with);
      EXPECT_EQ(ToStringMap(*(*got)[1].attribute_contents), without);
    } else {
      EXPECT_FALSE((*got)[0].attribute_contents.has_value());
      EXPECT_FALSE((*got)[1].attribute_contents.has_value());
    }
  }
}

// Field a is indexed as x and z NUMERIC and as y TAG.
TEST_F(KnnSortByPrefillTest, FieldIndexedTwiceGivesOnlyItsOwnSortValue) {
  auto index_schema = CreateIndexSchema("test_schema").value();
  data_model::NumericIndex numeric_index_proto;
  data_model::TagIndex tag_index_proto;
  tag_index_proto.set_separator(",");
  auto x_index = std::make_shared<indexes::Numeric>(numeric_index_proto);
  auto y_index = std::make_shared<indexes::Tag>(tag_index_proto);
  VMSDK_EXPECT_OK(index_schema->AddIndex("x", "a", x_index));
  auto z_index = std::make_shared<indexes::Numeric>(numeric_index_proto);
  VMSDK_EXPECT_OK(index_schema->AddIndex("y", "a", y_index));
  VMSDK_EXPECT_OK(index_schema->AddIndex("z", "a", z_index));
  EXPECT_CALL(*index_schema, GetIdentifier(testing::_))
      .WillRepeatedly([&](absl::string_view alias) {
        return index_schema->IndexSchema::GetIdentifier(alias);
      });
  auto key = StringInternStore::Intern("k1");
  VMSDK_EXPECT_OK(testing_infra::AddRecord(*x_index, key, ".6"));
  VMSDK_EXPECT_OK(testing_infra::AddRecord(*y_index, key, ".6"));
  VMSDK_EXPECT_OK(testing_infra::AddRecord(*z_index, key, ".6"));

  struct Case {
    std::string sortby;
    std::vector<std::string> returned;
    std::optional<std::string> expected_a;
  };
  for (const auto &c : std::vector<Case>{{"y", {"x"}, std::nullopt},
                                         {"y", {"x", "y"}, std::nullopt},
                                         {"x", {"y"}, std::nullopt},
                                         {"y", {"y", "x"}, ".6"},
                                         {"y", {"y"}, ".6"},
                                         {"x", {"x"}, "0.6"},
                                         {"z", {"x"}, "0.6"}}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema = index_schema;
    parameters.attribute_alias = "v";
    parameters.sortby_parameter = query::SortByParameter{.field = c.sortby};
    parameters.sortby_by_lookup_key = true;
    for (const auto &returned : c.returned) {
      parameters.return_attributes.push_back(query::ReturnAttribute{
          .identifier = vmsdk::MakeUniqueValkeyString("a"),
          .attribute_alias = vmsdk::MakeUniqueValkeyString(returned),
          .alias = vmsdk::MakeUniqueValkeyString(returned)});
    }
    std::vector<indexes::Neighbor> neighbors;
    neighbors.push_back(indexes::Neighbor{key, 0.1});
    auto got = query::MaybeAddIndexedContent(std::move(neighbors), parameters);
    VMSDK_EXPECT_OK(got);
    ASSERT_EQ(got->size(), 1);
    std::string where = "SORTBY " + c.sortby + " RETURN";
    for (const auto &returned : c.returned) {
      where += " " + returned;
    }
    if (!c.expected_a.has_value()) {
      EXPECT_FALSE((*got)[0].attribute_contents.has_value()) << where;
      continue;
    }
    ASSERT_TRUE((*got)[0].attribute_contents.has_value()) << where;
    std::unordered_map<std::string, std::string> expected{{"a", *c.expected_a}};
    EXPECT_EQ(ToStringMap(*(*got)[0].attribute_contents), expected) << where;
  }
}

class OldShardSortByRefileKeyTest : public ValkeySearchTest {};

TEST_F(OldShardSortByRefileKeyTest, OnlyHashRowsSortedOnAnAliasAreRefiled) {
  auto index_schema = CreateIndexSchema("test_schema").value();
  data_model::NumericIndex numeric_index_proto;
  VMSDK_EXPECT_OK(index_schema->AddIndex(
      "s", "a", std::make_shared<indexes::Numeric>(numeric_index_proto)));
  VMSDK_EXPECT_OK(index_schema->AddIndex(
      "n", "n", std::make_shared<indexes::Numeric>(numeric_index_proto)));
  EXPECT_CALL(*index_schema, GetIdentifier(testing::_))
      .WillRepeatedly([&](absl::string_view alias) {
        return index_schema->IndexSchema::GetIdentifier(alias);
      });
  struct Case {
    std::optional<std::string> sortby;
    bool all_content;
    std::optional<std::string> expected;
  };
  for (const auto &c : std::vector<Case>{{"s", false, "a"},
                                         {"s", true, std::nullopt},
                                         {"n", false, std::nullopt},
                                         {std::nullopt, false, std::nullopt}}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema = index_schema;
    parameters.all_content = c.all_content;
    if (c.sortby.has_value()) {
      parameters.sortby_parameter = query::SortByParameter{.field = *c.sortby};
    }
    EXPECT_EQ(query::OldShardSortByRefileKey(parameters), c.expected)
        << c.sortby.value_or("<none>") << " all_content=" << c.all_content;
  }
  // RETURN of the sort field: an older shard sent it if the key has it. A
  // field named like the alias: the shard's alias entry may be that field.
  for (const auto &[returned, expected] :
       std::vector<std::pair<std::string, std::optional<std::string>>>{
           {"a", std::nullopt}, {"n", "a"}, {"s", std::nullopt}}) {
    UnitTestSearchParameters parameters;
    parameters.index_schema = index_schema;
    parameters.sortby_parameter = query::SortByParameter{.field = "s"};
    parameters.return_attributes.push_back(query::ReturnAttribute{
        .identifier = vmsdk::MakeUniqueValkeyString(returned),
        .alias = vmsdk::MakeUniqueValkeyString(returned)});
    EXPECT_EQ(query::OldShardSortByRefileKey(parameters), expected)
        << "RETURN " << returned;
  }
  // Every version files a JSON row's sort value under the alias.
  ValkeyModuleCtx fake_ctx;
  EXPECT_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
      .WillRepeatedly(testing::Return(&fake_ctx));
  auto json_schema =
      MockIndexSchema::Create(&fake_ctx, "json_schema", {"json:"},
                              std::make_unique<JsonAttributeDataType>())
          .value();
  VMSDK_EXPECT_OK(json_schema->AddIndex(
      "s", "$.a", std::make_shared<indexes::Numeric>(numeric_index_proto)));
  UnitTestSearchParameters json_parameters;
  json_parameters.index_schema = json_schema;
  json_parameters.sortby_parameter = query::SortByParameter{.field = "s"};
  EXPECT_EQ(query::OldShardSortByRefileKey(json_parameters), std::nullopt);
}

static const char kTestVector0[401] =
    "00000000000000000000000000000000000000000000000000"
    "00000000000000000000000000000000000000000000000000"
    "00000000000000000000000000000000000000000000000000"
    "00000000000000000000000000000000000000000000000000"
    "00000000000000000000000000000000000000000000000000"
    "00000000000000000000000000000000000000000000000000"
    "00000000000000000000000000000000000000000000000000"
    "00000000000000000000000000000000000000000000000000";

static const char kTestVector1[401] =
    "11111111111111111111111111111111111111111111111111"
    "11111111111111111111111111111111111111111111111111"
    "11111111111111111111111111111111111111111111111111"
    "11111111111111111111111111111111111111111111111111"
    "11111111111111111111111111111111111111111111111111"
    "11111111111111111111111111111111111111111111111111"
    "11111111111111111111111111111111111111111111111111"
    "11111111111111111111111111111111111111111111111111";

INSTANTIATE_TEST_SUITE_P(
    IndexedContentTests, IndexedContentTest,
    testing::Combine(
        testing::Values(data_model::DISTANCE_METRIC_L2,
                        data_model::DISTANCE_METRIC_COSINE),
        testing::ValuesIn<IndexedContentTestCase>(
            {
                {
                    .test_name = "no_return_attributes",
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt}}},
                    .expected_output = {{{.external_id = "1",
                                          .score = 0.1,
                                          .attribute_contents = std::nullopt}}},
                },
                {
                    .test_name = "all_non_indexed_return_attributes",
                    .return_attributes = {{.identifier = "1", .alias = "a1"},
                                          {.identifier = "2", .alias = "a2"}},
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt}}},
                    .expected_output = {{{.external_id = "1",
                                          .score = 0.1,
                                          .attribute_contents = std::nullopt}}},
                },
                {
                    .test_name = "some_non_indexed_return_attributes",
                    .return_attributes = {{.identifier = "a1", .alias = "as1"},
                                          {.identifier = "a2", .alias = "as2"}},
                    .indexes =
                        {
                            {
                                .attribute_alias = "a1",
                                .attribute_identifier = "i1",
                                .indexer_type = IndexerType::kTag,
                                .contents = {{"1", "1"}},
                            },
                        },
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt}}},
                    .expected_output = {{{.external_id = "1",
                                          .score = 0.1,
                                          .attribute_contents = std::nullopt}}},
                },
                {
                    .test_name = "no_content",
                    .no_content = true,
                    .indexes =
                        {
                            {
                                .attribute_alias = "a1",
                                .attribute_identifier = "i1",
                                .indexer_type = IndexerType::kTag,
                                .contents = {{"1", "1"}},
                            },
                        },
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt}}},
                    .expected_output = {{{.external_id = "1",
                                          .score = 0.1,
                                          .attribute_contents = std::nullopt}}},
                },
                {
                    .test_name = "tag_indexed_return_attributes",
                    .return_attributes = {{.identifier = "a1", .alias = "as1"},
                                          {.identifier = "a2", .alias = "as2"}},
                    .indexes =
                        {
                            {
                                .attribute_alias = "a1",
                                .attribute_identifier = "i1",
                                .indexer_type = IndexerType::kTag,
                                .contents = {{"1", "1"}},
                            },
                            {
                                .attribute_alias = "a2",
                                .attribute_identifier = "i2",
                                .indexer_type = IndexerType::kTag,
                                .contents = {{"1", "2, abc ,ABC    "}},
                            },
                        },
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt}}},
                    .expected_output = {{{
                        .external_id = "1",
                        .score = 0.1,
                        .attribute_contents =
                            absl::flat_hash_map<std::string, std::string>{
                                {"as1", "1"}, {"as2", "2, abc ,ABC    "}},
                    }}},
                },
                {
                    .test_name = "numeric_indexed_return_attributes",
                    .return_attributes = {{.identifier = "a1", .alias = "as1"},
                                          {.identifier = "a2", .alias = "as2"}},
                    .indexes =
                        {
                            {
                                .attribute_alias = "a1",
                                .attribute_identifier = "i1",
                                .indexer_type = IndexerType::kNumeric,
                                .contents = {{"1", "1.0"}},
                            },
                            {
                                .attribute_alias = "a2",
                                .attribute_identifier = "i2",
                                .indexer_type = IndexerType::kNumeric,
                                .contents = {{"1", "2.0"}},
                            },
                        },
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt}}},
                    .expected_output = {{{
                        .external_id = "1",
                        .score = 0.1,
                        .attribute_contents =
                            absl::flat_hash_map<std::string, std::string>{
                                {"as1", "1"}, {"as2", "2"}},
                    }}},
                },
                {
                    .test_name = "hnsw_indexed_return_attributes",
                    .return_attributes = {{.identifier = "a1", .alias = "as1"},
                                          {.identifier = "a2", .alias = "as2"}},
                    .indexes =
                        {
                            {
                                .attribute_alias = "a1",
                                .attribute_identifier = "i1",
                                .indexer_type = IndexerType::kHNSW,
                                .contents = {{"1", kTestVector0}},
                            },
                            {
                                .attribute_alias = "a2",
                                .attribute_identifier = "i2",
                                .indexer_type = IndexerType::kHNSW,
                                .contents = {{"1", kTestVector1}},
                            },
                        },
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt}}},
                    .expected_output = {{{
                        .external_id = "1",
                        .score = 0.1,
                        .attribute_contents =
                            absl::flat_hash_map<std::string, std::string>{
                                {"as1", kTestVector0}, {"as2", kTestVector1}},
                    }}},
                },
                {
                    .test_name = "flat_indexed_return_attributes",
                    .return_attributes = {{.identifier = "a1", .alias = "as1"},
                                          {.identifier = "a2", .alias = "as2"}},
                    .indexes =
                        {
                            {
                                .attribute_alias = "a1",
                                .attribute_identifier = "i1",
                                .indexer_type = IndexerType::kFlat,
                                .contents = {{"1", kTestVector0}},
                            },
                            {
                                .attribute_alias = "a2",
                                .attribute_identifier = "i2",
                                .indexer_type = IndexerType::kFlat,
                                .contents = {{"1", kTestVector1}},
                            },
                        },
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt}}},
                    .expected_output = {{{
                        .external_id = "1",
                        .score = 0.1,
                        .attribute_contents =
                            absl::flat_hash_map<std::string, std::string>{
                                {"as1", kTestVector0}, {"as2", kTestVector1}},
                    }}},
                },
                {
                    .test_name = "not_ok_input",
                    .return_attributes = {{.identifier = "a1", .alias = "as1"},
                                          {.identifier = "a2", .alias = "as2"}},
                    .input = absl::InternalError("test error"),
                    .expected_output = absl::InternalError("test error"),
                },
                {
                    .test_name = "content_already_exists",
                    .return_attributes = {{.identifier = "a1", .alias = "as1"},
                                          {.identifier = "a2", .alias = "as2"}},
                    .indexes =
                        {
                            {
                                .attribute_alias = "a1",
                                .attribute_identifier = "i1",
                                .indexer_type = IndexerType::kTag,
                                .contents = {{"2", "1"}},
                            },
                            {
                                .attribute_alias = "a2",
                                .attribute_identifier = "i2",
                                .indexer_type = IndexerType::kTag,
                                .contents = {{"2", "2"}},
                            },
                        },
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = absl::flat_hash_map<
                                    std::string, std::string>{{"as1", "1"},
                                                              {"as2", "2"}}},
                               {.external_id = "2",
                                .score = 0.2,
                                .attribute_contents = std::nullopt}}},
                    .expected_output =
                        {{{
                              .external_id = "1",
                              .score = 0.1,
                              .attribute_contents =
                                  absl::flat_hash_map<std::string, std::string>{
                                      {"as1", "1"}, {"as2", "2"}},
                          },
                          {.external_id = "2",
                           .score = 0.2,
                           .attribute_contents =
                               absl::flat_hash_map<std::string, std::string>{
                                   {"as1", "1"}, {"as2", "2"}}}}},
                },
                {
                    .test_name = "index_content_not_exists",
                    .return_attributes = {{.identifier = "a1", .alias = "as1"},
                                          {.identifier = "a2", .alias = "as2"}},
                    .indexes =
                        {
                            {
                                .attribute_alias = "a1",
                                .attribute_identifier = "i1",
                                .indexer_type = IndexerType::kTag,
                                .contents = {{"1", "1"}},
                            },
                            {
                                .attribute_alias = "a2",
                                .attribute_identifier = "i2",
                                .indexer_type = IndexerType::kTag,
                                .contents = {{"1", "2"}, {"2", "2"}},
                            },
                        },
                    .input = {{{.external_id = "1",
                                .score = 0.1,
                                .attribute_contents = std::nullopt},
                               {.external_id = "2",
                                .score = 0.2,
                                .attribute_contents = std::nullopt}}},
                    .expected_output =
                        {{{
                              .external_id = "1",
                              .score = 0.1,
                              .attribute_contents =
                                  absl::flat_hash_map<std::string, std::string>{
                                      {"as1", "1"}, {"as2", "2"}},
                          },
                          {.external_id = "2",
                           .score = 0.2,
                           .attribute_contents = std::nullopt}}},
                },
            })),
    [](const TestParamInfo<IndexedContentTest::ParamType> &info) {
      std::string distance_metric =
          std::get<0>(info.param) == data_model::DISTANCE_METRIC_L2 ? "L2"
                                                                    : "COSINE";
      std::string test_name =
          absl::StrCat(distance_metric, "_", std::get<1>(info.param).test_name);
      return test_name;
    });
// ---------------------------------------------------------------------------
// GetVrScoreFieldName tests (single-VR model)
// ---------------------------------------------------------------------------

// Helper: build a UnitTestSearchParameters whose filter_parse_results contains
// a manually-constructed predicate tree and set has_vector_range accordingly.
static UnitTestSearchParameters MakeParamsWithVrPredicates(
    std::unique_ptr<query::Predicate> root) {
  UnitTestSearchParameters params;
  params.filter_parse_results.root_predicate = std::move(root);
  params.has_vector_range =
      query::CountVectorRangePredicates(
          params.filter_parse_results.root_predicate.get()) > 0;
  return params;
}

class GetVrScoreFieldNameTest : public vmsdk::ValkeyTest {};

// Zero VR predicates → empty string.
TEST_F(GetVrScoreFieldNameTest, ZeroVrPredicates) {
  UnitTestSearchParameters params;
  // No root predicate set; has_vector_range stays false.
  EXPECT_TRUE(query::GetVrScoreFieldName(params).empty());
}

// One VR predicate without $yield_distance_as → "" (Redisearch parity: the VR
// distance is surfaced ONLY under an explicit alias, never a default
// "__<field>_score"). An empty name suppresses the field everywhere.
TEST_F(GetVrScoreFieldNameTest, OneVrPredicateNoExplicitAlias) {
  auto vr = std::make_unique<query::VectorRangePredicate>(
      "vec1", "vec1_id", 1.0, "blob", std::nullopt, std::nullopt);
  auto params = MakeParamsWithVrPredicates(std::move(vr));

  EXPECT_TRUE(params.has_vector_range);
  EXPECT_TRUE(query::GetVrScoreFieldName(params).empty());
}

// One VR predicate with explicit alias → "my_dist".
TEST_F(GetVrScoreFieldNameTest, OneVrPredicateWithExplicitAlias) {
  auto vr = std::make_unique<query::VectorRangePredicate>(
      "vec1", "vec1_id", 1.0, "blob", std::optional<std::string>("my_dist"),
      std::nullopt);
  auto params = MakeParamsWithVrPredicates(std::move(vr));

  EXPECT_EQ(query::GetVrScoreFieldName(params), "my_dist");
}

// Single VR predicate nested under a compound AND (single-VR compound) →
// its alias is still found.
TEST_F(GetVrScoreFieldNameTest, SingleVrUnderComposedAnd) {
  auto vr = std::make_unique<query::VectorRangePredicate>(
      "vec1", "vec1_id", 1.0, "blob1", std::optional<std::string>("dist"),
      std::nullopt);
  std::vector<std::unique_ptr<query::Predicate>> children;
  children.push_back(std::move(vr));
  auto root = std::make_unique<query::ComposedPredicate>(
      query::LogicalOperator::kAnd, std::move(children));

  auto params = MakeParamsWithVrPredicates(std::move(root));
  EXPECT_TRUE(params.has_vector_range);
  EXPECT_EQ(query::GetVrScoreFieldName(params), "dist");
}

// $EPSILON and EF_RUNTIME reach the HNSW range walk, alone and under AND. The
// graph is the path start - bridge-1 - bridge-2 - target (M 2), with field
// EF_RUNTIME 1. Both bridges have squared distance 1.53 from the query against
// radius 1. The first bridge fills the one-entry outside-shell beam and the
// equal-distance second bridge cannot improve it, so the default shell misses
// target. $EPSILON 0.6 puts both bridges in the shell; alternatively,
// EF_RUNTIME 2 admits both to the beam. Under AND the walk's result is the
// candidate set only while it is smaller than the tag's (all four keys); the
// default-control AND query missing target shows that it is.
TEST_F(ValkeySearchTest, VectorRangeEpsilonReachesTheHnswWalk) {
  auto schema = CreateIndexSchema(kIndexSchemaName).value();
  EXPECT_CALL(*schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());
  auto vector_index =
      indexes::VectorHNSW<float>::Create(
          CreateHNSWVectorIndexProto(kVectorDimensions,
                                     data_model::DISTANCE_METRIC_L2, 4,
                                     /*m=*/2, 200, /*ef_runtime=*/1),
          "vector_attribute_identifier",
          data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
          .value();
  VMSDK_EXPECT_OK(schema->AddIndex(kVectorAttributeAlias, kVectorAttributeAlias,
                                   vector_index));
  auto tag_index = std::make_shared<indexes::Tag>(
      CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
  VMSDK_EXPECT_OK(schema->AddIndex("tag", "tag", tag_index));
  // Inserted first, start is the entry point.
  const std::pair<const char *, std::pair<float, float>> kKeys[] = {
      {"start", {-0.9f, 0.0f}},
      {"bridge-1", {-0.3f, 1.2f}},
      {"bridge-2", {0.3f, 1.2f}},
      {"target", {0.9f, 0.0f}}};
  for (const auto &[key, xy] : kKeys) {
    std::vector<float> v(kVectorDimensions, 0.0f);
    v[0] = xy.first;
    v[1] = xy.second;
    auto interned = StringInternStore::Intern(key);
    schema->SetIndexMutationSequenceNumber(interned, 0);
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*vector_index, interned,
                                                   VectorToStr(v)));
    VMSDK_EXPECT_OK(tag_index->AddRecord(
        interned, AttributeData(vmsdk::MakeUniqueValkeyString("a"))));
  }
  const std::vector<float> query_vector(kVectorDimensions, 0.0f);
  auto search = [&](absl::string_view filter) {
    UnitTestSearchParameters params;
    params.index_schema_name = kIndexSchemaName;
    params.index_schema = schema;
    params.dialect = kDialect;
    TextParsingOptions options{};
    params.filter_parse_results =
        std::move(FilterParser(*schema, filter, options).Parse().value());
    params.has_vector_range = true;
    query::Predicate *vr = params.filter_parse_results.root_predicate.get();
    if (vr->GetType() == query::PredicateType::kComposedAnd) {
      for (const auto &child :
           static_cast<query::ComposedPredicate *>(vr)->GetChildren()) {
        if (child->GetType() == query::PredicateType::kVectorRange) {
          vr = child.get();
        }
      }
    }
    static_cast<query::VectorRangePredicate *>(vr)->SetQueryVector(
        std::string(VectorToStr(query_vector)));
    VMSDK_EXPECT_OK(Search(params, query::SearchMode::kLocal));
    std::vector<std::string> keys;
    for (const auto &neighbor : params.search_result.neighbors) {
      keys.emplace_back(neighbor.external_id->Str());
    }
    return keys;
  };
  EXPECT_THAT(search("@vector:[VECTOR_RANGE 1 $q]=>{$EPSILON: 0.6}"),
              ::testing::ElementsAre("start", "target"));
  EXPECT_THAT(search("@vector:[VECTOR_RANGE 1 $q]"), ::testing::SizeIs(1))
      << "the walk entered at bridge rather than start, or did not stop";
  EXPECT_THAT(search("@vector:[VECTOR_RANGE 1 $q]=>{$EPSILON: 0.6} @tag:{a}"),
              ::testing::ElementsAre("start", "target"));
  EXPECT_THAT(search("@vector:[VECTOR_RANGE 1 $q] @tag:{a}"),
              ::testing::SizeIs(1))
      << "the AND did not take the walk's result as its candidate set, the "
         "walk entered at bridge rather than start, or it did not stop";
  EXPECT_THAT(search("@vector:[VECTOR_RANGE 1 $q EF_RUNTIME 2]"),
              ::testing::ElementsAre("start", "target"));
  EXPECT_THAT(search("@vector:[VECTOR_RANGE 1 $q EF_RUNTIME 2] @tag:{a}"),
              ::testing::ElementsAre("start", "target"));
}

TEST_F(ValkeySearchTest,
       CompoundVectorRangeAndPrefersCompleteFetcherOverTruncatedVector)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kCap = 3;
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(kCap));

  auto schema = CreateIndexSchema(kIndexSchemaName).value();
  EXPECT_CALL(*schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());
  auto vector_index =
      indexes::VectorFlat<float>::Create(
          CreateFlatVectorIndexProto(kVectorDimensions,
                                     data_model::DISTANCE_METRIC_L2,
                                     /*initial_cap=*/10, /*block_size=*/10),
          kVectorAttributeAlias, data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
          .value();
  VMSDK_EXPECT_OK(schema->AddIndex(kVectorAttributeAlias, kVectorAttributeAlias,
                                   vector_index));
  auto tag_index = std::make_shared<indexes::Tag>(
      CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
  VMSDK_EXPECT_OK(schema->AddIndex("tag", "tag", tag_index));

  const std::vector<float> zero(kVectorDimensions, 0.0f);
  for (int i = 0; i < 5; ++i) {
    auto key = StringInternStore::Intern(absl::StrCat("v", i));
    schema->SetIndexMutationSequenceNumber(key, 0);
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*vector_index, key, VectorToStr(zero)));
    if (i >= kCap) {
      VMSDK_EXPECT_OK(tag_index->AddRecord(
          key, AttributeData(vmsdk::MakeUniqueValkeyString("keep"))));
    }
  }
  // Match the vector index's cardinality so the planner evaluates the range
  // child on an estimate tie, then rejects its truncated candidate set in
  // favor of this complete tag source.
  for (int i = 0; i < 3; ++i) {
    auto key = StringInternStore::Intern(absl::StrCat("tag-only-", i));
    schema->SetIndexMutationSequenceNumber(key, 0);
    VMSDK_EXPECT_OK(tag_index->AddRecord(
        key, AttributeData(vmsdk::MakeUniqueValkeyString("keep"))));
  }

  cancel::Token direct_token = cancel::Make(1000000, nullptr);
  auto vector_candidates = vector_index->SearchRange(
      VectorToStr(zero), {.radius = 1.0f, .epsilon = 0.01f}, direct_token);
  ASSERT_TRUE(vector_candidates.ok()) << vector_candidates.status();
  EXPECT_EQ(vector_candidates->neighbors.size(), static_cast<size_t>(kCap));
  EXPECT_TRUE(vector_candidates->truncated);

  UnitTestSearchParameters params;
  params.index_schema = schema;
  params.dialect = kDialect;
  TextParsingOptions parsing_options{};
  params.filter_parse_results =
      std::move(FilterParser(*schema, "@vector:[VECTOR_RANGE 1 $q] @tag:{keep}",
                             parsing_options)
                    .Parse()
                    .value());
  params.has_vector_range = true;
  auto *root = static_cast<query::ComposedPredicate *>(
      params.filter_parse_results.root_predicate.get());
  for (const auto &child : root->GetChildren()) {
    if (child->GetType() == query::PredicateType::kVectorRange) {
      static_cast<query::VectorRangePredicate *>(child.get())
          ->SetQueryVector(std::string(VectorToStr(zero)));
    }
  }

  const int64_t counter_before =
      query::GetVectorRangeResultsFetchedLimitedCount();
  query::QueryContext query_ctx(*schema,
                                indexes::scoring::GetScorer(params.scorer));
  auto result = query::SearchVectorRangeQuery(params, query_ctx);
  ASSERT_TRUE(result.ok()) << result.status();
  std::vector<std::string> keys;
  for (const auto &neighbor : *result) {
    keys.emplace_back(neighbor.external_id->Str());
    EXPECT_TRUE(neighbor.has_vr_distance);
  }
  EXPECT_THAT(keys, ::testing::ElementsAre("v3", "v4"));
  EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(), counter_before);
}

TEST_F(ValkeySearchTest, CompoundVectorRangeOrHonorsHardCap)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(3));

  auto schema = CreateIndexSchema(kIndexSchemaName).value();
  EXPECT_CALL(*schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());
  auto vector_index =
      indexes::VectorFlat<float>::Create(
          CreateFlatVectorIndexProto(kVectorDimensions,
                                     data_model::DISTANCE_METRIC_L2,
                                     /*initial_cap=*/10, /*block_size=*/10),
          kVectorAttributeAlias, data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
          .value();
  VMSDK_EXPECT_OK(schema->AddIndex(kVectorAttributeAlias, kVectorAttributeAlias,
                                   vector_index));
  auto tag_index = std::make_shared<indexes::Tag>(
      CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
  VMSDK_EXPECT_OK(schema->AddIndex("tag", "tag", tag_index));
  auto late_tag_index = std::make_shared<indexes::Tag>(
      CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
  VMSDK_EXPECT_OK(schema->AddIndex("late_tag", "late_tag", late_tag_index));

  const std::vector<float> zero(kVectorDimensions, 0.0f);
  for (int i = 0; i < 6; ++i) {
    auto key = StringInternStore::Intern(absl::StrCat("v", i));
    schema->SetIndexMutationSequenceNumber(key, 0);
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*vector_index, key, VectorToStr(zero)));
    VMSDK_EXPECT_OK(tag_index->AddRecord(
        key, AttributeData(vmsdk::MakeUniqueValkeyString(
                 i == 0 ? "special,duplicates" : "ordinary,duplicates"))));
  }
  auto tag_only = StringInternStore::Intern("a-special");
  schema->SetIndexMutationSequenceNumber(tag_only, 0);
  VMSDK_EXPECT_OK(tag_index->AddRecord(
      tag_only, AttributeData(vmsdk::MakeUniqueValkeyString("special"))));
  VMSDK_EXPECT_OK(late_tag_index->AddRecord(
      tag_only, AttributeData(vmsdk::MakeUniqueValkeyString("special"))));

  auto search = [&](absl::string_view filter, cancel::Token token) {
    UnitTestSearchParameters params;
    params.cancellation_token = std::move(token);
    params.index_schema = schema;
    params.dialect = kDialect;
    TextParsingOptions parsing_options{};
    params.filter_parse_results = std::move(
        FilterParser(*schema, filter, parsing_options).Parse().value());
    params.has_vector_range = true;
    auto *root = static_cast<query::ComposedPredicate *>(
        params.filter_parse_results.root_predicate.get());
    for (const auto &child : root->GetChildren()) {
      if (child->GetType() == query::PredicateType::kVectorRange) {
        static_cast<query::VectorRangePredicate *>(child.get())
            ->SetQueryVector(std::string(VectorToStr(zero)));
      }
    }
    query::QueryContext query_ctx(*schema,
                                  indexes::scoring::GetScorer(params.scorer));
    vmsdk::ReaderMutexLock lock(&params.index_schema->GetTimeSlicedMutex());
    auto result = query::SearchVectorRangeQuery(params, query_ctx);
    EXPECT_TRUE(result.ok()) << result.status();
    absl::flat_hash_map<std::string, bool> found;
    if (result.ok()) {
      for (const auto &neighbor : *result) {
        found.emplace(neighbor.external_id->Str(), neighbor.has_vr_distance);
      }
    }
    return found;
  };

  const int64_t counter_before =
      query::GetVectorRangeResultsFetchedLimitedCount();
  const auto vector_first =
      search("@vector:[VECTOR_RANGE 1 $q] | @tag:{special}", cancel::Token{});
  ASSERT_EQ(vector_first.size(), 3u);
  EXPECT_THAT(vector_first,
              ::testing::UnorderedElementsAre(::testing::Pair("v0", true),
                                              ::testing::Pair("v1", true),
                                              ::testing::Pair("v2", true)));
  EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(),
            counter_before + 1);

  const auto tag_first =
      search("@tag:{special} | @vector:[VECTOR_RANGE 1 $q]", cancel::Token{});
  ASSERT_EQ(tag_first.size(), 3u);
  EXPECT_THAT(tag_first,
              ::testing::UnorderedElementsAre(
                  ::testing::Pair("a-special", false),
                  ::testing::Pair("v0", true), ::testing::Pair("v1", true)));
  EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(),
            counter_before + 2);

  // Under the cap, the late fetcher contributes a-special, and only it.
  VMSDK_EXPECT_OK(fetch_cap.SetValue(10));
  const int64_t counter_before_duplicate_only =
      query::GetVectorRangeResultsFetchedLimitedCount();
  constexpr absl::string_view kThreeFetchers =
      "@vector:[VECTOR_RANGE 1 $q] | @tag:{duplicates} | @late_tag:{special}";
  auto never =
      std::make_shared<PollCountingToken>(std::numeric_limits<int>::max());
  const auto complete = search(kThreeFetchers, never->token());
  ASSERT_EQ(complete.size(), 7u);
  ASSERT_TRUE(complete.contains("a-special"));
  const int all_polls = never->polls();

  // A cancelled query keeps what it collected before the poll that reported
  // cancellation and polls no further: cancelled at the last poll it has
  // already collected a-special; cancelled in the duplicates fetcher it never
  // reaches the late fetcher.
  for (const int grace : {all_polls - 1, 12}) {
    SCOPED_TRACE(absl::StrCat("grace ", grace, " of ", all_polls, " polls"));
    ASSERT_LT(grace, all_polls);
    auto token = std::make_shared<PollCountingToken>(grace);
    const auto partial = search(kThreeFetchers, token->token());
    EXPECT_EQ(token->polls(), grace + 1);
    for (const auto &[key, has_vr_distance] : partial) {
      EXPECT_TRUE(complete.contains(key)) << key;
    }
    EXPECT_EQ(partial.contains("a-special"), grace == all_polls - 1);
    if (grace < all_polls - 1) {
      EXPECT_LT(partial.size(), complete.size());
    }
  }
  EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(),
            counter_before_duplicate_only);
}

// Five keys lie in the ball and the cap is 3. INKEYS must be applied before
// the cap, as KNN and the non-vector drain do: a post-filter over the first
// three in-range keys returns nothing for an in-set key beyond them. {v2, v3,
// v4} is exactly the cap and verifies that direct checks do not truncate it.
TEST_F(ValkeySearchTest, VectorRangeAppliesInkeysBeforeHardCap)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kCap = 3;
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(kCap));

  for (bool hnsw : {false, true}) {
    const std::string schema_name = hnsw ? "inkeys_hnsw" : "inkeys_flat";
    SCOPED_TRACE(schema_name);
    auto schema = CreateIndexSchema(schema_name).value();
    EXPECT_CALL(*schema, GetIdentifier(::testing::_))
        .Times(::testing::AnyNumber());
    std::shared_ptr<indexes::VectorBase> vector_index;
    if (hnsw) {
      vector_index =
          indexes::VectorHNSW<float>::Create(
              CreateHNSWVectorIndexProto(kVectorDimensions,
                                         data_model::DISTANCE_METRIC_L2, 10,
                                         /*m=*/16, 200, /*ef_runtime=*/10),
              kVectorAttributeAlias, data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
              .value();
    } else {
      vector_index =
          indexes::VectorFlat<float>::Create(
              CreateFlatVectorIndexProto(kVectorDimensions,
                                         data_model::DISTANCE_METRIC_L2,
                                         /*initial_cap=*/10, /*block_size=*/10),
              kVectorAttributeAlias, data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
              .value();
    }
    VMSDK_EXPECT_OK(schema->AddIndex(kVectorAttributeAlias,
                                     kVectorAttributeAlias, vector_index));
    auto tag_index = std::make_shared<indexes::Tag>(
        CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
    VMSDK_EXPECT_OK(schema->AddIndex("tag", "tag", tag_index));
    // v0..v4 at squared distance 0.01..0.25 from the query, far at 100.
    for (int i = 0; i <= 5; ++i) {
      std::vector<float> v(kVectorDimensions, 0.0f);
      v[0] = i < 5 ? 0.1f * (i + 1) : 10.0f;
      auto key =
          StringInternStore::Intern(i < 5 ? absl::StrCat("v", i) : "far");
      schema->SetIndexMutationSequenceNumber(key, 0);
      VMSDK_EXPECT_OK(
          testing_infra::AddVectorRecord(*vector_index, key, VectorToStr(v)));
      VMSDK_EXPECT_OK(tag_index->AddRecord(
          key, AttributeData(vmsdk::MakeUniqueValkeyString("a"))));
    }
    // These keys are outside the radius. Sparse INKEYS evaluation must not
    // walk or scan them before checking the one requested key.
    constexpr int kExtraKeys = 300;
    for (int i = 0; i < kExtraKeys; ++i) {
      std::vector<float> v(kVectorDimensions, 0.0f);
      v[0] = 20.0f + static_cast<float>(i);
      auto key = StringInternStore::Intern(absl::StrCat("extra", i));
      schema->SetIndexMutationSequenceNumber(key, 0);
      VMSDK_EXPECT_OK(
          testing_infra::AddVectorRecord(*vector_index, key, VectorToStr(v)));
      VMSDK_EXPECT_OK(tag_index->AddRecord(
          key, AttributeData(vmsdk::MakeUniqueValkeyString("a"))));
    }
    const std::vector<float> zero(kVectorDimensions, 0.0f);

    auto search = [&](absl::string_view filter,
                      absl::flat_hash_set<std::string> inkeys,
                      int *polls = nullptr) {
      auto counting = std::make_shared<PollCountingToken>();
      UnitTestSearchParameters params;
      params.index_schema_name = schema_name;
      params.index_schema = schema;
      params.dialect = kDialect;
      params.inkeys = std::move(inkeys);
      params.cancellation_token = counting->token();
      TextParsingOptions parsing_options{};
      params.filter_parse_results = std::move(
          FilterParser(*schema, filter, parsing_options).Parse().value());
      params.has_vector_range = true;
      query::Predicate *vr = params.filter_parse_results.root_predicate.get();
      if (vr->GetType() != query::PredicateType::kVectorRange) {
        for (const auto &child :
             static_cast<query::ComposedPredicate *>(vr)->GetChildren()) {
          if (child->GetType() == query::PredicateType::kVectorRange) {
            vr = child.get();
          }
        }
      }
      static_cast<query::VectorRangePredicate *>(vr)->SetQueryVector(
          std::string(VectorToStr(zero)));
      VMSDK_EXPECT_OK(Search(params, query::SearchMode::kLocal));
      std::vector<std::string> keys;
      for (const auto &neighbor : params.search_result.neighbors) {
        keys.emplace_back(neighbor.external_id->Str());
      }
      if (polls != nullptr) {
        *polls = counting->polls();
      }
      return keys;
    };

    for (absl::string_view filter :
         {"@vector:[VECTOR_RANGE 1 $q]",
          "@vector:[VECTOR_RANGE 1 $q] | @tag:{none}",
          "@vector:[VECTOR_RANGE 1 $q] @tag:{a}"}) {
      SCOPED_TRACE(filter);
      int64_t counter = query::GetVectorRangeResultsFetchedLimitedCount();
      for (const char *key : {"v0", "v4"}) {
        int polls = 0;
        EXPECT_THAT(search(filter, {key}, &polls), ::testing::ElementsAre(key));
        EXPECT_LE(polls, 3) << "sparse INKEYS scanned unrelated index keys";
        EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(), counter)
            << "a query with one in-range key in INKEYS is not truncated";
      }
      EXPECT_THAT(search(filter, {"far"}), ::testing::IsEmpty());
      EXPECT_THAT(search(filter, {"v2", "v3", "v4"}),
                  ::testing::ElementsAre("v2", "v3", "v4"));
      EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(), counter);
      EXPECT_THAT(search(filter, {"v0", "v1", "v3", "v4"}),
                  ::testing::AllOf(::testing::SizeIs(kCap),
                                   ::testing::Each(::testing::AnyOf(
                                       "v0", "v1", "v3", "v4"))));
      EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(), counter + 1);
    }
  }
}

// A schema with vector field kVectorAttributeAlias, holding `vectors` as keys
// v0, v1, ..., and tag field "tag", where every key is tagged "keep". Each call
// creates a schema of its own name.
std::shared_ptr<MockIndexSchema> MakeVectorRangeSchema(
    bool hnsw, data_model::DistanceMetric metric,
    const std::vector<std::vector<float>> &vectors) {
  static int schemas = 0;
  auto schema =
      CreateIndexSchema(absl::StrCat("vector_range_schema_", ++schemas))
          .value();
  EXPECT_CALL(*schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());
  const int capacity = static_cast<int>(vectors.size()) + 1;
  std::shared_ptr<indexes::VectorBase> vector_index;
  if (hnsw) {
    vector_index =
        indexes::VectorHNSW<float>::Create(
            CreateHNSWVectorIndexProto(kVectorDimensions, metric, capacity,
                                       /*m=*/16, 200, /*ef_runtime=*/10),
            kVectorAttributeAlias, data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
            .value();
  } else {
    vector_index =
        indexes::VectorFlat<float>::Create(
            CreateFlatVectorIndexProto(kVectorDimensions, metric, capacity,
                                       /*block_size=*/10),
            kVectorAttributeAlias, data_model::ATTRIBUTE_DATA_TYPE_HASH, 0)
            .value();
  }
  VMSDK_EXPECT_OK(schema->AddIndex(kVectorAttributeAlias, kVectorAttributeAlias,
                                   vector_index));
  auto tag_index = std::make_shared<indexes::Tag>(
      CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
  VMSDK_EXPECT_OK(schema->AddIndex("tag", "tag", tag_index));
  for (size_t i = 0; i < vectors.size(); ++i) {
    auto key = StringInternStore::Intern(absl::StrCat("v", i));
    schema->SetIndexMutationSequenceNumber(key, 0);
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*vector_index, key,
                                                   VectorToStr(vectors[i])));
    VMSDK_EXPECT_OK(tag_index->AddRecord(
        key, AttributeData(vmsdk::MakeUniqueValkeyString("keep"))));
  }
  return schema;
}

// Runs `filter`, whose one VECTOR_RANGE searches at `query`, and returns the
// number of keys returned.
size_t CountVectorRangeMatches(
    const std::shared_ptr<MockIndexSchema> &schema, absl::string_view filter,
    const std::vector<float> &query, cancel::Token token = cancel::Token{},
    std::vector<std::string> *matched_keys = nullptr) {
  UnitTestSearchParameters params;
  params.cancellation_token = std::move(token);
  params.index_schema = schema;
  params.dialect = kDialect;
  TextParsingOptions parsing_options{};
  params.filter_parse_results =
      std::move(FilterParser(*schema, filter, parsing_options).Parse().value());
  params.has_vector_range = true;
  const auto *vr = query::GetVectorRangePredicate(params);
  EXPECT_NE(vr, nullptr);
  if (vr == nullptr) {
    return 0;
  }
  const_cast<query::VectorRangePredicate *>(vr)->SetQueryVector(
      std::string(VectorToStr(query)));
  query::QueryContext query_ctx(*schema,
                                indexes::scoring::GetScorer(params.scorer));
  vmsdk::ReaderMutexLock lock(&params.index_schema->GetTimeSlicedMutex());
  auto result = query::SearchVectorRangeQuery(params, query_ctx);
  EXPECT_TRUE(result.ok()) << result.status();
  if (result.ok() && matched_keys != nullptr) {
    for (const auto &neighbor : *result) {
      matched_keys->emplace_back(neighbor.external_id->Str());
    }
  }
  return result.ok() ? result->size() : 0;
}

// A selective sibling should drive an AND without materializing a broad
// VECTOR_RANGE merely to compare candidate counts. FLAT polls once per stored
// vector, so the token exposes an eager range scan without timing assertions.
TEST_F(ValkeySearchTest, VectorRangeAndSkipsRangeSearchWhenTagIsSmaller)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kKeys = 2000;
  std::vector<std::vector<float>> vectors(
      kKeys, std::vector<float>(kVectorDimensions, 0.0f));
  auto schema = MakeVectorRangeSchema(
      /*hnsw=*/false, data_model::DISTANCE_METRIC_L2, vectors);
  auto tag_index =
      std::dynamic_pointer_cast<indexes::Tag>(schema->GetIndex("tag").value());
  ASSERT_NE(tag_index, nullptr);
  auto rare = StringInternStore::Intern("v7");
  VMSDK_EXPECT_OK(tag_index->ModifyRecord(
      rare, AttributeData(vmsdk::MakeUniqueValkeyString("keep,rare"))));

  const std::vector<float> query(kVectorDimensions, 0.0f);
  for (absl::string_view filter :
       {"@tag:{rare} @vector:[VECTOR_RANGE 1e30 $q]",
        "@vector:[VECTOR_RANGE 1e30 $q] @tag:{rare}",
        "@tag:{rare} (@vector:[VECTOR_RANGE 1e30 $q] @tag:{keep})",
        "(@vector:[VECTOR_RANGE 1e30 $q] @tag:{keep}) @tag:{rare}",
        "@tag:{rare} (@vector:[VECTOR_RANGE 1e30 $q] | @tag:{none})",
        "(@vector:[VECTOR_RANGE 1e30 $q] | @tag:{none}) @tag:{rare}"}) {
    SCOPED_TRACE(filter);
    auto counting = std::make_shared<PollCountingToken>();
    std::vector<std::string> matched_keys;
    EXPECT_EQ(CountVectorRangeMatches(schema, filter, query, counting->token(),
                                      &matched_keys),
              1u);
    EXPECT_THAT(matched_keys, ::testing::ElementsAre("v7"));
    EXPECT_LT(counting->polls(), kKeys / 10)
        << "the AND planner scanned VECTOR_RANGE while the tag selects one "
           "key";
  }
  // A sparse radius gives a capped probe no early stop: a FLAT scan would
  // visit every vector, so the planner must still check the one tagged key.
  std::vector<float> far(kVectorDimensions, 0.0f);
  far[0] = 1000.0f;
  auto counting = std::make_shared<PollCountingToken>();
  EXPECT_EQ(
      CountVectorRangeMatches(schema, "@tag:{rare} @vector:[VECTOR_RANGE 1 $q]",
                              far, counting->token()),
      0u);
  EXPECT_LT(counting->polls(), kKeys / 10)
      << "the AND planner scanned FLAT for a sparse radius";
}

// The vector field's size is only an upper bound on what a radius matches. A
// small radius under a broad, but not universal, tag must still drive the AND:
// the range is probed rather than skipped, so the planner checks its few
// matches instead of every tagged key.
TEST_F(ValkeySearchTest, VectorRangeAndKeepsSmallRadiusUnderBroadTag)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kKeys = 1000;
  constexpr int kTagged = 900;
  std::vector<std::vector<float>> vectors;
  for (int i = 0; i < kKeys; ++i) {
    std::vector<float> v(kVectorDimensions, 0.0f);
    v[0] = static_cast<float>(i);
    vectors.push_back(std::move(v));
  }
  auto schema = MakeVectorRangeSchema(
      /*hnsw=*/true, data_model::DISTANCE_METRIC_L2, vectors);
  auto tag_index =
      std::dynamic_pointer_cast<indexes::Tag>(schema->GetIndex("tag").value());
  ASSERT_NE(tag_index, nullptr);
  for (int i = kTagged; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(tag_index->ModifyRecord(
        StringInternStore::Intern(absl::StrCat("v", i)),
        AttributeData(vmsdk::MakeUniqueValkeyString("other"))));
  }
  const std::vector<float> query(kVectorDimensions, 0.0f);
  // Squared L2 radius 9.5 holds v0..v3.
  for (absl::string_view filter :
       {"@tag:{keep} @vector:[VECTOR_RANGE 9.5 $q]",
        "@vector:[VECTOR_RANGE 9.5 $q] @tag:{keep}"}) {
    SCOPED_TRACE(filter);
    UnitTestSearchParameters params;
    params.index_schema = schema;
    params.dialect = kDialect;
    TextParsingOptions parsing_options{};
    params.filter_parse_results = std::move(
        FilterParser(*schema, filter, parsing_options).Parse().value());
    params.has_vector_range = true;
    const auto *vr = query::GetVectorRangePredicate(params);
    ASSERT_NE(vr, nullptr);
    const_cast<query::VectorRangePredicate *>(vr)->SetQueryVector(
        std::string(VectorToStr(query)));

    std::queue<std::unique_ptr<indexes::EntriesFetcherBase>> fetchers;
    bool truncated = false;
    const size_t candidates = query::EvaluateFilterAsPrimary(
        params, params.filter_parse_results.root_predicate.get(), fetchers,
        /*negate=*/false, /*or_weight_multiplier=*/1.0f, &truncated);
    EXPECT_FALSE(truncated);
    EXPECT_GT(candidates, 0u);
    EXPECT_LE(candidates, 4u)
        << "the AND planner checked the broad tag instead of the small radius";

    std::vector<std::string> matched_keys;
    EXPECT_EQ(CountVectorRangeMatches(schema, filter, query, cancel::Token{},
                                      &matched_keys),
              4u);
    EXPECT_THAT(matched_keys,
                ::testing::UnorderedElementsAre("v0", "v1", "v2", "v3"));
  }
}

// A capped probe that cannot decide must lose to its sibling rather than pay
// for the exact scan an uncapped HNSW search would fall back to. Every key but
// one lies just outside the radius and inside its epsilon shell, so a walk
// capped at the rare tag's two candidates fills the shell without a witness.
TEST_F(ValkeySearchTest, VectorRangeAndProbeSkipsExactFallback)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kKeys = 200;
  std::vector<std::vector<float>> vectors;
  for (int i = 0; i < kKeys; ++i) {
    std::vector<float> v(kVectorDimensions, 0.0f);
    // v0 at squared distance 0.25; the rest at 1.21, inside the 1.5 shell.
    v[0] = i == 0 ? 0.5f : 1.1f;
    v[1] = 0.001f * static_cast<float>(i);
    vectors.push_back(std::move(v));
  }
  auto schema = MakeVectorRangeSchema(
      /*hnsw=*/true, data_model::DISTANCE_METRIC_L2, vectors);
  auto tag_index =
      std::dynamic_pointer_cast<indexes::Tag>(schema->GetIndex("tag").value());
  ASSERT_NE(tag_index, nullptr);
  for (const char *key : {"v0", "v1"}) {
    VMSDK_EXPECT_OK(tag_index->ModifyRecord(
        StringInternStore::Intern(key),
        AttributeData(vmsdk::MakeUniqueValkeyString("keep,rare"))));
  }
  const std::vector<float> query(kVectorDimensions, 0.0f);
  const int64_t shell_filled_before =
      query::GetVectorRangeFallbackCount(indexes::RangeFallback::kShellFilled);
  std::vector<std::string> matched_keys;
  EXPECT_EQ(
      CountVectorRangeMatches(
          schema, "@tag:{rare} @vector:[VECTOR_RANGE 1 $q]=>{$EPSILON: 0.5}",
          query, cancel::Token{}, &matched_keys),
      1u);
  EXPECT_THAT(matched_keys, ::testing::ElementsAre("v0"));
  EXPECT_EQ(
      query::GetVectorRangeFallbackCount(indexes::RangeFallback::kShellFilled),
      shell_filled_before)
      << "the AND planner's probe fell back to an exact scan";
}

// A probe caps the results it keeps, not the beam. The graph is a chain from
// start through three bridges at increasing distance outside the radius to
// target, with field EF_RUNTIME 1, so only EF_RUNTIME 3 reaches target. A probe
// capped at the two tagged keys must still walk with EF 3: a narrower beam
// would report start alone as a complete candidate set and drop target from the
// AND.
TEST_F(ValkeySearchTest, VectorRangeAndProbeKeepsQueryEfRuntime)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto schema = CreateIndexSchema("probe_ef_schema").value();
  EXPECT_CALL(*schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());
  auto vector_index =
      indexes::VectorHNSW<float>::Create(
          CreateHNSWVectorIndexProto(kVectorDimensions,
                                     data_model::DISTANCE_METRIC_L2, 5,
                                     /*m=*/2, 200, /*ef_runtime=*/1),
          kVectorAttributeAlias,
          data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
          .value();
  VMSDK_EXPECT_OK(schema->AddIndex(kVectorAttributeAlias, kVectorAttributeAlias,
                                   vector_index));
  auto tag_index = std::make_shared<indexes::Tag>(
      CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
  VMSDK_EXPECT_OK(schema->AddIndex("tag", "tag", tag_index));
  // Bridges lie at increasing squared distances about 1.31, 1.35 and 1.38 from
  // the query, outside radius 1 and its default shell, so an EF 2 beam rejects
  // the third. Each bridge is nearer start than target is, so the HNSW
  // neighbor heuristic prunes a direct start-target link. Inserted first,
  // start is the entry point.
  const std::pair<const char *, std::pair<float, float>> kKeys[] = {
      {"start", {-0.95f, 0.0f}},
      {"bridge-1", {-0.45f, 1.0507f}},
      {"bridge-2", {0.0f, 1.1619f}},
      {"bridge-3", {0.45f, 1.0851f}},
      {"target", {0.95f, 0.0f}}};
  for (const auto &[key, xy] : kKeys) {
    std::vector<float> v(kVectorDimensions, 0.0f);
    v[0] = xy.first;
    v[1] = xy.second;
    auto interned = StringInternStore::Intern(key);
    schema->SetIndexMutationSequenceNumber(interned, 0);
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*vector_index, interned,
                                                   VectorToStr(v)));
    const bool pair =
        std::string_view(key) == "start" || std::string_view(key) == "target";
    VMSDK_EXPECT_OK(tag_index->AddRecord(
        interned,
        AttributeData(vmsdk::MakeUniqueValkeyString(pair ? "pair" : "other"))));
  }
  const std::vector<float> zero(kVectorDimensions, 0.0f);
  cancel::Token never = cancel::Make(1000000, nullptr);
  auto walk = [&](size_t ef, std::optional<size_t> probe_limit) {
    indexes::RangeQuery range{
        .radius = 1.0f, .epsilon = 0.01f, .ef_runtime = ef};
    range.probe_limit = probe_limit;
    auto result = vector_index->SearchRange(VectorToStr(zero), range, never);
    EXPECT_TRUE(result.ok()) << result.status();
    return result.ok() ? std::move(*result) : indexes::RangeResult{};
  };
  // The fixture needs EF 3: EF 2 stops at start, EF 3 reaches target.
  ASSERT_EQ(walk(2, std::nullopt).neighbors.size(), 1u);
  ASSERT_EQ(walk(3, std::nullopt).neighbors.size(), 2u);
  // Capped at 2, the EF 3 probe either finds both or reports it is undecided.
  const auto probe = walk(3, 2);
  EXPECT_TRUE(probe.truncated || probe.neighbors.size() == 2u)
      << "the probe narrowed the beam to its result cap and reported "
      << probe.neighbors.size() << " key(s) as complete";

  std::vector<std::string> matched_keys;
  EXPECT_EQ(CountVectorRangeMatches(
                schema, "@vector:[VECTOR_RANGE 1 $q EF_RUNTIME 3] @tag:{pair}",
                zero, cancel::Token{}, &matched_keys),
            2u);
  EXPECT_THAT(matched_keys, ::testing::UnorderedElementsAre("start", "target"));
}

// `inside` keys at squared L2 distance 0.01 * (i + 1)^2 from the origin, all
// within radius 1, followed by `far` keys at squared distance 100 or more.
std::vector<std::vector<float>> VectorsNearOrigin(int inside, int far) {
  std::vector<std::vector<float>> vectors;
  for (int i = 0; i < inside + far; ++i) {
    std::vector<float> v(kVectorDimensions, 0.0f);
    v[0] = i < inside ? 0.1f * (i + 1) : 10.0f + i;
    vectors.push_back(std::move(v));
  }
  return vectors;
}

// The App truncation counter moves once for a VECTOR_RANGE query that the
// shard truncated, and not for one whose matches exactly fill the cap, on
// every path: FLAT, the HNSW walk and its exact scans, and the compound drain.
// The developer non-vector counter does not move for any of them.
TEST_F(ValkeySearchTest, VectorRangeTruncationCounterCountsTruncatedQueries)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kCap = 3;
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(kCap));
  const std::vector<float> origin(kVectorDimensions, 0.0f);
  std::vector<float> unit(kVectorDimensions, 0.0f);
  unit[0] = 1.0f;
  struct Case {
    const char *name;
    bool hnsw;
    data_model::DistanceMetric metric;
    const char *filter;
  };
  const Case kCases[] = {
      {"flat", false, data_model::DISTANCE_METRIC_L2,
       "@vector:[VECTOR_RANGE 1 $q]"},
      {"hnsw walk", true, data_model::DISTANCE_METRIC_L2,
       "@vector:[VECTOR_RANGE 1 $q]"},
      {"hnsw cosine scan", true, data_model::DISTANCE_METRIC_COSINE,
       "@vector:[VECTOR_RANGE 2 $q]"},
      {"compound and", false, data_model::DISTANCE_METRIC_L2,
       "@vector:[VECTOR_RANGE 1 $q] @tag:{keep}"},
      {"compound or", true, data_model::DISTANCE_METRIC_L2,
       "@vector:[VECTOR_RANGE 1 $q] | @tag:{none}"},
  };
  for (const Case &c : kCases) {
    const bool cosine = c.metric == data_model::DISTANCE_METRIC_COSINE;
    for (int inside : {kCap, kCap + 1}) {
      SCOPED_TRACE(absl::StrCat(c.name, ", ", inside, " matches"));
      // Every COSINE key is within radius 2, so that index has no far keys.
      auto schema = MakeVectorRangeSchema(
          c.hnsw, c.metric, VectorsNearOrigin(inside, cosine ? 0 : 20));
      const int64_t app_before =
          query::GetVectorRangeResultsFetchedLimitedCount();
      const int64_t dev_before =
          query::GetNonVectorResultsFetchedLimitedCount();
      EXPECT_EQ(
          CountVectorRangeMatches(schema, c.filter, cosine ? unit : origin),
          static_cast<size_t>(kCap));
      EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(),
                app_before + (inside > kCap ? 1 : 0));
      EXPECT_EQ(query::GetNonVectorResultsFetchedLimitedCount(), dev_before);
    }
  }
}

// Each HNSW exact-scan reason moves its own developer counter and no other.
TEST_F(ValkeySearchTest, VectorRangeExactFallbackCountersCountTheirReason)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kCap = 3;
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  using indexes::RangeFallback;
  constexpr RangeFallback kReasons[] = {
      RangeFallback::kCapZero, RangeFallback::kCosineFullRadius,
      RangeFallback::kNonFiniteDistance, RangeFallback::kShellFilled};
  std::vector<float> origin(kVectorDimensions, 0.0f);
  std::vector<float> unit(kVectorDimensions, 0.0f);
  unit[0] = 1.0f;
  // An infinite IP query is at NaN from every key with a zero first component.
  std::vector<float> infinite(kVectorDimensions, 0.0f);
  infinite[0] = indexes::scoring::PositiveInf();
  std::vector<std::vector<float>> off_axis = VectorsNearOrigin(5, 0);
  for (auto &v : off_axis) {
    std::swap(v[0], v[1]);
  }
  struct Case {
    RangeFallback expected;
    int cap;
    data_model::DistanceMetric metric;
    std::vector<std::vector<float>> vectors;
    const char *filter;
    const std::vector<float> &query;
  };
  const Case kCases[] = {
      {RangeFallback::kNone, kCap, data_model::DISTANCE_METRIC_L2,
       VectorsNearOrigin(kCap + 1, 20), "@vector:[VECTOR_RANGE 1 $q]", origin},
      {RangeFallback::kCapZero, 0, data_model::DISTANCE_METRIC_L2,
       VectorsNearOrigin(2, 20), "@vector:[VECTOR_RANGE 1 $q]", origin},
      {RangeFallback::kCosineFullRadius, kCap,
       data_model::DISTANCE_METRIC_COSINE, VectorsNearOrigin(2, 0),
       "@vector:[VECTOR_RANGE 2 $q]", unit},
      {RangeFallback::kNonFiniteDistance, kCap, data_model::DISTANCE_METRIC_IP,
       off_axis, "@vector:[VECTOR_RANGE 0 $q]", infinite},
      {RangeFallback::kShellFilled, kCap, data_model::DISTANCE_METRIC_L2,
       VectorsNearOrigin(kCap, 20), "@vector:[VECTOR_RANGE 1 $q]", origin},
  };
  for (const Case &c : kCases) {
    SCOPED_TRACE(
        absl::StrCat("expected reason ", static_cast<int>(c.expected)));
    VMSDK_EXPECT_OK(fetch_cap.SetValue(c.cap));
    auto schema = MakeVectorRangeSchema(/*hnsw=*/true, c.metric, c.vectors);
    std::vector<int64_t> before;
    for (RangeFallback reason : kReasons) {
      before.push_back(query::GetVectorRangeFallbackCount(reason));
    }
    CountVectorRangeMatches(schema, c.filter, c.query);
    for (size_t i = 0; i < std::size(kReasons); ++i) {
      EXPECT_EQ(query::GetVectorRangeFallbackCount(kReasons[i]) - before[i],
                kReasons[i] == c.expected ? 1 : 0)
          << "reason " << static_cast<int>(kReasons[i]);
    }
  }
}

// Once an additional unique match proves a compound VECTOR_RANGE query
// truncated, the drain stops: it polls the token once per fetched key, so it
// polls about the cap's worth of keys, not every key the OR branch matches.
TEST_F(ValkeySearchTest, CompoundVectorRangeDrainStopsAtTheWitness)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kCap = 3;
  constexpr int kTagged = 100;
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(kCap));
  // Two vector keys, both outside the radius; every key matches the tag.
  auto schema = MakeVectorRangeSchema(
      /*hnsw=*/false, data_model::DISTANCE_METRIC_L2, VectorsNearOrigin(0, 2));
  auto tag_index =
      std::dynamic_pointer_cast<indexes::Tag>(schema->GetIndex("tag").value());
  ASSERT_NE(tag_index, nullptr);
  for (int i = 0; i < kTagged; ++i) {
    auto key = StringInternStore::Intern(absl::StrCat("t", i));
    schema->SetIndexMutationSequenceNumber(key, 0);
    VMSDK_EXPECT_OK(tag_index->AddRecord(
        key, AttributeData(vmsdk::MakeUniqueValkeyString("keep"))));
  }
  auto counting = std::make_shared<PollCountingToken>();
  const int64_t before = query::GetVectorRangeResultsFetchedLimitedCount();
  EXPECT_EQ(CountVectorRangeMatches(
                schema, "@vector:[VECTOR_RANGE 1 $q] | @tag:{keep}",
                std::vector<float>(kVectorDimensions, 0.0f), counting->token()),
            static_cast<size_t>(kCap));
  EXPECT_EQ(query::GetVectorRangeResultsFetchedLimitedCount(), before + 1);
  // The FLAT scan polls once per stored vector, the drain once per key it
  // advances past.
  EXPECT_LE(counting->polls(), 2 + kCap + 1);
}

class ScoreTextQueryTestBase : public ValkeySearchTest {
 protected:
  // Schema with a text field "text", a case-insensitive tag field "color", and
  // a numeric field "rating", so ScoreTextQuery sees real posting lists and a
  // non-zero corpus. Each doc is (key, text, color); an empty color leaves the
  // doc untracked by the tag index, and the numeric field needs no records
  // (ScoreNode's numeric case returns 0 without touching the index).
  std::shared_ptr<MockIndexSchema> BuildTextTagSchema(
      const std::vector<std::tuple<std::string, std::string, std::string>>
          &docs,
      bool no_stem = true) {
    auto schema = CreateIndexSchema(kIndexSchemaName).value();
    EXPECT_CALL(*schema, GetIdentifier(::testing::_))
        .Times(::testing::AnyNumber());
    schema->CreateTextIndexSchema();
    auto text_schema = schema->GetTextIndexSchema();
    auto text = std::make_shared<indexes::Text>(
        CreateTextIndexProto(/*with_suffix_trie=*/true, no_stem, 1.0),
        text_schema);
    VMSDK_EXPECT_OK(schema->AddIndex("text", "text", text));
    auto tag = std::make_shared<indexes::Tag>(
        CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
    VMSDK_EXPECT_OK(schema->AddIndex("color", "color", tag));
    // A numeric field so text+numeric composition can be scored. ScoreNode's
    // kNumeric case returns 0 without touching the index (the pre-filter admits
    // range membership), so the numeric index needs no records for scoring.
    auto numeric =
        std::make_shared<indexes::Numeric>(CreateNumericIndexProto());
    VMSDK_EXPECT_OK(schema->AddIndex("rating", "rating", numeric));
    for (const auto &[k, content, color] : docs) {
      auto key = StringInternStore::Intern(k);
      VMSDK_EXPECT_OK(text->AddRecord(
          key, AttributeData(vmsdk::MakeUniqueValkeyString(content))));
      text_schema->CommitKeyData(key);
      if (!color.empty()) {
        VMSDK_EXPECT_OK(tag->AddRecord(
            key, AttributeData(vmsdk::MakeUniqueValkeyString(color))));
      }
      schema->SetIndexMutationSequenceNumber(key, 0);
    }
    return schema;
  }

  // Schema with ONLY a case-insensitive tag field "color" (no text field), for
  // the degenerate text-less case. Each doc is (key, color).
  std::shared_ptr<MockIndexSchema> BuildTagOnlySchema(
      const std::vector<std::pair<std::string, std::string>> &docs) {
    auto schema = CreateIndexSchema(kIndexSchemaName).value();
    EXPECT_CALL(*schema, GetIdentifier(::testing::_))
        .Times(::testing::AnyNumber());
    auto tag = std::make_shared<indexes::Tag>(
        CreateTagIndexProto(/*separator=*/",", /*case_sensitive=*/false));
    VMSDK_EXPECT_OK(schema->AddIndex("color", "color", tag));
    for (const auto &[k, color] : docs) {
      auto key = StringInternStore::Intern(k);
      VMSDK_EXPECT_OK(tag->AddRecord(
          key, AttributeData(vmsdk::MakeUniqueValkeyString(color))));
      schema->SetIndexMutationSequenceNumber(key, 0);
    }
    return schema;
  }

  // Schema with two TEXT fields ("title" stems, "body" is NOSTEM) sharing one
  // posting tree, plus a numeric field "rating" so combined text+numeric
  // queries parse. Docs are (key, title, body); "" skips that field.
  std::shared_ptr<MockIndexSchema> BuildTwoTextFieldSchema(
      const std::vector<std::tuple<std::string, std::string, std::string>>
          &docs) {
    auto schema = CreateIndexSchema(kIndexSchemaName).value();
    EXPECT_CALL(*schema, GetIdentifier(::testing::_))
        .Times(::testing::AnyNumber());
    schema->CreateTextIndexSchema();
    auto text_schema = schema->GetTextIndexSchema();
    auto title = std::make_shared<indexes::Text>(
        CreateTextIndexProto(/*with_suffix_trie=*/true, /*no_stem=*/false, 1.0),
        text_schema);
    VMSDK_EXPECT_OK(schema->AddIndex("title", "title", title));
    auto body = std::make_shared<indexes::Text>(
        CreateTextIndexProto(/*with_suffix_trie=*/true, /*no_stem=*/true, 1.0),
        text_schema);
    VMSDK_EXPECT_OK(schema->AddIndex("body", "body", body));
    auto numeric =
        std::make_shared<indexes::Numeric>(CreateNumericIndexProto());
    VMSDK_EXPECT_OK(schema->AddIndex("rating", "rating", numeric));
    for (const auto &[k, title_text, body_text] : docs) {
      auto key = StringInternStore::Intern(k);
      if (!title_text.empty()) {
        VMSDK_EXPECT_OK(title->AddRecord(
            key, AttributeData(vmsdk::MakeUniqueValkeyString(title_text))));
      }
      if (!body_text.empty()) {
        VMSDK_EXPECT_OK(body->AddRecord(
            key, AttributeData(vmsdk::MakeUniqueValkeyString(body_text))));
      }
      text_schema->CommitKeyData(key);
      schema->SetIndexMutationSequenceNumber(key, 0);
    }
    return schema;
  }

  // Score `key` against `filter`; nullopt when the predicate did not match.
  std::optional<float> Score(MockIndexSchema &schema, absl::string_view filter,
                             const std::string &key) {
    TextParsingOptions options{};
    auto parsed = FilterParser(schema, filter, options).Parse();
    EXPECT_TRUE(parsed.ok()) << parsed.status();
    auto interned = StringInternStore::Intern(key);
    std::vector<indexes::BorrowedNeighbor> cands{
        {BorrowedInternedStringPtr(interned), 0.0f, 0.0f}};
    const auto *scorer =
        indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
    vmsdk::ReaderMutexLock lock(&schema.GetTimeSlicedMutex());
    query::QueryContext query_ctx(schema, scorer);
    query::ScoreTextQuery(parsed.value().root_predicate.get(), cands,
                          query_ctx);
    if (cands.empty()) {
      return std::nullopt;
    }
    return cands[0].score;
  }

  // Main-thread recompute of `key` for `filter`, as VerifyFilter does for a
  // mutated document: a fresh main-thread context, no time-sliced lock, tag
  // membership from `record_tags` (field identifier -> tag string).
  std::optional<float> Recompute(
      MockIndexSchema &schema, absl::string_view filter, const std::string &key,
      const std::vector<std::pair<std::string, std::string>> &record_tags =
          {}) {
    TextParsingOptions options{};
    auto parsed = FilterParser(schema, filter, options).Parse();
    EXPECT_TRUE(parsed.ok()) << parsed.status();
    const auto *scorer =
        indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
    query::QueryContext query_ctx(schema, scorer, query::LockMode::kShortLocks);
    RecordsMap records;
    for (const auto &[field, value] : record_tags) {
      records.emplace(field,
                      RecordsMapValue(vmsdk::MakeUniqueValkeyString(field),
                                      vmsdk::MakeUniqueValkeyString(value)));
    }
    return query::RecomputeDocumentScore(parsed.value().root_predicate.get(),
                                         StringInternStore::Intern(key),
                                         query_ctx, records);
  }

  // The EXPLAINSCORE tree for `key` and `filter`, in the read phase.
  indexes::scoring::ScoreExplanation Explain(MockIndexSchema &schema,
                                             absl::string_view filter,
                                             const std::string &key) {
    TextParsingOptions options{};
    auto parsed = FilterParser(schema, filter, options).Parse();
    EXPECT_TRUE(parsed.ok()) << parsed.status();
    UnitTestSearchParameters params;
    params.filter_parse_results = std::move(parsed.value());
    vmsdk::ReaderMutexLock lock(&schema.GetTimeSlicedMutex());
    query::QueryContext query_ctx(
        schema,
        indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std));
    indexes::scoring::ScoreExplanation explanation;
    query::ExplainDocumentScore(
        params, BorrowedInternedStringPtr(StringInternStore::Intern(key)),
        query_ctx, nullptr, explanation);
    return explanation;
  }

  // Score `key` for `filter` through the IN-ITERATOR path
  // (TextIterator::GetScore), which is the path pure-text prefix/suffix/fuzzy
  // queries run on -- unlike Score() above, which uses the extra-step
  // ScoreTextQuery. Mirrors DoSearchNonVector's per-key scoring, which is
  // GetScore() alone -- the leaf weight is already folded into it.
  // `filter` must be a single text predicate.
  // Returns nullopt when the document does not match.
  std::optional<float> ScoreViaIterator(MockIndexSchema &schema,
                                        absl::string_view filter,
                                        const std::string &key) {
    TextParsingOptions options{};
    auto parsed = FilterParser(schema, filter, options).Parse();
    EXPECT_TRUE(parsed.ok()) << parsed.status();
    auto *text_pred = dynamic_cast<query::TextPredicate *>(
        parsed.value().root_predicate.get());
    EXPECT_NE(text_pred, nullptr) << "not a single text predicate: " << filter;
    if (text_pred == nullptr) return std::nullopt;
    text_pred->SetScorer(
        indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std));
    auto text_index = schema.GetTextIndexSchema()->GetTextIndex();
    auto interned = StringInternStore::Intern(key);
    vmsdk::ReaderMutexLock lock(&schema.GetTimeSlicedMutex());
    auto iter = text_pred->BuildTextIterator(
        text_index, text_pred->GetFieldMask(), /*require_positions=*/false,
        /*or_weight_multiplier=*/1.0f);
    if (!iter->SeekForwardKey(interned) || iter->DoneKeys())
      return std::nullopt;
    if (iter->CurrentKey()->Str() != key) return std::nullopt;
    return iter->GetScore();
  }
};

// Every case has the same shape: score `filter` against `key`, compare to a
// linear combination of baseline single-filter scores on the same key.
// `expected` receives the baseline scores in the order they appear in
// `baselines`. Optional `zero_score_keys` asserts the filter retains those
// keys (already admitted by the pre-filter, but re-deriving a non-match here)
// with a zero score rather than dropping them. Docs are (key, text, color);
// pass "" for either field a case does not use.
struct ScoreCase {
  std::string test_name;
  std::vector<std::tuple<std::string, std::string, std::string>> docs;
  std::string key;
  std::vector<std::string> baselines;
  std::string filter;
  std::function<float(const std::vector<float> &)> expected;
  std::vector<std::string> zero_score_keys;
};

class ScoreTextQueryTest : public ScoreTextQueryTestBase,
                           public testing::WithParamInterface<ScoreCase> {};

TEST_P(ScoreTextQueryTest, ScoreMatchesFormula) {
  const auto &c = GetParam();
  auto schema = BuildTextTagSchema(c.docs);
  std::vector<float> bases;
  for (const auto &f : c.baselines) {
    auto s = Score(*schema, f, c.key);
    ASSERT_TRUE(s.has_value()) << "baseline did not match: " << f;
    bases.push_back(*s);
  }
  auto got = Score(*schema, c.filter, c.key);
  ASSERT_TRUE(got.has_value()) << "filter did not match: " << c.filter;
  EXPECT_NEAR(*got, c.expected(bases), 1e-4f);
  for (const auto &k : c.zero_score_keys) {
    auto s = Score(*schema, c.filter, k);
    ASSERT_TRUE(s.has_value())
        << "candidate dropped instead of retained: " << k;
    EXPECT_EQ(*s, 0.0f) << "expected zero score for non-matching key: " << k;
  }
}

INSTANTIATE_TEST_SUITE_P(
    ScoreTextQueryTests, ScoreTextQueryTest,
    ValuesIn<ScoreCase>({
        // --- Text leaf weight + AND/OR composition ---
        // Leaf weight scales the score linearly.
        {.test_name = "text_weight_0_1",
         .docs = {{"key1", "hello world", ""}},
         .key = "key1",
         .baselines = {"@text:hello"},
         .filter = "(@text:hello) => { $weight: 0.1; }",
         .expected = [](const auto &b) { return 0.1f * b[0]; }},
        {.test_name = "text_weight_100",
         .docs = {{"key1", "hello world", ""}},
         .key = "key1",
         .baselines = {"@text:hello"},
         .filter = "(@text:hello) => { $weight: 100; }",
         .expected = [](const auto &b) { return 100.0f * b[0]; }},
        // AND with default weight sums matching children; a doc missing a child
        // term re-derives a non-match here, but stays admitted with a zero
        // score
        // rather than being dropped.
        {.test_name = "AndPredicateScoreSumsChildWeights",
         .docs = {{"key1", "hello world", ""}, {"key2", "hello there", ""}},
         .key = "key1",
         .baselines = {"@text:hello", "@text:world"},
         .filter = "@text:hello @text:world",
         .expected = [](const auto &b) { return b[0] + b[1]; },
         .zero_score_keys = {"key2"}},
        {.test_name = "AndPredicateOwnWeightMultipliesSum",
         .docs = {{"key1", "hello world", ""}},
         .key = "key1",
         .baselines = {"@text:hello @text:world"},
         .filter = "(@text:hello @text:world) => { $weight: 4.0; }",
         .expected = [](const auto &b) { return 4.0f * b[0]; }},
        {.test_name = "AndDefaultWeightChildrenSumToCount",
         .docs = {{"key1", "hello brave new world", ""}},
         .key = "key1",
         .baselines = {"@text:hello", "@text:brave", "@text:world"},
         .filter = "@text:hello @text:brave @text:world",
         .expected = [](const auto &b) { return b[0] + b[1] + b[2]; }},
        {.test_name = "OrPredicateDefaultWeightChildrenSum",
         .docs = {{"key1", "hello world", ""}},
         .key = "key1",
         .baselines = {"@text:hello", "@text:world"},
         .filter = "@text:hello | @text:world",
         .expected = [](const auto &b) { return b[0] + b[1]; }},
        {.test_name = "NestedAndWeightsComposeMultiplicatively",
         .docs = {{"key1", "hello brave new world", ""}},
         .key = "key1",
         .baselines = {"@text:hello", "@text:brave", "@text:world"},
         .filter = "(@text:hello @text:brave) => { $weight: 4.0; } @text:world",
         .expected = [](const auto &b) { return 4.0f * (b[0] + b[1]) + b[2]; }},
        // Negation is a filter, not a scoring clause: it contributes 0.
        {.test_name = "NegateContributesZero",
         .docs = {{"key1", "hello world", ""}},
         .key = "key1",
         .baselines = {"@text:hello"},
         .filter = "@text:hello -@text:missing",
         .expected = [](const auto &b) { return b[0]; }},
        // Same, even for a doc that contains the negated term: candidate
        // filtering happens before scoring, so ScoreNode still adds zero for
        // the negation.
        {.test_name = "NegateDoesNotInflateEnclosingAnd",
         .docs = {{"key1", "hello world", ""}, {"key2", "hello there", ""}},
         .key = "key2",
         .baselines = {"@text:hello"},
         .filter = "@text:hello -@text:there",
         .expected = [](const auto &b) { return b[0]; }},

        // --- Numeric: a filter, never a ranker (contributes 0) ---
        // Adding a numeric clause to a text query changes nothing.
        {.test_name = "NumericClauseAddsZeroToText",
         .docs = {{"key1", "hello world", ""}},
         .key = "key1",
         .baselines = {"@text:hello"},
         .filter = "@text:hello @rating:[0 100]",
         .expected = [](const auto &b) { return b[0]; }},
        // The enclosing group weight multiplies the text term; numeric adds 0.
        {.test_name = "NumericInWeightedGroupContributesZero",
         .docs = {{"key1", "hello world", ""}},
         .key = "key1",
         .baselines = {"@text:hello"},
         .filter = "(@text:hello @rating:[0 100]) => { $weight: 4.0; }",
         .expected = [](const auto &b) { return 4.0f * b[0]; }},

        // --- Tag: BM25 term with F ≡ 1, IDF over per-tag-value doc count ---
        // $weight scales the tag term linearly.
        {.test_name = "TagWeightScalesTerm",
         .docs = {{"d1", "aa bb", "red"}, {"d2", "aa bb", "blue"}},
         .key = "d1",
         .baselines = {"@color:{red}"},
         .filter = "(@color:{red}) => { $weight: 3.0; }",
         .expected = [](const auto &b) { return 3.0f * b[0]; }},
        // Text + tag AND sums the text term and the tag term.
        {.test_name = "TextAndTagTermsSum",
         .docs = {{"d1", "hello world", "red"}, {"d2", "hello there", "blue"}},
         .key = "d1",
         .baselines = {"@text:hello", "@color:{red}"},
         .filter = "@text:hello @color:{red}",
         .expected = [](const auto &b) { return b[0] + b[1]; }},
        // A union {red|blue} on a doc carrying both sums both value terms.
        {.test_name = "TagUnionSumsMatchedValues",
         .docs = {{"d1", "aa bb", "red"},
                  {"d2", "aa bb", "blue"},
                  {"d3", "aa bb", "red,blue"}},
         .key = "d3",
         .baselines = {"@color:{red}", "@color:{blue}"},
         .filter = "@color:{red|blue}",
         .expected = [](const auto &b) { return b[0] + b[1]; }},
        // A union of values that collapse to the same tag under the index's
        // case rules ({red|Red} on a case-insensitive index) must score the
        // value ONCE, not once per query spelling.
        {.test_name = "TagUnionCaseVariantsScoreOnce",
         .docs = {{"d1", "aa bb", "red"}, {"d2", "aa bb", "blue"}},
         .key = "d1",
         .baselines = {"@color:{red}"},
         .filter = "@color:{red|Red}",
         .expected = [](const auto &b) { return b[0]; }},
        // Same for prefix values: GetPrefixMatchDocCount applies the index's
        // case rules, so {re*|RE*} would otherwise credit the same
        // representative value twice.
        {.test_name = "TagUnionPrefixCaseVariantsScoreOnce",
         .docs = {{"d1", "aa bb", "red"}, {"d2", "aa bb", "blue"}},
         .key = "d1",
         .baselines = {"@color:{re*}"},
         .filter = "@color:{re*|RE*}",
         .expected = [](const auto &b) { return b[0]; }},
    }),
    [](const TestParamInfo<ScoreCase> &info) { return info.param.test_name; });

// --- Tag scoring: relationships not expressible as a same-key formula --------
//
// The formula-shaped cases ($weight, union sum, text+tag sum, numeric adds 0)
// live in the ScoreTextQueryTest param suite above. These remaining tests
// compare scores ACROSS keys / schemas, so they stay as standalone TEST_Fs on
// the shared ScoreTextQueryTestBase fixture. Semantics:
// docs/redis_numeric_tag_scoring.md.

// A rarer tag value scores higher (IDF). Text length is held equal across docs,
// so ordering is driven purely by tag-value document frequency:
// red -> 3 docs, blue -> 2, green -> 1, hence IDF(green) > IDF(blue) >
// IDF(red).
TEST_F(ScoreTextQueryTestBase, RarerTagValueScoresHigher) {
  auto schema = BuildTextTagSchema({
      {"d1", "aa bb", "red"},
      {"d2", "aa bb", "red,blue"},
      {"d3", "aa bb", "red,blue,green"},
  });
  auto red = Score(*schema, "@color:{red}", "d1");
  auto blue = Score(*schema, "@color:{blue}", "d2");
  auto green = Score(*schema, "@color:{green}", "d3");
  ASSERT_TRUE(red && blue && green);
  EXPECT_GT(*green, *blue);
  EXPECT_GT(*blue, *red);
  EXPECT_GT(*red, 0.0f);
}

// Tag term frequency is NOT counted (F ≡ 1): a value repeated within a document
// scores the same as a single occurrence. doc_len also counts TEXT tokens only,
// not tags, so the same holds for differing tag counts. Text is held equal.
TEST_F(ScoreTextQueryTestBase, TagFrequencyAndTagCountDoNotAffectScore) {
  auto schema = BuildTextTagSchema({
      {"d1", "aa bb", "red"},
      {"d2", "aa bb", "red,red,red"},
      {"d3", "aa bb", "red,blue,green,yellow,purple"},
  });
  auto single = Score(*schema, "@color:{red}", "d1");
  auto repeated = Score(*schema, "@color:{red}", "d2");   // F still 1
  auto many_tags = Score(*schema, "@color:{red}", "d3");  // doc_len still 2
  ASSERT_TRUE(single && repeated && many_tags);
  EXPECT_FLOAT_EQ(*single, *repeated);
  EXPECT_FLOAT_EQ(*single, *many_tags);
}

// Shorter TEXT gets a mild boost on its tag term (doc-length normalization uses
// the TEXT length).
TEST_F(ScoreTextQueryTestBase, ShorterTextBoostsTagTerm) {
  auto schema = BuildTextTagSchema({
      {"d1", "aa", "red"},           // text length 1
      {"d2", "aa bb cc dd", "red"},  // text length 4
  });
  auto short_doc = Score(*schema, "@color:{red}", "d1");
  auto long_doc = Score(*schema, "@color:{red}", "d2");
  ASSERT_TRUE(short_doc && long_doc);
  EXPECT_GT(*short_doc, *long_doc);
}

// On a text-less index every doc has TEXT length 0, so avg_doc_len is 0 and the
// scorer returns a well-defined 0 — NOT Redis's nan. The candidate is kept
// (matched), just contributes nothing to relevance.
TEST_F(ScoreTextQueryTestBase, TextLessIndexScoresZeroNotNan) {
  auto schema = BuildTagOnlySchema({{"d1", "red"}, {"d2", "blue"}});
  auto score = Score(*schema, "@color:{red}", "d1");
  ASSERT_TRUE(score.has_value());
  EXPECT_FALSE(indexes::scoring::IsNaN(*score));
  EXPECT_FLOAT_EQ(*score, 0.0f);
}

// A scorer that hands back NaN, to drive the scoring boundary directly. Scorer
// is a public virtual seam, so a NaN there is reachable regardless of what
// BM25STD itself can produce. std::isnan/std::nanf are unusable under
// -ffast-math, so build the NaN from its bit pattern and classify it with the
// codebase's own bit-pattern check.
class NaNScorer : public indexes::scoring::Scorer {
 public:
  static float MakeNaN() {
    static constexpr uint32_t kQuietNaNBits = 0x7FC00000U;
    float value;
    std::memcpy(&value, &kQuietNaNBits, sizeof(value));
    return value;
  }
  std::string_view Name() const override { return "NANTEST"; }
  indexes::scoring::ScorerType Type() const override {
    return indexes::scoring::ScorerType::kBm25Std;
  }
  bool NeedsDocumentLength() const override { return false; }
  float PrecomputeIDF(const indexes::scoring::IdfInput &) const override {
    return 1.0f;
  }
  float ScoreLeaf(const indexes::scoring::LeafScoreInput &) const override {
    return 1.0f;
  }
  float ComposeDocumentScore(float, float) const override { return MakeNaN(); }
  std::string ExplainLeaf(std::string_view,
                          const indexes::scoring::LeafScoreInput &,
                          float) const override {
    return "";
  }
  std::string ExplainGroup(float, float) const override { return ""; }
  std::string ExplainNonScoringLeaf() const override { return ""; }
  std::string ExplainDocument(float, float) const override { return ""; }
};

// A NaN must never reach Neighbor.score: SearchResult::TrimResults sorts on
// that field, and NaN compares false against everything, which violates strict
// weak ordering and makes std::sort undefined behavior rather than merely
// misordered.
TEST_F(ScoreTextQueryTestBase, NaNScoreIsClampedBeforeReachingNeighbor) {
  ASSERT_TRUE(indexes::scoring::IsNaN(NaNScorer::MakeNaN()))
      << "test cannot construct a NaN; the clamp assertion below is vacuous";
  auto schema = BuildTextTagSchema({{"d1", "hello world", "red"}});
  TextParsingOptions options{};
  auto parsed = FilterParser(*schema, "@text:hello", options).Parse();
  ASSERT_TRUE(parsed.ok()) << parsed.status();

  auto interned = StringInternStore::Intern("d1");
  std::vector<indexes::BorrowedNeighbor> cands{
      {BorrowedInternedStringPtr(interned), 0.0f, 0.0f}};
  NaNScorer nan_scorer;
  {
    vmsdk::ReaderMutexLock lock(&schema->GetTimeSlicedMutex());
    query::QueryContext query_ctx(*schema, &nan_scorer);
    query::ScoreTextQuery(parsed.value().root_predicate.get(), cands,
                          query_ctx);
  }
  ASSERT_EQ(cands.size(), 1u);
  EXPECT_FALSE(indexes::scoring::IsNaN(cands[0].score));
  EXPECT_FLOAT_EQ(cands[0].score, 0.0f);
}

// The main-thread recompute path must land on the same scale as the shard-side
// extra-step path (ScoreTextQuery) — both walk the same ScoreNode. Pinned at a
// real NON-ZERO value (text + tag terms) so a magnitude divergence in either
// path is caught; the numeric clause adds 0 and must not perturb it.
TEST_F(ScoreTextQueryTestBase, RecomputePathMatchesExtraStepAtNonZero) {
  auto schema = BuildTextTagSchema({
      {"d1", "hello world", "red"},
      {"d2", "hello there", "blue"},
  });
  const std::string filter = "@text:hello @color:{red} @rating:[0 100]";

  auto extra_step = Score(*schema, filter, "d1");
  ASSERT_TRUE(extra_step.has_value());
  EXPECT_GT(*extra_step, 0.0f);

  auto recomputed = Recompute(*schema, filter, "d1", {{"color", "red"}});
  ASSERT_TRUE(recomputed.has_value());
  EXPECT_FLOAT_EQ(*recomputed, *extra_step);
}

// Tag membership on the recompute path comes from the fetched record, not the
// index: a document whose tags changed is scored on what it carries now.
TEST_F(ScoreTextQueryTestBase, RecomputeScoresTagsFromRecord) {
  auto schema = BuildTextTagSchema({
      {"d1", "hello world", "red"},
      {"d2", "hello there", "blue"},
      {"d3", "hello you", "blue"},
  });
  const std::string filter = "@text:hello @color:{red|blue} @rating:[0 100]";
  auto text_only = Score(*schema, "@text:hello @rating:[0 100]", "d1");
  auto indexed = Score(*schema, filter, "d1");
  ASSERT_TRUE(text_only && indexed);

  // Record still says red: matches the index.
  EXPECT_FLOAT_EQ(*Recompute(*schema, filter, "d1", {{"color", "red"}}),
                  *indexed);
  // Record now says blue: blue's (lower) IDF is credited instead of red's.
  auto as_blue = Recompute(*schema, filter, "d1", {{"color", "blue"}});
  ASSERT_TRUE(as_blue);
  EXPECT_GT(*as_blue, *text_only);
  EXPECT_LT(*as_blue, *indexed);
  // Record dropped the field: the tag leaf contributes nothing.
  EXPECT_FLOAT_EQ(*Recompute(*schema, filter, "d1"), *text_only);
}

// A query that omits SCORER picks up the `default-scorer` config.
// Needs the fixture: UnitTestSearchParameters reaches ValkeyModule_Milliseconds
// via cancel::Make, and the mock module only lives between SetUp and TearDown.
TEST_F(ValkeySearchTest, DefaultScorerSeedsSearchParameters) {
  auto &config = options::GetDefaultScorer();
  const int original = config.GetValue();
  for (const auto &[name, expected] : *indexes::scoring::kScorerByStr) {
    VMSDK_EXPECT_OK(config.FromString(name));
    EXPECT_EQ(UnitTestSearchParameters().scorer, expected) << name;
  }
  VMSDK_EXPECT_OK(config.SetValue(original));
}

// A shard scores with whatever SearchParameters::scorer holds, so the fanout
// request must carry the coordinator's choice; otherwise SCORER is silently
// downgraded to the default on every shard.
TEST(ScorerFanoutTest, ScorerRoundTripsThroughGRPCRequest) {
  for (auto type : {indexes::scoring::ScorerType::kBm25Std,
                    indexes::scoring::ScorerType::kTfidf}) {
    EXPECT_EQ(coordinator::ScorerFromGRPC(coordinator::ScorerToGRPC(type)),
              type);
  }
  // An absent field (peer that predates the field) must mean the default.
  coordinator::SearchIndexPartitionRequest request;
  EXPECT_EQ(coordinator::ScorerFromGRPC(request.scorer()),
            indexes::scoring::ScorerType::kBm25Std);
}

// --- Stemmed-term scoring (extra-step path), docs/redis_stemming_scoring.md
// --- A stemmed query term expands to a UNION of independent BM25 leaves that
// are SUMMED, each with its own IDF and F: the exact surface term, the stem
// root literal, and the stem inflection group. Oracle values are pinned
// identically in the in-iterator path (text_test.cc
// StemScoringTest.ThreeLeafScores...), so this also guards that the two scoring
// paths agree.
TEST_F(ScoreTextQueryTestBase, StemThreeLeafScoresMatchOracle) {
  auto schema = BuildTextTagSchema(
      {{"d1", "running", ""}, {"d2", "runs", ""}, {"d3", "run", ""}},
      /*no_stem=*/false);
  auto d1 = Score(*schema, "@text:running", "d1");
  auto d2 = Score(*schema, "@text:running", "d2");
  auto d3 = Score(*schema, "@text:running", "d3");
  ASSERT_TRUE(d1 && d2 && d3);
  // d1 "running": exact leaf (idf 0.98) + stem leaf (idf 0.47, dt=2 distinct).
  EXPECT_NEAR(*d1, 1.450833f, 1e-3f);
  // d3 "run": scored only on the stem root literal leaf (its own idf 0.98).
  EXPECT_NEAR(*d3, 0.980829f, 1e-3f);
  // d2 "runs": scored only on the stem inflection leaf.
  EXPECT_NEAR(*d2, 0.470004f, 1e-3f);
  // Exact-form match outranks the root literal, which outranks the inflection.
  EXPECT_GT(*d1, *d3);
  EXPECT_GT(*d3, *d2);
}

// $weight multiplies the WHOLE expansion — every leaf of the stemmed term.
TEST_F(ScoreTextQueryTestBase, StemWeightScalesWholeExpansion) {
  auto schema = BuildTextTagSchema(
      {{"d1", "running", ""}, {"d2", "runs", ""}, {"d3", "run", ""}},
      /*no_stem=*/false);
  // d1 holds the exact word and an inflection, d3 the root, d2 an inflection.
  for (const char *doc : {"d1", "d2", "d3"}) {
    auto plain = Score(*schema, "@text:running", doc);
    auto weighted = Score(*schema, "(@text:running) => { $weight: 2; }", doc);
    ASSERT_TRUE(plain && weighted) << doc;
    EXPECT_NEAR(*weighted, 2.0f * *plain, 1e-3f) << doc;
  }
}

// The recompute path must match the shard-side extra-step path on a STEMMED
// query too — both walk the same grouped ScoreNode, so a divergence in the stem
// split is caught here.
TEST_F(ScoreTextQueryTestBase, StemRecomputePathMatchesExtraStep) {
  auto schema = BuildTextTagSchema(
      {{"d1", "running", ""}, {"d2", "runs", ""}, {"d3", "run", ""}},
      /*no_stem=*/false);
  const std::string filter = "@text:running";

  auto extra_step = Score(*schema, filter, "d1");
  ASSERT_TRUE(extra_step.has_value());
  EXPECT_GT(*extra_step, 0.0f);

  auto recomputed = Recompute(*schema, filter, "d1");
  ASSERT_TRUE(recomputed.has_value());
  EXPECT_FLOAT_EQ(*recomputed, *extra_step);
}

// EXPLAINSCORE names a stemmed term's parts as the reference does (word,
// `+root` for its inflections, `root`) and puts $weight on the group, its
// parts at weight 1.
TEST_F(ScoreTextQueryTestBase, ExplainStemGroup) {
  using ::testing::HasSubstr;
  using ::testing::StartsWith;
  auto schema = BuildTextTagSchema(
      {{"d1", "running", ""}, {"d2", "runs", ""}, {"d3", "run", ""}},
      /*no_stem=*/false);
  auto d1 = Explain(*schema, "(@text:running) => { $weight: 2; }", "d1");
  ASSERT_EQ(d1.children.size(), 1);
  const auto &group = d1.children[0];
  EXPECT_THAT(group.line, StartsWith("(Weight 2.00 * children BM25 "));
  ASSERT_EQ(group.children.size(), 2);
  EXPECT_THAT(group.children[0].line, StartsWith("running: ("));
  EXPECT_THAT(group.children[1].line, StartsWith("+run: ("));
  EXPECT_THAT(group.children[1].line, HasSubstr("= Weight 1.00 * IDF"));

  auto d3 = Explain(*schema, "@text:running", "d3");
  ASSERT_EQ(d3.children.size(), 1);
  ASSERT_EQ(d3.children[0].children.size(), 1);
  EXPECT_THAT(d3.children[0].children[0].line, StartsWith("run: ("));
}

// A document carrying several words of an expansion is explained with the word
// its score used, which depends on the order documents were scored in.
TEST_F(ScoreTextQueryTestBase, ExplainNamesTheScoredExpansionWord) {
  using ::testing::StartsWith;
  auto schema = BuildTextTagSchema({
      {"d0", "help", ""},
      {"d1", "hello help", ""},
      {"d2", "hello", ""},
  });
  TextParsingOptions options{};
  auto parsed = FilterParser(*schema, "@text:hel*", options).Parse();
  ASSERT_TRUE(parsed.ok()) << parsed.status();
  UnitTestSearchParameters params;
  params.filter_parse_results = std::move(parsed.value());
  const auto *root = params.filter_parse_results.root_predicate.get();
  const auto *scorer =
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
  auto d1 = StringInternStore::Intern("d1");
  auto help = Score(*schema, "@text:help", "d1");
  ASSERT_TRUE(help.has_value());

  vmsdk::ReaderMutexLock lock(&schema->GetTimeSlicedMutex());
  auto explain_d1 = [&](indexes::scoring::ExpansionWordRecorder *words) {
    query::QueryContext query_ctx(*schema, scorer);
    query_ctx.SetExpansionWords(words);
    indexes::scoring::ScoreExplanation explanation;
    query::ExplainDocumentScore(params, BorrowedInternedStringPtr(d1),
                                query_ctx, nullptr, explanation);
    EXPECT_EQ(explanation.children.size(), 1);
    EXPECT_EQ(explanation.children[0].children.size(), 1);
    return explanation.children[0].children[0].line;
  };

  // Scoring d0 first makes "help" the representative, so d1 scores "help"
  // although "hello" comes first in its own tree.
  indexes::scoring::ExpansionWordRecorder words;
  std::vector<indexes::BorrowedNeighbor> cands{
      {BorrowedInternedStringPtr(StringInternStore::Intern("d0")), 0.0f, 0.0f},
      {BorrowedInternedStringPtr(d1), 0.0f, 0.0f}};
  {
    query::QueryContext query_ctx(*schema, scorer);
    query_ctx.SetExpansionWords(&words);
    query::ScoreTextQuery(root, cands, query_ctx);
  }
  EXPECT_FLOAT_EQ(cands[1].score, *help);
  EXPECT_THAT(explain_d1(&words), StartsWith("help: ("));
  // Without the record the explanation could only guess.
  EXPECT_THAT(explain_d1(nullptr), StartsWith("hello: ("));
}

// A rescore explains in its one walk and scores exactly as a rescore without
// EXPLAINSCORE: rescoring d0 first in the shared context makes "help" the
// representative, so d1 scores and names "help", not its first word "hello".
TEST_F(ScoreTextQueryTestBase, ExplainRescoreKeepsTheScore) {
  using ::testing::StartsWith;
  auto schema = BuildTextTagSchema({
      {"d0", "help", ""},
      {"d1", "hello help", ""},
  });
  TextParsingOptions options{};
  auto parsed = FilterParser(*schema, "@text:hel*", options).Parse();
  ASSERT_TRUE(parsed.ok()) << parsed.status();
  UnitTestSearchParameters params;
  params.filter_parse_results = std::move(parsed.value());
  const auto *scorer =
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
  const RecordsMap records;
  auto d0 = StringInternStore::Intern("d0");
  auto d1 = StringInternStore::Intern("d1");

  query::QueryContext plain_ctx(*schema, scorer, query::LockMode::kShortLocks);
  const auto *root = params.filter_parse_results.root_predicate.get();
  query::RecomputeDocumentScore(root, d0, plain_ctx, records);
  auto plain = query::RecomputeDocumentScore(root, d1, plain_ctx, records);

  query::QueryContext ctx(*schema, scorer, query::LockMode::kShortLocks);
  indexes::scoring::ExpansionWordRecorder words;
  ctx.SetExpansionWords(&words);
  indexes::scoring::ScoreExplanation explanation;
  query::ExplainDocumentScore(params, BorrowedInternedStringPtr(d0), ctx,
                              &records, explanation);
  auto explained = query::ExplainDocumentScore(
      params, BorrowedInternedStringPtr(d1), ctx, &records, explanation);
  ASSERT_TRUE(plain && explained);
  EXPECT_FLOAT_EQ(*explained, *plain);
  ASSERT_EQ(explanation.children.size(), 1);
  ASSERT_EQ(explanation.children[0].children.size(), 1);
  EXPECT_THAT(explanation.children[0].children[0].line, StartsWith("help: ("));
}

// A stemmed term under an OR next to a numeric filter is checked one key at a
// time; a key holding only another form of the word must still match.
TEST_F(ScoreTextQueryTestBase, StemInflectionMatchesInPerKeyOr) {
  auto schema = BuildTextTagSchema(
      {{"d1", "orange", ""}, {"d2", "listening", ""}, {"d3", "orange", ""}},
      /*no_stem=*/false);
  auto rating = schema->GetIndex("rating").value();
  for (const auto &[k, v] : {std::pair{"d1", "100"}, std::pair{"d2", "100"},
                             std::pair{"d3", "200"}}) {
    VMSDK_EXPECT_OK(
        rating->AddRecord(StringInternStore::Intern(k),
                          AttributeData(vmsdk::MakeUniqueValkeyString(v))));
  }
  auto parsed =
      FilterParser(*schema, "(@text:oranges | @text:listened) @rating:[97 137]",
                   TextParsingOptions{})
          .Parse();
  ASSERT_TRUE(parsed.ok()) << parsed.status();
  query::QueryContext query_ctx(
      *schema,
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std));
  indexes::PrefilterEvaluator evaluator(query_ctx, parsed->query_operations,
                                        *schema,
                                        /*source_resolves_text=*/false);
  vmsdk::ReaderMutexLock lock(&schema->GetTimeSlicedMutex());
  auto matches = [&](const char *k) {
    return evaluator.Evaluate(*parsed->root_predicate,
                              StringInternStore::Intern(k));
  };
  EXPECT_TRUE(matches("d1"));
  EXPECT_TRUE(matches("d2"));
  EXPECT_FALSE(matches("d3"));  // out of the numeric range
}

// --- Field-scoped extra-step admission ---
// All TEXT fields share one posting tree, so a key's presence in a term's
// posting list does not mean the term occurred in the queried field. A doc
// holding the term only in ANOTHER field must contribute nothing on the
// extra-step path (the numeric clause forces it; ScoreTextQuery keeps the
// candidate at score 0 rather than dropping it), matching term.cc's
// in-iterator gating via ContainsFields.
TEST_F(ScoreTextQueryTestBase, FieldScopedTermGatesExtraStepAdmission) {
  auto schema =
      BuildTwoTextFieldSchema({{"d1", "hello", ""}, {"d2", "", "hello"}});
  // d1 carries `hello` only in title: the @body leaf must contribute nothing.
  auto d1 = Score(*schema, "@body:hello @rating:[0 100]", "d1");
  ASSERT_TRUE(d1.has_value());
  EXPECT_FLOAT_EQ(*d1, 0.0f);
  auto d2 = Score(*schema, "@body:hello @rating:[0 100]", "d2");
  ASSERT_TRUE(d2.has_value());
  EXPECT_GT(*d2, 0.0f);
  // Unscoped, the mask covers all fields (the ~0ULL sentinel): both score, and
  // equally (same tf, doc_len, and df).
  auto u1 = Score(*schema, "hello @rating:[0 100]", "d1");
  auto u2 = Score(*schema, "hello @rating:[0 100]", "d2");
  ASSERT_TRUE(u1 && u2);
  EXPECT_FLOAT_EQ(*u1, *u2);
}

// A stemmed field-scoped term must not score a doc whose only inflection lives
// in a NOSTEM field: the inflection posting exists (d2 put `runs` in the stem
// tree via the stemming title field), but d3 carries `runs` only in body.
TEST_F(ScoreTextQueryTestBase, StemVariantInNoStemFieldNotScored) {
  auto schema = BuildTwoTextFieldSchema(
      {{"d1", "running", ""}, {"d2", "runs", ""}, {"d3", "", "runs"}});
  auto d1 = Score(*schema, "@title:running @rating:[0 100]", "d1");
  auto d2 = Score(*schema, "@title:running @rating:[0 100]", "d2");
  ASSERT_TRUE(d1 && d2);
  EXPECT_GT(*d1, *d2);  // exact form outranks the inflection
  // d3's `runs` is in the shared posting list but only at body positions.
  auto d3 = Score(*schema, "@title:running @rating:[0 100]", "d3");
  ASSERT_TRUE(d3.has_value());
  EXPECT_FLOAT_EQ(*d3, 0.0f);
}

// Querying `running` also scores the stem root `run` — but only in fields that
// stem. d3 and d4 both hold `run`, d3 in NOSTEM body and d4 in stemming title,
// so only d4 may score.
TEST_F(ScoreTextQueryTestBase, StemRootLiteralInNoStemFieldNotScored) {
  auto schema = BuildTwoTextFieldSchema({{"d1", "running", ""},
                                         {"d2", "runs", ""},
                                         {"d3", "", "run"},
                                         {"d4", "run", ""}});
  const std::string filter = "@title:running @rating:[0 100]";
  auto d3 = Score(*schema, filter, "d3");
  ASSERT_TRUE(d3.has_value());
  EXPECT_FLOAT_EQ(*d3, 0.0f);
  auto d4 = Score(*schema, filter, "d4");
  ASSERT_TRUE(d4.has_value());
  EXPECT_GT(*d4, 0.0f);
  // Searching `run` directly does find d3, so the 0 above is the field gate and
  // not a missing posting.
  auto literal = Score(*schema, "@body:run @rating:[0 100]", "d3");
  ASSERT_TRUE(literal.has_value());
  EXPECT_GT(*literal, 0.0f);
  // Pure-text queries score in the iterator instead; same verdict expected.
  EXPECT_FALSE(ScoreViaIterator(*schema, "@title:running", "d3"));
  EXPECT_TRUE(ScoreViaIterator(*schema, "@title:running", "d4"));
}

// A word that is its own stem gets no stem-tree entry (lexer.cc adds a mapping
// only when the stemmed form differs), so a corpus holding just `run` has no
// root for `running` to look up. The root literal must still be searched.
TEST_F(ScoreTextQueryTestBase, StemRootWithoutStemTreeEntryStillMatches) {
  auto schema = BuildTwoTextFieldSchema({{"d1", "run", ""}});
  auto score = Score(*schema, "@title:running @rating:[0 100]", "d1");
  ASSERT_TRUE(score.has_value());
  EXPECT_GT(*score, 0.0f);
  EXPECT_TRUE(ScoreViaIterator(*schema, "@title:running", "d1"));
}

// Same rule with no field named: an unscoped query searches body too, yet
// stemming stays off there, so `run`/`runs` in body still score nothing. This
// is the only query shape where "all fields" and "stemming fields" differ.
TEST_F(ScoreTextQueryTestBase, UnscopedStemDoesNotReachNoStemField) {
  auto schema = BuildTwoTextFieldSchema({{"d1", "running", ""},
                                         {"d2", "runs", ""},
                                         {"d3", "", "run"},
                                         {"d5", "", "runs"}});
  const std::string filter = "running @rating:[0 100]";
  auto d1 = Score(*schema, filter, "d1");
  ASSERT_TRUE(d1.has_value());
  EXPECT_GT(*d1, 0.0f);
  // d3 holds the root `run`, d5 the inflection `runs` -- both in body only.
  for (const auto &key : {"d3", "d5"}) {
    auto score = Score(*schema, filter, key);
    ASSERT_TRUE(score.has_value()) << key;
    EXPECT_FLOAT_EQ(*score, 0.0f) << key;
    EXPECT_FALSE(ScoreViaIterator(*schema, "running", key)) << key;
  }
}

// The recompute path walks the same grouped ScoreNode, so field-scoped
// admission must agree with the extra-step path.
TEST_F(ScoreTextQueryTestBase, FieldScopedRecomputePathAgrees) {
  auto schema =
      BuildTwoTextFieldSchema({{"d1", "hello", ""}, {"d2", "", "hello"}});
  const std::string filter = "@body:hello @rating:[0 100]";
  // A non-match is nullopt (the caller owns the keep-or-drop decision); the
  // field-scoped leaf must reject d1.
  EXPECT_FALSE(Recompute(*schema, filter, "d1"));
  auto recomputed = Recompute(*schema, filter, "d2");
  auto extra_step = Score(*schema, filter, "d2");
  ASSERT_TRUE(recomputed && extra_step);
  EXPECT_FLOAT_EQ(*recomputed, *extra_step);
}

// --- Prefix / suffix / fuzzy expansion scoring (in-iterator path) ------------
//
// Contract (docs/redis_prefix_suffix_fuzzy_scoring.md): an expansion
// contributes exactly ONE matched term's BM25 (its own IDF + own F), never the
// sum over matched terms. A doc matching a single expansion term therefore
// scores identically to the exact-term query for that term.

// A doc matching the prefix via a single term scores like the exact term.
TEST_F(ScoreTextQueryTestBase, PrefixSingleMatchEqualsExactTerm) {
  auto schema = BuildTextTagSchema({
      {"d_cat", "cat", ""},
      {"d_cats", "cats", ""},
      {"d_dog", "dog", ""},
  });
  auto prefix = ScoreViaIterator(*schema, "@text:cat*", "d_cat");
  auto exact = ScoreViaIterator(*schema, "@text:cat", "d_cat");
  ASSERT_TRUE(prefix && exact);
  EXPECT_GT(*prefix, 0.0f);
  EXPECT_FLOAT_EQ(*prefix, *exact);
}

// A doc matching the prefix via SEVERAL terms is scored on ONE of them, never
// their sum (category df=3, catalog df=1 -> distinct IDFs, so the pick is
// observable). Which term wins is an unspecified union artifact, so assert only
// the invariant: score == one candidate's BM25 and strictly below their sum.
TEST_F(ScoreTextQueryTestBase, PrefixMultiMatchScoresOneTermNotSum) {
  auto schema = BuildTextTagSchema({
      {"d_cat", "cat", ""},
      {"d_multi", "category catalog", ""},
      {"d_cat2", "category", ""},
      {"d_cat3", "category", ""},
  });
  auto prefix = ScoreViaIterator(*schema, "@text:cat*", "d_multi");
  auto only_category = ScoreViaIterator(*schema, "@text:category", "d_multi");
  auto only_catalog = ScoreViaIterator(*schema, "@text:catalog", "d_multi");
  ASSERT_TRUE(prefix && only_category && only_catalog);
  EXPECT_LT(*prefix, *only_category + *only_catalog);
  EXPECT_TRUE(std::fabs(*prefix - *only_category) < 1e-4f ||
              std::fabs(*prefix - *only_catalog) < 1e-4f)
      << "prefix=" << *prefix << " category=" << *only_category
      << " catalog=" << *only_catalog;
}

// A doc matching the suffix via a single term scores like the exact term.
TEST_F(ScoreTextQueryTestBase, SuffixSingleMatchEqualsExactTerm) {
  auto schema = BuildTextTagSchema({
      {"d_run", "running", ""},
      {"d_jog", "jogging", ""},
      {"d_dog", "dog", ""},
  });
  auto suffix = ScoreViaIterator(*schema, "@text:*ing", "d_run");
  auto exact = ScoreViaIterator(*schema, "@text:running", "d_run");
  ASSERT_TRUE(suffix && exact);
  EXPECT_GT(*suffix, 0.0f);
  EXPECT_FLOAT_EQ(*suffix, *exact);
}

// A doc matching the fuzzy pattern via a single term scores like the exact
// term.
TEST_F(ScoreTextQueryTestBase, FuzzySingleMatchEqualsExactTerm) {
  auto schema = BuildTextTagSchema({
      {"d_cat", "cat", ""},
      {"d_dog", "dog", ""},
      {"d_bird", "bird", ""},
  });
  auto fuzzy = ScoreViaIterator(*schema, "@text:%cat%", "d_cat");
  auto exact = ScoreViaIterator(*schema, "@text:cat", "d_cat");
  ASSERT_TRUE(fuzzy && exact);
  EXPECT_GT(*fuzzy, 0.0f);
  EXPECT_FLOAT_EQ(*fuzzy, *exact);
}

// --- Expansion scoring: extra-step path (ScoreTextQuery / ScoreNode) ---------
//
// The tests above drive the in-iterator path (pure-text queries). Score() below
// always takes the extra-step ScoreNode path -- the one combined (text +
// numeric/tag/negate) queries use. Same contract: one matched term, not the
// sum. The representative pick (first present expansion term) can differ from
// the in-iterator heap pick on multi-match docs, so cross-path equality is
// asserted only on single-match docs.

TEST_F(ScoreTextQueryTestBase, ExtraStepPrefixSingleMatchEqualsExactTerm) {
  auto schema = BuildTextTagSchema({
      {"d_cat", "cat", ""},
      {"d_cats", "cats", ""},
      {"d_dog", "dog", ""},
  });
  auto prefix = Score(*schema, "@text:cat*", "d_cat");
  auto exact = Score(*schema, "@text:cat", "d_cat");
  ASSERT_TRUE(prefix && exact);
  EXPECT_GT(*prefix, 0.0f);
  EXPECT_FLOAT_EQ(*prefix, *exact);
  // Single-match: extra-step and in-iterator pick the same (only) term.
  auto in_iter = ScoreViaIterator(*schema, "@text:cat*", "d_cat");
  ASSERT_TRUE(in_iter);
  EXPECT_FLOAT_EQ(*prefix, *in_iter);
}

TEST_F(ScoreTextQueryTestBase, ExtraStepPrefixMultiMatchScoresOneTermNotSum) {
  auto schema = BuildTextTagSchema({
      {"d_cat", "cat", ""},
      {"d_multi", "category catalog", ""},
      {"d_cat2", "category", ""},
      {"d_cat3", "category", ""},
  });
  auto prefix = Score(*schema, "@text:cat*", "d_multi");
  auto only_category = Score(*schema, "@text:category", "d_multi");
  auto only_catalog = Score(*schema, "@text:catalog", "d_multi");
  ASSERT_TRUE(prefix && only_category && only_catalog);
  EXPECT_LT(*prefix, *only_category + *only_catalog);
  EXPECT_TRUE(std::fabs(*prefix - *only_category) < 1e-4f ||
              std::fabs(*prefix - *only_catalog) < 1e-4f)
      << "prefix=" << *prefix << " category=" << *only_category
      << " catalog=" << *only_catalog;
}

TEST_F(ScoreTextQueryTestBase, ExtraStepSuffixSingleMatchEqualsExactTerm) {
  auto schema = BuildTextTagSchema({
      {"d_run", "running", ""},
      {"d_jog", "jogging", ""},
      {"d_dog", "dog", ""},
  });
  auto suffix = Score(*schema, "@text:*ing", "d_run");
  auto exact = Score(*schema, "@text:running", "d_run");
  ASSERT_TRUE(suffix && exact);
  EXPECT_GT(*suffix, 0.0f);
  EXPECT_FLOAT_EQ(*suffix, *exact);
}

TEST_F(ScoreTextQueryTestBase, ExtraStepFuzzySingleMatchEqualsExactTerm) {
  auto schema = BuildTextTagSchema({
      {"d_cat", "cat", ""},
      {"d_dog", "dog", ""},
      {"d_bird", "bird", ""},
  });
  auto fuzzy = Score(*schema, "@text:%cat%", "d_cat");
  auto exact = Score(*schema, "@text:cat", "d_cat");
  ASSERT_TRUE(fuzzy && exact);
  EXPECT_GT(*fuzzy, 0.0f);
  EXPECT_FLOAT_EQ(*fuzzy, *exact);
}

// The real reason the extra-step path matters: a prefix combined with a numeric
// clause. The numeric contributes 0, so the combined score equals the prefix
// alone -- and must be non-zero (the expansion IS scored here, unlike before).
TEST_F(ScoreTextQueryTestBase, ExtraStepPrefixInCombinedQueryScored) {
  auto schema = BuildTextTagSchema({
      {"d_cat", "cat", ""},
      {"d_cats", "cats", ""},
  });
  auto combined = Score(*schema, "@text:cat* @rating:[0 100]", "d_cat");
  auto prefix_only = Score(*schema, "@text:cat*", "d_cat");
  ASSERT_TRUE(combined && prefix_only);
  EXPECT_GT(*combined, 0.0f);
  EXPECT_FLOAT_EQ(*combined, *prefix_only);
}

// A field-scoped expansion must represent a doc by a term it carries in THAT
// field. d1 holds alxta in title and alzta in body, so `@body:al*` may only
// score it on alzta -- even though alxta sorts first among the matched terms.
// The two terms have different doc counts, so the wrong pick is visible.
TEST_F(ScoreTextQueryTestBase, ExpansionFieldScopePicksTermInQueriedField) {
  auto schema = BuildTwoTextFieldSchema({{"d1", "alxta", "alzta"},
                                         {"d2", "alxta", ""},
                                         {"d3", "alxta", ""},
                                         {"d4", "alxta", ""}});
  auto alzta = Score(*schema, "@body:alzta @rating:[0 100]", "d1");
  auto alxta = Score(*schema, "@title:alxta @rating:[0 100]", "d1");
  ASSERT_TRUE(alzta && alxta);
  ASSERT_GT(*alzta, *alxta) << "fixture must give the two terms distinct IDFs";
  // Prefix, suffix and fuzzy all expand to both terms; all must pick alzta.
  for (const auto &pattern : {"@body:al*", "@body:*ta", "@body:%alata%"}) {
    auto scoped =
        Score(*schema, absl::StrCat(pattern, " @rating:[0 100]"), "d1");
    ASSERT_TRUE(scoped.has_value()) << pattern;
    EXPECT_FLOAT_EQ(*scoped, *alzta) << pattern;
    // Pure-text queries score in the iterator instead; same pick expected.
    auto in_iter = ScoreViaIterator(*schema, pattern, "d1");
    ASSERT_TRUE(in_iter.has_value()) << pattern;
    EXPECT_FLOAT_EQ(*in_iter, *alzta) << pattern;
  }
}

// --- Expansion representative (QueryContext) ----------------------------
//
// An expansion leaf caches one representative term: the most common match a
// scored document has offered so far. A document carrying it is scored by one
// probe; one that does not walks its own tree for a match and offers that,
// promoting it if more common. Either route scores the document's own term,
// never 0.

// Parses `filter` once and scores `keys` in order through one shared context,
// as a query does. Returns the per-key scores (nullopt = filter did not match)
// and exposes the context for inspection.
struct SharedCacheScorer {
  SharedCacheScorer(MockIndexSchema &schema, absl::string_view filter)
      : schema(schema),
        parsed(FilterParser(schema, filter, TextParsingOptions{}).Parse()),
        query_ctx(schema, scorer) {
    EXPECT_TRUE(parsed.ok()) << parsed.status();
  }
  std::optional<float> Score(const std::string &key) {
    auto interned = StringInternStore::Intern(key);
    std::vector<indexes::BorrowedNeighbor> cands{
        {BorrowedInternedStringPtr(interned), 0.0f, 0.0f}};
    vmsdk::ReaderMutexLock lock(&schema.GetTimeSlicedMutex());
    query::ScoreTextQuery(parsed->root_predicate.get(), cands, query_ctx);
    return cands.empty() ? std::nullopt : std::optional(cands[0].score);
  }
  // The first expansion leaf's representative, or null. Background-mode
  // leaves carry no word, so tests identify it by postings via
  // RepresentativeIs.
  const query::ExpansionLeaf::Term *Representative() {
    const query::Predicate *leaf = parsed->root_predicate.get();
    if (leaf->GetType() == query::PredicateType::kComposedAnd) {
      leaf = static_cast<const query::ComposedPredicate *>(leaf)
                 ->GetChildren()[0]
                 .get();
    }
    auto *expansion =
        std::get_if<query::ExpansionLeaf>(&query_ctx.GetOrResolve(leaf));
    if (expansion == nullptr || !expansion->representative) return nullptr;
    return &*expansion->representative;
  }
  bool RepresentativeIs(absl::string_view word) {
    const auto *rep = Representative();
    return rep != nullptr &&
           rep->term.postings == schema.GetTextIndexSchema()
                                     ->GetTextIndex()
                                     ->GetPrefix()
                                     .FindPostingsTarget(word);
  }

  MockIndexSchema &schema;
  const indexes::scoring::Scorer *scorer =
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
  absl::StatusOr<FilterParseResults> parsed;
  query::QueryContext query_ctx;
};

TEST_F(ScoreTextQueryTestBase, ExpansionRepresentativePromotesMostCommonTerm) {
  auto schema = BuildTextTagSchema({
      {"d_cats", "cats", ""},
      {"d_cat1", "cat", ""},
      {"d_cat2", "cat", ""},
      {"d_cat3", "cat", ""},
  });
  SharedCacheScorer prefix(*schema, "@text:cat* @rating:[0 100]");
  EXPECT_EQ(prefix.Representative(), nullptr);

  // First document: nothing cached, its own walk finds `cats`.
  auto cats = prefix.Score("d_cats");
  EXPECT_TRUE(prefix.RepresentativeIs("cats"));
  // A document without `cats` misses the probe, walks, and promotes `cat`.
  auto cat1 = prefix.Score("d_cat1");
  EXPECT_TRUE(prefix.RepresentativeIs("cat"));
  // Later `cat` documents are answered by the probe; the representative holds.
  auto cat2 = prefix.Score("d_cat2");
  EXPECT_TRUE(prefix.RepresentativeIs("cat"));
  // A `cats` document now misses and is still scored on its own term.
  auto cats_again = prefix.Score("d_cats");
  EXPECT_TRUE(prefix.RepresentativeIs("cat"));

  ASSERT_TRUE(cats && cat1 && cat2 && cats_again);
  EXPECT_FLOAT_EQ(*cats,
                  *Score(*schema, "@text:cats @rating:[0 100]", "d_cats"));
  EXPECT_FLOAT_EQ(*cats, *cats_again);
  EXPECT_FLOAT_EQ(*cat1,
                  *Score(*schema, "@text:cat @rating:[0 100]", "d_cat1"));
  EXPECT_FLOAT_EQ(*cat1, *cat2);
}

// A document carrying several matches is scored on the first its tree yields
// and the walk stops there; the context still keeps the more common term if a
// later document offers it.
TEST_F(ScoreTextQueryTestBase, ExpansionFallbackTakesFirstMatch) {
  auto schema = BuildTextTagSchema({
      {"d_both", "cab cat", ""},
      {"d_cat1", "cat", ""},
      {"d_cat2", "cat", ""},
  });
  SharedCacheScorer prefix(*schema, "@text:ca* @rating:[0 100]");
  auto both = prefix.Score("d_both");
  EXPECT_TRUE(prefix.RepresentativeIs("cab"));
  ASSERT_TRUE(both);
  EXPECT_FLOAT_EQ(*both,
                  *Score(*schema, "@text:cab @rating:[0 100]", "d_both"));
  prefix.Score("d_cat1");
  EXPECT_TRUE(prefix.RepresentativeIs("cat"));
}

// The representative probe is field-gated: a document carrying the
// representative only outside the queried field must fall back to a term it
// carries inside it.
TEST_F(ScoreTextQueryTestBase, ExpansionRepresentativeProbeIsFieldGated) {
  auto schema = BuildTwoTextFieldSchema({{"d0", "", "alxta"},
                                         {"d1", "alxta", "alzta"},
                                         {"d2", "alxta", ""},
                                         {"d3", "alxta", ""}});
  SharedCacheScorer body_prefix(*schema, "@body:al* @rating:[0 100]");
  auto d0 = body_prefix.Score("d0");
  ASSERT_TRUE(body_prefix.RepresentativeIs("alxta"));
  auto d1 = body_prefix.Score("d1");
  ASSERT_TRUE(d0 && d1);
  EXPECT_FLOAT_EQ(*d1, *Score(*schema, "@body:alzta @rating:[0 100]", "d1"));
  EXPECT_NE(*d1, *d0);
}

// Suffix and fuzzy leaves share the mechanism.
TEST_F(ScoreTextQueryTestBase, ExpansionRepresentativeSuffixAndFuzzy) {
  auto schema = BuildTextTagSchema({
      {"d_run", "running", ""},
      {"d_jog1", "jogging", ""},
      {"d_jog2", "jogging", ""},
      {"d_cat", "cat", ""},
      {"d_bat1", "bat", ""},
      {"d_bat2", "bat", ""},
  });
  SharedCacheScorer suffix(*schema, "@text:*ing @rating:[0 100]");
  auto run = suffix.Score("d_run");
  EXPECT_TRUE(suffix.RepresentativeIs("running"));
  auto jog = suffix.Score("d_jog1");
  EXPECT_TRUE(suffix.RepresentativeIs("jogging"));
  ASSERT_TRUE(run && jog);
  EXPECT_FLOAT_EQ(*run,
                  *Score(*schema, "@text:running @rating:[0 100]", "d_run"));
  EXPECT_FLOAT_EQ(*jog,
                  *Score(*schema, "@text:jogging @rating:[0 100]", "d_jog1"));

  SharedCacheScorer fuzzy(*schema, "@text:%cat% @rating:[0 100]");
  auto cat = fuzzy.Score("d_cat");
  EXPECT_TRUE(fuzzy.RepresentativeIs("cat"));
  auto bat = fuzzy.Score("d_bat1");
  EXPECT_TRUE(fuzzy.RepresentativeIs("bat"));
  ASSERT_TRUE(cat && bat);
  EXPECT_FLOAT_EQ(*cat, *Score(*schema, "@text:cat @rating:[0 100]", "d_cat"));
  EXPECT_FLOAT_EQ(*bat, *Score(*schema, "@text:bat @rating:[0 100]", "d_bat1"));
}

// The point of the context: filtering and scoring together walk the trees once
// per term leaf per query, however many candidates there are. Stemming is on so
// the leaf carries every group kind.
TEST_F(ScoreTextQueryTestBase, TermLeavesWalkTreesOncePerQuery) {
  std::vector<std::tuple<std::string, std::string, std::string>> docs;
  for (int i = 0; i < 100; ++i) {
    docs.push_back({absl::StrCat("d", i),
                    i % 2 ? "running fast" : "she runs the race", ""});
  }
  auto schema = BuildTextTagSchema(docs, /*no_stem=*/false);
  const auto *scorer =
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
  const std::string filter = "-@rating:[500 600] @text:running @text:race";
  auto parsed = FilterParser(*schema, filter, TextParsingOptions{}).Parse();
  ASSERT_TRUE(parsed.ok()) << parsed.status();

  auto walks_for = [&](int candidates) {
    query::QueryContext query_ctx(*schema, scorer);
    indexes::PrefilterEvaluator evaluator(query_ctx, parsed->query_operations,
                                          *schema,
                                          /*source_resolves_text=*/false);
    std::vector<InternedStringPtr> keys;
    std::vector<indexes::BorrowedNeighbor> matched;
    vmsdk::ReaderMutexLock lock(&schema->GetTimeSlicedMutex());
    const long long before = indexes::text::rax_walks.Get();
    for (int i = 0; i < candidates; ++i) {
      keys.push_back(StringInternStore::Intern(absl::StrCat("d", i)));
      if (evaluator.Evaluate(*parsed->root_predicate, keys.back())) {
        matched.push_back({BorrowedInternedStringPtr(keys.back()), 0.0f, 0.0f});
      }
    }
    query::ScoreTextQuery(parsed->root_predicate.get(), matched, query_ctx);
    return indexes::text::rax_walks.Get() - before;
  };
  const long long one = walks_for(1);
  EXPECT_GT(one, 0);
  EXPECT_EQ(walks_for(100), one);
}

// A hoisted evaluator fetches the per-key tree lazily, so both entry points
// must drop the previous key's tree. Only an expansion leaf reaches that
// tree, and a leftover tree is wrong only when the key matches through a word
// the previous key lacks: d0 has no gam* word, so d1 evaluated against d0's
// tree misses "gamma".
TEST_F(ScoreTextQueryTestBase, EvaluateFullRefetchesPerKeyTreeForEachKey) {
  auto schema = BuildTextTagSchema(
      {{"d0", "alpha beta", ""}, {"d1", "alpha beta gamma", ""}});
  const auto *scorer =
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
  const std::string filter = "-@text:gam*";
  auto parsed = FilterParser(*schema, filter, TextParsingOptions{}).Parse();
  ASSERT_TRUE(parsed.ok()) << parsed.status();
  query::QueryContext query_ctx(*schema, scorer);
  indexes::PrefilterEvaluator evaluator(query_ctx, parsed->query_operations,
                                        *schema,
                                        /*source_resolves_text=*/false);
  const auto d0 = StringInternStore::Intern("d0");
  const auto d1 = StringInternStore::Intern("d1");
  vmsdk::ReaderMutexLock lock(&schema->GetTimeSlicedMutex());
  for (int round = 0; round < 2; ++round) {
    EXPECT_TRUE(evaluator.EvaluateFull(*parsed->root_predicate, d0).matches);
    EXPECT_FALSE(evaluator.EvaluateFull(*parsed->root_predicate, d1).matches);
    EXPECT_TRUE(evaluator.Evaluate(*parsed->root_predicate, d0));
    EXPECT_FALSE(evaluator.Evaluate(*parsed->root_predicate, d1));
  }
}

// The tag analogue: an exact-only tag predicate looks each value up once per
// query and answers every candidate from the cached bag, for filtering and
// scoring alike.
TEST_F(ScoreTextQueryTestBase, TagValuesLookedUpOncePerQuery) {
  std::vector<std::tuple<std::string, std::string, std::string>> docs;
  for (int i = 0; i < 100; ++i) {
    docs.push_back({absl::StrCat("d", i), "hello", i % 2 ? "red" : "blue"});
  }
  auto schema = BuildTextTagSchema(docs);
  const auto *scorer =
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
  const std::string filter = "@color:{red|green} @text:hello";
  auto parsed = FilterParser(*schema, filter, TextParsingOptions{}).Parse();
  ASSERT_TRUE(parsed.ok()) << parsed.status();

  auto lookups_for = [&](int candidates) {
    query::QueryContext query_ctx(*schema, scorer);
    indexes::PrefilterEvaluator evaluator(query_ctx, parsed->query_operations,
                                          *schema,
                                          /*source_resolves_text=*/false);
    std::vector<InternedStringPtr> keys;
    std::vector<indexes::BorrowedNeighbor> matched;
    vmsdk::ReaderMutexLock lock(&schema->GetTimeSlicedMutex());
    const long long before = indexes::tag_value_lookups.Get();
    for (int i = 0; i < candidates; ++i) {
      keys.push_back(StringInternStore::Intern(absl::StrCat("d", i)));
      if (evaluator.Evaluate(*parsed->root_predicate, keys.back())) {
        matched.push_back({BorrowedInternedStringPtr(keys.back()), 0.0f, 0.0f});
      }
    }
    EXPECT_EQ(matched.size(), candidates / 2);
    query::ScoreTextQuery(parsed->root_predicate.get(), matched, query_ctx);
    return indexes::tag_value_lookups.Get() - before;
  };
  EXPECT_EQ(lookups_for(2), 2);  // red, green
  EXPECT_EQ(lookups_for(100), 2);
}

// A main-thread context resolves from the same global trees under the writers'
// own short locks rather than the time-sliced mutex, so filtering verdicts and
// scores must match the background context exactly.
TEST_F(ScoreTextQueryTestBase, MainThreadLockModesMatchBackground) {
  auto schema = BuildTextTagSchema(
      {
          {"d1", "running fast races", "red"},
          {"d2", "she runs the race", "blue"},
          {"d3", "cats run", "red,green"},
          {"d4", "the cat ran fast", ""},
      },
      /*no_stem=*/false);
  // Tag leaves are excluded: main-thread tag membership comes from the fetched
  // record, exercised through VerifyFilter. The numeric index holds no records,
  // so the negated range is what lets the verdict be true. INORDER and SLOP
  // make every text leaf positional, so they also cover the per-key position
  // merge on both paths.
  const TextParsingOptions plain{};
  const TextParsingOptions inorder{.inorder = true};
  const TextParsingOptions slop0{.slop = 0};
  const TextParsingOptions slop2{.slop = 2};
  const std::vector<std::pair<std::string, TextParsingOptions>> filters = {
      {"-@rating:[500 600] @text:running", plain},
      {"-@rating:[500 600] @text:run", plain},
      {"-@rating:[500 600] @text:cat*", plain},
      {"-@rating:[500 600] @text:*ing", plain},
      {"-@rating:[500 600] @text:%cat%", plain},
      {"-@rating:[500 600] @text:\"cat ran\"", plain},
      {"-@rating:[500 600] @text:\"ran cat\"", plain},
      {"-@rating:[500 600] @text:(cat ran)", inorder},
      {"-@rating:[500 600] @text:(ran cat)", inorder},
      {"-@rating:[500 600] @text:(cat fast)", slop0},
      {"-@rating:[500 600] @text:(cat fast)", slop2},
      {"-@rating:[500 600] @text:(run* fast)", inorder},
      {"-@rating:[500 600] @text:(*ing fast)", inorder},
      {"-@rating:[500 600] @text:(%cat% fast)", slop2},
      {"-@rating:[500 600] @text:(running | ran)", inorder},
  };
  // Every selectable scorer, so a per-document input a new scorer reads is
  // checked on both paths too.
  for (const auto &[name, type] : *indexes::scoring::kScorerByStr) {
    SCOPED_TRACE(name);
    const auto *scorer = indexes::scoring::GetScorer(type);
    for (const auto &[filter, options] : filters) {
      auto parsed = FilterParser(*schema, filter, options).Parse();
      ASSERT_TRUE(parsed.ok()) << parsed.status();
      query::QueryContext background(*schema, scorer);
      query::QueryContext main(*schema, scorer, query::LockMode::kShortLocks);
      indexes::PrefilterEvaluator bg_eval(background, parsed->query_operations,
                                          *schema,
                                          /*source_resolves_text=*/false);
      indexes::PrefilterEvaluator main_eval(main, parsed->query_operations,
                                            *schema,
                                            /*source_resolves_text=*/false);
      for (const auto &k : {"d1", "d2", "d3", "d4"}) {
        auto key = StringInternStore::Intern(k);
        std::vector<indexes::BorrowedNeighbor> bg_cands{
            {BorrowedInternedStringPtr(key), 0.0f, 0.0f}};
        auto main_cands = bg_cands;
        bool bg_match, main_match;
        {
          vmsdk::ReaderMutexLock lock(&schema->GetTimeSlicedMutex());
          bg_match = bg_eval.Evaluate(*parsed->root_predicate, key);
          query::ScoreTextQuery(parsed->root_predicate.get(), bg_cands,
                                background);
        }
        main_match = main_eval.Evaluate(*parsed->root_predicate, key);
        query::ScoreTextQuery(parsed->root_predicate.get(), main_cands, main);
        EXPECT_EQ(main_match, bg_match) << filter << " " << k;
        EXPECT_FLOAT_EQ(main_cands[0].score, bg_cands[0].score)
            << filter << " " << k;
      }
    }
  }
}

// A match-all query has no predicate, so nothing is ever resolved.
TEST_F(ScoreTextQueryTestBase, MatchAllLeavesCacheUntouched) {
  auto schema = BuildTextTagSchema({{"d1", "hello", ""}});
  const auto *scorer =
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std);
  query::QueryContext query_ctx(*schema, scorer);
  auto interned = StringInternStore::Intern("d1");
  std::vector<indexes::BorrowedNeighbor> cands{
      {BorrowedInternedStringPtr(interned), 0.0f, 0.0f}};
  vmsdk::ReaderMutexLock lock(&schema->GetTimeSlicedMutex());
  query::ScoreTextQuery(nullptr, cands, query_ctx);
  EXPECT_GT(cands[0].score, 0.0f);
  EXPECT_EQ(query_ctx.Size(), 0);
}

// --- Tag prefix expansion scoring (extra-step path) --------------------------
//
// A tag prefix (`@color:{re*}`) is scored like a text expansion: it contributes
// exactly ONE matched value's BM25 (F ≡ 1, its own IDF), never the sum over the
// values it expands to -- while an explicit union (`{red|reef}`) still sums.
// Verified empirically against Redis 8.6 (tag prefix scores a single
// representative value; a union sums its members).

// A doc whose only matching value is one tag scores like the exact-value query.
TEST_F(ScoreTextQueryTestBase, TagPrefixSingleMatchEqualsExactValue) {
  auto schema = BuildTextTagSchema({
      {"d_red", "aa", "red"},
      {"d_red2", "aa", "red"},
      {"d_reef", "aa", "reef"},
  });
  auto prefix = Score(*schema, "@color:{re*}", "d_red");
  auto exact = Score(*schema, "@color:{red}", "d_red");
  ASSERT_TRUE(prefix && exact);
  EXPECT_GT(*prefix, 0.0f);
  EXPECT_FLOAT_EQ(*prefix, *exact);
}

// A doc carrying SEVERAL values matching the prefix is scored on exactly ONE of
// them, never their sum (red df=3, reef df=1 -> distinct IDFs, so the pick is
// observable). Which value wins is unspecified, so assert only the invariant:
// score == one candidate value's BM25 and strictly below the union of both.
TEST_F(ScoreTextQueryTestBase, TagPrefixMultiMatchScoresOneValueNotSum) {
  auto schema = BuildTextTagSchema({
      {"d_red", "aa", "red"},
      {"d_red2", "aa", "red"},
      {"d_multi", "aa", "red,reef"},
  });
  auto prefix = Score(*schema, "@color:{re*}", "d_multi");
  auto only_red = Score(*schema, "@color:{red}", "d_multi");
  auto only_reef = Score(*schema, "@color:{reef}", "d_multi");
  auto both = Score(*schema, "@color:{red|reef}", "d_multi");
  ASSERT_TRUE(prefix && only_red && only_reef && both);
  EXPECT_FLOAT_EQ(*both, *only_red + *only_reef);  // union sums
  EXPECT_LT(*prefix, *both);                       // prefix picks one
  EXPECT_TRUE(std::fabs(*prefix - *only_red) < 1e-4f ||
              std::fabs(*prefix - *only_reef) < 1e-4f)
      << "prefix=" << *prefix << " red=" << *only_red << " reef=" << *only_reef;
}

// A tag prefix combined with a numeric clause is scored (the numeric adds 0),
// proving the expansion is not silently dropped on the combined-query path.
TEST_F(ScoreTextQueryTestBase, TagPrefixInCombinedQueryScored) {
  auto schema = BuildTextTagSchema({
      {"d_red", "aa", "red"},
      {"d_reef", "aa", "reef"},
  });
  auto combined = Score(*schema, "@color:{re*} @rating:[0 100]", "d_red");
  auto prefix_only = Score(*schema, "@color:{re*}", "d_red");
  ASSERT_TRUE(combined && prefix_only);
  EXPECT_GT(*combined, 0.0f);
  EXPECT_FLOAT_EQ(*combined, *prefix_only);
}

// An empty tag (leading separator) must not be picked as the representative.
// Only a bare `*` gives an empty prefix that can match one, hence min length 0.
TEST_F(ScoreTextQueryTestBase, TagPrefixSkipsEmptyTagsWhenPickingValue) {
  auto &min_prefix = options::GetTagMinPrefixLength();
  const int original = min_prefix.GetValue();
  VMSDK_EXPECT_OK(min_prefix.SetValue(0));
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(min_prefix.SetValue(original));
  };

  auto schema = BuildTextTagSchema({
      {"d_lead", "aa", ",red"},
      {"d_plain", "aa", "red"},
  });
  auto lead = Score(*schema, "@color:{*}", "d_lead");
  auto plain = Score(*schema, "@color:{*}", "d_plain");
  ASSERT_TRUE(lead && plain);
  EXPECT_GT(*lead, 0.0f);
  EXPECT_FLOAT_EQ(*lead, *plain);
}

// A RecordsMap whose keys view strings the map owns.
RecordsMap OwnedRecordsMap(
    const std::vector<std::pair<std::string, std::string>> &entries) {
  RecordsMap map;
  for (const auto &[key, value] : entries) {
    auto owned_key = vmsdk::MakeUniqueValkeyString(key);
    auto key_view = vmsdk::ToStringView(owned_key.get());
    map.emplace(key_view,
                RecordsMapValue(std::move(owned_key),
                                vmsdk::MakeUniqueValkeyString(value)));
  }
  return map;
}

class RefileAliasSortByValueTest : public ValkeySearchTest {};

// An older shard sends the HASH sort value under the alias.
TEST_F(RefileAliasSortByValueTest, CopiesAliasEntryUnderLookupKey) {
  auto contents = OwnedRecordsMap({{"s", "5"}, {"n", "1"}});
  query::RefileAliasSortByValue(contents, "a", "s");
  EXPECT_EQ(ToStringMap(contents),
            (std::unordered_map<std::string, std::string>{
                {"s", "5"}, {"n", "1"}, {"a", "5"}}));
}

// The coordinator handles shard replies on a gRPC thread.
TEST_F(RefileAliasSortByValueTest, RunsOffTheMainThread) {
  auto contents = OwnedRecordsMap({{"s", "5"}});
  std::thread([&] {
    query::RefileAliasSortByValue(contents, "a", "s");
  }).join();
  EXPECT_EQ(
      ToStringMap(contents),
      (std::unordered_map<std::string, std::string>{{"s", "5"}, {"a", "5"}}));
}

TEST_F(RefileAliasSortByValueTest, KeepsExistingLookupKey) {
  auto contents = OwnedRecordsMap({{"a", "5"}, {"s", "9"}});
  query::RefileAliasSortByValue(contents, "a", "s");
  EXPECT_EQ(
      ToStringMap(contents),
      (std::unordered_map<std::string, std::string>{{"a", "5"}, {"s", "9"}}));
}

TEST_F(RefileAliasSortByValueTest, NoAliasEntryLeavesRowUnchanged) {
  auto contents = OwnedRecordsMap({{"n", "1"}});
  query::RefileAliasSortByValue(contents, "a", "s");
  EXPECT_EQ(ToStringMap(contents),
            (std::unordered_map<std::string, std::string>{{"n", "1"}}));
}

}  // namespace
}  // namespace valkey_search
