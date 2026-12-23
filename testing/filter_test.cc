/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include <limits>
#include <memory>
#include <string>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "src/commands/filter_parser.h"
#include "src/indexes/numeric.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/tag.h"
#include "src/indexes/text.h"
#include "src/indexes/text/language.h"
#include "src/indexes/vector_base.h"
#include "src/indexes/vector_flat.h"
#include "src/indexes/vector_hnsw.h"
#include "src/query/query_context.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search_options.h"
#include "src/version.h"
#include "testing/common.h"
namespace valkey_search {

namespace {

using testing::TestParamInfo;
using testing::ValuesIn;

struct FilterTestCase {
  std::string test_name;
  std::string filter;
  bool create_success{false};
  std::string create_expected_error_message;
  std::optional<bool> evaluate_success;
  std::string key{"key1"};
  std::string expected_tree_structure;
};

class FilterTest : public ValkeySearchTestWithParam<FilterTestCase> {};

void InitIndexSchema(MockIndexSchema* index_schema) {
  data_model::NumericIndex numeric_index_proto;

  auto numeric_index_1_5 =
      std::make_shared<IndexTeser<indexes::Numeric, data_model::NumericIndex>>(
          numeric_index_proto);

  auto numeric_index_2_0 =
      std::make_shared<IndexTeser<indexes::Numeric, data_model::NumericIndex>>(
          numeric_index_proto);
  VMSDK_EXPECT_OK(numeric_index_1_5->AddRecord("key1", "1.5"));
  VMSDK_EXPECT_OK(numeric_index_2_0->AddRecord("key1", "2.0"));
  VMSDK_EXPECT_OK(index_schema->AddIndex("num_field_1.5", "num_field_1.5",
                                         numeric_index_1_5));
  VMSDK_EXPECT_OK(index_schema->AddIndex("num_field_2.0", "num_field_2.0",
                                         numeric_index_2_0));

  data_model::TagIndex tag_index_proto;
  tag_index_proto.set_separator(",");
  tag_index_proto.set_case_sensitive(true);
  auto tag_index_1 =
      std::make_shared<IndexTeser<indexes::Tag, data_model::TagIndex>>(
          tag_index_proto);
  VMSDK_EXPECT_OK(tag_index_1->AddRecord("key1", "tag1"));
  // Add records with literal special characters for escape testing
  // key_pipe has tag "a|b" (literal pipe in the stored value)
  VMSDK_EXPECT_OK(tag_index_1->AddRecord("key_pipe", "a|b"));
  // key_backslash_pipe has tag "a\|b" (backslash + pipe)
  VMSDK_EXPECT_OK(tag_index_1->AddRecord("key_backslash_pipe", R"(a\|b)"));
  // key_backslash has tag "a\" (trailing backslash)
  VMSDK_EXPECT_OK(tag_index_1->AddRecord("key_backslash", R"(a\)"));
  // key_brace has tag "a}b" (literal closing brace in the stored value)
  VMSDK_EXPECT_OK(tag_index_1->AddRecord("key_brace", "a}b"));
  VMSDK_EXPECT_OK(
      index_schema->AddIndex("tag_field_1", "tag_field_1", tag_index_1));
  auto tag_index_1_2 =
      std::make_shared<IndexTeser<indexes::Tag, data_model::TagIndex>>(
          tag_index_proto);
  VMSDK_EXPECT_OK(tag_index_1_2->AddRecord("key1", "tag2,tag1"));
  VMSDK_EXPECT_OK(
      index_schema->AddIndex("tag_field_1_2", "tag_field_1_2", tag_index_1_2));
  auto tag_index_with_space =
      std::make_shared<IndexTeser<indexes::Tag, data_model::TagIndex>>(
          tag_index_proto);
  VMSDK_EXPECT_OK(tag_index_with_space->AddRecord("key1", "tag 1 ,tag 2"));
  VMSDK_EXPECT_OK(index_schema->AddIndex(
      "tag_field_with_space", "tag_field_with_space", tag_index_with_space));

  data_model::TagIndex tag_case_insensitive_proto;
  tag_case_insensitive_proto.set_separator("@");
  tag_case_insensitive_proto.set_case_sensitive(false);
  auto tag_field_case_insensitive =
      std::make_shared<IndexTeser<indexes::Tag, data_model::TagIndex>>(
          tag_case_insensitive_proto);
  VMSDK_EXPECT_OK(tag_field_case_insensitive->AddRecord("key1", "tag1"));
  VMSDK_EXPECT_OK(tag_field_case_insensitive->AddRecord("key_utf8", "Straße"));
  VMSDK_EXPECT_OK(index_schema->AddIndex("tag_field_case_insensitive",
                                         "tag_field_case_insensitive",
                                         tag_field_case_insensitive));

  index_schema->CreateTextIndexSchema();
  auto text_index_schema = index_schema->GetTextIndexSchema();
  data_model::TextIndex text_index_proto1 =
      CreateTextIndexProto(true, false, 1.0);
  data_model::TextIndex text_index_proto2 =
      CreateTextIndexProto(false, true, 1.0);
  auto text_index_1 =
      std::make_shared<indexes::Text>(text_index_proto1, text_index_schema);
  auto text_index_2 =
      std::make_shared<indexes::Text>(text_index_proto2, text_index_schema);

  VMSDK_EXPECT_OK(
      index_schema->AddIndex("text_field1", "text_field1", text_index_1));
  VMSDK_EXPECT_OK(
      index_schema->AddIndex("text_field2", "text_field2", text_index_2));

  // Add TEXT data for basic tests (exact_term, exact_prefix, proximity, etc.)
  auto key1 = StringInternStore::Intern("key1");
  std::string test_data = "word hello my name is hello how are you doing?";
  VMSDK_EXPECT_OK(text_index_1->AddRecord(
      key1, AttributeData(vmsdk::MakeUniqueValkeyString(test_data))));
  VMSDK_EXPECT_OK(text_index_2->AddRecord(
      key1, AttributeData(vmsdk::MakeUniqueValkeyString(test_data))));

  text_index_schema->CommitKeyData(key1);

  // Add a flat vector field for VECTOR_RANGE parser tests (4-dimensional).
  auto vec_index = indexes::VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(4, data_model::DISTANCE_METRIC_L2, 100, 1024),
      "vec_id", data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
  VMSDK_EXPECT_OK(vec_index);
  VMSDK_EXPECT_OK(index_schema->AddIndex("vec", "vec", *vec_index));

  // Add an HNSW vector field so VECTOR_RANGE parser tests can distinguish the
  // HNSW-only $epsilon option (accepted, must be > 0) from FLAT (rejected).
  auto vec_hnsw_index = indexes::VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(4, data_model::DISTANCE_METRIC_L2, 100, 16,
                                 200, 10),
      "vec_hnsw_id", data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH,
      0);
  VMSDK_EXPECT_OK(vec_hnsw_index);
  VMSDK_EXPECT_OK(
      index_schema->AddIndex("vec_hnsw", "vec_hnsw", *vec_hnsw_index));
}

TEST_P(FilterTest, ParseParams) {
  const FilterTestCase& test_case = GetParam();
  auto index_schema = CreateIndexSchema("index_schema_name").value();
  InitIndexSchema(index_schema.get());
  EXPECT_CALL(*index_schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());
  TextParsingOptions options{};
  FilterParser parser(*index_schema, test_case.filter, options);
  auto parse_results = parser.Parse();
  EXPECT_EQ(test_case.create_success, parse_results.ok());
  if (!test_case.create_success) {
    EXPECT_EQ(parse_results.status().message(),
              test_case.create_expected_error_message);
    return;
  }

  // Generate the actual predicate tree structure
  std::string actual_tree =
      PrintPredicateTree(parse_results.value().root_predicate.get());
  // Compare expected vs actual tree structure
  if (!test_case.expected_tree_structure.empty()) {
    EXPECT_EQ(actual_tree, test_case.expected_tree_structure)
        << "Tree structure mismatch for filter: " << test_case.filter;
  }

  // Now evaluate all predicates, including text predicates
  if (test_case.evaluate_success.has_value()) {
    auto interned_key = StringInternStore::Intern(test_case.key);
    const auto query_operations = parse_results.value().query_operations;
    const auto& root = *parse_results.value().root_predicate;

    query::QueryContext query_ctx(
        *index_schema,
        indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std));
    indexes::PrefilterEvaluator evaluator(query_ctx, query_operations,
                                          *index_schema,
                                          /*source_resolves_text=*/false);
    EXPECT_EQ(test_case.evaluate_success.value(),
              evaluator.Evaluate(root, interned_key));
    // The context is warm now; a second evaluation must not change the verdict.
    EXPECT_EQ(test_case.evaluate_success.value(),
              evaluator.Evaluate(root, interned_key));
  }
}

INSTANTIATE_TEST_SUITE_P(
    FilterTests, FilterTest,
    ValuesIn<FilterTestCase>({
        {
            .test_name = "numeric_happy_path_1",
            .filter = "@num_field_1.5:[1.0 2.0]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "NUMERIC(num_field_1.5)\n",
        },
        {
            .test_name = "numeric_happy_path_comma_separated",
            .filter = "@num_field_1.5:[1.0,2.0]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "NUMERIC(num_field_1.5)\n",
        },
        {
            .test_name = "numeric_missing_key_1",
            .filter = "@num_field_1.5:[1.0 2.0]",
            .create_success = true,
            .evaluate_success = false,
            .key = "missing_key2",
            .expected_tree_structure = "NUMERIC(num_field_1.5)\n",
        },
        {
            .test_name = "numeric_happy_path_2",
            .filter = "@num_field_2.0:[1.5 2.5] @num_field_1.5:[1.0 2.0]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_3",
            .filter = "@num_field_2.0:[-1.5 2.5] @num_field_1.5:[-1.0 2.0]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_scientific_notation",
            .filter = "@num_field_2.0:[1.0 1e2] @num_field_1.5:[1e0 1.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_scientific_notation_negative",
            .filter = "@num_field_2.0:[1e-2 1e+2] "
                      "@num_field_1.5:[-1e2 1.5] "
                      "@num_field_1.5:[-1e-2 1.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_invalid_embedded_minus",
            .filter = "@num_field_1.5:[1-2 2.0]",
            .create_success = false,
            .create_expected_error_message =
                "Expected space or `,` between start and end values of a "
                "numeric field. Position: 17",
        },
        {
            .test_name = "numeric_invalid_leading_plus",
            .filter = "@num_field_1.5:[+1 2.0]",
            .create_success = false,
            .create_expected_error_message = "Invalid number: ",
        },
        {
            .test_name = "numeric_happy_path_inclusive_1",
            .filter = "@num_field_2.0:[2 2.5] @num_field_1.5:[1.0 1.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_invalid_range1",
            .filter = "@num_field_2.0:[2.8 2.5] @num_field_1.5:[1.0 1.5]",
            .create_success = false,
            .create_expected_error_message =
                "Start and end values of a numeric field indicate an empty "
                "range. Position: 24",
        },
        {
            .test_name = "numeric_invalid_range2",
            .filter = "@num_field_2.0:[2.5 (2.5] @num_field_1.5:[1.0 1.5]",
            .create_success = false,
            .create_expected_error_message =
                "Start and end values of a numeric field indicate an empty "
                "range. Position: 25",
        },
        {
            .test_name = "numeric_invalid_range3",
            .filter = "@num_field_2.0:[(2.5 2.5] @num_field_1.5:[1.0 1.5]",
            .create_success = false,
            .create_expected_error_message =
                "Start and end values of a numeric field indicate an empty "
                "range. Position: 25",
        },
        {
            .test_name = "numeric_valid_range1",
            .filter = "@num_field_2.0:[2.5 2.5] @num_field_1.5:[1.0 1.5]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "complex_nested_expression",
            .filter = "@num_field_1.5:[1.0 2.0] @num_field_2.0:[1.5 2.5] | "
                      "(@tag_field_1:{tag1} @tag_field_1_2:{tag2} | "
                      "(@num_field_1.5:[1.0 2.0] @num_field_2.0:[1.5 2.5] | "
                      "@tag_field_1:{tag1} @tag_field_1_2:{tag2} "
                      "(@num_field_1.5:[1.0 2.0] @num_field_2.0:[1.5 2.5]) ) ) "
                      "@tag_field_1:{tag1} @tag_field_1_2:{tag2} | "
                      "@num_field_1.5:[1.0 2.0] @num_field_2.0:[1.5 2.5] | "
                      "@tag_field_1:{tag1} @tag_field_1_2:{tag2}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    OR{\n"
                                       "      AND{\n"
                                       "        TAG(tag_field_1)\n"
                                       "        TAG(tag_field_1_2)\n"
                                       "      }\n"
                                       "      OR{\n"
                                       "        AND{\n"
                                       "          NUMERIC(num_field_1.5)\n"
                                       "          NUMERIC(num_field_2.0)\n"
                                       "        }\n"
                                       "        AND{\n"
                                       "          TAG(tag_field_1)\n"
                                       "          TAG(tag_field_1_2)\n"
                                       "          AND{\n"
                                       "            NUMERIC(num_field_1.5)\n"
                                       "            NUMERIC(num_field_2.0)\n"
                                       "          }\n"
                                       "        }\n"
                                       "      }\n"
                                       "    }\n"
                                       "    TAG(tag_field_1)\n"
                                       "    TAG(tag_field_1_2)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    TAG(tag_field_1)\n"
                                       "    TAG(tag_field_1_2)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_inclusive_2",
            .filter = "@num_field_2.0:[1 2] @num_field_1.5:[1.0 1.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_exclusive_1",
            .filter = "@num_field_2.0:[(2 2.5] @num_field_1.5:[1.0 1.5]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_exclusive_2",
            .filter = "@num_field_2.0:[1 (2.0] @num_field_1.5:[1.0 1.5]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_inf_1",
            .filter = "@num_field_2.0:[-inf 2.5] @num_field_1.5:[1.0 1.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_inf_2",
            .filter = " @num_field_1.5:[1.0 1.5]  @num_field_2.0:[1 +inf] ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_inf_3",
            .filter = " @num_field_1.5:[1.0 1.5]  @num_field_2.0:[1 inf] ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_1",
            .filter = " -@num_field_1.5:[1.0 1.4]  @num_field_2.0:[1 +inf] ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_twice_with_and",
            .filter = " -@num_field_1.5:[1.0 1.4]  -@num_field_2.0:[3 +inf] ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_twice_with_and_1",
            .filter = " -@num_field_1.5:[1.0 1.5]  -@num_field_2.0:[3 +inf] ",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "AND{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_twice_with_and_2",
            .filter = " -@num_field_1.5:[1.0 1.4]  -@num_field_2.0:[2 +inf] ",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "AND{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_twice_with_and_3",
            .filter = " -@num_field_1.5:[1.0 1.5]  -@num_field_2.0:[2 +inf] ",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "AND{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_twice_with_or_1",
            .filter = " -@num_field_1.5:[1.0 1.4] | -@num_field_2.0:[2 +inf] ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_twice_with_or_2",
            .filter = " -@num_field_1.5:[1.0 1.6] | -@num_field_2.0:[3 +inf] ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_twice_with_or_3",
            .filter = " -@num_field_1.5:[1.0 1.5] | -@num_field_2.0:[2 +inf] ",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "OR{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_2",
            .filter = " @num_field_1.5:[1.0 1.5]  -@num_field_2.0:[5 +inf] ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_3",
            .filter = " @num_field_1.5:[1.0 1.4]  @num_field_2.0:[3 +inf] ",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_4",
            .filter = " -(@num_field_1.5:[1.0 1.4]  @num_field_2.0:[3 +inf]) ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "NOT{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_5",
            .filter =
                " - ( - (@num_field_1.5:[1.0 1.4]  @num_field_2.0:[3 +inf]) )",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "NOT{\n"
                                       "  NOT{\n"
                                       "    AND{\n"
                                       "      NUMERIC(num_field_1.5)\n"
                                       "      NUMERIC(num_field_2.0)\n"
                                       "    }\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_6",
            .filter = " -(@num_field_1.5:[1.0 1.4] | @num_field_2.0:[3 +inf]) ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "NOT{\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_negate_7",
            .filter = " -(@num_field_1.5:[1.0,2] | @num_field_2.0:[3 +inf]) ",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "NOT{\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_or_1",
            .filter = " (@num_field_1.5:[1.0 1.5])",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "NUMERIC(num_field_1.5)\n",
        },
        {
            .test_name = "numeric_happy_path_or_2",
            .filter = " ( (@num_field_1.5:[1.0 1.5])  )",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "NUMERIC(num_field_1.5)\n",
        },
        {
            .test_name = "numeric_happy_path_or_3",
            .filter = "(@num_field_1.5:[5.0 6.5]) | (@num_field_1.5:[1.0 1.5])",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "numeric_happy_path_or_4",
            .filter = "( (   (@num_field_1.5:[5.0 6.5]) | (@num_field_1.5:[1.0 "
                      "1.5]) ) ) ",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        {
            .test_name = "tag_happy_path_1",
            .filter = "@tag_field_1:{tag1}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        {
            .test_name = "tag_case_sensitive_1",
            .filter = "@tag_field_1:{Tag1}",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        {
            .test_name = "tag_case_sensitive_2",
            .filter = "@tag_field_case_insensitive:{Tag1}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TAG(tag_field_case_insensitive)\n",
        },
        {
            .test_name = "tag_case_sensitive_3",
            .filter = "@tag_field_case_insensitive:{Tag0|Tag1}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TAG(tag_field_case_insensitive)\n",
        },
        {
            .test_name = "tag_case_sensitive_4",
            .filter = "@tag_field_case_insensitive:{Tag0@Tag5}",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "TAG(tag_field_case_insensitive)\n",
        },
        {
            .test_name = "tag_missing_key_1",
            .filter = "@tag_field_1:{tag1}",
            .create_success = true,
            .evaluate_success = false,
            .key = "missing_key2",
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        {
            .test_name = "tag_happy_path_2",
            .filter = "@tag_field_1:{tag1|tag2}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        {
            .test_name = "tag_happy_path_4",
            .filter = "@tag_field_with_space:{tag 1|tag4}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TAG(tag_field_with_space)\n",
        },
        {
            .test_name = "tag_not_found_1",
            .filter = "@tag_field_1:{tag3 , tag4}",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        {
            .test_name = "tag_not_found_2",
            .filter = "-@tag_field_with_space:{tag1|tag 2}",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "NOT{\n"
                                       "  TAG(tag_field_with_space)\n"
                                       "}\n",
        },
        {
            .test_name = "tag_prefix_only",
            .filter = "@tag_field_1:{ta*}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        {
            .test_name = "tag_prefix_no_match",
            .filter = "@tag_field_1:{tb*}",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        // Exact value misses, prefix carries the match.
        {
            .test_name = "tag_exact_miss_prefix_hit",
            .filter = "@tag_field_1:{nope|ta*}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        {
            .test_name = "tag_exact_hit_prefix_miss",
            .filter = "@tag_field_1:{tag1|zz*}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TAG(tag_field_1)\n",
        },
        // ASCII-only case folding on both sides: ß has no ASCII fold, so an
        // upper-cased query must not match it either way.
        {
            .test_name = "tag_utf8_case_insensitive",
            .filter = "@tag_field_case_insensitive:{STRAßE}",
            .create_success = true,
            .evaluate_success = true,
            .key = "key_utf8",
            .expected_tree_structure = "TAG(tag_field_case_insensitive)\n",
        },
        {
            .test_name = "tag_utf8_no_fold",
            .filter = "@tag_field_case_insensitive:{STRASSE}",
            .create_success = true,
            .evaluate_success = false,
            .key = "key_utf8",
            .expected_tree_structure = "TAG(tag_field_case_insensitive)\n",
        },
        // The key exists in the schema but carries no value for this field.
        {
            .test_name = "tag_key_missing_field",
            .filter = "@tag_field_case_insensitive:{tag1}",
            .create_success = true,
            .evaluate_success = false,
            .key = "key_pipe",
            .expected_tree_structure = "TAG(tag_field_case_insensitive)\n",
        },
        {
            .test_name = "missing_closing_bracket",
            .filter = "@tag_field_with_space:{tag1 , tag 2",
            .create_success = false,
            .create_expected_error_message = "Missing closing TAG bracket, '}'",
        },
        {
            .test_name = "left_associative_1",
            .filter = "@num_field_2.0:[23 25] @num_field_2.0:[23 25] | "
                      "@num_field_2.0:[-inf 2.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "left_associative_2",
            .filter = "@num_field_2.0:[23 25] @num_field_2.0:[23 25] | "
                      "@num_field_2.0:[23 25]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "left_associative_3",
            .filter = "@num_field_2.0:[0 2.5] @num_field_2.0:[23 25] | "
                      "@num_field_2.0:[-inf 2.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "left_associative_4",
            .filter = "@num_field_2.0 : [23 25] @num_field_2.0:[0 2.5] | "
                      "@num_field_2.0:[23 25]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "or_precedence_1",
            .filter = "@num_field_2.0 : [23 25] @num_field_2.0:[23 25] | "
                      "@num_field_2.0:[0 2.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "}\n",
        },
        {
            .test_name = "or_precedence_2",
            .filter = "@num_field_2.0 : [23 25] @num_field_2.0:[23 25] | "
                      "@num_field_2.0:[0 2.5] @num_field_2.0:[0 2.5]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "or_precedence_3",
            .filter = "@num_field_2.0 : [23 25] @num_field_2.0:[23 25] | "
                      "@num_field_2.0:[23 25] @num_field_2.0:[0 2.5]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "or_precedence_4",
            .filter = "@num_field_2.0 : [23 25] @num_field_2.0:[23 25] | "
                      "@num_field_2.0:[0 2.5] @num_field_2.0:[23 25]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "or_precedence_5",
            .filter = "@num_field_2.0 : [0 2.5] @num_field_2.0:[23 25] | "
                      "@num_field_2.0:[0 2.5] @num_field_2.0:[23 25]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "or_precedence_6",
            .filter = "@num_field_2.0 : [23 25] @num_field_2.0:[0 2.5] | "
                      "@num_field_2.0:[0 2.5] @num_field_2.0:[23 25]",
            .create_success = true,
            .evaluate_success = false,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "or_precedence_7",
            .filter = "@num_field_2.0 : [0 2.5] @num_field_2.0:[0 2.5] | "
                      "@num_field_2.0:[0 2.5] @num_field_2.0:[23 25]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "exact_term",
            .filter = "@text_field1:word",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TEXT-TERM(\"word\", field_mask=1)\n",
        },
        {
            .test_name = "exact_prefix",
            .filter = "@text_field1:word*",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TEXT-PREFIX(\"word\", field_mask=1)\n",
        },
        {
            .test_name = "exact_suffix_supported",
            .filter = "@text_field1:*word",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "TEXT-SUFFIX(\"word\", field_mask=1)\n",
        },
        {
            .test_name = "exact_suffix_unsupported",
            .filter = "@text_field2:*word",
            .create_success = false,
            .create_expected_error_message =
                "Field does not support suffix search",
        },
        {
            .test_name = "exact_inffix",
            .filter = "@text_field1:*word*",
            .create_success = false,
            .create_expected_error_message = "Unsupported query operation",
        },
        {
            .test_name = "exact_fuzzy1",
            .filter = "@text_field1:%word%",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure =
                "TEXT-FUZZY(\"word\", distance=1, field_mask=1)\n",
        },
        {
            .test_name = "exact_fuzzy2",
            .filter = "@text_field1:%%word%%",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure =
                "TEXT-FUZZY(\"word\", distance=2, field_mask=1)\n",
        },
        {
            .test_name = "exact_fuzzy3",
            .filter = "@text_field1:%%%word%%%",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure =
                "TEXT-FUZZY(\"word\", distance=3, field_mask=1)\n",
        },
        {
            .test_name = "proximity1",
            .filter = "@text_field1:\"hello my name is\"",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND(slop=0, inorder=true){\n"
                                       "  TEXT-TERM(\"hello\", field_mask=1)\n"
                                       "  TEXT-TERM(\"my\", field_mask=1)\n"
                                       "  TEXT-TERM(\"name\", field_mask=1)\n"
                                       "  TEXT-TERM(\"is\", field_mask=1)\n"
                                       "}\n",
        },
        {
            .test_name = "proximity2",
            .filter = "@text_field1:hello @text_field2:my @text_field1:name "
                      "@text_field2:is",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  TEXT-TERM(\"hello\", field_mask=1)\n"
                                       "  TEXT-TERM(\"my\", field_mask=2)\n"
                                       "  TEXT-TERM(\"name\", field_mask=1)\n"
                                       "  TEXT-TERM(\"is\", field_mask=2)\n"
                                       "}\n",
        },
        // Both terms are present; only the proximity check can reject, which
        // guards against a cached leaf answering a bare verdict without
        // handing back its iterator.
        {
            .test_name = "proximity_adjacent_evaluated",
            .filter = "-@num_field_1.5:[5 6] @text_field1:\"my name\"",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NOT{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  AND(slop=0, inorder=true){\n"
                                       "    TEXT-TERM(\"my\", field_mask=1)\n"
                                       "    TEXT-TERM(\"name\", field_mask=1)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "proximity_far_apart",
            .filter = "-@num_field_1.5:[5 6] @text_field1:\"hello doing\"",
            .create_success = true,
            .evaluate_success = false,
        },
        {
            .test_name = "proximity_out_of_order",
            .filter = "-@num_field_1.5:[5 6] @text_field1:\"name my\"",
            .create_success = true,
            .evaluate_success = false,
        },
        {
            .test_name = "default_field_text",
            .filter = "Hello, how are you doing?",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  TEXT-TERM(\"hello\", field_mask=3)\n"
                                       "  TEXT-TERM(\"how\", field_mask=3)\n"
                                       "  TEXT-TERM(\"are\", field_mask=3)\n"
                                       "  TEXT-TERM(\"you\", field_mask=3)\n"
                                       "  TEXT-TERM(\"doing?\", field_mask=3)\n"
                                       "}\n",
        },
        {
            .test_name = "default_field_exact_phrase",
            .filter = "\"Hello, how are you doing?\"",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND(slop=0, inorder=true){\n"
                                       "  TEXT-TERM(\"hello\", field_mask=3)\n"
                                       "  TEXT-TERM(\"how\", field_mask=3)\n"
                                       "  TEXT-TERM(\"are\", field_mask=3)\n"
                                       "  TEXT-TERM(\"you\", field_mask=3)\n"
                                       "  TEXT-TERM(\"doing?\", field_mask=3)\n"
                                       "}\n",
        },
        {
            .test_name = "default_field_exact_phrase_with_punct",
            .filter = "\"Hello, h(ow a)re yo#u doi_n$g?\"",
            .create_success = true,
            .expected_tree_structure = "AND(slop=0, inorder=true){\n"
                                       "  TEXT-TERM(\"hello\", field_mask=3)\n"
                                       "  TEXT-TERM(\"h\", field_mask=3)\n"
                                       "  TEXT-TERM(\"ow\", field_mask=3)\n"
                                       "  TEXT-TERM(\"a\", field_mask=3)\n"
                                       "  TEXT-TERM(\"re\", field_mask=3)\n"
                                       "  TEXT-TERM(\"yo\", field_mask=3)\n"
                                       "  TEXT-TERM(\"u\", field_mask=3)\n"
                                       "  TEXT-TERM(\"doi_n\", field_mask=3)\n"
                                       "  TEXT-TERM(\"g?\", field_mask=3)\n"
                                       "}\n",
        },
        {
            .test_name = "default_field_with_escape1",
            .filter =
                "\"\\\\\\\\\\Hello, \\how \\\\are \\\\\\you \\\\\\\\doing?\"",
            .create_success = true,
            .expected_tree_structure =
                "AND(slop=0, inorder=true){\n"
                "  TEXT-TERM(\"\\\\\", field_mask=3)\n"
                "  TEXT-TERM(\"hello\", field_mask=3)\n"
                "  TEXT-TERM(\"how\", field_mask=3)\n"
                "  TEXT-TERM(\"\\are\", field_mask=3)\n"
                "  TEXT-TERM(\"\\\", field_mask=3)\n"
                "  TEXT-TERM(\"you\", field_mask=3)\n"
                "  TEXT-TERM(\"\\\\doing?\", field_mask=3)\n"
                "}\n",
        },
        {
            .test_name = "default_field_with_escape2",
            .filter = "\\\\\\\\\\Hello, \\how \\\\are \\\\\\you \\\\\\\\doing?",
            .create_success = true,
            .expected_tree_structure =
                "AND{\n"
                "  TEXT-TERM(\"\\\\\", field_mask=3)\n"
                "  TEXT-TERM(\"hello\", field_mask=3)\n"
                "  TEXT-TERM(\"how\", field_mask=3)\n"
                "  TEXT-TERM(\"\\are\", field_mask=3)\n"
                "  TEXT-TERM(\"\\\", field_mask=3)\n"
                "  TEXT-TERM(\"you\", field_mask=3)\n"
                "  TEXT-TERM(\"\\\\doing?\", field_mask=3)\n"
                "}\n",
        },
        {
            .test_name = "default_field_with_escape3",
            .filter = "Hel\\(lo, ho\\$w a\\*re yo\\{u do\\|ing?",
            .create_success = true,
            .expected_tree_structure =
                "AND{\n"
                "  TEXT-TERM(\"hel(lo\", field_mask=3)\n"
                "  TEXT-TERM(\"ho$w\", field_mask=3)\n"
                "  TEXT-TERM(\"a*re\", field_mask=3)\n"
                "  TEXT-TERM(\"yo{u\", field_mask=3)\n"
                "  TEXT-TERM(\"do|ing?\", field_mask=3)\n"
                "}\n",
        },
        {
            .test_name = "default_field_with_escape4",
            .filter = "\\\\\\\\\\(Hello, \\$how \\\\\\*are \\\\\\-you "
                      "\\\\\\\\\\%doing?",
            .create_success = true,
            .expected_tree_structure =
                "AND{\n"
                "  TEXT-TERM(\"\\\\(hello\", field_mask=3)\n"
                "  TEXT-TERM(\"$how\", field_mask=3)\n"
                "  TEXT-TERM(\"\\*are\", field_mask=3)\n"
                "  TEXT-TERM(\"\\-you\", field_mask=3)\n"
                "  TEXT-TERM(\"\\\\%doing?\", field_mask=3)\n"
                "}\n",
        },
        {
            .test_name = "default_field_with_escape5",
            .filter = "Hello, how are you\\% doing",
            .create_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  TEXT-TERM(\"hello\", field_mask=3)\n"
                                       "  TEXT-TERM(\"how\", field_mask=3)\n"
                                       "  TEXT-TERM(\"are\", field_mask=3)\n"
                                       "  TEXT-TERM(\"you%\", field_mask=3)\n"
                                       "  TEXT-TERM(\"doing\", field_mask=3)\n"
                                       "}\n",
        },
        {
            .test_name = "default_field_with_escape6",
            .filter = "Hello, how are you\\\\\\\\\\% doing",
            .create_success = true,
            .expected_tree_structure =
                "AND{\n"
                "  TEXT-TERM(\"hello\", field_mask=3)\n"
                "  TEXT-TERM(\"how\", field_mask=3)\n"
                "  TEXT-TERM(\"are\", field_mask=3)\n"
                "  TEXT-TERM(\"you\\\\%\", field_mask=3)\n"
                "  TEXT-TERM(\"doing\", field_mask=3)\n"
                "}\n",
        },
        {
            .test_name = "default_field_with_escape_query_syntax",
            .filter =
                "Hello, how are you\\]\\[\\$\\}\\{\\;\\:\\)\\(\\| \\-doing",
            .create_success = true,
            .expected_tree_structure =
                "AND{\n"
                "  TEXT-TERM(\"hello\", field_mask=3)\n"
                "  TEXT-TERM(\"how\", field_mask=3)\n"
                "  TEXT-TERM(\"are\", field_mask=3)\n"
                "  TEXT-TERM(\"you][$}{;:)(|\", field_mask=3)\n"
                "  TEXT-TERM(\"-doing\", field_mask=3)\n"
                "}\n",
        },
        {
            .test_name = "default_field_with_all_operations",
            .filter = "%Hllo%, how are *ou do* *oda*",
            .create_success = false,
            .create_expected_error_message = "Unsupported query operation",
        },
        {
            .test_name = "mixed_fulltext",
            .filter =
                "@text_field1:\"Advanced Neural Networking in plants\" | "
                "@text_field1:Advanced @text_field2:neu* @text_field1:network"
                "@num_field_2.0:[10 100] @text_field1:hello | "
                "@tag_field_1:{books} @text_field2:Neural | "
                "@text_field1:%%%word%%% @text_field2:network",
            .create_success = true,
            .expected_tree_structure =
                "OR{\n"
                "  AND(slop=0, inorder=true){\n"
                "    TEXT-TERM(\"advanced\", field_mask=1)\n"
                "    TEXT-TERM(\"neural\", field_mask=1)\n"
                "    TEXT-TERM(\"networking\", field_mask=1)\n"
                "    TEXT-TERM(\"in\", field_mask=1)\n"
                "    TEXT-TERM(\"plants\", field_mask=1)\n"
                "  }\n"
                "  AND{\n"
                "    TEXT-TERM(\"advanced\", field_mask=1)\n"
                "    TEXT-PREFIX(\"neu\", field_mask=2)\n"
                "    TEXT-TERM(\"network\", field_mask=1)\n"
                "    NUMERIC(num_field_2.0)\n"
                "    TEXT-TERM(\"hello\", field_mask=1)\n"
                "  }\n"
                "  AND{\n"
                "    TAG(tag_field_1)\n"
                "    TEXT-TERM(\"neural\", field_mask=2)\n"
                "  }\n"
                "  AND{\n"
                "    TEXT-FUZZY(\"word\", distance=3, field_mask=1)\n"
                "    TEXT-TERM(\"network\", field_mask=2)\n"
                "  }\n"
                "}\n",
        },
        {
            .test_name = "fuzzy_ignored_in_exact_phrase",
            .filter = "@text_field1:\" Advanced Neural %%%word%%%\"",
            .create_success = true,
            .expected_tree_structure =
                "AND(slop=0, inorder=true){\n"
                "  TEXT-TERM(\"advanced\", field_mask=1)\n"
                "  TEXT-TERM(\"neural\", field_mask=1)\n"
                "  TEXT-TERM(\"word\", field_mask=1)\n"
                "}\n",
        },
        {
            .test_name = "invalid_fuzzy1",
            .filter = "Hello, how are you% doing",
            .create_success = false,
            .create_expected_error_message = "Invalid fuzzy '%' markers",
        },
        {
            .test_name = "invalid_fuzzy2",
            .filter = "Hello, how are %you%% doing",
            .create_success = false,
            .create_expected_error_message = "Invalid fuzzy '%' markers",
        },
        {
            .test_name = "invalid_fuzzy3",
            .filter = "Hello, how are %%you% doing",
            .create_success = false,
            .create_expected_error_message = "Invalid fuzzy '%' markers",
        },
        {
            .test_name = "invalid_fuzzy4",
            .filter = "Hello, how are %%%you%%%doing%%%",
            .create_success = false,
            .create_expected_error_message = "Invalid fuzzy '%' markers",
        },
        {
            .test_name = "invalid_fuzzy5",
            .filter = "Hello, how are %%%  %%%",
            .create_success = false,
            .create_expected_error_message = "Invalid fuzzy '%' markers",
        },
        {
            .test_name = "invalid_fuzzy6",
            .filter = "Hello, how are %%%*%%%",
            .create_success = false,
            .create_expected_error_message = "Invalid fuzzy '%' markers",
        },
        {
            .test_name = "invalid_escape1",
            .filter =
                "\\\\\\\\\\(Hello, \\$how \\\\*are \\\\\\-you \\\\\\\\%doing?",
            .create_success = false,
            .create_expected_error_message = "Invalid fuzzy '%' markers",
        },
        {
            .test_name = "invalid_wildcard1",
            .filter = "Hello, how are **you* doing",
            .create_success = false,
            .create_expected_error_message = "Invalid wildcard '*' markers",
        },
        {
            .test_name = "invalid_wildcard2",
            .filter = "Hello, how are *you** doing",
            .create_success = false,
            .create_expected_error_message = "Unsupported query operation",
        },
        {
            .test_name = "bad_filter_1",
            .filter = "@num_field_2.0 : [23 25] -| @num_field_2.0:[0 2.5] ",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 27: `|`",
        },
        {
            .test_name = "bad_filter_2",
            .filter = "@num_field_2.0 : [23 25] - | @num_field_2.0:[0 2.5] ",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 28: `|`",
        },
        {
            .test_name = "bad_filter_3",
            .filter = "@num_field_2.0 : [23 25] | num_field_2.0:[0 2.5] ",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 41: `:`",
        },
        {
            .test_name = "bad_filter_4",
            .filter = "@num_field_2.0 : [23 25] | @num_field_2.0[0 2.5] ",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 45: `2`, expecting `:`",
        },
        {
            .test_name = "bad_filter_5",
            .filter = "@num_field_2.0 : [23 25] $  @num_field_2.0:[0 2.5] ",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 26: `$`",
        },
        {
            .test_name = "bad_filter_6",
            .filter = "@num_field_2.0 : [23 25]   @aa:[0 2.5] ",
            .create_success = false,
            .create_expected_error_message =
                "`aa` is not indexed as a numeric field",
        },
        {
            .test_name = "bad_filter_7",
            .filter = "@num_field_2.0 : [23 25]   @ :[0 2.5] ",
            .create_success = false,
            .create_expected_error_message =
                "`` is not indexed as a numeric field",
        },
        {
            .test_name = "bad_filter_8",
            .filter = "@num_field_2.0 : [23 25]   @num_field_2.0:{0 2.5] ",
            .create_success = false,
            .create_expected_error_message =
                "`num_field_2.0` is not indexed as a tag field",
        },
        {
            .test_name = "bad_filter_9",
            .filter = "@num_field_2.0 : [23 25]   @num_field_2.0:[0 2.5} ",
            .create_success = false,
            .create_expected_error_message =
                "Expected ']' got '}'. Position: 48",
        },
        {
            .test_name = "bad_filter_10",
            .filter = "@num_field_2.0 : [23 25]   @aa:{tag1} ",
            .create_success = false,
            .create_expected_error_message =
                "`aa` is not indexed as a tag field",
        },
        {
            .test_name = "bad_filter_11",
            .filter = "@num_field_2.0 : [23 25]   @tag_field_1:[tag1} ",
            .create_success = false,
            .create_expected_error_message =
                "`tag_field_1` is not indexed as a numeric field",
        },
        {
            .test_name = "bad_filter_12",
            .filter = "@num_field_2.0 : [23 25]   @tag_field_1:{tag1] ",
            .create_success = false,
            .create_expected_error_message = "Missing closing TAG bracket, '}'",
        },
        {
            .test_name = "bad_filter_13",
            .filter = "hello{world",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 6: `{`",
        },
        {
            .test_name = "bad_filter_14",
            .filter = "hello}world",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 6: `}`",
        },
        {
            .test_name = "bad_filter_15",
            .filter = "hello$world",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 6: `$`",
        },
        {
            .test_name = "bad_filter_16",
            .filter = "hello[world",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 6: `[`",
        },
        {
            .test_name = "bad_filter_17",
            .filter = "hello]world",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 6: `]`",
        },
        {
            .test_name = "bad_filter_18",
            .filter = "hello:world",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 6: `:`",
        },
        {
            .test_name = "bad_filter_19",
            .filter = "hello;world",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 6: `;`",
        },
        // Nested brackets test cases for AND operations
        {
            .test_name = "nested_brackets_and_1",
            .filter = "(@num_field_1.5:[1.0 2.0] @num_field_2.0:[1.0 3.0]) "
                      "@tag_field_1:{tag1}",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  TAG(tag_field_1)\n"
                                       "}\n",
        },
        {
            .test_name = "nested_brackets_and_2",
            .filter = "(@num_field_1.5:[1.0 2.0] (@num_field_2.0:[1.0 3.0] "
                      "(@tag_field_1:{tag1} (@tag_field_1_2:{tag1|tag2} "
                      "(@num_field_1.5:[1.0 2.0] @num_field_2.0:[1.0 3.0]) "
                      "@tag_field_1:{tag1}))))",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    AND{\n"
                                       "      TAG(tag_field_1)\n"
                                       "      AND{\n"
                                       "        TAG(tag_field_1_2)\n"
                                       "        AND{\n"
                                       "          NUMERIC(num_field_1.5)\n"
                                       "          NUMERIC(num_field_2.0)\n"
                                       "        }\n"
                                       "        TAG(tag_field_1)\n"
                                       "      }\n"
                                       "    }\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "nested_brackets_and_3",
            .filter = "@num_field_1.5:[1.0 2.0] (@num_field_2.0:[1.0 3.0] "
                      "(@tag_field_1:{tag1} (@tag_field_1_2:{tag1|tag2} "
                      "(@num_field_1.5:[1.0 2.0] @num_field_2.0:[1.0 3.0]))))",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    AND{\n"
                                       "      TAG(tag_field_1)\n"
                                       "      AND{\n"
                                       "        TAG(tag_field_1_2)\n"
                                       "        AND{\n"
                                       "          NUMERIC(num_field_1.5)\n"
                                       "          NUMERIC(num_field_2.0)\n"
                                       "        }\n"
                                       "      }\n"
                                       "    }\n"
                                       "  }\n"
                                       "}\n",
        },
        // Nested brackets test cases for OR operations
        {
            .test_name = "nested_brackets_or_1",
            .filter = "(@num_field_1.5:[5.0 6.0] | (@num_field_2.0:[5.0 6.0] | "
                      "(@tag_field_1:{tag2} | (@tag_field_1_2:{tag3} | "
                      "(@num_field_1.5:[1.0 2.0] | @num_field_2.0:[1.0 3.0]) | "
                      "@tag_field_1:{tag1}))))",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    OR{\n"
                                       "      TAG(tag_field_1)\n"
                                       "      OR{\n"
                                       "        TAG(tag_field_1_2)\n"
                                       "        OR{\n"
                                       "          NUMERIC(num_field_1.5)\n"
                                       "          NUMERIC(num_field_2.0)\n"
                                       "        }\n"
                                       "        TAG(tag_field_1)\n"
                                       "      }\n"
                                       "    }\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "nested_brackets_or_2",
            .filter = "(@num_field_1.5:[5.0 6.0] | @num_field_2.0:[5.0 6.0]) | "
                      "(@tag_field_1:{tag2} | @tag_field_1_2:{tag3}) | "
                      "(@num_field_1.5:[1.0 2.0] | @num_field_2.0:[1.0 3.0])",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  OR{\n"
                                       "    TAG(tag_field_1)\n"
                                       "    TAG(tag_field_1_2)\n"
                                       "  }\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "nested_brackets_or_3",
            .filter = "(@num_field_1.5:[5.0 6.0] | @num_field_2.0:[5.0 6.0]) | "
                      "(@tag_field_1:{tag2} | @tag_field_1_2:{tag3}) | "
                      "(@num_field_1.5:[1.0 2.0] | @num_field_2.0:[1.0 3.0]) |"
                      "(@tag_field_1:{tag2} | @tag_field_1_2:{tag3}) | "
                      "(@num_field_1.5:[1.0 2.0] | @num_field_2.0:[1.0 3.0])",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  OR{\n"
                                       "    TAG(tag_field_1)\n"
                                       "    TAG(tag_field_1_2)\n"
                                       "  }\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "  OR{\n"
                                       "    TAG(tag_field_1)\n"
                                       "    TAG(tag_field_1_2)\n"
                                       "  }\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "  }\n"
                                       "}\n",
        },
        // Mixed AND/OR with brackets
        {
            .test_name = "mixed_and_or_1",
            .filter = "@num_field_1.5:[1.0 2.0] @num_field_2.0:[1.0 3.0] "
                      "(@tag_field_1:{tag1} @tag_field_1_2:{tag1,tag2}) "
                      "@num_field_1.5:[1.0 2.0] | (@num_field_2.0:[1.0 3.0] | "
                      "@tag_field_1:{tag1})",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    AND{\n"
                                       "      TAG(tag_field_1)\n"
                                       "      TAG(tag_field_1_2)\n"
                                       "    }\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "  }\n"
                                       "  OR{\n"
                                       "    NUMERIC(num_field_2.0)\n"
                                       "    TAG(tag_field_1)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "mixed_and_or_2",
            .filter =
                "( @num_field_1.5:[5.0 6.0] (@num_field_2.0:[5.0 6.0] "
                "(@tag_field_1:{tag2} (@tag_field_1_2:{tag3} "
                "@num_field_1.5:[5.0 6.0]))) | ( @num_field_1.5:[1.0 2.0] "
                "(@num_field_2.0:[1.0 3.0] (@tag_field_1:{tag1} "
                "(@tag_field_1_2:{tag1,tag2} | @num_field_1.5:[1.0 2.0])))))",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    AND{\n"
                                       "      NUMERIC(num_field_2.0)\n"
                                       "      AND{\n"
                                       "        TAG(tag_field_1)\n"
                                       "        AND{\n"
                                       "          TAG(tag_field_1_2)\n"
                                       "          NUMERIC(num_field_1.5)\n"
                                       "        }\n"
                                       "      }\n"
                                       "    }\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    NUMERIC(num_field_1.5)\n"
                                       "    AND{\n"
                                       "      NUMERIC(num_field_2.0)\n"
                                       "      AND{\n"
                                       "        TAG(tag_field_1)\n"
                                       "        OR{\n"
                                       "          TAG(tag_field_1_2)\n"
                                       "          NUMERIC(num_field_1.5)\n"
                                       "        }\n"
                                       "      }\n"
                                       "    }\n"
                                       "  }\n"
                                       "}\n",
        },
        // Edge case: Complex nested OR with multiple levels
        {
            .test_name = "complex_nested_or",
            .filter = "@num_field_1.5:[5.0 6.0] | @num_field_2.0:[5.0 6.0] | "
                      "@tag_field_1:{tag2} | @tag_field_1_2:{tag3} | "
                      "@num_field_1.5:[1.0 2.0]",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  TAG(tag_field_1)\n"
                                       "  TAG(tag_field_1_2)\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "}\n",
        },
        // Edge case: Deeply nested AND with single element brackets
        {
            .test_name = "nested_single_brackets_1",
            .filter = "(@num_field_1.5:[1.0 2.0]) (@num_field_2.0:[1.0 3.0]) "
                      "(@tag_field_1:{tag1})",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "AND{\n"
                                       "  NUMERIC(num_field_1.5)\n"
                                       "  NUMERIC(num_field_2.0)\n"
                                       "  TAG(tag_field_1)\n"
                                       "}\n",
        },
        // Edge case: Mixed brackets with negation
        {
            .test_name = "mixed_brackets_with_negation",
            .filter = "-(@num_field_1.5:[5.0 6.0] @num_field_2.0:[5.0 6.0]) | "
                      "(@tag_field_1:{tag1} @tag_field_1_2:{tag1,tag2})",
            .create_success = true,
            .evaluate_success = true,
            .expected_tree_structure = "OR{\n"
                                       "  NOT{\n"
                                       "    AND{\n"
                                       "      NUMERIC(num_field_1.5)\n"
                                       "      NUMERIC(num_field_2.0)\n"
                                       "    }\n"
                                       "  }\n"
                                       "  AND{\n"
                                       "    TAG(tag_field_1)\n"
                                       "    TAG(tag_field_1_2)\n"
                                       "  }\n"
                                       "}\n",
        },
        {
            .test_name = "empty_brackets_with_content",
            .filter = "@num_field_1.5:[1.0 2.0] (@num_field_2.0:[1.0 3.0] () "
                      "@tag_field_1:{tag1})",
            .create_success = false,
            .create_expected_error_message =
                "Empty brackets detected at Position: 52",
        },
        {
            .test_name = "empty_brackets_with_or",
            .filter =
                "@num_field_1.5:[1.0 2.0] ( @num_field_2.0:[1.0 3.0] | ())",
            .create_success = false,
            .create_expected_error_message =
                "Empty brackets detected at Position: 55",
        },
        {
            .test_name = "empty_brackets_only",
            .filter = "()",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 2: `)`",
        },
        {
            .test_name = "or_with_missing_left_operand",
            .filter = "@num_field_1.5:[1.0 2.0] ( | @tag_field_1:{tag1})",
            .create_success = false,
            .create_expected_error_message = "Missing OR term",
        },
        {
            .test_name = "or_with_missing_both_operands",
            .filter = "@num_field_1.5:[1.0 2.0] ( | )",
            .create_success = false,
            .create_expected_error_message = "Missing OR term",
        },
        {
            .test_name = "or_with_missing_right_operand_trailing_pipe",
            .filter = "@num_field_1.5:[1.0 2.0]|",
            .create_success = false,
            .create_expected_error_message = "Missing OR term",
        },
        {
            .test_name = "or_with_missing_right_operand_trailing_pipe_space",
            .filter = "@num_field_1.5:[1.0 2.0] |",
            .create_success = false,
            .create_expected_error_message = "Missing OR term",
        },
        {
            .test_name =
                "or_with_missing_right_operand_trailing_pipe_in_parens",
            .filter = "(@num_field_1.5:[1.0 2.0]|)",
            .create_success = false,
            .create_expected_error_message = "Missing OR term",
        },
        // =================================================================
        // Tests for escaped pipe separator in tag values
        // =================================================================
        //
        // Test data setup:
        //   key1 has tag "tag1"
        //   key_pipe has tag "a|b" (literal pipe)
        //   key_backslash_pipe has tag "a\|b" (backslash + pipe)
        //   key_backslash has tag "a\" (trailing backslash)
        //
        {
            .test_name = "tag_escaped_pipe_matches_literal_pipe",
            .filter = R"(@tag_field_1:{a\|b})",
            .create_success = true,
            .evaluate_success = true,
            .key = "key_pipe",  // has tag "a|b"
        },
        {
            .test_name = "tag_escaped_backslash_matches_literal_backslash",
            .filter = R"(@tag_field_1:{a\\})",
            .create_success = true,
            .evaluate_success = true,
            .key = "key_backslash",  // has tag "a\"
        },
        {
            .test_name = "tag_escaped_backslash_pipe_matches_literal",
            .filter = R"(@tag_field_1:{a\\\|b})",
            .create_success = true,
            .evaluate_success = true,
            .key = "key_backslash_pipe",  // has tag "a\|b"
        },
        {
            .test_name = "tag_escaped_pipe_or_unescaped_first_matches",
            .filter = R"(@tag_field_1:{a\|b|tag1})",
            .create_success = true,
            .evaluate_success = true,
            .key = "key_pipe",  // has tag "a|b"
        },
        {
            .test_name = "tag_escaped_pipe_or_unescaped_second_matches",
            .filter = R"(@tag_field_1:{a\|b|tag1})",
            .create_success = true,
            .evaluate_success = true,  // "tag1" matches via naive split too
            .key = "key1",
        },
        {
            .test_name = "tag_escaped_backslash_or_literal",
            .filter = R"(@tag_field_1:{a\\|b})",
            .create_success = true,
            .evaluate_success = true,
            .key = "key_backslash",  // has tag "a\"
        },
        {
            .test_name = "tag_escaped_pipe_no_match",
            .filter = R"(@tag_field_1:{x\|y})",
            .create_success = true,
            .evaluate_success = false,
            .key = "key1",
        },
        // =================================================================
        // Test escaped closing brace tests
        // =================================================================
        {
            .test_name = "tag_escaped_brace_matches_literal_brace",
            .filter = R"(@tag_field_1:{a\}b})",
            .create_success = true,
            .evaluate_success = true,
            .key = "key_brace",  // has tag "a}b"
        },
        {
            .test_name = "tag_escaped_brace_no_match",
            .filter = R"(@tag_field_1:{x\}y})",
            .create_success = true,
            .evaluate_success = false,
            .key = "key1",
        },
        {
            .test_name = "tag_escaped_brace_missing_close_bracket",
            .filter = R"(@tag_field_1:{a\}b)",
            .create_success = false,
            .create_expected_error_message = "Missing closing TAG bracket, '}'",
        },
        // =================================================================
        // Hierarchical tests: ensure escaping works with AND/OR operators
        // =================================================================
        {
            .test_name = "tag_escaped_with_and_numeric",
            .filter = R"(@tag_field_1:{a\|b|tag1} @num_field_1.5:[1.0 2.0])",
            .create_success = true,
            .evaluate_success = true,
            .key = "key1",
        },
        {
            .test_name = "tag_only_escaped_matches_with_or_numeric",
            .filter = R"(@tag_field_1:{a\|b} | @num_field_1.5:[100 200])",
            .create_success = true,
            .evaluate_success = true,  // "a|b" should match, numeric doesn't
            .key = "key_pipe",
        },
        // =================================================================
        // Multi-byte UTF-8 token content: exercises PeekCodepoint()
        // multi-byte path (Scanner::NextUtf8 branch) in FilterParser
        // =================================================================
        {
            // "café" contains é (U+00E9 = 0xC3 0xA9, 2 bytes). The token
            // content loop calls PeekCodepoint() which decodes the 2-byte
            // sequence via Scanner::NextUtf8 and advances by byte_len=2
            // instead of 1, ensuring pos_ is not corrupted after the
            // multi-byte char.

            .test_name = "text_multibyte_term_in_query",
            .filter = "caf\xC3\xA9",
            .create_success = true,
            .expected_tree_structure =
                "TEXT-TERM(\"caf\xC3\xA9\", field_mask=3)\n",
        },
        // =================================================================
        // Field-scoped text group: @field:(a|b|c) — issue #1214
        // =================================================================
        {
            .test_name = "text_field_group_or",
            .filter = "@text_field1:(word|missing)",
            .create_success = true,
            .evaluate_success = true,  // key1 text_field1 contains "word"
            .key = "key1",
            .expected_tree_structure =
                "OR{\n"
                "  TEXT-TERM(\"word\", field_mask=1)\n"
                "  TEXT-TERM(\"missing\", field_mask=1)\n"
                "}\n",
        },
        {
            .test_name = "text_field_group_single_term",
            .filter = "@text_field1:(word)",
            .create_success = true,
            .evaluate_success = true,
            .key = "key1",
            .expected_tree_structure = "TEXT-TERM(\"word\", field_mask=1)\n",
        },
        {
            .test_name = "text_field_group_scopes_field",
            // Bare terms inside the group are scoped to text_field1 (mask=1),
            // not all text fields (mask=3).
            .filter = "@text_field2:(word)",
            .create_success = true,
            .evaluate_success = true,
            .key = "key1",
            .expected_tree_structure = "TEXT-TERM(\"word\", field_mask=2)\n",
        },
        {
            .test_name = "text_field_group_and",
            .filter = "@text_field1:(hello name)",
            .create_success = true,
            .evaluate_success = true,  // both words present in text_field1
            .key = "key1",
            .expected_tree_structure = "AND{\n"
                                       "  TEXT-TERM(\"hello\", field_mask=1)\n"
                                       "  TEXT-TERM(\"name\", field_mask=1)\n"
                                       "}\n",
        },
        {
            // A leading field-scoped group followed by an AND term must stay a
            // nested subtree, not flatten into one AND (regression for the
            // no_prev_grp handling in the @field:(...) branch).
            .test_name = "text_field_group_then_and_term",
            .filter = "@text_field1:(hello word) @text_field2:name",
            .create_success = true,
            .evaluate_success = true,
            .key = "key1",
            .expected_tree_structure =
                "AND{\n"
                "  AND{\n"
                "    TEXT-TERM(\"hello\", field_mask=1)\n"
                "    TEXT-TERM(\"word\", field_mask=1)\n"
                "  }\n"
                "  TEXT-TERM(\"name\", field_mask=2)\n"
                "}\n",
        },
        {
            .test_name = "text_field_group_inner_field_modifier_rejected",
            // A field modifier inside a field-scoped group is a syntax error,
            // matching RediSearch.
            .filter = "@text_field1:(word | @text_field2:hello)",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected character at position 22: `@`",
        },
        {
            .test_name = "text_field_group_empty",
            .filter = "@text_field1:()",
            .create_success = false,
            .create_expected_error_message =
                "Empty brackets detected at Position: 14",
        },
        // =================================================================
        // VECTOR_RANGE syntax error tests (unit tests per Allen's review)
        // =================================================================
        {
            .test_name = "vector_range_happy_path",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob]",
            .create_success = true,
        },
        {
            .test_name = "vector_range_with_yield_distance_as",
            .filter =
                "@vec:[VECTOR_RANGE 1.5 $blob]=>{$yield_distance_as: dist}",
            .create_success = true,
        },
        {
            // $epsilon on a FLAT index is rejected, matching Redis (it is an
            // HNSW-only option).
            .test_name = "vector_range_epsilon_flat_rejected",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: 0.1}",
            .create_success = false,
            .create_expected_error_message =
                "Invalid option (Error parsing vector similarity parameters)",
        },
        {
            // $epsilon on an HNSW index with a positive value is accepted.
            .test_name = "vector_range_epsilon_hnsw_accepted",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: 0.1}",
            .create_success = true,
        },
        {
            // $epsilon must be strictly positive on HNSW; 0 is rejected like
            // Redis.
            .test_name = "vector_range_epsilon_hnsw_zero_rejected",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: 0}",
            .create_success = false,
            .create_expected_error_message =
                "Invalid option (Error parsing vector similarity parameters)",
        },
        {
            .test_name = "vector_range_epsilon_hnsw_negative_zero_rejected",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: -0}",
            .create_success = false,
            .create_expected_error_message =
                "Invalid option (Error parsing vector similarity parameters)",
        },
        {
            .test_name = "vector_range_with_both_query_attrs",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 "
                      "$blob]=>{$yield_distance_as: dist; "
                      "$epsilon: 0.01}",
            .create_success = true,
        },
        {
            .test_name = "vector_range_non_vector_field",
            .filter = "@num_field_1.5:[VECTOR_RANGE 1.0 $blob]",
            .create_success = false,
            .create_expected_error_message =
                "'num_field_1.5' is not indexed as a vector field",
        },
        {
            .test_name = "vector_range_missing_radius",
            .filter = "@vec:[VECTOR_RANGE]",
            .create_success = false,
            .create_expected_error_message = "VECTOR_RANGE radius is missing",
        },
        {
            .test_name = "vector_range_missing_blob_param",
            .filter = "@vec:[VECTOR_RANGE 1.5]",
            .create_success = false,
            .create_expected_error_message =
                "VECTOR_RANGE vector blob parameter is missing",
        },
        {
            .test_name = "vector_range_missing_dollar_on_blob",
            .filter = "@vec:[VECTOR_RANGE 1.5 blob]",
            .create_success = false,
            .create_expected_error_message =
                "VECTOR_RANGE vector blob parameter is missing",
        },
        {
            .test_name = "vector_range_negative_radius",
            .filter = "@vec:[VECTOR_RANGE -1.5 $blob]",
            .create_success = false,
            .create_expected_error_message =
                "VECTOR_RANGE radius must be non-negative",
        },
        {
            .test_name = "vector_range_nan_radius",
            .filter = "@vec:[VECTOR_RANGE nan $blob]",
            .create_success = false,
            .create_expected_error_message = "Invalid number: ",
        },
        {
            .test_name = "vector_range_negative_inf_radius",
            .filter = "@vec:[VECTOR_RANGE -inf $blob]",
            .create_success = false,
            .create_expected_error_message =
                "VECTOR_RANGE radius must be non-negative",
        },
        {
            .test_name = "vector_range_unknown_optional_param",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob UNKNOWN_PARAM]",
            .create_success = false,
            .create_expected_error_message =
                "Unexpected argument 'UNKNOWN_PARAM'",
        },
        {
            .test_name = "vector_range_ef_runtime",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob EF_RUNTIME 100]",
            .create_success = true,
        },
        {
            // Resolved from PARAMS, and range-checked, after parsing.
            .test_name = "vector_range_ef_runtime_param",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob EF_RUNTIME $ef]",
            .create_success = true,
        },
        {
            // A bare `$` must not be read as "no override".
            .test_name = "vector_range_ef_runtime_empty_param",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob EF_RUNTIME $]",
            .create_success = false,
            .create_expected_error_message = "EF_RUNTIME argument is missing",
        },
        {
            .test_name = "vector_range_ef_runtime_zero",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob EF_RUNTIME 0]",
            .create_success = false,
            .create_expected_error_message =
                "Invalid range: Value below minimum; `EF_RUNTIME` must be a "
                "positive integer greater than 0 and cannot exceed 1000000.",
        },
        {
            .test_name = "vector_range_ef_runtime_non_integer",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob EF_RUNTIME abc]",
            .create_success = false,
            .create_expected_error_message =
                "`abc` is not a valid numeric value",
        },
        {
            .test_name = "vector_range_ef_runtime_negative",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob EF_RUNTIME -5]",
            .create_success = false,
            .create_expected_error_message =
                "Invalid range: Value below minimum; `EF_RUNTIME` must be a "
                "positive integer greater than 0 and cannot exceed 1000000.",
        },
        {
            .test_name = "vector_range_ef_runtime_above_max",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob EF_RUNTIME 1000001]",
            .create_success = false,
            .create_expected_error_message =
                "Invalid range: Value above maximum; `EF_RUNTIME` must be a "
                "positive integer greater than 0 and cannot exceed 1000000.",
        },
        {
            .test_name = "vector_range_empty_yield_distance_as",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob]=>{$yield_distance_as: }",
            .create_success = false,
            .create_expected_error_message =
                "$yield_distance_as value is missing",
        },
        {
            .test_name = "vector_range_invalid_epsilon",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: notanumber}",
            .create_success = false,
            .create_expected_error_message =
                "$epsilon must be a valid non-negative number",
        },
        {
            // NaN, infinite and beyond-float values are accepted, as in
            // Redis; the search saturates them to the widest shell.
            .test_name = "vector_range_nan_epsilon",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: nan}",
            .create_success = true,
        },
        {
            .test_name = "vector_range_infinite_epsilon",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: inf}",
            .create_success = true,
        },
        {
            .test_name = "vector_range_plus_infinite_epsilon",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: +inf}",
            .create_success = true,
        },
        {
            .test_name = "vector_range_float_overflow_epsilon",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: 1e40}",
            .create_success = true,
        },
        {
            .test_name = "vector_range_above_float_max_epsilon",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: 1e39}",
            .create_success = true,
        },
        {
            // Read as +inf; Redis rejects a literal beyond double range.
            .test_name = "vector_range_double_overflow_epsilon",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: 1e400}",
            .create_success = true,
        },
        {
            .test_name = "vector_range_negative_epsilon",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: -0.5}",
            .create_success = false,
            .create_expected_error_message =
                "$epsilon must be a valid non-negative number",
        },
        {
            .test_name = "vector_range_negative_infinite_epsilon",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: -inf}",
            .create_success = false,
            .create_expected_error_message =
                "$epsilon must be a valid non-negative number",
        },
        {
            .test_name = "vector_range_negative_nan_epsilon",
            .filter = "@vec_hnsw:[VECTOR_RANGE 1.5 $blob]=>{$epsilon: -nan}",
            .create_success = false,
            .create_expected_error_message =
                "$epsilon must be a valid non-negative number",
        },
        {
            .test_name = "vector_range_unknown_query_attr",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob]=>{$unknown_attr: value}",
            .create_success = false,
            .create_expected_error_message =
                "Unknown query attribute '$unknown_attr'",
        },
        {
            .test_name = "vector_range_missing_closing_bracket",
            .filter = "@vec:[VECTOR_RANGE 1.5 $blob",
            .create_success = false,
            .create_expected_error_message =
                "Expected ']' got ''. Position: 28",
        },
    }),
    [](const TestParamInfo<FilterTestCase>& info) {
      return info.param.test_name;
    });

// Verifies the parser's PeekCodepoint() integration with the processor's
// multi-byte PunctuationSet: when a custom PUNCTUATION contains a multi-byte
// code point (Arabic comma ، U+060C, bytes 0xD8 0x8C), ParseUnquotedTextToken
// must terminate the token on the full code point — not on byte 0xD8 alone,
// which would shred Arabic words and emit a partial UTF-8 token. Default
// FilterTest fixtures use ASCII-only punctuation, so a dedicated fixture is
// needed to plumb a multi-byte PUNCTUATION through the schema.
//
// The query side also uses the punctuation set's normalization closure, so a
// compatibility form of a delimiter splits here exactly as it does on ingest
// (see PunctuationClosureTest and ArabicNfkcFullwidthCommaSplitsTokens).
struct MultiBytePunctuationCase {
  std::string test_name;
  data_model::Language language;
  std::string punctuation;
  std::string filter;
  std::string expected_tree;
};

class FilterMultiBytePunctuationTest
    : public ValkeySearchTestWithParam<MultiBytePunctuationCase> {};

TEST_P(FilterMultiBytePunctuationTest, UnquotedTokenBreaksOnPunctuation) {
  const auto& tc = GetParam();
  std::vector<absl::string_view> key_prefixes = {"prefix:"};
  auto schema = MockIndexSchema::Create(
                    &fake_ctx_, "mb_punct_schema", key_prefixes,
                    std::make_unique<HashAttributeDataType>(),
                    /*mutations_thread_pool=*/nullptr, tc.language,
                    tc.punctuation, /*with_offsets=*/true, /*stop_words=*/{})
                    .value();
  schema->CreateTextIndexSchema();
  auto text_index_schema = schema->GetTextIndexSchema();
  data_model::TextIndex text_index_proto =
      CreateTextIndexProto(true, false, 1.0);
  auto text_index =
      std::make_shared<indexes::Text>(text_index_proto, text_index_schema);
  VMSDK_EXPECT_OK(schema->AddIndex("text_field1", "text_field1", text_index));
  EXPECT_CALL(*schema, GetIdentifier(testing::_)).Times(testing::AnyNumber());

  TextParsingOptions options{};
  FilterParser parser(*schema, tc.filter, options);
  auto parse_results = parser.Parse();
  ASSERT_TRUE(parse_results.ok()) << parse_results.status().message();
  EXPECT_EQ(PrintPredicateTree(parse_results.value().root_predicate.get()),
            tc.expected_tree);
}

INSTANTIATE_TEST_SUITE_P(
    MultiBytePunctuation, FilterMultiBytePunctuationTest,
    ::testing::ValuesIn(std::vector<MultiBytePunctuationCase>{
        // "hello،world": the parser must skip U+060C atomically (2 bytes).
        {"listed_arabic_comma", data_model::Language::LANGUAGE_ENGLISH,
         "\xD8\x8C", "hello\xD8\x8Cworld",
         "AND{\n"
         "  TEXT-TERM(\"hello\", field_mask=1)\n"
         "  TEXT-TERM(\"world\", field_mask=1)\n"
         "}\n"},
        // Escaping listed multi-byte punctuation keeps it in the term.
        {"escaped_arabic_comma", data_model::Language::LANGUAGE_ENGLISH,
         "\xD8\x8C", "hello\\\xD8\x8Cworld",
         "TEXT-TERM(\"hello\xD8\x8Cworld\", field_mask=1)\n"},
        // When `\` is not punctuation, a backslash before a non-punctuation
        // character is dropped and the word continues.
        {"backslash_not_punctuation", data_model::Language::LANGUAGE_ENGLISH,
         " ", "hel\\lo", "TEXT-TERM(\"hello\", field_mask=1)\n"},
        // U+FF0C is ',' under Arabic's NFKC, so it splits.
        {"nfkc_fullwidth_comma", data_model::Language::LANGUAGE_ARABIC,
         indexes::text::kAsciiPunctuation,
         "abc\xEF\xBC\x8C"
         "def",
         "AND{\n"
         "  TEXT-TERM(\"abc\", field_mask=1)\n"
         "  TEXT-TERM(\"def\", field_mask=1)\n"
         "}\n"},
        // Under NFC it is not punctuation and stays in the term.
        {"nfc_fullwidth_comma", data_model::Language::LANGUAGE_ENGLISH,
         indexes::text::kAsciiPunctuation,
         "abc\xEF\xBC\x8C"
         "def",
         "TEXT-TERM(\"abc\xEF\xBC\x8C"
         "def\", field_mask=1)\n"},
    }),
    [](const ::testing::TestParamInfo<MultiBytePunctuationCase>& info) {
      return info.param.test_name;
    });

// Stored infinities are valid NUMERIC values, so the full range matches them.
class FilterInfinityTest : public ValkeySearchTest {};

TEST_F(FilterInfinityTest, FullRangeMatchesStoredInfinities) {
  auto index_schema = CreateIndexSchema("index_schema_name").value();
  EXPECT_CALL(*index_schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());
  data_model::NumericIndex numeric_index_proto;
  auto numeric_index =
      std::make_shared<IndexTeser<indexes::Numeric, data_model::NumericIndex>>(
          numeric_index_proto);
  VMSDK_EXPECT_OK(numeric_index->AddRecord("key_inf", "inf"));
  VMSDK_EXPECT_OK(numeric_index->AddRecord("key_neg_inf", "-inf"));
  VMSDK_EXPECT_OK(numeric_index->AddRecord("key_one", "1"));
  VMSDK_EXPECT_OK(index_schema->AddIndex("n", "n", numeric_index));

  TextParsingOptions options{};
  FilterParser parser(*index_schema, "@n:[-inf +inf]", options);
  auto parse_results = parser.Parse();
  VMSDK_EXPECT_OK(parse_results);
  const auto& root = *parse_results.value().root_predicate;

  const auto* numeric = dynamic_cast<const query::NumericPredicate*>(&root);
  ASSERT_NE(numeric, nullptr);
  EXPECT_EQ(numeric->GetStart(), -std::numeric_limits<double>::infinity());
  EXPECT_EQ(numeric->GetEnd(), std::numeric_limits<double>::infinity());

  query::QueryContext query_ctx(
      *index_schema,
      indexes::scoring::GetScorer(indexes::scoring::ScorerType::kBm25Std));
  indexes::PrefilterEvaluator evaluator(
      query_ctx, parse_results.value().query_operations, *index_schema,
      /*source_resolves_text=*/false);
  for (const char* key : {"key_inf", "key_neg_inf", "key_one"}) {
    EXPECT_TRUE(evaluator.Evaluate(root, StringInternStore::Intern(key)))
        << key;
  }
}

// The query string is the user-input boundary, so malformed UTF-8 must
// be tolerated rather than rejected (preserves 1.2 behavior).
// PeekCodepoint reports Peeked::valid == false for an invalid byte; the
// token loops consume it as opaque single-byte data and keep parsing.
class FilterMalformedUtf8Test : public ValkeySearchTest {};

TEST_F(FilterMalformedUtf8Test, TruncatedUtf8InQueryToleratedNoError) {
  std::vector<absl::string_view> key_prefixes = {"prefix:"};
  auto schema =
      MockIndexSchema::Create(&fake_ctx_, "malformed_utf8_schema", key_prefixes,
                              std::make_unique<HashAttributeDataType>(),
                              /*mutations_thread_pool=*/nullptr,
                              data_model::Language::LANGUAGE_ENGLISH,
                              /*punctuation=*/" ", /*with_offsets=*/true,
                              /*stop_words=*/{})
          .value();
  schema->CreateTextIndexSchema();
  auto text_index_schema = schema->GetTextIndexSchema();
  data_model::TextIndex text_index_proto =
      CreateTextIndexProto(true, false, 1.0);
  auto text_index =
      std::make_shared<indexes::Text>(text_index_proto, text_index_schema);
  VMSDK_EXPECT_OK(schema->AddIndex("text_field1", "text_field1", text_index));
  EXPECT_CALL(*schema, GetIdentifier(testing::_)).Times(testing::AnyNumber());

  // "hello " + lone 0xC3 (truncated 2-byte lead). Parsing must succeed;
  // the malformed trailing byte is tolerated as opaque token content.
  std::string filter = "hello \xC3";
  TextParsingOptions options{};
  FilterParser parser(*schema, filter, options);
  auto parse_results = parser.Parse();
  ASSERT_TRUE(parse_results.ok()) << parse_results.status().message();
  EXPECT_NE(parse_results.value().root_predicate, nullptr);
}

// Malformed UTF-8 at the query boundary is compat-gated (see
// COMPATIBILITY.md): emulate-release >= 1.3.0 rejects with
// InvalidArgumentError (matching the ingestion path), while < 1.3.0
// preserves the legacy 1.2 tolerate behavior.
class FilterMalformedUtf8CompatTest : public ValkeySearchTest {
 protected:
  void SetUp() override {
    ValkeySearchTest::SetUp();
    saved_emulate_release_ = options::GetEmulateRelease().GetValue();
  }
  void TearDown() override {
    VMSDK_EXPECT_OK(
        options::GetEmulateRelease().SetValue(saved_emulate_release_));
    ValkeySearchTest::TearDown();
  }

  std::shared_ptr<MockIndexSchema> MakeTextSchema(
      const std::string& punctuation = " ") {
    std::vector<absl::string_view> key_prefixes = {"prefix:"};
    auto schema = MockIndexSchema::Create(
                      &fake_ctx_, "malformed_utf8_compat_schema", key_prefixes,
                      std::make_unique<HashAttributeDataType>(),
                      /*mutations_thread_pool=*/nullptr,
                      data_model::Language::LANGUAGE_ENGLISH, punctuation,
                      /*with_offsets=*/true,
                      /*stop_words=*/{})
                      .value();
    schema->CreateTextIndexSchema();
    auto text_index_schema = schema->GetTextIndexSchema();
    data_model::TextIndex text_index_proto =
        CreateTextIndexProto(true, false, 1.0);
    auto text_index =
        std::make_shared<indexes::Text>(text_index_proto, text_index_schema);
    VMSDK_EXPECT_OK(schema->AddIndex("text_field1", "text_field1", text_index));
    EXPECT_CALL(*schema, GetIdentifier(testing::_)).Times(testing::AnyNumber());
    return schema;
  }

 private:
  vmsdk::ValkeyVersion saved_emulate_release_{0};
};

TEST_F(FilterMalformedUtf8CompatTest, RejectsWhenEmulatingCurrentRelease) {
  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue(kRelease13));
  auto schema = MakeTextSchema();
  std::string filter = "hello \xC3";  // truncated 2-byte lead
  TextParsingOptions options{};
  FilterParser parser(*schema, filter, options);
  auto parse_results = parser.Parse();
  ASSERT_FALSE(parse_results.ok());
  EXPECT_EQ(parse_results.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(parse_results.status().message(),
            "Invalid UTF-8 in query expression");
}

// Legacy (< 1.3.0): malformed text is tolerated and each maximal invalid
// subsequence becomes one U+FFFD, the ICU conversion 1.2 applied when
// case-folding a non-ASCII term. A malformed byte after a backslash is
// non-punctuation; whether the backslash splits the token depends on whether
// `\` is punctuation.
struct LegacyMalformedQueryCase {
  std::string test_name;
  std::string punctuation;
  std::string filter;
  std::string expected_tree;
};

class LegacyMalformedQueryTest
    : public FilterMalformedUtf8CompatTest,
      public ::testing::WithParamInterface<LegacyMalformedQueryCase> {};

TEST_P(LegacyMalformedQueryTest, SubstitutesReplacementCharacter) {
  const auto& tc = GetParam();
  VMSDK_EXPECT_OK(options::GetEmulateRelease().SetValue(kRelease12));
  auto schema = MakeTextSchema(tc.punctuation);
  TextParsingOptions options{};
  FilterParser parser(*schema, tc.filter, options);
  auto parse_results = parser.Parse();
  ASSERT_TRUE(parse_results.ok()) << parse_results.status().message();
  EXPECT_EQ(PrintPredicateTree(parse_results.value().root_predicate.get()),
            tc.expected_tree);
}

INSTANTIATE_TEST_SUITE_P(
    LegacyMalformed, LegacyMalformedQueryTest,
    ::testing::ValuesIn(std::vector<LegacyMalformedQueryCase>{
        {"truncated_lead_byte", " ", "hello \xC3",
         "AND{\n"
         "  TEXT-TERM(\"hello\", field_mask=1)\n"
         "  TEXT-TERM(\"\xEF\xBF\xBD\", field_mask=1)\n"
         "}\n"},
        // One U+FFFD for the whole truncated 3-byte sequence, not one per byte.
        {"truncated_multi_byte_sequence", " ",
         "ab\xE4\xB8"
         "c",
         "TEXT-TERM(\"ab\xEF\xBF\xBD"
         "c\", field_mask=1)\n"},
        {"escaped_byte_backslash_is_punctuation",
         indexes::text::kAsciiPunctuation, "fo\\\xFFo",
         "AND{\n"
         "  TEXT-TERM(\"fo\", field_mask=1)\n"
         "  TEXT-TERM(\"\xEF\xBF\xBDo\", field_mask=1)\n"
         "}\n"},
        {"escaped_byte_backslash_not_punctuation", " ", "fo\\\xFFo",
         "TEXT-TERM(\"fo\xEF\xBF\xBDo\", field_mask=1)\n"},
    }),
    [](const ::testing::TestParamInfo<LegacyMalformedQueryCase>& info) {
      return info.param.test_name;
    });

}  // namespace
}  // namespace valkey_search
