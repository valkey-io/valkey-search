/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/commands/ft_search.h"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <iostream>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/notification.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "gmock/gmock.h"
#include "grpcpp/support/status.h"
#include "gtest/gtest.h"
#include "re2/re2.h"
#include "src/commands/commands.h"
#include "src/commands/ft_create_parser.h"
#include "src/commands/ft_search_parser.h"
#include "src/coordinator/client.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/coordinator/util.h"
#include "src/indexes/vector_base.h"
#include "src/metrics.h"
#include "src/query/predicate.h"
#include "src/query/search.h"
#include "src/schema_manager.h"
#include "src/utils/cancel.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search.h"
#include "src/vector_registry.h"
#include "testing/common.h"
#include "testing/coordinator/common.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/module.h"
#include "vmsdk/src/testing_infra/module.h"
#include "vmsdk/src/testing_infra/utils.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/time_sliced_mrmw_mutex.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

namespace {

using testing::An;
using testing::TestParamInfo;
using testing::ValuesIn;

struct SendReplyTestInput {
  std::deque<NeighborTest> neighbors;
  std::string attribute_alias;
  std::string score_as;
  query::LimitParameter limit;
  std::vector<TestReturnAttribute> return_attributes;
  bool with_scores{false};
  bool with_sort_keys{false};
  std::optional<query::SortByParameter> sortby;
};

struct SendReplyTestCase {
  std::string test_name;
  SendReplyTestInput input;
  absl::string_view expected_output;
  absl::string_view expected_output_no_content;
  std::set<std::string> hash_get_exclude_ids;
  std::set<std::string> open_key_exclude_ids;
};

class SendReplyTest : public ValkeySearchTestWithParam<SendReplyTestCase> {
 public:
  void DoSendReplyTest(const SendReplyTestInput &input, bool no_content,
                       const RespReply &expected_output,
                       const std::set<std::string> &hash_get_exclude_ids,
                       const std::set<std::string> &open_key_exclude_ids,
                       vmsdk::ThreadPool *mutations_thread_pool);
};

void SendReplyTest::DoSendReplyTest(
    const SendReplyTestInput &input, bool no_content,
    const RespReply &expected_output,
    const std::set<std::string> &hash_get_exclude_ids,
    const std::set<std::string> &open_key_exclude_ids,
    vmsdk::ThreadPool *mutations_thread_pool) {
  ValkeyModuleCtx fake_ctx;
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx, []() {}, mutations_thread_pool, false));

  const std::string attribute_id = "attribute_id";
  EXPECT_CALL(*kMockValkeyModule,
              HashGet(An<ValkeyModuleKey *>(),
                      VALKEYMODULE_HASH_CFIELDS | VALKEYMODULE_HASH_EXISTS,
                      An<const char *>(), An<int *>(), An<void *>()))
      .WillRepeatedly([&](ValkeyModuleKey *module_key, int flags,
                          const char *field, int *exists,
                          void *terminating_null) {
        *exists = 1;
        EXPECT_EQ(attribute_id, field);
        std::string key_str{module_key->key};
        if (hash_get_exclude_ids.find(key_str) != hash_get_exclude_ids.end()) {
          *exists = 0;
        }
        return VALKEYMODULE_OK;
      });
  EXPECT_CALL(*kMockValkeyModule,
              ScanKey(An<ValkeyModuleKey *>(), An<ValkeyModuleScanCursor *>(),
                      An<ValkeyModuleScanKeyCB>(), An<void *>()))
      .WillRepeatedly([&](ValkeyModuleKey *key,
                          ValkeyModuleScanCursor *scan_cursor,
                          ValkeyModuleScanKeyCB fn, void *privdata) {
        ++scan_cursor->cursor;
        if ((scan_cursor->cursor % 5) == 0) {
          return 0;
        }
        if ((scan_cursor->cursor % 5) == 1) {
          static const absl::string_view field_str = "field1";
          static const absl::string_view value_str = "value1";
          auto field = vmsdk::MakeUniqueValkeyString(field_str);
          auto value = vmsdk::MakeUniqueValkeyString(value_str);
          fn(key, field.get(), value.get(), privdata);
          return 1;
        }
        if ((scan_cursor->cursor % 5) == 2) {
          std::string value2_str = input.attribute_alias + "_hash_value";
          auto field = vmsdk::MakeUniqueValkeyString(input.attribute_alias);
          auto value = vmsdk::MakeUniqueValkeyString(value2_str);
          fn(key, field.get(), value.get(), privdata);
          return 1;
        }
        if ((scan_cursor->cursor % 5) == 3) {
          static const absl::string_view field_str = "";
          static const absl::string_view value_str = "value1";
          auto field = vmsdk::MakeUniqueValkeyString(field_str);
          auto value = vmsdk::MakeUniqueValkeyString(value_str);
          fn(key, field.get(), value.get(), privdata);
          return 1;
        }
        fn(key, nullptr, nullptr, privdata);
        return 1;
      });
  EXPECT_CALL(*kMockValkeyModule,
              OpenKey(&fake_ctx, An<ValkeyModuleString *>(), testing::_))
      .WillRepeatedly(TestValkeyModule_OpenKeyDefaultImpl);
  for (const auto &key : open_key_exclude_ids) {
    EXPECT_CALL(
        *kMockValkeyModule,
        OpenKey(&fake_ctx, vmsdk::ValkeyModuleStringValueEq(key), testing::_))
        .WillRepeatedly(testing::Return(nullptr));
  }
  EXPECT_CALL(*kMockValkeyModule, GetExpire(An<ValkeyModuleKey *>()))
      .WillRepeatedly(testing::Return(VALKEYMODULE_NO_EXPIRE));

  // using non-null terminated strings for attribute_alias and score_as
  std::string attribute_alias_with_extra_data{input.attribute_alias +
                                              "_hash_value"};
  absl::string_view attribute_alias{attribute_alias_with_extra_data.c_str(),
                                    input.attribute_alias.size()};

  std::string score_as_with_extra_data{input.score_as + "_hash_value"};
  absl::string_view score_as{score_as_with_extra_data.c_str(),
                             input.score_as.size()};

  auto test_index_schema = CreateVectorHNSWSchema("index_schema_key", &fake_ctx,
                                                  mutations_thread_pool)
                               .value();
  EXPECT_CALL(*test_index_schema, GetIdentifier(input.attribute_alias))
      .WillRepeatedly(testing::Return(attribute_id));
  if (input.sortby.has_value()) {
    EXPECT_CALL(*test_index_schema, GetIdentifier(input.sortby->field))
        .WillRepeatedly(testing::Return(input.sortby->field));
  }
  std::vector<indexes::Neighbor> neighbors;
  neighbors.reserve(input.neighbors.size());
  for (const auto &neighbor : input.neighbors) {
    neighbors.push_back(ToIndexesNeighbor(neighbor));
  }
  auto parameters = std::make_unique<SearchCommand>(0);
  parameters->timeout_ms = 10000;
  parameters->index_schema = test_index_schema;
  parameters->attribute_alias = attribute_alias;
  parameters->score_as = vmsdk::MakeUniqueValkeyString(score_as);
  parameters->k = 20;
  parameters->limit = input.limit;
  parameters->no_content = no_content;
  parameters->with_scores = input.with_scores;
  parameters->with_sort_keys = input.with_sort_keys;
  parameters->sortby_parameter = input.sortby;
  for (const auto &return_attribute : input.return_attributes) {
    parameters->return_attributes.push_back(
        ToReturnAttribute(return_attribute));
  }
  // Mirror ft_search_parser.cc: a bare FT.SEARCH asks for the whole record.
  parameters->all_content = !no_content && input.return_attributes.empty();
  auto neighbor_count = neighbors.size();
  query::SearchResult wrapper(neighbor_count, std::move(neighbors),
                              *parameters);
  parameters->SendReply(&fake_ctx, wrapper);
  EXPECT_EQ(ParseRespReply(fake_ctx.reply_capture.GetReply()), expected_output);
}

TEST_P(SendReplyTest, SendReply) {
  const SendReplyTestCase &test_case = GetParam();
  vmsdk::ThreadPool mutations_thread_pool("writer-thread-pool-", 5);
  for (bool use_thread_pool : {true, false}) {
    DoSendReplyTest(
        test_case.input, false, ParseRespReply(test_case.expected_output),
        test_case.hash_get_exclude_ids, test_case.open_key_exclude_ids,
        use_thread_pool ? &mutations_thread_pool : nullptr);
    std::cout << "starting no content test \n";
    DoSendReplyTest(test_case.input, true,
                    ParseRespReply(test_case.expected_output_no_content),
                    test_case.hash_get_exclude_ids,
                    test_case.open_key_exclude_ids,
                    use_thread_pool ? &mutations_thread_pool : nullptr);
  }
}

INSTANTIATE_TEST_SUITE_P(
    SendReplyTests, SendReplyTest,
    ValuesIn<SendReplyTestCase>({
        {
            .test_name = "basic",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                },
            .expected_output =
                "*5\r\n:2\r\n$3\r\nabc\r\n*6\r\n$10\r\nscore_as_1\r\n$16\r\n0."
                "00999999977648\r\n$17\r\nattribute_alias_1\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n$3\r\ndef\r\n*6\r\n$10\r\nscore_as_1\r\n$"
                "14\r\n0.019999999553\r\n$17\r\nattribute_alias_1\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n",
            .expected_output_no_content =
                "*3\r\n:2\r\n$3\r\nabc\r\n$3\r\ndef\r\n",
        },
        {
            // Pure vector KNN + WITHSCORES emits a score of 0
            .test_name = "pure_vector_with_scores_reports_zero",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                    .with_scores = true,
                },
            .expected_output =
                "*7\r\n:2\r\n$3\r\nabc\r\n$1\r\n0\r\n*6\r\n$10\r\nscore_as_"
                "1\r\n$16\r\n0.00999999977648\r\n$17\r\nattribute_alias_1\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n$3\r\ndef\r\n$1\r\n0\r\n*6\r\n$"
                "10\r\nscore_as_1\r\n$14\r\n0.019999999553\r\n$"
                "17\r\nattribute_alias_1\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n",
            .expected_output_no_content =
                "*5\r\n:2\r\n$3\r\nabc\r\n$1\r\n0\r\n$3\r\ndef\r\n$1\r\n0\r\n",
        },
        {
            // WITHSCORES and WITHSORTKEYS, sorted by the KNN distance: each
            // row is the key, the score, the '#'-prefixed sort key, then the
            // fields. NOCONTENT drops the sort key with the fields.
            .test_name = "with_scores_and_sort_keys",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                    .with_scores = true,
                    .with_sort_keys = true,
                    .sortby = query::SortByParameter{.field = "score_as_1"},
                },
            .expected_output =
                "*9\r\n:2\r\n$3\r\nabc\r\n$1\r\n0\r\n$17\r\n#0."
                "00999999977648\r\n*6\r\n$10\r\nscore_as_1\r\n$16\r\n0."
                "00999999977648\r\n$17\r\nattribute_alias_1\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n$3\r\ndef\r\n$1\r\n0\r\n$15\r\n#0."
                "019999999553\r\n*6\r\n$10\r\nscore_as_1\r\n$14\r\n0."
                "019999999553\r\n$17\r\nattribute_alias_1\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n",
            .expected_output_no_content =
                "*5\r\n:2\r\n$3\r\nabc\r\n$1\r\n0\r\n$3\r\ndef\r\n$1\r\n0\r\n",
        },
        {
            .test_name = "external_id_not_found",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553},
                         {.external_id = "ghi", .score = 0.03}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                },
            .expected_output =
                "*3\r\n:1\r\n$3\r\ndef\r\n*6\r\n$10\r\nscore_as_1\r\n$14\r\n0."
                "019999999553\r\n$17\r\nattribute_alias_1\r\n$28\r\nattribute_"
                "alias_1_hash_value\r\n$6\r\nfield1\r\n$6\r\nvalue1\r\n",
            .expected_output_no_content =
                "*4\r\n:3\r\n$3\r\nabc\r\n$3\r\ndef\r\n$3\r\nghi\r\n",
            .hash_get_exclude_ids = {"abc"},
            .open_key_exclude_ids = {"ghi"},
        },
        {
            .test_name = "limit_out_of_range",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 100, .number = 105},
                },
            .expected_output = "*1\r\n:2\r\n",
            .expected_output_no_content = "*1\r\n:2\r\n",
        },
        {
            .test_name = "just_result_count",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 0},
                },
            .expected_output = "*1\r\n:2\r\n",
            .expected_output_no_content = "*1\r\n:2\r\n",
        },
        {
            .test_name = "only_first",
            .input =
                {
                    .neighbors =
                        {{.external_id = "ext_1", .score = 0.00999999977648},
                         {.external_id = "ext_2", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_2",
                    .score_as = "score_as_2",
                    .limit = {.first_index = 0, .number = 1},
                },
            .expected_output =
                "*3\r\n:2\r\n$5\r\next_1\r\n*6\r\n$10\r\nscore_as_2\r\n$"
                "16\r\n0."
                "00999999977648\r\n$17\r\nattribute_alias_2\r\n$"
                "28\r\nattribute_alias_2_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n",
            .expected_output_no_content = "*2\r\n:2\r\n$5\r\next_1\r\n",
        },
        {
            .test_name = "only_second",
            .input =
                {
                    .neighbors =
                        {{.external_id = "ext_1", .score = 0.00999999977648},
                         {.external_id = "ext_2", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_2",
                    .score_as = "__vector_score",
                    .limit = {.first_index = 1, .number = 1},
                },
            .expected_output =
                "*3\r\n:2\r\n$5\r\next_2\r\n*6\r\n$14\r\n__vector_score\r\n$"
                "14\r\n0.019999999553\r\n$17\r\nattribute_alias_2\r\n$"
                "28\r\nattribute_alias_2_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n",
            .expected_output_no_content = "*2\r\n:2\r\n$5\r\next_2\r\n",
        },
        {
            .test_name = "return_1",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                    .return_attributes = {{.identifier = "attribute_alias_1",
                                           .alias = "attribute_alias_11"}},
                },
            .expected_output =
                "*5\r\n:2\r\n$3\r\nabc\r\n*2\r\n$18\r\nattribute_alias_11\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$3\r\ndef\r\n*2\r\n$"
                "18\r\nattribute_alias_11\r\n$28\r\nattribute_alias_1_hash_"
                "value\r\n",
            .expected_output_no_content =
                "*3\r\n:2\r\n$3\r\nabc\r\n$3\r\ndef\r\n",
        },
        {
            .test_name = "return_2",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                    .return_attributes = {{.identifier = "attribute_alias_1",
                                           .alias = "attribute_alias_11"},
                                          {.identifier = "attribute_alias_1",
                                           .alias = "attribute_alias_1"}},
                },
            .expected_output =
                "*5\r\n:2\r\n$3\r\nabc\r\n*4\r\n$18\r\nattribute_alias_11\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$17\r\nattribute_alias_"
                "1\r\n$28\r\nattribute_alias_1_hash_value\r\n$3\r\ndef\r\n*"
                "4\r\n$18\r\nattribute_alias_11\r\n$28\r\nattribute_alias_1_"
                "hash_value\r\n$17\r\nattribute_alias_1\r\n$28\r\nattribute_"
                "alias_1_hash_value\r\n",
            .expected_output_no_content =
                "*3\r\n:2\r\n$3\r\nabc\r\n$3\r\ndef\r\n",
        },
        {
            .test_name = "return_3",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                    .return_attributes = {{.identifier = "attribute_alias_1",
                                           .alias = "attribute_alias_11"},
                                          {.identifier = "attribute_alias_10",
                                           .alias = "attribute_alias_10"},
                                          {.identifier = "attribute_alias_1",
                                           .alias = "attribute_alias_1"}},
                },
            .expected_output =
                "*5\r\n:2\r\n$3\r\nabc\r\n*4\r\n$18\r\nattribute_alias_11\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$17\r\nattribute_alias_"
                "1\r\n$28\r\nattribute_alias_1_hash_value\r\n$3\r\ndef\r\n*"
                "4\r\n$18\r\nattribute_alias_11\r\n$28\r\nattribute_alias_1_"
                "hash_value\r\n$17\r\nattribute_alias_1\r\n$28\r\nattribute_"
                "alias_1_hash_value\r\n",
            .expected_output_no_content =
                "*3\r\n:2\r\n$3\r\nabc\r\n$3\r\ndef\r\n",
        },
        {
            .test_name = "return_4",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                    .return_attributes = {{.identifier = "attribute_alias_1",
                                           .alias = "attribute_alias_11"},
                                          {.identifier = "attribute_alias_10",
                                           .alias = "attribute_alias_10"},
                                          {.identifier = "attribute_alias_1",
                                           .alias = "attribute_alias_1"},
                                          {.identifier = "score_as_1",
                                           .alias = "score_as_1"}},
                },
            .expected_output =
                "*5\r\n:2\r\n$3\r\nabc\r\n*6\r\n$18\r\nattribute_alias_11\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$17\r\nattribute_alias_"
                "1\r\n$28\r\nattribute_alias_1_hash_value\r\n$10\r\nscore_as_"
                "1\r\n$16\r\n0.00999999977648\r\n$3\r\ndef\r\n*6\r\n$"
                "18\r\nattribute_alias_11\r\n$28\r\nattribute_alias_1_hash_"
                "value\r\n$17\r\nattribute_alias_1\r\n$28\r\nattribute_alias_1_"
                "hash_value\r\n$10\r\nscore_as_1\r\n$14\r\n0.019999999553\r\n",
            .expected_output_no_content =
                "*3\r\n:2\r\n$3\r\nabc\r\n$3\r\ndef\r\n",
        },
        {
            .test_name = "return_attributes_knn_score_alias",
            .input =
                {
                    .neighbors =
                        {{.external_id = "abc", .score = 0.00999999977648},
                         {.external_id = "def", .score = 0.019999999553}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 0, .number = 10},
                    .return_attributes = {{.identifier = "score_as_1",
                                           .alias = "dist"}},
                },
            .expected_output =
                "*5\r\n:2\r\n$3\r\nabc\r\n*2\r\n$4\r\ndist\r\n$"
                "16\r\n0.00999999977648\r\n$3\r\ndef\r\n*2\r\n$4\r\ndist\r\n$"
                "14\r\n0.019999999553\r\n",
            .expected_output_no_content =
                "*3\r\n:2\r\n$3\r\nabc\r\n$3\r\ndef\r\n",
        },
        {
            .test_name = "return_attributes_knn_default_score_alias_and_field",
            .input =
                {
                    .neighbors = {{.external_id = "abc",
                                   .score = 0.00999999977648}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "__v_score",
                    .limit = {.first_index = 0, .number = 10},
                    .return_attributes = {{.identifier = "__v_score",
                                           .alias = "dist"},
                                          {.identifier = "attribute_alias_1",
                                           .alias = "attr_alias"}},
                },
            .expected_output =
                "*3\r\n:1\r\n$3\r\nabc\r\n*4\r\n$4\r\ndist\r\n$"
                "16\r\n0.00999999977648\r\n$10\r\nattr_alias\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n",
            .expected_output_no_content = "*2\r\n:1\r\n$3\r\nabc\r\n",
        },
        {
            .test_name = "pagination_offset_exceeds_remaining",
            .input =
                {
                    .neighbors =
                        {{.external_id = "ext_1", .score = 0.00999999977648},
                         {.external_id = "ext_2", .score = 0.019999999553},
                         {.external_id = "ext_3", .score = 0.0299999993294}},
                    .attribute_alias = "attribute_alias_1",
                    .score_as = "score_as_1",
                    .limit = {.first_index = 1, .number = 5},
                },
            .expected_output =
                "*5\r\n:3\r\n$5\r\next_2\r\n*6\r\n$10\r\nscore_as_1\r\n$"
                "14\r\n0.019999999553\r\n$17\r\nattribute_alias_1\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n$5\r\next_3\r\n*6\r\n$10\r\nscore_as_1\r\n$"
                "15\r\n0.0299999993294\r\n$17\r\nattribute_alias_1\r\n$"
                "28\r\nattribute_alias_1_hash_value\r\n$6\r\nfield1\r\n$"
                "6\r\nvalue1\r\n",
            .expected_output_no_content =
                "*3\r\n:3\r\n$5\r\next_2\r\n$5\r\next_3\r\n",
        },
    }),
    [](const TestParamInfo<SendReplyTestCase> &info) {
      return info.param.test_name;
    });

// --- Vector Range SendReply Tests ---
// Tests for vector range query result serialization, including distance score
// reporting, NOCONTENT, RETURN, SORTBY, and LIMIT interactions.

struct VectorRangeSendReplyTestInput {
  std::deque<NeighborTest> neighbors;
  std::string vector_field_alias;
  std::optional<std::string> score_as;
  query::LimitParameter limit;
  std::vector<TestReturnAttribute> return_attributes;
  std::optional<query::SortByParameter> sortby;
};

struct VectorRangeSendReplyTestCase {
  std::string test_name;
  VectorRangeSendReplyTestInput input;
  absl::string_view expected_output;
  absl::string_view expected_output_no_content;
  std::set<std::string> open_key_exclude_ids;
};

class VectorRangeSendReplyTest
    : public ValkeySearchTestWithParam<VectorRangeSendReplyTestCase> {
 public:
  void DoTest(const VectorRangeSendReplyTestInput &input, bool no_content,
              const RespReply &expected_output,
              const std::set<std::string> &open_key_exclude_ids,
              vmsdk::ThreadPool *mutations_thread_pool);
};

void VectorRangeSendReplyTest::DoTest(
    const VectorRangeSendReplyTestInput &input, bool no_content,
    const RespReply &expected_output,
    const std::set<std::string> &open_key_exclude_ids,
    vmsdk::ThreadPool *mutations_thread_pool) {
  ValkeyModuleCtx fake_ctx;
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx, []() {}, mutations_thread_pool, false));

  EXPECT_CALL(*kMockValkeyModule,
              HashGet(An<ValkeyModuleKey *>(),
                      VALKEYMODULE_HASH_CFIELDS | VALKEYMODULE_HASH_EXISTS,
                      An<const char *>(), An<int *>(), An<void *>()))
      .WillRepeatedly([&](ValkeyModuleKey *module_key, int flags,
                          const char *field, int *exists,
                          void *terminating_null) {
        *exists = 1;
        return VALKEYMODULE_OK;
      });
  EXPECT_CALL(*kMockValkeyModule,
              ScanKey(An<ValkeyModuleKey *>(), An<ValkeyModuleScanCursor *>(),
                      An<ValkeyModuleScanKeyCB>(), An<void *>()))
      .WillRepeatedly([&](ValkeyModuleKey *key,
                          ValkeyModuleScanCursor *scan_cursor,
                          ValkeyModuleScanKeyCB fn, void *privdata) {
        ++scan_cursor->cursor;
        if ((scan_cursor->cursor % 3) == 0) {
          return 0;
        }
        if ((scan_cursor->cursor % 3) == 1) {
          static const absl::string_view field_str = "tag1";
          static const absl::string_view value_str = "val1";
          auto field_s = vmsdk::MakeUniqueValkeyString(field_str);
          auto value_s = vmsdk::MakeUniqueValkeyString(value_str);
          fn(key, field_s.get(), value_s.get(), privdata);
          return 1;
        }
        fn(key, nullptr, nullptr, privdata);
        return 1;
      });
  EXPECT_CALL(*kMockValkeyModule,
              OpenKey(&fake_ctx, An<ValkeyModuleString *>(), testing::_))
      .WillRepeatedly(TestValkeyModule_OpenKeyDefaultImpl);
  for (const auto &key : open_key_exclude_ids) {
    EXPECT_CALL(
        *kMockValkeyModule,
        OpenKey(&fake_ctx, vmsdk::ValkeyModuleStringValueEq(key), testing::_))
        .WillRepeatedly(testing::Return(nullptr));
  }
  EXPECT_CALL(*kMockValkeyModule, GetExpire(An<ValkeyModuleKey *>()))
      .WillRepeatedly(testing::Return(VALKEYMODULE_NO_EXPIRE));

  auto test_index_schema = CreateVectorHNSWSchema("index_schema_key", &fake_ctx,
                                                  mutations_thread_pool)
                               .value();

  std::vector<indexes::Neighbor> neighbors;
  for (const auto &neighbor : input.neighbors) {
    neighbors.push_back(ToIndexesNeighbor(neighbor));
    // NeighborTest::score is the VR distance here. Search() scores a VR query
    // like any non-vector query, so without a text/tag predicate its relevance
    // score is 0.
    neighbors.back().score = 0.0f;
  }

  // Create a VectorRangePredicate for test setup so GetVrScoreFieldName can
  // find it and serialization reads the single VR distance from
  // Neighbor::distance.
  auto vr_pred_owned = std::make_unique<query::VectorRangePredicate>(
      input.vector_field_alias, "vec_identifier", 1.0, "blob_param",
      input.score_as, std::nullopt);

  auto parameters = std::make_unique<SearchCommand>(0);
  parameters->timeout_ms = 10000;
  parameters->index_schema = test_index_schema;
  // attribute_alias is empty for non-vector (vector range) queries.
  parameters->attribute_alias = "";
  parameters->limit = input.limit;
  parameters->no_content = no_content;
  parameters->has_vector_range = true;
  parameters->filter_parse_results.root_predicate = std::move(vr_pred_owned);
  // Single-VR model: the VR distance is carried directly in Neighbor::distance
  // (already set via ToIndexesNeighbor), so no extra population is needed.
  for (const auto &return_attribute : input.return_attributes) {
    parameters->return_attributes.push_back(
        ToReturnAttribute(return_attribute));
  }
  if (input.sortby.has_value()) {
    parameters->sortby_parameter = input.sortby;
  }
  // Mirror ft_search_parser.cc: a bare FT.SEARCH asks for the whole record.
  parameters->all_content = !no_content && input.return_attributes.empty();

  auto neighbor_count = neighbors.size();
  query::SearchResult wrapper(neighbor_count, std::move(neighbors),
                              *parameters);
  parameters->SendReply(&fake_ctx, wrapper);
  EXPECT_EQ(ParseRespReply(fake_ctx.reply_capture.GetReply()), expected_output);
}

TEST_P(VectorRangeSendReplyTest, SendReply) {
  const VectorRangeSendReplyTestCase &test_case = GetParam();
  vmsdk::ThreadPool mutations_thread_pool("writer-thread-pool-", 5);
  for (bool use_thread_pool : {true, false}) {
    DoTest(test_case.input, false, ParseRespReply(test_case.expected_output),
           test_case.open_key_exclude_ids,
           use_thread_pool ? &mutations_thread_pool : nullptr);
    DoTest(test_case.input, true,
           ParseRespReply(test_case.expected_output_no_content),
           test_case.open_key_exclude_ids,
           use_thread_pool ? &mutations_thread_pool : nullptr);
  }
}

INSTANTIATE_TEST_SUITE_P(
    VectorRangeSendReplyTests, VectorRangeSendReplyTest,
    ValuesIn<VectorRangeSendReplyTestCase>({
        {
            // No $yield_distance_as: Redisearch parity means NO default
            // "__<field>_score" is emitted, so each result carries only its
            // stored attributes (tag1).
            .test_name = "no_default_distance_field_without_alias",
            .input =
                {
                    .neighbors = {{.external_id = "k1", .score = 0.1f},
                                  {.external_id = "k2", .score = 0.3f}},
                    .vector_field_alias = "myvec",
                    .score_as = std::nullopt,
                    .limit = {.first_index = 0, .number = 10},
                },
            .expected_output =
                "*5\r\n:2\r\n$2\r\nk1\r\n*2\r\n$4\r\ntag1\r\n$4\r\nval1\r\n"
                "$2\r\nk2\r\n*2\r\n$4\r\ntag1\r\n$4\r\nval1\r\n",
            .expected_output_no_content =
                "*3\r\n:2\r\n$2\r\nk1\r\n$2\r\nk2\r\n",
        },
        {
            // Test custom $yield_distance_as naming
            .test_name = "custom_score_as_name",
            .input =
                {
                    .neighbors = {{.external_id = "k1", .score = 0.25f}},
                    .vector_field_alias = "vec",
                    .score_as = "my_dist",
                    .limit = {.first_index = 0, .number = 10},
                },
            .expected_output = "*3\r\n:1\r\n$2\r\nk1\r\n*4\r\n$7\r\nmy_dist\r\n"
                               "$4\r\n0.25\r\n$4\r\ntag1\r\n$4\r\nval1\r\n",
            .expected_output_no_content = "*2\r\n:1\r\n$2\r\nk1\r\n",
        },
        {
            // NOCONTENT suppresses all fields and scores. Without an alias no
            // default distance field is emitted in the content reply either.
            .test_name = "nocontent_suppresses_scores",
            .input =
                {
                    .neighbors = {{.external_id = "a", .score = 0.1f},
                                  {.external_id = "b", .score = 0.2f},
                                  {.external_id = "c", .score = 0.3f}},
                    .vector_field_alias = "vec",
                    .score_as = std::nullopt,
                    .limit = {.first_index = 0, .number = 10},
                },
            .expected_output =
                "*7\r\n:3\r\n$1\r\na\r\n*2\r\n$4\r\ntag1\r\n$4\r\nval1\r\n"
                "$1\r\nb\r\n*2\r\n$4\r\ntag1\r\n$4\r\nval1\r\n"
                "$1\r\nc\r\n*2\r\n$4\r\ntag1\r\n$4\r\nval1\r\n",
            .expected_output_no_content =
                "*4\r\n:3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n",
        },
        {
            // Test LIMIT slicing after sort (no alias → no distance field)
            .test_name = "limit_slicing",
            .input =
                {
                    .neighbors = {{.external_id = "k1", .score = 0.1f},
                                  {.external_id = "k2", .score = 0.2f},
                                  {.external_id = "k3", .score = 0.3f}},
                    .vector_field_alias = "vec",
                    .score_as = std::nullopt,
                    .limit = {.first_index = 1, .number = 1},
                },
            .expected_output =
                "*3\r\n:3\r\n$2\r\nk2\r\n*2\r\n$4\r\ntag1\r\n$4\r\nval1\r\n",
            .expected_output_no_content = "*2\r\n:3\r\n$2\r\nk2\r\n",
        },
        {
            // Without SORTBY the LIMIT page comes from the default non-vector
            // order (score, then key), not distance order, matching Redis's
            // doc-id order. The distances are deliberately not in key order.
            .test_name = "default_order_is_key_order_not_distance",
            .input =
                {
                    .neighbors = {{.external_id = "k2", .score = 0.25f},
                                  {.external_id = "k3", .score = 0.5f},
                                  {.external_id = "k1", .score = 0.75f}},
                    .vector_field_alias = "vec",
                    .score_as = "d",
                    .limit = {.first_index = 0, .number = 2},
                },
            .expected_output =
                "*5\r\n:3\r\n$2\r\nk1\r\n*4\r\n$1\r\nd\r\n$4\r\n0.75\r\n"
                "$4\r\ntag1\r\n$4\r\nval1\r\n"
                "$2\r\nk2\r\n*4\r\n$1\r\nd\r\n$4\r\n0.25\r\n"
                "$4\r\ntag1\r\n$4\r\nval1\r\n",
            .expected_output_no_content =
                "*3\r\n:3\r\n$2\r\nk1\r\n$2\r\nk2\r\n",
        },
        {
            // SORTBY on the yielded distance breaks distance ties by key, so
            // the LIMIT page is deterministic (partial_sort is not stable).
            .test_name = "sortby_distance_ties_break_by_key",
            .input =
                {
                    .neighbors = {{.external_id = "k2", .score = 0.5f},
                                  {.external_id = "k1", .score = 0.5f},
                                  {.external_id = "k3", .score = 0.25f}},
                    .vector_field_alias = "vec",
                    .score_as = "d",
                    .limit = {.first_index = 0, .number = 2},
                    .sortby = query::SortByParameter{.field = "d"},
                },
            .expected_output =
                "*5\r\n:3\r\n$2\r\nk3\r\n*4\r\n$1\r\nd\r\n$4\r\n0.25\r\n"
                "$4\r\ntag1\r\n$4\r\nval1\r\n"
                "$2\r\nk1\r\n*4\r\n$1\r\nd\r\n$3\r\n0.5\r\n"
                "$4\r\ntag1\r\n$4\r\nval1\r\n",
            .expected_output_no_content =
                "*3\r\n:3\r\n$2\r\nk3\r\n$2\r\nk1\r\n",
        },
        {
            // Test LIMIT number=0 returns only count
            .test_name = "limit_zero",
            .input =
                {
                    .neighbors = {{.external_id = "k1", .score = 0.1f},
                                  {.external_id = "k2", .score = 0.2f}},
                    .vector_field_alias = "vec",
                    .score_as = std::nullopt,
                    .limit = {.first_index = 0, .number = 0},
                },
            .expected_output = "*1\r\n:2\r\n",
            .expected_output_no_content = "*1\r\n:2\r\n",
        },
        {
            // Test RETURN includes distance score plus specified fields
            .test_name = "return_with_score_field",
            .input =
                {
                    .neighbors = {{.external_id = "k1", .score = 0.5f}},
                    .vector_field_alias = "vec",
                    .score_as = "my_dist",
                    .limit = {.first_index = 0, .number = 10},
                    .return_attributes =
                        {{.identifier = "tag1", .alias = "tag1"},
                         {.identifier = "my_dist", .alias = "my_dist"}},
                },
            .expected_output = "*3\r\n:1\r\n$2\r\nk1\r\n*4\r\n$7\r\nmy_dist\r\n"
                               "$3\r\n0.5\r\n$4\r\ntag1\r\n$4\r\nval1\r\n",
            .expected_output_no_content = "*2\r\n:1\r\n$2\r\nk1\r\n",
        },
        {
            // Test RETURN without score field - score not included
            .test_name = "return_without_score_field",
            .input =
                {
                    .neighbors = {{.external_id = "k1", .score = 0.5f}},
                    .vector_field_alias = "vec",
                    .score_as = "my_dist",
                    .limit = {.first_index = 0, .number = 10},
                    .return_attributes = {{.identifier = "tag1",
                                           .alias = "tag1"}},
                },
            .expected_output = "*3\r\n:1\r\n$2\r\nk1\r\n*2\r\n$4\r\ntag1\r\n"
                               "$4\r\nval1\r\n",
            .expected_output_no_content = "*2\r\n:1\r\n$2\r\nk1\r\n",
        },
    }),
    [](const TestParamInfo<VectorRangeSendReplyTestCase> &info) {
      return info.param.test_name;
    });

// ---------------------------------------------------------------------------
// Note: multi-VR SerializeNonVectorNeighbors tests and the compound-OR VR
// sentinel tests were removed with the single-VR restriction (RC1). Multiple
// VECTOR_RANGE predicates are now rejected at parse time, and a single VR
// distance is carried in Neighbor::distance rather than a per-slot vr_scores
// vector, so those code paths and their sentinel handling no longer exist.
// Single-VR serialization is covered by VectorRangeSendReplyTest above.
// ---------------------------------------------------------------------------

// A hybrid text=>[KNN] query with WITHSCORES must still emit the relevance
// score under NOCONTENT (Redis drops attributes for NOCONTENT, not the
// WITHSCORES score). Exercises the SendReplyNoContent WITHSCORES path.
TEST_F(ValkeySearchTest, NoContentWithScoresEmitsScore) {
  auto parameters = std::make_unique<SearchCommand>(0);
  parameters->timeout_ms = 10000;
  parameters->attribute_alias = "vec";  // vector query (hybrid text=>[KNN])
  parameters->score_as = vmsdk::MakeUniqueValkeyString("score_as");
  parameters->k = 20;
  parameters->limit = {.first_index = 0, .number = 10};
  parameters->no_content = true;
  parameters->with_scores = true;
  // Mark the query as text-bearing so the relevance score is emitted.
  parameters->filter_parse_results.query_operations =
      QueryOperations::kContainsText;

  std::vector<indexes::Neighbor> neighbors;
  neighbors.push_back(ToIndexesNeighbor({.external_id = "abc", .score = 0.5f}));
  neighbors.push_back(
      ToIndexesNeighbor({.external_id = "def", .score = 0.25f}));
  auto neighbor_count = neighbors.size();
  query::SearchResult wrapper(neighbor_count, std::move(neighbors),
                              *parameters);
  parameters->SendReply(&fake_ctx_, wrapper);

  // Count header followed by (id, score) per neighbor.
  EXPECT_EQ(ParseRespReply(fake_ctx_.reply_capture.GetReply()),
            ParseRespReply("*5\r\n:2\r\n$3\r\nabc\r\n$3\r\n0.5\r\n$3\r\ndef\r\n"
                           "$4\r\n0.25\r\n"));
}

// WITHCURSOR replies [total, [row...], cursor_id]; FT.CURSOR READ then replies
// [n, row...] for the rows that remain.
TEST_F(ValkeySearchTest, WithCursorReply) {
  CursorTable::InitInstance(std::make_unique<CursorTable>(1, 0));
  auto parameters = std::make_unique<SearchCommand>(0);
  parameters->timeout_ms = 10000;
  parameters->attribute_alias = "vec";
  parameters->score_as = vmsdk::MakeUniqueValkeyString("score_as");
  parameters->k = 20;
  parameters->limit = {.first_index = 0, .number = 10};
  parameters->no_content = true;
  parameters->with_scores = true;
  parameters->filter_parse_results.query_operations =
      QueryOperations::kContainsText;
  parameters->cursor_options = CursorOptions{.count = 2};

  std::vector<indexes::Neighbor> neighbors;
  neighbors.push_back(ToIndexesNeighbor({.external_id = "abc", .score = 0.5f}));
  neighbors.push_back(
      ToIndexesNeighbor({.external_id = "def", .score = 0.25f}));
  neighbors.push_back(
      ToIndexesNeighbor({.external_id = "ghi", .score = 0.125f}));
  auto neighbor_count = neighbors.size();
  parameters->search_result =
      query::SearchResult(neighbor_count, std::move(neighbors), *parameters);
  auto *command = parameters.get();
  command->SendReply(&fake_ctx_, command->search_result);
  ASSERT_TRUE(command->adopted_by_cursor);
  parameters.release();  // Owned by the cursor table.

  auto &table = CursorTable::Instance();
  ASSERT_EQ(table.Size(), 1);
  uint64_t id = uint64_t{1} << 32 | 1;
  EXPECT_EQ(ParseRespReply(fake_ctx_.reply_capture.GetReply()),
            ParseRespReply(absl::StrCat(
                "*3\r\n:3\r\n*2\r\n*2\r\n$3\r\nabc\r\n$3\r\n0.5\r\n"
                "*2\r\n$3\r\ndef\r\n$4\r\n0.25\r\n:",
                id, "\r\n")));

  fake_ctx_.reply_capture.ClearReply();
  auto *cursor = table.Lookup(id);
  ASSERT_NE(cursor, nullptr);
  cursor->ReplyRows(&fake_ctx_, nullptr, 5);
  EXPECT_EQ(cursor->RemainingRows(), 0);
  EXPECT_EQ(ParseRespReply(fake_ctx_.reply_capture.GetReply()),
            ParseRespReply("*2\r\n:1\r\n*2\r\n$3\r\nghi\r\n$5\r\n0.125\r\n"));
  CursorTable::InitInstance(nullptr);
}

// A cursor holds the rows it has yet to return, and nothing more: the rows of
// each reply are released as they are read rather than at the end. The key of
// a released row is the last reference to its interned string, so the string
// pool is what the test watches.
TEST_F(ValkeySearchTest, WithCursorReleasesRowsAsTheyAreRead) {
  CursorTable::InitInstance(std::make_unique<CursorTable>(1, 0));
  auto parameters = std::make_unique<SearchCommand>(0);
  parameters->timeout_ms = 10000;
  parameters->limit = {.first_index = 1, .number = 3};
  parameters->no_content = true;
  parameters->cursor_options = CursorOptions{.count = 1};

  const size_t interned_before = StringInternStore::Instance().UniqueStrings();
  std::vector<indexes::Neighbor> neighbors;
  for (auto id : {"row0", "row1", "row2", "row3", "row4"}) {
    neighbors.push_back(ToIndexesNeighbor({.external_id = id, .score = 1.0f}));
  }
  auto neighbor_count = neighbors.size();
  EXPECT_EQ(StringInternStore::Instance().UniqueStrings(),
            interned_before + neighbor_count);
  parameters->search_result =
      query::SearchResult(neighbor_count, std::move(neighbors), *parameters);
  auto *command = parameters.get();
  command->SendReply(&fake_ctx_, command->search_result);
  ASSERT_TRUE(command->adopted_by_cursor);
  parameters.release();  // Owned by the cursor table.

  auto &table = CursorTable::Instance();
  auto *cursor = table.Lookup(uint64_t{1} << 32 | 1);
  ASSERT_NE(cursor, nullptr);
  // LIMIT 1 3 means rows 1..3 are the cursor's, and the first reply returned
  // one of them. The row it replied, the row LIMIT skipped and the row past
  // the window are all gone already.
  EXPECT_EQ(cursor->RemainingRows(), 2);
  EXPECT_EQ(StringInternStore::Instance().UniqueStrings(), interned_before + 2);

  fake_ctx_.reply_capture.ClearReply();
  cursor->ReplyRows(&fake_ctx_, nullptr, 1);
  EXPECT_EQ(cursor->RemainingRows(), 1);
  EXPECT_EQ(StringInternStore::Instance().UniqueStrings(), interned_before + 1);

  cursor->ReplyRows(&fake_ctx_, nullptr, 1);
  EXPECT_EQ(cursor->RemainingRows(), 0);
  EXPECT_EQ(StringInternStore::Instance().UniqueStrings(), interned_before);
  CursorTable::InitInstance(nullptr);
}

TEST_F(ValkeySearchTest, WithCursorNoResultsReply) {
  auto parameters = std::make_unique<SearchCommand>(0);
  parameters->limit = {.first_index = 0, .number = 0};
  parameters->no_content = true;
  parameters->cursor_options = CursorOptions{};
  parameters->search_result.total_count = 3;
  parameters->SendReply(&fake_ctx_, parameters->search_result);
  EXPECT_FALSE(parameters->adopted_by_cursor);
  EXPECT_EQ(ParseRespReply(fake_ctx_.reply_capture.GetReply()),
            ParseRespReply("*3\r\n:3\r\n*0\r\n:0\r\n"));
}

TEST_F(ValkeySearchTest, BackgroundReplyEligibility) {
  SearchCommand parameters(0);
  parameters.attribute_alias = "vec";
  parameters.k = 10;

  parameters.no_content = true;
  EXPECT_TRUE(parameters.CanGenerateReplyInBackground());

  parameters.cursor_options = CursorOptions{};
  EXPECT_FALSE(parameters.CanGenerateReplyInBackground());
  parameters.limit.number = 0;
  EXPECT_TRUE(parameters.CanGenerateReplyInBackground());
  parameters.cursor_options.reset();
  parameters.limit.number = 10;

  parameters.sortby_parameter = query::SortByParameter{.field = "sort_field"};
  EXPECT_FALSE(parameters.CanGenerateReplyInBackground());

  parameters.limit.number = 0;
  EXPECT_TRUE(parameters.CanGenerateReplyInBackground());
  EXPECT_EQ(parameters.GetContentProcessing(),
            query::ContentProcessing::kNoContent);
}

// A background reply that passed its dropped-index check must unblock its
// client before MarkAsDestructing() can complete.
TEST_F(ValkeySearchTest, BackgroundReplyCompletesBeforeDestruction) {
  auto index_schema = CreateVectorHNSWSchema("idx", &fake_ctx_).value();
  auto parameters = std::make_unique<SearchCommand>(0);
  parameters->index_schema = index_schema;
  parameters->no_content = true;
  parameters->timeout_ms = 10000;
  parameters->cancellation_token =
      cancel::Make(parameters->timeout_ms, nullptr);
  auto *blocked_client = (ValkeyModuleBlockedClient *)1;
  EXPECT_CALL(
      *kMockValkeyModule,
      BlockClient(testing::_, testing::_, testing::_, testing::_, testing::_))
      .WillOnce(testing::Return(blocked_client));
  parameters->blocked_client = vmsdk::BlockedClient(
      &fake_ctx_, async::Reply, async::Timeout, async::Free, 0);

  // The reply context is created after the check. Stall there so that
  // MarkAsDestructing() runs while the reader is between check and unblock.
  ValkeyModuleCtx background_ctx;
  absl::Notification checked;
  EXPECT_CALL(*kMockValkeyModule, GetThreadSafeContext(blocked_client))
      .WillOnce([&](ValkeyModuleBlockedClient *) {
        checked.Notify();
        absl::SleepFor(absl::Milliseconds(100));
        return &background_ctx;
      });
  std::atomic<bool> unblocked{false};
  void *private_data = nullptr;
  EXPECT_CALL(*kMockValkeyModule, UnblockClient(blocked_client, testing::_))
      .WillOnce([&](ValkeyModuleBlockedClient *, void *data) {
        private_data = data;
        unblocked = true;
        return VALKEYMODULE_OK;
      });

  std::thread reader([parameters = std::move(parameters)]() mutable {
    auto *command = parameters.get();
    command->QueryCompleteBackground(std::move(parameters));
  });
  checked.WaitForNotification();
  index_schema->MarkAsDestructing();
  EXPECT_TRUE(unblocked);
  reader.join();

  EXPECT_EQ(background_ctx.reply_capture.GetReply(), "*1\r\n:0\r\n");
  async::Free(&fake_ctx_, private_data);
}

// A background reply is counted by what it sent, even if the query's deadline
// passes before the main thread runs async::Reply.
TEST_F(ValkeySearchTest, BackgroundReplyMetricsIgnoreLaterCancellation) {
  auto index_schema = CreateVectorHNSWSchema("idx", &fake_ctx_).value();
  auto parameters = std::make_unique<SearchCommand>(0);
  parameters->index_schema = index_schema;
  parameters->no_content = true;
  parameters->enable_partial_results = false;
  parameters->timeout_ms = 10000;
  parameters->cancellation_token =
      cancel::Make(parameters->timeout_ms, nullptr);
  auto token = parameters->cancellation_token;
  auto *blocked_client = (ValkeyModuleBlockedClient *)1;
  EXPECT_CALL(
      *kMockValkeyModule,
      BlockClient(testing::_, testing::_, testing::_, testing::_, testing::_))
      .WillOnce(testing::Return(blocked_client));
  parameters->blocked_client = vmsdk::BlockedClient(
      &fake_ctx_, async::Reply, async::Timeout, async::Free, 0);
  ValkeyModuleCtx background_ctx;
  EXPECT_CALL(*kMockValkeyModule, GetThreadSafeContext(blocked_client))
      .WillOnce(testing::Return(&background_ctx));
  void *private_data = nullptr;
  EXPECT_CALL(*kMockValkeyModule, UnblockClient(blocked_client, testing::_))
      .WillOnce([&](ValkeyModuleBlockedClient *, void *data) {
        private_data = data;
        return VALKEYMODULE_OK;
      });

  std::thread reader([parameters = std::move(parameters)]() mutable {
    auto *command = parameters.get();
    command->QueryCompleteBackground(std::move(parameters));
  });
  reader.join();
  ASSERT_EQ(background_ctx.reply_capture.GetReply(), "*1\r\n:0\r\n");

  auto &stats = Metrics::GetStats();
  const uint64_t successful = stats.query_successful_requests_cnt;
  const uint64_t failed = stats.query_failed_requests_cnt;
  token->Cancel();
  EXPECT_CALL(*kMockValkeyModule, GetBlockedClientPrivateData(&fake_ctx_))
      .WillRepeatedly(testing::Return(private_data));
  async::Reply(&fake_ctx_, nullptr, 0);
  EXPECT_EQ(stats.query_successful_requests_cnt, successful + 1);
  EXPECT_EQ(stats.query_failed_requests_cnt, failed);
  async::Free(&fake_ctx_, private_data);
}

using ::testing::TestParamInfo;
using ::testing::ValuesIn;

struct FTSearchTestCase {
  std::string test_name;
  std::vector<std::string> argv;
  int expected_run_return;
};

class FTSearchTest : public ValkeySearchTestWithParam<
                         ::testing::tuple<bool, bool, FTSearchTestCase>> {
 public:
  void AddVectors(const std::vector<std::vector<float>> &vectors) {
    auto index_schema =
        SchemaManager::Instance().GetIndexSchema(db_num, index_name);
    VMSDK_EXPECT_OK(index_schema);
    auto index = index_schema.value()->GetIndex("vector");
    VMSDK_EXPECT_OK(index);
    for (size_t i = 0; i < vectors.size(); ++i) {
      auto key = std::to_string(i);
      std::string vector = std::string((char *)vectors[i].data(),
                                       vectors[i].size() * sizeof(float));
      auto interned_key = StringInternStore::Intern(key);
      index_schema.value()->SetDbMutationSequenceNumber(interned_key, i);
      index_schema.value()->SetIndexMutationSequenceNumber(interned_key, i);
      auto *vector_base =
          dynamic_cast<indexes::VectorBase *>(index.value().get());
      VMSDK_EXPECT_OK(
          testing_infra::AddVectorRecord(*vector_base, interned_key, vector));
    }
  }
  const std::string index_name = "my_index";
  int dimensions = 100;
  int db_num = 0;
};

std::string GetNodeId(int i) {
  return {VALKEYMODULE_NODE_ID_LEN, static_cast<char>('a' + i)};
}

TEST_P(FTSearchTest, FTSearchTests) {
  auto &params = GetParam();
  bool use_thread_pool = std::get<1>(params);
  if (use_thread_pool) {
    InitThreadPools(5, std::nullopt, 1);
  }
  bool use_fanout = std::get<0>(params);
  if (use_fanout) {
    if (!use_thread_pool) {
      // Only test fanout with thread pool.
      return;
    }
    auto mock_client_pool = std::make_unique<coordinator::MockClientPool>();
    auto mock_client_pool_raw = mock_client_pool.get();
    ValkeySearch::Instance().SetCoordinatorClientPool(
        std::move(mock_client_pool));
    auto mock_server = std::make_unique<coordinator::MockServer>();
    ValkeySearch::Instance().SetCoordinatorServer(std::move(mock_server));
    std::vector<std::string> node_ids = {GetNodeId(0), GetNodeId(1),
                                         GetNodeId(2)};
    EXPECT_CALL(*kMockValkeyModule,
                GetClusterNodesList(testing::_, testing::An<size_t *>()))
        .WillRepeatedly([node_ids](ValkeyModuleCtx *ctx, size_t *numnodes) {
          *numnodes = node_ids.size();
          char **res = new char *[3];
          res[0] = new char[VALKEYMODULE_NODE_ID_LEN];
          res[1] = new char[VALKEYMODULE_NODE_ID_LEN];
          res[2] = new char[VALKEYMODULE_NODE_ID_LEN];
          memcpy(res[0], node_ids[0].c_str(), VALKEYMODULE_NODE_ID_LEN);
          memcpy(res[1], node_ids[1].c_str(), VALKEYMODULE_NODE_ID_LEN);
          memcpy(res[2], node_ids[2].c_str(), VALKEYMODULE_NODE_ID_LEN);
          return res;
        });
    EXPECT_CALL(*kMockValkeyModule, FreeClusterNodesList(testing::_))
        .WillRepeatedly([](char **ids) {
          delete[] ids[0];
          delete[] ids[1];
          delete[] ids[2];
          delete[] ids;
        });
    for (size_t i = 0; i < node_ids.size(); ++i) {
      const auto &node_id = node_ids[i];
      EXPECT_CALL(
          *kMockValkeyModule,
          GetClusterNodeInfo(testing::_, testing::StrEq(node_id), testing::_,
                             testing::_, testing::_, testing::_))
          .WillRepeatedly([i](ValkeyModuleCtx *ctx, const char *node_id,
                              char *ip, char *master_id, int *port,
                              int *flags) {
            memcpy(ip, "127.0.0.1", 9);
            *port = i;
            if (i == 0) {
              *flags = VALKEYMODULE_NODE_MYSELF;
            } else {
              *flags = VALKEYMODULE_NODE_MASTER;
            }
            return VALKEYMODULE_OK;
          });
      if (i != 0) {
        auto mock_client = std::make_shared<coordinator::MockClient>();
        auto coord_port = coordinator::GetCoordinatorPort(i);
        EXPECT_CALL(
            *mock_client_pool_raw,
            GetClient(testing::StrEq(absl::StrCat("127.0.0.1:", coord_port))))
            .WillRepeatedly(testing::Return(mock_client));
        EXPECT_CALL(*mock_client, SearchIndexPartition(testing::_, testing::_))
            .WillRepeatedly(
                [&](std::unique_ptr<coordinator::SearchIndexPartitionRequest>
                        request,
                    coordinator::SearchIndexPartitionCallback done) {
                  // For this test, we just have the remote nodes return
                  // nothing.
                  coordinator::SearchIndexPartitionResponse response;
                  done(grpc::Status::OK, response);
                });
      }
    }
  }
  const FTSearchTestCase &test_case = std::get<2>(params);
  EXPECT_CALL(*kMockValkeyModule,
              HashGet(An<ValkeyModuleKey *>(), VALKEYMODULE_HASH_EXISTS,
                      An<const char *>(), An<int *>(), An<void *>()))
      .WillRepeatedly([&](ValkeyModuleKey *module_key, int flags,
                          const char *field, int *exists,
                          void *terminating_null) {
        *exists = 1;
        return VALKEYMODULE_OK;
      });
  EXPECT_CALL(*kMockValkeyModule,
              OpenKey(VectorRegistry::Instance().GetCtx(),
                      An<ValkeyModuleString *>(), testing::_))
      .WillRepeatedly(TestValkeyModule_OpenKeyDefaultImpl);
  EXPECT_CALL(*kMockValkeyModule,
              OpenKey(&fake_ctx_, An<ValkeyModuleString *>(), testing::_))
      .WillRepeatedly(TestValkeyModule_OpenKeyDefaultImpl);
  auto index_schema = CreateVectorHNSWSchema(index_name, &fake_ctx_).value();
  EXPECT_CALL(*index_schema, GetIdentifier(::testing::_))
      .Times(::testing::AnyNumber());
  auto vectors = DeterministicallyGenerateVectors(100, dimensions, 10.0);
  AddVectors(vectors);

  // Capture initial metrics before starting searches
  auto &stats = Metrics::GetStats();
  auto &mrmw_stats = vmsdk::GetGlobalTimeSlicedMRMWStats();
  uint64_t initial_queries = stats.time_slice_queries;
  uint64_t initial_read_periods = mrmw_stats.read_periods;
  uint64_t initial_read_time = mrmw_stats.read_time_microseconds;

  // When using thread pool, override EventLoopAddOneShot to capture callbacks
  // so they can be drained on the main (test) thread, simulating the real
  // Valkey event loop behavior. This is needed because SearchAsync dispatches
  // content resolution via RunByMain, which must execute on the main thread.
  std::mutex cb_mutex;
  std::vector<std::pair<ValkeyModuleEventLoopOneShotFunc, void *>>
      pending_oneshot_callbacks;
  if (use_thread_pool) {
    EXPECT_CALL(*kMockValkeyModule, EventLoopAddOneShot(testing::_, testing::_))
        .WillRepeatedly(
            [&](ValkeyModuleEventLoopOneShotFunc fn, void *data) -> int {
              std::lock_guard<std::mutex> lock(cb_mutex);
              pending_oneshot_callbacks.push_back({fn, data});
              return 0;
            });
    // ResolveContent creates a thread-safe context for content resolution.
    // Return fake_ctx_ so that OpenKey calls match existing test expectations.
    EXPECT_CALL(*kMockValkeyModule, GetThreadSafeContext(testing::_))
        .WillRepeatedly(testing::Return(&fake_ctx_));
  }

  RE2 reply_regex(R"(\*3\r\n:1\r\n\+\d+\r\n\*2\r\n\+score\r\n\+.*\r\n)");
  uint64_t i = 0;
  for (auto &vector : vectors) {
    ++i;
    std::vector<ValkeyModuleString *> cmd_argv;
    std::transform(
        test_case.argv.begin(), test_case.argv.end(),
        std::back_inserter(cmd_argv), [&](std::string val) {
          if (val == "$index_name") {
            return ValkeyModule_CreateString(&fake_ctx_, index_name.data(),
                                             index_name.size());
          }
          if (val == "$embedding") {
            return ValkeyModule_CreateString(&fake_ctx_, (char *)vector.data(),
                                             vector.size() * sizeof(float));
          }
          return ValkeyModule_CreateString(&fake_ctx_, val.data(), val.size());
        });
    absl::Notification search_done;
    void *private_data_external = nullptr;
    if (use_thread_pool) {
      EXPECT_CALL(*kMockValkeyModule,
                  BlockClient(testing::_, testing::_, testing::_, testing::_,
                              testing::_))
          .WillOnce(testing::Return((ValkeyModuleBlockedClient *)i));
      EXPECT_CALL(*kMockValkeyModule,
                  UnblockClient((ValkeyModuleBlockedClient *)i, testing::_))
          .WillOnce([&](ValkeyModuleBlockedClient *client, void *private_data) {
            private_data_external = private_data;
            search_done.Notify();
            return VALKEYMODULE_OK;
          });
    }
    EXPECT_EQ(vmsdk::CreateCommand<FTSearchCmd>(&fake_ctx_, cmd_argv.data(),
                                                cmd_argv.size()),
              test_case.expected_run_return);
    if (use_thread_pool) {
      fake_ctx_.reply_capture.ClearReply();
      // Drain deferred EventLoopAddOneShot callbacks on the main (test) thread.
      // This simulates the Valkey event loop running RunByMain callbacks
      // (e.g., ResolveContent for content resolution after search completes).
      while (!search_done.HasBeenNotified()) {
        std::vector<std::pair<ValkeyModuleEventLoopOneShotFunc, void *>> to_run;
        {
          std::lock_guard<std::mutex> lock(cb_mutex);
          to_run.swap(pending_oneshot_callbacks);
        }
        for (auto &[fn, data] : to_run) {
          fn(data);
        }
        if (!search_done.HasBeenNotified() && to_run.empty()) {
          std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
      }
      EXPECT_CALL(*kMockValkeyModule, GetBlockedClientPrivateData(&fake_ctx_))
          .WillRepeatedly([&] { return private_data_external; });
      async::Reply(&fake_ctx_, nullptr, 0);
      async::Free(&fake_ctx_, private_data_external);
    }
    // std::cout << "reply: " << fake_ctx_.reply_capture.GetReply() << "\n";
    //  EXPECT_TRUE(
    //      RE2::FullMatch(fake_ctx_.reply_capture.GetReply(), reply_regex));
    fake_ctx_.reply_capture.ClearReply();
    for (auto cmd_arg : cmd_argv) {
      TestValkeyModule_FreeString(&fake_ctx_, cmd_arg);
    }
  }

  // Verify that metrics were incremented correctly
  EXPECT_EQ(stats.time_slice_queries, initial_queries + vectors.size());
  EXPECT_GT(mrmw_stats.read_periods, initial_read_periods);
  EXPECT_GT(mrmw_stats.read_time_microseconds, initial_read_time);
}

INSTANTIATE_TEST_SUITE_P(
    FTSearchTests, FTSearchTest,
    testing::Combine(testing::Bool(), testing::Bool(),
                     ValuesIn<FTSearchTestCase>({
                         {
                             .test_name = "happy_path",
                             .argv =
                                 {
                                     "FT.SEARCH",
                                     "my_index",
                                     "*=>[KNN 1 @vector $query_vector "
                                     "EF_RUNTIME 100 AS score]",
                                     "params",
                                     "2",
                                     "query_vector",
                                     "$embedding",
                                     "DIALECT",
                                     "2",
                                 },
                             .expected_run_return = VALKEYMODULE_OK,
                         },
                         {
                             .test_name = "sortby_test",
                             .argv =
                                 {
                                     "FT.SEARCH",
                                     "$index_name",
                                     "*=>[KNN 5 @vector $embedding AS score]",
                                     "PARAMS",
                                     "2",
                                     "embedding",
                                     "$embedding",
                                     "SORTBY",
                                     "vector",
                                     "DESC",
                                     "DIALECT",
                                     "2",
                                 },
                             .expected_run_return = VALKEYMODULE_OK,
                         },
                     })),
    [](const TestParamInfo<::testing::tuple<bool, bool, FTSearchTestCase>>
           &info) {
      return std::get<2>(info.param).test_name + "_" +
             (std::get<1>(info.param) ? "WithThreadPool"
                                      : "WithoutThreadPool") +
             "_" + (std::get<0>(info.param) ? "WithFanout" : "WithoutFanout");
    });

// Struct to hold parameters for max limit tests
struct MaxLimitTestCase {
  std::string test_name;
  std::function<absl::Status()> set_limit_func;
  std::function<absl::Status()> reset_limit_func;
  std::vector<std::string> valid_argv;
  std::vector<std::string> exceed_argv;
  std::string expected_error_message;
};

class FTSearchMaxLimitTest
    : public ValkeySearchTestWithParam<MaxLimitTestCase> {
 public:
  void AddVectors(const std::vector<std::vector<float>> &vectors) {
    auto index_schema =
        SchemaManager::Instance().GetIndexSchema(db_num, index_name);
    VMSDK_EXPECT_OK(index_schema);
    auto index = index_schema.value()->GetIndex("vector");
    VMSDK_EXPECT_OK(index);
    for (size_t i = 0; i < vectors.size(); ++i) {
      auto key = std::to_string(i);
      std::string vector = std::string((char *)vectors[i].data(),
                                       vectors[i].size() * sizeof(float));
      auto interned_key = StringInternStore::Intern(key);

      auto *vector_base =
          dynamic_cast<indexes::VectorBase *>(index.value().get());
      VMSDK_EXPECT_OK(
          testing_infra::AddVectorRecord(*vector_base, interned_key, vector));
    }
  }

 protected:
  std::shared_ptr<IndexSchema> index_schema_;
  std::vector<std::vector<float>> vectors_;
  const std::string index_name = "my_index";
  int dimensions = 100;
  int db_num = 0;
};

TEST_P(FTSearchMaxLimitTest, FTSearchMaxLimitTest) {
  const MaxLimitTestCase &test_case = GetParam();

  // Set the limit to the specified value for this test
  VMSDK_EXPECT_OK(test_case.set_limit_func());

  auto index_schema = CreateVectorHNSWSchema(index_name, &fake_ctx_).value();
  auto vectors = DeterministicallyGenerateVectors(1, dimensions, 10.0);
  AddVectors(vectors);
  uint64_t i = 0;
  for (auto &vector : vectors) {
    ++i;
    std::vector<ValkeyModuleString *> cmd_argv;
    std::transform(
        test_case.exceed_argv.begin(), test_case.exceed_argv.end(),
        std::back_inserter(cmd_argv), [&](std::string val) {
          if (val == "$index_name") {
            return ValkeyModule_CreateString(&fake_ctx_, index_name.data(),
                                             index_name.size());
          }
          if (val == "$embedding") {
            return ValkeyModule_CreateString(&fake_ctx_, (char *)vector.data(),
                                             vector.size() * sizeof(float));
          }
          return ValkeyModule_CreateString(&fake_ctx_, val.data(), val.size());
        });
    EXPECT_EQ(vmsdk::CreateCommand<FTSearchCmd>(&fake_ctx_, cmd_argv.data(),
                                                cmd_argv.size()),
              0);

    EXPECT_EQ(fake_ctx_.reply_capture.GetReply(),
              test_case.expected_error_message);

    VMSDK_EXPECT_OK(test_case.reset_limit_func());

    for (auto cmd_arg : cmd_argv) {
      TestValkeyModule_FreeString(&fake_ctx_, cmd_arg);
    }
  }
}

INSTANTIATE_TEST_SUITE_P(
    FTSearchMaxLimitTests, FTSearchMaxLimitTest,
    ValuesIn<MaxLimitTestCase>({
        {
            .test_name = "MaxKnnLimit",
            .set_limit_func = []() { return options::GetMaxKnn().SetValue(5); },
            .reset_limit_func =
                []() { return options::GetMaxKnn().SetValue(1000); },
            .valid_argv = {"FT.SEARCH", "my_index",
                           "*=>[KNN 5 @vector $query_vector AS score]",
                           "params", "2", "query_vector", "$embedding",
                           "DIALECT", "2"},
            .exceed_argv = {"FT.SEARCH", "my_index",
                            "*=>[KNN 6 @vector $query_vector AS score]",
                            "params", "2", "query_vector", "$embedding",
                            "DIALECT", "2"},
            .expected_error_message =
                "-Invalid range: Value above maximum; KNN parameter "
                "must be a positive integer greater than 0 and cannot exceed "
                "5.\r\n",
        },
        {
            .test_name = "MaxEfRuntimeLimit",
            .set_limit_func =
                []() { return options::GetMaxEfRuntime().SetValue(5); },
            .reset_limit_func =
                []() { return options::GetMaxEfRuntime().SetValue(100); },
            .valid_argv =
                {"FT.SEARCH", "my_index",
                 "*=>[KNN 3 @vector $query_vector EF_RUNTIME 5 AS score]",
                 "params", "2", "query_vector", "$embedding", "DIALECT", "2"},
            .exceed_argv =
                {"FT.SEARCH", "my_index",
                 "*=>[KNN 3 @vector $query_vector EF_RUNTIME 6 AS score]",
                 "params", "2", "query_vector", "$embedding", "DIALECT", "2"},
            .expected_error_message =
                "-Invalid range: Value above maximum; `EF_RUNTIME` must "
                "be a positive integer greater than 0 and cannot exceed 5.\r\n",
        },
    }),
    [](const TestParamInfo<MaxLimitTestCase> &info) {
      return info.param.test_name;
    });

}  // namespace

namespace {

std::vector<indexes::Neighbor> MakeNeighbors(
    const std::vector<std::string> &keys) {
  std::vector<indexes::Neighbor> neighbors;
  neighbors.reserve(keys.size());
  for (const auto &key : keys) {
    neighbors.emplace_back(StringInternStore::Intern(key), 0.0f);
  }
  return neighbors;
}

std::vector<std::string> NeighborKeys(
    const std::vector<indexes::Neighbor> &neighbors) {
  std::vector<std::string> keys;
  keys.reserve(neighbors.size());
  for (const auto &n : neighbors) {
    keys.push_back(std::string(n.external_id->Str()));
  }
  return keys;
}

// Verifies intersection semantics and count accuracy across representative
// cases: all match, no match, partial overlap, empty neighbors, special chars.
TEST(ApplyInkeysFilterTest, IntersectionAndCount) {
  const std::vector<
      std::pair<std::vector<std::string>, std::vector<std::string>>>
      cases = {
          {{"a", "b", "c"}, {"a", "b", "c"}},
          {{"x", "y", "z"}, {"a", "b"}},
          {{"a", "b", "c", "d"}, {"b", "d"}},
          {{}, {"a", "b"}},
          {{"only"}, {"only"}},
          {{"key:1", "key:2", "key:3"}, {"key:1", "key:3"}},
      };

  for (const auto &[neighbor_keys, inkeys_vec] : cases) {
    SCOPED_TRACE("neighbors=" + std::to_string(neighbor_keys.size()) +
                 " inkeys=" + std::to_string(inkeys_vec.size()));

    absl::flat_hash_set<std::string> inkeys(inkeys_vec.begin(),
                                            inkeys_vec.end());
    absl::flat_hash_set<std::string> expected;
    for (const auto &k : neighbor_keys) {
      if (inkeys.contains(k)) {
        expected.insert(k);
      }
    }

    query::SearchResult result;
    result.neighbors = MakeNeighbors(neighbor_keys);
    result.total_count = result.neighbors.size();
    ApplyInkeysFilter(result, inkeys);

    EXPECT_EQ(result.neighbors.size(), expected.size());
    EXPECT_EQ(result.total_count, result.neighbors.size());
    for (const auto &n : result.neighbors) {
      EXPECT_TRUE(inkeys.contains(n.external_id->Str()));
    }
  }
}

// Empty inkeys drops everything; total_count saturates at zero when
// underflow would occur.
TEST(ApplyInkeysFilterTest, EdgeCases) {
  // Empty inkeys — all neighbors removed (INKEYS 0 semantics)
  {
    query::SearchResult result;
    result.neighbors = MakeNeighbors({"a", "b", "c"});
    result.total_count = result.neighbors.size();
    absl::flat_hash_set<std::string> empty_inkeys;
    ApplyInkeysFilter(result, empty_inkeys);
    EXPECT_TRUE(result.neighbors.empty());
    EXPECT_EQ(result.total_count, 0u);
  }
  // total_count smaller than removed count — saturates at 0
  {
    query::SearchResult result;
    result.neighbors = MakeNeighbors({"x", "y"});
    result.total_count = 1;
    absl::flat_hash_set<std::string> inkeys = {"a"};
    ApplyInkeysFilter(result, inkeys);
    EXPECT_TRUE(result.neighbors.empty());
    EXPECT_EQ(result.total_count, 0u);
  }
}

}  // namespace

}  // namespace valkey_search
