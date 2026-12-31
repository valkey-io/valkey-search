/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include <algorithm>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "gmock/gmock.h"
#include "google/protobuf/text_format.h"
#include "grpcpp/support/status.h"
#include "gtest/gtest.h"
#include "src/commands/commands.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/coordinator/metadata_manager.h"
#include "src/coordinator/server.h"
#include "src/schema_manager.h"
#include "src/valkey_search_options.h"
#include "src/version.h"
#include "testing/common.h"
#include "testing/coordinator/common.h"
#include "vmsdk/src/testing_infra/module.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

namespace {

using ::testing::TestParamInfo;
using ::testing::ValuesIn;
using AliasPairs = std::vector<std::pair<std::string, std::string>>;

// Index schema proto text used across all test cases.
constexpr absl::string_view kTestIndexSchemaPbtxt = R"(
  name: "test_idx"
  db_num: 0
  subscribed_key_prefixes: "prefix_1"
  attribute_data_type: ATTRIBUTE_DATA_TYPE_HASH
  attributes: {
    alias: "test_attribute_1"
    identifier: "test_identifier_1"
    index: {
      vector_index: {
        dimension_count: 10
        normalize: true
        distance_metric: DISTANCE_METRIC_COSINE
        vector_data_type: VECTOR_DATA_TYPE_FLOAT32
        initial_cap: 100
        hnsw_algorithm {
          m: 240
          ef_construction: 400
          ef_runtime: 30
        }
      }
    }
  }
)";

// Second index proto used in collision tests.
constexpr absl::string_view kSecondIndexSchemaPbtxt = R"(
  name: "test_idx2"
  db_num: 0
  subscribed_key_prefixes: "prefix_2"
  attribute_data_type: ATTRIBUTE_DATA_TYPE_HASH
  attributes: {
    alias: "test_attribute_2"
    identifier: "test_identifier_2"
    index: {
      vector_index: {
        dimension_count: 10
        normalize: true
        distance_metric: DISTANCE_METRIC_COSINE
        vector_data_type: VECTOR_DATA_TYPE_FLOAT32
        initial_cap: 100
        hnsw_algorithm {
          m: 240
          ef_construction: 400
          ef_runtime: 30
        }
      }
    }
  }
)";

struct FTAliasAddTestCase {
  std::string test_name;
  std::vector<std::string> argv;
  // If set, create this index before running the command.
  std::optional<std::string> index_schema_pbtxt;
  // If set, add this alias before running the command (to test duplicate).
  std::optional<std::string> pre_existing_alias;
  std::optional<std::string> second_index_pbtxt;
  absl::StatusCode return_code;
  // If set, the alias map after the command.
  std::optional<AliasPairs> aliases;
  // If set, the index the command's alias name resolves to afterwards.
  std::optional<std::string> resolves_to;
};

class FTAliasAddTest : public ValkeySearchTestWithParam<FTAliasAddTestCase> {};

TEST_P(FTAliasAddTest, FTAliasAddTests) {
  const FTAliasAddTestCase& test_case = GetParam();

  vmsdk::ThreadPool mutations_thread_pool("writer-thread-pool-", 5);
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, &mutations_thread_pool, false));

  if (test_case.index_schema_pbtxt.has_value()) {
    data_model::IndexSchema index_schema_proto;
    ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
        test_case.index_schema_pbtxt.value(), &index_schema_proto));
    VMSDK_EXPECT_OK(SchemaManager::Instance().CreateIndexSchema(
        &fake_ctx_, index_schema_proto));
  }
  if (test_case.second_index_pbtxt.has_value()) {
    data_model::IndexSchema second_proto;
    ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
        test_case.second_index_pbtxt.value(), &second_proto));
    VMSDK_EXPECT_OK(
        SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, second_proto));
  }

  // Pre-add an alias if needed (e.g. to test duplicate rejection).
  if (test_case.pre_existing_alias.has_value()) {
    VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(
        0, test_case.pre_existing_alias.value(), "test_idx"));
  }

  std::vector<ValkeyModuleString*> cmd_argv;
  std::transform(test_case.argv.begin(), test_case.argv.end(),
                 std::back_inserter(cmd_argv), [this](const std::string& val) {
                   return TestValkeyModule_CreateStringPrintf(

                       &fake_ctx_, "%s", val.data());
                 });

  EXPECT_EQ(FTAliasAddCmd(&fake_ctx_, cmd_argv.data(), cmd_argv.size()).code(),
            test_case.return_code);
  if (test_case.aliases.has_value()) {
    EXPECT_EQ(SchemaManager::Instance().GetAllAliases(0), *test_case.aliases);
  }
  if (test_case.resolves_to.has_value()) {
    auto resolved =
        SchemaManager::Instance().GetIndexSchema(0, test_case.argv[1]);
    VMSDK_EXPECT_OK(resolved);
    EXPECT_EQ(resolved.value()->GetName(), *test_case.resolves_to);
  }

  for (auto* arg : cmd_argv) {
    TestValkeyModule_FreeString(&fake_ctx_, arg);
  }
}

INSTANTIATE_TEST_SUITE_P(
    FTAliasAddTests, FTAliasAddTest,
    ValuesIn<FTAliasAddTestCase>({
        {
            .test_name = "happy_path",
            .argv = {"FT.ALIASADD", "my_alias", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = std::nullopt,
            .return_code = absl::StatusCode::kOk,
        },
        {
            .test_name = "duplicate_alias",
            .argv = {"FT.ALIASADD", "my_alias", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = "my_alias",
            .return_code = absl::StatusCode::kAlreadyExists,
        },
        {
            .test_name = "non_existent_index",
            .argv = {"FT.ALIASADD", "my_alias", "no_such_index"},
            .index_schema_pbtxt = std::nullopt,
            .pre_existing_alias = std::nullopt,
            .return_code = absl::StatusCode::kNotFound,
        },
        {
            .test_name = "alias_to_alias",
            .argv = {"FT.ALIASADD", "alias2", "my_alias"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = "my_alias",
            .return_code = absl::StatusCode::kInvalidArgument,
        },
        {
            // alias == index_name is allowed. Real index lookup takes
            // precedence over alias resolution, so the alias is inert
            // but still recorded in the alias map.
            .test_name = "alias_same_as_index_name",
            .argv = {"FT.ALIASADD", "test_idx", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = std::nullopt,
            .return_code = absl::StatusCode::kOk,
            .aliases = AliasPairs{{"test_idx", "test_idx"}},
            .resolves_to = "test_idx",
        },
        {
            .test_name = "alias_matching_other_index",
            .argv = {"FT.ALIASADD", "test_idx2", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = std::nullopt,
            .second_index_pbtxt = std::string(kSecondIndexSchemaPbtxt),
            .return_code = absl::StatusCode::kOk,
            .aliases = AliasPairs{{"test_idx2", "test_idx"}},
            .resolves_to = "test_idx2",
        },
        {
            .test_name = "empty_alias_name",
            .argv = {"FT.ALIASADD", "", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = std::nullopt,
            .return_code = absl::StatusCode::kInvalidArgument,
        },

    }),
    [](const TestParamInfo<FTAliasAddTestCase>& info) {
      return info.param.test_name;
    });

struct FTAliasDelTestCase {
  std::string test_name;
  std::vector<std::string> argv;
  std::optional<std::string> index_schema_pbtxt;
  std::optional<std::string> pre_existing_alias;
  absl::StatusCode return_code;
};

class FTAliasDelTest : public ValkeySearchTestWithParam<FTAliasDelTestCase> {};

TEST_P(FTAliasDelTest, FTAliasDelTests) {
  const FTAliasDelTestCase& test_case = GetParam();

  vmsdk::ThreadPool mutations_thread_pool("writer-thread-pool-", 5);
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, &mutations_thread_pool, false));

  if (test_case.index_schema_pbtxt.has_value()) {
    data_model::IndexSchema index_schema_proto;
    ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
        test_case.index_schema_pbtxt.value(), &index_schema_proto));
    VMSDK_EXPECT_OK(SchemaManager::Instance().CreateIndexSchema(
        &fake_ctx_, index_schema_proto));
  }

  if (test_case.pre_existing_alias.has_value()) {
    VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(
        0, test_case.pre_existing_alias.value(), "test_idx"));
  }

  std::vector<ValkeyModuleString*> cmd_argv;
  std::transform(test_case.argv.begin(), test_case.argv.end(),
                 std::back_inserter(cmd_argv), [this](const std::string& val) {
                   return TestValkeyModule_CreateStringPrintf(&fake_ctx_, "%s",
                                                              val.data());
                 });

  EXPECT_EQ(FTAliasDelCmd(&fake_ctx_, cmd_argv.data(), cmd_argv.size()).code(),
            test_case.return_code);

  // After successful delete: alias must be gone, underlying index must remain.
  if (test_case.return_code == absl::StatusCode::kOk &&
      test_case.index_schema_pbtxt.has_value()) {
    VMSDK_EXPECT_OK(SchemaManager::Instance().GetIndexSchema(0, "test_idx"));
    // The alias itself must no longer resolve.
    EXPECT_EQ(
        SchemaManager::Instance().GetIndexSchema(0, "my_alias").status().code(),
        absl::StatusCode::kNotFound);
  }

  for (auto* arg : cmd_argv) {
    TestValkeyModule_FreeString(&fake_ctx_, arg);
  }
}

INSTANTIATE_TEST_SUITE_P(
    FTAliasDelTests, FTAliasDelTest,
    ValuesIn<FTAliasDelTestCase>({
        {
            .test_name = "happy_path",
            .argv = {"FT.ALIASDEL", "my_alias"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = "my_alias",
            .return_code = absl::StatusCode::kOk,
        },
        {
            .test_name = "non_existent_alias",
            .argv = {"FT.ALIASDEL", "no_such_alias"},
            .index_schema_pbtxt = std::nullopt,
            .pre_existing_alias = std::nullopt,
            .return_code = absl::StatusCode::kNotFound,
        },
        {
            .test_name = "empty_alias_name",
            .argv = {"FT.ALIASDEL", ""},
            .index_schema_pbtxt = std::nullopt,
            .pre_existing_alias = std::nullopt,
            .return_code = absl::StatusCode::kInvalidArgument,
        },
    }),
    [](const TestParamInfo<FTAliasDelTestCase>& info) {
      return info.param.test_name;
    });

struct FTAliasUpdateTestCase {
  std::string test_name;
  std::vector<std::string> argv;
  std::optional<std::string> index_schema_pbtxt;
  // Alias to pre-add before running the command.
  std::optional<std::string> pre_existing_alias;
  // Second index proto to create (for update-to-new-index tests).
  std::optional<std::string> second_index_pbtxt;
  absl::StatusCode return_code;
  // If set, the alias map after the command.
  std::optional<AliasPairs> aliases;
  // If set, the index the command's alias name resolves to afterwards.
  std::optional<std::string> resolves_to;
};

class FTAliasUpdateTest
    : public ValkeySearchTestWithParam<FTAliasUpdateTestCase> {};

TEST_P(FTAliasUpdateTest, FTAliasUpdateTests) {
  const FTAliasUpdateTestCase& test_case = GetParam();

  vmsdk::ThreadPool mutations_thread_pool("writer-thread-pool-", 5);
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, &mutations_thread_pool, false));

  if (test_case.index_schema_pbtxt.has_value()) {
    data_model::IndexSchema index_schema_proto;
    ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
        test_case.index_schema_pbtxt.value(), &index_schema_proto));
    VMSDK_EXPECT_OK(SchemaManager::Instance().CreateIndexSchema(
        &fake_ctx_, index_schema_proto));
  }

  if (test_case.second_index_pbtxt.has_value()) {
    data_model::IndexSchema second_proto;
    ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
        test_case.second_index_pbtxt.value(), &second_proto));
    VMSDK_EXPECT_OK(
        SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, second_proto));
  }

  if (test_case.pre_existing_alias.has_value()) {
    VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(
        0, test_case.pre_existing_alias.value(), "test_idx"));
  }

  std::vector<ValkeyModuleString*> cmd_argv;
  std::transform(test_case.argv.begin(), test_case.argv.end(),
                 std::back_inserter(cmd_argv), [this](const std::string& val) {
                   return TestValkeyModule_CreateStringPrintf(&fake_ctx_, "%s",
                                                              val.data());
                 });

  EXPECT_EQ(
      FTAliasUpdateCmd(&fake_ctx_, cmd_argv.data(), cmd_argv.size()).code(),
      test_case.return_code);
  if (test_case.aliases.has_value()) {
    EXPECT_EQ(SchemaManager::Instance().GetAllAliases(0), *test_case.aliases);
  }
  if (test_case.resolves_to.has_value()) {
    auto resolved =
        SchemaManager::Instance().GetIndexSchema(0, test_case.argv[1]);
    VMSDK_EXPECT_OK(resolved);
    EXPECT_EQ(resolved.value()->GetName(), *test_case.resolves_to);
  }

  // A reassigned alias resolves to the new index; the old index stays
  // reachable by its own name.
  if (test_case.return_code == absl::StatusCode::kOk &&
      test_case.pre_existing_alias.has_value() &&
      test_case.second_index_pbtxt.has_value()) {
    // Alias now points to test_idx2.
    auto result = SchemaManager::Instance().GetIndexSchema(
        0, test_case.pre_existing_alias.value());
    VMSDK_EXPECT_OK(result);
    EXPECT_EQ(result->get()->GetName(), "test_idx2");
    // Original index is still accessible by its real name.
    VMSDK_EXPECT_OK(SchemaManager::Instance().GetIndexSchema(0, "test_idx"));
  }

  for (auto* arg : cmd_argv) {
    TestValkeyModule_FreeString(&fake_ctx_, arg);
  }
}

INSTANTIATE_TEST_SUITE_P(
    FTAliasUpdateTests, FTAliasUpdateTest,
    ValuesIn<FTAliasUpdateTestCase>({
        {
            .test_name = "happy_path_update_existing",
            .argv = {"FT.ALIASUPDATE", "my_alias", "test_idx2"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = "my_alias",
            .second_index_pbtxt = std::string(kSecondIndexSchemaPbtxt),
            .return_code = absl::StatusCode::kOk,
        },
        {
            .test_name = "happy_path_create_new",
            .argv = {"FT.ALIASUPDATE", "new_alias", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = std::nullopt,
            .second_index_pbtxt = std::nullopt,
            .return_code = absl::StatusCode::kOk,
        },
        {
            .test_name = "non_existent_index",
            .argv = {"FT.ALIASUPDATE", "my_alias", "no_such_index"},
            .index_schema_pbtxt = std::nullopt,
            .pre_existing_alias = std::nullopt,
            .second_index_pbtxt = std::nullopt,
            .return_code = absl::StatusCode::kNotFound,
        },
        {
            .test_name = "alias_to_alias",
            .argv = {"FT.ALIASUPDATE", "alias2", "my_alias"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = "my_alias",
            .second_index_pbtxt = std::nullopt,
            .return_code = absl::StatusCode::kInvalidArgument,
        },
        {
            .test_name = "empty_alias_name",
            .argv = {"FT.ALIASUPDATE", "", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = std::nullopt,
            .second_index_pbtxt = std::nullopt,
            .return_code = absl::StatusCode::kInvalidArgument,
        },
        {
            // The real index shadows the alias of the same name.
            .test_name = "alias_matching_other_index",
            .argv = {"FT.ALIASUPDATE", "test_idx2", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = std::nullopt,
            .second_index_pbtxt = std::string(kSecondIndexSchemaPbtxt),
            .return_code = absl::StatusCode::kOk,
            .aliases = AliasPairs{{"test_idx2", "test_idx"}},
            .resolves_to = "test_idx2",
        },
        {
            .test_name = "self_referential",
            .argv = {"FT.ALIASUPDATE", "test_idx", "test_idx"},
            .index_schema_pbtxt = std::string(kTestIndexSchemaPbtxt),
            .pre_existing_alias = std::nullopt,
            .second_index_pbtxt = std::nullopt,
            .return_code = absl::StatusCode::kOk,
            .aliases = AliasPairs{{"test_idx", "test_idx"}},
            .resolves_to = "test_idx",
        },
    }),
    [](const TestParamInfo<FTAliasUpdateTestCase>& info) {
      return info.param.test_name;
    });

struct FTAliasReplicationTestCase {
  std::string test_name;
  absl::Status (*cmd)(ValkeyModuleCtx*, ValkeyModuleString**, int);
  std::vector<std::string> argv;
  bool pre_existing_alias;
  bool use_coordinator;
  bool alias_resolves_after;
};

// Coordinator mode propagates through MetadataManager and must not replicate
// verbatim; standalone mode must. The coordinator cases drive a
// coordinator-enabled SchemaManager, so the metadata write path runs too.
class FTAliasReplicationTest
    : public ValkeySearchTestWithParam<FTAliasReplicationTestCase> {};

TEST_P(FTAliasReplicationTest, ReplicatesOnlyWithoutCoordinator) {
  const auto& test_case = GetParam();
  auto& coordinator_flag =
      const_cast<vmsdk::config::Boolean&>(options::GetUseCoordinator());
  const bool original_coordinator_value = coordinator_flag.GetValue();
  VMSDK_EXPECT_OK(coordinator_flag.SetValue(test_case.use_coordinator));

  coordinator::MockClientPool client_pool;
  if (test_case.use_coordinator) {
    ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
        .WillByDefault(testing::Return(&fake_ctx_));
    ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
        .WillByDefault(testing::Return());
    ON_CALL(*kMockValkeyModule, GetMyClusterID())
        .WillByDefault(testing::Return("fake_node_id"));
    coordinator::MetadataManager::InitInstance(
        std::make_unique<coordinator::MetadataManager>(&fake_ctx_,
                                                       client_pool));
  }
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, test_case.use_coordinator));

  data_model::IndexSchema index_schema_proto;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      std::string(kTestIndexSchemaPbtxt), &index_schema_proto));
  VMSDK_EXPECT_OK(SchemaManager::Instance().CreateIndexSchema(
      &fake_ctx_, index_schema_proto));
  if (test_case.pre_existing_alias) {
    VMSDK_EXPECT_OK(
        SchemaManager::Instance().AddAlias(0, "my_alias", "test_idx"));
  }

  EXPECT_CALL(*kMockValkeyModule, ReplicateVerbatim(&fake_ctx_))
      .Times(test_case.use_coordinator ? 0 : 1);

  std::vector<ValkeyModuleString*> cmd_argv;
  cmd_argv.reserve(test_case.argv.size());
  for (const auto& arg : test_case.argv) {
    cmd_argv.push_back(
        TestValkeyModule_CreateStringPrintf(&fake_ctx_, "%s", arg.data()));
  }
  VMSDK_EXPECT_OK(test_case.cmd(&fake_ctx_, cmd_argv.data(), cmd_argv.size()));

  auto resolved = SchemaManager::Instance().GetIndexSchema(0, "my_alias");
  if (test_case.alias_resolves_after) {
    VMSDK_EXPECT_OK(resolved);
    EXPECT_EQ(resolved.value()->GetName(), "test_idx");
  } else {
    EXPECT_EQ(resolved.status().code(), absl::StatusCode::kNotFound);
  }

  for (auto* arg : cmd_argv) {
    TestValkeyModule_FreeString(&fake_ctx_, arg);
  }
  SchemaManager::InitInstance(nullptr);
  coordinator::MetadataManager::InitInstance(nullptr);
  VMSDK_EXPECT_OK(coordinator_flag.SetValue(original_coordinator_value));
}

INSTANTIATE_TEST_SUITE_P(
    FTAliasReplicationTests, FTAliasReplicationTest,
    ValuesIn<FTAliasReplicationTestCase>({
        {
            .test_name = "add_coordinator",
            .cmd = &FTAliasAddCmd,
            .argv = {"FT.ALIASADD", "my_alias", "test_idx"},
            .pre_existing_alias = false,
            .use_coordinator = true,
            .alias_resolves_after = true,
        },
        {
            .test_name = "add_standalone",
            .cmd = &FTAliasAddCmd,
            .argv = {"FT.ALIASADD", "my_alias", "test_idx"},
            .pre_existing_alias = false,
            .use_coordinator = false,
            .alias_resolves_after = true,
        },
        {
            .test_name = "del_coordinator",
            .cmd = &FTAliasDelCmd,
            .argv = {"FT.ALIASDEL", "my_alias"},
            .pre_existing_alias = true,
            .use_coordinator = true,
            .alias_resolves_after = false,
        },
        {
            .test_name = "del_standalone",
            .cmd = &FTAliasDelCmd,
            .argv = {"FT.ALIASDEL", "my_alias"},
            .pre_existing_alias = true,
            .use_coordinator = false,
            .alias_resolves_after = false,
        },
        {
            .test_name = "update_coordinator",
            .cmd = &FTAliasUpdateCmd,
            .argv = {"FT.ALIASUPDATE", "my_alias", "test_idx"},
            .pre_existing_alias = false,
            .use_coordinator = true,
            .alias_resolves_after = true,
        },
        {
            .test_name = "update_standalone",
            .cmd = &FTAliasUpdateCmd,
            .argv = {"FT.ALIASUPDATE", "my_alias", "test_idx"},
            .pre_existing_alias = false,
            .use_coordinator = false,
            .alias_resolves_after = true,
        },
    }),
    [](const TestParamInfo<FTAliasReplicationTestCase>& info) {
      return info.param.test_name;
    });

// A gated alias write compares this view from command time with the one when
// the gate passes: moving the alias, killing it, or recreating its target
// changes the view, so the command's ACL checks are not reused.
class AliasAclViewTest : public ValkeySearchTest {};

TEST_F(AliasAclViewTest, ChangesWhenOwnerOrTargetChanges) {
  ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));
  ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
      .WillByDefault(testing::Return());
  ON_CALL(*kMockValkeyModule, GetMyClusterID())
      .WillByDefault(testing::Return("fake_node_id"));
  coordinator::MockClientPool client_pool;
  coordinator::MetadataManager::InitInstance(
      std::make_unique<coordinator::MetadataManager>(&fake_ctx_, client_pool));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));
  auto& schema_manager = SchemaManager::Instance();
  data_model::IndexSchema first, second;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      std::string(kTestIndexSchemaPbtxt), &first));
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      std::string(kSecondIndexSchemaPbtxt), &second));
  VMSDK_EXPECT_OK(schema_manager.CreateIndexSchema(&fake_ctx_, first));
  VMSDK_EXPECT_OK(schema_manager.CreateIndexSchema(&fake_ctx_, second));
  VMSDK_EXPECT_OK(schema_manager.AddAlias(0, "a", "test_idx"));

  const auto seen = schema_manager.GetAliasAclView(0, "a", "test_idx2");
  ASSERT_TRUE(seen.owner.has_value());
  EXPECT_EQ(seen.owner->index_name, "test_idx");
  ASSERT_TRUE(seen.target_version.has_value());
  EXPECT_EQ(seen.stored_target, "test_idx");
  EXPECT_EQ(schema_manager.GetAliasAclView(0, "a", "test_idx2"), seen);

  // The alias moved to another owner.
  VMSDK_EXPECT_OK(schema_manager.UpdateAlias(0, "a", "test_idx2"));
  EXPECT_NE(schema_manager.GetAliasAclView(0, "a", "test_idx2"), seen);
  VMSDK_EXPECT_OK(schema_manager.UpdateAlias(0, "a", "test_idx"));
  EXPECT_EQ(schema_manager.GetAliasAclView(0, "a", "test_idx2"), seen);

  // The target was dropped and created again, maybe with other prefixes.
  VMSDK_EXPECT_OK(schema_manager.RemoveIndexSchema(0, "test_idx2"));
  VMSDK_EXPECT_OK(schema_manager.CreateIndexSchema(&fake_ctx_, second));
  const auto recreated = schema_manager.GetAliasAclView(0, "a", "test_idx2");
  EXPECT_EQ(recreated.owner, seen.owner);
  EXPECT_NE(recreated.target_version, seen.target_version);

  // The owner was dropped: the alias is dead.
  VMSDK_EXPECT_OK(schema_manager.RemoveIndexSchema(0, "test_idx"));
  const auto dropped = schema_manager.GetAliasAclView(0, "a", "test_idx2");
  EXPECT_FALSE(dropped.owner.has_value());
  EXPECT_FALSE(dropped.stored_target.has_value());

  // An index of the stored target's name exists again: the write checks its
  // ACL, so the view must change.
  VMSDK_EXPECT_OK(schema_manager.CreateIndexSchema(&fake_ctx_, first));
  EXPECT_EQ(schema_manager.GetAliasAclView(0, "a", "test_idx2").stored_target,
            "test_idx");

  SchemaManager::InitInstance(nullptr);
  coordinator::MetadataManager::InitInstance(nullptr);
}

// FT.INFO must reply with aliases as bulk strings: a simple string stops at a
// null byte and cannot carry CR/LF.
class FTInfoAliasesTest : public ValkeySearchTest {};

TEST_F(FTInfoAliasesTest, RepliesAliasesAsBulkStrings) {
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, false));
  data_model::IndexSchema index_schema_proto;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      std::string(kTestIndexSchemaPbtxt), &index_schema_proto));
  VMSDK_EXPECT_OK(SchemaManager::Instance().CreateIndexSchema(
      &fake_ctx_, index_schema_proto));
  const std::string alias("a\0b\r\n", 5);
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(0, alias, "test_idx"));

  ValkeyModuleString* argv[2];
  argv[0] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.INFO");
  argv[1] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "test_idx");
  VMSDK_EXPECT_OK(FTInfoCmd(&fake_ctx_, argv, 2));
  EXPECT_THAT(fake_ctx_.reply_capture.GetReply(),
              testing::HasSubstr(
                  absl::StrCat("+aliases\r\n*1\r\n$5\r\n", alias, "\r\n")));
  for (auto* arg : argv) {
    TestValkeyModule_FreeString(&fake_ctx_, arg);
  }
}

class InfoModuleVersionTest : public ValkeySearchTest {};

// A node answers a module-version probe before and without any index lookup.
TEST_F(InfoModuleVersionTest, ModuleVersionOnlySkipsIndexLookup) {
  coordinator::InfoIndexPartitionRequest request;
  request.set_db_num(0);
  request.set_index_name("no_such_index");
  request.set_module_version_only(true);

  auto [status, response] = coordinator::Service::GenerateInfoResponse(request);
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(response.module_version(), kModuleVersion.ToInt());
  EXPECT_TRUE(response.error().empty());
}

TEST_F(InfoModuleVersionTest, EveryInfoResponseCarriesModuleVersion) {
  coordinator::InfoIndexPartitionRequest request;
  request.set_db_num(0);
  request.set_index_name("no_such_index");

  auto [status, response] = coordinator::Service::GenerateInfoResponse(request);
  EXPECT_EQ(status.error_code(), grpc::StatusCode::NOT_FOUND);
  EXPECT_EQ(response.module_version(), kModuleVersion.ToInt());
}

class FTAliasListTest : public ValkeySearchTest {
 protected:
  void SetUp() override {
    ValkeySearchTest::SetUp();
    EXPECT_CALL(*kMockValkeyModule, GetSelectedDb(&fake_ctx_))
        .WillRepeatedly(testing::Return(0));
    CreateIndex(kTestIndexSchemaPbtxt);
    CreateIndex(kSecondIndexSchemaPbtxt);
  }

  void CreateIndex(absl::string_view pbtxt) {
    data_model::IndexSchema proto;
    ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
        std::string(pbtxt), &proto));
    VMSDK_EXPECT_OK(
        SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, proto));
  }

  absl::Status AliasList(const std::string& index) {
    ValkeyModuleString* argv[2] = {
        TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.ALIASLIST"),
        TestValkeyModule_CreateStringPrintf(&fake_ctx_, "%s", index.c_str())};
    auto status = FTAliasListCmd(&fake_ctx_, argv, 2);
    for (auto* arg : argv) {
      TestValkeyModule_FreeString(&fake_ctx_, arg);
    }
    return status;
  }
};

TEST_F(FTAliasListTest, EmptyWhenIndexHasNoAliases) {
  VMSDK_EXPECT_OK(AliasList("test_idx"));
  EXPECT_EQ(fake_ctx_.reply_capture.GetReply(), "*0\r\n");
}

TEST_F(FTAliasListTest, MultipleAliasesSortedByName) {
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(0, "z_alias", "test_idx"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(0, "a_alias", "test_idx"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(0, "m_alias", "test_idx"));
  VMSDK_EXPECT_OK(AliasList("test_idx"));
  EXPECT_EQ(fake_ctx_.reply_capture.GetReply(),
            "*3\r\n$7\r\na_alias\r\n$7\r\nm_alias\r\n$7\r\nz_alias\r\n");
}

TEST_F(FTAliasListTest, OnlyListsAliasesOfTheRequestedIndex) {
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(0, "idx1_a", "test_idx"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(0, "idx2_a", "test_idx2"));
  VMSDK_EXPECT_OK(AliasList("test_idx2"));
  EXPECT_EQ(fake_ctx_.reply_capture.GetReply(), "*1\r\n$6\r\nidx2_a\r\n");
}

TEST_F(FTAliasListTest, MissingIndexIsNotFound) {
  EXPECT_EQ(AliasList("no_such_idx").code(), absl::StatusCode::kNotFound);
}

TEST_F(FTAliasListTest, AliasIsNotResolvedToItsIndex) {
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().AddAlias(0, "my_alias", "test_idx"));
  EXPECT_EQ(AliasList("my_alias").code(), absl::StatusCode::kNotFound);
}

}  // namespace

}  // namespace valkey_search
