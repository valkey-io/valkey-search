/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/schema_manager.h"

#include <algorithm>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "gmock/gmock.h"
#include "google/protobuf/text_format.h"
#include "gtest/gtest.h"
#include "src/commands/ft_create_parser.h"
#include "src/coordinator/metadata_manager.h"
#include "testing/common.h"
#include "testing/coordinator/common.h"
#include "vmsdk/src/testing_infra/module.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

class SchemaManagerTest : public ValkeySearchTest {
 public:
  void SetUp() override {
    ValkeySearchTest::SetUp();
    std::string test_index_schema_proto_str = R"(
        name: "test_key"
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
    ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
        test_index_schema_proto_str, &test_index_schema_proto_));
    mock_client_pool_ = std::make_unique<coordinator::MockClientPool>();
    ON_CALL(*kMockValkeyModule, GetSelectedDb(&fake_ctx_))
        .WillByDefault(testing::Return(db_num_));
    ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
        .WillByDefault(testing::Return(&fake_ctx_));
    ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
        .WillByDefault(testing::Return());
    ON_CALL(*kMockValkeyModule, SelectDb(testing::_, db_num_))
        .WillByDefault(testing::Return(VALKEYMODULE_OK));

    // Mock cluster operations to prevent abort in MetadataManager
    ON_CALL(*kMockValkeyModule,
            Call(testing::_, testing::StrEq("CLUSTER"), testing::StrEq("c"),
                 testing::StrEq("SLOTS")))
        .WillByDefault(testing::Return(
            reinterpret_cast<ValkeyModuleCallReply *>(0xDEADBEEF)));
    ON_CALL(
        *kMockValkeyModule,
        CallReplyType(reinterpret_cast<ValkeyModuleCallReply *>(0xDEADBEEF)))
        .WillByDefault(testing::Return(VALKEYMODULE_REPLY_ARRAY));
    ON_CALL(
        *kMockValkeyModule,
        CallReplyLength(reinterpret_cast<ValkeyModuleCallReply *>(0xDEADBEEF)))
        .WillByDefault(testing::Return(0));
    ON_CALL(*kMockValkeyModule, GetMyClusterID())
        .WillByDefault(testing::Return("fake_node_id"));

    test_metadata_manager_ = std::make_unique<coordinator::MetadataManager>(
        &fake_ctx_, *mock_client_pool_);
  }
  void TearDown() override {
    test_metadata_manager_.reset(nullptr);
    ValkeySearchTest::TearDown();
  }
  std::unique_ptr<coordinator::MockClientPool> mock_client_pool_;
  std::unique_ptr<coordinator::MetadataManager> test_metadata_manager_;
  data_model::IndexSchema test_index_schema_proto_;
  int db_num_ = 0;
  std::string index_name_ = "test_key";
};

TEST_F(SchemaManagerTest, TestCreateIndexSchema) {
  for (bool coordinator_enabled : {true, false}) {
    bool callback_triggered = false;
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, [&callback_triggered]() { callback_triggered = true; },
        nullptr, coordinator_enabled));
    VMSDK_EXPECT_OK(SchemaManager::Instance()
                        .CreateIndexSchema(&fake_ctx_, test_index_schema_proto_)
                        .status());
    auto index_schema =
        SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
    VMSDK_EXPECT_OK(index_schema);
    EXPECT_THAT(
        SchemaManager::Instance().GetIndexSchema(db_num_, index_name_).value(),
        testing::NotNull());
    EXPECT_TRUE(callback_triggered);
  }
}

TEST_F(SchemaManagerTest, TestCreateIndexSchemaCallbackOnlyTriggeredOnce) {
  for (bool coordinator_enabled : {true, false}) {
    int callback_triggered = 0;
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, [&callback_triggered]() { callback_triggered++; }, nullptr,
        coordinator_enabled));
    VMSDK_EXPECT_OK(SchemaManager::Instance().CreateIndexSchema(
        &fake_ctx_, test_index_schema_proto_));
    data_model::IndexSchema test_index_schema_proto_2 =
        test_index_schema_proto_;
    test_index_schema_proto_2.set_name("test_key_2");
    VMSDK_EXPECT_OK(SchemaManager::Instance().CreateIndexSchema(
        &fake_ctx_, test_index_schema_proto_2));
    EXPECT_EQ(callback_triggered, 1);
  }
}

TEST_F(SchemaManagerTest, TestCreateIndexSchemaAlreadyExists) {
  for (bool coordinator_enabled : {true, false}) {
    int callback_triggered = 0;
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, [&callback_triggered]() { callback_triggered++; }, nullptr,
        coordinator_enabled));
    VMSDK_EXPECT_OK(SchemaManager::Instance()
                        .CreateIndexSchema(&fake_ctx_, test_index_schema_proto_)
                        .status());
    auto status = SchemaManager::Instance()
                      .CreateIndexSchema(&fake_ctx_, test_index_schema_proto_)
                      .status();
    EXPECT_EQ(status.code(), absl::StatusCode::kAlreadyExists);
    EXPECT_EQ(
        status.message(),
        absl::StrFormat("Index %s in database 0 already exists.", index_name_));
    EXPECT_EQ(callback_triggered, 1);
  }
}

TEST_F(SchemaManagerTest, TestCreateIndexSchemaInvalid) {
  for (bool coordinator_enabled : {true, false}) {
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, []() {}, nullptr, coordinator_enabled));
    EXPECT_EQ(SchemaManager::Instance()
                  .CreateIndexSchema(&fake_ctx_, data_model::IndexSchema())
                  .status()
                  .code(),
              absl::StatusCode::kInvalidArgument);
  }
}

TEST_F(SchemaManagerTest, TestRemoveIndexSchema) {
  for (bool coordinator_enabled : {true, false}) {
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, []() {}, nullptr, coordinator_enabled));
    VMSDK_EXPECT_OK(SchemaManager::Instance()
                        .CreateIndexSchema(&fake_ctx_, test_index_schema_proto_)
                        .status());
    VMSDK_EXPECT_OK(
        SchemaManager::Instance().RemoveIndexSchema(db_num_, index_name_));
    EXPECT_EQ(SchemaManager::Instance()
                  .GetIndexSchema(db_num_, index_name_)
                  .status()
                  .code(),
              absl::StatusCode::kNotFound);
  }
}

TEST_F(SchemaManagerTest, TestRemoveIndexSchemaNotFound) {
  for (bool coordinator_enabled : {true, false}) {
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, []() {}, nullptr, coordinator_enabled));
    EXPECT_EQ(SchemaManager::Instance()
                  .RemoveIndexSchema(db_num_, index_name_)
                  .code(),
              absl::StatusCode::kNotFound);
  }
}

TEST_F(SchemaManagerTest, TestOnFlushDB) {
  for (bool coordinator_enabled : {true, false}) {
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, []() {}, nullptr, coordinator_enabled));
    VMSDK_EXPECT_OK(SchemaManager::Instance()
                        .CreateIndexSchema(&fake_ctx_, test_index_schema_proto_)
                        .status());
    auto previous_schema_or =
        SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
    VMSDK_EXPECT_OK(previous_schema_or);
    auto previous_schema = previous_schema_or.value();
    SchemaManager::Instance().OnFlushDBEnded(&fake_ctx_, db_num_);
    if (!coordinator_enabled) {
      // Expect it to be flushed
      EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 0);
    } else {
      // Should be kept, but recreated
      EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 1);
      auto new_schema_or =
          SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
      VMSDK_EXPECT_OK(new_schema_or);
      auto new_schema = new_schema_or.value();
      EXPECT_NE(new_schema, previous_schema);
    }
  }
}

TEST_F(SchemaManagerTest, TestOnFlushAllDBs) {
  constexpr int kOtherDBNum = 1;
  ON_CALL(*kMockValkeyModule, SelectDb(testing::_, kOtherDBNum))
      .WillByDefault(testing::Return(VALKEYMODULE_OK));
  for (bool coordinator_enabled : {true, false}) {
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, []() {}, nullptr, coordinator_enabled));
    auto other_db_proto = test_index_schema_proto_;
    other_db_proto.set_db_num(kOtherDBNum);
    VMSDK_EXPECT_OK(SchemaManager::Instance()
                        .CreateIndexSchema(&fake_ctx_, test_index_schema_proto_)
                        .status());
    VMSDK_EXPECT_OK(SchemaManager::Instance()
                        .CreateIndexSchema(&fake_ctx_, other_db_proto)
                        .status());
    EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 2);
    auto previous_schema_db0 =
        SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
    VMSDK_EXPECT_OK(previous_schema_db0);
    auto previous_schema_db1 =
        SchemaManager::Instance().GetIndexSchema(kOtherDBNum, index_name_);
    VMSDK_EXPECT_OK(previous_schema_db1);

    SchemaManager::Instance().OnFlushDBEnded(&fake_ctx_, std::nullopt);

    if (!coordinator_enabled) {
      // Expect both databases to be flushed
      EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 0);
    } else {
      // Should be kept, but recreated, in both databases
      EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 2);
      auto new_schema_db0 =
          SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
      VMSDK_EXPECT_OK(new_schema_db0);
      EXPECT_NE(new_schema_db0.value(), previous_schema_db0.value());
      auto new_schema_db1 =
          SchemaManager::Instance().GetIndexSchema(kOtherDBNum, index_name_);
      VMSDK_EXPECT_OK(new_schema_db1);
      EXPECT_NE(new_schema_db1.value(), previous_schema_db1.value());
    }
  }
}

TEST_F(SchemaManagerTest, TestOnFlushDBLeavesOtherDBs) {
  constexpr int kOtherDBNum = 1;
  ON_CALL(*kMockValkeyModule, SelectDb(testing::_, kOtherDBNum))
      .WillByDefault(testing::Return(VALKEYMODULE_OK));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/false));
  auto other_db_proto = test_index_schema_proto_;
  other_db_proto.set_db_num(kOtherDBNum);
  VMSDK_EXPECT_OK(SchemaManager::Instance()
                      .CreateIndexSchema(&fake_ctx_, test_index_schema_proto_)
                      .status());
  VMSDK_EXPECT_OK(SchemaManager::Instance()
                      .CreateIndexSchema(&fake_ctx_, other_db_proto)
                      .status());

  SchemaManager::Instance().OnFlushDBEnded(&fake_ctx_, kOtherDBNum);
  EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 1);
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_));
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(kOtherDBNum, index_name_)
                .status()
                .code(),
            absl::StatusCode::kNotFound);
}

TEST_F(SchemaManagerTest, TestOnShutdownCallback) {
  for (bool coordinator_enabled : {true, false}) {
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::move(test_metadata_manager_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, []() {}, nullptr, coordinator_enabled));
    VMSDK_EXPECT_OK(SchemaManager::Instance()
                        .CreateIndexSchema(&fake_ctx_, test_index_schema_proto_)
                        .status());
    EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 1);
    ValkeyModuleEvent eid;
    SchemaManager::Instance().OnShutdownCallback(&fake_ctx_, eid, 0, nullptr);
    EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 0);
  }
}

TEST_F(SchemaManagerTest, TestSaveIndexesBeforeRDB) {
  ON_CALL(*kMockValkeyModule, GetContextFromIO(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));
  auto schema =
      CreateIndexSchema(index_name_, &fake_ctx_, nullptr, {}, db_num_).value();
  ValkeyModuleIO *fake_rdb = reinterpret_cast<ValkeyModuleIO *>(0xDEADBEEF);
  EXPECT_CALL(*kMockValkeyModule, SaveUnsigned(fake_rdb, testing::_)).Times(0);
  EXPECT_CALL(*schema, RDBSave(testing::_)).Times(0);
  SafeRDB fake_safe_rdb(fake_rdb);
  VMSDK_EXPECT_OK(SchemaManager::Instance().SaveIndexes(
      &fake_ctx_, &fake_safe_rdb, VALKEYMODULE_AUX_BEFORE_RDB));
}

TEST_F(SchemaManagerTest, TestSaveIndexesAfterRDB) {
  ON_CALL(*kMockValkeyModule, GetContextFromIO(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));
  auto schema =
      CreateIndexSchema(index_name_, &fake_ctx_, nullptr, {}, db_num_).value();
  ValkeyModuleIO *fake_rdb = reinterpret_cast<ValkeyModuleIO *>(0xDEADBEEF);
  EXPECT_CALL(*schema, RDBSave(testing::_))
      .WillOnce(testing::Return(absl::OkStatus()));
  SafeRDB fake_safe_rdb(fake_rdb);
  VMSDK_EXPECT_OK(SchemaManager::Instance().SaveIndexes(
      &fake_ctx_, &fake_safe_rdb, VALKEYMODULE_AUX_AFTER_RDB));
}

TEST_F(SchemaManagerTest, TestLoadIndexDuringReplication) {
  ValkeyModuleEvent eid;
  std::string existing_index_name = "test_key_2";
  auto test_index_schema_or = CreateVectorHNSWSchema(
      existing_index_name, &fake_ctx_, nullptr, {}, db_num_);
  ON_CALL(*kMockValkeyModule, GetContextFromIO(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));
  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_REPL_START, nullptr);

  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
  section->mutable_index_schema_contents()->CopyFrom(test_index_schema_proto_);
  section->set_supplemental_count(0);

  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

  // Should be staged, but not applied.
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, existing_index_name));
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, index_name_)
                .status()
                .code(),
            absl::StatusCode::kNotFound);

  // Loading callback should apply the new schemas.
  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_ENDED, nullptr);
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, existing_index_name)
                .status()
                .code(),
            absl::StatusCode::kNotFound);
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_));
}

TEST_F(SchemaManagerTest, TestLoadIndexNoReplication) {
  ValkeyModuleEvent eid;
  ON_CALL(*kMockValkeyModule, GetContextFromIO(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));

  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
  section->mutable_index_schema_contents()->CopyFrom(test_index_schema_proto_);
  section->set_supplemental_count(0);

  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

  // Should be loaded already, no callback needed.
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_));

  // Loading callback should not remove the new schemas.
  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_ENDED, nullptr);
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_));
}

TEST_F(SchemaManagerTest, FailedLoadRemovesLoadedIndexes) {
  ValkeyModuleEvent eid;
  ON_CALL(*kMockValkeyModule, GetContextFromIO(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));

  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
  section->mutable_index_schema_contents()->CopyFrom(test_index_schema_proto_);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_));

  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_FAILED, nullptr);
  EXPECT_EQ(SchemaManager::Instance().GetNumberOfIndexSchemas(), 0);
}

TEST_F(SchemaManagerTest, FailedReplicationLoadKeepsLiveIndexes) {
  ValkeyModuleEvent eid;
  std::string existing_index_name = "test_key_2";
  VMSDK_EXPECT_OK(CreateVectorHNSWSchema(existing_index_name, &fake_ctx_,
                                         nullptr, {}, db_num_));
  ON_CALL(*kMockValkeyModule, GetContextFromIO(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));
  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_REPL_START, nullptr);

  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
  section->mutable_index_schema_contents()->CopyFrom(test_index_schema_proto_);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_FAILED, nullptr);
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, existing_index_name));
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, index_name_)
                .status()
                .code(),
            absl::StatusCode::kNotFound);

  // A later replication load that succeeds without the index must not
  // publish what the failed load staged.
  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_REPL_START, nullptr);
  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_ENDED, nullptr);
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, index_name_)
                .status()
                .code(),
            absl::StatusCode::kNotFound);
}

TEST_F(SchemaManagerTest, LoadIndexRejectsInvalidSchema) {
  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
  section->mutable_index_schema_contents()->CopyFrom(test_index_schema_proto_);
  section->mutable_index_schema_contents()
      ->mutable_attributes(0)
      ->mutable_index()
      ->mutable_vector_index()
      ->set_dimension_count(0);
  section->set_supplemental_count(0);

  auto status = SchemaManager::Instance().LoadIndex(
      &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0));
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(status.message(),
              testing::HasSubstr("VectorIndex.dimension_count"));
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, index_name_)
                .status()
                .code(),
            absl::StatusCode::kNotFound);
}

// FT.CREATE accepts a hash-tagged index with PREFIX 0, which IndexSchema saves
// as one empty prefix.
TEST_F(SchemaManagerTest, HashTaggedIndexWithoutPrefixesReloads) {
  const std::string name = "{tag}idx";
  auto proto = test_index_schema_proto_;
  proto.set_name(name);
  proto.clear_subscribed_key_prefixes();
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, proto).status());
  auto index_schema = SchemaManager::Instance().GetIndexSchema(db_num_, name);
  VMSDK_EXPECT_OK(index_schema);
  auto saved = (*index_schema)->ToProto();
  ASSERT_EQ(saved->subscribed_key_prefixes_size(), 1);
  EXPECT_EQ(saved->subscribed_key_prefixes(0), "");

  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
  section->set_allocated_index_schema_contents(saved.release());
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));
}

TEST_F(SchemaManagerTest,
       TestCreateIndexSchemaSetsFingerprintVersionForNonZeroDb) {
  constexpr uint32_t kDbNum = 5;
  ON_CALL(*kMockValkeyModule, SelectDb(testing::_, kDbNum))
      .WillByDefault(testing::Return(VALKEYMODULE_OK));

  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  // Normal (non-RDB) path: creating in coordinator mode records the entry and
  // stamps the schema fingerprint/version via OnMetadataCallback, which decodes
  // the {db}name entry key so a non-zero DB is handled correctly.
  auto proto = test_index_schema_proto_;
  proto.set_db_num(kDbNum);
  auto created = SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, proto);
  VMSDK_EXPECT_OK(created);

  auto schema =
      SchemaManager::Instance().GetIndexSchema(kDbNum, index_name_).value();
  EXPECT_EQ(schema->GetFingerprint(), created->fingerprint());
  EXPECT_EQ(schema->GetVersion(), created->version());
}

TEST_F(SchemaManagerTest, Db0NameWithDbTagRaisesHeaderMinVersion) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  auto proto = test_index_schema_proto_;
  proto.set_name("{1}idx");
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, proto).status());

  EXPECT_EQ(coordinator::MetadataManager::Instance()
                .GetGlobalMetadata()
                ->version_header()
                .top_level_min_version(),
            kRelease11.ToInt());
}

TEST_F(SchemaManagerTest,
       TestOnLoadingEndedRestoresFingerprintVersionForNonZeroDb) {
  constexpr uint32_t kDbNum = 5;
  ON_CALL(*kMockValkeyModule, SelectDb(testing::_, kDbNum))
      .WillByDefault(testing::Return(VALKEYMODULE_OK));

  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  // Creating in coordinator mode records the entry in the MetadataManager and
  // stamps the schema fingerprint/version via the metadata callback.
  auto proto = test_index_schema_proto_;
  proto.set_db_num(kDbNum);
  auto created = SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, proto);
  VMSDK_EXPECT_OK(created);
  const uint64_t expected_fingerprint = created->fingerprint();
  const uint32_t expected_version = created->version();

  auto schema =
      SchemaManager::Instance().GetIndexSchema(kDbNum, index_name_).value();

  // An RDB-loaded schema comes up with default 0/0; OnLoadingEnded must
  // reconcile it from metadata by decoding the {db}name entry key. The old
  // code hardcoded db 0 and used the encoded key as the name, so a non-zero
  // DB schema was never found and stayed at 0/0.
  schema->SetFingerprint(0);
  schema->SetVersion(0);

  coordinator::MetadataManager::Instance().OnLoadingEnded(&fake_ctx_);

  EXPECT_EQ(schema->GetFingerprint(), expected_fingerprint);
  EXPECT_EQ(schema->GetVersion(), expected_version);
}

TEST_F(SchemaManagerTest, TestLoadIndexExistingData) {
  ValkeyModuleEvent eid;
  ON_CALL(*kMockValkeyModule, GetContextFromIO(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));

  // Load two indices as existing
  FakeSafeRDB fake_rdb;
  for (int i = 0; i < 2; i++) {
    auto section = std::make_unique<data_model::RDBSection>();
    section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
    auto existing = test_index_schema_proto_;
    existing.set_name(absl::StrFormat("existing_%d", i));
    section->mutable_index_schema_contents()->CopyFrom(existing);
    section->set_supplemental_count(0);

    VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
        &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));
  }
  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_ENDED, nullptr);
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, "existing_0"));
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, "existing_1"));

  // Replace one index and add a new one.
  for (int i = 1; i < 3; i++) {
    auto section = std::make_unique<data_model::RDBSection>();
    section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
    auto existing = test_index_schema_proto_;
    existing.set_name(absl::StrFormat("existing_%d", i));
    existing.mutable_subscribed_key_prefixes()->Add("new_prefix");
    section->mutable_index_schema_contents()->CopyFrom(existing);
    section->set_supplemental_count(0);

    VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
        &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));
  }

  SchemaManager::Instance().OnLoadingCallback(
      &fake_ctx_, eid, VALKEYMODULE_SUBEVENT_LOADING_ENDED, nullptr);
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, "existing_0"));
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, "existing_1"));
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().GetIndexSchema(db_num_, "existing_2"));
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, "existing_1")
                .value()
                ->GetKeyPrefixes()
                .size(),
            2);
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, "existing_2")
                .value()
                ->GetKeyPrefixes()
                .size(),
            2);
}

TEST_F(SchemaManagerTest, OnServerCronCallback) {
  InitThreadPools(10, 5, 1);
  auto test_index_schema_or = CreateVectorHNSWSchema(
      "index_schema_key", &fake_ctx_, nullptr, {}, db_num_);
  ValkeyModuleEvent eid;
  EXPECT_TRUE(SchemaManager::Instance().IsIndexingInProgress());
  SchemaManager::Instance().OnServerCronCallback(&fake_ctx_, eid, 0, nullptr);
  EXPECT_FALSE(SchemaManager::Instance().IsIndexingInProgress());
}

struct OnSwapDBCallbackTestCase {
  std::string test_name;
  int32_t index_schema_db_num;
  int32_t swap_dbnum_first;
  int32_t swap_dbnum_second;
  bool is_backfill_in_progress{false};
};

class OnSwapDBCallbackTest
    : public ValkeySearchTestWithParam<OnSwapDBCallbackTestCase> {};

INSTANTIATE_TEST_SUITE_P(
    OnSwapDBCallbackTests, OnSwapDBCallbackTest,
    testing::ValuesIn<OnSwapDBCallbackTestCase>({
        {
            .test_name = "swap_first",
            .index_schema_db_num = 0,
            .swap_dbnum_first = 1,
            .swap_dbnum_second = 0,
        },
        {
            .test_name = "swap_second",
            .index_schema_db_num = 0,
            .swap_dbnum_first = 0,
            .swap_dbnum_second = 2,
        },
        {
            .test_name = "no_swap",
            .index_schema_db_num = 0,
            .swap_dbnum_first = 0,
            .swap_dbnum_second = 0,
        },
        {
            .test_name = "invalid_swap",
            .index_schema_db_num = 0,
            .swap_dbnum_first = 1,
            .swap_dbnum_second = 2,
        },
        {
            .test_name = "swap_first_backfill",
            .index_schema_db_num = 0,
            .swap_dbnum_first = 1,
            .swap_dbnum_second = 0,
            .is_backfill_in_progress = true,
        },
        {
            .test_name = "swap_second_backfill",
            .index_schema_db_num = 0,
            .swap_dbnum_first = 0,
            .swap_dbnum_second = 2,
            .is_backfill_in_progress = true,
        },
        {
            .test_name = "no_swap_backfill",
            .index_schema_db_num = 0,
            .swap_dbnum_first = 0,
            .swap_dbnum_second = 0,
            .is_backfill_in_progress = true,
        },
        {
            .test_name = "invalid_swap_backfill",
            .index_schema_db_num = 0,
            .swap_dbnum_first = 1,
            .swap_dbnum_second = 2,
            .is_backfill_in_progress = true,
        },
    }),
    [](const testing::TestParamInfo<OnSwapDBCallbackTestCase> &info) {
      return info.param.test_name;
    });

TEST_P(OnSwapDBCallbackTest, OnSwapDBCallback) {
  const OnSwapDBCallbackTestCase &test_case = GetParam();
  auto test_index_schema_or =
      CreateVectorHNSWSchema("index_schema_key", &fake_ctx_, nullptr, {},
                             test_case.index_schema_db_num);
  VMSDK_EXPECT_OK(test_index_schema_or);
  auto test_index_schema = test_index_schema_or.value();
  EXPECT_TRUE(SchemaManager::Instance().IsIndexingInProgress());
  ValkeyModuleSwapDbInfo swap_db_info;
  swap_db_info.dbnum_first = test_case.swap_dbnum_first;
  swap_db_info.dbnum_second = test_case.swap_dbnum_second;
  ValkeyModuleEvent eid;
  int32_t expected_dbnum = -1;
  if (test_case.index_schema_db_num == test_case.swap_dbnum_first) {
    expected_dbnum = test_case.swap_dbnum_second;
  } else if (test_case.index_schema_db_num == test_case.swap_dbnum_second) {
    expected_dbnum = test_case.swap_dbnum_first;
  }
  if (test_case.is_backfill_in_progress) {
    if (expected_dbnum == -1) {
      EXPECT_CALL(
          *kMockValkeyModule,
          SelectDb(test_index_schema->backfill_job_.Get()->scan_ctx.get(),
                   test_case.index_schema_db_num))
          .Times(0);
    } else {
      EXPECT_CALL(
          *kMockValkeyModule,
          SelectDb(test_index_schema->backfill_job_.Get()->scan_ctx.get(),
                   expected_dbnum))
          .WillOnce(testing::Return(1));
    }
  } else {
    SchemaManager::Instance().OnServerCronCallback(nullptr, eid, 0, nullptr);
    EXPECT_FALSE(SchemaManager::Instance().IsIndexingInProgress());
  }
  if (test_case.index_schema_db_num == test_case.swap_dbnum_first ||
      test_case.index_schema_db_num == test_case.swap_dbnum_second) {
    EXPECT_CALL(*test_index_schema, OnSwapDB(&swap_db_info)).Times(1);
  } else {
    EXPECT_CALL(*test_index_schema, OnSwapDB(&swap_db_info)).Times(0);
  }
  SchemaManager::Instance().OnSwapDB(&swap_db_info);

  EXPECT_EQ(test_index_schema->db_num_, expected_dbnum != -1
                                            ? expected_dbnum
                                            : test_case.index_schema_db_num);
}

TEST_F(SchemaManagerTest, ReplicaRejectsEntryWhoseIdDoesNotMatchItsSchema) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));
  ON_CALL(*kMockValkeyModule, GetContextFlags(testing::_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_SLAVE));

  coordinator::GlobalMetadataEntry entry;
  entry.set_version(1);
  entry.mutable_content()->PackFrom(test_index_schema_proto_);
  coordinator::GlobalMetadataVersionHeader header;
  header.set_top_level_version(1);

  auto status = coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, "other", &entry, &header);

  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_FALSE(SchemaManager::Instance().GetIndexSchema(0, "test_key").ok());
}

TEST_F(SchemaManagerTest, ReplicaRejectsEntryWhoseFilterDoesNotCompile) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));
  ON_CALL(*kMockValkeyModule, GetContextFlags(testing::_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_SLAVE));

  // Filters are not validated with the rest of the schema; compiling one is
  // part of building the index, and its failure must fail the entry the same
  // way.
  test_index_schema_proto_.set_filter("@test_attribute_1 ==");
  coordinator::GlobalMetadataEntry entry;
  entry.set_version(1);
  entry.mutable_content()->PackFrom(test_index_schema_proto_);
  coordinator::GlobalMetadataVersionHeader header;
  header.set_top_level_version(1);

  auto status = coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, "test_key", &entry, &header);

  EXPECT_FALSE(status.ok());
  EXPECT_FALSE(SchemaManager::Instance().GetIndexSchema(0, "test_key").ok());
}

namespace {

// A schema as FT.CREATE writes it, using every index type. Names hold
// "secret" so that tests can check no value reaches a failure message.
data_model::IndexSchema ValidSchema() {
  data_model::IndexSchema schema;
  CHECK(google::protobuf::TextFormat::ParseFromString(R"(
    name: "secret_idx"
    db_num: 3
    subscribed_key_prefixes: "secret_a:"
    subscribed_key_prefixes: "secret_b:"
    attribute_data_type: ATTRIBUTE_DATA_TYPE_HASH
    language: LANGUAGE_ENGLISH
    score: 1.0
    punctuation: ",."
    min_stem_size: 4
    query_timeout_ms: 1000
    attributes {
      alias: "secret_hnsw" identifier: "secret_hnsw"
      index { vector_index {
        dimension_count: 4 distance_metric: DISTANCE_METRIC_L2
        vector_data_type: VECTOR_DATA_TYPE_FLOAT32 initial_cap: 10
        hnsw_algorithm { m: 16 ef_construction: 200 ef_runtime: 10 }
      } }
    }
    attributes {
      alias: "secret_flat" identifier: "secret_flat"
      index { vector_index {
        dimension_count: 4 distance_metric: DISTANCE_METRIC_COSINE
        vector_data_type: VECTOR_DATA_TYPE_FLOAT16 initial_cap: 10
        flat_algorithm { block_size: 1024 }
      } }
    }
    attributes {
      alias: "secret_tag" identifier: "secret_tag"
      index { tag_index { separator: "," } }
    }
    attributes {
      alias: "secret_num" identifier: "secret_num"
      index { numeric_index {} }
    }
    attributes {
      alias: "secret_text" identifier: "secret_text"
      index { text_index { weight: 1.0 } }
    }
  )",
                                                      &schema));
  return schema;
}

google::protobuf::Any Pack(const data_model::IndexSchema &schema) {
  google::protobuf::Any any;
  any.PackFrom(schema);
  return any;
}

absl::Status Validate(const data_model::IndexSchema &schema) {
  return SchemaManager::ValidateMetadata(
      coordinator::ObjName(schema.db_num(), schema.name()).Encode(),
      Pack(schema));
}

// Lowers max-name-length for one test, so that names over the limit are cheap
// to build. Every name in ValidSchema() fits within kTestMaxNameLength.
constexpr int kTestMaxNameLength = 16;
class ScopedMaxNameLength {
 public:
  ScopedMaxNameLength() : saved_(options::GetMaxNameLength().GetValue()) {
    VMSDK_EXPECT_OK(options::GetMaxNameLength().SetValue(kTestMaxNameLength));
  }
  ~ScopedMaxNameLength() {
    VMSDK_EXPECT_OK(options::GetMaxNameLength().SetValue(saved_));
  }

 private:
  int64_t saved_;
};

// The attributes of ValidSchema(), by position.
enum { kHnsw, kFlat, kTag, kNumeric, kText };

data_model::VectorIndex &Hnsw(data_model::IndexSchema &schema) {
  return *schema.mutable_attributes(kHnsw)
              ->mutable_index()
              ->mutable_vector_index();
}

data_model::VectorIndex &Flat(data_model::IndexSchema &schema) {
  return *schema.mutable_attributes(kFlat)
              ->mutable_index()
              ->mutable_vector_index();
}

void RemoveTextAttribute(data_model::IndexSchema &schema) {
  schema.mutable_attributes()->RemoveLast();
}

}  // namespace

TEST_F(SchemaManagerTest, ValidateMetadataAcceptsValidSchemas) {
  VMSDK_EXPECT_OK(Validate(ValidSchema()));

  // Indexes without TEXT from before 1.2 leave the text settings unset.
  auto legacy = ValidSchema();
  RemoveTextAttribute(legacy);
  legacy.clear_language();
  legacy.clear_punctuation();
  legacy.clear_min_stem_size();
  VMSDK_EXPECT_OK(Validate(legacy));

  // max-name-length superseded the per-type identifier limits of 256 (TAG)
  // and 128 (NUMERIC) bytes.
  auto past_old_limits = ValidSchema();
  past_old_limits.mutable_attributes(kTag)->set_identifier(
      std::string(257, 'n'));
  past_old_limits.mutable_attributes(kNumeric)->set_identifier(
      std::string(129, 'n'));
  VMSDK_EXPECT_OK(Validate(past_old_limits));

  {
    // Names of exactly max-name-length are accepted.
    ScopedMaxNameLength limit;
    auto longest = ValidSchema();
    const std::string name(kTestMaxNameLength, 'n');
    longest.set_name(name);
    longest.mutable_attributes(kTag)->set_identifier(name);
    longest.mutable_attributes(kNumeric)->set_alias(name);
    VMSDK_EXPECT_OK(Validate(longest));
  }

  auto hash_tagged = ValidSchema();
  hash_tagged.set_name("{tag}idx");
  hash_tagged.set_subscribed_key_prefixes(0, "{tag}a:");
  hash_tagged.set_subscribed_key_prefixes(1, "b:{tag}");
  VMSDK_EXPECT_OK(Validate(hash_tagged));

  // Empty means every key.
  auto no_prefixes = ValidSchema();
  no_prefixes.clear_subscribed_key_prefixes();
  VMSDK_EXPECT_OK(Validate(no_prefixes));

  // initial_cap is saved as the capacity the index has grown to.
  auto grown = ValidSchema();
  Hnsw(grown).set_initial_cap(20000000);
  VMSDK_EXPECT_OK(Validate(grown));

  // hnswlib saves max(ef_construction, m), which may exceed the
  // ef_construction limit when m does.
  auto large_m = ValidSchema();
  Hnsw(large_m).mutable_hnsw_algorithm()->set_m(1500000);
  Hnsw(large_m).mutable_hnsw_algorithm()->set_ef_construction(1500000);
  VMSDK_EXPECT_OK(Validate(large_m));

  // Indexes from before 1.3 may have any BLOCK_SIZE.
  for (uint32_t block_size : {0u, 20000000u}) {
    auto old_flat = ValidSchema();
    Flat(old_flat).mutable_flat_algorithm()->set_block_size(block_size);
    VMSDK_EXPECT_OK(Validate(old_flat));
  }
}

struct InvalidSchemaCase {
  std::string test_name;
  std::string expected_field;
  std::function<void(data_model::IndexSchema &)> mutate;
};

class SchemaManagerValidateInvalidTest
    : public ValkeySearchTestWithParam<InvalidSchemaCase> {};

TEST_P(SchemaManagerValidateInvalidTest, Rejects) {
  ScopedMaxNameLength limit;
  auto schema = ValidSchema();
  GetParam().mutate(schema);
  auto status = Validate(schema);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(status.message(), testing::HasSubstr(GetParam().expected_field));
  EXPECT_THAT(status.message(), testing::Not(testing::HasSubstr("secret")));
}

INSTANTIATE_TEST_SUITE_P(
    SchemaManagerValidateInvalidTests, SchemaManagerValidateInvalidTest,
    testing::ValuesIn(std::vector<InvalidSchemaCase>{
        {"too_many_prefixes", "IndexSchema.subscribed_key_prefixes",
         [](auto &s) {
           for (int i = 0; i < 20; ++i) {
             s.add_subscribed_key_prefixes("secret");
           }
         }},
        {"prefix_with_hash_tag", "IndexSchema.subscribed_key_prefixes",
         [](auto &s) { s.set_subscribed_key_prefixes(1, "{secret}b:"); }},
        {"prefix_without_index_hash_tag", "IndexSchema.subscribed_key_prefixes",
         [](auto &s) {
           s.set_name("{tag}secret");
           s.set_subscribed_key_prefixes(0, "{tag}a:");
         }},
        {"prefix_with_other_hash_tag", "IndexSchema.subscribed_key_prefixes",
         [](auto &s) {
           s.set_name("{tag}secret");
           s.set_subscribed_key_prefixes(0, "{tag}a:");
           s.set_subscribed_key_prefixes(1, "{other}a:");
         }},
        {"attribute_data_type_unspecified", "IndexSchema.attribute_data_type",
         [](auto &s) { s.clear_attribute_data_type(); }},
        {"attribute_data_type_unknown", "IndexSchema.attribute_data_type",
         [](auto &s) {
           s.set_attribute_data_type(
               static_cast<data_model::AttributeDataType>(99));
         }},
        {"language_unspecified_with_text", "IndexSchema.language",
         [](auto &s) { s.clear_language(); }},
        {"language_unknown_without_text", "IndexSchema.language",
         [](auto &s) {
           RemoveTextAttribute(s);
           s.set_language(static_cast<data_model::Language>(99));
         }},
        {"score_out_of_range", "IndexSchema.score",
         [](auto &s) { s.set_score(1.5); }},
        {"score_nan", "IndexSchema.score",
         [](auto &s) { s.set_score(std::numeric_limits<float>::quiet_NaN()); }},
        {"no_attributes", "IndexSchema.attributes",
         [](auto &s) { s.clear_attributes(); }},
        {"too_many_attributes", "IndexSchema.attributes",
         [](auto &s) {
           for (int i = 0; i < 1000; ++i) {
             auto *a = s.add_attributes();
             a->set_alias(absl::StrCat("secret", i));
             a->mutable_index()->mutable_numeric_index();
           }
         }},
        {"duplicate_alias", "IndexSchema.attributes",
         [](auto &s) {
           s.mutable_attributes(1)->set_alias(s.attributes(0).alias());
         }},
        {"too_many_text_attributes", "IndexSchema.attributes",
         [](auto &s) {
           for (int i = 0; i < 64; ++i) {
             auto *a = s.add_attributes();
             a->set_alias(absl::StrCat("secret", i));
             a->mutable_index()->mutable_text_index()->set_weight(1.0);
           }
         }},
        {"empty_punctuation_with_text", "IndexSchema.punctuation",
         [](auto &s) { s.clear_punctuation(); }},
        {"min_stem_size_zero_with_text", "IndexSchema.min_stem_size",
         [](auto &s) { s.clear_min_stem_size(); }},
        {"query_timeout_out_of_range", "IndexSchema.query_timeout_ms",
         [](auto &s) { s.set_query_timeout_ms(0); }},
        {"index_type_not_set", "Index.index_type",
         [](auto &s) { s.mutable_attributes(0)->clear_index(); }},
        {"index_name_too_long", "IndexSchema.name",
         [](auto &s) { s.set_name(std::string(kTestMaxNameLength + 1, 's')); }},
        {"identifier_too_long", "Attribute.identifier",
         [](auto &s) {
           s.mutable_attributes(kText)->set_identifier(
               std::string(kTestMaxNameLength + 1, 's'));
         }},
        {"alias_too_long", "Attribute.alias",
         [](auto &s) {
           s.mutable_attributes(kHnsw)->set_alias(
               std::string(kTestMaxNameLength + 1, 's'));
         }},
        {"tag_separator_empty", "TagIndex.separator",
         [](auto &s) {
           s.mutable_attributes(kTag)
               ->mutable_index()
               ->mutable_tag_index()
               ->clear_separator();
         }},
        {"tag_separator_too_long", "TagIndex.separator",
         [](auto &s) {
           s.mutable_attributes(kTag)
               ->mutable_index()
               ->mutable_tag_index()
               ->set_separator(",;");
         }},
        {"text_weight", "TextIndex.weight",
         [](auto &s) {
           s.mutable_attributes(kText)
               ->mutable_index()
               ->mutable_text_index()
               ->set_weight(2.0);
         }},
        {"text_weight_nan", "TextIndex.weight",
         [](auto &s) {
           s.mutable_attributes(kText)
               ->mutable_index()
               ->mutable_text_index()
               ->set_weight(std::numeric_limits<double>::quiet_NaN());
         }},
        {"dimension_count_zero", "VectorIndex.dimension_count",
         [](auto &s) { Hnsw(s).set_dimension_count(0); }},
        {"dimension_count_too_big", "VectorIndex.dimension_count",
         [](auto &s) { Flat(s).set_dimension_count(1000000); }},
        {"distance_metric_unspecified", "VectorIndex.distance_metric",
         [](auto &s) { Hnsw(s).clear_distance_metric(); }},
        {"distance_metric_unknown", "VectorIndex.distance_metric",
         [](auto &s) {
           Hnsw(s).set_distance_metric(
               static_cast<data_model::DistanceMetric>(99));
         }},
        {"vector_data_type_unspecified", "VectorIndex.vector_data_type",
         [](auto &s) { Flat(s).clear_vector_data_type(); }},
        {"initial_cap_zero", "VectorIndex.initial_cap",
         [](auto &s) { Hnsw(s).set_initial_cap(0); }},
        {"algorithm_not_set", "VectorIndex.algorithm",
         [](auto &s) { Hnsw(s).clear_algorithm(); }},
        {"hnsw_m_too_small", "HNSWAlgorithm.m",
         [](auto &s) { Hnsw(s).mutable_hnsw_algorithm()->set_m(1); }},
        {"hnsw_ef_construction_zero", "HNSWAlgorithm.ef_construction",
         [](auto &s) {
           Hnsw(s).mutable_hnsw_algorithm()->set_ef_construction(0);
         }},
        {"hnsw_ef_construction_above_limit_and_m",
         "HNSWAlgorithm.ef_construction",
         [](auto &s) {
           Hnsw(s).mutable_hnsw_algorithm()->set_ef_construction(1000001);
         }},
        {"hnsw_ef_runtime_too_big", "HNSWAlgorithm.ef_runtime",
         [](auto &s) {
           Hnsw(s).mutable_hnsw_algorithm()->set_ef_runtime(100000000);
         }},
    }),
    [](const testing::TestParamInfo<InvalidSchemaCase> &info) {
      return info.param.test_name;
    });

TEST_F(SchemaManagerTest, ValidateMetadataChecksIdAgainstContents) {
  auto pack = [](absl::string_view name, std::optional<uint32_t> db_num) {
    auto schema = ValidSchema();
    schema.set_name(std::string(name));
    // So that hash-tagged names pass the prefix check.
    schema.clear_subscribed_key_prefixes();
    if (db_num) {
      schema.set_db_num(*db_num);
    } else {
      schema.clear_db_num();
    }
    return Pack(schema);
  };
  auto code = [](absl::string_view id, const google::protobuf::Any &any) {
    return SchemaManager::ValidateMetadata(id, any).code();
  };

  VMSDK_EXPECT_OK(SchemaManager::ValidateMetadata("{3}idx", pack("idx", 3)));
  // Pre-9.0 entries have no db_num and a bare-name id.
  VMSDK_EXPECT_OK(
      SchemaManager::ValidateMetadata("idx", pack("idx", std::nullopt)));
  // A db-0 name that looks like a db prefix is stored under "{0}".
  VMSDK_EXPECT_OK(
      SchemaManager::ValidateMetadata("{0}{5}idx", pack("{5}idx", 0)));

  EXPECT_EQ(code("{3}idx", pack("other", 3)),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(code("{3}idx", pack("idx", 4)), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(code("{5}idx", pack("idx", 0)), absl::StatusCode::kInvalidArgument);

  google::protobuf::Any not_a_schema;
  not_a_schema.PackFrom(coordinator::GlobalMetadataVersionHeader());
  EXPECT_EQ(code("{3}idx", not_a_schema), absl::StatusCode::kInvalidArgument);
}

// A fixture, so that setting the config has a module to talk to.
TEST_F(SchemaManagerTest, SkipConfigBypassesValidation) {
  SetDebugMode(true);  // To set a dev config.
  auto &skip = options::GetSkipIndexSchemaValidation();
  auto invalid = ValidSchema();
  invalid.clear_attributes();
  google::protobuf::Any not_a_schema;
  not_a_schema.PackFrom(coordinator::GlobalMetadataVersionHeader());

  VMSDK_EXPECT_OK(skip.SetValue(true));
  VMSDK_EXPECT_OK(Validate(invalid));
  VMSDK_EXPECT_OK(SchemaManager::ValidateIndexSchema(invalid));
  // The bypass covers the contents, not the unpacking or the entry id.
  EXPECT_EQ(SchemaManager::ValidateMetadata("other", not_a_schema).code(),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(SchemaManager::ValidateMetadata("other", Pack(invalid)).code(),
            absl::StatusCode::kInvalidArgument);
  VMSDK_EXPECT_OK(skip.SetValue(false));
  SetDebugMode(false);
  EXPECT_EQ(Validate(invalid).code(), absl::StatusCode::kInvalidArgument);
}

TEST_F(SchemaManagerTest,
       TestOnMetadataCallbackPreservesExistingSchemaOnMalformedAny) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  auto created = SchemaManager::Instance().CreateIndexSchema(
      &fake_ctx_, test_index_schema_proto_);
  VMSDK_EXPECT_OK(created);
  const uint64_t orig_fingerprint = created->fingerprint();
  const uint32_t orig_version = created->version();

  ON_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  coordinator::GlobalMetadataEntry malformed_entry;
  malformed_entry.set_version(orig_version + 1);
  malformed_entry.set_fingerprint(orig_fingerprint + 1);
  malformed_entry.mutable_content()->set_type_url(
      "type.googleapis.com/valkey_search.InvalidType");
  malformed_entry.mutable_content()->set_value("corrupted_payload");

  coordinator::GlobalMetadataVersionHeader header;
  header.set_top_level_version(orig_version + 1);

  auto status = coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, index_name_, &malformed_entry,
      &header);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);

  // Existing schema must remain intact when unpacking the incoming Any fails.
  auto existing =
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
  ASSERT_TRUE(existing.ok()) << existing.status();
  EXPECT_EQ((*existing)->GetFingerprint(), orig_fingerprint);
  EXPECT_EQ((*existing)->GetVersion(), orig_version);
}

TEST_F(SchemaManagerTest,
       TestOnMetadataCallbackReplacesExistingSchemaOnValidUpdate) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  auto created = SchemaManager::Instance().CreateIndexSchema(
      &fake_ctx_, test_index_schema_proto_);
  VMSDK_EXPECT_OK(created);
  const uint64_t new_fingerprint = created->fingerprint() + 42;
  const uint32_t new_version = created->version() + 1;

  ON_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  auto updated_proto = test_index_schema_proto_;
  updated_proto.clear_subscribed_key_prefixes();
  updated_proto.add_subscribed_key_prefixes("prefix_2");

  coordinator::GlobalMetadataEntry valid_entry;
  valid_entry.set_version(new_version);
  valid_entry.set_fingerprint(new_fingerprint);
  valid_entry.mutable_content()->PackFrom(updated_proto);

  coordinator::GlobalMetadataVersionHeader header;
  header.set_top_level_version(new_version);

  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, index_name_, &valid_entry,
      &header));

  auto replaced =
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
  ASSERT_TRUE(replaced.ok()) << replaced.status();
  EXPECT_EQ((*replaced)->GetFingerprint(), new_fingerprint);
  EXPECT_EQ((*replaced)->GetVersion(), new_version);
}

TEST_F(SchemaManagerTest,
       TestOnMetadataCallbackDropsExistingSchemaOnTombstone) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  auto created = SchemaManager::Instance().CreateIndexSchema(
      &fake_ctx_, test_index_schema_proto_);
  VMSDK_EXPECT_OK(created);

  ON_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  // Entry without content represents a DROP tombstone (nullptr metadata).
  coordinator::GlobalMetadataEntry tombstone_entry;
  tombstone_entry.set_version(created->version() + 1);

  coordinator::GlobalMetadataVersionHeader header;
  header.set_top_level_version(created->version() + 1);

  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, index_name_, &tombstone_entry,
      &header));

  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, index_name_)
                .status()
                .code(),
            absl::StatusCode::kNotFound);
}

TEST_F(SchemaManagerTest, TestOnMetadataCallbackRejectsPayloadNameMismatch) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  auto created = SchemaManager::Instance().CreateIndexSchema(
      &fake_ctx_, test_index_schema_proto_);
  VMSDK_EXPECT_OK(created);
  const uint64_t orig_fingerprint = created->fingerprint();
  const uint32_t orig_version = created->version();

  ON_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  auto mismatched_proto = test_index_schema_proto_;
  mismatched_proto.set_name("other_key");

  coordinator::GlobalMetadataEntry mismatched_entry;
  mismatched_entry.set_version(orig_version + 1);
  mismatched_entry.set_fingerprint(orig_fingerprint + 1);
  mismatched_entry.mutable_content()->PackFrom(mismatched_proto);

  const uint32_t orig_top_version = coordinator::MetadataManager::Instance()
                                        .GetGlobalMetadata()
                                        ->version_header()
                                        .top_level_version();
  coordinator::GlobalMetadataVersionHeader header;
  header.set_top_level_version(orig_top_version + 1);

  auto status = coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, index_name_,
      &mismatched_entry, &header);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);

  auto existing =
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
  ASSERT_TRUE(existing.ok()) << existing.status();
  EXPECT_EQ((*existing)->GetFingerprint(), orig_fingerprint);
  EXPECT_EQ((*existing)->GetVersion(), orig_version);
  EXPECT_EQ(SchemaManager::Instance()
                .GetIndexSchema(db_num_, "other_key")
                .status()
                .code(),
            absl::StatusCode::kNotFound);
  EXPECT_EQ(coordinator::MetadataManager::Instance()
                .GetGlobalMetadata()
                ->version_header()
                .top_level_version(),
            orig_top_version);
}

TEST_F(SchemaManagerTest, TestOnMetadataCallbackRejectsPayloadDbMismatch) {
  ON_CALL(*kMockValkeyModule, SelectDb(testing::_, 1))
      .WillByDefault(testing::Return(VALKEYMODULE_OK));
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  auto created = SchemaManager::Instance().CreateIndexSchema(
      &fake_ctx_, test_index_schema_proto_);
  VMSDK_EXPECT_OK(created);
  const uint64_t orig_fingerprint = created->fingerprint();
  const uint32_t orig_version = created->version();

  ON_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  auto mismatched_proto = test_index_schema_proto_;
  mismatched_proto.set_db_num(1);

  coordinator::GlobalMetadataEntry mismatched_entry;
  mismatched_entry.set_version(orig_version + 1);
  mismatched_entry.set_fingerprint(orig_fingerprint + 1);
  mismatched_entry.mutable_content()->PackFrom(mismatched_proto);

  const uint32_t orig_top_version = coordinator::MetadataManager::Instance()
                                        .GetGlobalMetadata()
                                        ->version_header()
                                        .top_level_version();
  coordinator::GlobalMetadataVersionHeader header;
  header.set_top_level_version(orig_top_version + 1);

  auto status = coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, index_name_,
      &mismatched_entry, &header);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);

  auto existing =
      SchemaManager::Instance().GetIndexSchema(db_num_, index_name_);
  ASSERT_TRUE(existing.ok()) << existing.status();
  EXPECT_EQ((*existing)->GetFingerprint(), orig_fingerprint);
  EXPECT_EQ((*existing)->GetVersion(), orig_version);
  EXPECT_EQ(
      SchemaManager::Instance().GetIndexSchema(1, index_name_).status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(coordinator::MetadataManager::Instance()
                .GetGlobalMetadata()
                ->version_header()
                .top_level_version(),
            orig_top_version);
}

TEST_F(SchemaManagerTest, TestOnMetadataCallbackAllowsLegalHashTagIndexName) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  ON_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  const std::string hashtag_name = "{tag}idx";
  auto proto = test_index_schema_proto_;
  proto.set_name(hashtag_name);
  proto.set_db_num(0);
  // FT.CREATE requires the prefixes of a hash-tagged index to carry its tag.
  proto.set_subscribed_key_prefixes(0, "{tag}prefix_1");

  coordinator::GlobalMetadataEntry entry;
  entry.set_version(1);
  entry.set_fingerprint(12345);
  entry.mutable_content()->PackFrom(proto);

  coordinator::GlobalMetadataVersionHeader header;
  header.set_top_level_version(1);

  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, hashtag_name, &entry,
      &header));

  auto loaded = SchemaManager::Instance().GetIndexSchema(0, hashtag_name);
  ASSERT_TRUE(loaded.ok()) << loaded.status();
  EXPECT_EQ((*loaded)->GetFingerprint(), 12345u);
  EXPECT_EQ((*loaded)->GetVersion(), 1u);

  // DB-0 numeric hash-tag name encoded per #1746 ("{0}{5}idx") must replay
  // cleanly during LOADING and restore under DB 0, "{5}idx".
  const std::string numeric_hashtag_name = "{5}idx";
  const std::string encoded_numeric_id =
      coordinator::ObjName(0, numeric_hashtag_name).Encode();
  EXPECT_EQ(encoded_numeric_id, "{0}{5}idx");
  auto num_proto = test_index_schema_proto_;
  num_proto.set_name(numeric_hashtag_name);
  num_proto.set_db_num(0);
  num_proto.set_subscribed_key_prefixes(0, "{5}prefix_1");

  coordinator::GlobalMetadataEntry num_entry;
  num_entry.set_version(2);
  num_entry.set_fingerprint(67890);
  num_entry.mutable_content()->PackFrom(num_proto);

  coordinator::GlobalMetadataVersionHeader num_header;
  num_header.set_top_level_version(2);

  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, encoded_numeric_id,
      &num_entry, &num_header));

  auto loaded_numeric =
      SchemaManager::Instance().GetIndexSchema(0, numeric_hashtag_name);
  ASSERT_TRUE(loaded_numeric.ok()) << loaded_numeric.status();
  EXPECT_EQ((*loaded_numeric)->GetFingerprint(), 67890u);
  EXPECT_EQ((*loaded_numeric)->GetVersion(), 2u);
}

class IndexInfoTest : public SchemaManagerTest {
 protected:
  static void SetHideUserData(bool hide) {
    auto args =
        vmsdk::ToValkeyStringVector(hide ? "--hide-user-data-from-log yes"
                                         : "--hide-user-data-from-log no");
    VMSDK_EXPECT_OK(
        vmsdk::config::ModuleConfigManager::Instance().ParseAndLoadArgv(
            nullptr, args.data(), args.size()));
    for (auto *arg : args) {
      TestValkeyModule_FreeString(nullptr, arg);
    }
  }
  void SetUp() override {
    SchemaManagerTest::SetUp();
    SetDebugMode(true);
    ON_CALL(*kMockValkeyModule, SelectDb(testing::_, testing::_))
        .WillByDefault(testing::Return(VALKEYMODULE_OK));
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/false));
  }
  void TearDown() override {
    SetHideUserData(true);
    SetDebugMode(false);
    SchemaManagerTest::TearDown();
  }
  void CreateIndex(uint32_t db_num, absl::string_view name) {
    auto proto = test_index_schema_proto_;
    proto.set_db_num(db_num);
    proto.set_name(std::string(name));
    VMSDK_EXPECT_OK(
        SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, proto));
  }
};

TEST_F(IndexInfoTest, IndexInfoLine) {
  data_model::IndexSchema proto;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      R"(
        name: "idx"
        db_num: 0
        subscribed_key_prefixes: "p1"
        subscribed_key_prefixes: "p2"
        attribute_data_type: ATTRIBUTE_DATA_TYPE_HASH
        attributes: {
          alias: "e_num"
          identifier: "id_num"
          index: { numeric_index: {} }
        }
        attributes: {
          alias: "c_text"
          identifier: "id_text"
          index: { text_index: { with_suffix_trie: true no_stem: true weight: 2.5 } }
        }
        attributes: {
          alias: "a_hnsw"
          identifier: "id_hnsw"
          index: {
            vector_index: {
              dimension_count: 3
              distance_metric: DISTANCE_METRIC_COSINE
              vector_data_type: VECTOR_DATA_TYPE_FLOAT32
              initial_cap: 10
              hnsw_algorithm { m: 16 ef_construction: 200 ef_runtime: 10 }
            }
          }
        }
        attributes: {
          alias: "d_tag"
          identifier: "id_tag"
          index: { tag_index: { separator: "|" case_sensitive: true } }
        }
        attributes: {
          alias: "b_flat"
          identifier: "id_flat"
          index: {
            vector_index: {
              dimension_count: 4
              distance_metric: DISTANCE_METRIC_L2
              vector_data_type: VECTOR_DATA_TYPE_FLOAT32
              initial_cap: 10
              flat_algorithm { block_size: 1024 }
            }
          }
        }
      )",
      &proto));
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().CreateIndexSchema(&fake_ctx_, proto));
  auto schema = SchemaManager::Instance().GetIndexSchema(0, "idx").value();
  schema->SetFingerprint(3188309866174672087);
  schema->SetVersion(7);
  for (const auto &[alias, size] :
       std::vector<std::pair<std::string, uint64_t>>{{"a_hnsw", 36},
                                                     {"b_flat", 48},
                                                     {"c_text", 5},
                                                     {"d_tag", 42},
                                                     {"e_num", 9}}) {
    schema->attributes_indexed_data_size_
        [schema->GetAttributes().at(alias).GetPosition()] = size;
  }
  const std::string db_and_name = "db:0 name:";
  const std::string rest = absl::StrCat(
      " fingerprint:3188309866174672087 version:7 type:HASH prefixes:2 "
      "user_indexed_memory:140",
      " VECTOR[HNSW m:16 efc:200 efr:10 dim:3 metric:COSINE "
      "user_indexed_memory:36]",
      " VECTOR[FLAT blocksize:1024 dim:4 metric:L2 user_indexed_memory:48]",
      " TEXT[weight:2.5 stem:false suffixtrie:true user_indexed_memory:5]");

  EXPECT_EQ(
      schema->GetIndexInfoLine(),
      absl::StrCat(db_and_name, "*redacted*", rest,
                   " TAG[sep:*redacted* casesens:true user_indexed_memory:42]",
                   " NUMERIC[user_indexed_memory:9]"));
  SetHideUserData(false);
  EXPECT_EQ(schema->GetIndexInfoLine(),
            absl::StrCat(db_and_name, "idx", rest,
                         " TAG[sep:| casesens:true user_indexed_memory:42]",
                         " NUMERIC[user_indexed_memory:9]"));
}

TEST_F(IndexInfoTest, OrderAndRange) {
  // Names make every line distinct, so a slice in the wrong place fails.
  SetHideUserData(false);
  CreateIndex(2, "a");
  CreateIndex(0, "c");
  CreateIndex(0, "a");
  CreateIndex(3, "b");
  CreateIndex(0, "b");
  auto &manager = SchemaManager::Instance();
  auto [sorted_total, sorted] =
      manager.GetIndexInfoLines(true, 0, std::nullopt);
  EXPECT_EQ(sorted_total, 5);
  std::vector<std::string> sorted_names;
  for (const auto &line : sorted) {
    sorted_names.push_back(line.substr(0, line.find(" fingerprint:")));
  }
  EXPECT_THAT(sorted_names,
              testing::ElementsAre("db:0 name:a", "db:0 name:b", "db:0 name:c",
                                   "db:2 name:a", "db:3 name:b"));
  for (bool sort : {false, true}) {
    auto all = manager.GetIndexInfoLines(sort, 0, std::nullopt).second;
    ASSERT_EQ(all.size(), 5);
    for (size_t offset = 0; offset <= 6; ++offset) {
      for (size_t count = 0; count <= 6; ++count) {
        auto [total, range] = manager.GetIndexInfoLines(sort, offset, count);
        EXPECT_EQ(total, 5);
        const size_t begin = std::min<size_t>(offset, 5);
        const size_t end = std::min<size_t>(offset + count, 5);
        EXPECT_EQ(range, std::vector<std::string>(all.begin() + begin,
                                                  all.begin() + end))
            << "sorted " << sort << " offset " << offset << " count " << count;
      }
    }
  }
}

}  // namespace valkey_search
