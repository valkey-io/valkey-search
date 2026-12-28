/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/schema_manager.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "absl/status/status.h"
#include "absl/strings/str_format.h"
#include "gmock/gmock.h"
#include "google/protobuf/text_format.h"
#include "google/protobuf/util/message_differencer.h"
#include "gtest/gtest.h"
#include "src/coordinator/metadata_manager.h"
#include "testing/common.h"
#include "testing/coordinator/common.h"
#include "vmsdk/src/testing_infra/module.h"
#include "vmsdk/src/utils.h"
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

TEST_F(SchemaManagerTest, RestoresLegacyMetadataWithNestedIndexNames) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));
  auto &manager = coordinator::MetadataManager::Instance();
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  auto *entries =
      (*section->mutable_global_metadata_contents()
            ->mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
          .mutable_entries();
  auto schema = test_index_schema_proto_;
  schema.set_db_num(0);
  schema.set_name("{1}idx");
  (*entries)["{1}idx"].mutable_content()->PackFrom(schema);
  (*entries)["{1}idx"].set_version(1);
  schema.set_name("{0}{1}idx");
  (*entries)["{0}{1}idx"].mutable_content()->PackFrom(schema);
  (*entries)["{0}{1}idx"].set_version(2);

  manager.OnReplicationLoadStart(&fake_ctx_);
  auto status = manager.LoadMetadata(&fake_ctx_, std::move(section));
  ASSERT_TRUE(status.ok()) << status;
  manager.OnLoadingEnded(&fake_ctx_);

  auto metadata = manager.GetGlobalMetadata();
  const auto &stored = metadata->type_namespace_map()
                           .at(kSchemaManagerMetadataTypeName)
                           .entries();
  ASSERT_EQ(stored.size(), 2);
  EXPECT_EQ(stored.at("{0}{1}idx").version(), 1);
  EXPECT_EQ(stored.at("{0}{0}{1}idx").version(), 2);
  EXPECT_EQ(metadata->version_header().top_level_fingerprint(),
            coordinator::MetadataManager::ComputeTopLevelFingerprint(
                metadata->type_namespace_map()));
}

TEST_F(SchemaManagerTest, RestoreUsesIndexSectionToResolveLegacyCollision) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));
  auto &manager = coordinator::MetadataManager::Instance();
  data_model::RDBSection metadata_section;
  metadata_section.set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  auto *entries =
      (*metadata_section.mutable_global_metadata_contents()
            ->mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
          .mutable_entries();

  auto schema = test_index_schema_proto_;
  schema.set_db_num(0);
  schema.set_name("{1}idx");
  (*entries)["{1}idx"].mutable_content()->PackFrom(schema);
  (*entries)["{1}idx"].set_version(1);
  (*entries)["{0}{1}idx"].set_version(7);
  (*entries)["unrelated"].set_version(8);
  (*entries)["{3}idx"].set_version(10);
  auto &identified = (*entries)["{5}idx"];
  identified.set_version(11);
  identified.mutable_deleted_index()->set_db_num(5);
  identified.mutable_deleted_index()->set_index_name("idx");

  auto stale = schema;
  stale.set_name("{2}idx");
  (*entries)["{2}idx"].mutable_content()->PackFrom(stale);
  (*entries)["{0}{2}idx"].set_version(9);

  data_model::RDBSection index_section;
  index_section.set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
  *index_section.mutable_index_schema_contents() = schema;

  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK(rdb.SaveUnsigned(kModuleVersion));
  VMSDK_EXPECT_OK(rdb.SaveUnsigned(2));
  VMSDK_EXPECT_OK(rdb.SaveStringBuffer(metadata_section.SerializeAsString()));
  VMSDK_EXPECT_OK(rdb.SaveStringBuffer(index_section.SerializeAsString()));
  auto status = PerformRDBLoad(&fake_ctx_, &rdb, kCurrentEncVer);
  ASSERT_TRUE(status.ok()) << status;

  auto live = manager.GetEntryContent(kSchemaManagerMetadataTypeName,
                                      coordinator::ObjName(0, "{1}idx"));
  ASSERT_TRUE(live.ok()) << live.status();
  data_model::IndexSchema restored;
  ASSERT_TRUE(live->UnpackTo(&restored));
  EXPECT_EQ(restored.name(), "{1}idx");

  auto metadata = manager.GetGlobalMetadata();
  const auto &stored = metadata->type_namespace_map()
                           .at(kSchemaManagerMetadataTypeName)
                           .entries();
  EXPECT_FALSE(stored.contains("{1}idx"));
  EXPECT_EQ(stored.at("{0}{1}idx").version(), 1);
  EXPECT_FALSE(stored.contains("{0}{2}idx"));
  EXPECT_FALSE(stored.contains("{2}idx"));
  EXPECT_FALSE(stored.contains("{3}idx"));
  EXPECT_EQ(stored.at("unrelated").version(), 8);
  ASSERT_TRUE(stored.at("{5}idx").has_deleted_index());
  EXPECT_EQ(stored.at("{5}idx").deleted_index().db_num(), 5u);
  EXPECT_EQ(stored.at("{5}idx").deleted_index().index_name(), "idx");

  auto save_metadata = [&]() {
    FakeSafeRDB saved_rdb;
    VMSDK_EXPECT_OK(manager.SaveMetadata(&fake_ctx_, &saved_rdb,
                                         VALKEYMODULE_AUX_AFTER_RDB));
    auto result = std::make_unique<data_model::RDBSection>();
    auto saved = saved_rdb.LoadString();
    EXPECT_TRUE(saved.ok()) << saved.status();
    if (saved.ok()) {
      EXPECT_TRUE(result->ParseFromString(
          std::string(vmsdk::ToStringView(saved->get()))));
    }
    return result;
  };
  auto saved = save_metadata();
  const auto expected_deletes = saved->unresolved_legacy_index_deletes();
  ASSERT_EQ(expected_deletes.entries_size(), 3);
  EXPECT_EQ(expected_deletes.entries().at("{0}{1}idx").version(), 7);
  EXPECT_EQ(expected_deletes.entries().at("{0}{2}idx").version(), 9);
  EXPECT_EQ(expected_deletes.entries().at("{3}idx").version(), 10);

  manager.OnReplicationLoadStart(&fake_ctx_);
  VMSDK_EXPECT_OK(manager.LoadMetadata(&fake_ctx_, std::move(saved)));
  manager.OnLoadingEnded(&fake_ctx_);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *metadata, *manager.GetGlobalMetadata()));
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      expected_deletes, save_metadata()->unresolved_legacy_index_deletes()));
}

TEST_F(SchemaManagerTest, InvalidMetadataStopsLoadBeforeFollowingIndexSection) {
  coordinator::MetadataManager::InitInstance(std::move(test_metadata_manager_));
  SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
      &fake_ctx_, []() {}, nullptr, /*coordinator_enabled=*/true));

  data_model::RDBSection metadata;
  metadata.set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  auto *entries =
      (*metadata.mutable_global_metadata_contents()
            ->mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
          .mutable_entries();
  (*entries)["unrelated"].mutable_content()->PackFrom(test_index_schema_proto_);

  data_model::RDBSection index;
  index.set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
  *index.mutable_index_schema_contents() = test_index_schema_proto_;

  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK(rdb.SaveUnsigned(kModuleVersion));
  VMSDK_EXPECT_OK(rdb.SaveUnsigned(2));
  VMSDK_EXPECT_OK(rdb.SaveStringBuffer(metadata.SerializeAsString()));
  VMSDK_EXPECT_OK(rdb.SaveStringBuffer(index.SerializeAsString()));
  auto status = PerformRDBLoad(&fake_ctx_, &rdb, kCurrentEncVer);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_FALSE(SchemaManager::Instance().GetIndexSchema(0, index_name_).ok());
}

TEST(SchemaManagerNormalizeMetadataIdTest, ChecksIdAgainstContents) {
  auto pack = [](absl::string_view name, std::optional<uint32_t> db_num) {
    data_model::IndexSchema schema;
    schema.set_name(std::string(name));
    if (db_num) {
      schema.set_db_num(*db_num);
    }
    google::protobuf::Any any;
    any.PackFrom(schema);
    return any;
  };
  auto code = [](absl::string_view id, const google::protobuf::Any &any) {
    return SchemaManager::NormalizeMetadataId(id, any).status().code();
  };

  VMSDK_EXPECT_OK(SchemaManager::NormalizeMetadataId("{3}idx", pack("idx", 3)));
  // Pre-9.0 entries have no db_num and a bare-name id.
  VMSDK_EXPECT_OK(
      SchemaManager::NormalizeMetadataId("idx", pack("idx", std::nullopt)));
  // A db-0 name that looks like a db prefix is stored under "{0}".
  VMSDK_EXPECT_OK(
      SchemaManager::NormalizeMetadataId("{0}{5}idx", pack("{5}idx", 0)));

  auto legacy = SchemaManager::NormalizeMetadataId("{1}idx", pack("{1}idx", 0));
  ASSERT_TRUE(legacy.ok()) << legacy.status();
  EXPECT_EQ(*legacy, "{0}{1}idx");
  auto db_one = SchemaManager::NormalizeMetadataId("{1}idx", pack("idx", 1));
  ASSERT_TRUE(db_one.ok()) << db_one.status();
  EXPECT_FALSE(db_one->has_value());

  EXPECT_EQ(code("{3}idx", pack("other", 3)),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(code("{3}idx", pack("idx", 4)), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(code("{5}idx", pack("idx", 0)), absl::StatusCode::kInvalidArgument);

  google::protobuf::Any not_a_schema;
  not_a_schema.PackFrom(coordinator::GlobalMetadataVersionHeader());
  EXPECT_EQ(code("{3}idx", not_a_schema), absl::StatusCode::kInvalidArgument);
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

  // An append-only file from an older writer can replay the same index using
  // the literal DB 0 name. Both deliveries must address the same entry.
  num_entry.set_version(3);
  num_header.set_top_level_version(3);
  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().CreateEntryOnReplica(
      &fake_ctx_, kSchemaManagerMetadataTypeName, numeric_hashtag_name,
      &num_entry, &num_header));
  auto metadata = coordinator::MetadataManager::Instance().GetGlobalMetadata();
  const auto &entries = metadata->type_namespace_map()
                            .at(kSchemaManagerMetadataTypeName)
                            .entries();
  EXPECT_FALSE(entries.contains(numeric_hashtag_name));
  EXPECT_EQ(entries.at(encoded_numeric_id).version(), 3);
  EXPECT_EQ(metadata->version_header().top_level_fingerprint(),
            coordinator::MetadataManager::ComputeTopLevelFingerprint(
                metadata->type_namespace_map()));
}

}  // namespace valkey_search
