/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/coordinator/metadata_manager.h"

#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "gmock/gmock.h"
#include "google/protobuf/text_format.h"
#include "google/protobuf/util/message_differencer.h"
#include "gtest/gtest.h"
#include "src/coordinator/client.h"
#include "src/coordinator/client_pool.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/coordinator/util.h"
#include "src/schema_manager.h"
#include "src/version.h"
#include "testing/common.h"
#include "testing/coordinator/common.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/testing_infra/module.h"
#include "vmsdk/src/testing_infra/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::coordinator {

using ::testing::ValuesIn;

struct TypeToRegister {
  std::string type_name;
  vmsdk::ValkeyVersion encoding_version{0, 0, 1};
  absl::Status status_to_return;
  absl::StatusOr<uint64_t> fingerprint_to_return{
      absl::UnimplementedError("Fingerprint not set")};
};

struct CallbackResult {
  std::string type_name;
  uint32_t db_num;
  std::string id;
  bool has_content;

  bool operator==(const CallbackResult& other) const {
    return type_name == other.type_name && id == other.id &&
           db_num == other.db_num && has_content == other.has_content;
  }
};

struct EntryOperationTestParam {
  std::string test_name;
  struct EntryOperation {
    enum Operation {
      kCreate,
      kDelete,
    };
    Operation operation_type;
    std::string type_name;
    uint32_t db_num{0};
    std::string id;
    std::string content;
  };
  std::vector<EntryOperation> entry_operations;
  std::vector<TypeToRegister> types_to_register;
  absl::StatusCode expected_status_code;
  int expect_num_broadcasts;
  std::vector<CallbackResult> expected_callbacks;
  std::string expected_metadata_pbtxt;
};

class MockMetadataManager : public MetadataManager {
 public:
  MockMetadataManager(ValkeyModuleCtx* ctx, ClientPool& client_pool)
      : MetadataManager(ctx, client_pool) {}
};

class EntryOperationTest
    : public ValkeySearchTestWithParam<EntryOperationTestParam> {
 public:
  ValkeyModuleCtx* fake_ctx = reinterpret_cast<ValkeyModuleCtx*>(0xBADF00D0);
  std::unique_ptr<MockMetadataManager> test_metadata_manager_;
  std::unique_ptr<ClientPool> test_client_pool_;

 protected:
  void SetUp() override {
    ValkeySearchTestWithParam::SetUp();
    ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
        .WillByDefault(testing::Return(fake_ctx));
    ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
        .WillByDefault(testing::Return());
    test_client_pool_ = std::make_unique<ClientPool>(
        vmsdk::UniqueValkeyDetachedThreadSafeContext(fake_ctx));
    test_metadata_manager_ =
        std::make_unique<MockMetadataManager>(fake_ctx, *test_client_pool_);
  }
  void TearDown() override {
    test_metadata_manager_.reset();
    test_client_pool_.reset();
    ValkeySearchTestWithParam::TearDown();
  }
};

TEST_P(EntryOperationTest, TestEntryOperations) {
  const EntryOperationTestParam& test_case = GetParam();
  std::vector<CallbackResult> callbacks_tracker;
  for (auto& type_to_register : test_case.types_to_register) {
    test_metadata_manager_->RegisterType(
        type_to_register.type_name,
        [&](const google::protobuf::Any& metadata) -> absl::StatusOr<uint64_t> {
          return type_to_register.fingerprint_to_return;
        },
        [&](const ObjName& obj_name, const google::protobuf::Any* metadata,
            uint64_t fingerprint, uint32_t version) {
          CallbackResult callback_result{
              .type_name = type_to_register.type_name,
              .db_num = obj_name.GetDbNum(),
              .id = obj_name.GetName(),
              .has_content = metadata != nullptr,
          };
          callbacks_tracker.push_back(std::move(callback_result));
          return type_to_register.status_to_return;
        },
        [](auto) { return 1; },
        [](absl::string_view, const google::protobuf::Any&)
            -> absl::StatusOr<std::optional<std::string>> {
          return std::nullopt;
        },
        type_to_register.encoding_version);
  }
  if (test_case.expect_num_broadcasts > 0) {
    EXPECT_CALL(*kMockValkeyModule,
                SendClusterMessage(
                    fake_ctx, nullptr,
                    coordinator::kMetadataBroadcastClusterMessageReceiverId,
                    testing::_, testing::_))
        .Times(test_case.expect_num_broadcasts)
        .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  } else {
    EXPECT_CALL(*kMockValkeyModule,
                SendClusterMessage(
                    fake_ctx, nullptr,
                    coordinator::kMetadataBroadcastClusterMessageReceiverId,
                    testing::_, testing::_))
        .Times(0);
  }
  for (auto& operation : test_case.entry_operations) {
    std::unique_ptr<google::protobuf::Any> content = nullptr;
    if (operation.operation_type ==
        EntryOperationTestParam::EntryOperation::kCreate) {
      content = std::make_unique<google::protobuf::Any>();
      content->set_type_url("type.googleapis.com/FakeType");
      content->set_value(operation.content);
      auto result = test_metadata_manager_->CreateEntry(
          operation.type_name, ObjName(operation.db_num, operation.id),
          std::move(content));
      EXPECT_EQ(result.status().code(), test_case.expected_status_code);
    } else if (operation.operation_type ==
               EntryOperationTestParam::EntryOperation::kDelete) {
      EXPECT_EQ(test_metadata_manager_
                    ->DeleteEntry(operation.type_name,
                                  ObjName(operation.db_num, operation.id))
                    .code(),
                test_case.expected_status_code);
    }
  }
  EXPECT_THAT(callbacks_tracker,
              testing::ElementsAreArray(test_case.expected_callbacks));
  GlobalMetadata expected;
  google::protobuf::TextFormat::Parser parser;
  EXPECT_TRUE(
      parser.ParseFromString(test_case.expected_metadata_pbtxt, &expected));
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), expected));
}

INSTANTIATE_TEST_SUITE_P(
    EntryOperationTests, EntryOperationTest,
    ValuesIn<EntryOperationTestParam>({
        {
            .test_name = "SimpleCreate",
            .entry_operations =
                {
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kCreate,
                        .type_name = "my_type",
                        .id = "my_id",
                        .content = "serialized_content_1",
                    },
                },
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                        .fingerprint_to_return = 1234,
                    },
                },
            .expected_status_code = absl::StatusCode::kOk,
            .expect_num_broadcasts = 1,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                  top_level_fingerprint: 17662341151372892129
                  top_level_min_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 0
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                        min_version: 1
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "CreateEntryTypeNotRegistered",
            .entry_operations =
                {
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kCreate,
                        .type_name = "my_type",
                        .id = "my_id",
                        .content = "serialized_content_1",
                    },
                },
            .expected_status_code = absl::StatusCode::kNotFound,
            .expect_num_broadcasts = 0,
            .expected_metadata_pbtxt = "",
        },
        {
            .test_name = "CreateEntryWithCallbackFailure",
            .entry_operations =
                {
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kCreate,
                        .type_name = "my_type",
                        .id = "my_id",
                        .content = "serialized_content_1",
                    },
                },
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::InternalError("failure"),
                        .fingerprint_to_return = 1234,
                    },
                },
            .expected_status_code = absl::StatusCode::kInternal,
            .expect_num_broadcasts = 0,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = "",
        },
        {
            .test_name = "CreateEntryWithFingerprintFailure",
            .entry_operations =
                {
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kCreate,
                        .type_name = "my_type",
                        .id = "my_id",
                        .content = "serialized_content_1",
                    },
                },
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                        .fingerprint_to_return = absl::InternalError("failure"),
                    },
                },
            .expected_status_code = absl::StatusCode::kInternal,
            .expect_num_broadcasts = 0,
            .expected_metadata_pbtxt = "",
        },
        {
            .test_name = "CreateEntryTwice",
            .entry_operations =
                {
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kCreate,
                        .type_name = "my_type",
                        .id = "my_id",
                        .content = "serialized_content_1",
                    },
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kCreate,
                        .type_name = "my_type",
                        .id = "my_id",
                        .content = "serialized_content_2",
                    },
                },
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                        .fingerprint_to_return = 1234,
                    },
                },
            .expected_status_code = absl::StatusCode::kOk,
            .expect_num_broadcasts = 2,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 2
                  top_level_fingerprint: 8502063974858136158
                  top_level_min_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                        min_version: 1
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "CreateThenDeleteEntry",
            .entry_operations =
                {
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kCreate,
                        .type_name = "my_type",
                        .id = "my_id",
                        .content = "serialized_content_1",
                    },
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kDelete,
                        .type_name = "my_type",
                        .id = "my_id",
                    },
                },
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                        .fingerprint_to_return = 1234,
                    },
                },
            .expected_status_code = absl::StatusCode::kOk,
            .expect_num_broadcasts = 2,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = false,
                    },
                },
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 2
                  top_level_fingerprint: 1130665396559467152
                  top_level_min_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 0
                        encoding_version: 0
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "DeleteEntryDoesNotExist",
            .entry_operations =
                {
                    {
                        .operation_type =
                            EntryOperationTestParam::EntryOperation::kDelete,
                        .type_name = "my_type",
                        .id = "my_id",
                    },
                },
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                        .fingerprint_to_return = 1234,
                    },
                },
            .expected_status_code = absl::StatusCode::kNotFound,
            .expect_num_broadcasts = 0,
            .expected_metadata_pbtxt = "",
        },
    }),
    [](const testing::TestParamInfo<EntryOperationTest::ParamType>& info) {
      return info.param.test_name;
    });

struct MetadataManagerReconciliationTestParam {
  std::string test_name;
  std::string existing_metadata_pbtxt;
  std::string proposed_metadata_pbtxt;
  std::vector<TypeToRegister> types_to_register;
  bool fail_get_cluster_node_info;
  absl::Status get_global_metadata_status;
  bool expect_get_cluster_node_info;
  bool expect_reconcile;
  bool expect_broadcast;
  std::vector<CallbackResult> expected_callbacks;
  std::string expected_metadata_pbtxt;
};

class MetadataManagerReconciliationTest
    : public ValkeySearchTestWithParam<MetadataManagerReconciliationTestParam> {
 public:
  std::unique_ptr<MockClientPool> mock_client_pool_;
  MetadataManager* test_metadata_manager_{nullptr};

  // Queues a reconciliation of kV2Metadata over kV1Metadata, runs
  // before_apply just before the queued main-thread callback, and expects
  // the callback to apply nothing.
  void ExpectQueuedReconciliationSkipped(
      absl::FunctionRef<void(int& context_flags)> before_apply);

 protected:
  void SetUp() override {
    ValkeySearchTestWithParam::SetUp();
    mock_client_pool_ = std::make_unique<MockClientPool>();
    ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
        .WillByDefault(testing::Return(&fake_ctx_));
    ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
        .WillByDefault(testing::Return());

    ON_CALL(*kMockValkeyModule,
            Call(testing::_, testing::StrEq("CLUSTER"), testing::StrEq("c"),
                 testing::StrEq("SLOTS")))
        .WillByDefault(testing::Return(
            reinterpret_cast<ValkeyModuleCallReply*>(0xDEADBEEF)));
    ON_CALL(*kMockValkeyModule, CallReplyType(testing::_))
        .WillByDefault(testing::Return(VALKEYMODULE_REPLY_ARRAY));
    ON_CALL(
        *kMockValkeyModule,
        CallReplyLength(reinterpret_cast<ValkeyModuleCallReply*>(0xDEADBEEF)))
        .WillByDefault(testing::Return(1));
    ON_CALL(*kMockValkeyModule,
            CallReplyLength(testing::Ne(
                reinterpret_cast<ValkeyModuleCallReply*>(0xDEADBEEF))))
        .WillByDefault(testing::Return(4));
    ON_CALL(*kMockValkeyModule, CallReplyArrayElement(testing::_, testing::_))
        .WillByDefault(testing::Return(
            reinterpret_cast<ValkeyModuleCallReply*>(0xBEEF0001)));
    ON_CALL(*kMockValkeyModule, CallReplyInteger(testing::_))
        .WillByDefault(testing::Return(7000));
    ON_CALL(*kMockValkeyModule, CallReplyStringPtr(testing::_, testing::_))
        .WillByDefault(testing::DoAll(testing::SetArgPointee<1>(10),
                                      testing::Return("primary_id")));
    ON_CALL(*kMockValkeyModule, GetMyClusterID())
        .WillByDefault(testing::Return("fake_node_id"));

    auto test_metadata_manager =
        std::make_unique<MetadataManager>(&fake_ctx_, *mock_client_pool_);
    test_metadata_manager_ = test_metadata_manager.get();
    MetadataManager::InitInstance(std::move(test_metadata_manager));
  }
  void TearDown() override {
    MetadataManager::InitInstance(nullptr);
    test_metadata_manager_ = nullptr;
    mock_client_pool_.reset();
    ValkeySearchTestWithParam::TearDown();
  }
};

TEST_P(MetadataManagerReconciliationTest, TestReconciliation) {
  const MetadataManagerReconciliationTestParam& test_case = GetParam();
  GlobalMetadata existing_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      test_case.existing_metadata_pbtxt, &existing_metadata));
  GlobalMetadata proposed_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      test_case.proposed_metadata_pbtxt, &proposed_metadata));
  GlobalMetadata expected_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      test_case.expected_metadata_pbtxt, &expected_metadata));
  existing_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          existing_metadata.type_namespace_map()));
  proposed_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          proposed_metadata.type_namespace_map()));
  expected_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          expected_metadata.type_namespace_map()));

  // Determine if we expect failure early so we can use it throughout the test
  bool expect_failure = false;
  for (const auto& type_to_register : test_case.types_to_register) {
    if (!type_to_register.status_to_return.ok()) {
      expect_failure = true;
      break;
    }
  }

  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(existing_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(&fake_ctx_, std::move(section)));

  test_metadata_manager_->OnLoadingEnded(&fake_ctx_);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), existing_metadata));

  std::vector<CallbackResult> callbacks_tracker;
  for (const auto& type_to_register : test_case.types_to_register) {
    test_metadata_manager_->RegisterType(
        type_to_register.type_name,
        [&](const google::protobuf::Any& metadata) -> absl::StatusOr<uint64_t> {
          return type_to_register.fingerprint_to_return;
        },
        [&](const ObjName& obj_name, const google::protobuf::Any* metadata,
            uint64_t fingerprint, uint32_t version) {
          callbacks_tracker.push_back(CallbackResult{
              .type_name = type_to_register.type_name,
              .db_num = obj_name.GetDbNum(),
              .id = obj_name.GetName(),
              .has_content = metadata != nullptr,
          });
          return type_to_register.status_to_return;
        },
        [](auto) { return kModuleVersion; },
        [](absl::string_view, const google::protobuf::Any&)
            -> absl::StatusOr<std::optional<std::string>> {
          return std::nullopt;
        },
        type_to_register.encoding_version);
  }

  if (test_case.expect_broadcast && !expect_failure) {
    // Expect call to the primary node we mocked (only if no failure expected)
    EXPECT_CALL(*kMockValkeyModule,
                SendClusterMessage(
                    &fake_ctx_, nullptr,
                    coordinator::kMetadataBroadcastClusterMessageReceiverId,
                    testing::_, testing::_))
        .WillOnce(testing::Return(VALKEYMODULE_OK));
  } else {
    EXPECT_CALL(*kMockValkeyModule,
                SendClusterMessage(
                    &fake_ctx_, nullptr,
                    coordinator::kMetadataBroadcastClusterMessageReceiverId,
                    testing::_, testing::_))
        .Times(0);
  }

  std::string sender_id = "fake_sender";
  // Pad the sender id to meet to expected node id length
  sender_id += std::string(VALKEYMODULE_NODE_ID_LEN - sender_id.length(), 'a');
  std::string sender_ip = "127.0.0.1";
  int sender_port = 1234;
  int sender_coordinator_port = sender_port + 20294;
  std::string sender_coordinator_addr =
      absl::StrCat(sender_ip, ":", sender_coordinator_port);
  if (test_case.expect_get_cluster_node_info) {
    EXPECT_CALL(
        *kMockValkeyModule,
        GetClusterNodeInfo(&fake_ctx_, testing::StrEq(sender_id), testing::_,
                           testing::_, testing::_, testing::_))
        .WillOnce([&](ValkeyModuleCtx* ctx, const char* sender_id, char* ip,
                      char* master_id, int* port, int* flags) {
          if (test_case.fail_get_cluster_node_info) {
            return VALKEYMODULE_ERR;
          }
          memcpy(ip, sender_ip.c_str(), sender_ip.length() + 1);
          *port = sender_port;
          return VALKEYMODULE_OK;
        });
  } else {
    EXPECT_CALL(
        *kMockValkeyModule,
        GetClusterNodeInfo(&fake_ctx_, testing::StrEq(sender_id), testing::_,
                           testing::_, testing::_, testing::_))
        .Times(0);
  }

  if (test_case.expect_reconcile) {
    auto mock_client = std::make_shared<MockClient>();
    EXPECT_CALL(*mock_client_pool_,
                GetClient(testing::StrEq(sender_coordinator_addr)))
        .WillOnce(testing::Return(mock_client));
    EXPECT_CALL(*mock_client, GetGlobalMetadata(testing::_))
        .WillOnce([&](GetGlobalMetadataCallback callback) {
          GetGlobalMetadataResponse response;
          if (test_case.get_global_metadata_status.ok()) {
            response.mutable_metadata()->CopyFrom(proposed_metadata);
          }
          callback(ToGrpcStatus(test_case.get_global_metadata_status),
                   response);
        });
  }

  if (!test_case.expected_callbacks.empty()) {
    // A failed callback aborts reconciliation before FT.INTERNAL_UPDATE.
    EXPECT_CALL(*kMockValkeyModule,
                Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"),
                     testing::StrEq("!Kcbb"), testing::_, testing::_,
                     testing::_, testing::_, testing::_))
        .Times(expect_failure ? 0 : test_case.expected_callbacks.size());
  }
  std::string payload = proposed_metadata.version_header().SerializeAsString();

  test_metadata_manager_->HandleClusterMessage(
      &fake_ctx_, sender_id.c_str(), kMetadataBroadcastClusterMessageReceiverId,
      reinterpret_cast<const unsigned char*>(payload.c_str()),
      payload.length());

  if (expect_failure) {
    // A failed callback is logged and rejects the proposed metadata; the
    // existing metadata must be left unchanged.
    EXPECT_THAT(callbacks_tracker, testing::UnorderedElementsAreArray(
                                       test_case.expected_callbacks));
  }

  auto actual_metadata = test_metadata_manager_->GetGlobalMetadata();
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *actual_metadata, expected_metadata));
}

static constexpr absl::string_view kV1Metadata = R"(
    version_header {
      top_level_version: 1
    }
    type_namespace_map {
      key: "my_type"
      value {
        entries {
          key: "my_id"
          value {
            version: 1
            fingerprint: 1234
            encoding_version: 1
            content {
              type_url: "type.googleapis.com/FakeType"
              value: "serialized_content_1"
            }
          }
        }
      }
    }
  )";

static constexpr absl::string_view kV2Metadata = R"(
    version_header {
      top_level_version: 2
    }
    type_namespace_map {
      key: "my_type"
      value {
        entries {
          key: "my_id"
          value {
            version: 2
            fingerprint: 2345
            encoding_version: 1
            content {
              type_url: "type.googleapis.com/FakeType"
              value: "serialized_content_2"
            }
          }
        }
      }
    }
  )";

INSTANTIATE_TEST_SUITE_P(
    MetadataManagerReconciliationTests, MetadataManagerReconciliationTest,
    ValuesIn<MetadataManagerReconciliationTestParam>({
        {
            .test_name = "NoPriorMetadata",
            .existing_metadata_pbtxt = "",
            .proposed_metadata_pbtxt = std::string(kV1Metadata),
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = std::string(kV1Metadata),
        },
        {
            .test_name = "SameVersionSamePayload",
            .existing_metadata_pbtxt = std::string(kV1Metadata),
            .proposed_metadata_pbtxt = std::string(kV1Metadata),
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .expected_metadata_pbtxt = std::string(kV1Metadata),
        },
        {
            .test_name = "NewVersionSamePayload",
            .existing_metadata_pbtxt = std::string(kV1Metadata),
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 2
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 2
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "LesserVersion",
            .existing_metadata_pbtxt = std::string(kV2Metadata),
            .proposed_metadata_pbtxt = std::string(kV1Metadata),
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .expected_metadata_pbtxt = std::string(kV2Metadata),
        },
        {
            .test_name = "GreaterVersion",
            .existing_metadata_pbtxt = std::string(kV1Metadata),
            .proposed_metadata_pbtxt = std::string(kV2Metadata),
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = std::string(kV2Metadata),
        },
        {
            .test_name = "FailedCallback",
            .existing_metadata_pbtxt = "",
            .proposed_metadata_pbtxt = std::string(kV1Metadata),
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .status_to_return = absl::InternalError("Failed"),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = "",
        },
        {
            .test_name = "NewEncodingVersion",
            .existing_metadata_pbtxt = "",
            .proposed_metadata_pbtxt = std::string(kV1Metadata),
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 2,
                        .status_to_return = absl::OkStatus(),
                        .fingerprint_to_return = 5678,
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expect_broadcast = true,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 2
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 5678
                        encoding_version: 2
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "NewEncodingVersionFingerprintFailure",
            .existing_metadata_pbtxt = "",
            .proposed_metadata_pbtxt = std::string(kV1Metadata),
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 2,
                        .status_to_return = absl::OkStatus(),
                        .fingerprint_to_return = absl::InternalError("Failed"),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_metadata_pbtxt = "",
        },
        {
            .test_name = "NoCollision",
            .existing_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id_1"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id_2"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                      }
                    }
                  }
                }
              )",
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 1,
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expect_broadcast = true,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id_2",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 2
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id_1"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                    entries {
                      key: "my_id_2"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "CollisionResolveByFingerprintAcceptProposed",
            .existing_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1111
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 9999
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                      }
                    }
                  }
                }
              )",
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 1,
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 9999
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "CollisionResolveByFingerprintAcceptExisting",
            .existing_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 9999
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1111
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                      }
                    }
                  }
                }
              )",
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 1,
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_metadata_pbtxt = R"(
                  version_header {
                    top_level_version: 1
                  }
                  type_namespace_map {
                    key: "my_type"
                    value {
                      entries {
                        key: "my_id"
                        value {
                          version: 1
                          fingerprint: 9999
                          encoding_version: 1
                          content {
                            type_url: "type.googleapis.com/FakeType"
                            value: "serialized_content_1"
                          }
                        }
                      }
                    }
                  }
                )",
        },
        {
            .test_name = "CollisionResolveByEncodingVersionAcceptProposed",
            .existing_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 9999
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1111
                        encoding_version: 2
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                      }
                    }
                  }
                }
              )",
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 1,
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = true,
                    },
                },
            .expected_metadata_pbtxt = R"(
                  version_header {
                    top_level_version: 1
                  }
                  type_namespace_map {
                    key: "my_type"
                    value {
                      entries {
                        key: "my_id"
                        value {
                          version: 1
                          fingerprint: 1111
                          encoding_version: 2
                          content {
                            type_url: "type.googleapis.com/FakeType"
                            value: "serialized_content_2"
                          }
                        }
                      }
                    }
                  }
                )",
        },
        {
            .test_name = "CollisionResolveByEncodingVersionAcceptExisting",
            .existing_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1111
                        encoding_version: 2
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 9999
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                      }
                    }
                  }
                }
              )",
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 2,
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1111
                        encoding_version: 2
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "EntryDeleted",
            .existing_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 2
                        fingerprint: 0
                        encoding_version: 0
                      }
                    }
                  }
                }
              )",
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 1,
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_callbacks =
                {
                    {
                        .type_name = "my_type",
                        .id = "my_id",
                        .has_content = false,
                    },
                },
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 2
                        fingerprint: 0
                        encoding_version: 0
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "TypeNotRegistered",
            .existing_metadata_pbtxt = "",
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                      }
                    }
                  }
                }
              )",
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 1234
                        encoding_version: 1
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "SameVersionButExistingEntryIsNewer",
            .existing_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 2
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
            .proposed_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 1
                        fingerprint: 2345
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_2"
                        }
                      }
                    }
                  }
                }
              )",
            .types_to_register =
                {
                    {
                        .type_name = "my_type",
                        .encoding_version = 2,
                        .status_to_return = absl::OkStatus(),
                    },
                },
            .get_global_metadata_status = absl::OkStatus(),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_metadata_pbtxt = R"(
                version_header {
                  top_level_version: 1
                }
                type_namespace_map {
                  key: "my_type"
                  value {
                    entries {
                      key: "my_id"
                      value {
                        version: 2
                        fingerprint: 1234
                        encoding_version: 1
                        content {
                          type_url: "type.googleapis.com/FakeType"
                          value: "serialized_content_1"
                        }
                      }
                    }
                  }
                }
              )",
        },
        {
            .test_name = "FailToGetClusterNodeInfo",
            .existing_metadata_pbtxt = std::string(kV1Metadata),
            .proposed_metadata_pbtxt = std::string(kV2Metadata),
            .fail_get_cluster_node_info = true,
            .expect_get_cluster_node_info = true,
            .expected_metadata_pbtxt = std::string(kV1Metadata),
        },
        {
            .test_name = "FailToGetGlobalMetadata",
            .existing_metadata_pbtxt = std::string(kV1Metadata),
            .proposed_metadata_pbtxt = std::string(kV2Metadata),
            .get_global_metadata_status = absl::InternalError("failure"),
            .expect_get_cluster_node_info = true,
            .expect_reconcile = true,
            .expected_metadata_pbtxt = std::string(kV1Metadata),
        },
        // Fail to get global metadata.
    }),
    [](const testing::TestParamInfo<
        MetadataManagerReconciliationTest::ParamType>& info) {
      return info.param.test_name;
    });

void MetadataManagerReconciliationTest::ExpectQueuedReconciliationSkipped(
    absl::FunctionRef<void(int& context_flags)> before_apply) {
  GlobalMetadata existing_metadata;
  GlobalMetadata proposed_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &existing_metadata));
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV2Metadata, &proposed_metadata));
  existing_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          existing_metadata.type_namespace_map()));
  proposed_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          proposed_metadata.type_namespace_map()));

  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(existing_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(&fake_ctx_, std::move(section)));
  test_metadata_manager_->OnLoadingEnded(&fake_ctx_);

  bool callback_called = false;
  test_metadata_manager_->RegisterType(
      "my_type",
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1234;
      },
      [&](const ObjName&, const google::protobuf::Any*, uint64_t, uint32_t) {
        callback_called = true;
        return absl::OkStatus();
      },
      [](auto) { return kModuleVersion; },
      [](absl::string_view, const google::protobuf::Any&)
          -> absl::StatusOr<std::optional<std::string>> {
        return std::nullopt;
      },
      vmsdk::ValkeyVersion{0, 0, 1});

  int context_flags = 0;
  ON_CALL(*kMockValkeyModule, GetContextFlags(testing::_))
      .WillByDefault([&](ValkeyModuleCtx*) { return context_flags; });

  std::string sender_id = "fake_sender";
  sender_id += std::string(VALKEYMODULE_NODE_ID_LEN - sender_id.length(), 'a');
  EXPECT_CALL(
      *kMockValkeyModule,
      GetClusterNodeInfo(&fake_ctx_, testing::StrEq(sender_id), testing::_,
                         testing::_, testing::_, testing::_))
      .WillOnce(
          [](ValkeyModuleCtx*, const char*, char* ip, char*, int* port, int*) {
            strcpy(ip, "127.0.0.1");
            *port = 1234;
            return VALKEYMODULE_OK;
          });

  auto mock_client = std::make_shared<MockClient>();
  EXPECT_CALL(*mock_client_pool_, GetClient(testing::StrEq("127.0.0.1:21528")))
      .WillOnce(testing::Return(mock_client));
  GetGlobalMetadataCallback metadata_callback;
  EXPECT_CALL(*mock_client, GetGlobalMetadata(testing::_))
      .WillOnce([&](GetGlobalMetadataCallback callback) {
        metadata_callback = std::move(callback);
      });

  EXPECT_CALL(*kMockValkeyModule,
              Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"),
                   testing::StrEq("!Kcbb"), testing::_, testing::_, testing::_,
                   testing::_, testing::_))
      .Times(0);

  ValkeyModuleEventLoopOneShotFunc pending_callback = nullptr;
  void* pending_data = nullptr;
  EXPECT_CALL(*kMockValkeyModule, EventLoopAddOneShot(testing::_, testing::_))
      .WillOnce([&](ValkeyModuleEventLoopOneShotFunc callback, void* data) {
        pending_callback = callback;
        pending_data = data;
        return VALKEYMODULE_OK;
      });

  std::string payload = proposed_metadata.version_header().SerializeAsString();
  test_metadata_manager_->HandleClusterMessage(
      &fake_ctx_, sender_id.c_str(), kMetadataBroadcastClusterMessageReceiverId,
      reinterpret_cast<const unsigned char*>(payload.c_str()),
      payload.length());
  ASSERT_TRUE(metadata_callback);

  GetGlobalMetadataResponse response;
  response.mutable_metadata()->CopyFrom(proposed_metadata);
  std::thread callback_thread(
      [&] { metadata_callback(ToGrpcStatus(absl::OkStatus()), response); });
  callback_thread.join();

  ASSERT_NE(pending_callback, nullptr);
  before_apply(context_flags);
  pending_callback(pending_data);

  EXPECT_FALSE(callback_called);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), existing_metadata));
}

TEST_F(MetadataManagerReconciliationTest,
       RepairsLegacyPeerKeysBeforeForwarding) {
  test_metadata_manager_->RegisterType(
      kSchemaManagerMetadataTypeName,
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1234;
      },
      [](const ObjName& name, const google::protobuf::Any* content, uint64_t,
         uint32_t) {
        EXPECT_EQ(name.GetDbNum(), content ? 0u : 2u);
        EXPECT_EQ(name.GetName(), content ? "{1}idx" : "other");
        return absl::OkStatus();
      },
      [](auto) { return kModuleVersion; }, SchemaManager::NormalizeMetadataId);

  GetGlobalMetadataResponse response;
  auto* metadata = response.mutable_metadata();
  auto* entries =
      (*metadata->mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
          .mutable_entries();
  data_model::IndexSchema schema;
  schema.set_name("{1}idx");
  schema.set_db_num(0);
  auto& legacy = (*entries)["{1}idx"];
  legacy.mutable_content()->PackFrom(schema);
  legacy.set_encoding_version(kModuleVersion);
  legacy.set_version(1);
  metadata->mutable_version_header()->set_top_level_version(1);
  metadata->mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          metadata->type_namespace_map()));

  std::string sender_id(VALKEYMODULE_NODE_ID_LEN, 'a');
  EXPECT_CALL(
      *kMockValkeyModule,
      GetClusterNodeInfo(testing::_, testing::StrEq(sender_id), testing::_,
                         testing::_, testing::_, testing::_))
      .Times(4)
      .WillRepeatedly(
          [](ValkeyModuleCtx*, const char*, char* ip, char*, int* port, int*) {
            strcpy(ip, "127.0.0.1");
            *port = 1234;
            return VALKEYMODULE_OK;
          });
  auto client = std::make_shared<MockClient>();
  EXPECT_CALL(*mock_client_pool_, GetClient(testing::StrEq("127.0.0.1:21528")))
      .Times(4)
      .WillRepeatedly(testing::Return(client));
  EXPECT_CALL(*client, GetGlobalMetadata(testing::_))
      .Times(4)
      .WillRepeatedly([&](GetGlobalMetadataCallback callback) {
        auto reply = response;
        callback(grpc::Status::OK, reply);
      });
  auto* reply = reinterpret_cast<ValkeyModuleCallReply*>(0x1234);
  ON_CALL(*kMockValkeyModule, CallReplyType(reply))
      .WillByDefault(testing::Return(VALKEYMODULE_REPLY_STRING));
  EXPECT_CALL(*kMockValkeyModule,
              Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"),
                   testing::StrEq("!Kcbb"), testing::StrEq("{0}{1}idx"),
                   testing::_, testing::_, testing::_, testing::_))
      .WillOnce(testing::Return(reply));

  auto header = metadata->version_header().SerializeAsString();
  test_metadata_manager_->HandleClusterMessage(
      &fake_ctx_, sender_id.c_str(), kMetadataBroadcastClusterMessageReceiverId,
      reinterpret_cast<const unsigned char*>(header.data()), header.size());

  auto stored = test_metadata_manager_->GetGlobalMetadata();
  const auto& stored_entries =
      stored->type_namespace_map().at(kSchemaManagerMetadataTypeName).entries();
  EXPECT_FALSE(stored_entries.contains("{1}idx"));
  EXPECT_TRUE(stored_entries.contains("{0}{1}idx"));
  EXPECT_EQ(stored->version_header().top_level_version(), 2);

  // A newer revision on the legacy key does not prove a shared history.
  legacy.set_version(9);
  legacy.set_fingerprint(123);
  metadata->mutable_version_header()->set_top_level_version(10);
  metadata->mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          metadata->type_namespace_map()));
  header = metadata->version_header().SerializeAsString();
  test_metadata_manager_->HandleClusterMessage(
      &fake_ctx_, sender_id.c_str(), kMetadataBroadcastClusterMessageReceiverId,
      reinterpret_cast<const unsigned char*>(header.data()), header.size());
  auto after_conflict = test_metadata_manager_->GetGlobalMetadata();
  const auto& retained = after_conflict->type_namespace_map()
                             .at(kSchemaManagerMetadataTypeName)
                             .entries();
  EXPECT_EQ(retained.at("{0}{1}idx").version(), 1);
  EXPECT_EQ(after_conflict->version_header().top_level_fingerprint(),
            stored->version_header().top_level_fingerprint());

  // A delete marker elsewhere in the old map can name a different index
  // when decoded by the receiver.
  (*entries)["{2}other"].set_version(11);
  metadata->mutable_version_header()->set_top_level_version(12);
  header = metadata->version_header().SerializeAsString();
  test_metadata_manager_->HandleClusterMessage(
      &fake_ctx_, sender_id.c_str(), kMetadataBroadcastClusterMessageReceiverId,
      reinterpret_cast<const unsigned char*>(header.data()), header.size());
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *after_conflict, *test_metadata_manager_->GetGlobalMetadata()));
  auto* target = (*entries)["{2}other"].mutable_deleted_index();
  target->set_db_num(2);
  target->set_index_name("other");
  metadata->mutable_version_header()->set_top_level_version(13);
  header = metadata->version_header().SerializeAsString();
  EXPECT_CALL(*kMockValkeyModule,
              Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"),
                   testing::StrEq("!Kcbb"), testing::StrEq("{2}other"),
                   testing::_, testing::_, testing::_, testing::_))
      .WillOnce(testing::Return(reply));
  test_metadata_manager_->HandleClusterMessage(
      &fake_ctx_, sender_id.c_str(), kMetadataBroadcastClusterMessageReceiverId,
      reinterpret_cast<const unsigned char*>(header.data()), header.size());
  auto identified = test_metadata_manager_->GetGlobalMetadata();
  EXPECT_EQ(identified->type_namespace_map()
                .at(kSchemaManagerMetadataTypeName)
                .entries()
                .at("{2}other")
                .deleted_index()
                .db_num(),
            2u);
}

TEST_F(MetadataManagerReconciliationTest,
       SkipsQueuedReconciliationAfterDemotion) {
  ExpectQueuedReconciliationSkipped(
      [](int& context_flags) { context_flags = VALKEYMODULE_CTX_FLAGS_SLAVE; });
}

TEST_F(MetadataManagerReconciliationTest,
       SkipsQueuedReconciliationWhileWritesPaused) {
  ExpectQueuedReconciliationSkipped([](int&) {
    EXPECT_CALL(*kMockValkeyModule, AvoidReplicaTraffic())
        .WillOnce(testing::Return(1));
  });
}

class MetadataManagerTest : public vmsdk::ValkeyTest {
 public:
  ValkeyModuleCtx* fake_ctx = reinterpret_cast<ValkeyModuleCtx*>(0xBADF00D0);
  std::unique_ptr<MockMetadataManager> test_metadata_manager_;
  std::unique_ptr<MockClientPool> mock_client_pool_;

 protected:
  void SetUp() override {
    vmsdk::ValkeyTest::SetUp();
    mock_client_pool_ = std::make_unique<MockClientPool>();
    ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
        .WillByDefault(testing::Return(fake_ctx));
    ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
        .WillByDefault(testing::Return());
    test_metadata_manager_ =
        std::make_unique<MockMetadataManager>(fake_ctx, *mock_client_pool_);
  }
  void TearDown() override {
    test_metadata_manager_.reset();
    mock_client_pool_.reset();
    vmsdk::ValkeyTest::TearDown();
  }
};

TEST_F(MetadataManagerTest, CompatibleMinimumVersionIgnoresHighCounter) {
  GlobalMetadata proposed_metadata;
  auto* header = proposed_metadata.mutable_version_header();
  header->set_top_level_version(kModuleVersion.ToInt() + 1);
  header->set_top_level_min_version(kModuleVersion.ToInt());

  VMSDK_EXPECT_OK(
      test_metadata_manager_->ReconcileMetadata(proposed_metadata, "test"));
}

TEST_F(MetadataManagerTest, IncompatibleMinimumVersionIsRejected) {
  GlobalMetadata proposed_metadata;
  proposed_metadata.mutable_version_header()->set_top_level_min_version(
      kModuleVersion.ToInt() + 1);

  EXPECT_FALSE(
      test_metadata_manager_->ReconcileMetadata(proposed_metadata, "test")
          .ok());
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), GlobalMetadata()));
}

TEST_F(MetadataManagerTest, TestBroadcastMetadata) {
  GlobalMetadata existing_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &existing_metadata));
  existing_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          existing_metadata.type_namespace_map()));

  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(existing_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section)));

  test_metadata_manager_->OnLoadingEnded(fake_ctx);

  std::string version_header_str =
      existing_metadata.version_header().SerializeAsString();

  // Expect SendClusterMessage to be called with nullptr (broadcast to all)
  EXPECT_CALL(
      *kMockValkeyModule,
      SendClusterMessage(
          fake_ctx, nullptr,
          coordinator::kMetadataBroadcastClusterMessageReceiverId,
          testing::StrEq(version_header_str), version_header_str.size()))
      .Times(1)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));

  test_metadata_manager_->BroadcastMetadata(fake_ctx);
}

TEST_F(MetadataManagerTest, TestLoadMetadataDuringReplicationStagesChanges) {
  GlobalMetadata new_metadata;

  test_metadata_manager_->OnReplicationLoadStart(fake_ctx);

  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(kV1Metadata,
                                                            &new_metadata));
  new_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          new_metadata.type_namespace_map()));
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(new_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section)));

  // Should still be empty
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), GlobalMetadata()));

  // Now load and validate it is as expected
  test_metadata_manager_->OnLoadingEnded(fake_ctx);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), new_metadata));
}

TEST_F(MetadataManagerTest, TestLoadMetadataNoReplicationDoesNotStageChanges) {
  GlobalMetadata new_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(kV1Metadata,
                                                            &new_metadata));
  new_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          new_metadata.type_namespace_map()));
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(new_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section)));

  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), new_metadata));

  // Should not be deleted after loading ended
  test_metadata_manager_->OnLoadingEnded(fake_ctx);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), new_metadata));
}

TEST_F(MetadataManagerTest, TestLoadRecomputesFingerprint) {
  GlobalMetadata new_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(kV1Metadata,
                                                            &new_metadata));
  new_metadata.mutable_version_header()->set_top_level_fingerprint(20241023);
  test_metadata_manager_->OnReplicationLoadStart(fake_ctx);

  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(new_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section)));

  // Should still be empty
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), GlobalMetadata()));
  // Now load and validate it is as expected
  test_metadata_manager_->OnLoadingEnded(fake_ctx);

  // Set the fingerprint to the expected value now for comparison.
  new_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          new_metadata.type_namespace_map()));
  // Version should be bumped as the fingerprint changed.
  new_metadata.mutable_version_header()->set_top_level_version(2);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), new_metadata));
}

TEST_F(MetadataManagerTest, TestLoadWithExistingState) {
  // Load the existing metadata with two entries.
  GlobalMetadata existing_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &existing_metadata));
  auto initial_entries =
      (*existing_metadata.mutable_type_namespace_map())["my_type"]
          .mutable_entries();
  (*initial_entries)["my_id_2"] = (*initial_entries)["my_id"];
  existing_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          existing_metadata.type_namespace_map()));
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(existing_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section)));
  test_metadata_manager_->OnLoadingEnded(fake_ctx);

  // We set the new metadata to replace one entry, and add a new one.
  GlobalMetadata new_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(kV2Metadata,
                                                            &new_metadata));
  auto new_entries =
      (*new_metadata.mutable_type_namespace_map())["my_type"].mutable_entries();
  (*new_entries)["my_id_3"] = (*new_entries)["my_id"];
  new_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          new_metadata.type_namespace_map()));

  // We expect the new metadata to be a merge of the two, with a new version.
  GlobalMetadata expected_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV2Metadata, &expected_metadata));
  auto expected_entries =
      (*expected_metadata.mutable_type_namespace_map())["my_type"]
          .mutable_entries();
  (*expected_entries)["my_id_3"] = (*new_entries)["my_id_3"];
  (*expected_entries)["my_id_2"] = (*initial_entries)["my_id_2"];
  expected_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          expected_metadata.type_namespace_map()));
  expected_metadata.mutable_version_header()->set_top_level_version(3);

  auto new_section = std::make_unique<data_model::RDBSection>();
  new_section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  new_section->mutable_global_metadata_contents()->CopyFrom(new_metadata);
  new_section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(fake_ctx, std::move(new_section)));
  test_metadata_manager_->OnLoadingEnded(fake_ctx);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), expected_metadata));
}

TEST_F(MetadataManagerTest, TestSave) {
  GlobalMetadata existing_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &existing_metadata));
  existing_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          existing_metadata.type_namespace_map()));

  auto fake_rdb_io = reinterpret_cast<ValkeyModuleIO*>(0xBADF00D1);
  SafeRDB fake_rdb(fake_rdb_io);
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(existing_metadata);
  section->set_supplemental_count(0);
  data_model::RDBSection expected_section;
  expected_section.CopyFrom(*section);
  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section)));
  test_metadata_manager_->OnLoadingEnded(fake_ctx);

  EXPECT_CALL(
      *kMockValkeyModule,
      SaveStringBuffer(fake_rdb_io,
                       testing::StrEq(expected_section.SerializeAsString()),
                       expected_section.SerializeAsString().size()))
      .Times(1);
  VMSDK_EXPECT_OK(test_metadata_manager_->SaveMetadata(
      fake_ctx, &fake_rdb, VALKEYMODULE_AUX_AFTER_RDB));
}

TEST_F(MetadataManagerTest, TestSaveWrongTimeIsNoOp) {
  auto fake_rdb_io = reinterpret_cast<ValkeyModuleIO*>(0xBADF00D1);
  EXPECT_CALL(*kMockValkeyModule,
              SaveStringBuffer(fake_rdb_io, testing::_, testing::_))
      .Times(0);
  SafeRDB fake_rdb(fake_rdb_io);

  VMSDK_EXPECT_OK(test_metadata_manager_->SaveMetadata(
      fake_ctx, &fake_rdb, VALKEYMODULE_AUX_BEFORE_RDB));
}

class MetadataManagerTimestampTest : public MetadataManagerTest {
 protected:
  void SetUp() override {
    MetadataManagerTest::SetUp();
    // Mock ValkeyModule_Milliseconds to control time in tests
    mock_current_time_ = 1000000;  // Start at 1000000 milliseconds
    ON_CALL(*kMockValkeyModule, Milliseconds())
        .WillByDefault(testing::Return(mock_current_time_));
  }

  void AdvanceTime(mstime_t delta_ms) {
    mock_current_time_ += delta_ms;
    ON_CALL(*kMockValkeyModule, Milliseconds())
        .WillByDefault(testing::Return(mock_current_time_));
  }

  mstime_t mock_current_time_{0};
};

TEST_F(MetadataManagerTimestampTest, TestTimestampInitialization) {
  // Initially, no metadata has been received, should return -1
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            -1);
}

TEST_F(MetadataManagerTimestampTest,
       TestTimestampUpdateOnSuccessfulReconciliation) {
  GlobalMetadata proposed_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &proposed_metadata));

  // Initially, no metadata has been received
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            -1);

  // Reconcile metadata successfully
  VMSDK_EXPECT_OK(
      test_metadata_manager_->ReconcileMetadata(proposed_metadata, "test"));

  // Now should return 0 (current time - current time = 0)
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            0);

  // Advance time by 30000 milliseconds
  AdvanceTime(30000);

  // Should now return 30000 milliseconds
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            30000);
}

TEST_F(MetadataManagerTimestampTest, TestTimestampCalculation) {
  GlobalMetadata proposed_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &proposed_metadata));

  // Reconcile metadata at time 1000000ms
  VMSDK_EXPECT_OK(
      test_metadata_manager_->ReconcileMetadata(proposed_metadata, "test"));

  // Test various time differences
  struct TestCase {
    mstime_t time_advance_ms;
    long long expected_seconds;
  };

  std::vector<mstime_t> test_cases = {
      0,        // Same time
      1000,     // 1 second
      5500,     // 5.5 seconds
      60000,    // 1 minute
      3600000,  // 1 hour
  };

  for (const auto& test_case : test_cases) {
    AdvanceTime(test_case);
    EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
              test_case)
        << "Failed for time advance: " << test_case << "ms";
    // Reset time for next test
    mock_current_time_ = 1000000;
    ON_CALL(*kMockValkeyModule, Milliseconds())
        .WillByDefault(testing::Return(mock_current_time_));
  }
}

TEST_F(MetadataManagerTimestampTest,
       TestMultipleReconciliationsUpdateTimestamp) {
  GlobalMetadata metadata1, metadata2;
  ASSERT_TRUE(
      google::protobuf::TextFormat::ParseFromString(kV1Metadata, &metadata1));
  ASSERT_TRUE(
      google::protobuf::TextFormat::ParseFromString(kV2Metadata, &metadata2));

  // First reconciliation at time 1000000ms
  VMSDK_EXPECT_OK(
      test_metadata_manager_->ReconcileMetadata(metadata1, "test  "));
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            0);

  // Advance time by 10000 milliseconds
  AdvanceTime(10000);
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            10000);

  // Second reconciliation - should update timestamp to current time
  VMSDK_EXPECT_OK(test_metadata_manager_->ReconcileMetadata(metadata2, "test"));
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            0);

  // Advance time again
  AdvanceTime(5000);
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            5000);
}

/*
TEST_F(MetadataManagerTimestampTest,
       TestReconciliationWithCallbackFailureStillUpdatesTimestamp) {
  // Test that even if callback fails, the timestamp is still updated
  // because reconciliation itself succeeded

  GlobalMetadata proposed_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &proposed_metadata));

  EXPECT_CALL(*kMockValkeyModule,
              Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"),
                   testing::StrEq("!Kcbb"), testing::_, testing::_, testing::_,
                   testing::_, testing::_))
      .WillOnce(testing::Return(nullptr));

  // Reconciliation should fail due to FT.INTERNAL_UPDATE failure
  auto status =
      test_metadata_manager_->ReconcileMetadata(proposed_metadata, "test");
  EXPECT_FALSE(status.ok());

  // But timestamp should not be updated since reconciliation failed
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            -1);
}
*/

TEST_F(MetadataManagerTimestampTest, TestConcurrentAccess) {
  // This test verifies that the atomic operations work correctly with real
  // concurrent access
  GlobalMetadata proposed_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &proposed_metadata));

  // First, reconcile some metadata so we have a valid timestamp
  VMSDK_EXPECT_OK(
      test_metadata_manager_->ReconcileMetadata(proposed_metadata, "test"));

  constexpr int kNumThreads = 8;
  constexpr int kCallsPerThread = 100;

  std::vector<std::thread> threads;
  threads.reserve(kNumThreads);
  std::vector<std::vector<long long>> results(kNumThreads);

  // Launch multiple threads that concurrently read the timestamp
  for (int i = 0; i < kNumThreads; ++i) {
    threads.emplace_back([&, i]() {
      for (int j = 0; j < kCallsPerThread; ++j) {
        results[i].push_back(
            test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata());
        // Small delay to allow for potential timing differences
        std::this_thread::sleep_for(std::chrono::microseconds(1));
      }
    });
  }

  // Wait for all threads to complete
  for (auto& thread : threads) {
    thread.join();
  }

  // Verify that all results are valid (>= 0) and increasing over time
  // Since we use absl::Now(), values should be monotonically increasing
  for (int i = 0; i < kNumThreads; ++i) {
    for (long long result : results[i]) {
      EXPECT_GE(result, 0) << "Thread " << i << " got invalid timestamp";
    }
    // Check that within each thread, timestamps are non-decreasing
    for (size_t j = 1; j < results[i].size(); ++j) {
      EXPECT_GE(results[i][j], results[i][j - 1])
          << "Thread " << i
          << " got decreasing timestamps: " << results[i][j - 1] << " -> "
          << results[i][j];
    }
  }

  // Test that the timestamp getter remains thread-safe and valid
  EXPECT_GE(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            0);
}

TEST_F(MetadataManagerTimestampTest, TestTimestampPersistsAcrossLoadMetadata) {
  // Test that timestamp tracking works correctly with LoadMetadata operations
  GlobalMetadata proposed_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &proposed_metadata));

  // First reconciliation
  VMSDK_EXPECT_OK(
      test_metadata_manager_->ReconcileMetadata(proposed_metadata, "test"));
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            0);

  // Advance time
  AdvanceTime(15000);
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            15000);

  // Load metadata (which calls ReconcileMetadata internally)
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(proposed_metadata);
  section->set_supplemental_count(0);

  VMSDK_EXPECT_OK(
      test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section)));

  // Timestamp should be updated to current time
  EXPECT_EQ(test_metadata_manager_->GetMilliSecondsSinceLastHealthyMetadata(),
            0);
}

TEST_F(MetadataManagerTest, IndexName) {
  for (std::string prefix : {"", "a", "abc", "{", "}"}) {
    for (std::string hash_tag : {"", "{a}", "{b}", "{}"}) {
      for (std::string suffix : {"", "x", "xy", "{", "}", "{}"}) {
        for (uint32_t db_num : {0, 1}) {
          std::string id = prefix + hash_tag + suffix;
          //
          // Construct a IndexName
          //
          std::string encoded = ObjName(db_num, id).Encode();
          //
          // Now reverse it and compare equality
          //
          auto decoded = ObjName::Decode(encoded);
          EXPECT_EQ(id, decoded.GetName());
          EXPECT_EQ(db_num, decoded.GetDbNum());
          //
          // And re-forward it
          //
          auto re_forward =
              ObjName(decoded.GetDbNum(), decoded.GetName()).Encode();
          EXPECT_EQ(re_forward, encoded);
        }
      }
    }
  }
}

class MetadataManagerValidateTest : public MetadataManagerTest {
 protected:
  void SetUp() override {
    MetadataManagerTest::SetUp();
    test_metadata_manager_->RegisterType(
        "my_type",
        [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
          return 1234;
        },
        [this](const ObjName&, const google::protobuf::Any*, uint64_t,
               uint32_t) {
          update_called_ = true;
          return absl::OkStatus();
        },
        [](auto) { return kModuleVersion; },
        [this](absl::string_view id, const google::protobuf::Any&)
            -> absl::StatusOr<std::optional<std::string>> {
          validated_.emplace_back(id);
          if (!validate_status_.ok()) {
            return validate_status_;
          }
          return std::nullopt;
        });
  }

  static GlobalMetadataEntry EntryWithContent() {
    GlobalMetadataEntry entry;
    entry.set_version(1);
    entry.mutable_content()->PackFrom(GlobalMetadataVersionHeader());
    return entry;
  }

  absl::Status Load(absl::string_view id, const GlobalMetadataEntry& entry) {
    auto section = std::make_unique<data_model::RDBSection>();
    section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
    (*(*section->mutable_global_metadata_contents()
            ->mutable_type_namespace_map())["my_type"]
          .mutable_entries())[std::string(id)] = entry;
    section->set_supplemental_count(0);
    return test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section));
  }

  absl::Status validate_status_ = absl::OkStatus();
  bool update_called_ = false;
  std::vector<std::string> validated_;
};

TEST_F(MetadataManagerValidateTest, CreateEntryOnReplicaRejectsInvalidEntry) {
  validate_status_ = absl::InvalidArgumentError("bad");
  auto entry = EntryWithContent();
  GlobalMetadataVersionHeader header;
  header.set_top_level_version(5);

  auto status = test_metadata_manager_->CreateEntryOnReplica(
      fake_ctx, "my_type", "{3}idx", &entry, &header);

  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(validated_, testing::ElementsAre("{3}idx"));
  EXPECT_FALSE(update_called_);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), GlobalMetadata()));
}

TEST_F(MetadataManagerValidateTest, LoadMetadataRejectsInvalidEntry) {
  validate_status_ = absl::InvalidArgumentError("bad");

  auto status = Load("idx", EntryWithContent());

  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(validated_, testing::ElementsAre("idx"));
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), GlobalMetadata()));
}

TEST_F(MetadataManagerValidateTest, LoadMetadataDuringReplicationRejects) {
  validate_status_ = absl::InvalidArgumentError("bad");
  test_metadata_manager_->OnReplicationLoadStart(fake_ctx);

  EXPECT_EQ(Load("idx", EntryWithContent()).code(),
            absl::StatusCode::kInvalidArgument);
  test_metadata_manager_->OnLoadingEnded(fake_ctx);

  // The rejected entry was never staged, so nothing is applied at load end.
  EXPECT_TRUE(test_metadata_manager_->GetGlobalMetadata()
                  ->type_namespace_map()
                  .empty());
}

TEST_F(MetadataManagerValidateTest, LoadMetadataAcceptsValidEntry) {
  VMSDK_EXPECT_OK(Load("{2}idx", EntryWithContent()));
  EXPECT_THAT(validated_, testing::ElementsAre("{2}idx"));
}

TEST_F(MetadataManagerValidateTest, TombstoneIsNotValidated) {
  validate_status_ = absl::InvalidArgumentError("bad");
  GlobalMetadataEntry tombstone;
  tombstone.set_version(2);

  VMSDK_EXPECT_OK(Load("idx", tombstone));
  EXPECT_TRUE(validated_.empty());
}

TEST_F(MetadataManagerTest, Db0NameWithDbTagGetsItsDbNumber) {
  // A DB 0 name that starts with a tag of digits gets the prefix "{0}".
  for (std::string name : {"{1}idx", "{0}idx", "{01}idx"}) {
    std::string encoded = ObjName(0, name).Encode();
    EXPECT_EQ("{0}" + name, encoded);
    auto decoded = ObjName::Decode(encoded);
    EXPECT_EQ(0, decoded.GetDbNum());
    EXPECT_EQ(name, decoded.GetName());
  }
  // Other names keep their ids.
  EXPECT_EQ("idx", ObjName(0, "idx").Encode());
  EXPECT_EQ("{a}idx", ObjName(0, "{a}idx").Encode());
  EXPECT_EQ("idx{1}", ObjName(0, "idx{1}").Encode());
  EXPECT_EQ("{12-x}idx", ObjName(0, "{12-x}idx").Encode());
  EXPECT_EQ("{1}idx", ObjName(1, "idx").Encode());
}

TEST_F(MetadataManagerTest, DecodeReadsOnlyDigitsUpToIntMaxAsDbNumber) {
  auto decoded = ObjName::Decode("{2147483647}idx");
  EXPECT_EQ(2147483647, decoded.GetDbNum());
  EXPECT_EQ("idx", decoded.GetName());
  // Any other tag is part of a DB 0 name. No Valkey database number is above
  // INT_MAX.
  for (std::string id :
       {std::string("{2147483648}idx"), std::string("{4294967297}idx"),
        "{" + std::string(30, '9') + "}idx", std::string("{1abc}def"),
        std::string("{12-x}idx"), std::string("{ 1}idx"),
        std::string("{+1}idx"), std::string("{-1}idx"), std::string("{}idx"),
        std::string("{1idx"), std::string("abc{123}def"),
        std::string("a{1}idx"), std::string("idx{1}")}) {
    decoded = ObjName::Decode(id);
    EXPECT_EQ(0, decoded.GetDbNum());
    EXPECT_EQ(id, decoded.GetName());
    EXPECT_EQ(id, ObjName(0, id).Encode());
  }
}

TEST_F(MetadataManagerTest, ReplicaAppliesDeleteWithOptionalIndexIdentity) {
  ON_CALL(*kMockValkeyModule, GetContextFlags(fake_ctx))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_SLAVE));
  std::vector<CallbackResult> calls;
  test_metadata_manager_->RegisterType(
      kSchemaManagerMetadataTypeName, {},
      [&](const ObjName& name, const google::protobuf::Any* content, uint64_t,
          uint32_t revision) {
        EXPECT_EQ(revision, 1u);
        calls.push_back({"index", name.GetDbNum(), std::string(name.GetName()),
                         content != nullptr});
        return absl::OkStatus();
      },
      {}, {});

  // Captured revision-1 drops. Optional field 6 contains db_num (1) and
  // index_name (2). DB 0 is the protobuf default and has no wire bytes.
  struct Example {
    const char* key;
    const char* wire;
    uint32_t db;
    const char* name;
  };
  for (const Example& e : {
           Example{"{0}{1}idx", "\x08\x01", 0, "{1}idx"},
           Example{"{0}{1}idx", "\x08\x01\x32\x08\x12\x06{1}idx", 0, "{1}idx"},
           Example{"{1}idx", "\x08\x01", 1, "idx"},
           Example{"{1}idx", "\x08\x01\x32\x07\x08\x01\x12\x03idx", 1, "idx"},
       }) {
    SCOPED_TRACE(e.key);
    GlobalMetadataEntry entry;
    ASSERT_TRUE(entry.ParseFromString(e.wire));
    GlobalMetadataVersionHeader header;
    calls.clear();
    VMSDK_EXPECT_OK(test_metadata_manager_->CreateEntryOnReplica(
        fake_ctx, kSchemaManagerMetadataTypeName, e.key, &entry, &header));
    const CallbackResult expected{"index", e.db, e.name, false};
    EXPECT_THAT(calls, testing::ElementsAre(expected));
    auto metadata = test_metadata_manager_->GetGlobalMetadata();
    EXPECT_EQ(metadata->type_namespace_map()
                  .at(kSchemaManagerMetadataTypeName)
                  .entries()
                  .at(e.key)
                  .SerializeAsString(),
              e.wire);
  }
}

TEST_F(MetadataManagerTest, ExplicitDeleteAtCorrectedLegacyKey) {
  test_metadata_manager_->RegisterType(kSchemaManagerMetadataTypeName, {}, {},
                                       {}, SchemaManager::NormalizeMetadataId);
  data_model::RDBSection backup;
  backup.set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  auto* entries =
      (*backup.mutable_global_metadata_contents()
            ->mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
          .mutable_entries();
  data_model::IndexSchema schema;
  schema.set_name("{1}idx");
  (*entries)["{1}idx"].mutable_content()->PackFrom(schema);
  auto& marker = (*entries)["{0}{1}idx"];
  marker.set_version(1);
  marker.mutable_deleted_index()->set_index_name("{1}idx");

  // An index section for the same name contradicts the explicit delete.
  EXPECT_EQ(test_metadata_manager_
                ->LoadMetadata(fake_ctx,
                               std::make_unique<data_model::RDBSection>(backup),
                               {"{1}idx"})
                .code(),
            absl::StatusCode::kFailedPrecondition);
  EXPECT_TRUE(test_metadata_manager_->GetGlobalMetadata()
                  ->type_namespace_map()
                  .empty());

  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::make_unique<data_model::RDBSection>(backup)));
  auto restored = test_metadata_manager_->GetGlobalMetadata();
  const auto& stored = restored->type_namespace_map()
                           .at(kSchemaManagerMetadataTypeName)
                           .entries();
  ASSERT_EQ(stored.size(), 1);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      stored.at("{0}{1}idx"), marker));
}

TEST_F(MetadataManagerTest, SavesNamedDeleteOnlyWhenAnotherIndexNeedsMetadata) {
  const ObjName index(0, "{1}idx");
  GlobalMetadata created;
  auto& live =
      (*(*created.mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
            .mutable_entries())[index.Encode()];
  data_model::IndexSchema schema;
  schema.set_name(index.GetName());
  live.mutable_content()->PackFrom(schema);
  VMSDK_EXPECT_OK(test_metadata_manager_->ReconcileMetadata(
      created, "create", /*trigger_callbacks=*/false));
  VMSDK_EXPECT_OK(test_metadata_manager_->DeleteEntry(
      kSchemaManagerMetadataTypeName, index));

  FakeSafeRDB empty;
  VMSDK_EXPECT_OK(test_metadata_manager_->SaveMetadata(
      fake_ctx, &empty, VALKEYMODULE_AUX_AFTER_RDB));
  EXPECT_TRUE(empty.buffer_.str().empty());

  GlobalMetadata sibling;
  schema.set_name("products");
  (*(*sibling.mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
        .mutable_entries())["products"]
      .mutable_content()
      ->PackFrom(schema);
  VMSDK_EXPECT_OK(test_metadata_manager_->ReconcileMetadata(
      sibling, "create products", /*trigger_callbacks=*/false));

  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK(test_metadata_manager_->SaveMetadata(
      fake_ctx, &rdb, VALKEYMODULE_AUX_AFTER_RDB));
  ASSERT_GT(rdb.buffer_.str().size(), 0u);
  auto bytes = rdb.LoadString();
  ASSERT_TRUE(bytes.ok());
  auto section = std::make_unique<data_model::RDBSection>();
  ASSERT_TRUE(
      section->ParseFromString(std::string(vmsdk::ToStringView(bytes->get()))));
  MockMetadataManager restarted(fake_ctx, *mock_client_pool_);
  VMSDK_EXPECT_OK(restarted.LoadMetadata(fake_ctx, std::move(section)));
  VMSDK_EXPECT_OK(restarted.ReconcileMetadata(created, "stale peer", false));
  auto metadata = restarted.GetGlobalMetadata();
  const auto& marker = metadata->type_namespace_map()
                           .at(kSchemaManagerMetadataTypeName)
                           .entries()
                           .at("{0}{1}idx");
  EXPECT_EQ(marker.version(), 1u);
  EXPECT_FALSE(marker.has_content());
  ASSERT_TRUE(marker.has_deleted_index());
  EXPECT_EQ(marker.deleted_index().db_num(), 0u);
  EXPECT_EQ(marker.deleted_index().index_name(), "{1}idx");

  live.set_version(2);
  VMSDK_EXPECT_OK(restarted.ReconcileMetadata(created, "recreated", false));
  EXPECT_TRUE(
      restarted.GetEntryContent(kSchemaManagerMetadataTypeName, index).ok());
}

TEST_F(MetadataManagerTest, EqualPeerRevisionKeepsDeleteIdentity) {
  GlobalMetadata bare;
  auto& entry =
      (*(*bare.mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
            .mutable_entries())["{1}idx"];
  entry.set_version(1);
  GlobalMetadata typed = bare;
  auto* target =
      (*(*typed.mutable_type_namespace_map())[kSchemaManagerMetadataTypeName]
            .mutable_entries())["{1}idx"]
          .mutable_deleted_index();
  target->set_db_num(1);
  target->set_index_name("idx");
  VMSDK_EXPECT_OK(
      test_metadata_manager_->ReconcileMetadata(bare, "first drop", false));
  EXPECT_CALL(*kMockValkeyModule,
              Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"), testing::_,
                   testing::_, testing::_, testing::_, testing::_, testing::_))
      .Times(0);
  for (const auto* repeat : {&typed, &bare}) {
    VMSDK_EXPECT_OK(
        test_metadata_manager_->ReconcileMetadata(*repeat, "same drop"));
    auto result = test_metadata_manager_->GetGlobalMetadata();
    const auto& stored = result->type_namespace_map()
                             .at(kSchemaManagerMetadataTypeName)
                             .entries()
                             .at("{1}idx");
    EXPECT_EQ(stored.deleted_index().db_num(), 1u);
    EXPECT_EQ(stored.deleted_index().index_name(), "idx");
  }
}

TEST_F(MetadataManagerTest, RejectsInconsistentDeleteBeforeReplicaOrRdbApply) {
  GlobalMetadataEntry marker;
  marker.mutable_deleted_index()->set_index_name("{1}idx");
  GlobalMetadataVersionHeader header;
  const auto verify_rejected = [&](absl::string_view type, const char* key) {
    EXPECT_EQ(test_metadata_manager_
                  ->CreateEntryOnReplica(fake_ctx, type, key, &marker, &header)
                  .code(),
              absl::StatusCode::kInvalidArgument);
    auto section = std::make_unique<data_model::RDBSection>();
    section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
    auto* entries = (*section->mutable_global_metadata_contents()
                          ->mutable_type_namespace_map())[type]
                        .mutable_entries();
    (*entries)["products"].set_version(1);
    (*entries)[key] = marker;
    EXPECT_EQ(test_metadata_manager_->LoadMetadata(fake_ctx, std::move(section))
                  .code(),
              absl::StatusCode::kInvalidArgument);
    EXPECT_TRUE(test_metadata_manager_->GetGlobalMetadata()
                    ->type_namespace_map()
                    .empty());
  };
  verify_rejected(kSchemaManagerMetadataTypeName, "{1}idx");
  verify_rejected("other", "{0}{1}idx");
  marker.mutable_content()->PackFrom(data_model::IndexSchema{});
  verify_rejected(kSchemaManagerMetadataTypeName, "{0}{1}idx");
}

TEST_F(MetadataManagerTest, CreateEntryOnReplicaTriggersCallbackDuringLoading) {
  ValkeyModuleCtx* fake_ctx = reinterpret_cast<ValkeyModuleCtx*>(0xBADF00D0);
  ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
      .WillByDefault(testing::Return(fake_ctx));
  ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
      .WillByDefault(testing::Return());
  ON_CALL(*kMockValkeyModule, GetContextFlags(fake_ctx))
      .WillByDefault(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  ClientPool client_pool{
      vmsdk::UniqueValkeyDetachedThreadSafeContext(fake_ctx)};
  MockMetadataManager manager(fake_ctx, client_pool);

  struct CallRecord {
    uint32_t db_num;
    std::string name;
    bool has_content;
    uint64_t fingerprint;
    uint32_t version;
  };
  std::vector<CallRecord> calls;
  absl::Status next_status = absl::OkStatus();
  manager.RegisterType(
      "my_type", [](const google::protobuf::Any&) { return uint64_t{1}; },
      [&](const ObjName& obj_name, const google::protobuf::Any* content,
          uint64_t fingerprint, uint32_t version) {
        calls.push_back({obj_name.GetDbNum(), std::string(obj_name.GetName()),
                         content != nullptr, fingerprint, version});
        return next_status;
      },
      [](const google::protobuf::Any&) {
        return vmsdk::ValkeyVersion(0, 0, 1);
      },
      [](absl::string_view, const google::protobuf::Any&)
          -> absl::StatusOr<std::optional<std::string>> {
        return std::nullopt;
      });

  const std::string encoded_id = ObjName(0, "cme_idx").Encode();
  GlobalMetadataVersionHeader header;

  // 1. CREATE during AOF LOADING must invoke the schema callback.
  GlobalMetadataEntry create_entry;
  create_entry.set_version(1);
  create_entry.set_fingerprint(111);
  create_entry.set_encoding_version(1);
  create_entry.mutable_content()->set_type_url("type.googleapis.com/FakeType");
  create_entry.mutable_content()->set_value("schema_v1");
  header.set_top_level_version(1);
  VMSDK_EXPECT_OK(manager.CreateEntryOnReplica(fake_ctx, "my_type", encoded_id,
                                               &create_entry, &header));
  ASSERT_EQ(calls.size(), 1);
  EXPECT_EQ(calls[0].db_num, 0);
  EXPECT_EQ(calls[0].name, "cme_idx");
  EXPECT_TRUE(calls[0].has_content);
  EXPECT_EQ(calls[0].fingerprint, 111);
  EXPECT_EQ(calls[0].version, 1);

  // 2. DROP tombstone during AOF LOADING must invoke callback with nullptr.
  GlobalMetadataEntry drop_entry;
  drop_entry.set_version(2);
  drop_entry.set_fingerprint(0);
  drop_entry.set_encoding_version(1);
  header.set_top_level_version(2);
  VMSDK_EXPECT_OK(manager.CreateEntryOnReplica(fake_ctx, "my_type", encoded_id,
                                               &drop_entry, &header));
  ASSERT_EQ(calls.size(), 2);
  EXPECT_FALSE(calls[1].has_content);
  EXPECT_EQ(calls[1].version, 2);

  // 3. RE-CREATE during AOF LOADING must invoke callback with new schema.
  GlobalMetadataEntry recreate_entry;
  recreate_entry.set_version(3);
  recreate_entry.set_fingerprint(333);
  recreate_entry.set_encoding_version(1);
  recreate_entry.mutable_content()->set_type_url(
      "type.googleapis.com/FakeType");
  recreate_entry.mutable_content()->set_value("schema_v3");
  header.set_top_level_version(3);
  VMSDK_EXPECT_OK(manager.CreateEntryOnReplica(fake_ctx, "my_type", encoded_id,
                                               &recreate_entry, &header));
  ASSERT_EQ(calls.size(), 3);
  EXPECT_TRUE(calls[2].has_content);
  EXPECT_EQ(calls[2].fingerprint, 333);
  EXPECT_EQ(calls[2].version, 3);

  // 4. Callback error during LOADING must propagate without mutating metadata.
  next_status = absl::InternalError("callback failed");
  GlobalMetadataEntry bad_entry;
  bad_entry.set_version(4);
  bad_entry.set_fingerprint(444);
  bad_entry.set_encoding_version(1);
  bad_entry.mutable_content()->set_type_url("type.googleapis.com/FakeType");
  bad_entry.mutable_content()->set_value("schema_v4");
  header.set_top_level_version(4);
  EXPECT_EQ(manager
                .CreateEntryOnReplica(fake_ctx, "my_type", encoded_id,
                                      &bad_entry, &header)
                .code(),
            absl::StatusCode::kInternal);
  EXPECT_EQ(manager.GetGlobalMetadata()->version_header().top_level_version(),
            3);
}

}  // namespace valkey_search::coordinator
