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
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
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
#include "src/metrics.h"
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
        [](absl::string_view, const google::protobuf::Any&) {
          return absl::OkStatus();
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

// FT.INTERNAL_UPDATE omits TYPE for the index type and emits it for any other
// type (see ReplicateFTInternalUpdate).
TEST_F(EntryOperationTest, ReplicateOmitsTypeKeywordForDefaultTypeOnly) {
  test_metadata_manager_->RegisterType(
      kSchemaManagerMetadataTypeName,
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1;
      },
      [](const ObjName&, const google::protobuf::Any*, uint64_t, uint32_t) {
        return absl::OkStatus();
      },
      [](auto) { return 1; },
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
      },
      vmsdk::ValkeyVersion{0, 0, 1});
  test_metadata_manager_->RegisterType(
      "some_other_type",
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1;
      },
      [](const ObjName&, const google::protobuf::Any*, uint64_t, uint32_t) {
        return absl::OkStatus();
      },
      [](auto) { return 1; },
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
      },
      vmsdk::ValkeyVersion{0, 0, 1});

  EXPECT_CALL(
      *kMockValkeyModule,
      SendClusterMessage(fake_ctx, nullptr, testing::_, testing::_, testing::_))
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));

  // Default type: no "TYPE" argument, 3-arg "cbb" format.
  EXPECT_CALL(*kMockValkeyModule,
              Replicate(fake_ctx, testing::StrEq("FT.INTERNAL_UPDATE"),
                        testing::StrEq("cbb")))
      .Times(1)
      .WillOnce(testing::Return(VALKEYMODULE_OK));
  {
    auto content = std::make_unique<google::protobuf::Any>();
    content->set_type_url("type.googleapis.com/FakeType");
    content->set_value("default-type-content");
    auto result = test_metadata_manager_->CreateEntry(
        kSchemaManagerMetadataTypeName, ObjName(0, "idx1"), std::move(content));
    EXPECT_TRUE(result.ok());
  }

  // Non-default type: "TYPE" argument present, 6-arg "cbbccc" format.
  EXPECT_CALL(*kMockValkeyModule,
              Replicate(fake_ctx, testing::StrEq("FT.INTERNAL_UPDATE"),
                        testing::StrEq("cbbccc")))
      .Times(1)
      .WillOnce(testing::Return(VALKEYMODULE_OK));
  {
    auto content = std::make_unique<google::protobuf::Any>();
    content->set_type_url("type.googleapis.com/FakeType");
    content->set_value("other-type-content");
    auto result = test_metadata_manager_->CreateEntry(
        "some_other_type", ObjName(0, "obj1"), std::move(content));
    EXPECT_TRUE(result.ok());
  }
}

std::unique_ptr<google::protobuf::Any> FakeContent(absl::string_view value) {
  auto content = std::make_unique<google::protobuf::Any>();
  content->set_type_url("type.googleapis.com/FakeType");
  content->set_value(std::string(value));
  return content;
}

void RegisterFakeType(
    MetadataManager& manager, absl::string_view type_name,
    bool version_above_top_level,
    MinVersionCallback min_version_callback = [](auto) {
      return vmsdk::ValkeyVersion(0);
    }) {
  manager.RegisterType(
      type_name,
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1;
      },
      [](const ObjName&, const google::protobuf::Any*, uint64_t, uint32_t) {
        return absl::OkStatus();
      },
      std::move(min_version_callback),
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
      },
      vmsdk::ValkeyVersion{0, 0, 1}, version_above_top_level);
}

uint32_t EntryVersion(MetadataManager& manager, absl::string_view type_name,
                      absl::string_view id) {
  auto metadata = manager.GetGlobalMetadata();
  return metadata->type_namespace_map()
      .at(type_name)
      .entries()
      .at(ObjName(0, id).Encode())
      .version();
}

// Only a type registered with version_above_top_level jumps above the
// writer's top-level version; a tombstone continues the entry's own sequence.
TEST_F(EntryOperationTest, VersionAboveTopLevelOnlyForFlaggedType) {
  RegisterFakeType(*test_metadata_manager_, "plain", false);
  RegisterFakeType(*test_metadata_manager_, "above", true);
  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  auto& manager = *test_metadata_manager_;
  auto top_level_version = [&] {
    return manager.GetGlobalMetadata()->version_header().top_level_version();
  };

  for (const char* id : {"p0", "p1", "p2", "p3"}) {
    VMSDK_EXPECT_OK(
        manager.CreateEntry("plain", ObjName(0, id), FakeContent("x")));
  }
  ASSERT_EQ(top_level_version(), 4);

  VMSDK_EXPECT_OK(
      manager.CreateEntry("above", ObjName(0, "a"), FakeContent("x")));
  EXPECT_EQ(EntryVersion(manager, "above", "a"), 5);

  VMSDK_EXPECT_OK(
      manager.CreateEntry("plain", ObjName(0, "p0"), FakeContent("y")));
  EXPECT_EQ(EntryVersion(manager, "plain", "p0"), 1);
  ASSERT_EQ(top_level_version(), 6);

  VMSDK_EXPECT_OK(manager.DeleteEntry("above", ObjName(0, "a")));
  EXPECT_EQ(EntryVersion(manager, "above", "a"), 6);
  ASSERT_EQ(top_level_version(), 7);

  VMSDK_EXPECT_OK(
      manager.CreateEntry("above", ObjName(0, "a"), FakeContent("x")));
  EXPECT_EQ(EntryVersion(manager, "above", "a"), 8);

  for (int i = 0; i < 5; ++i) {
    VMSDK_EXPECT_OK(
        manager.CreateEntry("plain", ObjName(0, "p1"), FakeContent("y")));
  }
  ASSERT_EQ(top_level_version(), 13);
  VMSDK_EXPECT_OK(
      manager.CreateEntry("above", ObjName(0, "a"), FakeContent("z")));
  EXPECT_EQ(EntryVersion(manager, "above", "a"), 14);
}

// A type whose floor is 0 for a tombstone must not keep the floor up after its
// last live entry is deleted, and ComputeMinVersion (used by the RDB header)
// must succeed on tombstone-only metadata.
TEST_F(EntryOperationTest, DeleteLowersMinVersionOfTombstoneOnlyType) {
  const vmsdk::ValkeyVersion kFloor(1, 4, 0);
  RegisterFakeType(*test_metadata_manager_, "floored", false,
                   [kFloor](const google::protobuf::Any& content)
                       -> absl::StatusOr<vmsdk::ValkeyVersion> {
                     if (content.type_url().empty()) {
                       return vmsdk::ValkeyVersion(0);
                     }
                     return kFloor;
                   });
  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  auto& manager = *test_metadata_manager_;
  auto header_floor = [&] {
    return manager.GetGlobalMetadata()
        ->version_header()
        .top_level_min_version();
  };

  VMSDK_EXPECT_OK(
      manager.CreateEntry("floored", ObjName(0, "a"), FakeContent("x")));
  VMSDK_EXPECT_OK(
      manager.CreateEntry("floored", ObjName(0, "b"), FakeContent("x")));
  EXPECT_EQ(header_floor(), kFloor.ToInt());

  VMSDK_EXPECT_OK(manager.DeleteEntry("floored", ObjName(0, "a")));
  EXPECT_EQ(header_floor(), kFloor.ToInt());

  VMSDK_EXPECT_OK(manager.DeleteEntry("floored", ObjName(0, "b")));
  EXPECT_EQ(header_floor(), 0);
  auto computed = manager.ComputeMinVersion();
  VMSDK_EXPECT_OK(computed);
  EXPECT_EQ(computed->ToInt(), 0);
}

// When the floor cannot be computed, CreateEntry and DeleteEntry fail without
// storing, replicating or broadcasting the entry.
TEST_F(EntryOperationTest, FloorFailureStoresNothing) {
  bool fail = false;
  RegisterFakeType(*test_metadata_manager_, "flaky", false,
                   [&fail](const google::protobuf::Any& content)
                       -> absl::StatusOr<vmsdk::ValkeyVersion> {
                     if (content.value() != "bad") {
                       return vmsdk::ValkeyVersion(0);
                     }
                     if (fail) {
                       return absl::InternalError("no floor");
                     }
                     return kRelease14;
                   });
  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  auto& manager = *test_metadata_manager_;
  VMSDK_EXPECT_OK(
      manager.CreateEntry("flaky", ObjName(0, "a"), FakeContent("bad")));
  VMSDK_EXPECT_OK(
      manager.CreateEntry("flaky", ObjName(0, "b"), FakeContent("x")));
  const auto before = manager.GetGlobalMetadata()->DebugString();

  fail = true;
  EXPECT_FALSE(
      manager.CreateEntry("flaky", ObjName(0, "c"), FakeContent("x")).ok());
  EXPECT_EQ(manager.GetGlobalMetadata()->DebugString(), before);
}

// A delete can only lower the floor, and its callbacks have already run, so a
// floor failure does not fail it: the tombstone is stored and the floor kept.
TEST_F(EntryOperationTest, FloorFailureKeepsTheFloorOnDelete) {
  bool fail = false;
  RegisterFakeType(*test_metadata_manager_, "flaky", false,
                   [&fail](const google::protobuf::Any& content)
                       -> absl::StatusOr<vmsdk::ValkeyVersion> {
                     if (content.value() != "bad") {
                       return vmsdk::ValkeyVersion(0);
                     }
                     if (fail) {
                       return absl::InternalError("no floor");
                     }
                     return kRelease14;
                   });
  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  auto& manager = *test_metadata_manager_;
  VMSDK_EXPECT_OK(
      manager.CreateEntry("flaky", ObjName(0, "a"), FakeContent("bad")));
  VMSDK_EXPECT_OK(
      manager.CreateEntry("flaky", ObjName(0, "b"), FakeContent("x")));
  const auto header = manager.GetGlobalMetadata()->version_header();
  ASSERT_EQ(header.top_level_min_version(), kRelease14.ToInt());

  fail = true;
  VMSDK_EXPECT_OK(manager.DeleteEntry("flaky", ObjName(0, "b")));
  auto metadata = manager.GetGlobalMetadata();
  EXPECT_FALSE(metadata->type_namespace_map()
                   .at("flaky")
                   .entries()
                   .at(ObjName(0, "b").Encode())
                   .has_content());
  EXPECT_EQ(metadata->version_header().top_level_version(),
            header.top_level_version() + 1);
  EXPECT_EQ(metadata->version_header().top_level_min_version(),
            kRelease14.ToInt());
}

// A type whose floor ignores the entry is asked once per computation, not once
// per entry (the index type's floor scans every schema).
TEST_F(EntryOperationTest, ContentIndependentFloorIsComputedOnce) {
  int calls = 0;
  test_metadata_manager_->RegisterType(
      "per_type",
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1;
      },
      [](const ObjName&, const google::protobuf::Any*, uint64_t, uint32_t) {
        return absl::OkStatus();
      },
      [&calls](const google::protobuf::Any&)
          -> absl::StatusOr<vmsdk::ValkeyVersion> {
        ++calls;
        return kRelease13;
      },
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
      },
      vmsdk::ValkeyVersion{0, 0, 1}, /*version_above_top_level=*/false,
      /*rebuild_callback=*/nullptr,
      /*floor_raising_entries_present=*/nullptr,
      /*min_version_ignores_content=*/true);
  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  auto& manager = *test_metadata_manager_;
  for (const char* id : {"a", "b", "c"}) {
    VMSDK_EXPECT_OK(
        manager.CreateEntry("per_type", ObjName(0, id), FakeContent("x")));
  }
  VMSDK_EXPECT_OK(manager.DeleteEntry("per_type", ObjName(0, "c")));

  calls = 0;
  auto floor = manager.ComputeMinVersion();
  ASSERT_TRUE(floor.ok()) << floor.status();
  EXPECT_EQ(*floor, kRelease13);
  EXPECT_EQ(calls, 1);

  calls = 0;
  GlobalMetadataEntry entry;
  *entry.mutable_content() = *FakeContent("x");
  floor =
      manager.ComputeMinVersion("per_type", ObjName(0, "d").Encode(), &entry);
  ASSERT_TRUE(floor.ok()) << floor.status();
  EXPECT_EQ(*floor, kRelease13);
  EXPECT_EQ(calls, 1);
}

// A replacement of an unregistered type adds nothing, like a stored entry of
// one.
TEST_F(EntryOperationTest, FloorIgnoresUnregisteredReplacement) {
  GlobalMetadataEntry entry;
  *entry.mutable_content() = *FakeContent("x");
  auto floor = test_metadata_manager_->ComputeMinVersion(
      "unregistered", ObjName(0, "a").Encode(), &entry);
  ASSERT_TRUE(floor.ok()) << floor.status();
  EXPECT_EQ(*floor, vmsdk::ValkeyVersion(0));
}

// A type's update callback has run when the floor fails; its rebuild callback
// puts its state back to the stored entries.
TEST_F(EntryOperationTest, FloorFailureRebuildsTypeState) {
  bool fail = false;
  absl::flat_hash_set<std::string> state;
  test_metadata_manager_->RegisterType(
      "stateful",
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1;
      },
      [&state](const ObjName& obj_name, const google::protobuf::Any* content,
               uint64_t, uint32_t) {
        if (content == nullptr) {
          state.erase(obj_name.Encode());
        } else {
          state.insert(obj_name.Encode());
        }
        return absl::OkStatus();
      },
      [&fail](const google::protobuf::Any&)
          -> absl::StatusOr<vmsdk::ValkeyVersion> {
        if (fail) {
          return absl::InternalError("no floor");
        }
        return vmsdk::ValkeyVersion(0);
      },
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
      },
      vmsdk::ValkeyVersion{0, 0, 1}, /*version_above_top_level=*/false,
      [&state](const GlobalMetadataEntryMap& entries) {
        state.clear();
        for (const auto& [id, entry] : entries.entries()) {
          if (entry.has_content()) {
            state.insert(id);
          }
        }
      });
  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  auto& manager = *test_metadata_manager_;
  VMSDK_EXPECT_OK(
      manager.CreateEntry("stateful", ObjName(0, "a"), FakeContent("x")));
  const absl::flat_hash_set<std::string> before = {ObjName(0, "a").Encode()};
  ASSERT_EQ(state, before);

  fail = true;
  EXPECT_FALSE(
      manager.CreateEntry("stateful", ObjName(0, "b"), FakeContent("x")).ok());
  EXPECT_EQ(state, before);
}

// A type without a rebuild callback (the index type) gets its update callback
// again with the stored entry, or a tombstone if there is none.
TEST_F(EntryOperationTest, FloorFailureUndoesUpdateWithoutRebuild) {
  bool fail = false;
  absl::flat_hash_map<std::string, std::string> state;
  const absl::flat_hash_map<std::string, std::string> before = {
      {ObjName(0, "a").Encode(), "x"}};
  test_metadata_manager_->RegisterType(
      "stateful",
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1;
      },
      [&state](const ObjName& obj_name, const google::protobuf::Any* content,
               uint64_t, uint32_t) {
        if (content == nullptr) {
          state.erase(obj_name.Encode());
        } else {
          state[obj_name.Encode()] = content->value();
        }
        return absl::OkStatus();
      },
      // Like the index type's, the floor reads the state the update callback
      // left, so it fails only once that callback has run.
      [&fail, &state, &before](const google::protobuf::Any&)
          -> absl::StatusOr<vmsdk::ValkeyVersion> {
        if (fail && state != before) {
          return absl::InternalError("no floor");
        }
        return vmsdk::ValkeyVersion(0);
      },
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
      },
      vmsdk::ValkeyVersion{0, 0, 1});
  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  auto& manager = *test_metadata_manager_;
  VMSDK_EXPECT_OK(
      manager.CreateEntry("stateful", ObjName(0, "a"), FakeContent("x")));
  ASSERT_EQ(state, before);

  fail = true;
  EXPECT_FALSE(
      manager.CreateEntry("stateful", ObjName(0, "a"), FakeContent("y")).ok());
  EXPECT_EQ(state, before);
  EXPECT_FALSE(
      manager.CreateEntry("stateful", ObjName(0, "b"), FakeContent("x")).ok());
  EXPECT_EQ(state, before);
}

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

  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(existing_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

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
        [](absl::string_view, const google::protobuf::Any&) {
          return absl::OkStatus();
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
                     testing::StrEq("!Kcbbccc"), testing::_, testing::_,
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

  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(existing_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      &fake_ctx_, std::move(section), SupplementalContentIter(&fake_rdb, 0)));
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
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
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

// A node below the alias release would refuse metadata that needs it.
static_assert(kModuleVersion >= kRelease14);

TEST_F(MetadataManagerTest, TestBroadcastMetadata) {
  GlobalMetadata existing_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(
      kV1Metadata, &existing_metadata));
  existing_metadata.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          existing_metadata.type_namespace_map()));

  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(existing_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

  test_metadata_manager_->OnLoadingEnded(fake_ctx);

  auto broadcast_header = existing_metadata.version_header();
  broadcast_header.set_module_version(kModuleVersion.ToInt());
  std::string version_header_str = broadcast_header.SerializeAsString();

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
  FakeSafeRDB fake_rdb;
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
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

  // Should still be empty
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), GlobalMetadata()));

  // Now load and validate it is as expected
  test_metadata_manager_->OnLoadingEnded(fake_ctx);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), new_metadata));
}

TEST_F(MetadataManagerTest, TestLoadMetadataNoReplicationDoesNotStageChanges) {
  FakeSafeRDB fake_rdb;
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
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), new_metadata));

  // Should not be deleted after loading ended
  test_metadata_manager_->OnLoadingEnded(fake_ctx);
  EXPECT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
      *test_metadata_manager_->GetGlobalMetadata(), new_metadata));
}

TEST_F(MetadataManagerTest, TestLoadRecomputesFingerprint) {
  FakeSafeRDB fake_rdb;
  GlobalMetadata new_metadata;
  ASSERT_TRUE(google::protobuf::TextFormat::ParseFromString(kV1Metadata,
                                                            &new_metadata));
  new_metadata.mutable_version_header()->set_top_level_fingerprint(20241023);
  test_metadata_manager_->OnReplicationLoadStart(fake_ctx);

  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(new_metadata);
  section->set_supplemental_count(0);
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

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
  FakeSafeRDB fake_rdb;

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
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::move(section), SupplementalContentIter(&fake_rdb, 0)));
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
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::move(new_section), SupplementalContentIter(&fake_rdb, 0)));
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
  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::move(section), SupplementalContentIter(&fake_rdb, 0)));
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
                   testing::StrEq("!Kcbbccc"), testing::_, testing::_,
                   testing::_, testing::_, testing::_))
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
  FakeSafeRDB fake_rdb;
  auto section = std::make_unique<data_model::RDBSection>();
  section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section->mutable_global_metadata_contents()->CopyFrom(proposed_metadata);
  section->set_supplemental_count(0);

  VMSDK_EXPECT_OK(test_metadata_manager_->LoadMetadata(
      fake_ctx, std::move(section), SupplementalContentIter(&fake_rdb, 0)));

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

// The fingerprint a type computes must not depend on the encoding version:
// reconciliation re-fingerprints an entry stored at an older encoding but
// hands the callback the proposed entry, so a dependence would leave the
// callback's (fingerprint, version) different from the stored entry's.
TEST_F(MetadataManagerTest, ReconcileRefingerprintMatchesCallbackFingerprint) {
  const std::string content_value = "alias-content";
  auto fingerprint_of = [](const google::protobuf::Any& content) {
    return static_cast<uint64_t>(std::hash<std::string>{}(content.value()));
  };
  uint64_t callback_fingerprint = 0;
  uint32_t callback_version = 0;
  const vmsdk::ValkeyVersion registered_encoding(0, 0, 2);
  test_metadata_manager_->RegisterType(
      "fp_type",
      [&](const google::protobuf::Any& content) -> absl::StatusOr<uint64_t> {
        return fingerprint_of(content);
      },
      [&](const ObjName&, const google::protobuf::Any*, uint64_t fingerprint,
          uint32_t version) {
        callback_fingerprint = fingerprint;
        callback_version = version;
        return absl::OkStatus();
      },
      [](auto) { return vmsdk::ValkeyVersion(0); },
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
      },
      registered_encoding);

  GlobalMetadata proposed;
  proposed.mutable_version_header()->set_top_level_version(4);
  auto& entry = (*(*proposed.mutable_type_namespace_map())["fp_type"]
                      .mutable_entries())[ObjName(0, "id").Encode()];
  entry.set_version(4);
  entry.set_encoding_version(vmsdk::ValkeyVersion(0, 0, 1).ToInt());
  *entry.mutable_content() = *FakeContent(content_value);
  entry.set_fingerprint(fingerprint_of(entry.content()));

  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  ON_CALL(*kMockValkeyModule, CallReplyType(testing::_))
      .WillByDefault(testing::Return(VALKEYMODULE_REPLY_STRING));
  ON_CALL(*kMockValkeyModule, FreeCallReply(testing::_))
      .WillByDefault(testing::Return());
  EXPECT_CALL(*kMockValkeyModule,
              Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"),
                   testing::StrEq("!Kcbbccc"), testing::_, testing::_,
                   testing::_, testing::_, testing::_))
      .WillOnce(testing::Return(
          reinterpret_cast<ValkeyModuleCallReply*>(0xFEED0001)));
  VMSDK_EXPECT_OK(test_metadata_manager_->ReconcileMetadata(proposed, "test"));

  auto stored = test_metadata_manager_->GetGlobalMetadata();
  const auto& stored_entry =
      stored->type_namespace_map().at("fp_type").entries().at(
          ObjName(0, "id").Encode());
  EXPECT_EQ(stored_entry.encoding_version(), registered_encoding.ToInt());
  EXPECT_EQ(stored_entry.version(), callback_version);
  EXPECT_EQ(stored_entry.fingerprint(), callback_fingerprint);
}

// A reconciled entry of a type this node does not know is stored and
// replicated with its TYPE, so a replica or the AOF keeps it too.
TEST_F(MetadataManagerTest, ReconcileReplicatesUnregisteredType) {
  GlobalMetadata proposed;
  proposed.mutable_version_header()->set_top_level_version(1);
  auto& entry = (*(*proposed.mutable_type_namespace_map())["future_type"]
                      .mutable_entries())[ObjName(0, "id").Encode()];
  entry.set_version(1);
  entry.set_fingerprint(1);
  entry.set_encoding_version(vmsdk::ValkeyVersion(0, 0, 1).ToInt());
  *entry.mutable_content() = *FakeContent("x");

  EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
      .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
  ON_CALL(*kMockValkeyModule, CallReplyType(testing::_))
      .WillByDefault(testing::Return(VALKEYMODULE_REPLY_STRING));
  ON_CALL(*kMockValkeyModule, FreeCallReply(testing::_))
      .WillByDefault(testing::Return());
  EXPECT_CALL(*kMockValkeyModule,
              Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"),
                   testing::StrEq("!Kcbbccc"), testing::_, testing::_,
                   testing::_, testing::_, testing::_))
      .WillOnce(testing::Return(
          reinterpret_cast<ValkeyModuleCallReply*>(0xFEED0001)));
  VMSDK_EXPECT_OK(test_metadata_manager_->ReconcileMetadata(proposed, "test"));

  EXPECT_TRUE(test_metadata_manager_->GetGlobalMetadata()
                  ->type_namespace_map()
                  .at("future_type")
                  .entries()
                  .contains(ObjName(0, "id").Encode()));
}

// A node holding entries that raise its floor keeps pulling from peers below
// that floor, which never send a header it would otherwise act on.
class OldPeerStickyTest : public MetadataManagerTest {
 protected:
  void SetUp() override {
    MetadataManagerTest::SetUp();
    // The pull is applied through MetadataManager::Instance().
    manager_ = test_metadata_manager_.get();
    MetadataManager::InitInstance(std::move(test_metadata_manager_));
    manager_->RegisterType(
        "fake",
        [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
          return 1;
        },
        [](const ObjName&, const google::protobuf::Any*, uint64_t, uint32_t) {
          return absl::OkStatus();
        },
        [this](const google::protobuf::Any& content)
            -> absl::StatusOr<vmsdk::ValkeyVersion> {
          // Tombstones and "low" entries need no floor.
          return content.type_url().empty() || content.value() == "low"
                     ? vmsdk::ValkeyVersion(0)
                     : floor_;
        },
        [](absl::string_view, const google::protobuf::Any&) {
          return absl::OkStatus();
        },
        vmsdk::ValkeyVersion{0, 0, 1}, /*version_above_top_level=*/false,
        /*rebuild_callback=*/nullptr,
        [this] { return floor_raising_entries_present_; });
    EXPECT_CALL(*kMockValkeyModule, SendClusterMessage)
        .WillRepeatedly(testing::Return(VALKEYMODULE_OK));
    ON_CALL(*kMockValkeyModule, CallReplyType(testing::_))
        .WillByDefault(testing::Return(VALKEYMODULE_REPLY_STRING));
    ON_CALL(*kMockValkeyModule, FreeCallReply(testing::_))
        .WillByDefault(testing::Return());
    ON_CALL(*kMockValkeyModule,
            Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"),
                 testing::StrEq("!Kcbbccc"), testing::_, testing::_, testing::_,
                 testing::_, testing::_))
        .WillByDefault(testing::Return(
            reinterpret_cast<ValkeyModuleCallReply*>(0xFEED0001)));
    ON_CALL(*kMockValkeyModule,
            GetClusterNodeInfo(testing::_, testing::_, testing::_, testing::_,
                               testing::_, testing::_))
        .WillByDefault([](ValkeyModuleCtx*, const char*, char* ip, char*,
                          int* port, int*) {
          memcpy(ip, "127.0.0.1", sizeof("127.0.0.1"));
          *port = 1234;
          return VALKEYMODULE_OK;
        });
    mock_client_ = std::make_shared<MockClient>();
    ON_CALL(*mock_client_pool_, GetClient(testing::_))
        .WillByDefault(testing::Return(mock_client_));
    ON_CALL(*mock_client_, GetGlobalMetadata(testing::_))
        .WillByDefault([this](GetGlobalMetadataCallback callback) {
          ++pulls_;
          GetGlobalMetadataResponse response;
          auto* metadata = response.mutable_metadata();
          metadata->mutable_version_header()->set_top_level_version(1);
          auto& entry =
              (*(*metadata->mutable_type_namespace_map())["fake"]
                    .mutable_entries())[ObjName(0, "peer_obj").Encode()];
          entry.set_version(0);
          entry.set_fingerprint(1);
          entry.set_encoding_version(vmsdk::ValkeyVersion(0, 0, 1).ToInt());
          *entry.mutable_content() = *FakeContent("peer");
          callback(ToGrpcStatus(pull_status_), response);
        });
    // Three local entries put the node at version 3, above every old header.
    for (const char* id : {"a", "b", "c"}) {
      VMSDK_EXPECT_OK(
          manager_->CreateEntry("fake", ObjName(0, id), FakeContent("x")));
    }
  }

  void Deliver(char peer, uint32_t version, uint64_t fingerprint,
               uint32_t module_version = 0) {
    auto header = std::make_unique<GlobalMetadataVersionHeader>();
    header->set_top_level_version(version);
    header->set_top_level_fingerprint(fingerprint);
    header->set_module_version(module_version);
    manager_->HandleBroadcastedMetadata(
        fake_ctx, std::string(VALKEYMODULE_NODE_ID_LEN, peer).c_str(),
        std::move(header));
    kMockValkeyModule->RunPendingOneShots();
  }

  bool HasPeerEntry() {
    auto metadata = manager_->GetGlobalMetadata();
    return metadata->type_namespace_map().at("fake").entries().contains(
        ObjName(0, "peer_obj").Encode());
  }

  uint64_t warnings() {
    return Metrics::GetStats().metadata_old_peer_warnings_cnt -
           warnings_before_;
  }

  void TearDown() override {
    MetadataManager::InitInstance(nullptr);
    MetadataManagerTest::TearDown();
  }

  MetadataManager* manager_{nullptr};
  std::shared_ptr<MockClient> mock_client_;
  bool floor_raising_entries_present_{true};
  vmsdk::ValkeyVersion floor_{kRelease14};
  absl::Status pull_status_;
  int pulls_{0};
  uint64_t warnings_before_{Metrics::GetStats().metadata_old_peer_warnings_cnt};
};

TEST_F(OldPeerStickyTest, PullsOnceAndWarnsOncePerPeer) {
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 1);
  EXPECT_EQ(warnings(), 1);
  EXPECT_TRUE(HasPeerEntry());

  // The same header again: nothing new to pull, nothing new to say.
  Deliver('a', 1, 100);
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 1);
  EXPECT_EQ(warnings(), 1);

  // The peer changed its metadata: pull again, no second warning.
  Deliver('a', 2, 200);
  EXPECT_EQ(pulls_, 2);
  EXPECT_EQ(warnings(), 1);

  // A different peer is warned about and pulled from on its own.
  Deliver('b', 1, 100);
  EXPECT_EQ(pulls_, 3);
  EXPECT_EQ(warnings(), 2);
}

// The header is recorded as pulled only once the pull was applied.
TEST_F(OldPeerStickyTest, FailedPullIsRetriedOnTheNextHeader) {
  pull_status_ = absl::UnavailableError("peer down");
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 1);
  EXPECT_FALSE(HasPeerEntry());

  pull_status_ = absl::OkStatus();
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 2);
  EXPECT_TRUE(HasPeerEntry());
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 2);
}

TEST_F(OldPeerStickyTest, NoFloorRaisingEntriesKeepsIgnoringLowerVersions) {
  floor_raising_entries_present_ = false;
  // A write lowers the advertised floor to what the entries need now.
  floor_ = vmsdk::ValkeyVersion(0);
  VMSDK_EXPECT_OK(
      manager_->CreateEntry("fake", ObjName(0, "d"), FakeContent("x")));
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 0);
  EXPECT_EQ(warnings(), 0);
  EXPECT_FALSE(HasPeerEntry());
}

// The floor-raising entries are gone, but the advertised floor is still
// high: the peer still ignores this node, so it is still pulled from. It is
// not warned about, as the computed floor no longer excludes it.
TEST_F(OldPeerStickyTest, StaleAdvertisedFloorStillPulls) {
  floor_raising_entries_present_ = false;
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 1);
  EXPECT_EQ(warnings(), 0);
  EXPECT_TRUE(HasPeerEntry());
}

// The advertised floor is not lowered when the last floor-raising entry is
// deleted by reconcile, but the saved one is, so an older module can load the
// RDB.
TEST_F(OldPeerStickyTest, RemoteDeleteLowersSavedFloor) {
  VMSDK_EXPECT_OK(
      manager_->CreateEntry("fake", ObjName(0, "d"), FakeContent("low")));
  auto proposed = *manager_->GetGlobalMetadata();
  for (auto& [id, entry] :
       *(*proposed.mutable_type_namespace_map())["fake"].mutable_entries()) {
    if (id == ObjName(0, "d").Encode()) {
      continue;
    }
    GlobalMetadataEntry tombstone;
    tombstone.set_version(entry.version() + 1);
    entry = tombstone;
  }
  proposed.mutable_version_header()->set_top_level_version(
      proposed.version_header().top_level_version() + 1);
  proposed.mutable_version_header()->set_top_level_fingerprint(
      MetadataManager::ComputeTopLevelFingerprint(
          proposed.type_namespace_map()));
  VMSDK_EXPECT_OK(manager_->ReconcileMetadata(proposed, "peer"));
  EXPECT_EQ(
      manager_->GetGlobalMetadata()->version_header().top_level_min_version(),
      kRelease14.ToInt());

  auto rdb_io = reinterpret_cast<ValkeyModuleIO*>(0xBADF00D1);
  SafeRDB rdb(rdb_io);
  std::string saved;
  EXPECT_CALL(*kMockValkeyModule,
              SaveStringBuffer(rdb_io, testing::_, testing::_))
      .WillOnce([&saved](ValkeyModuleIO*, const char* str, size_t len) {
        saved.assign(str, len);
      });
  VMSDK_EXPECT_OK(
      manager_->SaveMetadata(fake_ctx, &rdb, VALKEYMODULE_AUX_AFTER_RDB));
  data_model::RDBSection section;
  ASSERT_TRUE(section.ParseFromString(saved));
  EXPECT_EQ(section.global_metadata_contents()
                .version_header()
                .top_level_min_version(),
            0);
}

// The floor of other types (the index type's spans all schemas) is not
// computed for an old peer's header.
TEST_F(OldPeerStickyTest, OldPeerHeaderSkipsOtherTypesFloor) {
  int other_floor_calls = 0;
  manager_->RegisterType(
      "other",
      [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
        return 1;
      },
      [](const ObjName&, const google::protobuf::Any*, uint64_t, uint32_t) {
        return absl::OkStatus();
      },
      [&other_floor_calls](const google::protobuf::Any&)
          -> absl::StatusOr<vmsdk::ValkeyVersion> {
        ++other_floor_calls;
        return vmsdk::ValkeyVersion(0);
      },
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
      },
      vmsdk::ValkeyVersion{0, 0, 1});
  VMSDK_EXPECT_OK(
      manager_->CreateEntry("other", ObjName(0, "o"), FakeContent("x")));
  other_floor_calls = 0;
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 1);
  EXPECT_EQ(warnings(), 1);
  EXPECT_EQ(other_floor_calls, 0);
}

// Below this module's version but not below the floor: nothing to pull.
TEST_F(OldPeerStickyTest, PeerBelowModuleVersionAtTheFloorIsNotSpecial) {
  floor_ = kRelease13;
  VMSDK_EXPECT_OK(
      manager_->CreateEntry("fake", ObjName(0, "d"), FakeContent("x")));
  Deliver('a', 1, 100, kRelease13.ToInt());
  EXPECT_EQ(pulls_, 0);
  EXPECT_EQ(warnings(), 0);
  Deliver('b', 1, 100, kRelease12.ToInt());
  EXPECT_EQ(pulls_, 1);
  EXPECT_EQ(warnings(), 1);
}

// A peer at the floor is not pulled from or warned about. One that reports a
// version at the floor is forgotten, so if it later runs an older module again
// it is warned about and pulled from again.
TEST_F(OldPeerStickyTest, PeerAtTheFloorIsForgotten) {
  Deliver('b', 1, 100, kRelease14.ToInt());
  EXPECT_EQ(pulls_, 0);
  EXPECT_EQ(warnings(), 0);
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 1);
  EXPECT_EQ(warnings(), 1);
  Deliver('a', 1, 100, kRelease14.ToInt());
  Deliver('a', 1, 100);
  EXPECT_EQ(pulls_, 2);
  EXPECT_EQ(warnings(), 2);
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
        [this](absl::string_view id, const google::protobuf::Any&) {
          validated_.emplace_back(id);
          return validate_status_;
        });
  }

  static GlobalMetadataEntry EntryWithContent() {
    GlobalMetadataEntry entry;
    entry.set_version(1);
    entry.mutable_content()->PackFrom(GlobalMetadataVersionHeader());
    return entry;
  }

  absl::Status Load(absl::string_view id, const GlobalMetadataEntry& entry) {
    FakeSafeRDB fake_rdb;
    auto section = std::make_unique<data_model::RDBSection>();
    section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
    (*(*section->mutable_global_metadata_contents()
            ->mutable_type_namespace_map())["my_type"]
          .mutable_entries())[std::string(id)] = entry;
    section->set_supplemental_count(0);
    return test_metadata_manager_->LoadMetadata(
        fake_ctx, std::move(section), SupplementalContentIter(&fake_rdb, 0));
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
      [](absl::string_view, const google::protobuf::Any&) {
        return absl::OkStatus();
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
