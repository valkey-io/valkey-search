/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 */

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "src/commands/commands.h"
#include "src/coordinator/metadata_manager.h"
#include "src/metrics.h"
#include "src/schema_manager.h"
#include "src/valkey_search_options.h"
#include "testing/common.h"
#include "testing/coordinator/common.h"
#include "vmsdk/src/module_config.h"

namespace valkey_search {

class FTInternalUpdateTest : public ValkeySearchTest {
 protected:
  void SetUp() override {
    ValkeySearchTest::SetUp();
    // Ensure each test starts with the skip flag disabled (the default).
    VMSDK_EXPECT_OK(const_cast<vmsdk::config::Boolean&>(
                        options::GetSkipCorruptedInternalUpdateEntries())
                        .SetValue(false));
  }

  void TearDown() override {
    VMSDK_EXPECT_OK(const_cast<vmsdk::config::Boolean&>(
                        options::GetSkipCorruptedInternalUpdateEntries())
                        .SetValue(false));
    ValkeySearchTest::TearDown();
  }
};

TEST_F(FTInternalUpdateTest, WrongArguments) {
  ValkeyModuleString* argv[2];
  argv[0] =
      TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.INTERNAL_UPDATE");
  argv[1] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "test_id");

  auto status = FTInternalUpdateCmd(&fake_ctx_, argv, 2);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(status.message(),
            "ERR wrong number of arguments for 'FT.INTERNAL_UPDATE' command");

  TestValkeyModule_FreeString(&fake_ctx_, argv[0]);
  TestValkeyModule_FreeString(&fake_ctx_, argv[1]);
}

TEST_F(FTInternalUpdateTest, ParseErrorMetadata) {
  EXPECT_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillRepeatedly(testing::Return(0));

  ValkeyModuleString* argv[4];
  argv[0] =
      TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.INTERNAL_UPDATE");
  argv[1] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "test_id");
  argv[2] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "invalid");
  argv[3] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "invalid");

  auto status = FTInternalUpdateCmd(&fake_ctx_, argv, 4);
  EXPECT_FALSE(status.ok());
  EXPECT_THAT(status.message(),
              testing::HasSubstr("Failed to parse GlobalMetadataEntry"));

  for (int i = 0; i < 4; i++) {
    TestValkeyModule_FreeString(&fake_ctx_, argv[i]);
  }
}

// A corrupt entry during loading with the skip flag disabled (the default)
// must NOT abort the process. It returns a recoverable DataLossError that
// points at the skip flag.
TEST_F(FTInternalUpdateTest, ParseErrorWhileLoadingReturnsErrorNoCrash) {
  EXPECT_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillRepeatedly(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  ValkeyModuleString* argv[4];
  argv[0] =
      TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.INTERNAL_UPDATE");
  argv[1] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "test_id");
  argv[2] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "invalid");
  argv[3] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "invalid");

  auto status = FTInternalUpdateCmd(&fake_ctx_, argv, 4);
  EXPECT_EQ(status.code(), absl::StatusCode::kDataLoss);
  EXPECT_THAT(status.message(),
              testing::HasSubstr("skip-corrupted-internal-update-entries"));

  for (int i = 0; i < 4; i++) {
    TestValkeyModule_FreeString(&fake_ctx_, argv[i]);
  }
}

// With the skip flag enabled, a corrupt entry during loading is skipped: the
// command returns OK, increments the skipped metric, and does not crash.
TEST_F(FTInternalUpdateTest, ParseErrorWhileLoadingSkippedWhenConfigured) {
  VMSDK_EXPECT_OK(const_cast<vmsdk::config::Boolean&>(
                      options::GetSkipCorruptedInternalUpdateEntries())
                      .SetValue(true));
  EXPECT_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillRepeatedly(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  auto skipped_before =
      Metrics::GetStats().ft_internal_update_skipped_entries_cnt.load();

  ValkeyModuleString* argv[4];
  argv[0] =
      TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.INTERNAL_UPDATE");
  argv[1] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "test_id");
  argv[2] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "invalid");
  argv[3] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "invalid");

  auto status = FTInternalUpdateCmd(&fake_ctx_, argv, 4);
  EXPECT_TRUE(status.ok());
  EXPECT_EQ(Metrics::GetStats().ft_internal_update_skipped_entries_cnt.load(),
            skipped_before + 1);

  for (int i = 0; i < 4; i++) {
    TestValkeyModule_FreeString(&fake_ctx_, argv[i]);
  }
}

// A valid entry replayed while loading with no coordinator (MetadataManager
// uninitialized -- the standalone default) is a misconfiguration. It must not
// crash on the uninitialized singleton; it returns a recoverable error.
TEST_F(FTInternalUpdateTest, ValidEntryWhileLoadingWithoutCoordinatorNoCrash) {
  ASSERT_FALSE(coordinator::MetadataManager::IsInitialized());
  EXPECT_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillRepeatedly(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  // Empty strings parse as valid (empty) protobufs.
  ValkeyModuleString* argv[4];
  argv[0] =
      TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.INTERNAL_UPDATE");
  argv[1] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "test_id");
  argv[2] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "");
  argv[3] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "");

  auto status = FTInternalUpdateCmd(&fake_ctx_, argv, 4);
  EXPECT_FALSE(status.ok());

  for (int i = 0; i < 4; i++) {
    TestValkeyModule_FreeString(&fake_ctx_, argv[i]);
  }
}

// The same misconfiguration is skippable: with the skip flag set, a loading
// node without a coordinator returns OK instead of erroring.
TEST_F(FTInternalUpdateTest, WithoutCoordinatorWhileLoadingSkippable) {
  ASSERT_FALSE(coordinator::MetadataManager::IsInitialized());
  VMSDK_EXPECT_OK(const_cast<vmsdk::config::Boolean&>(
                      options::GetSkipCorruptedInternalUpdateEntries())
                      .SetValue(true));
  EXPECT_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillRepeatedly(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));

  ValkeyModuleString* argv[4];
  argv[0] =
      TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.INTERNAL_UPDATE");
  argv[1] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "test_id");
  argv[2] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "");
  argv[3] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "");

  auto status = FTInternalUpdateCmd(&fake_ctx_, argv, 4);
  EXPECT_TRUE(status.ok());

  for (int i = 0; i < 4; i++) {
    TestValkeyModule_FreeString(&fake_ctx_, argv[i]);
  }
}

class FTInternalUpdateTypeRoutingTest : public FTInternalUpdateTest {
 protected:
  void SetUp() override {
    FTInternalUpdateTest::SetUp();
    ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
        .WillByDefault(testing::Return(&fake_ctx_));
    ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
        .WillByDefault(testing::Return());
    EXPECT_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
        .WillRepeatedly(testing::Return(VALKEYMODULE_CTX_FLAGS_LOADING));
    coordinator::MetadataManager::InitInstance(
        std::make_unique<coordinator::MetadataManager>(&fake_ctx_,
                                                       client_pool_));
    coordinator::MetadataManager::Instance().RegisterType(
        "dummy_type",
        [](const google::protobuf::Any&) -> absl::StatusOr<uint64_t> {
          return 1;
        },
        [this](const coordinator::ObjName& name,
               const google::protobuf::Any* content, uint64_t,
               uint32_t version) {
          callbacks_.push_back(absl::StrCat(
              name.GetName(), content ? ":live:" : ":dead:", version));
          return absl::OkStatus();
        },
        [](auto) { return vmsdk::ValkeyVersion(0); },
        [](absl::string_view, const google::protobuf::Any&) {
          return absl::OkStatus();
        });
  }

  void TearDown() override {
    coordinator::MetadataManager::InitInstance(nullptr);
    FTInternalUpdateTest::TearDown();
  }

  absl::Status Run(std::vector<std::string> extra_args, uint32_t version = 3) {
    coordinator::GlobalMetadataEntry entry;
    entry.set_version(version);
    entry.mutable_content()->set_type_url("type.googleapis.com/FakeType");
    std::vector<std::string> args{
        "FT.INTERNAL_UPDATE", coordinator::ObjName(0, "obj").Encode(),
        entry.SerializeAsString(),
        coordinator::GlobalMetadataVersionHeader().SerializeAsString()};
    args.insert(args.end(), extra_args.begin(), extra_args.end());
    std::vector<ValkeyModuleString*> argv;
    argv.reserve(args.size());
    for (const auto& arg : args) {
      argv.push_back(
          TestValkeyModule_CreateStringPrintf(&fake_ctx_, "%s", arg.c_str()));
    }
    auto status = FTInternalUpdateCmd(&fake_ctx_, argv.data(), argv.size());
    for (auto* arg : argv) {
      TestValkeyModule_FreeString(&fake_ctx_, arg);
    }
    return status;
  }

  bool Stored(absl::string_view type_name) {
    auto metadata =
        coordinator::MetadataManager::Instance().GetGlobalMetadata();
    auto it = metadata->type_namespace_map().find(type_name);
    return it != metadata->type_namespace_map().end() &&
           it->second.entries().contains(
               coordinator::ObjName(0, "obj").Encode());
  }

  coordinator::MockClientPool client_pool_;
  std::vector<std::string> callbacks_;
};

// TYPE picks the registered type's callback; a type nobody registered is
// stored without running any callback. Senders omit TYPE for the schema type,
// so an entry without TYPE lands in that namespace.
TEST_F(FTInternalUpdateTypeRoutingTest, RoutesByTypeAndSkipsUnregisteredType) {
  VMSDK_EXPECT_OK(Run({"TYPE", "1", "dummy_type"}));
  EXPECT_THAT(callbacks_, testing::ElementsAre("obj:live:3"));
  EXPECT_TRUE(Stored("dummy_type"));

  callbacks_.clear();
  VMSDK_EXPECT_OK(Run({"TYPE", "1", "unregistered_type"}));
  EXPECT_THAT(callbacks_, testing::IsEmpty());
  EXPECT_TRUE(Stored("unregistered_type"));

  EXPECT_FALSE(Stored(kSchemaManagerMetadataTypeName));
  VMSDK_EXPECT_OK(Run({}));
  EXPECT_THAT(callbacks_, testing::IsEmpty());
  EXPECT_TRUE(Stored(kSchemaManagerMetadataTypeName));
}

TEST_F(FTInternalUpdateTypeRoutingTest, UnknownKeywordIsSkippedByItsCount) {
  VMSDK_EXPECT_OK(Run({"FUTURE", "2", "TYPE", "1", "TYPE", "1", "dummy_type"}));
  EXPECT_THAT(callbacks_, testing::ElementsAre("obj:live:3"));
  EXPECT_TRUE(Stored("dummy_type"));
  EXPECT_FALSE(Stored(kSchemaManagerMetadataTypeName));
}

TEST_F(FTInternalUpdateTypeRoutingTest, KeywordWithoutCountIsRejected) {
  EXPECT_FALSE(Run({"TYPE"}).ok());
  EXPECT_TRUE(callbacks_.empty());
  EXPECT_FALSE(Stored(kSchemaManagerMetadataTypeName));
}

TEST_F(FTInternalUpdateTest, TooManyArguments) {
  EXPECT_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
      .WillRepeatedly(testing::Return(0));

  ValkeyModuleString* argv[5];
  argv[0] =
      TestValkeyModule_CreateStringPrintf(&fake_ctx_, "FT.INTERNAL_UPDATE");
  argv[1] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "test_id");
  argv[2] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "data1");
  argv[3] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "data2");
  argv[4] = TestValkeyModule_CreateStringPrintf(&fake_ctx_, "extra");

  auto status = FTInternalUpdateCmd(&fake_ctx_, argv, 5);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(status.message(),
            "ERR wrong number of arguments for 'FT.INTERNAL_UPDATE' command");

  for (int i = 0; i < 5; i++) {
    TestValkeyModule_FreeString(&fake_ctx_, argv[i]);
  }
}

}  // namespace valkey_search
