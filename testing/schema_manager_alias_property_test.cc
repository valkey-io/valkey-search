/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "absl/algorithm/container.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "gmock/gmock.h"
#include "google/protobuf/any.pb.h"
#include "google/protobuf/util/message_differencer.h"
#include "gtest/gtest.h"
#include "src/commands/ft_create_parser.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/coordinator/metadata_manager.h"
#include "src/index_schema.pb.h"
#include "src/metrics.h"
#include "src/schema_manager.h"
#include "testing/common.h"
#include "testing/coordinator/common.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/testing_infra/module.h"
#include "vmsdk/src/testing_infra/utils.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {
namespace {

// Shared fixture: installs the module mocks MetadataManager needs, builds a
// SchemaManager (coordinator-enabled unless CoordinatorEnabled() says
// otherwise) and keeps a VectorRegistry alive. IndexSchema teardown calls
// VectorRegistry::Instance(), which segfaults if the singleton is null. Vector
// sharing is disabled so Init() does not need the module API.
class AliasPropertyTestBase : public vmsdk::ValkeyTest {
 protected:
  void SetUp() override {
    vmsdk::ValkeyTest::SetUp();
    ValkeySearch::InitInstance(std::make_unique<TestableValkeySearch>());
    KeyspaceEventManager::InitInstance(
        std::make_unique<TestableKeyspaceEventManager>());
    mock_client_pool_ = std::make_unique<coordinator::MockClientPool>();

    ON_CALL(*kMockValkeyModule, GetSelectedDb(&fake_ctx_))
        .WillByDefault(testing::Return(kDbNum));
    ON_CALL(*kMockValkeyModule, GetDetachedThreadSafeContext(testing::_))
        .WillByDefault(testing::Return(&fake_ctx_));
    ON_CALL(*kMockValkeyModule, FreeThreadSafeContext(testing::_))
        .WillByDefault(testing::Return());
    ON_CALL(*kMockValkeyModule, SelectDb(testing::_, testing::_))
        .WillByDefault(testing::Return(VALKEYMODULE_OK));
    ON_CALL(*kMockValkeyModule,
            SendClusterMessage(testing::_, testing::_, testing::_, testing::_,
                               testing::_))
        .WillByDefault(testing::Return(VALKEYMODULE_OK));
    ON_CALL(*kMockValkeyModule, Replicate(testing::_, testing::_, testing::_))
        .WillByDefault(testing::Return(VALKEYMODULE_OK));
    // Cluster mocks keep MetadataManager from aborting.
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

    InitManagers(CoordinatorEnabled());
    auto &enable_sharing =
        const_cast<vmsdk::config::Boolean &>(options::GetEnableVectorSharing());
    VMSDK_EXPECT_OK(enable_sharing.SetValue(false));
    VectorRegistry::Construct(&fake_ctx_);
  }

  void TearDown() override {
    SchemaManager::InitInstance(nullptr);
    coordinator::MetadataManager::InitInstance(nullptr);
    KeyspaceEventManager::InitInstance(nullptr);
    ValkeySearch::InitInstance(nullptr);
    VectorRegistry::Destruct();
    auto &enable_sharing =
        const_cast<vmsdk::config::Boolean &>(options::GetEnableVectorSharing());
    VMSDK_EXPECT_OK(enable_sharing.SetValue(true));
    vmsdk::ValkeyTest::TearDown();
  }

  virtual bool CoordinatorEnabled() const { return true; }

  // Replaces the SchemaManager (and MetadataManager, in coordinator mode) with
  // fresh instances.
  void InitManagers(bool coordinator_enabled) {
    SchemaManager::InitInstance(nullptr);
    coordinator::MetadataManager::InitInstance(nullptr);
    if (coordinator_enabled) {
      coordinator::MetadataManager::InitInstance(
          std::make_unique<coordinator::MetadataManager>(&fake_ctx_,
                                                         *mock_client_pool_));
    }
    SchemaManager::InitInstance(std::make_unique<TestableSchemaManager>(
        &fake_ctx_, []() {}, nullptr, coordinator_enabled));
  }

  // A small HNSW vector index over `key_prefixes` (default "prefix_<name>:").
  static data_model::IndexSchema VectorIndex(
      const std::string &name, std::vector<std::string> key_prefixes = {},
      int db_num = kDbNum) {
    if (key_prefixes.empty()) {
      key_prefixes = {"prefix_" + name + ":"};
    }
    data_model::IndexSchema proto;
    proto.set_name(name);
    proto.set_db_num(db_num);
    for (const auto &prefix : key_prefixes) {
      proto.add_subscribed_key_prefixes(prefix);
    }
    proto.set_attribute_data_type(data_model::ATTRIBUTE_DATA_TYPE_HASH);
    auto *attr = proto.add_attributes();
    attr->set_alias("attr_" + name);
    attr->set_identifier("field_" + name);
    auto *vec = attr->mutable_index()->mutable_vector_index();
    vec->set_dimension_count(4);
    vec->set_normalize(false);
    vec->set_distance_metric(data_model::DISTANCE_METRIC_COSINE);
    vec->set_vector_data_type(data_model::VECTOR_DATA_TYPE_FLOAT32);
    vec->set_initial_cap(10);
    auto *hnsw = vec->mutable_hnsw_algorithm();
    hnsw->set_m(16);
    hnsw->set_ef_construction(200);
    hnsw->set_ef_runtime(10);
    return proto;
  }

  void CreateIndex(const std::string &name,
                   std::vector<std::string> key_prefixes = {},
                   int db_num = kDbNum) {
    auto result = SchemaManager::Instance().CreateIndexSchema(
        &fake_ctx_, VectorIndex(name, std::move(key_prefixes), db_num));
    ASSERT_TRUE(result.ok()) << result.status();
  }

  static constexpr int kDbNum = 0;
  ValkeyModuleCtx fake_ctx_;
  std::unique_ptr<coordinator::MockClientPool> mock_client_pool_;
};

// Hashtag validation for single-slot indexes.
class HashtagAliasValidationTest : public AliasPropertyTestBase {
 public:
  bool CoordinatorEnabled() const override { return false; }
};

TEST_F(HashtagAliasValidationTest, AliasHashtagMustMatchTheIndex) {
  CreateIndex("my_idx{slot1}", {"doc:{slot1}:"});
  CreateIndex("regular_index", {"doc:"});
  struct Case {
    const char *index;
    const char *alias;
    bool accepted;
  };
  for (const auto &c : std::vector<Case>{
           {"my_idx{slot1}", "alias{slot1}", true},
           {"my_idx{slot1}", "plain_alias", false},
           {"my_idx{slot1}", "alias{different}", false},
           {"regular_index", "plain_alias", true},
           {"regular_index", "alias{anything}", true},
       }) {
    SCOPED_TRACE(absl::StrCat(c.index, " <- ", c.alias));
    for (bool update : {false, true}) {
      auto status =
          update ? SchemaManager::Instance().UpdateAlias(
                       kDbNum, absl::StrCat("u_", c.alias), c.index)
                 : SchemaManager::Instance().AddAlias(kDbNum, c.alias, c.index);
      if (c.accepted) {
        VMSDK_EXPECT_OK(status) << "update=" << update;
      } else {
        EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument)
            << "update=" << update;
        EXPECT_THAT(status.message(),
                    testing::HasSubstr("hashtag does not match"));
      }
    }
  }
}

// OnSwapDB swaps the alias maps of the two databases.
class SwapDBAliasAtomicityTest : public AliasPropertyTestBase {
 public:
  bool CoordinatorEnabled() const override { return false; }
  static constexpr int kDbNum0 = 0;
  static constexpr int kDbNum1 = 1;
};

TEST_F(SwapDBAliasAtomicityTest, SwapDBSwapsAliasMaps) {
  using Aliases = std::vector<std::pair<std::string, std::string>>;
  CreateIndex("idx0", {}, kDbNum0);
  CreateIndex("idx1", {}, kDbNum1);
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum0, "a0", "idx0"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum0, "b0", "idx0"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum1, "a1", "idx1"));

  ValkeyModuleSwapDbInfo swap_info;
  swap_info.version = VALKEYMODULE_SWAPDBINFO_VERSION;
  swap_info.dbnum_first = kDbNum0;
  swap_info.dbnum_second = kDbNum1;
  SchemaManager::Instance().OnSwapDB(&swap_info);

  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum0),
            (Aliases{{"a1", "idx1"}}));
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum1),
            (Aliases{{"a0", "idx0"}, {"b0", "idx0"}}));
}

// Aliases of several indexes in one database, as vs_alias metadata entries.
class CrossIndexAliasConflictTest : public AliasPropertyTestBase {
 public:
  void SimulateAliasCallback(const std::string &index_name,
                             const std::vector<std::string> &aliases) {
    for (const auto &alias : aliases) {
      VMSDK_EXPECT_OK(
          SchemaManager::Instance().AddAlias(kDbNum, alias, index_name));
    }
  }
};

// FT.CREATE over an existing alias name succeeds: the index shadows the alias,
// which stays registered and resolves again once this index is dropped.
TEST_F(CrossIndexAliasConflictTest, CreateIndexShadowsAliasUntilDropped) {
  CreateIndex("idx_a");
  SimulateAliasCallback("idx_a", {"shared_name"});
  CreateIndex("shared_name");

  auto shadowing =
      SchemaManager::Instance().GetIndexSchema(kDbNum, "shared_name");
  ASSERT_TRUE(shadowing.ok());
  EXPECT_EQ(shadowing.value()->GetName(), "shared_name");
  EXPECT_TRUE(
      SchemaManager::Instance().GetAliasesForIndex(kDbNum, "idx_a").empty());

  VMSDK_EXPECT_OK(
      SchemaManager::Instance().RemoveIndexSchema(kDbNum, "shared_name"));
  auto resolved =
      SchemaManager::Instance().GetIndexSchema(kDbNum, "shared_name");
  ASSERT_TRUE(resolved.ok()) << resolved.status();
  EXPECT_EQ(resolved.value()->GetName(), "idx_a");
  EXPECT_EQ(SchemaManager::Instance().GetAliasesForIndex(kDbNum, "idx_a"),
            std::vector<std::string>{"shared_name"});
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (std::vector<std::pair<std::string, std::string>>{
                {"shared_name", "idx_a"}}));
}

// A real index that shadows an alias is a valid ALIASADD/ALIASUPDATE target.
TEST_F(CrossIndexAliasConflictTest, ShadowingIndexIsValidAliasTarget) {
  CreateIndex("idx_a");
  CreateIndex("idx_b");
  SimulateAliasCallback("idx_a", {"shared_name"});
  CreateIndex("shared_name");

  VMSDK_EXPECT_OK(
      SchemaManager::Instance().AddAlias(kDbNum, "added", "shared_name"));
  SimulateAliasCallback("idx_b", {"updated"});
  VMSDK_EXPECT_OK(
      SchemaManager::Instance().UpdateAlias(kDbNum, "updated", "shared_name"));

  auto shadowing =
      SchemaManager::Instance().GetIndexSchema(kDbNum, "shared_name");
  ASSERT_TRUE(shadowing.ok());
  for (const auto *alias : {"added", "updated"}) {
    auto resolved = SchemaManager::Instance().GetIndexSchema(kDbNum, alias);
    ASSERT_TRUE(resolved.ok()) << alias;
    EXPECT_EQ(resolved.value(), shadowing.value()) << alias;
  }
}

// Fails index metadata writes: lets `skip` through, then fails `fail`.
class AliasWriteFailureTest : public CrossIndexAliasConflictTest {
 protected:
  void TearDown() override {
    VMSDK_EXPECT_OK(
        vmsdk::debug::ControlledSet("ForceAliasMetadataWriteSkip", "0"));
    VMSDK_EXPECT_OK(
        vmsdk::debug::ControlledSet("ForceAliasMetadataWriteFailCount", "0"));
    CrossIndexAliasConflictTest::TearDown();
  }

  static void FailWrites(int skip, int fail) {
    VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet("ForceAliasMetadataWriteSkip",
                                                std::to_string(skip)));
    VMSDK_EXPECT_OK(vmsdk::debug::ControlledSet(
        "ForceAliasMetadataWriteFailCount", std::to_string(fail)));
  }
};

TEST_F(AliasWriteFailureTest, AddAndRemoveSurfaceWriteFailure) {
  CreateIndex("idx_a");

  FailWrites(/*skip=*/0, /*fail=*/1);
  EXPECT_EQ(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx_a").code(),
            absl::StatusCode::kInternal);
  EXPECT_TRUE(SchemaManager::Instance().GetAllAliases(kDbNum).empty());

  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx_a"));
  FailWrites(/*skip=*/0, /*fail=*/1);
  EXPECT_EQ(SchemaManager::Instance().RemoveAlias(kDbNum, "p1").code(),
            absl::StatusCode::kInternal);
  EXPECT_EQ(
      SchemaManager::Instance().GetAllAliases(kDbNum),
      (std::vector<std::pair<std::string, std::string>>{{"p1", "idx_a"}}));
}

// Cross-node alias convergence. Alias commands run on an "origin" node, and
// every metadata entry they commit is recorded. The entries are then delivered
// to fresh "peer" nodes the way reconciliation can deliver them: any
// interleaving across indexes, per-index versions in order, intermediate
// versions possibly skipped, and without updating the peer's stored metadata
// until the callbacks are done. Every peer must end with the same alias map.
class AliasConvergenceTest : public CrossIndexAliasConflictTest {
 public:
  using LiveAliases = std::vector<std::pair<std::string, std::string>>;
  // (type, encoded ObjName) -> committed entries, in version order.
  using History = std::map<std::pair<std::string, std::string>,
                           std::vector<coordinator::GlobalMetadataEntry>>;

  void SetUp() override {
    CrossIndexAliasConflictTest::SetUp();
    ON_CALL(*kMockValkeyModule,
            Call(testing::_, testing::StrEq("FT.INTERNAL_UPDATE"), testing::_,
                 testing::_, testing::_, testing::_, testing::_, testing::_))
        .WillByDefault(testing::Return(
            reinterpret_cast<ValkeyModuleCallReply *>(0xDEADBEEF)));
  }

  void TearDown() override {
    kMockValkeyModule->RunPendingOneShots();
    CrossIndexAliasConflictTest::TearDown();
  }

  void ResetNode() {
    kMockValkeyModule->RunPendingOneShots();
    InitManagers(/*coordinator_enabled=*/true);
  }

  // Appends every entry whose version is not yet in `history`.
  void Record(History &history) {
    auto metadata =
        coordinator::MetadataManager::Instance().GetGlobalMetadata();
    for (const auto &[type, inner] : metadata->type_namespace_map()) {
      for (const auto &[id, entry] : inner.entries()) {
        auto &entries = history[{type, id}];
        if (entries.empty() || entries.back().version() < entry.version()) {
          entries.push_back(entry);
        }
      }
    }
  }

  // Delivers `history` to the current node through the metadata callbacks
  // only. With `rng`, intermediate versions are dropped at random and indexes
  // are interleaved at random; without it, everything is delivered in order.
  void Deliver(const History &history, std::mt19937 *rng = nullptr) {
    std::vector<std::vector<const coordinator::GlobalMetadataEntry *>> streams;
    std::vector<std::pair<std::string, std::string>> ids;
    for (const auto &[id, entries] : history) {
      std::vector<const coordinator::GlobalMetadataEntry *> stream;
      for (size_t i = 0; i < entries.size(); ++i) {
        bool last = i + 1 == entries.size();
        if (last || rng == nullptr || (*rng)() % 2 == 0) {
          stream.push_back(&entries[i]);
        }
      }
      streams.push_back(std::move(stream));
      ids.push_back(id);
    }
    std::vector<size_t> cursor(streams.size(), 0);
    size_t remaining = 0;
    for (const auto &s : streams) {
      remaining += s.size();
    }
    while (remaining > 0) {
      size_t pick = rng ? (*rng)() % streams.size() : 0;
      while (cursor[pick] == streams[pick].size()) {
        pick = (pick + 1) % streams.size();
      }
      auto status = coordinator::MetadataManager::Instance().TriggerCallbacks(
          ids[pick].first, coordinator::ObjName::Decode(ids[pick].second),
          *streams[pick][cursor[pick]++]);
      ASSERT_TRUE(status.ok()) << status;
      --remaining;
    }
  }

  // Delivers the latest entries as one ReconcileMetadata batch, the way a
  // full sync or a healed partition does.
  void ReconcileLatest(const History &history) {
    coordinator::GlobalMetadata proposed;
    for (const auto &[key, versions] : history) {
      (*(*proposed.mutable_type_namespace_map())[key.first]
            .mutable_entries())[key.second] = versions.back();
    }
    proposed.mutable_version_header()->set_top_level_version(1);
    VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().ReconcileMetadata(
        proposed, "test"));
  }

  // Replays `history` onto many fresh peers and checks each one ends with
  // `expected`.
  void ExpectPeersConverge(const History &history,
                           const LiveAliases &expected) {
    ResetNode();
    Deliver(history);
    EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum), expected)
        << "in-order delivery";

    ResetNode();
    ReconcileLatest(history);
    EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum), expected)
        << "single reconcile batch";

    std::mt19937 rng(20261002);
    for (int trial = 0; trial < 50; ++trial) {
      ResetNode();
      Deliver(history, &rng);
      ASSERT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum), expected)
          << "random delivery, trial " << trial;
    }
  }
};

// ---------------------------------------------------------------------------
// Liveness: an alias is a vs_alias entry that is live only while the index it
// was made against exists at the same metadata version.
// ---------------------------------------------------------------------------

class AliasLivenessTest : public AliasConvergenceTest {
 public:
  coordinator::IndexFingerprintVersion IndexEntry(const std::string &name) {
    auto ifv =
        coordinator::MetadataManager::Instance().GetEntryFingerprintVersion(
            kSchemaManagerMetadataTypeName, coordinator::ObjName(kDbNum, name));
    EXPECT_TRUE(ifv.ok()) << ifv.status();
    return ifv.ok() ? *ifv : coordinator::IndexFingerprintVersion();
  }

  data_model::AliasEntry AliasEntryOf(const std::string &alias) {
    auto content = coordinator::MetadataManager::Instance().GetEntryContent(
        kAliasMetadataTypeName, coordinator::ObjName(kDbNum, alias));
    data_model::AliasEntry entry;
    EXPECT_TRUE(content.ok()) << content.status();
    if (content.ok()) {
      EXPECT_TRUE(content->UnpackTo(&entry));
    }
    return entry;
  }

  uint32_t TopLevelVersion() {
    return coordinator::MetadataManager::Instance()
        .GetGlobalMetadata()
        ->version_header()
        .top_level_version();
  }

  uint32_t TopLevelMinVersion() {
    return coordinator::MetadataManager::Instance()
        .GetGlobalMetadata()
        ->version_header()
        .top_level_min_version();
  }

  std::shared_ptr<IndexSchema> Schema(const std::string &name) {
    return SchemaManager::Instance().GetIndexSchema(kDbNum, name).value();
  }
};

// A dropped owner's alias does not come back when the name is recreated, on
// the origin or on any peer, and an alias edit elsewhere does not revive it.
TEST_F(AliasLivenessTest, DroppedOwnersAliasStaysDeadWhenNameIsRecreated) {
  History history;
  CreateIndex("idx1");
  CreateIndex("idx2");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx1"));
  const uint32_t alias_index_version = AliasEntryOf("p1").index_version();

  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveIndexSchema(kDbNum, "idx1"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p2", "idx2"));
  Record(history);
  const LiveAliases expected = {{"p2", "idx2"}};
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum), expected);
  ExpectPeersConverge(history, expected);

  // The recreated index must be strictly newer than the alias's target.
  ResetNode();
  History full_history;
  CreateIndex("idx1");
  CreateIndex("idx2");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx1"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveIndexSchema(kDbNum, "idx1"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p2", "idx2"));
  CreateIndex("idx1");
  Record(full_history);
  EXPECT_GT(IndexEntry("idx1").version(), alias_index_version);
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum), expected);
  EXPECT_FALSE(SchemaManager::Instance().GetIndexSchema(kDbNum, "p1").ok());
  ExpectPeersConverge(full_history, expected);
}

// Alias commands never write the index's entry or rebuild its schema.
TEST_F(AliasLivenessTest, AliasCommandsLeaveTheIndexEntryAlone) {
  CreateIndex("idx_a");
  CreateIndex("idx_b");
  const auto before_a = IndexEntry("idx_a");
  const auto before_b = IndexEntry("idx_b");
  auto *ptr_a = Schema("idx_a").get();
  auto *ptr_b = Schema("idx_b").get();
  auto expect_untouched = [&](absl::string_view step) {
    SCOPED_TRACE(step);
    for (const auto &[name, before, ptr] :
         {std::tuple{"idx_a", before_a, ptr_a},
          std::tuple{"idx_b", before_b, ptr_b}}) {
      auto now = IndexEntry(name);
      EXPECT_EQ(now.version(), before.version()) << name;
      EXPECT_EQ(now.fingerprint(), before.fingerprint()) << name;
      EXPECT_EQ(Schema(name)->GetVersion(), before.version()) << name;
      EXPECT_EQ(Schema(name).get(), ptr) << name;
    }
  };

  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx_a"));
  expect_untouched("add");
  // The alias is its own entry; the index's entry lists no aliases.
  EXPECT_EQ(AliasEntryOf("p1").index_name(), "idx_a");
  auto index_entry = coordinator::MetadataManager::Instance().GetEntryContent(
      kSchemaManagerMetadataTypeName, coordinator::ObjName(kDbNum, "idx_a"));
  ASSERT_TRUE(index_entry.ok()) << index_entry.status();
  data_model::IndexSchema stored_proto;
  ASSERT_TRUE(index_entry->UnpackTo(&stored_proto));
  EXPECT_EQ(stored_proto.aliases_size(), 0);
  VMSDK_EXPECT_OK(SchemaManager::Instance().UpdateAlias(kDbNum, "p1", "idx_b"));
  expect_untouched("update");
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveAlias(kDbNum, "p1"));
  expect_untouched("remove");
}

// FLUSHDB recreates every schema; the recreated one has to carry its entry's
// fingerprint and version, or every alias made against it would die.
TEST_F(AliasLivenessTest, FlushDbKeepsAliasesLive) {
  CreateIndex("idx");
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveIndexSchema(kDbNum, "idx"));
  CreateIndex("idx");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx"));
  const auto entry = IndexEntry("idx");
  ASSERT_GT(entry.version(), 0u);
  auto *before = Schema("idx").get();

  SchemaManager::Instance().OnFlushDBEnded(&fake_ctx_, kDbNum);
  kMockValkeyModule->RunPendingOneShots();

  auto after = Schema("idx");
  EXPECT_NE(after.get(), before);
  EXPECT_TRUE(after->IsVersionStamped());
  EXPECT_EQ(after->GetVersion(), entry.version());
  EXPECT_EQ(after->GetFingerprint(), entry.fingerprint());
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (LiveAliases{{"p1", "idx"}}));

  // Delivered through the callbacks only, the schema has no stored entry, so
  // FLUSHDB recreates it from the old schema; that keeps the old stamp.
  History history;
  Record(history);
  ResetNode();
  Deliver(history);
  ASSERT_FALSE(coordinator::MetadataManager::Instance()
                   .GetEntryContent(kSchemaManagerMetadataTypeName,
                                    coordinator::ObjName(kDbNum, "idx"))
                   .ok());
  SchemaManager::Instance().OnFlushDBEnded(&fake_ctx_, kDbNum);
  kMockValkeyModule->RunPendingOneShots();
  EXPECT_TRUE(Schema("idx")->IsVersionStamped());
  EXPECT_EQ(Schema("idx")->GetVersion(), entry.version());
  EXPECT_EQ(Schema("idx")->GetFingerprint(), entry.fingerprint());
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (LiveAliases{{"p1", "idx"}}));
}

// ALIASUPDATE onto the current target writes nothing; a move is one write.
TEST_F(AliasLivenessTest, UpdateWritesOnlyWhenTheTargetChanges) {
  CreateIndex("idx_a");
  CreateIndex("idx_b");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx_a"));
  const uint32_t top = TopLevelVersion();
  const uint32_t alias_version =
      coordinator::MetadataManager::Instance()
          .GetEntryFingerprintVersion(kAliasMetadataTypeName,
                                      coordinator::ObjName(kDbNum, "p1"))
          ->version();

  EXPECT_EQ(
      SchemaManager::Instance().CheckUpdateAlias(kDbNum, "p1", "idx_a").value(),
      AliasWrite::kNoop);
  VMSDK_EXPECT_OK(SchemaManager::Instance().UpdateAlias(kDbNum, "p1", "idx_a"));
  EXPECT_EQ(TopLevelVersion(), top);

  VMSDK_EXPECT_OK(SchemaManager::Instance().UpdateAlias(kDbNum, "p1", "idx_b"));
  EXPECT_EQ(TopLevelVersion(), top + 1);
  EXPECT_GT(coordinator::MetadataManager::Instance()
                .GetEntryFingerprintVersion(kAliasMetadataTypeName,
                                            coordinator::ObjName(kDbNum, "p1"))
                ->version(),
            alias_version);
}

// A dead alias is hidden from every reader and can be reused or deleted.
TEST_F(AliasLivenessTest, DeadAliasIsHiddenAndReusable) {
  CreateIndex("idx_a");
  CreateIndex("idx_b");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx_a"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p2", "idx_b"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveIndexSchema(kDbNum, "idx_a"));

  EXPECT_FALSE(SchemaManager::Instance().GetIndexSchema(kDbNum, "p1").ok());
  EXPECT_FALSE(SchemaManager::Instance().GetAliasOwner(kDbNum, "p1"));
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (LiveAliases{{"p2", "idx_b"}}));
  EXPECT_TRUE(
      SchemaManager::Instance().GetAliasesForIndex(kDbNum, "idx_a").empty());
  // Recreated under the same name: still dead.
  CreateIndex("idx_a");
  EXPECT_TRUE(
      SchemaManager::Instance().GetAliasesForIndex(kDbNum, "idx_a").empty());
  EXPECT_FALSE(SchemaManager::Instance().GetAliasOwner(kDbNum, "p1"));

  // ADD and UPDATE treat the dead name as free.
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx_b"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().UpdateAlias(kDbNum, "p1", "idx_a"));
  EXPECT_EQ(SchemaManager::Instance().GetAliasOwner(kDbNum, "p1"), "idx_a");
}

// ALIASDEL on a dead alias deletes the entry; on an absent one it reports it.
TEST_F(AliasLivenessTest, DeletingADeadAliasSucceedsAndLowersTheFloor) {
  CreateIndex("idx");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx"));
  EXPECT_EQ(TopLevelMinVersion(), kRelease14.ToInt());
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveIndexSchema(kDbNum, "idx"));
  EXPECT_EQ(TopLevelMinVersion(), kRelease14.ToInt());  // dead entries count

  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveAlias(kDbNum, "p1"));
  EXPECT_FALSE(coordinator::MetadataManager::Instance()
                   .GetEntryContent(kAliasMetadataTypeName,
                                    coordinator::ObjName(kDbNum, "p1"))
                   .ok());
  EXPECT_LT(TopLevelMinVersion(), kRelease14.ToInt());
  auto computed = coordinator::MetadataManager::Instance().ComputeMinVersion();
  VMSDK_EXPECT_OK(computed);
  EXPECT_LT(computed->ToInt(), kRelease14.ToInt());

  for (const char *alias : {"p1", "never_existed"}) {
    auto status = SchemaManager::Instance().RemoveAlias(kDbNum, alias);
    EXPECT_EQ(status.code(), absl::StatusCode::kNotFound) << alias;
    EXPECT_EQ(status.message(), "Alias does not exist") << alias;
  }
}

// A dead alias still raises the floor, so a peer below it is still warned
// about; a tombstone does not.
TEST_F(AliasLivenessTest, DeadAliasKeepsOldPeersInView) {
  ON_CALL(*kMockValkeyModule,
          GetClusterNodeInfo(testing::_, testing::_, testing::_, testing::_,
                             testing::_, testing::_))
      .WillByDefault(testing::Return(VALKEYMODULE_ERR));
  auto deliver_old_header = [this](char peer) {
    auto header = std::make_unique<coordinator::GlobalMetadataVersionHeader>();
    header->set_top_level_version(0);
    header->set_module_version(0);
    coordinator::MetadataManager::Instance().HandleBroadcastedMetadata(
        &fake_ctx_, std::string(VALKEYMODULE_NODE_ID_LEN, peer).c_str(),
        std::move(header));
  };
  auto &warnings = Metrics::GetStats().metadata_old_peer_warnings_cnt;
  CreateIndex("idx");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveIndexSchema(kDbNum, "idx"));
  ASSERT_TRUE(SchemaManager::Instance().GetAllAliases(kDbNum).empty());

  const uint64_t before = warnings;
  deliver_old_header('x');
  EXPECT_EQ(warnings, before + 1);

  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveAlias(kDbNum, "p1"));
  deliver_old_header('y');
  EXPECT_EQ(warnings, before + 1);
}

// An alias entry raises the floor to 1.4.0 and deleting the last one lowers
// it. Reconciling an entry with a higher floor leaves the node's floor alone.
TEST_F(AliasLivenessTest, MinVersionFollowsLiveAliasEntries) {
  CreateIndex("idx");
  const uint32_t index_only_floor = TopLevelMinVersion();
  EXPECT_LT(index_only_floor, kRelease14.ToInt());
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p2", "idx"));
  EXPECT_EQ(TopLevelMinVersion(), kRelease14.ToInt());
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveAlias(kDbNum, "p1"));
  EXPECT_EQ(TopLevelMinVersion(), kRelease14.ToInt());
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveAlias(kDbNum, "p2"));
  EXPECT_EQ(TopLevelMinVersion(), index_only_floor);

  // Reconcile does not recompute the floor.
  History history;
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p3", "idx"));
  Record(history);
  ResetNode();
  CreateIndex("idx");
  const uint32_t floor_before = TopLevelMinVersion();
  ReconcileLatest(history);
  EXPECT_EQ(TopLevelMinVersion(), floor_before);
}

// An alias named like its own index dies with it rather than being uncovered
// by the drop.
TEST_F(AliasLivenessTest, SelfNamedAliasDiesWithItsIndex) {
  CreateIndex("p");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p", "p"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveIndexSchema(kDbNum, "p"));
  EXPECT_FALSE(SchemaManager::Instance().GetIndexSchema(kDbNum, "p").ok());
  EXPECT_TRUE(SchemaManager::Instance().GetAllAliases(kDbNum).empty());
}

// A structural rebuild of an index (same entry delivered again) keeps the
// aliases made against it.
TEST_F(AliasLivenessTest, IndexRebuildKeepsItsAliases) {
  CreateIndex("idx");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx"));
  auto *before = Schema("idx").get();
  auto content = coordinator::MetadataManager::Instance().GetEntryContent(
      kSchemaManagerMetadataTypeName, coordinator::ObjName(kDbNum, "idx"));
  VMSDK_EXPECT_OK(content);
  coordinator::GlobalMetadataEntry entry;
  entry.set_version(IndexEntry("idx").version());
  entry.set_fingerprint(IndexEntry("idx").fingerprint());
  *entry.mutable_content() = *content;

  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().TriggerCallbacks(
      kSchemaManagerMetadataTypeName, coordinator::ObjName(kDbNum, "idx"),
      entry));

  EXPECT_NE(Schema("idx").get(), before);
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (LiveAliases{{"p1", "idx"}}));
}

// The same entries delivered in any form give the same live set, with each
// schema carrying its entry's version.
TEST_F(AliasLivenessTest, DeliveryOrderDoesNotChangeTheLiveSet) {
  History history;
  CreateIndex("idx_a");
  CreateIndex("idx_b");
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx_a"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p2", "idx_b"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().UpdateAlias(kDbNum, "p2", "idx_a"));
  Record(history);
  const LiveAliases expected = {{"p1", "idx_a"}, {"p2", "idx_a"}};
  const auto versions = std::make_pair(IndexEntry("idx_a").version(),
                                       IndexEntry("idx_b").version());
  auto expect_state = [&](absl::string_view how) {
    SCOPED_TRACE(how);
    EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum), expected);
    EXPECT_EQ(Schema("idx_a")->GetVersion(), versions.first);
    EXPECT_EQ(Schema("idx_b")->GetVersion(), versions.second);
  };
  auto deliver = [&](bool aliases_first) {
    ResetNode();
    for (bool alias_pass : {aliases_first, !aliases_first}) {
      History part;
      for (const auto &[key, entries] : history) {
        if ((key.first == kAliasMetadataTypeName) == alias_pass) {
          part[key] = entries;
        }
      }
      Deliver(part);
    }
  };

  deliver(/*aliases_first=*/true);
  expect_state("alias entries first");
  deliver(/*aliases_first=*/false);
  expect_state("index entries first");
  ResetNode();
  ReconcileLatest(history);
  expect_state("one reconcile");

  // A full sync applies the metadata without callbacks and then fills the
  // alias map from it at the end of loading.
  ResetNode();
  coordinator::GlobalMetadata proposed;
  for (const auto &[key, versions_of] : history) {
    (*(*proposed.mutable_type_namespace_map())[key.first]
          .mutable_entries())[key.second] = versions_of.back();
  }
  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().ReconcileMetadata(
      proposed, "test", /*trigger_callbacks=*/false));
  Deliver([&] {
    History indexes_only;
    for (const auto &[key, entries] : history) {
      if (key.first == kSchemaManagerMetadataTypeName) {
        indexes_only[key] = entries;
      }
    }
    return indexes_only;
  }());
  EXPECT_TRUE(SchemaManager::Instance().GetAllAliases(kDbNum).empty());
  coordinator::MetadataManager::Instance().OnLoadingEnded(&fake_ctx_);
  expect_state("full sync then loading ended");
}

// An index schema nobody stamped has no version; an alias against version 0
// must not read as live, and a new alias against it is refused.
TEST_F(AliasLivenessTest, UnstampedSchemaIsNeverTheTargetOfALiveAlias) {
  auto unstamped = CreateIndexSchema("idx_u", &fake_ctx_, nullptr, {}, kDbNum);
  ASSERT_TRUE(unstamped.ok()) << unstamped.status();
  ASSERT_FALSE((*unstamped)->IsVersionStamped());

  auto refused = SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx_u");
  EXPECT_EQ(refused.code(), absl::StatusCode::kInternal);
  EXPECT_EQ(refused.message(), "Index version not yet known");

  data_model::AliasEntry entry;
  entry.set_index_name("idx_u");
  entry.set_index_version(0);
  entry.set_index_fingerprint(1);
  auto any = std::make_unique<google::protobuf::Any>();
  any->PackFrom(entry);
  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().CreateEntry(
      kAliasMetadataTypeName, coordinator::ObjName(kDbNum, "p1"),
      std::move(any)));
  EXPECT_TRUE(SchemaManager::Instance().GetAllAliases(kDbNum).empty());

  SchemaManager::Instance().PopulateFingerprintVersionFromMetadata(
      kDbNum, "idx_u", 1, 0);
  EXPECT_TRUE((*unstamped)->IsVersionStamped());
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (LiveAliases{{"p1", "idx_u"}}));
}

// An index replaced by different content at the same version (two nodes
// created it at once and reconcile picked the other one) kills its aliases.
TEST_F(AliasLivenessTest, SameVersionReplacementKillsTheAlias) {
  CreateIndex("idx", {"a:"});
  VMSDK_EXPECT_OK(SchemaManager::Instance().AddAlias(kDbNum, "p1", "idx"));
  const auto obj_name = coordinator::ObjName(kDbNum, "idx");
  auto replacement = coordinator::MetadataManager::Instance()
                         .GetGlobalMetadata()
                         ->type_namespace_map()
                         .at(kSchemaManagerMetadataTypeName)
                         .entries()
                         .at(obj_name.Encode());
  data_model::IndexSchema proto;
  ASSERT_TRUE(replacement.content().UnpackTo(&proto));
  proto.clear_subscribed_key_prefixes();
  proto.add_subscribed_key_prefixes("b:");
  replacement.mutable_content()->PackFrom(proto);
  replacement.set_fingerprint(replacement.fingerprint() + 1);

  VMSDK_EXPECT_OK(coordinator::MetadataManager::Instance().TriggerCallbacks(
      kSchemaManagerMetadataTypeName, obj_name, replacement));
  ASSERT_EQ(Schema("idx")->GetVersion(), replacement.version());
  EXPECT_TRUE(SchemaManager::Instance().GetAllAliases(kDbNum).empty());
  EXPECT_FALSE(SchemaManager::Instance().GetIndexSchema(kDbNum, "p1").ok());
}

// ---------------------------------------------------------------------------
// Without the coordinator the aliases live in the index's own section.
// ---------------------------------------------------------------------------

class StandaloneAliasPersistenceTest : public AliasPropertyTestBase {
 public:
  bool CoordinatorEnabled() const override { return false; }

  std::unique_ptr<data_model::RDBSection> SectionFor(
      const std::string &name, std::vector<std::string> aliases) {
    auto proto = VectorIndex(name, {name + ":"});
    for (const auto &alias : aliases) {
      proto.add_aliases(alias);
    }
    auto section = std::make_unique<data_model::RDBSection>();
    section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
    *section->mutable_index_schema_contents() = proto;
    section->set_supplemental_count(0);
    return section;
  }
};

TEST_F(StandaloneAliasPersistenceTest, LoadedAliasesAreRestoredAndSaved) {
  FakeSafeRDB fake_rdb;
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, SectionFor("idx", {"b_alias", "a_alias"}),
      SupplementalContentIter(&fake_rdb, 0)));
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (std::vector<std::pair<std::string, std::string>>{
                {"a_alias", "idx"}, {"b_alias", "idx"}}));

  // Dropping the index takes its aliases with it, so a recreated index does
  // not get them back.
  VMSDK_EXPECT_OK(SchemaManager::Instance().RemoveIndexSchema(kDbNum, "idx"));
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, SectionFor("idx", {}),
      SupplementalContentIter(&fake_rdb, 0)));
  EXPECT_TRUE(SchemaManager::Instance().GetAllAliases(kDbNum).empty());
}

TEST_F(StandaloneAliasPersistenceTest, StagedAliasesSwapInOnLoadingEnded) {
  ON_CALL(*kMockValkeyModule, GetContextFromIO(testing::_))
      .WillByDefault(testing::Return(&fake_ctx_));
  FakeSafeRDB fake_rdb;
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, SectionFor("old_idx", {"old_alias"}),
      SupplementalContentIter(&fake_rdb, 0)));
  // A failed load must not leave its staged aliases for the next one.
  SchemaManager::Instance().OnReplicationLoadStart(&fake_ctx_);
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, SectionFor("new_idx", {"lost_alias"}),
      SupplementalContentIter(&fake_rdb, 0)));
  SchemaManager::Instance().OnLoadingFailed(&fake_ctx_);
  SchemaManager::Instance().OnReplicationLoadStart(&fake_ctx_);
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, SectionFor("new_idx", {"new_alias"}),
      SupplementalContentIter(&fake_rdb, 0)));
  // Still serving the old state.
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (std::vector<std::pair<std::string, std::string>>{
                {"old_alias", "old_idx"}}));

  SchemaManager::Instance().OnLoadingEnded(&fake_ctx_);
  EXPECT_EQ(SchemaManager::Instance().GetAllAliases(kDbNum),
            (std::vector<std::pair<std::string, std::string>>{
                {"new_alias", "new_idx"}}));
}

class CoordinatorLoadsStandaloneRdbTest
    : public StandaloneAliasPersistenceTest {
 public:
  bool CoordinatorEnabled() const override { return true; }
};

// A standalone RDB has no entries to move aliases into: the index loads and
// its aliases are ignored.
TEST_F(CoordinatorLoadsStandaloneRdbTest, AliasesInTheIndexSectionAreIgnored) {
  FakeSafeRDB fake_rdb;
  VMSDK_EXPECT_OK(SchemaManager::Instance().LoadIndex(
      &fake_ctx_, SectionFor("idx", {"a_alias"}),
      SupplementalContentIter(&fake_rdb, 0)));
  VMSDK_EXPECT_OK(SchemaManager::Instance().GetIndexSchema(kDbNum, "idx"));
  EXPECT_TRUE(SchemaManager::Instance().GetAllAliases(kDbNum).empty());
}

// ---------------------------------------------------------------------------
// In-process nodes with lossy, shuffled, duplicated metadata pulls,
// restarts and full syncs, checked against an oracle computed from the op log
// alone.
//
// The managers are process singletons, so a node is its event log: switching
// to a node rebuilds its managers by replaying that log from empty. Every
// event is deterministic, which the replay checks by comparing each result
// with the one first observed.
//
// Commands call SchemaManager (AddAlias, UpdateAlias, RemoveAlias) directly,
// so the version gate and the command-layer ACL checks are outside the model.
// ---------------------------------------------------------------------------

class AliasPropertyTest : public AliasConvergenceTest {
 public:
  static constexpr int kNodes = 3;
  static constexpr const char *kNone = "<none>";

  struct Cmd {
    enum Kind { kCreate, kDrop, kAdd, kUpdate, kDel } kind;
    std::string name;
    std::string target;
    int definition = 0;
  };
  struct Rdb {
    std::vector<data_model::IndexSchema> indexes;
    std::optional<coordinator::GlobalMetadata> metadata;
  };
  struct Event {
    enum Kind { kCmd, kPull, kPartialPull, kFullSync, kRestart } kind;
    Cmd cmd;
    // kPull: the pulled metadata. kPartialPull: the entries whose callbacks
    // ran before the failing one.
    coordinator::GlobalMetadata metadata;
    Rdb rdb;
    absl::StatusCode code = absl::StatusCode::kOk;
  };
  struct Saved {
    Rdb rdb;
    std::set<int> knows;
    bool unsynced;
    uint32_t top_level_version;
  };
  struct Node {
    std::vector<Event> log;
    std::set<int> knows;    // ids of the ops this node's state reflects
    bool unsynced = false;  // restarted empty, has not pulled since
    std::optional<Saved> saved;
  };
  // One applied write. `key` is "i/<index>" or "a/<alias>".
  struct Op {
    int id;
    int node;
    char kind;  // C create, D drop, A alias add or update, X alias delete
    std::string key;
    std::string val;  // definition (C) or target index (A)
    std::set<int> past;
    bool unsynced;
  };
  struct Message {
    int to;
    int from;
    coordinator::GlobalMetadata metadata;
    std::set<int> knows;
    bool unsynced;
  };
  struct View {
    std::map<std::string, std::string> indexes;   // name -> definition
    std::map<std::string, std::string> aliases;   // live alias -> index
    std::map<std::string, std::string> versions;  // index -> schema version
    bool operator==(const View &) const = default;
  };

  static data_model::IndexSchema Definition(const std::string &name,
                                            int definition) {
    data_model::IndexSchema proto;
    proto.set_name(name);
    proto.set_db_num(kDbNum);
    proto.add_subscribed_key_prefixes(absl::StrCat(name, ":", definition, ":"));
    proto.set_attribute_data_type(data_model::ATTRIBUTE_DATA_TYPE_HASH);
    auto *attr = proto.add_attributes();
    attr->set_alias("n");
    attr->set_identifier("n");
    attr->mutable_index()->mutable_numeric_index();
    return proto;
  }

  static const coordinator::GlobalMetadataEntry *FindEntry(
      const coordinator::GlobalMetadata &metadata, absl::string_view type,
      const std::string &id) {
    auto type_it = metadata.type_namespace_map().find(std::string(type));
    if (type_it == metadata.type_namespace_map().end()) {
      return nullptr;
    }
    auto it = type_it->second.entries().find(id);
    return it == type_it->second.entries().end() ? nullptr : &it->second;
  }

  static std::map<std::string, std::string> Entries(
      const coordinator::GlobalMetadata &metadata) {
    std::map<std::string, std::string> entries;
    for (const auto &[type, inner] : metadata.type_namespace_map()) {
      for (const auto &[id, entry] : inner.entries()) {
        // Nothing reads an entry's min_version, and for an index it is the
        // writer's whole-schema floor, so byte-identical concurrent creates
        // can differ in it alone.
        auto compared = entry;
        compared.clear_min_version();
        entries[absl::StrCat(type, "/", id)] = compared.SerializeAsString();
      }
    }
    return entries;
  }

  static coordinator::MetadataManager &MM() {
    return coordinator::MetadataManager::Instance();
  }
  static SchemaManager &SM() { return SchemaManager::Instance(); }

  // ---- node state ---------------------------------------------------------

  void Fresh() {
    ResetNode();
    active_ = -1;
  }

  void Activate(int n) {
    if (active_ == n) {
      return;
    }
    Fresh();
    for (const auto &event : nodes_[n].log) {
      ASSERT_EQ(Run(event), event.code)
          << "replay of node " << n << " diverged";
    }
    active_ = n;
  }

  // Appends `event` to node n's log after running it on the active node n.
  absl::StatusCode Append(int n, Event event) {
    event.code = Run(event);
    nodes_[n].log.push_back(std::move(event));
    return nodes_[n].log.back().code;
  }

  absl::Status RunCmd(const Cmd &cmd) {
    switch (cmd.kind) {
      case Cmd::kCreate:
        return SM()
            .CreateIndexSchema(&fake_ctx_, Definition(cmd.name, cmd.definition))
            .status();
      case Cmd::kDrop:
        return SM().RemoveIndexSchema(kDbNum, cmd.name);
      case Cmd::kAdd:
        return SM().AddAlias(kDbNum, cmd.name, cmd.target);
      case Cmd::kUpdate:
        return SM().UpdateAlias(kDbNum, cmd.name, cmd.target);
      case Cmd::kDel:
        return SM().RemoveAlias(kDbNum, cmd.name);
    }
    return absl::InternalError("unreachable");
  }

  // An entry of `type` whose callback fails: its content is the other type's.
  static coordinator::GlobalMetadata Poison(
      absl::string_view type = kSchemaManagerMetadataTypeName,
      absl::string_view name = "poison") {
    coordinator::GlobalMetadata poison;
    coordinator::GlobalMetadataEntry entry;
    entry.set_version(1);
    entry.set_fingerprint(1);
    entry.set_encoding_version(kModuleVersion.ToInt());
    if (type == kAliasMetadataTypeName) {
      entry.mutable_content()->PackFrom(Definition("poison", 0));
    } else {
      entry.mutable_content()->PackFrom(data_model::AliasEntry());
    }
    (*(*poison.mutable_type_namespace_map())[std::string(type)]
          .mutable_entries())[coordinator::ObjName(kDbNum, name).Encode()] =
        entry;
    return poison;
  }

  absl::Status Load(const Rdb &rdb) {
    FakeSafeRDB fake_rdb;
    for (const auto &index : rdb.indexes) {
      auto section = std::make_unique<data_model::RDBSection>();
      section->set_type(data_model::RDB_SECTION_INDEX_SCHEMA);
      *section->mutable_index_schema_contents() = index;
      section->set_supplemental_count(0);
      VMSDK_RETURN_IF_ERROR(
          SM().LoadIndex(&fake_ctx_, std::move(section),
                         SupplementalContentIter(&fake_rdb, 0)));
    }
    if (rdb.metadata.has_value()) {
      auto section = std::make_unique<data_model::RDBSection>();
      section->set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
      *section->mutable_global_metadata_contents() = *rdb.metadata;
      VMSDK_RETURN_IF_ERROR(
          MM().LoadMetadata(&fake_ctx_, std::move(section),
                            SupplementalContentIter(&fake_rdb, 0)));
    }
    return absl::OkStatus();
  }

  Rdb Save() {
    Rdb rdb;
    auto names = SM().GetIndexSchemasInDB(kDbNum);
    std::vector<std::string> sorted(names.begin(), names.end());
    std::sort(sorted.begin(), sorted.end());
    for (const auto &name : sorted) {
      auto proto = SM().GetIndexSchema(kDbNum, name).value()->ToProto();
      // Load passes no supplemental sections, so a loaded index has no
      // attributes. Restore them so the next load passes schema validation.
      *proto->mutable_attributes() = Definition(name, 0).attributes();
      rdb.indexes.push_back(std::move(*proto));
    }
    FakeSafeRDB fake_rdb;
    VMSDK_EXPECT_OK(
        MM().SaveMetadata(&fake_ctx_, &fake_rdb, VALKEYMODULE_AUX_AFTER_RDB));
    if (fake_rdb.buffer_.str().empty()) {
      return rdb;  // all tombstones: the section is not written
    }
    auto saved = fake_rdb.LoadString();
    data_model::RDBSection section;
    EXPECT_TRUE(section.ParseFromString(
        std::string(vmsdk::ToStringView(saved.value().get()))));
    rdb.metadata = section.global_metadata_contents();
    return rdb;
  }

  absl::StatusCode Run(const Event &event) {
    switch (event.kind) {
      case Event::kCmd:
        return RunCmd(event.cmd).code();
      case Event::kPull:
        return MM().ReconcileMetadata(event.metadata, "peer").code();
      case Event::kPartialPull:
        // What ReconcileMetadata does for each accepted entry before a later
        // callback fails. Its own iteration order is random, so the harness
        // picks which entries ran.
        for (const auto &[type, inner] : event.metadata.type_namespace_map()) {
          for (const auto &[id, entry] : inner.entries()) {
            VMSDK_EXPECT_OK(MM().TriggerCallbacks(
                type, coordinator::ObjName::Decode(id), entry));
          }
        }
        return MM().ReconcileMetadata(Poison(), "peer").code();
      case Event::kFullSync:
        SM().OnReplicationLoadStart(&fake_ctx_);
        MM().OnReplicationLoadStart(&fake_ctx_);
        MM().OnLoadingStarted(&fake_ctx_);
        [[fallthrough]];
      case Event::kRestart: {
        if (event.kind == Event::kRestart) {
          MM().OnLoadingStarted(&fake_ctx_);
        }
        auto status = Load(event.rdb);
        SM().OnLoadingEnded(&fake_ctx_);
        MM().OnLoadingEnded(&fake_ctx_);
        return status.code();
      }
    }
    return absl::StatusCode::kInternal;
  }

  View CurrentView() {
    View view;
    for (const auto &name : SM().GetIndexSchemasInDB(kDbNum)) {
      auto schema = SM().GetIndexSchema(kDbNum, name).value();
      // The definition is the digit in the "<name>:<definition>:" prefix.
      view.indexes[name] =
          schema->GetKeyPrefixes()[0].substr(name.size() + 1, 1);
      view.versions[name] = schema->IsVersionStamped()
                                ? absl::StrCat(schema->GetVersion())
                                : "unstamped";
    }
    for (const auto &[alias, index] : SM().GetAllAliases(kDbNum)) {
      view.aliases[alias] = index;
    }
    return view;
  }

  // ---- actions --------------------------------------------------------------

  void Violation(absl::string_view property, absl::string_view detail) {
    ++violations_;
    ADD_FAILURE() << property << ": " << detail;
  }

  void Broadcast(int n) {
    auto snapshot = MM().GetGlobalMetadata();
    for (int to = 0; to < kNodes; ++to) {
      if (to == n) {
        continue;
      }
      int roll = rng_() % 10;
      if (roll == 0) {
        continue;  // lost
      }
      for (int copies = roll == 1 ? 2 : 1; copies > 0; --copies) {
        queue_.push_back(
            {to, n, *snapshot, nodes_[n].knows, nodes_[n].unsynced});
      }
    }
  }

  void Command(int n, const Cmd &cmd) {
    Activate(n);
    auto before = MM().GetGlobalMetadata();
    const auto code = Append(n, {.kind = Event::kCmd, .cmd = cmd});
    trace_.push_back(absl::StrCat("n", n, " cmd ", cmd.kind, " ", cmd.name, " ",
                                  cmd.target, cmd.definition, " -> ", code));
    const uint32_t top = before->version_header().top_level_version();
    if (MM().GetGlobalMetadata()->version_header().top_level_version() == top) {
      return;  // refused, or an update onto the current target
    }
    Op op{static_cast<int>(ops_.size()),
          n,
          'C',
          "",
          "",
          nodes_[n].knows,
          nodes_[n].unsynced};
    switch (cmd.kind) {
      case Cmd::kCreate: {
        op.key = "i/" + cmd.name;
        op.val = absl::StrCat(cmd.definition);
        auto *old = FindEntry(*before, kSchemaManagerMetadataTypeName,
                              coordinator::ObjName(kDbNum, cmd.name).Encode());
        if (old != nullptr && !old->has_content()) {
          ++counters_["same-name recreate"];
        }
        auto type_it =
            before->type_namespace_map().find(kAliasMetadataTypeName);
        if (type_it != before->type_namespace_map().end()) {
          for (const auto &[id, entry] : type_it->second.entries()) {
            data_model::AliasEntry alias;
            if (entry.has_content() && entry.content().UnpackTo(&alias) &&
                alias.index_name() == cmd.name) {
              ++counters_["dead alias resurrection attempt"];
              break;
            }
          }
        }
        break;
      }
      case Cmd::kDrop:
        op.kind = 'D';
        op.key = "i/" + cmd.name;
        break;
      case Cmd::kAdd:
      case Cmd::kUpdate: {
        op.kind = 'A';
        op.key = "a/" + cmd.name;
        op.val = cmd.target;
        auto written = MM().GetEntryFingerprintVersion(
            kAliasMetadataTypeName, coordinator::ObjName(kDbNum, cmd.name));
        if (!written.ok() || written->version() <= top) {
          Violation("P16", absl::StrCat("alias ", cmd.name, " written at ",
                                        written.ok() ? written->version() : 0,
                                        " with top-level version ", top));
        }
        break;
      }
      case Cmd::kDel:
        op.kind = 'X';
        op.key = "a/" + cmd.name;
        break;
    }
    auto after = MM().GetGlobalMetadata();
    const auto *written =
        FindEntry(*after,
                  op.key[0] == 'i' ? kSchemaManagerMetadataTypeName
                                   : kAliasMetadataTypeName,
                  coordinator::ObjName(kDbNum, op.key.substr(2)).Encode());
    absl::StrAppend(&trace_.back(), " op", op.id, " v",
                    written ? written->version() : 0);
    nodes_[n].knows.insert(op.id);
    ops_.push_back(std::move(op));
    Broadcast(n);
  }

  void Pull(int n, const Message &message) {
    Activate(n);
    auto before = MM().GetGlobalMetadata();
    const auto live_before = SM().GetAllAliases(kDbNum);
    const auto code =
        Append(n, {.kind = Event::kPull, .metadata = message.metadata});
    trace_.push_back(
        absl::StrCat("n", n, " pull from n", message.from, " -> ", code));
    ASSERT_EQ(code, absl::StatusCode::kOk);
    auto after = MM().GetGlobalMetadata();
    if (after->version_header().top_level_min_version() !=
        before->version_header().top_level_min_version()) {
      Violation(
          "floor",
          absl::StrCat("reconcile moved top_level_min_version from ",
                       before->version_header().top_level_min_version(), " to ",
                       after->version_header().top_level_min_version()));
    }
    for (const auto &[alias, index] : live_before) {
      auto *entry = FindEntry(*after, kAliasMetadataTypeName,
                              coordinator::ObjName(kDbNum, alias).Encode());
      if (entry != nullptr && !entry->has_content()) {
        ++counters_["tombstone beats stale live"];
      }
    }
    auto type_it =
        message.metadata.type_namespace_map().find(kAliasMetadataTypeName);
    if (type_it != message.metadata.type_namespace_map().end()) {
      for (const auto &[id, proposed] : type_it->second.entries()) {
        auto *existing = FindEntry(*before, kAliasMetadataTypeName, id);
        if (existing == nullptr || existing->version() != proposed.version()) {
          continue;
        }
        if (existing->has_content() != proposed.has_content()) {
          ++counters_["delete vs update tie"];
        } else if (existing->fingerprint() != proposed.fingerprint()) {
          ++counters_["concurrent update tie"];
        }
      }
    }
    for (const auto &[type, inner] : message.metadata.type_namespace_map()) {
      for (const auto &[id, entry] : inner.entries()) {
        seen_[absl::StrCat(type, "/", id, "/", entry.SerializeAsString())] = {
            type, id, entry};
      }
    }
    nodes_[n].knows.insert(message.knows.begin(), message.knows.end());
    nodes_[n].unsynced = nodes_[n].unsynced && message.unsynced;
    if (after->version_header().top_level_fingerprint() !=
        before->version_header().top_level_fingerprint()) {
      Broadcast(n);
    }
  }

  // A pull whose reconcile fails part-way: some of the alias entries it would
  // accept have reached the alias map, the metadata has none of them.
  void PartialPull(int n, const Message &message) {
    Activate(n);
    auto before = MM().GetGlobalMetadata();
    coordinator::GlobalMetadata ran;
    auto type_it =
        message.metadata.type_namespace_map().find(kAliasMetadataTypeName);
    if (type_it != message.metadata.type_namespace_map().end()) {
      for (const auto &[id, proposed] : type_it->second.entries()) {
        auto *existing = FindEntry(*before, kAliasMetadataTypeName, id);
        bool accepted = existing == nullptr ||
                        proposed.version() > existing->version() ||
                        (proposed.version() == existing->version() &&
                         proposed.fingerprint() > existing->fingerprint());
        if (accepted && rng_() % 2 == 0) {
          (*(*ran.mutable_type_namespace_map())[kAliasMetadataTypeName]
                .mutable_entries())[id] = proposed;
        }
      }
    }
    if (ran.type_namespace_map().empty()) {
      return;
    }
    const auto code = Append(n, {.kind = Event::kPartialPull, .metadata = ran});
    trace_.push_back(absl::StrCat("n", n, " partial pull from n", message.from,
                                  " -> ", code));
    EXPECT_NE(code, absl::StatusCode::kOk);
    if (Entries(*MM().GetGlobalMetadata()) != Entries(*before)) {
      Violation("T29", "a failed reconcile changed the metadata");
    }
    ++counters_["failed remote callback"];
  }

  void FullSync(int n, int from) {
    Activate(from);
    auto rdb = Save();
    auto knows = nodes_[from].knows;
    bool unsynced = nodes_[from].unsynced;
    Activate(n);
    const auto code = Append(n, {.kind = Event::kFullSync, .rdb = rdb});
    trace_.push_back(
        absl::StrCat("n", n, " full sync from n", from, " -> ", code));
    ASSERT_EQ(code, absl::StatusCode::kOk);
    nodes_[n].knows = std::move(knows);
    nodes_[n].unsynced = unsynced;
    if (!rdb.metadata.has_value()) {
      ForgetAll(n);
    }
    ++counters_["full sync"];
    Broadcast(n);
  }

  // Metadata holding only tombstones is not saved, so a
  // node loaded from such an RDB has forgotten every drop: it is empty.
  void ForgetAll(int n) {
    nodes_[n].knows.clear();
    nodes_[n].unsynced = true;
    ++counters_["excused: all-tombstone RDB (known)"];
  }

  void SaveRdb(int n) {
    Activate(n);
    nodes_[n].saved =
        Saved{Save(), nodes_[n].knows, nodes_[n].unsynced,
              MM().GetGlobalMetadata()->version_header().top_level_version()};
    trace_.push_back(absl::StrCat("n", n, " save"));
  }

  // Restarts node n from its saved RDB, or empty when `from_rdb` is false.
  void Restart(int n, bool from_rdb) {
    std::optional<Saved> saved;
    if (from_rdb) {
      if (!nodes_[n].saved.has_value()) {
        return;
      }
      saved = nodes_[n].saved;
      Activate(n);
      if (MM().GetGlobalMetadata()->version_header().top_level_version() !=
          saved->top_level_version) {
        ++counters_["stale-RDB restart"];
      }
    }
    nodes_[n].log.clear();
    Fresh();
    active_ = n;
    if (saved.has_value()) {
      const auto code = Append(n, {.kind = Event::kRestart, .rdb = saved->rdb});
      ASSERT_EQ(code, absl::StatusCode::kOk);
      nodes_[n].knows = saved->knows;
      nodes_[n].unsynced = saved->unsynced;
    }
    if (!saved.has_value()) {
      nodes_[n].knows.clear();
      nodes_[n].unsynced = true;
      ++counters_["restart-empty"];
    } else if (!saved->rdb.metadata.has_value()) {
      ForgetAll(n);
    }
    trace_.push_back(
        absl::StrCat("n", n, " restart ", from_rdb ? "from rdb" : "empty"));
  }

  Cmd RandomCmd() {
    static constexpr const char *kIndexes[] = {"i0", "i1"};
    static constexpr const char *kAliases[] = {"a0", "a1", "a2"};
    Cmd cmd{.kind = Cmd::kCreate};
    int roll = rng_() % 100;
    cmd.kind = roll < 22   ? Cmd::kCreate
               : roll < 38 ? Cmd::kDrop
               : roll < 64 ? Cmd::kAdd
               : roll < 86 ? Cmd::kUpdate
                           : Cmd::kDel;
    if (cmd.kind == Cmd::kCreate || cmd.kind == Cmd::kDrop) {
      cmd.name = kIndexes[rng_() % 2];
      cmd.definition = rng_() % 2;
    } else {
      cmd.name = kAliases[rng_() % 3];
      cmd.target = kIndexes[rng_() % 2];
    }
    return cmd;
  }

  Message TakeMessage() {
    size_t pick = rng_() % queue_.size();
    Message message = std::move(queue_[pick]);
    queue_.erase(queue_.begin() + pick);
    return message;
  }

  // Drops what is still in flight, then pulls every node's state into every
  // other node until nothing changes.
  void Quiesce() {
    queue_.clear();
    for (int round = 0; round < 10; ++round) {
      std::vector<Message> snapshots;
      std::vector<std::map<std::string, std::string>> before;
      for (int n = 0; n < kNodes; ++n) {
        Activate(n);
        auto metadata = MM().GetGlobalMetadata();
        before.push_back(Entries(*metadata));
        snapshots.push_back(
            {n, n, *metadata, nodes_[n].knows, nodes_[n].unsynced});
      }
      bool changed = false;
      for (int n = 0; n < kNodes; ++n) {
        for (int from = 0; from < kNodes; ++from) {
          if (from != n) {
            Pull(n, snapshots[from]);
          }
        }
        changed |= Entries(*MM().GetGlobalMetadata()) != before[n];
      }
      if (!changed) {
        return;
      }
    }
    Violation("P1", "no quiescence after 10 full-sync rounds");
  }

  // ---- properties -----------------------------------------------------------

  // P3-P6 against `view`, from the op log only.
  void CheckOracle(const View &view) {
    std::set<int> known;
    for (const auto &node : nodes_) {
      known.insert(node.knows.begin(), node.knows.end());
    }
    std::map<std::string, std::vector<const Op *>> by_key;
    for (const auto &op : ops_) {
      if (known.contains(op.id)) {  // applied writes no node holds are lost
        by_key[op.key].push_back(&op);
      }
    }
    auto before = [](const Op *a, const Op *b) {
      return b->past.contains(a->id);
    };
    auto concurrent = [&](const Op *a, const Op *b) {
      return a != b && !before(a, b) && !before(b, a);
    };
    auto maximal = [&](const std::vector<const Op *> &ops) {
      std::vector<const Op *> result;
      for (const auto *e : ops) {
        if (absl::c_none_of(ops, [&](const Op *f) { return before(e, f); })) {
          result.push_back(e);
        }
      }
      return result;
    };

    // A create is killed by a drop after it. Byte-identical concurrent
    // creates against the same history are one entry, so they die together.
    std::map<int, int> group;
    std::map<int, bool> killed;
    for (const auto &key_ops : by_key) {
      const std::string &key = key_ops.first;
      const std::vector<const Op *> &ops = key_ops.second;
      if (key[0] != 'i') {
        continue;
      }
      std::map<int, int> depth;
      std::function<int(const Op *)> dep = [&](const Op *e) {
        if (!depth.contains(e->id)) {
          int d = 0;
          for (const auto *x : ops) {
            if (before(x, e)) {
              d = std::max(d, dep(x) + 1);
            }
          }
          depth[e->id] = d;
        }
        return depth[e->id];
      };
      std::function<int(int)> find = [&](int x) {
        return group[x] == x ? x : find(group[x]);
      };
      for (const auto *c : ops) {
        if (c->kind == 'C') {
          group[c->id] = c->id;
        }
      }
      for (const auto *c1 : ops) {
        for (const auto *c2 : ops) {
          if (c1->kind == 'C' && c2->kind == 'C' && concurrent(c1, c2) &&
              c1->val == c2->val && dep(c1) == dep(c2)) {
            group[find(c1->id)] = find(c2->id);
          }
        }
      }
      std::set<int> dead;
      for (const auto *c : ops) {
        if (c->kind == 'C' && absl::c_any_of(ops, [&](const Op *d) {
              return d->kind == 'D' && before(c, d);
            })) {
          dead.insert(find(c->id));
        }
      }
      for (const auto *c : ops) {
        if (c->kind == 'C') {
          killed[c->id] = dead.contains(find(c->id));
        }
      }
    }

    for (const auto &key_ops : by_key) {
      const std::string &key = key_ops.first;
      const std::vector<const Op *> &ops = key_ops.second;
      const std::string name = key.substr(2);
      const auto top = maximal(ops);
      std::set<std::string> allowed;
      std::string current;
      bool excusable_none = false;
      if (key[0] == 'i') {
        for (const auto *e : top) {
          if (e->kind == 'C') {
            allowed.insert(e->val);
          }
        }
        if (allowed.empty() ||
            absl::c_any_of(top, [](const Op *e) { return e->kind == 'D'; })) {
          allowed.insert(kNone);
        }
        auto it = view.indexes.find(name);
        current = it == view.indexes.end() ? kNone : it->second;
      } else {
        bool dead_writer = false;
        bool deleted = false;
        for (const auto *e : top) {
          if (e->kind == 'X') {
            deleted = true;
            continue;
          }
          const auto &index_ops = by_key["i/" + e->val];
          std::vector<const Op *> creates;
          for (const auto *c : index_ops) {
            if (c->kind == 'C' && before(c, e)) {
              creates.push_back(c);
            }
          }
          const auto incarnations = maximal(creates);
          if (!incarnations.empty() &&
              absl::c_all_of(incarnations,
                             [&](const Op *c) { return killed[c->id]; })) {
            dead_writer = true;
            continue;
          }
          allowed.insert(e->val);
          // Excusals for a None result:
          if (!view.indexes.contains(e->val)) {
            excusable_none = true;  // the target is gone in the end state
          } else if (e->unsynced) {
            ++counters_["excused: restart-empty writer (H1)"];
            excusable_none = true;
          } else if (absl::c_any_of(incarnations, [&](const Op *c) {
                       return absl::c_any_of(index_ops, [&](const Op *x) {
                         return concurrent(c, x) &&
                                !(x->kind == 'C' &&
                                  group[x->id] == group[c->id]);
                       });
                     })) {
            // Made against an incarnation a concurrent write of the same
            // index name may have replaced.
            ++counters_["excused: concurrent incarnation"];
            excusable_none = true;
          }
        }
        if (allowed.empty() || deleted || dead_writer) {
          allowed.insert(kNone);
        }
        auto it = view.aliases.find(name);
        current = it == view.aliases.end() ? kNone : it->second;
        if (current == kNone && excusable_none) {
          allowed.insert(kNone);
        }
      }
      if (allowed.contains(current)) {
        continue;
      }
      std::set<char> kinds;
      for (const auto *e : top) {
        kinds.insert(e->kind);
      }
      std::string property = "P3";
      if (current != kNone && kinds == std::set<char>{'X'}) {
        property = "P4";
      } else if (current != kNone && kinds == std::set<char>{'D'}) {
        property = "P5";
      } else {
        for (const auto *o : ops) {
          if (o->val == current && !absl::c_linear_search(top, o) &&
              absl::c_any_of(top, [&](const Op *x) { return before(o, x); })) {
            property = "P6";
          }
        }
      }
      std::string maximal_ops;
      for (const auto *e : top) {
        absl::StrAppend(&maximal_ops, " op", e->id, "(",
                        std::string(1, e->kind), " ", e->val, " on n", e->node,
                        ")");
      }
      Violation(property,
                absl::StrCat(key, ": converged to ", current, ", allowed ",
                             absl::StrJoin(allowed, ","), ", maximal writes",
                             maximal_ops));
    }
  }

  // P7: every entry the run produced, one reconcile each, in several orders.
  void CheckOrderIndependence() {
    std::vector<
        std::tuple<std::string, std::string, coordinator::GlobalMetadataEntry>>
        entries;
    entries.reserve(seen_.size());
    for (const auto &[key, entry] : seen_) {
      entries.push_back(entry);
    }
    auto by_version = [](bool ascending) {
      return [ascending](const auto &a, const auto &b) {
        auto va = std::get<2>(a).version();
        auto vb = std::get<2>(b).version();
        return ascending ? va < vb : va > vb;
      };
    };
    std::vector<decltype(entries)> orders(3, entries);
    std::stable_sort(orders[0].begin(), orders[0].end(), by_version(true));
    std::stable_sort(orders[1].begin(), orders[1].end(), by_version(false));
    std::shuffle(orders[2].begin(), orders[2].end(), rng_);
    std::optional<std::pair<View, std::map<std::string, std::string>>> first;
    for (const auto &order : orders) {
      Fresh();
      for (const auto &[type, id, entry] : order) {
        coordinator::GlobalMetadata proposed;
        (*(*proposed.mutable_type_namespace_map())[type]
              .mutable_entries())[id] = entry;
        VMSDK_EXPECT_OK(MM().ReconcileMetadata(proposed, "p7"));
      }
      auto result =
          std::make_pair(CurrentView(), Entries(*MM().GetGlobalMetadata()));
      if (!first.has_value()) {
        first = std::move(result);
      } else if (result != *first) {
        Violation(
            "P7",
            absl::StrCat("the end state depends on the delivery order: ",
                         Describe(result.first), " vs ", Describe(first->first),
                         DescribeDiff(first->second, result.second)));
      }
    }
    Fresh();
  }

  void RunSeed(uint32_t seed, int steps) {
    SCOPED_TRACE(absl::StrCat("seed ", seed));
    rng_.seed(seed);
    nodes_.assign(kNodes, Node{});
    ops_.clear();
    queue_.clear();
    seen_.clear();
    trace_.clear();
    violations_ = 0;
    Fresh();
    for (int step = 0; step < steps && !HasFatalFailure(); ++step) {
      int n = rng_() % kNodes;
      int roll = rng_() % 100;
      if (roll < 50) {
        Command(n, RandomCmd());
      } else if (roll < 80) {
        if (!queue_.empty()) {
          auto message = TakeMessage();
          Pull(message.to, message);
        }
      } else if (roll < 84) {
        if (!queue_.empty()) {
          auto message = TakeMessage();
          PartialPull(message.to, message);
        }
      } else if (roll < 87) {
        SaveRdb(n);
      } else if (roll < 90) {
        Restart(n, /*from_rdb=*/true);
      } else if (roll < 92) {
        Restart(n, /*from_rdb=*/false);
      } else {
        FullSync(n, (n + 1 + rng_() % (kNodes - 1)) % kNodes);
      }
    }
    Quiesce();

    std::vector<View> views;
    std::vector<std::map<std::string, std::string>> entries;
    for (int n = 0; n < kNodes; ++n) {
      Activate(n);
      views.push_back(CurrentView());
      auto metadata = MM().GetGlobalMetadata();
      entries.push_back(Entries(*metadata));
      for (const auto &[type, inner] : metadata->type_namespace_map()) {
        for (const auto &[id, entry] : inner.entries()) {
          seen_[absl::StrCat(type, "/", id, "/", entry.SerializeAsString())] = {
              type, id, entry};
        }
      }
      if (n > 0 && (views[n] != views[0] || entries[n] != entries[0])) {
        Violation("P1",
                  absl::StrCat("node ", n, " ", Describe(views[n]),
                               " differs from node 0 ", Describe(views[0]),
                               DescribeDiff(entries[0], entries[n])));
      }
    }
    CheckOracle(views[0]);
    CheckOrderIndependence();
    if (violations_ > 0) {
      std::cout << "seed " << seed << " trace:\n  "
                << absl::StrJoin(trace_, "\n  ") << "\n";
    }
  }

  static std::string Describe(const View &view) {
    return absl::StrCat(
        "{indexes ", absl::StrJoin(view.indexes, ",", absl::PairFormatter("=")),
        " aliases ", absl::StrJoin(view.aliases, ",", absl::PairFormatter("=")),
        " versions ",
        absl::StrJoin(view.versions, ",", absl::PairFormatter("=")), "}");
  }

  static std::string DescribeDiff(const std::map<std::string, std::string> &a,
                                  const std::map<std::string, std::string> &b) {
    std::string diff;
    auto describe = [](const std::map<std::string, std::string> &m,
                       const std::string &key) -> std::string {
      auto it = m.find(key);
      if (it == m.end()) {
        return "absent";
      }
      coordinator::GlobalMetadataEntry entry;
      entry.ParseFromString(it->second);
      return absl::StrCat("v", entry.version(), " fp", entry.fingerprint(),
                          " enc", entry.encoding_version(), " min",
                          entry.min_version(), " content",
                          entry.content().value().size());
    };
    std::set<std::string> keys;
    for (const auto *m : {&a, &b}) {
      for (const auto &[key, value] : *m) {
        keys.insert(key);
      }
    }
    for (const auto &key : keys) {
      if (describe(a, key) != describe(b, key) ||
          (a.contains(key) && b.contains(key) && a.at(key) != b.at(key))) {
        absl::StrAppend(&diff, "; ", key, ": ", describe(a, key), " vs ",
                        describe(b, key));
      }
    }
    return diff;
  }

  static uint32_t EnvOr(const char *name, uint32_t fallback) {
    const char *value = std::getenv(name);
    return value == nullptr ? fallback : std::strtoul(value, nullptr, 10);
  }

  std::mt19937 rng_;
  std::vector<Node> nodes_;
  int active_ = -1;
  std::vector<Op> ops_;
  std::vector<Message> queue_;
  std::map<std::string, std::tuple<std::string, std::string,
                                   coordinator::GlobalMetadataEntry>>
      seen_;
  std::vector<std::string> trace_;
  std::map<std::string, int> counters_;
  int violations_ = 0;
};

// Seeds: ALIAS_PROPERTY_SEED (first), ALIAS_PROPERTY_SEEDS (count) and
// ALIAS_PROPERTY_STEPS override the defaults.
TEST_F(AliasPropertyTest, ConvergesToTheOracle) {
  const uint32_t first = EnvOr("ALIAS_PROPERTY_SEED", 20261218);
  const uint32_t count = EnvOr("ALIAS_PROPERTY_SEEDS", 40);
  const int steps = EnvOr("ALIAS_PROPERTY_STEPS", 120);
  const bool verbose = std::getenv("TEST_VERBOSE") != nullptr;
  if (verbose) {
    std::cout << "alias property test: seeds " << first << ".."
              << first + count - 1 << ", " << steps << " steps\n";
  }
  for (uint32_t seed = first; seed < first + count && !HasFatalFailure();
       ++seed) {
    RunSeed(seed, steps);
  }
  for (const char *conflict :
       {"tombstone beats stale live", "concurrent update tie",
        "delete vs update tie", "same-name recreate", "stale-RDB restart",
        "dead alias resurrection attempt", "restart-empty",
        "failed remote callback", "full sync"}) {
    EXPECT_GT(counters_[conflict], 0) << "never exercised: " << conflict;
  }
  for (const auto &[name, value] : counters_) {
    if (verbose) {
      std::cout << "  " << name << ": " << value << "\n";
    }
  }
}

// A reconcile whose callback fails after other alias callbacks ran leaves
// the alias map equal to the unchanged metadata, with no alias the metadata
// does not hold; the next pull applies it.
TEST_F(AliasPropertyTest, PartialReconcileIsRepairedByTheNextPull) {
  VMSDK_EXPECT_OK(SM().CreateIndexSchema(&fake_ctx_, Definition("idx", 0)));
  VMSDK_EXPECT_OK(SM().CreateIndexSchema(&fake_ctx_, Definition("idx2", 0)));
  for (const char *alias : {"p0", "p1", "p2"}) {
    VMSDK_EXPECT_OK(SM().AddAlias(kDbNum, alias, "idx"));
  }
  const auto before_writes = *MM().GetGlobalMetadata();
  VMSDK_EXPECT_OK(SM().RemoveAlias(kDbNum, "p0"));
  VMSDK_EXPECT_OK(SM().UpdateAlias(kDbNum, "p1", "idx2"));
  VMSDK_EXPECT_OK(SM().AddAlias(kDbNum, "p3", "idx"));
  const auto after_writes = *MM().GetGlobalMetadata();
  const std::set<std::string> written = {
      coordinator::ObjName(kDbNum, "p0").Encode(),
      coordinator::ObjName(kDbNum, "p1").Encode(),
      coordinator::ObjName(kDbNum, "p3").Encode()};

  // A poison id the reconcile visits after the delete, the move and the new
  // alias, so their callbacks run before the failing one.
  coordinator::GlobalMetadata poisoned;
  bool writes_run_first = false;
  for (int attempt = 0; attempt < 256 && !writes_run_first; ++attempt) {
    poisoned = after_writes;
    const auto poison =
        Poison(kAliasMetadataTypeName, absl::StrCat("x", attempt));
    const auto &[poison_id, poison_entry] = *poison.type_namespace_map()
                                                 .at(kAliasMetadataTypeName)
                                                 .entries()
                                                 .begin();
    auto &entries =
        *(*poisoned.mutable_type_namespace_map())[kAliasMetadataTypeName]
             .mutable_entries();
    entries[poison_id] = poison_entry;
    int written_before_poison = 0;
    for (const auto &[id, entry] : entries) {
      if (id == poison_id) {
        break;
      }
      written_before_poison += written.contains(id);
    }
    writes_run_first = written_before_poison == 3;
  }
  ASSERT_TRUE(writes_run_first);

  ResetNode();
  VMSDK_EXPECT_OK(MM().ReconcileMetadata(before_writes, "peer"));
  const LiveAliases unchanged = {{"p0", "idx"}, {"p1", "idx"}, {"p2", "idx"}};
  ASSERT_EQ(SM().GetAllAliases(kDbNum), unchanged);
  const auto entries_before = Entries(*MM().GetGlobalMetadata());

  EXPECT_FALSE(MM().ReconcileMetadata(poisoned, "peer").ok());
  EXPECT_EQ(Entries(*MM().GetGlobalMetadata()), entries_before);
  EXPECT_EQ(SM().GetAllAliases(kDbNum), unchanged);
  // No ghost of p3, whose callback ran before the failure.
  EXPECT_EQ(SM().RemoveAlias(kDbNum, "p3").code(), absl::StatusCode::kNotFound);

  VMSDK_EXPECT_OK(MM().ReconcileMetadata(after_writes, "peer"));
  EXPECT_EQ(SM().GetAllAliases(kDbNum),
            (LiveAliases{{"p1", "idx2"}, {"p2", "idx"}, {"p3", "idx"}}));
  EXPECT_EQ(Entries(*MM().GetGlobalMetadata()), Entries(after_writes));
}

}  // namespace
}  // namespace valkey_search
