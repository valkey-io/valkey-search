/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include <memory>
#include <type_traits>
#include <utility>

#include "gmock/gmock.h"
#include "grpcpp/support/status.h"
#include "gtest/gtest.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/query/alias_version_gate_fanout_operation.h"
#include "src/query/cluster_info_fanout_operation.h"
#include "src/version.h"
#include "testing/common.h"
#include "vmsdk/src/cluster_map.h"
#include "vmsdk/src/testing_infra/module.h"

namespace valkey_search::query::alias_version_gate {
namespace {

using coordinator::FanoutErrorType;
using coordinator::InfoIndexPartitionResponse;

// The blocked client keeps the Reply and Free callbacks it was blocked with.
// They cast the private data to this base, so every operation that takes the
// client over must share it.
using GateBase =
    fanout::FanoutOperationBase<coordinator::InfoIndexPartitionRequest,
                                InfoIndexPartitionResponse,
                                vmsdk::cluster_map::FanoutTargetMode::kAll>;
static_assert(std::is_base_of_v<GateBase, AliasVersionGateFanoutOperation>);
static_assert(std::is_base_of_v<
              GateBase, cluster_info_fanout::ClusterInfoFanoutOperation>);

class TestGate : public AliasVersionGateFanoutOperation {
 public:
  TestGate(OnPass on_pass, bool* destroyed)
      : AliasVersionGateFanoutOperation(1000, std::move(on_pass)),
        destroyed_(destroyed) {}
  ~TestGate() override { *destroyed_ = true; }

  using AliasVersionGateFanoutOperation::GenerateReply;
  using AliasVersionGateFanoutOperation::OnCompletion;
  using AliasVersionGateFanoutOperation::OnError;
  using AliasVersionGateFanoutOperation::OnResponse;
  using AliasVersionGateFanoutOperation::ShouldRetry;

  void Block(std::unique_ptr<vmsdk::BlockedClient> blocked_client) {
    blocked_client_ = std::move(blocked_client);
  }
  void NextRound() { ResetBaseForRetry(); }

 private:
  bool* destroyed_;
};

InfoIndexPartitionResponse ResponseWithVersion(uint32_t module_version) {
  InfoIndexPartitionResponse response;
  response.set_module_version(module_version);
  return response;
}

class AliasVersionGateTest : public ValkeySearchTest {
 protected:
  void SetUp() override {
    ValkeySearchTest::SetUp();
    // Fire the 0 ms timer the gate hands the continuation to right away.
    ON_CALL(*kMockValkeyModule, CreateTimer)
        .WillByDefault([this](ValkeyModuleCtx*, mstime_t,
                              ValkeyModuleTimerProc callback, void* data) {
          callback(&fake_ctx_, data);
          return ValkeyModuleTimerID{1};
        });
  }

  TestGate* MakeGate() {
    return new TestGate(
        [this](ValkeyModuleCtx*,
               std::unique_ptr<vmsdk::BlockedClient>& blocked_client) {
          ++passed_;
          if (take_client_) {
            received_ = std::move(blocked_client);
          }
          return pass_status_;
        },
        &destroyed_);
  }

  std::unique_ptr<vmsdk::BlockedClient> Block() {
    EXPECT_CALL(*kMockValkeyModule, BlockClient)
        .WillOnce(
            testing::Return(reinterpret_cast<ValkeyModuleBlockedClient*>(0x1)));
    return std::make_unique<vmsdk::BlockedClient>(&fake_ctx_, nullptr, nullptr,
                                                  nullptr, 0);
  }

  vmsdk::cluster_map::NodeInfo node_;
  int passed_{0};
  bool take_client_{true};
  absl::Status pass_status_;
  bool destroyed_{false};
  std::unique_ptr<vmsdk::BlockedClient> received_;
};

// Every node, replicas included, is at the gate: the same blocked client is
// handed to the continuation on the main thread, the gate deletes itself, and
// the client is not unblocked on the way.
TEST_F(AliasVersionGateTest, AllNodesAtGatePassesBlockedClientOn) {
  auto* gate = MakeGate();
  auto blocked_client = Block();
  auto* original = blocked_client.get();
  gate->Block(std::move(blocked_client));

  gate->OnResponse(ResponseWithVersion(kRelease14.ToInt()), node_);
  gate->OnResponse(ResponseWithVersion(kModuleVersion.ToInt()), node_);
  EXPECT_FALSE(gate->ShouldRetry());
  EXPECT_CALL(*kMockValkeyModule, UnblockClient).Times(0);
  gate->OnCompletion();
  EXPECT_EQ(passed_, 0);  // the continuation runs on the main thread

  kMockValkeyModule->RunPendingOneShots();
  EXPECT_EQ(passed_, 1);
  EXPECT_EQ(received_.get(), original);
  EXPECT_TRUE(destroyed_);

  testing::Mock::VerifyAndClearExpectations(kMockValkeyModule);
  EXPECT_CALL(*kMockValkeyModule, UnblockClient).Times(1);
  received_.reset();
}

struct RefusalCase {
  const char* name;
  uint32_t module_version;  // used when error_type is OK
  FanoutErrorType error_type;
};

class AliasVersionGateRefusalTest
    : public AliasVersionGateTest,
      public testing::WithParamInterface<RefusalCase> {};

// A node below the gate, one that never reported a version (a released node
// reads as 0), or one that answers with an error only a node that does not
// know the question gives: no retry, and the client gets the refusal.
TEST_P(AliasVersionGateRefusalTest, RefusesWithoutRetry) {
  auto* gate = MakeGate();
  gate->Block(Block());
  gate->OnResponse(ResponseWithVersion(kRelease14.ToInt()), node_);
  if (GetParam().error_type == FanoutErrorType::OK) {
    gate->OnResponse(ResponseWithVersion(GetParam().module_version), node_);
  } else {
    gate->OnError(grpc::Status(grpc::StatusCode::NOT_FOUND, ""),
                  GetParam().error_type, node_);
  }
  // Another node timing out does not turn the refusal into a retry.
  gate->OnError(grpc::Status(grpc::StatusCode::UNAVAILABLE, ""),
                FanoutErrorType::COMMUNICATION_ERROR, node_);
  EXPECT_FALSE(gate->ShouldRetry());

  EXPECT_CALL(*kMockValkeyModule,
              UnblockClient(testing::_, static_cast<void*>(gate)))
      .Times(1);
  gate->OnCompletion();
  kMockValkeyModule->RunPendingOneShots();
  EXPECT_EQ(passed_, 0);

  EXPECT_CALL(*kMockValkeyModule,
              ReplyWithError(&fake_ctx_, testing::StrEq(kGateRefusalMessage)))
      .Times(1);
  gate->GenerateReply(&fake_ctx_, nullptr, 0);
  delete gate;
}

INSTANTIATE_TEST_SUITE_P(
    Refusals, AliasVersionGateRefusalTest,
    testing::Values(
        RefusalCase{"NoModuleVersion", 0, FanoutErrorType::OK},
        RefusalCase{"BelowGate", static_cast<uint32_t>(kRelease13.ToInt()),
                    FanoutErrorType::OK},
        RefusalCase{"IndexNameError", 0, FanoutErrorType::INDEX_NAME_ERROR},
        RefusalCase{"InconsistentStateError", 0,
                    FanoutErrorType::INCONSISTENT_STATE_ERROR}),
    [](const testing::TestParamInfo<RefusalCase>& info) {
      return info.param.name;
    });

// A node that cannot be reached is retried, and a later round that reaches
// everyone passes.
TEST_F(AliasVersionGateTest, CommunicationErrorRetriesUntilAllAnswer) {
  auto* gate = MakeGate();
  gate->Block(Block());
  gate->OnResponse(ResponseWithVersion(kRelease14.ToInt()), node_);
  gate->OnError(grpc::Status(grpc::StatusCode::UNAVAILABLE, ""),
                FanoutErrorType::COMMUNICATION_ERROR, node_);
  EXPECT_TRUE(gate->ShouldRetry());

  gate->NextRound();
  gate->OnResponse(ResponseWithVersion(kRelease14.ToInt()), node_);
  gate->OnResponse(ResponseWithVersion(kRelease14.ToInt()), node_);
  EXPECT_FALSE(gate->ShouldRetry());
  gate->OnCompletion();
  kMockValkeyModule->RunPendingOneShots();
  EXPECT_EQ(passed_, 1);

  EXPECT_CALL(*kMockValkeyModule, UnblockClient).Times(1);
  received_.reset();
}

// When the continuation leaves the client, the gate answers it: OK if the
// continuation succeeded (nothing left to wait for), its error otherwise.
TEST_F(AliasVersionGateTest, ContinuationThatKeepsTheClientGetsItsAnswer) {
  for (const auto& status :
       {absl::OkStatus(), absl::InternalError("write failed")}) {
    SCOPED_TRACE(status.ToString());
    take_client_ = false;
    pass_status_ = status;
    passed_ = 0;
    destroyed_ = false;
    auto* gate = MakeGate();
    gate->Block(Block());
    gate->OnResponse(ResponseWithVersion(kRelease14.ToInt()), node_);

    EXPECT_CALL(*kMockValkeyModule,
                UnblockClient(testing::_, static_cast<void*>(gate)))
        .Times(1);
    gate->OnCompletion();
    kMockValkeyModule->RunPendingOneShots();
    EXPECT_EQ(passed_, 1);
    EXPECT_FALSE(destroyed_);

    if (status.ok()) {
      EXPECT_CALL(*kMockValkeyModule,
                  ReplyWithSimpleString(&fake_ctx_, testing::StrEq("OK")))
          .Times(1);
    } else {
      EXPECT_CALL(*kMockValkeyModule,
                  ReplyWithError(&fake_ctx_, testing::StrEq("write failed")))
          .Times(1);
    }
    gate->GenerateReply(&fake_ctx_, nullptr, 0);
    delete gate;
    testing::Mock::VerifyAndClearExpectations(kMockValkeyModule);
  }
}

// Demoted or write-paused by the time the gate passes: nothing is written,
// and the client gets the reason.
TEST_F(AliasVersionGateTest, ReplicaOrPausedWritesRefuseWithoutWriting) {
  for (bool replica : {true, false}) {
    SCOPED_TRACE(replica ? "replica" : "writes paused");
    passed_ = 0;
    destroyed_ = false;
    ON_CALL(*kMockValkeyModule, GetContextFlags(&fake_ctx_))
        .WillByDefault(
            testing::Return(replica ? VALKEYMODULE_CTX_FLAGS_SLAVE : 0));
    ON_CALL(*kMockValkeyModule, AvoidReplicaTraffic())
        .WillByDefault(testing::Return(replica ? 0 : 1));
    auto* gate = MakeGate();
    gate->Block(Block());
    gate->OnResponse(ResponseWithVersion(kRelease14.ToInt()), node_);

    EXPECT_CALL(*kMockValkeyModule,
                UnblockClient(testing::_, static_cast<void*>(gate)))
        .Times(1);
    gate->OnCompletion();
    kMockValkeyModule->RunPendingOneShots();
    EXPECT_EQ(passed_, 0);
    EXPECT_FALSE(destroyed_);

    EXPECT_CALL(
        *kMockValkeyModule,
        ReplyWithError(&fake_ctx_,
                       testing::StrEq(replica ? kGateReplicaMessage
                                              : kGateWritesPausedMessage)))
        .Times(1);
    gate->GenerateReply(&fake_ctx_, nullptr, 0);
    delete gate;
    testing::Mock::VerifyAndClearExpectations(kMockValkeyModule);
  }
}

}  // namespace
}  // namespace valkey_search::query::alias_version_gate
