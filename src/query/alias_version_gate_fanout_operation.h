/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_QUERY_ALIAS_VERSION_GATE_FANOUT_OPERATION_H_
#define VALKEYSEARCH_SRC_QUERY_ALIAS_VERSION_GATE_FANOUT_OPERATION_H_

#include <atomic>
#include <memory>
#include <utility>
#include <vector>

#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/query/fanout_operation_base.h"
#include "vmsdk/src/blocked_client.h"

namespace valkey_search::query::alias_version_gate {

inline constexpr char kGateRefusalMessage[] =
    "FT.ALIASADD and FT.ALIASUPDATE require every node in the cluster to run "
    "search module 1.4.0 or later";
inline constexpr char kGateReplicaMessage[] =
    "Node became a replica while the command ran";
inline constexpr char kGateWritesPausedMessage[] = "Writes are paused; retry";

// Asks every node, replicas included, for its module version. If all run at
// least kRelease14, on_pass runs from a main-thread timer with the blocked
// client, unless this node is by then a replica or paused (kGateReplicaMessage,
// kGateWritesPausedMessage). on_pass may take the client for its next
// operation; otherwise the client gets on_pass's status. Without a pass the
// client gets the refusal or the cluster timeout error.
class AliasVersionGateFanoutOperation
    : public fanout::FanoutOperationBase<
          coordinator::InfoIndexPartitionRequest,
          coordinator::InfoIndexPartitionResponse,
          vmsdk::cluster_map::FanoutTargetMode::kAll> {
 public:
  // Runs in a server timer callback with that callback's `ctx`, so the
  // FT.INTERNAL_UPDATE issued during on_pass is flushed to replicas when the
  // callback returns.
  using OnPass = absl::AnyInvocable<absl::Status(
      ValkeyModuleCtx *ctx, std::unique_ptr<vmsdk::BlockedClient> &)>;

  AliasVersionGateFanoutOperation(unsigned timeout_ms, OnPass on_pass)
      : FanoutOperationBase(false, false),
        timeout_ms_(timeout_ms),
        on_pass_(std::move(on_pass)) {}

 protected:
  std::vector<vmsdk::cluster_map::NodeInfo> GetTargets() const override;

  unsigned GetTimeoutMs() const override { return timeout_ms_; }

  coordinator::InfoIndexPartitionRequest GenerateRequest(
      const vmsdk::cluster_map::NodeInfo &) override;

  void OnResponse(const coordinator::InfoIndexPartitionResponse &resp,
                  const vmsdk::cluster_map::NodeInfo &target) override;

  void OnError(grpc::Status status, coordinator::FanoutErrorType error_type,
               const vmsdk::cluster_map::NodeInfo &target) override;

  std::pair<grpc::Status, coordinator::InfoIndexPartitionResponse>
  GetLocalResponse(const coordinator::InfoIndexPartitionRequest &request,
                   const vmsdk::cluster_map::NodeInfo &) override;

  void InvokeRemoteRpc(
      coordinator::Client *client,
      const coordinator::InfoIndexPartitionRequest &request,
      std::function<void(grpc::Status,
                         coordinator::InfoIndexPartitionResponse &)>
          callback,
      unsigned timeout_ms) override;

  bool ShouldRetry() override {
    return !refused_ && !communication_error_nodes.empty();
  }

  void ResetForRetry() override {}

  int GenerateReply(ValkeyModuleCtx *ctx, ValkeyModuleString **, int) override;

  void OnCompletion() override;

  static void RunOnPass(ValkeyModuleCtx *ctx, void *data);

 private:
  unsigned timeout_ms_;
  OnPass on_pass_;
  // Set on gRPC threads, read on the main thread.
  std::atomic<bool> refused_{false};
  absl::Status on_pass_status_;
};

}  // namespace valkey_search::query::alias_version_gate

#endif  // VALKEYSEARCH_SRC_QUERY_ALIAS_VERSION_GATE_FANOUT_OPERATION_H_
