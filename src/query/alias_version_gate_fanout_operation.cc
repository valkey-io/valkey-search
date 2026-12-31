/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/query/alias_version_gate_fanout_operation.h"

#include "src/coordinator/client.h"
#include "src/coordinator/server.h"
#include "src/valkey_search.h"
#include "src/version.h"
#include "vmsdk/src/utils.h"

namespace valkey_search::query::alias_version_gate {

std::vector<vmsdk::cluster_map::NodeInfo>
AliasVersionGateFanoutOperation::GetTargets() const {
  return ValkeySearch::Instance().GetClusterMap()->GetTargets(
      vmsdk::cluster_map::FanoutTargetMode::kAll);
}

coordinator::InfoIndexPartitionRequest
AliasVersionGateFanoutOperation::GenerateRequest(
    const vmsdk::cluster_map::NodeInfo &) {
  coordinator::InfoIndexPartitionRequest req;
  req.set_module_version_only(true);
  return req;
}

// A node that predates module_version leaves it 0.
void AliasVersionGateFanoutOperation::OnResponse(
    const coordinator::InfoIndexPartitionResponse &resp,
    const vmsdk::cluster_map::NodeInfo &) {
  if (resp.module_version() < kRelease14.ToInt()) {
    refused_ = true;
  }
}

// A node that does not know module_version_only answers like an index lookup
// for an empty name: not found, or failed precondition without a fingerprint.
// Retrying cannot change that.
void AliasVersionGateFanoutOperation::OnError(
    grpc::Status status, coordinator::FanoutErrorType error_type,
    const vmsdk::cluster_map::NodeInfo &target) {
  if (error_type == coordinator::FanoutErrorType::INDEX_NAME_ERROR ||
      error_type == coordinator::FanoutErrorType::INCONSISTENT_STATE_ERROR) {
    refused_ = true;
    return;
  }
  FanoutOperationBase::OnError(status, error_type, target);
}

std::pair<grpc::Status, coordinator::InfoIndexPartitionResponse>
AliasVersionGateFanoutOperation::GetLocalResponse(
    const coordinator::InfoIndexPartitionRequest &request,
    const vmsdk::cluster_map::NodeInfo &) {
  return coordinator::Service::GenerateInfoResponse(request);
}

void AliasVersionGateFanoutOperation::InvokeRemoteRpc(
    coordinator::Client *client,
    const coordinator::InfoIndexPartitionRequest &request,
    std::function<void(grpc::Status, coordinator::InfoIndexPartitionResponse &)>
        callback,
    unsigned timeout_ms) {
  client->InfoIndexPartition(
      std::make_unique<coordinator::InfoIndexPartitionRequest>(request),
      std::move(callback), timeout_ms);
}

int AliasVersionGateFanoutOperation::GenerateReply(ValkeyModuleCtx *ctx,
                                                   ValkeyModuleString **, int) {
  if (refused_) {
    return ValkeyModule_ReplyWithError(ctx, kGateRefusalMessage);
  }
  if (!on_pass_status_.ok()) {
    return ValkeyModule_ReplyWithError(
        ctx, std::string(on_pass_status_.message()).c_str());
  }
  return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
}

void AliasVersionGateFanoutOperation::OnCompletion() {
  if (refused_ || timeout_occurred_) {
    FanoutOperationBase::OnCompletion();
    return;
  }
  // The next operation of the same instantiation can take over the client,
  // blocked with this instantiation's Reply and Free. Always async: with only
  // the local target this runs inside StartFanoutRound, which still iterates
  // targets_. The timer gives on_pass a context whose replication propagates.
  vmsdk::RunByMain(
      [this] {
        ValkeyModule_CreateTimer(ValkeySearch::Instance().GetBackgroundCtx(), 0,
                                 &RunOnPass, this);
      },
      /*force_async=*/true);
}

void AliasVersionGateFanoutOperation::RunOnPass(ValkeyModuleCtx *ctx,
                                                void *data) {
  auto *op = static_cast<AliasVersionGateFanoutOperation *>(data);
  // The node may have been demoted or had its writes paused (CLIENT PAUSE,
  // failover) since the command ran; the write would replicate
  // FT.INTERNAL_UPDATE, which the server refuses or asserts on then.
  if (vmsdk::IsReplica(ctx)) {
    op->on_pass_status_ = absl::FailedPreconditionError(kGateReplicaMessage);
  } else if (ValkeyModule_AvoidReplicaTraffic()) {
    op->on_pass_status_ =
        absl::FailedPreconditionError(kGateWritesPausedMessage);
  } else {
    op->on_pass_status_ = op->on_pass_(ctx, op->blocked_client_);
  }
  if (op->blocked_client_ == nullptr) {
    delete op;
    return;
  }
  op->FanoutOperationBase::OnCompletion();
}

}  // namespace valkey_search::query::alias_version_gate
