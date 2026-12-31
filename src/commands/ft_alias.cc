/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "src/acl.h"
#include "src/commands/commands.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/query/alias_version_gate_fanout_operation.h"
#include "src/query/cluster_info_fanout_operation.h"
#include "src/query/fanout_operation_base.h"
#include "src/schema_manager.h"
#include "src/valkey_search.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/blocked_client.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

// Waits until an alias resolves to the expected index on all cluster nodes.
// Used by ALIASADD and ALIASUPDATE.
class AliasExistsConsistencyCheckFanoutOperation
    : public query::cluster_info_fanout::ClusterInfoFanoutOperation {
 public:
  AliasExistsConsistencyCheckFanoutOperation(
      uint32_t db_num, const std::string &alias_name, unsigned timeout_ms,
      coordinator::IndexFingerprintVersion expected_ifv)
      : ClusterInfoFanoutOperation(db_num, alias_name, timeout_ms, false,
                                   false),
        expected_ifv_(expected_ifv) {}

  coordinator::InfoIndexPartitionRequest GenerateRequest(
      const vmsdk::cluster_map::NodeInfo &) override {
    coordinator::InfoIndexPartitionRequest req;
    req.set_db_num(db_num_);
    req.set_index_name(index_name_);
    req.set_name_lookup(coordinator::NAME_LOOKUP_ALIAS_ONLY);
    *req.mutable_index_fingerprint_version() = expected_ifv_;
    return req;
  }

  int GenerateReply(ValkeyModuleCtx *ctx, ValkeyModuleString **, int) override {
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
  }

 private:
  coordinator::IndexFingerprintVersion expected_ifv_;
};

// Waits until an alias is no longer resolvable on any cluster node.
// Used by ALIASDEL.
class AliasRemovedConsistencyCheckFanoutOperation
    : public query::fanout::FanoutOperationBase<
          coordinator::InfoIndexPartitionRequest,
          coordinator::InfoIndexPartitionResponse,
          vmsdk::cluster_map::FanoutTargetMode::kAll> {
 public:
  AliasRemovedConsistencyCheckFanoutOperation(uint32_t db_num,
                                              const std::string &alias_name,
                                              unsigned timeout_ms)
      : FanoutOperationBase(false, false),
        db_num_(db_num),
        alias_name_(alias_name),
        timeout_ms_(timeout_ms) {}

  std::vector<vmsdk::cluster_map::NodeInfo> GetTargets() const override {
    return ValkeySearch::Instance().GetClusterMap()->GetTargets(
        vmsdk::cluster_map::FanoutTargetMode::kAll);
  }

  unsigned GetTimeoutMs() const override { return timeout_ms_; }

  coordinator::InfoIndexPartitionRequest GenerateRequest(
      const vmsdk::cluster_map::NodeInfo &) override {
    coordinator::InfoIndexPartitionRequest req;
    req.set_db_num(db_num_);
    req.set_index_name(alias_name_);
    req.set_name_lookup(coordinator::NAME_LOOKUP_ALIAS_ONLY);
    return req;
  }

  void OnResponse(const coordinator::InfoIndexPartitionResponse &,
                  const vmsdk::cluster_map::NodeInfo &target) override {
    // Not expected: without an IFV, a node that still resolves the alias
    // answers INCONSISTENT_STATE. Either way, retry.
    absl::MutexLock lock(&mutex_);
    inconsistent_state_error_nodes.push_back(target);
  }

  std::pair<grpc::Status, coordinator::InfoIndexPartitionResponse>
  GetLocalResponse(const coordinator::InfoIndexPartitionRequest &request,
                   const vmsdk::cluster_map::NodeInfo &) override {
    return coordinator::Service::GenerateInfoResponse(request);
  }

  void InvokeRemoteRpc(
      coordinator::Client *client,
      const coordinator::InfoIndexPartitionRequest &request,
      std::function<void(grpc::Status,
                         coordinator::InfoIndexPartitionResponse &)>
          callback,
      unsigned timeout_ms) override {
    client->InfoIndexPartition(
        std::make_unique<coordinator::InfoIndexPartitionRequest>(request),
        std::move(callback), timeout_ms);
  }

  int GenerateReply(ValkeyModuleCtx *ctx, ValkeyModuleString **, int) override {
    return ValkeyModule_ReplyWithSimpleString(ctx, "OK");
  }

  void ResetForRetry() override {}

  bool ShouldRetry() override {
    return !inconsistent_state_error_nodes.empty() ||
           !communication_error_nodes.empty() ||
           index_name_error_nodes.size() != targets_.size();
  }

 private:
  uint32_t db_num_;
  std::string alias_name_;
  unsigned timeout_ms_;
};
namespace {

// Rejects commands issued inside MULTI/EXEC or Lua in CME mode, where local
// mutation without fanout would cause inconsistency.
absl::Status RejectIfMultiExecInCme(ValkeyModuleCtx *ctx) {
  if (ABSL_PREDICT_FALSE(vmsdk::MultiOrLua(ctx) &&
                         ValkeySearch::Instance().IsCluster() &&
                         ValkeySearch::Instance().UsingCoordinator())) {
    return absl::InvalidArgumentError(
        "MULTI/EXEC or Lua script are not supported in CME mode.");
  }
  return absl::OkStatus();
}

// Whether alias writes in this context are a cluster operation.
bool IsClusterAliasWrite(ValkeyModuleCtx *ctx) {
  const bool is_loading =
      ValkeyModule_GetContextFlags(ctx) & VALKEYMODULE_CTX_FLAGS_LOADING;
  return ValkeySearch::Instance().IsCluster() &&
         ValkeySearch::Instance().UsingCoordinator() && !is_loading;
}

// Waits until every node resolves the alias (NAME_LOOKUP_ALIAS_ONLY) to an
// index with exactly this node's fingerprint and version of the target.
// With `blocked_client`, the fanout continues that client instead of blocking
// the caller's; `ctx` is then only used to refresh the cluster map.
absl::Status FanoutAliasExists(
    ValkeyModuleCtx *ctx, uint32_t db_num, absl::string_view alias,
    absl::string_view expected_index_name,
    std::unique_ptr<vmsdk::BlockedClient> *blocked_client = nullptr) {
  if (IsClusterAliasWrite(ctx) || blocked_client != nullptr) {
    // GetAliasOwner, not GetIndexSchema(alias): a same-named real index
    // would shadow the alias and supply the wrong IFV.
    auto owner = SchemaManager::Instance().GetAliasOwner(db_num, alias);
    auto schema_or =
        owner == expected_index_name
            ? SchemaManager::Instance().GetIndexSchema(db_num, *owner)
            : absl::NotFoundError("");
    if (schema_or.ok()) {
      coordinator::IndexFingerprintVersion ifv;
      ifv.set_fingerprint((*schema_or)->GetFingerprint());
      ifv.set_version((*schema_or)->GetVersion());
      unsigned timeout_ms = options::GetFTInfoTimeoutMs().GetValue();
      auto op = new AliasExistsConsistencyCheckFanoutOperation(
          db_num, std::string(alias), timeout_ms, ifv);
      if (blocked_client != nullptr) {
        op->StartOperation(ctx, std::move(*blocked_client));
      } else {
        op->StartOperation(ctx);
      }
      return absl::OkStatus();
    }
    // The alias was just committed on this node, so failing to resolve it
    // means the change did not take effect; never report that as success.
    return absl::InternalError(absl::StrCat(
        "Alias '", alias, "' did not resolve to '", expected_index_name, "'"));
  }
  ValkeyModule_ReplyWithSimpleString(ctx, "OK");
  return absl::OkStatus();
}

// Runs the version gate, then checks again, writes the alias and continues the
// client with the consistency fanout. Nothing is written if the gate fails or
// `acl_view` (what the ACL checks saw) changed meanwhile.
void StartAliasWriteGate(ValkeyModuleCtx *ctx, uint32_t db_num,
                         std::string alias, std::string index_name,
                         bool is_update) {
  auto acl_view =
      SchemaManager::Instance().GetAliasAclView(db_num, alias, index_name);
  auto op = new query::alias_version_gate::AliasVersionGateFanoutOperation(
      options::GetFTInfoTimeoutMs().GetValue(),
      [db_num, alias = std::move(alias), index_name = std::move(index_name),
       is_update, acl_view = std::move(acl_view)](
          ValkeyModuleCtx *,
          std::unique_ptr<vmsdk::BlockedClient> &blocked_client)
          -> absl::Status {
        auto &schema_manager = SchemaManager::Instance();
        // The command's own checks first: if they now fail, their error says
        // why, where "retry" would not succeed.
        auto write = AliasWrite::kWrite;
        if (is_update) {
          VMSDK_ASSIGN_OR_RETURN(write, schema_manager.CheckUpdateAlias(
                                            db_num, alias, index_name));
        } else {
          VMSDK_RETURN_IF_ERROR(
              schema_manager.CheckAddAlias(db_num, alias, index_name));
        }
        if (write == AliasWrite::kWrite) {
          if (schema_manager.GetAliasAclView(db_num, alias, index_name) !=
              acl_view) {
            // A retry runs the ACL checks against what is there now.
            return absl::FailedPreconditionError(
                "Alias or index changed while the command ran; retry");
          }
          VMSDK_RETURN_IF_ERROR(
              schema_manager.WriteAlias(db_num, alias, index_name));
        }
        return FanoutAliasExists(ValkeySearch::Instance().GetBackgroundCtx(),
                                 db_num, alias, index_name, &blocked_client);
      });
  op->StartOperation(ctx);
}

void FanoutAliasRemoved(ValkeyModuleCtx *ctx, absl::string_view alias) {
  const bool is_loading =
      ValkeyModule_GetContextFlags(ctx) & VALKEYMODULE_CTX_FLAGS_LOADING;
  if (ValkeySearch::Instance().IsCluster() &&
      ValkeySearch::Instance().UsingCoordinator()) {
    if (!is_loading) {
      unsigned timeout_ms = options::GetFTInfoTimeoutMs().GetValue();
      auto op = new AliasRemovedConsistencyCheckFanoutOperation(
          ValkeyModule_GetSelectedDb(ctx), std::string(alias), timeout_ms);
      op->StartOperation(ctx);
      return;
    }
    ValkeyModule_ReplyWithSimpleString(ctx, "OK");
  } else {
    ValkeyModule_ReplyWithSimpleString(ctx, "OK");
  }
}

// Replicates the command on non-coordinator (CMD) clusters.
void ReplicateIfNeeded(ValkeyModuleCtx *ctx) {
  if (!options::GetUseCoordinator().GetValue()) {
    ValkeyModule_ReplicateVerbatim(ctx);
  }
}

// An alias that is dead here may be live on nodes that know a newer version of
// its index, and a write here overrides it there. So while an index has the
// alias's stored target name, writing the alias needs write access to that
// index, unless it is `new_target`, which the caller checks.
absl::Status CheckStoredTargetAcl(ValkeyModuleCtx *ctx, uint32_t db_num,
                                  absl::string_view alias,
                                  absl::string_view new_target) {
  auto index_name = SchemaManager::Instance().GetAliasIndexName(db_num, alias);
  if (!index_name.has_value() || *index_name == new_target) {
    return absl::OkStatus();
  }
  auto index_schema =
      SchemaManager::Instance().GetIndexSchema(db_num, *index_name);
  // GetIndexSchema also resolves aliases; require the real index.
  if (index_schema.ok() && (*index_schema)->GetName() == *index_name) {
    return AclPrefixCheck(ctx, acl::KeyAccess::kWrite,
                          (*index_schema)->GetKeyPrefixes());
  }
  return absl::OkStatus();
}

}  // namespace

absl::Status FTAliasAddCmd(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                           int argc) {
  VMSDK_RETURN_IF_ERROR(RejectIfMultiExecInCme(ctx));

  auto alias = vmsdk::ToStringView(argv[1]);
  if (alias.empty()) {
    return absl::InvalidArgumentError("Alias name cannot be empty");
  }
  auto index_name = vmsdk::ToStringView(argv[2]);
  if (index_name.empty()) {
    return absl::InvalidArgumentError("Index name cannot be empty");
  }

  VMSDK_ASSIGN_OR_RETURN(auto index_schema,
                         SchemaManager::Instance().GetIndexSchema(
                             ValkeyModule_GetSelectedDb(ctx), index_name));
  VMSDK_RETURN_IF_ERROR(AclPrefixCheck(ctx, acl::KeyAccess::kWrite,
                                       index_schema->GetKeyPrefixes()));

  const uint32_t db_num = ValkeyModule_GetSelectedDb(ctx);
  VMSDK_RETURN_IF_ERROR(
      SchemaManager::Instance().CheckAddAlias(db_num, alias, index_name));
  VMSDK_RETURN_IF_ERROR(CheckStoredTargetAcl(ctx, db_num, alias, index_name));
  if (IsClusterAliasWrite(ctx)) {
    StartAliasWriteGate(ctx, db_num, std::string(alias),
                        std::string(index_name), /*is_update=*/false);
    return absl::OkStatus();
  }
  VMSDK_RETURN_IF_ERROR(
      SchemaManager::Instance().WriteAlias(db_num, alias, index_name));

  VMSDK_RETURN_IF_ERROR(FanoutAliasExists(ctx, db_num, alias, index_name));
  ReplicateIfNeeded(ctx);
  return absl::OkStatus();
}

absl::Status FTAliasDelCmd(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                           int argc) {
  VMSDK_RETURN_IF_ERROR(RejectIfMultiExecInCme(ctx));

  auto alias = vmsdk::ToStringView(argv[1]);
  if (alias.empty()) {
    return absl::InvalidArgumentError("Alias name cannot be empty");
  }

  // A missing alias is left to RemoveAlias, which reports it.
  const uint32_t db_num = ValkeyModule_GetSelectedDb(ctx);
  VMSDK_RETURN_IF_ERROR(CheckStoredTargetAcl(ctx, db_num, alias, ""));

  VMSDK_RETURN_IF_ERROR(SchemaManager::Instance().RemoveAlias(db_num, alias));

  FanoutAliasRemoved(ctx, alias);
  ReplicateIfNeeded(ctx);
  return absl::OkStatus();
}

absl::Status FTAliasUpdateCmd(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                              int argc) {
  VMSDK_RETURN_IF_ERROR(RejectIfMultiExecInCme(ctx));

  auto alias = vmsdk::ToStringView(argv[1]);
  if (alias.empty()) {
    return absl::InvalidArgumentError("Alias name cannot be empty");
  }
  auto index_name = vmsdk::ToStringView(argv[2]);
  if (index_name.empty()) {
    return absl::InvalidArgumentError("Index name cannot be empty");
  }

  VMSDK_ASSIGN_OR_RETURN(auto index_schema,
                         SchemaManager::Instance().GetIndexSchema(
                             ValkeyModule_GetSelectedDb(ctx), index_name));
  VMSDK_RETURN_IF_ERROR(AclPrefixCheck(ctx, acl::KeyAccess::kWrite,
                                       index_schema->GetKeyPrefixes()));

  // Moving the alias off its current owner needs write access there too.
  const uint32_t db_num = ValkeyModule_GetSelectedDb(ctx);
  VMSDK_RETURN_IF_ERROR(CheckStoredTargetAcl(ctx, db_num, alias, index_name));
  VMSDK_ASSIGN_OR_RETURN(
      auto action,
      SchemaManager::Instance().CheckUpdateAlias(db_num, alias, index_name));
  if (action == AliasWrite::kNoop) {
    // Nothing to write here, but in a cluster the other nodes may not resolve
    // the alias yet (e.g. a retry after a timed-out FT.ALIASADD): wait for them
    // as a write would.
    return FanoutAliasExists(ctx, db_num, alias, index_name);
  }
  if (IsClusterAliasWrite(ctx)) {
    StartAliasWriteGate(ctx, db_num, std::string(alias),
                        std::string(index_name), /*is_update=*/true);
    return absl::OkStatus();
  }
  VMSDK_RETURN_IF_ERROR(
      SchemaManager::Instance().WriteAlias(db_num, alias, index_name));

  VMSDK_RETURN_IF_ERROR(FanoutAliasExists(ctx, db_num, alias, index_name));
  ReplicateIfNeeded(ctx);
  return absl::OkStatus();
}

absl::Status FTAliasListCmd(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                            int argc) {
  const int db_num = ValkeyModule_GetSelectedDb(ctx);
  auto index_name = vmsdk::ToStringView(argv[1]);
  VMSDK_ASSIGN_OR_RETURN(
      auto index_schema,
      SchemaManager::Instance().GetIndexSchema(db_num, index_name));
  // GetIndexSchema also resolves aliases; require the real index.
  if (index_schema->GetName() != index_name) {
    return GenerateIndexNotFoundError(db_num, index_name);
  }
  VMSDK_RETURN_IF_ERROR(AclPrefixCheck(ctx, acl::KeyAccess::kRead,
                                       index_schema->GetKeyPrefixes()));

  auto aliases =
      SchemaManager::Instance().GetAliasesForIndex(db_num, index_name);
  ValkeyModule_ReplyWithSet(ctx, aliases.size());
  for (const auto &alias : aliases) {
    ValkeyModule_ReplyWithStringBuffer(ctx, alias.data(), alias.size());
  }
  return absl::OkStatus();
}

}  // namespace valkey_search
