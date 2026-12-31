/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_COORDINATOR_METADATA_MANAGER_H_
#define VALKEYSEARCH_SRC_COORDINATOR_METADATA_MANAGER_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

#include "absl/container/flat_hash_map.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "google/protobuf/any.pb.h"
#include "highwayhash/hh_types.h"
#include "src/coordinator/client_pool.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/rdb_serialization.h"
#include "version.h"
#include "vmsdk/src/command_parser.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::coordinator {

struct ObjName {
  ObjName(uint32_t db_num, absl::string_view name)
      : db_num_(db_num), name_(name) {}
  static ObjName Decode(absl::string_view encoded_id);
  std::string Encode() const;
  uint32_t GetDbNum() const { return db_num_; }
  const std::string &GetName() const { return name_; }

 private:
  uint32_t db_num_;
  std::string name_;
};

template <typename Sink>
void AbslStringify(Sink &sink, const ObjName &obj_name) {
  absl::Format(&sink, "%d/%s", obj_name.GetDbNum(), obj_name.GetName());
}

using FingerprintCallback = absl::AnyInvocable<absl::StatusOr<uint64_t>(
    const google::protobuf::Any &metadata)>;
using MetadataUpdateCallback = absl::AnyInvocable<absl::Status(
    const ObjName &, const google::protobuf::Any *metadata,
    uint64_t fingerprint, uint32_t version)>;
using ValidateCallback = absl::AnyInvocable<absl::Status(
    absl::string_view encoded_id, const google::protobuf::Any &metadata)>;
using MinVersionCallback = std::function<absl::StatusOr<vmsdk::ValkeyVersion>(
    const google::protobuf::Any &metadata)>;
using AuxSaveCallback = void (*)(ValkeyModuleIO *rdb, int when);
using AuxLoadCallback = int (*)(ValkeyModuleIO *rdb, int encver, int when);
static constexpr int kEncodingVersion = 0;
static constexpr uint8_t kMetadataBroadcastClusterMessageReceiverId = 0x00;

// Randomly generated 32 bit key for fingerprinting the metadata.
static constexpr highwayhash::HHKey kHashKey{
    0x9736bad976c904ea, 0x08f963a1a52eece9, 0x1ea3f3f773f3b510,
    0x9290a6b4e4db3d51};

class MetadataManager {
 public:
  MetadataManager(ValkeyModuleCtx *ctx, ClientPool &client_pool);
  static uint64_t ComputeTopLevelFingerprint(
      const google::protobuf::Map<std::string, GlobalMetadataEntryMap>
          &type_namespace_map);

  absl::StatusOr<vmsdk::ValkeyVersion> ComputeMinVersion() const;

  absl::Status TriggerCallbacks(absl::string_view type_name,
                                const ObjName &obj_name,
                                const GlobalMetadataEntry &entry);

  absl::StatusOr<google::protobuf::Any> GetEntryContent(
      absl::string_view type_name, const ObjName &obj_name);

  absl::StatusOr<IndexFingerprintVersion> CreateEntry(
      absl::string_view type_name, const ObjName &obj_name,
      std::unique_ptr<google::protobuf::Any> contents);

  absl::Status DeleteEntry(absl::string_view type_name,
                           const ObjName &obj_name);

  absl::Status CreateEntryOnReplica(
      ValkeyModuleCtx *ctx, absl::string_view type_name, absl::string_view id,
      const coordinator::GlobalMetadataEntry *metadata_entry,
      const coordinator::GlobalMetadataVersionHeader *global_version_header);

  absl::Status CallFTInternalUpdateForReconciliation(
      const std::string &id,
      const coordinator::GlobalMetadataEntry &proposed_entry);

  std::unique_ptr<GlobalMetadata> GetGlobalMetadata();

  // RegisterType is used to register a new metadata type in the metadata
  // manager. After registering a type, the metadata manager will be able to
  // accept updates to that type both locally and over the cluster bus.
  //
  // * type_name should be a unique string identifying the type.
  // * fingerprint_callback should be a function for computing the fingerprint
  // of the metadata for the given encoding version. This function can only
  // change when the encoding version is bumped.
  // * update_callback will be called whenever the metadata is updated.
  // * validate_callback checks an entry's contents against its encoded id. It
  // is called on metadata received from outside the module (FT.INTERNAL_UPDATE,
  // RDB load and metadata fetched from peers) before that metadata is used.
  // * encoding_version should only be set in unit tests.
  void RegisterType(absl::string_view type_name,
                    FingerprintCallback fingerprint_callback,
                    MetadataUpdateCallback callback,
                    MinVersionCallback min_version_callback,
                    ValidateCallback validate_callback,
                    vmsdk::ValkeyVersion encoding_version = kModuleVersion);

  void BroadcastMetadata(ValkeyModuleCtx *ctx);

  void BroadcastMetadata(ValkeyModuleCtx *ctx,
                         const GlobalMetadataVersionHeader &version_header);

  void DelayHandleClusterMessage(
      ValkeyModuleCtx *ctx, const char *sender_id,
      std::unique_ptr<GlobalMetadataVersionHeader> header);

  void HandleClusterMessage(ValkeyModuleCtx *ctx, const char *sender_id,
                            uint8_t type, const unsigned char *payload,
                            uint32_t len);

  void HandleBroadcastedMetadata(
      ValkeyModuleCtx *ctx, const char *sender_id,
      std::unique_ptr<GlobalMetadataVersionHeader> header);

  // Adds this node's id and version header to a consistency check request.
  void AddSenderVersion(InfoIndexPartitionRequest &request);

  // Fetches from the sender of a consistency check if its version header is
  // newer than ours, so a node that missed the sender's broadcast catches up
  // while the check is still waiting.
  void HandleSenderVersion(const InfoIndexPartitionRequest &request);

  absl::Status ReconcileMetadata(const GlobalMetadata &proposed,
                                 absl::string_view source,
                                 bool trigger_callbacks = true,
                                 bool prefer_incoming = false);

  void OnServerCronCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                            uint64_t subevent, void *data);

  void OnLoadingEnded(ValkeyModuleCtx *ctx);
  void OnLoadingStarted(ValkeyModuleCtx *ctx);
  void OnLoadingFailed(ValkeyModuleCtx *ctx);
  void OnReplicationLoadStart(ValkeyModuleCtx *ctx);
  void OnLoadingCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                         uint64_t subevent, void *data);
  absl::Status SaveMetadata(ValkeyModuleCtx *ctx, SafeRDB *rdb, int when);
  absl::Status LoadMetadata(ValkeyModuleCtx *ctx,
                            std::unique_ptr<data_model::RDBSection> section,
                            SupplementalContentIter &&supplemental_iter);
  void RegisterForClusterMessages(ValkeyModuleCtx *ctx);

  int64_t GetMilliSecondsSinceLastHealthyMetadata() const;
  int64_t GetMetadataReconciliationCompletedCount() const;

  static bool IsInitialized();
  static void InitInstance(std::unique_ptr<MetadataManager> instance);
  static MetadataManager &Instance();

  absl::Status ShowMetadata(ValkeyModuleCtx *ctx,
                            vmsdk::ArgsIterator &iter) const;

 private:
  struct RegisteredType {
    vmsdk::ValkeyVersion encoding_version;
    FingerprintCallback fingerprint_callback;
    MetadataUpdateCallback update_callback;
    MinVersionCallback min_version_callback;
    ValidateCallback validate_callback;
  };
  absl::StatusOr<uint64_t> ComputeFingerprint(
      absl::string_view type_name, const google::protobuf::Any &contents,
      absl::flat_hash_map<std::string, RegisteredType> &registered_types);
  absl::Status ValidateEntry(absl::string_view type_name, absl::string_view id,
                             const GlobalMetadataEntry &entry);
  absl::Status ValidateGlobalMetadata(const GlobalMetadata &metadata);
  int GetSectionsCount() const;
  absl::StatusOr<const GlobalMetadataEntry *> GetEntry(
      absl::string_view type_name, const ObjName &obj_name) const;

  // Fetches the sender's metadata if its header is newer than ours or
  // conflicts with it, unless the same header is already being fetched from
  // that sender's current address. skip_if_fetched is for check rounds, which
  // resend one header many times: they also skip older headers, and refetch a
  // header only after fetching or applying it failed (up to
  // kMaxCheckFetchFailures times), or after a write pause deferred it and
  // writes have resumed.
  void FetchIfNewer(ValkeyModuleCtx *ctx, const std::string &sender_id,
                    const GlobalMetadataVersionHeader &header,
                    bool skip_if_fetched);

  void ReplicateFTInternalUpdate(
      const coordinator::GlobalMetadataEntry &entry,
      const coordinator::GlobalMetadataVersionHeader &header,
      absl::string_view id);
  vmsdk::MainThreadAccessGuard<GlobalMetadata> metadata_;
  vmsdk::MainThreadAccessGuard<GlobalMetadata> staged_metadata_;
  vmsdk::MainThreadAccessGuard<bool> staging_metadata_due_to_repl_load_ = false;
  vmsdk::MainThreadAccessGuard<bool> is_loading_ = false;
  vmsdk::MainThreadAccessGuard<absl::flat_hash_map<std::string, RegisteredType>>
      registered_types_;
  // Last fetch per sender node id. The broadcast and the first check round
  // of one FT.CREATE arrive together, and a check that lost a concurrent
  // FT.CREATE resends a header nobody holds every round; this keeps each to
  // one fetch. One small entry per node id ever seen.
  struct SenderFetch {
    uint64_t version = 0;
    uint64_t fingerprint = 0;
    bool in_flight = false;
    int failures = 0;
    // Fetched while writes were paused, so nothing was applied.
    bool deferred = false;
    // The record can be cleared or replaced while a fetch is running, so a
    // reply updates it only if it still belongs to that fetch.
    uint64_t attempt = 0;
    // A peer that restarts at a new address keeps its node id, and a fetch to
    // the old address can wait for the gRPC deadline.
    std::string address;
    bool SameHeader(const SenderFetch &other) const {
      return version == other.version && fingerprint == other.fingerprint;
    }
  };
  vmsdk::MainThreadAccessGuard<absl::flat_hash_map<std::string, SenderFetch>>
      sender_fetches_;
  vmsdk::MainThreadAccessGuard<uint64_t> last_fetch_attempt_ = 0;
  // Each fetch already retries inside gRPC before it counts as failed. Past
  // this, check rounds stop fetching and the periodic broadcast retries.
  static constexpr int kMaxCheckFetchFailures = 3;
  coordinator::ClientPool &client_pool_;
  vmsdk::UniqueValkeyDetachedThreadSafeContext detached_ctx_;
  std::atomic_int64_t last_healthy_metadata_millis_{0};
  std::atomic_int64_t metadata_reconciliation_completed_count_{0};
};
}  // namespace valkey_search::coordinator

#endif  // VALKEYSEARCH_SRC_COORDINATOR_METADATA_MANAGER_H_
