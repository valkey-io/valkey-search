/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/coordinator/metadata_manager.h"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/check.h"
#include "absl/random/random.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "command_parser.h"
#include "google/protobuf/any.pb.h"
#include "grpcpp/support/status.h"
#include "highwayhash/arch_specific.h"
#include "highwayhash/highwayhash.h"
#include "src/coordinator/client_pool.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/coordinator/util.h"
#include "src/metrics.h"
#include "src/rdb_serialization.h"
#include "src/schema_manager.h"
#include "src/valkey_search.h"
#include "version.h"
#include "vmsdk/src/cluster_map.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::coordinator {
namespace {

constexpr mstime_t kMetadataBroadcastIntervalMs = 30000;
constexpr float kMetadataBroadcastJitterRatio = 0.5;

bool IsAmbiguousDelete(absl::string_view id, const GlobalMetadataEntry &entry) {
  return !entry.has_content() && !entry.has_deleted_index() &&
         vmsdk::ParseDbTag(id).has_value();
}

ObjName EntryName(absl::string_view id, const GlobalMetadataEntry &entry) {
  if (entry.has_deleted_index()) {
    const auto &target = entry.deleted_index();
    return {target.db_num(), target.index_name()};
  }
  return ObjName::Decode(id);
}

}  // namespace

CONTROLLED_BOOLEAN(PauseHandleClusterMessage, false);
// Makes every metadata entry that would be validated fail validation.
CONTROLLED_BOOLEAN(ForceMetadataValidationFailure, false);

void DelayedClusterMessageTimerCallback(ValkeyModuleCtx *ctx, void *data) {
  auto *params = static_cast<
      std::tuple<std::string, std::unique_ptr<GlobalMetadataVersionHeader>> *>(
      data);
  auto &[sender_id, header] = *params;

  MetadataManager::Instance().DelayHandleClusterMessage(ctx, sender_id.c_str(),
                                                        std::move(header));

  delete params;
}

static absl::NoDestructor<std::unique_ptr<MetadataManager>>
    metadata_manager_instance;

MetadataManager::MetadataManager(ValkeyModuleCtx *ctx, ClientPool &client_pool)
    : client_pool_(client_pool),
      detached_ctx_(vmsdk::MakeUniqueValkeyDetachedThreadSafeContext(ctx)) {
  RegisterRDBCallback(
      data_model::RDB_SECTION_GLOBAL_METADATA,
      RDBSectionCallbacks{
          .save = [this](ValkeyModuleCtx *ctx, SafeRDB *rdb, int when)
              -> absl::Status { return SaveMetadata(ctx, rdb, when); },

          .section_count = [this](ValkeyModuleCtx *ctx, int when) -> int {
            return GetSectionsCount();
          },
          .minimum_semantic_version = [](ValkeyModuleCtx *ctx,
                                         int when) -> int {
            auto version = Instance().ComputeMinVersion();
            CHECK(version.ok());
            return *version;
          },
          .prepare_metadata =
              [this](std::unique_ptr<data_model::RDBSection> section) {
                return PrepareRDBMetadata(std::move(section));
              }});
}

bool MetadataManager::IsInitialized() {
  return *metadata_manager_instance != nullptr;
}

MetadataManager &MetadataManager::Instance() {
  return **metadata_manager_instance;
}
void MetadataManager::InitInstance(std::unique_ptr<MetadataManager> instance) {
  *metadata_manager_instance = std::move(instance);
}

absl::StatusOr<uint64_t> MetadataManager::ComputeFingerprint(
    absl::string_view type_name, const google::protobuf::Any &contents,
    absl::flat_hash_map<std::string, RegisteredType> &registered_types) {
  auto it = registered_types.find(type_name);
  if (it == registered_types.end()) {
    return absl::NotFoundError(
        absl::StrCat("No type registered for: ", type_name));
  }
  return it->second.fingerprint_callback(contents);
}

uint64_t MetadataManager::ComputeTopLevelFingerprint(
    const google::protobuf::Map<std::string, GlobalMetadataEntryMap>
        &type_namespace_map) {
  // We use this struct to summarize each entry without taking any dependency
  // on the contents.
  struct ChildMetadataEntry {
    uint64_t type_name_fingerprint;
    uint64_t id_fingerprint;
    uint64_t version;
    uint64_t fingerprint;
  };
  std::vector<ChildMetadataEntry> child_metadata_entries;
  child_metadata_entries.reserve(type_namespace_map.size());
  for (auto &[type_name, inner_map] : type_namespace_map) {
    uint64_t type_name_fingerprint;
    highwayhash::HHStateT<HH_TARGET> state(kHashKey);
    highwayhash::HighwayHashT(&state, type_name.c_str(), type_name.size(),
                              &type_name_fingerprint);
    for (auto &[id, entry] : inner_map.entries()) {
      uint64_t id_fingerprint;
      highwayhash::HHStateT<HH_TARGET> state(kHashKey);
      highwayhash::HighwayHashT(&state, id.c_str(), id.size(), &id_fingerprint);
      child_metadata_entries.push_back(
          {.type_name_fingerprint = type_name_fingerprint,
           .id_fingerprint = id_fingerprint,
           .version = entry.version(),
           .fingerprint = entry.fingerprint()});
    }
  }
  // Sort the contents to maintain a deterministic ordering.
  std::sort(child_metadata_entries.begin(), child_metadata_entries.end(),
            [](const ChildMetadataEntry &a, const ChildMetadataEntry &b) {
              if (a.type_name_fingerprint == b.type_name_fingerprint) {
                return a.id_fingerprint < b.id_fingerprint;
              }
              return a.type_name_fingerprint < b.type_name_fingerprint;
            });
  uint64_t new_fingerprint;
  highwayhash::HHStateT<HH_TARGET> state(kHashKey);
  highwayhash::HighwayHashT(
      &state, reinterpret_cast<const char *>(child_metadata_entries.data()),
      child_metadata_entries.size() * sizeof(ChildMetadataEntry),
      &new_fingerprint);
  return new_fingerprint;
}

absl::Status MetadataManager::TriggerCallbacks(
    absl::string_view type_name, const ObjName &obj_name,
    const GlobalMetadataEntry &entry) {
  auto &registered_types = registered_types_.Get();
  auto it = registered_types.find(type_name);
  if (it != registered_types.end()) {
    return registered_types.at(type_name).update_callback(
        obj_name, entry.has_content() ? &entry.content() : nullptr,
        entry.fingerprint(), entry.version());
  }
  VMSDK_LOG_EVERY_N_SEC(WARNING, detached_ctx_.get(), 10)
      << "No type registered for: " << type_name << ", skipping callback";
  return absl::OkStatus();
}

absl::StatusOr<std::optional<std::string>> MetadataManager::NormalizeEntryId(
    absl::string_view type_name, absl::string_view id,
    const GlobalMetadataEntry &entry) {
  if (entry.has_deleted_index()) {
    // Older readers use the key. Both readers must select the same index.
    if (type_name != kSchemaManagerMetadataTypeName || entry.has_content() ||
        EntryName(id, entry).Encode() != id) {
      Metrics::GetStats().metadata_validation_failures_cnt++;
      return absl::InvalidArgumentError("Invalid deleted index metadata");
    }
    return std::nullopt;
  }
  if (!entry.has_content()) {
    return std::nullopt;
  }
  auto &registered_types = registered_types_.Get();
  auto it = registered_types.find(type_name);
  if (it == registered_types.end()) {
    // Unknown types are carried through unchanged.
    return std::nullopt;
  }
  absl::StatusOr<std::optional<std::string>> normalized_id =
      ForceMetadataValidationFailure.GetValue()
          ? absl::InvalidArgumentError(
                "forced by ForceMetadataValidationFailure")
          : it->second.normalize_id_callback(id, entry.content());
  if (!normalized_id.ok()) {
    Metrics::GetStats().metadata_validation_failures_cnt++;
    return absl::InvalidArgumentError(
        absl::StrCat("Invalid ", type_name, " metadata entry ",
                     vmsdk::config::RedactIfNeeded(id), ": ",
                     normalized_id.status().message()));
  }
  return normalized_id;
}

absl::StatusOr<MetadataManager::MetadataIdRewrites>
MetadataManager::CollectMetadataIdRewrites(const GlobalMetadata &metadata) {
  MetadataIdRewrites id_rewrites;
  for (const auto &[type_name, inner_map] : metadata.type_namespace_map()) {
    for (const auto &[id, entry] : inner_map.entries()) {
      VMSDK_ASSIGN_OR_RETURN(auto normalized_id,
                             NormalizeEntryId(type_name, id, entry));
      if (normalized_id) {
        id_rewrites[type_name].emplace_back(id, std::move(*normalized_id));
      }
    }
  }
  return id_rewrites;
}

absl::Status MetadataManager::RewriteMetadataIds(
    GlobalMetadata &metadata, const MetadataIdRewrites &id_rewrites,
    const absl::flat_hash_set<std::string> &restored_db0_names,
    GlobalMetadataEntryMap *unresolved_deletes) {
  auto *namespaces = metadata.mutable_type_namespace_map();
  const auto &local = metadata_.Get().type_namespace_map();
  for (const auto &[type_name, rewrites] : id_rewrites) {
    auto *entries = namespaces->at(type_name).mutable_entries();

    const bool index_metadata = type_name == kSchemaManagerMetadataTypeName;
    if (!unresolved_deletes && index_metadata) {
      for (const auto &[id, entry] : *entries) {
        if (IsAmbiguousDelete(id, entry)) {
          return absl::FailedPreconditionError(
              "Legacy peer metadata also contains a delete with an ambiguous "
              "key");
        }
      }
    }

    // Remove all aliases first. One alias's destination can be another
    // alias's source, for example with nested database tags.
    std::vector<GlobalMetadataEntry> moved(rewrites.size());
    for (size_t i = 0; i < rewrites.size(); ++i) {
      auto entry = entries->find(rewrites[i].first);
      moved[i].Swap(&entry->second);
      entries->erase(entry);
    }

    auto local_namespace = local.find(type_name);
    for (size_t i = 0; i < rewrites.size(); ++i) {
      const auto &[old_id, id] = rewrites[i];
      auto current = entries->find(id);
      if (current != entries->end()) {
        if (current->second.has_deleted_index()) {
          if (unresolved_deletes && restored_db0_names.contains(old_id)) {
            return absl::FailedPreconditionError(
                "Backup lists the same index as both live and deleted");
          }
          continue;
        }
        // The same backup's index section proves the index is live.
        if (current->second.has_content() || !unresolved_deletes ||
            !index_metadata || !restored_db0_names.contains(old_id)) {
          continue;
        }
        VMSDK_LOG_EVERY_N_SEC(WARNING, detached_ctx_.get(), 1)
            << "Restoring live metadata over an ambiguous delete marker for "
            << vmsdk::config::RedactIfNeeded(id);
        current->second.Swap(&moved[i]);
        (*unresolved_deletes->mutable_entries())[id].Swap(&moved[i]);
        continue;
      }
      // Revisions under different keys can belong to separate histories.
      if (!unresolved_deletes && local_namespace != local.end()) {
        auto local_entry = local_namespace->second.entries().find(id);
        if (local_entry != local_namespace->second.entries().end()) {
          if (local_entry->second.version() != moved[i].version() ||
              local_entry->second.fingerprint() != moved[i].fingerprint()) {
            VMSDK_LOG_EVERY_N_SEC(WARNING, detached_ctx_.get(), 1)
                << "Keeping local metadata over a conflicting legacy entry for "
                << vmsdk::config::RedactIfNeeded(id);
          }
          continue;
        }
      }
      (*entries)[id].Swap(&moved[i]);
    }
    if (unresolved_deletes && index_metadata) {
      // The old live keys identify this as a backup with ambiguous deletes.
      for (auto it = entries->begin(); it != entries->end();) {
        auto entry = it++;
        if (IsAmbiguousDelete(entry->first, entry->second)) {
          (*unresolved_deletes->mutable_entries())[entry->first].Swap(
              &entry->second);
          entries->erase(entry);
        }
      }
    }
  }
  // Reconciliation compares the result against the sender's original header.
  return absl::OkStatus();
}

absl::StatusOr<const GlobalMetadataEntry *> MetadataManager::GetEntry(
    absl::string_view type_name, const ObjName &obj_name) const {
  auto encoded_id = obj_name.Encode();
  auto &metadata = metadata_.Get();
  auto type_itr = metadata.type_namespace_map().find(type_name);
  if (type_itr != metadata.type_namespace_map().end()) {
    auto id_itr = type_itr->second.entries().find(encoded_id);
    if (id_itr != type_itr->second.entries().end() &&
        id_itr->second.has_content()) {
      return &id_itr->second;
    }
  }
  return absl::NotFoundError(
      absl::StrCat("Entry not found: ", type_name, " ", obj_name));
}

absl::StatusOr<google::protobuf::Any> MetadataManager::GetEntryContent(
    absl::string_view type_name, const ObjName &obj_name) {
  VMSDK_ASSIGN_OR_RETURN(auto entry, GetEntry(type_name, obj_name));
  return entry->content();
}

absl::StatusOr<IndexFingerprintVersion> MetadataManager::CreateEntry(
    absl::string_view type_name, const ObjName &obj_name,
    std::unique_ptr<google::protobuf::Any> contents) {
  auto encoded_id = obj_name.Encode();
  auto &registered_types = registered_types_.Get();
  auto rt_it = registered_types.find(type_name);
  if (rt_it == registered_types.end()) {
    return absl::NotFoundError(
        absl::StrCat("No type registered for: ", type_name));
  }
  uint32_t version = 0;
  auto &metadata = metadata_.Get();
  auto it = metadata.type_namespace_map().find(type_name);
  if (it != metadata.type_namespace_map().end()) {
    auto inner_it = it->second.entries().find(encoded_id);
    if (inner_it != it->second.entries().end()) {
      version = inner_it->second.version() + 1;
    }
  }
  VMSDK_ASSIGN_OR_RETURN(
      auto fingerprint,
      ComputeFingerprint(type_name, *contents, registered_types));

  VMSDK_ASSIGN_OR_RETURN(auto min_version,
                         rt_it->second.min_version_callback(*contents));

  GlobalMetadataEntry new_entry;
  new_entry.set_version(version);
  new_entry.set_fingerprint(fingerprint);
  new_entry.set_encoding_version(rt_it->second.encoding_version);
  new_entry.set_allocated_content(contents.release());
  new_entry.set_min_version(min_version);

  auto callback_status = TriggerCallbacks(type_name, obj_name, new_entry);
  if (!callback_status.ok()) {
    return callback_status;
  }

  auto insert_result = metadata.mutable_type_namespace_map()->insert(
      {std::string(type_name), GlobalMetadataEntryMap()});
  (*insert_result.first->second.mutable_entries())[encoded_id] = new_entry;
  // NOLINTNEXTLINE
  metadata.mutable_version_header()->set_top_level_version(
      metadata.version_header().top_level_version() + 1);
  metadata.mutable_version_header()->set_top_level_fingerprint(
      ComputeTopLevelFingerprint(metadata.type_namespace_map()));
  VMSDK_ASSIGN_OR_RETURN(auto top_level_min_version, ComputeMinVersion());
  metadata.mutable_version_header()->set_top_level_min_version(
      top_level_min_version);

  // Call FT.INTERNAL_UPDATE for coordinator to ensure unified AOF replication
  ReplicateFTInternalUpdate(new_entry, metadata.version_header(), encoded_id);

  BroadcastMetadata(detached_ctx_.get(), metadata.version_header());
  IndexFingerprintVersion index_fingerprint_version;
  index_fingerprint_version.set_fingerprint(fingerprint);
  index_fingerprint_version.set_version(version);
  return index_fingerprint_version;
}

absl::Status MetadataManager::DeleteEntry(absl::string_view type_name,
                                          const ObjName &obj_name) {
  auto encoded_id = obj_name.Encode();
  auto &metadata = metadata_.Get();
  auto it = metadata.type_namespace_map().find(type_name);
  if (it == metadata.type_namespace_map().end()) {
    return absl::NotFoundError(
        absl::StrCat("Entry not found: ", type_name, " ", obj_name));
  }
  auto inner_it = it->second.entries().find(encoded_id);
  if (inner_it == it->second.entries().end()) {
    return absl::NotFoundError(
        absl::StrCat("Entry not found: ", type_name, " ", obj_name));
  }
  if (!inner_it->second.has_content()) {
    return absl::NotFoundError(
        absl::StrCat("Entry not found: ", type_name, " ", obj_name));
  }
  GlobalMetadataEntry new_entry;
  new_entry.set_version(inner_it->second.version() + 1);
  if (type_name == kSchemaManagerMetadataTypeName) {
    auto *target = new_entry.mutable_deleted_index();
    target->set_db_num(obj_name.GetDbNum());
    target->set_index_name(obj_name.GetName());
  }
  // Note that fingerprint and encoding version are not set and will default
  // to 0.

  auto callback_status = TriggerCallbacks(type_name, obj_name, new_entry);
  if (!callback_status.ok()) {
    return callback_status;
  }

  (*(*metadata.mutable_type_namespace_map())[type_name]
        .mutable_entries())[encoded_id] = new_entry;

  metadata.mutable_version_header()->set_top_level_version(
      metadata.version_header().top_level_version() + 1);
  metadata.mutable_version_header()->set_top_level_fingerprint(
      ComputeTopLevelFingerprint(metadata.type_namespace_map()));

  // Call FT.INTERNAL_UPDATE for coordinator to ensure unified AOF replication
  // for DROP
  ReplicateFTInternalUpdate(new_entry, metadata.version_header(), encoded_id);

  BroadcastMetadata(detached_ctx_.get(), metadata.version_header());
  return absl::OkStatus();
}

std::unique_ptr<GlobalMetadata> MetadataManager::GetGlobalMetadata() {
  auto result = std::make_unique<GlobalMetadata>();
  result->CopyFrom(metadata_.Get());
  return result;
}

void MetadataManager::RegisterType(absl::string_view type_name,
                                   FingerprintCallback fingerprint_callback,
                                   MetadataUpdateCallback callback,
                                   MinVersionCallback min_version_callback,
                                   NormalizeIdCallback normalize_id_callback,
                                   vmsdk::ValkeyVersion encoding_version) {
  auto insert_result =
      registered_types_.Get().insert(std::pair<std::string, RegisteredType>{
          type_name,
          RegisteredType{
              .encoding_version = encoding_version,
              .fingerprint_callback = std::move(fingerprint_callback),
              .update_callback = std::move(callback),
              .min_version_callback = std::move(min_version_callback),
              .normalize_id_callback = std::move(normalize_id_callback)}});
  VMSDK_LOG(DEBUG, nullptr) << "Registering type: " << type_name;
  CHECK(insert_result.second) << "Type already registered: " << type_name;
}

void MetadataManager::BroadcastMetadata(ValkeyModuleCtx *ctx) {
  BroadcastMetadata(ctx, metadata_.Get().version_header());
}

void MetadataManager::BroadcastMetadata(
    ValkeyModuleCtx *ctx, const GlobalMetadataVersionHeader &version_header) {
  if (is_loading_.Get()) {
    VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
        << "Skipping send of metadata header due to loading";
    return;
  }
  std::string payload;
  version_header.SerializeToString(&payload);
  // Broadcast to all nodes, let each node decide whether to accept based on
  // primary status
  ValkeyModule_SendClusterMessage(ctx, /* target= */ nullptr,
                                  kMetadataBroadcastClusterMessageReceiverId,
                                  payload.c_str(), payload.size());
}

void MetadataManager::DelayHandleClusterMessage(
    ValkeyModuleCtx *ctx, const char *sender_id,
    std::unique_ptr<GlobalMetadataVersionHeader> header) {
  if (PauseHandleClusterMessage.GetValue()) {
    Metrics::GetStats().pause_handle_cluster_message_round_cnt++;
    VMSDK_LOG_EVERY_N_SEC(DEBUG, nullptr, 2)
        << "DEBUG: Paused round is "
        << Metrics::GetStats().pause_handle_cluster_message_round_cnt;
    std::string sender_id_str(sender_id, VALKEYMODULE_NODE_ID_LEN);
    // Use a timer with a small delay (e.g., 100ms) to poll without blocking
    auto *params = new std::tuple<std::string,
                                  std::unique_ptr<GlobalMetadataVersionHeader>>(
        std::move(sender_id_str), std::move(header));

    ValkeyModule_CreateTimer(ctx, 100, DelayedClusterMessageTimerCallback,
                             params);
  } else {
    HandleBroadcastedMetadata(ctx, sender_id, std::move(header));
  }
}

void MetadataManager::HandleClusterMessage(ValkeyModuleCtx *ctx,
                                           const char *sender_id, uint8_t type,
                                           const unsigned char *payload,
                                           uint32_t len) {
  if (type == kMetadataBroadcastClusterMessageReceiverId) {
    auto header = std::make_unique<GlobalMetadataVersionHeader>();
    header->ParseFromString(
        absl::string_view(reinterpret_cast<const char *>(payload), len));
    std::string sender_id_str(sender_id, VALKEYMODULE_NODE_ID_LEN);
    DelayHandleClusterMessage(ctx, sender_id_str.c_str(), std::move(header));
  } else {
    VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 10)
        << "Unsupported message type: " << type;
  }
}

void MetadataManager::HandleBroadcastedMetadata(
    ValkeyModuleCtx *ctx, const char *sender_id,
    std::unique_ptr<GlobalMetadataVersionHeader> header) {
  if (is_loading_.Get()) {
    VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 10)
        << "Ignoring incoming metadata message due to loading...";
    return;
  }

  // Only accept metadata broadcasts if we are a primary
  if (vmsdk::IsReplica(ctx)) {
    return;  // This is a replica, ignore the broadcast
  }

  if (header->top_level_min_version() > kModuleVersion.ToInt()) {
    VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 10)
        << "Ignoring incoming metadata message from "
        << std::string(sender_id, VALKEYMODULE_NODE_ID_LEN)
        << " due to minimum version requirement of "
        << header->top_level_min_version() << ", current version is "
        << kModuleVersion.ToString();
    return;
  }
  auto &metadata = metadata_.Get();
  auto top_level_version = metadata.version_header().top_level_version();
  auto top_level_fingerprint =
      metadata.version_header().top_level_fingerprint();
  if (header->top_level_version() < top_level_version) {
    return;
  }
  std::string sender_id_str(sender_id, VALKEYMODULE_NODE_ID_LEN);
  if (header->top_level_version() == top_level_version) {
    if (header->top_level_fingerprint() == top_level_fingerprint) {
      return;
    }
    VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
        << "Got conflicting contents from " << sender_id_str << " for version "
        << top_level_version
        << ": have "
           "fingerprint "
        << top_level_fingerprint << ", got fingerprint "
        << header->top_level_fingerprint()
        << ". Retrieving full "
           "GlobalMetadata.";
  } else {
    VMSDK_LOG_EVERY_N_SEC(NOTICE, ctx, 1)
        << "Got newer version from " << sender_id_str << ": have "
        << top_level_version << ", got " << header->top_level_version()
        << ". Retrieving full GlobalMetadata.";
  }
  // sender_id isn't NULL terminated, so we copy to a std::string to make sure
  // it is properly NULL terminated
  char node_ip[VALKEYMODULE_NODE_ID_LEN];
  int node_port;
  if (ValkeyModule_GetClusterNodeInfo(ctx, sender_id_str.c_str(), node_ip,
                                      nullptr, &node_port,
                                      nullptr) != VALKEYMODULE_OK) {
    VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
        << "Failed to get cluster node info for node " << sender_id
        << " broadcasting "
           "version "
        << header->top_level_version() << ", fingerprint "
        << header->top_level_fingerprint();
    return;
  }
  std::string address =
      FormatAddressWithPort(node_ip, GetCoordinatorPort(node_port));
  auto client = client_pool_.GetClient(address);
  // Capturing "this" should be okay since SchemaManager is program-scoped.
  client->GetGlobalMetadata(
      [address, this](grpc::Status s, GetGlobalMetadataResponse &response) {
        if (!s.ok()) {
          VMSDK_LOG_EVERY_N_SEC(WARNING, detached_ctx_.get(), 1)
              << "Failed to get GlobalMetadata from " << address
              << ", Error code: " << s.error_code();
          return;
        }
        vmsdk::RunByMain([ctx = detached_ctx_.get(),
                          schema = std::unique_ptr<GlobalMetadata>(
                              response.release_metadata()),
                          address = std::move(address)] {
          // The node may have been demoted after accepting the broadcast but
          // before the asynchronous metadata fetch completed. Recheck the
          // role on the main thread immediately before applying the update.
          if (vmsdk::IsReplica(ctx)) {
            VMSDK_LOG_EVERY_N_SEC(NOTICE, ctx, 1)
                << "Discarding metadata reconciliation because node is a "
                   "replica";
            return;
          }
          // Reconciliation replicates FT.INTERNAL_UPDATE, which the server
          // refuses or asserts on while writes are paused (CLIENT PAUSE,
          // SHUTDOWN waiting for replicas, failover, slot migration). The
          // version is not stored, so the next metadata broadcast retries.
          if (ValkeyModule_AvoidReplicaTraffic()) {
            VMSDK_LOG_EVERY_N_SEC(NOTICE, ctx, 1)
                << "Deferring metadata reconciliation because writes are "
                   "paused";
            return;
          }
          VMSDK_LOG_EVERY_N_SEC(DEBUG, ctx, 1)
              << "Got GlobalMetadata from " << address << ": "
              << schema->DebugString();
          auto &metadata_manager = MetadataManager::Instance();
          auto id_rewrites =
              metadata_manager.CollectMetadataIdRewrites(*schema);
          auto validation = id_rewrites.ok()
                                ? metadata_manager.RewriteMetadataIds(
                                      *schema, *id_rewrites, {}, nullptr)
                                : id_rewrites.status();
          if (!validation.ok()) {
            VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
                << "Rejecting GlobalMetadata from " << address << ": "
                << validation.message();
            return;
          }
          auto status = metadata_manager.ReconcileMetadata(*schema, address);
          if (!status.ok()) {
            VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
                << "Failed to reconcile schemas: " << status.message();
            return;
          }
          VMSDK_LOG_EVERY_N_SEC(DEBUG, ctx, 1)
              << "Successfully reconciled schemas! New GlobalMetadata: "
              << metadata_manager.GetGlobalMetadata()->DebugString();
        });
      });
}

absl::Status MetadataManager::ReconcileMetadata(const GlobalMetadata &proposed,
                                                absl::string_view source,
                                                bool trigger_callbacks,
                                                bool prefer_incoming) {
  if (proposed.version_header().top_level_min_version() >
      kModuleVersion.ToInt()) {
    VMSDK_LOG(WARNING, nullptr)
        << "Proposed GlobalMetadata from " << source
        << " requires minimum version "
        << proposed.version_header().top_level_min_version()
        << ", current version is " << kModuleVersion.ToString();
    return absl::InternalError(absl::StrCat(
        "Proposed GlobalMetadata from ", source, " requires minimum version ",
        proposed.version_header().top_level_min_version(),
        ", current version is ", kModuleVersion.ToString()));
  }
  // We synthesize the new version in a new variable, so that if we need to
  // fail, the state is unchanged. The new version starts as a copy of the
  // current version.
  GlobalMetadata result;
  result.CopyFrom(metadata_.Get());

  // Merge the result with the incoming metadata
  for (const auto &[type_name, proposed_inner_map] :
       proposed.type_namespace_map()) {
    auto insert_result = result.mutable_type_namespace_map()->insert(
        {type_name, GlobalMetadataEntryMap()});
    auto &existing_inner_map = insert_result.first->second;
    for (const auto &[id, proposed_entry] : proposed_inner_map.entries()) {
      auto *mutable_entries = existing_inner_map.mutable_entries();
      auto it = mutable_entries->find(id);
      if (it != mutable_entries->end() && !prefer_incoming) {
        auto &existing_entry = it->second;
        if (proposed_entry.version() < existing_entry.version()) {
          continue;
        }
        if (proposed_entry.version() == existing_entry.version()) {
          // We always want to prefer a higher encoding version. For example,
          // if a new feature is added, we don't want it to be squashed by
          // nodes that don't understand it.
          if (proposed_entry.encoding_version() <
              existing_entry.encoding_version()) {
            continue;
          }
          if (proposed_entry.encoding_version() ==
              existing_entry.encoding_version()) {
            // A peer can supply the name for a delete we already applied.
            if (proposed_entry.fingerprint() == existing_entry.fingerprint() &&
                proposed_entry.has_deleted_index() &&
                !existing_entry.has_content() &&
                !existing_entry.has_deleted_index()) {
              *existing_entry.mutable_deleted_index() =
                  proposed_entry.deleted_index();
            }
            // Simultaneous update. Resolve by ignoring the change if the
            // fingerprint is less than (or equal, if no change) to ours.
            if (proposed_entry.fingerprint() <= existing_entry.fingerprint()) {
              continue;
            }
          }
        }
      }

      (*mutable_entries)[id] = proposed_entry;
      auto &registered_types = registered_types_.Get();
      auto rt_it = registered_types.find(type_name);
      if (rt_it != registered_types.end() && proposed_entry.has_content() &&
          proposed_entry.encoding_version() <
              rt_it->second.encoding_version.ToInt()) {
        // If the encoding version is less than the current version, we need
        // to re-fingerprint the entry. New fields being added may result in
        // unstable fingerprinting.
        //
        // Later, during reconciliation, our fingerprint will be accepted by
        // the other node due to our encoding version being higher.
        VMSDK_ASSIGN_OR_RETURN(
            auto fingerprint,
            ComputeFingerprint(type_name, proposed_entry.content(),
                               registered_types));
        (*mutable_entries)[id].set_fingerprint(fingerprint);
        (*mutable_entries)[id].set_encoding_version(
            rt_it->second.encoding_version);
      }

      if (trigger_callbacks) {
        auto obj_name = EntryName(id, proposed_entry);
        auto result = TriggerCallbacks(type_name, obj_name, proposed_entry);
        if (!result.ok()) {
          VMSDK_LOG(WARNING, detached_ctx_.get())
              << "Failed during reconciliation callback: %s"
              << result.message().data() << " for type " << type_name << ", id "
              << vmsdk::config::RedactIfNeeded(id) << " from " << source;
          return result;
        }
        auto status = CallFTInternalUpdateForReconciliation(id, proposed_entry);
        if (!status.ok()) {
          return status;
        }
      }
    }
  }

  // Recompute the top level fingerprint.
  auto &metadata = metadata_.Get();
  auto old_fingerprint = metadata.version_header().top_level_fingerprint();
  auto new_fingerprint =
      ComputeTopLevelFingerprint(result.type_namespace_map());
  result.mutable_version_header()->set_top_level_fingerprint(new_fingerprint);

  // The new version is the max of the old version and the proposed version.
  // We also bump the version if the fingerprint changed, as this indicates a
  // distinct version.
  auto old_version = metadata.version_header().top_level_version();
  auto new_version =
      std::max(old_version, proposed.version_header().top_level_version());
  bool should_broadcast = false;
  if (new_fingerprint != proposed.version_header().top_level_fingerprint() &&
      new_fingerprint != old_fingerprint) {
    new_version = new_version + 1;
    result.mutable_version_header()->set_top_level_version(new_version);
    should_broadcast = true;
  } else {
    result.mutable_version_header()->set_top_level_version(new_version);
  }

  metadata = result;

  // Finally, we broadcast the new version if we bumped the version.
  if (should_broadcast) {
    BroadcastMetadata(detached_ctx_.get(), metadata.version_header());
  }

  // Update the timestamp of the last successful metadata reconciliation
  last_healthy_metadata_millis_.store(ValkeyModule_Milliseconds(),
                                      std::memory_order_relaxed);

  // Increment the completion counter
  metadata_reconciliation_completed_count_.fetch_add(1,
                                                     std::memory_order_relaxed);

  return absl::OkStatus();
}

bool DoesGlobalMetadataContainEntry(const GlobalMetadata &metadata) {
  if (metadata.type_namespace_map().empty()) {
    return false;
  }
  for (const auto &[type_name, inner_map] : metadata.type_namespace_map()) {
    // Keep an identified delete even when the last index has been dropped.
    for (const auto &[id, entry] : inner_map.entries()) {
      if (entry.has_content() || entry.has_deleted_index()) {
        return true;
      }
    }
  }
  return false;
}

int MetadataManager::GetSectionsCount() const {
  return DoesGlobalMetadataContainEntry(metadata_.Get()) ||
                 !unresolved_deletes_.Get().entries().empty()
             ? 1
             : 0;
}

absl::Status MetadataManager::SaveMetadata(ValkeyModuleCtx *ctx, SafeRDB *rdb,
                                           int when) {
  if (when == VALKEYMODULE_AUX_BEFORE_RDB) {
    return absl::OkStatus();
  }

  if (GetSectionsCount() == 0) {
    // Auxsave2 will ensure nothing is written to the aux section if we write
    // nothing.
    VMSDK_LOG(NOTICE, ctx)
        << "Skipping aux metadata for MetadataManager since there is no "
           "content";
    return absl::OkStatus();
  }

  VMSDK_LOG(NOTICE, ctx)
      << "Saving aux metadata for MetadataManager to aux RDB";
  data_model::RDBSection section;
  std::string serialized_metadata;
  section.set_type(data_model::RDB_SECTION_GLOBAL_METADATA);
  section.mutable_global_metadata_contents()->CopyFrom(metadata_.Get());
  if (!unresolved_deletes_.Get().entries().empty()) {
    section.mutable_unresolved_legacy_index_deletes()->CopyFrom(
        unresolved_deletes_.Get());
  }
  if (!section.SerializeToString(&serialized_metadata)) {
    return absl::InternalError("Failed to serialize metadata");
  }
  VMSDK_RETURN_IF_ERROR(rdb->SaveStringBuffer(serialized_metadata));
  return absl::OkStatus();
}

absl::Status MetadataManager::LoadMetadata(
    ValkeyModuleCtx *ctx, std::unique_ptr<data_model::RDBSection> section,
    const absl::flat_hash_set<std::string> &restored_db0_names) {
  VMSDK_ASSIGN_OR_RETURN(auto load_metadata,
                         PrepareRDBMetadata(std::move(section)));
  return std::move(load_metadata)(restored_db0_names);
}

absl::StatusOr<RDBMetadataLoad> MetadataManager::PrepareRDBMetadata(
    std::unique_ptr<data_model::RDBSection> section) {
  if (section->type() != data_model::RDB_SECTION_GLOBAL_METADATA) {
    return absl::InternalError(
        "Unexpected RDB section type passed to MetadataManager");
  }
  VMSDK_ASSIGN_OR_RETURN(
      auto id_rewrites,
      CollectMetadataIdRewrites(section->global_metadata_contents()));
  return RDBMetadataLoad(
      [this, section = std::move(section),
       id_rewrites = std::move(id_rewrites)](
          const absl::flat_hash_set<std::string> &restored_db0_names) {
        return ApplyRDBMetadata(*section, id_rewrites, restored_db0_names);
      });
}

absl::Status MetadataManager::ApplyRDBMetadata(
    data_model::RDBSection &section, const MetadataIdRewrites &id_rewrites,
    const absl::flat_hash_set<std::string> &restored_db0_names) {
  auto &proposed = *section.mutable_global_metadata_contents();
  VMSDK_RETURN_IF_ERROR(
      RewriteMetadataIds(proposed, id_rewrites, restored_db0_names,
                         section.mutable_unresolved_legacy_index_deletes()));

  if (staging_metadata_due_to_repl_load_.Get()) {
    staged_metadata_ = std::move(section);
  } else {
    // In case we had an existing state, we need to merge the two views. This
    // could happen if a module triggers a load after we have already been
    // running.
    VMSDK_RETURN_IF_ERROR(ReconcileMetadata(proposed, "RDB Load",
                                            /*trigger_callbacks=*/false,
                                            /*prefer_incoming=*/true));
    unresolved_deletes_.Get().MergeFrom(
        section.unresolved_legacy_index_deletes());
  }
  return absl::OkStatus();
}

void MetadataManagerOnClusterMessageCallback(ValkeyModuleCtx *ctx,
                                             const char *sender_id,
                                             uint8_t type,
                                             const unsigned char *payload,
                                             uint32_t len) {
  MetadataManager::Instance().HandleClusterMessage(ctx, sender_id, type,
                                                   payload, len);
}

mstime_t GetIntervalWithJitter(mstime_t interval, float jitter_ratio) {
  absl::BitGen gen;
  float jitter = absl::Uniform(gen, -jitter_ratio / 2.0, jitter_ratio / 2.0);
  return interval + interval * jitter;
}

void MetadataManagerSendMetadataBroadcast(ValkeyModuleCtx *ctx, void *data) {
  ValkeyModule_CreateTimer(ctx,
                           GetIntervalWithJitter(kMetadataBroadcastIntervalMs,
                                                 kMetadataBroadcastJitterRatio),
                           &MetadataManagerSendMetadataBroadcast, nullptr);
  MetadataManager::Instance().BroadcastMetadata(ctx);
}

void MetadataManager::OnServerCronCallback(
    ValkeyModuleCtx *ctx, [[maybe_unused]] ValkeyModuleEvent eid,
    [[maybe_unused]] uint64_t subevent, [[maybe_unused]] void *data) {
  static bool timer_started = false;
  if (!timer_started) {
    // The first server cron tick after the FT.CREATE is run needs to kick
    // start the timer. This can't be done during normal server event
    // subscription because timers cannot be safely created in background
    // threads (the GIL does not protect event loop code which uses the
    // timers).
    timer_started = true;
    ValkeyModule_CreateTimer(
        ctx,
        GetIntervalWithJitter(kMetadataBroadcastIntervalMs,
                              kMetadataBroadcastJitterRatio),
        &MetadataManagerSendMetadataBroadcast, nullptr);
  }
}

void MetadataManager::OnLoadingEnded(ValkeyModuleCtx *ctx) {
  // Only on loading ended do we apply the staged changes.
  if (staging_metadata_due_to_repl_load_.Get()) {
    VMSDK_LOG(NOTICE, ctx)
        << "Applying staged metadata at the end of RDB loading";

    // Clear the local metadata, then use ReconcileMetadata to recompute
    // fingerprints in case encoding has changed.
    metadata_ = GlobalMetadata();
    auto &staged = staged_metadata_.Get();
    auto status =
        ReconcileMetadata(staged.global_metadata_contents(), "RDB Load Staged",
                          /*trigger_callbacks=*/false,
                          /*prefer_incoming=*/true);
    if (status.ok()) {
      unresolved_deletes_.Get().Swap(
          staged.mutable_unresolved_legacy_index_deletes());
    } else {
      VMSDK_LOG(WARNING, ctx)
          << "Failed to apply staged metadata: %s" << status.message().data();
    }
    staged.Clear();
    staging_metadata_due_to_repl_load_ = false;
  }
  is_loading_ = false;

  // populate fingerprint and version to IndexSchema at the end of loading RDB
  auto global_metadata = GetGlobalMetadata();
  if (global_metadata->type_namespace_map().contains(
          kSchemaManagerMetadataTypeName)) {
    const auto &entries = global_metadata->type_namespace_map()
                              .at(kSchemaManagerMetadataTypeName)
                              .entries();
    for (const auto &[id, entry] : entries) {
      auto obj_name = ObjName::Decode(id);
      uint64_t fingerprint = entry.fingerprint();
      uint32_t version = entry.version();
      SchemaManager::Instance().PopulateFingerprintVersionFromMetadata(
          obj_name.GetDbNum(), obj_name.GetName(), fingerprint, version);
    }
  }
}

void MetadataManager::OnReplicationLoadStart(ValkeyModuleCtx *ctx) {
  VMSDK_LOG(NOTICE, ctx) << "Staging metadata during RDB load due to "
                            "replication, will apply on loading finished";
  staged_metadata_.Get().Clear();
  staging_metadata_due_to_repl_load_ = true;
}

void MetadataManager::OnLoadingStarted(ValkeyModuleCtx *ctx) {
  VMSDK_LOG(NOTICE, ctx)
      << "Loading started, stopping incoming metadata updates";
  is_loading_ = true;
}

void MetadataManager::OnLoadingCallback(ValkeyModuleCtx *ctx,
                                        [[maybe_unused]] ValkeyModuleEvent eid,
                                        uint64_t subevent,
                                        [[maybe_unused]] void *data) {
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_ENDED) {
    MetadataManager::Instance().OnLoadingEnded(ctx);
    return;
  }
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_REPL_START) {
    MetadataManager::Instance().OnReplicationLoadStart(ctx);
  }
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_AOF_START ||
      subevent == VALKEYMODULE_SUBEVENT_LOADING_RDB_START ||
      subevent == VALKEYMODULE_SUBEVENT_LOADING_REPL_START) {
    MetadataManager::Instance().OnLoadingStarted(ctx);
  }
}

int64_t MetadataManager::GetMilliSecondsSinceLastHealthyMetadata() const {
  int64_t last_millis =
      last_healthy_metadata_millis_.load(std::memory_order_relaxed);
  if (last_millis == 0) {
    // No metadata has been successfully received yet
    return -1;
  }

  int64_t current_millis = ValkeyModule_Milliseconds();
  return current_millis - last_millis;
}

int64_t MetadataManager::GetMetadataReconciliationCompletedCount() const {
  return metadata_reconciliation_completed_count_.load(
      std::memory_order_relaxed);
}

void MetadataManager::RegisterForClusterMessages(ValkeyModuleCtx *ctx) {
  ValkeyModule_RegisterClusterMessageReceiver(
      ctx, coordinator::kMetadataBroadcastClusterMessageReceiverId,
      MetadataManagerOnClusterMessageCallback);
}

absl::Status MetadataManager::ShowMetadata(
    ValkeyModuleCtx *ctx, [[maybe_unused]] vmsdk::ArgsIterator &itr) const {
  auto metadata = metadata_.Get().DebugString();
  VMSDK_LOG(DEBUG, ctx) << "Metadata: " << metadata;
  ValkeyModule_ReplyWithStringBuffer(ctx, metadata.data(), metadata.size());
  return absl::OkStatus();
}

absl::StatusOr<vmsdk::ValkeyVersion> MetadataManager::ComputeMinVersion()
    const {
  vmsdk::ValkeyVersion max_encoding_version(0);
  for (auto &[type_name, inner_map] : metadata_.Get().type_namespace_map()) {
    auto it = registered_types_.Get().find(type_name);
    if (it == registered_types_.Get().end()) {
      continue;
    }
    for (auto &[id, entry] : inner_map.entries()) {
      VMSDK_ASSIGN_OR_RETURN(auto min_version,
                             it->second.min_version_callback(entry.content()));
      max_encoding_version = std::max(min_version, max_encoding_version);
    }
  }
  return max_encoding_version;
}

/*

The original metadata manager was designed to provide a 2-level hierarchy:
<type-name, object-name>. This lead to the wire-format tied to:

 Map<string, Map<string, protobuf>>.

With Valkey 9, the introduction of DB num into CME creates a desire for a
three-level hierarchy: <type-name, db-num, object-name>. This 3-level
internal namespace is mapped into an external two-level namespace to provide
backward and some degree of forward compatibility. The mapping is done by
manipulating the object name.

An 8/1.0(Valkey 8, Search 1.0) encoded string won't have a hashtag anywhere and
is always for db_num == 0 An 9/1.1 encoded string will always have a
false-hashtag at the START AND may have a real hashtag after that.

Decoded strings that lack a hashtag and are for db_num == 0, are encoded with
the 8/1.0 rules All other decoded strings are encoded according to the 9/1.1
rules.

A pseudo-hashtag is of the format: {dddd}
dddd is the database number, i.e., ascii digits 0-9 ONLY.
Characters after the database number up to the trailing right brace are
explicitly ignored allowing for potential future expandability.

*/

ObjName ObjName::Decode(absl::string_view encoded) {
  if (auto db_num = vmsdk::ParseDbTag(encoded)) {
    // 9/1.1 encoding.
    return {*db_num, encoded.substr(encoded.find('}') + 1)};
  }
  // 8/1.0 encoding.
  return {0, encoded};
}

std::string ObjName::Encode() const {
  if (db_num_ == 0 && !vmsdk::ParseDbTag(name_).has_value()) {
    // 8/1.0 encoding.
    return name_;
  }
  // 9/1.1 encoding. A DB 0 name that starts with a DB tag also gets its DB
  // number, "{0}", so Decode does not read that tag as the DB number.
  return absl::StrCat("{", db_num_, "}", name_);
}

absl::Status MetadataManager::CreateEntryOnReplica(
    ValkeyModuleCtx *ctx, absl::string_view type_name, absl::string_view id,
    const coordinator::GlobalMetadataEntry *metadata_entry,
    const coordinator::GlobalMetadataVersionHeader *global_version_header) {
  VMSDK_ASSIGN_OR_RETURN(auto normalized_id,
                         NormalizeEntryId(type_name, id, *metadata_entry));
  if (normalized_id) {
    id = *normalized_id;
  }
  auto obj_name = EntryName(id, *metadata_entry);

  const bool is_loading =
      (ValkeyModule_GetContextFlags(ctx) & VALKEYMODULE_CTX_FLAGS_LOADING) != 0;
  CHECK(vmsdk::IsReplica(ctx) || is_loading)
      << "CreateEntryOnReplica should only be called on a replica or during "
         "loading";
  // Apply the entry to registered callbacks (such as SchemaManager) on both
  // live replicas and AOF loading: in coordinator mode, FT.CREATE/FT.DROPINDEX
  // are persisted only via FT.INTERNAL_UPDATE, so skipping callbacks during
  // LOADING would lose schemas on AOF-only restarts.
  auto callback_result = TriggerCallbacks(type_name, obj_name, *metadata_entry);
  if (!callback_result.ok()) {
    return callback_result;
  }

  auto result = metadata_.Get();

  auto insert_result = result.mutable_type_namespace_map()->insert(
      {std::string(type_name), coordinator::GlobalMetadataEntryMap()});
  auto &existing_inner_map = insert_result.first->second;
  auto mutable_entries = existing_inner_map.mutable_entries();
  (*mutable_entries)[id] = *metadata_entry;

  // Update global version header
  const auto new_version = global_version_header->top_level_version();
  const auto new_fingerprint =
      ComputeTopLevelFingerprint(result.type_namespace_map());

  result.mutable_version_header()->set_top_level_version(new_version);
  result.mutable_version_header()->set_top_level_fingerprint(new_fingerprint);

  metadata_ = result;

  return absl::OkStatus();
}

absl::Status MetadataManager::CallFTInternalUpdateForReconciliation(
    const std::string &id,
    const coordinator::GlobalMetadataEntry &proposed_entry) {
  coordinator::GlobalMetadataVersionHeader version_header;
  version_header.set_top_level_version(
      metadata_.Get().version_header().top_level_version());
  version_header.set_top_level_fingerprint(
      metadata_.Get().version_header().top_level_fingerprint());

  std::string metadata_binary, header_binary;
  proposed_entry.SerializeToString(&metadata_binary);
  version_header.SerializeToString(&header_binary);

  ValkeyModuleCallReply *reply;
  ValkeyModuleCtx *safe_context = detached_ctx_.get();
  vmsdk::UniqueValkeyDetachedThreadSafeContext thread_safe_ctx;

  reply =
      ValkeyModule_Call(safe_context, "FT.INTERNAL_UPDATE", "!Kcbb", id.c_str(),
                        metadata_binary.data(), metadata_binary.size(),
                        header_binary.data(), header_binary.size());

  if (reply == nullptr ||
      ValkeyModule_CallReplyType(reply) == VALKEYMODULE_REPLY_ERROR) {
    if (reply) {
      ValkeyModule_FreeCallReply(reply);
    }
    CHECK(false) << "FT.INTERNAL_UPDATE failed for id: "
                 << vmsdk::config::RedactIfNeeded(id);
  }

  ValkeyModule_FreeCallReply(reply);
  return absl::OkStatus();
}

void MetadataManager::ReplicateFTInternalUpdate(
    const coordinator::GlobalMetadataEntry &entry,
    const coordinator::GlobalMetadataVersionHeader &header,
    absl::string_view encoded_id) {
  std::string metadata_binary, header_binary;
  entry.SerializeToString(&metadata_binary);
  header.SerializeToString(&header_binary);

  // Replicate FT.INTERNAL_UPDATE to replicas for AOF consistency
  ValkeyModule_Replicate(detached_ctx_.get(), "FT.INTERNAL_UPDATE", "cbb",
                         std::string(encoded_id).c_str(),
                         metadata_binary.data(), metadata_binary.size(),
                         header_binary.data(), header_binary.size());
}

}  // namespace valkey_search::coordinator
