/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_SCHEMA_MANAGER_H_
#define VALKEYSEARCH_SRC_SCHEMA_MANAGER_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "src/coordinator/coordinator.pb.h"
#include "src/index_schema.h"
#include "src/index_schema.pb.h"
#include "vmsdk/src/command_parser.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

namespace coordinator {
class ObjName;
}

constexpr absl::string_view kSchemaManagerMetadataTypeName{"vs_index_schema"};
constexpr absl::string_view kAliasMetadataTypeName{"vs_alias"};

// What an alias points at: the index and, with the coordinator, the version and
// fingerprint of that index's metadata entry the alias was made against. The
// alias is live only while the index exists with both; without the coordinator
// they are unused.
struct AliasTarget {
  std::string index_name;
  uint32_t index_version{0};
  uint64_t index_fingerprint{0};
  bool operator==(const AliasTarget &) const = default;
};

// What the ACL checks of an alias write were made against.
struct AliasAclView {
  std::optional<AliasTarget> owner;
  std::optional<uint32_t> target_version;
  std::optional<uint64_t> target_fingerprint;
  // The alias's stored target name, live or not, while an index of that name
  // exists: the index whose ACL the write checked (CheckStoredTargetAcl).
  std::optional<std::string> stored_target;
  bool operator==(const AliasAclView &) const = default;
};
using AliasMap = absl::flat_hash_map<std::string, AliasTarget>;

// Whether an alias write has anything to write.
enum class AliasWrite { kWrite, kNoop };

// Enum for attribute metrics
enum class AttributeType : std::uint8_t { ALL, TEXT, TAG, NUMERIC, VECTOR };

class SchemaManager {
 public:
  SchemaManager(ValkeyModuleCtx *ctx,
                absl::AnyInvocable<void()> server_events_subscriber_callback,
                vmsdk::ThreadPool *mutations_thread_pool,
                bool coordinator_enabled);
  ~SchemaManager() = default;
  SchemaManager(const SchemaManager &) = delete;
  SchemaManager &operator=(const SchemaManager &) = delete;

  absl::StatusOr<valkey_search::coordinator::IndexFingerprintVersion>
  CreateIndexSchema(ValkeyModuleCtx *ctx,
                    const data_model::IndexSchema &index_schema_proto)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::Status ImportIndexSchema(std::shared_ptr<IndexSchema> index_schema)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::Status RemoveIndexSchema(int db_num, absl::string_view name)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::StatusOr<std::shared_ptr<IndexSchema>> GetIndexSchema(
      int db_num, absl::string_view name) const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::flat_hash_set<std::string> GetIndexSchemasInDB(int db_num) const;
  // TODO Investigate storing aggregated counters to optimize stats
  // generation.
  uint64_t GetNumberOfIndexSchemas() const;
  uint64_t GetNumberOfAttributes() const;
  uint64_t GetNumberOfTextAttributes() const;
  uint64_t GetNumberOfTagAttributes() const;
  uint64_t GetNumberOfNumericAttributes() const;
  uint64_t GetNumberOfVectorAttributes() const;
  uint64_t GetAttributeCountByType(AttributeType type) const;
  uint64_t GetCorpusNumTextItems() const;

  uint64_t GetTotalIndexedDocuments() const;

  bool IsIndexingInProgress() const;
  IndexSchema::Stats::ResultCnt<uint64_t> AccumulateIndexSchemaResults(
      absl::AnyInvocable<const IndexSchema::Stats::ResultCnt<
          std::atomic<uint64_t>> &(const IndexSchema::Stats &) const>
          get_result_cnt_func) const;

  // An empty dbnum means every database was flushed.
  void OnFlushDBEnded(ValkeyModuleCtx *ctx, std::optional<int> dbnum);
  void OnSwapDB(ValkeyModuleSwapDbInfo *swap_db_info);

  void OnLoadingEnded(ValkeyModuleCtx *ctx)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  // Drops what a failed load left behind: the staged indexes of a replication
  // load, or the indexes a non-staged load added to the live set.
  void OnLoadingFailed(ValkeyModuleCtx *ctx)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  void OnReplicationLoadStart(ValkeyModuleCtx *ctx);

  void PerformBackfill(ValkeyModuleCtx *ctx, uint32_t batch_size)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  void OnFlushEndDBCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                            uint64_t subevent, void *data)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  void OnLoadingCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                         uint64_t subevent, void *data);

  void OnServerCronCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                            uint64_t subevent, void *data);
  // pthread_atfork prepare hook: applies every index's multi/exec queue so the
  // snapshot does not copy an index that is missing a small group (#1651).
  static void AtFork() ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  void OnShutdownCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                          uint64_t subevent, void *data)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  void PopulateFingerprintVersionFromMetadata(int db_num,
                                              absl::string_view name,
                                              uint64_t fingerprint,
                                              uint32_t version);

  static void InitInstance(std::unique_ptr<SchemaManager> instance);
  static SchemaManager &Instance();

  absl::Status LoadIndex(ValkeyModuleCtx *ctx,
                         std::unique_ptr<data_model::RDBSection> section,
                         SupplementalContentIter &&supplemental_iter);
  absl::Status SaveIndexes(ValkeyModuleCtx *ctx, SafeRDB *rdb, int when);
  static absl::StatusOr<uint64_t> ComputeFingerprint(
      const google::protobuf::Any &metadata);
  // Validates an index schema received from outside the module, from the
  // metadata manager or the RDB.
  static absl::Status ValidateIndexSchema(
      const data_model::IndexSchema &schema);
  static absl::Status ValidateMetadata(absl::string_view encoded_id,
                                       const google::protobuf::Any &metadata);
  static absl::Status ValidateAliasMetadata(
      absl::string_view encoded_id, const google::protobuf::Any &metadata);
  static absl::StatusOr<uint64_t> ComputeAliasFingerprint(
      const google::protobuf::Any &metadata);
  absl::StatusOr<vmsdk::ValkeyVersion> GetMinVersion() const;

  absl::Status ShowIndexSchemas(ValkeyModuleCtx *ctx,
                                vmsdk::ArgsIterator &itr) const;

  // Alias management. Add and Update are Check + Write. The commands call the
  // two halves themselves in a cluster, with the version gate between them.
  absl::Status CheckAddAlias(uint32_t db_num, absl::string_view alias,
                             absl::string_view index_name) const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::StatusOr<AliasWrite> CheckUpdateAlias(
      uint32_t db_num, absl::string_view alias,
      absl::string_view index_name) const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  // Writes the alias against the target's current version. Does not check.
  absl::Status WriteAlias(uint32_t db_num, absl::string_view alias,
                          absl::string_view index_name)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::Status AddAlias(uint32_t db_num, absl::string_view alias,
                        absl::string_view index_name)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  // Removes a live or dead alias.
  absl::Status RemoveAlias(uint32_t db_num, absl::string_view alias)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  absl::Status UpdateAlias(uint32_t db_num, absl::string_view alias,
                           absl::string_view index_name)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);
  // The live aliases and their indexes.
  std::vector<std::pair<std::string, std::string>> GetAllAliases(
      uint32_t db_num) const ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  // Returns the index a live `alias` points at, even when a real index shares
  // its name.
  std::optional<std::string> GetAliasOwner(uint32_t db_num,
                                           absl::string_view alias) const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  // Returns the index name a live or dead `alias` points at.
  std::optional<std::string> GetAliasIndexName(uint32_t db_num,
                                               absl::string_view alias) const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  AliasAclView GetAliasAclView(uint32_t db_num, absl::string_view alias,
                               absl::string_view index_name) const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  // Returns the sorted live alias names of `index_name` in `db_num`.
  std::vector<std::string> GetAliasesForIndex(
      uint32_t db_num, absl::string_view index_name) const
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  // Replaces the alias map with the vs_alias `entries`. MetadataManager calls
  // it once metadata loaded without callbacks (RDB, full sync) is in place,
  // and after a reconcile that failed once callbacks had run.
  void RebuildAliasesFromMetadata(
      const coordinator::GlobalMetadataEntryMap &entries)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

 private:
  absl::Status RemoveAll()
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);
  absl::AnyInvocable<void()> server_events_subscriber_callback_;
  bool is_subscribed_to_server_events_ = false;
  vmsdk::ThreadPool *mutations_thread_pool_;
  vmsdk::UniqueValkeyDetachedThreadSafeContext detached_ctx_;

  absl::Status OnMetadataCallback(const coordinator::ObjName &obj_name,
                                  const google::protobuf::Any *metadata,
                                  uint64_t fingerprint, uint32_t version)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  // With `stamp`, the schema gets that fingerprint and version before it is
  // published.
  absl::Status CreateIndexSchemaInternal(
      ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto,
      const coordinator::IndexFingerprintVersion *stamp = nullptr)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  absl::Status OnAliasMetadataCallback(const coordinator::ObjName &obj_name,
                                       const google::protobuf::Any *metadata,
                                       uint64_t fingerprint, uint32_t version)
      ABSL_LOCKS_EXCLUDED(db_to_index_schemas_mutex_);

  absl::StatusOr<std::shared_ptr<IndexSchema>> RemoveIndexSchemaInternal(
      int db_num, absl::string_view name)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  // An alias is live while its index exists, is stamped, and has the stored
  // version and fingerprint. Without the coordinator it only has to exist.
  bool IsAliasLiveInternal(uint32_t db_num, const AliasTarget &target) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  const AliasTarget *FindLiveAliasInternal(uint32_t db_num,
                                           absl::string_view alias) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  // Returns the sorted live alias names of `index_name` in `db_num`.
  std::vector<std::string> GetAliasesForIndexInternal(
      uint32_t db_num, absl::string_view index_name) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  // The aliases written into the index's proto: those of the standalone map,
  // none with the coordinator.
  std::vector<std::string> StoredAliasesInternal(
      uint32_t db_num, absl::string_view index_name) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  // Without the coordinator, drops every alias of `index_name`.
  void EraseAliasesForIndex(uint32_t db_num, absl::string_view index_name)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  void FlushDBIndexSchemas(ValkeyModuleCtx *ctx, int db_num, bool flush_all)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  void SubscribeToServerEventsIfNeeded();

  // GetIndexSchemasInDBInternal returns a set of strings representing the
  // names of the index schemas in the given DB. Note that the set of strings
  // is created through copying out the state at the time of the call. Due to
  // this copy - this should not be used in performance critical paths like
  // FT.SEARCH.
  absl::flat_hash_set<std::string> GetIndexSchemasInDBInternal(int db_num) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);

  mutable absl::Mutex db_to_index_schemas_mutex_;
  absl::flat_hash_map<
      uint32_t, absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>>
      db_to_index_schemas_ ABSL_GUARDED_BY(db_to_index_schemas_mutex_);

  // db_num → {alias → target}. Holds live and dead aliases: ALIASDEL needs the
  // dead ones.
  absl::flat_hash_map<uint32_t, AliasMap> db_to_aliases_
      ABSL_GUARDED_BY(db_to_index_schemas_mutex_);

  // Staged changes to index schemas, to be applied on loading ended.
  vmsdk::MainThreadAccessGuard<absl::flat_hash_map<
      uint32_t, absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>>>
      staged_db_to_index_schemas_;
  // Without the coordinator: aliases loaded from index protos during a
  // replication load, swapped into db_to_aliases_ on loading ended.
  vmsdk::MainThreadAccessGuard<absl::flat_hash_map<uint32_t, AliasMap>>
      staged_db_to_aliases_;
  absl::StatusOr<std::shared_ptr<IndexSchema>> LookupInternal(
      int db_num, absl::string_view name) const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(db_to_index_schemas_mutex_);
  vmsdk::MainThreadAccessGuard<bool> staging_indices_due_to_repl_load_ = false;
  // Marks the staged indexes as destructing, then drops them.
  void DiscardStagedIndexes();

  bool coordinator_enabled_;
};

}  // namespace valkey_search

#endif  // VALKEYSEARCH_SRC_SCHEMA_MANAGER_H_
