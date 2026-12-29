/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/schema_manager.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/algorithm/container.h"
#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/functional/any_invocable.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "google/protobuf/util/message_differencer.h"
#include "highwayhash/arch_specific.h"
#include "highwayhash/hh_types.h"
#include "highwayhash/highwayhash.h"
#include "src/commands/ft_create_parser.h"
#include "src/coordinator/metadata_manager.h"
#include "src/cursor.h"
#include "src/index_schema.h"
#include "src/index_schema.pb.h"
#include "src/indexes/numeric.h"
#include "src/indexes/tag.h"
#include "src/indexes/text.h"
#include "src/indexes/vector_base.h"
#include "src/indexes/vector_flat.h"
#include "src/indexes/vector_hnsw.h"
#include "src/metrics.h"
#include "src/rdb_section.pb.h"
#include "src/rdb_serialization.h"
#include "src/utils/proto_validation.h"
#include "src/valkey_search.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

constexpr absl::string_view kMaxIndexesConfig{"max-indexes"};
constexpr uint32_t kMaxIndexes{10000000};
constexpr uint32_t kMaxIndexesDefault{1000};

constexpr absl::string_view kIndexSchemaBackfillBatchSizeConfig(
    "backfill-batch-size");
constexpr uint32_t kIndexSchemaBackfillBatchSize{10240};

// Test-only: let ForceIndexMetadataWriteSkip index metadata writes through,
// then fail the next ForceIndexMetadataWriteFailCount of them.
CONTROLLED_SIZE_T(ForceIndexMetadataWriteSkip, 0);
CONTROLLED_SIZE_T(ForceIndexMetadataWriteFailCount, 0);

namespace options {

/// Register the "--max-indexes" flag. Controls the max number of indexes we can
/// have.
static auto max_indexes =
    vmsdk::config::NumberBuilder(kMaxIndexesConfig,   // name
                                 kMaxIndexesDefault,  // default size
                                 1,                   // min size
                                 kMaxIndexes)         // max size
        .WithValidationCallback(CHECK_RANGE(1, kMaxIndexes, kMaxIndexesConfig))
        .Build();

vmsdk::config::Number &GetMaxIndexes() {
  return dynamic_cast<vmsdk::config::Number &>(*max_indexes);
}

/// Register the "--backfill-batch-size" flag. Controls the max number of
/// indexes we can have.
static auto backfill_batch_size =
    vmsdk::config::NumberBuilder(kIndexSchemaBackfillBatchSizeConfig,
                                 kIndexSchemaBackfillBatchSize, 1,
                                 std::numeric_limits<int32_t>::max())
        .WithValidationCallback(
            CHECK_RANGE(1, std::numeric_limits<int32_t>::max(),
                        kIndexSchemaBackfillBatchSizeConfig))
        .Build();

vmsdk::config::Number &GetBackfillBatchSize() {
  return dynamic_cast<vmsdk::config::Number &>(*backfill_batch_size);
}

}  // namespace options

// Randomly generated 32 bit key for fingerprinting the metadata.
static constexpr highwayhash::HHKey kHashKey{
    0x9736bad976c904ea, 0x08f963a1a52eece9, 0x1ea3f3f773f3b510,
    0x9290a6b4e4db3d51};

static absl::NoDestructor<std::unique_ptr<SchemaManager>>
    schema_manager_instance;

SchemaManager &SchemaManager::Instance() { return **schema_manager_instance; }
void SchemaManager::InitInstance(std::unique_ptr<SchemaManager> instance) {
  *schema_manager_instance = std::move(instance);
}

SchemaManager::SchemaManager(
    ValkeyModuleCtx *ctx,
    absl::AnyInvocable<void()> server_events_subscriber_callback,
    vmsdk::ThreadPool *mutations_thread_pool, bool coordinator_enabled)
    : server_events_subscriber_callback_(
          std::move(server_events_subscriber_callback)),
      mutations_thread_pool_(mutations_thread_pool),
      detached_ctx_(vmsdk::MakeUniqueValkeyDetachedThreadSafeContext(ctx)),
      coordinator_enabled_(coordinator_enabled) {
  RegisterRDBCallback(
      data_model::RDB_SECTION_INDEX_SCHEMA,
      RDBSectionCallbacks{
          .load = [this](ValkeyModuleCtx *ctx,
                         std::unique_ptr<data_model::RDBSection> section,
                         SupplementalContentIter &&iter) -> absl::Status {
            return LoadIndex(ctx, std::move(section), std::move(iter));
          },

          .save = [this](ValkeyModuleCtx *ctx, SafeRDB *rdb, int when)
              -> absl::Status { return SaveIndexes(ctx, rdb, when); },

          .section_count = [this](ValkeyModuleCtx *ctx, int when) -> int {
            return this->GetNumberOfIndexSchemas();
          },
          .minimum_semantic_version =
              [this](ValkeyModuleCtx *ctx, int when) {
                return this->GetMinVersion();
              }});
  if (coordinator_enabled) {
    coordinator::MetadataManager::Instance().RegisterType(
        kSchemaManagerMetadataTypeName, ComputeFingerprint,
        [this](const coordinator::ObjName &obj_name,
               const google::protobuf::Any *metadata, uint64_t fingerprint,
               uint32_t version) -> absl::Status {
          return this->OnMetadataCallback(obj_name, metadata, fingerprint,
                                          version);
        },
        [this](auto) { return this->GetMinVersion(); }, ValidateMetadata);
  }
}

absl::Status GenerateIndexAlreadyExistsError(int db_num,
                                             absl::string_view name) {
  return absl::AlreadyExistsError(
      absl::StrFormat("Index %s in database %d already exists.", name, db_num));
}

absl::StatusOr<std::shared_ptr<IndexSchema>> SchemaManager::LookupInternal(
    int db_num, absl::string_view name) const {
  auto db_itr = db_to_index_schemas_.find(db_num);
  if (db_itr == db_to_index_schemas_.end()) {
    return absl::NotFoundError(absl::StrCat(
        "Index schema not found: ", vmsdk::config::RedactIfNeeded(name)));
  }
  auto name_itr = db_itr->second.find(name);
  if (name_itr == db_itr->second.end()) {
    return absl::NotFoundError(absl::StrCat(
        "Index schema not found: ", vmsdk::config::RedactIfNeeded(name)));
  }
  return name_itr->second;
}

void SchemaManager::SubscribeToServerEventsIfNeeded() {
  if (!is_subscribed_to_server_events_) {
    server_events_subscriber_callback_();
    is_subscribed_to_server_events_ = true;
  }
}

absl::Status SchemaManager::ImportIndexSchema(
    std::shared_ptr<IndexSchema> index_schema) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);

  int db_num = index_schema->GetDBNum();
  const std::string &name = index_schema->GetName();
  auto existing_entry = LookupInternal(db_num, name);
  if (existing_entry.ok()) {
    return GenerateIndexAlreadyExistsError(db_num, name);
  }

  db_to_index_schemas_[db_num][name] = std::move(index_schema);

  // We delay subscription to the server events until the first index schema
  // is added.
  SubscribeToServerEventsIfNeeded();
  return absl::OkStatus();
}

absl::Status SchemaManager::MutateIndexProtoInMetadata(
    uint32_t db_num, absl::string_view index_name,
    absl::FunctionRef<void(data_model::IndexSchema &)> mutate) {
  if (ForceIndexMetadataWriteFailCount.GetValue() > 0) {
    if (ForceIndexMetadataWriteSkip.GetValue() > 0) {
      ForceIndexMetadataWriteSkip.Decrement();
    } else {
      ForceIndexMetadataWriteFailCount.Decrement();
      return absl::InternalError("Forced index metadata write failure");
    }
  }
  auto entry_or = coordinator::MetadataManager::Instance().GetEntryContent(
      kSchemaManagerMetadataTypeName, coordinator::ObjName(db_num, index_name));
  if (!entry_or.ok()) {
    // Surface the raw status; callers decide how to treat NotFound.
    return entry_or.status();
  }

  data_model::IndexSchema schema_proto;
  if (!entry_or.value().UnpackTo(&schema_proto)) {
    return absl::InternalError("Unable to unpack index schema proto");
  }

  // Normalize defaults to match what ToProto() produces, so an alias-only edit
  // is not seen as a structural change by OnMetadataCallback.
  NormalizeIndexSchemaProtoDefaults(schema_proto);

  mutate(schema_proto);

  auto any_proto = std::make_unique<google::protobuf::Any>();
  any_proto->PackFrom(schema_proto);
  return coordinator::MetadataManager::Instance()
      .CreateEntry(kSchemaManagerMetadataTypeName,
                   coordinator::ObjName(db_num, index_name),
                   std::move(any_proto))
      .status();
}

namespace {

void ResolveAliasOwner(AliasClaims &claims) {
  uint64_t best_epoch = 0;
  claims.owner.clear();
  for (const auto &[index_name, epoch] : claims.epochs) {
    if (claims.owner.empty() || epoch > best_epoch ||
        (epoch == best_epoch && index_name > claims.owner)) {
      claims.owner = index_name;
      best_epoch = epoch;
    }
  }
}

void ClaimAlias(AliasMap &aliases, absl::string_view alias,
                absl::string_view index_name, uint64_t epoch) {
  auto &claims = aliases[alias];
  claims.epochs[index_name] = epoch;
  ResolveAliasOwner(claims);
}

uint64_t NextAliasEpoch(const AliasMap &aliases, absl::string_view alias) {
  uint64_t max_epoch = 0;
  auto it = aliases.find(alias);
  if (it != aliases.end()) {
    for (const auto &[_, epoch] : it->second.epochs) {
      max_epoch = std::max(max_epoch, epoch);
    }
  }
  return max_epoch + 1;
}

void RemoveAliasFromProto(data_model::IndexSchema &proto,
                          absl::string_view alias) {
  auto *aliases = proto.mutable_aliases();
  aliases->erase(
      std::remove_if(aliases->begin(), aliases->end(),
                     [&](const auto &entry) { return entry.name() == alias; }),
      aliases->end());
}

void SortAliasesInProto(data_model::IndexSchema &proto) {
  std::sort(proto.mutable_aliases()->begin(), proto.mutable_aliases()->end(),
            [](const auto &a, const auto &b) { return a.name() < b.name(); });
}

// Two prefix lists can match a common key iff some prefix of one is a prefix
// of the other. The empty prefix matches every key, so a list containing it
// intersects everything.
bool KeyPrefixesIntersect(const std::vector<std::string> &a,
                          const std::vector<std::string> &b) {
  for (const auto &pa : a) {
    for (const auto &pb : b) {
      if (absl::StartsWith(pa, pb) || absl::StartsWith(pb, pa)) {
        return true;
      }
    }
  }
  return false;
}

// IndexSchema normalizes an empty prefix list to a single empty prefix,
// meaning "every key". Apply the same rule when reading a proto that has not
// been turned into an IndexSchema yet, so both sides compare alike.
std::vector<std::string> NormalizedKeyPrefixes(
    const data_model::IndexSchema &proto) {
  std::vector<std::string> prefixes(proto.subscribed_key_prefixes().begin(),
                                    proto.subscribed_key_prefixes().end());
  if (prefixes.empty()) {
    prefixes.emplace_back("");
  }
  return prefixes;
}

// A HASH vector attribute is identified by the hash field name, and the bytes
// held in that field are interpreted according to the index's declared TYPE.
// Two indexes that read the same field as different types therefore disagree
// about what the very same bytes mean -- the 16 bits of a FLOAT16 element and
// of a BFLOAT16 element are unrelated values -- so at most one of them can be
// right. Reject the schema instead of letting both exist.
//
// Both directions are checked: the new schema against every existing schema
// whose key prefixes overlap, and the new schema against itself, since one
// FT.CREATE can name the same identifier twice under two aliases.
//
// Only HASH is checked: a JSON attribute is identified by a path into the
// document and is parsed from text per index, so two JSON indexes reading the
// same path at different types each convert independently.
absl::Status ValidateNoConflictingVectorFieldTypes(
    const data_model::IndexSchema &new_proto,
    const absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>
        &existing_schemas) {
  if (new_proto.attribute_data_type() !=
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH) {
    return absl::OkStatus();
  }

  absl::flat_hash_map<absl::string_view, data_model::VectorDataType>
      new_vector_fields;
  for (const auto &attribute : new_proto.attributes()) {
    if (!attribute.index().has_vector_index()) {
      continue;
    }
    const data_model::VectorDataType type =
        attribute.index().vector_index().vector_data_type();
    // Two aliases in one schema may name the same identifier. That reaches the
    // same impossible state as two indexes do, without a second index for the
    // loop below to compare against, so catch it while building the map rather
    // than letting the later write win.
    const auto [it, inserted] =
        new_vector_fields.emplace(attribute.identifier(), type);
    if (!inserted && it->second != type) {
      return absl::InvalidArgumentError(absl::StrCat(
          "Field `", attribute.identifier(), "` is declared as both ",
          indexes::LookupKeyByValue(*indexes::kVectorDataTypeByStr, it->second),
          " and ",
          indexes::LookupKeyByValue(*indexes::kVectorDataTypeByStr, type),
          " by this index. The same hash field cannot be indexed as two "
          "different vector data types, because the stored bytes can only be "
          "interpreted as one of them."));
    }
  }
  if (new_vector_fields.empty()) {
    return absl::OkStatus();
  }

  const std::vector<std::string> new_prefixes =
      NormalizedKeyPrefixes(new_proto);

  for (const auto &[existing_name, existing_schema] : existing_schemas) {
    if (existing_schema->GetAttributeDataType().ToProto() !=
        data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH) {
      continue;
    }
    if (!KeyPrefixesIntersect(new_prefixes,
                              existing_schema->GetKeyPrefixes())) {
      continue;
    }
    for (const auto &[_, existing_attribute] :
         existing_schema->GetAttributes()) {
      const auto *existing_vector = dynamic_cast<const indexes::VectorBase *>(
          existing_attribute.GetIndex().get());
      if (existing_vector == nullptr) {
        continue;
      }
      auto it = new_vector_fields.find(existing_attribute.GetIdentifier());
      if (it == new_vector_fields.end()) {
        continue;
      }
      const data_model::VectorDataType existing_type =
          existing_vector->GetVectorDataType();
      if (existing_type == it->second) {
        continue;
      }
      return absl::InvalidArgumentError(absl::StrCat(
          "Field `", existing_attribute.GetIdentifier(),
          "` is already indexed as ",
          indexes::LookupKeyByValue(*indexes::kVectorDataTypeByStr,
                                    existing_type),
          " by index `", existing_name,
          "`, whose key prefixes overlap this one. The same hash field cannot "
          "be indexed as two different vector data types, because the stored "
          "bytes can only be interpreted as one of them."));
    }
  }
  return absl::OkStatus();
}

}  // namespace

// static
void SchemaManager::NormalizeIndexSchemaProtoDefaults(
    data_model::IndexSchema &proto) {
  // Apply the same defaults that the IndexSchema constructor applies, so
  // that the stored proto matches what ToProto() will produce later. This
  // prevents MessageDifferencer from seeing spurious differences when
  // comparing a fetched proto against a live index's ToProto() output.
  if (proto.min_stem_size() == 0) {
    proto.set_min_stem_size(4);
  }
  if (!proto.has_score()) {
    proto.set_score(IndexSchema::kDefaultDocumentScore);
  }
  // Insert the default empty prefix when none are specified, matching the
  // IndexSchema constructor behavior.
  if (proto.subscribed_key_prefixes().empty()) {
    proto.add_subscribed_key_prefixes("");
  } else {
    // Drop any prefix that already starts with a prefix kept earlier, the
    // same rule the IndexSchema constructor applies, so the stored proto
    // matches the live index's deduped prefix list.
    std::vector<std::string> deduped;
    for (const auto &prefix : proto.subscribed_key_prefixes()) {
      if (!std::any_of(deduped.begin(), deduped.end(),
                       [&](const std::string &kept) {
                         return prefix.starts_with(kept);
                       })) {
        deduped.push_back(prefix);
      }
    }
    proto.mutable_subscribed_key_prefixes()->Clear();
    for (const auto &prefix : deduped) {
      proto.add_subscribed_key_prefixes(prefix);
    }
  }
  // Vector indexes derive `normalize` from the metric and ToProto() reports
  // it; FT.CREATE never sets it.
  for (auto &attribute : *proto.mutable_attributes()) {
    if (attribute.index().has_vector_index()) {
      auto *vector_index = attribute.mutable_index()->mutable_vector_index();
      vector_index->set_normalize(vector_index->distance_metric() ==
                                  data_model::DISTANCE_METRIC_COSINE);
    }
  }
  // Sort attributes by alias to match ToProto() output order.
  std::sort(proto.mutable_attributes()->begin(),
            proto.mutable_attributes()->end(),
            [](const data_model::Attribute &a, const data_model::Attribute &b) {
              return a.alias() < b.alias();
            });
}

absl::Status SchemaManager::CreateIndexSchemaInternal(
    ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto) {
  int db_num = static_cast<int>(index_schema_proto.db_num());
  const std::string &name = index_schema_proto.name();
  auto existing_entry = LookupInternal(db_num, name);
  if (existing_entry.ok()) {
    return GenerateIndexAlreadyExistsError(db_num, index_schema_proto.name());
  }

  // If the name collides with an existing alias in this db, log a warning:
  // GetIndexSchema resolves real indexes before aliases, so the alias becomes
  // unreachable until it is dropped or reassigned. This mirrors AddAlias,
  // which allows an alias to shadow a real index the same way with only a
  // warning, so both directions of the collision are handled consistently.
  {
    auto db_alias_it = db_to_aliases_.find(db_num);
    if (db_alias_it != db_to_aliases_.end() &&
        db_alias_it->second.contains(name)) {
      VMSDK_LOG(WARNING, detached_ctx_.get())
          << "Index '" << name
          << "' shadows an existing alias of the same name in db " << db_num
          << "; the alias is unreachable until dropped or reassigned";
    }
  }

  // Run unconditionally: the schema is also checked against itself, and a
  // self-conflicting schema can be the first index in the database, where
  // there is no map entry to find.
  static const absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>
      kNoExistingSchemas;
  auto db_entry = db_to_index_schemas_.find(db_num);
  VMSDK_RETURN_IF_ERROR(ValidateNoConflictingVectorFieldTypes(
      index_schema_proto, db_entry != db_to_index_schemas_.end()
                              ? db_entry->second
                              : kNoExistingSchemas));

  VMSDK_ASSIGN_OR_RETURN(
      auto index_schema,
      IndexSchema::Create(ctx, index_schema_proto, mutations_thread_pool_,
                          false, false));

  db_to_index_schemas_[db_num][name] = std::move(index_schema);

  // Populate forward alias map from the proto's aliases field.
  for (const auto &alias : index_schema_proto.aliases()) {
    ClaimAlias(db_to_aliases_[db_num], alias.name(), name, alias.epoch());
  }

  // We delay subscription to the server events until the first index schema
  // is added.
  SubscribeToServerEventsIfNeeded();

  return absl::OkStatus();
}

absl::StatusOr<coordinator::IndexFingerprintVersion>
SchemaManager::CreateIndexSchema(
    ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto) {
  const auto max_indexes = options::GetMaxIndexes().GetValue();

  VMSDK_RETURN_IF_ERROR(vmsdk::VerifyRange(
      SchemaManager::Instance().GetNumberOfIndexSchemas() + 1, std::nullopt,
      max_indexes))
      << "Maximum number of indexes reached (" << max_indexes
      << "). Cannot create additional indexes.";

  if (coordinator_enabled_) {
    // In coordinated mode, use the metadata_manager as the source of truth.
    // It will callback into us with the update.
    if (coordinator::MetadataManager::Instance()
            .GetEntryContent(kSchemaManagerMetadataTypeName,
                             coordinator::ObjName(index_schema_proto.db_num(),
                                                  index_schema_proto.name()))
            .ok()) {
      return GenerateIndexAlreadyExistsError(
          static_cast<int>(index_schema_proto.db_num()),
          index_schema_proto.name());
    }

    // Normalize defaults so the stored proto matches what ToProto() would
    // produce after the IndexSchema constructor applies its defaults. This
    // prevents OnMetadataCallback from treating alias-only changes as
    // structural changes due to proto round-trip mismatches.
    data_model::IndexSchema normalized_proto = index_schema_proto;
    NormalizeIndexSchemaProtoDefaults(normalized_proto);

    auto any_proto = std::make_unique<google::protobuf::Any>();
    any_proto->PackFrom(normalized_proto);
    return coordinator::MetadataManager::Instance().CreateEntry(
        kSchemaManagerMetadataTypeName,
        coordinator::ObjName(normalized_proto.db_num(),
                             normalized_proto.name()),
        std::move(any_proto));
  }

  // In non-coordinated mode, apply the update inline.
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  VMSDK_RETURN_IF_ERROR(CreateIndexSchemaInternal(ctx, index_schema_proto));
  // return dummy value in non-cluster mode
  coordinator::IndexFingerprintVersion index_fingerprint_version;
  index_fingerprint_version.set_fingerprint(0);
  index_fingerprint_version.set_version(0);
  return index_fingerprint_version;
}

absl::StatusOr<std::shared_ptr<IndexSchema>> SchemaManager::GetIndexSchema(
    int db_num, absl::string_view name) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto existing_entry = LookupInternal(db_num, name);
  if (existing_entry.ok()) {
    return existing_entry.value();
  }
  // Try alias resolution: check if name is an alias.
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it != db_to_aliases_.end()) {
    auto alias_it = db_alias_it->second.find(name);
    if (alias_it != db_alias_it->second.end()) {
      auto resolved = LookupInternal(db_num, alias_it->second.owner);
      if (resolved.ok()) {
        return resolved.value();
      }
    }
  }
  return GenerateIndexNotFoundError(db_num, name);
}

absl::StatusOr<std::shared_ptr<IndexSchema>>
SchemaManager::RemoveIndexSchemaInternal(int db_num, absl::string_view name) {
  auto existing_entry = LookupInternal(db_num, name);
  if (!existing_entry.ok()) {
    return GenerateIndexNotFoundError(db_num, name);
  }
  auto result = std::move(db_to_index_schemas_[db_num][name]);
  db_to_index_schemas_[db_num].erase(name);
  if (db_to_index_schemas_[db_num].empty()) {
    db_to_index_schemas_.erase(db_num);
  }
  // Clean up any aliases pointing to this index.
  EraseAliasesForIndex(db_num, name);
  // Mark the index schema as lame duck. Otherwise, if there is a large
  // backlog of mutations, they can keep the index schema alive and cause
  // unnecessary CPU and memory usage.
  result->MarkAsDestructing();
  // Cursors hold this index's saved query output, which is of no use once the
  // index is gone. This is the single choke point for every removal path
  // (FT.DROPINDEX, FLUSHDB, replica full sync, RDB load, metadata updates).
  if (CursorTable::HasInstance()) {
    CursorTable::Instance().EraseIndex(db_num, name);
  }
  return result;
}

LosingClaims SchemaManager::CollectLosingClaimsOfOwnedAliases(
    uint32_t db_num, absl::string_view index_name) const {
  LosingClaims losers_by_index;
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it == db_to_aliases_.end()) {
    return losers_by_index;
  }
  for (const auto &[alias, claims] : db_alias_it->second) {
    if (claims.owner != index_name) {
      continue;
    }
    uint64_t owner_epoch = claims.epochs.at(claims.owner);
    for (const auto &[claimant, _] : claims.epochs) {
      if (claimant != index_name) {
        losers_by_index[claimant].emplace_back(alias, owner_epoch);
      }
    }
  }
  return losers_by_index;
}

// Dropping an index deletes the aliases it owns. The issuer removes the losing
// claims it knows before the tombstone; every node strips the ones it knows
// when the tombstone arrives (see OnMetadataCallback). A claim with a higher
// epoch is a newer write and is kept.
absl::Status SchemaManager::DropLosingClaimsOfOwnedAliases(
    uint32_t db_num, absl::string_view index_name) {
  LosingClaims losers_by_index;
  {
    absl::MutexLock lock(&db_to_index_schemas_mutex_);
    losers_by_index = CollectLosingClaimsOfOwnedAliases(db_num, index_name);
  }
  return StripLosingClaims(db_num, losers_by_index);
}

absl::Status SchemaManager::StripLosingClaims(
    uint32_t db_num, const LosingClaims &losers_by_index) {
  for (const auto &[claimant, claimant_aliases] : losers_by_index) {
    const auto &aliases = claimant_aliases;
    auto status = MutateIndexProtoInMetadata(
        db_num, claimant, [&](data_model::IndexSchema &proto) {
          auto *entries = proto.mutable_aliases();
          entries->erase(
              std::remove_if(entries->begin(), entries->end(),
                             [&](const auto &entry) {
                               return absl::c_any_of(
                                   aliases, [&](const auto &loser) {
                                     return entry.name() == loser.first &&
                                            entry.epoch() <= loser.second;
                                   });
                             }),
              entries->end());
        });
    if (!status.ok() && !absl::IsNotFound(status)) {
      return status;
    }
  }
  return absl::OkStatus();
}

absl::Status SchemaManager::RemoveIndexSchema(int db_num,
                                              const absl::string_view name) {
  if (coordinator_enabled_) {
    VMSDK_RETURN_IF_ERROR(DropLosingClaimsOfOwnedAliases(db_num, name));
    // In coordinated mode, use the metadata_manager as the source of truth.
    // It will callback into us with the update.
    auto status = coordinator::MetadataManager::Instance().DeleteEntry(
        kSchemaManagerMetadataTypeName, coordinator::ObjName(db_num, name));
    if (status.ok()) {
      return status;
    } else if (absl::IsNotFound(status)) {
      return GenerateIndexNotFoundError(db_num, name);
    } else {
      return absl::InternalError(status.message());
    }
  }

  // In non-coordinated mode, apply the update inline.
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto old_schema = RemoveIndexSchemaInternal(db_num, name);
  if (!old_schema.ok()) {
    return old_schema.status();
  }
  ValkeySearch::Instance().ScheduleUtilityTask(
      [s = std::move(old_schema.value())]() mutable { s.reset(); });
  return absl::OkStatus();
}

absl::flat_hash_set<std::string> SchemaManager::GetIndexSchemasInDBInternal(
    int db_num) const {
  // Copy out the state at the time of the call. Due to the copy - this
  // should not be used in performance critical paths like FT.SEARCH.
  absl::flat_hash_set<std::string> names;
  auto db_itr = db_to_index_schemas_.find(db_num);
  if (db_itr == db_to_index_schemas_.end()) {
    return names;
  }
  for (const auto &[name, entry] : db_itr->second) {
    names.insert(name);
  }
  return names;
}

absl::flat_hash_set<std::string> SchemaManager::GetIndexSchemasInDB(
    int db_num) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  return GetIndexSchemasInDBInternal(db_num);
}

namespace {

using proto_validation::Invalid;

// IndexSchema saves an index with no prefixes (PREFIX 0, or no PREFIX) as one
// empty prefix. It matches every key, so it carries no hash tag.
absl::Status VerifySavedPrefix(
    absl::string_view prefix, std::optional<absl::string_view> index_hash_tag) {
  return prefix.empty() ? absl::OkStatus()
                        : VerifyPrefixHashTag(prefix, index_hash_tag);
}

absl::Status ValidateVectorIndex(const data_model::Attribute &attribute) {
  VMSDK_RETURN_IF_ERROR(indexes::VectorBase::ValidateProto(attribute));
  const auto &vector = attribute.index().vector_index();
  // The algorithm checks do not depend on the element type; any T will do.
  switch (vector.algorithm_case()) {
    case data_model::VectorIndex::kHnswAlgorithm:
      return indexes::VectorHNSW<float>::ValidateProto(vector.hnsw_algorithm());
    case data_model::VectorIndex::kFlatAlgorithm:
      return indexes::VectorFlat<float>::ValidateProto(vector.flat_algorithm());
    default:
      return Invalid({vector, "algorithm"}, "not set");
  }
}

absl::Status ValidateAttribute(const data_model::Attribute &attribute) {
  const auto &index = attribute.index();
  switch (index.index_type_case()) {
    case data_model::Index::kVectorIndex:
      return ValidateVectorIndex(attribute);
    case data_model::Index::kNumericIndex:
      return indexes::Numeric::ValidateProto(attribute);
    case data_model::Index::kTagIndex:
      return indexes::Tag::ValidateProto(attribute);
    case data_model::Index::kTextIndex:
      return indexes::Text::ValidateProto(attribute);
    default:
      return Invalid({index, "index_type"}, "not set");
  }
}

}  // namespace

absl::Status SchemaManager::ValidateIndexSchema(
    const data_model::IndexSchema &schema) {
  if (options::GetSkipIndexSchemaValidation().GetValue()) {
    VMSDK_LOG(WARNING, nullptr)
        << "Index schema validation bypassed by skip-index-schema-validation";
    return absl::OkStatus();
  }
  const auto text_count = absl::c_count_if(
      schema.attributes(),
      [](const auto &attribute) { return attribute.index().has_text_index(); });
  // Indexes without TEXT attributes from before 1.2 leave the text settings
  // unset; every version that supports TEXT sets them.
  const bool has_text = text_count > 0;

  PROTOBUF_VALIDATE_FIELD(ValidateWith, schema, name, VerifyNameLength,
                          "An index name");
  PROTOBUF_VALIDATE_FIELD(ValidateCount, schema, subscribed_key_prefixes, 0,
                          options::GetMaxPrefixes().GetValue());
  PROTOBUF_VALIDATE_FIELD(ValidateEach, schema, subscribed_key_prefixes,
                          VerifySavedPrefix,
                          vmsdk::ParseHashTag(schema.name()));
  PROTOBUF_VALIDATE_FIELD(ValidateEnum, schema, attribute_data_type);
  PROTOBUF_VALIDATE_FIELD(ValidateEnum, schema, language, !has_text);
  if (schema.has_score()) {
    PROTOBUF_VALIDATE_FIELD(ValidateRange, schema, score, 0.0f, 1.0f);
  }
  PROTOBUF_VALIDATE_FIELD(ValidateCount, schema, attributes, 1,
                          options::GetEffectiveMaxAttributes());
  PROTOBUF_VALIDATE_FIELD(ValidateUnique, schema, attributes,
                          &data_model::Attribute::alias, "alias");
  for (const auto &attribute : schema.attributes()) {
    // Name lengths are checked the same way for every index type.
    PROTOBUF_VALIDATE_FIELD(ValidateWith, attribute, identifier,
                            VerifyNameLength, "An identifier");
    PROTOBUF_VALIDATE_FIELD(ValidateWith, attribute, alias, VerifyNameLength,
                            "An attribute name");
    VMSDK_RETURN_IF_ERROR(ValidateAttribute(attribute));
  }
  if (text_count > kMaxTextFieldsCount) {
    return Invalid({schema, "attributes"}, "too many TEXT attributes");
  }
  if (has_text) {
    PROTOBUF_VALIDATE_FIELD(ValidateWith, schema, punctuation,
                            VerifyPunctuation);
    PROTOBUF_VALIDATE_FIELD(ValidateRange, schema, min_stem_size, 1,
                            std::numeric_limits<uint32_t>::max());
  }
  if (schema.has_query_timeout_ms()) {
    PROTOBUF_VALIDATE_FIELD(ValidateRange, schema, query_timeout_ms,
                            kMinTimeoutMs, kMaxTimeoutMs);
  }
  return absl::OkStatus();
}

absl::Status SchemaManager::ValidateMetadata(
    absl::string_view encoded_id, const google::protobuf::Any &metadata) {
  data_model::IndexSchema schema;
  if (!metadata.UnpackTo(&schema)) {
    return Invalid({schema, ""}, "unable to unpack");
  }
  // Compare against the id this schema would be stored under, not the decoded
  // id: decoding is ambiguous for db-0 names that start with a {<digits>} tag.
  if (coordinator::ObjName(schema.db_num(), schema.name()).Encode() !=
      encoded_id) {
    return Invalid({schema, ""}, "name and db_num do not match the entry id");
  }
  return ValidateIndexSchema(schema);
}

absl::StatusOr<uint64_t> SchemaManager::ComputeFingerprint(
    const google::protobuf::Any &metadata) {
  auto unpacked = std::make_unique<data_model::IndexSchema>();
  if (!metadata.UnpackTo(unpacked.get())) {
    return absl::InternalError(
        "Unable to unpack metadata for index schema fingerprint "
        "calculation");
  }

  // Note that serialization is non-deterministic.
  // https://protobuf.dev/programming-guides/serialization-not-canonical/
  // However, it should be good enough for us assuming the same version of
  // the module is deployed fleet wide. When different versions are
  // deployed, metadata with the latest encoding version is guaranteed to be
  // prioritized by the metadata manager

  std::string serialized_entry;
  if (!unpacked->SerializeToString(&serialized_entry)) {
    return absl::InternalError(
        "Unable to serialize metadata for index schema fingerprint "
        "calculation");
  }
  uint64_t entry_fingerprint;
  highwayhash::HHStateT<HH_TARGET> state(kHashKey);
  highwayhash::HighwayHashT(&state, serialized_entry.data(),
                            serialized_entry.size(), &entry_fingerprint);
  return entry_fingerprint;
}

// O(n) scan over aliases in this db. Acceptable: alias counts are single-digit
// per index, and this only runs on index removal or alias-only changes.
void SchemaManager::EraseAliasesForIndex(uint32_t db_num,
                                         absl::string_view index_name) {
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it == db_to_aliases_.end()) {
    return;
  }
  auto &alias_map = db_alias_it->second;
  for (auto it = alias_map.begin(); it != alias_map.end();) {
    auto current = it++;
    auto &claims = current->second;
    if (claims.epochs.erase(index_name) == 0) {
      continue;
    }
    if (claims.epochs.empty()) {
      alias_map.erase(current);
    } else {
      ResolveAliasOwner(claims);
    }
  }
  if (alias_map.empty()) {
    db_to_aliases_.erase(db_alias_it);
  }
}

std::vector<std::string> SchemaManager::GetAliasesForIndexInternal(
    uint32_t db_num, absl::string_view index_name) const {
  std::vector<std::string> aliases;
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it == db_to_aliases_.end()) {
    return aliases;
  }
  for (const auto &[alias, claims] : db_alias_it->second) {
    if (claims.owner == index_name) {
      aliases.push_back(alias);
    }
  }
  std::sort(aliases.begin(), aliases.end());
  return aliases;
}

std::vector<data_model::IndexSchema::Alias>
SchemaManager::GetAliasClaimsForIndexInternal(
    uint32_t db_num, absl::string_view index_name) const {
  std::vector<data_model::IndexSchema::Alias> aliases;
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it == db_to_aliases_.end()) {
    return aliases;
  }
  for (const auto &[alias, claims] : db_alias_it->second) {
    auto claim = claims.epochs.find(index_name);
    if (claim != claims.epochs.end()) {
      auto &entry = aliases.emplace_back();
      entry.set_name(alias);
      entry.set_epoch(claim->second);
    }
  }
  return aliases;
}

void SchemaManager::RebuildAliasMapsForIndex(
    uint32_t db_num, absl::string_view index_name,
    const data_model::IndexSchema &proto) {
  EraseAliasesForIndex(db_num, index_name);
  if (proto.aliases().empty()) {
    return;
  }
  auto &alias_map = db_to_aliases_[db_num];
  for (const auto &alias : proto.aliases()) {
    ClaimAlias(alias_map, alias.name(), index_name, alias.epoch());
    const auto &claims = alias_map[alias.name()];
    if (claims.epochs.size() > 1) {
      VMSDK_LOG(NOTICE, detached_ctx_.get())
          << "Alias '" << alias.name() << "' is claimed by "
          << claims.epochs.size() << " indexes in db " << db_num
          << "; resolving to '" << claims.owner << "'";
    }
  }
}

absl::Status SchemaManager::OnMetadataCallback(
    const coordinator::ObjName &obj_name, const google::protobuf::Any *metadata,
    uint64_t fingerprint, uint32_t version) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);

  // Tombstone: remove everything.
  if (metadata == nullptr) {
    // The aliases the dropped index owned are deleted, not handed to a losing
    // claim. The issuer may not have seen every losing claim, so each primary
    // strips the ones it knows; the write runs after this callback returns.
    auto losers = CollectLosingClaimsOfOwnedAliases(obj_name.GetDbNum(),
                                                    obj_name.GetName());
    auto db_alias_it = db_to_aliases_.find(obj_name.GetDbNum());
    if (db_alias_it != db_to_aliases_.end()) {
      absl::erase_if(db_alias_it->second, [&](const auto &entry) {
        return entry.second.owner == obj_name.GetName();
      });
      if (db_alias_it->second.empty()) {
        db_to_aliases_.erase(db_alias_it);
      }
    }
    if (!losers.empty() && !vmsdk::IsReplica(detached_ctx_.get())) {
      vmsdk::RunByMain(
          [db_num = obj_name.GetDbNum(), losers = std::move(losers)]() {
            auto status =
                SchemaManager::Instance().StripLosingClaims(db_num, losers);
            if (!status.ok()) {
              VMSDK_LOG(WARNING, nullptr)
                  << "Failed to strip alias claims of a dropped index: "
                  << status.message();
            }
          },
          /*force_async=*/true);
    }
    auto status =
        RemoveIndexSchemaInternal(obj_name.GetDbNum(), obj_name.GetName());
    if (!status.ok() && !absl::IsNotFound(status.status())) {
      return status.status();
    }
    if (status.ok()) {
      ValkeySearch::Instance().ScheduleUtilityTask(
          [s = std::move(status.value())]() mutable { s.reset(); });
    }
    return absl::OkStatus();
  }

  auto proposed_schema = std::make_unique<data_model::IndexSchema>();
  if (!metadata->UnpackTo(proposed_schema.get())) {
    return absl::InternalError(
        absl::StrCat("Unable to unpack metadata for index schema ", obj_name));
  }

  auto existing = LookupInternal(obj_name.GetDbNum(), obj_name.GetName());
  if (existing.ok()) {
    // Compare ignoring aliases and stats fields.
    google::protobuf::util::MessageDifferencer differ;
    const auto *descriptor = data_model::IndexSchema::descriptor();
    differ.IgnoreField(descriptor->FindFieldByName("aliases"));
    differ.IgnoreField(descriptor->FindFieldByName("stats"));
    // Indexes loaded from older RDB files carry their grown capacity.
    differ.IgnoreField(
        data_model::VectorIndex::descriptor()->FindFieldByName("initial_cap"));
    differ.TreatAsSet(descriptor->FindFieldByName("attributes"));

    auto existing_proto = existing.value()->ToProto();
    if (differ.Compare(*existing_proto, *proposed_schema)) {
      // Alias-only change: rebuild the Forward_Alias_Map (the single source of
      // truth) and bump fingerprint/version. IndexSchema stores no aliases.
      RebuildAliasMapsForIndex(obj_name.GetDbNum(), obj_name.GetName(),
                               *proposed_schema);
      existing.value()->SetFingerprint(fingerprint);
      existing.value()->SetVersion(version);
      return absl::OkStatus();
    }

    // Structural change: full teardown + rebuild.
    auto old_schema =
        RemoveIndexSchemaInternal(obj_name.GetDbNum(), obj_name.GetName());
    if (!old_schema.ok() && !absl::IsNotFound(old_schema.status())) {
      return old_schema.status();
    }
    if (old_schema.ok()) {
      ValkeySearch::Instance().ScheduleUtilityTask(
          [s = std::move(old_schema.value())]() mutable { s.reset(); });
    }
  }

  // First creation or structural change: create fresh.
  VMSDK_RETURN_IF_ERROR(
      CreateIndexSchemaInternal(detached_ctx_.get(), *proposed_schema));

  auto created_schema =
      LookupInternal(obj_name.GetDbNum(), obj_name.GetName()).value();
  CHECK(created_schema != nullptr);
  created_schema->SetFingerprint(fingerprint);
  created_schema->SetVersion(version);

  return absl::OkStatus();
}

uint64_t SchemaManager::GetNumberOfIndexSchemas() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto num_schemas = 0;
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    num_schemas += schema_map.size();
  }
  return num_schemas;
}

uint64_t SchemaManager::GetNumberOfAttributes() const {
  return GetAttributeCountByType(AttributeType::ALL);
}

uint64_t SchemaManager::GetAttributeCountByType(AttributeType type) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  uint64_t count = 0;
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      switch (type) {
        case AttributeType::ALL:
          count += schema->GetAttributeCount();
          break;
        case AttributeType::TEXT:
          count += schema->GetTextAttributeCount();
          break;
        case AttributeType::TAG:
          count += schema->GetTagAttributeCount();
          break;
        case AttributeType::NUMERIC:
          count += schema->GetNumericAttributeCount();
          break;
        case AttributeType::VECTOR:
          count += schema->GetVectorAttributeCount();
          break;
      }
    }
  }
  return count;
}

uint64_t SchemaManager::GetNumberOfTextAttributes() const {
  return GetAttributeCountByType(AttributeType::TEXT);
}

uint64_t SchemaManager::GetNumberOfTagAttributes() const {
  return GetAttributeCountByType(AttributeType::TAG);
}

uint64_t SchemaManager::GetNumberOfNumericAttributes() const {
  return GetAttributeCountByType(AttributeType::NUMERIC);
}

uint64_t SchemaManager::GetNumberOfVectorAttributes() const {
  return GetAttributeCountByType(AttributeType::VECTOR);
}

uint64_t SchemaManager::GetCorpusNumTextItems() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  uint64_t count = 0;
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      count += schema->GetTextItemCount();
    }
  }
  return count;
}

uint64_t SchemaManager::GetTotalIndexedDocuments() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto num_hash_keys = 0;
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      num_hash_keys += schema->GetStats().document_cnt;
    }
  }
  return num_hash_keys;
}
bool SchemaManager::IsIndexingInProgress() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      if (schema->IsBackfillInProgress()) {
        return true;
      }
    }
  }
  return false;
}
IndexSchema::Stats::ResultCnt<uint64_t>
SchemaManager::AccumulateIndexSchemaResults(
    absl::AnyInvocable<const IndexSchema::Stats::ResultCnt<
        std::atomic<uint64_t>> &(const IndexSchema::Stats &) const>
        get_result_cnt_func) const {
  IndexSchema::Stats::ResultCnt<uint64_t> total_cnt;
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      auto &result_cnt = get_result_cnt_func(schema->GetStats());
      total_cnt.failure_cnt += result_cnt.failure_cnt;
      total_cnt.success_cnt += result_cnt.success_cnt;
      total_cnt.skipped_cnt += result_cnt.skipped_cnt;
    }
  }
  return total_cnt;
}

void SchemaManager::OnFlushDBEnded(ValkeyModuleCtx *ctx,
                                   std::optional<int> dbnum) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (dbnum.has_value()) {
    FlushDBIndexSchemas(ctx, *dbnum, /*flush_all=*/false);
    return;
  }
  // Snapshot the DB numbers: removing a DB's last index erases its map entry,
  // and the coordinated mode recreate inserts into it.
  std::vector<uint32_t> db_nums;
  db_nums.reserve(db_to_index_schemas_.size());
  for (const auto &[db_num, _] : db_to_index_schemas_) {
    db_nums.push_back(db_num);
  }
  for (auto db_num : db_nums) {
    FlushDBIndexSchemas(ctx, static_cast<int>(db_num), /*flush_all=*/true);
  }
}

void SchemaManager::FlushDBIndexSchemas(ValkeyModuleCtx *ctx, int db_num,
                                        bool flush_all) {
  if (!db_to_index_schemas_.contains(db_num)) {
    return;
  }
  const char *flush_cmd = flush_all ? "FLUSHALL" : "FLUSHDB";

  auto to_delete = GetIndexSchemasInDBInternal(db_num);
  VMSDK_LOG(NOTICE, ctx) << "Deleting index schema on " << flush_cmd
                         << " of DB " << db_num;
  absl::once_flag log_recreate_once;
  for (const auto &name : to_delete) {
    VMSDK_LOG(DEBUG, ctx) << "Deleting index schema "
                          << vmsdk::config::RedactIfNeeded(name) << " on "
                          << flush_cmd << " of DB " << db_num;
    auto old_schema = RemoveIndexSchemaInternal(db_num, name);
    if (!old_schema.ok()) {
      VMSDK_LOG(WARNING, ctx) << "Unable to delete index schema "
                              << vmsdk::config::RedactIfNeeded(name) << " on "
                              << flush_cmd << " of DB " << db_num;
      continue;
    }
    if (coordinator_enabled_) {
      // In coordinated mode - we recreate the indices, since they are a
      // cluster-level construct, not a node-level construct. To delete,
      // FT.DROPINDEX must be done explicitly.
      absl::call_once(log_recreate_once, [&]() {
        VMSDK_LOG(NOTICE, ctx) << "Recreating index schema on " << flush_cmd
                               << " of DB " << db_num;
      });
      VMSDK_LOG(DEBUG, ctx)
          << "Recreating index schema " << vmsdk::config::RedactIfNeeded(name)
          << " on " << flush_cmd << " of DB " << db_num;
      // Fetch the authoritative stored proto from MetadataManager (includes
      // aliases). We do NOT rely on ToProto() for alias data per requirement
      // 6.3.
      auto stored_proto_or =
          coordinator::MetadataManager::Instance().GetEntryContent(
              kSchemaManagerMetadataTypeName,
              coordinator::ObjName(db_num, name));
      if (!stored_proto_or.ok()) {
        if (absl::IsNotFound(stored_proto_or.status())) {
          // Entry genuinely absent — fall back to ToProto().
          auto to_add = old_schema.value()->ToProto();
          auto add_status = CreateIndexSchemaInternal(ctx, *to_add);
          if (!add_status.ok()) {
            VMSDK_LOG(WARNING, ctx)
                << "Unable to recreate index schema "
                << vmsdk::config::RedactIfNeeded(name) << " on " << flush_cmd
                << " of DB " << db_num;
          }
        } else {
          VMSDK_LOG(WARNING, ctx) << "MetadataManager lookup failed for "
                                  << vmsdk::config::RedactIfNeeded(name)
                                  << " on " << flush_cmd << " of DB " << db_num
                                  << ": " << stored_proto_or.status().message();
        }
        continue;
      }
      data_model::IndexSchema stored_schema;
      if (!stored_proto_or.value().UnpackTo(&stored_schema)) {
        VMSDK_LOG(WARNING, ctx) << "Unable to unpack stored proto for "
                                << vmsdk::config::RedactIfNeeded(name) << " on "
                                << flush_cmd << " of DB " << db_num;
        continue;
      }
      auto add_status = CreateIndexSchemaInternal(ctx, stored_schema);
      if (!add_status.ok()) {
        VMSDK_LOG(WARNING, ctx) << "Unable to recreate index schema "
                                << vmsdk::config::RedactIfNeeded(name) << " on "
                                << flush_cmd << " of DB " << db_num;
      }
    }
    // Move expensive destruction (radix trees, posting lists, per-key indexes)
    // off the main thread. MarkAsDestructing() was already called in
    // RemoveIndexSchemaInternal.
    ValkeySearch::Instance().ScheduleUtilityTask(
        [s = std::move(old_schema.value())]() mutable { s.reset(); });
  }
}

void SchemaManager::OnSwapDB(ValkeyModuleSwapDbInfo *swap_db_info) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (swap_db_info->dbnum_first == swap_db_info->dbnum_second) {
    for (auto &schema : db_to_index_schemas_[swap_db_info->dbnum_first]) {
      schema.second->OnSwapDB(swap_db_info);
    }
    return;
  }
  db_to_index_schemas_.insert(
      {swap_db_info->dbnum_first,
       absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>()});
  db_to_index_schemas_.insert(
      {swap_db_info->dbnum_second,
       absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>()});
  std::swap(db_to_index_schemas_[swap_db_info->dbnum_first],
            db_to_index_schemas_[swap_db_info->dbnum_second]);
  // Cursors follow their index schema to its new database.
  if (CursorTable::HasInstance()) {
    CursorTable::Instance().SwapDb(swap_db_info->dbnum_first,
                                   swap_db_info->dbnum_second);
  }
  // Swap the forward alias map between the two databases.
  db_to_aliases_.insert({static_cast<uint32_t>(swap_db_info->dbnum_first), {}});
  db_to_aliases_.insert(
      {static_cast<uint32_t>(swap_db_info->dbnum_second), {}});
  std::swap(db_to_aliases_[swap_db_info->dbnum_first],
            db_to_aliases_[swap_db_info->dbnum_second]);
  for (auto &schema : db_to_index_schemas_[swap_db_info->dbnum_first]) {
    schema.second->OnSwapDB(swap_db_info);
  }
  for (auto &schema : db_to_index_schemas_[swap_db_info->dbnum_second]) {
    schema.second->OnSwapDB(swap_db_info);
  }
}

void SchemaManager::OnReplicationLoadStart(ValkeyModuleCtx *ctx) {
  // Only in replication do we stage the changes first, before applying
  // them.
  //
  // Note that we do staging for all replication - even if it isn't diskless. It
  // is effectively the same performance since for disk-based sync, we will
  // first have flushed the DB, so there should be no additional memory
  // pressure, and the final swap from the staging schema set to the live schema
  // set is very cheap.
  VMSDK_LOG(NOTICE, ctx) << "Staging indices during RDB load due to "
                            "replication, will apply on loading finished";
  DiscardStagedIndexes();
  staging_indices_due_to_repl_load_ = true;
}

void SchemaManager::DiscardStagedIndexes() {
  // Mark each index on the main thread first: a mutation worker may hold the
  // last reference, and the destructor cannot do this off the main thread.
  for (const auto &[db_num, inner_map] : staged_db_to_index_schemas_.Get()) {
    for (const auto &[name, schema] : inner_map) {
      schema->MarkAsDestructing();
    }
  }
  staged_db_to_index_schemas_ = absl::flat_hash_map<
      uint32_t,
      absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>>();
}

void SchemaManager::OnLoadingFailed(ValkeyModuleCtx *ctx) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (staging_indices_due_to_repl_load_.Get()) {
    // The live indexes still match the data the server kept.
    VMSDK_LOG(WARNING, ctx) << "RDB loading failed, discarding staged indices";
    DiscardStagedIndexes();
    staging_indices_due_to_repl_load_ = false;
    return;
  }
  if (coordinator_enabled_) {
    // The loaded indexes are already in the cluster metadata, which owns the
    // index definitions; removing them here would leave the two out of step.
    VMSDK_LOG(WARNING, ctx) << "RDB loading failed, keeping the indices it "
                               "loaded because they are in the metadata";
    return;
  }
  // Without staging, the indexes loaded before the failure are live.
  VMSDK_LOG(WARNING, ctx)
      << "RDB loading failed, removing the indices it loaded";
  auto status = RemoveAll();
  if (!status.ok()) {
    VMSDK_LOG(WARNING, ctx) << "Failed to remove indices after failed RDB "
                               "loading: "
                            << status.message();
  }
}

void SchemaManager::OnLoadingEnded(ValkeyModuleCtx *ctx) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (staging_indices_due_to_repl_load_.Get()) {
    // Perform swap of staged schemas to main schemas. Note that no merge
    // occurs here, since for RDB load we are guaranteed that the new state
    // is not applied incrementally.
    VMSDK_LOG(NOTICE, ctx)
        << "Applying staged indices at the end of RDB loading";
    auto status = RemoveAll();
    if (!status.ok()) {
      VMSDK_LOG(WARNING, ctx) << "Failed to remove contents of existing "
                                 "schemas on loading end.";
    }
    db_to_index_schemas_ = staged_db_to_index_schemas_.Get();
    staged_db_to_index_schemas_ = absl::flat_hash_map<
        uint32_t,
        absl::flat_hash_map<std::string, std::shared_ptr<IndexSchema>>>();
    staging_indices_due_to_repl_load_ = false;

    // Swap in the aliases staged alongside the schemas (single source of
    // truth); IndexSchema itself carries none.
    db_to_aliases_ = staged_db_to_aliases_.Get();
    staged_db_to_aliases_ = absl::flat_hash_map<uint32_t, AliasMap>();
  }

  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : inner_map) {
      schema->OnLoadingEnded(ctx);
    }
  }
}

void SchemaManager::PerformBackfill(ValkeyModuleCtx *ctx, uint32_t batch_size) {
  // TODO: Address fairness of index backfill/mutation
  // processing.
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  uint32_t remaining_count = batch_size;
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : inner_map) {
      remaining_count -= schema->PerformBackfill(ctx, remaining_count);
    }
  }
}

absl::Status SchemaManager::SaveIndexes(ValkeyModuleCtx *ctx, SafeRDB *rdb,
                                        int when) {
  if (when == VALKEYMODULE_AUX_BEFORE_RDB) {
    return absl::OkStatus();
  }
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (db_to_index_schemas_.empty()) {
    // Auxsave2 will ensure nothing is written to the aux section if we
    // write nothing.
    ValkeyModule_Log(ctx, VALKEYMODULE_LOGLEVEL_NOTICE,
                     "Skipping aux metadata for SchemaManager since there "
                     "is no content");
    return absl::OkStatus();
  }

  ValkeyModule_Log(ctx, VALKEYMODULE_LOGLEVEL_NOTICE,
                   "Saving aux metadata for SchemaManager to aux RDB");
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : inner_map) {
      VMSDK_RETURN_IF_ERROR(
          schema->RDBSave(rdb, GetAliasClaimsForIndexInternal(db_num, name)));
    }
  }
  return absl::OkStatus();
}

absl::Status SchemaManager::RemoveAll() {
  std::vector<std::pair<int, std::string>> to_delete;
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    for (const auto &[name, _] : inner_map) {
      to_delete.push_back(std::make_pair(db_num, name));
    }
  }
  for (const auto &[db_num, name] : to_delete) {
    auto status = RemoveIndexSchemaInternal(db_num, name);
    if (!status.ok()) {
      return status.status();
    }
  }
  return absl::OkStatus();
}

absl::Status SchemaManager::LoadIndex(
    ValkeyModuleCtx *ctx, std::unique_ptr<data_model::RDBSection> section,
    SupplementalContentIter &&supplemental_iter) {
  // If not subscribed, we need to subscribe now so that we can get the loading
  // ended callback.
  SubscribeToServerEventsIfNeeded();

  if (section->type() != data_model::RDB_SECTION_INDEX_SCHEMA) {
    return absl::InternalError(
        "Unexpected RDB section type passed to SchemaManager");
  }

  // Load the index schema into memory. Capture aliases from the proto before
  // it is consumed by LoadFromRDB — IndexSchema does not store aliases, so the
  // Forward_Alias_Map (the single source of truth) must be repopulated here.
  auto index_schema_pb = std::unique_ptr<data_model::IndexSchema>(
      section->release_index_schema_contents());
  // For the messages below: the schema is moved into LoadFromRDB.
  const auto failed_to_load =
      absl::StrCat("Failed to load index schema ",
                   vmsdk::config::RedactIfNeeded(index_schema_pb->name()),
                   " in DB ", index_schema_pb->db_num(), " from RDB!");
  VMSDK_RETURN_IF_ERROR(ValidateIndexSchema(*index_schema_pb))
      << failed_to_load;
  std::vector<data_model::IndexSchema::Alias> loaded_aliases(
      index_schema_pb->aliases().begin(), index_schema_pb->aliases().end());
  VMSDK_ASSIGN_OR_RETURN(auto index_schema,
                         IndexSchema::LoadFromRDB(ctx, mutations_thread_pool_,
                                                  std::move(index_schema_pb),
                                                  std::move(supplemental_iter)),
                         _ << failed_to_load);
  int db_num = index_schema->GetDBNum();
  const std::string &name = index_schema->GetName();

  // In diskless load scenarios, we stage the index to allow serving from
  // the existing index schemas. The loading ended callback will swap these
  // atomically.
  if (staging_indices_due_to_repl_load_.Get()) {
    VMSDK_LOG(NOTICE, ctx) << "Staging index from RDB: "
                           << vmsdk::config::RedactIfNeeded(name) << " (in db "
                           << db_num << ")";
    staged_db_to_index_schemas_.Get()[db_num][name] = std::move(index_schema);
    // Stage aliases too; swapped into db_to_aliases_ on loading ended.
    for (const auto &alias : loaded_aliases) {
      ClaimAlias(staged_db_to_aliases_.Get()[db_num], alias.name(), name,
                 alias.epoch());
    }

    // Increment completed index counter for restore progress tracking
    Metrics::GetStats().rdb_restore_completed_indexes++;

    return absl::OkStatus();
  }

  // If not staging, we first attempt to remove any existing indices, in
  // case we are loading on top of an existing index schema set. This
  // happens for example when a module triggers RDB load on a running
  // server. In this case, we may have existing indices when we load the DB.
  VMSDK_LOG(NOTICE, detached_ctx_.get())
      << "Loading index from RDB: " << vmsdk::config::RedactIfNeeded(name)
      << " (in db " << db_num << ")";
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto remove_existing_status = RemoveIndexSchemaInternal(db_num, name);
  if (remove_existing_status.ok()) {
    ValkeyModule_Log(detached_ctx_.get(), VALKEYMODULE_LOGLEVEL_NOTICE,
                     "Deleted existing index from RDB for: %s (in db %d)",
                     vmsdk::config::RedactIfNeeded(name).data(), db_num);
  } else if (!absl::IsNotFound(remove_existing_status.status())) {
    ValkeyModule_Log(detached_ctx_.get(), VALKEYMODULE_LOGLEVEL_WARNING,
                     "Failed to delete existing index from RDB for: %s (in db "
                     "%d)",
                     vmsdk::config::RedactIfNeeded(name).data(), db_num);
  }

  db_to_index_schemas_[db_num][name] = std::move(index_schema);

  // Populate forward alias map from the aliases captured off the loaded proto.
  for (const auto &alias : loaded_aliases) {
    ClaimAlias(db_to_aliases_[db_num], alias.name(), name, alias.epoch());
  }

  // Increment completed index counter for restore progress tracking
  Metrics::GetStats().rdb_restore_completed_indexes++;

  return absl::OkStatus();
}

void SchemaManager::OnFlushEndDBCallback(ValkeyModuleCtx *ctx,
                                         [[maybe_unused]] ValkeyModuleEvent eid,
                                         [[maybe_unused]] uint64_t subevent,
                                         void *data) {
  auto *flush_info = static_cast<ValkeyModuleFlushInfo *>(data);
  if (flush_info == nullptr) {
    VMSDK_LOG(WARNING, ctx)
        << "FLUSHDB event without flush info, assuming all databases";
  }
  // The engine reports dbnum -1 when every database was flushed.
  std::optional<int> dbnum;
  if (flush_info != nullptr && flush_info->dbnum != -1) {
    dbnum = flush_info->dbnum;
  }
  SchemaManager::Instance().OnFlushDBEnded(ctx, dbnum);
}

void SchemaManager::OnLoadingCallback(ValkeyModuleCtx *ctx,
                                      [[maybe_unused]] ValkeyModuleEvent eid,
                                      uint64_t subevent,
                                      [[maybe_unused]] void *data) {
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_ENDED) {
    SchemaManager::Instance().OnLoadingEnded(ctx);
  }
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_FAILED) {
    SchemaManager::Instance().OnLoadingFailed(ctx);
  }
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_REPL_START) {
    SchemaManager::Instance().OnReplicationLoadStart(ctx);
  }
}

void SchemaManager::OnServerCronCallback(ValkeyModuleCtx *ctx,
                                         [[maybe_unused]] ValkeyModuleEvent eid,
                                         [[maybe_unused]] uint64_t subevent,
                                         [[maybe_unused]] void *data) {
  SchemaManager::Instance().PerformBackfill(
      ctx, options::GetBackfillBatchSize().GetValue());
}

void SchemaManager::AtFork() {
  // The queue is main-thread state, so a fork from another thread (popen)
  // skips it; the manager may not exist yet for an early fork.
  if (!vmsdk::IsMainThread() || *schema_manager_instance == nullptr) {
    return;
  }
  auto &manager = Instance();
  // Copy the schemas out so ProcessMultiQueue, which waits on the writer pool,
  // does not run under db_to_index_schemas_mutex_.
  std::vector<std::shared_ptr<IndexSchema>> schemas;
  {
    absl::MutexLock lock(&manager.db_to_index_schemas_mutex_);
    for (const auto &[db_num, schema_map] : manager.db_to_index_schemas_) {
      for (const auto &[name, schema] : schema_map) {
        schemas.push_back(schema);
      }
    }
  }
  for (const auto &schema : schemas) {
    schema->ProcessMultiQueue();
  }
}

void SchemaManager::OnShutdownCallback(ValkeyModuleCtx *ctx,
                                       [[maybe_unused]] ValkeyModuleEvent eid,
                                       [[maybe_unused]] uint64_t subevent,
                                       [[maybe_unused]] void *data) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (db_to_index_schemas_.empty()) {
    return;
  }
  VMSDK_LOG(NOTICE, ctx) << "Deleting all index schemas on SHUTDOWN event";
  auto status = RemoveAll();
  if (!status.ok()) {
    VMSDK_LOG(WARNING, ctx)
        << "Failed to delete all index schemas on SHUTDOWN event: "
        << status.message();
  }
}

void SchemaManager::PopulateFingerprintVersionFromMetadata(
    int db_num, absl::string_view name, uint64_t fingerprint,
    uint32_t version) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto existing_entry = LookupInternal(db_num, name);
  if (existing_entry.ok()) {
    existing_entry.value()->SetFingerprint(fingerprint);
    existing_entry.value()->SetVersion(version);
  }
}

absl::StatusOr<vmsdk::ValkeyVersion> SchemaManager::GetMinVersion() const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  vmsdk::ValkeyVersion min_version(0);
  for (const auto &[db_num, schema_map] : db_to_index_schemas_) {
    for (const auto &[name, schema] : schema_map) {
      auto any_proto = std::make_unique<google::protobuf::Any>();
      auto proto =
          schema->ToProto(GetAliasClaimsForIndexInternal(db_num, name));
      any_proto->PackFrom(*proto);

      VMSDK_ASSIGN_OR_RETURN(auto this_version,
                             IndexSchema::GetMinVersion(*any_proto));
      min_version = std::max(min_version, this_version);
    }
  }
  return min_version;
}

absl::Status SchemaManager::ShowIndexSchemas(ValkeyModuleCtx *ctx,
                                             vmsdk::ArgsIterator &itr) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  ValkeyModule_ReplyWithArray(ctx, db_to_index_schemas_.size());
  for (const auto &[db_num, inner_map] : db_to_index_schemas_) {
    ValkeyModule_ReplyWithArray(ctx, 2);
    ValkeyModule_ReplyWithLongLong(ctx, db_num);
    ValkeyModule_ReplyWithArray(ctx, inner_map.size());
    for (const auto &[name, schema] : inner_map) {
      auto proto = schema->ToProto(GetAliasClaimsForIndexInternal(db_num, name))
                       ->DebugString();
      VMSDK_LOG(DEBUG, ctx) << "Index Schema in DB " << db_num << ": "
                            << vmsdk::config::RedactIfNeeded(name) << " "
                            << vmsdk::config::RedactIfNeeded(proto);
      ValkeyModule_ReplyWithStringBuffer(ctx, proto.data(), proto.size());
    }
  }
  return absl::OkStatus();
}

static vmsdk::info_field::Integer number_of_indexes(
    "index_stats", "number_of_indexes",
    vmsdk::info_field::IntegerBuilder().App().Computed([]() -> long long {
      // Consider indexes pending RDB load. The residual is only meaningful
      // while a load is actually in progress. RDB sections can include
      // non-index sections, so this residual must not affect the at-rest
      // count.
      auto &stats = Metrics::GetStats();
      uint64_t pending = 0;
      if (stats.rdb_restore_in_progress.load()) {
        uint64_t total = stats.rdb_restore_total_indexes.load();
        uint64_t completed = stats.rdb_restore_completed_indexes.load();
        // Unsigned subtraction: guard rather than let it wrap.
        pending = total > completed ? total - completed : 0;
      }
      return SchemaManager::Instance().GetNumberOfIndexSchemas() + pending;
    }));
static vmsdk::info_field::Integer number_of_attributes(
    "index_stats", "number_of_attributes",
    vmsdk::info_field::IntegerBuilder().App().Computed([] {
      return SchemaManager::Instance().GetNumberOfAttributes();
    }));
static vmsdk::info_field::Integer number_of_text_attributes(
    "index_stats", "number_of_text_attributes",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetNumberOfTextAttributes();
    }));
static vmsdk::info_field::Integer number_of_tag_attributes(
    "index_stats", "number_of_tag_attributes",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetNumberOfTagAttributes();
    }));
static vmsdk::info_field::Integer number_of_numeric_attributes(
    "index_stats", "number_of_numeric_attributes",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetNumberOfNumericAttributes();
    }));
static vmsdk::info_field::Integer number_of_vector_attributes(
    "index_stats", "number_of_vector_attributes",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetNumberOfVectorAttributes();
    }));
static vmsdk::info_field::Integer corpus_num_text_items(
    "index_stats", "corpus_num_text_items",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([] {
      return SchemaManager::Instance().GetCorpusNumTextItems();
    }));

static vmsdk::info_field::Integer total_indexed_documents(
    "index_stats", "total_indexed_documents",
    vmsdk::info_field::IntegerBuilder().App().Computed([] {
      return SchemaManager::Instance().GetTotalIndexedDocuments();
    }));
static vmsdk::info_field::Integer total_active_write_threads(
    "index_stats", "total_active_write_threads",
    vmsdk::info_field::IntegerBuilder().App().Computed([] {
      auto &valkey_search = valkey_search::ValkeySearch::Instance();
      auto writer_thread_pool = valkey_search.GetWriterThreadPool();
      if (writer_thread_pool) {
        return writer_thread_pool->IsSuspended() ? 0
                                                 : writer_thread_pool->Size();
      }
      return (unsigned long)0;
    }));

absl::Status SchemaManager::AddAlias(uint32_t db_num, absl::string_view alias,
                                     absl::string_view index_name) {
  // For single-slot indexes (those with a {hashtag} in the name), the alias
  // must contain the same hashtag so that cluster slot routing is consistent.
  auto index_tag = vmsdk::ParseHashTag(index_name);
  if (index_tag.has_value()) {
    auto alias_tag = vmsdk::ParseHashTag(alias);
    if (!alias_tag.has_value() || *alias_tag != *index_tag) {
      return absl::InvalidArgumentError(
          "Alias hashtag does not match index hashtag");
    }
  }

  uint64_t epoch;
  {
    absl::MutexLock lock(&db_to_index_schemas_mutex_);
    static const AliasMap kNoAliases;
    auto db_alias_it = db_to_aliases_.find(db_num);
    const AliasMap &alias_map =
        db_alias_it != db_to_aliases_.end() ? db_alias_it->second : kNoAliases;
    // Reject if index_name is only an alias; a real index shadowing an alias
    // of the same name is a valid target.
    if (alias_map.contains(index_name) &&
        !LookupInternal(db_num, index_name).ok()) {
      return absl::InvalidArgumentError(
          "Unknown index name or name is an alias");
    }
    if (alias_map.contains(alias)) {
      return absl::AlreadyExistsError("Alias already exists");
    }
    epoch = NextAliasEpoch(alias_map, alias);

    if (!coordinator_enabled_) {
      if (!LookupInternal(db_num, index_name).ok()) {
        return GenerateIndexNotFoundError(db_num, index_name);
      }
      ClaimAlias(db_to_aliases_[db_num], alias, index_name, epoch);
      return absl::OkStatus();
    }
  }

  // Coordinator mode: the lock is released before calling MetadataManager,
  // which reenters through OnMetadataCallback. Both steps run on the main
  // thread, so no local command interleaves. ALIASADDs racing on different
  // nodes are settled by alias epochs (see AliasClaims).
  auto status = MutateIndexProtoInMetadata(
      db_num, index_name, [&](data_model::IndexSchema &schema_proto) {
        auto *entry = schema_proto.add_aliases();
        entry->set_name(std::string(alias));
        entry->set_epoch(epoch);
        SortAliasesInProto(schema_proto);
      });
  if (absl::IsNotFound(status)) {
    return GenerateIndexNotFoundError(db_num, index_name);
  }
  return status;
}

absl::Status SchemaManager::RemoveAlias(uint32_t db_num,
                                        absl::string_view alias) {
  std::vector<std::string> claimants;
  {
    absl::MutexLock lock(&db_to_index_schemas_mutex_);
    auto db_alias_it = db_to_aliases_.find(db_num);
    if (db_alias_it == db_to_aliases_.end()) {
      return absl::NotFoundError("Alias does not exist");
    }
    auto alias_it = db_alias_it->second.find(alias);
    if (alias_it == db_alias_it->second.end()) {
      return absl::NotFoundError("Alias does not exist");
    }
    // Standalone: no competing claims and no global metadata to update.
    if (!coordinator_enabled_) {
      db_alias_it->second.erase(alias_it);
      if (db_alias_it->second.empty()) {
        db_to_aliases_.erase(db_alias_it);
      }
      return absl::OkStatus();
    }
    for (const auto &[index_name, _] : alias_it->second.epochs) {
      if (index_name != alias_it->second.owner) {
        claimants.push_back(index_name);
      }
    }
    claimants.push_back(alias_it->second.owner);
  }

  // Coordinator mode: drop the alias from every claiming index proto, not
  // just the owner's, so a losing claim cannot resurface later. The owner goes
  // last, so a failed write never leaves the alias resolving to a loser.
  // NotFound (index deleted concurrently) is surfaced only if every claimant
  // is gone.
  absl::Status result = absl::NotFoundError("Alias does not exist");
  for (const auto &index_name : claimants) {
    auto status = MutateIndexProtoInMetadata(
        db_num, index_name, [&](data_model::IndexSchema &schema_proto) {
          RemoveAliasFromProto(schema_proto, alias);
        });
    if (absl::IsNotFound(status)) {
      continue;
    }
    if (!status.ok()) {
      return status;
    }
    result = absl::OkStatus();
  }
  return result;
}

absl::Status SchemaManager::UpdateAlias(uint32_t db_num,
                                        absl::string_view alias,
                                        absl::string_view index_name) {
  // For single-slot indexes (those with a {hashtag} in the name), the alias
  // must contain the same hashtag so that cluster slot routing is consistent.
  auto index_tag = vmsdk::ParseHashTag(index_name);
  if (index_tag.has_value()) {
    auto alias_tag = vmsdk::ParseHashTag(alias);
    if (!alias_tag.has_value() || *alias_tag != *index_tag) {
      return absl::InvalidArgumentError(
          "Alias hashtag does not match index hashtag");
    }
  }

  uint64_t epoch;
  std::vector<std::string> other_claimants;
  bool target_already_owned = false;
  {
    absl::MutexLock lock(&db_to_index_schemas_mutex_);
    static const AliasMap kNoAliases;
    auto db_alias_it = db_to_aliases_.find(db_num);
    const AliasMap &alias_map =
        db_alias_it != db_to_aliases_.end() ? db_alias_it->second : kNoAliases;
    auto alias_it = alias_map.find(alias);
    if (alias_it != alias_map.end()) {
      target_already_owned = alias_it->second.owner == index_name;
      // Idempotent unless a losing claim is left to clean up.
      if (target_already_owned && alias_it->second.epochs.size() == 1) {
        return absl::OkStatus();
      }
      for (const auto &[claimant, _] : alias_it->second.epochs) {
        if (claimant != index_name && claimant != alias_it->second.owner) {
          other_claimants.push_back(claimant);
        }
      }
      // The old owner goes last, so a failed removal plus rollback leaves the
      // alias on the old owner rather than on a loser.
      if (!target_already_owned) {
        other_claimants.push_back(alias_it->second.owner);
      }
    }
    // Reject if index_name is only an alias.
    if (alias_map.contains(index_name) &&
        !LookupInternal(db_num, index_name).ok()) {
      return absl::InvalidArgumentError(
          "Unknown index name or name is an alias");
    }
    epoch = NextAliasEpoch(alias_map, alias);

    if (!coordinator_enabled_) {
      if (!LookupInternal(db_num, index_name).ok()) {
        return GenerateIndexNotFoundError(db_num, index_name);
      }
      db_to_aliases_[db_num][alias] = AliasClaims{
          {{std::string(index_name), epoch}}, std::string(index_name)};
      return absl::OkStatus();
    }
  }

  // Coordinator mode. Step 1: claim the alias on the target with an epoch
  // above every known claim, so the target owns it on every node as soon as
  // this entry arrives, whatever order the other entries arrive in. A stale
  // claim already on the target is refreshed. NotFound maps to the
  // index-not-found error.
  auto add_status = MutateIndexProtoInMetadata(
      db_num, index_name, [&](data_model::IndexSchema &schema_proto) {
        RemoveAliasFromProto(schema_proto, alias);
        auto *entry = schema_proto.add_aliases();
        entry->set_name(std::string(alias));
        entry->set_epoch(epoch);
        SortAliasesInProto(schema_proto);
      });
  if (!add_status.ok()) {
    if (absl::IsNotFound(add_status)) {
      return GenerateIndexNotFoundError(db_num, index_name);
    }
    return add_status;
  }

  // Step 2: drop the alias from every other claimant. A claimant deleted
  // concurrently is fine — the alias has already moved to the target.
  for (const auto &old_index : other_claimants) {
    auto remove_status = MutateIndexProtoInMetadata(
        db_num, old_index, [&](data_model::IndexSchema &old_schema_proto) {
          RemoveAliasFromProto(old_schema_proto, alias);
        });
    if (remove_status.ok() || absl::IsNotFound(remove_status)) {
      continue;
    }

    VMSDK_LOG(WARNING, nullptr)
        << "UpdateAlias: failed to remove alias '" << alias
        << "' from old index '" << old_index
        << "' proto; rolling back add to target: " << remove_status.message();

    // Step 1 only refreshed the owner's claim; removing it would hand the
    // alias to the loser.
    if (target_already_owned) {
      return remove_status;
    }

    // Roll back: remove the alias we already added to the target. Best
    // effort; a NotFound here means the target is gone, which already
    // satisfies the goal.
    auto rollback_status = MutateIndexProtoInMetadata(
        db_num, index_name, [&](data_model::IndexSchema &rollback_proto) {
          RemoveAliasFromProto(rollback_proto, alias);
        });
    if (!rollback_status.ok() && !absl::IsNotFound(rollback_status)) {
      VMSDK_LOG(WARNING, nullptr)
          << "UpdateAlias: rollback of alias '" << alias
          << "' from target index '" << index_name
          << "' also failed: " << rollback_status.message();
      // The target still holds the highest-epoch claim, so it owns the alias.
      return absl::InternalError(
          "Failed to remove alias from old index and rollback failed; alias "
          "may now point to the new index");
    }
    return absl::InternalError(
        "Failed to remove alias from old index; update rolled back");
  }

  return absl::OkStatus();
}

std::vector<std::pair<std::string, std::string>> SchemaManager::GetAllAliases(
    uint32_t db_num) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  std::vector<std::pair<std::string, std::string>> result;
  auto it = db_to_aliases_.find(db_num);
  if (it == db_to_aliases_.end()) {
    return result;
  }
  result.reserve(it->second.size());
  for (const auto &[alias, claims] : it->second) {
    result.emplace_back(alias, claims.owner);
  }
  std::sort(result.begin(), result.end());
  return result;
}

std::optional<std::string> SchemaManager::GetAliasOwner(
    uint32_t db_num, absl::string_view alias) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it == db_to_aliases_.end()) {
    return std::nullopt;
  }
  auto alias_it = db_alias_it->second.find(alias);
  if (alias_it == db_alias_it->second.end()) {
    return std::nullopt;
  }
  return alias_it->second.owner;
}

std::vector<std::string> SchemaManager::GetAliasesForIndex(
    uint32_t db_num, absl::string_view index_name) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  return GetAliasesForIndexInternal(db_num, index_name);
}

}  // namespace valkey_search
