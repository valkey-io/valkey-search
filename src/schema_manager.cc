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
#include <functional>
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

// Test-only: let ForceAliasMetadataWriteSkip alias metadata writes through,
// then fail the next ForceAliasMetadataWriteFailCount of them.
CONTROLLED_SIZE_T(ForceAliasMetadataWriteSkip, 0);
CONTROLLED_SIZE_T(ForceAliasMetadataWriteFailCount, 0);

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
        [this](auto) { return this->GetMinVersion(); }, ValidateMetadata,
        kModuleVersion, /*version_above_top_level=*/false,
        /*rebuild_callback=*/nullptr,
        /*floor_raising_entries_present=*/nullptr,
        /*min_version_ignores_content=*/true);
    coordinator::MetadataManager::Instance().RegisterType(
        kAliasMetadataTypeName, ComputeAliasFingerprint,
        [this](const coordinator::ObjName &obj_name,
               const google::protobuf::Any *metadata, uint64_t fingerprint,
               uint32_t version) -> absl::Status {
          return this->OnAliasMetadataCallback(obj_name, metadata, fingerprint,
                                               version);
        },
        // A tombstone has no content and needs nothing.
        [](const google::protobuf::Any &content)
            -> absl::StatusOr<vmsdk::ValkeyVersion> {
          return content.type_url().empty() ? vmsdk::ValkeyVersion(0)
                                            : kRelease14;
        },
        ValidateAliasMetadata, kModuleVersion,
        /*version_above_top_level=*/true,
        [this](const coordinator::GlobalMetadataEntryMap &entries) {
          RebuildAliasesFromMetadata(entries);
        },
        // Dead aliases hold the floor too.
        [this] {
          absl::MutexLock lock(&db_to_index_schemas_mutex_);
          return absl::c_any_of(db_to_aliases_, [](const auto &db) {
            return !db.second.empty();
          });
        });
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

namespace {

absl::Status MaybeForceMetadataWriteFailure() {
  if (ForceAliasMetadataWriteFailCount.GetValue() == 0) {
    return absl::OkStatus();
  }
  if (ForceAliasMetadataWriteSkip.GetValue() > 0) {
    ForceAliasMetadataWriteSkip.Decrement();
    return absl::OkStatus();
  }
  ForceAliasMetadataWriteFailCount.Decrement();
  return absl::InternalError("Forced index metadata write failure");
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

absl::Status SchemaManager::CreateIndexSchemaInternal(
    ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto,
    const coordinator::IndexFingerprintVersion *stamp) {
  int db_num = static_cast<int>(index_schema_proto.db_num());
  const std::string &name = index_schema_proto.name();
  auto existing_entry = LookupInternal(db_num, name);
  if (existing_entry.ok()) {
    return GenerateIndexAlreadyExistsError(db_num, index_schema_proto.name());
  }

  // A real index wins over an alias of the same name: the alias is shadowed
  // until this index is dropped.
  if (FindLiveAliasInternal(db_num, name) != nullptr) {
    VMSDK_LOG(WARNING, detached_ctx_.get())
        << "Index '" << name
        << "' shadows an existing alias of the same name in db " << db_num
        << "; the alias is unreachable until this index is dropped";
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
  if (stamp != nullptr) {
    index_schema->SetFingerprint(stamp->fingerprint());
    index_schema->SetVersion(stamp->version());
  }

  db_to_index_schemas_[db_num][name] = std::move(index_schema);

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

    auto any_proto = std::make_unique<google::protobuf::Any>();
    any_proto->PackFrom(index_schema_proto);
    return coordinator::MetadataManager::Instance().CreateEntry(
        kSchemaManagerMetadataTypeName,
        coordinator::ObjName(index_schema_proto.db_num(),
                             index_schema_proto.name()),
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
  if (const auto *target = FindLiveAliasInternal(db_num, name)) {
    return LookupInternal(db_num, target->index_name);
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

absl::Status SchemaManager::RemoveIndexSchema(int db_num,
                                              const absl::string_view name) {
  if (coordinator_enabled_) {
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

// An alias of an index with a {hashtag} in its name must carry the same
// hashtag, so that cluster slot routing is consistent.
absl::Status VerifyAliasHashTag(absl::string_view alias,
                                absl::string_view index_name) {
  auto index_tag = vmsdk::ParseHashTag(index_name);
  if (index_tag.has_value()) {
    auto alias_tag = vmsdk::ParseHashTag(alias);
    if (!alias_tag.has_value() || *alias_tag != *index_tag) {
      return absl::InvalidArgumentError(
          "Alias hashtag does not match index hashtag");
    }
  }
  return absl::OkStatus();
}

// An alias saved with its index, as FT.ALIASADD and FT.ALIASUPDATE accept it.
absl::Status VerifySavedAlias(absl::string_view alias,
                              absl::string_view index_name) {
  if (alias.empty()) {
    return absl::InvalidArgumentError("Alias name cannot be empty");
  }
  return VerifyAliasHashTag(alias, index_name);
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
  PROTOBUF_VALIDATE_FIELD(ValidateUnique, schema, aliases, std::identity(),
                          "alias");
  PROTOBUF_VALIDATE_FIELD(ValidateEach, schema, aliases, VerifySavedAlias,
                          schema.name());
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

absl::Status SchemaManager::ValidateAliasMetadata(
    absl::string_view encoded_id, const google::protobuf::Any &metadata) {
  data_model::AliasEntry entry;
  if (!metadata.UnpackTo(&entry)) {
    return Invalid({entry, ""}, "unable to unpack");
  }
  if (entry.index_name().empty()) {
    return Invalid({entry, "index_name"}, "empty");
  }
  if (options::GetSkipIndexSchemaValidation().GetValue()) {
    VMSDK_LOG(WARNING, nullptr)
        << "Alias validation bypassed by skip-index-schema-validation";
    return absl::OkStatus();
  }
  PROTOBUF_VALIDATE_FIELD(ValidateWith, entry, index_name, VerifyNameLength,
                          "An index name");
  // The alias is named by the entry id.
  const auto alias = coordinator::ObjName::Decode(encoded_id).GetName();
  PROTOBUF_VALIDATE_FIELD(ValidateWith, entry, index_name,
                          [&alias](absl::string_view index_name) {
                            return VerifyAliasHashTag(alias, index_name);
                          });
  return absl::OkStatus();
}

// Hashes only the alias's content: the entry's version is not part of it.
absl::StatusOr<uint64_t> SchemaManager::ComputeAliasFingerprint(
    const google::protobuf::Any &metadata) {
  data_model::AliasEntry entry;
  if (!metadata.UnpackTo(&entry)) {
    return absl::InternalError("Unable to unpack alias entry for fingerprint");
  }
  std::string serialized;
  if (!entry.SerializeToString(&serialized)) {
    return absl::InternalError("Unable to serialize alias entry");
  }
  uint64_t fingerprint;
  highwayhash::HHStateT<HH_TARGET> state(kHashKey);
  highwayhash::HighwayHashT(&state, serialized.data(), serialized.size(),
                            &fingerprint);
  return fingerprint;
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

// Without the coordinator an alias lives and dies with its index, so the
// index's aliases go when it does. With the coordinator they die by version
// (IsAliasLiveInternal) and stay until deleted or reused.
void SchemaManager::EraseAliasesForIndex(uint32_t db_num,
                                         absl::string_view index_name) {
  if (coordinator_enabled_) {
    return;
  }
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it == db_to_aliases_.end()) {
    return;
  }
  absl::erase_if(db_alias_it->second, [&](const auto &entry) {
    return entry.second.index_name == index_name;
  });
  if (db_alias_it->second.empty()) {
    db_to_aliases_.erase(db_alias_it);
  }
}

bool SchemaManager::IsAliasLiveInternal(uint32_t db_num,
                                        const AliasTarget &target) const {
  auto schema = LookupInternal(db_num, target.index_name);
  if (!schema.ok()) {
    return false;
  }
  return !coordinator_enabled_ ||
         ((*schema)->IsVersionStamped() &&
          (*schema)->GetVersion() == target.index_version &&
          (*schema)->GetFingerprint() == target.index_fingerprint);
}

const AliasTarget *SchemaManager::FindLiveAliasInternal(
    uint32_t db_num, absl::string_view alias) const {
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it == db_to_aliases_.end()) {
    return nullptr;
  }
  auto alias_it = db_alias_it->second.find(alias);
  if (alias_it == db_alias_it->second.end() ||
      !IsAliasLiveInternal(db_num, alias_it->second)) {
    return nullptr;
  }
  return &alias_it->second;
}

std::vector<std::string> SchemaManager::GetAliasesForIndexInternal(
    uint32_t db_num, absl::string_view index_name) const {
  std::vector<std::string> aliases;
  auto db_alias_it = db_to_aliases_.find(db_num);
  if (db_alias_it == db_to_aliases_.end()) {
    return aliases;
  }
  for (const auto &[alias, target] : db_alias_it->second) {
    if (target.index_name == index_name &&
        IsAliasLiveInternal(db_num, target)) {
      aliases.push_back(alias);
    }
  }
  std::sort(aliases.begin(), aliases.end());
  return aliases;
}

std::vector<std::string> SchemaManager::StoredAliasesInternal(
    uint32_t db_num, absl::string_view index_name) const {
  return coordinator_enabled_ ? std::vector<std::string>()
                              : GetAliasesForIndexInternal(db_num, index_name);
}

absl::Status SchemaManager::OnAliasMetadataCallback(
    const coordinator::ObjName &obj_name, const google::protobuf::Any *metadata,
    [[maybe_unused]] uint64_t fingerprint, [[maybe_unused]] uint32_t version) {
  vmsdk::VerifyMainThread();
  data_model::AliasEntry entry;
  if (metadata != nullptr && !metadata->UnpackTo(&entry)) {
    return absl::InternalError(
        absl::StrCat("Unable to unpack metadata for alias ", obj_name));
  }
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  if (metadata == nullptr) {
    auto db_alias_it = db_to_aliases_.find(obj_name.GetDbNum());
    if (db_alias_it != db_to_aliases_.end()) {
      db_alias_it->second.erase(obj_name.GetName());
      if (db_alias_it->second.empty()) {
        db_to_aliases_.erase(db_alias_it);
      }
    }
    return absl::OkStatus();
  }
  db_to_aliases_[obj_name.GetDbNum()][obj_name.GetName()] = {
      entry.index_name(), entry.index_version(), entry.index_fingerprint()};
  return absl::OkStatus();
}

void SchemaManager::RebuildAliasesFromMetadata(
    const coordinator::GlobalMetadataEntryMap &entries) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  db_to_aliases_.clear();
  for (const auto &[id, entry] : entries.entries()) {
    data_model::AliasEntry alias_entry;
    if (!entry.has_content() || !entry.content().UnpackTo(&alias_entry)) {
      continue;
    }
    auto obj_name = coordinator::ObjName::Decode(id);
    db_to_aliases_[obj_name.GetDbNum()][obj_name.GetName()] = {
        alias_entry.index_name(), alias_entry.index_version(),
        alias_entry.index_fingerprint()};
  }
}

absl::Status SchemaManager::OnMetadataCallback(
    const coordinator::ObjName &obj_name, const google::protobuf::Any *metadata,
    uint64_t fingerprint, uint32_t version) {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto old_schema =
      RemoveIndexSchemaInternal(obj_name.GetDbNum(), obj_name.GetName());
  if (!old_schema.ok() && !absl::IsNotFound(old_schema.status())) {
    return old_schema.status();
  }
  absl::Status result = absl::OkStatus();
  if (metadata == nullptr) {
    // Nothing to create — just clean up the old schema below.
  } else {
    auto proposed_schema = std::make_unique<data_model::IndexSchema>();
    if (!metadata->UnpackTo(proposed_schema.get())) {
      result = absl::InternalError(absl::StrCat(
          "Unable to unpack metadata for index schema ", obj_name));
    } else {
      coordinator::IndexFingerprintVersion stamp;
      stamp.set_fingerprint(fingerprint);
      stamp.set_version(version);
      result = CreateIndexSchemaInternal(detached_ctx_.get(), *proposed_schema,
                                         &stamp);
    }
  }
  if (old_schema.ok()) {
    ValkeySearch::Instance().ScheduleUtilityTask(
        [s = std::move(old_schema.value())]() mutable { s.reset(); });
  }
  return result;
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
      // Fetch the authoritative stored proto from MetadataManager.
      auto stored_proto_or =
          coordinator::MetadataManager::Instance().GetEntryContent(
              kSchemaManagerMetadataTypeName,
              coordinator::ObjName(db_num, name));
      if (!stored_proto_or.ok()) {
        if (absl::IsNotFound(stored_proto_or.status())) {
          // Entry absent: fall back to ToProto(), keeping the old
          // schema's stamp so its aliases stay as live as they were.
          auto to_add = old_schema.value()->ToProto();
          coordinator::IndexFingerprintVersion old_ifv;
          old_ifv.set_fingerprint(old_schema.value()->GetFingerprint());
          old_ifv.set_version(old_schema.value()->GetVersion());
          auto add_status = CreateIndexSchemaInternal(
              ctx, *to_add,
              old_schema.value()->IsVersionStamped() ? &old_ifv : nullptr);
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
      // The recreated schema stands for the same metadata entry. Without its
      // fingerprint and version it would read as unstamped and every alias
      // made against it would die.
      auto entry_ifv =
          coordinator::MetadataManager::Instance().GetEntryFingerprintVersion(
              kSchemaManagerMetadataTypeName,
              coordinator::ObjName(db_num, name));
      auto add_status = CreateIndexSchemaInternal(
          ctx, stored_schema, entry_ifv.ok() ? &*entry_ifv : nullptr);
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
  // Aliases follow their indexes.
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
  staged_db_to_aliases_ = absl::flat_hash_map<uint32_t, AliasMap>();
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

    // With the coordinator, RebuildAliasesFromMetadata refills them later.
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
          schema->RDBSave(rdb, StoredAliasesInternal(db_num, name)));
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

  // Load the index schema into memory. IndexSchema keeps no aliases, so take
  // them off the proto before it is consumed.
  auto index_schema_pb = std::unique_ptr<data_model::IndexSchema>(
      section->release_index_schema_contents());
  // For the messages below: the schema is moved into LoadFromRDB.
  const auto failed_to_load =
      absl::StrCat("Failed to load index schema ",
                   vmsdk::config::RedactIfNeeded(index_schema_pb->name()),
                   " in DB ", index_schema_pb->db_num(), " from RDB!");
  VMSDK_RETURN_IF_ERROR(ValidateIndexSchema(*index_schema_pb))
      << failed_to_load;
  std::vector<std::string> loaded_aliases(index_schema_pb->aliases().begin(),
                                          index_schema_pb->aliases().end());
  if (coordinator_enabled_ && !loaded_aliases.empty()) {
    // Aliases are vs_alias metadata entries here. The index section of a
    // standalone RDB has no entries to move them into.
    for (const auto &alias : loaded_aliases) {
      VMSDK_LOG(WARNING, ctx)
          << "Ignoring alias " << vmsdk::config::RedactIfNeeded(alias)
          << " of index "
          << vmsdk::config::RedactIfNeeded(index_schema_pb->name())
          << " from an RDB written without the coordinator";
    }
    loaded_aliases.clear();
  }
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
      staged_db_to_aliases_.Get()[db_num][alias] = {name, 0};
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

  for (const auto &alias : loaded_aliases) {
    db_to_aliases_[db_num][alias] = {name, 0};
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
      auto proto = schema->ToProto(StoredAliasesInternal(db_num, name));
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
      auto proto =
          schema->ToProto(StoredAliasesInternal(db_num, name))->DebugString();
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

absl::Status SchemaManager::CheckAddAlias(uint32_t db_num,
                                          absl::string_view alias,
                                          absl::string_view index_name) const {
  VMSDK_RETURN_IF_ERROR(VerifyAliasHashTag(alias, index_name));
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto target = LookupInternal(db_num, index_name);
  // A real index shadowing an alias of the same name is a valid target.
  if (!target.ok() && FindLiveAliasInternal(db_num, index_name) != nullptr) {
    return absl::InvalidArgumentError("Unknown index name or name is an alias");
  }
  if (FindLiveAliasInternal(db_num, alias) != nullptr) {
    return absl::AlreadyExistsError("Alias already exists");
  }
  if (!target.ok()) {
    return GenerateIndexNotFoundError(db_num, index_name);
  }
  if (coordinator_enabled_ && !(*target)->IsVersionStamped()) {
    return absl::InternalError("Index version not yet known");
  }
  return absl::OkStatus();
}

absl::StatusOr<AliasWrite> SchemaManager::CheckUpdateAlias(
    uint32_t db_num, absl::string_view alias,
    absl::string_view index_name) const {
  VMSDK_RETURN_IF_ERROR(VerifyAliasHashTag(alias, index_name));
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto target = LookupInternal(db_num, index_name);
  if (!target.ok()) {
    if (FindLiveAliasInternal(db_num, index_name) != nullptr) {
      return absl::InvalidArgumentError(
          "Unknown index name or name is an alias");
    }
    return GenerateIndexNotFoundError(db_num, index_name);
  }
  if (coordinator_enabled_ && !(*target)->IsVersionStamped()) {
    return absl::InternalError("Index version not yet known");
  }
  const AliasTarget *current = FindLiveAliasInternal(db_num, alias);
  if (current != nullptr && current->index_name == index_name &&
      (!coordinator_enabled_ ||
       (current->index_version == (*target)->GetVersion() &&
        current->index_fingerprint == (*target)->GetFingerprint()))) {
    return AliasWrite::kNoop;
  }
  return AliasWrite::kWrite;
}

absl::Status SchemaManager::WriteAlias(uint32_t db_num, absl::string_view alias,
                                       absl::string_view index_name) {
  data_model::AliasEntry entry;
  {
    absl::MutexLock lock(&db_to_index_schemas_mutex_);
    auto target = LookupInternal(db_num, index_name);
    if (!target.ok()) {
      return GenerateIndexNotFoundError(db_num, index_name);
    }
    if (!coordinator_enabled_) {
      db_to_aliases_[db_num][alias] = {std::string(index_name), 0};
      return absl::OkStatus();
    }
    if (!(*target)->IsVersionStamped()) {
      return absl::InternalError("Index version not yet known");
    }
    entry.set_index_name(std::string(index_name));
    entry.set_index_version((*target)->GetVersion());
    entry.set_index_fingerprint((*target)->GetFingerprint());
  }
  // The lock is released before calling MetadataManager, which calls back into
  // OnAliasMetadataCallback.
  VMSDK_RETURN_IF_ERROR(MaybeForceMetadataWriteFailure());
  auto any_proto = std::make_unique<google::protobuf::Any>();
  any_proto->PackFrom(entry);
  return coordinator::MetadataManager::Instance()
      .CreateEntry(kAliasMetadataTypeName, coordinator::ObjName(db_num, alias),
                   std::move(any_proto))
      .status();
}

absl::Status SchemaManager::AddAlias(uint32_t db_num, absl::string_view alias,
                                     absl::string_view index_name) {
  VMSDK_RETURN_IF_ERROR(CheckAddAlias(db_num, alias, index_name));
  return WriteAlias(db_num, alias, index_name);
}

absl::Status SchemaManager::UpdateAlias(uint32_t db_num,
                                        absl::string_view alias,
                                        absl::string_view index_name) {
  VMSDK_ASSIGN_OR_RETURN(auto action,
                         CheckUpdateAlias(db_num, alias, index_name));
  if (action == AliasWrite::kNoop) {
    return absl::OkStatus();
  }
  return WriteAlias(db_num, alias, index_name);
}

absl::Status SchemaManager::RemoveAlias(uint32_t db_num,
                                        absl::string_view alias) {
  {
    absl::MutexLock lock(&db_to_index_schemas_mutex_);
    auto db_alias_it = db_to_aliases_.find(db_num);
    if (db_alias_it == db_to_aliases_.end() ||
        !db_alias_it->second.contains(alias)) {
      return absl::NotFoundError("Alias does not exist");
    }
    if (!coordinator_enabled_) {
      db_alias_it->second.erase(alias);
      if (db_alias_it->second.empty()) {
        db_to_aliases_.erase(db_alias_it);
      }
      return absl::OkStatus();
    }
  }
  VMSDK_RETURN_IF_ERROR(MaybeForceMetadataWriteFailure());
  auto status = coordinator::MetadataManager::Instance().DeleteEntry(
      kAliasMetadataTypeName, coordinator::ObjName(db_num, alias));
  if (absl::IsNotFound(status)) {
    return absl::NotFoundError("Alias does not exist");
  }
  return status;
}

std::vector<std::pair<std::string, std::string>> SchemaManager::GetAllAliases(
    uint32_t db_num) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  std::vector<std::pair<std::string, std::string>> result;
  auto it = db_to_aliases_.find(db_num);
  if (it == db_to_aliases_.end()) {
    return result;
  }
  for (const auto &[alias, target] : it->second) {
    if (IsAliasLiveInternal(db_num, target)) {
      result.emplace_back(alias, target.index_name);
    }
  }
  std::sort(result.begin(), result.end());
  return result;
}

std::optional<std::string> SchemaManager::GetAliasOwner(
    uint32_t db_num, absl::string_view alias) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  const AliasTarget *target = FindLiveAliasInternal(db_num, alias);
  if (target == nullptr) {
    return std::nullopt;
  }
  return target->index_name;
}

std::optional<std::string> SchemaManager::GetAliasIndexName(
    uint32_t db_num, absl::string_view alias) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  auto db_it = db_to_aliases_.find(db_num);
  if (db_it == db_to_aliases_.end()) {
    return std::nullopt;
  }
  auto it = db_it->second.find(alias);
  if (it == db_it->second.end()) {
    return std::nullopt;
  }
  return it->second.index_name;
}

AliasAclView SchemaManager::GetAliasAclView(
    uint32_t db_num, absl::string_view alias,
    absl::string_view index_name) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  AliasAclView view;
  if (const AliasTarget *owner = FindLiveAliasInternal(db_num, alias)) {
    view.owner = *owner;
  }
  if (auto target = LookupInternal(db_num, index_name); target.ok()) {
    view.target_version = (*target)->GetVersion();
    view.target_fingerprint = (*target)->GetFingerprint();
  }
  if (auto db_it = db_to_aliases_.find(db_num); db_it != db_to_aliases_.end()) {
    if (auto it = db_it->second.find(alias);
        it != db_it->second.end() &&
        LookupInternal(db_num, it->second.index_name).ok()) {
      view.stored_target = it->second.index_name;
    }
  }
  return view;
}

std::vector<std::string> SchemaManager::GetAliasesForIndex(
    uint32_t db_num, absl::string_view index_name) const {
  absl::MutexLock lock(&db_to_index_schemas_mutex_);
  std::vector<std::string> aliases;
  // An alias shadowed by a real index of its name resolves to that index.
  for (auto &alias : GetAliasesForIndexInternal(db_num, index_name)) {
    if (!LookupInternal(db_num, alias).ok()) {
      aliases.push_back(std::move(alias));
    }
  }
  return aliases;
}

}  // namespace valkey_search
