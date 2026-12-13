/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/vector_registry.h"

#include <algorithm>
#include <cstring>
#include <memory>
#include <optional>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/log/check.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_base.h"
#include "src/keyspace_event_manager.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

CONTROLLED_BOOLEAN(ForceHashSharingError, false);

void VectorRegistry::Init(ValkeyModuleCtx *ctx) {
  hash_vector_sharing_ = options::GetEnableVectorSharing().GetValue();
  ctx_ = vmsdk::MakeUniqueValkeyDetachedThreadSafeContext(ctx);
  if (!hash_vector_sharing_) {
    return;
  }
  CHECK(ValkeyModule_GetApi(
            "ValkeyModule_HashSetStringRef",
            reinterpret_cast<void *>(&ValkeyModule_HashSetStringRef)) ==
            VALKEYMODULE_OK &&
        ValkeyModule_GetApi(
            "ValkeyModule_HashHasStringRef",
            reinterpret_cast<void *>(&ValkeyModule_HashHasStringRef)) ==
            VALKEYMODULE_OK)
      << "Failed to resolve required ValkeyModule StringRef APIs "
         "(HashSetStringRef/HashHasStringRef). Valkey version should be 9.1.0 "
         "and above";
}

indexes::VectorRecordWithSize ConstructVectorRecord(
    absl::string_view record, const indexes::VectorBase *vector_base) {
  if (record.empty()) {
    return {};
  }
  if (!vector_base->IsValidSizeVector(record)) {
    return {
        .vector_record = indexes::VectorRecord::Construct(record, 0, nullptr),
        .size = record.size()};
  }
  float reciprocal_magnitude = vector_base->ComputeReciprocalMagnitude(record);
  return {.vector_record = indexes::VectorRecord::Construct(
              record, reciprocal_magnitude, vector_base->GetVectorAllocator()),
          .size = record.size()};
}

indexes::VectorRecordWithSize VectorRegistry::DedupOrConstruct(
    const InternedStringPtr &key, ValkeyModuleString *vector,
    const data_model::AttributeDataType &attribute_data_type, int db_num,
    const indexes::VectorBase *vector_base) {
  vmsdk::VerifyMainThread();

  RegistryKey search_key{
      .key = key,
      .attribute_identifier = vector_base->GetInternedAttributeIdentifier(),
  };
  ErasePendingUnshare(db_num, search_key);

  if (!vector) {
    if (!ShouldRetainMissingVector(db_num, search_key, attribute_data_type)) {
      EraseTrackedRecord(db_num, search_key);
    }
    return {};
  }

  auto vector_str = vmsdk::ToStringView(vector);
  if (!vector_base->IsValidSizeVector(vector_str)) {
    if (IsEraseTrackedRecordSafe(db_num, search_key, vector_str,
                                 attribute_data_type)) {
      EraseTrackedRecord(db_num, search_key);
    }
    return ConstructVectorRecord(vector_str, vector_base);
  }

  indexes::VectorRecordWithSize result;
  auto &db_tracked = tracked_vectors_[db_num];
  auto it = db_tracked.find(search_key);
  if (it != db_tracked.end() && it->second == vector_str) {
    ++stats_.dedup_cnt;
    result = it->second;
  } else {
    result = ConstructVectorRecord(vector_str, vector_base);
    if (it != db_tracked.end()) {
      it->second = result;
    } else {
      db_tracked.emplace(search_key, result);
      AddToTrackedKeysIndex(db_num, search_key);
    }
  }

  ShareWithValkey(db_num, key,
                  vector_base->GetInternedAttributeIdentifier()->Str(),
                  result.vector_record, vector_base->GetVectorDataSize(),
                  attribute_data_type);
  return result;
}

void VectorRegistry::AddToTrackedKeysIndex(int db_num, const RegistryKey &key) {
  tracked_keys_by_db_[db_num][BorrowedInternedStringPtr(key.key)].insert(
      BorrowedInternedStringPtr(key.attribute_identifier));
}

void VectorRegistry::RemoveFromTrackedKeysIndex(
    int db_num, const InternedStringPtr &key,
    const InternedStringPtr &attribute_identifier) {
  auto db_it = tracked_keys_by_db_.find(db_num);
  if (db_it == tracked_keys_by_db_.end()) {
    return;
  }
  auto key_it = db_it->second.find(key);
  if (key_it == db_it->second.end()) {
    return;
  }
  key_it->second.erase(attribute_identifier);
  if (key_it->second.empty()) {
    // Nothing else into this db's table is held, so a migration may move
    // its entries.
    db_it->second.erase_and_migrate(key_it);
    if (db_it->second.empty()) {
      tracked_keys_by_db_.erase(db_it);
    }
  }
}

std::optional<indexes::VectorRecordWithSize>
VectorRegistry::ExtractTrackedRecord(
    int db_num, const InternedStringPtr &key,
    const InternedStringPtr &attribute_identifier) {
  auto db_it = tracked_vectors_.find(db_num);
  if (db_it == tracked_vectors_.end()) {
    return std::nullopt;
  }
  RegistryKey search_key{
      .key = key,
      .attribute_identifier = attribute_identifier,
  };
  auto it = db_it->second.find(search_key);
  if (it == db_it->second.end()) {
    return std::nullopt;
  }
  RemoveFromTrackedKeysIndex(db_num, key, attribute_identifier);
  auto record = it->second;
  db_it->second.erase_and_migrate(it);
  if (db_it->second.empty()) {
    tracked_vectors_.erase(db_it);
  }
  return record;
}

absl::flat_hash_map<InternedStringPtr, size_t>
VectorRegistry::GetTrackedAttributes(int db_num, absl::string_view key) const {
  vmsdk::VerifyMainThread();
  absl::flat_hash_map<InternedStringPtr, size_t> result;
  auto db_keys_it = tracked_keys_by_db_.find(db_num);
  if (db_keys_it == tracked_keys_by_db_.end()) {
    return result;
  }
  auto key_it = db_keys_it->second.find(key);
  if (key_it == db_keys_it->second.end()) {
    return result;
  }
  auto db_tracked_it = tracked_vectors_.find(db_num);
  if (db_tracked_it == tracked_vectors_.end()) {
    return result;
  }
  auto interned_key = key_it->first.Materialize();
  for (const auto &borrowed_attr : key_it->second) {
    auto attr = borrowed_attr.Materialize();
    RegistryKey rk{.key = interned_key, .attribute_identifier = attr};
    auto it = db_tracked_it->second.find(rk);
    if (it != db_tracked_it->second.end()) {
      result.emplace(std::move(attr), it->second.size);
    }
  }
  return result;
}

void VectorRegistry::ErasePendingUnshare(int db_num, const RegistryKey &key) {
  auto erase_from = [db_num, &key](auto &queue) {
    if (queue.empty()) {
      return;
    }
    auto db_it = queue.find(db_num);
    if (db_it == queue.end()) {
      return;
    }
    db_it->second.erase(key);
    if (db_it->second.empty()) {
      queue.erase(db_it);
    }
  };
  erase_from(pending_unshares_);
  erase_from(deferred_unshares_);
}

void VectorRegistry::EraseTrackedRecord(int db_num, const RegistryKey &key) {
  ErasePendingUnshare(db_num, key);
  ExtractTrackedRecord(db_num, key.key, key.attribute_identifier);
}

namespace {

enum class HashFieldRefState {
  kMissing,
  kUnshared,
  kShared,
};

HashFieldRefState GetHashFieldRefState(ValkeyModuleKey *key_obj,
                                       ValkeyModuleString *attr_str) {
  int exists = 0;
  if (ValkeyModule_HashGet(key_obj, VALKEYMODULE_HASH_EXISTS, attr_str, &exists,
                           nullptr) != VALKEYMODULE_OK ||
      !exists) {
    return HashFieldRefState::kMissing;
  }
  return ValkeyModule_HashHasStringRef(key_obj, attr_str) == 1
             ? HashFieldRefState::kShared
             : HashFieldRefState::kUnshared;
}

template <typename KeyObjGetter>
bool HasMatchingVectorIndexImpl(int db_num, absl::string_view key,
                                const InternedStringPtr *interned_key_hint,
                                const InternedStringPtr &attribute_identifier,
                                KeyObjGetter &&get_key_obj, size_t vector_size,
                                bool require_tracked) {
  vmsdk::VerifyMainThread();
  const auto subscriptions =
      KeyspaceEventManager::Instance().GetMatchingSubscriptions(
          key, VALKEYMODULE_NOTIFY_ALL, db_num);
  if (subscriptions.empty()) {
    return false;
  }
  InternedStringPtr interned_key;
  for (const auto *sub : subscriptions) {
    bool has_candidate_index = false;
    for (const auto *index : sub->GetVectorIndexes()) {
      if (index->GetInternedAttributeIdentifier() != attribute_identifier ||
          index->GetVectorDataSize() != vector_size) {
        continue;
      }
      if (require_tracked) {
        const InternedStringPtr &lookup_key =
            interned_key_hint
                ? *interned_key_hint
                : (interned_key
                       ? interned_key
                       : (interned_key = StringInternStore::Intern(key)));
        if (!index->IsTracked(lookup_key)) {
          continue;
        }
      }
      has_candidate_index = true;
      break;
    }
    if (!has_candidate_index) {
      continue;
    }
    // An empty key may be logically expired: its type is unknown, not wrong.
    ValkeyModuleKey *key_obj = get_key_obj();
    if (key_obj &&
        ValkeyModule_KeyType(key_obj) != VALKEYMODULE_KEYTYPE_EMPTY &&
        !sub->GetAttributeDataType().IsProperType(key_obj)) {
      continue;
    }
    return true;
  }
  return false;
}

}  // namespace

bool VectorRegistry::ShouldRetainMissingVector(
    int db_num, const RegistryKey &search_key,
    const data_model::AttributeDataType &attribute_data_type) {
  if (!hash_vector_sharing_ ||
      attribute_data_type !=
          data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH) {
    return false;
  }
  auto db_it = tracked_vectors_.find(db_num);
  if (db_it == tracked_vectors_.end() || !db_it->second.contains(search_key)) {
    return false;
  }
  vmsdk::ValkeySelectDbGuard db_guard(ctx_.get(), db_num);
  auto key_str = vmsdk::MakeUniqueValkeyString(search_key.key->Str());
  auto key_obj = vmsdk::MakeUniqueValkeyOpenKey(
      ctx_.get(), key_str.get(),
      VALKEYMODULE_OPEN_KEY_NOEFFECTS | VALKEYMODULE_READ);
  // A key that is not visible may be logically expired, and a hash whose field
  // is not visible may hold it in a logically expired field. Either may still
  // reference the record, so keep it until the key is deleted.
  return !key_obj ||
         ValkeyModule_KeyType(key_obj.get()) == VALKEYMODULE_KEYTYPE_HASH;
}

bool VectorRegistry::IsEraseTrackedRecordSafe(
    int db_num, const RegistryKey &search_key, absl::string_view vector_str,
    const data_model::AttributeDataType &attribute_data_type) {
  vmsdk::VerifyMainThread();
  if (vector_str.empty()) {
    return true;
  }
  if (!hash_vector_sharing_ ||
      attribute_data_type !=
          data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH) {
    return true;
  }
  auto key_str = vmsdk::MakeUniqueValkeyString(search_key.key->Str());
  vmsdk::ValkeySelectDbGuard db_guard(ctx_.get(), db_num);
  auto key_obj = vmsdk::MakeUniqueValkeyOpenKey(
      ctx_.get(), key_str.get(),
      VALKEYMODULE_OPEN_KEY_NOEFFECTS | VALKEYMODULE_READ);
  if (!key_obj) {
    return false;
  }
  auto attribute_identifier_str =
      vmsdk::MakeUniqueValkeyString(search_key.attribute_identifier->Str());
  // A field that is not visible may be logically expired and still reference
  // the record.
  return GetHashFieldRefState(key_obj.get(), attribute_identifier_str.get()) ==
         HashFieldRefState::kUnshared;
}

bool VectorRegistry::ShareWithValkey(
    int db_num, const InternedStringPtr &key,
    absl::string_view attribute_identifier,
    const indexes::VectorRecord &vector_record, size_t vector_size,
    const data_model::AttributeDataType &attribute_data_type) {
  vmsdk::VerifyMainThread();
  if (!hash_vector_sharing_ ||
      attribute_data_type !=
          data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH) {
    return false;
  }
  auto key_str = vmsdk::MakeUniqueValkeyString(key->Str());
  vmsdk::ValkeySelectDbGuard db_guard(ctx_.get(), db_num);
  auto key_obj = vmsdk::MakeUniqueValkeyOpenKey(
      ctx_.get(), key_str.get(),
      VALKEYMODULE_OPEN_KEY_NOEFFECTS | VALKEYMODULE_WRITE);
  if (!key_obj) {
    return false;
  }
  auto attribute_identifier_str =
      vmsdk::MakeUniqueValkeyString(attribute_identifier);
  if (GetHashFieldRefState(key_obj.get(), attribute_identifier_str.get()) !=
      HashFieldRefState::kUnshared) {
    return false;
  }

  if (ForceHashSharingError.GetValue() ||
      ValkeyModule_HashSetStringRef(
          key_obj.get(), attribute_identifier_str.get(),
          vector_record.GetRawVector(), vector_size) != VALKEYMODULE_OK) {
    ++stats_.hash_sharing_errors;
    return false;
  }
  ++stats_.hash_sharing_hits;
  return true;
}

const VectorRegistry::Stats &VectorRegistry::GetStats() const {
  vmsdk::VerifyMainThread();
  size_t total_entries = 0;
  for (const auto &[_, db_map] : tracked_vectors_) {
    total_entries += db_map.size();
  }
  stats_.entry_cnt = total_entries;
  return stats_;
}

void VectorRegistry::OnFlushDB(const ValkeyModuleFlushInfo *flush_info) {
  vmsdk::VerifyMainThread();
  if (!flush_info || flush_info->dbnum == -1) {
    tracked_keys_by_db_.clear();
    tracked_vectors_.clear();
    pending_unshares_.clear();
    deferred_unshares_.clear();
    return;
  }
  tracked_keys_by_db_.erase(flush_info->dbnum);
  tracked_vectors_.erase(flush_info->dbnum);
  pending_unshares_.erase(flush_info->dbnum);
  deferred_unshares_.erase(flush_info->dbnum);
}

void VectorRegistry::OnSwapDB(const ValkeyModuleSwapDbInfo *swap_info) {
  vmsdk::VerifyMainThread();
  if (!swap_info || swap_info->dbnum_first == swap_info->dbnum_second) {
    return;
  }
  int db_num1 = swap_info->dbnum_first;
  int db_num2 = swap_info->dbnum_second;
  auto swap_dbs = [db_num1, db_num2](auto &map) {
    auto it1 = map.find(db_num1);
    auto it2 = map.find(db_num2);
    if (it1 == map.end() && it2 == map.end()) {
      return;
    }
    if (it1 != map.end() && it2 != map.end()) {
      std::swap(it1->second, it2->second);
    } else if (it1 != map.end()) {
      auto entries = std::move(it1->second);
      map.erase(it1);
      map.emplace(db_num2, std::move(entries));
    } else {
      auto entries = std::move(it2->second);
      map.erase(it2);
      map.emplace(db_num1, std::move(entries));
    }
  };
  swap_dbs(tracked_vectors_);
  swap_dbs(tracked_keys_by_db_);
  swap_dbs(pending_unshares_);
  swap_dbs(deferred_unshares_);
}

bool VectorRegistry::UnshareWithValkey(
    ValkeyModuleKey *key_obj, absl::string_view attribute_identifier,
    const indexes::VectorRecord &vector_record, size_t vector_size) {
  vmsdk::VerifyMainThread();
  if (!hash_vector_sharing_ || !key_obj) {
    return false;
  }
  auto attr_str = vmsdk::MakeUniqueValkeyString(attribute_identifier);
  return UnshareWithValkey(key_obj, attr_str.get(), vector_record, vector_size);
}

bool VectorRegistry::UnshareWithValkey(
    ValkeyModuleKey *key_obj, ValkeyModuleString *attr_str,
    const indexes::VectorRecord &vector_record, size_t vector_size) {
  vmsdk::VerifyMainThread();
  if (!hash_vector_sharing_ || !key_obj) {
    return false;
  }
  switch (GetHashFieldRefState(key_obj, attr_str)) {
    case HashFieldRefState::kMissing:
      return false;
    case HashFieldRefState::kUnshared:
      return true;
    case HashFieldRefState::kShared:
      break;
  }
  auto raw_vec = vector_record.GetRawVector();
  auto val_str =
      vmsdk::MakeUniqueValkeyString(absl::string_view(raw_vec, vector_size));
  // HashSet returns the number of existing fields it updated, so replacing
  // the shared field returns 1; 0 means the copy did not happen.
  return ValkeyModule_HashSet(key_obj, VALKEYMODULE_HASH_NONE, attr_str,
                              val_str.get(), nullptr) > 0;
}

void VectorRegistry::OnKeyDeleted(int db_num, absl::string_view key) {
  vmsdk::VerifyMainThread();
  EraseTrackedRecordsForKey(db_num, key);
}

void VectorRegistry::EraseTrackedRecordsForKey(int db_num,
                                               absl::string_view key) {
  auto db_it = tracked_keys_by_db_.find(db_num);
  if (db_it == tracked_keys_by_db_.end()) {
    return;
  }
  auto key_it = db_it->second.find(key);
  if (key_it == db_it->second.end()) {
    return;
  }
  auto interned_key = key_it->first.Materialize();
  std::vector<InternedStringPtr> attrs;
  attrs.reserve(key_it->second.size());
  for (const auto &borrowed_attr : key_it->second) {
    attrs.push_back(borrowed_attr.Materialize());
  }
  for (const auto &attr : attrs) {
    EraseTrackedRecord(db_num,
                       {.key = interned_key, .attribute_identifier = attr});
  }
}

void VectorRegistry::MoveKey(
    int src_db_num, const InternedStringPtr &src_key, int dst_db_num,
    ValkeyModuleString *dst_key,
    const absl::flat_hash_map<InternedStringPtr, VectorRegistry::Action>
        &actions) {
  vmsdk::VerifyMainThread();
  auto dst_key_view = vmsdk::ToStringView(dst_key);

  // If moving/renaming onto a different key, any pre-existing tracked records
  // at the destination key belonged to the overwritten key and must be purged.
  if (src_db_num != dst_db_num || src_key->Str() != dst_key_view) {
    EraseTrackedRecordsForKey(dst_db_num, dst_key_view);
  }

  if (actions.empty() ||
      tracked_vectors_.find(src_db_num) == tracked_vectors_.end()) {
    return;
  }

  InternedStringPtr interned_dst_key;
  vmsdk::UniqueValkeyOpenKey key_obj;
  for (const auto &[attr, action] : actions) {
    RegistryKey src_search_key{
        .key = src_key,
        .attribute_identifier = attr,
    };
    ErasePendingUnshare(src_db_num, src_search_key);
    auto record = ExtractTrackedRecord(src_db_num, src_key, attr);
    if (!record) {
      continue;
    }
    if (HasPendingUnshares()) {
      if (!interned_dst_key) {
        interned_dst_key = StringInternStore::Intern(dst_key_view);
      }
      ErasePendingUnshare(
          dst_db_num,
          RegistryKey{.key = interned_dst_key, .attribute_identifier = attr});
    }
    if (action == Action::kMove) {
      if (!interned_dst_key) {
        interned_dst_key = StringInternStore::Intern(dst_key_view);
      }
      RegistryKey dst_search_key{
          .key = interned_dst_key,
          .attribute_identifier = attr,
      };
      // Transfer the tracked vector record to the destination database and key.
      tracked_vectors_[dst_db_num].insert_or_assign(dst_search_key, *record);
      AddToTrackedKeysIndex(dst_db_num, dst_search_key);
    } else if (hash_vector_sharing_) {
      // The attribute is no longer indexed at destination; materialize the
      // vector payload back to Valkey before untracking it.
      if (!key_obj) {
        vmsdk::ValkeySelectDbGuard db_guard(ctx_.get(), dst_db_num);
        key_obj = vmsdk::MakeUniqueValkeyOpenKey(
            ctx_.get(), dst_key,
            VALKEYMODULE_OPEN_KEY_NOEFFECTS | VALKEYMODULE_WRITE);
      }
      int key_type = key_obj ? ValkeyModule_KeyType(key_obj.get())
                             : VALKEYMODULE_KEYTYPE_EMPTY;
      if (key_type == VALKEYMODULE_KEYTYPE_HASH &&
          UnshareWithValkey(key_obj.get(), attr->Str(), record->vector_record,
                            record->size)) {
        continue;
      }
      if (key_type != VALKEYMODULE_KEYTYPE_HASH &&
          key_type != VALKEYMODULE_KEYTYPE_EMPTY) {
        continue;
      }
      // The hash may still reference the record: the field or the key is not
      // visible, possibly logically expired, or the copy failed. Keep the
      // record under the new name until the key is deleted.
      if (!interned_dst_key) {
        interned_dst_key = StringInternStore::Intern(dst_key_view);
      }
      RegistryKey dst_search_key{
          .key = interned_dst_key,
          .attribute_identifier = attr,
      };
      tracked_vectors_[dst_db_num].insert_or_assign(dst_search_key, *record);
      AddToTrackedKeysIndex(dst_db_num, dst_search_key);
    }
  }
}

bool VectorRegistry::HasMatchingVectorIndex(
    int db_num, absl::string_view key,
    const InternedStringPtr &attribute_identifier, ValkeyModuleKey *key_obj,
    size_t vector_size, bool require_tracked) const {
  return HasMatchingVectorIndexImpl(
      db_num, key, /*interned_key_hint=*/nullptr, attribute_identifier,
      [key_obj]() { return key_obj; }, vector_size, require_tracked);
}

void VectorRegistry::RemoveIndexKeys(
    int db_num, const InternedStringPtr &attribute_identifier,
    absl::Span<const InternedStringPtr> keys) {
  vmsdk::VerifyMainThread();
  if (keys.empty()) {
    return;
  }
  auto db_it = tracked_vectors_.find(db_num);
  if (db_it == tracked_vectors_.end()) {
    return;
  }
  const auto &db_tracked = db_it->second;
  auto &db_pending = pending_unshares_[db_num];
  auto def_it = deferred_unshares_.find(db_num);

  for (const auto &key : keys) {
    RegistryKey rk{
        .key = key,
        .attribute_identifier = attribute_identifier,
    };
    if (db_tracked.contains(rk)) {
      if (def_it != deferred_unshares_.end()) {
        def_it->second.erase(rk);
      }
      db_pending.insert(std::move(rk));
    }
  }
  if (def_it != deferred_unshares_.end() && def_it->second.empty()) {
    deferred_unshares_.erase(def_it);
  }

  if (db_pending.empty()) {
    pending_unshares_.erase(db_num);
    return;
  }
  ProcessPendingUnshares(options::GetVectorUnshareBatchSize().GetValue());
}

void VectorRegistry::RemoveIndexKeys(
    int db_num, const InternedStringPtr &attribute_identifier,
    vmsdk::HugeFlatHashMap<uint64_t, InternedStringPtr> keys) {
  vmsdk::VerifyMainThread();
  if (keys.empty()) {
    return;
  }
  auto db_it = tracked_vectors_.find(db_num);
  if (db_it == tracked_vectors_.end()) {
    return;
  }
  const auto &db_tracked = db_it->second;
  auto &db_pending = pending_unshares_[db_num];
  auto def_it = deferred_unshares_.find(db_num);

  for (auto &[_, key] : keys) {
    RegistryKey rk{
        .key = std::move(key),
        .attribute_identifier = attribute_identifier,
    };
    if (db_tracked.contains(rk)) {
      if (def_it != deferred_unshares_.end()) {
        def_it->second.erase(rk);
      }
      db_pending.insert(std::move(rk));
    }
  }
  if (def_it != deferred_unshares_.end() && def_it->second.empty()) {
    deferred_unshares_.erase(def_it);
  }

  if (db_pending.empty()) {
    pending_unshares_.erase(db_num);
    return;
  }
  ProcessPendingUnshares(options::GetVectorUnshareBatchSize().GetValue());
}

size_t VectorRegistry::ProcessPendingUnshares(uint32_t batch_size) {
  vmsdk::VerifyMainThread();
  if (in_process_pending_unshares_ || !HasPendingUnshares() ||
      batch_size == 0) {
    return 0;
  }
  in_process_pending_unshares_ = true;
  auto reset_guard =
      absl::MakeCleanup([this]() { in_process_pending_unshares_ = false; });

  struct PendingItem {
    int db_num;
    RegistryKey key;
  };
  std::vector<PendingItem> batch;
  batch.reserve(std::min<size_t>(batch_size, GetPendingUnsharesCount()));
  auto extract_from_pending = [&]() {
    for (auto db_it = pending_unshares_.begin();
         db_it != pending_unshares_.end() && batch.size() < batch_size;) {
      int db_num = db_it->first;
      auto &pending_keys = db_it->second;
      size_t batch_start = batch.size();
      for (auto it = pending_keys.begin();
           it != pending_keys.end() && batch.size() < batch_size;) {
        batch.push_back(PendingItem{
            .db_num = db_num,
            .key = *it,
        });
        pending_keys.erase(it++);
      }
      size_t erased = batch.size() - batch_start;
      if (pending_keys.empty()) {
        pending_unshares_.erase(db_it++);
      } else {
        if (erased > 0 && pending_keys.NeedsMigration()) {
          pending_keys.MigrateSome(
              std::min<size_t>(erased, vmsdk::HugeMapCronMigrateBatch()));
        }
        ++db_it;
      }
    }
  };
  extract_from_pending();
  if (batch.size() < batch_size && pending_unshares_.empty() &&
      !deferred_unshares_.empty()) {
    // Promote globally once pending_unshares_ drains so fresh ready keys in
    // any DB run before retrying already-deferred busy keys.
    pending_unshares_.swap(deferred_unshares_);
    extract_from_pending();
  }

  size_t processed = 0;
  std::vector<PendingItem> deferred_items;
  std::optional<vmsdk::ValkeySelectDbGuard> db_guard;
  int active_db = -1;
  InternedStringPtr cached_attr;
  vmsdk::UniqueValkeyString cached_attr_str;
  for (auto &item : batch) {
    int db_num = item.db_num;
    const auto &rk = item.key;
    ++processed;

    auto tracked_db_it = tracked_vectors_.find(db_num);
    if (tracked_db_it == tracked_vectors_.end()) {
      continue;
    }
    auto tracked_it = tracked_db_it->second.find(rk);
    if (tracked_it == tracked_db_it->second.end()) {
      continue;
    }
    vmsdk::UniqueValkeyString key_str;
    vmsdk::UniqueValkeyOpenKey key_obj;
    bool key_opened = false;
    auto ensure_key_open = [&]() -> ValkeyModuleKey * {
      if (!key_opened) {
        if (!db_guard || active_db != db_num) {
          db_guard.reset();
          db_guard.emplace(ctx_.get(), db_num);
          active_db = db_num;
        }
        key_str = vmsdk::MakeUniqueValkeyString(rk.key->Str());
        key_obj = vmsdk::MakeUniqueValkeyOpenKey(
            ctx_.get(), key_str.get(),
            VALKEYMODULE_OPEN_KEY_NOEFFECTS | VALKEYMODULE_WRITE);
        key_opened = true;
      }
      return key_obj.get();
    };
    if (HasMatchingVectorIndexImpl(db_num, rk.key->Str(), &rk.key,
                                   rk.attribute_identifier, ensure_key_open,
                                   tracked_it->second.size,
                                   /*require_tracked=*/true)) {
      continue;
    }
    if (tracked_it->second.vector_record.RefCount() > 1) {
      deferred_items.push_back(std::move(item));
      continue;
    }
    if (hash_vector_sharing_) {
      // Copy before calling into Valkey so the vector bytes stay alive through
      // UnshareWithValkey and no tracked_vectors_ iterator is held across
      // ValkeyModule_HashSet (which can trigger synchronous keyspace hooks).
      auto record = tracked_it->second;
      ValkeyModuleKey *open_key = ensure_key_open();
      // A key that cannot be opened for write but can be read exists and is
      // busy: retry it in a later batch. One that cannot be read either may be
      // logically expired, like an empty key below.
      if (!open_key) {
        if (vmsdk::MakeUniqueValkeyOpenKey(
                ctx_.get(), key_str.get(),
                VALKEYMODULE_OPEN_KEY_NOEFFECTS | VALKEYMODULE_READ)) {
          deferred_items.push_back(std::move(item));
        }
        continue;
      }
      // A key that is not visible may be logically expired and still
      // reference the record; it is erased when the key is deleted.
      int key_type = ValkeyModule_KeyType(open_key);
      if (key_type == VALKEYMODULE_KEYTYPE_EMPTY) {
        continue;
      }
      // Likewise a field that is not visible, or a failed copy.
      if (key_type == VALKEYMODULE_KEYTYPE_HASH) {
        if (cached_attr != rk.attribute_identifier) {
          cached_attr = rk.attribute_identifier;
          cached_attr_str = vmsdk::MakeUniqueValkeyString(cached_attr->Str());
        }
        if (!UnshareWithValkey(open_key, cached_attr_str.get(),
                               record.vector_record, record.size)) {
          continue;
        }
      }
    }
    ExtractTrackedRecord(db_num, rk.key, rk.attribute_identifier);
  }

  // Park deferred items in deferred_unshares_ so ready items remaining in
  // pending_unshares_ are processed first instead of starving behind fixed
  // SwissTable slots.
  if (!batch.empty() && deferred_items.size() == batch.size()) {
    ++stats_.unshare_stalled_batches;
    VMSDK_LOG_EVERY_N_SEC(WARNING, ctx_.get(), 60)
        << "Vector unshare made no progress: all " << batch.size()
        << " items in the batch are still referenced or busy, "
        << GetPendingUnsharesCount() << " other unshares wait";
  }
  for (auto &deferred : deferred_items) {
    deferred_unshares_[deferred.db_num].insert(std::move(deferred.key));
  }

  return processed;
}

size_t VectorRegistry::GetPendingUnsharesCount() const {
  vmsdk::VerifyMainThread();
  size_t count = 0;
  for (const auto &[_, pending_keys] : pending_unshares_) {
    count += pending_keys.size();
  }
  for (const auto &[_, deferred_keys] : deferred_unshares_) {
    count += deferred_keys.size();
  }
  return count;
}

void VectorRegistry::OnServerCronCallback(ValkeyModuleCtx *ctx,
                                          ValkeyModuleEvent eid,
                                          uint64_t subevent, void *data) {
  vmsdk::VerifyMainThread();
  // Drain every db's tables, so they finish even without traffic.
  if (vmsdk::HugeMapAdvisoryMigrationEnabled()) {
    size_t n = vmsdk::HugeMapCronMigrateBatch();
    for (auto &[_, tracked] : tracked_vectors_) {
      if (tracked.NeedsMigration()) {
        tracked.MigrateSome(n);
      }
    }
    for (auto &[_, keys] : tracked_keys_by_db_) {
      if (keys.NeedsMigration()) {
        keys.MigrateSome(n);
      }
    }
    for (auto &[_, pending] : pending_unshares_) {
      if (pending.NeedsMigration()) {
        pending.MigrateSome(n);
      }
    }
    for (auto &[_, deferred] : deferred_unshares_) {
      if (deferred.NeedsMigration()) {
        deferred.MigrateSome(n);
      }
    }
  }
  if (!HasPendingUnshares()) {
    return;
  }
  ProcessPendingUnshares(options::GetVectorUnshareBatchSize().GetValue());
}

}  // namespace valkey_search
