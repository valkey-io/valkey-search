/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/rdb_serialization.h"

#include <cstddef>
#include <cstdlib>
#include <memory>
#include <string>
#include <utility>

#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/time/clock.h"
#include "src/metrics.h"
#include "src/rdb_section.pb.h"
#include "src/valkey_search.h"
#include "src/version.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

absl::flat_hash_map<data_model::RDBSectionType, RDBSectionCallbacks>
    kRegisteredRDBSectionCallbacks = {};

absl::StatusOr<std::unique_ptr<data_model::SupplementalContentChunk>>
SupplementalContentChunkIter::Next() {
  if (curr_chunk_.ok()) {
    std::unique_ptr<data_model::SupplementalContentChunk> result =
        std::move(*curr_chunk_);
    ReadNextChunk();
    return result;
  }
  return curr_chunk_.status();
}

void SupplementalContentChunkIter::ReadNextChunk() {
  if (done_) {
    curr_chunk_ = absl::NotFoundError("No more elements remaining");
    return;
  }
  auto serialized_chunk = rdb_->LoadString();
  if (!serialized_chunk.ok()) {
    curr_chunk_ = absl::InternalError(
        "IO error while reading serialized SupplementalContentChunk from "
        "RDB");
    return;
  }
  curr_chunk_ = std::make_unique<data_model::SupplementalContentChunk>();
  if (!(*curr_chunk_)
           ->ParseFromString(vmsdk::ToStringView(serialized_chunk->get()))) {
    curr_chunk_ = absl::InternalError(
        "Failed to deserialize "
        "SupplementalContentChunk read from RDB");
    return;
  }
  done_ = !(*curr_chunk_)->has_binary_content();
}

absl::StatusOr<std::unique_ptr<data_model::SupplementalContentHeader>>
SupplementalContentIter::Next() {
  if (remaining_ == 0) {
    return absl::NotFoundError("No more supplemental content chunks");
  }
  VMSDK_ASSIGN_OR_RETURN(auto serialized_supplemental_content_header,
                         rdb_->LoadString(),
                         _ << "IO error while reading serialized "
                              "SupplementalContentHeader from RDB");
  auto result = std::make_unique<data_model::SupplementalContentHeader>();
  if (!result->ParseFromString(
          vmsdk::ToStringView(serialized_supplemental_content_header.get()))) {
    return absl::InternalError(
        "Failed to deserialize SupplementalContentHeader read from RDB");
  }
  remaining_--;
  return result;
}

absl::StatusOr<std::unique_ptr<data_model::RDBSection>> RDBSectionIter::Next() {
  VMSDK_ASSIGN_OR_RETURN(
      auto serialized_rdb_section, rdb_->LoadString(),
      _ << "IO error while reading serialized RDBSection from RDB");
  auto result = std::make_unique<data_model::RDBSection>();
  if (!result->ParseFromString(
          std::string(vmsdk::ToStringView(serialized_rdb_section.get())))) {
    return absl::InternalError(
        "Failed to deserialize RDBSection read from RDB");
  }
  remaining_--;
  curr_supplemental_count_ = result->supplemental_count();
  return result;
}

absl::StatusOr<std::unique_ptr<std::string>> RDBChunkInputStream::LoadChunk() {
  if (!iter_.HasNext()) {
    return absl::NotFoundError("No more elements remaining");
  }
  VMSDK_ASSIGN_OR_RETURN(auto result, iter_.Next());
  return std::unique_ptr<std::string>(result->release_binary_content());
}

absl::Status RDBChunkOutputStream::SaveChunk(const char *data, size_t len) {
  if (closed_) {
    return absl::InternalError("RDBChunkOutputStream is closed");
  }
  data_model::SupplementalContentChunk chunk;
  chunk.set_binary_content(std::string(data, len));
  std::string serialized_string;
  if (!chunk.SerializeToString(&serialized_string)) {
    return absl::InternalError("Failed to serialize chunk to string");
  }
  VMSDK_RETURN_IF_ERROR(rdb_->SaveStringBuffer(serialized_string));
  return absl::OkStatus();
}

absl::Status RDBChunkOutputStream::Close() {
  if (closed_) {
    return absl::InternalError("RDBChunkOutputStream is already closed");
  }
  /* Empty string represents an EOF */
  std::string serialized_string = "";
  VMSDK_RETURN_IF_ERROR(rdb_->SaveStringBuffer(serialized_string));
  closed_ = true;
  return absl::OkStatus();
}

void RegisterRDBCallback(data_model::RDBSectionType type,
                         RDBSectionCallbacks callbacks) {
  vmsdk::VerifyMainThread();
  kRegisteredRDBSectionCallbacks[type] = std::move(callbacks);
}
void ClearRDBCallbacks() { kRegisteredRDBSectionCallbacks.clear(); }

absl::Status PerformRDBLoad(ValkeyModuleCtx *ctx, SafeRDB *rdb, int encver) {
  // Parse the header
  if (encver != kCurrentEncVer) {
    return absl::InternalError(absl::StrFormat(
        "Unable to load RDB with encoding version %d, we only support %d",
        encver, kCurrentEncVer));
  }
  VMSDK_ASSIGN_OR_RETURN(
      auto rdb_version_int, rdb->LoadUnsigned(),
      _ << "IO error reading semantic version from RDB. Failing RDB load.");
  auto rdb_version = vmsdk::ValkeyVersion(rdb_version_int);
  if (rdb_version > kModuleVersion) {
    return absl::InternalError(absl::StrCat(
        "ValkeySearch RDB contents require minimum version ", rdb_version,
        " and we are on ", kModuleVersion,
        ". If you are downgrading, ensure all feature usage on the new "
        "version of ValkeySearch is supported by this version and retry."));
  }

  VMSDK_ASSIGN_OR_RETURN(
      auto rdb_section_count, rdb->LoadUnsigned(),
      _ << "IO error reading RDB section count from RDB. Failing RDB load.");

  VMSDK_LOG(NOTICE, ctx) << "Loading RDB from version: " << rdb_version
                         << " with " << rdb_section_count << " sections.";

  // Initialize restore progress tracking
  auto rdb_load_start = absl::Now();
  Metrics::GetStats().rdb_restore_in_progress = true;
  Metrics::GetStats().rdb_restore_total_indexes = rdb_section_count;
  Metrics::GetStats().rdb_restore_completed_indexes = 0;
  Metrics::GetStats().rdb_restore_current_index_keys_total = 0;
  Metrics::GetStats().rdb_restore_current_index_keys_loaded = 0;
  // Clear progress tracking on every exit path (success or failure) so a
  // stale residual can't leak into the at-rest number_of_indexes metric.
  absl::Cleanup clear_restore_progress = [] {
    Metrics::GetStats().rdb_restore_in_progress = false;
  };

  // Load coordinator metadata after the index sections so collision handling
  // sees which indexes were restored from this snapshot.
  auto metadata_callback = kRegisteredRDBSectionCallbacks.find(
      data_model::RDB_SECTION_GLOBAL_METADATA);
  const bool defer_metadata =
      metadata_callback != kRegisteredRDBSectionCallbacks.end() &&
      metadata_callback->second.load_metadata;
  std::unique_ptr<data_model::RDBSection> metadata_section;
  absl::flat_hash_set<std::string> restored_db0_names;
  RDBSectionIter it(rdb, rdb_section_count);
  absl::Cleanup abandon_on_error = [&it] { it.Abandon(); };
  while (it.HasNext()) {
    VMSDK_ASSIGN_OR_RETURN(auto section, it.Next());

    if (defer_metadata &&
        section->type() == data_model::RDB_SECTION_GLOBAL_METADATA) {
      if (metadata_section || section->supplemental_count() != 0) {
        return absl::InvalidArgumentError("Invalid RDB metadata section");
      }
      VMSDK_RETURN_IF_ERROR(
          metadata_callback->second.validate_metadata(*section));
      metadata_section = std::move(section);
      continue;
    }
    if (kRegisteredRDBSectionCallbacks.contains(section->type())) {
      const auto &schema = section->index_schema_contents();
      if (defer_metadata &&
          section->type() == data_model::RDB_SECTION_INDEX_SCHEMA &&
          schema.db_num() == 0 && vmsdk::ParseDbTag(schema.name())) {
        restored_db0_names.insert(schema.name());
      }
      auto &load_callback =
          kRegisteredRDBSectionCallbacks.at(section->type()).load;
      VMSDK_RETURN_IF_ERROR(load_callback(ctx, std::move(section),
                                          it.IterateSupplementalContent()));
    } else {
      VMSDK_LOG(WARNING, ctx)
          << "Ignoring unknown RDB section with type "
          << data_model::RDBSectionType_Name(section->type());
      // Need to consume all supplemental data
      auto supp_it = it.IterateSupplementalContent();
      while (supp_it.HasNext()) {
        VMSDK_ASSIGN_OR_RETURN(auto _, supp_it.Next());
        auto chunk_it = supp_it.IterateChunks();
        while (chunk_it.HasNext()) {
          VMSDK_ASSIGN_OR_RETURN(auto _, chunk_it.Next());
        }
      }
    }
  }

  if (metadata_section) {
    VMSDK_RETURN_IF_ERROR(metadata_callback->second.load_metadata(
        ctx, std::move(metadata_section), restored_db0_names));
  }

  // Restore progress counters are cleared by clear_restore_progress above.
  Metrics::GetStats().rdb_last_restore_aux_load_duration_ms =
      absl::ToInt64Milliseconds(absl::Now() - rdb_load_start);

  return absl::OkStatus();
}

vmsdk::UniqueValkeyDetachedThreadSafeContext CreateRDBDetachedContext(
    ValkeyModuleIO *rdb) {
  /* Wrap the RDB context in a detached context to ensure we have a client. */
  auto ctx = ValkeyModule_GetContextFromIO(rdb);
  return vmsdk::MakeUniqueValkeyDetachedThreadSafeContext(ctx);
}

int AuxLoadCallback(ValkeyModuleIO *rdb, int encver, int when) {
  auto ctx = CreateRDBDetachedContext(rdb);
  SafeRDB safe_rdb(rdb);
  auto result = PerformRDBLoad(ctx.get(), &safe_rdb, encver);
  if (result.ok()) {
    Metrics::GetStats().rdb_load_success_cnt++;

    return VALKEYMODULE_OK;
  }
  Metrics::GetStats().rdb_load_failure_cnt++;
  VMSDK_LOG_EVERY_N_SEC(WARNING, ctx.get(), 0.1)
      << "Failed to load ValkeySearch aux section from RDB: "
      << result.message();
  return VALKEYMODULE_ERR;
}

absl::Status PerformRDBSave(ValkeyModuleCtx *ctx, SafeRDB *rdb, int when) {
  // Aggregate header information from save callbacks first
  int rdb_section_count = 0;
  vmsdk::ValkeyVersion min_version = 0;  // 0.0.0 by default
  absl::flat_hash_map<data_model::RDBSectionType, int> section_counts;
  for (auto &[type, callbacks] : kRegisteredRDBSectionCallbacks) {
    section_counts[type] = callbacks.section_count(ctx, when);
    if (section_counts[type] > 0) {
      auto this_version = callbacks.minimum_semantic_version(ctx, when);
      CHECK(this_version.ok());
      min_version = std::max(min_version, *this_version);
    }
    rdb_section_count += section_counts[type];
  }

  // Do nothing to satisfy AuxSave2 if there are no RDBSections.
  if (rdb_section_count == 0) {
    return absl::OkStatus();
  }

  VMSDK_LOG(NOTICE, ctx) << "Saving " << rdb_section_count
                         << " ValkeySearch RDB sections with minimum version "
                         << vmsdk::ValkeyVersion(min_version).ToString();

  // Save the header
  VMSDK_RETURN_IF_ERROR(rdb->SaveUnsigned(min_version.ToInt()));
  VMSDK_RETURN_IF_ERROR(rdb->SaveUnsigned(rdb_section_count));

  // Now do the save of the contents
  for (auto &section_count : section_counts) {
    if (section_count.second == 0) {
      continue;
    }
    VMSDK_RETURN_IF_ERROR(
        kRegisteredRDBSectionCallbacks[section_count.first].save(ctx, rdb,
                                                                 when));
  }

  return absl::OkStatus();
}

void AuxSaveCallback(ValkeyModuleIO *rdb, int when) {
  SafeRDB safe_rdb(rdb);
  auto ctx = ValkeySearch::Instance().GetBackgroundCtx();
  auto result = PerformRDBSave(ctx, &safe_rdb, when);
  if (result.ok()) {
    Metrics::GetStats().rdb_save_success_cnt++;
    return;
  }
  Metrics::GetStats().rdb_save_failure_cnt++;
  VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 0.1)
      << "Failed to save ValkeySearch aux section to RDB: " << result.message();
}

// This module type is used purely to get aux callbacks.
absl::Status RegisterModuleType(ValkeyModuleCtx *ctx) {
  static ValkeyModuleTypeMethods tm = {
      .version = VALKEYMODULE_TYPE_METHOD_VERSION,
      .rdb_load = [](ValkeyModuleIO *io, int encver) -> void * {
        DCHECK(false) << "Attempt to load ValkeySearch module type from RDB";
        return nullptr;
      },
      .rdb_save =
          [](ValkeyModuleIO *io, void *value) {
            DCHECK(false) << "Attempt to save ValkeySearch module type to RDB";
          },
      .aof_rewrite =
          [](ValkeyModuleIO *aof, ValkeyModuleString *key, void *value) {
            DCHECK(false)
                << "Attempt to rewrite ValkeySearch module type to AOF";
          },
      .free =
          [](void *value) {
            DCHECK(false) << "Attempt to free ValkeySearch module type object";
          },
      .aux_load = AuxLoadCallback,
      .aux_save_triggers = VALKEYMODULE_AUX_AFTER_RDB,
      .aux_save2 = AuxSaveCallback,
  };

  static ValkeyModuleType *kValkeySearchModuleType = nullptr;
  kValkeySearchModuleType = ValkeyModule_CreateDataType(
      ctx, kValkeySearchModuleTypeName.data(), kCurrentEncVer, &tm);
  if (!kValkeySearchModuleType) {
    return absl::InternalError(absl::StrCat(
        "failed to create ", kValkeySearchModuleTypeName, " type"));
  }
  return absl::OkStatus();
}

}  // namespace valkey_search
