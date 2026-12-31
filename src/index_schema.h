/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEX_SCHEMA_H_
#define VALKEYSEARCH_SRC_INDEX_SCHEMA_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/blocking_counter.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/time.h"
#include "absl/types/span.h"
#include "gtest/gtest_prod.h"
#include "src/attribute.h"
#include "src/attribute_data.h"
#include "src/attribute_data_type.h"
#include "src/expr/expr.h"
#include "src/index_schema.pb.h"
#include "src/indexes/index_base.h"
#include "src/indexes/text/language_registry.h"
#include "src/indexes/text/text_index.h"
#include "src/indexes/vector_base.h"
#include "src/keyspace_event_manager.h"
#include "src/query/fanout_shape_stats.h"
#include "src/rdb_serialization.h"
#include "src/utils/string_interning.h"
#include "vmsdk/src/blocked_client.h"
#include "vmsdk/src/command_parser.h"
#include "vmsdk/src/huge/flat_hash_map.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/thread_pool.h"
#include "vmsdk/src/time_sliced_mrmw_mutex.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::query {
struct SearchParameters;
}  // namespace valkey_search::query

namespace valkey_search {
bool ShouldBlockClient(ValkeyModuleCtx *ctx, bool inside_multi_exec,
                       bool from_backfill);

inline absl::Status GenerateIndexNotFoundError(int db_num,
                                               absl::string_view name) {
  return absl::NotFoundError(absl::StrFormat(
      "Index with name '%s' not found in database %d", name, db_num));
}

using Key = InternedStringPtr;
using MutationSequenceNumber = uint64_t;
using RDBLoadFunc = void *(*)(ValkeyModuleIO *, int);
using FreeFunc = void (*)(void *);
using FieldMaskPredicate = uint64_t;

struct AttributeInfo {
  explicit AttributeInfo(uint16_t pos, uint64_t size)
      : position_(pos), size_(size) {}
  ~AttributeInfo() = default;

  inline uint16_t GetPosition() const {
    return static_cast<uint16_t>(position_);
  }
  inline void SetPosition(uint16_t pos) { position_ = pos; }
  inline uint64_t GetSize() const { return size_; }
  inline void SetSize(uint64_t size) { size_ = size; }

 private:
  // Attribute position within the IndexSchema::attribute_size_vec_ property.
  uint64_t position_ : 16;
  uint64_t size_ : 48;
};

class IndexSchema : public KeyspaceEventSubscription,
                    public expr::Expression::CompileContext,
                    public std::enable_shared_from_this<IndexSchema> {
 public:
  static constexpr float kDefaultDocumentScore = 1.0f;

  struct IndexKeyInfo {
    MutationSequenceNumber mutation_sequence_number_{0};
    float document_score{kDefaultDocumentScore};
  };

  // Transparent functors so GetDocumentScore() can probe with a borrowed key.
  using IndexKeyInfoMap =
      vmsdk::HugeFlatHashMap<Key, IndexKeyInfo, InternedStringPtrHash,
                             InternedStringPtrEq>;

  struct InfoIndexPartitionData {
    uint64_t num_docs;
    uint64_t num_records;
    uint64_t hash_indexing_failures;
    uint64_t backfill_scanned_count;
    uint64_t backfill_db_size;
    uint64_t backfill_inqueue_tasks;
    float backfill_complete_percent;
    bool backfill_in_progress;
    uint64_t mutation_queue_size;
    uint64_t recent_mutations_queue_delay;
    std::string state;
  };

  struct Stats {
    template <typename T>
    struct ResultCnt {
      T failure_cnt{0};
      T success_cnt{0};
      T skipped_cnt{0};
    };
    ResultCnt<std::atomic<uint64_t>> subscription_remove;
    ResultCnt<std::atomic<uint64_t>> subscription_modify;
    ResultCnt<std::atomic<uint64_t>> subscription_add;
    std::atomic<uint32_t> document_cnt{0};
    std::atomic<uint32_t> backfill_inqueue_tasks{0};
    // Written only during index-time FILTER evaluation, which runs on the
    // main thread, so it is a plain integer.
    // Number of documents excluded from the index because they did not satisfy
    // the FILTER expression.
    uint64_t filter_rejected_keys{0};
    uint64_t mutation_queue_size_ ABSL_GUARDED_BY(mutex_){0};
    absl::Duration mutations_queue_delay_ ABSL_GUARDED_BY(mutex_);
    mutable absl::Mutex mutex_;

    // Single interface to get all stats data
    InfoIndexPartitionData GetStats() const;
  };
  std::shared_ptr<IndexSchema> GetSharedPtr() { return shared_from_this(); }
  std::weak_ptr<IndexSchema> GetWeakPtr() { return weak_from_this(); }

  static absl::StatusOr<std::shared_ptr<IndexSchema>> Create(
      ValkeyModuleCtx *ctx, const data_model::IndexSchema &index_schema_proto,
      vmsdk::ThreadPool *mutations_thread_pool, bool skip_attributes,
      bool reload);
  ~IndexSchema() override;
  absl::StatusOr<std::shared_ptr<indexes::IndexBase>> GetIndex(
      absl::string_view attribute_alias) const;
  inline bool HasTextOffsets() const { return with_offsets_; }
  inline uint32_t GetMinStemSize() const { return min_stem_size_; }
  inline FieldMaskPredicate GetStemTextFieldMask() const {
    return stem_text_field_mask_;
  }
  const absl::flat_hash_set<std::string> &GetAllTextIdentifiers(
      bool with_suffix) const;
  FieldMaskPredicate GetAllTextFieldMask(bool with_suffix) const;
  void UpdateTextFieldMasksForIndex(const std::string &identifier,
                                    indexes::IndexBase *index);
  absl::flat_hash_set<std::string> GetTextIdentifiersByFieldMask(
      FieldMaskPredicate field_mask) const;
  virtual absl::StatusOr<std::string> GetIdentifier(
      absl::string_view attribute_alias) const;
  absl::StatusOr<AttributePosition> GetAttributePositionByAlias(
      absl::string_view attribute_alias) const;
  absl::StatusOr<AttributePosition> GetAttributePositionByIdentifier(
      absl::string_view identifier) const;
  absl::StatusOr<std::string> GetAlias(absl::string_view identifier) const;
  absl::StatusOr<vmsdk::UniqueValkeyString> DefaultReplyScoreAs(
      absl::string_view attribute_alias) const;
  absl::Status AddIndex(absl::string_view attribute_alias,
                        absl::string_view identifier,
                        std::shared_ptr<indexes::IndexBase> index,
                        AttributeOptions options = {});

  void RespondWithInfo(ValkeyModuleCtx *ctx) const;

  inline const AttributeDataType &GetAttributeDataType() const override {
    return *attribute_data_type_;
  }

  inline const std::vector<std::string> &GetKeyPrefixes() const override {
    return subscribed_key_prefixes_;
  }

  std::vector<const indexes::VectorBase *> GetVectorIndexes() const override;

  inline const std::string &GetName() const { return name_; }
  inline int GetDBNum() const { return db_num_; }
  inline const std::optional<uint16_t> &GetSingleSlotNumber() const {
    return single_slot_number_;
  }
  inline float GetScore() const { return score_; }
  inline const std::string &GetScoreField() const {
    CHECK(score_field_.has_value())
        << "GetScoreField() called without HasScoreField() guard";
    return score_field_.value();
  }
  inline bool HasScoreField() const { return score_field_.has_value(); }
  float GetDocumentScore(BorrowedInternedStringPtr key) const
      ABSL_SHARED_LOCKS_REQUIRED(time_sliced_mutex_) {
    const auto &index_key_info = GetIndexKeyInfo();
    auto itr = index_key_info.find(key);
    if (itr == index_key_info.end()) {
      return score_;
    }
    return itr->second.document_score;
  }
  // Main-thread read, which must not wait on the time-sliced mutex: every
  // writer of index_key_info_ takes mutated_records_mutex_, so a short hold of
  // it suffices.
  float GetDocumentScoreLocked(BorrowedInternedStringPtr key) const
      ABSL_LOCKS_EXCLUDED(mutated_records_mutex_) {
    absl::MutexLock lock(&mutated_records_mutex_);
    auto itr = index_key_info_.find(key);
    return itr == index_key_info_.end() ? score_ : itr->second.document_score;
  }

  void CreateTextIndexSchema() {
    auto language = indexes::text::LanguageRegistry::Instance().Get(language_);
    CHECK(language != nullptr)
        << "Unregistered language: " << data_model::Language_Name(language_);
    text_index_schema_ = std::make_shared<indexes::text::TextIndexSchema>(
        std::move(language), punctuation_, stop_words_, with_offsets_,
        min_stem_size_);
    // BM25's N is the count of ALL indexed docs, not just text-bearing keys.
    // IndexSchema owns text_index_schema_, so `this` outlives the callback; the
    // scoring hot path already holds time_sliced_mutex_ in read phase when this
    // runs, so reading index_key_info_ needs no extra lock.
    text_index_schema_->SetTotalDocsProvider(
        [this]() ABSL_NO_THREAD_SAFETY_ANALYSIS -> uint32_t {
          return index_key_info_.size();
        });
  }
  std::shared_ptr<indexes::text::TextIndexSchema> GetTextIndexSchema() const {
    return text_index_schema_;
  }
  inline uint64_t GetFingerprint() const { return fingerprint_; }
  inline uint32_t GetVersion() const { return version_; }
  inline const std::optional<uint32_t> &GetQueryTimeoutMs() const {
    return query_timeout_ms_;
  }

  inline void SetFingerprint(uint64_t fingerprint) {
    fingerprint_ = fingerprint;
  }
  inline void SetVersion(uint32_t version) { version_ = version; }

  void OnKeyspaceNotification(ValkeyModuleCtx *ctx, int type, const char *event,
                              ValkeyModuleString *key) override;

  uint32_t PerformBackfill(ValkeyModuleCtx *ctx, uint32_t batch_size);

  // Migrates the schemas that requested it. Called from server cron.
  static void MigrateRequestedHugeMaps(size_t n);

  bool IsBackfillInProgress() const {
    auto &backfill_job = backfill_job_.Get();
    return backfill_job.has_value() &&
           (!backfill_job->IsScanDone() || stats_.backfill_inqueue_tasks > 0);
  }

  float GetBackfillPercent() const;
  absl::string_view GetStateForInfo() const;
  uint64_t CountRecords() const;

  int GetAttributeCount() const { return attributes_.size(); }
  int GetTagAttributeCount() const;
  int GetNumericAttributeCount() const;
  int GetVectorAttributeCount() const;
  int GetTextAttributeCount() const;
  int GetTextItemCount() const;

  virtual absl::Status RDBSave(SafeRDB *rdb) const;
  absl::Status SaveIndexExtension(RDBChunkOutputStream output) const;
  absl::Status LoadIndexExtension(ValkeyModuleCtx *ctx,
                                  RDBChunkInputStream input);
  static absl::StatusOr<vmsdk::ValkeyVersion> GetMinVersion(
      const google::protobuf::Any &metadata);
  absl::Status ValidateIndex() const;

  static absl::StatusOr<std::shared_ptr<IndexSchema>> LoadFromRDB(
      ValkeyModuleCtx *ctx, vmsdk::ThreadPool *mutations_thread_pool,
      std::unique_ptr<data_model::IndexSchema> index_schema_proto,
      SupplementalContentIter &&supplemental_iter);

  bool IsInDB(int db_num) const override { return db_num_ == db_num; }
  bool IsInCurrentDB(ValkeyModuleCtx *ctx) const override;

  virtual void OnSwapDB(ValkeyModuleSwapDbInfo *swap_db_info);
  virtual void OnLoadingEnded(ValkeyModuleCtx *ctx);

  inline const Stats &GetStats() const { return stats_; }
  // What this index's cluster fan-outs have learned about its query shapes,
  // for bounding per-shard content (query/fanout_content_bounding.h). Shared:
  // a fan-out in flight records into it, and must not keep the index alive.
  const std::shared_ptr<query::fanout::ShapeStats> &GetFanoutShapeStats()
      const {
    return fanout_shape_stats_;
  }
  void ProcessSingleMutationAsync(ValkeyModuleCtx *ctx, bool from_backfill,
                                  const Key &key,
                                  vmsdk::StopWatch *delay_capturer);
  std::unique_ptr<data_model::IndexSchema> ToProto() const;
  using MutatedAttributes = absl::flat_hash_map<std::string, AttributeData>;
  struct DocumentMutation {
    using AttributeData = valkey_search::AttributeData;
    std::optional<MutatedAttributes> attributes;
    std::vector<vmsdk::BlockedClient> blocked_clients;
    // Queries waiting for this mutation to complete
    std::vector<std::unique_ptr<query::SearchParameters>> waiting_queries;
    MutationSequenceNumber sequence_number{0};
    std::vector<uint8_t> weighted_buffer;
    bool consume_in_progress{false};
    bool from_backfill{false};
    bool from_multi{false};
    float document_score{kDefaultDocumentScore};
  };
  vmsdk::TimeSlicedMRMWMutex &GetTimeSlicedMutex()
      ABSL_LOCK_RETURNED(time_sliced_mutex_) {
    return time_sliced_mutex_;
  }
  void MarkAsDestructing();
  bool IsMarkedDestructing() const { return is_destructing_.load(); }
  void ProcessMultiQueue();
  uint64_t GetBackfillScannedKeyCount() const;
  uint64_t GetBackfillDbSize() const;
  InfoIndexPartitionData GetInfoIndexPartitionData() const;
  // Check neighbors for contention with in-flight mutations by comparing
  // sequence numbers. Only neighbors whose db and index sequence numbers
  // differ are checked against the mutation queue. If contention is found,
  // params is moved into the mutation queue and true is returned.
  // Otherwise params is untouched and false is returned.
  bool PerformKeyContentionCheck(
      absl::Span<const indexes::Neighbor> neighbors,
      std::unique_ptr<query::SearchParameters> &&params)
      ABSL_LOCKS_EXCLUDED(mutated_records_mutex_);

  // Blocks until the in-flight mutations of `neighbors` are indexed, or
  // `deadline` passes (false). For queries that reply synchronously and so
  // cannot be parked in the mutation queue by PerformKeyContentionCheck.
  // While the writer pool is suspended for a fork, applies them on the
  // calling thread instead, taking time_sliced_mutex_ as writer.
  bool WaitForContendedKeys(const std::vector<indexes::Neighbor> &neighbors,
                            absl::Time deadline)
      ABSL_LOCKS_EXCLUDED(mutated_records_mutex_, time_sliced_mutex_);

  static absl::Status TextInfoCmd(ValkeyModuleCtx *ctx,
                                  vmsdk::ArgsIterator &itr);
  // Tracks what one key contributes to the per-attribute byte totals, which are
  // indexed by attribute position.
  struct DbKeyInfo {
    MutationSequenceNumber mutation_sequence_number_{0};

    // Subtracts this key's recorded contributions from `totals` and forgets
    // them.
    void RemoveContributions(std::vector<uint64_t> &totals) {
      for (const auto &attr_info : attr_info_vec_) {
        CHECK(attr_info.GetPosition() < totals.size());
        totals[attr_info.GetPosition()] -= attr_info.GetSize();
      }
      attr_info_vec_.clear();
    }

    // Adds the lengths of `mutated_attributes` to `totals` and records them as
    // this key's contributions. `resolve_position` maps an attribute name to
    // its position. Previous contributions must have been removed.
    template <typename ResolvePosition>
    void RecordContributions(const MutatedAttributes &mutated_attributes,
                             ResolvePosition &&resolve_position,
                             std::vector<uint64_t> &totals) {
      for (const auto &[name, data] : mutated_attributes) {
        const uint16_t position = resolve_position(name);
        CHECK(position < totals.size()) << "Invalid attribute position found";
        const size_t data_len = data.GetLength();
        if (!data.IsNull()) {
          attr_info_vec_.emplace_back(position, data_len);
        }
        totals[position] += data_len;
      }
      attr_info_vec_.shrink_to_fit();
    }

   private:
    std::vector<AttributeInfo> attr_info_vec_;
  };

  // REQUIRES: time_sliced_mutex_ held in read phase
  void PopulateIndexMutationSequenceNumbers(
      std::vector<indexes::Neighbor> &neighbors) const
      ABSL_SHARED_LOCKS_REQUIRED(time_sliced_mutex_) {
    const auto &index_key_info = GetIndexKeyInfo();
    for (auto &n : neighbors) {
      auto itr = index_key_info.find(n.external_id);
      CHECK(itr != index_key_info.end())
          << "Key not found: "
          << vmsdk::config::RedactIfNeeded(n.external_id->Str());
      n.sequence_number = itr->second.mutation_sequence_number_;
    }
  }

  size_t GetDbKeyInfoSize() const { return db_key_info_.Get().size(); }

  // Same as GetDbMutationSequenceNumber, for callers that may legitimately ask
  // about a key the index no longer tracks: a mutation that deleted the key
  // erases its entry, and asking about one of those is a question, not a bug.
  std::optional<MutationSequenceNumber> TryGetDbMutationSequenceNumber(
      const Key &key) const {
    const auto &map = db_key_info_.Get();
    auto itr = map.find(key);
    if (itr == map.end()) {
      return std::nullopt;
    }
    return itr->second.mutation_sequence_number_;
  }

  MutationSequenceNumber GetDbMutationSequenceNumber(const Key &key) const {
    auto itr = db_key_info_.Get().find(key);
    CHECK(itr != db_key_info_.Get().end())
        << "Key not found: " << vmsdk::config::RedactIfNeeded(key->Str());
    return itr->second.mutation_sequence_number_;
  }

  // Accessor for global key map (for negation queries)
  // REQUIRES: time_sliced_mutex_ held in read phase
  // index_key_info_ is written only in the write phase while holding
  // mutated_records_mutex_, so holding either lock is enough to read it.
  // Clang's analysis cannot express "either lock", so this is the one
  // read-phase path exempt from it; callers are still checked for
  // time_sliced_mutex_.
  const IndexKeyInfoMap &GetIndexKeyInfo() const ABSL_SHARED_LOCKS_REQUIRED(
      time_sliced_mutex_) ABSL_NO_THREAD_SAFETY_ANALYSIS {
    return index_key_info_;
  }

  // REQUIRES: time_sliced_mutex_ held in read phase
  size_t GetIndexKeyInfoSize() const
      ABSL_SHARED_LOCKS_REQUIRED(time_sliced_mutex_) {
    return GetIndexKeyInfo().size();
  }

  // Main-thread read, which must not wait on the time-sliced mutex: every
  // writer of index_key_info_ takes mutated_records_mutex_, so a short hold of
  // it suffices.
  size_t GetIndexKeyInfoSizeLocked() const
      ABSL_LOCKS_EXCLUDED(mutated_records_mutex_) {
    absl::MutexLock lock(&mutated_records_mutex_);
    return index_key_info_.size();
  }

  // Unit test only
  void SetDbMutationSequenceNumber(const Key &key,
                                   MutationSequenceNumber sequence_number) {
    db_key_info_.Get()[key].mutation_sequence_number_ = sequence_number;
  }
  // Unit test only
  void SetIndexMutationSequenceNumber(const Key &key,
                                      MutationSequenceNumber sequence_number)
      ABSL_NO_THREAD_SAFETY_ANALYSIS {
    index_key_info_[key].mutation_sequence_number_ = sequence_number;
  }

  /**
   * @brief Computes the total size of attributes, optionally filtered by
   * indexer type.
   */
  inline uint64_t GetSize(std::optional<indexes::IndexerType>
                              indexer_type_filter = std::nullopt) const {
    if (!indexer_type_filter.has_value()) {
      // No filter
      return std::accumulate(attributes_indexed_data_size_.begin(),
                             attributes_indexed_data_size_.end(), 0);
    }

    uint64_t total_size{0};
    for (const auto &[_, attr] : attributes_) {
      if (attr.GetIndex()->GetIndexerType() == indexer_type_filter.value()) {
        total_size += attributes_indexed_data_size_[attr.GetPosition()];
      }
    }
    return total_size;
  }
  /**
   * @brief Returns the total size of attributes matching the specified filter.
   *
   * Return the size of the first attribute that satisfies the given
   * filter criteria. If the filter is empty, returns the total size of all
   * attributes.
   *
   * @return The total size of matching attributes, or 0 if no attributes match
   *         the filter.
   */
  inline uint64_t GetSize(absl::string_view attribute_alias_filter = "") const {
    if (attribute_alias_filter.empty()) {
      return GetSize(std::nullopt);
    }

    for (const auto &[_, attr] : attributes_) {
      if (attr.GetAlias() == attribute_alias_filter) {
        return attributes_indexed_data_size_[attr.GetPosition()];
      }
    }
    return 0;
  }

  const absl::flat_hash_map<std::string, Attribute> &GetAttributes() const {
    return attributes_;
  }

  // Compile the FILTER against the current attributes. Separate from Create()
  // because the RDB path only has its attributes once the supplemental
  // content has been read. Idempotent; a no-op when there is no FILTER.
  absl::Status CompileFilter();
  bool HasFilter() const { return compiled_filter_ != nullptr; }
  const std::string &GetFilterExpression() const {
    return filter_expression_str_;
  }

  // CompileContext interface
  absl::StatusOr<std::unique_ptr<expr::Expression::AttributeReference>>
  MakeReference(absl::string_view name, bool create) override;
  absl::StatusOr<expr::Value> GetParam(absl::string_view s) const override;
  bool UseFilterComparisonSemantics() const override { return true; }

  // Returns attributes sorted by alias (map key) for deterministic ordering.
  // Use this instead of iterating attributes_ directly in any serialization
  // path (RDB, FT.INFO, protobuf).
  std::vector<
      std::reference_wrapper<const std::pair<const std::string, Attribute>>>
  GetSortedAttributes() const;

 protected:
  IndexSchema(ValkeyModuleCtx *ctx,
              const data_model::IndexSchema &index_schema_proto,
              std::unique_ptr<AttributeDataType> attribute_data_type,
              vmsdk::ThreadPool *mutations_thread_pool, bool reload);
  absl::Status Init(ValkeyModuleCtx *ctx);

 private:
  vmsdk::UniqueValkeyDetachedThreadSafeContext detached_ctx_;
  absl::flat_hash_map<std::string, Attribute> attributes_;
  absl::flat_hash_map<std::string, std::string> identifier_to_alias_;
  KeyspaceEventManager *keyspace_event_manager_;
  std::vector<std::string> subscribed_key_prefixes_;
  std::unique_ptr<AttributeDataType> attribute_data_type_;
  std::string name_;
  int db_num_{0};
  std::optional<uint16_t> single_slot_number_;
  data_model::Language language_{data_model::LANGUAGE_ENGLISH};
  std::string punctuation_;
  bool with_offsets_{true};
  std::vector<std::string> stop_words_;
  uint32_t min_stem_size_{4};
  float score_{kDefaultDocumentScore};
  std::optional<std::string> score_field_;
  std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema_;
  // Precomputed text field information for searches
  uint64_t all_text_field_mask_{0ULL};
  uint64_t suffix_text_field_mask_{0ULL};
  uint64_t stem_text_field_mask_{0ULL};  // Tracks fields with stemming enabled
  absl::flat_hash_set<std::string> all_text_identifiers_;
  absl::flat_hash_set<std::string> suffix_text_identifiers_;
  bool loaded_v2_{false};
  uint64_t fingerprint_{0};
  uint32_t version_{0};
  bool skip_initial_scan_{false};
  std::optional<uint32_t> query_timeout_ms_;

  std::string filter_expression_str_;
  std::unique_ptr<expr::Expression> compiled_filter_;

  vmsdk::ThreadPool *mutations_thread_pool_{nullptr};
  std::vector<uint64_t> attributes_indexed_data_size_;

  InternedStringHashMap<DocumentMutation> tracked_mutated_records_
      ABSL_GUARDED_BY(mutated_records_mutex_);
  std::atomic<bool> is_destructing_{false};
  mutable absl::Mutex mutated_records_mutex_;

  MutationSequenceNumber schema_mutation_sequence_number_{0};
  vmsdk::MainThreadAccessGuard<vmsdk::HugeFlatHashMap<Key, DbKeyInfo>>
      db_key_info_;  // Mainthread.

  // For proper sequencing and thread-safety, we separate reads/writes into
  // the corresponding time slice mutex phases. Within the write phase,
  // exclusion is provided by mutated_records_mutex_.
  IndexKeyInfoMap index_key_info_ ABSL_GUARDED_BY(mutated_records_mutex_);

  // Callable from any thread; the request is served by server cron.
  // `to_front` continues a migration ahead of the other queued work.
  void RequestHugeMapMigration(bool to_front = false);
  void MigrateHugeMaps(size_t n);
  bool IndexKeyInfoNeedsMigration() const ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void RequestIndexMigration(const std::shared_ptr<indexes::IndexBase> &index,
                             bool to_front = false)
      ABSL_LOCKS_EXCLUDED(migrating_indexes_mutex_);
  void MigrateWriterMaps(size_t n)
      ABSL_LOCKS_EXCLUDED(migrating_indexes_mutex_);
  absl::Mutex migrating_indexes_mutex_;
  // Indexes whose maps need migration, drained by MigrateWriterMaps().
  std::deque<std::shared_ptr<indexes::IndexBase>> migrating_indexes_
      ABSL_GUARDED_BY(migrating_indexes_mutex_);
  // This schema is in the migration request list.
  std::atomic<bool> huge_map_migration_requested_{false};
  // A MigrateWriterMaps() task is queued or running.
  std::atomic<bool> writer_migration_scheduled_{false};

  struct BackfillJob {
    BackfillJob() = delete;
    BackfillJob(ValkeyModuleCtx *ctx, absl::string_view name, int db_num);
    bool IsScanDone() const { return scan_ctx.get() == nullptr; }
    void MarkScanAsDone() {
      scan_ctx.reset();
      cursor.reset();
    }
    vmsdk::UniqueValkeyDetachedThreadSafeContext scan_ctx;
    vmsdk::UniqueValkeyScanCursor cursor;
    uint64_t scanned_key_count{0};
    uint64_t db_size;
    vmsdk::StopWatch stopwatch;
    bool paused_by_oom{false};
  };

  vmsdk::MainThreadAccessGuard<std::optional<BackfillJob>> backfill_job_;

  mutable Stats stats_;
  const std::shared_ptr<query::fanout::ShapeStats> fanout_shape_stats_ =
      std::make_shared<query::fanout::ShapeStats>();

  void ProcessKeyspaceNotification(ValkeyModuleCtx *ctx,
                                   ValkeyModuleString *key, bool from_backfill);

  void ProcessMutation(ValkeyModuleCtx *ctx,
                       MutatedAttributes &mutated_attributes,
                       const Key &interned_key, bool from_backfill,
                       bool is_delete,
                       float document_score = kDefaultDocumentScore);
  bool ScheduleMutation(bool from_backfill, const Key &key,
                        vmsdk::ThreadPool::Priority priority,
                        absl::BlockingCounter *blocking_counter);
  void EnqueueMultiMutation(const Key &key);
  // Drains the multi/exec queue on the calling thread, for when the mutations
  // thread pool is suspended.
  void ProcessMultiQueueInline();
  void DrainMutationQueue(ValkeyModuleCtx *ctx) const
      ABSL_LOCKS_EXCLUDED(mutated_records_mutex_);

  void SyncProcessMutation(ValkeyModuleCtx *ctx,
                           MutatedAttributes &mutated_attributes,
                           const Key &key)
      ABSL_SHARED_LOCKS_REQUIRED(time_sliced_mutex_);
  // Processes a single attribute mutation. Returns true if the attribute's
  // value was invalid data (not conforming to the field's type), which the
  // caller may use to drop the whole key (Redisearch-compatible behavior).
  bool ProcessAttributeMutation(ValkeyModuleCtx *ctx,
                                const Attribute &attribute, const Key &key,
                                AttributeData &&data)
      ABSL_SHARED_LOCKS_REQUIRED(time_sliced_mutex_);
  // Removes the key from every attribute index (and the schema-level text
  // index). Used to implement the Redisearch-compatible behavior of dropping
  // the entire key when any field contains invalid data.
  void RemoveKeyFromAllIndexes(ValkeyModuleCtx *ctx, const Key &key)
      ABSL_SHARED_LOCKS_REQUIRED(time_sliced_mutex_);
  static void BackfillScanCallback(ValkeyModuleCtx *ctx,
                                   ValkeyModuleString *keyname,
                                   ValkeyModuleKey *key, void *privdata);
  bool DeleteIfNotInValkeyDict(ValkeyModuleCtx *ctx, ValkeyModuleString *key,
                               const Attribute &attribute);
  vmsdk::BlockedClientCategory GetBlockedCategoryFromProto() const;
  // Checks if a key is known to the schema: in db_key_info_, in-flight in the
  // mutation tracker, or tracked/untracked by any underlying index.
  // REQUIRES: Valkey Main Thread.
  bool IsKeyTracked(const Key &key) const
      ABSL_LOCKS_EXCLUDED(mutated_records_mutex_);
  bool InTrackedMutationRecords(const Key &key,
                                const std::string &identifier) const;
  bool TrackMutatedRecord(ValkeyModuleCtx *ctx, const Key &key,
                          MutatedAttributes &&mutated_attributes,
                          MutationSequenceNumber sequence_number,
                          bool from_backfill, bool block_client,
                          bool from_multi,
                          float document_score = kDefaultDocumentScore)
      ABSL_LOCKS_EXCLUDED(mutated_records_mutex_);

  size_t ComputeWeightedBufferSize(const MutatedAttributes &attributes) const;

  // REQUIRES: time_sliced_mutex_ held in write phase
  std::optional<MutatedAttributes> ConsumeTrackedMutatedAttribute(
      const Key &key, bool first_time)
      ABSL_SHARED_LOCKS_REQUIRED(time_sliced_mutex_)
          ABSL_LOCKS_EXCLUDED(mutated_records_mutex_);

  size_t GetMutatedRecordsSize() const
      ABSL_LOCKS_EXCLUDED(mutated_records_mutex_);
  /**
   * @brief Updates the database key information entry for a given key.
   *
   * This method updates or removes an entry in the internal database key
   * information map, tracking attribute sizes and maintaining the global index
   * size. It increments the schema mutation sequence number for versioning and
   * ensures thread safety by verifying execution on the main thread.
   *
   * @param ctx Pointer to the ValkeyModuleCtx (Valkey module context) for
   * accessing module operations.
   * @param mutated_attributes A collection of attributes that have been
   * modified, where each attribute consists of a name and associated data.
   * @param interned_key The interned key object representing the database key
   * being updated.
   * @param from_backfill Boolean flag indicating whether this update originates
   * from a backfill operation (currently unused in the implementation but may
   * affect future behavior).
   * @param is_delete Boolean flag indicating whether this is a delete
   * operation; if true, the key entry is removed from the map.
   *
   * @return MutationSequenceNumber The sequence number assigned to this
   * mutation, representing the order in which this update occurred within the
   * schema.
   */
  MutationSequenceNumber UpdateDbInfoKey(
      ValkeyModuleCtx *ctx, const MutatedAttributes &mutated_attributes,
      const Key &interned_key, bool from_backfill, bool is_delete);
  mutable vmsdk::TimeSlicedMRMWMutex time_sliced_mutex_;
  vmsdk::MainThreadAccessGuard<std::deque<Key>> multi_mutations_keys_;
  vmsdk::MainThreadAccessGuard<bool> schedule_multi_exec_processing_{false};

  // Evaluates the compiled FILTER expression for a document. `open_key` is the
  // still-open key of the document (may be null for a deleted key) and `key` is
  // its name; both let references to fields not declared in the schema read
  // their values directly off the key (HASH only). Runs on the main thread.
  bool EvaluateFilter(const MutatedAttributes &mutated_attributes,
                      ValkeyModuleCtx *ctx, ValkeyModuleKey *open_key,
                      absl::string_view key) const;

  FRIEND_TEST(IndexSchemaRDBTest, SaveAndLoad);
  FRIEND_TEST(IndexSchemaRDBTest, SaveAndLoadWithVectorSharing);
  FRIEND_TEST(IndexSchemaRDBTest, ComprehensiveSkipLoadTest);
  friend class IndexSchemaFriendTest;
  FRIEND_TEST(IndexSchemaFriendTest, ConsistencyTest);
  FRIEND_TEST(IndexSchemaFriendTest, FlatConsistencyTest);
  FRIEND_TEST(IndexSchemaFriendTest, MutatedAttributes);
  FRIEND_TEST(IndexSchemaFriendTest, WeightedBuffer);
  FRIEND_TEST(IndexSchemaFriendTest, WaitForContendedKeysWhileSuspended);
  FRIEND_TEST(IndexSchemaFriendTest, WaitForContendedKeysUntilApplied);
  FRIEND_TEST(IndexSchemaFriendTest, WaitForContendedKeysDeadlineWhileBlocked);
  FRIEND_TEST(IndexSchemaFriendTest, MutatedAttributesSanity);
  FRIEND_TEST(IndexSchemaFriendTest, InvalidDataDropsKey);
  FRIEND_TEST(IndexSchemaFriendTest,
              InTrackedMutationRecordsAfterConsumeNoCrash);
  // Orphan multi/exec key is skipped on save (test-only access).
  FRIEND_TEST(IndexSchemaFriendTest, OrphanMultiKeySkippedOnSave);
  FRIEND_TEST(ValkeySearchTest, Info);
  FRIEND_TEST(OnSwapDBCallbackTest, OnSwapDBCallback);
};

}  // namespace valkey_search

#endif  // VALKEYSEARCH_SRC_INDEX_SCHEMA_H_
