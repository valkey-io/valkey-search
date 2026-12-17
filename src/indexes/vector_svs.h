/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_VECTOR_SVS_H_
#define VALKEYSEARCH_SRC_INDEXES_VECTOR_SVS_H_
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/container/node_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "src/attribute_data_type.h"
#include "src/index_schema.pb.h"
#include "src/indexes/vector_base.h"
#include "src/indexes/vector_type.h"
#include "src/rdb_serialization.h"
#include "src/utils/cancel.h"
#include "third_party/hnswlib/hnswlib.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

// Forward-declare the SVS opaque index handle so consumers of this header do
// not need the SVS C API include path. The full typedef lives in
// third_party/svs/bindings/c/include/svs/c/svs_c.h and is included only from
// vector_svs.cc.
extern "C" {
struct svs_index;
typedef struct svs_index *svs_index_h;
struct svs_threadpool_interface_ops;
struct svs_threadpool_interface;
}

namespace valkey_search::indexes {

#if defined(__linux__) && (defined(__x86_64__) || defined(__aarch64__))
// Threadpool vtable installed on every SVS builder: parallel_for runs on the
// calling thread, or across SvsMaintenanceThreads' width inside background
// maintenance. Exposed for the unit tests.
extern svs_threadpool_interface_ops kSvsThreadpoolOps;
extern svs_threadpool_interface kSvsThreadpoolIface;

// Threads for one consolidation, compaction or SQ8 conversion, from a
// server-wide budget of svs-maintenance-threads (the writer-thread count when
// 0), so indexes maintained at the same time split it instead of
// oversubscribing the host.
// Never waits: grants what is free, and at least the calling thread. For its
// lifetime, SVS's parallel_for on this thread spreads over width() threads.
class SvsMaintenanceThreads {
 public:
  // The budget (svs-maintenance-threads, or writer-threads when 0).
  static size_t Limit();
  // The width worth using on `index`: the budget, or fewer for a small index.
  static size_t Limit(svs_index_h index);
  explicit SvsMaintenanceThreads(size_t want);
  ~SvsMaintenanceThreads();
  SvsMaintenanceThreads(const SvsMaintenanceThreads &) = delete;
  SvsMaintenanceThreads &operator=(const SvsMaintenanceThreads &) = delete;
  size_t width() const { return width_; }

 private:
  ABSL_CONST_INIT static absl::Mutex mutex_;
  static size_t in_use_ ABSL_GUARDED_BY(mutex_);
  size_t width_ = 1;
  size_t saved_width_;
};
#endif

// Build-time configuration retained on the class so the first HSET can
// bootstrap the SVS index once it has an actual vector to build with;
// the SVS C API's svs_index_build_dynamic requires num_vectors > 0.
struct SVSBuildConfig {
  uint32_t graph_max_degree{0};
  uint32_t construction_window_size{0};
  uint32_t search_window_size{0};
  float alpha{0.0f};
  data_model::SVSCompressionType compression{data_model::SVS_COMPRESSION_NONE};
  // Element type of the input vectors; with COMPRESSION NONE, SVS stores
  // that type.
  data_model::VectorDataType input_type{data_model::VECTOR_DATA_TYPE_FLOAT32};
  // SVS allocation block for data and graph, sized from INITIAL_CAP.
  size_t blocksize_bytes{0};
  // INITIAL_CAP as given at FT.CREATE, reported by GetCapacity.
  uint32_t initial_cap{0};
  // For a compression that trains on the data (SQ8): the index stays
  // uncompressed until it holds this many vectors, then converts. 0 compresses
  // from the first add.
  uint32_t training_threshold{0};
};

// Routes SVS's default logger to the Valkey log. Call once at module load.
void InitSvsLogging();

// Background SVS maintenance in flight, so shutdown can wait for it: the
// writer pool allows its workers a short deadline to exit, and SVS can't
// interrupt a consolidation, which can run longer than that.
class SvsMaintenance {
 public:
  // Called at shutdown before the pools are joined. Tasks that haven't started
  // are skipped; returns once the running ones finish.
  static void Stop();
  // Marks a task as running; false once stopped, and the task must not run.
  static bool Begin();
  static void End();
  // True once Stop was called: a running task skips work that can wait.
  static bool Stopped();

 private:
  friend class VectorSVSTestPeer;
  ABSL_CONST_INIT static absl::Mutex mutex_;
  static int running_ ABSL_GUARDED_BY(mutex_);
  static bool stopped_ ABSL_GUARDED_BY(mutex_);
};

template <typename T>
class VectorSVS : public VectorType<T>,
                  public std::enable_shared_from_this<VectorSVS<T>> {
 protected:
  // VectorType<T> is a dependent base, so inherited names are not found by
  // unqualified lookup. Re-declare the ones used below.
  using VectorType<T>::resize_mutex_;
  using VectorType<T>::dimensions_;
  using VectorType<T>::normalize_;
  using VectorType<T>::space_;
  using VectorType<T>::CreateReply;
  using VectorType<T>::GetCapacity;
  using VectorType<T>::GetDataTypeSize;
  using VectorType<T>::GetVectorAllocator;
  using VectorType<T>::GetVectorDataSize;
  using VectorType<T>::GetVectorDataType;
  using VectorType<T>::IsValidSizeVector;
  using VectorType<T>::EmitDataTypeInfo;
  using VectorType<T>::SetProtoDataType;
  using VectorType<T>::Init;

 public:
  static absl::StatusOr<std::shared_ptr<VectorSVS<T>>> Create(
      const data_model::VectorIndex &vector_index_proto,
      absl::string_view attribute_identifier,
      data_model::AttributeDataType attribute_data_type,
      int db_num) ABSL_NO_THREAD_SAFETY_ANALYSIS;
  static absl::StatusOr<std::shared_ptr<VectorSVS<T>>> LoadFromRDB(
      ValkeyModuleCtx *ctx, const AttributeDataType *attribute_data_type,
      const data_model::VectorIndex &vector_index_proto,
      absl::string_view attribute_identifier,
      SupplementalContentChunkIter &&iter, int db_num,
      // Unused: SVS restores its key maps from the tracked-keys section.
      TrackedKeys *key_labels = nullptr) ABSL_NO_THREAD_SAFETY_ANALYSIS;
  ~VectorSVS() override;

  size_t GetCapacity() const override ABSL_NO_THREAD_SAFETY_ANALYSIS;

  // Defaults must match VectorBase::Search exactly.
  absl::StatusOr<std::vector<Neighbor>> Search(
      absl::string_view query, uint64_t count,
      cancel::Token &cancellation_token,
      std::unique_ptr<hnswlib::BaseFilterFunctor> filter = nullptr,
      std::optional<size_t> ef_runtime = std::nullopt,
      bool enable_partial_results = false) override
      ABSL_NO_THREAD_SAFETY_ANALYSIS;
  // Rejects vectors with non-finite components: SVS's graph search stalls on
  // NaN distances.
  bool IsValidVectorData(absl::string_view record) const override;
  absl::StatusOr<RangeResult> SearchRange(absl::string_view query,
                                          const RangeQuery &range,
                                          cancel::Token &cancellation_token)
      override ABSL_NO_THREAD_SAFETY_ANALYSIS;

 protected:
  absl::Status AddRecordImpl(uint64_t internal_id,
                             VectorRecord &&vector_record) override
      ABSL_LOCKS_EXCLUDED(resize_mutex_);
  absl::Status RemoveRecordImpl(uint64_t internal_id) override
      ABSL_LOCKS_EXCLUDED(resize_mutex_);
  absl::Status ModifyRecordImpl(uint64_t internal_id,
                                VectorRecord &&vector_record) override
      ABSL_LOCKS_EXCLUDED(resize_mutex_);
  void ToProtoImpl(data_model::VectorIndex *vector_index_proto) const override;
  int RespondWithInfoImpl(ValkeyModuleCtx *ctx) const override;
  absl::Status SaveIndexImpl(RDBChunkOutputStream chunked_out) const override;
  float ComputeDistance(
      absl::string_view query, const VectorRecord &vector_record,
      float query_magnitude) const override ABSL_NO_THREAD_SAFETY_ANALYSIS;
  VectorRecord &GetVectorLockFree(uint64_t internal_id) const override
      ABSL_NO_THREAD_SAFETY_ANALYSIS;
  // LoadFromRDB leaves this map empty (saves consolidate SVS's soft
  // deletes away), so every label LoadTrackedKeys re-encounters is new to
  // it; try_emplace instead of the base class's CHECK.
  VectorRecord &GetOrCreateVectorLockFree(uint64_t internal_id) override
      ABSL_LOCKS_EXCLUDED(label_mutex_);
  VectorRecord GetVector(uint64_t internal_id) const override
      ABSL_NO_THREAD_SAFETY_ANALYSIS;
  std::optional<hnswlib::tableint> GetAlgoIdLockFree(
      uint64_t internal_id) const override ABSL_NO_THREAD_SAFETY_ANALYSIS;
  uint64_t GetMaxLoadedLabel() const override ABSL_NO_THREAD_SAFETY_ANALYSIS;
  // Rebuilds the SVS index from the tracked vectors when LoadFromRDB skipped
  // a payload written by a different SVS version.
  absl::Status OnTrackedKeysLoaded() override
      ABSL_LOCKS_EXCLUDED(resize_mutex_, label_mutex_);
  size_t GetLabelCount() const override ABSL_NO_THREAD_SAFETY_ANALYSIS;

 private:
  VectorSVS(int dimensions, absl::string_view attribute_identifier,
            data_model::AttributeDataType attribute_data_type, int db_num);

#if defined(__linux__) && (defined(__x86_64__) || defined(__aarch64__))
  // Up to `count` nearest neighbors of `query` as (distance, label), shared by
  // Search and SearchRange. `filter` may be null and is not consumed.
  // `sq8_rerank` lets a converted SQ8 index re-rank its candidates with exact
  // distances (search.svs-sq8-rerank-candidates).
  absl::StatusOr<std::priority_queue<std::pair<float, hnswlib::labeltype>>>
  SearchKnn(absl::string_view query, uint64_t count,
            hnswlib::BaseFilterFunctor *filter,
            std::optional<size_t> ef_runtime,
            bool sq8_rerank) ABSL_NO_THREAD_SAFETY_ANALYSIS;

  // Adds one vector, building the index from it when there is no handle yet
  // (writer lock only for that first build, double-checked).
  absl::Status InsertVector(uint64_t internal_id, const float *fp32)
      ABSL_LOCKS_EXCLUDED(resize_mutex_);
  absl::Status AddPoint(uint64_t internal_id, const float *fp32)
      ABSL_SHARED_LOCKS_REQUIRED(resize_mutex_);
  // The configuration of the storage svs_index_ uses now: build_config_, or
  // its uncompressed form while compression_pending_.
  SVSBuildConfig StorageConfig() const;
  // Converts the index to build_config_'s compression once it holds
  // training_threshold vectors. SVS keeps the graph and calibrates the
  // compression on every vector in the index. A failed conversion is logged,
  // counted, and retried on the next add.
  void MaybeConvert() ABSL_LOCKS_EXCLUDED(resize_mutex_, label_mutex_);
  // Reclaims deleted slots once enough have been deleted, so update-heavy
  // workloads stay bounded. A FINE_GRAIN index consolidates and compacts in a
  // writer-pool task rather than in the deleting client's
  // request; SVS consolidates alongside writers and searches but compacts
  // exclusively. Any other index does both inline, exclusively.
  void MaybeConsolidate() ABSL_LOCKS_EXCLUDED(resize_mutex_, label_mutex_);
  // Runs one background pass, then schedules another if deletes that arrived
  // during it are already past the trigger.
  void ConsolidateConcurrently()
      ABSL_LOCKS_EXCLUDED(resize_mutex_, label_mutex_, consolidation_mutex_);
  // One background consolidate + compact; true if both ran and succeeded.
  bool ConsolidatePass()
      ABSL_LOCKS_EXCLUDED(resize_mutex_, label_mutex_, consolidation_mutex_);
  // FT.INFO's memory_bytes. SVS reports memory under its exclusive lock,
  // which waits for every search and write in flight, and FT.INFO runs on the
  // main thread. So this returns the last value and refreshes it in the
  // background (inline without a utility pool).
  size_t MemoryBytesForInfo() const;
  // Skipped while resize_mutex_ is held exclusively (a conversion, an inline
  // consolidation, a save) or a background consolidation runs.
  void RefreshMemoryBytes() const ABSL_NO_THREAD_SAFETY_ANALYSIS;
#endif

  // Concurrency: the index is built with SVS_SYNC_KIND_FINE_GRAIN and guards
  // itself, so SVS calls run under the reader side of resize_mutex_ (as in
  // VectorHNSW); the writer side is taken only to install the first handle.
  // label_to_record_ is guarded by label_mutex_ (acquired after resize_mutex_,
  // never held across an SVS call) and is a node_hash_map so references from
  // GetVector survive concurrent inserts. Search relies on the index-schema
  // phase gate, so GetVectorLockFree stays lock-free and the delete-then-add
  // gap inside modify is never observed.
  svs_index_h svs_index_ ABSL_GUARDED_BY(resize_mutex_){nullptr};
  // Mutations hold the reader side of resize_mutex_ when SVS guards the index
  // itself (SVS_SYNC_KIND_FINE_GRAIN, for built and restored indexes alike).
  // An index SVS reports as SVS_SYNC_KIND_NONE takes the writer side instead,
  // so its mutations stay serialized. Set once in LoadFromRDB before the
  // instance is published; read on every mutation.
  std::atomic<bool> mutations_exclusive_{false};
  // True while svs_index_ (or the index the next add builds) is uncompressed,
  // awaiting MaybeConvert. Written under the writer side of resize_mutex_;
  // atomic so adds can check it without the lock.
  std::atomic<bool> compression_pending_{false};
  // True while a FINE_GRAIN consolidation runs, so only one runs at a time.
  std::atomic<bool> consolidating_{false};
  // Held while SVS consolidates and compacts a FINE_GRAIN index in the
  // background (acquired after resize_mutex_).
  mutable absl::Mutex consolidation_mutex_ ABSL_ACQUIRED_AFTER(resize_mutex_);
  mutable std::atomic<size_t> memory_bytes_{0};
  mutable std::atomic<bool> memory_refresh_pending_{false};
  // Set by LoadFromRDB when the saved SVS payload was skipped; consumed by
  // OnTrackedKeysLoaded on the main thread before the index is published.
  bool rebuild_from_keyspace_{false};
  // Why this build can't create the index's storage (a compression from an
  // RDB or definition written by another build); empty when it can. Set in
  // Create. Such an index tracks its keys, fails searches with this reason,
  // and saves no payload, so a build that can rebuilds it from the keyspace.
  std::string unavailable_;
  // The SVS settings an index without storage was given, kept as received:
  // this build may not know all their fields (e.g. ones only another build
  // defines), and its saves must pass them on unchanged.
  data_model::SVSVamanaAlgorithm unavailable_settings_;
  SVSBuildConfig build_config_;
  mutable absl::Mutex label_mutex_ ABSL_ACQUIRED_AFTER(resize_mutex_);
  mutable absl::node_hash_map<uint64_t, VectorRecord> label_to_record_
      ABSL_GUARDED_BY(label_mutex_);
  // Ids whose keyspace vector at load differs from the one SVS indexed before
  // the save (a change still queued when a BGSAVE forked). GetVector reports
  // no record for them, so the replayed change reaches SVS instead of looking
  // unchanged. Cleared when the id's record is replaced or removed.
  absl::flat_hash_set<uint64_t> stale_after_load_ ABSL_GUARDED_BY(label_mutex_);
  // The saved vector hashes, by id, from LoadFromRDB until OnTrackedKeysLoaded
  // compares them with the keyspace.
  absl::flat_hash_map<uint64_t, uint64_t> saved_record_hashes_;
  // Ids deleted in SVS whose slots consolidation hasn't reclaimed yet, one
  // entry per deleted slot. Its size triggers consolidation; consolidation
  // and foreground saves (which consolidate) clear it. A delete racing a
  // consolidation can leave an extra entry, so it may over-count, never
  // under-count.
  mutable std::vector<uint64_t> deleted_ids_ ABSL_GUARDED_BY(label_mutex_);

  friend class VectorSVSTestPeer;
};

}  // namespace valkey_search::indexes
#endif  // VALKEYSEARCH_SRC_INDEXES_VECTOR_SVS_H_
