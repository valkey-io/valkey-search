/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/vector_base.h"

#include <sys/types.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "src/attribute_data_type.h"
#include "src/index_schema.h"
#include "src/index_schema.pb.h"
#include "src/indexes/bfloat16.h"
#include "src/indexes/fp16.h"
#include "src/indexes/index_base.h"
#include "src/indexes/numeric.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/tag.h"
#include "src/indexes/text/text_index.h"
#include "src/query/predicate.h"
#include "src/query/query_context.h"
#include "src/rdb_serialization.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search_options.h"
#include "src/vector_registry.h"
#include "third_party/hnswlib/hnswlib.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/status/status_macros.h"
#include "vmsdk/src/type_conversions.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search {

namespace indexes {

namespace {

// Tracked as a float, the type 1.1 and 1.2 read back from the RDB. Those
// versions cannot load a FLOAT64 index, so a FLOAT64 magnitude beyond the float
// range is clamped: converting it would be undefined behavior.
float TrackedMagnitude(const VectorRecord &vector_record) {
  return static_cast<float>(
      std::min(1.0 / vector_record.GetReciprocalMagnitude(),
               double{std::numeric_limits<float>::max()}));
}

}  // namespace

template <typename T>
MagnitudeOf<T> CalcReciprocalMagnitude(const T *src, size_t size) {
  // Accumulate in float even when T is 2 bytes: squaring a half-precision
  // value overflows its own exponent range well before it overflows float.
  using M = MagnitudeOf<T>;
  M sum_sq = 0;
  for (size_t i = 0; i < size; i++) {
    M v = static_cast<M>(src[i]);
    sum_sq += v * v;
  }
  return (sum_sq == 0) ? M{1} : (M{1} / std::sqrt(sum_sq));
}

template float CalcReciprocalMagnitude<float>(const float *, size_t);
template float CalcReciprocalMagnitude<float16>(const float16 *, size_t);
template float CalcReciprocalMagnitude<bfloat16>(const bfloat16 *, size_t);
template double CalcReciprocalMagnitude<double>(const double *, size_t);

template <typename T>
std::vector<char> NormalizeVector(absl::string_view record,
                                  MagnitudeOf<T> reciprocal_magnitude) {
  using M = MagnitudeOf<T>;
  if (ABSL_PREDICT_FALSE(reciprocal_magnitude == 0)) {
    reciprocal_magnitude = 1;
  }
  size_t dimensions = record.size() / sizeof(T);
  const T *src = reinterpret_cast<const T *>(record.data());
  std::vector<char> ret(record.size());
  T *dst = reinterpret_cast<T *>(ret.data());
  for (size_t i = 0; i < dimensions; i++) {
    // Scale in MagnitudeOf<T>, then round once back into T. Scaling in T would
    // double-round for the 2-byte types.
    dst[i] = static_cast<T>(reciprocal_magnitude * static_cast<M>(src[i]));
  }
  return ret;
}

template <typename T>
std::vector<char> NormalizeVector(absl::string_view record,
                                  MagnitudeOf<T> *magnitude) {
  MagnitudeOf<T> reciprocal_magnitude = CalcReciprocalMagnitude(
      reinterpret_cast<const T *>(record.data()), record.size() / sizeof(T));
  std::vector<char> ret = NormalizeVector<T>(record, reciprocal_magnitude);

  if (magnitude) {
    *magnitude = 1 / reciprocal_magnitude;
  }
  return ret;
}

template std::vector<char> NormalizeVector<float>(absl::string_view, float);
template std::vector<char> NormalizeVector<float16>(absl::string_view, float);
template std::vector<char> NormalizeVector<bfloat16>(absl::string_view, float);
template std::vector<char> NormalizeVector<double>(absl::string_view, double);
template std::vector<char> NormalizeVector<float>(absl::string_view, float *);
template std::vector<char> NormalizeVector<float16>(absl::string_view, float *);
template std::vector<char> NormalizeVector<bfloat16>(absl::string_view,
                                                     float *);
template std::vector<char> NormalizeVector<double>(absl::string_view, double *);

PrefilterEvaluator::PrefilterEvaluator(query::QueryContext &query_ctx,
                                       QueryOperations query_operations,
                                       const IndexSchema &index_schema,
                                       bool source_resolves_text)
    : query::Evaluator(query_operations),
      query_ctx_(query_ctx),
      index_schema_(index_schema),
      source_resolves_text_(source_resolves_text) {}

bool PrefilterEvaluator::Evaluate(const query::Predicate &predicate,
                                  const InternedStringPtr &key) {
  return EvaluateFull(predicate, key).matches;
}

query::EvaluationResult PrefilterEvaluator::EvaluateFull(
    const query::Predicate &predicate, const InternedStringPtr &key) {
  key_ = &key;
  // The evaluator outlives the key loop, so the lazily fetched per-key tree
  // must be dropped here or the next key would evaluate against this one's.
  per_key_index_fetched_ = false;
  auto res = predicate.Evaluate(*this);
  key_ = nullptr;
  return res;
}

const text::TextIndex *PrefilterEvaluator::PerKeyTextIndex() {
  if (!per_key_index_fetched_) {
    per_key_index_fetched_ = true;
    per_key_index_ = query_ctx_.PerKeyTextIndex(*key_);
  }
  return per_key_index_;
}

query::EvaluationResult PrefilterEvaluator::EvaluateTags(
    const query::TagPredicate &predicate) {
  CHECK(key_);
  return predicate.Evaluate(
      std::get<query::TagLeaf>(query_ctx_.GetOrResolve(&predicate)), *key_);
}

query::EvaluationResult PrefilterEvaluator::EvaluateNumeric(
    const query::NumericPredicate &predicate) {
  CHECK(key_);
  const auto *value = predicate.GetIndex()->GetValue(*key_);
  return predicate.Evaluate(value);
}

query::EvaluationResult PrefilterEvaluator::EvaluateText(
    const query::TextPredicate &predicate, bool require_positions) {
  CHECK(key_);
  return query::EvaluateTextLeaf(query_ctx_, predicate, *key_,
                                 require_positions,
                                 [this] { return PerKeyTextIndex(); });
}

query::EvaluationResult PrefilterEvaluator::EvaluateVectorRange(
    const query::VectorRangePredicate &predicate) {
  CHECK(key_);
  auto query_vector = predicate.GetQueryVector();
  if (query_vector.empty()) {
    return query::EvaluationResult(false);
  }
  auto index = index_schema_.GetIndex(predicate.GetAlias());
  if (!index.ok()) {
    return query::EvaluationResult(false);
  }
  auto *vector_index = dynamic_cast<VectorBase *>(index->get());
  if (!vector_index) {
    return query::EvaluationResult(false);
  }
  auto within = vector_index->IsWithinVectorRange(*key_, query_vector,
                                                  predicate.GetRadius());
  if (!within.ok() || !within->has_value()) {
    return query::EvaluationResult(false);
  }
  return query::EvaluationResult(true, within->value());
}

VectorBase::~VectorBase() {
  vmsdk::VerifyMainThread();
  VectorRegistry::Instance().RemoveIndexKeys(
      db_num_, interned_attribute_identifier_, std::move(key_by_internal_id_));
}

absl::StatusOr<RecordResult> VectorBase::AddRecord(const InternedStringPtr &key,
                                                   AttributeData &&data) {
  CHECK(data.IsVector());
  if (!IsValidSizeVector(data.GetLength())) {
    return RecordResult::kInvalidData;
  }
  auto vector_record = data.ConsumeVector();
  float magnitude = TrackedMagnitude(vector_record);
  VMSDK_ASSIGN_OR_RETURN(auto internal_id, TrackKey(key, magnitude));
  absl::Status add_result =
      AddRecordImpl(internal_id, std::move(vector_record));
  if (!add_result.ok()) {
    RemoveRecordDueToError(key, internal_id);
    return add_result;
  }
  return RecordResult::kAdded;
}

absl::StatusOr<uint64_t> VectorBase::GetInternalId(
    const InternedStringPtr &key) const {
  absl::ReaderMutexLock lock(&key_to_metadata_mutex_);
  auto it = tracked_metadata_by_key_.find(key);
  if (it == tracked_metadata_by_key_.end()) {
    return absl::InvalidArgumentError("Record was not found");
  }
  return it->second.internal_id;
}

absl::StatusOr<uint64_t> VectorBase::GetInternalIdDuringSearch(
    const InternedStringPtr &key) const {
  auto it = tracked_metadata_by_key_.find(key);
  if (it == tracked_metadata_by_key_.end()) {
    return absl::InvalidArgumentError("Record was not found");
  }
  return it->second.internal_id;
}

absl::StatusOr<InternedStringPtr> VectorBase::GetKeyDuringSearch(
    uint64_t internal_id) const {
  if (const auto *key = FindKeyDuringSearch(internal_id)) {
    return *key;
  }
  return absl::InvalidArgumentError("Record was not found");
}

absl::StatusOr<RecordResult> VectorBase::ModifyRecord(
    const InternedStringPtr &key, AttributeData &&data) {
  CHECK(data.IsVector());
  if (!IsValidSizeVector(data.GetLength())) {
    [[maybe_unused]] auto res =
        RemoveRecord(key, indexes::DeletionType::kRecord);
    return RecordResult::kInvalidData;
  }
  auto vector_record = data.ConsumeVector();
  float magnitude = TrackedMagnitude(vector_record);
  VMSDK_ASSIGN_OR_RETURN(auto internal_id, GetInternalId(key));
  VMSDK_ASSIGN_OR_RETURN(bool res,
                         IsVectorUnchanged(key, magnitude, vector_record));
  if (res) {
    return RecordResult::kMissing;
  }

  auto modify_result = ModifyRecordImpl(internal_id, std::move(vector_record));
  if (!modify_result.ok()) {
    RemoveRecordDueToError(key, internal_id);
    return modify_result;
  }
  return RecordResult::kAdded;
}

template <typename T>
absl::StatusOr<std::vector<Neighbor>> VectorBase::CreateReply(
    std::priority_queue<std::pair<T, hnswlib::labeltype>> &knn_res) {
  std::vector<Neighbor> ret;
  ret.reserve(knn_res.size());
  while (!knn_res.empty()) {
    auto &ele = knn_res.top();
    auto vector_key = GetKeyDuringSearch(ele.second);
    if (!vector_key.ok()) {
      knn_res.pop();
      continue;
    }
    // Insert in desc order. Will need an update with score in the future
    ret.emplace_back(Neighbor{vector_key.value(), ele.first});
    knn_res.pop();
  }
  // Reverse to obtain asc order of closest neighbors first.
  std::reverse(ret.begin(), ret.end());
  return ret;
}

absl::StatusOr<std::vector<char>> VectorBase::GetVectorDuringSearch(
    const InternedStringPtr &key) const {
  auto it = tracked_metadata_by_key_.find(key);
  if (it == tracked_metadata_by_key_.end()) {
    return absl::NotFoundError("Record was not found");
  }
  std::vector<char> result;
  auto &vector_record = GetVectorLockFree(it->second.internal_id);
  if (!vector_record) {
    return absl::NotFoundError("Record was not found");
  }
  const char *value = vector_record.GetRawVector();
  result.assign(value, value + GetVectorDataSize());
  return result;
}

absl::StatusOr<bool> VectorBase::RemoveRecord(
    const InternedStringPtr &key, indexes::DeletionType deletion_type) {
  VMSDK_ASSIGN_OR_RETURN(auto res, UnTrackKey(key));
  if (!res.has_value()) {
    return false;
  }
  VMSDK_RETURN_IF_ERROR(RemoveRecordImpl(res.value()));
  return true;
}

void VectorBase::RemoveRecordDueToError(const InternedStringPtr &key,
                                        std::optional<uint64_t> internal_id) {
  auto res = UnTrackKey(key);
  if (!res.ok()) {
    VMSDK_LOG_EVERY_N_SEC(WARNING, nullptr, 1)
        << "While processing error, failed to untrack the key "
           "with id: "
        << (internal_id.has_value() ? std::to_string(internal_id.value())
                                    : "unknown")
        << ": " << res.status().message();
  }
  if (internal_id.has_value()) {
    auto remove_vector_res = RemoveRecordImpl(internal_id.value());
    if (!remove_vector_res.ok()) {
      VMSDK_LOG_EVERY_N_SEC(WARNING, nullptr, 1)
          << "While processing error, failed to remove vector with id: "
          << internal_id.value() << ": " << remove_vector_res.message();
    }
  }
}

absl::StatusOr<std::optional<uint64_t>> VectorBase::UnTrackKey(
    const InternedStringPtr &key) {
  absl::WriterMutexLock lock(&key_to_metadata_mutex_);
  auto it = tracked_metadata_by_key_.find(key);
  if (it == tracked_metadata_by_key_.end()) {
    return std::nullopt;
  }
  auto id = it->second.internal_id;
  tracked_metadata_by_key_.erase_and_migrate(it);
  auto key_by_internal_id_it = key_by_internal_id_.find(id);
  if (key_by_internal_id_it == key_by_internal_id_.end()) {
    return absl::InvalidArgumentError(
        "Error while untracking key - key was not found in key_by_internal_id_ "
        "but in internal_by_key_");
  }
  key_by_internal_id_.erase_and_migrate(key_by_internal_id_it);
  return id;
}

absl::StatusOr<uint64_t> VectorBase::TrackKey(const InternedStringPtr &key,
                                              float magnitude) {
  absl::WriterMutexLock lock(&key_to_metadata_mutex_);
  auto id = inc_id_++;
  auto [_, succ] = tracked_metadata_by_key_.insert(
      {key, {.internal_id = id, .magnitude = magnitude}});

  if (!succ) {
    return absl::InvalidArgumentError(
        absl::StrCat("Embedding id already exists: ", key->Str()));
  }
  key_by_internal_id_.insert({id, key});
  return id;
}

absl::StatusOr<bool> VectorBase::IsVectorUnchanged(
    const InternedStringPtr &key, float magnitude,
    const VectorRecord &vector_record) {
  absl::ReaderMutexLock lock(&resize_mutex_);
  VectorRecord stored_record;
  {
    absl::WriterMutexLock lock(&key_to_metadata_mutex_);
    auto it = tracked_metadata_by_key_.find(key);
    if (it == tracked_metadata_by_key_.end()) {
      return absl::InvalidArgumentError(
          absl::StrCat("Embedding id not found: ", key->Str()));
    }
    it->second.magnitude = magnitude;
    stored_record = GetVector(it->second.internal_id);
    if (!stored_record) {
      return false;  // No stored record, so vectors are not matching
    }
  }
  if (stored_record == vector_record) {
    return true;  // Fast path: shared VectorRegistry record, definitely
                  // matching
  }
  return (std::memcmp(stored_record.GetRawVector(),
                      vector_record.GetRawVector(), GetVectorDataSize()) == 0);
}

int VectorBase::RespondWithInfo(ValkeyModuleCtx *ctx) const {
  ValkeyModule_ReplyWithSimpleString(ctx, "type");
  ValkeyModule_ReplyWithSimpleString(ctx, "VECTOR");
  ValkeyModule_ReplyWithSimpleString(ctx, "index");

  ValkeyModule_ReplyWithArray(ctx, VALKEYMODULE_POSTPONED_ARRAY_LEN);
  ValkeyModule_ReplyWithSimpleString(ctx, "capacity");
  ValkeyModule_ReplyWithLongLong(ctx, GetCapacity());
  ValkeyModule_ReplyWithSimpleString(ctx, "dimensions");
  ValkeyModule_ReplyWithLongLong(ctx, dimensions_);
  ValkeyModule_ReplyWithSimpleString(ctx, "distance_metric");
  ValkeyModule_ReplyWithSimpleString(
      ctx,
      std::string(LookupKeyByValue(*kDistanceMetricByStr, distance_metric_))
          .c_str());
  ValkeyModule_ReplyWithSimpleString(ctx, "size");
  {
    absl::MutexLock lock(&key_to_metadata_mutex_);
    ValkeyModule_ReplyWithCString(
        ctx, std::to_string(key_by_internal_id_.size()).c_str());
  }
  int array_len = 8;
  array_len += RespondWithInfoImpl(ctx);
  ValkeyModule_ReplySetArrayLength(ctx, array_len);

  return 4;
}

absl::Status VectorBase::SaveIndex(RDBChunkOutputStream chunked_out) const {
  return SaveIndexImpl(std::move(chunked_out));
}

absl::Status VectorBase::SaveTrackedKeys(
    RDBChunkOutputStream chunked_out) const {
  absl::ReaderMutexLock lock(&key_to_metadata_mutex_);
  for (const auto &[key, metadata] : tracked_metadata_by_key_) {
    data_model::TrackedKeyMetadata metadata_pb;
    metadata_pb.set_key(key->Str());
    metadata_pb.set_internal_id(metadata.internal_id);
    metadata_pb.set_magnitude(metadata.magnitude);
    auto metadata_pb_str = metadata_pb.SerializeAsString();
    VMSDK_RETURN_IF_ERROR(
        chunked_out.SaveChunk(metadata_pb_str.data(), metadata_pb_str.size()))
        << "Error saving key_by_internal_id_ entry";
  }
  return absl::OkStatus();
}

absl::Status VectorBase::LoadTrackedKeys(
    ValkeyModuleCtx *ctx, const AttributeDataType *attribute_data_type,
    SupplementalContentChunkIter &&iter) {
  absl::WriterMutexLock lock(&key_to_metadata_mutex_);
  size_t keys_changed_since_save = keys_changed_since_save_;
  while (iter.HasNext()) {
    VMSDK_ASSIGN_OR_RETURN(auto metadata_str, iter.Next(),
                           _ << "Error loading metadata");
    if (vectors_resolved_on_load_) {
      continue;  // The key labels section already provided the key maps.
    }
    data_model::TrackedKeyMetadata tracked_key_metadata;
    if (!tracked_key_metadata.ParseFromString(metadata_str->binary_content())) {
      return absl::InvalidArgumentError("Error parsing metadata from proto");
    }
    auto interned_key = StringInternStore::Intern(tracked_key_metadata.key());
    tracked_metadata_by_key_.insert(
        {interned_key,
         {.internal_id = tracked_key_metadata.internal_id(),
          .magnitude = tracked_key_metadata.magnitude()}});
    key_by_internal_id_.insert(
        {tracked_key_metadata.internal_id(), interned_key});
    auto &saved_vector = GetVectorLockFree(tracked_key_metadata.internal_id());
    auto shared = ShareIfUnchangedSinceSave(
        ctx, attribute_data_type, interned_key,
        absl::string_view(saved_vector.GetRawVector(), GetVectorDataSize()));
    if (!shared) {
      // Keep the saved vector, which matches the node's graph edges; the
      // queued change re-indexes or removes the key after the load.
      ++keys_changed_since_save;
      continue;
    }
    saved_vector = std::move(*shared);
  }
  if (keys_changed_since_save > 0) {
    VMSDK_LOG(NOTICE, ctx)
        << keys_changed_since_save
        << " indexed keys changed after the index was saved (expired, deleted "
           "or updated); keeping their saved vectors until the change is "
           "applied after the load";
  }
  inc_id_ = GetMaxLoadedLabel() + 1;
  return absl::OkStatus();
}

absl::StatusOr<TrackedKeys> VectorBase::LoadKeyLabels(
    SupplementalContentChunkIter &&iter) {
  TrackedKeys tracked_keys;
  while (iter.HasNext()) {
    VMSDK_ASSIGN_OR_RETURN(auto metadata_str, iter.Next(),
                           _ << "Error loading key labels");
    data_model::TrackedKeyMetadata tracked_key_metadata;
    if (!tracked_key_metadata.ParseFromString(metadata_str->binary_content())) {
      return absl::InvalidArgumentError("Error parsing key label from proto");
    }
    auto interned_key = StringInternStore::Intern(tracked_key_metadata.key());
    tracked_keys.metadata_by_key.insert(
        {interned_key,
         {.internal_id = tracked_key_metadata.internal_id(),
          .magnitude = tracked_key_metadata.magnitude()}});
    tracked_keys.key_by_internal_id.insert(
        {tracked_key_metadata.internal_id(), interned_key});
  }
  return tracked_keys;
}

void VectorBase::AdoptTrackedKeys(TrackedKeys &&tracked_keys) {
  absl::WriterMutexLock lock(&key_to_metadata_mutex_);
  tracked_metadata_by_key_ = std::move(tracked_keys.metadata_by_key);
  key_by_internal_id_ = std::move(tracked_keys.key_by_internal_id);
  inc_id_ = GetMaxLoadedLabel() + 1;
}

std::optional<VectorRecord> VectorBase::ShareIfUnchangedSinceSave(
    ValkeyModuleCtx *ctx, const AttributeDataType *attribute_data_type,
    const InternedStringPtr &key, absl::string_view saved) const {
  auto key_str = vmsdk::MakeUniqueValkeyString(key->Str());
  auto key_obj = vmsdk::MakeUniqueValkeyOpenKey(
      ctx, key_str.get(), VALKEYMODULE_OPEN_KEY_NOEFFECTS | VALKEYMODULE_READ);
  if (!key_obj) {
    return std::nullopt;
  }
  auto attribute_val =
      attribute_data_type
          ->GetAttribute(ctx, key_obj.get(), key->Str(), attribute_identifier_)
          .value_or(vmsdk::UniqueValkeyString());
  if (attribute_data_type->AttributesProvidedAsString() && attribute_val) {
    attribute_val = NormalizeStringAttribute(std::move(attribute_val));
  }
  if (!attribute_val) {
    return std::nullopt;
  }
  absl::string_view vector = vmsdk::ToStringView(attribute_val.get());
  if (!IsValidSizeVector(vector)) {
    return std::nullopt;
  }
  // A normalized index saves every vector normalized (see SaveIndexImpl), so
  // the keyspace vector is normalized the same way before comparing.
  std::vector<char> normalized;
  absl::string_view comparable = vector;
  if (normalize_) {
    normalized = NormalizeVectorForRDB(vector);
    comparable = absl::string_view(normalized.data(), normalized.size());
  }
  if (comparable != saved) {
    return std::nullopt;
  }
  return VectorRegistry::Instance()
      .DedupOrConstruct(key, attribute_val.get(),
                        attribute_data_type->ToProto(), db_num_, this)
      .vector_record;
}

std::unique_ptr<data_model::Index> VectorBase::ToProto() const {
  absl::ReaderMutexLock lock(&key_to_metadata_mutex_);
  auto index_proto = std::make_unique<data_model::Index>();
  auto vector_index = std::make_unique<data_model::VectorIndex>();
  vector_index->set_normalize(normalize_);
  vector_index->set_distance_metric(distance_metric_);
  vector_index->set_dimension_count(dimensions_);
  vector_index->set_initial_cap(GetCapacity());
  ToProtoImpl(vector_index.get());
  index_proto->set_allocated_vector_index(vector_index.release());
  return index_proto;
}

uint32_t VectorBase::GetMutationWeight() const {
  return options::GetMutationWeightVector().GetValue();
}

size_t VectorBase::GetTrackedKeyCount() const {
  absl::ReaderMutexLock lock(&key_to_metadata_mutex_);
  return key_by_internal_id_.size();
}

size_t VectorBase::GetUnTrackedKeyCount() const { return 0; }

bool VectorBase::IsTracked(const InternedStringPtr &key) const {
  absl::ReaderMutexLock lock(&key_to_metadata_mutex_);
  auto it = tracked_metadata_by_key_.find(key);
  return (it != tracked_metadata_by_key_.end());
}

bool VectorBase::IsUnTracked(const InternedStringPtr &key) const {
  return false;
}

absl::Status VectorBase::ForEachTrackedKey(
    absl::AnyInvocable<absl::Status(const InternedStringPtr &)> fn) const {
  absl::MutexLock lock(&key_to_metadata_mutex_);
  for (const auto &[key, _] : tracked_metadata_by_key_) {
    VMSDK_RETURN_IF_ERROR(fn(key));
  }
  return absl::OkStatus();
}

absl::Status VectorBase::ForEachUnTrackedKey(
    absl::AnyInvocable<absl::Status(const InternedStringPtr &)> fn) const {
  return absl::OkStatus();
}

absl::StatusOr<double> VectorBase::ValidateRangeSearchInputs(
    absl::string_view query, const RangeQuery &range) const {
  if (!IsValidSizeVector(query)) {
    return absl::InvalidArgumentError(absl::StrCat(
        "Vector blob size (", query.size(),
        ") does not match index dimensions (", GetVectorDataSize(), ")"));
  }
  const double radius = range.radius;
  if (scoring::IsNaN(radius)) {
    return absl::InvalidArgumentError(
        "VECTOR_RANGE radius is not a valid number");
  }
  if (scoring::IsNegativeNonZero(radius)) {
    return absl::InvalidArgumentError(
        "VECTOR_RANGE radius must be non-negative");
  }
  // The HNSW shell arithmetic requires a finite, non-negative epsilon; the
  // query path passes VectorRangePredicate::GetSearchEpsilon(), which is.
  if (scoring::IsNaN(range.epsilon) || scoring::IsInf(range.epsilon) ||
      scoring::IsNegativeNonZero(range.epsilon)) {
    return absl::InvalidArgumentError(
        "VECTOR_RANGE epsilon must be a finite non-negative number");
  }
  if (scoring::IsInf(radius)) {
    return std::numeric_limits<double>::max();
  }
  // Normalize -0 to +0 so shell arithmetic and diagnostics have one zero.
  return scoring::IsZero(radius) ? 0.0 : radius;
}

template absl::StatusOr<std::vector<Neighbor>> VectorBase::CreateReply<float>(
    std::priority_queue<std::pair<float, hnswlib::labeltype>> &knn_res);
template absl::StatusOr<std::vector<Neighbor>> VectorBase::CreateReply<double>(
    std::priority_queue<std::pair<double, hnswlib::labeltype>> &knn_res);

absl::Status CheckSimsimdBf16Capability() {
#if defined(__SSE2__) || defined(__AVX512F__) || \
    defined(__ARM_BF16_FORMAT_ALTERNATIVE__)
  // This predicate mirrors third_party/simsimd/c/lib.c's SIMSIMD_NATIVE_BF16
  // selection. When NATIVE_BF16 is 1, simsimd_bf16_t is a native bf16-like
  // typedef (e.g. _Float16 on x86) and the serial fallback path
  // (simsimd_l2sq_bf16_serial / simsimd_dot_bf16_serial) misinterprets the
  // stored bits. The runtime CPU must therefore advertise at least one
  // SIMD-targeted dispatch (haswell/genoa/sapphire on x86, neon_bf16/
  // sve_bf16 on ARM) that loads raw 16-bit words and converts via shifts.
  const bool has_simd_safe_bf16_path =
      simsimd_uses_haswell() || simsimd_uses_genoa() ||
      simsimd_uses_sapphire() || simsimd_uses_neon_bf16() ||
      simsimd_uses_sve_bf16();
  if (!has_simd_safe_bf16_path) {
    return absl::FailedPreconditionError(
        "BFLOAT16 indexes require a SIMD-targeted BF16 path "
        "(Haswell/Genoa/Sapphire on x86, NEON-BF16/SVE-BF16 on ARM). "
        "simsimd's serial BF16 fallback is unsafe under the current build "
        "(SIMSIMD_NATIVE_BF16=1 in third_party/simsimd/c/lib.c). Either "
        "run on a newer CPU or rebuild with SIMSIMD_NATIVE_BF16=0.");
  }
#endif
  return absl::OkStatus();
}

template <typename MagnitudeT>
VectorRecord VectorRecord::Construct(
    absl::string_view vector,
    std::type_identity_t<MagnitudeT> reciprocal_magnitude,
    Allocator *allocator) {
  using Header = VectorRecordHeader<MagnitudeT>;
  size_t total_size = sizeof(Header) + vector.size();
  void *mem = allocator ? allocator->Allocate(allocator->ChunkSize())
                        : ::operator new(total_size);
  MagnitudeT mag = reciprocal_magnitude == MagnitudeT{0} ? MagnitudeT{1}
                                                         : reciprocal_magnitude;
  if constexpr (std::is_same_v<MagnitudeT, double>) {
    new (mem) Header{/*reciprocal_magnitude_=*/mag,
                     /*ref_count_=*/{1 | kDoubleHeaderBit}};
  } else {
    new (mem) Header{/*ref_count_=*/{1}, /*reciprocal_magnitude_=*/mag};
  }
  char *data = reinterpret_cast<char *>(mem) + sizeof(Header);
  std::memcpy(data, vector.data(), vector.size());
  return VectorRecord(static_cast<const char *>(data));
}

template VectorRecord VectorRecord::Construct<float>(absl::string_view, float,
                                                     Allocator *);
template VectorRecord VectorRecord::Construct<double>(absl::string_view, double,
                                                      Allocator *);
}  // namespace indexes

}  // namespace valkey_search
