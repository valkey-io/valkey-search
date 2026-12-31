/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 */
#include "src/indexes/sparse.h"

#include <algorithm>
#include <bit>
#include <limits>
#include <optional>
#include <queue>

#include "src/attribute_data.h"
#include "src/valkey_search_options.h"
#include "vmsdk/src/status/status_macros.h"

namespace valkey_search::indexes {
namespace {
// Reads a wire-format word without alignment or host-endianness assumptions.
uint32_t ReadLE32(const char *p) {
  const auto *b = reinterpret_cast<const unsigned char *>(p);
  return uint32_t(b[0]) | (uint32_t(b[1]) << 8) | (uint32_t(b[2]) << 16) |
         (uint32_t(b[3]) << 24);
}

// Converts a dot product to the ranking distance, rejecting FLOAT32 overflow.
absl::StatusOr<float> Distance(double dot) {
  if (dot > std::numeric_limits<float>::max() ||
      dot < -std::numeric_limits<float>::max()) {
    return absl::InvalidArgumentError("Sparse dot product exceeds FLOAT32");
  }
  const float distance = -static_cast<float>(dot);
  return distance == 0.0f ? 0.0f : distance;
}

// Both inputs are ordered by dimension; preserve the unfiltered summation
// order.
absl::StatusOr<std::optional<double>> Dot(
    const std::vector<Sparse::Entry> &record,
    const std::vector<Sparse::Entry> &query, cancel::Token *cancel) {
  size_t steps = 0;
  size_t i = 0, j = 0;
  double sum = 0;
  bool overlap = false;
  while (i < record.size() && j < query.size()) {
    if ((++steps & 255) == 0 && cancel && cancel->IsCancelled()) {
      return absl::DeadlineExceededError("Sparse search cancelled");
    }
    if (record[i].dimension < query[j].dimension) {
      ++i;
    } else if (record[i].dimension > query[j].dimension) {
      ++j;
    } else {
      sum += double(record[i++].weight) * double(query[j++].weight);
      overlap = true;
    }
  }
  return overlap ? std::optional<double>(sum) : std::nullopt;
}

// Decodes strictly increasing dimensions, omits zero weights, and polls the
// deadline every 256 pairs. Bit checks reject NaN/Inf even under fast-math.
template <typename Visitor>
absl::Status VisitPairs(absl::string_view blob, cancel::Token *cancel,
                        Visitor visit) {
  if (blob.size() % 8 != 0) {
    return absl::InvalidArgumentError("SPARSE requires uint32/FLOAT32 pairs");
  }
  if (cancel && cancel->IsCancelled()) {
    return absl::DeadlineExceededError("Sparse decode cancelled");
  }
  uint32_t previous = 0;
  for (size_t offset = 0; offset < blob.size(); offset += 8) {
    if (offset != 0 && (offset / 8 % 256) == 0 && cancel &&
        cancel->IsCancelled()) {
      return absl::DeadlineExceededError("Sparse decode cancelled");
    }
    uint32_t dimension = ReadLE32(blob.data() + offset);
    uint32_t bits = ReadLE32(blob.data() + offset + 4);
    // Bit validation remains correct when the module uses -ffast-math.
    if ((bits & 0x7f800000u) == 0x7f800000u ||
        (offset != 0 && dimension <= previous)) {
      return absl::InvalidArgumentError(
          "SPARSE requires finite weights and strictly increasing dimensions");
    }
    previous = dimension;
    float weight = std::bit_cast<float>(bits);
    if (weight != 0) {
      visit(dimension, weight);
    }
  }
  return absl::OkStatus();
}
}  // namespace

// Charges one arm against the command budget before copying or decoding it.
// Rejects truncated pairs in constant time; Decode validates their contents.
absl::Status Sparse::CheckQuerySize(absl::string_view blob, size_t &remaining) {
  if (blob.size() > remaining) {
    return absl::InvalidArgumentError(
        "SPARSE query exceeds the 64 KiB command limit");
  }
  if (blob.size() % 8 != 0) {
    return absl::InvalidArgumentError("SPARSE requires uint32/FLOAT32 pairs");
  }
  remaining -= blob.size();
  return absl::OkStatus();
}

// Materialize nonzero pairs for the forward index and query planner.
absl::StatusOr<std::vector<Sparse::Entry>> Sparse::Decode(
    absl::string_view blob, cancel::Token *cancel) {
  if (blob.size() > kMaxVectorBytes) {
    return absl::InvalidArgumentError("SPARSE vector exceeds 64 KiB");
  }
  std::vector<Entry> entries;
  // A malformed or zero-heavy HASH value can be much larger than its index.
  entries.reserve(std::min<size_t>(blob.size() / 8, 4096));
  VMSDK_RETURN_IF_ERROR(VisitPairs(
      blob, cancel,
      [&](uint32_t dim, float weight) { entries.push_back({dim, weight}); }));
  // Avoid retaining the wire size in the forward index for zero-heavy blobs.
  if (entries.size() < entries.capacity() / 2) {
    entries.shrink_to_fit();
  }
  return entries;
}

// Re-scores a current HASH value after mutation; no overlap removes the hit.
absl::StatusOr<float> Sparse::RecomputeDistance(absl::string_view record,
                                                const std::vector<Entry> &query,
                                                cancel::Token *cancel) {
  if (record.size() > kMaxVectorBytes) {
    return absl::NotFoundError("Oversized sparse record");
  }
  // Stream all pairs, including the tail after the last match: malformed
  // records must be dropped even if their matching prefix overflowed.
  size_t i = 0;
  double sum = 0;
  bool overlap = false;
  auto status = VisitPairs(record, cancel, [&](uint32_t dim, float weight) {
    while (i < query.size() && query[i].dimension < dim) {
      ++i;
    }
    if (i < query.size() && query[i].dimension == dim) {
      sum += double(weight) * double(query[i++].weight);
      overlap = true;
    }
  });
  if (absl::IsInvalidArgument(status)) {
    return absl::NotFoundError("Invalid sparse record");
  }
  VMSDK_RETURN_IF_ERROR(status);
  if (!overlap) {
    return absl::NotFoundError("No sparse overlap");
  }
  return Distance(sum);
}

// Allocates or reuses a compact document ID and indexes its nonzero weights.
// Empty or malformed values remain untracked for later ingestion updates.
absl::StatusOr<RecordResult> Sparse::AddRecord(const InternedStringPtr &key,
                                               AttributeData &&data) {
  auto entries = Decode(data.GetStringView());
  absl::MutexLock lock(&mutex_);
  if (ids_.contains(key)) {
    return absl::AlreadyExistsError("Sparse record already exists");
  }
  if (!entries.ok() || entries->empty()) {
    untracked_.insert(key);
    return entries.ok() ? RecordResult::kMissing : RecordResult::kInvalidData;
  }
  DocId id;
  if (free_ids_.empty()) {
    if (records_.size() >= std::numeric_limits<DocId>::max()) {
      return absl::ResourceExhaustedError("Sparse document ID space exhausted");
    }
    id = static_cast<DocId>(records_.size());
    records_.emplace_back();
  } else {
    id = free_ids_.back();
    free_ids_.pop_back();
  }
  records_[id] = {key, std::move(*entries)};
  ids_.emplace(key, id);
  AddPostings(id);
  untracked_.erase(key);
  return RecordResult::kAdded;
}

// Appends each weight and saves its posting offset for subsequent removal.
void Sparse::AddPostings(DocId id) {
  posting_count_ += records_[id].entries.size();
  for (auto &entry : records_[id].entries) {
    auto &posting = postings_[entry.dimension];
    entry.posting_offset = static_cast<uint32_t>(posting.size());
    posting.push_back({id, entry.weight});
  }
}

// Swap-removes postings and repairs moved records' offsets before ID reuse.
void Sparse::ErasePostings(DocId id) {
  posting_count_ -= records_[id].entries.size();
  for (const auto &entry : records_[id].entries) {
    auto it = postings_.find(entry.dimension);
    auto &posting = it->second;
    const Posting moved = posting.back();
    posting[entry.posting_offset] = moved;
    posting.pop_back();
    if (moved.id != id) {
      // Each record has one forward entry per dimension. Repair the swapped
      // posting's back-reference so a later replacement/removal stays O(nnz).
      auto &forward = records_[moved.id].entries;
      auto moved_entry =
          std::lower_bound(forward.begin(), forward.end(), entry.dimension,
                           [](const Entry &a, uint32_t dimension) {
                             return a.dimension < dimension;
                           });
      moved_entry->posting_offset = entry.posting_offset;
    }
    if (posting.empty()) {
      postings_.erase(it);
    }
  }
}

// Replaces every old posting; invalid or empty replacements become untracked.
absl::StatusOr<RecordResult> Sparse::ModifyRecord(const InternedStringPtr &key,
                                                  AttributeData &&data) {
  auto entries = Decode(data.GetStringView());
  absl::MutexLock lock(&mutex_);
  auto it = ids_.find(key);
  if (it == ids_.end()) {
    return absl::NotFoundError("Sparse record not found");
  }
  const DocId id = it->second;
  ErasePostings(id);
  if (!entries.ok() || entries->empty()) {
    ids_.erase(it);
    records_[id] = {};
    free_ids_.push_back(id);
    untracked_.insert(key);
    return entries.ok() ? RecordResult::kMissing : RecordResult::kInvalidData;
  }
  records_[id].entries = std::move(*entries);
  AddPostings(id);
  return RecordResult::kAdded;
}

// Drops postings and recycles the ID; field removal keeps the key untracked.
absl::StatusOr<bool> Sparse::RemoveRecord(const InternedStringPtr &key,
                                          DeletionType deletion_type) {
  absl::MutexLock lock(&mutex_);
  if (deletion_type == DeletionType::kRecord) {
    untracked_.erase(key);
  } else {
    untracked_.insert(key);
  }
  auto it = ids_.find(key);
  if (it == ids_.end()) {
    return false;
  }
  const DocId id = it->second;
  ErasePostings(id);
  records_[id] = {};
  ids_.erase(it);
  free_ids_.push_back(id);
  return true;
}

// Compares forward-vector work with posting-list work under the schema reader
// phase. Cancellation also covers dimensions absent from the index.
absl::StatusOr<bool> Sparse::PreferPrefilter(
    const std::vector<Entry> &entries, size_t candidate_count,
    cancel::Token *cancel) const ABSL_NO_THREAD_SAFETY_ANALYSIS {
  size_t inspected = 0;
  double posting_work = 0;
  for (const auto &entry : entries) {
    if ((inspected++ & 255) == 0 && cancel && cancel->IsCancelled()) {
      return absl::DeadlineExceededError("Sparse planning cancelled");
    }
    auto it = postings_.find(entry.dimension);
    if (it != postings_.end()) {
      posting_work += it->second.size();
    }
  }
  const double mean_nnz =
      ids_.empty() ? 0 : double(posting_count_) / ids_.size();
  return double(candidate_count) * (mean_nnz + entries.size()) <= posting_work;
}

// Returns exact top-K by FLOAT32 negative dot product, then ascending key.
// Enumerates supplied candidates or accumulates postings with bounded scratch;
// partial timeouts may retain only fully scored and ranked hits. The caller
// holds the schema reader phase, so index mutations cannot run concurrently.
absl::StatusOr<std::vector<Neighbor>> Sparse::Search(
    const std::vector<Entry> &entries, size_t count,
    cancel::Token &cancellation,
    absl::AnyInvocable<bool(const InternedStringPtr &)> filter,
    const std::vector<InternedStringPtr> *candidates,
    bool partial) const ABSL_NO_THREAD_SAFETY_ANALYSIS {
  struct Hit {
    DocId id;
    float distance;
  };
  auto better = [this](const Hit &a,
                       const Hit &b) ABSL_NO_THREAD_SAFETY_ANALYSIS {
    return a.distance != b.distance
               ? a.distance < b.distance
               : records_[a.id].key->Str() < records_[b.id].key->Str();
  };
  std::vector<Hit> storage;
  storage.reserve(std::min(count, ids_.size()));
  std::priority_queue<Hit, std::vector<Hit>, decltype(better)> heap(
      better, std::move(storage));
  auto add = [&](DocId id, double score)
                 ABSL_NO_THREAD_SAFETY_ANALYSIS -> absl::Status {
    if (count == 0) {
      return absl::OkStatus();
    }
    auto distance = Distance(score);
    // A strictly worse candidate cannot enter a full heap even if it passes
    // the filter. Ties still need the key; overflow still needs the filter.
    if (distance.ok() && heap.size() == count &&
        *distance > heap.top().distance) {
      return absl::OkStatus();
    }
    if (!filter(records_[id].key)) {
      return absl::OkStatus();
    }
    VMSDK_RETURN_IF_ERROR(distance.status());
    Hit hit{id, *distance};
    if (heap.size() < count) {
      heap.push(hit);
    } else if (better(hit, heap.top())) {
      heap.pop();
      heap.push(hit);
    }
    return absl::OkStatus();
  };
  size_t visited = 0;
  auto expired = [&] {
    return (visited++ & 255) == 0 && cancellation.IsCancelled();
  };
  if (candidates) {
    for (const auto &key : *candidates) {
      if (expired()) {
        break;
      }
      auto it = ids_.find(key);
      if (it == ids_.end()) {
        continue;
      }
      auto score = Dot(records_[it->second].entries, entries, &cancellation);
      if (!score.ok()) {
        break;  // Dot was interrupted; this candidate is incomplete.
      }
      if (*score) {
        VMSDK_RETURN_IF_ERROR(add(it->second, **score));
      }
    }
  } else {
    // A single posting list is a lower bound on the number of matching IDs.
    // Only use direct indexing when its size is bounded by the matches. One
    // score slot per possible ID, at most 16 slots per known match.
    const size_t dense_threshold = (records_.size() + 15) / 16;
    bool dense = false;
    for (const auto &entry : entries) {
      if (expired()) {
        return absl::DeadlineExceededError("Sparse search cancelled");
      }
      auto it = postings_.find(entry.dimension);
      if (it != postings_.end() && it->second.size() >= dense_threshold) {
        dense = true;
        break;
      }
    }
    // Keep the direct-index loop free of hash probes on common dimensions.
    auto accumulate = [&](auto update)
                          ABSL_NO_THREAD_SAFETY_ANALYSIS -> absl::Status {
      for (const auto &entry : entries) {
        if (expired()) {
          return absl::DeadlineExceededError("Sparse search cancelled");
        }
        auto posting = postings_.find(entry.dimension);
        if (posting == postings_.end()) {
          continue;
        }
        const auto &list = posting->second;
        for (size_t begin = 0; begin < list.size(); begin += 256) {
          if (cancellation.IsCancelled()) {
            return absl::DeadlineExceededError("Sparse search cancelled");
          }
          const size_t end = std::min(begin + 256, list.size());
          for (size_t pos = begin; pos < end; ++pos) {
            const auto &[id, weight] = list[pos];
            update(id, double(weight) * entry.weight);
          }
        }
      }
      return absl::OkStatus();
    };
    if (dense) {
      std::vector<double> scores(records_.size(), 0);
      // A set bit also preserves matches whose signed contributions cancel.
      std::vector<uint64_t> seen((records_.size() + 63) / 64, 0);
      VMSDK_RETURN_IF_ERROR(accumulate([&](DocId id, double term) {
        seen[id / 64] |= uint64_t{1} << (id % 64);
        scores[id] += term;
      }));
      for (size_t word = 0; word < seen.size(); ++word) {
        if (word % 4 == 0 && cancellation.IsCancelled()) {
          break;
        }
        for (auto mask = seen[word]; mask; mask &= mask - 1) {
          const auto id =
              static_cast<DocId>(word * 64 + std::countr_zero(mask));
          VMSDK_RETURN_IF_ERROR(add(id, scores[id]));
        }
      }
    } else {
      absl::flat_hash_map<DocId, double> scores;
      VMSDK_RETURN_IF_ERROR(
          accumulate([&](DocId id, double term) { scores[id] += term; }));
      for (const auto &[id, score] : scores) {
        if (expired()) {
          break;
        }
        VMSDK_RETURN_IF_ERROR(add(id, score));
      }
    }
  }
  if (cancellation.IsCancelled() && (!partial || heap.empty())) {
    return absl::DeadlineExceededError("Sparse search cancelled");
  }
  std::vector<Neighbor> result;
  result.reserve(heap.size());
  while (!heap.empty()) {
    // The heap emits worst first. A partial reply still needs the entire
    // retained heap, whereas a strict request can stop immediately.
    if (!partial && result.size() % 256 == 0 && cancellation.IsCancelled()) {
      return absl::DeadlineExceededError("Sparse search cancelled");
    }
    result.emplace_back(records_[heap.top().id].key, heap.top().distance);
    heap.pop();
  }
  std::reverse(result.begin(), result.end());
  if (!partial && cancellation.IsCancelled()) {
    return absl::DeadlineExceededError("Sparse search cancelled");
  }
  return result;
}

int Sparse::RespondWithInfo(ValkeyModuleCtx *ctx) const {
  ValkeyModule_ReplyWithSimpleString(ctx, "type");
  ValkeyModule_ReplyWithSimpleString(ctx, "SPARSE");
  return 2;
}

std::unique_ptr<data_model::Index> Sparse::ToProto() const {
  auto proto = std::make_unique<data_model::Index>();
  proto->mutable_sparse_index();
  return proto;
}

uint32_t Sparse::GetMutationWeight() const {
  return options::GetMutationWeightTag().GetValue();
}

size_t Sparse::GetTrackedKeyCount() const {
  absl::MutexLock lock(&mutex_);
  return ids_.size();
}
size_t Sparse::GetUnTrackedKeyCount() const {
  absl::MutexLock lock(&mutex_);
  return untracked_.size();
}
bool Sparse::IsTracked(const InternedStringPtr &key) const {
  absl::MutexLock lock(&mutex_);
  return ids_.contains(key);
}
bool Sparse::IsUnTracked(const InternedStringPtr &key) const {
  absl::MutexLock lock(&mutex_);
  return untracked_.contains(key);
}
void Sparse::UnTrack(const InternedStringPtr &key) {
  absl::MutexLock lock(&mutex_);
  untracked_.erase(key);
}
// Visits indexed keys under the mutation mutex; stops on the first error.
absl::Status Sparse::ForEachTrackedKey(
    absl::AnyInvocable<absl::Status(const InternedStringPtr &)> fn) const {
  absl::MutexLock lock(&mutex_);
  for (const auto &[key, id] : ids_) {
    VMSDK_RETURN_IF_ERROR(fn(key));
  }
  return absl::OkStatus();
}
// Visits missing or invalid keys under the mutation mutex; stops on error.
absl::Status Sparse::ForEachUnTrackedKey(
    absl::AnyInvocable<absl::Status(const InternedStringPtr &)> fn) const {
  absl::MutexLock lock(&mutex_);
  for (const auto &key : untracked_) {
    VMSDK_RETURN_IF_ERROR(fn(key));
  }
  return absl::OkStatus();
}
}  // namespace valkey_search::indexes
