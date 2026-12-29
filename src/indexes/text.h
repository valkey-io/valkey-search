/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_TEXT_H_
#define VALKEYSEARCH_SRC_INDEXES_TEXT_H_

#include <memory>

namespace valkey_search::indexes::text {
// Inline capacity for word expansion key iterators
constexpr size_t kWordExpansionInlineCapacity = 200;
// Inline capacity for proximity terms
constexpr size_t kProximityTermsInlineCapacity = 64;
}  // namespace valkey_search::indexes::text

#include "absl/base/thread_annotations.h"
#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "src/attribute_data.h"
#include "src/indexes/index_base.h"
#include "src/indexes/text/posting.h"
#include "src/indexes/text/text_fetcher.h"
#include "src/indexes/text/text_index.h"
#include "src/query/predicate.h"
#include "src/utils/string_interning.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::indexes {

/**
 * Text per-field index implementation for full-text search functionality.
 */
class Text : public IndexBase {
 public:
  explicit Text(const data_model::TextIndex &text_index_proto,
                std::shared_ptr<text::TextIndexSchema> text_index_schema);
  // Validates an attribute of this index type received from outside the
  // module. See src/utils/proto_validation.h.
  static absl::Status ValidateProto(const data_model::Attribute &attribute);

  std::shared_ptr<text::TextIndexSchema> GetTextIndexSchema() const {
    return text_index_schema_;
  }
  bool IsStemmingEnabled() const { return !no_stem_; }
  bool WithSuffixTrie() const { return with_suffix_trie_; }
  double Weight() const { return weight_; }
  absl::StatusOr<RecordResult> AddRecord(const InternedStringPtr &key,
                                         AttributeData &&data) override
      ABSL_LOCKS_EXCLUDED(index_mutex_);
  absl::StatusOr<bool> RemoveRecord(
      const InternedStringPtr &key,
      DeletionType deletion_type = DeletionType::kNone) override
      ABSL_LOCKS_EXCLUDED(index_mutex_);
  absl::StatusOr<RecordResult> ModifyRecord(const InternedStringPtr &key,
                                            AttributeData &&data) override
      ABSL_LOCKS_EXCLUDED(index_mutex_);
  int RespondWithInfo(ValkeyModuleCtx *ctx) const override;
  bool IsTracked(const InternedStringPtr &key) const override;
  absl::Status SaveIndex(RDBChunkOutputStream chunked_out) const override {
    return absl::OkStatus();
  }

  inline absl::Status ForEachTrackedKey(
      absl::AnyInvocable<absl::Status(const InternedStringPtr &)> fn)
      const override {
    absl::MutexLock lock(&index_mutex_);
    for (const auto &key : tracked_keys_) {
      VMSDK_RETURN_IF_ERROR(fn(key));
    }
    return absl::OkStatus();
  }

  size_t GetUnTrackedKeyCount() const override {
    absl::MutexLock lock(&index_mutex_);
    return untracked_keys_.size();
  }

  bool IsUnTracked(const InternedStringPtr &key) const override {
    absl::MutexLock lock(&index_mutex_);
    return untracked_keys_.contains(key);
  }

  void UnTrack(const InternedStringPtr &key) override
      ABSL_LOCKS_EXCLUDED(index_mutex_) {
    CHECK(!IsTracked(key));
    absl::MutexLock lock(&index_mutex_);
    untracked_keys_.insert(key);
  }

  absl::Status ForEachUnTrackedKey(
      absl::AnyInvocable<absl::Status(const InternedStringPtr &)> fn)
      const override {
    absl::MutexLock lock(&index_mutex_);
    for (const auto &key : untracked_keys_) {
      VMSDK_RETURN_IF_ERROR(fn(key));
    }
    return absl::OkStatus();
  }

  size_t GetTrackedKeyCount() const override;
  std::unique_ptr<data_model::Index> ToProto() const override;

  uint32_t GetMutationWeight() const override;

  InternedStringPtr GetRawValue(const InternedStringPtr &key) const
      ABSL_NO_THREAD_SAFETY_ANALYSIS;

 public:
  // Common EntriesFetcher impl for all Text operations.
  class EntriesFetcher : public EntriesFetcherBase {
   public:
    EntriesFetcher(size_t size,
                   const std::shared_ptr<text::TextIndex> &text_index,
                   text::FieldMaskPredicate field_mask, bool require_positions,
                   float or_weight_multiplier)
        : size_(size),
          text_index_(text_index),
          field_mask_(field_mask),
          require_positions_(require_positions),
          or_weight_multiplier_(or_weight_multiplier) {}

    size_t Size() const override;

    std::unique_ptr<text::TextIterator> BuildTextIterator(
        const query::TextPredicate *predicate);

    // Factory method that creates the appropriate text iterator
    // based on the text predicate's operation type.
    // The returned iterator reads the index in place, so the caller must hold
    // the time-sliced mutex in read phase until the iterator is destroyed.
    std::unique_ptr<EntriesFetcherIteratorBase> Begin() override;

    size_t size_;
    std::shared_ptr<text::TextIndex> text_index_;
    const query::TextPredicate *predicate_{nullptr};
    text::FieldMaskPredicate field_mask_;
    bool require_positions_;
    // Product of the enclosing OR group weights, which no iterator carries.
    float or_weight_multiplier_;
  };

  size_t GetTextFieldNumber() const { return text_field_number_; }

 private:
  // Each text field index within the schema is assigned a unique number, this
  // is used by the Postings object to identify fields.
  size_t text_field_number_;

  // Reference to the shared text index schema
  std::shared_ptr<text::TextIndexSchema> text_index_schema_;

  InternedStringSet untracked_keys_;

  // currently used for FT.INFO metrics only
  InternedStringSet tracked_keys_;

  bool with_suffix_trie_;
  bool no_stem_;
  double weight_;

  // TODO: Map to track which keys are indexed and their raw data

  mutable absl::Mutex index_mutex_;
};

namespace text {
// Fetcher to handle ComposedAND by wrapping on the built TextIterator which can
// be nested across multiple levels of AND/OR. Note: Standalone text predicates
// use Text::EntriesFetcher directly.
// The wrapped iterator reads the index in place, so the caller must hold the
// time-sliced mutex in read phase for the life of the fetcher and its
// iterators.
class TextIteratorFetcher : public EntriesFetcherBase {
 public:
  TextIteratorFetcher(std::unique_ptr<TextIterator> iter, size_t size)
      : iter_(std::move(iter)), size_(size) {}
  size_t Size() const override { return size_; }
  std::unique_ptr<EntriesFetcherIteratorBase> Begin() override {
    return std::make_unique<TextFetcher>(std::move(iter_));
  }

 private:
  std::unique_ptr<TextIterator> iter_;
  size_t size_;
};
}  // namespace text

}  // namespace valkey_search::indexes

#endif  // VALKEYSEARCH_SRC_INDEXES_TEXT_H_
