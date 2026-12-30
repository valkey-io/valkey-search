/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_QUERY_PREDICATE_H_
#define VALKEYSEARCH_SRC_QUERY_PREDICATE_H_
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/functional/function_ref.h"
#include "absl/strings/string_view.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/text/language.h"
#include "src/indexes/text/text_iterator.h"
#include "src/query/resolved_leaf.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::indexes {
class Text;
class Numeric;
class Tag;
class EntriesFetcherBase;
}  // namespace valkey_search::indexes

namespace valkey_search::indexes::text {
class TextIterator;
class TextIndexSchema;
class TextIndex;
}  // namespace valkey_search::indexes::text

namespace valkey_search::indexes::scoring {
class Scorer;
}  // namespace valkey_search::indexes::scoring

namespace valkey_search {
enum class QueryOperations : uint64_t;
}  // namespace valkey_search

namespace valkey_search::query {

enum class PredicateType {
  kTag,
  kNumeric,
  kComposedAnd,
  kComposedOr,
  kNegate,
  kText,
  kVectorRange,
  kNone
};

class TextPredicate;
class TagPredicate;
class NumericPredicate;
class VectorRangePredicate;

struct EvaluationResult {
  bool matches;
  // Per-document relevance score carried out of a main-thread revalidation
  // (see response_generator.cc VerifyFilter). Only meaningful when
  // matches == true and the caller requested a recompute; it is filled with a
  // value produced through the same Scorer seam as the shard-side
  // ScoreTextQuery (search.cc RecomputeDocumentScore), so it is on the same
  // scale. Left at 0.0f on the membership-only fast path.
  float score{0.0f};
  std::unique_ptr<valkey_search::indexes::text::TextIterator> filter_iterator;

  // For VectorRange predicates: the computed distance to the query vector.
  // has_vr_distance is true only when this result came from a VR predicate
  // that matched (single-VR model: at most one VR distance per document).
  bool has_vr_distance{false};
  float vr_distance{0.0f};

  // Constructor 1: For non-text predicates (no iterator)
  explicit EvaluationResult(bool result)
      : matches(result), filter_iterator(nullptr) {}

  // Constructor 2: For text predicates (with iterator)
  EvaluationResult(
      bool result,
      std::unique_ptr<valkey_search::indexes::text::TextIterator> iterator)
      : matches(result), filter_iterator(std::move(iterator)) {}

  // Constructor 3: For VectorRange predicates (carries the matched distance)
  EvaluationResult(bool result, float distance)
      : matches(result),
        filter_iterator(nullptr),
        has_vr_distance(true),
        vr_distance(distance) {}

  bool HasVrScore() const { return has_vr_distance; }

  // Helper function to build EvaluationResult for text predicates
  EvaluationResult BuildTextEvaluationResult(
      const std::unique_ptr<indexes::text::TextIterator>& iterator,
      bool requires_position);
};

class Evaluator {
 public:
  explicit Evaluator(valkey_search::QueryOperations query_operations)
      : query_operations_(query_operations) {}
  virtual ~Evaluator() = default;
  virtual EvaluationResult EvaluateText(const TextPredicate& predicate,
                                        bool require_positions) = 0;
  virtual EvaluationResult EvaluateTags(const TagPredicate& predicate) = 0;
  virtual EvaluationResult EvaluateNumeric(
      const NumericPredicate& predicate) = 0;
  virtual EvaluationResult EvaluateVectorRange(
      const VectorRangePredicate& predicate) = 0;
  // Access target key for proximity validation (only for Text)
  virtual const InternedStringPtr& GetTargetKey() const = 0;
  // True when the candidate keys came from entries fetchers that already
  // applied every AND-ed text predicate, so the tree may skip re-evaluating
  // them.
  virtual bool SourceResolvesText() const { return false; }
  valkey_search::QueryOperations GetQueryOperations() const {
    return query_operations_;
  }

 protected:
  valkey_search::QueryOperations query_operations_;
};

class Predicate;
struct EstimatedQualifiedEntries {
  size_t estimated_qualified_entries;
  std::vector<Predicate*> predicates;
};

class Predicate {
 public:
  explicit Predicate(PredicateType type) : type_(type) {}
  virtual EvaluationResult Evaluate(Evaluator& evaluator) const = 0;
  virtual ~Predicate() = default;
  PredicateType GetType() const { return type_; }
  float GetWeight() const { return weight_; }
  void SetWeight(float weight) { weight_ = weight; }

 private:
  PredicateType type_;
  float weight_{1.0f};
};

class NegatePredicate : public Predicate {
 public:
  explicit NegatePredicate(std::unique_ptr<Predicate> predicate)
      : Predicate(PredicateType::kNegate), predicate_(std::move(predicate)) {}
  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  const Predicate* GetPredicate() const { return predicate_.get(); }

 private:
  std::unique_ptr<Predicate> predicate_;
};

class NumericPredicate : public Predicate {
 public:
  NumericPredicate(const indexes::Numeric* index, absl::string_view alias,
                   absl::string_view identifier, double start,
                   bool is_inclusive_start, double end, bool is_inclusive_end);
  const indexes::Numeric* GetIndex() const { return index_; }
  absl::string_view GetIdentifier() const {
    return vmsdk::ToStringView(identifier_.get());
  }
  vmsdk::UniqueValkeyString GetRetainedIdentifier() const {
    return vmsdk::RetainUniqueValkeyString(identifier_.get());
  }
  absl::string_view GetAlias() const { return alias_; }
  double GetStart() const { return start_; }
  bool IsStartInclusive() const { return is_inclusive_start_; }
  double GetEnd() const { return end_; }
  bool IsEndInclusive() const { return is_inclusive_end_; }
  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  EvaluationResult Evaluate(const double* value) const;

 private:
  const indexes::Numeric* index_;
  std::string alias_;
  vmsdk::UniqueValkeyString identifier_;
  double start_;
  bool is_inclusive_start_;
  double end_;
  bool is_inclusive_end_;
};

class TagPredicate : public Predicate {
 public:
  TagPredicate(const indexes::Tag* index, absl::string_view alias,
               absl::string_view identifier, absl::string_view raw_tag_string,
               const absl::flat_hash_set<absl::string_view>& tags);
  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  // Evaluate against tags (string_view set from indexed data or parsed query)
  EvaluationResult Evaluate(const absl::flat_hash_set<absl::string_view>* tags,
                            bool case_sensitive) const;
  // One bag probe per exact value; only if none hits and the predicate carries
  // a prefix value does it fall back to the document's own tags. Same verdict
  // as Evaluate(GetValue(key)): rax keys are stored with the ASCII folding
  // EqualsIgnoreCase applies, both sides are whitespace-stripped, and query
  // values are already unescaped.
  EvaluationResult Evaluate(const TagLeaf& leaf,
                            const InternedStringPtr& target_key) const;
  const indexes::Tag* GetIndex() const { return index_; }
  absl::string_view GetAlias() const { return alias_; }
  absl::string_view GetIdentifier() const {
    return vmsdk::ToStringView(identifier_.get());
  }
  vmsdk::UniqueValkeyString GetRetainedIdentifier() const {
    return vmsdk::RetainUniqueValkeyString(identifier_.get());
  }
  const std::string& GetTagString() const { return raw_tag_string_; }
  const absl::flat_hash_set<std::string>& GetTags() const { return tags_; }

 private:
  const indexes::Tag* index_;
  vmsdk::UniqueValkeyString identifier_;
  std::string alias_;
  std::string raw_tag_string_;
  absl::flat_hash_set<std::string> tags_;
};

class VectorRangePredicate : public Predicate {
 public:
  VectorRangePredicate(absl::string_view attribute_alias,
                       absl::string_view identifier, double radius,
                       absl::string_view vector_param_name,
                       std::optional<std::string> score_as,
                       std::optional<double> epsilon);

  EvaluationResult Evaluate(Evaluator& evaluator) const override;

  absl::string_view GetAlias() const { return alias_; }
  absl::string_view GetIdentifier() const {
    return vmsdk::ToStringView(identifier_.get());
  }
  double GetRadius() const { return radius_; }
  absl::string_view GetVectorParamName() const { return vector_param_name_; }
  const std::optional<std::string>& GetScoreAs() const { return score_as_; }
  // nullopt when the query gives no $epsilon; kept as given so the predicate
  // round-trips on the wire.
  std::optional<double> GetEpsilon() const { return epsilon_; }
  // The HNSW traversal shell factor: $epsilon, or 0.01 as in RediSearch.
  // Either signed zero stays zero. Anything else outside [0, FLT_MAX] becomes
  // the largest float, which saturates the shell: NaN, +inf and values beyond
  // float range (which Redis accepts, and older nodes forward unchecked), and
  // negative values (which only a hand-crafted request carries). A tiny
  // positive double may narrow to float zero, matching Redis acceptance.
  // Comparing the bits catches NaN under -ffast-math and keeps the narrowing
  // cast in range.
  float GetSearchEpsilon() const {
    constexpr double kMaxEpsilon = std::numeric_limits<float>::max();
    const double epsilon = epsilon_.value_or(0.01);
    if (indexes::scoring::IsZero(epsilon)) {
      return 0.0f;
    }
    return std::bit_cast<uint64_t>(epsilon) >
                   std::bit_cast<uint64_t>(kMaxEpsilon)
               ? std::numeric_limits<float>::max()
               : static_cast<float>(epsilon);
  }

  void SetQueryVector(std::string query);
  absl::string_view GetQueryVector() const { return query_vector_; }

  void SetScoreAs(std::optional<std::string> score_as) {
    score_as_ = std::move(score_as);
  }
  void SetEpsilon(std::optional<double> epsilon) { epsilon_ = epsilon; }
  // Per-query HNSW beam; nullopt uses the field's EF_RUNTIME.
  std::optional<size_t> GetEfRuntime() const { return ef_runtime_; }
  void SetEfRuntime(std::optional<size_t> ef_runtime) {
    ef_runtime_ = ef_runtime;
  }
  // An infinite radius, or one too large for a float, is stored as the
  // largest float. It matches every finite distance, while the +inf that
  // VectorBase::ClampCosineDistance reports for a NaN or +inf distance stays
  // outside it.
  void SetRadius(double radius) {
    constexpr double kMaxRadius = std::numeric_limits<float>::max();
    radius_ = radius > kMaxRadius ? kMaxRadius : radius;
  }

  // Returns the PARAMS key for the radius, if the radius was specified as
  // $param. Empty if the radius was a literal.
  absl::string_view GetRadiusParamName() const { return radius_param_name_; }
  void SetRadiusParamName(std::string name) {
    radius_param_name_ = std::move(name);
  }
  // Returns the PARAMS key for EF_RUNTIME, if it was specified as $param.
  // Empty if EF_RUNTIME was a literal or absent.
  absl::string_view GetEfRuntimeParamName() const {
    return ef_runtime_param_name_;
  }
  void SetEfRuntimeParamName(std::string name) {
    ef_runtime_param_name_ = std::move(name);
  }

 private:
  std::string alias_;
  vmsdk::UniqueValkeyString identifier_;
  double radius_{0.0};
  std::string vector_param_name_;
  std::optional<std::string> score_as_;
  std::optional<double> epsilon_;
  std::optional<size_t> ef_runtime_;
  std::string query_vector_;
  std::string radius_param_name_;      // non-empty when radius is a $param
  std::string ef_runtime_param_name_;  // non-empty when EF_RUNTIME is a $param
};

using FieldMaskPredicate = uint64_t;

class TextPredicate : public Predicate {
 public:
  TextPredicate() : Predicate(PredicateType::kText) {}
  ~TextPredicate() override = default;
  virtual std::shared_ptr<indexes::text::TextIndexSchema> GetTextIndexSchema()
      const = 0;
  virtual const FieldMaskPredicate GetFieldMask() const = 0;
  virtual absl::string_view GetTextString() const = 0;
  // Enclosing OR group weights, folded in here because an OR is a sum: it
  // distributes onto the leaf exactly, unlike an AND with slop.
  // The returned iterator borrows the index's Postings; use and destroy it
  // within the time-sliced read phase it was built in.
  virtual std::unique_ptr<indexes::text::TextIterator> BuildTextIterator(
      const std::shared_ptr<indexes::text::TextIndex>& text_index,
      FieldMaskPredicate field_mask, bool require_positions,
      float or_weight_multiplier) const = 0;
  virtual size_t EstimateSize(bool is_vec_query) const = 0;

  // Query-selected scorer, stamped on during planning so the scored
  // TermIterator built by BuildTextIterator uses it instead of a hardcoded
  // scorer. Null => unscored (constant stub). Mutable/const: it is a
  // query-scoped selection set while walking an otherwise-const predicate tree.
  void SetScorer(const indexes::scoring::Scorer* scorer) const {
    scorer_ = scorer;
  }
  const indexes::scoring::Scorer* GetScorer() const { return scorer_; }
  // Stamped the same way: set for EXPLAINSCORE, null otherwise.
  void SetExpansionWords(
      indexes::scoring::ExpansionWordRecorder* expansion_words) const {
    expansion_words_ = expansion_words;
  }
  indexes::scoring::ExpansionWordRecorder* GetExpansionWords() const {
    return expansion_words_;
  }

 private:
  mutable const indexes::scoring::Scorer* scorer_ = nullptr;
  mutable indexes::scoring::ExpansionWordRecorder* expansion_words_ = nullptr;
};

// A text leaf whose matching words are only known per corpus (prefix, suffix,
// fuzzy): evaluation walks the document's own tree rather than a resolved word
// list. `lock` is for the main thread, which runs outside the time-sliced read
// phase and probes each matched word's shared Postings under its bucket.
class ExpansionPredicate : public TextPredicate {
 public:
  using MatchSink = absl::FunctionRef<bool(
      absl::string_view word,
      const indexes::text::InvasivePtr<indexes::text::Postings>& postings)>;
  // The one walk per kind: calls `sink` for each of the predicate's matching
  // words in `text_index`, in tree order, until the sink returns false or
  // max expansions is reached. Words without postings are skipped.
  virtual void ForEachMatch(
      const valkey_search::indexes::text::TextIndex& text_index,
      MatchSink sink) const = 0;
  EvaluationResult Evaluate(
      const valkey_search::indexes::text::TextIndex& text_index,
      const InternedStringPtr& target_key, bool require_positions,
      bool lock) const;
  // One KeyIterator per matched word of the global tree; the scored iterator
  // contributes one term's BM25, never the sum.
  std::unique_ptr<indexes::text::TextIterator> BuildTextIterator(
      const std::shared_ptr<indexes::text::TextIndex>& text_index,
      FieldMaskPredicate field_mask, bool require_positions,
      float or_weight_multiplier) const override;
};

class TermPredicate : public TextPredicate {
 public:
  TermPredicate(
      std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema,
      FieldMaskPredicate field_mask, std::string term, bool exact);
  std::shared_ptr<indexes::text::TextIndexSchema> GetTextIndexSchema()
      const override {
    return text_index_schema_;
  }
  absl::string_view GetTextString() const override { return term_; }
  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  // Probes each of the leaf's words for `target_key`, locking per word when
  // the leaf carries words (main thread). Under `require_positions` the result
  // carries the iterator an enclosing AND/OR needs for its proximity check.
  EvaluationResult Evaluate(const TermLeaf& leaf,
                            const InternedStringPtr& target_key,
                            bool require_positions) const;
  std::unique_ptr<indexes::text::TextIterator> BuildTextIterator(
      const std::shared_ptr<indexes::text::TextIndex>& text_index,
      FieldMaskPredicate field_mask, bool require_positions,
      float or_weight_multiplier) const override;
  const FieldMaskPredicate GetFieldMask() const override { return field_mask_; }
  bool IsExact() const { return exact_; }
  size_t EstimateSize(bool is_vec_query) const override;

 private:
  std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema_;
  FieldMaskPredicate field_mask_;
  std::string term_;
  bool exact_;
};

class PrefixPredicate : public ExpansionPredicate {
 public:
  PrefixPredicate(
      std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema,
      FieldMaskPredicate field_mask, std::string term);
  std::shared_ptr<indexes::text::TextIndexSchema> GetTextIndexSchema()
      const override {
    return text_index_schema_;
  }
  absl::string_view GetTextString() const override { return term_; }
  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  void ForEachMatch(const valkey_search::indexes::text::TextIndex& text_index,
                    MatchSink sink) const override;
  const FieldMaskPredicate GetFieldMask() const override { return field_mask_; }
  size_t EstimateSize(bool is_vec_query) const override;

 private:
  std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema_;
  FieldMaskPredicate field_mask_;
  std::string term_;
};

class SuffixPredicate : public ExpansionPredicate {
 public:
  SuffixPredicate(
      std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema,
      FieldMaskPredicate field_mask, std::string term);
  std::shared_ptr<indexes::text::TextIndexSchema> GetTextIndexSchema()
      const override {
    return text_index_schema_;
  }
  absl::string_view GetTextString() const override { return term_; }
  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  void ForEachMatch(const valkey_search::indexes::text::TextIndex& text_index,
                    MatchSink sink) const override;
  const FieldMaskPredicate GetFieldMask() const override { return field_mask_; }
  size_t EstimateSize(bool is_vec_query) const override;

 private:
  std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema_;
  FieldMaskPredicate field_mask_;
  std::string term_;
};

class InfixPredicate : public ExpansionPredicate {
 public:
  InfixPredicate(
      std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema,
      FieldMaskPredicate field_mask, std::string term);
  std::shared_ptr<indexes::text::TextIndexSchema> GetTextIndexSchema()
      const override {
    return text_index_schema_;
  }
  absl::string_view GetTextString() const override { return term_; }
  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  void ForEachMatch(const valkey_search::indexes::text::TextIndex& text_index,
                    MatchSink sink) const override;
  const FieldMaskPredicate GetFieldMask() const override { return field_mask_; }
  size_t EstimateSize(bool is_vec_query) const override;

 private:
  std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema_;
  FieldMaskPredicate field_mask_;
  std::string term_;
};

class FuzzyPredicate : public ExpansionPredicate {
 public:
  FuzzyPredicate(
      std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema,
      FieldMaskPredicate field_mask, std::string term, uint32_t distance);
  std::shared_ptr<indexes::text::TextIndexSchema> GetTextIndexSchema()
      const override {
    return text_index_schema_;
  }
  absl::string_view GetTextString() const override { return term_; }
  uint32_t GetDistance() const { return distance_; }
  // Unit for the edit distance, resolved from the index language when the
  // predicate is built. See COMPATIBILITY.md.
  indexes::text::LengthUnit GetLengthUnit() const { return length_unit_; }
  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  void ForEachMatch(const valkey_search::indexes::text::TextIndex& text_index,
                    MatchSink sink) const override;
  const FieldMaskPredicate GetFieldMask() const override { return field_mask_; }
  size_t EstimateSize(bool is_vec_query) const override;

 private:
  std::shared_ptr<indexes::text::TextIndexSchema> text_index_schema_;
  FieldMaskPredicate field_mask_;
  std::string term_;
  uint32_t distance_;
  indexes::text::LengthUnit length_unit_;
};

enum class LogicalOperator { kAnd, kOr };
// Composed Predicate (AND/OR) - N-ary structure
class ComposedPredicate : public Predicate {
 public:
  // N-ary constructor
  ComposedPredicate(LogicalOperator logical_op,
                    std::vector<std::unique_ptr<Predicate>> children,
                    std::optional<uint32_t> slop = std::nullopt,
                    bool inorder = false);

  EvaluationResult Evaluate(Evaluator& evaluator) const override;
  EvaluationResult EvaluateWithContext(Evaluator& evaluator,
                                       bool from_or) const;
  std::optional<uint32_t> GetSlop() const { return slop_; }
  bool GetInorder() const { return inorder_; }

  // N-ary interface
  const std::vector<std::unique_ptr<Predicate>>& GetChildren() const {
    return children_;
  }
  size_t GetChildCount() const { return children_.size(); }
  // Add a child predicate (for building N-ary trees)
  void AddChild(std::unique_ptr<Predicate> child);
  // Release children (transfer ownership of children)
  std::vector<std::unique_ptr<Predicate>> ReleaseChildren() {
    return std::move(children_);
  }

 private:
  std::vector<std::unique_ptr<Predicate>> children_;
  std::optional<uint32_t> slop_;
  bool inorder_;
};
};  // namespace valkey_search::query

#endif  // VALKEYSEARCH_SRC_QUERY_PREDICATE_H_
