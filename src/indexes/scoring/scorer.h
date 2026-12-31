/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VALKEYSEARCH_SRC_INDEXES_SCORING_SCORER_H_
#define VALKEYSEARCH_SRC_INDEXES_SCORING_SCORER_H_

#include <bit>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/base/no_destructor.h"
#include "absl/container/flat_hash_map.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::indexes::text {
class Postings;
}  // namespace valkey_search::indexes::text

namespace valkey_search::indexes::scoring {

// std::isinf/std::isnan are unreliable under -ffast-math (which this code is
// built with); detect ±inf and NaN by IEEE 754 bit pattern instead.
bool IsInf(float f);
bool IsNaN(float f);

inline bool IsNaN(double d) {
  constexpr uint64_t kExponentMask = uint64_t{0x7ff} << 52;
  constexpr uint64_t kMantissaMask = (uint64_t{1} << 52) - 1;
  const uint64_t bits = std::bit_cast<uint64_t>(d);
  return (bits & kExponentMask) == kExponentMask && (bits & kMantissaMask) != 0;
}

// Sign and zero by bit as well: under -ffast-math `x == 0` can hold for NaN and
// std::signbit can miss the sign of -nan and -0.
inline bool IsZero(float f) { return (std::bit_cast<uint32_t>(f) << 1) == 0; }
inline bool IsZero(double d) { return (std::bit_cast<uint64_t>(d) << 1) == 0; }

// True when the sign bit is set and the value is not -0: a negative number,
// -inf, or a NaN with the sign bit set.
inline bool IsNegativeNonZero(float f) {
  const uint32_t bits = std::bit_cast<uint32_t>(f);
  return (bits >> 31) != 0 && !IsZero(f);
}
inline bool IsNegativeNonZero(double d) {
  const uint64_t bits = std::bit_cast<uint64_t>(d);
  return (bits >> 63) != 0 && !IsZero(d);
}

// Produces a +inf whose bit pattern survives -ffast-math. A source-level
// std::numeric_limits<float>::infinity() may be folded to a finite value under
// -ffinite-math-only; assembling the bits by memcpy is immune to that. Used as
// the on-the-wire "no VR distance" marker; the coordinator compares its bits.
float PositiveInf();

enum class ScorerType {
  kBm25Std,
  kTfidf,
};

inline absl::string_view ScorerToString(ScorerType scorer) {
  switch (scorer) {
    case ScorerType::kBm25Std:
      return "BM25STD";
    case ScorerType::kTfidf:
      return "TFIDF";
  }
  return "BM25STD";
}

// new scorers will be added here when implemented
const absl::NoDestructor<absl::flat_hash_map<absl::string_view, ScorerType>>
    kScorerByStr({{"BM25STD", ScorerType::kBm25Std}});

// Resolves the token following a SCORER keyword. Every command that accepts
// SCORER goes through here, so the set of selectable scorers and the rejection
// message cannot drift between them. A scorer that exists in ScorerType but is
// not registered in kScorerByStr (TFIDF, today) is not selectable and is
// rejected like any unknown name.
//
// vmsdk::ToEnum retries the lookup upper-cased, which is what makes the name
// case-insensitive, and reports "Unknown argument `<token>`" otherwise.
inline absl::StatusOr<ScorerType> ParseScorerType(absl::string_view token) {
  return vmsdk::ToEnum<ScorerType>(token, *kScorerByStr);
}

// Query-invariant, corpus-level inputs for PrecomputeIDF (once per term).
struct IdfInput {
  uint32_t total_docs = 0;
  uint32_t num_doc_contain_term = 0;
};

// Per-(term, document) inputs for ScoreLeaf, packed once at the scoring seam.
// `idf` is PrecomputeIDF's result, computed earlier. Callers supply every
// available leaf signal and each scorer reads the subset it needs, so
// swapping/adding a scorer requires no call-site change. Add a new signal as a
// trailing field (default member initializer keeps existing brace-init callers
// compiling), and gate expensive ones behind a capability method so they are
// produced only when a scorer needs them.
struct LeafScoreInput {
  float idf = 0.0f;
  uint32_t term_frequency = 0;
  uint32_t doc_len = 0;
  float avg_doc_len = 0.0f;
  float leaf_weight = 1.0f;
};

// Stateless, thread-safe scoring algorithm.
class Scorer {
 public:
  virtual ~Scorer() = default;

  virtual std::string_view Name() const = 0;
  virtual ScorerType Type() const = 0;

  // Whether the scorer uses document-length normalization. When false, callers
  // skip resolving corpus/per-document lengths (total_doc_len, avg_doc_len,
  // per-key doc_len) and pass 0 for those inputs. Lets the scoring paths stay
  // generic instead of switching on Type().
  virtual bool NeedsDocumentLength() const = 0;

  // Query-invariant inverse document frequency. Depends only on the corpus
  // size and the term's document count, so callers precompute it once per term
  // and pass it to ScoreLeaf for every matching document.
  virtual float PrecomputeIDF(const IdfInput& input) const = 0;

  // Scores one matching (term, document) leaf given a precomputed IDF. Returns
  // 0 for a degenerate corpus (avg_doc_len <= 0).
  virtual float ScoreLeaf(const LeafScoreInput& input) const = 0;

  virtual float ComposeDocumentScore(float sum_of_terms,
                                     float document_score) const = 0;

  // EXPLAINSCORE lines, in the reference's wording. Debugging output, not a
  // stable format.
  //
  // A leaf scored by ScoreLeaf: `term` names it, `score` is its result.
  virtual std::string ExplainLeaf(std::string_view term,
                                  const LeafScoreInput& input,
                                  float score) const = 0;
  // An AND/OR or expansion group, whose score is `weight * children_sum`.
  virtual std::string ExplainGroup(float weight, float children_sum) const = 0;
  // A leaf that never contributes (numeric, negate, vector).
  virtual std::string ExplainNonScoringLeaf() const = 0;
  // The root, matching ComposeDocumentScore's inputs.
  virtual std::string ExplainDocument(float sum_of_terms,
                                      float document_score) const = 0;
};

// One EXPLAINSCORE node: its line, then the lines it sums.
struct ScoreExplanation {
  std::string line;
  std::vector<ScoreExplanation> children;
  bool operator==(const ScoreExplanation&) const = default;
};

// EXPLAINSCORE: the word each expansion leaf (prefix, suffix, fuzzy) scored
// each document with, so the explanation names the word the score used. The
// scoring paths pick it by walk order, which cannot be re-derived later. A word
// is named by its Postings, which every tree shares; a key by its interned
// data pointer. One search task writes it at a time.
class ExpansionWordRecorder {
 public:
  void Record(const void* leaf, const char* key, const text::Postings* word) {
    words_[{leaf, key}] = word;
  }
  const text::Postings* Find(const void* leaf, const char* key) const {
    auto it = words_.find({leaf, key});
    return it == words_.end() ? nullptr : it->second;
  }

  // A leaf's representative is scored by a direct probe, so a document's own
  // capped walk may not reach it: its text and idf are kept for the explain.
  struct Representative {
    std::string word;
    float idf = 0.0f;
  };
  // Keyed by leaf too: leaves sharing a word may have cached different idfs.
  void RecordRepresentative(const void* leaf, const text::Postings* postings,
                            std::string_view word, float idf) {
    if (!representatives_.contains({leaf, postings})) {
      representatives_.emplace(std::pair{leaf, postings},
                               Representative{std::string(word), idf});
    }
  }
  const Representative* FindRepresentative(
      const void* leaf, const text::Postings* postings) const {
    auto it = representatives_.find({leaf, postings});
    return it == representatives_.end() ? nullptr : &it->second;
  }

 private:
  absl::flat_hash_map<std::pair<const void*, const char*>,
                      const text::Postings*>
      words_;
  absl::flat_hash_map<std::pair<const void*, const text::Postings*>,
                      Representative>
      representatives_;
};

const Scorer* GetScorer(ScorerType type);

}  // namespace valkey_search::indexes::scoring

#endif
