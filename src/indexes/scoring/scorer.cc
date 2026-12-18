/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/indexes/scoring/scorer.h"

#include <cstdint>
#include <cstring>

#include "absl/log/check.h"
#include "src/indexes/scoring/bm25std_scorer.h"

namespace valkey_search::indexes::scoring {

namespace {
constexpr uint32_t kExponentMask = 0x7F800000U;
constexpr uint32_t kMantissaMask = 0x007FFFFFU;

uint32_t FloatBits(float f) {
  uint32_t bits;
  std::memcpy(&bits, &f, sizeof(bits));
  return bits;
}

float BitsToFloat(uint32_t bits) {
  float f;
  std::memcpy(&f, &bits, sizeof(f));
  return f;
}
}  // namespace

// inf/NaN checks via the raw IEEE-754 bits.
bool IsInf(float f) {
  const uint32_t bits = FloatBits(f);
  return (bits & kExponentMask) == kExponentMask && (bits & kMantissaMask) == 0;
}

bool IsNaN(float f) {
  const uint32_t bits = FloatBits(f);
  return (bits & kExponentMask) == kExponentMask && (bits & kMantissaMask) != 0;
}

float PositiveInf() { return BitsToFloat(kExponentMask); }

const Scorer* GetScorer(ScorerType type) {
  static const Bm25StdScorer kBm25Std;
  switch (type) {
    case ScorerType::kBm25Std:
      return &kBm25Std;
    case ScorerType::kTfidf:
      CHECK(false) << "TFIDF scorer not yet implemented";
      return nullptr;
  }
  CHECK(false) << "Unknown scorer type";
  return nullptr;
}

}  // namespace valkey_search::indexes::scoring
