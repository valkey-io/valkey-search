/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 */
#include <algorithm>
#include <bit>
#include <limits>

#include "gtest/gtest.h"
#include "src/attribute_data.h"
#include "src/indexes/sparse.h"
#include "vmsdk/src/testing_infra/utils.h"

namespace valkey_search::indexes {
namespace {
// Builds portable sparse values without relying on host endianness.
std::string Encode(std::initializer_list<Sparse::Entry> entries) {
  std::string blob;
  for (const auto &entry : entries) {
    const auto dimension = entry.dimension;
    const auto weight = entry.weight;
    for (uint32_t word : {dimension, std::bit_cast<uint32_t>(weight)}) {
      for (int shift = 0; shift < 32; shift += 8) {
        blob.push_back(static_cast<char>(word >> shift));
      }
    }
  }
  return blob;
}

class SparseIndexTest : public vmsdk::ValkeyTest {
 protected:
  Sparse index;
  cancel::Token token = cancel::MakeForTesting([] { return false; });

  // Give each operation a deterministic cancellation point.
  static cancel::Token Budget(int polls) {
    return cancel::MakeForTesting([polls]() mutable { return --polls == 0; });
  }

  // Inserts an encoded HASH value through the normal ingestion interface.
  absl::StatusOr<RecordResult> Add(absl::string_view key,
                                   absl::string_view blob) {
    return index.AddRecord(StringInternStore::Intern(key),
                           AttributeData(vmsdk::MakeUniqueValkeyString(blob)));
  }
  // Uses the same cancellable decode and search stages as a sparse request.
  absl::StatusOr<std::vector<Neighbor>> Search(absl::string_view query,
                                               size_t k = 10) {
    auto entries = Sparse::Decode(query, &token);
    if (!entries.ok()) {
      return entries.status();
    }
    return index.Search(*entries, k, token, [](const auto &) { return true; });
  }
};

// Checks framing, dimension order, finite bits and zero-weight normalization.
TEST_F(SparseIndexTest, RejectsMalformedValuesIncludingUnderFastMath) {
  EXPECT_FALSE(Sparse::Decode("x").ok());
  EXPECT_FALSE(Sparse::Decode(Encode({{3, 1}, {3, 2}})).ok());
  EXPECT_FALSE(Sparse::Decode(Encode({{4, 1}, {2, 2}})).ok());
  EXPECT_FALSE(
      Sparse::Decode(Encode({{0, std::numeric_limits<float>::infinity()}}))
          .ok());
  EXPECT_FALSE(
      Sparse::Decode(Encode({{0, std::numeric_limits<float>::quiet_NaN()}}))
          .ok());
  EXPECT_TRUE(Sparse::Decode(Encode({{0, -1}, {UINT32_MAX, 2}})).ok());
  EXPECT_TRUE(Sparse::Decode(Encode({{1, 0}}))->empty());
}

// Invalid duplicate inserts must not turn a tracked key into an untracked one.
TEST_F(SparseIndexTest, DuplicateAddPreservesMembership) {
  ASSERT_TRUE(Add("a", Encode({{1, 2}})).ok());
  EXPECT_TRUE(absl::IsAlreadyExists(Add("a", "bad").status()));
  EXPECT_TRUE(absl::IsAlreadyExists(Add("a", Encode({{1, 0}})).status()));
  EXPECT_EQ(index.GetTrackedKeyCount(), 1);
  EXPECT_EQ(index.GetUnTrackedKeyCount(), 0);
  EXPECT_EQ(Search(Encode({{1, 1}}))->front().distance, -2);
}

// Check the bit pattern because equality does not distinguish signed zeros.
TEST_F(SparseIndexTest, CancellationAndUnderflowProducePositiveZero) {
  const auto query = Sparse::Decode(Encode({{1, 1}, {2, 1}}));
  auto distance = Sparse::RecomputeDistance(Encode({{1, 2}, {2, -2}}), *query);
  ASSERT_TRUE(distance.ok());
  EXPECT_EQ(std::bit_cast<uint32_t>(*distance), 0u);
  distance = Sparse::RecomputeDistance(Encode({{1, 1e-30f}}), {{1, 1e-30f}});
  ASSERT_TRUE(distance.ok());
  EXPECT_EQ(std::bit_cast<uint32_t>(*distance), 0u);
}

// Invalid tails win over prefix overflow, and long scans honor cancellation.
TEST_F(SparseIndexTest, StreamingRescoreValidatesTailAndPolls) {
  auto record = Encode({{1, 3e38f}});
  for (uint32_t dim = 2; dim < 8192; ++dim) {
    record += Encode({{dim, 0}});
  }
  auto token = Budget(2);
  EXPECT_TRUE(absl::IsDeadlineExceeded(
      Sparse::RecomputeDistance(record, {{1, 2}}, &token).status()));
  EXPECT_TRUE(absl::IsInvalidArgument(
      Sparse::RecomputeDistance(record, {{1, 2}}).status()));
  record += Encode({{1, 1}});
  EXPECT_TRUE(
      absl::IsNotFound(Sparse::RecomputeDistance(record, {{1, 2}}).status()));
}

// Checks signed ranking and ties, then verifies replacement and invalidation.
TEST_F(SparseIndexTest, SignedDotProductsTiesFilterAndUpdates) {
  ASSERT_EQ(*Add("a", Encode({{1, -2}, {5, 1}})), RecordResult::kAdded);
  ASSERT_EQ(*Add("b", Encode({{1, 2}, {5, -1}})), RecordResult::kAdded);
  ASSERT_EQ(*Add("c", Encode({{1, 2}})), RecordResult::kAdded);
  ASSERT_EQ(*Add("d", Encode({{9, 100}})), RecordResult::kAdded);
  const auto query = Encode({{1, 1}});
  auto result = Search(query, 2);
  ASSERT_TRUE(result.ok());
  ASSERT_EQ(result->size(), 2);
  EXPECT_EQ((*result)[0].external_id->Str(), "b");
  EXPECT_EQ((*result)[1].external_id->Str(), "c");
  EXPECT_EQ((*result)[0].distance, -2);
  auto filtered =
      index.Search(*Sparse::Decode(query), 1, token,
                   [](const auto &key) { return key->Str() == "a"; });
  ASSERT_EQ(filtered->size(), 1);
  EXPECT_EQ((*filtered)[0].distance, 2);
  auto b = StringInternStore::Intern("b");
  ASSERT_TRUE(index
                  .ModifyRecord(b, AttributeData(vmsdk::MakeUniqueValkeyString(
                                       Encode({{9, 4}}))))
                  .ok());
  ASSERT_TRUE(
      index.RemoveRecord(StringInternStore::Intern("c"), DeletionType::kRecord)
          .ok());
  result = Search(query);
  ASSERT_EQ(result->size(), 1);
  EXPECT_EQ((*result)[0].external_id->Str(), "a");
  EXPECT_EQ(*index.ModifyRecord(
                b, AttributeData(vmsdk::MakeUniqueValkeyString("bad"))),
            RecordResult::kInvalidData);
  EXPECT_FALSE(index.IsTracked(b));
  EXPECT_TRUE(index.IsUnTracked(b));
  EXPECT_EQ(index.GetTrackedKeyCount(), 2);
  EXPECT_TRUE(index.ToProto()->has_sparse_index());
  token.Cancel();
  EXPECT_EQ(Search(query).status().code(), absl::StatusCode::kDeadlineExceeded);
}

// Exercises bitmap word boundaries and retains overlapping zero-sum hits.
TEST_F(SparseIndexTest, DenseBitmapPreservesBoundaryIdsZeroSumsAndTies) {
  for (uint32_t id = 0; id <= 128; ++id) {
    ASSERT_TRUE(Add(std::to_string(id), Encode({{1, 1}, {2, -1}})).ok());
  }
  auto hits = index.Search({{1, 1}, {2, 1}}, 3, token, [](const auto &key) {
    auto name = key->Str();
    return name == "63" || name == "64" || name == "127" || name == "128";
  });
  ASSERT_TRUE(hits.ok());
  ASSERT_EQ(hits->size(), 3);
  EXPECT_EQ((*hits)[0].external_id->Str(), "127");
  EXPECT_EQ((*hits)[1].external_id->Str(), "128");
  EXPECT_EQ((*hits)[2].external_id->Str(), "63");
  for (const auto &hit : *hits) {
    EXPECT_EQ(hit.distance, 0);
  }
}

// Excluded overflowing documents do not fail a query; accepted ones do.
TEST_F(SparseIndexTest, ScoreCutoffPreservesFilteredOverflow) {
  const auto huge = std::numeric_limits<float>::max();
  ASSERT_TRUE(Add("finite", Encode({{1, 1}})).ok());
  ASSERT_TRUE(Add("overflow", Encode({{2, -huge}})).ok());
  const auto q = Encode({{1, 1}, {2, huge}});
  auto hits = index.Search(*Sparse::Decode(q), 1, token, [](const auto &key) {
    return key->Str() == "finite";
  });
  ASSERT_TRUE(hits.ok());
  ASSERT_EQ(hits->size(), 1);
  EXPECT_EQ(hits->front().external_id->Str(), "finite");
  EXPECT_EQ(Search(q, 1).status().code(), absl::StatusCode::kInvalidArgument);
}

// A full heap skips worse finite scores before filtering, but still checks
// equal scores so the lexicographically smaller key can replace the winner.
TEST_F(SparseIndexTest, ScoreCutoffSkipsFilterButPreservesTies) {
  for (const auto path : {"candidates", "dense", "hash"}) {
    SCOPED_TRACE(path);
    Sparse subject;
    auto insert = [&](absl::string_view key, uint32_t dimension, float weight) {
      ASSERT_TRUE(subject
                      .AddRecord(StringInternStore::Intern(key),
                                 AttributeData(vmsdk::MakeUniqueValkeyString(
                                     Encode({{dimension, weight}}))))
                      .ok());
    };
    insert("z", 1, 2);
    insert("worse", 1, 1);
    insert("a", 1, 2);
    const bool hash = absl::string_view(path) == "hash";
    if (hash) {
      // More than 16 slots per matched ID forces the flat_hash_map accumulator.
      for (int i = 0; i < 64; ++i) {
        insert(std::to_string(i), 9, 1);
      }
    }
    std::vector<InternedStringPtr> candidates{
        StringInternStore::Intern("z"), StringInternStore::Intern("worse"),
        StringInternStore::Intern("a")};
    std::vector<std::string> filtered;
    float best_seen = 0;
    auto hits = subject.Search(
        {{1, 1}}, 1, token,
        [&](const auto &key) {
          const float score = key->Str() == "worse" ? 1 : 2;
          EXPECT_GE(score, best_seen);
          best_seen = score;
          filtered.emplace_back(key->Str());
          return true;
        },
        absl::string_view(path) == "candidates" ? &candidates : nullptr);
    ASSERT_TRUE(hits.ok());
    ASSERT_EQ(hits->size(), 1);
    EXPECT_EQ(hits->front().external_id->Str(), "a");
    EXPECT_EQ(hits->front().distance, -2);
    if (hash) {
      // Hash iteration order is unspecified. A worse candidate may reach the
      // filter only if it precedes both tied winners; both ties must reach it.
      ASSERT_FALSE(filtered.empty());
      EXPECT_EQ(filtered.size(), filtered.front() == "worse" ? 3 : 2);
      EXPECT_EQ(std::count(filtered.begin(), filtered.end(), "a"), 1);
      EXPECT_EQ(std::count(filtered.begin(), filtered.end(), "z"), 1);
    } else {
      EXPECT_EQ(filtered, (std::vector<std::string>{"z", "a"}));
    }
  }
}

// Cancellation during accumulation must never expose partially summed hits.
TEST_F(SparseIndexTest, CancelsAtSecondPostingBatch) {
  for (int i = 0; i < 513; ++i) {
    ASSERT_TRUE(Add(std::to_string(i), Encode({{1, 1}})).ok());
  }
  for (const bool partial : {false, true}) {
    SCOPED_TRACE(partial);
    int polls = 0;
    token = cancel::MakeForTesting([&] { return ++polls == 3; });
    int filter_calls = 0;
    auto hits = index.Search(
        {{1, 1}}, 1, token,
        [&](const auto &) {
          ++filter_calls;
          return true;
        },
        nullptr, partial);
    EXPECT_EQ(hits.status().code(), absl::StatusCode::kDeadlineExceeded);
    // One plan poll, then polls before the first and second posting batches.
    EXPECT_EQ(polls, 3);
    EXPECT_EQ(filter_calls, 0);
  }
}

// Forces sparse scratch after churn and preserves signed zero-sum matches.
TEST_F(SparseIndexTest, RareDimensionsRetainZeroSumAfterChurn) {
  for (int i = 0; i < 64; ++i) {
    ASSERT_TRUE(Add(std::to_string(i), Encode({{100, 1}})).ok());
  }
  for (int i = 0; i < 64; ++i) {
    ASSERT_TRUE(index
                    .RemoveRecord(StringInternStore::Intern(std::to_string(i)),
                                  DeletionType::kRecord)
                    .ok());
  }
  ASSERT_TRUE(Add("only", Encode({{1, 1}, {2, -1}})).ok());
  auto hits = Search(Encode({{1, 1}, {2, 1}, {3, 2}}));
  ASSERT_TRUE(hits.ok());
  ASSERT_EQ(hits->size(), 1);
  EXPECT_EQ(hits->front().external_id->Str(), "only");
  EXPECT_EQ(hits->front().distance, 0);
}

// Partial mode retains a finished candidate; strict mode reports the deadline.
TEST_F(SparseIndexTest, CancellationKeepsOnlyFullyScoredCandidates) {
  const auto key = StringInternStore::Intern("a");
  ASSERT_TRUE(Add("a", Encode({{1, 4}})).ok());
  std::vector<InternedStringPtr> candidates{key};
  auto run = [&](bool partial) {
    token = cancel::MakeForTesting([] { return false; });
    return index.Search(
        {{1, 2}}, 1, token,
        [&](const auto &) {
          token.Cancel();
          return true;
        },
        &candidates, partial);
  };
  EXPECT_EQ(run(false).status().code(), absl::StatusCode::kDeadlineExceeded);
  auto hits = run(true);
  ASSERT_TRUE(hits.ok());
  ASSERT_EQ(hits->size(), 1);
  EXPECT_EQ(hits->front().distance, -8);
}

// A deadline can expire after scoring, while popping the retained heap.
TEST_F(SparseIndexTest, CancellationDuringHeapDrain) {
  std::vector<InternedStringPtr> candidates;
  for (int i = 1; i <= 300; ++i) {
    auto key = std::to_string(i);
    ASSERT_TRUE(Add(key, Encode({{1, static_cast<float>(i)}})).ok());
    candidates.push_back(StringInternStore::Intern(key));
  }
  // Two candidate polls, one before extraction, then two extraction polls.
  token = Budget(5);
  auto hits = index.Search(
      {{1, 1}}, 300, token, [](const auto &) { return true; }, &candidates);
  EXPECT_EQ(hits.status().code(), absl::StatusCode::kDeadlineExceeded);
}

// Sparse documents retain storage proportional to the nonzero coordinates.
TEST_F(SparseIndexTest, CompactsMostlyZeroVectors) {
  std::string blob;
  for (uint32_t i = 0; i < 8192; ++i) {
    blob += Encode({{i, i == 7 ? 1.0f : 0.0f}});
  }
  auto entries = Sparse::Decode(blob);
  ASSERT_TRUE(entries.ok());
  ASSERT_EQ(entries->size(), 1);
  EXPECT_EQ(entries->front().dimension, 7);
  EXPECT_LT(entries->capacity(), 4096);
  ASSERT_EQ(*Add("full", blob), RecordResult::kAdded);
  blob += Encode({{8192, 0}});
  EXPECT_EQ(*Add("large", blob), RecordResult::kInvalidData);
  EXPECT_TRUE(
      absl::IsNotFound(Sparse::RecomputeDistance(blob, {{7, 1}}).status()));
}

// Checks bounded cancellation during decode, planning and forward scoring.
TEST_F(SparseIndexTest, PollsLongDecodesAndEstimatesWithAbsentDimensions) {
  std::string query;
  for (uint32_t i = 0; i < 1024; ++i) {
    query += Encode({{i, 1}});
  }
  auto decode = Budget(2);
  auto estimate = Budget(2);
  EXPECT_EQ(Sparse::Decode(query, &decode).status().code(),
            absl::StatusCode::kDeadlineExceeded);
  EXPECT_EQ(index.PreferPrefilter(*Sparse::Decode(query), 1, &estimate)
                .status()
                .code(),
            absl::StatusCode::kDeadlineExceeded);
  token = Budget(6);
  EXPECT_EQ(Search(query).status().code(), absl::StatusCode::kDeadlineExceeded);
  ASSERT_TRUE(Add("long", query).ok());
  std::vector<InternedStringPtr> candidates{StringInternStore::Intern("long")};
  token = Budget(2);
  bool reached_filter = false;
  auto hits = index.Search(
      {{1023, 1}}, 1, token,
      [&](const auto &) {
        reached_filter = true;
        return true;
      },
      &candidates);
  EXPECT_EQ(hits.status().code(), absl::StatusCode::kDeadlineExceeded);
  EXPECT_FALSE(reached_filter);
}

// Checks that the traversal estimate follows live posting counts after writes.
TEST_F(SparseIndexTest, PlanEstimateTracksReplacementAndRemoval) {
  ASSERT_TRUE(Add("a", Encode({{1, 2}, {2, 1}})).ok());
  ASSERT_TRUE(Add("b", Encode({{1, 3}, {2, 1}})).ok());
  const std::vector<Sparse::Entry> query{{1, 1}};
  EXPECT_TRUE(*index.PreferPrefilter(query, 0));
  EXPECT_FALSE(*index.PreferPrefilter(query, 2));
  auto a = StringInternStore::Intern("a");
  ASSERT_TRUE(index
                  .ModifyRecord(a, AttributeData(vmsdk::MakeUniqueValkeyString(
                                       Encode({{1, 2}}))))
                  .ok());
  ASSERT_TRUE(
      index.RemoveRecord(StringInternStore::Intern("b"), DeletionType::kRecord)
          .ok());
  ASSERT_TRUE(Add("c", Encode({{1, 4}})).ok());
  // Two postings now cost as much as one two-pointer forward scan. A stale
  // count left by replacement/removal would choose the other plan.
  EXPECT_TRUE(*index.PreferPrefilter(query, 1));
  EXPECT_FALSE(*index.PreferPrefilter(query, 2));
  ASSERT_TRUE(index
                  .ModifyRecord(a, AttributeData(vmsdk::MakeUniqueValkeyString(
                                       "invalid")))
                  .ok());
  EXPECT_FALSE(*index.PreferPrefilter(query, 1));
}

// Re-scoring rejects lost overlap and unrepresentable FLOAT32 distances.
TEST_F(SparseIndexTest, RescoringAndOverflow) {
  auto record = Encode({{1, -2}, {3, 4}});
  EXPECT_EQ(*Sparse::RecomputeDistance(record, {{1, 2}, {3, 3}}), -8);
  EXPECT_FALSE(Sparse::RecomputeDistance(record, {{5, 2}}).ok());
  auto huge = Encode({{1, std::numeric_limits<float>::max()}});
  ASSERT_TRUE(Add("a", huge).ok());
  EXPECT_EQ(Search(huge).status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(Sparse::RecomputeDistance(huge, {{1, 2}}).status().code(),
            absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(Sparse::RecomputeDistance("bad", {{1, 2}}).status().code(),
            absl::StatusCode::kNotFound);
}

// Checks swap-removal back-references and ID reuse across repeated mutations.
TEST_F(SparseIndexTest, RemovalRepairReusedIdsAndZeroScoreOverlap) {
  // Multiple shared postings exercise both swap removal and ID reuse.
  ASSERT_TRUE(Add("z", Encode({{1, 3}, {2, -3}, {4, 1}})).ok());
  ASSERT_TRUE(Add("b", Encode({{1, 2}, {2, -2}, {4, 1}})).ok());
  ASSERT_TRUE(Add("c", Encode({{1, 5}, {2, -5}, {4, 1}})).ok());
  auto b = StringInternStore::Intern("b");
  ASSERT_TRUE(index.RemoveRecord(b, DeletionType::kRecord).ok());
  ASSERT_TRUE(Add("a", Encode({{1, 4}, {2, -4}})).ok());
  auto c = StringInternStore::Intern("c");
  ASSERT_TRUE(index
                  .ModifyRecord(c, AttributeData(vmsdk::MakeUniqueValkeyString(
                                       Encode({{1, 7}, {2, -7}, {5, 2}}))))
                  .ok());
  ASSERT_TRUE(
      index.RemoveRecord(StringInternStore::Intern("z"), DeletionType::kRecord)
          .ok());
  ASSERT_TRUE(
      index.ModifyRecord(c, AttributeData(vmsdk::MakeUniqueValkeyString("bad")))
          .ok());
  ASSERT_TRUE(Add("b", Encode({{1, 8}, {2, -8}})).ok());
  auto result = Search(Encode({{1, 1}, {2, 1}}));
  ASSERT_TRUE(result.ok());
  ASSERT_EQ(result->size(), 2);
  EXPECT_EQ((*result)[0].external_id->Str(), "a");
  EXPECT_EQ((*result)[1].external_id->Str(), "b");
  EXPECT_EQ((*result)[0].distance, 0);
  EXPECT_EQ((*result)[1].distance, 0);
  EXPECT_TRUE(Search(Encode({{4, 1}}))->empty());
  EXPECT_TRUE(Search(Encode({{5, 1}}))->empty());
  EXPECT_EQ(index.GetTrackedKeyCount(), 2);
}
}  // namespace
}  // namespace valkey_search::indexes
