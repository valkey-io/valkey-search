/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

// Unit tests for VectorSVS<T>::SaveIndexImpl / LoadFromRDB (src/indexes/
// vector_svs.cc). Covers docs/svs-rdb/design.md: empty index, populated
// round-trip per compression mode, the terminator invariant, header
// validation, and the duplicate-label metric (not the label-count gate,
// which design.md's "Corrected in round 2" paragraph says does not exist).

#include "src/indexes/vector_svs.h"

#include <sys/mman.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "absl/algorithm/container.h"
#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/strings/strip.h"
#include "absl/synchronization/notification.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "gmock/gmock.h"
#include "google/protobuf/unknown_field_set.h"
#include "gtest/gtest.h"
#include "src/attribute_data.h"
#include "src/attribute_data_type.h"
#include "src/index_schema.pb.h"
#include "src/indexes/fp16.h"
#include "src/indexes/index_base.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/svs_index.pb.h"
#include "src/indexes/svs_limits.h"
#include "src/indexes/vector_base.h"
#include "src/indexes/vector_flat.h"
#include "src/metrics.h"
#include "src/rdb_serialization.h"
#include "src/utils/cancel.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search_options.h"
#include "svs/c/svs_c.h"
#include "testing/common.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/huge_page_allocation.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/testing_infra/module.h"
#include "vmsdk/src/testing_infra/utils.h"

namespace valkey_search::indexes {

class VectorSVSTestPeer {
 public:
  static svs_index_h Handle(const VectorSVS<float> &index)
      ABSL_NO_THREAD_SAFETY_ANALYSIS {
    return index.svs_index_;
  }
  static bool MutationsExclusive(const VectorSVS<float> &index) {
    return index.mutations_exclusive_.load();
  }
  static absl::Mutex &ResizeMutex(VectorSVS<float> &index) {
    return index.resize_mutex_;
  }
  static void ConsolidateConcurrently(VectorSVS<float> &index) {
    index.ConsolidateConcurrently();
  }
  // Waits for a background consolidation the writer pool is running.
  static void WaitForConsolidation(const VectorSVS<float> &index) {
    const absl::Time deadline = absl::Now() + absl::Seconds(30);
    while (index.consolidating_.load() && absl::Now() < deadline) {
      absl::SleepFor(absl::Milliseconds(1));
    }
    EXPECT_FALSE(index.consolidating_.load()) << "consolidation still running";
  }
  static int RunningMaintenance() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    absl::MutexLock lock(&SvsMaintenance::mutex_);
    return SvsMaintenance::running_;
  }
  static void ResumeMaintenance() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    absl::MutexLock lock(&SvsMaintenance::mutex_);
    SvsMaintenance::stopped_ = false;
  }
  static size_t MemoryBytesForInfo(const VectorSVS<float> &index) {
    return index.MemoryBytesForInfo();
  }
  static absl::Mutex &ConsolidationMutex(VectorSVS<float> &index) {
    return index.consolidation_mutex_;
  }
  // As if a background consolidation were scheduled.
  static void SetConsolidating(VectorSVS<float> &index, bool consolidating) {
    index.consolidating_.store(consolidating);
  }
  static size_t DeletedIdCount(const VectorSVS<float> &index)
      ABSL_NO_THREAD_SAFETY_ANALYSIS {
    absl::ReaderMutexLock lock(&index.label_mutex_);
    return index.deleted_ids_.size();
  }
  template <typename T>
  static bool CompressionPending(const VectorSVS<T> &index) {
    return index.compression_pending_.load();
  }
  static absl::Status AddPoint(VectorSVS<float> &index, uint64_t id,
                               const float *fp32)
      ABSL_NO_THREAD_SAFETY_ANALYSIS {
    absl::ReaderMutexLock lock(&index.resize_mutex_);
    return index.AddPoint(id, fp32);
  }
  static SVSBuildConfig &BuildConfig(VectorSVS<float> &index) {
    return index.build_config_;
  }
};

namespace {

constexpr int kDimensions = 8;

auto IndexToKey = [](int i) {
  return StringInternStore::Intern(absl::StrCat(i, "_key"));
};

// GetLabelCount / GetMaxLoadedLabel are public on VectorBase but VectorSVS
// re-declares its overrides under `protected:` (they're implementation
// detail there); access control resolves on the static type, so a caller
// outside the class needs the VectorBase view to reach them at all.
VectorBase *AsBase(const std::shared_ptr<VectorSVS<float>> &p) {
  return p.get();
}

// A token that is never cancelled and never reads the clock, for tests that
// search from several threads at once.
cancel::Token NeverCancelledToken() {
  return cancel::MakeForTesting([] { return false; });
}

// A token whose deadline has already passed. Its periodic poll reads the clock
// only every TimeoutPollFrequency calls, so IsCancelled() still returns false
// for the first polls while IsCancelledNow() reports the deadline: what an SVS
// query sees when it times out between the token's periodic deadline checks.
cancel::Token DeadlinePassedToken() { return cancel::Make(-1, nullptr); }

class VectorSVSTest : public ValkeySearchTest {
 public:
  // Enabling a pause point flips a process-global switch that makes every
  // BACKGROUND_PAUSEPOINT take a mutex; put it back so later tests keep
  // their interleavings.
  void TearDown() override {
    vmsdk::debug::pause_points_enabled = false;
    ValkeySearchTest::TearDown();
  }
  HashAttributeDataType hash_attribute_data_type_;
  const char *attribute_identifier = "attribute_identifier_1";
  data_model::AttributeDataType attribute_data_type =
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH;
};

// Registers OpenKey / HashGet mocks that serve `records[i]` for key
// "<i>_key", as LoadTrackedKeys needs to re-read every vector from the live
// keyspace (design.md "Labels").
void ExpectHashGetsForRecords(std::vector<ValkeyModuleString *> &records) {
  EXPECT_CALL(*kMockValkeyModule, OpenKey(testing::_, testing::_, testing::_))
      .WillRepeatedly(TestValkeyModule_OpenKeyDefaultImpl);
  EXPECT_CALL(*kMockValkeyModule,
              HashGet(testing::_, VALKEYMODULE_HASH_CFIELDS, testing::_,
                      testing::An<ValkeyModuleString **>(),
                      testing::TypedEq<void *>(nullptr)))
      .WillRepeatedly([&records](ValkeyModuleKey *key, int, const char *,
                                 ValkeyModuleString **value_out, void *) {
        auto key_str = absl::string_view(key->key);
        CHECK(absl::ConsumeSuffix(&key_str, "_key"));
        int index;
        CHECK(absl::SimpleAtoi(key_str, &index));
        *value_out = records[index];
        ValkeyModule_RetainString(nullptr, records[index]);
        return VALKEYMODULE_OK;
      });
}

// -- Empty index -------------------------------------------------------------

TEST_F(VectorSVSTest, EmptyIndexRoundTrip) {
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  EXPECT_EQ(AsBase(*index)->GetLabelCount(), 0u);
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), 0u);

  // Handle-less empty index: no SVS call happened on either side of the
  // round trip, and the loaded instance still bootstraps on the first HSET.
  auto vectors = DeterministicallyGenerateVectors(1, kDimensions, 1.0);
  auto result = testing_infra::AddVectorRecord(**loaded, IndexToKey(0),
                                               VectorToStr(vectors[0]));
  VMSDK_EXPECT_OK(result);
  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), 1u);
}

// -- Populated round trip, every compression mode ---------------------------

class VectorSVSCompressionTest
    : public VectorSVSTest,
      public testing::WithParamInterface<data_model::SVSCompressionType> {};

TEST_P(VectorSVSCompressionTest, PopulatedRoundTrip) {
  const size_t kNumVectors = 20;
  FakeSafeRDB rdb;
  auto vectors =
      DeterministicallyGenerateVectors(kNumVectors, kDimensions, 5.0);
  std::vector<ValkeyModuleString *> records(kNumVectors);
  for (size_t i = 0; i < kNumVectors; ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
  }

  auto proto = CreateSVSVectorIndexProto(
      kDimensions, data_model::DISTANCE_METRIC_L2, GetParam());
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  for (size_t i = 0; i < kNumVectors; ++i) {
    auto result = testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                 VectorToStr(vectors[i]));
    VMSDK_EXPECT_OK(result);
  }
  ASSERT_EQ(AsBase(*index)->GetLabelCount(), kNumVectors);
  const uint64_t max_label = AsBase(*index)->GetMaxLoadedLabel();

  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));

  ExpectHashGetsForRecords(records);

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));

  // Structural fidelity: the label set and the max-label watermark (which
  // gates inc_id_ on the next HSET, design.md "Labels") match the original.
  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), kNumVectors);
  EXPECT_EQ(AsBase(*loaded)->GetMaxLoadedLabel(), max_label);

  // The SVS stream itself round-tripped: querying with a saved vector finds
  // it as its own nearest neighbor through the *loaded* SVS index.
  auto query = VectorToStr(vectors[0]);
  auto search_result = (*loaded)->Search(query, 1, CancelNever());
  VMSDK_EXPECT_OK(search_result);
  ASSERT_EQ(search_result->size(), 1u);
  EXPECT_EQ((*search_result)[0].external_id, IndexToKey(0));

  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

// A change queued when a save forked: the RDB's SVS payload holds vector A
// for a key whose keyspace value is already B. The load fills the key's
// record from the keyspace (B), and replaying the queued change must still
// update SVS's graph, not look unchanged against that record.
TEST_P(VectorSVSCompressionTest, ReplayedChangeAfterLoadReachesSvs) {
  const size_t kNumVectors = 20;
  FakeSafeRDB rdb;
  auto vectors =
      DeterministicallyGenerateVectors(kNumVectors, kDimensions, 5.0);
  auto proto = CreateSVSVectorIndexProto(
      kDimensions, data_model::DISTANCE_METRIC_L2, GetParam());
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  for (size_t i = 0; i < kNumVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));

  // Key 0 changed after the save: far from every saved vector.
  std::vector<float> changed = vectors[0];
  changed[0] += 100.0f;
  std::vector<ValkeyModuleString *> records(kNumVectors);
  for (size_t i = 0; i < kNumVectors; ++i) {
    const auto &v = i == 0 ? changed : vectors[i];
    records[i] = ValkeyModule_CreateString(nullptr, (const char *)v.data(),
                                           kDimensions * sizeof(float));
  }
  ExpectHashGetsForRecords(records);
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));

  // The replay, as the mutation queue applies it after the load.
  auto replayed = testing_infra::ModifyVectorRecord(**loaded, IndexToKey(0),
                                                    VectorToStr(changed));
  VMSDK_EXPECT_OK(replayed);
  EXPECT_EQ(*replayed, indexes::RecordResult::kAdded);

  auto result = (*loaded)->Search(VectorToStr(changed), 1, CancelNever());
  VMSDK_EXPECT_OK(result);
  ASSERT_EQ(result->size(), 1u);
  EXPECT_EQ((*result)[0].external_id, IndexToKey(0));
  EXPECT_LT((*result)[0].distance, 1.0f);

  // A key that didn't change is still recognized as unchanged: re-indexing it
  // after the load doesn't re-add it to SVS.
  auto unchanged = testing_infra::ModifyVectorRecord(**loaded, IndexToKey(1),
                                                     VectorToStr(vectors[1]));
  VMSDK_EXPECT_OK(unchanged);
  EXPECT_EQ(*unchanged, indexes::RecordResult::kMissing);

  // Once replayed, an identical write is recognized as unchanged again.
  auto again = testing_infra::ModifyVectorRecord(**loaded, IndexToKey(0),
                                                 VectorToStr(changed));
  VMSDK_EXPECT_OK(again);
  EXPECT_EQ(*again, indexes::RecordResult::kMissing);

  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

INSTANTIATE_TEST_SUITE_P(
    CompressionModes, VectorSVSCompressionTest,
    testing::Values(data_model::SVS_COMPRESSION_NONE,
                    data_model::SVS_COMPRESSION_FP16,
                    data_model::SVS_COMPRESSION_SQ8),
    [](const testing::TestParamInfo<data_model::SVSCompressionType> &info) {
      return data_model::SVSCompressionType_Name(info.param);
    });

// -- Save after deletes -------------------------------------------------------

// Deletes only mark SVS slots, and svs_index_ stays non-null even with no
// live entries, so the save path's consolidate/compact runs over the deleted
// slots. Covers the entry point being deleted and zero survivors.
struct DeleteCase {
  const char *name;
  std::vector<size_t> deleted;
};

class VectorSVSDeleteBeforeSaveTest
    : public VectorSVSTest,
      public testing::WithParamInterface<DeleteCase> {};

TEST_P(VectorSVSDeleteBeforeSaveTest, SaveAndLoadAfterDeletes) {
  const size_t kNumVectors = 10;
  FakeSafeRDB rdb;
  auto vectors =
      DeterministicallyGenerateVectors(kNumVectors + 1, kDimensions, 5.0);
  std::vector<ValkeyModuleString *> records(kNumVectors + 1);
  for (size_t i = 0; i <= kNumVectors; ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
  }

  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  for (size_t i = 0; i < kNumVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  for (size_t i : GetParam().deleted) {
    VMSDK_EXPECT_OK((*index)->RemoveRecord(IndexToKey(i), DeletionType::kNone));
  }
  const size_t survivors = kNumVectors - GetParam().deleted.size();
  ASSERT_EQ(AsBase(*index)->GetLabelCount(), survivors);

  auto save_status = (*index)->SaveIndex(RDBChunkOutputStream(&rdb));
  ASSERT_TRUE(save_status.ok()) << save_status;
  auto keys_status = (*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb));
  ASSERT_TRUE(keys_status.ok()) << keys_status;

  ExpectHashGetsForRecords(records);
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  ASSERT_TRUE(loaded.ok()) << loaded.status();
  auto load_keys_status =
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb));
  ASSERT_TRUE(load_keys_status.ok()) << load_keys_status;
  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), survivors);

  // Every survivor is still its own nearest neighbour after the reload.
  for (size_t i = 0; i < kNumVectors; ++i) {
    if (absl::c_linear_search(GetParam().deleted, i)) continue;
    auto search_result =
        (*loaded)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    ASSERT_TRUE(search_result.ok()) << search_result.status();
    ASSERT_EQ(search_result->size(), 1u);
    EXPECT_EQ((*search_result)[0].external_id, IndexToKey(i));
  }

  // The loaded index still accepts writes.
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
      **loaded, IndexToKey(kNumVectors), VectorToStr(vectors[kNumVectors])));
  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), survivors + 1);

  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

INSTANTIATE_TEST_SUITE_P(
    DeleteCases, VectorSVSDeleteBeforeSaveTest,
    testing::Values(DeleteCase{"AllDeleted", {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}},
                    DeleteCase{"FirstInsertedDeleted", {0}},
                    DeleteCase{"AllButOneDeleted",
                               {0, 1, 2, 3, 4, 5, 6, 7, 8}}),
    [](const testing::TestParamInfo<DeleteCase> &info) {
      return std::string(info.param.name);
    });

// A foreground SAVE / DEBUG RELOAD runs on the main thread while reader
// threads keep searching; SVS compacts the live index during the save, so
// the two must not overlap. Meaningful under TSAN; a plain build only checks
// that concurrent searches keep returning results.
TEST_F(VectorSVSTest, SaveWhileSearchingIsExclusive) {
  const size_t kNumVectors = 200;
  auto vectors =
      DeterministicallyGenerateVectors(kNumVectors, kDimensions, 5.0);
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  for (size_t i = 0; i < kNumVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  // Deleted slots give consolidate() and compact() real work to do.
  for (size_t i = 0; i < kNumVectors; i += 4) {
    VMSDK_EXPECT_OK((*index)->RemoveRecord(IndexToKey(i), DeletionType::kNone));
  }

  std::atomic<bool> stop{false};
  std::atomic<size_t> failed_searches{0};
  std::vector<std::thread> readers;
  for (int t = 0; t < 4; ++t) {
    readers.emplace_back([&, t] {
      // A token per reader that never reads the clock: a token serves one
      // query at a time, and the test module's clock isn't thread-safe.
      cancel::Token token = NeverCancelledToken();
      for (size_t q = t; !stop.load(); q = (q + 1) % kNumVectors) {
        auto result = (*index)->Search(VectorToStr(vectors[q]), 5, token);
        if (!result.ok() || result->empty()) ++failed_searches;
      }
    });
  }
  for (int round = 0; round < 5; ++round) {
    FakeSafeRDB rdb;
    auto status = (*index)->SaveIndex(RDBChunkOutputStream(&rdb));
    EXPECT_TRUE(status.ok()) << status;
  }
  stop = true;
  for (auto &reader : readers) reader.join();
  EXPECT_EQ(failed_searches.load(), 0u);
}

// -- Recall and payload span verification ------------------------------------

constexpr int kRecallTestDimensions = 128;
constexpr size_t kRecallTestVectorCount = 1000;

TEST_F(VectorSVSTest, SaveAndLoadSvsWithRecallAndMultipleChunks) {
  const uint64_t k = 10;
  FakeSafeRDB rdb;
  auto vectors = DeterministicallyGenerateVectors(kRecallTestVectorCount,
                                                  kRecallTestDimensions, 2.2);

  // Load vectors into a Flat index as ground truth
  auto index_flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kRecallTestDimensions,
                                 data_model::DISTANCE_METRIC_L2,
                                 kRecallTestVectorCount + 100, 250),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index_flat);
  for (size_t i = 0; i < vectors.size(); ++i) {
    auto result = testing_infra::AddVectorRecord(*(*index_flat), IndexToKey(i),
                                                 VectorToStr(vectors[i]));
    VMSDK_EXPECT_OK(result);
  }

  // Create and save SVS index
  auto proto = CreateSVSVectorIndexProto(kRecallTestDimensions,
                                         data_model::DISTANCE_METRIC_L2,
                                         data_model::SVS_COMPRESSION_NONE);
  auto index_svs = VectorSVS<float>::Create(proto, attribute_identifier,
                                            attribute_data_type, 0);
  VMSDK_EXPECT_OK(index_svs);
  for (size_t i = 0; i < vectors.size(); ++i) {
    auto result = testing_infra::AddVectorRecord(**index_svs, IndexToKey(i),
                                                 VectorToStr(vectors[i]));
    VMSDK_EXPECT_OK(result);
  }
  VMSDK_EXPECT_OK((*index_svs)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*index_svs)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));

  // Set up mocks for LoadTrackedKeys
  std::vector<ValkeyModuleString *> records(kRecallTestVectorCount);
  for (size_t i = 0; i < kRecallTestVectorCount; ++i) {
    records[i] =
        ValkeyModule_CreateString(nullptr, (const char *)vectors[i].data(),
                                  kRecallTestDimensions * sizeof(float));
  }
  ExpectHashGetsForRecords(records);

  // Load SVS index
  auto loaded_svs = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded_svs);
  VMSDK_EXPECT_OK((*loaded_svs)
                      ->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                        SupplementalContentChunkIter(&rdb)));

  // Verify recall against ground truth is >= 0.9
  auto recall = CalcRecall(index_flat->get(), loaded_svs->get(), k,
                           kRecallTestDimensions, std::nullopt);
  EXPECT_GE(recall, 0.9f);

  // Verify payload spans multiple chunks
  FakeSafeRDB count_rdb;
  VMSDK_EXPECT_OK((*index_svs)->SaveIndex(RDBChunkOutputStream(&count_rdb)));
  size_t payload_chunk_count = 0;
  {
    SupplementalContentChunkIter iter(&count_rdb);
    while (iter.HasNext()) {
      auto chunk = iter.Next();
      ASSERT_TRUE(chunk.ok());
      // Presence of the field, not its length, separates payload from the
      // sentinel; a zero-length chunk is ordinary payload and must be counted.
      if ((*chunk)->has_binary_content()) {
        ++payload_chunk_count;
      }
    }
  }
  EXPECT_GT(payload_chunk_count, 1);

  // Cleanup
  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

// -- Header validation --------------------------------------------------------
//
// LoadFromRDB hard-fails on four header/proto disagreements: format_version,
// build_config, dimensionality, and element_type. (An svs_version mismatch
// rebuilds from the keyspace instead; see RebuildsFromKeyspaceOnSvsVersion-
// Mismatch.) Each case below builds one header that is otherwise valid
// and corrupts exactly one field, so a case can only pass by tripping the
// gate it names, not some earlier one.

// Known-good value for a header that must pass the format_version gate so a
// later gate in the same header can be exercised instead. Mirrors
// kSvsHeaderFormatVersion (vector_svs.cc, private to that file); update this
// if that constant ever bumps.
constexpr uint32_t kKnownGoodFormatVersion = 1;

// Builds a header that matches `proto` on every field the corrupt-* mutators
// below don't touch, with has_index=false so no real SVS stream is needed.
data_model::SVSIndexHeader ValidHeaderFor(
    const data_model::VectorIndex &proto) {
  data_model::SVSIndexHeader header;
  header.set_format_version(kKnownGoodFormatVersion);
  header.set_svs_version(svs_get_version());
  header.set_has_index(false);
  header.set_element_type(data_model::VECTOR_DATA_TYPE_FLOAT32);
  header.set_dimensionality(kDimensions);
  *header.mutable_build_config() = proto.svs_vamana_algorithm();
  return header;
}

struct HeaderGateCase {
  std::string name;
  void (*corrupt)(data_model::SVSIndexHeader &header);
  std::string expected_substring;
};

const HeaderGateCase kHeaderGateCases[] = {
    {"FormatVersion",
     [](data_model::SVSIndexHeader &h) {
       // Any value the real constant will never legitimately take proves
       // the gate without exporting kSvsHeaderFormatVersion for this test.
       h.set_format_version(0xFFFFFFFFu);
     },
     "format_version mismatch"},
    {"BuildConfig",
     [](data_model::SVSIndexHeader &h) {
       // design.md "Header": compression is the one build-config field that
       // genuinely has to match the payload, so corrupt that one.
       h.mutable_build_config()->set_compression(
           data_model::SVS_COMPRESSION_FP16);
     },
     "build_config does not match the index definition"},
    {"Dimensionality",
     [](data_model::SVSIndexHeader &h) {
       h.set_dimensionality(h.dimensionality() + 1);
     },
     "dimensionality mismatch"},
    {"ElementType",
     [](data_model::SVSIndexHeader &h) {
       h.set_element_type(data_model::VECTOR_DATA_TYPE_FLOAT16);
     },
     "element_type mismatch"},
};

// SEARCH_WINDOW_SIZE is a search-time setting, not part of the stored
// layout, so an RDB saved with a different value still loads.
TEST_F(VectorSVSTest, LoadIgnoresSearchWindowSize) {
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  data_model::SVSIndexHeader header = ValidHeaderFor(proto);
  header.mutable_build_config()->set_search_window_size(
      proto.svs_vamana_algorithm().search_window_size() + 5);
  {
    RDBChunkOutputStream out(&rdb);
    VMSDK_EXPECT_OK(out.SaveString(header.SerializeAsString()));
    VMSDK_EXPECT_OK(out.Close());
  }
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded) << loaded.status();
}

class VectorSVSHeaderGateTest
    : public VectorSVSTest,
      public testing::WithParamInterface<HeaderGateCase> {};

TEST_P(VectorSVSHeaderGateTest, LoadFromRdbRejectsCorruptedField) {
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);

  data_model::SVSIndexHeader header = ValidHeaderFor(proto);
  GetParam().corrupt(header);
  std::string serialized;
  ASSERT_TRUE(header.SerializeToString(&serialized));

  {
    RDBChunkOutputStream out(&rdb);
    VMSDK_EXPECT_OK(out.SaveString(serialized));
    VMSDK_EXPECT_OK(out.Close());
  }

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  EXPECT_EQ(loaded.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(loaded.status().message(),
              testing::HasSubstr(GetParam().expected_substring));
}

INSTANTIATE_TEST_SUITE_P(
    HeaderGates, VectorSVSHeaderGateTest, testing::ValuesIn(kHeaderGateCases),
    [](const testing::TestParamInfo<HeaderGateCase> &info) {
      return info.param.name;
    });

TEST_F(VectorSVSTest, LoadFromRdbRejectsCorruptHeader) {
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  // An unterminated varint: a byte with the continuation bit set followed
  // by nothing valid to continue it. Guaranteed to fail ParseFromString.
  std::string garbage(10, '\xFF');
  {
    RDBChunkOutputStream out(&rdb);
    VMSDK_EXPECT_OK(out.SaveString(garbage));
    VMSDK_EXPECT_OK(out.Close());
  }

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  EXPECT_EQ(loaded.status().code(), absl::StatusCode::kInternal);
  EXPECT_THAT(loaded.status().message(),
              testing::HasSubstr("Could not deserialize SVS index header"));
}

// -- The terminator invariant -------------------------------------------------

TEST_F(VectorSVSTest, LoadFromRdbRejectsPayloadChunksRemainingAfterSvsStops) {
  FakeSafeRDB original_rdb;
  auto vectors = DeterministicallyGenerateVectors(5, kDimensions, 3.0);
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  for (size_t i = 0; i < vectors.size(); ++i) {
    auto result = testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                 VectorToStr(vectors[i]));
    VMSDK_EXPECT_OK(result);
  }
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&original_rdb)));

  // Copy every real chunk (header plus SVS stream payload, stopping before
  // the sentinel) into a new RDB, then splice in one extra payload chunk
  // before the sentinel. SVS stops reading the instant its last component
  // is complete (design.md "The terminator invariant") and never asks for
  // the spliced-in chunk, so it is left unconsumed.
  FakeSafeRDB spliced_rdb;
  {
    SupplementalContentChunkIter in_iter(&original_rdb);
    RDBChunkOutputStream out(&spliced_rdb);
    while (in_iter.HasNext()) {
      auto chunk = in_iter.Next();
      ASSERT_TRUE(chunk.ok());
      VMSDK_EXPECT_OK(out.SaveString((*chunk)->binary_content()));
    }
    VMSDK_EXPECT_OK(out.SaveString("extra-unread-chunk"));
    VMSDK_EXPECT_OK(out.Close());
  }

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&spliced_rdb), 0);
  EXPECT_EQ(loaded.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(loaded.status().message(),
              testing::HasSubstr("payload chunks remain"));
}

TEST_F(VectorSVSTest, LoadFromRdbRejectsTrailingChunksForEmptyIndex) {
  FakeSafeRDB original_rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&original_rdb)));

  // An empty save writes exactly one real chunk, the header, so the iterator's
  // one-chunk lookahead is already done once the header is handed out.
  FakeSafeRDB spliced_rdb;
  {
    SupplementalContentChunkIter in_iter(&original_rdb);
    auto header = in_iter.Next();
    VMSDK_EXPECT_OK(header);
    EXPECT_FALSE(in_iter.HasNext());
    RDBChunkOutputStream out(&spliced_rdb);
    VMSDK_EXPECT_OK(out.SaveString((*header)->binary_content()));
    VMSDK_EXPECT_OK(out.SaveString("extra-unread-chunk"));
    VMSDK_EXPECT_OK(out.Close());
  }

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&spliced_rdb), 0);
  EXPECT_EQ(loaded.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_THAT(loaded.status().message(),
              testing::HasSubstr("payload chunks remain"));
}

TEST_F(VectorSVSTest, LoadFromRdbRejectsPayloadTruncatedBeforeSvsIsSatisfied) {
  FakeSafeRDB original_rdb;
  auto vectors = DeterministicallyGenerateVectors(5, kDimensions, 3.0);
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  for (size_t i = 0; i < vectors.size(); ++i) {
    auto result = testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                 VectorToStr(vectors[i]));
    VMSDK_EXPECT_OK(result);
  }
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&original_rdb)));

  // Drop the tail of the last graph payload behind a clean terminator: only SVS
  // can tell the stream is short, and before failbit it loaded stale rows.
  FakeSafeRDB truncated_rdb;
  {
    SupplementalContentChunkIter in_iter(&original_rdb);
    RDBChunkOutputStream out(&truncated_rdb);
    auto header = in_iter.Next();
    ASSERT_TRUE(header.ok());
    VMSDK_EXPECT_OK(out.SaveString((*header)->binary_content()));
    std::string payload;
    while (in_iter.HasNext()) {
      auto chunk = in_iter.Next();
      ASSERT_TRUE(chunk.ok());
      payload += (*chunk)->binary_content();
    }
    VMSDK_EXPECT_OK(out.SaveString(payload.substr(0, payload.size() - 16)));
    VMSDK_EXPECT_OK(out.Close());
  }

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&truncated_rdb), 0);
  EXPECT_FALSE(loaded.ok());
}

// -- Duplicate-label metric ---------------------------------------------------

TEST_F(VectorSVSTest, DuplicateLabelOnLoadIncrementsMetric) {
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);

  // Two distinct tracked keys sharing one internal_id: not reachable through
  // the real SaveTrackedKeys path, but exactly what a duplicate label on
  // load looks like to GetOrCreateVectorLockFree, which is what the metric
  // (src/metrics.h:89) actually fires on (design.md "Corrected in round 2").
  auto vectors = DeterministicallyGenerateVectors(2, kDimensions, 1.0);
  std::vector<ValkeyModuleString *> records(2);
  for (int i = 0; i < 2; ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
  }
  ExpectHashGetsForRecords(records);

  FakeSafeRDB rdb;
  {
    RDBChunkOutputStream out(&rdb);
    for (int i = 0; i < 2; ++i) {
      data_model::TrackedKeyMetadata metadata;
      metadata.set_key(absl::StrCat(i, "_key"));
      metadata.set_internal_id(1);  // same label for both keys
      VMSDK_EXPECT_OK(out.SaveString(metadata.SerializeAsString()));
    }
    VMSDK_EXPECT_OK(out.Close());
  }

  uint64_t baseline = Metrics::GetStats().svs_duplicate_label_on_load_cnt;
  VMSDK_EXPECT_OK(
      (*index)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                SupplementalContentChunkIter(&rdb)));
  EXPECT_EQ(Metrics::GetStats().svs_duplicate_label_on_load_cnt - baseline, 1u);
  // Only one slot exists: the duplicate never got its own map entry.
  EXPECT_EQ(AsBase(*index)->GetLabelCount(), 1u);

  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

// -- Custom SVS allocator parity between build and stream load --------------

std::atomic<int64_t> g_external_memory_net_bytes{0};

int StubIncrExternalMemory(size_t bytes) {
  g_external_memory_net_bytes.fetch_add(static_cast<int64_t>(bytes));
  return VALKEYMODULE_OK;
}

int StubDecrExternalMemory(size_t bytes) {
  g_external_memory_net_bytes.fetch_sub(static_cast<int64_t>(bytes));
  return VALKEYMODULE_OK;
}

// The hooks are process-global; leaving them set silently switches every later
// SVS test in the binary onto the mmap allocator.
class ScopedExternalMemoryCounter {
 public:
  ScopedExternalMemoryCounter()
      : saved_incr_(ValkeyModule_IncrExternalMemory),
        saved_decr_(ValkeyModule_DecrExternalMemory) {
    ValkeyModule_IncrExternalMemory = StubIncrExternalMemory;
    ValkeyModule_DecrExternalMemory = StubDecrExternalMemory;
    g_external_memory_net_bytes.store(0);
  }
  ScopedExternalMemoryCounter(const ScopedExternalMemoryCounter &) = delete;
  ScopedExternalMemoryCounter &operator=(const ScopedExternalMemoryCounter &) =
      delete;
  ~ScopedExternalMemoryCounter() {
    ValkeyModule_IncrExternalMemory = saved_incr_;
    ValkeyModule_DecrExternalMemory = saved_decr_;
  }

  int64_t net_bytes() const { return g_external_memory_net_bytes.load(); }

 private:
  int (*saved_incr_)(size_t);
  int (*saved_decr_)(size_t);
};

TEST_F(VectorSVSTest, StreamLoadAllocatesSameBytesAsBuild) {
  ScopedExternalMemoryCounter guard;

  constexpr int kAllocDimensions = 4;
  constexpr size_t kAllocVectorCount = 1000;
  FakeSafeRDB rdb;
  auto vectors = DeterministicallyGenerateVectors(kAllocVectorCount,
                                                  kAllocDimensions, 2.2);
  std::vector<ValkeyModuleString *> records(kAllocVectorCount);
  for (size_t i = 0; i < kAllocVectorCount; ++i) {
    records[i] =
        ValkeyModule_CreateString(nullptr, (const char *)vectors[i].data(),
                                  kAllocDimensions * sizeof(float));
  }

  auto proto = CreateSVSVectorIndexProto(kAllocDimensions,
                                         data_model::DISTANCE_METRIC_L2,
                                         data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  for (size_t i = 0; i < kAllocVectorCount; ++i) {
    auto result = testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                 VectorToStr(vectors[i]));
    VMSDK_EXPECT_OK(result);
  }

  const int64_t built = guard.net_bytes();
  ASSERT_GT(built, 0) << "custom allocator was not installed on the builder; "
                         "check the ValkeyModule_Incr/DecrExternalMemory "
                         "gate in vector_svs.cc";

  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));

  index->reset();
  ASSERT_EQ(guard.net_bytes(), 0)
      << "deallocating the built index did not return net bytes to zero; "
         "build and destroy are asymmetric on the custom allocator";

  ExpectHashGetsForRecords(records);

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));

  const int64_t loaded_bytes = guard.net_bytes();
  EXPECT_EQ(loaded_bytes, built)
      << "built=" << built << " loaded=" << loaded_bytes
      << " delta=" << (built - loaded_bytes);

  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

// -- SVS blocks and vmsdk's huge-page allocation ------------------------------

// Bytes in this process's mappings flagged MADV_HUGEPAGE ("hg" in smaps).
size_t MadvisedHugePageBytes() {
  std::ifstream smaps("/proc/self/smaps");
  size_t total = 0;
  size_t size_kb = 0;
  std::string raw;
  while (std::getline(smaps, raw)) {
    absl::string_view line = raw;
    if (absl::ConsumePrefix(&line, "Size:")) {
      size_kb = 0;
      (void)absl::SimpleAtoi(
          absl::StripSuffix(absl::StripAsciiWhitespace(line), "kB"), &size_kb);
    } else if (absl::ConsumePrefix(&line, "VmFlags:")) {
      if (absl::StrContains(absl::StrCat(line, " "), " hg ")) {
        total += size_kb * 1024;
      }
    }
  }
  return total;
}

bool KernelAcceptsMadvHugepage() {
  void *p = mmap(nullptr, vmsdk::kHugePageSize, PROT_READ | PROT_WRITE,
                 MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (p == MAP_FAILED) return false;
  const bool ok = madvise(p, vmsdk::kHugePageSize, MADV_HUGEPAGE) == 0;
  munmap(p, vmsdk::kHugePageSize);
  return ok;
}

class ScopedHugePageAllocation {
 public:
  explicit ScopedHugePageAllocation(bool enabled) {
    vmsdk::SetHugePageAllocationEnabled(enabled);
  }
  ~ScopedHugePageAllocation() { vmsdk::SetHugePageAllocationEnabled(true); }
};

absl::StatusOr<std::shared_ptr<VectorSVS<float>>> BuildSmallFloatIndex(
    size_t count) {
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  VMSDK_ASSIGN_OR_RETURN(
      auto index,
      VectorSVS<float>::Create(proto, "attribute_identifier_1",
                               data_model::ATTRIBUTE_DATA_TYPE_HASH, 0));
  auto vectors = DeterministicallyGenerateVectors(count, kDimensions, 2.2);
  for (size_t i = 0; i < count; ++i) {
    VMSDK_RETURN_IF_ERROR(testing_infra::AddVectorRecord(
                              *index, IndexToKey(i), VectorToStr(vectors[i]))
                              .status());
  }
  return index;
}

constexpr size_t kSvsDefaultBlockBytes = 16 * 1024 * 1024;

// With huge pages on, SVS's 16 MiB blocks come from vmsdk's huge-page
// allocation (MADV_HUGEPAGE mappings); with the config off they are plain
// mappings. Either way, dropping the index returns the counters to zero.
TEST_F(VectorSVSTest, SvsBlocksFollowTheHugePageConfig) {
  if (!KernelAcceptsMadvHugepage()) {
    GTEST_SKIP() << "kernel rejects MADV_HUGEPAGE";
  }
  for (bool enabled : {true, false}) {
    SCOPED_TRACE(enabled ? "huge pages on" : "huge pages off");
    ScopedExternalMemoryCounter guard;
    ScopedHugePageAllocation huge(enabled);
    ASSERT_EQ(vmsdk::UseHugePageAllocation(), enabled);
    const size_t madvised_before = MadvisedHugePageBytes();
    {
      auto index = BuildSmallFloatIndex(100);
      ASSERT_TRUE(index.ok()) << index.status();
      EXPECT_GT(guard.net_bytes(), 0);
      const size_t madvised = MadvisedHugePageBytes() - madvised_before;
      if (enabled) {
        // At least one 16 MiB SVS block (the default block size with no
        // INITIAL_CAP). The vector records take one 2 MiB huge-page chunk of
        // their own, so a 2 MiB bound would pass without any SVS block.
        EXPECT_GE(madvised, kSvsDefaultBlockBytes);
      } else {
        EXPECT_EQ(madvised, 0u);
      }
    }
    EXPECT_EQ(guard.net_bytes(), 0);
    EXPECT_EQ(MadvisedHugePageBytes(), madvised_before);
  }
}

// The config can change while an index holds blocks from the other path;
// freeing must not depend on the current setting.
TEST_F(VectorSVSTest, HugePageConfigChangeWhileIndexLiveKeepsCountersRight) {
  for (bool enabled_at_build : {true, false}) {
    SCOPED_TRACE(enabled_at_build ? "built with huge pages on"
                                  : "built with huge pages off");
    ScopedExternalMemoryCounter guard;
    ScopedHugePageAllocation huge(enabled_at_build);
    auto index = BuildSmallFloatIndex(100);
    ASSERT_TRUE(index.ok()) << index.status();
    ASSERT_GT(guard.net_bytes(), 0);
    vmsdk::SetHugePageAllocationEnabled(!enabled_at_build);
    index->reset();
    EXPECT_EQ(guard.net_bytes(), 0);
  }
}

// -- Restored index vs built index: who guards concurrent writers -----------

svs_sync_kind_t SyncKindOf(svs_index_h handle) {
  svs_error_h err = svs_error_create();
  svs_sync_kind_t kind = SVS_SYNC_KIND_NONE;
  EXPECT_TRUE(svs_index_dynamic_get_sync_kind(handle, &kind, err))
      << svs_error_get_message(err);
  svs_error_free(err);
  return kind;
}

// A built index guards itself (FINE_GRAIN) and mutates under the shared
// lock; a restored one loads as FINE_GRAIN too. The module keeps mutations
// exclusive exactly when SVS reports SVS_SYNC_KIND_NONE.
TEST_F(VectorSVSTest, RestoredIndexMutationsMatchItsSyncKind) {
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(1, kDimensions, 1.0);
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  svs_index_h built = VectorSVSTestPeer::Handle(**index);
  ASSERT_NE(built, nullptr);
  EXPECT_EQ(SyncKindOf(built), SVS_SYNC_KIND_FINE_GRAIN);
  EXPECT_FALSE(VectorSVSTestPeer::MutationsExclusive(**index));

  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  svs_index_h restored = VectorSVSTestPeer::Handle(**loaded);
  ASSERT_NE(restored, nullptr);
  EXPECT_EQ(SyncKindOf(restored), SVS_SYNC_KIND_FINE_GRAIN);
  EXPECT_FALSE(VectorSVSTestPeer::MutationsExclusive(**loaded));
}

// -- Concurrent writers on a loaded index (as #19 does on a built one) -------

struct PreparedRecord {
  InternedStringPtr key;
  AttributeData data;
};

PreparedRecord PrepareRecord(VectorBase &index, int i,
                             const std::vector<float> &vector) {
  auto key = IndexToKey(i);
  auto valkey_str = vmsdk::MakeUniqueValkeyString(VectorToStr(vector));
  auto vec = VectorRegistry::Instance().DedupOrConstruct(
      key, valkey_str.get(), data_model::ATTRIBUTE_DATA_TYPE_HASH,
      index.GetDBNum(), &index);
  return PreparedRecord{key, AttributeData(std::move(vec))};
}

template <typename Work>
std::vector<absl::Status> RunWriters(int writers, Work work) {
  absl::Notification go;
  std::vector<absl::Status> statuses(writers);
  std::vector<std::thread> threads;
  threads.reserve(writers);
  for (int w = 0; w < writers; ++w) {
    threads.emplace_back([&, w] {
      go.WaitForNotification();
      statuses[w] = work(w);
    });
  }
  go.Notify();
  for (auto &t : threads) t.join();
  return statuses;
}

constexpr int kLoadWriters = 8;
constexpr int kLoadPerWriter = 50;
constexpr int kLoadConcurrentVectors = kLoadWriters * kLoadPerWriter;

TEST_F(VectorSVSTest, EightWritersAddConcurrentlyAfterLoad) {
  // Save an index holding key 0 (internal id 0), restore it the way the
  // server does (LoadFromRDB + LoadTrackedKeys, so inc_id_ resumes at 1),
  // then add 400 vectors from 8 threads; every id must be its own nearest.
  // Searches run after the writers: in the server the index-schema phase
  // gate keeps searches and mutations apart, and the base class reads its
  // label map lock-free on that basis.
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kLoadConcurrentVectors + 1,
                                                  kDimensions, 10.0);
  std::vector<ValkeyModuleString *> records(1);
  records[0] = ValkeyModule_CreateString(
      nullptr, (const char *)vectors[0].data(), kDimensions * sizeof(float));
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  ExpectHashGetsForRecords(records);

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
  ASSERT_EQ(AsBase(*loaded)->GetLabelCount(), 1u);

  std::vector<PreparedRecord> prepared;
  prepared.reserve(kLoadConcurrentVectors + 1);
  prepared.emplace_back();  // slot 0 unused: key 0 is the restored vector
  for (int i = 1; i <= kLoadConcurrentVectors; ++i) {
    prepared.push_back(PrepareRecord(**loaded, i, vectors[i]));
  }
  auto statuses = RunWriters(kLoadWriters, [&](int w) {
    for (int i = 1 + w * kLoadPerWriter; i <= (w + 1) * kLoadPerWriter; ++i) {
      auto result =
          (*loaded)->AddRecord(prepared[i].key, std::move(prepared[i].data));
      if (!result.ok()) return result.status();
    }
    return absl::OkStatus();
  });
  for (const auto &status : statuses) EXPECT_TRUE(status.ok()) << status;

  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(),
            static_cast<size_t>(kLoadConcurrentVectors + 1));
  for (int i = 0; i <= kLoadConcurrentVectors; ++i) {
    auto result =
        (*loaded)->Search(VectorToStr(vectors[i]), 1, CancelNever(), nullptr,
                          /*ef_runtime=*/kLoadConcurrentVectors + 1);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_EQ(result->size(), 1u) << "id " << i;
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i)) << "id " << i;
  }
  ValkeyModule_FreeString(nullptr, records[0]);
}

// A foreground SAVE runs on the main thread while writer threads mutate, and
// writers update the label map outside resize_mutex_. Each case parks a writer
// where the map and SVS disagree on whether any entry is live, then saves:
// the save must succeed and its RDB must load back.
struct SaveRaceCase {
  const char *name;
  const char *pause_point;
  bool remove;  // true: park a remove after its SVS delete; false: an add
};

class VectorSVSSaveRaceTest : public VectorSVSTest,
                              public testing::WithParamInterface<SaveRaceCase> {
};

TEST_P(VectorSVSSaveRaceTest, SaveWhileWriterIsBetweenMapAndSvs) {
  const char *pause_point = GetParam().pause_point;
  const bool remove_case = GetParam().remove;
  auto vectors = DeterministicallyGenerateVectors(2, kDimensions, 5.0);
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  ASSERT_TRUE(index.ok()) << index.status();
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  if (!remove_case) {
    // Leave an SVS handle with no live entries for the add to land in.
    VMSDK_EXPECT_OK((*index)->RemoveRecord(IndexToKey(0), DeletionType::kNone));
  }

  // The vector record is built on the main thread, as the writer pool's
  // callers do; only the mutation runs on the writer thread.
  PreparedRecord to_add = PrepareRecord(**index, 1, vectors[1]);
  vmsdk::debug::PausePointControl(pause_point, true);
  absl::Status writer_status;
  std::thread writer([&] {
    if (remove_case) {
      writer_status =
          (*index)->RemoveRecord(IndexToKey(0), DeletionType::kNone).status();
    } else {
      writer_status =
          (*index)->AddRecord(to_add.key, std::move(to_add.data)).status();
    }
  });
  const absl::Time deadline = absl::Now() + absl::Seconds(10);
  while (vmsdk::debug::PausePointWaiters(pause_point).value_or(0) == 0 &&
         absl::Now() < deadline) {
    absl::SleepFor(absl::Milliseconds(1));
  }
  const bool parked =
      vmsdk::debug::PausePointWaiters(pause_point).value_or(0) == 1;

  FakeSafeRDB rdb;
  auto save_status = (*index)->SaveIndex(RDBChunkOutputStream(&rdb));
  vmsdk::debug::PausePointControl(pause_point, false);
  writer.join();

  ASSERT_TRUE(parked) << "writer never reached " << pause_point;
  EXPECT_TRUE(writer_status.ok()) << writer_status;
  ASSERT_TRUE(save_status.ok()) << save_status;
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  EXPECT_TRUE(loaded.ok()) << loaded.status();
}

INSTANTIATE_TEST_SUITE_P(
    SaveRaceCases, VectorSVSSaveRaceTest,
    testing::Values(SaveRaceCase{"RemoveOfLastEntry",
                                 "svs_remove_after_svs_delete",
                                 /*remove=*/true},
                    SaveRaceCase{"AddIntoEmptyHandle",
                                 "svs_add_after_map_reserve",
                                 /*remove=*/false}),
    [](const testing::TestParamInfo<SaveRaceCase> &info) {
      return std::string(info.param.name);
    });

// Observes the lock mode rather than the flag: with the test thread holding
// the shared side of resize_mutex_, an add on a built index proceeds (it
// takes the shared side too) while an add on a restored index waits for the
// exclusive side until the test lets go.
void HoldSharedWhile(absl::Mutex &mu, const std::function<void()> &body)
    ABSL_NO_THREAD_SAFETY_ANALYSIS {
  mu.ReaderLock();
  body();
  mu.ReaderUnlock();
}

// A FINE_GRAIN index consolidates under the shared lock, alongside writers
// and searches, and reclaims the deleted slots.
TEST_F(VectorSVSTest, ConsolidationRunsUnderTheSharedLock) {
  const size_t kKeys = 20;
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 2.0);
  for (size_t i = 0; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  for (size_t i = 0; i < kKeys / 2; ++i) {
    VMSDK_EXPECT_OK(
        (*index)->RemoveRecord(IndexToKey(i), indexes::DeletionType::kRecord));
  }
  ASSERT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), kKeys / 2);

  absl::Notification done;
  std::thread consolidator;
  bool finished_while_held = false;
  // Started while the shared lock is held, so finishing proves it doesn't
  // need the exclusive one.
  HoldSharedWhile(VectorSVSTestPeer::ResizeMutex(**index), [&] {
    consolidator = std::thread([&] {
      VectorSVSTestPeer::ConsolidateConcurrently(**index);
      done.Notify();
    });
    finished_while_held =
        done.WaitForNotificationWithTimeout(absl::Seconds(10));
  });
  consolidator.join();
  EXPECT_TRUE(finished_while_held)
      << "consolidation waited for the exclusive lock";
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), 0u);
  for (size_t i = kKeys / 2; i < kKeys; ++i) {
    auto result = (*index)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i));
  }
}

// Runs `body` while another thread holds `mu` (exclusively, or shared when
// `shared`).
void WhileHeldElsewhere(absl::Mutex &mu, bool shared,
                        const std::function<void()> &body)
    ABSL_NO_THREAD_SAFETY_ANALYSIS {
  absl::Notification held, release;
  std::thread holder([&]() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    shared ? mu.ReaderLock() : mu.Lock();
    held.Notify();
    release.WaitForNotification();
    shared ? mu.ReaderUnlock() : mu.Unlock();
  });
  held.WaitForNotification();
  body();
  release.Notify();
  holder.join();
}

// Shutdown waits for a running background consolidation, which SVS can't
// interrupt, and skips any that hasn't started. The running pass skips its
// compaction, so its slots stay counted until a later pass compacts them.
TEST_F(VectorSVSTest, StoppingMaintenanceWaitsForRunningAndSkipsQueued) {
  const size_t kKeys = 20;
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 2.0);
  for (size_t i = 0; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  for (size_t i = 0; i < kKeys / 2; ++i) {
    VMSDK_EXPECT_OK(
        (*index)->RemoveRecord(IndexToKey(i), indexes::DeletionType::kRecord));
  }
  absl::Cleanup resume = [] { VectorSVSTestPeer::ResumeMaintenance(); };
  absl::Notification stopped;
  std::thread consolidator, stopper;
  // Holding resize_mutex_ keeps the consolidation running (blocked) until the
  // stop is underway.
  WhileHeldElsewhere(
      VectorSVSTestPeer::ResizeMutex(**index), /*shared=*/false, [&] {
        consolidator = std::thread(
            [&] { VectorSVSTestPeer::ConsolidateConcurrently(**index); });
        while (VectorSVSTestPeer::RunningMaintenance() == 0) {
          absl::SleepFor(absl::Milliseconds(1));
        }
        stopper = std::thread([&] {
          SvsMaintenance::Stop();
          stopped.Notify();
        });
        EXPECT_FALSE(
            stopped.WaitForNotificationWithTimeout(absl::Milliseconds(200)))
            << "Stop returned while a consolidation was running";
      });
  consolidator.join();
  stopper.join();
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), kKeys / 2)
      << "compaction was skipped, so the slots aren't reusable yet";

  VMSDK_EXPECT_OK((*index)->RemoveRecord(IndexToKey(kKeys - 1),
                                         indexes::DeletionType::kRecord));
  VectorSVSTestPeer::ConsolidateConcurrently(**index);
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), kKeys / 2 + 1)
      << "a pass that starts after the stop is skipped";
  VectorSVSTestPeer::ResumeMaintenance();
  VectorSVSTestPeer::ConsolidateConcurrently(**index);
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), 0u);
}

// Deletes that arrive while a pass runs can't schedule another; once the pass
// succeeds it rechecks them, so they're reclaimed without waiting for the next
// delete.
TEST_F(VectorSVSTest, PassRechecksDeletesThatArrivedDuringIt) {
  const size_t kKeys = 4000;
  const size_t kDeletes = 1100;  // past the 1024-slot trigger, twice
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 2.0);
  for (size_t i = 0; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  // A pass is "scheduled", so these deletes don't start one.
  VectorSVSTestPeer::SetConsolidating(**index, true);
  for (size_t i = 0; i < kDeletes; ++i) {
    VMSDK_EXPECT_OK(
        (*index)->RemoveRecord(IndexToKey(i), indexes::DeletionType::kRecord));
  }
  std::thread pass;
  // Holding consolidation_mutex_ stops the pass after it has counted the
  // first deletes, while it still lets writers in.
  WhileHeldElsewhere(
      VectorSVSTestPeer::ConsolidationMutex(**index), /*shared=*/false, [&] {
        pass = std::thread(
            [&] { VectorSVSTestPeer::ConsolidateConcurrently(**index); });
        while (VectorSVSTestPeer::RunningMaintenance() == 0) {
          absl::SleepFor(absl::Milliseconds(1));
        }
        absl::SleepFor(absl::Milliseconds(100));
        for (size_t i = kDeletes; i < 2 * kDeletes; ++i) {
          VMSDK_EXPECT_OK((*index)->RemoveRecord(
              IndexToKey(i), indexes::DeletionType::kRecord));
        }
        EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), 2 * kDeletes);
      });
  pass.join();
  VectorSVSTestPeer::WaitForConsolidation(**index);
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), 0u)
      << "the deletes made during the pass were not rechecked";
}

// FT.INFO's memory_bytes never waits behind a consolidation or conversion
// (which holds resize_mutex_ exclusively on a restored index): the refresh,
// inline here without a utility pool, is skipped and the last value stays,
// then catches up once the index is free.
TEST_F(VectorSVSTest, InfoMemoryBytesDoesNotWaitForConsolidation) {
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  proto.set_initial_cap(16);  // small blocks, so adds grow memory
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  EXPECT_EQ(VectorSVSTestPeer::MemoryBytesForInfo(**index), 0u);
  const size_t kKeys = 2000;
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 2.0);
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  const size_t small = VectorSVSTestPeer::MemoryBytesForInfo(**index);
  ASSERT_GT(small, 0u);
  for (size_t i = 1; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  WhileHeldElsewhere(VectorSVSTestPeer::ConsolidationMutex(**index),
                     /*shared=*/false, [&] {
                       EXPECT_EQ(VectorSVSTestPeer::MemoryBytesForInfo(**index),
                                 small);
                     });
  WhileHeldElsewhere(
      VectorSVSTestPeer::ResizeMutex(**index), /*shared=*/false, [&] {
        EXPECT_EQ(VectorSVSTestPeer::MemoryBytesForInfo(**index), small);
      });
  EXPECT_GT(VectorSVSTestPeer::MemoryBytesForInfo(**index), small);
}

// With a utility pool, FT.INFO's memory_bytes never queries SVS on the
// calling (main) thread, where SVS's exclusive lock would wait for in-flight
// searches and writes: it returns the last value and the pool refreshes it.
TEST_F(VectorSVSTest, InfoMemoryBytesRefreshesOnTheUtilityPool) {
  InitThreadPools(/*readers=*/std::nullopt, /*writers=*/std::nullopt,
                  /*utility=*/1);
  vmsdk::ThreadPool *pool = ValkeySearch::Instance().GetUtilityThreadPool();
  ASSERT_NE(pool, nullptr);
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(1, kDimensions, 2.0);
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  VMSDK_EXPECT_OK(pool->SuspendWorkers());
  EXPECT_EQ(VectorSVSTestPeer::MemoryBytesForInfo(**index), 0u);
  VMSDK_EXPECT_OK(pool->ResumeWorkers());
  const absl::Time deadline = absl::Now() + absl::Seconds(10);
  while (VectorSVSTestPeer::MemoryBytesForInfo(**index) == 0 &&
         absl::Now() < deadline) {
    absl::SleepFor(absl::Milliseconds(1));
  }
  EXPECT_GT(VectorSVSTestPeer::MemoryBytesForInfo(**index), 0u);
}

// A loaded index reports its memory on the first FT.INFO: the load queries
// it, so it doesn't wait for a background refresh.
TEST_F(VectorSVSTest, LoadedIndexReportsMemoryBytesAtOnce) {
  InitThreadPools(/*readers=*/std::nullopt, /*writers=*/std::nullopt,
                  /*utility=*/1);
  vmsdk::ThreadPool *pool = ValkeySearch::Instance().GetUtilityThreadPool();
  ASSERT_NE(pool, nullptr);
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(1, kDimensions, 2.0);
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK(pool->SuspendWorkers());  // no background refresh
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  EXPECT_GT(VectorSVSTestPeer::MemoryBytesForInfo(**loaded), 0u);
  VMSDK_EXPECT_OK(pool->ResumeWorkers());
}

TEST_F(VectorSVSTest, RestoredIndexMutatesUnderTheSharedLock) {
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto built = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(built);
  auto vectors = DeterministicallyGenerateVectors(3, kDimensions, 2.0);
  std::vector<ValkeyModuleString *> records(1);
  records[0] = ValkeyModule_CreateString(
      nullptr, (const char *)vectors[0].data(), kDimensions * sizeof(float));
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**built, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  VMSDK_EXPECT_OK((*built)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*built)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  ExpectHashGetsForRecords(records);
  auto restored = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(restored);
  VMSDK_EXPECT_OK(
      (*restored)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                   SupplementalContentChunkIter(&rdb)));

  // The writer is parked at svs_add_after_map_reserve, just before it takes
  // resize_mutex_, so it is demonstrably running when the test takes the
  // shared side and lets it go. `wait` bounds the add from there: generous
  // where it must finish (a slow runner is not a failure), short where it
  // must not (the writer is only ever blocked, never slow).
  constexpr absl::string_view kPark = "svs_add_after_map_reserve";
  auto add_while_shared_held = [&](VectorSVS<float> &index, int id,
                                   absl::Duration wait) {
    PreparedRecord record = PrepareRecord(index, id, vectors[id]);
    absl::Notification done;
    absl::Status status;
    bool finished_while_held = false;
    vmsdk::debug::PausePointControl(kPark, true);
    std::thread writer([&] {
      status = index.AddRecord(record.key, std::move(record.data)).status();
      done.Notify();
    });
    const absl::Time deadline = absl::Now() + absl::Seconds(10);
    while (vmsdk::debug::PausePointWaiters(kPark).value_or(0) == 0 &&
           absl::Now() < deadline) {
      absl::SleepFor(absl::Milliseconds(1));
    }
    EXPECT_EQ(vmsdk::debug::PausePointWaiters(kPark).value_or(0), 1u)
        << "writer never reached the pause point";
    HoldSharedWhile(VectorSVSTestPeer::ResizeMutex(index), [&] {
      vmsdk::debug::PausePointControl(kPark, false);  // release the writer
      finished_while_held = done.WaitForNotificationWithTimeout(wait);
    });
    writer.join();
    VMSDK_EXPECT_OK(status);
    return finished_while_held;
  };
  EXPECT_TRUE(add_while_shared_held(**built, 1, absl::Seconds(10)))
      << "a built index mutates under the shared lock";
  EXPECT_TRUE(add_while_shared_held(**restored, 1, absl::Seconds(10)))
      << "a restored index mutates under the shared lock too";
  EXPECT_EQ(AsBase(*restored)->GetLabelCount(), 2u);
  ValkeyModule_FreeString(nullptr, records[0]);
}

// -- Reclaiming deleted slots
// --------------------------------------------------

// Every modify deletes a slot in SVS. Without consolidation those slots are
// never reused; with it, the deleted count stays near the trigger (deletes
// continue while the background pass runs), and the index keeps answering
// with each key's latest vector.
TEST_F(VectorSVSTest, ModifyChurnConsolidatesDeletedSlots) {
  const size_t kKeys = 50;
  const size_t kRounds = 100;  // 5000 modifies, past the 1024-slot trigger
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 5.0);
  for (size_t i = 0; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }

  size_t max_deleted = 0;
  for (size_t round = 1; round <= kRounds; ++round) {
    for (size_t i = 0; i < kKeys; ++i) {
      for (auto &v : vectors[i]) v += 1.0f;  // a new value each round
      auto valkey_str = vmsdk::MakeUniqueValkeyString(VectorToStr(vectors[i]));
      auto vec = VectorRegistry::Instance().DedupOrConstruct(
          IndexToKey(i), valkey_str.get(), data_model::ATTRIBUTE_DATA_TYPE_HASH,
          0, AsBase(*index));
      auto result =
          (*index)->ModifyRecord(IndexToKey(i), AttributeData(std::move(vec)));
      VMSDK_EXPECT_OK(result);
      max_deleted =
          std::max(max_deleted, VectorSVSTestPeer::DeletedIdCount(**index));
    }
  }
  EXPECT_LT(max_deleted, 2 * 1024u) << "deleted slots were never consolidated";
  VectorSVSTestPeer::WaitForConsolidation(**index);
  EXPECT_EQ(AsBase(*index)->GetLabelCount(), kKeys);
  for (size_t i = 0; i < kKeys; ++i) {
    auto result = (*index)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i));
  }
}

// Deleting every entry triggers consolidation with nothing left to compact
// (SVS can't compact an empty index), so the ids stay listed; the index must
// keep working, and the next consolidation with live entries clears them.
TEST_F(VectorSVSTest, DeleteAllConsolidatesAndKeepsAcceptingWrites) {
  const size_t kKeys = 1100;  // past the 1024-slot trigger
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 5.0);
  for (size_t i = 0; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  for (size_t i = 0; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(
        (*index)->RemoveRecord(IndexToKey(i), indexes::DeletionType::kRecord));
  }
  VectorSVSTestPeer::WaitForConsolidation(**index);
  EXPECT_EQ(AsBase(*index)->GetLabelCount(), 0u);

  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  auto result = (*index)->Search(VectorToStr(vectors[0]), 1, CancelNever());
  VMSDK_EXPECT_OK(result);
  ASSERT_EQ(result->size(), 1u);
  EXPECT_EQ((*result)[0].external_id, IndexToKey(0));

  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(1),
                                                 VectorToStr(vectors[1])));
  VMSDK_EXPECT_OK(
      (*index)->RemoveRecord(IndexToKey(1), indexes::DeletionType::kRecord));
  VectorSVSTestPeer::WaitForConsolidation(**index);
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), 0u);
}

// A restored index is FINE_GRAIN, so it consolidates in the background like
// a built one; that also empties the deleted-id list.
TEST_F(VectorSVSTest, RestoredIndexConsolidatesInTheBackground) {
  const size_t kKeys = 1100;  // past the 1024-slot trigger
  FakeSafeRDB rdb;
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto built = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(built);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 5.0);
  std::vector<ValkeyModuleString *> records(kKeys);
  for (size_t i = 0; i < kKeys; ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**built, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  VMSDK_EXPECT_OK((*built)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*built)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  ExpectHashGetsForRecords(records);
  auto restored = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(restored);
  VMSDK_EXPECT_OK(
      (*restored)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                   SupplementalContentChunkIter(&rdb)));
  ASSERT_FALSE(VectorSVSTestPeer::MutationsExclusive(**restored));

  // Deleting 1100 of 1100 leaves the trigger's consolidation with no live
  // entries, so it keeps the ids; stop short of that.
  const size_t kDeletes = 1050;
  for (size_t i = 0; i < kDeletes; ++i) {
    VMSDK_EXPECT_OK((*restored)->RemoveRecord(IndexToKey(i),
                                              indexes::DeletionType::kRecord));
  }
  VectorSVSTestPeer::WaitForConsolidation(**restored);
  EXPECT_LT(VectorSVSTestPeer::DeletedIdCount(**restored), 1024u)
      << "the 1024-delete trigger consolidated";
  for (auto *r : records) ValkeyModule_FreeString(nullptr, r);
}

// Each delete adds its id to the deleted set; a save consolidates the index in
// SVS, so it empties the set.
TEST_F(VectorSVSTest, DeletedIdsAreTrackedUntilSave) {
  const size_t kKeys = 10;
  const size_t kDeletes = 4;
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 5.0);
  for (size_t i = 0; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), 0u);
  for (size_t i = 0; i < kDeletes; ++i) {
    VMSDK_EXPECT_OK(
        (*index)->RemoveRecord(IndexToKey(i), indexes::DeletionType::kRecord));
    EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), i + 1);
  }

  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), 0u);
}

// -- Per-field footprint
// -------------------------------------------------------

size_t SvsDataBytes(const VectorSVS<float> &index) {
  svs_memory_breakdown_t breakdown = SVS_INIT_MEMORY_BREAKDOWN();
  svs_error_h err = svs_error_create();
  EXPECT_TRUE(svs_index_get_memory_breakdown(VectorSVSTestPeer::Handle(index),
                                             &breakdown, err))
      << svs_error_get_message(err);
  svs_error_free(err);
  return breakdown.data_bytes;
}

// Background maintenance widens with the index: a small one stays on the
// calling thread, since starting threads would cost more than its share of
// work.
TEST_F(VectorSVSTest, SmallIndexMaintainsSingleThreaded) {
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(100, kDimensions, 2.0);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  ASSERT_GT(SvsMaintenanceThreads::Limit(), 1u);
  EXPECT_EQ(SvsMaintenanceThreads::Limit(VectorSVSTestPeer::Handle(**index)),
            1u);
}

// SVS can't compact an index with no live entries, so a consolidation that
// runs once every vector is deleted keeps the ids; the next one, with live
// entries again, compacts. Repeated fill and delete-all cycles then reuse the
// freed slots instead of growing.
TEST_F(VectorSVSTest, FillAndDeleteAllCyclesReuseSlots) {
  const size_t kKeys = 1024;  // the last delete triggers, with none live
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  proto.set_initial_cap(64);  // small blocks, so growth shows
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDimensions, 5.0);
  std::vector<size_t> filled_bytes;
  for (int cycle = 0; cycle < 4; ++cycle) {
    for (size_t i = 0; i < kKeys; ++i) {
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                     VectorToStr(vectors[i])));
    }
    filled_bytes.push_back(SvsDataBytes(**index));
    for (size_t i = 0; i < kKeys; ++i) {
      VMSDK_EXPECT_OK((*index)->RemoveRecord(IndexToKey(i),
                                             indexes::DeletionType::kRecord));
    }
    VectorSVSTestPeer::WaitForConsolidation(**index);
  }
  // At most one cycle's slots are held when the next fill starts.
  EXPECT_LE(filled_bytes[3], filled_bytes[1])
      << "cycle bytes: " << filled_bytes[0] << ", " << filled_bytes[1] << ", "
      << filled_bytes[2] << ", " << filled_bytes[3];
  auto result = (*index)->Search(VectorToStr(vectors[0]), 1, CancelNever());
  VMSDK_EXPECT_OK(result);
  EXPECT_TRUE(result->empty());
}

// A loaded index holds no deleted slots: SVS's save consolidates and
// compacts, so the deleted-id list correctly starts empty after a load. Fewer
// deletes than the consolidation trigger leave the saved index's slots
// allocated; the loaded one has room for the live vectors only. If SVS ever
// saves deleted slots as-is, the list must be persisted or rebuilt at load,
// and this test fails.
TEST_F(VectorSVSTest, LoadedIndexHoldsNoDeletedSlots) {
  constexpr int kDim = 128;  // 512-byte vectors: 128 per 64 KiB block
  const size_t kKeys = 2000;
  const size_t kDeletes = 1000;  // below the 1024 consolidation trigger
  auto proto = CreateSVSVectorIndexProto(kDim, data_model::DISTANCE_METRIC_L2,
                                         data_model::SVS_COMPRESSION_NONE);
  proto.set_initial_cap(16);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kKeys, kDim, 5.0);
  for (size_t i = 0; i < kKeys; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  for (size_t i = 0; i < kDeletes; ++i) {
    VMSDK_EXPECT_OK(
        (*index)->RemoveRecord(IndexToKey(i), indexes::DeletionType::kRecord));
  }
  ASSERT_EQ(VectorSVSTestPeer::DeletedIdCount(**index), kDeletes);
  const size_t saved_bytes = SvsDataBytes(**index);

  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  EXPECT_EQ(VectorSVSTestPeer::DeletedIdCount(**loaded), 0u);
  EXPECT_LT(SvsDataBytes(**loaded), saved_bytes * 3 / 4)
      << "the loaded index kept the deleted slots";
}

// INITIAL_CAP sizes SVS's allocation block, so a small index no longer
// reserves the full 16 MiB on its first add; an index without INITIAL_CAP
// keeps the maximum.
TEST_F(VectorSVSTest, InitialCapSizesTheFirstReservation) {
  auto vectors = DeterministicallyGenerateVectors(1, kDimensions, 1.0);
  auto data_bytes_for = [&](uint32_t initial_cap) {
    auto proto =
        CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                  data_model::SVS_COMPRESSION_NONE);
    proto.set_initial_cap(initial_cap);
    auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                          attribute_data_type, 0);
    CHECK(index.ok());
    CHECK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                         VectorToStr(vectors[0]))
              .ok());
    EXPECT_EQ(AsBase(*index)->GetCapacity(), size_t{initial_cap});
    EXPECT_EQ(AsBase(*index)->ToProto()->vector_index().initial_cap(),
              initial_cap);
    return SvsDataBytes(**index);
  };
  EXPECT_LE(data_bytes_for(100), 64u * 1024);
  EXPECT_GE(data_bytes_for(0), 16u * 1024 * 1024);
}

// -- SVS version mismatch on load --------------------------------------------

// A payload written by another SVS version is skipped, and the index is
// rebuilt from the vectors LoadTrackedKeys reads back from the keyspace.
TEST_F(VectorSVSTest, RebuildsFromKeyspaceOnSvsVersionMismatch) {
  const size_t kNumVectors = 20;
  auto vectors =
      DeterministicallyGenerateVectors(kNumVectors, kDimensions, 5.0);
  std::vector<ValkeyModuleString *> records(kNumVectors);
  for (size_t i = 0; i < kNumVectors; ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
  }
  auto proto =
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  for (size_t i = 0; i < kNumVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }

  // Header from another SVS version, then a payload this build must skip.
  FakeSafeRDB rdb;
  data_model::SVSIndexHeader header = ValidHeaderFor(proto);
  header.set_svs_version(header.svs_version() + 1);
  header.set_has_index(true);
  {
    RDBChunkOutputStream out(&rdb);
    VMSDK_EXPECT_OK(out.SaveString(header.SerializeAsString()));
    VMSDK_EXPECT_OK(out.SaveString("payload from another SVS version"));
    VMSDK_EXPECT_OK(out.Close());
  }
  VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  ExpectHashGetsForRecords(records);

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));

  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), kNumVectors);
  for (size_t i : {size_t{0}, kNumVectors / 2, kNumVectors - 1}) {
    auto result = (*loaded)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i));
  }

  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

// -- SQ8 training threshold ---------------------------------------------------

data_model::VectorIndex Sq8Proto(int dimensions,
                                 data_model::DistanceMetric metric,
                                 uint32_t training_threshold) {
  auto proto = CreateSVSVectorIndexProto(dimensions, metric,
                                         data_model::SVS_COMPRESSION_SQ8);
  proto.mutable_svs_vamana_algorithm()->set_training_threshold(
      training_threshold);
  return proto;
}

// Seeded random vectors in [-1, 1]. DeterministicallyGenerateVectors' rows are
// nearly parallel once normalized, closer under COSINE than SQ8 resolves.
std::vector<std::vector<float>> RandomVectors(size_t count, int dimensions) {
  std::mt19937 rng(42);
  std::uniform_real_distribution<float> component(-1.0f, 1.0f);
  std::vector<std::vector<float>> vectors(count,
                                          std::vector<float>(dimensions));
  for (auto &vector : vectors) {
    for (auto &v : vector) v = component(rng);
  }
  return vectors;
}

AttributeData VectorData(VectorBase &index, int i,
                         const std::vector<float> &vector) {
  return std::move(PrepareRecord(index, i, vector).data);
}

class VectorSVSSq8MetricTest
    : public VectorSVSTest,
      public testing::WithParamInterface<data_model::DistanceMetric> {};

// Below the threshold the index is uncompressed, so it scores like FLAT. The
// vector that reaches the threshold converts it to SQ8, keeping the graph,
// the modified vector and the removed key's deletion.
TEST_P(VectorSVSSq8MetricTest, ConvertsAtTrainingThreshold) {
  constexpr uint32_t kThreshold = 10;
  const auto metric = GetParam();
  auto index =
      VectorSVS<float>::Create(Sq8Proto(kDimensions, metric, kThreshold),
                               attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDimensions, metric,
                                 /*initial_cap=*/20, /*block_size=*/20),
      "attribute_identifier_2", attribute_data_type, 0);
  VMSDK_EXPECT_OK(flat);
  auto vectors = RandomVectors(kThreshold + 2, kDimensions);
  // Keys 0..9 added, with key 0 modified to vector 10 and key 1 removed.
  for (size_t i = 0; i < kThreshold; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**flat, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
    if (i == 1) {
      VMSDK_EXPECT_OK((*index)->ModifyRecord(
          IndexToKey(0), VectorData(**index, 0, vectors[kThreshold])));
      VMSDK_EXPECT_OK((*flat)->ModifyRecord(
          IndexToKey(0), VectorData(**flat, 0, vectors[kThreshold])));
      VMSDK_EXPECT_OK(
          (*index)->RemoveRecord(IndexToKey(1), DeletionType::kRecord));
      VMSDK_EXPECT_OK(
          (*flat)->RemoveRecord(IndexToKey(1), DeletionType::kRecord));
    }
  }
  // Nine vectors: one short of the threshold.
  EXPECT_NE(VectorSVSTestPeer::Handle(**index), nullptr);
  EXPECT_TRUE(VectorSVSTestPeer::CompressionPending(**index));
  ASSERT_EQ(AsBase(*index)->GetLabelCount(), kThreshold - 1);

  for (size_t q : {size_t{3}, size_t{kThreshold}}) {
    const auto query = VectorToStr(vectors[q]);
    auto result = (*index)->Search(query, 5, CancelNever());
    VMSDK_EXPECT_OK(result);
    auto expected = (*flat)->Search(query, 5, CancelNever());
    VMSDK_EXPECT_OK(expected);
    ASSERT_EQ(result->size(), expected->size());
    for (size_t r = 0; r < result->size(); ++r) {
      EXPECT_EQ((*result)[r].external_id, (*expected)[r].external_id)
          << "query " << q << " rank " << r;
      EXPECT_NEAR((*result)[r].distance, (*expected)[r].distance, 1e-5f)
          << "query " << q << " rank " << r;
    }
  }
  // Filters apply before the conversion too.
  class OnlyKeyFive : public hnswlib::BaseFilterFunctor {
   public:
    explicit OnlyKeyFive(VectorBase *index) : index_(index) {}
    bool operator()(hnswlib::labeltype id) override {
      auto key = index_->GetKeyDuringSearch(id);
      return key.ok() && *key == IndexToKey(5);
    }

   private:
    VectorBase *index_;
  };
  auto filtered =
      (*index)->Search(VectorToStr(vectors[3]), 5, CancelNever(),
                       std::make_unique<OnlyKeyFive>(AsBase(*index)));
  VMSDK_EXPECT_OK(filtered);
  ASSERT_EQ(filtered->size(), 1u);
  EXPECT_EQ((*filtered)[0].external_id, IndexToKey(5));

  VMSDK_EXPECT_OK(
      testing_infra::AddVectorRecord(**index, IndexToKey(kThreshold + 1),
                                     VectorToStr(vectors[kThreshold + 1])));
  EXPECT_FALSE(VectorSVSTestPeer::CompressionPending(**index));
  auto removed =
      (*index)->Search(VectorToStr(vectors[1]), kThreshold + 2, CancelNever());
  VMSDK_EXPECT_OK(removed);
  EXPECT_EQ(removed->size(), kThreshold);
  for (const auto &neighbor : *removed) {
    EXPECT_NE(neighbor.external_id, IndexToKey(1));
  }
  for (size_t key = 0; key <= kThreshold + 1; ++key) {
    if (key == 1 || key == kThreshold) continue;
    const size_t vector = key == 0 ? kThreshold : key;
    auto result =
        (*index)->Search(VectorToStr(vectors[vector]), 1, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(key)) << "key " << key;
  }
}

// An index saved before its conversion saves and loads its uncompressed
// payload, then converts once it reaches the threshold. Both the loaded and
// the converted index are self-synchronizing, so mutations are never
// exclusive.
TEST_P(VectorSVSSq8MetricTest, PendingIndexRoundTrip) {
  constexpr uint32_t kThreshold = 10;
  constexpr size_t kStaged = 5;
  auto proto = Sq8Proto(kDimensions, GetParam(), kThreshold);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(kThreshold, kDimensions);
  std::vector<ValkeyModuleString *> records(kStaged);
  for (size_t i = 0; i < kStaged; ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  ExpectHashGetsForRecords(records);

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
  EXPECT_NE(VectorSVSTestPeer::Handle(**loaded), nullptr);
  EXPECT_TRUE(VectorSVSTestPeer::CompressionPending(**loaded));
  EXPECT_FALSE(VectorSVSTestPeer::MutationsExclusive(**loaded));
  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), kStaged);
  for (size_t i = 0; i < kStaged; ++i) {
    auto result = (*loaded)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i)) << "key " << i;
  }
  EXPECT_EQ(AsBase(*loaded)
                ->ToProto()
                ->vector_index()
                .svs_vamana_algorithm()
                .training_threshold(),
            kThreshold);

  for (size_t i = kStaged; i < kThreshold; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**loaded, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  EXPECT_FALSE(VectorSVSTestPeer::CompressionPending(**loaded));
  EXPECT_FALSE(VectorSVSTestPeer::MutationsExclusive(**loaded));
  for (size_t i = 0; i < kThreshold; ++i) {
    auto result = (*loaded)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i)) << "key " << i;
  }
  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

// Records the widest SVS parallel_for, then forwards to the module's.
std::atomic<size_t> widest_parallel_for{0};
bool (*module_parallel_for)(void *, void (*)(void *, size_t), void *, size_t,
                            svs_error_h) = nullptr;
bool RecordingParallelFor(void *self, void (*func)(void *, size_t), void *param,
                          size_t n, svs_error_h err) {
  const size_t width = std::min(kSvsThreadpoolOps.size(nullptr), n);
  size_t seen = widest_parallel_for.load();
  while (width > seen &&
         !widest_parallel_for.compare_exchange_weak(seen, width)) {
  }
  return module_parallel_for(self, func, param, n, err);
}

// The SQ8 conversion blocks the index, so it compresses on the maintenance
// threads, scaled to the index size like a compaction; every vector stays
// its own nearest afterwards.
TEST_F(VectorSVSTest, Sq8ConversionRunsOnMaintenanceThreads) {
#ifdef SAN_BUILD
  // Two threads need 16384 vectors, about a minute of adds under TSAN, which
  // would push this binary past the sanitizer suite's timeout. The parallel
  // helpers are covered there by the threadpool test.
  GTEST_SKIP() << "too slow under sanitizers";
#endif
  constexpr uint32_t kThreshold = 20000;  // two threads' worth (8192 each)
  auto &budget = options::GetSvsMaintenanceThreads();
  VMSDK_EXPECT_OK(budget.SetValue(4));
  module_parallel_for = kSvsThreadpoolOps.parallel_for;
  widest_parallel_for = 0;
  auto index = VectorSVS<float>::Create(
      Sq8Proto(kDimensions, data_model::DISTANCE_METRIC_L2, kThreshold),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(kThreshold, kDimensions);
  for (size_t i = 0; i + 1 < kThreshold; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  ASSERT_TRUE(VectorSVSTestPeer::CompressionPending(**index));
  // The conversion assembles a new builder, which copies the ops table.
  kSvsThreadpoolOps.parallel_for = RecordingParallelFor;
  absl::Cleanup restore = [&] {
    kSvsThreadpoolOps.parallel_for = module_parallel_for;
    VMSDK_EXPECT_OK(budget.SetValue(0));
  };
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
      **index, IndexToKey(kThreshold - 1), VectorToStr(vectors.back())));
  ASSERT_FALSE(VectorSVSTestPeer::CompressionPending(**index));
  EXPECT_EQ(widest_parallel_for.load(), 2u)
      << "20000 vectors convert on two of the four maintenance threads";
  for (size_t i = 0; i < kThreshold; i += 997) {
    auto result = (*index)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i)) << "key " << i;
  }
}

// A converted SQ8 index re-ranks its candidates with exact distances. With
// every vector a candidate it returns what FLAT returns; with the re-rank off
// it returns SQ8's own scores. A filter still applies to the candidates.
TEST_P(VectorSVSSq8MetricTest, RerankReturnsExactDistances) {
  constexpr uint32_t kThreshold = 200;
  constexpr size_t kNumVectors = 300;
  const auto metric = GetParam();
  auto &candidates = options::GetSvsSq8RerankCandidates();
  const auto saved = candidates.GetValue();
  auto restore =
      absl::MakeCleanup([&]() { VMSDK_EXPECT_OK(candidates.SetValue(saved)); });
  auto index =
      VectorSVS<float>::Create(Sq8Proto(kDimensions, metric, kThreshold),
                               attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDimensions, metric, kNumVectors, kNumVectors),
      "attribute_identifier_2", attribute_data_type, 0);
  VMSDK_EXPECT_OK(flat);
  auto vectors = RandomVectors(kNumVectors + 20, kDimensions);
  for (size_t i = 0; i < kNumVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**flat, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  ASSERT_FALSE(VectorSVSTestPeer::CompressionPending(**index));

  bool quantized_differs = false;
  for (size_t q = kNumVectors; q < vectors.size(); ++q) {
    const auto query = VectorToStr(vectors[q]);
    auto expected = (*flat)->Search(query, 5, CancelNever());
    VMSDK_EXPECT_OK(expected);
    VMSDK_EXPECT_OK(candidates.SetValue(kNumVectors));
    auto result = (*index)->Search(query, 5, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), expected->size());
    for (size_t r = 0; r < result->size(); ++r) {
      EXPECT_EQ((*result)[r].external_id, (*expected)[r].external_id)
          << "query " << q << " rank " << r;
      EXPECT_NEAR((*result)[r].distance, (*expected)[r].distance, 1e-5f)
          << "query " << q << " rank " << r;
    }
    VMSDK_EXPECT_OK(candidates.SetValue(0));
    auto plain = (*index)->Search(query, 5, CancelNever());
    VMSDK_EXPECT_OK(plain);
    ASSERT_EQ(plain->size(), expected->size());
    for (size_t r = 0; r < plain->size(); ++r) {
      if (std::abs((*plain)[r].distance - (*expected)[r].distance) > 1e-5f) {
        quantized_differs = true;
      }
    }
  }
  EXPECT_TRUE(quantized_differs);

  class OnlyKeyFive : public hnswlib::BaseFilterFunctor {
   public:
    explicit OnlyKeyFive(VectorBase *index) : index_(index) {}
    bool operator()(hnswlib::labeltype id) override {
      auto key = index_->GetKeyDuringSearch(id);
      return key.ok() && *key == IndexToKey(5);
    }

   private:
    VectorBase *index_;
  };
  VMSDK_EXPECT_OK(candidates.SetValue(kNumVectors));
  const auto query = VectorToStr(vectors[kNumVectors]);
  auto filtered = (*index)->Search(
      query, 5, CancelNever(), std::make_unique<OnlyKeyFive>(AsBase(*index)));
  VMSDK_EXPECT_OK(filtered);
  ASSERT_EQ(filtered->size(), 1u);
  EXPECT_EQ((*filtered)[0].external_id, IndexToKey(5));
  auto all = (*flat)->Search(query, kNumVectors, CancelNever());
  VMSDK_EXPECT_OK(all);
  for (const auto &neighbor : *all) {
    if (neighbor.external_id == IndexToKey(5)) {
      EXPECT_NEAR((*filtered)[0].distance, neighbor.distance, 1e-5f);
    }
  }

  // A KNN at or above the candidate count still re-ranks: every score is the
  // exact distance of its key.
  {
    VMSDK_EXPECT_OK(candidates.SetValue(3));
    const auto query = VectorToStr(vectors[kNumVectors]);
    auto all = (*flat)->Search(query, kNumVectors, CancelNever());
    VMSDK_EXPECT_OK(all);
    for (const size_t k : {size_t{3}, size_t{5}}) {
      auto result = (*index)->Search(query, k, CancelNever());
      VMSDK_EXPECT_OK(result);
      ASSERT_EQ(result->size(), k);
      for (const auto &neighbor : *result) {
        bool found = false;
        for (const auto &truth : *all) {
          if (truth.external_id != neighbor.external_id) continue;
          EXPECT_NEAR(neighbor.distance, truth.distance, 1e-5f) << "k " << k;
          found = true;
        }
        EXPECT_TRUE(found) << "k " << k;
      }
    }
  }

  // A range query keeps SVS's own scores, also when its cap is below the
  // candidate count: the radius applies to the distances SVS computes.
  for (size_t q = kNumVectors; q < vectors.size(); ++q) {
    const auto range_query = VectorToStr(vectors[q]);
    auto exact = (*flat)->Search(range_query, 2, CancelNever());
    VMSDK_EXPECT_OK(exact);
    ASSERT_EQ(exact->size(), 2u);
    const RangeQuery range{
        .radius = ((*exact)[0].distance + (*exact)[1].distance) / 2,
        .probe_limit = 3};
    std::vector<std::vector<Neighbor>> results;
    for (const int value : {0, 20}) {
      VMSDK_EXPECT_OK(candidates.SetValue(value));
      auto result = (*index)->SearchRange(range_query, range, CancelNever());
      VMSDK_EXPECT_OK(result);
      results.push_back(std::move(result->neighbors));
    }
    ASSERT_EQ(results[0].size(), results[1].size()) << "query " << q;
    for (size_t r = 0; r < results[0].size(); ++r) {
      EXPECT_EQ(results[0][r].external_id, results[1][r].external_id)
          << "query " << q << " rank " << r;
      EXPECT_EQ(results[0][r].distance, results[1][r].distance)
          << "query " << q << " rank " << r;
    }
  }
}

// With fewer candidates than vectors, the re-rank keeps the best k of them
// by exact distance. At an equal search window its candidates include SQ8's
// own top k, so its recall is at least SQ8's and every score is exact.
TEST_P(VectorSVSSq8MetricTest, RerankRecallAtLeastPlain) {
  constexpr uint32_t kThreshold = 200;
  constexpr size_t kNumVectors = 1000;
  constexpr size_t kNumQueries = 50;
  constexpr size_t kK = 5;
  constexpr size_t kWindow = 20;
  const auto metric = GetParam();
  auto &candidates = options::GetSvsSq8RerankCandidates();
  const auto saved = candidates.GetValue();
  auto restore =
      absl::MakeCleanup([&]() { VMSDK_EXPECT_OK(candidates.SetValue(saved)); });
  auto index =
      VectorSVS<float>::Create(Sq8Proto(kDimensions, metric, kThreshold),
                               attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDimensions, metric, kNumVectors, kNumVectors),
      "attribute_identifier_2", attribute_data_type, 0);
  VMSDK_EXPECT_OK(flat);
  auto vectors = RandomVectors(kNumVectors + kNumQueries, kDimensions);
  for (size_t i = 0; i < kNumVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**flat, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  ASSERT_FALSE(VectorSVSTestPeer::CompressionPending(**index));

  size_t plain_hits = 0;
  size_t rerank_hits = 0;
  for (size_t q = kNumVectors; q < vectors.size(); ++q) {
    const auto query = VectorToStr(vectors[q]);
    auto truth = (*flat)->Search(query, kNumVectors, CancelNever());
    VMSDK_EXPECT_OK(truth);
    auto hits = [&](const std::vector<Neighbor> &result, bool exact) {
      size_t n = 0;
      for (const auto &neighbor : result) {
        for (size_t r = 0; r < truth->size(); ++r) {
          if ((*truth)[r].external_id != neighbor.external_id) continue;
          if (r < kK) ++n;
          if (exact) {
            EXPECT_NEAR(neighbor.distance, (*truth)[r].distance, 1e-5f)
                << "query " << q;
          }
        }
      }
      return n;
    };
    VMSDK_EXPECT_OK(candidates.SetValue(0));
    auto plain = (*index)->Search(query, kK, CancelNever(), nullptr, kWindow);
    VMSDK_EXPECT_OK(plain);
    plain_hits += hits(*plain, /*exact=*/false);
    VMSDK_EXPECT_OK(candidates.SetValue(kWindow));
    auto reranked =
        (*index)->Search(query, kK, CancelNever(), nullptr, kWindow);
    VMSDK_EXPECT_OK(reranked);
    ASSERT_EQ(reranked->size(), kK);
    rerank_hits += hits(*reranked, /*exact=*/true);
  }
  EXPECT_GE(rerank_hits, plain_hits);
}

// FLOAT16 input: the re-rank scores the stored half-precision vectors, as
// FLAT does.
TEST_P(VectorSVSSq8MetricTest, RerankScoresFloat16Input) {
  constexpr uint32_t kThreshold = 200;
  constexpr size_t kNumVectors = 300;
  const auto metric = GetParam();
  auto &candidates = options::GetSvsSq8RerankCandidates();
  const auto saved = candidates.GetValue();
  auto restore =
      absl::MakeCleanup([&]() { VMSDK_EXPECT_OK(candidates.SetValue(saved)); });
  VMSDK_EXPECT_OK(candidates.SetValue(kNumVectors));
  auto svs_proto = Sq8Proto(kDimensions, metric, kThreshold);
  svs_proto.set_vector_data_type(data_model::VECTOR_DATA_TYPE_FLOAT16);
  auto index = VectorSVS<float16>::Create(svs_proto, attribute_identifier,
                                          attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto flat_proto =
      CreateFlatVectorIndexProto(kDimensions, metric, kNumVectors, kNumVectors);
  flat_proto.set_vector_data_type(data_model::VECTOR_DATA_TYPE_FLOAT16);
  auto flat = VectorFlat<float16>::Create(flat_proto, "attribute_identifier_2",
                                          attribute_data_type, 0);
  VMSDK_EXPECT_OK(flat);
  auto to_fp16 = [](const std::vector<float> &v) {
    std::string bytes(v.size() * sizeof(float16), '\0');
    for (size_t i = 0; i < v.size(); ++i) {
      const float16 h = static_cast<float16>(v[i]);
      std::memcpy(bytes.data() + i * sizeof(float16), &h, sizeof(float16));
    }
    return bytes;
  };
  auto vectors = RandomVectors(kNumVectors + 10, kDimensions);
  for (size_t i = 0; i < kNumVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   to_fp16(vectors[i])));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**flat, IndexToKey(i),
                                                   to_fp16(vectors[i])));
  }
  ASSERT_FALSE(VectorSVSTestPeer::CompressionPending(**index));
  for (size_t q = kNumVectors; q < vectors.size(); ++q) {
    const auto query = to_fp16(vectors[q]);
    auto result = (*index)->Search(query, 5, CancelNever());
    VMSDK_EXPECT_OK(result);
    auto expected = (*flat)->Search(query, 5, CancelNever());
    VMSDK_EXPECT_OK(expected);
    ASSERT_EQ(result->size(), expected->size());
    for (size_t r = 0; r < result->size(); ++r) {
      EXPECT_EQ((*result)[r].external_id, (*expected)[r].external_id)
          << "query " << q << " rank " << r;
      EXPECT_NEAR((*result)[r].distance, (*expected)[r].distance, 1e-5f)
          << "query " << q << " rank " << r;
    }
  }
}

// An index holding no more vectors than the candidate count still re-ranks,
// so a KNN over all of it returns exact distances.
TEST_P(VectorSVSSq8MetricTest, RerankCoversSmallIndex) {
  constexpr uint32_t kThreshold = 10;
  constexpr size_t kNumVectors = 12;
  const auto metric = GetParam();
  auto &candidates = options::GetSvsSq8RerankCandidates();
  const auto saved = candidates.GetValue();
  auto restore =
      absl::MakeCleanup([&]() { VMSDK_EXPECT_OK(candidates.SetValue(saved)); });
  VMSDK_EXPECT_OK(candidates.SetValue(20));
  auto index =
      VectorSVS<float>::Create(Sq8Proto(kDimensions, metric, kThreshold),
                               attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDimensions, metric, kNumVectors, kNumVectors),
      "attribute_identifier_2", attribute_data_type, 0);
  VMSDK_EXPECT_OK(flat);
  auto vectors = RandomVectors(kNumVectors + 1, kDimensions);
  for (size_t i = 0; i < kNumVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**flat, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  ASSERT_FALSE(VectorSVSTestPeer::CompressionPending(**index));
  const auto query = VectorToStr(vectors[kNumVectors]);
  auto result = (*index)->Search(query, kNumVectors, CancelNever());
  VMSDK_EXPECT_OK(result);
  auto expected = (*flat)->Search(query, kNumVectors, CancelNever());
  VMSDK_EXPECT_OK(expected);
  ASSERT_EQ(result->size(), expected->size());
  for (size_t r = 0; r < result->size(); ++r) {
    EXPECT_EQ((*result)[r].external_id, (*expected)[r].external_id)
        << "rank " << r;
    EXPECT_NEAR((*result)[r].distance, (*expected)[r].distance, 1e-5f)
        << "rank " << r;
  }
}

// A finite COSINE vector whose squared norm overflows float has no usable
// magnitude, so its exact distance would be NaN. Re-ranked results keep
// SVS's score for it, which is finite here because SVS scores it as a zero
// vector.
TEST_F(VectorSVSTest, RerankKeepsScoresFiniteForHugeCosineVectors) {
  constexpr uint32_t kThreshold = 10;
  auto &candidates = options::GetSvsSq8RerankCandidates();
  const auto saved = candidates.GetValue();
  auto restore =
      absl::MakeCleanup([&]() { VMSDK_EXPECT_OK(candidates.SetValue(saved)); });
  VMSDK_EXPECT_OK(candidates.SetValue(20));
  auto index = VectorSVS<float>::Create(
      Sq8Proto(kDimensions, data_model::DISTANCE_METRIC_COSINE, kThreshold),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(kThreshold, kDimensions);
  std::vector<float> huge(kDimensions, 0.0f);
  huge[0] = 1e20f;
  vectors.push_back(huge);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  ASSERT_FALSE(VectorSVSTestPeer::CompressionPending(**index));
  auto result =
      (*index)->Search(VectorToStr(huge), vectors.size(), CancelNever());
  VMSDK_EXPECT_OK(result);
  ASSERT_EQ(result->size(), vectors.size());
  bool found_huge = false;
  for (const auto &neighbor : *result) {
    EXPECT_FALSE(scoring::IsNaN(neighbor.distance) ||
                 scoring::IsInf(neighbor.distance))
        << neighbor.external_id->Str();
    if (neighbor.external_id == IndexToKey(kThreshold)) found_huge = true;
  }
  EXPECT_TRUE(found_huge);
}

INSTANTIATE_TEST_SUITE_P(
    Metrics, VectorSVSSq8MetricTest,
    testing::Values(data_model::DISTANCE_METRIC_L2,
                    data_model::DISTANCE_METRIC_COSINE),
    [](const testing::TestParamInfo<data_model::DistanceMetric> &info) {
      return data_model::DistanceMetric_Name(info.param);
    });

// SQ8 fixes one scale and bias for every component from the min and max of
// the vectors it compresses, step = (max - min) / 255. The cases below
// convert once all their docs are in; compressed from the first doc alone,
// the later docs clamp to the first doc's range and score wrongly.
struct Sq8Scores {
  InternedStringPtr top;
  std::vector<float> svs;   // by doc
  std::vector<float> flat;  // by doc
};

Sq8Scores ScoreSq8AgainstFlat(data_model::DistanceMetric metric,
                              const std::vector<std::vector<float>> &docs,
                              const std::vector<float> &query) {
  // The re-rank would replace the quantized scores these tests check.
  auto &candidates = options::GetSvsSq8RerankCandidates();
  const auto saved = candidates.GetValue();
  auto restore =
      absl::MakeCleanup([&]() { VMSDK_EXPECT_OK(candidates.SetValue(saved)); });
  VMSDK_EXPECT_OK(candidates.SetValue(0));
  const int dims = query.size();
  auto svs =
      VectorSVS<float>::Create(Sq8Proto(dims, metric, docs.size()), "svs",
                               data_model::ATTRIBUTE_DATA_TYPE_HASH, 0);
  CHECK(svs.ok()) << svs.status();
  auto flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(dims, metric, /*initial_cap=*/10,
                                 /*block_size=*/10),
      "flat", data_model::ATTRIBUTE_DATA_TYPE_HASH, 0);
  CHECK(flat.ok()) << flat.status();
  for (size_t i = 0; i < docs.size(); ++i) {
    CHECK(testing_infra::AddVectorRecord(**svs, IndexToKey(i),
                                         VectorToStr(docs[i]))
              .ok());
    CHECK(testing_infra::AddVectorRecord(**flat, IndexToKey(i),
                                         VectorToStr(docs[i]))
              .ok());
  }
  EXPECT_FALSE(VectorSVSTestPeer::CompressionPending(**svs));

  Sq8Scores scores{
      {}, std::vector<float>(docs.size()), std::vector<float>(docs.size())};
  auto by_doc = [&](const std::vector<Neighbor> &result,
                    std::vector<float> &out) {
    EXPECT_EQ(result.size(), docs.size());
    for (const auto &neighbor : result) {
      for (size_t i = 0; i < docs.size(); ++i) {
        if (neighbor.external_id == IndexToKey(i)) out[i] = neighbor.distance;
      }
    }
  };
  auto svs_result =
      (*svs)->Search(VectorToStr(query), docs.size(), CancelNever());
  CHECK(svs_result.ok()) << svs_result.status();
  if (!svs_result->empty()) scores.top = (*svs_result)[0].external_id;
  by_doc(*svs_result, scores.svs);
  auto flat_result =
      (*flat)->Search(VectorToStr(query), docs.size(), CancelNever());
  CHECK(flat_result.ok()) << flat_result.status();
  by_doc(*flat_result, scores.flat);
  return scores;
}

// Range [0, 300]. For L2, SVS quantizes the query as well as the docs, so
// each component's difference is off by at most one step; scores are
// squared distances, so a doc at |x - q| moves by at most
// 2 * step * |x - q| + step^2. Built from (1,0,0,0) alone, 100, 200 and 300
// all clamp to one code and score 0 against the query at 200.
TEST_F(VectorSVSTest, Sq8CalibratesOnTheTrainingVectorsL2) {
  const std::vector<std::vector<float>> docs = {
      {1, 0, 0, 0}, {100, 0, 0, 0}, {200, 0, 0, 0}, {300, 0, 0, 0}};
  const std::vector<float> query = {200, 0, 0, 0};
  auto scores =
      ScoreSq8AgainstFlat(data_model::DISTANCE_METRIC_L2, docs, query);
  EXPECT_EQ(scores.top, IndexToKey(2));
  constexpr float kStep = 300.0f / 255;
  for (size_t i = 0; i < docs.size(); ++i) {
    const float gap = std::abs(docs[i][0] - query[0]);
    EXPECT_NEAR(scores.svs[i], scores.flat[i], 2 * kStep * gap + kStep * kStep)
        << "doc " << i;
  }
}

// COSINE vectors are normalized before SVS sees them, so the range is
// [-1, 1]. For dot product SVS keeps the query in fp32 and quantizes only the
// docs, each component off by at most step / 2; with a one-hot unit query
// the score moves by at most step / 2. Built from (1,0,0,0) alone, the -1
// components clamp to 0, so docs 1 and 2 become zero vectors and score 1.
TEST_F(VectorSVSTest, Sq8CalibratesOnTheTrainingVectorsCosine) {
  const std::vector<std::vector<float>> docs = {
      {2, 0, 0, 0}, {-3, 0, 0, 0}, {0, -4, 0, 0}, {0, 0, 5, 0}};
  const std::vector<float> query = {-7, 0, 0, 0};
  auto scores =
      ScoreSq8AgainstFlat(data_model::DISTANCE_METRIC_COSINE, docs, query);
  EXPECT_EQ(scores.top, IndexToKey(1));
  constexpr float kStep = 2.0f / 255;
  constexpr float kFloatRounding = 1e-6f;
  for (size_t i = 0; i < docs.size(); ++i) {
    EXPECT_NEAR(scores.svs[i], scores.flat[i], kStep / 2 + kFloatRounding)
        << "doc " << i;
  }
}

// Writers racing past the threshold: the index converts once, and keeps every
// vector added before and after it.
TEST_F(VectorSVSTest, Sq8ConcurrentAddsCrossTheThreshold) {
  auto index = VectorSVS<float>::Create(
      Sq8Proto(kDimensions, data_model::DISTANCE_METRIC_L2,
               kLoadConcurrentVectors / 4),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(kLoadConcurrentVectors,
                                                  kDimensions, 10.0);
  std::vector<PreparedRecord> prepared;
  prepared.reserve(kLoadConcurrentVectors);
  for (int i = 0; i < kLoadConcurrentVectors; ++i) {
    prepared.push_back(PrepareRecord(**index, i, vectors[i]));
  }
  auto statuses = RunWriters(kLoadWriters, [&](int w) {
    for (int i = w * kLoadPerWriter; i < (w + 1) * kLoadPerWriter; ++i) {
      auto result =
          (*index)->AddRecord(prepared[i].key, std::move(prepared[i].data));
      if (!result.ok()) return result.status();
    }
    return absl::OkStatus();
  });
  for (const auto &status : statuses) EXPECT_TRUE(status.ok()) << status;

  ASSERT_NE(VectorSVSTestPeer::Handle(**index), nullptr);
  EXPECT_FALSE(VectorSVSTestPeer::CompressionPending(**index));
  size_t svs_size = 0;
  svs_error_h err = svs_error_create();
  EXPECT_TRUE(
      svs_index_get_size(VectorSVSTestPeer::Handle(**index), &svs_size, err))
      << svs_error_get_message(err);
  svs_error_free(err);
  EXPECT_EQ(svs_size, static_cast<size_t>(kLoadConcurrentVectors));
  EXPECT_EQ(AsBase(*index)->GetLabelCount(),
            static_cast<size_t>(kLoadConcurrentVectors));
}

// A payload from another SVS version is skipped; the rebuild from the keyspace
// starts uncompressed and converts, since it holds the threshold.
TEST_F(VectorSVSTest, Sq8RebuildFromKeyspaceConverts) {
  constexpr size_t kNumVectors = 20;
  auto proto = Sq8Proto(kDimensions, data_model::DISTANCE_METRIC_L2, 10);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(kNumVectors, kDimensions);
  std::vector<ValkeyModuleString *> records(kNumVectors);
  for (size_t i = 0; i < kNumVectors; ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  FakeSafeRDB rdb;
  data_model::SVSIndexHeader header = ValidHeaderFor(proto);
  header.set_svs_version(header.svs_version() + 1);
  header.set_has_index(true);
  {
    RDBChunkOutputStream out(&rdb);
    VMSDK_EXPECT_OK(out.SaveString(header.SerializeAsString()));
    VMSDK_EXPECT_OK(out.SaveString("payload from another SVS version"));
    VMSDK_EXPECT_OK(out.Close());
  }
  VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  ExpectHashGetsForRecords(records);

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
  EXPECT_FALSE(VectorSVSTestPeer::CompressionPending(**loaded));
  for (size_t i = 0; i < kNumVectors; ++i) {
    auto result = (*loaded)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    VMSDK_EXPECT_OK(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i)) << "key " << i;
  }
  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

// A query's EF_RUNTIME override on an SVS_VAMANA field is bounded like the
// field's SEARCH_WINDOW_SIZE, on the KNN and range paths alike.
TEST_F(VectorSVSTest, SearchWindowOverrideIsBounded) {
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(5, kDimensions, 1.0);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  const auto query = VectorToStr(vectors[0]);
  VMSDK_EXPECT_OK((*index)->Search(query, 3, CancelNever(), nullptr,
                                   kMaxSVSSearchWindowSize));
  EXPECT_TRUE(
      absl::IsInvalidArgument((*index)
                                  ->Search(query, 3, CancelNever(), nullptr,
                                           kMaxSVSSearchWindowSize + 1)
                                  .status()));
  EXPECT_TRUE(absl::IsInvalidArgument(
      (*index)
          ->SearchRange(
              query,
              {.radius = 1.0f, .ef_runtime = kMaxSVSSearchWindowSize + 1},
              CancelNever())
          .status()));
}

// -- Timeouts -----------------------------------------------------------------

TEST_F(VectorSVSTest, SearchChecksDeadlineAfterReturning) {
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(5, kDimensions, 1.0);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  cancel::Token token = DeadlinePassedToken();
  const auto query = VectorToStr(vectors[0]);

  auto without_partial =
      (*index)->Search(query, 3, token, nullptr, std::nullopt,
                       /*enable_partial_results=*/false);
  EXPECT_TRUE(absl::IsCancelled(without_partial.status()))
      << without_partial.status();

  auto with_partial = (*index)->Search(query, 3, token, nullptr, std::nullopt,
                                       /*enable_partial_results=*/true);
  VMSDK_EXPECT_OK(with_partial);
  EXPECT_EQ(with_partial->size(), 3u);
}

// -- IP / COSINE scores -------------------------------------------------------

// SVS returns dot product as a similarity; __v_score must be the distance
// 1 - dot on every path: SVS's search with and without a filter, and the
// pre-filter path that scores records outside SVS (RecomputeDistance).
constexpr int kMetricDimensions = 4;

// Five documents whose expected scores against MetricTestQuery are
// {1.0, 0.2, 0.0, 0.4, 1.0}. IP uses unit vectors. COSINE scales them, so
// a missing normalization shows up as a wrong score, and makes the last
// document a zero vector, which must score 1.0 rather than NaN.
std::vector<std::vector<float>> MetricTestVectors(
    data_model::DistanceMetric metric) {
  if (metric == data_model::DISTANCE_METRIC_IP) {
    return {{0, 0, 1, 0},
            {0.8, 0.6, 0, 0},
            {1, 0, 0, 0},
            {0.6, 0.8, 0, 0},
            {0, 0, 0, 1}};
  }
  return {
      {0, 0, 5, 0}, {4, 3, 0, 0}, {2, 0, 0, 0}, {0.3, 0.4, 0, 0}, {0, 0, 0, 0}};
}

std::vector<float> MetricTestQuery(data_model::DistanceMetric metric) {
  if (metric == data_model::DISTANCE_METRIC_IP) {
    return {1, 0, 0, 0};
  }
  return {3, 0, 0, 0};
}

const std::vector<float> kMetricExpectedScores = {1.0f, 0.2f, 0.0f, 0.4f, 1.0f};

struct MetricCase {
  const char *name;
  data_model::DistanceMetric metric;
  data_model::SVSCompressionType compression;
  float tolerance;
};

class VectorSVSMetricTest : public VectorSVSTest,
                            public testing::WithParamInterface<MetricCase> {
 protected:
  std::shared_ptr<VectorSVS<float>> CreatePopulatedSvs() {
    const auto &param = GetParam();
    auto index = VectorSVS<float>::Create(
        CreateSVSVectorIndexProto(kMetricDimensions, param.metric,
                                  param.compression),
        attribute_identifier, attribute_data_type, 0);
    CHECK(index.ok()) << index.status();
    auto vectors = MetricTestVectors(param.metric);
    for (size_t i = 0; i < vectors.size(); ++i) {
      CHECK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                           VectorToStr(vectors[i]))
                .ok());
    }
    return *index;
  }

  // Index of the test document a search result refers to.
  static size_t DocIndex(const Neighbor &neighbor) {
    for (size_t i = 0; i < kMetricExpectedScores.size(); ++i) {
      if (neighbor.external_id == IndexToKey(i)) return i;
    }
    ADD_FAILURE() << "unexpected key " << neighbor.external_id->Str();
    return 0;
  }
};

TEST_P(VectorSVSMetricTest, ScoresAreDistancesOnEveryPath) {
  const auto &param = GetParam();
  auto svs = CreatePopulatedSvs();
  auto flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kMetricDimensions, param.metric,
                                 /*initial_cap=*/10, /*block_size=*/10),
      "attribute_identifier_2", attribute_data_type, 0);
  VMSDK_EXPECT_OK(flat);
  auto vectors = MetricTestVectors(param.metric);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**flat, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  const auto query_vector = MetricTestQuery(param.metric);
  const absl::string_view query = VectorToStr(query_vector);

  auto result = svs->Search(query, vectors.size(), CancelNever());
  VMSDK_EXPECT_OK(result);
  ASSERT_EQ(result->size(), vectors.size());
  auto flat_result = (*flat)->Search(query, vectors.size(), CancelNever());
  VMSDK_EXPECT_OK(flat_result);
  ASSERT_EQ(flat_result->size(), vectors.size());
  std::vector<float> flat_scores(vectors.size());
  for (const auto &neighbor : *flat_result) {
    flat_scores[DocIndex(neighbor)] = neighbor.distance;
  }

  // The exact match comes first, and scores ascend from there.
  EXPECT_EQ((*result)[0].external_id, IndexToKey(2));
  float previous = 0.0f;
  for (const auto &neighbor : *result) {
    const size_t doc = DocIndex(neighbor);
    EXPECT_NEAR(neighbor.distance, kMetricExpectedScores[doc], param.tolerance)
        << "doc " << doc;
    EXPECT_NEAR(neighbor.distance, flat_scores[doc], param.tolerance)
        << "doc " << doc;
    auto recomputed =
        AsBase(svs)->RecomputeDistance(VectorToStr(vectors[doc]), query);
    VMSDK_EXPECT_OK(recomputed);
    EXPECT_NEAR(neighbor.distance, *recomputed, param.tolerance)
        << "doc " << doc;
    EXPECT_GE(neighbor.distance, previous) << "doc " << doc;
    previous = neighbor.distance;
  }

  // A filter routes the query through SVS's filtered search, which must
  // report the same scores.
  auto filtered = svs->Search(query, vectors.size(), CancelNever(),
                              std::make_unique<hnswlib::BaseFilterFunctor>());
  VMSDK_EXPECT_OK(filtered);
  ASSERT_EQ(filtered->size(), result->size());
  for (size_t i = 0; i < result->size(); ++i) {
    EXPECT_FLOAT_EQ((*filtered)[i].distance, (*result)[i].distance)
        << "rank " << i;
  }
}

// Radius 0.3 holds docs 1 (0.2) and 2 (0.0). Under the default cap the SVS
// fetch is not full, so the radius filters it; with a cap of 2 the fetch is
// full and still in range, so the exhaustive scan answers. Both must agree.
// With a cap of 1 the scan retains one of them and reports truncation.
TEST_P(VectorSVSMetricTest, SearchRangeKeepsDocsWithinRadius) {
  const auto &param = GetParam();
  auto svs = CreatePopulatedSvs();
  const auto query_vector = MetricTestQuery(param.metric);
  const absl::string_view query = VectorToStr(query_vector);
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  auto docs_within = [&](long long cap) {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(cap));
    auto result = svs->SearchRange(query, {.radius = 0.3f}, CancelNever());
    VMSDK_EXPECT_OK(result);
    std::vector<size_t> docs;
    for (const auto &neighbor : result->neighbors) {
      const size_t doc = DocIndex(neighbor);
      EXPECT_NEAR(neighbor.distance, kMetricExpectedScores[doc],
                  param.tolerance)
          << "cap " << cap << " doc " << doc;
      docs.push_back(doc);
    }
    return std::make_pair(std::move(docs), std::move(*result));
  };

  auto [walk_docs, walk] = docs_within(saved_cap);
  EXPECT_THAT(walk_docs, testing::UnorderedElementsAre(1, 2));
  EXPECT_FALSE(walk.truncated);
  EXPECT_EQ(walk.fallback, RangeFallback::kNone);

  auto [scan_docs, scan] = docs_within(2);
  EXPECT_THAT(scan_docs, testing::UnorderedElementsAre(1, 2));
  EXPECT_FALSE(scan.truncated);
  EXPECT_EQ(scan.fallback, RangeFallback::kShellFilled);

  auto [capped_docs, capped] = docs_within(1);
  EXPECT_THAT(capped_docs, testing::ElementsAre(testing::AnyOf(
                               testing::Eq(1u), testing::Eq(2u))));
  EXPECT_TRUE(capped.truncated);
  EXPECT_EQ(capped.fallback, RangeFallback::kShellFilled);
}

TEST_P(VectorSVSMetricTest, ZeroQueryScoresOne) {
  const auto &param = GetParam();
  auto svs = CreatePopulatedSvs();
  auto result = svs->Search(VectorToStr(std::vector<float>(kMetricDimensions)),
                            kMetricExpectedScores.size(), CancelNever());
  VMSDK_EXPECT_OK(result);
  ASSERT_EQ(result->size(), kMetricExpectedScores.size());
  for (const auto &neighbor : *result) {
    EXPECT_NEAR(neighbor.distance, 1.0f, param.tolerance)
        << "doc " << DocIndex(neighbor);
  }
}

TEST_P(VectorSVSMetricTest, RoundTripKeepsScores) {
  const auto &param = GetParam();
  auto svs = CreatePopulatedSvs();
  auto vectors = MetricTestVectors(param.metric);
  std::vector<ValkeyModuleString *> records(vectors.size());
  for (size_t i = 0; i < vectors.size(); ++i) {
    records[i] =
        ValkeyModule_CreateString(nullptr, (const char *)vectors[i].data(),
                                  kMetricDimensions * sizeof(float));
  }
  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK(svs->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK(svs->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  ExpectHashGetsForRecords(records);

  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_,
      CreateSVSVectorIndexProto(kMetricDimensions, param.metric,
                                param.compression),
      "attribute_identifier_2", SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));

  const auto query_vector = MetricTestQuery(param.metric);
  const absl::string_view query = VectorToStr(query_vector);
  auto result = (*loaded)->Search(query, vectors.size(), CancelNever());
  VMSDK_EXPECT_OK(result);
  ASSERT_EQ(result->size(), vectors.size());
  EXPECT_EQ((*result)[0].external_id, IndexToKey(2));
  for (const auto &neighbor : *result) {
    const size_t doc = DocIndex(neighbor);
    EXPECT_NEAR(neighbor.distance, kMetricExpectedScores[doc], param.tolerance)
        << "doc " << doc;
  }

  for (auto *record : records) {
    ValkeyModule_FreeString(nullptr, record);
  }
}

INSTANTIATE_TEST_SUITE_P(
    Metrics, VectorSVSMetricTest,
    testing::Values(MetricCase{"IP_NONE", data_model::DISTANCE_METRIC_IP,
                               data_model::SVS_COMPRESSION_NONE, 1e-5f},
                    MetricCase{"IP_FP16", data_model::DISTANCE_METRIC_IP,
                               data_model::SVS_COMPRESSION_FP16, 2e-3f},
                    MetricCase{"COSINE_NONE",
                               data_model::DISTANCE_METRIC_COSINE,
                               data_model::SVS_COMPRESSION_NONE, 1e-5f},
                    MetricCase{"COSINE_FP16",
                               data_model::DISTANCE_METRIC_COSINE,
                               data_model::SVS_COMPRESSION_FP16, 2e-3f}),
    [](const testing::TestParamInfo<MetricCase> &info) {
      return info.param.name;
    });

// -- Query validation and exception counters ---------------------------------

// Every case runs for L2 and COSINE: COSINE normalizes vectors before they
// reach SVS, a separate path through PrepareSvsInput.
class VectorSVSL2CosineTest
    : public VectorSVSTest,
      public testing::WithParamInterface<data_model::DistanceMetric> {};

// A non-finite query is rejected before any early return: on an index with no
// vectors, and on a range query whose fetch cap is 0.
TEST_P(VectorSVSL2CosineTest, NonFiniteQueryRejectedOnEveryPath) {
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  std::vector<float> nan_query(kDimensions, 0.0f);
  nan_query[0] = std::numeric_limits<float>::quiet_NaN();
  const auto query = VectorToStr(nan_query);

  EXPECT_TRUE(absl::IsInvalidArgument(
      (*index)->Search(query, 3, CancelNever()).status()));
  EXPECT_TRUE(absl::IsInvalidArgument(
      (*index)->SearchRange(query, {.radius = 1.0f}, CancelNever()).status()));

  auto vectors = RandomVectors(5, kDimensions);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  EXPECT_TRUE(absl::IsInvalidArgument(
      (*index)->Search(query, 3, CancelNever()).status()));
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(0));
  EXPECT_TRUE(absl::IsInvalidArgument(
      (*index)->SearchRange(query, {.radius = 1.0f}, CancelNever()).status()));
}

// A failed SVS add counts in svs_add_exceptions_count; forced with an id SVS
// already holds. (SVS reports no error for deleting an id it doesn't hold, so
// remove, modify and search failures can't be forced from a test.)
TEST_P(VectorSVSL2CosineTest, FailedSvsAddIncrementsItsCounter) {
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(2, kDimensions);
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  // A fresh index assigns internal id 0 to its first key.
  auto key = AsBase(*index)->GetKeyDuringSearch(0);
  ASSERT_TRUE(key.ok() && *key == IndexToKey(0));

  const uint64_t before = Metrics::GetStats().svs_add_exceptions_cnt;
  EXPECT_FALSE(VectorSVSTestPeer::AddPoint(**index, 0, vectors[1].data()).ok());
  EXPECT_EQ(Metrics::GetStats().svs_add_exceptions_cnt, before + 1);
}

// LoadFromRDB failures count toward create, as for HNSW.
TEST_P(VectorSVSL2CosineTest, FailedLoadCountsAsCreateException) {
  auto proto = CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                         data_model::SVS_COMPRESSION_NONE);
  FakeSafeRDB rdb;
  {
    RDBChunkOutputStream out(&rdb);
    VMSDK_EXPECT_OK(out.SaveString("not an SVS index header"));
    VMSDK_EXPECT_OK(out.Close());
  }
  const uint64_t before = Metrics::GetStats().svs_create_exceptions_cnt;
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, attribute_identifier,
      SupplementalContentChunkIter(&rdb), 0);
  EXPECT_FALSE(loaded.ok());
  EXPECT_EQ(Metrics::GetStats().svs_create_exceptions_cnt, before + 1);
}

// SQ8 conversions have their own counters. A failure is forced with a
// graph_max_degree that differs from the source index, which SVS rejects; the
// index stays uncompressed and keeps answering.
TEST_P(VectorSVSL2CosineTest, Sq8ConversionsAreCounted) {
  auto &stats = Metrics::GetStats();
  constexpr uint32_t kThreshold = 10;
  auto vectors = RandomVectors(kThreshold, kDimensions);
  auto make_index = [&]() {
    auto index =
        VectorSVS<float>::Create(Sq8Proto(kDimensions, GetParam(), kThreshold),
                                 attribute_identifier, attribute_data_type, 0);
    CHECK(index.ok()) << index.status();
    return *index;
  };
  auto fill = [&](VectorSVS<float> &index, size_t from, size_t to) {
    for (size_t i = from; i < to; ++i) {
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(index, IndexToKey(i),
                                                     VectorToStr(vectors[i])));
    }
  };

  const uint64_t done_before = stats.svs_conversions_cnt;
  const uint64_t failed_before = stats.svs_conversion_failures_cnt;
  const uint64_t create_before = stats.svs_create_exceptions_cnt;
  auto converts = make_index();
  fill(*converts, 0, kThreshold);
  EXPECT_FALSE(VectorSVSTestPeer::CompressionPending(*converts));
  EXPECT_EQ(stats.svs_conversions_cnt, done_before + 1);
  EXPECT_EQ(stats.svs_conversion_failures_cnt, failed_before);

  auto fails = make_index();
  fill(*fails, 0, kThreshold - 1);
  VectorSVSTestPeer::BuildConfig(*fails).graph_max_degree += 1;
  fill(*fails, kThreshold - 1, kThreshold);
  EXPECT_TRUE(VectorSVSTestPeer::CompressionPending(*fails));
  EXPECT_EQ(stats.svs_conversion_failures_cnt, failed_before + 1);
  EXPECT_EQ(stats.svs_conversions_cnt, done_before + 1);
  EXPECT_EQ(stats.svs_create_exceptions_cnt, create_before);
  auto result = fails->Search(VectorToStr(vectors[0]), 1, CancelNever());
  VMSDK_EXPECT_OK(result);
  ASSERT_EQ(result->size(), 1u);
  EXPECT_EQ((*result)[0].external_id, IndexToKey(0));
}

// SVS's error codes carry through: an ALPHA SVS rejects (only reachable with a
// hand-built proto; FT.CREATE checks it) is invalid input, while a duplicate
// id is an internal error.
TEST_P(VectorSVSL2CosineTest, SvsErrorsKeepTheirCode) {
  auto proto = CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                         data_model::SVS_COMPRESSION_NONE);
  proto.mutable_svs_vamana_algorithm()->set_alpha(
      GetParam() == data_model::DISTANCE_METRIC_L2 ? 0.5f : 1.5f);
  auto bad_alpha = VectorSVS<float>::Create(proto, attribute_identifier,
                                            attribute_data_type, 0);
  VMSDK_EXPECT_OK(bad_alpha);
  auto vectors = RandomVectors(2, kDimensions);
  const uint64_t create_before = Metrics::GetStats().svs_create_exceptions_cnt;
  auto added = testing_infra::AddVectorRecord(**bad_alpha, IndexToKey(0),
                                              VectorToStr(vectors[0]));
  EXPECT_TRUE(absl::IsInvalidArgument(added.status())) << added.status();
  EXPECT_EQ(Metrics::GetStats().svs_create_exceptions_cnt, create_before + 1);

  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
  auto duplicate = VectorSVSTestPeer::AddPoint(**index, 0, vectors[1].data());
  EXPECT_TRUE(absl::IsInternal(duplicate)) << duplicate;
}

// Field names are user data: SVS log lines carry them only while
// search.hide-user-data-from-log is off. It is a Dev config, so this turns on
// debug mode to set it, and restores both when the returned cleanup runs.
auto HideUserDataInLogs(bool hide) {
  auto &config = vmsdk::config::GetHideUserDataFromLog();
  const bool saved = config.GetValue();
  SetDebugMode(true);
  VMSDK_EXPECT_OK(config.SetValue(hide));
  return absl::Cleanup([&config, saved] {
    VMSDK_EXPECT_OK(config.SetValue(saved));
    SetDebugMode(false);
  });
}

// A load logs one NOTICE with the vector count, compression and time; an
// empty index reports 0 vectors.
TEST_P(VectorSVSL2CosineTest, LoadFromRdbLogsNotice) {
  auto show_user_data = HideUserDataInLogs(false);
  constexpr size_t kNumVectors = 5;
  auto proto = CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                         data_model::SVS_COMPRESSION_NONE);
  auto vectors = RandomVectors(kNumVectors, kDimensions);
  auto saved = [&](size_t n) {
    auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                          attribute_data_type, 0);
    CHECK(index.ok()) << index.status();
    for (size_t i = 0; i < n; ++i) {
      CHECK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                           VectorToStr(vectors[i]))
                .ok());
    }
    auto rdb = std::make_unique<FakeSafeRDB>();
    CHECK((*index)->SaveIndex(RDBChunkOutputStream(rdb.get())).ok());
    return rdb;
  };
  EXPECT_CALL(*kMockValkeyModule, Log(testing::_, testing::_, testing::_))
      .Times(testing::AnyNumber());
  for (size_t n : {kNumVectors, size_t{0}}) {
    EXPECT_CALL(*kMockValkeyModule,
                Log(testing::_, testing::_,
                    testing::HasSubstr(absl::StrCat(
                        "SVS index loaded: attribute=attribute_identifier_2, "
                        "num_elements=",
                        n, ", compression=SVS_COMPRESSION_NONE, load_ms="))))
        .Times(1);
  }
  for (size_t n : {kNumVectors, size_t{0}}) {
    auto rdb = saved(n);
    auto loaded = VectorSVS<float>::LoadFromRDB(
        &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
        SupplementalContentChunkIter(rdb.get()), 0);
    VMSDK_EXPECT_OK(loaded);
  }
}

// -- Logging -----------------------------------------------------------------

// Every SVS line forwarded to the Valkey log must carry `tag`; expects at
// least one such line from the next steps. Called again, the newer
// expectation takes the later lines (gMock matches the newest first).
void ExpectSvsLogsTagged(absl::string_view tag) {
  const std::string prefix = absl::StrCat("SVS[", tag, "] ");
  EXPECT_CALL(*kMockValkeyModule,
              Log(testing::_, testing::_,
                  testing::AllOf(testing::HasSubstr("SVS["),
                                 testing::Not(testing::HasSubstr(prefix)))))
      .Times(0);
  EXPECT_CALL(*kMockValkeyModule,
              Log(testing::_, testing::_, testing::HasSubstr(prefix)))
      .Times(testing::AtLeast(1));
}

struct LogCase {
  const char *name;
  data_model::DistanceMetric metric;
  data_model::SVSCompressionType compression;
};

class VectorSVSLogTest : public VectorSVSTest,
                         public testing::WithParamInterface<LogCase> {};

// Every index logs with its attribute identifier. SQ8 starts uncompressed and
// converts at the training threshold; the converted index keeps the tag.
TEST_P(VectorSVSLogTest, BuildLogsThroughValkeyLog) {
  const auto &param = GetParam();
  auto show_user_data = HideUserDataInLogs(false);
  VMSDK_EXPECT_OK(vmsdk::InitLogging(nullptr, "debug"));
  absl::Cleanup restore_level = [] {
    VMSDK_EXPECT_OK(vmsdk::InitLogging(nullptr, "notice"));
  };
  EXPECT_CALL(*kMockValkeyModule, Log(testing::_, testing::_, testing::_))
      .Times(testing::AnyNumber());
  ExpectSvsLogsTagged(attribute_identifier);
  constexpr uint32_t kThreshold = 10;
  const bool sq8 = param.compression == data_model::SVS_COMPRESSION_SQ8;
  auto index = VectorSVS<float>::Create(
      sq8 ? Sq8Proto(kDimensions, param.metric, kThreshold)
          : CreateSVSVectorIndexProto(kDimensions, param.metric,
                                      param.compression),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(kThreshold + 1, kDimensions);
  for (size_t i = 0; i < (sq8 ? kThreshold : 1); ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  ASSERT_FALSE(VectorSVSTestPeer::CompressionPending(**index));

  // Lines from the index as it is now (converted, for SQ8).
  ExpectSvsLogsTagged(attribute_identifier);
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
      **index, IndexToKey(kThreshold), VectorToStr(vectors[kThreshold])));
}

// With search.hide-user-data-from-log on (the default), SVS lines carry
// *redacted* instead of the field name.
TEST_F(VectorSVSTest, LogsRedactTheFieldName) {
  auto hide_user_data = HideUserDataInLogs(true);
  VMSDK_EXPECT_OK(vmsdk::InitLogging(nullptr, "debug"));
  absl::Cleanup restore_level = [] {
    VMSDK_EXPECT_OK(vmsdk::InitLogging(nullptr, "notice"));
  };
  EXPECT_CALL(*kMockValkeyModule, Log(testing::_, testing::_, testing::_))
      .Times(testing::AnyNumber());
  EXPECT_CALL(*kMockValkeyModule,
              Log(testing::_, testing::_,
                  testing::HasSubstr(std::string(attribute_identifier))))
      .Times(0);
  ExpectSvsLogsTagged(vmsdk::config::kRedactedString);
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(1, kDimensions);
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(0),
                                                 VectorToStr(vectors[0])));
}

INSTANTIATE_TEST_SUITE_P(
    Metrics, VectorSVSLogTest,
    testing::Values(LogCase{"L2_NONE", data_model::DISTANCE_METRIC_L2,
                            data_model::SVS_COMPRESSION_NONE},
                    LogCase{"L2_FP16", data_model::DISTANCE_METRIC_L2,
                            data_model::SVS_COMPRESSION_FP16},
                    LogCase{"L2_SQ8", data_model::DISTANCE_METRIC_L2,
                            data_model::SVS_COMPRESSION_SQ8},
                    LogCase{"COSINE_NONE", data_model::DISTANCE_METRIC_COSINE,
                            data_model::SVS_COMPRESSION_NONE},
                    LogCase{"COSINE_FP16", data_model::DISTANCE_METRIC_COSINE,
                            data_model::SVS_COMPRESSION_FP16},
                    LogCase{"COSINE_SQ8", data_model::DISTANCE_METRIC_COSINE,
                            data_model::SVS_COMPRESSION_SQ8}),
    [](const testing::TestParamInfo<LogCase> &info) {
      return info.param.name;
    });

// A restored index logs with its own tag: SVS stream loads use the builder's
// logger.
TEST_P(VectorSVSL2CosineTest, RestoredIndexLogsWithItsTag) {
  auto show_user_data = HideUserDataInLogs(false);
  VMSDK_EXPECT_OK(vmsdk::InitLogging(nullptr, "debug"));
  absl::Cleanup restore_level = [] {
    VMSDK_EXPECT_OK(vmsdk::InitLogging(nullptr, "notice"));
  };
  InitSvsLogging();
  EXPECT_CALL(*kMockValkeyModule, Log(testing::_, testing::_, testing::_))
      .Times(testing::AnyNumber());
  auto proto = CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                         data_model::SVS_COMPRESSION_NONE);
  auto index = VectorSVS<float>::Create(proto, attribute_identifier,
                                        attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(3, kDimensions);
  for (size_t i = 0; i < 2; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);

  ExpectSvsLogsTagged("attribute_identifier_2");
  VMSDK_EXPECT_OK(VectorSVSTestPeer::AddPoint(**loaded, 2, vectors[2].data()));
}

// A range search that finishes after its deadline marks the token, so the
// caller reports the timeout when partial results are disabled, and keeps the
// in-range candidates SVS found for when they're enabled. With a fetch cap of
// 1 the exhaustive scan would otherwise run.
TEST_P(VectorSVSL2CosineTest, SearchRangeChecksDeadlineAfterSvs) {
  auto index = VectorSVS<float>::Create(
      CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                data_model::SVS_COMPRESSION_NONE),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = RandomVectors(10, kDimensions);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(1));

  cancel::Token token = DeadlinePassedToken();
  auto result =
      (*index)->SearchRange(VectorToStr(vectors[0]), {.radius = 0.001f}, token);
  VMSDK_EXPECT_OK(result);
  EXPECT_TRUE(token.IsCancelled());
  EXPECT_EQ(result->fallback, RangeFallback::kNone);
  ASSERT_EQ(result->neighbors.size(), 1u);
  EXPECT_EQ(result->neighbors[0].external_id, IndexToKey(0));
}

// SVS settings as a build with an extra compression writes them: that
// compression, its training threshold, and a field this build doesn't define
// (field 6, which such a build uses for the reduced dimension count).
void AsOtherBuildWrites(data_model::SVSVamanaAlgorithm &settings,
                        data_model::SVSCompressionType compression) {
  settings.set_compression(compression);
  settings.set_training_threshold(256);
  settings.GetReflection()->MutableUnknownFields(&settings)->AddVarint(6, 3);
}

void ExpectSettingsKept(const data_model::SVSVamanaAlgorithm &settings,
                        data_model::SVSCompressionType compression) {
  EXPECT_EQ(settings.compression(), compression);
  EXPECT_EQ(settings.training_threshold(), 256u);
  const auto &unknown = settings.GetReflection()->GetUnknownFields(settings);
  ASSERT_EQ(unknown.field_count(), 1);
  EXPECT_EQ(unknown.field(0).number(), 6);
  EXPECT_EQ(unknown.field(0).varint(), 3u);
}

// An RDB or definition written by another build can carry a compression this
// build can't create. The index loads without storage: its payload is
// skipped, its keys stay tracked, searches fail with the reason, and its save
// is a header alone that a capable build rebuilds from (next test).
TEST_P(VectorSVSL2CosineTest,
       CompressionThisBuildCannotCreateLoadsWithoutStorage) {
  // Not a compression this build defines; the RDB came from another build.
  const auto unsupported = static_cast<data_model::SVSCompressionType>(5);
  auto vectors = RandomVectors(5, kDimensions);
  std::vector<ValkeyModuleString *> records(vectors.size());
  absl::Cleanup free_records = [&records]() {
    for (auto *record : records) ValkeyModule_FreeString(nullptr, record);
  };
  auto source_proto = CreateSVSVectorIndexProto(
      kDimensions, GetParam(), data_model::SVS_COMPRESSION_NONE);
  auto source = VectorSVS<float>::Create(source_proto, attribute_identifier,
                                         attribute_data_type, 0);
  ASSERT_TRUE(source.ok()) << source.status();
  for (size_t i = 0; i < vectors.size(); ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**source, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  FakeSafeRDB saved;
  VMSDK_EXPECT_OK((*source)->SaveIndex(RDBChunkOutputStream(&saved)));
  VMSDK_EXPECT_OK((*source)->SaveTrackedKeys(RDBChunkOutputStream(&saved)));

  // The same RDB as the other build would write it: the header names the
  // compression, and the payload follows.
  FakeSafeRDB rdb;
  {
    SupplementalContentChunkIter in(&saved);
    RDBChunkOutputStream out(&rdb);
    bool first = true;
    while (in.HasNext()) {
      auto chunk = in.Next();
      ASSERT_TRUE(chunk.ok());
      std::string content = (*chunk)->binary_content();
      if (first) {
        data_model::SVSIndexHeader header;
        ASSERT_TRUE(header.ParseFromString(content));
        ASSERT_TRUE(header.has_index());
        AsOtherBuildWrites(*header.mutable_build_config(), unsupported);
        // The other build may write its settings differently from the
        // definition; with no payload to load, that must not stop the load.
        header.mutable_build_config()->set_graph_max_degree(
            header.build_config().graph_max_degree() + 1);
        ASSERT_TRUE(header.SerializeToString(&content));
        first = false;
      }
      VMSDK_EXPECT_OK(out.SaveString(content));
    }
    VMSDK_EXPECT_OK(out.Close());
    SupplementalContentChunkIter keys_in(&saved);
    RDBChunkOutputStream keys_out(&rdb);
    while (keys_in.HasNext()) {
      auto chunk = keys_in.Next();
      ASSERT_TRUE(chunk.ok());
      VMSDK_EXPECT_OK(keys_out.SaveString((*chunk)->binary_content()));
    }
    VMSDK_EXPECT_OK(keys_out.Close());
  }

  auto proto = source_proto;
  AsOtherBuildWrites(*proto.mutable_svs_vamana_algorithm(), unsupported);
  const int64_t unavailable_before =
      Metrics::GetStats().svs_unavailable_indexes;
  ExpectHashGetsForRecords(records);
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  ASSERT_TRUE(loaded.ok()) << loaded.status();
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
  EXPECT_EQ(Metrics::GetStats().svs_unavailable_indexes,
            unavailable_before + 1);
  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), vectors.size());

  auto search = (*loaded)->Search(VectorToStr(vectors[0]), 1, CancelNever());
  EXPECT_EQ(search.status().code(), absl::StatusCode::kUnimplemented);
  EXPECT_THAT(search.status().message(),
              testing::HasSubstr("not available in this build"));
  // Writes keep tracking keys, so a rebuild sees them.
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
      **loaded, IndexToKey(vectors.size()), VectorToStr(vectors[0])));
  VMSDK_EXPECT_OK(
      (*loaded)->RemoveRecord(IndexToKey(0), DeletionType::kRecord));
  VMSDK_EXPECT_OK((*loaded)->ModifyRecord(IndexToKey(1),
                                          VectorData(**loaded, 1, vectors[2])));
  EXPECT_TRUE((*loaded)->IsTracked(IndexToKey(vectors.size())));
  EXPECT_FALSE((*loaded)->IsTracked(IndexToKey(0)));
  EXPECT_TRUE((*loaded)->IsTracked(IndexToKey(1)));
  EXPECT_EQ(AsBase(*loaded)->GetLabelCount(), vectors.size());

  // Exact pre-filtered search still runs from the tracked vectors, with the
  // add, modify and remove above applied: same keys and distances as FLAT
  // holding the same vectors.
  auto flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDimensions, GetParam(),
                                 /*initial_cap=*/10, /*block_size=*/10),
      "attribute_identifier_flat", attribute_data_type, 0);
  ASSERT_TRUE(flat.ok()) << flat.status();
  for (size_t i = 1; i <= vectors.size(); ++i) {
    const auto &v = i == 1                ? vectors[2]
                    : i == vectors.size() ? vectors[0]
                                          : vectors[i];
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(**flat, IndexToKey(i), VectorToStr(v)));
  }
  auto prefiltered = [&](VectorBase *index) {
    const std::string query(VectorToStr(vectors[3]));
    float magnitude = kDefaultMagnitude;
    if (index->GetNormalize()) {
      magnitude = CalcReciprocalMagnitude(query, index->GetVectorDataType());
    }
    std::priority_queue<std::pair<float, hnswlib::labeltype>> results;
    absl::flat_hash_set<const char *> top_keys;
    for (size_t i = 1; i <= vectors.size(); ++i) {
      index->AddPrefilteredKey(query, magnitude, IndexToKey(i), vectors.size(),
                               results, top_keys);
    }
    std::map<std::string, float> by_key;
    for (; !results.empty(); results.pop()) {
      auto key = index->GetKeyDuringSearch(results.top().second);
      EXPECT_TRUE(key.ok()) << key.status();
      if (key.ok()) by_key[std::string((*key)->Str())] = results.top().first;
    }
    return by_key;
  };
  const auto expected = prefiltered(flat->get());
  const auto actual = prefiltered(AsBase(*loaded));
  ASSERT_EQ(actual.size(), expected.size());
  for (const auto &[key, distance] : expected) {
    ASSERT_TRUE(actual.contains(key)) << key;
    EXPECT_NEAR(actual.at(key), distance, 1e-5f) << key;
  }

  FakeSafeRDB resaved;
  VMSDK_EXPECT_OK((*loaded)->SaveIndex(RDBChunkOutputStream(&resaved)));
  SupplementalContentChunkIter header_only(&resaved);
  ASSERT_TRUE(header_only.HasNext());
  auto header_chunk = header_only.Next();
  ASSERT_TRUE(header_chunk.ok());
  data_model::SVSIndexHeader header;
  ASSERT_TRUE(header.ParseFromString((*header_chunk)->binary_content()));
  EXPECT_EQ(header.svs_version(), 0u);
  EXPECT_TRUE(header.has_index());
  EXPECT_FALSE(header.compression_pending());
  EXPECT_FALSE(header_only.HasNext());
  // The settings go back out as they came in, including fields this build
  // doesn't define, so the build that wrote them can rebuild the index.
  ExpectSettingsKept(header.build_config(), unsupported);
  ExpectSettingsKept(
      AsBase(*loaded)->ToProto()->vector_index().svs_vamana_algorithm(),
      unsupported);

  // The same build loads its own save the same way.
  FakeSafeRDB own_save;
  VMSDK_EXPECT_OK((*loaded)->SaveIndex(RDBChunkOutputStream(&own_save)));
  auto reloaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_3",
      SupplementalContentChunkIter(&own_save), 0);
  ASSERT_TRUE(reloaded.ok()) << reloaded.status();
  EXPECT_EQ((*reloaded)
                ->Search(VectorToStr(vectors[0]), 1, CancelNever())
                .status()
                .code(),
            absl::StatusCode::kUnimplemented);
  EXPECT_EQ(Metrics::GetStats().svs_unavailable_indexes,
            unavailable_before + 2);
  reloaded->reset();
  EXPECT_EQ(Metrics::GetStats().svs_unavailable_indexes,
            unavailable_before + 1);

  // With no keys it saves no index, so a capable build has nothing to rebuild.
  auto empty = VectorSVS<float>::Create(proto, "attribute_identifier_4",
                                        attribute_data_type, 0);
  ASSERT_TRUE(empty.ok()) << empty.status();
  FakeSafeRDB empty_rdb;
  VMSDK_EXPECT_OK((*empty)->SaveIndex(RDBChunkOutputStream(&empty_rdb)));
  SupplementalContentChunkIter empty_in(&empty_rdb);
  ASSERT_TRUE(empty_in.HasNext());
  auto empty_chunk = empty_in.Next();
  ASSERT_TRUE(empty_chunk.ok());
  data_model::SVSIndexHeader empty_header;
  ASSERT_TRUE(empty_header.ParseFromString((*empty_chunk)->binary_content()));
  EXPECT_EQ(empty_header.svs_version(), 0u);
  EXPECT_FALSE(empty_header.has_index());
}

// The other side of the save above: a header with SVS version 0 and no payload
// is rebuilt from the tracked keys by a build that can create the storage.
TEST_P(VectorSVSL2CosineTest, HeaderWithoutPayloadRebuildsFromKeyspace) {
  auto vectors = RandomVectors(5, kDimensions);
  std::vector<ValkeyModuleString *> records(vectors.size());
  absl::Cleanup free_records = [&records]() {
    for (auto *record : records) ValkeyModule_FreeString(nullptr, record);
  };
  auto proto = CreateSVSVectorIndexProto(kDimensions, GetParam(),
                                         data_model::SVS_COMPRESSION_NONE);
  auto source = VectorSVS<float>::Create(proto, attribute_identifier,
                                         attribute_data_type, 0);
  ASSERT_TRUE(source.ok()) << source.status();
  for (size_t i = 0; i < vectors.size(); ++i) {
    records[i] = ValkeyModule_CreateString(
        nullptr, (const char *)vectors[i].data(), kDimensions * sizeof(float));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**source, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }
  FakeSafeRDB rdb;
  {
    data_model::SVSIndexHeader header = ValidHeaderFor(proto);
    header.set_svs_version(0);
    header.set_has_index(true);
    std::string serialized;
    ASSERT_TRUE(header.SerializeToString(&serialized));
    RDBChunkOutputStream out(&rdb);
    VMSDK_EXPECT_OK(out.SaveString(serialized));
    VMSDK_EXPECT_OK(out.Close());
  }
  VMSDK_EXPECT_OK((*source)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));

  ExpectHashGetsForRecords(records);
  auto loaded = VectorSVS<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, proto, "attribute_identifier_2",
      SupplementalContentChunkIter(&rdb), 0);
  ASSERT_TRUE(loaded.ok()) << loaded.status();
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
  ASSERT_NE(VectorSVSTestPeer::Handle(**loaded), nullptr);
  for (size_t i = 0; i < vectors.size(); ++i) {
    auto result = (*loaded)->Search(VectorToStr(vectors[i]), 1, CancelNever());
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_EQ(result->size(), 1u);
    EXPECT_EQ((*result)[0].external_id, IndexToKey(i)) << "key " << i;
  }
}

INSTANTIATE_TEST_SUITE_P(
    Metrics, VectorSVSL2CosineTest,
    testing::Values(data_model::DISTANCE_METRIC_L2,
                    data_model::DISTANCE_METRIC_COSINE),
    [](const testing::TestParamInfo<data_model::DistanceMetric> &info) {
      return data_model::DistanceMetric_Name(info.param);
    });

}  // namespace
}  // namespace valkey_search::indexes
