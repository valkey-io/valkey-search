/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_map.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/strings/strip.h"
#include "absl/synchronization/notification.h"
#include "absl/time/time.h"
#include "gtest/gtest.h"
#include "src/attribute_data_type.h"
#include "src/index_schema.pb.h"
#include "src/indexes/index_base.h"
#include "src/indexes/scoring/scorer.h"
#include "src/indexes/vector_base.h"
#include "src/indexes/vector_flat.h"
#include "src/indexes/vector_hnsw.h"
#include "src/metrics.h"
#include "src/utils/cancel.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search_options.h"
#include "src/vector_registry.h"
#include "testing/common.h"
#include "third_party/hnswlib/index.pb.h"
#include "third_party/hnswlib/iostream.h"
#include "third_party/hnswlib/space_ip.h"
#include "third_party/hnswlib/space_l2.h"
#include "vmsdk/src/managed_pointers.h"
#include "vmsdk/src/type_conversions.h"

namespace valkey_search::indexes {

namespace {
constexpr static int kDimensions = 100;
constexpr static int kInitialCap = 15000;
constexpr static uint32_t kBlockSize = 250;
constexpr static int kM = 16;
constexpr static int kEFConstruction = 20;
constexpr static int kEFRuntime = 20;
const hnswlib::InnerProductSpace kInnerProductSpace{kDimensions};
const hnswlib::L2Space kL2Space{kDimensions};
const absl::flat_hash_map<data_model::DistanceMetric, std::string>
    kExpectedSpaces = {{
        {data_model::DISTANCE_METRIC_COSINE, typeid(kInnerProductSpace).name()},
        {data_model::DISTANCE_METRIC_IP, typeid(kInnerProductSpace).name()},
        {data_model::DISTANCE_METRIC_L2, typeid(kL2Space).name()},
    }};

static cancel::Token &CancelNever() {
  static cancel::Token cancel_never = cancel::Make(1000000, nullptr);
  return cancel_never;
}

static void ExpectNeighborsNear(const std::vector<NeighborTest> &act,
                                const std::vector<NeighborTest> &exp,
                                float tolerance = 1e-5f) {
  ASSERT_EQ(act.size(), exp.size());
  std::vector<NeighborTest> sorted_act = act;
  std::vector<NeighborTest> sorted_exp = exp;
  auto compare_by_id = [](const NeighborTest &a, const NeighborTest &b) {
    return a.external_id < b.external_id;
  };
  std::sort(sorted_act.begin(), sorted_act.end(), compare_by_id);
  std::sort(sorted_exp.begin(), sorted_exp.end(), compare_by_id);
  for (size_t j = 0; j < sorted_act.size(); ++j) {
    EXPECT_EQ(sorted_act[j].external_id, sorted_exp[j].external_id);
    EXPECT_NEAR(sorted_act[j].score, sorted_exp[j].score, tolerance);
  }
}

hnswlib::DISTFUNC<float> g_orig_dist_func = nullptr;
std::function<void()> *g_on_dist_calc = nullptr;

float InterceptingDistFunc(const void *pVect1, const void *pVect2,
                           const void *qty_ptr, float magnitude) {
  if (g_on_dist_calc && *g_on_dist_calc) {
    (*g_on_dist_calc)();
  }
  return g_orig_dist_func(pVect1, pVect2, qty_ptr, magnitude);
}

class ConcurrentSyncL2Space : public hnswlib::SpaceInterface<float> {
 public:
  explicit ConcurrentSyncL2Space(size_t dim, std::function<void()> on_dist_calc)
      : underlying_space_(dim), on_dist_calc_(std::move(on_dist_calc)) {
    g_orig_dist_func = underlying_space_.get_dist_func();
    g_on_dist_calc = &on_dist_calc_;
  }

  ~ConcurrentSyncL2Space() override {
    g_on_dist_calc = nullptr;
    g_orig_dist_func = nullptr;
  }

  size_t get_data_size() override { return underlying_space_.get_data_size(); }

  hnswlib::DISTFUNC<float> get_dist_func() override {
    return InterceptingDistFunc;
  }

  void *get_dist_func_param() override {
    return underlying_space_.get_dist_func_param();
  }

 private:
  hnswlib::L2Space underlying_space_;
  std::function<void()> on_dist_calc_;
};

class VectorIndexTest : public ValkeySearchTest {
 public:
  HashAttributeDataType hash_attribute_data_type_;
  const char *attribute_identifier = "attribute_identifier_1";
  data_model::AttributeDataType attribute_data_type =
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH;
};

TEST_F(VectorIndexTest, InitializationHNSW) {
  for (auto &distance_metric : kExpectedSpaces) {
    auto index = VectorHNSW<float>::Create(
        CreateHNSWVectorIndexProto(kDimensions, distance_metric.first,
                                   kInitialCap, kM, kEFConstruction,
                                   kEFRuntime),
        attribute_identifier, attribute_data_type, 0);
    auto *space = index.value()->GetSpace();
    EXPECT_EQ(distance_metric.second, typeid(*space).name());
    EXPECT_EQ(index.value()->GetDimensions(), kDimensions);
    EXPECT_EQ(index.value()->GetNormalize(),
              distance_metric.first == data_model::DISTANCE_METRIC_COSINE);
    EXPECT_EQ(index.value()->GetCapacity(), kInitialCap);
    EXPECT_EQ(index.value()->GetM(), kM);
    EXPECT_EQ(index.value()->GetEfConstruction(), kEFConstruction);
    EXPECT_EQ(index.value()->GetEfRuntime(), kEFRuntime);
  }
}
TEST_F(VectorIndexTest, InitializationFlat) ABSL_NO_THREAD_SAFETY_ANALYSIS {
  for (auto &distance_metric : kExpectedSpaces) {
    auto index = VectorFlat<float>::Create(
        CreateFlatVectorIndexProto(kDimensions, distance_metric.first,
                                   kInitialCap, kBlockSize),
        attribute_identifier, attribute_data_type, 0);
    auto *space = index.value()->GetSpace();
    EXPECT_EQ(distance_metric.second, typeid(*space).name());
    EXPECT_EQ(index.value()->GetDimensions(), kDimensions);
    EXPECT_EQ(index.value()->GetNormalize(),
              distance_metric.first == data_model::DISTANCE_METRIC_COSINE);
    EXPECT_EQ(index.value()->GetCapacity(), kInitialCap);
    EXPECT_EQ(index.value()->GetBlockSize(), kBlockSize);
  }
}

TEST_F(VectorIndexTest, HnswStopConditionObservesEntryAndUpperLayerDistances) {
  class RecordingStopCondition
      : public hnswlib::BaseSearchStopCondition<float> {
   public:
    explicit RecordingStopCondition(bool stop_on_observation,
                                    int stop_before_result = 0,
                                    bool stop_after_first_stored_result = true)
        : stop_on_observation_(stop_on_observation),
          stop_before_result_(stop_before_result),
          stop_after_first_stored_result_(stop_after_first_stored_result) {}

    bool observe_distance(float) override {
      ++observations_;
      if (result_count_ == 0) {
        ++observations_before_first_result_;
      }
      return stop_on_observation_;
    }
    bool observe_result(float) override {
      if (++eligible_results_ == stop_before_result_) {
        observations_at_result_stop_ = observations_;
        return true;
      }
      return false;
    }
    void add_point_to_result(hnswlib::labeltype, const void *, float) override {
      ++result_count_;
    }
    void remove_point_from_result(hnswlib::labeltype, const void *,
                                  float) override {
      --result_count_;
    }
    bool should_stop_search(float, float) override {
      return stop_after_first_stored_result_ && result_count_ > 0;
    }
    bool should_consider_candidate(float, float) override {
      return stop_before_result_ > 0;
    }
    bool should_remove_extra() override { return false; }
    void filter_results(
        std::vector<std::pair<float, hnswlib::labeltype>> &) override {}

    int observations() const { return observations_; }
    int observations_before_first_result() const {
      return observations_before_first_result_;
    }
    int result_count() const { return result_count_; }
    int eligible_results() const { return eligible_results_; }
    int observations_at_result_stop() const {
      return observations_at_result_stop_;
    }

   private:
    const bool stop_on_observation_;
    const int stop_before_result_;
    const bool stop_after_first_stored_result_;
    int observations_{0};
    int observations_before_first_result_{0};
    int result_count_{0};
    int eligible_results_{0};
    int observations_at_result_stop_{0};
  };

  constexpr size_t kPoints = 64;
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(
      &space, kPoints, /*normalized=*/false, /*M=*/4, kEFConstruction,
      /*allow_replace_deleted=*/false, /*random_seed=*/100);
  auto allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);
  for (size_t i = 0; i < kPoints; ++i) {
    std::vector<float> values(kDimensions, 0.0f);
    values[0] = static_cast<float>(i) / static_cast<float>(kPoints);
    const std::string bytes = std::string(VectorToStr(values));
    algo.addPoint(QueryVector(VectorRecord::Construct(bytes, kDefaultMagnitude,
                                                      allocator.get())),
                  i);
  }
  ASSERT_GT(algo.maxlevel_.load(std::memory_order_relaxed), 0);

  const std::vector<float> query_values(kDimensions, 0.5f);
  const std::string query = std::string(VectorToStr(query_values));
  QueryVector embedding(
      VectorRecord::Construct(query, kDefaultMagnitude, allocator.get()));

  RecordingStopCondition stop_at_entry(/*stop_on_observation=*/true);
  auto stopped = algo.searchStopConditionClosest(embedding, stop_at_entry);
  EXPECT_TRUE(stopped.empty());
  EXPECT_EQ(stop_at_entry.observations(), 1);
  EXPECT_EQ(stop_at_entry.result_count(), 0);

  RecordingStopCondition record_layers(/*stop_on_observation=*/false);
  auto searched = algo.searchStopConditionClosest(embedding, record_layers);
  EXPECT_FALSE(searched.empty());
  EXPECT_GT(record_layers.observations_before_first_result(), 2)
      << "expected entrypoint, upper-layer neighbor, and base entry distances";

  RecordingStopCondition stop_before_second(
      /*stop_on_observation=*/false, /*stop_before_result=*/2,
      /*stop_after_first_stored_result=*/false);
  auto retained =
      algo.searchStopConditionClosest(embedding, stop_before_second);
  EXPECT_EQ(retained.size(), 1u);
  EXPECT_EQ(stop_before_second.result_count(), 1);
  EXPECT_EQ(stop_before_second.eligible_results(), 2);
  EXPECT_EQ(stop_before_second.observations(),
            stop_before_second.observations_at_result_stop())
      << "distance work continued after the unstored result witness";
}

enum class ExpectedResults { kSuccess, kMissing, kInvalidData, kError };

auto IndexToKey = [](int i) {
  return StringInternStore::Intern(std::to_string(i) + "_key");
};

// Single-query latency benchmark for the HNSW search inner loop. Disabled by
// default; run explicitly with:
//   .build-release/tests/indexes_test \
//     --gtest_also_run_disabled_tests \
//     --gtest_filter='*DISABLED_PrefetchBenchmark*'
// Reports min/p50/p90/p99/mean per-query latency to stderr. Vectors are sized
// to span many cache lines (dim 768 -> ~48 lines) so the prefetch pipeline is
// exercised under realistic memory pressure.
TEST_F(VectorIndexTest, DISABLED_PrefetchBenchmark)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto env_int = [](const char *name, int dflt) {
    const char *v = std::getenv(name);
    return v ? std::atoi(v) : dflt;
  };
  const int kDim = env_int("BENCH_DIM", 768);
  const int kN = env_int("BENCH_N", 10000);
  const int kMParam = env_int("BENCH_M", 16);
  const int kEfC = env_int("BENCH_EFC", 200);
  const int kEfR = env_int("BENCH_EFR", 128);
  const int kK = env_int("BENCH_K", 10);
  const int kWarmup = env_int("BENCH_WARMUP", 200);
  const int kQueries = env_int("BENCH_QUERIES", 3000);

  auto index =
      VectorHNSW<float>::Create(
          CreateHNSWVectorIndexProto(kDim, data_model::DISTANCE_METRIC_L2,
                                     kN + 16, kMParam, kEfC, kEfR),
          "attribute_identifier_1",
          data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0)
          .value();

  auto vectors = DeterministicallyGenerateVectors(kN, kDim, 10.0);
  for (int i = 0; i < kN; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }

  // Warmup (also pages in the graph / vector storage).
  for (int i = 0; i < kWarmup; ++i) {
    auto r =
        index->Search(VectorToStr(vectors[(i * 7919) % kN]), kK, CancelNever());
    VMSDK_EXPECT_OK(r);
  }

  std::vector<double> lat_us;
  lat_us.reserve(kQueries);
  for (int i = 0; i < kQueries; ++i) {
    absl::string_view q = VectorToStr(vectors[(i * 7919) % kN]);
    auto t0 = std::chrono::steady_clock::now();
    auto r = index->Search(q, kK, CancelNever());
    auto t1 = std::chrono::steady_clock::now();
    VMSDK_EXPECT_OK(r);
    lat_us.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
  }

  std::sort(lat_us.begin(), lat_us.end());
  auto pct = [&](double p) {
    return lat_us[static_cast<size_t>(p / 100.0 * (lat_us.size() - 1))];
  };
  double mean =
      std::accumulate(lat_us.begin(), lat_us.end(), 0.0) / lat_us.size();
  std::fprintf(stderr,
               "\n[PrefetchBenchmark] dim=%d N=%d M=%d efc=%d efr=%d k=%d "
               "queries=%zu\n  min=%.1f  p50=%.1f  p90=%.1f  p99=%.1f  "
               "max=%.1f  mean=%.1f  (us/query)\n",
               kDim, kN, kMParam, kEfC, kEfR, kK, lat_us.size(), lat_us.front(),
               pct(50), pct(90), pct(99), lat_us.back(), mean);
}

absl::Status VerifyResult(const absl::StatusOr<indexes::RecordResult> &res,
                          ExpectedResults expected_result,
                          std::string error_prefix) {
  if (expected_result == ExpectedResults::kSuccess) {
    if (!res.ok()) {
      return absl::InternalError(
          absl::StrCat(error_prefix, "Expected success but res not ok"));
    }
    if (res.value() != indexes::RecordResult::kAdded) {
      return absl::InternalError(absl::StrCat(
          error_prefix, "Expected added but res value is not kAdded"));
    }
    return absl::OkStatus();
  }
  if (expected_result == ExpectedResults::kMissing) {
    if (!res.ok()) {
      return absl::InternalError(
          absl::StrCat(error_prefix, "Expected missing but res not ok"));
    }
    if (res.value() != indexes::RecordResult::kMissing) {
      return absl::InternalError(absl::StrCat(
          error_prefix, "Expected missing but res value is not kMissing"));
    }
    return absl::OkStatus();
  }
  if (expected_result == ExpectedResults::kInvalidData) {
    if (!res.ok()) {
      return absl::InternalError(
          absl::StrCat(error_prefix, "Expected invalid data but res not ok"));
    }
    if (res.value() != indexes::RecordResult::kInvalidData) {
      return absl::InternalError(absl::StrCat(
          error_prefix,
          "Expected invalid data but res value is not kInvalidData"));
    }
    return absl::OkStatus();
  }
  if (res.status().ok()) {
    return absl::InternalError(
        absl::StrCat(error_prefix, "Expected kError but res status ok"));
  }
  return absl::OkStatus();
}

absl::Status VerifyAdd(indexes::IndexBase *index,
                       const std::vector<std::vector<float>> &vectors, int i,
                       ExpectedResults expected_result) {
  auto id = IndexToKey(i);
  absl::string_view vector = VectorToStr(vectors[i]);
  bool alreadyExist = index->IsTracked(id);
  auto *vector_index = dynamic_cast<indexes::VectorBase *>(index);
  auto res = vector_index
                 ? testing_infra::AddVectorRecord(*vector_index, id, vector)
                 : testing_infra::AddRecord(*index, id, vector);
  if (res.ok()) {
    if (!index->IsTracked(id)) {
      return absl::InternalError(
          "From VerifyAdd - IsTracked is false after AddRecord");
    }
  } else if (!alreadyExist) {
    if (index->IsTracked(id)) {
      return absl::InternalError(
          "From VerifyAdd - IsTracked is true after AddRecord while "
          "alreadyExist is false");
    }
  }
  return VerifyResult(res, expected_result, "From VerifyAdd - ");
}

#define VERIFY_ADD(index, vectors, i, expected_result)                   \
  do {                                                                   \
    absl::Status status = VerifyAdd(index, vectors, i, expected_result); \
    if (!status.ok()) {                                                  \
      std::cout << status.message();                                     \
      EXPECT_TRUE(false);                                                \
    }                                                                    \
  } while (0)

absl::Status VerifyModify(indexes::IndexBase *index,
                          const std::vector<float> &vector, int i,
                          ExpectedResults expected_result,
                          bool expected_tracked) {
  auto id = IndexToKey(i);
  absl::string_view vector_str = VectorToStr(vector);
  auto *vector_index = dynamic_cast<indexes::VectorBase *>(index);
  auto res = vector_index ? testing_infra::ModifyVectorRecord(*vector_index, id,
                                                              vector_str)
                          : testing_infra::ModifyRecord(*index, id, vector_str);
  if (index->IsTracked(id) != expected_tracked) {
    return absl::InternalError(absl::StrCat(
        "From VerifyModify - IsTracked ,", index->IsTracked(id),
        ", does not match the expected_tracked, ", expected_tracked));
  }
  return VerifyResult(res, expected_result, "From VerifyModify - ");
}

#define VERIFY_MODIFY(index, vector, position, expected_result, flag) \
  do {                                                                \
    absl::Status status =                                             \
        VerifyModify(index, vector, position, expected_result, flag); \
    if (!status.ok()) {                                               \
      std::cout << status.message();                                  \
      EXPECT_TRUE(false);                                             \
    }                                                                 \
  } while (0)

template <typename T>
void TestIndex(T *index, int dimensions, int vector_size,
               const char *attribute_identifier,
               data_model::AttributeDataType attribute_data_type) {
  auto vectors =
      DeterministicallyGenerateVectors(vector_size, dimensions, 10.0);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VERIFY_ADD(index, vectors, i, ExpectedResults::kSuccess);
  }
  VERIFY_ADD(index, vectors, 0, ExpectedResults::kError);
  auto vectors_small_dim =
      DeterministicallyGenerateVectors(vectors.size(), dimensions - 1, 1.0);

  VERIFY_MODIFY(index, vectors[0], 0, ExpectedResults::kMissing, true);

  VERIFY_MODIFY(index, vectors[0], vectors.size(), ExpectedResults::kError,
                false);

  auto vectors_same_dim =
      DeterministicallyGenerateVectors(vectors.size(), dimensions, 5.0);

  VERIFY_MODIFY(index, vectors[vectors.size() - 2], vectors.size() - 1,
                ExpectedResults::kSuccess, true);

  absl::string_view vector = VectorToStr(vectors_small_dim[0]);
  auto res = index->Search(vector, 10, CancelNever());
  EXPECT_FALSE(res.ok());
  EXPECT_EQ(
      res.status().message(),
      absl::StrCat(
          "Error parsing vector similarity query: query vector blob size (",
          vector.size(), ") does not match index's expected size (",
          dimensions * sizeof(float), ")."));
  for (size_t i = 1; i < vectors.size() - 1; ++i) {
    absl::string_view vector = VectorToStr(vectors[i]);
    auto res = index->Search(vector, 10, CancelNever());
    VMSDK_EXPECT_OK(res);
    if (res.ok()) {
      EXPECT_FALSE(res->empty());
      bool found = false;
      for (const auto &neighbors : res.value()) {
        if (neighbors.external_id == IndexToKey(i)) {
          EXPECT_LT(neighbors.score - res.value()[0].score, 0.0001);
          found = true;
          break;
        }
      }
      EXPECT_TRUE(found);
    }
  }
  VMSDK_EXPECT_OK(
      index->RemoveRecord(IndexToKey(vectors.size()), DeletionType::kNone));
  EXPECT_FALSE(
      index->RemoveRecord(IndexToKey(vectors.size()), DeletionType::kNone)
          .value());
  for (size_t i = 0; i < vectors.size(); ++i) {
    VMSDK_EXPECT_OK(index->RemoveRecord(IndexToKey(i), DeletionType::kNone));
    EXPECT_FALSE(index->IsTracked(IndexToKey(i)));
  }
  for (size_t i = 0; i < vectors.size(); ++i) {
    VERIFY_ADD(index, vectors, i, ExpectedResults::kSuccess);
  }
}

struct NormalizeStringAttributeTestCase {
  std::string test_name;
  bool success{true};
  std::string attribute_value;
  std::vector<float> expected_norm_values;
};

class NormalizeStringAttributeTest
    : public ValkeySearchTestWithParam<NormalizeStringAttributeTestCase> {
 public:
  const char *attribute_identifier = "attribute_identifier_1";
  data_model::AttributeDataType attribute_data_type =
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH;
};

TEST_P(NormalizeStringAttributeTest, NormalizeStringAttribute) {
  auto &params = GetParam();

  auto index = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                 kInitialCap, kM, kEFConstruction, kEFRuntime),
      attribute_identifier, attribute_data_type, 0);
  auto attribute = vmsdk::MakeUniqueValkeyString(params.attribute_value);
  auto norm_attribute =
      index.value()->NormalizeStringAttribute(std::move(attribute));
  if (!params.success) {
    EXPECT_FALSE(norm_attribute.get());
    return;
  }
  auto norm_attr_str = vmsdk::ToStringView(norm_attribute.get());
  for (size_t i = 0; i < params.expected_norm_values.size(); ++i) {
    float value = *(((float *)norm_attr_str.data()) + i);
    EXPECT_FLOAT_EQ(value, params.expected_norm_values[i]);
  }
}

INSTANTIATE_TEST_SUITE_P(
    NormalizeStringAttributeTests, NormalizeStringAttributeTest,

    testing::ValuesIn<NormalizeStringAttributeTestCase>({
        {
            .test_name = "cardinality_1",
            .attribute_value = "[ 0.1]",
            .expected_norm_values{0.1},
        },
        {
            .test_name = "cardinality_1_1",
            .attribute_value = "[,0.1]",
            .expected_norm_values{0.1},
        },
        {
            .test_name = "cardinality_3_1",
            .attribute_value = "[ 0.1, ,0.2,0.3,]",
            .expected_norm_values{0.1, 0.2, 0.3},
        },
        {
            .test_name = "cardinality_3_fail",
            .success = false,
            .attribute_value = "[ 0.1, ,0.2,a,]",
        },
    }),
    [](const testing::TestParamInfo<NormalizeStringAttributeTestCase> &info) {
      return info.param.test_name;
    });

class VectorIndexParamTest
    : public VectorIndexTest,
      public ::testing::WithParamInterface<data_model::DistanceMetric> {};

TEST_P(VectorIndexParamTest, BasicHNSW) {
  const auto &distance_metric = GetParam();

  auto index = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDimensions, distance_metric, kInitialCap, kM,
                                 kEFConstruction, kEFRuntime),
      attribute_identifier, attribute_data_type, 0);

  TestIndex<VectorHNSW<float>>(index->get(), kDimensions, 100,
                               attribute_identifier, attribute_data_type);
}

INSTANTIATE_TEST_SUITE_P(
    VectorIndexParamTests, VectorIndexParamTest,
    ::testing::Values(data_model::DISTANCE_METRIC_COSINE,
                      data_model::DISTANCE_METRIC_L2),
    [](const ::testing::TestParamInfo<VectorIndexParamTest::ParamType> &info) {
      switch (info.param) {
        case data_model::DISTANCE_METRIC_COSINE:
          return "Cosine";
        case data_model::DISTANCE_METRIC_L2:
          return "L2";
        default:
          return "Unknown";
      }
    });

TEST_P(VectorIndexParamTest, BasicFlat) {
  const auto &distance_metric = GetParam();
  auto index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDimensions, distance_metric, kInitialCap,
                                 kBlockSize),
      attribute_identifier, attribute_data_type, 0);

  TestIndex<VectorFlat<float>>(index->get(), kDimensions, 100,
                               attribute_identifier, attribute_data_type);
}

TEST_F(VectorIndexTest, ResizeHNSW) ABSL_NO_THREAD_SAFETY_ANALYSIS {
  for (auto &distance_metric :
       {data_model::DISTANCE_METRIC_COSINE, data_model::DISTANCE_METRIC_L2}) {
    const int initial_cap = 10;
    auto index = VectorHNSW<float>::Create(
        CreateHNSWVectorIndexProto(kDimensions, distance_metric, initial_cap,
                                   kM, kEFConstruction, kEFRuntime),
        attribute_identifier, attribute_data_type, 0);
    EXPECT_TRUE(ValkeySearch::Instance().SetHNSWBlockSize(1024).ok());
    uint32_t block_size = ValkeySearch::Instance().GetHNSWBlockSize();
    EXPECT_EQ(index.value()->GetCapacity(), initial_cap);
    auto vectors = DeterministicallyGenerateVectors(
        initial_cap + block_size + 100, kDimensions, 10.0);

    for (size_t i = 0; i < vectors.size(); ++i) {
      VERIFY_ADD(index->get(), vectors, i, ExpectedResults::kSuccess);
    }
    EXPECT_EQ(index.value()->GetCapacity(), initial_cap + 2 * block_size);
  }
}

TEST_F(VectorIndexTest, ResizeFlat) ABSL_NO_THREAD_SAFETY_ANALYSIS {
  for (auto &distance_metric :
       {data_model::DISTANCE_METRIC_COSINE, data_model::DISTANCE_METRIC_L2}) {
    const int initial_cap = 10;
    auto index = VectorFlat<float>::Create(
        CreateFlatVectorIndexProto(kDimensions, distance_metric, initial_cap,
                                   kBlockSize),
        attribute_identifier, attribute_data_type, 0);
    auto vectors = DeterministicallyGenerateVectors(
        initial_cap + kBlockSize + 100, kDimensions, 10.0);
    EXPECT_EQ(index.value()->GetCapacity(), initial_cap);
    for (size_t i = 0; i < vectors.size(); ++i) {
      VERIFY_ADD(index->get(), vectors, i, ExpectedResults::kSuccess);
    }
    EXPECT_EQ(index.value()->GetCapacity(), initial_cap + 2 * kBlockSize);
    for (size_t i = 0; i < vectors.size(); ++i) {
      VMSDK_EXPECT_OK(
          index.value()->RemoveRecord(IndexToKey(i), DeletionType::kNone));
      EXPECT_FALSE(index.value()->IsTracked(IndexToKey(i)));
    }
    for (size_t i = 0; i < vectors.size(); ++i) {
      VERIFY_ADD(index->get(), vectors, i, ExpectedResults::kSuccess);
    }
    EXPECT_EQ(index.value()->GetCapacity(), initial_cap + 2 * kBlockSize);
  }
}

TEST_F(VectorIndexTest, VectorFlatCosineNormalizationDistance)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  const int dimensions = 4;
  auto index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(dimensions, data_model::DISTANCE_METRIC_COSINE,
                                 10, 10),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());

  // Non-unit vector [3.0, 0.0, 0.0, 0.0] with magnitude 3.0
  std::vector<float> vec1 = {3.0f, 0.0f, 0.0f, 0.0f};
  std::string vec1_bytes(reinterpret_cast<const char *>(vec1.data()),
                         vec1.size() * sizeof(float));

  auto key1 = IndexToKey(1);
  VMSDK_EXPECT_OK(
      testing_infra::AddVectorRecord(*index.value(), key1, vec1_bytes));

  // Search query [5.0, 0.0, 0.0, 0.0] pointing in exact same direction.
  // Cosine distance should be 0.0 (1 - (3*5)/(3*5) = 0).
  std::vector<float> query = {5.0f, 0.0f, 0.0f, 0.0f};
  std::string query_bytes(reinterpret_cast<const char *>(query.data()),
                          query.size() * sizeof(float));

  auto search_res = index.value()->Search(query_bytes, 1, CancelNever());
  ASSERT_TRUE(search_res.ok());
  ASSERT_EQ(search_res.value().size(), 1);
  EXPECT_NEAR(search_res.value()[0].distance, 0.0f, 1e-5f);
}

// RecomputeDistance across every storage type and every distance metric.
//
// The reply path refreshes a mutated document's distance by handing these
// functions the bytes the document holds now, and the answer has to be the
// one the index itself would give. Each combination reaches a different
// hnswlib space, each of the 2-byte types rounds differently, and COSINE
// additionally folds a normalization into the computation -- so agreement is
// worth checking per combination rather than once.
//
// One template with a named instantiation per storage type, rather than a
// TYPED_TEST suite: gtest registers a typed test's name through typeid of
// each type in the list, and arm64 macOS ships no typeinfo for _Float16, so
// the suite compiled everywhere and then failed to link there. Naming the
// instantiations is also how space_distance_test.cc covers these types.
template <typename T>
class RecomputeDistanceTest : public VectorIndexTest {
 protected:
  static constexpr int kDims = 4;

  // The same numbers in whichever storage type is under test.
  static std::string Bytes(const std::vector<float> &values) {
    std::vector<T> converted;
    converted.reserve(values.size());
    for (float v : values) {
      converted.push_back(static_cast<T>(v));
    }
    return std::string(reinterpret_cast<const char *>(converted.data()),
                       converted.size() * sizeof(T));
  }

  // The 2-byte types carry about three decimal digits, so they are compared
  // the way space_distance_test.cc compares them.
  static float Tolerance() { return sizeof(T) >= 4 ? 1e-5f : 1e-2f; }

  static std::vector<data_model::DistanceMetric> Metrics() {
    return {data_model::DISTANCE_METRIC_L2, data_model::DISTANCE_METRIC_IP,
            data_model::DISTANCE_METRIC_COSINE};
  }

  absl::StatusOr<std::shared_ptr<VectorFlat<T>>> MakeIndex(
      data_model::DistanceMetric metric) {
    return VectorFlat<T>::Create(
        CreateFlatVectorIndexProto(kDims, metric, 10, 10),
        this->attribute_identifier, this->attribute_data_type, 0);
  }

  void AgreesWithTheIndexForTheStoredVector() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (auto metric : Metrics()) {
      auto index = this->MakeIndex(metric);
      ASSERT_TRUE(index.ok()) << metric;
      const std::string stored = Bytes({1.0f, 2.0f, 0.5f, 0.0f});
      const std::string query = Bytes({0.5f, 1.5f, 0.0f, 0.25f});
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index.value(),
                                                     IndexToKey(1), stored));

      auto search = index.value()->Search(query, 1, CancelNever());
      ASSERT_TRUE(search.ok()) << metric;
      ASSERT_EQ(search.value().size(), 1u) << metric;

      auto recomputed = index.value()->RecomputeDistance(stored, query);
      ASSERT_TRUE(recomputed.ok()) << metric;
      EXPECT_NEAR(*recomputed, search.value()[0].distance, Tolerance())
          << "metric " << metric;
    }
  }

  void AnswersForBytesTheIndexHasNeverSeen() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (auto metric : Metrics()) {
      const std::string query = Bytes({1.0f, 0.0f, 0.0f, 0.0f});
      const std::string old_vector = Bytes({1.0f, 0.5f, 0.0f, 0.0f});
      const std::string new_vector = Bytes({8.0f, 3.0f, 0.0f, 0.0f});

      // One index still holding what the search saw, and one holding what the
      // document was rewritten to. The first is asked about the second's bytes,
      // which is exactly the position the reply path is in.
      auto stale = this->MakeIndex(metric);
      auto fresh = this->MakeIndex(metric);
      ASSERT_TRUE(stale.ok() && fresh.ok()) << metric;
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
          *stale.value(), IndexToKey(1), old_vector));
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
          *fresh.value(), IndexToKey(1), new_vector));

      auto stale_search = stale.value()->Search(query, 1, CancelNever());
      auto fresh_search = fresh.value()->Search(query, 1, CancelNever());
      ASSERT_TRUE(stale_search.ok() && fresh_search.ok()) << metric;
      ASSERT_EQ(stale_search.value().size(), 1u) << metric;
      ASSERT_EQ(fresh_search.value().size(), 1u) << metric;
      // Otherwise the agreement below would hold for the wrong reason.
      ASSERT_GT(std::abs(stale_search.value()[0].distance -
                         fresh_search.value()[0].distance),
                Tolerance())
          << "the two vectors are not far enough apart under metric " << metric;

      auto recomputed = stale.value()->RecomputeDistance(new_vector, query);
      ASSERT_TRUE(recomputed.ok()) << metric;
      EXPECT_NEAR(*recomputed, fresh_search.value()[0].distance, Tolerance())
          << "metric " << metric;
    }
  }

  void RecomputedDistancesRankTheSameWayTheIndexDoes()
      ABSL_NO_THREAD_SAFETY_ANALYSIS {
    // The reply path re-sorts on these numbers, so the order they imply has to
    // match the order the index itself produces.
    for (auto metric : Metrics()) {
      auto index = this->MakeIndex(metric);
      ASSERT_TRUE(index.ok()) << metric;
      const std::string query = Bytes({1.0f, 0.0f, 0.0f, 0.0f});
      const std::vector<std::string> vectors = {
          Bytes({1.0f, 0.25f, 0.0f, 0.0f}),
          Bytes({2.0f, 1.0f, 0.0f, 0.0f}),
          Bytes({6.0f, 4.0f, 0.0f, 0.0f}),
      };
      for (size_t i = 0; i < vectors.size(); ++i) {
        VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
            *index.value(), IndexToKey(i + 1), vectors[i]));
      }

      auto search = index.value()->Search(query, vectors.size(), CancelNever());
      ASSERT_TRUE(search.ok()) << metric;
      ASSERT_EQ(search.value().size(), vectors.size()) << metric;
      // Search returns nearest first.
      std::vector<std::string> index_order;
      for (const auto &n : search.value()) {
        index_order.push_back(std::string(n.external_id->Str()));
      }

      std::vector<std::pair<float, std::string>> recomputed;
      for (size_t i = 0; i < vectors.size(); ++i) {
        auto d = index.value()->RecomputeDistance(vectors[i], query);
        ASSERT_TRUE(d.ok()) << metric;
        recomputed.emplace_back(*d, std::string(IndexToKey(i + 1)->Str()));
      }
      std::stable_sort(recomputed.begin(), recomputed.end());
      std::vector<std::string> recomputed_order;
      recomputed_order.reserve(recomputed.size());
      for (const auto &entry : recomputed) {
        recomputed_order.push_back(entry.second);
      }

      EXPECT_EQ(recomputed_order, index_order) << "metric " << metric;
    }
  }

  void CosineSearchMatchesRecomputeExactly() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    // Both paths apply the query's reciprocal magnitude in float to the raw
    // query bytes. Normalizing the query into T first would round it again for
    // the 2-byte types and make the two disagree beyond float precision.
    auto flat = this->MakeIndex(data_model::DISTANCE_METRIC_COSINE);
    auto hnsw = VectorHNSW<T>::Create(
        CreateHNSWVectorIndexProto(kDims, data_model::DISTANCE_METRIC_COSINE,
                                   10, kM, kEFConstruction, kEFRuntime),
        this->attribute_identifier, this->attribute_data_type, 0);
    ASSERT_TRUE(flat.ok() && hnsw.ok());
    const std::string query = Bytes({0.3f, 0.7f, 0.1f, 0.9f});
    const std::vector<std::string> vectors = {
        Bytes({0.9f, 0.2f, 0.4f, 0.6f}),
        Bytes({0.1f, 0.8f, 0.3f, 0.7f}),
        Bytes({0.5f, 0.5f, 0.9f, 0.1f}),
    };
    for (VectorBase *index : {static_cast<VectorBase *>(flat.value().get()),
                              static_cast<VectorBase *>(hnsw.value().get())}) {
      for (size_t i = 0; i < vectors.size(); ++i) {
        VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
            *index, IndexToKey(i + 1), vectors[i]));
      }
    }
    auto check = [&](const absl::StatusOr<std::vector<Neighbor>> &search) {
      ASSERT_TRUE(search.ok());
      ASSERT_EQ(search.value().size(), vectors.size());
      for (const auto &neighbor : search.value()) {
        size_t i = 0;
        while (i < vectors.size() &&
               IndexToKey(i + 1)->Str() != neighbor.external_id->Str()) {
          ++i;
        }
        ASSERT_LT(i, vectors.size());
        auto recomputed = flat.value()->RecomputeDistance(vectors[i], query);
        ASSERT_TRUE(recomputed.ok());
        EXPECT_FLOAT_EQ(*recomputed, neighbor.distance) << "vector " << i;
      }
    };
    check(flat.value()->Search(query, vectors.size(), CancelNever()));
    check(hnsw.value()->Search(query, vectors.size(), CancelNever(), nullptr,
                               std::nullopt));
  }
};

using RecomputeDistanceFp32 = RecomputeDistanceTest<float>;
using RecomputeDistanceFp16 = RecomputeDistanceTest<float16>;
using RecomputeDistanceBf16 = RecomputeDistanceTest<bfloat16>;
using RecomputeDistanceFp64 = RecomputeDistanceTest<double>;

TEST_F(RecomputeDistanceFp32, AgreesWithTheIndexForTheStoredVector) {
  AgreesWithTheIndexForTheStoredVector();
}
TEST_F(RecomputeDistanceFp32, AnswersForBytesTheIndexHasNeverSeen) {
  AnswersForBytesTheIndexHasNeverSeen();
}
TEST_F(RecomputeDistanceFp32, RecomputedDistancesRankTheSameWayTheIndexDoes) {
  RecomputedDistancesRankTheSameWayTheIndexDoes();
}

TEST_F(RecomputeDistanceFp16, AgreesWithTheIndexForTheStoredVector) {
  AgreesWithTheIndexForTheStoredVector();
}
TEST_F(RecomputeDistanceFp16, AnswersForBytesTheIndexHasNeverSeen) {
  AnswersForBytesTheIndexHasNeverSeen();
}
TEST_F(RecomputeDistanceFp16, RecomputedDistancesRankTheSameWayTheIndexDoes) {
  RecomputedDistancesRankTheSameWayTheIndexDoes();
}

TEST_F(RecomputeDistanceBf16, AgreesWithTheIndexForTheStoredVector) {
  AgreesWithTheIndexForTheStoredVector();
}
TEST_F(RecomputeDistanceBf16, AnswersForBytesTheIndexHasNeverSeen) {
  AnswersForBytesTheIndexHasNeverSeen();
}
TEST_F(RecomputeDistanceBf16, RecomputedDistancesRankTheSameWayTheIndexDoes) {
  RecomputedDistancesRankTheSameWayTheIndexDoes();
}
// Counts cancellation polls and never fires.
class CountingToken : public cancel::Base {
 public:
  bool IsCancelled() override {
    ++polls;
    return false;
  }
  void Cancel() override {}
  int polls = 0;
};

TEST_F(RecomputeDistanceFp64, AgreesWithTheIndexForTheStoredVector) {
  AgreesWithTheIndexForTheStoredVector();
}
TEST_F(RecomputeDistanceFp64, AnswersForBytesTheIndexHasNeverSeen) {
  AnswersForBytesTheIndexHasNeverSeen();
}
TEST_F(RecomputeDistanceFp64, RecomputedDistancesRankTheSameWayTheIndexDoes) {
  RecomputedDistancesRankTheSameWayTheIndexDoes();
}

// Range search over every storage type, metric and algorithm. The expected
// neighbors come from scoring each tracked key with IsWithinVectorRange
// against the normalized query, the per-key evaluation the compound VR path
// uses; keys and distances must match it bit for bit. A double-precision brute
// force checks the same results away from the radius boundary. Named
// instantiations rather than a TYPED_TEST, for the reason given at
// RecomputeDistanceTest.
template <typename T>
class SearchRangeTest : public VectorIndexTest {
 protected:
  static constexpr int kDims = 16;
  static constexpr int kVectors = 300;

  static float Tolerance() {
    if (sizeof(T) >= 4) {
      return 1e-4f;
    }
    return std::is_same_v<T, float16> ? 1e-2f : 5e-2f;
  }

  // Portable, seeded values in [-1, 1).
  static std::vector<float> RandomVector(uint64_t &state) {
    std::vector<float> v(kDims);
    for (auto &x : v) {
      state = state * 6364136223846793005ULL + 1442695040888963407ULL;
      x = static_cast<float>(state >> 40) / static_cast<float>(1 << 23) - 1.0f;
    }
    return v;
  }

  // The vector as stored (rounded to T), and its bytes.
  static std::vector<float> Round(const std::vector<float> &v) {
    std::vector<float> out;
    out.reserve(v.size());
    for (float x : v) {
      out.push_back(static_cast<float>(static_cast<T>(x)));
    }
    return out;
  }
  static std::string Bytes(const std::vector<float> &v) {
    std::vector<T> converted;
    converted.reserve(v.size());
    for (float x : v) {
      converted.push_back(static_cast<T>(x));
    }
    return std::string(reinterpret_cast<const char *>(converted.data()),
                       converted.size() * sizeof(T));
  }

  static double BruteDistance(data_model::DistanceMetric metric,
                              const std::vector<float> &q,
                              const std::vector<float> &v) {
    double dot = 0, qq = 0, vv = 0, l2 = 0;
    for (int i = 0; i < kDims; ++i) {
      dot += double(q[i]) * v[i];
      qq += double(q[i]) * q[i];
      vv += double(v[i]) * v[i];
      l2 += (double(q[i]) - v[i]) * (double(q[i]) - v[i]);
    }
    switch (metric) {
      case data_model::DISTANCE_METRIC_L2:
        return l2;
      case data_model::DISTANCE_METRIC_IP:
        return 1.0 - dot;
      default:
        return 1.0 - dot / std::sqrt(qq * vv);
    }
  }

  std::shared_ptr<VectorBase> MakeIndex(bool hnsw,
                                        data_model::DistanceMetric metric,
                                        int ef_runtime = 200) {
    if (hnsw) {
      auto index = VectorHNSW<T>::Create(
          CreateHNSWVectorIndexProto(kDims, metric, kVectors, kM, 200,
                                     ef_runtime),
          this->attribute_identifier, this->attribute_data_type, 0);
      EXPECT_TRUE(index.ok()) << index.status();
      return index.ok() ? *index : nullptr;
    }
    // A small initial capacity so the FLAT store is resized while loading.
    auto index = VectorFlat<T>::Create(
        CreateFlatVectorIndexProto(kDims, metric, kVectors / 4, 50),
        this->attribute_identifier, this->attribute_data_type, 0);
    EXPECT_TRUE(index.ok()) << index.status();
    return index.ok() ? *index : nullptr;
  }

  void EnforcesHardCapAndStopsAfterWitness(bool hnsw)
      ABSL_NO_THREAD_SAFETY_ANALYSIS {
    constexpr int kCap = 5;
    static_assert(kCap + 1 < kVectors);
    auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
    const auto saved_cap = fetch_cap.GetValue();
    absl::Cleanup restore = [&] {
      VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
    };
    std::vector<float> query_vector(kDims, 0.0f);
    query_vector[0] = 1.0f;
    const std::string query = Bytes(query_vector);

    auto run = [&](int count, int cap, bool expected_truncated,
                   int expected_polls) {
      SCOPED_TRACE(absl::StrCat("hnsw ", hnsw, " count ", count, " cap ", cap));
      VMSDK_EXPECT_OK(fetch_cap.SetValue(cap));
      auto index = MakeIndex(hnsw, data_model::DISTANCE_METRIC_COSINE);
      ASSERT_NE(index, nullptr);
      for (int i = 0; i < count; ++i) {
        VMSDK_EXPECT_OK(
            testing_infra::AddVectorRecord(*index, IndexToKey(i), query));
      }
      auto counting = std::make_shared<CountingToken>();
      cancel::Token token = counting;
      auto searched =
          index->SearchRange(query, {.radius = 2.0f, .epsilon = 0.01f}, token);
      ASSERT_TRUE(searched.ok()) << searched.status();
      EXPECT_EQ(searched->neighbors.size(),
                static_cast<size_t>(std::min(count, cap)));
      EXPECT_LE(searched->neighbors.size(), static_cast<size_t>(cap));
      EXPECT_EQ(searched->truncated, expected_truncated);
      EXPECT_EQ(counting->polls, expected_polls);
      // FLAT always scans. HNSW scans for a COSINE radius of 2, and for a cap
      // of 0 before that.
      EXPECT_EQ(searched->fallback, !hnsw ? RangeFallback::kNone
                                    : cap == 0
                                        ? RangeFallback::kCapZero
                                        : RangeFallback::kCosineFullRadius);
    };

    run(/*count=*/kCap, /*cap=*/kCap, /*expected_truncated=*/false,
        /*expected_polls=*/kCap);
    run(/*count=*/kCap + 1, /*cap=*/kCap, /*expected_truncated=*/true,
        /*expected_polls=*/kCap + 1);
    run(/*count=*/1, /*cap=*/0, /*expected_truncated=*/true,
        /*expected_polls=*/1);
    run(/*count=*/kVectors, /*cap=*/kCap, /*expected_truncated=*/true,
        /*expected_polls=*/kCap + 1);
  }

  // Per-key reference: IsWithinVectorRange over the tracked keys.
  static std::map<std::string, float> PerKeyReference(const VectorBase &index,
                                                      absl::string_view query,
                                                      float radius) {
    std::string nq(query);
    if (index.GetNormalize()) {
      auto normalized = NormalizeVector<T>(query);
      nq.assign(normalized.data(), normalized.size());
    }
    std::map<std::string, float> out;
    VMSDK_EXPECT_OK(index.ForEachTrackedKey(
        [&](const InternedStringPtr &key) -> absl::Status {
          auto within = index.IsWithinVectorRange(key, nq, radius);
          EXPECT_TRUE(within.ok()) << within.status();
          if (within.ok() && within->has_value()) {
            out[std::string(key->Str())] = **within;
          }
          return absl::OkStatus();
        }));
    return out;
  }

  static std::map<std::string, float> ToMap(
      const std::vector<Neighbor> &neighbors) {
    std::map<std::string, float> out;
    for (const auto &n : neighbors) {
      EXPECT_TRUE(
          out.emplace(std::string(n.external_id->Str()), n.distance).second)
          << "duplicate " << n.external_id->Str();
    }
    return out;
  }

  void MatchesPerKeyReferenceAndBruteForce(bool hnsw)
      ABSL_NO_THREAD_SAFETY_ANALYSIS {
    auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
    const auto saved_cap = fetch_cap.GetValue();
    absl::Cleanup restore = [&] {
      VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
    };
    VMSDK_EXPECT_OK(fetch_cap.SetValue(kVectors));
    for (auto metric :
         {data_model::DISTANCE_METRIC_L2, data_model::DISTANCE_METRIC_IP,
          data_model::DISTANCE_METRIC_COSINE}) {
      SCOPED_TRACE(absl::StrCat("metric ", static_cast<int>(metric)));
      auto index = MakeIndex(hnsw, metric);
      ASSERT_NE(index, nullptr);
      uint64_t seed = 42;
      std::map<std::string, std::vector<float>> live;
      for (int i = 0; i < kVectors; ++i) {
        auto v = RandomVector(seed);
        VMSDK_EXPECT_OK(
            testing_infra::AddVectorRecord(*index, IndexToKey(i), Bytes(v)));
        live[std::string(IndexToKey(i)->Str())] = Round(v);
      }
      // Deletes move FLAT slots around (and leave HNSW tombstones); updates
      // replace stored records in place.
      for (int i = 0; i < kVectors; i += 7) {
        VMSDK_EXPECT_OK(
            index->RemoveRecord(IndexToKey(i), DeletionType::kRecord));
        live.erase(std::string(IndexToKey(i)->Str()));
      }
      for (int i = 3; i < kVectors; i += 11) {
        if (i % 7 == 0) {
          continue;
        }
        auto v = RandomVector(seed);
        VMSDK_EXPECT_OK(
            testing_infra::ModifyVectorRecord(*index, IndexToKey(i), Bytes(v)));
        live[std::string(IndexToKey(i)->Str())] = Round(v);
      }

      // Random queries, a stored vector (a cosine self-match) and a scaled
      // copy of it (distance 0 under COSINE only after normalization).
      std::vector<std::vector<float>> queries;
      queries.reserve(6);
      for (int i = 0; i < 4; ++i) {
        queries.push_back(RandomVector(seed));
      }
      queries.push_back(live.begin()->second);
      queries.push_back(live.begin()->second);
      for (auto &x : queries.back()) {
        x *= 3.0f;
      }

      for (const auto &raw_query : queries) {
        const std::string query = Bytes(raw_query);
        const auto q = Round(raw_query);
        std::vector<double> sorted;
        sorted.reserve(live.size());
        for (const auto &[_, v] : live) {
          sorted.push_back(BruteDistance(metric, q, v));
        }
        std::sort(sorted.begin(), sorted.end());
        for (float radius :
             {0.0f,
              std::max(0.0f, static_cast<float>(sorted[19] + sorted[20]) / 2),
              static_cast<float>(sorted.back()) + 1.0f}) {
          SCOPED_TRACE(absl::StrCat("radius ", radius));
          auto expected = PerKeyReference(*index, query, radius);
          auto searched = index->SearchRange(
              query, {.radius = radius, .epsilon = 0.01f}, CancelNever());
          ASSERT_TRUE(searched.ok()) << searched.status();
          const auto found = ToMap(searched->neighbors);
          EXPECT_EQ(found, expected);
          const double tol = Tolerance();
          for (const auto &[key, v] : live) {
            const double d = BruteDistance(metric, q, v);
            const double slack = tol * std::max(1.0, std::abs(d));
            auto it = found.find(key);
            if (std::abs(d - radius) > slack) {
              EXPECT_EQ(it != found.end(), d <= radius)
                  << key << " brute distance " << d;
            }
            if (it != found.end()) {
              EXPECT_NEAR(it->second, d, slack) << key;
            }
          }
          for (const auto &[key, _] : found) {
            EXPECT_TRUE(live.contains(key)) << "untracked key " << key;
          }
        }
      }
    }
  }

  void KeepsBeamOutsideTheShell() ABSL_NO_THREAD_SAFETY_ANALYSIS {
    auto created = VectorHNSW<T>::Create(
        CreateHNSWVectorIndexProto(kDims, data_model::DISTANCE_METRIC_L2, 3,
                                   /*m=*/2, 200, /*ef_runtime=*/1),
        this->attribute_identifier, this->attribute_data_type, 0);
    ASSERT_TRUE(created.ok()) << created.status();
    auto &index = **created;
    const std::pair<const char *, std::pair<float, float>> kKeys[] = {
        {"start", {-0.9f, 0.0f}},
        {"bridge", {0.0f, 1.2f}},
        {"target", {0.9f, 0.0f}}};
    for (const auto &[key, xy] : kKeys) {
      std::vector<float> v(kDims, 0.0f);
      v[0] = xy.first;
      v[1] = xy.second;
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
          index, StringInternStore::Intern(key), Bytes(v)));
    }
    const std::string query = Bytes(std::vector<float>(kDims, 0.0f));
    constexpr float kRadius = 1.0f;
    const auto expected = PerKeyReference(index, query, kRadius);
    ASSERT_EQ(expected.size(), 2u);

    auto searched = index.SearchRange(
        query, {.radius = kRadius, .epsilon = 0.0f}, CancelNever());
    ASSERT_TRUE(searched.ok()) << searched.status();
    EXPECT_EQ(ToMap(searched->neighbors), expected);
  }
};

using SearchRangeFp32 = SearchRangeTest<float>;
using SearchRangeFp16 = SearchRangeTest<float16>;
using SearchRangeBf16 = SearchRangeTest<bfloat16>;
using SearchRangeFp64 = SearchRangeTest<double>;

TEST_F(SearchRangeFp32, MatchesPerKeyReferenceAndBruteForce) {
  MatchesPerKeyReferenceAndBruteForce(/*hnsw=*/false);
}
TEST_F(SearchRangeFp16, MatchesPerKeyReferenceAndBruteForce) {
  MatchesPerKeyReferenceAndBruteForce(/*hnsw=*/false);
}
TEST_F(SearchRangeBf16, MatchesPerKeyReferenceAndBruteForce) {
  MatchesPerKeyReferenceAndBruteForce(/*hnsw=*/false);
}
TEST_F(SearchRangeFp64, MatchesPerKeyReferenceAndBruteForce) {
  MatchesPerKeyReferenceAndBruteForce(/*hnsw=*/false);
}

// HNSW range search answers with the same per-key exactness while all expected
// results fit under the configured cap.
TEST_F(SearchRangeFp32, HnswMatchesPerKeyReferenceAndBruteForce) {
  MatchesPerKeyReferenceAndBruteForce(/*hnsw=*/true);
}
TEST_F(SearchRangeFp16, HnswMatchesPerKeyReferenceAndBruteForce) {
  MatchesPerKeyReferenceAndBruteForce(/*hnsw=*/true);
}
TEST_F(SearchRangeBf16, HnswMatchesPerKeyReferenceAndBruteForce) {
  MatchesPerKeyReferenceAndBruteForce(/*hnsw=*/true);
}
TEST_F(SearchRangeFp64, HnswScanMatchesPerKeyReferenceAndBruteForce) {
  MatchesPerKeyReferenceAndBruteForce(/*hnsw=*/true);
}

// Both direct implementations store at most N results, distinguish exactly N
// matches from an N+1 truncation witness, and stop a broad scan at that
// witness. COSINE radius 2 deliberately takes HNSW's exact fallback path.
TEST_F(SearchRangeFp32, FlatEnforcesHardCapAndStopsAfterWitness)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  EnforcesHardCapAndStopsAfterWitness(/*hnsw=*/false);
}

// Keys at distinct distances: `ball` inside the radius, more between the
// radius and the epsilon shell, and the rest beyond the shell. A ball of N
// with a fuller shell is complete, not truncated: only in-radius keys are
// truncation witnesses. A ball of N + 1 keeps N keys at their exact distances.
TEST_F(SearchRangeFp32, HnswWalkEnforcesHardCap)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kCap = 5;
  constexpr int kShell = 40;
  constexpr float kRadius = 1.0f;
  constexpr float kEpsilon = 1.0f;  // Shell at squared distance 2.
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(kCap));
  const std::string query = Bytes(std::vector<float>(kDims, 0.0f));

  for (int ball : {kCap, kCap + 1}) {
    SCOPED_TRACE(absl::StrCat("ball ", ball));
    auto index = MakeIndex(/*hnsw=*/true, data_model::DISTANCE_METRIC_L2,
                           /*ef_runtime=*/10);
    ASSERT_NE(index, nullptr);
    for (int i = 0; i < kVectors; ++i) {
      // Squared distances: ball 0.1 to 0.85, shell 1.02 to 1.8, beyond 2.5,
      // none near the radius or the shell boundary.
      const float squared = i < ball ? 0.1f + 0.15f * i
                            : i < ball + kShell
                                ? 1.02f + 0.02f * (i - ball)
                                : 2.5f + 0.1f * (i - ball - kShell);
      const float angle = 2.39996f * i;
      std::vector<float> v(kDims, 0.0f);
      v[0] = std::sqrt(squared) * std::cos(angle);
      v[1] = std::sqrt(squared) * std::sin(angle);
      VMSDK_EXPECT_OK(
          testing_infra::AddVectorRecord(*index, IndexToKey(i), Bytes(v)));
    }
    const auto reference = PerKeyReference(*index, query, kRadius);
    ASSERT_EQ(reference.size(), static_cast<size_t>(ball));

    auto counting = std::make_shared<CountingToken>();
    cancel::Token token = counting;
    auto searched = index->SearchRange(
        query, {.radius = kRadius, .epsilon = kEpsilon, .ef_runtime = 10},
        token);
    ASSERT_TRUE(searched.ok()) << searched.status();
    EXPECT_EQ(searched->neighbors.size(),
              static_cast<size_t>(std::min(ball, kCap)));
    EXPECT_EQ(searched->truncated, ball > kCap);
    for (const auto &[key, distance] : ToMap(searched->neighbors)) {
      auto it = reference.find(key);
      ASSERT_NE(it, reference.end()) << key << " is outside the radius";
      EXPECT_EQ(distance, it->second) << key;
    }
    if (ball > kCap) {
      EXPECT_LT(counting->polls, kCap + 1)
          << "the normal walk entered the bounded exact fallback";
    }
    // The witness ends the walk; without one, a shell holding N or more keys
    // sends the search to the exact scan.
    EXPECT_EQ(searched->fallback,
              ball > kCap ? RangeFallback::kNone : RangeFallback::kShellFilled);
  }
}

TEST_F(SearchRangeFp32, HnswExactFallbackEnforcesHardCapAndStopsAfterWitness)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  EnforcesHardCapAndStopsAfterWitness(/*hnsw=*/true);
}

// A fetch that fills within radius * (1 + epsilon) is answered by an exhaustive
// scan even when its retained result is outside the result radius. With M 2,
// the graph is the path start - bridge - target and start is the entry point.
// Squared distances from the query: start 1.44, in the shell of radius 1.43 and
// the default epsilon; bridge 1.53, beyond it; target 0.36, in the ball. A cap
// of 1 fills with start, so the fallback returns the one exact match without
// reporting truncation.
TEST_F(SearchRangeFp32, HnswExactFallbackAtCapIsNotTruncated)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto created = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDims, data_model::DISTANCE_METRIC_L2, 3,
                                 /*m=*/2, 200, /*ef_runtime=*/1),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(created.ok()) << created.status();
  auto &index = **created;
  const std::pair<const char *, std::pair<float, float>> kKeys[] = {
      {"start", {-0.9f, 0.0f}},
      {"bridge", {0.0f, 1.2f}},
      {"target", {0.9f, 0.0f}}};
  for (const auto &[key, xy] : kKeys) {
    std::vector<float> v(kDims, 0.0f);
    v[0] = xy.first;
    v[1] = xy.second;
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
        index, StringInternStore::Intern(key), Bytes(v)));
  }
  std::vector<float> q(kDims, 0.0f);
  q[0] = 0.3f;
  const std::string query = Bytes(q);
  constexpr float kRadius = 1.43f;
  constexpr float kEpsilon = 0.01f;
  const auto expected = PerKeyReference(index, query, kRadius);
  ASSERT_EQ(expected.size(), 1u);
  ASSERT_TRUE(expected.contains("target"));

  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(1));
  auto counting = std::make_shared<CountingToken>();
  cancel::Token token = counting;
  auto searched = index.SearchRange(
      query, {.radius = kRadius, .epsilon = kEpsilon, .ef_runtime = 10}, token);
  ASSERT_TRUE(searched.ok()) << searched.status();
  EXPECT_EQ(ToMap(searched->neighbors), expected);
  EXPECT_FALSE(searched->truncated);
  EXPECT_GT(counting->polls, std::size(kKeys))
      << "the full HNSW fetch did not run its bounded exact fallback";
  EXPECT_EQ(searched->fallback, indexes::RangeFallback::kShellFilled);
}

TEST_F(SearchRangeFp32, RejectsMalformedRangeInputs) {
  auto hnsw = MakeIndex(/*hnsw=*/true, data_model::DISTANCE_METRIC_L2);
  auto flat = MakeIndex(/*hnsw=*/false, data_model::DISTANCE_METRIC_L2);
  ASSERT_NE(hnsw, nullptr);
  ASSERT_NE(flat, nullptr);
  const std::string query = Bytes(std::vector<float>(kDims, 0.0f));
  constexpr float kNaN = std::bit_cast<float>(uint32_t{0x7fc00000});
  constexpr float kNegativeInf = std::bit_cast<float>(uint32_t{0xff800000});
  constexpr float kPositiveInf = std::bit_cast<float>(uint32_t{0x7f800000});

  for (indexes::VectorBase *index :
       {static_cast<indexes::VectorBase *>(hnsw.get()),
        static_cast<indexes::VectorBase *>(flat.get())}) {
    for (const std::string &bad_query :
         {query.substr(1), query + std::string(1, '\0')}) {
      auto result = index->SearchRange(
          bad_query, {.radius = 1.0f, .epsilon = 0.01f}, CancelNever());
      EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument)
          << "query size " << bad_query.size();
    }
    for (float radius : {kNaN, -1.0f, kNegativeInf}) {
      auto result = index->SearchRange(
          query, {.radius = radius, .epsilon = 0.01f}, CancelNever());
      EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument)
          << "radius bits " << std::bit_cast<uint32_t>(radius);
    }
    // FLAT ignores epsilon, but both validate it: HNSW checks it in the shell
    // arithmetic, and a negative one would narrow the shell inside the ball.
    constexpr float kNegativeNaN = std::bit_cast<float>(uint32_t{0xffc00000});
    for (float epsilon :
         {kNaN, kNegativeNaN, -1.0f, kNegativeInf, kPositiveInf}) {
      auto result = index->SearchRange(
          query, {.radius = 1.0f, .epsilon = epsilon}, CancelNever());
      EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument)
          << "epsilon bits " << std::bit_cast<uint32_t>(epsilon);
    }
    constexpr float kNegativeZero = std::bit_cast<float>(uint32_t{0x80000000});
    for (float epsilon :
         {kNegativeZero, 0.0f, std::numeric_limits<float>::max()}) {
      auto result = index->SearchRange(
          query, {.radius = 1.0f, .epsilon = epsilon}, CancelNever());
      EXPECT_TRUE(result.ok())
          << "epsilon bits " << std::bit_cast<uint32_t>(epsilon) << ": "
          << result.status();
    }
    auto normalized_radius = index->ValidateRangeSearchInputs(
        query, {.radius = kPositiveInf, .epsilon = 0.01f});
    ASSERT_TRUE(normalized_radius.ok()) << normalized_radius.status();
    EXPECT_EQ(*normalized_radius, std::numeric_limits<double>::max());
    auto result = index->SearchRange(
        query, {.radius = kPositiveInf, .epsilon = 0.01f}, CancelNever());
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_TRUE(result->neighbors.empty());
  }
}

TEST_F(SearchRangeFp32, HnswCosineNonFiniteDistanceIsNotATruncationWitness)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  // With a cap of 2 the walk goes on past the first in-radius key, so a
  // non-finite distance counted as in range would make the second finite key
  // an N+1 witness and report a truncated result.
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(2));

  auto flat = MakeIndex(/*hnsw=*/false, data_model::DISTANCE_METRIC_COSINE);
  auto hnsw = MakeIndex(/*hnsw=*/true, data_model::DISTANCE_METRIC_COSINE);
  ASSERT_NE(flat, nullptr);
  ASSERT_NE(hnsw, nullptr);

  // An infinite component overflows the dot product with any query that is
  // non-zero in that dimension, so this record is at a NaN or -inf distance
  // whatever its reciprocal magnitude comes out as. FLT_MAX is not enough: the
  // squared magnitude overflows, its reciprocal then depends on -ffast-math
  // and the optimisation level, and against the normalized range query the
  // distance can be finite. Three records are few enough that inserting the
  // infinite component does not hit the greedy-descent hang described at the
  // DISABLED test below.
  std::vector<float> overflow(kDims, 0.0f);
  overflow[0] = std::bit_cast<float>(uint32_t{0x7f800000});
  std::vector<float> finite(kDims, 0.0f);
  finite[1] = 1.0f;
  std::vector<float> second(kDims, 0.0f);
  second[1] = 1.0f;
  second[2] = 0.5f;
  const auto overflow_key = StringInternStore::Intern("overflow");
  const auto finite_key = StringInternStore::Intern("finite");
  const auto second_key = StringInternStore::Intern("second");
  for (auto *index : {flat.get(), hnsw.get()}) {
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*index, overflow_key, Bytes(overflow)));
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*index, finite_key, Bytes(finite)));
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*index, second_key, Bytes(second)));
  }

  std::vector<float> query_vector(kDims, 0.0f);
  query_vector[0] = 1.0f;
  query_vector[1] = 1.0f;
  const std::string query = Bytes(query_vector);
  auto raw_overflow = hnsw->RecomputeDistance(Bytes(overflow), query);
  ASSERT_TRUE(raw_overflow.ok()) << raw_overflow.status();
  EXPECT_TRUE(scoring::IsNaN(*raw_overflow) || scoring::IsInf(*raw_overflow));
  for (const auto *vector : {&finite, &second}) {
    auto raw_finite = hnsw->RecomputeDistance(Bytes(*vector), query);
    ASSERT_TRUE(raw_finite.ok()) << raw_finite.status();
    EXPECT_FALSE(scoring::IsNaN(*raw_finite));
    EXPECT_FALSE(scoring::IsInf(*raw_finite));
    EXPECT_LE(*raw_finite, 1.5);
  }

  auto expected = flat->SearchRange(query, {.radius = 1.5f, .epsilon = 0.01f},
                                    CancelNever());
  ASSERT_TRUE(expected.ok()) << expected.status();
  ASSERT_EQ(expected->neighbors.size(), 2u);
  EXPECT_FALSE(expected->truncated);

  auto actual = hnsw->SearchRange(query, {.radius = 1.5f, .epsilon = 0.01f},
                                  CancelNever());
  ASSERT_TRUE(actual.ok()) << actual.status();
  EXPECT_EQ(ToMap(actual->neighbors), ToMap(expected->neighbors));
  EXPECT_FALSE(actual->truncated);
}

// The shell calculation remains finite when either multiplication would
// overflow float: FLT_MAX with the default query epsilon, and FLT_MAX for both
// radius and epsilon. RangeStopCondition checks the finite-shell invariant.
TEST_F(SearchRangeFp32, HnswRangeShellStaysFiniteAtFloatLimits) {
  auto index = MakeIndex(/*hnsw=*/true, data_model::DISTANCE_METRIC_L2);
  ASSERT_NE(index, nullptr);
  uint64_t seed = 17;
  for (int i = 0; i < kVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index, IndexToKey(i),
                                                   Bytes(RandomVector(seed))));
  }
  const std::string query = Bytes(RandomVector(seed));
  constexpr float kMaxFloat = std::numeric_limits<float>::max();
  const auto expected = PerKeyReference(*index, query, kMaxFloat);
  ASSERT_EQ(expected.size(), static_cast<size_t>(kVectors));
  for (float epsilon : {0.01f, kMaxFloat}) {
    SCOPED_TRACE(absl::StrCat("epsilon ", epsilon));
    auto searched = index->SearchRange(
        query, {.radius = kMaxFloat, .epsilon = epsilon}, CancelNever());
    ASSERT_TRUE(searched.ok()) << searched.status();
    EXPECT_EQ(ToMap(searched->neighbors), expected);
  }
}

// A key with an infinite component, at +inf from every query, can be the node
// the level-0 walk starts from; the walk must still reach the finite keys. The
// key takes every insertion position, so that some layouts start the walk on
// it: the filter records the first label it is asked about, the start node.
TEST_F(SearchRangeFp32, HnswRangeWalksPastInfiniteEntryPoint) {
  constexpr auto kNone = std::numeric_limits<hnswlib::labeltype>::max();
  struct FirstLabel : hnswlib::BaseFilterFunctor {
    explicit FirstLabel(hnswlib::labeltype &first) : first(first) {}
    bool operator()(hnswlib::labeltype id) override {
      if (first == kNone) {
        first = id;
      }
      return true;
    }
    hnswlib::labeltype &first;
  };
  std::vector<float> infinite(kDims, 0.0f);
  infinite[0] = scoring::PositiveInf();
  // Squared L2 between vectors in [-1, 1)^kDims is below 4 * kDims.
  constexpr float kRadius = 4.0f * kDims;
  int walks_from_infinite_key = 0;
  for (int count : {3, 5, 8, 12, 20}) {
    for (int infinite_at = 0; infinite_at < count; ++infinite_at) {
      SCOPED_TRACE(absl::StrCat("keys ", count, " infinite at ", infinite_at));
      auto index = MakeIndex(/*hnsw=*/true, data_model::DISTANCE_METRIC_L2,
                             /*ef_runtime=*/10);
      ASSERT_NE(index, nullptr);
      uint64_t seed = 23;
      for (int i = 0; i < count; ++i) {
        VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
            *index, IndexToKey(i),
            Bytes(i == infinite_at ? infinite : RandomVector(seed))));
      }
      const std::string query = Bytes(RandomVector(seed));
      const auto expected = PerKeyReference(*index, query, kRadius);
      ASSERT_EQ(expected.size(), static_cast<size_t>(count - 1));
      hnswlib::labeltype start = kNone;
      FirstLabel first_label(start);
      auto searched = index->SearchRange(
          query, {.radius = kRadius, .epsilon = 0.01f, .filter = &first_label},
          CancelNever());
      ASSERT_TRUE(searched.ok()) << searched.status();
      EXPECT_EQ(ToMap(searched->neighbors), expected);
      // A fresh index labels keys in insertion order.
      if (start == static_cast<hnswlib::labeltype>(infinite_at)) {
        ++walks_from_infinite_key;
      }
    }
  }
  EXPECT_GT(walks_from_infinite_key, 0);
}

// A finite-vector graph can still produce a NaN traversal distance: with an
// infinite IP query, its dot product with a zero component is NaN. Here M 2
// makes the graph the path start - bridge - target. The bridge is at NaN, but
// target is at -inf and therefore in range. Rejecting bridge from the candidate
// queue must record the NaN and trigger the exhaustive scan, or target is lost.
// Keeping every stored vector finite avoids the separate NaN-ingestion hazard.
TEST_F(SearchRangeFp32, HnswFallsBackWhenNanCandidateBlocksGraphPath)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto created = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDims, data_model::DISTANCE_METRIC_IP, 3,
                                 /*m=*/2, 200, /*ef_runtime=*/1),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(created.ok()) << created.status();
  auto &index = **created;
  const std::pair<const char *, std::pair<float, float>> kKeys[] = {
      {"start", {-0.9f, 0.0f}},
      {"bridge", {0.0f, 1.2f}},
      {"target", {0.9f, 0.0f}}};
  for (const auto &[key, xy] : kKeys) {
    std::vector<float> v(kDims, 0.0f);
    v[0] = xy.first;
    v[1] = xy.second;
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
        index, StringInternStore::Intern(key), Bytes(v)));
  }
  std::vector<float> q(kDims, 0.0f);
  q[0] = scoring::PositiveInf();
  const std::string query = Bytes(q);
  constexpr float kRadius = 0.0f;
  const auto expected = PerKeyReference(index, query, kRadius);
  ASSERT_EQ(expected.size(), 1u);
  ASSERT_TRUE(expected.contains("target"));

  auto searched = index.SearchRange(
      query, {.radius = kRadius, .epsilon = 0.01f}, CancelNever());
  ASSERT_TRUE(searched.ok()) << searched.status();
  EXPECT_EQ(ToMap(searched->neighbors), expected);
  EXPECT_FALSE(searched->truncated);
  EXPECT_EQ(searched->fallback, indexes::RangeFallback::kNonFiniteDistance);
}

// With allow-replace-deleted a new key takes a deleted key's hnswlib slot under
// a fresh label, so slot ids and labels diverge; the range traversal must
// report labels. Each new key is the only one near its own vector.
TEST_F(SearchRangeFp32, HnswFindsKeysInReplacedSlots)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto &replace_deleted = options::GetHNSWAllowReplaceDeletedMutable();
  const bool saved_replace_deleted = replace_deleted.GetValue();
  SetDebugMode(true);
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(replace_deleted.SetValue(saved_replace_deleted));
    SetDebugMode(false);
  };
  VMSDK_EXPECT_OK(replace_deleted.SetValue(true));
  for (auto metric :
       {data_model::DISTANCE_METRIC_L2, data_model::DISTANCE_METRIC_COSINE}) {
    SCOPED_TRACE(absl::StrCat("metric ", static_cast<int>(metric)));
    auto index = MakeIndex(/*hnsw=*/true, metric);
    ASSERT_NE(index, nullptr);
    uint64_t seed = 5;
    for (int i = 0; i < kVectors; ++i) {
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
          *index, IndexToKey(i), Bytes(RandomVector(seed))));
    }
    for (int i = 0; i < kVectors; i += 3) {
      VMSDK_EXPECT_OK(
          index->RemoveRecord(IndexToKey(i), DeletionType::kRecord));
    }
    for (int i = kVectors; i < kVectors + kVectors / 3; ++i) {
      SCOPED_TRACE(absl::StrCat("key ", i));
      const std::string vector = Bytes(RandomVector(seed));
      VMSDK_EXPECT_OK(
          testing_infra::AddVectorRecord(*index, IndexToKey(i), vector));
      auto searched = index->SearchRange(
          vector, {.radius = 1e-3f, .epsilon = 0.01f}, CancelNever());
      ASSERT_TRUE(searched.ok()) << searched.status();
      EXPECT_EQ(ToMap(searched->neighbors),
                PerKeyReference(*index, vector, 1e-3f));
    }
  }
}

// The range traversal returns the keys an exact FLAT scan returns, across
// metrics, after deletes, updates and inserts into reused slots.
TEST_F(SearchRangeFp32, HnswMatchesFlatAfterChurn)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto &replace_deleted = options::GetHNSWAllowReplaceDeletedMutable();
  const bool saved_replace_deleted = replace_deleted.GetValue();
  SetDebugMode(true);
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(replace_deleted.SetValue(saved_replace_deleted));
    SetDebugMode(false);
  };
  VMSDK_EXPECT_OK(replace_deleted.SetValue(true));
  auto keys = [](const std::vector<Neighbor> &neighbors) {
    std::set<std::string> out;
    for (const auto &n : neighbors) {
      out.insert(std::string(n.external_id->Str()));
    }
    return out;
  };
  for (auto metric :
       {data_model::DISTANCE_METRIC_L2, data_model::DISTANCE_METRIC_IP,
        data_model::DISTANCE_METRIC_COSINE}) {
    SCOPED_TRACE(absl::StrCat("metric ", static_cast<int>(metric)));
    auto hnsw = MakeIndex(/*hnsw=*/true, metric);
    auto flat = MakeIndex(/*hnsw=*/false, metric);
    ASSERT_NE(hnsw, nullptr);
    ASSERT_NE(flat, nullptr);
    uint64_t seed = 13;
    auto add = [&](int i) {
      const std::string v = Bytes(RandomVector(seed));
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*hnsw, IndexToKey(i), v));
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*flat, IndexToKey(i), v));
    };
    for (int i = 0; i < kVectors; ++i) {
      add(i);
    }
    for (int i = 0; i < kVectors; i += 3) {
      for (auto *index : {hnsw.get(), flat.get()}) {
        VMSDK_EXPECT_OK(
            index->RemoveRecord(IndexToKey(i), DeletionType::kRecord));
      }
    }
    for (int i = 1; i < kVectors; i += 11) {
      if (i % 3 == 0) {
        continue;
      }
      const std::string v = Bytes(RandomVector(seed));
      for (auto *index : {hnsw.get(), flat.get()}) {
        VMSDK_EXPECT_OK(
            testing_infra::ModifyVectorRecord(*index, IndexToKey(i), v));
      }
    }
    for (int i = kVectors; i < kVectors + kVectors / 3; ++i) {
      add(i);
    }
    for (int q = 0; q < 4; ++q) {
      const std::string query = Bytes(RandomVector(seed));
      std::vector<float> distances;
      for (const auto &[_, distance] :
           PerKeyReference(*flat, query, std::numeric_limits<float>::max())) {
        distances.push_back(distance);
      }
      std::sort(distances.begin(), distances.end());
      for (int k : {20, 100}) {
        const float radius =
            std::max(0.0f, (distances[k - 1] + distances[k]) / 2);
        SCOPED_TRACE(absl::StrCat("query ", q, " radius ", radius));
        auto from_hnsw = hnsw->SearchRange(
            query, {.radius = radius, .epsilon = 0.01f}, CancelNever());
        auto from_flat = flat->SearchRange(
            query, {.radius = radius, .epsilon = 0.01f}, CancelNever());
        ASSERT_TRUE(from_hnsw.ok()) << from_hnsw.status();
        ASSERT_TRUE(from_flat.ok()) << from_flat.status();
        EXPECT_EQ(keys(from_hnsw->neighbors), keys(from_flat->neighbors));
      }
    }
  }
}

// Like a KNN search with the index's ef_runtime, the range traversal homes in
// on the query before the radius can stop it, so it finds the KNN neighbors
// within the radius as a KNN search would, also when the radius holds fewer
// keys than ef_runtime.
TEST_F(SearchRangeFp32, HnswRangeReturnsKnnNeighborsWithinRadius)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  for (auto metric :
       {data_model::DISTANCE_METRIC_L2, data_model::DISTANCE_METRIC_COSINE}) {
    SCOPED_TRACE(absl::StrCat("metric ", static_cast<int>(metric)));
    auto index = MakeIndex(/*hnsw=*/true, metric, kEFRuntime);
    ASSERT_NE(index, nullptr);
    uint64_t seed = 21;
    for (int i = 0; i < kVectors; ++i) {
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
          *index, IndexToKey(i), Bytes(RandomVector(seed))));
    }
    for (int q = 0; q < 20; ++q) {
      const std::string query = Bytes(RandomVector(seed));
      for (int k : {1, 5}) {
        SCOPED_TRACE(absl::StrCat("query ", q, " k ", k));
        auto knn = index->Search(query, k + 1, CancelNever());
        ASSERT_TRUE(knn.ok()) << knn.status();
        ASSERT_EQ(knn->size(), static_cast<size_t>(k + 1));
        std::sort(knn->begin(), knn->end(),
                  [](const Neighbor &a, const Neighbor &b) {
                    return a.distance < b.distance;
                  });
        const float radius = ((*knn)[k - 1].distance + (*knn)[k].distance) / 2;
        for (float epsilon : {0.0f, 0.01f}) {
          auto searched = index->SearchRange(
              query, {.radius = radius, .epsilon = epsilon}, CancelNever());
          ASSERT_TRUE(searched.ok()) << searched.status();
          const auto found = ToMap(searched->neighbors);
          for (int i = 0; i < k; ++i) {
            EXPECT_TRUE(
                found.contains(std::string((*knn)[i].external_id->Str())))
                << (*knn)[i].external_id->Str() << " epsilon " << epsilon;
          }
        }
      }
    }
  }
}

// L2 range distances and radii are both squared, so the traversal shell is
// radius * (1 + epsilon) as for the other metrics. Here every key in range
// sits at squared distance 0.49 from the query, and the rest are far away.
TEST_F(SearchRangeFp32, HnswL2RangeReachesKeysPastSquaredRadius)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto index =
      MakeIndex(/*hnsw=*/true, data_model::DISTANCE_METRIC_L2, kEFRuntime);
  ASSERT_NE(index, nullptr);
  uint64_t seed = 3;
  const std::vector<float> q = RandomVector(seed);
  for (int i = 0; i < kVectors; ++i) {
    auto v = RandomVector(seed);
    if (i % 3 == 0) {
      double norm = 0;
      for (float x : v) {
        norm += double(x) * x;
      }
      const float scale = 0.7f / static_cast<float>(std::sqrt(norm));
      for (int d = 0; d < kDims; ++d) {
        v[d] = q[d] + v[d] * scale;
      }
    }
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*index, IndexToKey(i), Bytes(v)));
  }
  const std::string query = Bytes(q);
  const auto expected = PerKeyReference(*index, query, 0.5f);
  ASSERT_EQ(expected.size(), static_cast<size_t>(kVectors / 3));
  for (float epsilon : {0.0f, 0.01f}) {
    SCOPED_TRACE(absl::StrCat("epsilon ", epsilon));
    auto searched = index->SearchRange(
        query, {.radius = 0.5f, .epsilon = epsilon}, CancelNever());
    ASSERT_TRUE(searched.ok()) << searched.status();
    EXPECT_EQ(ToMap(searched->neighbors), expected);
  }
}

// The range walk reaches keys in range through nodes in the shell between
// radius and radius * (1 + epsilon). With M 2, the graph is the path start -
// bridge-1 - bridge-2 - target and start is the entry point. Both bridges have
// equal squared distance 1.53 from the query against radius 1. With ef_runtime
// 1, the first bridge fills the outside-shell beam and the second cannot
// improve it, so target is reached only when epsilon 0.6 puts both bridges in
// the shell.
TEST_F(SearchRangeFp32, HnswRangeReachesKeysThroughTheEpsilonShell)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto created = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDims, data_model::DISTANCE_METRIC_L2, 4,
                                 /*m=*/2, 200, /*ef_runtime=*/1),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(created.ok()) << created.status();
  auto &index = **created;
  // Squared distances from the query, the origin: start and target 0.81,
  // both bridges 1.53; radius 1.
  const std::pair<const char *, std::pair<float, float>> kKeys[] = {
      {"start", {-0.9f, 0.0f}},
      {"bridge-1", {-0.3f, 1.2f}},
      {"bridge-2", {0.3f, 1.2f}},
      {"target", {0.9f, 0.0f}}};
  for (const auto &[key, xy] : kKeys) {
    std::vector<float> v(kDims, 0.0f);
    v[0] = xy.first;
    v[1] = xy.second;
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
        index, StringInternStore::Intern(key), Bytes(v)));
  }
  const std::string query = Bytes(std::vector<float>(kDims, 0.0f));
  constexpr float kRadius = 1.0f;
  const auto expected = PerKeyReference(index, query, kRadius);
  ASSERT_EQ(expected.size(), 2u);

  auto wide = index.SearchRange(query, {.radius = kRadius, .epsilon = 0.6f},
                                CancelNever());
  ASSERT_TRUE(wide.ok()) << wide.status();
  EXPECT_EQ(ToMap(wide->neighbors), expected);
  // Without the shell, the walk returns only the key it enters at.
  auto narrow = index.SearchRange(query, {.radius = kRadius, .epsilon = 0.0f},
                                  CancelNever());
  ASSERT_TRUE(narrow.ok()) << narrow.status();
  EXPECT_EQ(narrow->neighbors.size(), 1u)
      << "with epsilon 0 the walk reached both keys: either the beam does not "
         "stop it, or its entry point is bridge rather than start (the level "
         "generator draws differently), which reaches both at any epsilon";
}

// The outside-shell ef beam remains active while the shell is flooded. With M
// 2, this graph is the path start - bridge - target. Start and target are in
// the radius, while bridge is outside even an epsilon-zero shell. At ef 1 the
// beam must admit and expand that one outside node to reach target.
TEST_F(SearchRangeFp32, HnswRangeKeepsBeamOutsideTheShell) {
  KeepsBeamOutsideTheShell();
}
TEST_F(SearchRangeFp16, HnswRangeKeepsBeamOutsideTheShell) {
  KeepsBeamOutsideTheShell();
}
TEST_F(SearchRangeBf16, HnswRangeKeepsBeamOutsideTheShell) {
  KeepsBeamOutsideTheShell();
}

// A full HNSW fetch that holds a NaN or infinite distance also takes the
// exhaustive scan, so a small cap cuts off no key in range and HNSW returns the
// keys FLAT returns. Keys at a NaN or +inf distance are left out of the
// comparison: whether they are in range is up to the distance rule, not to the
// fetch.
// DISABLED: inserting a NaN/Inf-component vector can hang forever in
// HierarchicalNSW::addPoint's greedy descent (hnswalg.h `while (changed)`):
// `d < curdist` isn't reliable under this build's -ffast-math, and
// curdist/currObj were observed oscillating instead of converging (confirmed
// live via gdb). Real bug, reachable via plain HSET. Not fixed here; re-enable
// once the insert path handles non-finite vectors.
TEST_F(SearchRangeFp32,
       DISABLED_HnswMatchesFlatWithNonFiniteDistancesPastTheFetchCap)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto from_bits = [](uint32_t bits) {
    float f;
    std::memcpy(&f, &bits, sizeof(f));
    return f;
  };
  constexpr uint32_t kInfBits = 0x7f800000u;
  const float kNaN = from_bits(0x7fc00000u);
  const float kInf = from_bits(kInfBits);
  const float kNegInf = from_bits(0xff800000u);
  auto compared_keys = [](const std::vector<Neighbor> &neighbors) {
    std::set<std::string> keys;
    for (const auto &n : neighbors) {
      constexpr uint64_t kDoubleInfBits = 0x7ff0000000000000ULL;
      uint64_t bits;
      std::memcpy(&bits, &n.distance, sizeof(bits));
      if (!scoring::IsNaN(n.distance) && bits != kDoubleInfBits) {
        keys.insert(std::string(n.external_id->Str()));
      }
    }
    return keys;
  };
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  using Docs = std::vector<std::pair<std::string, std::vector<float>>>;
  // Each query with its radii.
  using Queries =
      std::vector<std::pair<std::vector<float>, std::vector<float>>>;
  auto compare = [&](data_model::DistanceMetric metric, const Docs &docs,
                     const Queries &queries, const std::vector<int> &caps) {
    SCOPED_TRACE(absl::StrCat("metric ", static_cast<int>(metric)));
    auto hnsw = MakeIndex(/*hnsw=*/true, metric);
    auto flat = MakeIndex(/*hnsw=*/false, metric);
    ASSERT_NE(hnsw, nullptr);
    ASSERT_NE(flat, nullptr);
    for (const auto &[key, v] : docs) {
      for (auto *index : {hnsw.get(), flat.get()}) {
        VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
            *index, StringInternStore::Intern(key), Bytes(v)));
      }
    }
    for (int cap : caps) {
      VMSDK_EXPECT_OK(fetch_cap.SetValue(cap));
      for (size_t i = 0; i < queries.size(); ++i) {
        const std::string query = Bytes(queries[i].first);
        for (float radius : queries[i].second) {
          SCOPED_TRACE(
              absl::StrCat("cap ", cap, " query ", i, " radius ", radius));
          auto from_hnsw = hnsw->SearchRange(
              query, {.radius = radius, .epsilon = 0.01f}, CancelNever());
          auto from_flat = flat->SearchRange(
              query, {.radius = radius, .epsilon = 0.01f}, CancelNever());
          ASSERT_TRUE(from_hnsw.ok()) << from_hnsw.status();
          ASSERT_TRUE(from_flat.ok()) << from_flat.status();
          EXPECT_EQ(compared_keys(from_hnsw->neighbors),
                    compared_keys(from_flat->neighbors));
        }
      }
    }
  };

  // With the query (1, 0, ...), a and b are at distance 0 and 1 (2 for L2),
  // p is at -inf on IP, and every other distance is non-finite. With
  // (inf, 0, ...), the IP distance of a and p is -inf, of m +inf, and of b
  // and n NaN.
  auto vec = [](float x, float y) {
    std::vector<float> v(kDims, 0.0f);
    v[0] = x;
    v[1] = y;
    return v;
  };
  const Docs few = {{"a", vec(1, 0)},
                    {"b", vec(0, 1)},
                    {"n", vec(kNaN, 0)},
                    {"p", vec(kInf, 0)},
                    {"m", vec(kNegInf, 0)}};
  const std::vector<float> radii = {0.5f, 3.0f,
                                    std::numeric_limits<float>::max()};
  const std::vector<int> few_caps = {1, 2, 3,
                                     4, 5, static_cast<int>(saved_cap)};
  compare(data_model::DISTANCE_METRIC_L2, few, {{vec(1, 0), radii}}, few_caps);
  compare(data_model::DISTANCE_METRIC_IP, few,
          {{vec(1, 0), radii}, {vec(kInf, 0), radii}}, few_caps);
  compare(data_model::DISTANCE_METRIC_COSINE, few, {{vec(1, 0), radii}},
          few_caps);

  // Random vectors, with every 10th one given a NaN, +inf or -inf component,
  // so that non-finite candidates sit anywhere in a full fetch. The radii put
  // about 10 and 100 finite vectors in range. Deterministic for a given
  // toolchain: which candidates a full fetch holds depends on hnswlib's NaN
  // ordering.
  const float kNonFinite[] = {kNaN, kInf, kNegInf};
  for (auto metric :
       {data_model::DISTANCE_METRIC_L2, data_model::DISTANCE_METRIC_IP,
        data_model::DISTANCE_METRIC_COSINE}) {
    uint64_t seed = 11;
    Docs docs;
    std::vector<std::vector<float>> finite;
    for (int i = 0; i < kVectors; ++i) {
      auto v = RandomVector(seed);
      if (i % 10 == 0) {
        v[i % kDims] = kNonFinite[i / 10 % 3];
      } else {
        finite.push_back(v);
      }
      docs.emplace_back(std::string(IndexToKey(i)->Str()), v);
    }
    Queries queries;
    for (int i = 0; i < 4; ++i) {
      auto q = RandomVector(seed);
      std::vector<double> sorted;
      sorted.reserve(finite.size());
      for (const auto &v : finite) {
        sorted.push_back(BruteDistance(metric, q, v));
      }
      std::sort(sorted.begin(), sorted.end());
      queries.emplace_back(
          q, std::vector<float>{
                 std::max(0.0f, static_cast<float>(sorted[9] + sorted[10]) / 2),
                 std::max(0.0f,
                          static_cast<float>(sorted[99] + sorted[100]) / 2)});
    }
    compare(metric, docs, queries, {5, 20, 50});
  }
}

// A token that reports cancelled once it has been polled `polls` times.
class CancelAfter : public cancel::Base {
 public:
  explicit CancelAfter(int polls) : polls_(polls) {}
  bool IsCancelled() override { return polls_-- <= 0; }
  void Cancel() override { polls_ = 0; }

 private:
  int polls_;
};

// Parks the scan at its first poll until released.
class ParkingToken : public cancel::Base {
 public:
  bool IsCancelled() override {
    if (!parked.HasBeenNotified()) {
      parked.Notify();
      release.WaitForNotification();
    }
    return false;
  }
  void Cancel() override {}
  absl::Notification parked;
  absl::Notification release;
};

// A cancelled range search stops early and returns what it found so far, not
// an error: nothing when the token is already cancelled, everything when it
// never fires, and a partial result in between. HNSW's exact COSINE fallback
// behaves the same.
TEST_F(VectorIndexTest, SearchRangeStopsWhenCancelled)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kDim = 4;
  constexpr int kCount = 200;
  auto flat = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDim, data_model::DISTANCE_METRIC_L2, kCount,
                                 kBlockSize),
      attribute_identifier, attribute_data_type, 0);
  auto hnsw = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDim, data_model::DISTANCE_METRIC_COSINE,
                                 kCount, kM, kEFConstruction, kEFRuntime),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(flat.ok() && hnsw.ok());
  std::vector<float> zero(kDim, 0.0f);
  zero[0] = 1.0f;
  for (int i = 0; i < kCount; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**flat, IndexToKey(i),
                                                   VectorToStr(zero)));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**hnsw, IndexToKey(i),
                                                   VectorToStr(zero)));
  }
  const absl::string_view query = VectorToStr(zero);
  auto check = [&](size_t size, int polls) {
    if (polls == 0 || polls == kCount) {
      EXPECT_EQ(size, static_cast<size_t>(polls));
    } else {
      EXPECT_GT(size, 0u);
      EXPECT_LT(size, static_cast<size_t>(kCount));
    }
  };
  for (int polls : {0, 1, 50, kCount}) {
    SCOPED_TRACE(absl::StrCat("polls ", polls));
    cancel::Token token = std::make_shared<CancelAfter>(polls);
    auto res =
        (*flat)->SearchRange(query, {.radius = 1.0f, .epsilon = 0.01f}, token);
    ASSERT_TRUE(res.ok()) << res.status();
    check(res->neighbors.size(), polls);
    EXPECT_FALSE(res->truncated);
  }

  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(kCount));
  // COSINE radius 2 takes the exact fallback, which polls once per tracked key.
  for (int polls : {0, 1, 50, kCount}) {
    SCOPED_TRACE(absl::StrCat("scan polls ", polls));
    cancel::Token token = std::make_shared<CancelAfter>(polls);
    auto res =
        (*hnsw)->SearchRange(query, {.radius = 2.0f, .epsilon = 0.01f}, token);
    ASSERT_TRUE(res.ok()) << res.status();
    check(res->neighbors.size(), polls);
    EXPECT_FALSE(res->truncated);
  }
}

// The HNSW range traversal polls the token as it expands nodes, so a query
// past its deadline stops walking the graph. Every key is in range here, so
// each one is expanded, and each expansion is one poll.
TEST_F(SearchRangeFp32, HnswRangeTraversalPollsCancellation)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto index = MakeIndex(/*hnsw=*/true, data_model::DISTANCE_METRIC_L2);
  ASSERT_NE(index, nullptr);
  uint64_t seed = 9;
  for (int i = 0; i < kVectors; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index, IndexToKey(i),
                                                   Bytes(RandomVector(seed))));
  }
  const std::string query = Bytes(RandomVector(seed));
  auto counting = std::make_shared<CountingToken>();
  cancel::Token token = counting;
  auto searched =
      index->SearchRange(query, {.radius = 1000.0f, .epsilon = 0.01f}, token);
  ASSERT_TRUE(searched.ok()) << searched.status();
  ASSERT_EQ(searched->neighbors.size(), static_cast<size_t>(kVectors));
  EXPECT_GE(counting->polls, kVectors);

  // Cancelled after two expansions, the walk returns the keys it has reached.
  cancel::Token early = std::make_shared<CancelAfter>(2);
  auto stopped =
      index->SearchRange(query, {.radius = 1000.0f, .epsilon = 0.01f}, early);
  ASSERT_TRUE(stopped.ok()) << stopped.status();
  EXPECT_GT(stopped->neighbors.size(), 0u);
  EXPECT_LT(stopped->neighbors.size(), static_cast<size_t>(kVectors));
}

// The range walk stops once neither the radius nor the ef_runtime beam admits
// a node: a query whose ball holds one key expands about as many nodes as a
// KNN search with that ef_runtime, not the whole graph. The walk polls once per
// expanded node (plus once when it stops), so a whole-graph walk polls more
// than kVectors times.
TEST_F(SearchRangeFp32, HnswRangeTraversalStaysBounded)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kEf = 20;
  static_assert(4 * kEf < kVectors);
  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  VMSDK_EXPECT_OK(fetch_cap.SetValue(kEf));
  auto index = MakeIndex(/*hnsw=*/true, data_model::DISTANCE_METRIC_L2, kEf);
  ASSERT_NE(index, nullptr);
  uint64_t seed = 9;
  std::vector<std::string> stored;
  for (int i = 0; i < kVectors; ++i) {
    stored.push_back(Bytes(RandomVector(seed)));
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*index, IndexToKey(i), stored.back()));
  }
  for (int i = 0; i < kVectors; i += 30) {
    SCOPED_TRACE(absl::StrCat("query ", i));
    auto counting = std::make_shared<CountingToken>();
    cancel::Token token = counting;
    auto searched = index->SearchRange(
        stored[i], {.radius = 1e-3f, .epsilon = 0.01f}, token);
    ASSERT_TRUE(searched.ok()) << searched.status();
    EXPECT_EQ(searched->neighbors.size(), 1u);
    EXPECT_LT(counting->polls, 4 * kEf);
  }
}

// A FLAT range search in progress must not block another range search on the
// same index, nor the tracked-key readers the main thread uses (IsTracked,
// GetTrackedKeyCount). Searches already exclude index mutations through the
// index schema's time-sliced mutex, so the scan takes no index lock.
TEST_F(VectorIndexTest, FlatRangeSearchDoesNotBlockOtherReaders)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kDim = 4;
  constexpr int kCount = 50;
  auto index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDim, data_model::DISTANCE_METRIC_L2, kCount,
                                 kBlockSize),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());
  const std::vector<float> zero(kDim, 0.0f);
  for (int i = 0; i < kCount; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**index, IndexToKey(i),
                                                   VectorToStr(zero)));
  }
  const absl::string_view query = VectorToStr(zero);

  auto parking = std::make_shared<ParkingToken>();
  std::thread parked_scan([&]() {
    cancel::Token token = parking;
    auto res =
        (*index)->SearchRange(query, {.radius = 1.0f, .epsilon = 0.01f}, token);
    ASSERT_TRUE(res.ok()) << res.status();
    EXPECT_EQ(res->neighbors.size(), static_cast<size_t>(kCount));
  });
  parking->parked.WaitForNotification();

  absl::Notification done;
  std::thread other_reader([&]() {
    cancel::Token token = std::make_shared<CancelAfter>(kCount + 1);
    auto res =
        (*index)->SearchRange(query, {.radius = 1.0f, .epsilon = 0.01f}, token);
    ASSERT_TRUE(res.ok()) << res.status();
    EXPECT_EQ(res->neighbors.size(), static_cast<size_t>(kCount));
    EXPECT_TRUE((*index)->IsTracked(IndexToKey(0)));
    EXPECT_EQ((*index)->GetTrackedKeyCount(), static_cast<size_t>(kCount));
    done.Notify();
  });
  EXPECT_TRUE(done.WaitForNotificationWithTimeout(absl::Seconds(10)))
      << "blocked behind the parked range search";
  parking->release.Notify();
  parked_scan.join();
  other_reader.join();
}

TEST_F(RecomputeDistanceFp32, CosineSearchMatchesRecomputeExactly) {
  CosineSearchMatchesRecomputeExactly();
}
TEST_F(RecomputeDistanceFp16, CosineSearchMatchesRecomputeExactly) {
  CosineSearchMatchesRecomputeExactly();
}
TEST_F(RecomputeDistanceBf16, CosineSearchMatchesRecomputeExactly) {
  CosineSearchMatchesRecomputeExactly();
}
TEST_F(RecomputeDistanceFp64, CosineSearchMatchesRecomputeExactly) {
  CosineSearchMatchesRecomputeExactly();
}

// RecomputeDistance answers the question the search answers, but from bytes
// handed to it rather than from the index. FT.HYBRID uses it to refresh a
// neighbor whose document was rewritten after the search scored it.
TEST_F(VectorIndexTest, RecomputeDistanceMatchesTheSearchForTheStoredVector)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  const int dimensions = 4;
  auto index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(dimensions, data_model::DISTANCE_METRIC_L2, 10,
                                 10),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());

  auto bytes = [](std::vector<float> v) {
    return std::string(reinterpret_cast<const char *>(v.data()),
                       v.size() * sizeof(float));
  };
  const std::string stored = bytes({1.0f, 0.0f, 0.0f, 0.0f});
  const std::string query = bytes({0.0f, 0.0f, 0.0f, 0.0f});
  VMSDK_EXPECT_OK(
      testing_infra::AddVectorRecord(*index.value(), IndexToKey(1), stored));

  auto search_res = index.value()->Search(query, 1, CancelNever());
  ASSERT_TRUE(search_res.ok());
  ASSERT_EQ(search_res.value().size(), 1);

  auto same = index.value()->RecomputeDistance(stored, query);
  ASSERT_TRUE(same.ok());
  EXPECT_NEAR(*same, search_res.value()[0].distance, 1e-5f);

  // A different vector gives a different answer without the index having heard
  // about the change: L2 to [9,0,0,0] is 81.
  auto moved =
      index.value()->RecomputeDistance(bytes({9.0f, 0.0f, 0.0f, 0.0f}), query);
  ASSERT_TRUE(moved.ok());
  EXPECT_NEAR(*moved, 81.0f, 1e-4f);

  // A record of the wrong width is rejected rather than read past its end.
  EXPECT_FALSE(index.value()->RecomputeDistance(bytes({1.0f}), query).ok());
}

// With COSINE the magnitudes of both sides matter, so the normalization has to
// be applied to the passed-in bytes the same way the search applies it to the
// stored record.
TEST_F(VectorIndexTest, RecomputeDistanceNormalizesForCosine)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  const int dimensions = 4;
  auto index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(dimensions, data_model::DISTANCE_METRIC_COSINE,
                                 10, 10),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());

  auto bytes = [](std::vector<float> v) {
    return std::string(reinterpret_cast<const char *>(v.data()),
                       v.size() * sizeof(float));
  };
  const std::string query = bytes({5.0f, 0.0f, 0.0f, 0.0f});

  // Same direction, different magnitude: cosine distance 0.
  auto aligned =
      index.value()->RecomputeDistance(bytes({3.0f, 0.0f, 0.0f, 0.0f}), query);
  ASSERT_TRUE(aligned.ok());
  EXPECT_NEAR(*aligned, 0.0f, 1e-5f);

  // Orthogonal: cosine distance 1.
  auto orthogonal =
      index.value()->RecomputeDistance(bytes({0.0f, 2.0f, 0.0f, 0.0f}), query);
  ASSERT_TRUE(orthogonal.ok());
  EXPECT_NEAR(*orthogonal, 1.0f, 1e-5f);
}

float CalcRecall(VectorFlat<float> *flat_index, VectorHNSW<float> *hnsw_index,
                 uint64_t k, int dimensions, std::optional<size_t> ef_runtime) {
  auto search_vectors = DeterministicallyGenerateVectors(50, dimensions, 1.5);
  int cnt = 0;
  for (const auto &search_vector : search_vectors) {
    absl::string_view vector = VectorToStr(search_vector);
    auto res_hnsw =
        hnsw_index->Search(vector, k, CancelNever(), nullptr, ef_runtime);
    auto res_flat = flat_index->Search(vector, k, CancelNever());
    for (auto &label : *res_hnsw) {
      for (auto &real_label : *res_flat) {
        if (label.external_id == real_label.external_id) {
          ++cnt;
          break;
        }
      }
    }
  }
  return ((float)(cnt)) / ((float)(k * search_vectors.size()));
}
// Note this test is expected to fail if run with `config=release`. This has to
// do with the usage of the optimization flag `-ffast-math`
TEST_F(VectorIndexTest, EfRuntimeRecall) {
  for (auto &distance_metric : {data_model::DISTANCE_METRIC_L2}) {
    // Use a large cap to make sure chunked array is properly exercised
    const int initial_cap = 31000;
    auto index_hnsw = VectorHNSW<float>::Create(
        CreateHNSWVectorIndexProto(kDimensions, distance_metric, initial_cap,
                                   kM, kEFConstruction, kEFRuntime),
        attribute_identifier, attribute_data_type, 0);
    auto vectors = DeterministicallyGenerateVectors(1000, kDimensions, 2.2);
    for (size_t i = 0; i < vectors.size(); ++i) {
      VERIFY_ADD(index_hnsw->get(), vectors, i, ExpectedResults::kSuccess);
    }
    auto index_flat = VectorFlat<float>::Create(
        CreateFlatVectorIndexProto(kDimensions, distance_metric, initial_cap,
                                   kBlockSize),
        attribute_identifier, attribute_data_type, 0);
    for (size_t i = 0; i < vectors.size(); ++i) {
      VERIFY_ADD(index_flat->get(), vectors, i, ExpectedResults::kSuccess);
    }
    uint64_t k = 10;
    auto no_ef_runtime_recall = CalcRecall(index_flat->get(), index_hnsw->get(),
                                           k, kDimensions, std::nullopt);
    auto default_ef_runtime_recall = CalcRecall(
        index_flat->get(), index_hnsw->get(), k, kDimensions, kEFRuntime);
    auto ef_runtime_recall = CalcRecall(index_flat->get(), index_hnsw->get(), k,
                                        kDimensions, kEFRuntime * 8);
    EXPECT_GE(ef_runtime_recall, 0.96f);
    EXPECT_EQ(default_ef_runtime_recall, no_ef_runtime_recall);
  }
}

TEST_F(VectorIndexTest, SaveAndLoadHnsw) {
  for (auto &distance_metric :
       {data_model::DISTANCE_METRIC_COSINE, data_model::DISTANCE_METRIC_L2}) {
    const int initial_cap = 1000;
    const uint64_t k = 10;
    FakeSafeRDB rdb;
    auto vectors = DeterministicallyGenerateVectors(1000, kDimensions, 2.2);
    // Load the vectors into a Flat index. This will be used for computing the
    // recall later
    auto index_flat = VectorFlat<float>::Create(
        CreateFlatVectorIndexProto(kDimensions, distance_metric, initial_cap,
                                   kBlockSize),
        attribute_identifier, attribute_data_type, 0);
    VMSDK_EXPECT_OK(index_flat);
    for (size_t i = 0; i < vectors.size(); ++i) {
      VERIFY_ADD(index_flat->get(), vectors, i, ExpectedResults::kSuccess);
    }

    data_model::VectorIndex hnsw_proto =
        CreateHNSWVectorIndexProto(kDimensions, distance_metric, initial_cap,
                                   kM, kEFConstruction, kEFRuntime);
    // Create and save empty HNSW index
    {
      auto index_hnsw = VectorHNSW<float>::Create(
          hnsw_proto, "attribute_identifier_2", attribute_data_type, 0);
      VMSDK_EXPECT_OK(index_hnsw);
      if (distance_metric == data_model::DISTANCE_METRIC_COSINE) {
        EXPECT_TRUE((*index_hnsw)->GetNormalize());
      }
      VMSDK_EXPECT_OK((*index_hnsw)->SaveIndex(RDBChunkOutputStream(&rdb)));
      VMSDK_EXPECT_OK(
          (*index_hnsw)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
      hnsw_proto = (*index_hnsw)->ToProto()->vector_index();
    }
    ValkeyModuleString *records[vectors.size()];
    for (size_t i = 0; i < vectors.size(); ++i) {
      records[i] = new ValkeyModuleString{
          std::string((char *)&vectors[i][0], kDimensions * sizeof(float))};
    }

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
    // Load the HNSW index, populate data, validate recall, save again
    {
      auto loaded_index_hnsw = VectorHNSW<float>::LoadFromRDB(
          &fake_ctx_, &hash_attribute_data_type_, hnsw_proto,
          "attribute_identifier_3", SupplementalContentChunkIter(&rdb), 0);
      VMSDK_EXPECT_OK(loaded_index_hnsw);
      VMSDK_EXPECT_OK(
          (*loaded_index_hnsw)
              ->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                SupplementalContentChunkIter(&rdb)));
      for (size_t i = 0; i < vectors.size(); ++i) {
        VERIFY_ADD(loaded_index_hnsw->get(), vectors, i,
                   ExpectedResults::kSuccess);
      }
      auto default_ef_runtime_recall =
          CalcRecall(index_flat->get(), loaded_index_hnsw->get(), k,
                     kDimensions, kEFRuntime);
      EXPECT_GE(default_ef_runtime_recall, 0.96f);
      VMSDK_EXPECT_OK(
          (*loaded_index_hnsw)->SaveIndex(RDBChunkOutputStream(&rdb)));
      VMSDK_EXPECT_OK(
          (*loaded_index_hnsw)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
      hnsw_proto = (*loaded_index_hnsw)->ToProto()->vector_index();
    }

    // Load the HNSW index, run search queries and validate recall
    {
      auto loaded_index_hnsw = VectorHNSW<float>::LoadFromRDB(
          &fake_ctx_, &hash_attribute_data_type_, hnsw_proto,
          "attribute_identifier_4", SupplementalContentChunkIter(&rdb), 0);
      VMSDK_EXPECT_OK(loaded_index_hnsw);
      VMSDK_EXPECT_OK(
          (*loaded_index_hnsw)
              ->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                SupplementalContentChunkIter(&rdb)));
      auto default_ef_runtime_recall =
          CalcRecall(index_flat->get(), loaded_index_hnsw->get(), k,
                     kDimensions, kEFRuntime);
      EXPECT_GE(default_ef_runtime_recall, 0.96f);
    }
    for (size_t i = 0; i < vectors.size(); ++i) {
      delete records[i];
    }
  }
}

// Verify allow-replace-deleted replaces deleted HNSW elements
TEST_F(VectorIndexTest, AllowReplaceDeletedNoLabelReuse)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  SetDebugMode(true);
  VMSDK_EXPECT_OK(options::GetHNSWAllowReplaceDeletedMutable().SetValue(true));
  EXPECT_TRUE(options::GetHNSWAllowReplaceDeleted().GetValue());
  auto attribute_identifier = "attr_id";
  auto index = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDimensions, data_model::DISTANCE_METRIC_L2,
                                 kInitialCap, kM, kEFConstruction, kEFRuntime),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);
  auto vectors = DeterministicallyGenerateVectors(10, kDimensions, 10.0);
  for (size_t i = 0; i < vectors.size(); ++i) {
    VERIFY_ADD(index->get(), vectors, i, ExpectedResults::kSuccess);
  }
  VectorBase *base = index->get();
  EXPECT_EQ(base->GetMaxLoadedLabel(), 9u);
  VMSDK_EXPECT_OK((*index)->RemoveRecord(IndexToKey(8), DeletionType::kNone));
  VMSDK_EXPECT_OK((*index)->RemoveRecord(IndexToKey(9), DeletionType::kNone));
  EXPECT_EQ(base->GetMaxLoadedLabel(), 9u);
  EXPECT_EQ(base->GetLabelCount(), 10u);
  EXPECT_EQ(base->GetTrackedKeyCount(), 8u);
  auto new_vectors = DeterministicallyGenerateVectors(5, kDimensions, 20.0);
  for (size_t i = 0; i < new_vectors.size(); ++i) {
    auto key = StringInternStore::Intern(absl::StrCat("new_", i, "_key"));
    absl::string_view vec_str = VectorToStr(new_vectors[i]);
    auto res = testing_infra::AddVectorRecord(**index, key, vec_str);
    VMSDK_EXPECT_OK(res) << "AddRecord failed for new vector " << i;
    EXPECT_EQ(res.value(), indexes::RecordResult::kAdded);
  }
  EXPECT_EQ(base->GetTrackedKeyCount(), 13u);
  // Verifies we reused tombstoned hnsw nodes
  EXPECT_EQ(base->GetLabelCount(), 13u);
  absl::string_view query = VectorToStr(new_vectors[0]);
  auto search_result = (*index)->Search(query, 13, CancelNever());
  VMSDK_EXPECT_OK(search_result);
  EXPECT_EQ(search_result->size(), 13u);
  VMSDK_EXPECT_OK(options::GetHNSWAllowReplaceDeletedMutable().SetValue(false));
  SetDebugMode(false);
}

TEST_F(VectorIndexTest, SaveAndLoadFlat) {
  for (auto &distance_metric :
       {data_model::DISTANCE_METRIC_COSINE, data_model::DISTANCE_METRIC_L2}) {
    std::cout << "distance_metric: " << distance_metric << "\n";
    const int initial_cap = 1000;
    const uint64_t k = 10;
    FakeSafeRDB rdb;
    auto vectors = DeterministicallyGenerateVectors(1000, kDimensions, 2.2);
    auto search_vectors =
        DeterministicallyGenerateVectors(50, kDimensions, 1.5);
    std::vector<std::vector<Neighbor>> expected_results;

    data_model::VectorIndex flat_proto = CreateFlatVectorIndexProto(
        kDimensions, distance_metric, initial_cap, kBlockSize);
    // Create and save empty Flat index
    {
      auto index = VectorFlat<float>::Create(flat_proto, attribute_identifier,
                                             attribute_data_type, 0);
      if (distance_metric == data_model::DISTANCE_METRIC_COSINE) {
        EXPECT_TRUE(index.value()->GetNormalize());
      }
      VMSDK_EXPECT_OK(index.value()->SaveIndex(RDBChunkOutputStream(&rdb)));
      VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
      flat_proto = (*index)->ToProto()->vector_index();
    }
    ValkeyModuleString *records[vectors.size()];
    for (size_t i = 0; i < vectors.size(); ++i) {
      records[i] = new ValkeyModuleString{
          std::string((char *)&vectors[i][0], kDimensions * sizeof(float))};
    }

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
    // Load the index, populate data, perform search, save the index again
    {
      auto index_pr = VectorFlat<float>::LoadFromRDB(
          &fake_ctx_, &hash_attribute_data_type_, flat_proto,
          "attribute_identifier_2", SupplementalContentChunkIter(&rdb), 0);
      VMSDK_EXPECT_OK(index_pr);
      auto index = std::move(index_pr.value());
      VMSDK_EXPECT_OK(
          index->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
      for (size_t i = 0; i < vectors.size(); ++i) {
        VERIFY_ADD(index.get(), vectors, i, ExpectedResults::kSuccess);
      }
      for (const auto &search_vector : search_vectors) {
        absl::string_view vector = VectorToStr(search_vector);
        auto res = index->Search(vector, k, CancelNever());
        expected_results.push_back(std::move(*res));
      }
      VMSDK_EXPECT_OK(index->SaveIndex(RDBChunkOutputStream(&rdb)));
      VMSDK_EXPECT_OK(index->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
      flat_proto = index->ToProto()->vector_index();
    }

    // Load the index, run search queries and validate that the search results
    // match the previous results
    {
      ValkeyModuleString *records[vectors.size()];
      for (size_t i = 0; i < vectors.size(); ++i) {
        records[i] = new ValkeyModuleString{
            std::string((char *)&vectors[i][0], kDimensions * sizeof(float))};
      }

      EXPECT_CALL(*kMockValkeyModule,
                  OpenKey(testing::_, testing::_, testing::_))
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

      auto index_pr = VectorFlat<float>::LoadFromRDB(
          &fake_ctx_, &hash_attribute_data_type_, flat_proto,
          "attribute_identifier_3", SupplementalContentChunkIter(&rdb), 0);
      VMSDK_EXPECT_OK(index_pr);
      auto index = std::move(index_pr.value());
      VMSDK_EXPECT_OK(
          index->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
      for (size_t i = 0; i < search_vectors.size(); ++i) {
        absl::string_view vector = VectorToStr(search_vectors[i]);
        auto res = index->Search(vector, k, CancelNever());
        auto act = ToVectorNeighborTest(*res);
        auto exp = ToVectorNeighborTest(expected_results[i]);
        ExpectNeighborsNear(act, exp);
      }

      // Re-insert the vectors
      for (size_t i = 0; i < vectors.size(); ++i) {
        VERIFY_MODIFY(index.get(), vectors[i], i, ExpectedResults::kMissing,
                      true);
      }
      for (size_t i = 0; i < vectors.size(); ++i) {
        delete records[i];
      }
    }
    for (size_t i = 0; i < vectors.size(); ++i) {
      delete records[i];
    }
  }
}

// A key added after an RDB load must get a label that no loaded key holds.
// A reused label makes the new vector overwrite the loaded key's slot, and
// deleting the new key then removes the slot the loaded key still maps to.
TEST_F(VectorIndexTest, SaveAndLoadFlatNewKeyGetsUnusedLabel) {
  for (auto &distance_metric :
       {data_model::DISTANCE_METRIC_COSINE, data_model::DISTANCE_METRIC_L2}) {
    constexpr size_t kLoaded = 10;
    FakeSafeRDB rdb;
    // Scaled basis vectors: every vector's nearest neighbor is itself, under
    // both metrics. The last one belongs to the key added after the load.
    std::vector<std::vector<float>> vectors(kLoaded + 1,
                                            std::vector<float>(kDimensions));
    for (size_t i = 0; i < vectors.size(); ++i) {
      vectors[i][i] = static_cast<float>(i + 1);
    }
    data_model::VectorIndex flat_proto = CreateFlatVectorIndexProto(
        kDimensions, distance_metric, kInitialCap, kBlockSize);
    {
      auto index = VectorFlat<float>::Create(flat_proto, attribute_identifier,
                                             attribute_data_type, 0);
      VMSDK_EXPECT_OK(index);
      for (size_t i = 0; i < kLoaded; ++i) {
        VERIFY_ADD(index->get(), vectors, i, ExpectedResults::kSuccess);
      }
      VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
      VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
      flat_proto = (*index)->ToProto()->vector_index();
    }
    ValkeyModuleString *records[kLoaded];
    for (size_t i = 0; i < kLoaded; ++i) {
      records[i] = new ValkeyModuleString{
          std::string((char *)&vectors[i][0], kDimensions * sizeof(float))};
    }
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
    auto index_pr = VectorFlat<float>::LoadFromRDB(
        &fake_ctx_, &hash_attribute_data_type_, flat_proto,
        "attribute_identifier_2", SupplementalContentChunkIter(&rdb), 0);
    VMSDK_EXPECT_OK(index_pr);
    auto index = std::move(index_pr.value());
    VMSDK_EXPECT_OK(index->LoadTrackedKeys(&fake_ctx_,
                                           &hash_attribute_data_type_,
                                           SupplementalContentChunkIter(&rdb)));
    VectorBase *base = index.get();
    EXPECT_EQ(base->GetMaxLoadedLabel(), kLoaded - 1);

    auto keys_of = [](const std::vector<Neighbor> &neighbors) {
      std::vector<std::string> keys;
      keys.reserve(neighbors.size());
      for (const auto &neighbor : neighbors) {
        keys.emplace_back(neighbor.external_id->Str());
      }
      return keys;
    };
    constexpr float kSelfRadius = 0.5f;
    auto expect_self_matches = [&](size_t num_keys) {
      for (size_t i = 0; i < num_keys; ++i) {
        const std::vector<std::string> self = {
            std::string(IndexToKey(i)->Str())};
        absl::string_view query = VectorToStr(vectors[i]);
        auto knn = index->Search(query, 1, CancelNever());
        ASSERT_TRUE(knn.ok()) << knn.status();
        EXPECT_EQ(keys_of(*knn), self) << "KNN, vector " << i;
        auto range = index->SearchRange(
            query, {.radius = kSelfRadius, .epsilon = 0.01f}, CancelNever());
        ASSERT_TRUE(range.ok()) << range.status();
        EXPECT_EQ(keys_of(range->neighbors), self)
            << "SearchRange, vector " << i;
      }
    };
    VERIFY_ADD(index.get(), vectors, kLoaded, ExpectedResults::kSuccess);
    expect_self_matches(kLoaded + 1);
    // With a shared label the delete below also drops a loaded key's slot,
    // and the searches after it dereference that missing slot.
    ASSERT_FALSE(HasFailure());
    VMSDK_EXPECT_OK(
        index->RemoveRecord(IndexToKey(kLoaded), DeletionType::kNone));
    EXPECT_EQ(index->GetTrackedKeyCount(), kLoaded);
    expect_self_matches(kLoaded);
    for (auto *record : records) {
      delete record;
    }
  }
}

// The keyspace can disagree with a key the RDB's index section tracks: the key
// expired before the load, or a delete or update was still queued when the RDB
// was saved. LoadTrackedKeys must keep the vector from the index content, so
// searches stay safe and the graph edges still match the stored vector until
// post-load reconciliation removes or re-indexes the key. With key labels, the
// index makes that decision while loading each node instead of in
// LoadTrackedKeys.
TEST_F(VectorIndexTest, LoadTrackedKeysWithoutKeyspaceVector) {
  constexpr size_t kLoaded = 10;
  constexpr size_t kMissingKey = 1;
  constexpr size_t kInvalidVector = 2;
  constexpr size_t kChangedVector = 3;
  struct Mode {
    bool hnsw;
    bool key_labels;
  };
  for (auto &distance_metric :
       {data_model::DISTANCE_METRIC_COSINE, data_model::DISTANCE_METRIC_L2}) {
    for (auto [hnsw, key_labels] : {Mode{false, false}, Mode{false, true},
                                    Mode{true, false}, Mode{true, true}}) {
      SCOPED_TRACE(testing::Message()
                   << "distance_metric: " << distance_metric
                   << ", hnsw: " << hnsw << ", key_labels: " << key_labels);
      // Each run reuses the same keys; start with no shared vectors.
      VectorRegistry::Instance().OnFlushDB(nullptr);
      FakeSafeRDB rdb;
      FakeSafeRDB labels_rdb;
      // Scaled basis vectors: every vector's nearest neighbor is itself, under
      // both metrics.
      std::vector<std::vector<float>> vectors(kLoaded,
                                              std::vector<float>(kDimensions));
      for (size_t i = 0; i < vectors.size(); ++i) {
        vectors[i][i] = static_cast<float>(i + 1);
      }
      data_model::VectorIndex proto =
          hnsw ? CreateHNSWVectorIndexProto(kDimensions, distance_metric,
                                            kInitialCap, kM, kEFConstruction,
                                            kEFRuntime)
               : CreateFlatVectorIndexProto(kDimensions, distance_metric,
                                            kInitialCap, kBlockSize);
      {
        absl::StatusOr<std::shared_ptr<VectorBase>> index;
        if (hnsw) {
          index = VectorHNSW<float>::Create(proto, attribute_identifier,
                                            attribute_data_type, 0);
        } else {
          index = VectorFlat<float>::Create(proto, attribute_identifier,
                                            attribute_data_type, 0);
        }
        VMSDK_EXPECT_OK(index);
        for (size_t i = 0; i < kLoaded; ++i) {
          VERIFY_ADD(index->get(), vectors, i, ExpectedResults::kSuccess);
        }
        VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
        VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
        VMSDK_EXPECT_OK(
            (*index)->SaveTrackedKeys(RDBChunkOutputStream(&labels_rdb)));
        proto = (*index)->ToProto()->vector_index();
      }
      // An update queued at save time: the opposite direction, so the key is
      // no longer its saved vector's nearest neighbor under either metric.
      std::vector<float> changed_vector(kDimensions);
      changed_vector[kChangedVector] = -vectors[kChangedVector][kChangedVector];
      ValkeyModuleString *records[kLoaded];
      for (size_t i = 0; i < kLoaded; ++i) {
        const auto &keyspace_vector =
            i == kChangedVector ? changed_vector : vectors[i];
        records[i] = new ValkeyModuleString{
            i == kInvalidVector ? std::string("bad")
                                : std::string((char *)&keyspace_vector[0],
                                              kDimensions * sizeof(float))};
      }
      EXPECT_CALL(*kMockValkeyModule,
                  OpenKey(testing::_, testing::_, testing::_))
          .WillRepeatedly([](ValkeyModuleCtx *ctx, ValkeyModuleString *key,
                             int flags) -> ValkeyModuleKey * {
            if (key->data == IndexToKey(kMissingKey)->Str()) {
              return nullptr;
            }
            return TestValkeyModule_OpenKeyDefaultImpl(ctx, key, flags);
          });
      size_t keyspace_reads = 0;
      EXPECT_CALL(*kMockValkeyModule,
                  HashGet(testing::_, VALKEYMODULE_HASH_CFIELDS, testing::_,
                          testing::An<ValkeyModuleString **>(),
                          testing::TypedEq<void *>(nullptr)))
          .WillRepeatedly([&records, &keyspace_reads](
                              ValkeyModuleKey *key, int, const char *,
                              ValkeyModuleString **value_out, void *) {
            ++keyspace_reads;
            auto key_str = absl::string_view(key->key);
            CHECK(absl::ConsumeSuffix(&key_str, "_key"));
            int index;
            CHECK(absl::SimpleAtoi(key_str, &index));
            *value_out = records[index];
            ValkeyModule_RetainString(nullptr, records[index]);
            return VALKEYMODULE_OK;
          });
      absl::StatusOr<TrackedKeys> labels;
      if (key_labels) {
        labels = VectorBase::LoadKeyLabels(
            SupplementalContentChunkIter(&labels_rdb));
        VMSDK_EXPECT_OK(labels);
      }
      std::shared_ptr<VectorBase> index;
      if (hnsw) {
        auto loaded = VectorHNSW<float>::LoadFromRDB(
            &fake_ctx_, &hash_attribute_data_type_, proto,
            "attribute_identifier_2", SupplementalContentChunkIter(&rdb), 0,
            key_labels ? &*labels : nullptr);
        VMSDK_EXPECT_OK(loaded);
        index = std::move(loaded.value());
      } else {
        auto loaded = VectorFlat<float>::LoadFromRDB(
            &fake_ctx_, &hash_attribute_data_type_, proto,
            "attribute_identifier_2", SupplementalContentChunkIter(&rdb), 0,
            key_labels ? &*labels : nullptr);
        VMSDK_EXPECT_OK(loaded);
        index = std::move(loaded.value());
      }
      // With key labels every present key is read while its node is loaded,
      // so unchanged nodes never hold a saved copy of their vector, and the
      // key maps come from the labels rather than the later KEY_TO_ID_MAP.
      EXPECT_EQ(keyspace_reads, key_labels ? kLoaded - 1 : 0);
      EXPECT_EQ(index->GetTrackedKeyCount(), key_labels ? kLoaded : 0);
      VMSDK_EXPECT_OK(
          index->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
      EXPECT_EQ(keyspace_reads, kLoaded - 1);
      EXPECT_EQ(index->GetTrackedKeyCount(), kLoaded);
      // Every key whose vector is unchanged since the save shares it with the
      // keyspace; the missing, invalid and changed keys keep saved copies.
      EXPECT_EQ(VectorRegistry::Instance().GetStats().entry_cnt, kLoaded - 3);

      auto keys_of = [](const std::vector<Neighbor> &neighbors) {
        std::vector<std::string> keys;
        keys.reserve(neighbors.size());
        for (const auto &neighbor : neighbors) {
          keys.emplace_back(neighbor.external_id->Str());
        }
        return keys;
      };
      constexpr float kSelfRadius = 0.5f;
      auto expect_self_match = [&](size_t i) {
        const std::vector<std::string> self = {
            std::string(IndexToKey(i)->Str())};
        absl::string_view query = VectorToStr(vectors[i]);
        auto knn = index->Search(query, 1, CancelNever());
        ASSERT_TRUE(knn.ok()) << knn.status();
        EXPECT_EQ(keys_of(*knn), self) << "KNN, vector " << i;
        auto range =
            index->SearchRange(query, {.radius = kSelfRadius}, CancelNever());
        ASSERT_TRUE(range.ok()) << range.status();
        EXPECT_EQ(keys_of(range->neighbors), self)
            << "SearchRange, vector " << i;
      };
      // The kept vectors stay searchable, including the changed key's saved
      // one. On HNSW a null vector in a live node would crash the graph
      // traversal.
      for (size_t i = 0; i < kLoaded; ++i) {
        expect_self_match(i);
      }
      // Post-load reconciliation re-indexes the changed key: the stored vector
      // differs from the update, so the update is not skipped as a no-op.
      VERIFY_MODIFY(index.get(), changed_vector, kChangedVector,
                    ExpectedResults::kSuccess, true);
      // It then deletes the keys the keyspace lacks.
      for (size_t i : {kMissingKey, kInvalidVector}) {
        VMSDK_EXPECT_OK(
            index->RemoveRecord(IndexToKey(i), DeletionType::kRecord));
      }
      EXPECT_EQ(index->GetTrackedKeyCount(), kLoaded - 2);
      for (size_t i = 0; i < kLoaded; ++i) {
        if (i != kMissingKey && i != kInvalidVector && i != kChangedVector) {
          expect_self_match(i);
        }
      }
      for (auto *record : records) {
        delete record;
      }
    }
  }
}

// verify reclaimable_memory is correctly synchronized and writes are not lost
// lost writes can lead to negative integer underflow issue
TEST_F(VectorIndexTest, ReclaimableMemoryRaceReturnsToBaseline)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kThreads = 8;
  constexpr int kIters = 50000;
  hnswlib::L2Space l2_space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(&l2_space, /*max_elements=*/kThreads,
                                    /*normalized=*/false, kM, kEFConstruction,
                                    /*allow_replace_deleted=*/false,
                                    /*random_seed=*/100);
  std::vector<float> v(kDimensions, 1.0f);
  absl::string_view v_bytes(reinterpret_cast<const char *>(v.data()),
                            v.size() * sizeof(float));
  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);

  float magnitude = kDefaultMagnitude;
  for (int t = 0; t < kThreads; ++t) {
    algo.addPoint(QueryVector(VectorRecord::Construct(v_bytes, magnitude,
                                                      vector_allocator.get())),
                  t);
  }

  // baseline is unsigned 64-bit integer, if goes to negative it underflows to a
  // large positive integer
  const uint64_t baseline = Metrics::GetStats().reclaimable_memory;

  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&algo, t]() {
      for (int i = 0; i < kIters; ++i) {
        algo.markDelete(t);    // += vector_size_
        algo.unmarkDelete(t);  // -= vector_size_  (net per cycle: 0)
      }
    });
  }
  for (auto &th : threads) {
    th.join();
  }

  // With atomic RMW ops, perfectly balanced mark/unmark cycles must net to
  // zero, so the counter must return to its pre-test baseline.
  EXPECT_EQ(Metrics::GetStats().reclaimable_memory, baseline);
}

// offsetData_ and the element stride must be 8-byte aligned so the vector
// pointer read/write is atomic on ARM64 and avoids a torn-pointer crash.
TEST_F(VectorIndexTest, OffsetDataIsPointerAlignedOnCreate) {
  hnswlib::L2Space l2_space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(
      &l2_space, /*max_elements=*/16, /*normalized=*/false, kM, kEFConstruction,
      /*allow_replace_deleted=*/false, /*random_seed=*/100);
  EXPECT_EQ(algo.offsetData_ % alignof(char *), 0u);
  EXPECT_EQ(algo.size_data_per_element_ % alignof(char *), 0u);
  EXPECT_GE(algo.offsetData_, algo.size_links_level0_);
}

namespace {
// InputStream that yields a single pre-built chunk (the index header).
class SingleChunkInputStream : public hnswlib::InputStream {
 public:
  explicit SingleChunkInputStream(std::string chunk)
      : chunk_(std::move(chunk)) {}
  absl::StatusOr<std::unique_ptr<std::string>> LoadChunk() override {
    return std::make_unique<std::string>(chunk_);
  }

 private:
  std::string chunk_;
};
}  // namespace

// An old snapshot stores the unpadded offset_data (132). LoadIndex must
// recompute the aligned offset rather than trust the header, else the restored
// index stays misaligned and exposed to the torn-pointer race.
TEST_F(VectorIndexTest, LoadRecomputesAlignedOffsetForOldSnapshot) {
  hnswlib::L2Space l2_space{kDimensions};
  const size_t unpadded_offset =
      kM * 2 * sizeof(unsigned int) + sizeof(unsigned int);  // 132
  ASSERT_NE(unpadded_offset % alignof(char *), 0u);

  hnswlib::data_model::HNSWIndexHeader header;
  header.set_offset_level_0(0);
  header.set_max_elements(16);
  header.set_curr_element_count(0);
  header.set_serialize_size_data_per_element(
      unpadded_offset + kDimensions * sizeof(float) + sizeof(size_t));
  header.set_label_offset(unpadded_offset + sizeof(char *));
  header.set_offset_data(unpadded_offset);
  header.set_max_level(-1);
  header.set_enterpoint_node(0);
  header.set_max_m(kM);
  header.set_max_m_0(kM * 2);
  header.set_m(kM);
  header.set_mult(1.0 / std::log(static_cast<double>(kM)));
  header.set_ef_construction(kEFConstruction);
  std::string serialized;
  ASSERT_TRUE(header.SerializeToString(&serialized));

  VectorHNSW<float>::HNSWIndex algo;
  SingleChunkInputStream input(serialized);
  auto generator = [](absl::string_view vector_data, bool is_marked_deleted,
                      hnswlib::labeltype) {
    float reciprocal_magnitude = CalcReciprocalMagnitude(
        reinterpret_cast<const float *>(vector_data.data()),
        vector_data.size() / sizeof(float));
    return VectorRecord::Construct(vector_data, reciprocal_magnitude, nullptr);
  };
  VMSDK_EXPECT_OK(algo.LoadIndex(input, &l2_space, /*max_elements_i=*/16,
                                 /*expected_m=*/kM, /*validate=*/true,
                                 generator));
  EXPECT_EQ(algo.offsetData_ % alignof(char *), 0u);
  EXPECT_EQ(algo.size_data_per_element_ % alignof(char *), 0u);
}

// HNSW load-validation tests (corruption hardening).
//
// These exercise HierarchicalNSW::LoadIndex directly via in-memory chunk
// streams, so a golden serialization can be built deterministically and then
// surgically corrupted. A valid index must load; a corrupt one must be
// rejected (status error) without crashing.
// ---------------------------------------------------------------------------
namespace {

class ChunkStream : public hnswlib::InputStream, public hnswlib::OutputStream {
 public:
  std::vector<std::string> chunks;

  absl::Status SaveChunk(const char *data, size_t len) override {
    chunks.emplace_back(data, len);
    return absl::OkStatus();
  }
  absl::StatusOr<std::unique_ptr<std::string>> LoadChunk() override {
    if (read_idx_ >= chunks.size()) {
      return absl::NotFoundError("No more elements remaining");
    }
    return std::make_unique<std::string>(chunks[read_idx_++]);
  }
  void Rewind() { read_idx_ = 0; }

 private:
  size_t read_idx_ = 0;
};
// On-disk geometry for kM / kDimensions, used to locate bytes for mutation.
constexpr size_t kU32 = sizeof(uint32_t);
constexpr size_t kStride = kM * kU32 + kU32;               // 68
constexpr size_t kLinks0 = 2 * kM * kU32 + kU32;           // 132
constexpr size_t kVecBytes = kDimensions * sizeof(float);  // 400
constexpr size_t kLabelOff = kLinks0 + kVecBytes;          // 532
constexpr size_t kElemChunkBytes = kLabelOff + sizeof(hnswlib::labeltype);
constexpr size_t kGoldenMax = 32;

template <typename T>
T PeekAt(const std::string &c, size_t off) {
  CHECK_LE(off + sizeof(T), c.size()) << "PeekAt out of bounds";
  T v;
  std::memcpy(&v, c.data() + off, sizeof(T));
  return v;
}
template <typename T>
void PokeAt(std::string *c, size_t off, T v) {
  CHECK_LE(off + sizeof(T), c->size()) << "PokeAt out of bounds";
  std::memcpy(c->data() + off, &v, sizeof(T));
}

ChunkStream BuildGoldenChunks(const std::vector<int> &force_levels,
                              size_t max_elements) {
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(&space, max_elements, /*normalized=*/false,
                                    kM, kEFConstruction,
                                    /*allow_replace_deleted=*/false,
                                    /*random_seed=*/100);

  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);

  for (size_t i = 0; i < force_levels.size(); i++) {
    std::vector<float> v(kDimensions, 0.1f);
    v[i % kDimensions] = static_cast<float>(i + 1);
    absl::string_view v_bytes(reinterpret_cast<const char *>(v.data()),
                              v.size() * sizeof(float));
    float reciprocal_magnitude = CalcReciprocalMagnitude(v.data(), v.size());

    algo.addPoint(QueryVector(VectorRecord::Construct(
                      v_bytes, reciprocal_magnitude, vector_allocator.get())),
                  /*label=*/i, force_levels[i]);
  }
  ChunkStream golden;
  auto serializer = [](const VectorRecord &record, bool is_marked_deleted) {
    size_t vector_size = kDimensions * sizeof(float);
    return std::vector<char>(record.GetRawVector(),
                             record.GetRawVector() + vector_size);
  };
  EXPECT_TRUE(algo.SaveIndex(golden, serializer).ok());
  return golden;
}

absl::Status LoadGolden(ChunkStream &golden, size_t max_elements,
                        bool validate) {
  golden.Rewind();
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo;
  auto generator = [](absl::string_view vector_data, bool is_marked_deleted,
                      hnswlib::labeltype) {
    float reciprocal_magnitude = CalcReciprocalMagnitude(
        reinterpret_cast<const float *>(vector_data.data()),
        vector_data.size() / sizeof(float));
    return VectorRecord::Construct(vector_data, reciprocal_magnitude, nullptr);
  };
  try {
    return algo.LoadIndex(golden, &space, max_elements, kM, validate,
                          generator);
  } catch (const std::exception &e) {
    return absl::InternalError(e.what());
  }
}

struct GoldenLayout {
  uint32_t enterpoint = 0;
  int32_t maxlevel = 0;
  size_t num_elements = 0;
  std::vector<size_t> size_chunk;
  std::vector<int> data_chunk;
};

GoldenLayout AnalyzeGolden(const ChunkStream &golden) {
  const std::vector<std::string> &chunks = golden.chunks;
  GoldenLayout g;
  hnswlib::data_model::HNSWIndexHeader h;
  EXPECT_TRUE(h.ParseFromString(chunks[0]));
  g.enterpoint = h.enterpoint_node();
  g.maxlevel = h.max_level();
  g.num_elements = h.curr_element_count();
  size_t idx = 1 + g.num_elements;
  for (size_t i = 0; i < g.num_elements; i++) {
    g.size_chunk.push_back(idx);
    uint64_t lls = PeekAt<uint64_t>(chunks[idx], 0);
    idx++;
    if (lls != 0) {
      g.data_chunk.push_back(static_cast<int>(idx));
      idx++;
    } else {
      g.data_chunk.push_back(-1);
    }
  }
  return g;
}

namespace {
ChunkStream DuplicateLabelGolden(size_t num_slots,
                                 const std::vector<size_t> &tombstones) {
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(&space, kGoldenMax, /*normalized=*/false,
                                    kM, kEFConstruction,
                                    /*allow_replace_deleted=*/true,
                                    /*random_seed=*/100);
  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);
  auto vectors = DeterministicallyGenerateVectors(num_slots, kDimensions, 10.0);
  for (size_t i = 0; i < num_slots; ++i) {
    absl::string_view v_bytes(reinterpret_cast<const char *>(vectors[i].data()),
                              kDimensions * sizeof(float));
    algo.addPoint(QueryVector(VectorRecord::Construct(
                      v_bytes, kDefaultMagnitude, vector_allocator.get())),
                  /*label=*/i);
  }
  for (size_t t : tombstones) {
    algo.markDelete(t);
  }
  ChunkStream golden;
  auto serializer = [](const VectorRecord &record, bool is_marked_deleted) {
    size_t vector_size = kDimensions * sizeof(float);
    return std::vector<char>(record.GetRawVector(),
                             record.GetRawVector() + vector_size);
  };
  EXPECT_TRUE(algo.SaveIndex(golden, serializer).ok());
  size_t live_slot = 0;
  for (size_t i = 0; i < num_slots; ++i) {
    if (std::find(tombstones.begin(), tombstones.end(), i) ==
        tombstones.end()) {
      live_slot = i;
      break;
    }
  }
  for (size_t t : tombstones) {
    PokeAt<hnswlib::labeltype>(&golden.chunks[1 + t], kLabelOff,
                               /*live label=*/live_slot);
  }
  return golden;
}
}  // namespace

// Loading a dup-label RDB must rebuild label_lookup_ to point to the live slot.
// Covers both 2-slot orderings and a 3-slot group (two tombstones, one live).
TEST_F(VectorIndexTest, LoadDuplicateLabelRebuildsLiveMapping) {
  struct Case {
    size_t num_slots;
    std::vector<size_t> tombstones;
  };
  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);
  for (const Case &c : std::vector<Case>{{2, {1}}, {2, {0}}, {3, {0, 2}}}) {
    size_t live_slot = c.num_slots;
    for (size_t i = 0; i < c.num_slots; i++) {
      if (std::find(c.tombstones.begin(), c.tombstones.end(), i) ==
          c.tombstones.end()) {
        live_slot = i;
      }
    }
    auto vectors =
        DeterministicallyGenerateVectors(c.num_slots, kDimensions, 10.0);
    auto golden = DuplicateLabelGolden(c.num_slots, c.tombstones);

    hnswlib::L2Space space{kDimensions};
    VectorHNSW<float>::HNSWIndex algo;
    algo.allow_replace_deleted_ = true;
    auto generator = [allocator = vector_allocator.get()](
                         absl::string_view vector_data, bool is_marked_deleted,
                         hnswlib::labeltype) {
      return VectorRecord::Construct(
          vector_data, kDefaultMagnitude,
          static_cast<FixedSizeAllocator *>(allocator));
    };
    golden.Rewind();
    VMSDK_EXPECT_OK(algo.LoadIndex(golden, &space, kGoldenMax, kM,
                                   /*validate=*/true, generator));

    // The live slot keeps the shared label; label_lookup_ points to the live
    // slot.
    EXPECT_EQ(algo.label_lookup_.size(), 1u);
    EXPECT_EQ(algo.label_lookup_[live_slot], live_slot);
    EXPECT_FALSE(algo.isMarkedDeleted(live_slot));
    for (size_t t : c.tombstones) {
      EXPECT_TRUE(algo.isMarkedDeleted(t));
    }
    EXPECT_EQ(algo.max_loaded_label_, live_slot);

    // Reusing a tombstone for a fresh label must not disturb the live slot.
    absl::string_view new_v(
        reinterpret_cast<const char *>(vectors[live_slot].data()),
        kDimensions * sizeof(float));
    algo.addPoint(QueryVector(VectorRecord::Construct(new_v, kDefaultMagnitude,
                                                      vector_allocator.get())),
                  /*label=*/1000, /*replace_deleted=*/true);
    EXPECT_EQ(algo.label_lookup_[live_slot], live_slot);
    EXPECT_FALSE(algo.isMarkedDeleted(live_slot));
    hnswlib::tableint reused_slot = algo.label_lookup_[1000];
    EXPECT_TRUE(std::find(c.tombstones.begin(), c.tombstones.end(),
                          reused_slot) != c.tombstones.end());
    EXPECT_FALSE(algo.isMarkedDeleted(reused_slot));
  }
}

hnswlib::data_model::HNSWIndexHeader GetHeader(const ChunkStream &golden) {
  hnswlib::data_model::HNSWIndexHeader h;
  EXPECT_TRUE(h.ParseFromString(golden.chunks[0]));
  return h;
}
void SetHeader(ChunkStream *golden,
               const hnswlib::data_model::HNSWIndexHeader &h) {
  std::string s;
  EXPECT_TRUE(h.SerializeToString(&s));
  golden->chunks[0] = s;
}

ChunkStream MultiLayerGolden() {
  return BuildGoldenChunks({2, 1, 0, 0, 0, 0, 0, 0}, kGoldenMax);
}

void ExpectReject(ChunkStream golden, absl::string_view substr) {
  auto status = LoadGolden(golden, kGoldenMax, /*validate=*/true);
  ASSERT_FALSE(status.ok());
  EXPECT_THAT(std::string(status.message()), ::testing::HasSubstr(substr));
}

}  // namespace

TEST_F(VectorIndexTest, HnswAddPointReplaceDeletedDoesNotDuplicateLabel) {
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(&space, /*max_elements=*/kGoldenMax,
                                    /*normalized=*/false, kM, kEFConstruction,
                                    /*allow_replace_deleted=*/true,
                                    /*random_seed=*/100);

  // Labels 0,1 land at slots 0,1
  auto vectors = DeterministicallyGenerateVectors(2, kDimensions, 10.0);
  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);
  std::vector<VectorRecord> records;
  records.reserve(vectors.size());
  for (size_t i = 0; i < vectors.size(); ++i) {
    absl::string_view v_bytes(reinterpret_cast<const char *>(vectors[i].data()),
                              kDimensions * sizeof(float));
    records.push_back(VectorRecord::Construct(v_bytes, kDefaultMagnitude,
                                              vector_allocator.get()));
    algo.addPoint(QueryVector(records.back()),
                  /*label=*/i);
  }

  // Delete the first entry
  algo.markDelete(0);

  // Add vector with label 1 again. Previously in the replace-deleted case, this
  // would overwrite the tombstoned slot 0 and not re-use slot 1 with the same
  // label.
  algo.addPoint(QueryVector(records[0]),
                /*label=*/1, /*replace_deleted=*/true);

  // Each label keeps its own slot: label 1 stays live on slot 1 and label 0
  // stays on the still-tombstoned slot 0.
  EXPECT_EQ(algo.label_lookup_.size(), 2u);
  EXPECT_EQ(algo.label_lookup_[0], 0u);
  EXPECT_EQ(algo.label_lookup_[1], 1u);
  EXPECT_TRUE(algo.isMarkedDeleted(0));
  EXPECT_FALSE(algo.isMarkedDeleted(1));
}

TEST_F(VectorIndexTest, HnswSelfHealsTombstoneRoot) {
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(&space, /*max_elements=*/kGoldenMax,
                                    /*normalized=*/false, kM, kEFConstruction,
                                    /*allow_replace_deleted=*/false,
                                    /*random_seed=*/100);

  auto vectors = DeterministicallyGenerateVectors(2, kDimensions, 10.0);
  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);
  std::vector<VectorRecord> records;
  records.reserve(vectors.size());
  for (const auto &vector : vectors) {
    absl::string_view v_bytes(reinterpret_cast<const char *>(vector.data()),
                              kDimensions * sizeof(float));
    records.push_back(VectorRecord::Construct(v_bytes, kDefaultMagnitude,
                                              vector_allocator.get()));
  }

  // Insert label 0 at level 2 so it establishes maxlevel_ = 2 and becomes the
  // entry point.
  algo.addPoint(QueryVector(records[0]),
                /*label=*/0, /*level=*/2);
  EXPECT_EQ(algo.enterpoint_node_.load(), 0u);
  EXPECT_EQ(algo.maxlevel_.load(), 2);
  EXPECT_FALSE(algo.isMarkedDeleted(0));

  // Mark the entry point as deleted (tombstone).
  algo.markDelete(0);
  EXPECT_TRUE(algo.isMarkedDeleted(algo.enterpoint_node_.load()));

  // Insert label 1 matching maxlevel_ (curlevel == maxlevelcopy == 2).
  // The root self-healing logic detects the tombstoned enterpoint_node_ and
  // updates enterpoint_node_ to the new alive element 1.
  algo.addPoint(QueryVector(records[1]),
                /*label=*/1, /*level=*/2);
  EXPECT_EQ(algo.enterpoint_node_.load(), 1u);
  EXPECT_FALSE(algo.isMarkedDeleted(algo.enterpoint_node_.load()));
  EXPECT_EQ(algo.maxlevel_.load(), 2);

  // Verify search uses the healed entry point and finds the live element.
  auto results = algo.searchKnn(QueryVector(records[1]),
                                /*k=*/1);
  ASSERT_EQ(results.size(), 1u);
  EXPECT_EQ(results.top().second, 1u);
}

TEST_F(VectorIndexTest, ConcurrentRootDeletionAndInsertionHealsRoot) {
  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);

  auto vectors = DeterministicallyGenerateVectors(2, kDimensions, 10.0);
  std::vector<VectorRecord> records;
  records.reserve(vectors.size());
  for (const auto &vector : vectors) {
    absl::string_view v_bytes(reinterpret_cast<const char *>(vector.data()),
                              kDimensions * sizeof(float));
    records.push_back(VectorRecord::Construct(v_bytes, kDefaultMagnitude,
                                              vector_allocator.get()));
  }

  std::atomic<bool> hook_enabled = false;
  std::atomic<bool> intercepted = false;
  absl::Notification add_point_in_progress;
  absl::Notification node_0_deleted;

  ConcurrentSyncL2Space space(kDimensions, [&]() {
    if (hook_enabled.load(std::memory_order_relaxed) &&
        !intercepted.exchange(true, std::memory_order_relaxed)) {
      add_point_in_progress.Notify();
      node_0_deleted.WaitForNotification();
    }
  });

  VectorHNSW<float>::HNSWIndex algo(&space, /*max_elements=*/kGoldenMax,
                                    /*normalized=*/false, kM, kEFConstruction,
                                    /*allow_replace_deleted=*/false,
                                    /*random_seed=*/100);

  // Insert label 0 at level 2 so it establishes maxlevel_ = 2 and becomes the
  // entry point.
  algo.addPoint(QueryVector(records[0]),
                /*label=*/0, /*level=*/2);
  EXPECT_EQ(algo.enterpoint_node_.load(), 0u);
  EXPECT_EQ(algo.maxlevel_.load(), 2);
  EXPECT_FALSE(algo.isMarkedDeleted(0));

  // Enable intercepting distance calculation hook for the next insertion.
  hook_enabled.store(true, std::memory_order_relaxed);

  // In a concurrent thread, begin inserting label 1 at level 2.
  // When addPoint() evaluates distances in searchBaseLayer(), it has already
  // unlocked the global mutex. The hook will pause thread 1, allowing the main
  // thread to delete node 0 concurrently.
  std::thread insert_thread([&]() {
    algo.addPoint(QueryVector(records[1]),
                  /*label=*/1, /*level=*/2);
  });

  // Wait until thread 1 is actively searching in addPoint() (global unlocked).
  add_point_in_progress.WaitForNotification();

  // Mark node 0 (the current entry point) as deleted concurrently while
  // thread 1 is inserting label 1.
  algo.markDelete(0);
  EXPECT_TRUE(algo.isMarkedDeleted(0));

  // Resume thread 1 to finish addPoint().
  node_0_deleted.Notify();
  insert_thread.join();

  // Thread 1 must detect that entry point 0 was deleted and self-heal the root
  // to the alive node 1.
  EXPECT_EQ(algo.enterpoint_node_.load(), 1u);
  EXPECT_FALSE(algo.isMarkedDeleted(algo.enterpoint_node_.load()));
  EXPECT_EQ(algo.maxlevel_.load(), 2);

  // Verify search uses the healed entry point and finds the live element.
  auto results = algo.searchKnn(QueryVector(records[1]),
                                /*k=*/1);
  ASSERT_EQ(results.size(), 1u);
  EXPECT_EQ(results.top().second, 1u);
}

// A writer traversing the graph reads other nodes' vectors without taking a
// reference. Replacing such a vector concurrently must not release it until
// the reading writer finishes.
TEST_F(VectorIndexTest, HnswReplacedVectorOutlivesConcurrentReader) {
  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);
  auto vectors = DeterministicallyGenerateVectors(3, kDimensions, 10.0);
  auto make_record = [&](const std::vector<float> &v) {
    absl::string_view bytes(reinterpret_cast<const char *>(v.data()),
                            kDimensions * sizeof(float));
    return VectorRecord::Construct(bytes, kDefaultMagnitude,
                                   vector_allocator.get());
  };
  auto query = [](const VectorRecord &record) { return QueryVector(record); };

  std::atomic<bool> hook_enabled = false;
  std::atomic<bool> intercepted = false;
  absl::Notification reader_in_distance;
  absl::Notification vector_replaced;
  ConcurrentSyncL2Space space(kDimensions, [&]() {
    if (hook_enabled.load(std::memory_order_relaxed) &&
        !intercepted.exchange(true, std::memory_order_relaxed)) {
      reader_in_distance.Notify();
      vector_replaced.WaitForNotification();
    }
  });
  VectorHNSW<float>::HNSWIndex algo(&space, /*max_elements=*/kGoldenMax,
                                    /*normalized=*/false, kM, kEFConstruction,
                                    /*allow_replace_deleted=*/false,
                                    /*random_seed=*/100);

  // Label 0 is the entry point; the index holds the only reference to it.
  {
    auto record0 = make_record(vectors[0]);
    algo.addPoint(query(record0), /*label=*/0, /*level=*/2);
  }
  const char *old_vector = algo.GetDataByInternalId(0).GetRawVector();
  ASSERT_EQ(algo.GetDataByInternalId(0).RefCount(), 1u);

  // Insert label 1 below the top level: its first distance evaluation reads
  // the entry point's vector, where the hook pauses it.
  auto record1 = make_record(vectors[1]);
  hook_enabled.store(true, std::memory_order_relaxed);
  std::thread reader(
      [&]() { algo.addPoint(query(record1), /*label=*/1, /*level=*/0); });
  reader_in_distance.WaitForNotification();

  // Replace label 0's vector while the reader is computing a distance to it.
  {
    auto new_record0 = make_record(vectors[2]);
    algo.addPoint(query(new_record0), /*label=*/0);
  }
  EXPECT_NE(algo.GetDataByInternalId(0).GetRawVector(), old_vector);
  {
    std::lock_guard<std::mutex> lock(algo.retired_lock_);
    ASSERT_EQ(algo.retired_.size(), 1u);
    EXPECT_EQ(algo.retired_[0].second.GetRawVector(), old_vector);
  }

  // Resume the reader: it finishes reading the old vector, and the end of its
  // mutation releases it.
  vector_replaced.Notify();
  reader.join();
  {
    std::lock_guard<std::mutex> lock(algo.retired_lock_);
    EXPECT_TRUE(algo.retired_.empty());
  }
  EXPECT_FALSE(algo.has_retired_.load());

  // Without concurrent writers, a replaced vector is released right away.
  {
    auto record0 = make_record(vectors[0]);
    algo.addPoint(query(record0), /*label=*/0);
  }
  std::lock_guard<std::mutex> lock(algo.retired_lock_);
  EXPECT_TRUE(algo.retired_.empty());
}

TEST_F(VectorIndexTest, HnswTombstoneClusterFallbackDoesNotThrow) {
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(&space, /*max_elements=*/kGoldenMax,
                                    /*normalized=*/false, kM, kEFConstruction,
                                    /*allow_replace_deleted=*/false,
                                    /*random_seed=*/100);

  auto vectors = DeterministicallyGenerateVectors(3, kDimensions, 10.0);
  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);
  std::vector<VectorRecord> records;
  records.reserve(vectors.size());
  for (const auto &vector : vectors) {
    absl::string_view v_bytes(reinterpret_cast<const char *>(vector.data()),
                              kDimensions * sizeof(float));
    records.push_back(VectorRecord::Construct(v_bytes, kDefaultMagnitude,
                                              vector_allocator.get()));
  }

  // Insert label 0 at level 1 and label 1 at level 0.
  algo.addPoint(QueryVector(records[0]),
                /*label=*/0, /*level=*/1);
  algo.addPoint(QueryVector(records[1]),
                /*label=*/1, /*level=*/0);

  // Mark all existing nodes deleted, creating an all-tombstone graph.
  algo.markDelete(0);
  algo.markDelete(1);
  EXPECT_TRUE(algo.isMarkedDeleted(0));
  EXPECT_TRUE(algo.isMarkedDeleted(1));

  // Inserting label 2 at level 0: searchBaseLayer encounters only tombstones,
  // returning an empty candidate queue. The fallback prevents throwing
  // "During insertion, no neighbors found to mutually connect to".
  EXPECT_NO_THROW(algo.addPoint(QueryVector(records[2]),
                                /*label=*/2, /*level=*/0));
  EXPECT_FALSE(algo.isMarkedDeleted(2));
}

TEST_F(VectorIndexTest, HnswTombstoneClusterFallbackWithAliveRootDoesNotThrow) {
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo(&space, /*max_elements=*/kGoldenMax,
                                    /*normalized=*/false, kM, kEFConstruction,
                                    /*allow_replace_deleted=*/false,
                                    /*random_seed=*/100);

  auto vector_allocator =
      CREATE_UNIQUE_PTR(FixedSizeAllocator,
                        TypedVectorRecord<float>::kStorageHeaderSize +
                            kDimensions * sizeof(float),
                        true);

  // Define distinct vectors:
  // v0 at origin, v1 far away, v2 very close to v0.
  std::vector<float> v0(kDimensions, 0.0f);
  std::vector<float> v1(kDimensions, 100.0f);
  std::vector<float> v2(kDimensions, 0.01f);

  auto make_record = [&](const std::vector<float> &v) {
    absl::string_view bytes(reinterpret_cast<const char *>(v.data()),
                            kDimensions * sizeof(float));
    return VectorRecord::Construct(bytes, kDefaultMagnitude,
                                   vector_allocator.get());
  };

  auto rec0 = make_record(v0);
  auto rec1 = make_record(v1);
  auto rec2 = make_record(v2);

  // Insert label 0 at level 2.
  algo.addPoint(QueryVector(rec0),
                /*label=*/0, /*level=*/2);
  // Mark node 0 deleted before inserting label 1.
  algo.markDelete(0);
  EXPECT_TRUE(algo.isMarkedDeleted(0));

  // Insert label 1 at level 2 (matches maxlevel_, self-heals root so node 1
  // becomes the entry point; both 0 and 1 are connected at level 2).
  algo.addPoint(QueryVector(rec1),
                /*label=*/1, /*level=*/2);
  EXPECT_EQ(algo.enterpoint_node_.load(), 1u);
  EXPECT_FALSE(algo.isMarkedDeleted(1));

  // Clear level 1 link list for node 0.
  algo.setListCount(algo.get_linklist_at_level(0, 1), 0);

  // Insert label 2 at level 1.
  // Greedy descent at level 2 navigates to node 0 (closer than node 1).
  // At level 1, searchBaseLayer(currObj = 0) has no live neighbors and returns
  // empty top_candidates.
  // Fallback links currObj (0) and alive enterpoint_node_ (1) without throwing.
  EXPECT_NO_THROW(algo.addPoint(QueryVector(rec2),
                                /*label=*/2, /*level=*/1));
  EXPECT_FALSE(algo.isMarkedDeleted(2));
  EXPECT_EQ(algo.getListCount(algo.get_linklist_at_level(2, 1)), 2);
}

TEST_F(VectorIndexTest, HnswHandlesEmptyNeighborLists) {
  hnswlib::L2Space space{1};
  VectorHNSW<float>::HNSWIndex algo(
      &space, /*max_elements=*/2, /*normalized=*/false, /*m_value=*/2,
      /*ef_construction=*/10, /*allow_replace_deleted=*/false);
  auto query = [](float value) {
    absl::string_view bytes(reinterpret_cast<const char *>(&value),
                            sizeof(value));
    return QueryVector(
        VectorRecord::Construct(bytes, kDefaultMagnitude, nullptr));
  };
  auto entry = query(0.0f);
  auto point = query(1.0f);
  auto update = query(2.0f);
  algo.addPoint(std::move(entry), 0, 2);
  auto *links = algo.get_linklist_at_level(0, 0);
  algo.setListCount(links, 0);
  reinterpret_cast<hnswlib::tableint *>(links + 1)[0] = algo.max_elements_;
  EXPECT_NO_THROW(algo.searchBaseLayer(0, point, 0));
  algo.addPoint(std::move(point), 1, 1);
  links = algo.get_linklist_at_level(0, 2);
  algo.setListCount(links, 0);
  reinterpret_cast<hnswlib::tableint *>(links + 1)[0] = algo.max_elements_;
  EXPECT_NO_THROW(algo.updatePoint(std::move(update), 1, 1.0));
}

TEST_F(VectorIndexTest, HnswCosineCollinearVectorsRemainReachable)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kDims = 4;
  constexpr int kCount = 300;
  auto index = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDims, data_model::DISTANCE_METRIC_COSINE,
                                 kCount, kM, kEFConstruction, kEFRuntime),
      attribute_identifier, attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);

  // Collinear vectors along the x-axis with magnitudes 0..299 (including
  // 3, 15, 63, 255 where i * (1.0f / i) > 1.0f in float32). If QueryVector-to-
  // StoredVector and StoredVector-to-StoredVector cosine distances disagree by
  // 1 ULP, getNeighborsByHeuristic2 prunes 15 of 16 neighbors on insert and
  // disconnects most of the level-0 graph ( including doc:1).
  for (int i = 0; i < kCount; ++i) {
    std::vector<float> v = {static_cast<float>(i), 0.0f, 0.0f, 0.0f};
    absl::string_view bytes(reinterpret_cast<const char *>(v.data()),
                            v.size() * sizeof(float));
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(**index, IndexToKey(i), bytes));
  }

  std::vector<float> query = {1.0f, 0.0f, 0.0f, 0.0f};
  absl::string_view query_bytes(reinterpret_cast<const char *>(query.data()),
                                query.size() * sizeof(float));
  auto res = (*index)->Search(query_bytes, /*k=*/50, CancelNever());
  VMSDK_EXPECT_OK(res);
  ASSERT_EQ(res->size(), 50u);
  for (const auto &neighbor : *res) {
    EXPECT_NE(neighbor.external_id, IndexToKey(0));
    EXPECT_NEAR(neighbor.distance, 0.0f, 1e-6f);
  }
}

TEST_F(VectorIndexTest, HnswCosineTombstoneTraversalAndRdbRoundTrip)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kDims = 4;
  auto to_bytes = [](const std::vector<float> &v) {
    return std::string(reinterpret_cast<const char *>(v.data()),
                       v.size() * sizeof(float));
  };

  // Part 1: strict 0 -- 1 (tombstone) -- 2 chain on level 0 with ef = 1.
  // Reaching node 2 from entry point 0 requires evaluating the cosine distance
  // between an unnormalized QueryVector and node 1's normalized tombstone
  // (reciprocal_magnitude = 1.0f).
  {
    hnswlib::InnerProductSpace space{kDims};
    VectorHNSW<float>::HNSWIndex algo(
        &space, /*max_elements=*/4, /*normalized=*/true, /*m_value=*/2,
        /*ef_construction=*/10, /*allow_replace_deleted=*/false);
    algo.setEf(1);

    // Node 0 (entry point): (10, 0, 0, 0), r = 0.1
    // Node 1 (deleted bridge, normalized): (0.8, 0.6, 0, 0), r = 1.0
    // Node 2 (live target): (0, 7, 0, 0), r = 1/7
    auto rec0 = VectorRecord::Construct(to_bytes({10.0f, 0.0f, 0.0f, 0.0f}),
                                        0.1f, nullptr);
    auto rec1_tombstone = VectorRecord::Construct(
        to_bytes({0.8f, 0.6f, 0.0f, 0.0f}), 1.0f, nullptr);
    auto rec2 = VectorRecord::Construct(to_bytes({0.0f, 7.0f, 0.0f, 0.0f}),
                                        1.0f / 7.0f, nullptr);
    algo.addPoint(QueryVector(rec0), /*label=*/0, /*level=*/0);
    algo.addPoint(QueryVector(rec1_tombstone), /*label=*/1, /*level=*/0);
    algo.addPoint(QueryVector(rec2), /*label=*/2, /*level=*/0);
    algo.markDelete(1);

    auto set_level0_neighbors =
        [&](hnswlib::tableint id,
            std::initializer_list<hnswlib::tableint> neighbors) {
          auto *ll = algo.get_linklist0(id);
          algo.setListCount(ll, neighbors.size());
          auto *links = reinterpret_cast<hnswlib::tableint *>(ll + 1);
          size_t idx = 0;
          for (auto n : neighbors) {
            links[idx++] = n;
          }
        };
    set_level0_neighbors(0, {1});
    set_level0_neighbors(1, {0, 2});
    set_level0_neighbors(2, {1});

    // Unnormalized query (0, 9, 0, 0) with r_q = 1/9:
    // dist(q, node 0) = 1.0; dist(q, tombstone 1) = 1 - (9 * 0.6) * (1/9 * 1.0)
    // = 0.4 < 1.0, so ef = 1 expands tombstone 1 and discovers node 2 (dist 0).
    auto q_rec = VectorRecord::Construct(to_bytes({0.0f, 9.0f, 0.0f, 0.0f}),
                                         1.0f / 9.0f, nullptr);
    auto knn = algo.searchKnn(QueryVector(q_rec), /*k=*/1);
    ASSERT_EQ(knn.size(), 1u);
    EXPECT_EQ(knn.top().second, 2u);
    EXPECT_NEAR(knn.top().first, 0.0f, 1e-6f);
  }

  // Part 2: end-to-end VectorHNSW<float> with RemoveRecord + RDB round-trip.
  constexpr int kTotal = 20;
  data_model::VectorIndex hnsw_proto = CreateHNSWVectorIndexProto(
      kDims, data_model::DISTANCE_METRIC_COSINE, /*initial_cap=*/kTotal,
      /*m=*/4, /*ef_construction=*/20, /*ef_runtime=*/10);
  auto index = VectorHNSW<float>::Create(hnsw_proto, attribute_identifier,
                                         attribute_data_type, 0);
  VMSDK_EXPECT_OK(index);

  auto vectors = DeterministicallyGenerateVectors(kTotal, kDims, 10.0);
  for (int i = 0; i < kTotal; ++i) {
    VERIFY_ADD(index->get(), vectors, i, ExpectedResults::kSuccess);
  }
  // Delete the first 18 records (leaving only 18 and 19 alive, so traversal
  // must cross normalized tombstones).
  for (int i = 0; i < kTotal - 2; ++i) {
    VMSDK_EXPECT_OK((*index)->RemoveRecord(IndexToKey(i), DeletionType::kNone));
  }

  // Query with an unnormalized scaled multiple of vectors[19].
  std::vector<float> scaled_q = vectors[19];
  for (float &x : scaled_q) {
    x *= 3.5f;
  }
  const std::string query = to_bytes(scaled_q);
  auto verify_search = [&](VectorHNSW<float> *hnsw) {
    auto res = hnsw->Search(query, /*k=*/2, CancelNever());
    VMSDK_EXPECT_OK(res);
    ASSERT_EQ(res->size(), 2u);
    EXPECT_EQ((*res)[0].external_id, IndexToKey(19));
    EXPECT_NEAR((*res)[0].distance, 0.0f, 1e-5f);
  };
  verify_search(index->get());

  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK((*index)->SaveIndex(RDBChunkOutputStream(&rdb)));
  VMSDK_EXPECT_OK((*index)->SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  hnsw_proto = (*index)->ToProto()->vector_index();

  ValkeyModuleString *records[kTotal];
  for (int i = 0; i < kTotal; ++i) {
    records[i] = new ValkeyModuleString{
        std::string(reinterpret_cast<const char *>(vectors[i].data()),
                    kDims * sizeof(float))};
  }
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
        int idx;
        CHECK(absl::SimpleAtoi(key_str, &idx));
        *value_out = records[idx];
        ValkeyModule_RetainString(nullptr, records[idx]);
        return VALKEYMODULE_OK;
      });

  auto loaded = VectorHNSW<float>::LoadFromRDB(
      &fake_ctx_, &hash_attribute_data_type_, hnsw_proto, "attr_loaded",
      SupplementalContentChunkIter(&rdb), 0);
  VMSDK_EXPECT_OK(loaded);
  VMSDK_EXPECT_OK(
      (*loaded)->LoadTrackedKeys(&fake_ctx_, &hash_attribute_data_type_,
                                 SupplementalContentChunkIter(&rdb)));
  verify_search(loaded->get());

  for (ValkeyModuleString *record : records) {
    delete record;
  }
}

// ---- Happy path ----------------------------------------------------------
TEST_F(VectorIndexTest, LoadValidatesEmptyIndex) {
  auto golden = BuildGoldenChunks({}, kGoldenMax);
  VMSDK_EXPECT_OK(LoadGolden(golden, kGoldenMax, /*validate=*/true));
}

TEST_F(VectorIndexTest, LoadValidatesSingleVector) {
  auto golden = BuildGoldenChunks({0}, kGoldenMax);
  VMSDK_EXPECT_OK(LoadGolden(golden, kGoldenMax, /*validate=*/true));
}

// Regression: a small index may legitimately have a max_level greater than its
// element count, because HNSW draws each node's level from an independent
// random distribution. A single element forced to level 2 (max_level == 2,
// curr_element_count == 1) must load successfully. This previously failed the
// (incorrect) "max_level exceeds the element count" validation, which crashed
// the server on RDB restore of e.g. a single zero-length-key HNSW index.
TEST_F(VectorIndexTest, LoadValidatesSingleVectorWithHighLevel) {
  auto golden = BuildGoldenChunks({2}, kGoldenMax);
  VMSDK_EXPECT_OK(LoadGolden(golden, kGoldenMax, /*validate=*/true));
}

TEST_F(VectorIndexTest, LoadValidatesMultiLayerRoundTripIdentity) {
  auto golden = MultiLayerGolden();
  hnswlib::L2Space space{kDimensions};
  VectorHNSW<float>::HNSWIndex algo;
  auto generator = [](absl::string_view vector_data, bool is_marked_deleted,
                      hnswlib::labeltype) {
    float reciprocal_magnitude = CalcReciprocalMagnitude(
        reinterpret_cast<const float *>(vector_data.data()),
        vector_data.size() / sizeof(float));
    return VectorRecord::Construct(vector_data, reciprocal_magnitude, nullptr);
  };
  golden.Rewind();
  VMSDK_EXPECT_OK(algo.LoadIndex(golden, &space, kGoldenMax, kM,
                                 /*validate=*/true, generator));
  EXPECT_EQ(algo.cur_element_count_, 8u);
  EXPECT_EQ(algo.maxlevel_.load(), 2);
  EXPECT_EQ(algo.element_levels_[algo.enterpoint_node_.load()], 2);
  ChunkStream resaved;
  auto serializer = [](const VectorRecord &record, bool is_marked_deleted) {
    size_t vector_size = kDimensions * sizeof(float);
    return std::vector<char>(record.GetRawVector(),
                             record.GetRawVector() + vector_size);
  };
  VMSDK_EXPECT_OK(algo.SaveIndex(resaved, serializer));
  EXPECT_EQ(resaved.chunks, golden.chunks);
}

TEST_F(VectorIndexTest, RejectHeaderMMismatch) {
  auto golden = MultiLayerGolden();
  auto h = GetHeader(golden);
  h.set_m(kM + 1);
  SetHeader(&golden, h);
  ExpectReject(std::move(golden), "header M does not match");
}

TEST_F(VectorIndexTest, RejectHeaderMaxM0Mismatch) {
  auto golden = MultiLayerGolden();
  auto h = GetHeader(golden);
  h.set_max_m_0(2 * kM + 1);
  SetHeader(&golden, h);
  ExpectReject(std::move(golden), "maxM0 does not equal 2*M");
}

TEST_F(VectorIndexTest, RejectHeaderEnterpointOutOfRange) {
  auto golden = MultiLayerGolden();
  auto h = GetHeader(golden);
  h.set_enterpoint_node(h.curr_element_count());  // == cur, out of range
  SetHeader(&golden, h);
  ExpectReject(std::move(golden), "enterpoint_node is out of range");
}

TEST_F(VectorIndexTest, RejectHeaderMaxLevelTooLarge) {
  auto golden = MultiLayerGolden();
  auto h = GetHeader(golden);
  h.set_max_level(1000);
  SetHeader(&golden, h);
  ExpectReject(std::move(golden), "max level above expected range");
}

TEST_F(VectorIndexTest, RejectHeaderMaxLevelEntryPointMismatch) {
  auto golden = MultiLayerGolden();
  auto h = GetHeader(golden);
  h.set_max_level(100);
  SetHeader(&golden, h);
  // A max_level inconsistent with the actual per-element levels is caught by
  // the global entry-point invariant (the entry point must be a tallest node).
  ExpectReject(std::move(golden), "enterpoint node is not at max_level");
}

TEST_F(VectorIndexTest, RejectHeaderSerializeSizeMismatch) {
  auto golden = MultiLayerGolden();
  auto h = GetHeader(golden);
  h.set_serialize_size_data_per_element(h.serialize_size_data_per_element() +
                                        1);
  SetHeader(&golden, h);
  ExpectReject(std::move(golden), "serialized element size is inconsistent");
}

TEST_F(VectorIndexTest, RejectHeaderOffsetLevel0Nonzero) {
  auto golden = MultiLayerGolden();
  auto h = GetHeader(golden);
  h.set_offset_level_0(8);
  SetHeader(&golden, h);
  ExpectReject(std::move(golden), "offset_level_0 must be 0");
}

TEST_F(VectorIndexTest, RejectHeaderMultInconsistentWithM) {
  auto golden = MultiLayerGolden();
  auto h = GetHeader(golden);
  h.set_mult(0.5);
  SetHeader(&golden, h);
  ExpectReject(std::move(golden), "mult is inconsistent with M");
}

TEST_F(VectorIndexTest, RejectLevel0ChunkWrongSize) {
  auto golden = MultiLayerGolden();
  golden.chunks[1].resize(kElemChunkBytes - 1);  // truncate element 0's chunk
  ExpectReject(std::move(golden), "level-0 element chunk has the wrong size");
}

TEST_F(VectorIndexTest, RejectLevel0CountTooLarge) {
  auto golden = MultiLayerGolden();
  PokeAt<uint16_t>(&golden.chunks[1], 0, 2 * kM + 1);  // count > maxM0_
  ExpectReject(std::move(golden), "level-0 neighbor count exceeds 2*M");
}

TEST_F(VectorIndexTest, RejectLevel0NeighborOutOfRange) {
  auto golden = MultiLayerGolden();
  PokeAt<uint16_t>(&golden.chunks[2], 0, 1);        // element 1: count = 1
  PokeAt<uint32_t>(&golden.chunks[2], kU32, 9999);  // neighbor[0] out of range
  ExpectReject(std::move(golden), "level-0 neighbor id out of range");
}

TEST_F(VectorIndexTest, RejectDuplicateLiveLabel) {
  auto golden = MultiLayerGolden();
  auto label0 = PeekAt<hnswlib::labeltype>(golden.chunks[1], kLabelOff);
  PokeAt<hnswlib::labeltype>(&golden.chunks[3], kLabelOff,
                             label0);  // element 2 dup
  ExpectReject(std::move(golden), "duplicate live label in index");
}

TEST_F(VectorIndexTest, RejectSizeChunkWrongSize) {
  auto golden = MultiLayerGolden();
  auto g = AnalyzeGolden(golden);
  golden.chunks[g.size_chunk[g.enterpoint]].resize(4);  // not sizeof(size_t)
  ExpectReject(std::move(golden), "link-list size chunk has the wrong size");
}

TEST_F(VectorIndexTest, RejectLinkListSizeNotMultiple) {
  auto golden = MultiLayerGolden();
  auto g = AnalyzeGolden(golden);
  PokeAt<uint64_t>(&golden.chunks[g.size_chunk[g.enterpoint]], 0,
                   2 * kStride + 1);
  ExpectReject(std::move(golden), "not a multiple of the stride");
}

TEST_F(VectorIndexTest, RejectElementLevelExceedsMaxLevel) {
  auto golden = MultiLayerGolden();
  auto g = AnalyzeGolden(golden);
  // Declare level 3 (> maxlevel 2) for the entry point.
  PokeAt<uint64_t>(&golden.chunks[g.size_chunk[g.enterpoint]], 0, 3 * kStride);
  ExpectReject(std::move(golden), "element level exceeds max_level");
}

TEST_F(VectorIndexTest, RejectUpperChunkWrongSize) {
  auto golden = MultiLayerGolden();
  auto g = AnalyzeGolden(golden);
  golden.chunks[g.data_chunk[g.enterpoint]].resize(
      kStride);  // declared 2 levels
  ExpectReject(std::move(golden), "upper-level link-list chunk has the wrong");
}

TEST_F(VectorIndexTest, RejectUpperCountTooLarge) {
  auto golden = MultiLayerGolden();
  auto g = AnalyzeGolden(golden);
  PokeAt<uint16_t>(&golden.chunks[g.data_chunk[g.enterpoint]], 0,
                   kM + 1);  // level 1
  ExpectReject(std::move(golden), "upper-level neighbor count exceeds M");
}

TEST_F(VectorIndexTest, RejectUpperNeighborOutOfRange) {
  auto golden = MultiLayerGolden();
  auto g = AnalyzeGolden(golden);
  PokeAt<uint16_t>(&golden.chunks[g.data_chunk[g.enterpoint]], 0, 1);
  PokeAt<uint32_t>(&golden.chunks[g.data_chunk[g.enterpoint]], kU32, 9999);
  ExpectReject(std::move(golden), "upper-level neighbor id out of range");
}

TEST_F(VectorIndexTest, RejectUpperNeighborAbsentAtLevel) {
  auto golden = MultiLayerGolden();
  auto g = AnalyzeGolden(golden);
  // Entry point's level-2 list -> element 1, which exists only at level 1.
  PokeAt<uint16_t>(&golden.chunks[g.data_chunk[g.enterpoint]], kStride, 1);
  PokeAt<uint32_t>(&golden.chunks[g.data_chunk[g.enterpoint]], kStride + kU32,
                   1);
  ExpectReject(std::move(golden), "neighbor is absent at that level");
}

TEST_F(VectorIndexTest, RejectEntrypointNotMaxLevel) {
  auto golden = MultiLayerGolden();
  auto g = AnalyzeGolden(golden);
  // Demote the entry point to level 1 while the header still claims maxlevel 2.
  PokeAt<uint64_t>(&golden.chunks[g.size_chunk[g.enterpoint]], 0, kStride);
  golden.chunks[g.data_chunk[g.enterpoint]].resize(kStride);
  ExpectReject(std::move(golden), "enterpoint node is not at max_level");
}

TEST_F(VectorIndexTest, ValidationDisabledBypassesChecks) {
  auto golden = MultiLayerGolden();
  PokeAt<uint16_t>(&golden.chunks[2], 0, 1);  // element 1: count = 1
  PokeAt<uint32_t>(&golden.chunks[2], kU32,
                   1);  // neighbor[0] == self (a self-loop)
  // Enabled: rejected. Disabled: loads (the self-loop is not memory-unsafe).
  EXPECT_FALSE(LoadGolden(golden, kGoldenMax, /*validate=*/true).ok());
  VMSDK_EXPECT_OK(LoadGolden(golden, kGoldenMax, /*validate=*/false));
}

// A vector's cosine distance to itself is 0 only up to rounding, and it is
// reported as computed, bounded below at 0. So, as on Redis, radius 0 keeps
// the self-match only when rounding does not make its distance positive; a
// match it does keep is at exactly 0.
TEST_F(VectorIndexTest, SearchRangeRadiusZeroCosineCompatibility) {
  const int kDim = 8;
  const int kVecCount = 5;
  const int kInitCap = 64;

  auto hnsw_index = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDim, data_model::DISTANCE_METRIC_COSINE,
                                 kInitCap, /*m=*/16, /*ef_construction=*/200,
                                 /*ef_runtime=*/200),
      "attribute_identifier_1",
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
  ASSERT_TRUE(hnsw_index.ok());

  auto flat_index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDim, data_model::DISTANCE_METRIC_COSINE,
                                 kInitCap, /*block_size=*/64),
      "attribute_identifier_1",
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
  ASSERT_TRUE(flat_index.ok());

  auto vectors = DeterministicallyGenerateVectors(kVecCount, kDim, 10.0);
  for (int i = 0; i < kVecCount; ++i) {
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**hnsw_index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(**flat_index, IndexToKey(i),
                                                   VectorToStr(vectors[i])));
  }

  for (int i = 0; i < kVecCount; ++i) {
    absl::string_view query = VectorToStr(vectors[i]);
    for (VectorBase *index : {static_cast<VectorBase *>(hnsw_index->get()),
                              static_cast<VectorBase *>(flat_index->get())}) {
      auto zero = index->SearchRange(query, {.radius = 0.0f, .epsilon = 0.01f},
                                     CancelNever());
      ASSERT_TRUE(zero.ok()) << zero.status();
      auto near = index->SearchRange(query, {.radius = 1e-6f, .epsilon = 0.01f},
                                     CancelNever());
      ASSERT_TRUE(near.ok()) << near.status();
      ASSERT_EQ(near->neighbors.size(), 1u)
          << "missed the self-match of vector " << i;
      EXPECT_EQ(near->neighbors[0].external_id->Str(), IndexToKey(i)->Str());
      const float self_distance = near->neighbors[0].distance;
      EXPECT_GE(self_distance, 0.0f);
      EXPECT_EQ(zero->neighbors.size(), self_distance == 0.0f ? 1u : 0u)
          << "vector " << i << " self distance " << self_distance;
    }
  }
}

// COSINE VECTOR_RANGE reports distances as computed. A tolerance window of
// dims * FLT_EPSILON around 0 (1.8e-4 at 1536 dims) reported both
// near-duplicates below as 0, leaving which one ranks first to the key, and
// kept the farther one at radius 5e-5.
TEST_F(VectorIndexTest, SearchRangeCosineNearDuplicatesHighDims) {
  const int kDim = 1536;
  auto dot = [](const auto &a, const auto &b) {
    double sum = 0.0;
    for (size_t i = 0; i < a.size(); ++i) {
      sum += static_cast<double>(a[i]) * static_cast<double>(b[i]);
    }
    return sum;
  };
  // A unit vector q, and a unit vector w orthogonal to it.
  std::vector<double> q(kDim);
  std::vector<double> w(kDim);
  for (int i = 0; i < kDim; ++i) {
    q[i] = std::sin(0.37 * i + 1.0);
    w[i] = std::cos(1.13 * i + 0.5);
  }
  const double q_norm = std::sqrt(dot(q, q));
  for (auto &x : q) {
    x /= q_norm;
  }
  const double w_on_q = dot(w, q);
  for (int i = 0; i < kDim; ++i) {
    w[i] -= w_on_q * q[i];
  }
  const double w_norm = std::sqrt(dot(w, w));
  for (auto &x : w) {
    x /= w_norm;
  }
  // (1 - d) q + sqrt(1 - (1 - d)^2) w is at cosine distance d from q.
  auto at_distance = [&](double d) {
    const double c = 1.0 - d;
    const double s = std::sqrt(1.0 - c * c);
    std::vector<float> v(kDim);
    for (int i = 0; i < kDim; ++i) {
      v[i] = static_cast<float>(c * q[i] + s * w[i]);
    }
    return v;
  };
  const std::vector<float> query_vec = at_distance(0.0);
  absl::string_view query = VectorToStr(query_vec);
  // Key 0 is the nearer near-duplicate, key 1 the farther one.
  const std::vector<std::vector<float>> docs = {at_distance(2e-5),
                                                at_distance(1.4e-4)};
  auto true_distance = [&](int i) {
    return 1.0 - dot(docs[i], query_vec) / std::sqrt(dot(docs[i], docs[i]) *
                                                     dot(query_vec, query_vec));
  };

  auto hnsw_index = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDim, data_model::DISTANCE_METRIC_COSINE,
                                 /*initial_cap=*/16, /*m=*/16,
                                 /*ef_construction=*/200, /*ef_runtime=*/200),
      "attribute_identifier_1",
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
  ASSERT_TRUE(hnsw_index.ok());
  auto flat_index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDim, data_model::DISTANCE_METRIC_COSINE,
                                 /*initial_cap=*/16, /*block_size=*/16),
      "attribute_identifier_1",
      data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
  ASSERT_TRUE(flat_index.ok());

  for (VectorBase *index : {static_cast<VectorBase *>(hnsw_index->get()),
                            static_cast<VectorBase *>(flat_index->get())}) {
    for (int i = 0; i < 2; ++i) {
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index, IndexToKey(i),
                                                     VectorToStr(docs[i])));
    }
    auto both = index->SearchRange(query, {.radius = 0.01f, .epsilon = 0.01f},
                                   CancelNever());
    ASSERT_TRUE(both.ok()) << both.status();
    ASSERT_EQ(both->neighbors.size(), 2u);
    for (const auto &n : both->neighbors) {
      const int i = n.external_id->Str() == IndexToKey(0)->Str() ? 0 : 1;
      EXPECT_NEAR(n.distance, true_distance(i), 1e-5) << "key " << i;
    }
    for (int i = 0; i < 2; ++i) {
      auto within = index->IsWithinVectorRange(IndexToKey(i), query, 0.01f);
      ASSERT_TRUE(within.ok()) << within.status();
      ASSERT_TRUE(within->has_value()) << "key " << i;
      EXPECT_NEAR(**within, true_distance(i), 1e-5) << "key " << i;
    }

    auto nearer = index->SearchRange(query, {.radius = 5e-5f, .epsilon = 0.01f},
                                     CancelNever());
    ASSERT_TRUE(nearer.ok()) << nearer.status();
    ASSERT_EQ(nearer->neighbors.size(), 1u);
    EXPECT_EQ(nearer->neighbors[0].external_id->Str(), IndexToKey(0)->Str());
    for (int i = 0; i < 2; ++i) {
      auto within = index->IsWithinVectorRange(IndexToKey(i), query, 5e-5f);
      ASSERT_TRUE(within.ok()) << within.status();
      EXPECT_EQ(within->has_value(), i == 0) << "key " << i;
    }
  }
}

// A NaN or infinite component in the stored or the query vector makes the
// distance non-finite. As on Redis, a NaN or +inf distance is within no
// radius, and neither is any non-finite COSINE distance, while an IP distance
// of -inf is within every radius and reported as -inf. An infinite radius
// reaches VectorBase as the largest float. Under -ffast-math the radius
// comparison admitted NaN distances at every radius, and std::clamp turned a
// non-finite COSINE distance into 0 or 2.
TEST_F(VectorIndexTest, SearchRangeNonFiniteDistance) {
  const int kDim = 4;
  auto from_bits = [](uint32_t bits) {
    float f;
    std::memcpy(&f, &bits, sizeof(f));
    return f;
  };
  auto is_neg_inf = [](float f) {
    uint32_t bits;
    std::memcpy(&bits, &f, sizeof(bits));
    return bits == 0xff800000u;
  };
  const float kNaN = from_bits(0x7fc00000u);
  const float kNegNaN = from_bits(0xffc00000u);
  const float kInf = from_bits(0x7f800000u);
  const float kMaxFloat = from_bits(0x7f7fffffu);
  // Keys 0 and 1 are at distance 0 and 1 (2 for L2) from {1, 0, 0, 0}. Every
  // distance of keys 2 to 5 to it is non-finite; for IP, key 4 is at -inf and
  // key 5 at +inf.
  const std::vector<std::vector<float>> docs = {
      {1, 0, 0, 0},       {0, 1, 0, 0},    {kNaN, 0, 0, 0},
      {0, 1, 0, kNegNaN}, {kInf, 0, 0, 0}, {-kInf, 0, 0, 0}};
  struct Case {
    const char *name;
    std::vector<float> query;
    // Keys within the radius at a finite distance: key 0 always, key 1 when
    // the radius exceeds 1.
    bool finite_matches;
    // Keys at an IP distance of -inf.
    std::vector<int> ip_neg_inf;
  };
  // Every distance to the NaN query is NaN. To the infinite one, the IP
  // distance of keys 0 and 4 is -inf, and every other distance is NaN or +inf.
  const std::vector<Case> cases = {{"finite", {1, 0, 0, 0}, true, {4}},
                                   {"nan", {1, 0, kNaN, 0}, false, {}},
                                   {"inf", {kInf, 0, 0, 0}, false, {0, 4}}};
  for (auto metric :
       {data_model::DISTANCE_METRIC_L2, data_model::DISTANCE_METRIC_IP,
        data_model::DISTANCE_METRIC_COSINE}) {
    auto hnsw_index = VectorHNSW<float>::Create(
        CreateHNSWVectorIndexProto(kDim, metric, /*initial_cap=*/16, /*m=*/16,
                                   /*ef_construction=*/200,
                                   /*ef_runtime=*/200),
        "attribute_identifier_1",
        data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
    ASSERT_TRUE(hnsw_index.ok());
    auto flat_index = VectorFlat<float>::Create(
        CreateFlatVectorIndexProto(kDim, metric, /*initial_cap=*/16,
                                   /*block_size=*/16),
        "attribute_identifier_1",
        data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
    ASSERT_TRUE(flat_index.ok());
    for (VectorBase *index : {static_cast<VectorBase *>(hnsw_index->get()),
                              static_cast<VectorBase *>(flat_index->get())}) {
      for (int i = 0; i < static_cast<int>(docs.size()); ++i) {
        VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index, IndexToKey(i),
                                                       VectorToStr(docs[i])));
      }
      for (const auto &c : cases) {
        absl::string_view query = VectorToStr(c.query);
        for (float radius : {0.5f, 2.0f, kMaxFloat}) {
          auto result = index->SearchRange(
              query, {.radius = radius, .epsilon = 0.01f}, CancelNever());
          ASSERT_TRUE(result.ok()) << result.status();
          absl::flat_hash_map<std::string, float> found;
          for (const auto &n : result->neighbors) {
            found[n.external_id->Str()] = n.distance;
          }
          for (int i = 0; i < static_cast<int>(docs.size()); ++i) {
            const bool neg_inf =
                metric == data_model::DISTANCE_METRIC_IP &&
                std::find(c.ip_neg_inf.begin(), c.ip_neg_inf.end(), i) !=
                    c.ip_neg_inf.end();
            const bool expected =
                neg_inf ||
                (c.finite_matches && (i == 0 || (i == 1 && radius > 1.0f)));
            const std::string key(IndexToKey(i)->Str());
            EXPECT_EQ(found.contains(key), expected)
                << "metric " << metric << " query " << c.name << " radius "
                << radius << " key " << i;
            if (neg_inf && found.contains(key)) {
              EXPECT_TRUE(is_neg_inf(found[key])) << found[key];
            }
            auto within =
                index->IsWithinVectorRange(IndexToKey(i), query, radius);
            ASSERT_TRUE(within.ok()) << within.status();
            EXPECT_EQ(within->has_value(), expected)
                << "metric " << metric << " query " << c.name << " radius "
                << radius << " key " << i;
            if (neg_inf && within->has_value()) {
              EXPECT_TRUE(is_neg_inf(**within)) << **within;
            }
          }
        }
      }
    }
  }
}

// An exact antipode, -s * v, is at cosine distance 2, which rounding can
// compute as just above 2. The distance is bounded to [0, 2], so radius 2
// covers every vector, as it does on Redis.
TEST_F(VectorIndexTest, SearchRangeCosineRadiusTwoKeepsAntipodes) {
  const int kVecCount = 20;
  for (int dim : {2, 3, 8, 16, 128, 384, 1536}) {
    auto hnsw_index = VectorHNSW<float>::Create(
        CreateHNSWVectorIndexProto(dim, data_model::DISTANCE_METRIC_COSINE,
                                   kVecCount, /*m=*/16,
                                   /*ef_construction=*/200,
                                   /*ef_runtime=*/200),
        "attribute_identifier_1",
        data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
    ASSERT_TRUE(hnsw_index.ok());
    auto flat_index = VectorFlat<float>::Create(
        CreateFlatVectorIndexProto(dim, data_model::DISTANCE_METRIC_COSINE,
                                   kVecCount, /*block_size=*/kVecCount),
        "attribute_identifier_1",
        data_model::AttributeDataType::ATTRIBUTE_DATA_TYPE_HASH, 0);
    ASSERT_TRUE(flat_index.ok());

    std::vector<std::vector<float>> vectors(kVecCount, std::vector<float>(dim));
    for (int i = 0; i < kVecCount; ++i) {
      for (int j = 0; j < dim; ++j) {
        vectors[i][j] = static_cast<float>(std::sin(0.7 * j + 1.3 * i + 0.1));
      }
    }
    for (VectorBase *index : {static_cast<VectorBase *>(hnsw_index->get()),
                              static_cast<VectorBase *>(flat_index->get())}) {
      for (int i = 0; i < kVecCount; ++i) {
        VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
            *index, IndexToKey(i), VectorToStr(vectors[i])));
      }
      for (int i = 0; i < kVecCount; ++i) {
        const float scale = 0.25f + 0.5f * static_cast<float>(i);
        std::vector<float> antipode(dim);
        for (int j = 0; j < dim; ++j) {
          antipode[j] = -scale * vectors[i][j];
        }
        absl::string_view query = VectorToStr(antipode);
        auto result = index->SearchRange(
            query, {.radius = 2.0f, .epsilon = 0.01f}, CancelNever());
        ASSERT_TRUE(result.ok()) << result.status();
        EXPECT_EQ(result->neighbors.size(), static_cast<size_t>(kVecCount))
            << "dim " << dim << " vector " << i;
        auto within = index->IsWithinVectorRange(IndexToKey(i), query, 2.0f);
        ASSERT_TRUE(within.ok()) << within.status();
        ASSERT_TRUE(within->has_value()) << "dim " << dim << " vector " << i;
        EXPECT_LE(**within, 2.0f);
        EXPECT_NEAR(**within, 2.0f, 1e-6f);
      }
    }
  }
}

// The results the range walk keeps within the shell do not take room from the
// ef beam, even when they and the beam together exceed the result cap. With M
// 2, the graph is the path start - b1 - b2 - b3 - target and start is the entry
// point. Squared distances from the query: start and target 0.81, in the radius
// 1; then b1 1.105, b2 1.21 and b3 1.4125, each farther than the one before, so
// none improves the beam and only an ef of 3 admits all three. A cap of 3 holds
// both keys in range, so the walk must reach target as under the default cap.
TEST_F(SearchRangeFp32, HnswRangeBeamKeepsEfBesideShellResultsAtTheCap)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto created = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDims, data_model::DISTANCE_METRIC_L2, 5,
                                 /*m=*/2, 200, /*ef_runtime=*/1),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(created.ok()) << created.status();
  auto &index = **created;
  const std::pair<const char *, std::pair<float, float>> kKeys[] = {
      {"start", {-0.9f, 0.0f}},
      {"b1", {-0.45f, 0.95f}},
      {"b2", {0.0f, 1.1f}},
      {"b3", {0.45f, 1.1f}},
      {"target", {0.9f, 0.0f}}};
  for (const auto &[key, xy] : kKeys) {
    std::vector<float> v(kDims, 0.0f);
    v[0] = xy.first;
    v[1] = xy.second;
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
        index, StringInternStore::Intern(key), Bytes(v)));
  }
  const std::string query = Bytes(std::vector<float>(kDims, 0.0f));
  constexpr float kRadius = 1.0f;
  const auto expected = PerKeyReference(index, query, kRadius);
  ASSERT_EQ(expected.size(), 2u);

  auto &fetch_cap = options::GetMaxNonVectorSearchResultsFetched();
  const auto saved_cap = fetch_cap.GetValue();
  absl::Cleanup restore = [&] {
    VMSDK_EXPECT_OK(fetch_cap.SetValue(saved_cap));
  };
  auto search = [&](size_t ef, bool &truncated, int &polls) {
    auto counting = std::make_shared<CountingToken>();
    cancel::Token token = counting;
    auto searched = index.SearchRange(
        query, {.radius = kRadius, .epsilon = 0.01f, .ef_runtime = ef}, token);
    EXPECT_TRUE(searched.ok()) << searched.status();
    polls = counting->polls;
    if (!searched.ok()) {
      return std::map<std::string, float>{};
    }
    truncated = searched->truncated;
    return ToMap(searched->neighbors);
  };
  bool truncated = true;
  int polls = 0;
  EXPECT_EQ(search(/*ef=*/3, truncated, polls), expected);
  EXPECT_EQ(search(/*ef=*/2, truncated, polls).size(), 1u)
      << "an ef of 2 reached both keys: the walk does not start at start (the "
         "level generator draws differently) or the beam does not stop it";

  VMSDK_EXPECT_OK(fetch_cap.SetValue(3));
  EXPECT_EQ(search(/*ef=*/3, truncated, polls), expected);
  EXPECT_FALSE(truncated);
  // One poll per expanded node and one after the walk; the exact scan would
  // add one per key.
  EXPECT_LE(polls, std::size(kKeys) + 1)
      << "the walk entered the bounded exact fallback";
}

// Deletes racing with inserts that rehash label_lookup_.
TEST_F(VectorIndexTest, HNSWConcurrentAddAndRemove)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kThreads = 16;
  constexpr int kKeysPerThread = 2000;
  constexpr int kDeleteLag = 64;
  constexpr int kDeleteEvery = 4;
  constexpr int kDim = 4;
  constexpr int kTotal = kThreads * kKeysPerThread;
  auto index = VectorHNSW<float>::Create(
      CreateHNSWVectorIndexProto(kDim, data_model::DISTANCE_METRIC_L2,
                                 /*initial_cap=*/kTotal, /*m=*/4,
                                 /*ef_construction=*/16, /*ef_runtime=*/16),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());
  // DeterministicallyGenerateVectors is collinear, which makes inserts slow.
  std::mt19937 rng(42);
  std::uniform_real_distribution<float> dist(0.0f, 1.0f);
  std::vector<std::vector<float>> vectors(kTotal, std::vector<float>(kDim));
  for (auto &v : vectors) {
    for (auto &x : v) x = dist(rng);
  }
  std::vector<InternedStringPtr> keys;
  keys.reserve(kTotal);
  for (int i = 0; i < kTotal; ++i) {
    keys.push_back(IndexToKey(i));
  }
  auto attr = StringInternStore::Intern(attribute_identifier);

  std::vector<std::thread> threads;
  std::atomic<int> failures{0};
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t]() {
      for (int j = 0; j < kKeysPerThread; ++j) {
        int i = j * kThreads + t;
        auto added = (*index)->AddRecord(
            keys[i], testing_infra::MakeVectorAttributeData(
                         keys[i], attr, VectorToStr(vectors[i])));
        if (!added.ok()) ++failures;
        // Inserts get slow if most of the graph is deleted.
        if (j >= kDeleteLag && (j - kDeleteLag) % kDeleteEvery == 0) {
          int old = (j - kDeleteLag) * kThreads + t;
          if (!(*index)->RemoveRecord(keys[old], DeletionType::kRecord).ok()) {
            ++failures;
          }
        }
      }
    });
  }
  for (auto &th : threads) {
    th.join();
  }
  EXPECT_EQ(failures.load(), 0);
  constexpr int kDeletedPerThread =
      (kKeysPerThread - kDeleteLag + kDeleteEvery - 1) / kDeleteEvery;
  EXPECT_EQ((*index)->GetTrackedKeyCount(),
            static_cast<size_t>(kTotal - kThreads * kDeletedPerThread));
}

// Modifies racing with removes that compact FLAT slots.
TEST_F(VectorIndexTest, FlatConcurrentModifyAndRemove)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  constexpr int kThreads = 16;
  constexpr int kRounds = 32000;
  constexpr int kDim = 4;
  auto index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(kDim, data_model::DISTANCE_METRIC_L2,
                                 /*initial_cap=*/2 * kRounds, kBlockSize),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());
  std::mt19937 rng(42);
  std::uniform_real_distribution<float> dist(0.0f, 1.0f);
  auto random_vectors = [&](int n) {
    std::vector<std::vector<float>> vs(n, std::vector<float>(kDim));
    for (auto &v : vs) {
      for (auto &x : v) x = dist(rng);
    }
    return vs;
  };
  auto initial = random_vectors(kRounds);
  auto modified = random_vectors(kRounds);
  auto fillers = random_vectors(kRounds);
  std::vector<InternedStringPtr> keys;
  std::vector<InternedStringPtr> filler_keys;
  for (int i = 0; i < kRounds; ++i) {
    keys.push_back(IndexToKey(i));
    filler_keys.push_back(IndexToKey(kRounds + i));
  }
  auto attr = StringInternStore::Intern(attribute_identifier);
  auto add = [&](const InternedStringPtr &key, const std::vector<float> &v) {
    return (*index)
        ->AddRecord(key, testing_infra::MakeVectorAttributeData(key, attr,
                                                                VectorToStr(v)))
        .ok();
  };
  for (int i = 0; i < kRounds; ++i) {
    ASSERT_TRUE(add(filler_keys[i], fillers[i]));
  }

  // A new key lands in the last slot, where a concurrent remove of a filler
  // can move it while it is being modified.
  std::vector<std::thread> threads;
  std::atomic<int> failures{0};
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t]() {
      for (int i = t; i < kRounds; i += kThreads) {
        if (!add(keys[i], initial[i]) ||
            !(*index)
                 ->ModifyRecord(keys[i],
                                testing_infra::MakeVectorAttributeData(
                                    keys[i], attr, VectorToStr(modified[i])))
                 .ok() ||
            !(*index)
                 ->RemoveRecord(filler_keys[i], DeletionType::kRecord)
                 .value_or(false)) {
          ++failures;
        }
      }
    });
  }
  for (auto &th : threads) {
    th.join();
  }
  EXPECT_EQ(failures.load(), 0);
  int stale = 0;
  for (int i = 0; i < kRounds; ++i) {
    auto stored = (*index)->GetVectorDuringSearch(keys[i]);
    ASSERT_TRUE(stored.ok());
    if (std::memcmp(stored->data(), modified[i].data(), kDim * sizeof(float)) !=
        0) {
      ++stale;
    }
  }
  EXPECT_EQ(stale, 0);
}

absl::string_view AsBytes(const std::vector<double> &v) {
  return {reinterpret_cast<const char *>(v.data()), v.size() * sizeof(double)};
}

TEST(VectorRecordTest, FloatHeaderLayout) {
  const std::vector<double> v = {1.5, -2.5};
  auto record = VectorRecord::Construct(AsBytes(v), 0.25f, nullptr);
  const char *data = record.GetRawVector();

  uint32_t ref_count;
  float magnitude;
  std::memcpy(&ref_count, data - 8, sizeof(ref_count));
  std::memcpy(&magnitude, data - 4, sizeof(magnitude));
  EXPECT_EQ(ref_count, 1u);
  EXPECT_EQ(magnitude, 0.25f);
  EXPECT_EQ(record.GetReciprocalMagnitude(), 0.25);
  EXPECT_EQ(TypedVectorRecord<float>::ReciprocalMagnitudeOf(data), 0.25f);
  EXPECT_EQ(std::memcmp(data, v.data(), AsBytes(v).size()), 0);
}

TEST(VectorRecordTest, DoubleHeaderKeepsDoublePrecision) {
  const std::vector<double> v = {1.5, -2.5};
  const double kMagnitude = 1.0 / 3.0;
  ASSERT_NE(static_cast<double>(static_cast<float>(kMagnitude)), kMagnitude);
  auto record =
      VectorRecord::Construct<double>(AsBytes(v), kMagnitude, nullptr);
  const char *data = record.GetRawVector();

  EXPECT_EQ(reinterpret_cast<uintptr_t>(data) % alignof(double), 0u);
  EXPECT_EQ(record.RefCount(), 1u);
  EXPECT_EQ(record.GetReciprocalMagnitude(), kMagnitude);
  TypedVectorRecord<double> typed(record);
  EXPECT_EQ(typed.GetReciprocalMagnitude(), kMagnitude);
  EXPECT_EQ(TypedVectorRecord<double>::ReciprocalMagnitudeOf(data), kMagnitude);
  EXPECT_EQ(record.RefCount(), 2u);
  EXPECT_EQ(std::memcmp(data, v.data(), AsBytes(v).size()), 0);
}

TEST(VectorRecordTest, ZeroMagnitudeDefaultsToOne) {
  const std::vector<double> v = {0.0, 0.0};
  EXPECT_EQ(VectorRecord::Construct(AsBytes(v), 0.0f, nullptr)
                .GetReciprocalMagnitude(),
            1.0);
  EXPECT_EQ(VectorRecord::Construct<double>(AsBytes(v), 0.0, nullptr)
                .GetReciprocalMagnitude(),
            1.0);
}

template <typename MagnitudeT>
void ExpectReleaseFreesAllocationStart() {
  constexpr size_t kHeaderSize =
      TypedVectorRecord<MagnitudeT>::kStorageHeaderSize;
  const std::vector<double> v = {1.5, -2.5};
  auto allocator = CREATE_UNIQUE_PTR(FixedSizeAllocator,
                                     kHeaderSize + AsBytes(v).size(), true);
  // Keeps the chunk from being returned when the record below is freed.
  auto pin =
      VectorRecord::Construct<MagnitudeT>(AsBytes(v), 1, allocator.get());
  const char *data;
  {
    auto record =
        VectorRecord::Construct<MagnitudeT>(AsBytes(v), 1, allocator.get());
    data = record.GetRawVector();
    EXPECT_EQ(VectorRecord(record).RefCount(), 2u);
    EXPECT_EQ(record.RefCount(), 1u);
    EXPECT_EQ(allocator->ActiveAllocations(), 2u);
  }
  EXPECT_EQ(allocator->ActiveAllocations(), 1u);
  // The freed entry must be the start of the allocation, not a pointer into it.
  char *reused = allocator->Allocate();
  EXPECT_EQ(reused, data - kHeaderSize);
  Allocator::Free(reused);
}

TEST(VectorRecordTest, ReleaseFreesAllocationStartFloat) {
  ExpectReleaseFreesAllocationStart<float>();
}

TEST(VectorRecordTest, ReleaseFreesAllocationStartDouble) {
  ExpectReleaseFreesAllocationStart<double>();
}

TEST_F(VectorIndexTest, Fp64NormalizeStringAttributeKeepsDoublePrecision) {
  auto index = VectorFlat<double>::Create(
      CreateFlatVectorIndexProto(2, data_model::DISTANCE_METRIC_L2, 10, 10),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());
  auto normalized = index.value()->NormalizeStringAttribute(
      vmsdk::MakeUniqueValkeyString("[0.1, -2.5]"));
  ASSERT_NE(normalized, nullptr);
  const std::vector<double> expected = {0.1, -2.5};
  EXPECT_EQ(vmsdk::ToStringView(normalized.get()), AsBytes(expected));
}

TEST_F(VectorIndexTest, Fp64ConstructRecordKeepsDoubleMagnitude) {
  auto index = VectorFlat<double>::Create(
      CreateFlatVectorIndexProto(2, data_model::DISTANCE_METRIC_COSINE, 10, 10),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());
  const std::vector<double> v = {3.0, 0.0};
  auto record = index.value()->ConstructRecord(AsBytes(v), nullptr);
  EXPECT_EQ(record.GetReciprocalMagnitude(), 1.0 / 3.0);
  EXPECT_EQ(
      TypedVectorRecord<double>::ReciprocalMagnitudeOf(record.GetRawVector()),
      1.0 / 3.0);
}

// The two stored vectors are identical once rounded to float, so only an
// index that keeps the elements, magnitudes and distances in double can tell
// which one is nearer. On a tie the lower label, key 1, would be returned.
class Fp64IndexRankingTest : public VectorIndexTest {
 protected:
  void ExpectNearerVectorWins(
      data_model::DistanceMetric metric, const std::vector<double> &farther,
      const std::vector<double> &nearer,
      const std::vector<double> &query) ABSL_NO_THREAD_SAFETY_ANALYSIS {
    auto flat = VectorFlat<double>::Create(
        CreateFlatVectorIndexProto(4, metric, 10, 10), attribute_identifier,
        attribute_data_type, 0);
    auto hnsw = VectorHNSW<double>::Create(
        CreateHNSWVectorIndexProto(4, metric, 10, kM, kEFConstruction,
                                   kEFRuntime),
        attribute_identifier, attribute_data_type, 0);
    ASSERT_TRUE(flat.ok() && hnsw.ok());
    for (VectorBase *index : {static_cast<VectorBase *>(flat.value().get()),
                              static_cast<VectorBase *>(hnsw.value().get())}) {
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index, IndexToKey(1),
                                                     AsBytes(farther)));
      VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index, IndexToKey(2),
                                                     AsBytes(nearer)));
      auto knn = index->Search(AsBytes(query), 1, CancelNever());
      ASSERT_TRUE(knn.ok()) << knn.status();
      ASSERT_EQ(knn->size(), 1u);
      EXPECT_EQ((*knn)[0].external_id->Str(), IndexToKey(2)->Str());
    }
  }
};

TEST_F(Fp64IndexRankingTest, L2RanksBeyondFloatPrecision) {
  ExpectNearerVectorWins(data_model::DISTANCE_METRIC_L2,
                         {1.0 + 3e-12, 0.0, 0.0, 0.0},
                         {1.0 + 1e-12, 0.0, 0.0, 0.0}, {1.0, 0.0, 0.0, 0.0});
}

TEST_F(Fp64IndexRankingTest, CosineRanksBeyondFloatPrecision) {
  ExpectNearerVectorWins(data_model::DISTANCE_METRIC_COSINE,
                         {1.0, 3e-6, 0.0, 0.0}, {1.0, 1e-6, 0.0, 0.0},
                         {1.0, 0.0, 0.0, 0.0});
}

// The distance a FLOAT64 index reports keeps double precision all the way to
// the Neighbor, and agrees with RecomputeDistance.
TEST_F(RecomputeDistanceFp64, KeepsFp64Precision)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto index = MakeIndex(data_model::DISTANCE_METRIC_L2);
  ASSERT_TRUE(index.ok());
  const std::string stored = Bytes({0.0f, 0.0f, 0.0f, 0.0f});
  const std::string query = Bytes({1.0f, 1e-6f, 0.0f, 0.0f});
  VMSDK_EXPECT_OK(
      testing_infra::AddVectorRecord(*index.value(), IndexToKey(1), stored));

  auto search = index.value()->Search(query, 1, CancelNever());
  ASSERT_TRUE(search.ok());
  ASSERT_EQ(search.value().size(), 1u);
  auto recomputed = index.value()->RecomputeDistance(stored, query);
  ASSERT_TRUE(recomputed.ok());

  // The distance is 1 + ~1e-12, which float would round to exactly 1.
  EXPECT_NE(*recomputed, static_cast<double>(static_cast<float>(*recomputed)));
  EXPECT_EQ(search.value()[0].distance, *recomputed);
}

// Only the radius separates the two keys, by less than float can resolve.
TEST_F(Fp64IndexRankingTest, RangeSearchResolvesBeyondFloatPrecision)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  const std::vector<double> within = {1.0, 1e-6, 0.0, 0.0};
  const std::vector<double> outside = {1.0, 1.7e-6, 0.0, 0.0};
  const std::vector<double> query = {0.0, 0.0, 0.0, 0.0};
  // L2 distances are 1 + 1e-12 and 1 + 2.89e-12.
  const double radius = 1.0 + 2e-12;
  auto flat = VectorFlat<double>::Create(
      CreateFlatVectorIndexProto(4, data_model::DISTANCE_METRIC_L2, 10, 10),
      attribute_identifier, attribute_data_type, 0);
  auto hnsw = VectorHNSW<double>::Create(
      CreateHNSWVectorIndexProto(4, data_model::DISTANCE_METRIC_L2, 10, kM,
                                 kEFConstruction, kEFRuntime),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(flat.ok() && hnsw.ok());
  for (VectorBase *index : {static_cast<VectorBase *>(flat.value().get()),
                            static_cast<VectorBase *>(hnsw.value().get())}) {
    VMSDK_EXPECT_OK(
        testing_infra::AddVectorRecord(*index, IndexToKey(1), AsBytes(within)));
    VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index, IndexToKey(2),
                                                   AsBytes(outside)));
    auto range =
        index->SearchRange(AsBytes(query), {.radius = radius}, CancelNever());
    ASSERT_TRUE(range.ok()) << range.status();
    ASSERT_EQ(range->neighbors.size(), 1u);
    EXPECT_EQ(range->neighbors[0].external_id->Str(), IndexToKey(1)->Str());
    EXPECT_GT(range->neighbors[0].distance, 1.0);

    auto in = index->IsWithinVectorRange(IndexToKey(1), AsBytes(query), radius);
    ASSERT_TRUE(in.ok());
    EXPECT_TRUE(in->has_value());
    auto out =
        index->IsWithinVectorRange(IndexToKey(2), AsBytes(query), radius);
    ASSERT_TRUE(out.ok());
    EXPECT_FALSE(out->has_value());
  }
}

// A float index compares against the radius rounded to float, as it did when
// the radius was passed as a float: a distance of exactly 1 stays within a
// radius just below 1 that rounds to 1.
TEST_F(VectorIndexTest, FloatRangeRoundsRadiusToFloat)
ABSL_NO_THREAD_SAFETY_ANALYSIS {
  auto index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(2, data_model::DISTANCE_METRIC_L2, 10, 10),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());
  const std::vector<float> stored = {1.0f, 0.0f};
  const std::vector<float> query = {0.0f, 0.0f};
  auto bytes = [](const std::vector<float> &v) {
    return std::string(reinterpret_cast<const char *>(v.data()),
                       v.size() * sizeof(float));
  };
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index.value(), IndexToKey(1),
                                                 bytes(stored)));
  const double radius = 1.0 - 1e-9;
  ASSERT_EQ(static_cast<float>(radius), 1.0f);
  auto range = index.value()->SearchRange(bytes(query), {.radius = radius},
                                          CancelNever());
  ASSERT_TRUE(range.ok());
  EXPECT_EQ(range->neighbors.size(), 1u);
  auto within =
      index.value()->IsWithinVectorRange(IndexToKey(1), bytes(query), radius);
  ASSERT_TRUE(within.ok());
  EXPECT_TRUE(within->has_value());
}

// Reads back the single TrackedKeyMetadata chunk SaveTrackedKeys wrote.
data_model::TrackedKeyMetadata SaveSingleTrackedKey(const VectorBase &index) {
  FakeSafeRDB rdb;
  VMSDK_EXPECT_OK(index.SaveTrackedKeys(RDBChunkOutputStream(&rdb)));
  SupplementalContentChunkIter iter(&rdb);
  data_model::TrackedKeyMetadata metadata;
  EXPECT_TRUE(iter.HasNext());
  auto chunk = iter.Next();
  VMSDK_EXPECT_OK(chunk);
  EXPECT_TRUE(metadata.ParseFromString((*chunk)->binary_content()));
  EXPECT_FALSE(iter.HasNext());
  return metadata;
}

// A FLOAT64 magnitude outside the float range is saved as the largest float.
TEST_F(VectorIndexTest, Fp64SaveTrackedKeysClampsMagnitude) {
  auto index = VectorFlat<double>::Create(
      CreateFlatVectorIndexProto(2, data_model::DISTANCE_METRIC_COSINE, 10, 10),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());
  const std::vector<double> v = {1e100, 0.0};
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(*index.value(), IndexToKey(1),
                                                 AsBytes(v)));
  auto metadata = SaveSingleTrackedKey(*index.value());
  EXPECT_EQ(metadata.magnitude(), std::numeric_limits<float>::max());
}

TEST_F(VectorIndexTest, FloatSaveTrackedKeysKeepsMagnitude) {
  auto index = VectorFlat<float>::Create(
      CreateFlatVectorIndexProto(2, data_model::DISTANCE_METRIC_COSINE, 10, 10),
      attribute_identifier, attribute_data_type, 0);
  ASSERT_TRUE(index.ok());
  const std::vector<float> v = {3.0f, 4.0f};
  VMSDK_EXPECT_OK(testing_infra::AddVectorRecord(
      *index.value(), IndexToKey(1),
      absl::string_view(reinterpret_cast<const char *>(v.data()),
                        v.size() * sizeof(float))));
  auto metadata = SaveSingleTrackedKey(*index.value());
  EXPECT_FLOAT_EQ(metadata.magnitude(), 5.0f);
}

}  // namespace

}  // namespace valkey_search::indexes
