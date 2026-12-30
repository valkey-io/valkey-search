/*
 * Copyright (c) 2026, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "vmsdk/src/huge/flat_hash_map.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>

#include "vmsdk/src/debug.h"
#include "vmsdk/src/info.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace vmsdk {

namespace {

constexpr long long kDefaultMigrateBatch = 8;
constexpr long long kDefaultStartJitterPercent = 10;
constexpr long long kDefaultCronMigrateBatch = 4096;
constexpr long long kDefaultCronMigrateBatchOnPressure =
    4 * kDefaultCronMigrateBatch;

/// Register the "huge-hash-map-migrate-batch" config: the minimum number of
/// entries a vmsdk::HugeFlatHashMap migrates per insertion or erase.
auto migrate_batch =
    config::NumberBuilder("huge-hash-map-migrate-batch",  // name
                          kDefaultMigrateBatch,           // default
                          1,                              // min
                          1 << 20)                        // max
        .Dev()
        .WithModifyCallback(
            [](long long value) { internal::g_huge_map_migrate_batch = value; })
        .Build();

/// Register the "huge-hash-map-start-jitter-percent" config: how much of its
/// growth budget a vmsdk::HugeFlatHashMap may leave unused when it starts a
/// growth cycle. Capped at 25 so the new table still doubles.
auto start_jitter_percent =
    config::NumberBuilder("huge-hash-map-start-jitter-percent",  // name
                          kDefaultStartJitterPercent,            // default
                          0,                                     // min
                          25)                                    // max
        .Dev()
        .WithModifyCallback([](long long value) {
          internal::g_huge_map_start_jitter_percent = value;
        })
        .Build();

/// Register the "huge-hash-map-cron-migrate-batch" config: the number of
/// entries each server cron tick's MigrateSome() call moves, per table.
auto cron_migrate_batch =
    config::NumberBuilder("huge-hash-map-cron-migrate-batch",  // name
                          kDefaultCronMigrateBatch,            // default
                          1,                                   // min
                          1 << 20)                             // max
        .Dev()
        .Build();

// Under memory pressure, move at least this many entries per table per tick
// when available, so the old allocation can be released sooner.
auto cron_migrate_batch_on_pressure =
    config::NumberBuilder("huge-hash-map-cron-migrate-batch-on-pressure",
                          kDefaultCronMigrateBatchOnPressure, 1, 1 << 20)
        .Dev()
        .Build();

// When off, server cron runs no MigrateSome(); each mutation's own migration
// still does. For tests that need backgrounds to stay put: FT._DEBUG
// CONTROLLED_VARIABLE SET HugeMapAdvisoryMigration no.
CONTROLLED_BOOLEAN(HugeMapAdvisoryMigration, true);

DEV_INTEGER_COUNTER(huge, huge_hash_map_rehashes);

std::atomic<uint64_t> start_sequence{0};

std::atomic<long long> maps_migrating{0};

vmsdk::info_field::Integer huge_hash_maps_migrating(
    "huge", "huge_hash_maps_migrating",
    vmsdk::info_field::IntegerBuilder().Dev().Computed([]() -> long long {
      return internal::GetHugeMapsMigrating();
    }));

}  // namespace

namespace internal {

size_t g_huge_map_migrate_batch = kDefaultMigrateBatch;
size_t g_huge_map_start_jitter_percent = kDefaultStartJitterPercent;

size_t HugeMapEarlyStart(size_t growth) {
  constexpr double kGoldenRatioFraction = 0.6180339887498949;
  uint64_t n = start_sequence.fetch_add(1, std::memory_order_relaxed);
  double fraction = std::fmod(n * kGoldenRatioFraction, 1.0);
  return static_cast<size_t>(fraction * growth *
                             g_huge_map_start_jitter_percent / 100);
}

void CountHugeMapRehash() { huge_hash_map_rehashes.Increment(); }

long long GetHugeMapRehashCount() { return huge_hash_map_rehashes.Get(); }

void CountHugeMapMigrating(bool started) {
  maps_migrating.fetch_add(started ? 1 : -1, std::memory_order_relaxed);
}

long long GetHugeMapsMigrating() {
  return maps_migrating.load(std::memory_order_relaxed);
}

}  // namespace internal

config::Number &GetHugeFlatHashMapMigrateBatch() {
  return dynamic_cast<config::Number &>(*migrate_batch);
}

config::Number &GetHugeFlatHashMapStartJitterPercent() {
  return dynamic_cast<config::Number &>(*start_jitter_percent);
}

config::Number &GetHugeFlatHashMapCronMigrateBatch() {
  return dynamic_cast<config::Number &>(*cron_migrate_batch);
}

size_t HugeMapCronMigrateBatch(int context_flags) {
  const auto batch = cron_migrate_batch->GetValue();
  if (context_flags &
      (VALKEYMODULE_CTX_FLAGS_OOM_WARNING | VALKEYMODULE_CTX_FLAGS_OOM)) {
    return std::max(batch, cron_migrate_batch_on_pressure->GetValue());
  }
  return batch;
}

bool HugeMapAdvisoryMigrationEnabled() {
  return HugeMapAdvisoryMigration.GetValue();
}

}  // namespace vmsdk
