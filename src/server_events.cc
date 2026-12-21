/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#include "src/server_events.h"

#include <cstdint>

#include "absl/time/clock.h"
#include "src/coordinator/metadata_manager.h"
#include "src/cursor.h"
#include "src/index_schema.h"
#include "src/indexes/vector_svs.h"
#include "src/schema_manager.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search.h"
#include "src/vector_registry.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/huge/flat_hash_map.h"
#include "vmsdk/src/utils.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::server_events {

void OnForkChildCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                         uint64_t subevent, void *data) {
  ValkeySearch::Instance().OnForkChildCallback(ctx, eid, subevent, data);
}

void OnFlushDBCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                       uint64_t subevent, void *data) {
  if (subevent & VALKEYMODULE_SUBEVENT_FLUSHDB_END) {
    auto *flush_info = static_cast<ValkeyModuleFlushInfo *>(data);
    SchemaManager::Instance().OnFlushEndDBCallback(ctx, eid, subevent,
                                                   flush_info);
    VectorRegistry::Instance().OnFlushDB(flush_info);
  }
}

void OnLoadingCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                       uint64_t subevent, void *data) {
  SchemaManager::Instance().OnLoadingCallback(ctx, eid, subevent, data);
  if (subevent == VALKEYMODULE_SUBEVENT_LOADING_ENDED ||
      subevent == VALKEYMODULE_SUBEVENT_LOADING_FAILED) {
    VectorRegistry::Instance().OnLoadingEnded();
  }
  if (coordinator::MetadataManager::IsInitialized()) {
    coordinator::MetadataManager::Instance().OnLoadingCallback(ctx, eid,
                                                               subevent, data);
  }
}

void OnSwapDBCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                      uint64_t subevent, void *data) {
  auto *swap_info = static_cast<ValkeyModuleSwapDbInfo *>(data);
  SchemaManager::Instance().OnSwapDB(swap_info);
  VectorRegistry::Instance().OnSwapDB(swap_info);
}

void OnServerCronCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                          uint64_t subevent, void *data) {
  ValkeySearch::Instance().OnServerCronCallback(ctx, eid, subevent, data);
  SchemaManager::Instance().OnServerCronCallback(ctx, eid, subevent, data);
  if (coordinator::MetadataManager::IsInitialized()) {
    coordinator::MetadataManager::Instance().OnServerCronCallback(
        ctx, eid, subevent, data);
  }
  if (vmsdk::HugeMapAdvisoryMigrationEnabled()) {
    const auto batch =
        vmsdk::HugeMapCronMigrateBatch(ValkeyModule_GetContextFlags(ctx));
    IndexSchema::MigrateRequestedHugeMaps(batch);
    VectorRegistry::Instance().MigrateSome(batch);
    StringInternStore::MigrateSome(batch);
  }
  VectorRegistry::Instance().OnServerCronCallback(ctx, eid, subevent, data);
  if (CursorTable::HasInstance()) {
    CursorTable::Instance().ExpireIdle(absl::Now());
  }
}

void OnShutdownCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                        uint64_t subevent, void *data) {
  // Clear all PausePoints so any waiting worker threads wake up and exit
  // their spin loops, then join all thread pools so every in-flight task
  // completes before we tear down index schemas.  This ordering matters:
  //   1. ClearAllPausePoints       – unblocks workers stuck in PausePoint().
  //   2. JoinAllThreadPools        – drains task queues and waits for every
  //                                  worker thread to exit.
  //   3. MarkAsShuttingDown        – stops accepting new RunByMain() tasks now
  //                                  that background workers have exited.
  //   4. DrainPendingMainCallbacks – executes and frees any RunByMain()
  //   one-shots
  //                                  that workers enqueued (e.g. deferred
  //                                  deleters); the event loop won't run them
  //                                  now and they'd otherwise leak.
  //   5. OnShutdownCallback        – removes all index schemas on the main
  //                                  thread.
  //   6. Destruct                  – cleans up VectorRegistry tracked entries.
  vmsdk::debug::ClearAllPausePoints();
  // Cursors own query results; destroy them while the pools still run.
  if (CursorTable::HasInstance()) {
    CursorTable::Instance().Clear();
  }
  // A background SVS consolidation can't be interrupted and can outlast the
  // pools' join deadline; skip queued ones and wait for the running one.
  indexes::SvsMaintenance::Stop();
  ValkeySearch::Instance().JoinAllThreadPools();
  vmsdk::MarkAsShuttingDown();
  vmsdk::DrainPendingMainCallbacks();
  SchemaManager::Instance().OnShutdownCallback(ctx, eid, subevent, data);
  VectorRegistry::Destruct();
}

void AtForkPrepare() { ValkeySearch::Instance().AtForkPrepare(); }

void AfterForkParent() { ValkeySearch::Instance().AfterForkParent(); }

void SubscribeToServerEvents() {
  // Note: all the events are subscribed to here. The engine only supports
  // a single subscriber per each event, so we centralize it to this file to
  // prevent unexpected behavior. If multiple events are subscribed to in
  // different places, the engine will only call the callback for the first
  // subscriber and the other will silently be ignored.
  ValkeyModuleCtx *ctx = ValkeySearch::Instance().GetBackgroundCtx();
  ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_CronLoop,
                                      &OnServerCronCallback);
  pthread_atfork(AtForkPrepare, AfterForkParent, nullptr);
  ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_ForkChild,
                                      &OnForkChildCallback);
  ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_Loading,
                                      &OnLoadingCallback);
  ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_SwapDB,
                                      &OnSwapDBCallback);
  ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_FlushDB,
                                      &OnFlushDBCallback);
  ValkeyModule_SubscribeToServerEvent(ctx, ValkeyModuleEvent_Shutdown,
                                      &OnShutdownCallback);
}

}  // namespace valkey_search::server_events
