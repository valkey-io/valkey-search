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
#include "src/schema_manager.h"
#include "src/utils/cancel.h"
#include "src/utils/string_interning.h"
#include "src/valkey_search.h"
#include "src/vector_registry.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/huge/flat_hash_map.h"
#include "vmsdk/src/log.h"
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
  VectorRegistry::Instance().OnServerCronCallback(ctx, eid, subevent, data);
  // Drain the intern store's hash-table background without any traffic.
  if (vmsdk::HugeMapAdvisoryMigrationEnabled()) {
    StringInternStore::MigrateSome(vmsdk::HugeMapCronMigrateBatch());
  }
  if (CursorTable::HasInstance()) {
    CursorTable::Instance().ExpireIdle(absl::Now());
  }
}

void OnShutdownCallback(ValkeyModuleCtx *ctx, ValkeyModuleEvent eid,
                        uint64_t subevent, void *data) {
  // Cancel running queries and clear all PausePoints so worker threads finish
  // quickly, then join all thread pools so every in-flight task completes
  // before we tear down index schemas.  This ordering matters:
  //   1. CancelAllForShutdown      – queries stop at their next cancel check.
  //   2. ClearAllPausePoints       – unblocks workers stuck in PausePoint().
  //   3. JoinAllThreadPools        – drains task queues and waits, up to the
  //                                  join deadline, for every worker thread
  //                                  to exit. On timeout, teardown is skipped.
  //   4. MarkAsShuttingDown        – stops accepting new RunByMain() tasks now
  //                                  that background workers have exited.
  //   5. DrainPendingMainCallbacks – executes and frees any RunByMain()
  //   one-shots
  //                                  that workers enqueued (e.g. deferred
  //                                  deleters); the event loop won't run them
  //                                  now and they'd otherwise leak.
  //   6. OnShutdownCallback        – removes all index schemas on the main
  //                                  thread.
  //   7. Destruct                  – cleans up VectorRegistry tracked entries.
  cancel::CancelAllForShutdown();
  vmsdk::debug::ClearAllPausePoints();
  // Cursors own query results; destroy them while the pools still run.
  if (CursorTable::HasInstance()) {
    CursorTable::Instance().Clear();
  }
  if (!ValkeySearch::Instance().JoinAllThreadPools()) {
    // A worker may still use schemas and the vector registry, so skip teardown
    // and let the process exit with the worker still running.
    VMSDK_LOG(WARNING, ctx)
        << "Skipping index teardown on shutdown: worker threads still running";
    return;
  }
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
