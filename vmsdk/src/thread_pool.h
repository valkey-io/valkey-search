/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#ifndef VMSDK_SRC_THREAD_POOL_H_
#define VMSDK_SRC_THREAD_POOL_H_

#include <pthread.h>  // NOLINT(build/c++11)

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/functional/any_invocable.h"
#include "absl/status/status.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/time.h"
#include "gtest/gtest_prod.h"
#include "vmsdk/src/thread_monitoring.h"
#include "vmsdk/src/thread_safe_vector.h"

namespace vmsdk {

// Simple task wrapper with enqueue time
struct TaskWithTime {
  absl::AnyInvocable<void()> task;
  std::chrono::steady_clock::time_point enqueue_time;

  TaskWithTime(absl::AnyInvocable<void()> t)
      : task(std::move(t)), enqueue_time(std::chrono::steady_clock::now()) {}
};

// Note google3/thread can't be used as it's not open source
class ThreadPool {
 public:
  ThreadPool(const std::string& name, size_t num_threads,
             size_t sample_queue_size = 100,
             absl::Duration join_timeout = absl::Seconds(5));
  // This type is neither copyable nor movable.
  ThreadPool(const ThreadPool&) = delete;
  ThreadPool& operator=(const ThreadPool&) = delete;
  enum class StopMode { kGraceful, kAbrupt };

  void StartWorkers();

  /// Notify all active workers to terminate and join them. In addition, this
  /// method will internally call `JoinTerminatedWorkers`. Waits up to the join
  /// timeout; returns false if a worker is still running after that, leaving it
  /// in the pool. The pool must then outlive that worker: the destructor
  /// aborts if a worker is still running.
  bool JoinWorkers();

  /// Reap any workers that have flagged themselves as joinable (e.g. after a
  /// pool resize). Acquires no locks while calling pthread_join.
  void JoinTerminatedWorkers();

  absl::Status MarkForStop(StopMode stop_mode);
  /// Suspend all workers until `ResumeWorkers` is called. On success no task
  /// is running and none can start, but a worker may still hold `queue_mutex_`,
  /// so a fork child must not touch the pool.
  absl::Status SuspendWorkers();
  bool IsSuspended() const {
    absl::MutexLock lock(&queue_mutex_);
    return suspend_workers_;
  }
  absl::Status ResumeWorkers();
  virtual ~ThreadPool();

  size_t Size() const;
  size_t QueueSize() const ABSL_LOCKS_EXCLUDED(queue_mutex_);
  enum class Priority { kLow = 0, kHigh = 1, kMax = 2 };
  virtual bool Schedule(absl::AnyInvocable<void()> task, Priority priority)
      ABSL_LOCKS_EXCLUDED(queue_mutex_);

  /// Resize the pool size to `count` threads. If `wait_for_resize` is `true`,
  /// this method waits for resize operation to complete; otherwise, the resize
  /// operation is done asynchronously.
  void Resize(size_t count, bool wait_for_resize = false);

  /// A struct representing a worker thread
  struct Thread {
    bool IsShutdown() const { return shutdown_flag.load(); }
    void Shutdown() { shutdown_flag.store(true); }

    /// True once the worker has returned from its main loop and the underlying
    /// pthread is safe to pthread_join.
    bool IsJoinable() const { return joinable_flag.load(); }
    void MarkJoinable() { joinable_flag.store(true); }

    absl::StatusOr<double> GetThreadCPUPercentage() {
      return thread_monitor_.GetThreadCPUPercentage();
    }

    /// Called by the worker itself; does not allocate.
    void InitThreadMonitor() { thread_monitor_.Init(); }

    /// Written by the worker itself, not by pthread_create; see
    /// RunWorkerThread in thread_pool.cc.
    pthread_t thread_id = 0;
    std::atomic_bool shutdown_flag = false;
    std::atomic_bool joinable_flag = false;
    vmsdk::ThreadMonitor thread_monitor_;
    /// Set at thread creation; used for hung-thread diagnostics in JoinWorkers.
    std::string name;
  };

  absl::StatusOr<double> GetAvgCPUPercentage();

  // Get recent average queue wait time in milliseconds (last N samples)
  absl::StatusOr<double> GetRecentQueueWaitTime();

  void WorkerThread(std::shared_ptr<Thread> thread)
      ABSL_LOCKS_EXCLUDED(queue_mutex_);

  /// Set the weight for high priority tasks [0, 100]
  /// Low priority weight = 100 - high_priority_weight
  void SetHighPriorityWeight(int weight);

  /// Get the current high priority weight
  int GetHighPriorityWeight() const;

  /// Resize the sample queue and clear existing samples
  void ResizeSampleQueue(size_t new_size);

 private:
  /// Track wait time sample and update running average
  void AddWaitTimeSample(std::chrono::steady_clock::time_point enqueue_time)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue_mutex_);

  /// Clear all samples when queues are empty
  void ClearWaitTimeSamples() ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue_mutex_);
  /// Try to get the next task using fairness algorithm
  /// Returns nullopt if no tasks available
  std::optional<absl::AnyInvocable<void()>> TryGetNextTask()
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue_mutex_);
  void IncrThreadCountBy(size_t count);
  void DecrThreadCountBy(size_t count, bool sync);

  /// Wait while the pool is suspended, unless `thread` is already retired.
  inline void AwaitSuspensionCleared(const Thread& thread)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue_mutex_);
  /// True once every running worker is waiting in AwaitSuspensionCleared.
  inline bool AllWorkersSuspended() const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue_mutex_) {
    return suspended_workers_ == active_workers_;
  }
  /// True once every waiting worker has left AwaitSuspensionCleared.
  inline bool NoWorkerSuspended() const
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue_mutex_) {
    return suspended_workers_ == 0;
  }
  inline bool QueueReady() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue_mutex_) {
    for (const auto& queue : priority_tasks_) {
      if (!queue.empty()) {
        return true;
      }
    }
    return stop_mode_.has_value() || suspend_workers_;
  }
  inline std::queue<TaskWithTime>& GetPriorityTasksQueue(Priority priority)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(queue_mutex_) {
    return priority_tasks_[static_cast<int>(priority)];
  }
  size_t initial_thread_count_ = 0;
  absl::Duration join_timeout_;
  ThreadSafeVector<std::shared_ptr<Thread>> threads_;
  mutable absl::Mutex queue_mutex_;
  absl::CondVar condition_ ABSL_GUARDED_BY(queue_mutex_);
  std::vector<std::queue<TaskWithTime>> priority_tasks_
      ABSL_GUARDED_BY(queue_mutex_);
  std::string name_prefix_;
  std::optional<StopMode> stop_mode_ ABSL_GUARDED_BY(queue_mutex_);
  bool started_{false};
  bool suspend_workers_ ABSL_GUARDED_BY(queue_mutex_){false};
  /// Counts of running and suspended workers, updated by the workers.
  size_t active_workers_ ABSL_GUARDED_BY(queue_mutex_){0};
  size_t suspended_workers_ ABSL_GUARDED_BY(queue_mutex_){0};

  // Suspend and resume are mutually exclusive.
  mutable absl::Mutex suspend_resume_mutex_;

  // Fairness mechanism for kHigh vs kLow priority tasks
  std::atomic<int> high_priority_weight_{100};
  std::atomic<uint32_t> fairness_counter_{0};

  // Pattern-based weighted round robin for better latency distribution
  std::atomic<int> pattern_length_{1};  // Length of the repeating pattern
  std::atomic<int> high_ratio_{1};  // Number of high priority tasks in pattern

  // Configurable wait time sample tracking
  size_t sample_queue_size_;
  std::vector<double> wait_time_samples_ ABSL_GUARDED_BY(queue_mutex_);
  size_t sample_index_ ABSL_GUARDED_BY(queue_mutex_){0};
  size_t current_sample_count_ ABSL_GUARDED_BY(queue_mutex_){0};
  std::atomic<double> recent_avg_wait_time_{0.0};

  FRIEND_TEST(ThreadPoolTest, DynamicSizing);
  FRIEND_TEST(ThreadPoolTest, RepeatedResizeWhileSuspended);
  FRIEND_TEST(ThreadPoolTest, ResizeDownWithQueuedTasks);
};

// Schedules `task` on `pool`; returns it (not destroyed) if refused.
template <typename Task>
std::optional<Task> ScheduleOrReturn(ThreadPool& pool, Task task,
                                     ThreadPool::Priority priority) {
  auto holder = std::make_shared<std::optional<Task>>(std::move(task));
  if (pool.Schedule(
          [holder]() {
            Task task = std::move(**holder);
            holder->reset();
            task();
          },
          priority)) {
    return std::nullopt;
  }
  return std::move(*holder);
}

}  // namespace vmsdk
#endif  // VMSDK_SRC_THREAD_POOL_H_
