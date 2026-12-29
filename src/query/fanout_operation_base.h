/*
 * Copyright (c) 2025, valkey-search contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD 3-Clause
 *
 */

#pragma once

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <source_location>
#include <thread>

#include "absl/synchronization/mutex.h"
#include "cluster_map.h"
#include "grpcpp/support/status.h"
#include "src/commands/ft_info_parser.h"
#include "src/coordinator/client_pool.h"
#include "src/coordinator/util.h"
#include "src/metrics.h"
#include "src/utils/cancel.h"
#include "src/valkey_search.h"
#include "vmsdk/src/blocked_client.h"
#include "vmsdk/src/debug.h"
#include "vmsdk/src/log.h"
#include "vmsdk/src/module_config.h"
#include "vmsdk/src/valkey_module_api/valkey_module.h"

namespace valkey_search::query::fanout {

constexpr unsigned kNoValkeyTimeout = 86400000;

template <typename Request, typename Response,
          vmsdk::cluster_map::FanoutTargetMode kTargetMode>
class FanoutOperationBase {
 public:
  explicit FanoutOperationBase() = default;

  explicit FanoutOperationBase(bool enable_partial_results,
                               bool require_consistency)
      : enable_partial_results_(enable_partial_results),
        require_consistency_(require_consistency) {}

  virtual ~FanoutOperationBase() = default;

  void StartOperation(ValkeyModuleCtx *ctx) {
    StartOperation(ctx, std::make_unique<vmsdk::BlockedClient>(
                            ctx, &Reply, &Timeout, &Free, kNoValkeyTimeout));
  }

  // Continues a client blocked by another operation of the same
  // FanoutOperationBase instantiation: the callbacks it was blocked with are
  // this class's Reply and Free, so this operation produces the reply and is
  // freed with it.
  void StartOperation(ValkeyModuleCtx *ctx,
                      std::unique_ptr<vmsdk::BlockedClient> blocked_client) {
    blocked_client_ = std::move(blocked_client);
    blocked_client_->MeasureTimeStart();
    deadline_tp_ = std::chrono::steady_clock::now() +
                   std::chrono::milliseconds(GetTimeoutMs());
    // Ensure cluster map is fresh
    ValkeySearch::Instance().GetOrRefreshClusterMap(ctx);
    targets_ = GetTargets();
    StartFanoutRound();
  }

 protected:
  const std::string INDEX_NAME_ERROR_LOG_PREFIX =
      "FT.INFO FAILURE: Index name error on node with address ";
  const std::string INCONSISTENT_STATE_ERROR_LOG_PREFIX =
      "FT.INFO FAILURE: Inconsistent state error on node with address ";
  const std::string COMMUNICATION_ERROR_LOG_PREFIX =
      "FT.INFO FAILURE: Communication error on node with address ";

  static int Reply(ValkeyModuleCtx *ctx, ValkeyModuleString **argv, int argc) {
    auto *op = static_cast<FanoutOperationBase *>(
        ValkeyModule_GetBlockedClientPrivateData(ctx));
    if (!op) {
      return ValkeyModule_ReplyWithError(ctx, "No reply data");
    }
    if (op->timeout_occurred_ && !op->enable_partial_results_) {
      return op->GenerateTimeoutReply(ctx);
    }
    return op->GenerateReply(ctx, argv, argc);
  }

  static int Timeout(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                     int argc) {
    return ValkeyModule_ReplyWithError(ctx, "Request timed out");
  }

  static void Free(ValkeyModuleCtx *ctx, void *privdata) {
    delete static_cast<FanoutOperationBase *>(privdata);
  }

  void StartFanoutRound() {
    outstanding_ = targets_.size();
    unsigned timeout_ms = GetTimeoutMs();
    for (const auto &target : targets_) {
      auto req = GenerateRequest(target);
      IssueRpc(target, req, timeout_ms);
    }
  }

  virtual std::vector<vmsdk::cluster_map::NodeInfo> GetTargets() const = 0;

  void IssueRpc(const vmsdk::cluster_map::NodeInfo &target,
                const Request &request, unsigned timeout_ms) {
    coordinator::ClientPool *client_pool_ =
        ValkeySearch::Instance().GetCoordinatorClientPool();

    if (target.is_local) {
      vmsdk::RunByMain([this, target, request]() {
        auto [status, resp] = this->GetLocalResponse(request, target);
        if (status.ok()) {
          this->OnResponse(resp, target);
        } else {
          ++Metrics::GetStats().info_fanout_fail_cnt;
          VMSDK_LOG_EVERY_N_SEC(WARNING, nullptr, 1)
              << "Local node error, status code: " << status.error_code();
          this->OnError(status, resp.error_type(), target);
        }
        this->RpcDone();
      });
    } else {
      std::string client_address = coordinator::FormatAddressWithPort(
          target.socket_address.primary_endpoint,
          coordinator::GetCoordinatorPort(target.socket_address.port));
      auto client = client_pool_->GetClient(client_address);
      if (!client) {
        ++Metrics::GetStats().info_fanout_fail_cnt;
        VMSDK_LOG_EVERY_N_SEC(WARNING, nullptr, 1)
            << "Found invalid client on target " << client_address;
        this->OnError(grpc::Status(grpc::StatusCode::INTERNAL, ""),
                      coordinator::FanoutErrorType::COMMUNICATION_ERROR,
                      target);
        this->RpcDone();
        return;
      }
      this->InvokeRemoteRpc(
          client.get(), request,
          [this, target, client_address](grpc::Status status, Response &resp) {
            if (status.ok()) {
              this->OnResponse(resp, target);
            } else {
              ++Metrics::GetStats().info_fanout_fail_cnt;
              VMSDK_LOG_EVERY_N_SEC(WARNING, nullptr, 1)
                  << "InvokeRemoteRpc error on target " << client_address
                  << ", status code: " << status.error_code();
              // if grpc failed, the response is invalid, so we need to manually
              // set the error type
              switch (status.error_code()) {
                case grpc::StatusCode::NOT_FOUND: {
                  resp.set_error_type(
                      coordinator::FanoutErrorType::INDEX_NAME_ERROR);
                  break;
                }
                case grpc::StatusCode::FAILED_PRECONDITION: {
                  resp.set_error_type(
                      coordinator::FanoutErrorType::INCONSISTENT_STATE_ERROR);
                  break;
                }
                default:
                  resp.set_error_type(
                      coordinator::FanoutErrorType::COMMUNICATION_ERROR);
              }
              this->OnError(status, resp.error_type(), target);
            }
            this->RpcDone();
          },
          timeout_ms);
    }
  }

  virtual std::pair<grpc::Status, Response> GetLocalResponse(
      const Request &,
      [[maybe_unused]] const vmsdk::cluster_map::NodeInfo &) = 0;

  virtual void InvokeRemoteRpc(coordinator::Client *, const Request &,
                               std::function<void(grpc::Status, Response &)>,
                               unsigned timeout_ms) = 0;

  virtual unsigned GetTimeoutMs() const = 0;

  virtual Request GenerateRequest(
      [[maybe_unused]] const vmsdk::cluster_map::NodeInfo &) = 0;

  virtual void OnResponse(
      const Response &,
      [[maybe_unused]] const vmsdk::cluster_map::NodeInfo &) = 0;

  virtual void OnError(grpc::Status status,
                       coordinator::FanoutErrorType error_type,
                       const vmsdk::cluster_map::NodeInfo &target) {
    absl::MutexLock lock(&mutex_);
    if (error_type == coordinator::FanoutErrorType::INDEX_NAME_ERROR) {
      index_name_error_nodes.push_back(target);
    } else if (error_type ==
               coordinator::FanoutErrorType::INCONSISTENT_STATE_ERROR) {
      inconsistent_state_error_nodes.push_back(target);
    } else {
      communication_error_nodes.push_back(target);
    }
  }

  // decide which condition to run retry
  virtual bool ShouldRetry() = 0;

  void ResetBaseForRetry() {
    index_name_error_nodes.clear();
    inconsistent_state_error_nodes.clear();
    communication_error_nodes.clear();
  };

  // reset and clean the fields for new round of retry
  virtual void ResetForRetry() = 0;

  virtual int GenerateReply(ValkeyModuleCtx *ctx, ValkeyModuleString **argv,
                            int argc) = 0;

  virtual int GenerateTimeoutReply(ValkeyModuleCtx *ctx) {
    return ValkeyModule_ReplyWithError(ctx,
                                       "Unable to contact all cluster members");
  }

  virtual int GenerateErrorReply(ValkeyModuleCtx *ctx) {
    absl::MutexLock lock(&mutex_);
    std::string error_message;
    // Log index name errors
    if (!index_name_error_nodes.empty()) {
      error_message = "Index name not found.";
      for (const vmsdk::cluster_map::NodeInfo &target :
           index_name_error_nodes) {
        if (target.is_local) {
          VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
              << INDEX_NAME_ERROR_LOG_PREFIX << "LOCAL NODE";
        } else {
          VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
              << INDEX_NAME_ERROR_LOG_PREFIX
              << coordinator::FormatAddressWithPort(
                     target.socket_address.primary_endpoint,
                     coordinator::GetCoordinatorPort(
                         target.socket_address.port));
        }
      }
    }
    // Log communication errors
    if (!communication_error_nodes.empty()) {
      error_message = "Communication error between nodes found.";
      for (const vmsdk::cluster_map::NodeInfo &target :
           communication_error_nodes) {
        if (target.is_local) {
          VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
              << COMMUNICATION_ERROR_LOG_PREFIX << "LOCAL NODE";
        } else {
          VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
              << COMMUNICATION_ERROR_LOG_PREFIX
              << coordinator::FormatAddressWithPort(
                     target.socket_address.primary_endpoint,
                     coordinator::GetCoordinatorPort(
                         target.socket_address.port));
        }
      }
    }
    // Log inconsistent state errors
    if (!inconsistent_state_error_nodes.empty()) {
      error_message = "Inconsistent index state error found.";
      for (const vmsdk::cluster_map::NodeInfo &target :
           inconsistent_state_error_nodes) {
        if (target.is_local) {
          VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
              << INCONSISTENT_STATE_ERROR_LOG_PREFIX << "LOCAL NODE";
        } else {
          VMSDK_LOG_EVERY_N_SEC(WARNING, ctx, 1)
              << INCONSISTENT_STATE_ERROR_LOG_PREFIX
              << coordinator::FormatAddressWithPort(
                     target.socket_address.primary_endpoint,
                     coordinator::GetCoordinatorPort(
                         target.socket_address.port));
        }
      }
    }
    return ValkeyModule_ReplyWithError(ctx, error_message.c_str());
  }

  bool IsOperationTimedOut() const {
    return std::chrono::steady_clock::now() >= deadline_tp_;
  }

  virtual void OnTimeout() {
    timeout_occurred_ = true;
    OnCompletion();
  }

  void RpcDone() {
    bool done = false;
    {
      absl::MutexLock lock(&mutex_);
      if (--outstanding_ == 0) {
        done = true;
      }
    }
    if (done) {
      if (IsOperationTimedOut()) {
        OnTimeout();
        return;
      }
      if (ShouldRetry()) {
        ++Metrics::GetStats().info_fanout_retry_cnt;
        ResetBaseForRetry();
        ResetForRetry();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        StartFanoutRound();
      } else {
        OnCompletion();
      }
    }
  }

  virtual void OnCompletion() {
    CHECK(blocked_client_);
    blocked_client_->SetReplyPrivateData(this);
    blocked_client_->UnblockClient();
  }

  unsigned outstanding_{0};
  absl::Mutex mutex_;
  std::unique_ptr<vmsdk::BlockedClient> blocked_client_;
  std::vector<vmsdk::cluster_map::NodeInfo> index_name_error_nodes;
  std::vector<vmsdk::cluster_map::NodeInfo> inconsistent_state_error_nodes;
  std::vector<vmsdk::cluster_map::NodeInfo> communication_error_nodes;
  std::vector<vmsdk::cluster_map::NodeInfo> targets_;
  std::chrono::steady_clock::time_point deadline_tp_;
  bool timeout_occurred_ = false;
  bool enable_partial_results_{false};
  bool require_consistency_{false};
};

}  // namespace valkey_search::query::fanout
