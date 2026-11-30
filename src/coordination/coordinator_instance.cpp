// Copyright 2026 Memgraph Ltd.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
// License, and you may not use this file except in compliance with the Business Source License.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0, included in the file
// licenses/APL.txt.

#ifdef MG_ENTERPRISE

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <regex>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "auth/system_user.hpp"
#include "coordination/coordination_observer.hpp"
#include "coordination/coordinator_cluster_state.hpp"
#include "coordination/coordinator_communication_config.hpp"
#include "coordination/coordinator_instance.hpp"
#include "coordination/coordinator_instance_management_server.hpp"
#include "coordination/coordinator_instance_management_server_handlers.hpp"
#include "coordination/coordinator_ops_status.hpp"
#include "coordination/coordinator_rpc.hpp"
#include "coordination/instance_status.hpp"
#include "coordination/raft_state.hpp"
#include "coordination/replication_instance_client.hpp"
#include "coordination/replication_instance_connector.hpp"
#include "flags/auth.hpp"
#include "metrics/prometheus_metrics.hpp"
#include "metrics/scoped_histogram_timer.hpp"
#include "utils/exponential_backoff.hpp"
#include "utils/join_vector.hpp"
#include "utils/logging.hpp"

#include <fmt/ranges.h>
#include <spdlog/spdlog.h>
#include <nlohmann/json.hpp>
#include <range/v3/range/conversion.hpp>
#include <range/v3/view/filter.hpp>
#include <range/v3/view/transform.hpp>

namespace {
using memgraph::coordination::ReplicationInstanceConnector;

auto FindReplicationInstance(std::string_view replication_instance_name,
                             std::list<ReplicationInstanceConnector> const &repl_instances)
    -> std::optional<std::reference_wrapper<const ReplicationInstanceConnector>> {
  auto const repl_instance =
      std::ranges::find_if(repl_instances, [replication_instance_name](ReplicationInstanceConnector const &instance) {
        return instance.InstanceName() == replication_instance_name;
      });

  if (repl_instance != repl_instances.end()) {
    return std::ref(*repl_instance);
  }

  return std::nullopt;
}
}  // namespace

namespace memgraph::coordination {
namespace {
constexpr std::string_view kUp{"up"};
constexpr std::string_view kDown{"down"};

// The same name-shape rule Auth::AddRole applies on data instances, so --auth-user-or-role-name-regex governs
// coordinator roles too. Without it a backticked identifier can carry arbitrary bytes and arbitrary length into the
// Raft log, which every role operation rewrites in full and every snapshot then copies.
auto RoleNameIsWellFormed(std::string_view const role_name) -> bool {
  // The flag is read once at startup and never changes; an unparseable pattern already fails startup where the auth
  // config is built.
  static std::regex const name_regex{FLAGS_auth_user_or_role_name_regex};
  return std::regex_match(std::string{role_name}, name_regex);
}

// Every region operation rewrites the full set into the Raft log and every snapshot copies it, so names are kept short
// and to a charset that covers cloud region identifiers.
constexpr std::size_t kMaxRegionNameLength{128};

auto RegionNameIsWellFormed(std::string_view const region_name) -> bool {
  auto const is_allowed = [](char const c) {
    return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '-' || c == '_' || c == '.';
  };
  return !region_name.empty() && region_name.size() <= kMaxRegionNameLength &&
         std::ranges::all_of(region_name, is_allowed);
}

// In cross-region mode a replica's mode follows from its region: region_replication_mode inside the primary region,
// ASYNC elsewhere.
auto ResolveReplicationMode(std::optional<std::string> const &region, std::string_view const primary_region,
                            replication_coordination_glue::ReplicationMode const region_replication_mode)
    -> replication_coordination_glue::ReplicationMode {
  return region == primary_region ? region_replication_mode : replication_coordination_glue::ReplicationMode::ASYNC;
}

auto ParseRegionReplicationMode(std::string_view const value) -> replication_coordination_glue::ReplicationMode {
  auto const upper = utils::ToUpperCase(value);
  if (upper == "SYNC"sv) {
    return replication_coordination_glue::ReplicationMode::SYNC;
  }
  if (upper == "STRICT_SYNC"sv) {
    return replication_coordination_glue::ReplicationMode::STRICT_SYNC;
  }
  throw std::invalid_argument{R"(Value must be either "SYNC" or "STRICT_SYNC".)"};
}

// Whether the instance is in the primary region and no other instance is, so removing it would leave that region empty.
auto IsLastInstanceInPrimaryRegion(std::vector<DataInstanceContext> const &data_instances,
                                   std::string_view const instance_name,
                                   std::optional<std::string> const &primary_region) -> bool {
  if (!primary_region.has_value()) {
    return false;
  }
  auto const in_primary_region = [&primary_region](auto const &instance) {
    return instance.config.region == primary_region;
  };
  auto const is_instance = [instance_name](auto const &instance) {
    return instance.config.instance_name == instance_name;
  };
  auto const instance = std::ranges::find_if(data_instances, is_instance);
  return instance != data_instances.end() && in_primary_region(*instance) &&
         std::ranges::count_if(data_instances, in_primary_region) == 1;
}
}  // namespace

using nuraft::ptr;
using namespace std::chrono_literals;

CoordinatorInstance::CoordinatorInstance(CoordinatorInstanceInitConfig const &config)
    : tls_config_(config.tls_config),
      coordinator_management_server_{ManagementServerConfig{io::network::Endpoint{
                                         kDefaultManagementServerIp, static_cast<uint16_t>(config.management_port)}},
                                     config.tls_config} {
  // Delay constructing of Raft state until everything is constructed in coordinator instance
  // since raft state will call become leader callback or become follower callback on construction.
  // If something is not yet constructed in coordinator instance, we get UB
  raft_state_ = std::make_unique<RaftState>(
      config, GetBecomeLeaderCallback(), GetBecomeFollowerCallback(), CoordinationClusterChangeObserver{this});
  UpdateClientConnectors(raft_state_->GetCoordinatorInstancesAux());
  raft_state_->InitRaftServer(config.tls_config);

  // Last thing to contruct is the server and RPC handlers (that use instance and raft state)
  CoordinatorInstanceManagementServerHandlers::Register(coordinator_management_server_, *this);
  MG_ASSERT(coordinator_management_server_.Start(), "Management server on coordinator couldn't be started.");
}

CoordinatorInstance::~CoordinatorInstance() {
  // Coordinator instance can be stuck in infinite loop of doing reconciliation of cluster state. We need to notify
  // thread that we are shutting down, and we need to stop state checks and thread pool before anything is destructed
  // otherwise thread pool can get task become leader, when raft_state_ ptr is already destructed
  // Order is important:
  // 1. Thread pool might be running with reconcile cluster state, or become follower, so we should shut that down
  // 2. Await shutdown of coordinator thread pool so that coordinator can't become follower or do reconcile cluster
  // state
  // 3. State checks running, we need to stop them before raft_state_ is destroyed

  // Step 1: Set our shutdown flag to prevent new work from being started
  ShuttingDown();

  // Step 2: Shutdown thread pool and wait for in-flight tasks to complete
  // This is safe now because:
  // - RaftState callbacks won't add new tasks (PrepareForShutdown was called)
  // - is_shutting_down_ flag prevents our callbacks from doing real work
  thread_pool_.ShutDown();

  // Here we cannot have any scheduled task with a callback nor can we add new tasks (since the is_shutting_down flag is
  // set) But RaftState is still alive and could call the callbacks. This is fine because raft_state_ is a unique
  // pointer and will be destroyed after this function. NOTE: Make sure lifetime of objects in the raft state callbacks
  // are not exceeded.

  // Step 3: Stop state checks on replication instances
  // No lock needed because:
  // - ReconcileClusterState can't be running (thread pool is shut down)
  // - Coordinator can't become follower (RaftState callbacks are disabled)
  // - User queries can't be running (memgraph awaits server shutdown before calling destructor)
  std::ranges::for_each(repl_instances_, [](auto &repl_instance) { repl_instance.StopStateCheck(); });
}

auto CoordinatorInstance::GetBecomeLeaderCallback() -> std::function<void()> {
  return [this]() {
    spdlog::trace("Executing become leader callback in thread {}.", std::this_thread::get_id());
    if (is_shutting_down_.load(std::memory_order_acquire)) {
      return;
    }
    status.store(CoordinatorStatus::LEADER_NOT_READY, std::memory_order_release);
    // Thread pool is needed because becoming leader is blocking action, and if we don't succeed to check state of
    // cluster we will try again and again in same thread, thus blocking progress of NuRaft leader election.
    thread_pool_.AddTask([this]() {
      // Double-check shutdown flag inside the task as well so the already scheduled task exits
      if (is_shutting_down_.load(std::memory_order_acquire)) {
        return;
      }
      this->ReconcileClusterState();
    });
  };
}

auto CoordinatorInstance::GetBecomeFollowerCallback() -> std::function<void()> {
  return [this]() {
    if (is_shutting_down_.load(std::memory_order_acquire)) {
      return;
    }
    status.store(CoordinatorStatus::FOLLOWER, std::memory_order_release);
    thread_pool_.AddTask([this]() {
      // Double-check shutdown flag inside the task as well so the already scheduled task exits
      if (is_shutting_down_.load(std::memory_order_acquire)) {
        return;
      }
      spdlog::info("Executing become follower callback in thread {}.", std::this_thread::get_id());
      // We need to stop checks before taking a lock because deadlock can happen if instances wait
      // to take a lock in state check, and this thread already has a lock and waits for instance to
      // be done with state check
      std::ranges::for_each(repl_instances_, [](auto &&repl_instance) {
        spdlog::trace("Stopping state check for instance {} in thread {}.",
                      repl_instance.InstanceName(),
                      std::this_thread::get_id());
        repl_instance.StopStateCheck();
        spdlog::trace("Stopped state check for instance {} in thread {}.",
                      repl_instance.InstanceName(),
                      std::this_thread::get_id());
      });
      auto lock = std::unique_lock{coord_instance_lock_};
      repl_instances_.clear();
    });
  };
}

auto CoordinatorInstance::GetLeaderCoordinatorData() const -> std::optional<LeaderCoordinatorData> {
  return raft_state_->GetLeaderCoordinatorData();
}

auto CoordinatorInstance::YieldLeadershipAsLeader() const -> YieldLeadershipStatus {
  // Resigning must work on any Raft leader, also on the one which isn't ready yet. That is the state in which the
  // operator needs this escape hatch the most, and forwarding cannot reach it because the leader never has a connector
  // to itself.
  if (!raft_state_->IsLeader()) {
    return YieldLeadershipStatus::NOT_LEADER;
  }

  raft_state_->YieldLeadership();
  return YieldLeadershipStatus::SUCCESS;
}

auto CoordinatorInstance::YieldLeadership() const -> YieldLeadershipStatus {
  if (auto const res = ForwardToLeader<YieldLeadershipRpc, YieldLeadershipStatus>(); res.has_value()) {
    return *res;
  }

  return YieldLeadershipAsLeader();
}

void CoordinatorInstance::UpdateClientConnectors(std::vector<CoordinatorInstanceAux> const &coord_instances_aux) const {
  auto connectors = coordinator_connectors_.Lock();

  std::erase_if(*connectors, [&coord_instances_aux](auto const &connector) {
    return std::ranges::none_of(coord_instances_aux, [coord_id = connector.first](auto const &instance_aux) {
      return instance_aux.id == coord_id;
    });
  });

  for (auto const &coordinator : coord_instances_aux) {
    if (coordinator.id == raft_state_->GetMyCoordinatorId()) {
      continue;
    }

    if (std::ranges::any_of(*connectors, [coordinator_id = coordinator.id](auto const &connector) {
          return connector.first == coordinator_id;
        })) {
      continue;
    }

    spdlog::trace("Creating new connector to coordinator with id {}, on endpoint:{}.",
                  coordinator.id,
                  coordinator.management_server);
    auto mgmt_endpoint = io::network::Endpoint::ParseAndCreateSocketOrAddress(coordinator.management_server);
    MG_ASSERT(mgmt_endpoint.has_value(), "Failed to create management server when creating new coordinator connector.");
    connectors->emplace_back(
        coordinator.id,
        std::make_shared<CoordinatorInstanceConnector>(ManagementServerConfig{std::move(*mgmt_endpoint)}, tls_config_));
  }
}

auto CoordinatorInstance::GetCoordinatorsInstanceStatus() const -> std::vector<InstanceStatus> {
  auto const get_coord_role = [](auto const coordinator_id, auto const curr_leader) -> std::string {
    return coordinator_id == curr_leader ? "leader" : "follower";
  };

  // Only the ready leader reports instances, so peer info from Raft is meaningful here.
  auto const stringify_coord_health = [this](auto const coordinator_id) -> std::string {
    return raft_state_->CoordLastSuccRespMs(coordinator_id) <
                   std::chrono::seconds{raft_state_->GetInstanceDownTimeoutSec()}
               ? kUp.data()
               : kDown.data();
  };

  auto const coordinators = raft_state_->GetCoordinatorInstancesAux();
  auto const curr_leader_id = raft_state_->GetLeaderId();

  std::vector<InstanceStatus> results;
  results.reserve(coordinators.size());

  for (auto const &coordinator : coordinators) {
    results.emplace_back(InstanceStatus{
        .instance_name = fmt::format("coordinator_{}", coordinator.id),
        .coordinator_server = coordinator.coordinator_server,
        .management_server = coordinator.management_server,
        .bolt_server = raft_state_->GetBoltServer(coordinator.id).value_or(""),
        .cluster_role = get_coord_role(coordinator.id, curr_leader_id),
        .health = stringify_coord_health(coordinator.id),
        .last_succ_resp_ms = raft_state_->CoordLastSuccRespMs(coordinator.id).count(),

    });
  }
  return results;
}

auto CoordinatorInstance::ShowInstancesAsLeader() const -> std::optional<std::vector<InstanceStatus>> {
  auto const stringify_repl_role = [this](auto const &connector) -> std::string {
    if (raft_state_->IsCurrentMain(connector.InstanceName())) return "main";
    // A down instance keeps the role recorded in the Raft log.
    if (!connector.IsAlive() && raft_state_->HasMainState(connector.InstanceName())) return "main";
    return "replica";
  };

  auto const stringify_repl_health = [](auto const &connector) -> std::string {
    return connector.IsAlive() ? "up" : "down";
  };

  auto get_instance_status = [&](auto const &instance) -> InstanceStatus {
    auto maybe_connector = FindReplicationInstance(instance.config.instance_name, repl_instances_);
    DMG_ASSERT(maybe_connector.has_value(),
               "Couldn't find ReplicationInstanceConnector for instance {}",
               instance.config.instance_name);
    auto &connector = maybe_connector->get();

    return {.instance_name = instance.config.instance_name,
            .management_server = instance.config.ManagementSocketAddress(),  // show non-resolved IP
            .bolt_server = instance.config.BoltSocketAddress(),              // show non-resolved IP
            .cluster_role = stringify_repl_role(connector),
            .health = stringify_repl_health(connector),
            .last_succ_resp_ms = connector.LastSuccRespMs().count()};
  };

  // TODO: (andi) Do I even need lock here?
  auto lock = std::shared_lock{coord_instance_lock_};

  spdlog::trace("Processing show instances request as leader.");

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    spdlog::trace("Leader is not ready, returning empty response.");
    return std::nullopt;
  }

  auto instances_status = GetCoordinatorsInstanceStatus();
  std::ranges::transform(
      raft_state_->GetDataInstancesContext(), std::back_inserter(instances_status), get_instance_status);

  spdlog::trace("Returning set of instances as leader.");
  return instances_status;
}

auto CoordinatorInstance::ShowInstance() const -> InstanceStatus {
  metrics::Metrics().global.show_instance->Increment();
  auto const curr_leader_id = raft_state_->GetLeaderId();
  auto const my_context = raft_state_->GetMyCoordinatorInstanceAux();
  std::string const role = std::invoke([curr_leader_id, my_id = raft_state_->GetMyCoordinatorId()] {
    return my_id == curr_leader_id ? "leader" : "follower";
  });

  return InstanceStatus{.instance_name = raft_state_->InstanceName(),
                        .coordinator_server = my_context.coordinator_server,         // show non-resolved IP
                        .management_server = my_context.management_server,           // show non-resolved IP
                        .bolt_server = raft_state_->GetMyBoltServer().value_or(""),  // show non-resolved IP
                        .cluster_role = role};
}

auto CoordinatorInstance::ShowInstances() const -> std::optional<std::vector<InstanceStatus>> {
  if (auto leader_results = ShowInstancesAsLeader(); leader_results.has_value()) {
    return leader_results;
  }

  auto const leader_id = raft_state_->GetLeaderId();
  if (leader_id == raft_state_->GetMyCoordinatorId()) {
    // We don't want to ask ourselves for instances, as the coordinator isn't ready as leader still.
    spdlog::trace("Coordinator itself not yet leader, no instances to report.");
    return std::nullopt;
  }

  if (leader_id == -1) {
    spdlog::trace("No leader found, no instances to report.");
    return std::nullopt;
  }

  auto const leader = FindClientConnector(leader_id);

  if (leader == nullptr) {
    spdlog::trace("Connection to leader not found, no instances to report.");
    return std::nullopt;
  }

  spdlog::trace("Sending show instances RPC to leader with id {}", leader_id);
  auto maybe_res = leader->SendRpc<ShowInstancesRpc>();

  if (!maybe_res.has_value() || !maybe_res->has_value()) {
    spdlog::trace("Couldn't get instances from leader {}. No instances to report.", leader_id);
    return std::nullopt;
  }

  spdlog::trace("Got instances from leader {}.", leader_id);
  return std::move(*maybe_res);
}

auto CoordinatorInstance::ReconcileClusterState() -> ReconcileClusterStateStatus {
  utils::ExponentialBackoff backoff{std::chrono::milliseconds(1000), std::chrono::seconds(60)};

  auto attempt_cnt{1};
  while (raft_state_->IsLeader()) {
    spdlog::trace("Trying to ensure cluster's healthy state. The coordinator is considered a leader. Attempt: {}.",
                  attempt_cnt++);
    switch (auto const result = ReconcileClusterState_()) {
      using enum ReconcileClusterStateStatus;
      case SUCCESS: {
        auto expected = CoordinatorStatus::LEADER_NOT_READY;
        if (!status.compare_exchange_strong(
                expected, CoordinatorStatus::LEADER_READY, std::memory_order_acq_rel, std::memory_order_acquire)) {
          if (expected == CoordinatorStatus::FOLLOWER) {
            spdlog::trace(
                "Reconcile cluster state finished successfully but coordinator in the meantime became follower.");
            metrics::Metrics().global.failed_to_become_leader->Increment();
            return ReconcileClusterStateStatus::NOT_LEADER_ANYMORE;
          }
          // We should never get into such state, but we log it for observability.
          spdlog::trace("Reconcile cluster state finished successfully but coordinator is already in state ready.");
          return result;
        }
        spdlog::info("Reconcile cluster state finished successfully. Leader is ready now.");
        metrics::Metrics().global.become_leader_success->Increment();
        return result;
      }
      case FAIL:
        spdlog::warn("ReconcileClusterState_ failed!");
        metrics::Metrics().global.failed_to_become_leader->Increment();
        break;
      case SHUTTING_DOWN:
        spdlog::trace("Stopping reconciliation as coordinator is shutting down.");
        metrics::Metrics().global.failed_to_become_leader->Increment();
        return result;
      case NOT_LEADER_ANYMORE:
        [[fallthrough]];
      case LEADER_FAILED:
        [[fallthrough]];
      case LEADER_NOT_FOUND: {
        metrics::Metrics().global.failed_to_become_leader->Increment();
        MG_ASSERT(false, "Invalid status handling. Crashing the database.");
      }
    }
    backoff.wait();
  }

  // It's possible that the instance got request to become follower since the start of executing this method.
  return ReconcileClusterStateStatus::NOT_LEADER_ANYMORE;
}

auto CoordinatorInstance::ReconcileClusterState_() -> ReconcileClusterStateStatus {
  spdlog::trace("Doing ReconcileClusterState_.");

  if (is_shutting_down_.load(std::memory_order_acquire)) {
    return ReconcileClusterStateStatus::SHUTTING_DOWN;
  }

  // Ordering is important here, we must stop frequent check before
  // taking lock to avoid deadlock between us stopping thread and thread wanting to take lock but can't because
  // we have it
  std::ranges::for_each(repl_instances_, [](auto &&repl_instance) {
    spdlog::trace("Stopping state checks for instance {}.", repl_instance.InstanceName());
    repl_instance.StopStateCheck();
    spdlog::trace("Stopped state check for instance {}.", repl_instance.InstanceName());
  });
  auto lock = std::unique_lock{coord_instance_lock_};
  repl_instances_.clear();

  auto const raft_state_data_instances = raft_state_->GetDataInstancesContext();

  // Reconciliation shouldn't be done on single coordinator and if there are no data instances
  if (raft_state_data_instances.empty()) {
    return ReconcileClusterStateStatus::SUCCESS;
  }

  auto current_mains =
      raft_state_data_instances | ranges::views::filter([raft_state_ptr = raft_state_.get()](auto const &instance) {
        return raft_state_ptr->IsCurrentMain(instance.config.instance_name);
      });

  auto const num_mains = std::ranges::distance(current_mains);

  if (num_mains > 1) {
    LOG_FATAL(
        "Found more than one current main. System cannot operate under this assumption, please contact the support.");
  }

  std::ranges::for_each(raft_state_data_instances, [this](auto const &data_instance) {
    auto &instance = repl_instances_.emplace_back(data_instance.config,
                                                  this,
                                                  raft_state_->GetInstanceDownTimeoutSec(),
                                                  raft_state_->GetInstanceHealthCheckFrequencySec(),
                                                  tls_config_

    );
    instance.StartStateCheck();
  });

  if (num_mains == 1) {
    // If we have alive MAIN instance we expect that the cluster was in the correct state already. We can start
    // frequent checks.
    auto main_instance = std::ranges::begin(current_mains);
    spdlog::trace("Found main instance {}.", main_instance->config.instance_name);
    for (auto &instance : repl_instances_) {
      instance.StartStateCheck();
    }
    return ReconcileClusterStateStatus::SUCCESS;
  }

  if (num_mains == 0) {
    spdlog::trace(
        "No main can be determined from the current state in logs. Trying to find the most up to date instance.");
    switch (TryFailover()) {
      case FailoverStatus::SUCCESS: {
        for (auto &instance : repl_instances_) {
          instance.StartStateCheck();
        }
        spdlog::info("Exiting ReconcileClusterState_. Cluster is in healthy state.");
        return ReconcileClusterStateStatus::SUCCESS;
      };
      case FailoverStatus::NO_INSTANCE_ALIVE: {
        spdlog::warn("Failover failed because no instance is alive.");
        return ReconcileClusterStateStatus::FAIL;
      };
      case FailoverStatus::RAFT_FAILURE: {
        spdlog::warn("Writing to Raft log failed, reconciliation task will be scheduled.");
        return ReconcileClusterStateStatus::FAIL;
      };
    };
  }

  LOG_FATAL("Unreachable code reached when leadership is changed. Num of mains: {}", num_mains);
}

auto CoordinatorInstance::TryVerifyOrCorrectClusterState() -> ReconcileClusterStateStatus {
  // Follows nomenclature from replication handler where Try<> means doing action from the
  // user query.
  auto const leader_id = raft_state_->GetLeaderId();
  auto expected = CoordinatorStatus::LEADER_READY;
  // If atomically changing leader_ready to leader_not_ready failed it means I am not the current leader and I should I
  // try to forward the request to the current leader.
  if (!status.compare_exchange_strong(
          expected, CoordinatorStatus::LEADER_NOT_READY, std::memory_order_acq_rel, std::memory_order_acquire)) {
    if (auto const leader = FindClientConnector(leader_id); leader != nullptr) {
      return leader->SendRpc<ForceResetRpc>().value_or(false) ? ReconcileClusterStateStatus::SUCCESS
                                                              : ReconcileClusterStateStatus::LEADER_FAILED;
    }

    return ReconcileClusterStateStatus::LEADER_NOT_FOUND;
  }
  return ReconcileClusterState();
}

void CoordinatorInstance::ShuttingDown() { is_shutting_down_.store(true, std::memory_order_release); }

auto CoordinatorInstance::TryFailover() const -> FailoverStatus {
  metrics::ScopedHistogramTimer const timer{metrics::Metrics().global.data_failover_seconds};
  auto const maybe_most_up_to_date_instance = GetInstanceForFailover();
  if (!maybe_most_up_to_date_instance) {
    spdlog::error("Couldn't choose instance for failover, check logs for more details.");
    metrics::Metrics().global.no_alive_instance_failed_failovers->Increment();
    return FailoverStatus::NO_INSTANCE_ALIVE;
  }

  auto const &new_main_name = *maybe_most_up_to_date_instance;
  spdlog::info("Found new main instance {} while doing failover.", new_main_name);

  auto data_instances = raft_state_->GetDataInstancesContext();

  auto const new_main_uuid = utils::UUID{};
  auto const not_main = [&new_main_name](auto &&instance) { return instance.config.instance_name != new_main_name; };

  for (auto &data_instance : data_instances | ranges::views::filter(not_main)) {
    data_instance.status = ReplicationRole::REPLICA;
    data_instance.instance_uuid = new_main_uuid;
  }

  const auto main_data_instance = std::ranges::find_if(data_instances, [&new_main_name](auto &&data_instance) {
    return data_instance.config.instance_name == new_main_name;
  });

  main_data_instance->instance_uuid = new_main_uuid;
  main_data_instance->status = ReplicationRole::MAIN;

  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.data_instances_ = std::move(data_instances),
                                                 // NOLINTNEXTLINE
                                                 .current_main_uuid_ = new_main_uuid};

  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting failover. Writing to Raft failed.");
    metrics::Metrics().global.raft_failed_failovers->Increment();
    return FailoverStatus::RAFT_FAILURE;
  }

  metrics::Metrics().global.successful_failovers->Increment();
  return FailoverStatus::SUCCESS;
}

auto CoordinatorInstance::SetReplicationInstanceToMain(std::string_view new_main_name)
    -> SetInstanceToMainCoordinatorStatus {
  auto lock = std::lock_guard{coord_instance_lock_};

  if (auto const res =
          ForwardStatusToLeader<SetInstanceToMainRpc, SetInstanceToMainCoordinatorStatus>(std::string{new_main_name});
      res.has_value()) {
    return *res;
  }

  // The coordinator could be in LEADER_NOT_READY state because it restarted and before the restart user called
  // `DEMOTE instance <instance_name>`. The cluster is without the main instance which will forbid
  // ReconcileClusterState from succeeding.
  if (status.load(std::memory_order_acquire) == CoordinatorStatus::FOLLOWER) {
    return SetInstanceToMainCoordinatorStatus::NOT_LEADER;
  }

  auto data_instances = raft_state_->GetDataInstancesContext();
  auto main_data_instance = std::ranges::find_if(data_instances, [new_main_name](auto const &data_instance) {
    return data_instance.config.instance_name == new_main_name;
  });

  if (main_data_instance == std::ranges::end(data_instances)) {
    spdlog::error("Instance {} not registered. Please register it using REGISTER INSTANCE query.", new_main_name);
    return SetInstanceToMainCoordinatorStatus::NO_INSTANCE_WITH_NAME;
  }

  // In cross-region mode the reconciliation loop places the main in the primary region.
  if (raft_state_->GetPrimaryRegion().has_value()) {
    return SetInstanceToMainCoordinatorStatus::PRIMARY_REGION_SET;
  }

  if (raft_state_->MainExists()) {
    return SetInstanceToMainCoordinatorStatus::MAIN_ALREADY_EXISTS;
  }

  auto const is_new_main_connector = [new_main_name](auto const &instance) {
    return instance.InstanceName() == new_main_name;
  };

  auto new_main_connector = std::ranges::find_if(repl_instances_, is_new_main_connector);

  // Small probability that it can occur during coordinator's startup
  if (new_main_connector == std::ranges::end(repl_instances_)) {
    spdlog::error(
        "Instance {} found in Raft but no connector exists "
        "(coordinator not ready yet). Retry the operation.",
        new_main_name);
    return SetInstanceToMainCoordinatorStatus::NO_INSTANCE_WITH_NAME;
  }

  // Update new role
  main_data_instance->status = ReplicationRole::MAIN;
  auto const new_main_uuid = utils::UUID{};

  // Update UUID for all replicas and new main
  for (auto &data_instance : data_instances) {
    data_instance.instance_uuid = new_main_uuid;
  }

  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.data_instances_ = data_instances,
                                                 // NOLINTNEXTLINE
                                                 .current_main_uuid_ = new_main_uuid};

  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting setting instance to main. Writing to Raft failed.");
    return SetInstanceToMainCoordinatorStatus::RAFT_LOG_ERROR;
  }

  // TODO: (andi) This could be sent in parallel
  for (auto const &instance : repl_instances_) {
    if (!is_new_main_connector(instance)) {
      // Even if swapping doesn't succeed here, we will do it again in the callbacks.
      instance.SendSwapAndUpdateUUID(new_main_uuid);
    }
  }

  // TODO: (andi) This could also be sent in parallel
  auto repl_clients_info =
      data_instances |
      ranges::views::filter([&](auto const &instance) { return instance.config.instance_name != new_main_name; }) |
      ranges::views::transform([&](auto const &instance) { return instance.config.replication_client_info; }) |
      ranges::to<ReplicationClientsInfo>();

  // The new main comes up writeable unless the cluster is deliberately in read-only mode.
  auto const writing_enabled = !raft_state_->GetGlobalReadOnly();
  if (!new_main_connector->SendRpc<PromoteToMainRpc>(new_main_uuid, std::move(repl_clients_info), writing_enabled)) {
    spdlog::warn(
        "Failed to promote instance {} to main. The change is however peristed in Raft so promotion will be tried "
        "again in the reconciliation loop. No need for you to retry the operation.",
        new_main_name);
  } else {
    spdlog::info("Successfully promoted instance {} to main", new_main_name);
  }

  return SetInstanceToMainCoordinatorStatus::SUCCESS;
}

auto CoordinatorInstance::DemoteInstanceToReplica(std::string_view instance_name) -> DemoteInstanceCoordinatorStatus {
  metrics::Metrics().global.demote_instance->Increment();
  auto lock = std::lock_guard{coord_instance_lock_};

  if (auto const res = ForwardToLeader<DemoteInstanceRpc, DemoteInstanceCoordinatorStatus>(std::string{instance_name});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return DemoteInstanceCoordinatorStatus::NOT_LEADER;
  }

  auto const name_matches = [instance_name](auto &&instance) { return instance.InstanceName() == instance_name; };

  auto repl_instance = std::ranges::find_if(repl_instances_, name_matches);
  if (repl_instance == repl_instances_.end()) {
    return DemoteInstanceCoordinatorStatus::NO_INSTANCE_WITH_NAME;
  }

  auto data_instances_cache = raft_state_->GetDataInstancesContext();
  auto data_instance = std::ranges::find_if(data_instances_cache, [instance_name](auto const &data_instance) {
    return data_instance.config.instance_name == instance_name;
  });
  DMG_ASSERT(data_instance != std::ranges::end(data_instances_cache),
             "Inconsistency between connectors and Raft state");
  if (data_instance->status == ReplicationRole::REPLICA) {
    return DemoteInstanceCoordinatorStatus::ALREADY_REPLICA;
  }

  data_instance->status = ReplicationRole::REPLICA;

  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.data_instances_ = std::move(data_instances_cache)};

  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting demoting instance. Writing to Raft failed.");
    return DemoteInstanceCoordinatorStatus::RAFT_LOG_ERROR;
  }

  if (!repl_instance->SendRpc<DemoteMainToReplicaRpc>(data_instance->config.replication_client_info)) {
    spdlog::warn(
        "Failed to demote instance {} to replica. Operation still persisted in Raft, demotion will be tried in the "
        "reconciliation loop again",
        instance_name);
  } else {
    spdlog::info("Successfully demoted instance {} to replica.", instance_name);
  }

  return DemoteInstanceCoordinatorStatus::SUCCESS;
}

auto CoordinatorInstance::RegisterReplicationInstance(DataInstanceConfig config) -> RegisterInstanceCoordinatorStatus {
  if (config.region.has_value() && !RegionNameIsWellFormed(*config.region)) {
    return RegisterInstanceCoordinatorStatus::INVALID_REGION_NAME;
  }

  // TODO: (andi) Can I move further down this lock
  auto lock = std::lock_guard{coord_instance_lock_};

  if (auto const res = ForwardStatusToLeader<RegisterInstanceRpc, RegisterInstanceCoordinatorStatus>(config);
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return RegisterInstanceCoordinatorStatus::NOT_LEADER;
  }

  if (config.region.has_value() && !raft_state_->GetRegions().contains(*config.region)) {
    return RegisterInstanceCoordinatorStatus::NO_SUCH_REGION;
  }

  // In cross-region mode the coordinator resolves the replication mode from the region.
  if (auto const primary_region = raft_state_->GetPrimaryRegion(); primary_region.has_value()) {
    if (!config.region.has_value()) {
      return RegisterInstanceCoordinatorStatus::REGION_REQUIRED;
    }
    // The query can only name ASYNC or STRICT_SYNC; it sends SYNC when no mode is named.
    auto &replication_mode = config.replication_client_info.replication_mode;
    if (replication_mode != replication_coordination_glue::ReplicationMode::SYNC) {
      return RegisterInstanceCoordinatorStatus::REPLICATION_MODE_FORBIDDEN;
    }
    replication_mode = ResolveReplicationMode(config.region, *primary_region, raft_state_->GetRegionReplicationMode());
  }

  auto data_instances = raft_state_->GetDataInstancesContext();

  if (std::ranges::any_of(data_instances, [new_instance_name = config.instance_name](auto const &instance) {
        return instance.config.instance_name == new_instance_name;
      })) {
    return RegisterInstanceCoordinatorStatus::NAME_EXISTS;
  }

  if (std::ranges::any_of(data_instances, [&config](auto const &instance) {
        return instance.config.ManagementSocketAddress() == config.ManagementSocketAddress();
      })) {
    return RegisterInstanceCoordinatorStatus::MGMT_ENDPOINT_EXISTS;
  }

  if (std::ranges::any_of(data_instances, [&config](auto const &instance) {
        return instance.config.ReplicationSocketAddress() == config.ReplicationSocketAddress();
      })) {
    return RegisterInstanceCoordinatorStatus::REPL_ENDPOINT_EXISTS;
  }

  if (config.replication_client_info.replication_mode == replication_coordination_glue::ReplicationMode::STRICT_SYNC) {
    if (std::ranges::any_of(data_instances, [](auto const &instance) {
          return instance.config.replication_client_info.replication_mode ==
                 replication_coordination_glue::ReplicationMode::SYNC;
        })) {
      return RegisterInstanceCoordinatorStatus::STRICT_SYNC_AND_SYNC_FORBIDDEN;
    }

  } else if (config.replication_client_info.replication_mode == replication_coordination_glue::ReplicationMode::SYNC) {
    if (std::ranges::any_of(data_instances, [](auto const &instance) {
          return instance.config.replication_client_info.replication_mode ==
                 replication_coordination_glue::ReplicationMode::STRICT_SYNC;
        })) {
      return RegisterInstanceCoordinatorStatus::STRICT_SYNC_AND_SYNC_FORBIDDEN;
    }
  }

  auto const curr_main_uuid = raft_state_->GetCurrentMainUUID();

  data_instances.emplace_back(config, ReplicationRole::REPLICA, curr_main_uuid);

  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.data_instances_ = std::move(data_instances)};

  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting instance registration. Writing to Raft failed.");
    return RegisterInstanceCoordinatorStatus::RAFT_LOG_ERROR;
  }

  auto *new_instance = &repl_instances_.emplace_back(config,
                                                     this,
                                                     raft_state_->GetInstanceDownTimeoutSec(),
                                                     raft_state_->GetInstanceHealthCheckFrequencySec(),
                                                     tls_config_);

  // Try sending RPC now but the failure is not fatal, we will try again in the reconciliation loop
  // From the user's perspective, as soon as the log is committed to Raft logs, the in-memory state will eventually
  // become correct. Best effort here.
  if (!new_instance->SendRpc<DemoteMainToReplicaRpc>(config.replication_client_info, curr_main_uuid)) {
    spdlog::warn(
        "Failed to demote instance {} to replica. The operation is still persisted in Raft logs. Sending RPC will be "
        "retried in the next iteration of the reconciliation loop.",
        config.instance_name);
  } else {
    spdlog::info("Successfully demoted instance {} to replica.", config.instance_name);
  }

  if (auto const main_name = raft_state_->TryGetCurrentMainName(); main_name.has_value()) {
    // Find main from the cache
    auto const maybe_current_main = FindReplicationInstance(*main_name, repl_instances_);
    DMG_ASSERT(maybe_current_main.has_value(), "Couldn't find instance {} in local storage.", *main_name);

    if (auto const &current_main = maybe_current_main->get();
        !current_main.SendRpc<RegisterReplicaOnMainRpc>(curr_main_uuid, config.replication_client_info)) {
      spdlog::warn(
          "Failed to register instance {} on the current main instance {}. The operation is still persisted in Raft "
          "logs and will be retried in the next iteration of the reconciliation loop.",
          config.instance_name,
          main_name);
    }
  }

  new_instance->StartStateCheck();

  spdlog::info("Instance {} registered", config.instance_name);
  return RegisterInstanceCoordinatorStatus::SUCCESS;
}

auto CoordinatorInstance::UnregisterReplicationInstance(std::string_view instance_name)
    -> UnregisterInstanceCoordinatorStatus {
  metrics::Metrics().global.unregister_repl_instance->Increment();
  if (auto const res =
          ForwardStatusToLeader<UnregisterInstanceRpc, UnregisterInstanceCoordinatorStatus>(std::string{instance_name});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return UnregisterInstanceCoordinatorStatus::NOT_LEADER;
  }

  auto lock = std::lock_guard{coord_instance_lock_};

  auto maybe_instance = FindReplicationInstance(instance_name, repl_instances_);
  if (!maybe_instance) {
    return UnregisterInstanceCoordinatorStatus::NO_INSTANCE_WITH_NAME;
  }

  auto const &inst_to_remove = maybe_instance->get();

  auto const is_current_main = [this](auto const &instance) {
    return raft_state_->IsCurrentMain(instance.InstanceName()) && instance.IsAlive();
  };

  // Cannot unregister current main
  if (is_current_main(inst_to_remove)) {
    return UnregisterInstanceCoordinatorStatus::IS_MAIN;
  }

  auto new_data_instances = raft_state_->GetDataInstancesContext();
  if (IsLastInstanceInPrimaryRegion(new_data_instances, instance_name, raft_state_->GetPrimaryRegion())) {
    return UnregisterInstanceCoordinatorStatus::LAST_INSTANCE_IN_PRIMARY_REGION;
  }

  auto const [first, last] = std::ranges::remove_if(new_data_instances, [instance_name](auto const &data_instance) {
    return data_instance.config.instance_name == instance_name;
  });
  new_data_instances.erase(first, last);

  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.data_instances_ = std::move(new_data_instances)};

  // Append new cluster state.
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    return UnregisterInstanceCoordinatorStatus::RAFT_LOG_ERROR;
  }

  auto curr_main = std::ranges::find_if(repl_instances_, is_current_main);
  // If there is no main in the cluster, we still persist the operation in the Raft and future main will unregister it
  // at some point later
  if (curr_main != repl_instances_.end()) {
    // Even if RPC fails, this is still a success from user's perspective because we will retry this operation in the
    // reconciliation loop. Best effort RPC handling
    if (!curr_main->SendRpc<UnregisterReplicaRpc>(instance_name)) {
      spdlog::warn(
          "Failed to unregister replica {} from the current main. The operation is still persisted in Raft log and RPC "
          "will be sent again automatically in the next iteration of the reconciliation loop",
          instance_name);
    } else {
      spdlog::info("Replica {} successfully unregistered from the current main.", instance_name);
    }
  }

  // We can delete connector for the instance we are removing indepedently from the RPC result
  std::erase_if(repl_instances_,
                [instance_name](auto const &instance) { return instance.InstanceName() == instance_name; });
  // Update cache entry
  replicas_num_txns_cache_.erase(std::string{instance_name});

  return UnregisterInstanceCoordinatorStatus::SUCCESS;
}

auto CoordinatorInstance::RemoveCoordinatorInstance(int coordinator_id) const -> RemoveCoordinatorInstanceStatus {
  metrics::Metrics().global.remove_coord_instance->Increment();
  if (auto const res = ForwardToLeader<RemoveCoordinatorRpc, RemoveCoordinatorInstanceStatus>(coordinator_id);
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return RemoveCoordinatorInstanceStatus::NOT_LEADER;
  }

  auto lock = std::lock_guard{coord_instance_lock_};

  // The Raft configuration and the application context are updated in two steps, so a removal that timed out
  // locally may have left the coordinator in only one of them. Each step runs only where the coordinator still is,
  // which lets a retry finish the removal.
  auto coordinator_instances_context = raft_state_->GetCoordinatorInstancesContext();
  bool const in_context = std::erase_if(coordinator_instances_context, [coordinator_id](auto const &coordinator) {
                            return coordinator.id == coordinator_id;
                          }) == 1;
  bool const in_raft_config =
      std::ranges::contains(raft_state_->GetCoordinatorInstancesAux(), coordinator_id, &CoordinatorInstanceAux::id);

  if (!in_context && !in_raft_config) {
    return RemoveCoordinatorInstanceStatus::NO_SUCH_ID;
  }

  if (in_raft_config) {
    if (auto const res = raft_state_->RemoveCoordinatorInstance(coordinator_id);
        res != RemoveCoordinatorInstanceStatus::SUCCESS) {
      return res;
    }
  } else {
    spdlog::info("Coordinator {} is already gone from the Raft configuration, finishing the application-level removal.",
                 coordinator_id);
  }

  if (!in_context) {
    return RemoveCoordinatorInstanceStatus::SUCCESS;
  }

  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.coordinator_instances_ = std::move(coordinator_instances_context)};

  // If we managed to remove it from the NuRaft configuration but not to our app logs. If this fails, not good.
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    LOG_FATAL("Couldn't append application log when removing coordinator {} from the cluster. ", coordinator_id);
  }
  spdlog::info("Removed coordinator {} from local coordinator instance.", coordinator_id);

  return RemoveCoordinatorInstanceStatus::SUCCESS;
}

auto CoordinatorInstance::AddCoordinatorInstance(CoordinatorInstanceConfig const &config) const
    -> AddCoordinatorInstanceStatus {
  if (auto const res = ForwardToLeader<AddCoordinatorRpc, AddCoordinatorInstanceStatus>(config); res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return AddCoordinatorInstanceStatus::NOT_LEADER;
  }

  auto lock = std::lock_guard{coord_instance_lock_};

  auto const bolt_server_to_add = config.bolt_server.SocketAddress();
  auto const id_to_add = config.coordinator_id;

  auto coordinator_instances_context = raft_state_->GetCoordinatorInstancesContext();

  if (std::ranges::contains(coordinator_instances_context, config.coordinator_id, &CoordinatorInstanceContext::id)) {
    spdlog::error("Trying to set-up a coordinator with id which is already added to the cluster.");
    return AddCoordinatorInstanceStatus::ID_ALREADY_EXISTS;
  }

  {
    auto const existing_coord = std::ranges::find_if(
        coordinator_instances_context,
        [&bolt_server_to_add](auto const &coord) { return coord.bolt_server == bolt_server_to_add; });

    if (existing_coord != coordinator_instances_context.end()) {
      spdlog::warn(
          "You are trying to set-up a coordinator with the same bolt server as on coordinator {}. That is a valid "
          "option but please double-check that's what you really want. The coordinator will be added so if you want "
          "to undo this action, use 'REMOVE "
          "COORDINATOR' query.",
          existing_coord->id);
    }
  }

  coordinator_instances_context.emplace_back(
      CoordinatorInstanceContext{.id = config.coordinator_id, .bolt_server = bolt_server_to_add});

  // Adding new coordinator
  if (id_to_add != raft_state_->GetMyCoordinatorId()) {
    return AddNewCoordinator(config, coordinator_instances_context);
  } else {
    return AddSelfCoordinator(config, coordinator_instances_context);
  }
}

auto CoordinatorInstance::AddNewCoordinator(
    CoordinatorInstanceConfig const &config,
    std::vector<CoordinatorInstanceContext> const &coordinator_instances_context) const
    -> AddCoordinatorInstanceStatus {
  auto const coordinator_instances_aux = raft_state_->GetCoordinatorInstancesAux();

  {
    auto const existing_coord = std::ranges::find_if(
        coordinator_instances_aux,
        [coordinator_id = config.coordinator_id](auto const &coord) { return coord.id == coordinator_id; });

    if (existing_coord != coordinator_instances_aux.end()) {
      return AddCoordinatorInstanceStatus::ID_ALREADY_EXISTS;
    }
  }

  {
    auto const existing_coord = std::ranges::find_if(
        coordinator_instances_aux, [mgmt_server = config.management_server.SocketAddress()](auto const &coord) {
          return coord.management_server == mgmt_server;
        });

    if (existing_coord != coordinator_instances_aux.end()) {
      return AddCoordinatorInstanceStatus::MGMT_ENDPOINT_ALREADY_EXISTS;
    }
  }

  {
    auto const existing_coord = std::ranges::find_if(
        coordinator_instances_aux, [coord_server = config.coordinator_server.SocketAddress()](auto const &coord) {
          return coord.coordinator_server == coord_server;
        });

    if (existing_coord != coordinator_instances_aux.end()) {
      return AddCoordinatorInstanceStatus::COORDINATOR_ENDPOINT_ALREADY_EXISTS;
    }
  }

  // We only need to add coordinator instance on Raft level if it's some new instance
  if (auto const res = raft_state_->AddCoordinatorInstance(config); res != AddCoordinatorInstanceStatus::SUCCESS) {
    return res;
  }
  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.coordinator_instances_ = coordinator_instances_context};

  // If we managed to add the instance to the NuRaft configuration but not to our app logs that is a fatal failure
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    LOG_FATAL(
        "Couldn't append application log when adding coordinator {} to the cluster. Please restart your instance "
        "with "
        "a fresh data directory and try again. If you already partially connected a cluster, please delete data "
        "directories of other coordinators too.",
        config.coordinator_id);
  }
  return AddCoordinatorInstanceStatus::SUCCESS;
}

auto CoordinatorInstance::AddSelfCoordinator(
    CoordinatorInstanceConfig const &config,
    std::vector<CoordinatorInstanceContext> const &coordinator_instances_context) const
    -> AddCoordinatorInstanceStatus {
  // I am adding myself
  auto const my_aux = raft_state_->GetMyCoordinatorInstanceAux();
  if (config.coordinator_server.SocketAddress() != my_aux.coordinator_server) {
    spdlog::error("Failed to add server since NuRaft server has been started with different network configuration!");
    return AddCoordinatorInstanceStatus::DIFF_NETWORK_CONFIG;
  }
  if (config.management_server.SocketAddress() != my_aux.management_server) {
    spdlog::error(
        "Failed to add server since management server has been started with different network configuration!");
    return AddCoordinatorInstanceStatus::DIFF_NETWORK_CONFIG;
  }

  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.coordinator_instances_ = coordinator_instances_context};

  // Not a fatal failure when adding myself
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error(
        "Couldn't append application log when adding coordinator {} to the cluster. Please retry the operation.",
        config.coordinator_id);
    return AddCoordinatorInstanceStatus::RAFT_LOG_ERROR;
  }

  return AddCoordinatorInstanceStatus::SUCCESS;
}

auto CoordinatorInstance::SetCoordinatorSetting(std::string_view const setting_name,
                                                std::string_view const setting_value) const
    -> SetCoordinatorSettingStatus {
  // Run on a follower, the write is forwarded to the leader; the response carries the leader's exact status.
  if (auto const res = ForwardStatusToLeader<SetCoordinatorSettingRpc, SetCoordinatorSettingStatus>(
          std::pair{std::string{setting_name}, std::string{setting_value}});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return SetCoordinatorSettingStatus::NOT_LEADER;
  }

  if (constexpr std::array settings{kEnabledReadsOnMain,
                                    kSyncFailoverOnly,
                                    kMaxFailoverLagOnReplica,
                                    kMaxReplicaReadLag,
                                    kDeltasBatchProgressSize,
                                    kInstanceDownTimeoutSec,
                                    kInstanceHealthCheckFreqSec,
                                    kGlobalReadOnly,
                                    kRegionReplicationMode};
      !std::ranges::contains(settings, setting_name)) {
    return SetCoordinatorSettingStatus::UNKNOWN_SETTING;
  }

  auto const parse_bool = [](std::string_view const value) -> bool {
    auto const lowered = utils::ToLowerCase(value);
    if (lowered == "true"sv) {
      return true;
    }
    if (lowered == "false"sv) {
      return false;
    }
    throw std::invalid_argument{R"(Value must be either "true" or "false".)"};
  };

  // Held from reading the data instances until their rewritten modes commit, so no concurrent write is lost.
  auto region_lock = std::unique_lock{coord_instance_lock_, std::defer_lock};
  CoordinatorClusterStateDelta delta_state;
  try {
    if (setting_name == kMaxFailoverLagOnReplica) {
      delta_state.max_failover_replica_lag_ = utils::ParseStringToUint<uint64_t>(setting_value);
    } else if (setting_name == kEnabledReadsOnMain) {
      delta_state.enabled_reads_on_main_ = utils::ToLowerCase(setting_value) == "true"sv;
    } else if (setting_name == kSyncFailoverOnly) {
      delta_state.sync_failover_only_ = utils::ToLowerCase(setting_value) == "true"sv;
    } else if (setting_name == kMaxReplicaReadLag) {
      delta_state.max_replica_read_lag_ = utils::ParseStringToUint<uint64_t>(setting_value);
    } else if (setting_name == kDeltasBatchProgressSize) {
      delta_state.deltas_batch_progress_size_ = utils::ParseStringToUint<uint64_t>(setting_value);
    } else if (setting_name == kInstanceDownTimeoutSec) {
      delta_state.instance_down_timeout_sec_ = utils::ParseStringToUint<uint32_t>(setting_value);
    } else if (setting_name == kInstanceHealthCheckFreqSec) {
      auto const freq_sec = utils::ParseStringToUint<uint32_t>(setting_value);
      // Unlike other scheduler-backed settings (e.g. storage_snapshot_interval_sec), 0 has no "disabled"
      // meaning here: StartStateCheck() MG_ASSERTs on freq < kMinInstanceHealthCheckFreqSec, so a committed 0
      // aborts the coordinator on the next REGISTER INSTANCE or reconcile, and — since Raft replicates it —
      // keeps doing so on restart. This guard only stops new 0s; a 0 already in the log or a snapshot is still
      // applied verbatim on recovery.
      if (freq_sec < kMinInstanceHealthCheckFreqSec) {
        spdlog::error("Error occurred while trying to update {} to {}. Error: value must be >= {}.",
                      setting_name,
                      setting_value,
                      kMinInstanceHealthCheckFreqSec);
        return SetCoordinatorSettingStatus::INVALID_ARGUMENT;
      }
      delta_state.instance_health_check_frequency_sec_ = freq_sec;
    } else if (setting_name == kGlobalReadOnly) {
      delta_state.global_read_only_ = parse_bool(setting_value);
    } else if (setting_name == kRegionReplicationMode) {
      auto const region_replication_mode = ParseRegionReplicationMode(setting_value);
      delta_state.region_replication_mode_ = region_replication_mode;
      region_lock.lock();
      // The stored mode of every primary-region instance is rewritten in the same entry.
      if (auto const primary_region = raft_state_->GetPrimaryRegion(); primary_region.has_value()) {
        auto data_instances = raft_state_->GetDataInstancesContext();
        for (auto &instance : data_instances) {
          instance.config.replication_client_info.replication_mode =
              ResolveReplicationMode(instance.config.region, *primary_region, region_replication_mode);
        }
        delta_state.data_instances_ = std::move(data_instances);
      }
    }
  } catch (std::exception const &e) {
    spdlog::error("Error occurred while trying to update {} to {}. Error: {}", setting_name, setting_value, e.what());
    return SetCoordinatorSettingStatus::INVALID_ARGUMENT;
  }

  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting the update of coordinator setting {}. Writing to Raft failed.", setting_name);
    return SetCoordinatorSettingStatus::RAFT_LOG_ERROR;
  }

  // Kinda like post-commit hooks/callbacks
  if (setting_name == kInstanceDownTimeoutSec) {
    auto guard = std::lock_guard{coord_instance_lock_};
    for (auto const &repl_instance_connector : repl_instances_) {
      repl_instance_connector.UpdateInstanceDownTimeoutSec(raft_state_->GetInstanceDownTimeoutSec());
    }
  } else if (setting_name == kInstanceHealthCheckFreqSec) {
    auto guard = std::lock_guard{coord_instance_lock_};
    for (auto const &repl_instance_connector : repl_instances_) {
      repl_instance_connector.UpdateHealthCheckFrequencySec(raft_state_->GetInstanceHealthCheckFrequencySec());
    }
  }

  return SetCoordinatorSettingStatus::SUCCESS;
}

auto CoordinatorInstance::CreateRole(std::string_view const role_name) const -> CreateRoleStatus {
  // Validated before forwarding, so a malformed name is rejected on whichever coordinator received the query without
  // an RPC round trip, and again on the leader when the request does arrive over RPC. The reserved name is refused here
  // too, not only by the interpreter, because a follower on an older version forwards it unchecked.
  if (!RoleNameIsWellFormed(role_name) || auth::IsInternalSystemUsername(role_name)) {
    return CreateRoleStatus::INVALID_ROLE_NAME;
  }

  // Run on a follower, the write is forwarded to the leader; the response collapses to success/failure.
  if (auto const res = ForwardStatusToLeader<CreateRoleRpc, CreateRoleStatus>(std::string{role_name});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return CreateRoleStatus::NOT_LEADER;
  }

  auto lock = std::lock_guard{coord_instance_lock_};
  auto roles = raft_state_->GetRoles();
  if (std::ranges::contains(roles, role_name, &CoordinatorRole::name)) {
    return CreateRoleStatus::ROLE_ALREADY_EXISTS;
  }
  // New roles start with an empty privilege mask; GRANT populates it later.
  roles.emplace_back(CoordinatorRole{.name = std::string{role_name}, .permissions = 0});

  CoordinatorClusterStateDelta delta_state;
  delta_state.roles_ = std::move(roles);
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting creation of role {}. Writing to Raft failed.", role_name);
    return CreateRoleStatus::RAFT_LOG_ERROR;
  }

  return CreateRoleStatus::SUCCESS;
}

auto CoordinatorInstance::DropRole(std::string_view const role_name) const -> DropRoleStatus {
  // Run on a follower, the write is forwarded to the leader; the response collapses to success/failure.
  if (auto const res = ForwardStatusToLeader<DropRoleRpc, DropRoleStatus>(std::string{role_name}); res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return DropRoleStatus::NOT_LEADER;
  }

  auto lock = std::lock_guard{coord_instance_lock_};
  auto roles = raft_state_->GetRoles();
  auto const removed =
      std::erase_if(roles, [role_name](CoordinatorRole const &role) { return role.name == role_name; });
  if (removed == 0) {
    return DropRoleStatus::NO_SUCH_ROLE;
  }

  CoordinatorClusterStateDelta delta_state;
  delta_state.roles_ = std::move(roles);
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting removal of role {}. Writing to Raft failed.", role_name);
    return DropRoleStatus::RAFT_LOG_ERROR;
  }

  return DropRoleStatus::SUCCESS;
}

auto CoordinatorInstance::AddRegion(std::string_view const region_name) const -> AddRegionStatus {
  // Checked on the coordinator that received the query and again on the leader when the request is forwarded.
  if (!RegionNameIsWellFormed(region_name)) {
    return AddRegionStatus::INVALID_REGION_NAME;
  }

  if (auto const res = ForwardStatusToLeader<AddRegionRpc, AddRegionStatus>(std::string{region_name});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return AddRegionStatus::NOT_LEADER;
  }

  auto lock = std::scoped_lock{coord_instance_lock_};
  auto regions = raft_state_->GetRegions();
  if (!regions.emplace(region_name).second) {
    return AddRegionStatus::REGION_EXISTS;
  }

  CoordinatorClusterStateDelta delta_state;
  delta_state.regions_ = std::move(regions);
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting addition of region {}. Writing to Raft failed.", region_name);
    return AddRegionStatus::RAFT_LOG_ERROR;
  }

  return AddRegionStatus::SUCCESS;
}

auto CoordinatorInstance::DropRegion(std::string_view const region_name) const -> DropRegionStatus {
  if (!RegionNameIsWellFormed(region_name)) {
    return DropRegionStatus::INVALID_REGION_NAME;
  }

  if (auto const res = ForwardStatusToLeader<DropRegionRpc, DropRegionStatus>(std::string{region_name});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return DropRegionStatus::NOT_LEADER;
  }

  auto lock = std::scoped_lock{coord_instance_lock_};
  auto regions = raft_state_->GetRegions();
  auto const it = regions.find(std::string{region_name});
  if (it == regions.end()) {
    return DropRegionStatus::NO_SUCH_REGION;
  }
  if (raft_state_->GetPrimaryRegion() == region_name) {
    return DropRegionStatus::IS_PRIMARY_REGION;
  }
  if (std::ranges::any_of(raft_state_->GetDataInstancesContext(),
                          [region_name](auto const &instance) { return instance.config.region == region_name; })) {
    return DropRegionStatus::REGION_HAS_INSTANCES;
  }
  regions.erase(it);

  CoordinatorClusterStateDelta delta_state;
  delta_state.regions_ = std::move(regions);
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting removal of region {}. Writing to Raft failed.", region_name);
    return DropRegionStatus::RAFT_LOG_ERROR;
  }

  return DropRegionStatus::SUCCESS;
}

auto CoordinatorInstance::SetPrimaryRegion(std::string_view const region_name) const -> SetPrimaryRegionStatus {
  if (!RegionNameIsWellFormed(region_name)) {
    return SetPrimaryRegionStatus::INVALID_REGION_NAME;
  }

  if (auto const res = ForwardStatusToLeader<SetPrimaryRegionRpc, SetPrimaryRegionStatus>(std::string{region_name});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return SetPrimaryRegionStatus::NOT_LEADER;
  }

  auto lock = std::scoped_lock{coord_instance_lock_};
  if (!raft_state_->GetRegions().contains(std::string{region_name})) {
    return SetPrimaryRegionStatus::NO_SUCH_REGION;
  }

  auto const current_primary_region = raft_state_->GetPrimaryRegion();
  if (current_primary_region == region_name) {
    return SetPrimaryRegionStatus::SUCCESS;
  }

  auto data_instances = raft_state_->GetDataInstancesContext();
  if (std::ranges::any_of(data_instances, [](auto const &instance) { return !instance.config.region.has_value(); })) {
    return SetPrimaryRegionStatus::INSTANCES_WITHOUT_REGION_EXIST;
  }

  if (std::ranges::none_of(data_instances,
                           [region_name](auto const &instance) { return instance.config.region == region_name; })) {
    return SetPrimaryRegionStatus::REGION_HAS_NO_INSTANCES;
  }

  // Every replica's mode follows from the new primary region, so it is rewritten in the same entry.
  auto const region_replication_mode = raft_state_->GetRegionReplicationMode();
  for (auto &instance : data_instances) {
    instance.config.replication_client_info.replication_mode =
        ResolveReplicationMode(instance.config.region, region_name, region_replication_mode);
  }
  // NOLINTNEXTLINE
  CoordinatorClusterStateDelta const delta_state{.data_instances_ = std::move(data_instances),
                                                 .primary_region_ = std::string{region_name}};

  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting setting region {} as the primary region. Writing to Raft failed.", region_name);
    return SetPrimaryRegionStatus::RAFT_LOG_ERROR;
  }

  spdlog::info("Region {} set as the primary region.", region_name);
  return SetPrimaryRegionStatus::SUCCESS;
}

auto CoordinatorInstance::GetRoles() const -> std::optional<std::vector<CoordinatorRole>> {
  if (status.load(std::memory_order_acquire) == CoordinatorStatus::LEADER_READY) {
    return raft_state_->GetRoles();
  }

  auto const leader_id = raft_state_->GetLeaderId();
  // Skip forwarding if we are the (not-yet-ready) leader or no leader is elected; otherwise ask the leader.
  if (leader_id != raft_state_->GetMyCoordinatorId() && leader_id != -1) {
    if (auto const leader = FindClientConnector(leader_id); leader != nullptr) {
      if (auto res = leader->SendRpc<GetRolesRpc>(); res.has_value()) {
        return std::move(*res);
      }
    }
  }

  return std::nullopt;
}

auto CoordinatorInstance::GetLocalRoles() const -> std::vector<CoordinatorRole> { return raft_state_->GetRoles(); }

auto CoordinatorInstance::GrantPrivilege(std::string_view const role_name, uint64_t const privileges) const
    -> GrantPrivilegeStatus {
  // Run on a follower, the write is forwarded to the leader; the response collapses to success/failure.
  if (auto const res =
          ForwardStatusToLeader<GrantPrivilegeRpc, GrantPrivilegeStatus>(std::pair{std::string{role_name}, privileges});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return GrantPrivilegeStatus::NOT_LEADER;
  }

  auto lock = std::lock_guard{coord_instance_lock_};
  auto roles = raft_state_->GetRoles();
  auto const it = std::ranges::find(roles, role_name, &CoordinatorRole::name);
  if (it == roles.end()) {
    return GrantPrivilegeStatus::NO_SUCH_ROLE;
  }
  it->permissions |= privileges;

  CoordinatorClusterStateDelta delta_state;
  delta_state.roles_ = std::move(roles);
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting grant of privileges to role {}. Writing to Raft failed.", role_name);
    return GrantPrivilegeStatus::RAFT_LOG_ERROR;
  }

  return GrantPrivilegeStatus::SUCCESS;
}

auto CoordinatorInstance::RevokePrivilege(std::string_view const role_name, uint64_t const privileges) const
    -> RevokePrivilegeStatus {
  // Run on a follower, the write is forwarded to the leader; the response collapses to success/failure.
  if (auto const res = ForwardStatusToLeader<RevokePrivilegeRpc, RevokePrivilegeStatus>(
          std::pair{std::string{role_name}, privileges});
      res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return RevokePrivilegeStatus::NOT_LEADER;
  }

  auto lock = std::lock_guard{coord_instance_lock_};
  auto roles = raft_state_->GetRoles();
  auto const it = std::ranges::find(roles, role_name, &CoordinatorRole::name);
  if (it == roles.end()) {
    return RevokePrivilegeStatus::NO_SUCH_ROLE;
  }
  it->permissions &= ~privileges;

  CoordinatorClusterStateDelta delta_state;
  delta_state.roles_ = std::move(roles);
  if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
    spdlog::error("Aborting revoke of privileges from role {}. Writing to Raft failed.", role_name);
    return RevokePrivilegeStatus::RAFT_LOG_ERROR;
  }

  return RevokePrivilegeStatus::SUCCESS;
}

auto CoordinatorInstance::GetRolePrivilegesAsLeader(std::string_view const role_name) const
    -> std::optional<std::pair<bool, uint64_t>> {
  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return std::nullopt;
  }
  auto const roles = raft_state_->GetRoles();
  auto const it = std::ranges::find(roles, role_name, &CoordinatorRole::name);
  if (it == roles.end()) {
    return std::pair{false, uint64_t{0}};
  }
  return std::pair{true, it->permissions};
}

auto CoordinatorInstance::GetRolePrivileges(std::string_view const role_name) const
    -> std::optional<std::pair<bool, uint64_t>> {
  // Strong read served by the leader; when the leader is unreachable the query fails rather than serving
  // possibly-stale local replicated state. An empty optional means the leader couldn't be reached; the returned pair
  // is {role_found, mask}.
  if (auto const local = GetRolePrivilegesAsLeader(role_name); local.has_value()) {
    return local;
  }

  auto const leader_id = raft_state_->GetLeaderId();
  // Skip forwarding if we are the (not-yet-ready) leader or no leader is elected; otherwise ask the leader.
  if (leader_id != raft_state_->GetMyCoordinatorId() && leader_id != -1) {
    if (auto const leader = FindClientConnector(leader_id); leader != nullptr) {
      if (auto const res = leader->SendRpc<GetRolePrivilegesRpc>(std::string{role_name}); res.has_value()) {
        return *res;
      }
    }
  }

  return std::nullopt;
}

void CoordinatorInstance::InstanceSuccessCallback(std::string_view instance_name, InstanceState const &instance_state) {
  metrics::ScopedHistogramTimer const timer{metrics::Metrics().global.instance_succ_callback_seconds};

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    spdlog::trace("Leader is not ready, not executing instance success callback.");
    return;
  }

  auto lock = std::unique_lock{coord_instance_lock_, std::defer_lock};
  if (!lock.try_lock_for(500ms)) {
    spdlog::warn("Failed to acquire lock in InstanceSuccessCallback in 500ms");
    return;
  }
  auto maybe_instance = FindReplicationInstance(instance_name, repl_instances_);
  MG_ASSERT(maybe_instance.has_value(), "Couldn't find instance {} in local storage.", instance_name);
  auto const &instance = maybe_instance->get();

  spdlog::trace("Instance {} performing success callback in thread {}.", instance_name, std::this_thread::get_id());

  instance.OnSuccessPing();

  auto const curr_main_uuid = raft_state_->GetCurrentMainUUID();
  auto const global_read_only = raft_state_->GetGlobalReadOnly();

  if (raft_state_->IsCurrentMain(instance_name)) {
    // Update cache with the information from the current main if there is a value received
    if (instance_state.inner_state.main_num_txns.has_value()) {
      main_num_txns_cache_ = *instance_state.inner_state.main_num_txns;
    }

    // Use this information for checking the number of committed txns and also to figure out if some replica got
    // unregistered
    if (instance_state.inner_state.replicas_num_txns.has_value()) {
      auto const data_instances = raft_state_->GetDataInstancesContext();

      // Handle the case when an instance was registered with a log successfully committed to Raft logs but RPC message
      // for registering replica on main failed
      for (auto const &raft_replica_instance : data_instances) {
        if (instance_name != raft_replica_instance.config.instance_name &&
            raft_replica_instance.status == ReplicationRole::REPLICA &&
            !instance_state.inner_state.replicas_num_txns->contains(raft_replica_instance.config.instance_name)) {
          auto replica_inmem_instance =
              FindReplicationInstance(raft_replica_instance.config.instance_name, repl_instances_);
          MG_ASSERT(replica_inmem_instance.has_value(), "Inconsistency found between in-memory state and Raft logs");

          if (instance.SendRpc<RegisterReplicaOnMainRpc>(curr_main_uuid,
                                                         replica_inmem_instance->get().GetReplicationClientInfo())) {
            spdlog::info("Replica {} successfully registered on the current main {}",
                         replica_inmem_instance->get().InstanceName(),
                         instance_name);
          } else {
            spdlog::warn(
                "Failed to register replica {} on the current main {}. The operation will be retried in the next "
                "iteration of the reconciliation loop.",
                replica_inmem_instance->get().InstanceName(),
                instance_name);
          }
        }
      }

      // Handle the case when data instance was unregistered (Raft log committed) but RPC UnregisterReplicaRpc failed
      for (auto const &[replica_name, replica_data] : *instance_state.inner_state.replicas_num_txns) {
        bool const instance_exists_in_raft =
            std::ranges::find(data_instances, replica_name, [](auto const &context) -> std::string const & {
              return context.config.instance_name;
            }) != std::ranges::end(data_instances);
        if (instance_exists_in_raft) {
          replicas_num_txns_cache_.insert_or_assign(replica_name, replica_data);
        } else if (instance.SendRpc<UnregisterReplicaRpc>(replica_name)) {
          replicas_num_txns_cache_.erase(replica_name);
        }
      }
    }

    // According to raft, this is the current MAIN
    // Check if a promotion is needed:
    //  - instance is actually a replica
    //  - instance is main, but not writeable while the cluster is NOT read-only (restart recovery / missed failover /
    //    clearing read-only). A deliberately read-only main is left alone here; its writing state is reconciled below
    //    through UpdateDataInstanceConfigRpc.
    //  - instance is main, but has stale state (missed a failover)
    if (instance_state.inner_state.is_replica ||
        (!instance_state.inner_state.is_writing_enabled && !global_read_only) || !instance_state.inner_state.uuid ||
        *instance_state.inner_state.uuid != curr_main_uuid) {
      auto const data_instances_cache = raft_state_->GetDataInstancesContext();
      auto repl_clients_info =
          data_instances_cache |
          ranges::views::filter([&](auto const &instance) { return instance.config.instance_name != instance_name; }) |
          ranges::views::transform([&](auto const &instance) { return instance.config.replication_client_info; }) |
          ranges::to<ReplicationClientsInfo>();

      // Promote the new main directly into the cluster's desired writing state so read-only is honored across
      // failover and restart recovery, instead of coming up writeable and being reconciled a cycle later.
      if (!instance.SendRpc<PromoteToMainRpc>(curr_main_uuid, std::move(repl_clients_info), !global_read_only)) {
        spdlog::error("Failed to promote instance to main with new uuid {}. Trying to do failover again.",
                      std::string{curr_main_uuid});
        switch (TryFailover()) {
          case FailoverStatus::SUCCESS: {
            spdlog::info("Failover successful after failing to promote main instance.");
            break;
          };
          case FailoverStatus::NO_INSTANCE_ALIVE: {
            spdlog::warn("Failover failed because no instance is alive.");
            break;
          };
          case FailoverStatus::RAFT_FAILURE: {
            spdlog::warn("Writing to Raft failed during failover.");
            break;
          };
        };
        return;
      }
    }
  } else {
    // According to raft, the instance should be replica
    if (!instance_state.inner_state.is_replica) {
      // If instance is not replica, demote it to become replica. If request for demotion failed, return,
      // and you will simply retry on the next ping.

      auto const data_instances = raft_state_->GetDataInstancesContext();
      auto const instance_raft_cache = std::ranges::find_if(
          data_instances, [&](auto const &instance) { return instance.config.instance_name == instance_name; });
      DMG_ASSERT(instance_raft_cache != std::ranges::end(data_instances),
                 "Data instance {} not found in Raft cache",
                 instance_name);

      if (!instance.SendRpc<DemoteMainToReplicaRpc>(instance_raft_cache->config.replication_client_info,
                                                    curr_main_uuid)) {
        spdlog::warn(
            "Couldn't demote instance {} to replica. The operation will be retried in the next iteration of the "
            "reconciliation loop.",
            instance_name);
        return;
      }
    }

    if (!instance_state.inner_state.uuid || *instance_state.inner_state.uuid != curr_main_uuid) {
      if (!instance.SendSwapAndUpdateUUID(curr_main_uuid)) {
        spdlog::warn(
            "Failed to set new uuid for replica instance {} to {}. The operation will be retried in the next iteration "
            "of the reconciliation loop.",
            instance_name,
            std::string{curr_main_uuid});
      } else {
        spdlog::info("Set UUID on instance {} to {}", instance_name, std::string{curr_main_uuid});
      }
    }
  }

  // deltas_batch_progress_size and the main's writing state are both carried by UpdateDataInstanceConfigRpc and always
  // travel together. disable_writing is the projection of the coordinator's global_read_only setting; it is only
  // meaningful on the current main (a no-op on replicas), so writing divergence is only considered there. This drives
  // the disable direction of read-only mode; the enable direction is handled by the idempotent promotion path above.
  auto const deltas_batch_progress_size = raft_state_->GetDeltasBatchProgressSize();
  bool const deltas_diverged = deltas_batch_progress_size != instance_state.deltas_batch_progress_size;
  bool const writing_diverged =
      raft_state_->IsCurrentMain(instance_name) && instance_state.inner_state.is_writing_enabled == global_read_only;
  if (deltas_diverged || writing_diverged) {
    if (!instance.SendRpc<UpdateDataInstanceConfigRpc>(deltas_batch_progress_size, global_read_only)) {
      spdlog::warn(
          "Couldn't update config on data instance {}. The operation will be retried in the next iteration of the "
          "reconciliation loop.",
          instance_name);
      return;
    }
  }
}

void CoordinatorInstance::InstanceFailCallback(std::string_view instance_name) {
  metrics::ScopedHistogramTimer const timer{metrics::Metrics().global.instance_fail_callback_seconds};

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    spdlog::trace("Leader is not ready, not executing instance fail callback.");
    return;
  }

  auto lock = std::unique_lock{coord_instance_lock_, std::defer_lock};
  if (!lock.try_lock_for(500ms)) {
    spdlog::warn("Failed to acquire lock in InstanceFailCallback in 500ms");
    return;
  }
  auto const maybe_instance = FindReplicationInstance(instance_name, repl_instances_);
  MG_ASSERT(maybe_instance.has_value(), "Couldn't find instance {} in local storage.", instance_name);
  auto const &instance = maybe_instance->get();

  spdlog::trace("Instance {} performing fail callback in thread {}.", instance_name, std::this_thread::get_id());
  instance.OnFailPing();

  if (raft_state_->IsCurrentMain(instance_name) && !instance.IsAlive()) {
    spdlog::trace("Cluster without main instance, trying failover.");
    switch (TryFailover()) {
      case FailoverStatus::SUCCESS: {
        spdlog::info("Failover successful in the InstanceFailCallback");
        break;
      };
      case FailoverStatus::NO_INSTANCE_ALIVE: {
        spdlog::warn("Failover failed because no instance is alive.");
        break;
      };
      case FailoverStatus::RAFT_FAILURE: {
        spdlog::warn("Writing to Raft failed during failover.");
        break;
      };
    };
  }

  spdlog::trace("Instance {} finished fail callback.", instance_name);
}

auto CoordinatorInstance::ChooseMostUpToDateInstance(
    std::map<std::string, replication_coordination_glue::InstanceInfo> const &instances_info)
    -> std::optional<std::string> {
  metrics::ScopedHistogramTimer const timer{metrics::Metrics().global.choose_most_up_to_date_instance_seconds};

  // Find the instance with the largest system committed timestamp
  auto const largest_sys_ts_instance = std::ranges::max_element(instances_info, [](auto const &lhs, auto const &rhs) {
    return lhs.second.last_committed_system_timestamp < rhs.second.last_committed_system_timestamp;
  });

  if (largest_sys_ts_instance == instances_info.end()) [[unlikely]] {
    spdlog::error("Couldn't retrieve history for any instance. Failover won't be performed.");
    return std::nullopt;
  }

  spdlog::trace("The instance with the newest system committed timestamp is {}", largest_sys_ts_instance->first);

  // db_uuid -> vector<std::pair<instance_name, num_committed_txn>>
  std::map<std::string, std::vector<std::pair<std::string, uint64_t>>> dbs_info;

  // Use only DBs from the instance with the largest committed system timestamps
  for (auto const &largest_sys_ts_instance_dbs_info = largest_sys_ts_instance->second.dbs_info;
       auto const &[db_uuid, _] : largest_sys_ts_instance_dbs_info) {
    dbs_info.try_emplace(db_uuid);
  }

  // Pre-process received failover data
  for (auto const &[instance_name, instance_info] : instances_info) {
    for (auto const &[db_uuid, num_committed_txns] : instance_info.dbs_info) {
      if (auto db_it = dbs_info.find(db_uuid); db_it != dbs_info.end()) {
        db_it->second.emplace_back(instance_name, num_committed_txns);
      }
    }
  }

  // Instance name -> cnt on how many DBs is instance the newest
  std::map<std::string, uint64_t> total_instances_counter;
  // Instance name -> sum of num_committed_txns on all DBs
  std::map<std::string, uint64_t> total_instances_sum;

  auto const find_newest_instances_for_db =
      [&total_instances_sum](std::vector<std::pair<std::string, uint64_t>> const &db_info)
      -> std::pair<std::vector<std::string>, uint64_t> {
    // There could be multiple instances with the same timestamp, that's why we are returning vector
    std::vector<std::string> newest_db_instances;
    uint64_t curr_num_committed_txns{0};
    // Loop through instances
    for (auto const &[instance_name, num_committed_txns] : db_info) {
      // Sum timestamps for each instance
      if (auto [instance_it, inserted] = total_instances_sum.try_emplace(instance_name, num_committed_txns);
          !inserted) {
        instance_it->second += num_committed_txns;
      }

      // If no new instance exists, or instance has larger num_committed_txns -> do the update
      if (newest_db_instances.empty() || curr_num_committed_txns < num_committed_txns) {
        newest_db_instances.clear();
        newest_db_instances.emplace_back(instance_name);
        curr_num_committed_txns = num_committed_txns;
      } else if (curr_num_committed_txns == num_committed_txns) {
        // Otherwise, we have more instances with the max timestamp, add it to the vector
        newest_db_instances.emplace_back(instance_name);
      }
    }
    return {newest_db_instances, curr_num_committed_txns};
  };

  auto const update_instances_counter = [&total_instances_counter](
                                            std::vector<std::string> const &newest_db_instances) {
    for (auto const &db_newest_instance_name : newest_db_instances) {
      if (auto [instance_it, inserted] = total_instances_counter.try_emplace(db_newest_instance_name, 1); !inserted) {
        instance_it->second++;
      }
    }
  };

  // Process each DB
  for (auto const &[db_uuid, db_info] : dbs_info) {
    spdlog::trace("Trying to find newest instance for db with uuid {}", db_uuid);
    if (auto const [newest_db_instances, curr_num_committed_txns] = find_newest_instances_for_db(db_info);
        newest_db_instances.empty()) {
      spdlog::error("Couldn't find newest instance for db with uuid {}", db_uuid);
    } else {
      spdlog::info("The latest durable timestamp is {} for db with uuid {}. The following instances have it {}",
                   curr_num_committed_txns,
                   db_uuid,
                   utils::JoinVector(newest_db_instances, ", "));
      update_instances_counter(newest_db_instances);
    }
  }

  std::optional<std::pair<std::string, uint64_t>> newest_instance;
  for (auto const &[instance_name, cnt_newest_dbs] : total_instances_counter) {
    // If better on more DBs, update currently the best
    if (!newest_instance || newest_instance->second < cnt_newest_dbs) {
      newest_instance.emplace(instance_name, cnt_newest_dbs);
    } else if (newest_instance->second == cnt_newest_dbs) {
      // Instances are the best over the same number of instances, let the sum of timestamps decide
      spdlog::info("Instances {} and {} are most up to date on the same number of instances.",
                   instance_name,
                   newest_instance->first);
      if (total_instances_sum[instance_name] > total_instances_sum[newest_instance->first]) {
        spdlog::info("Instance {} has the total sum of num_committed_txns larger than {}. It will be considered newer.",
                     instance_name,
                     newest_instance->first);
        newest_instance.emplace(instance_name, cnt_newest_dbs);
      }
    }
  }

  if (newest_instance) {
    spdlog::info("The newest instance is {}", newest_instance->first);
    return newest_instance->first;
  }
  return std::nullopt;
}

auto CoordinatorInstance::GetRoutingTable(std::string_view const db_name) const -> RoutingTable {
  // Unlike the other reads, a leader which isn't yet ready still answers from its own Raft state: routing clients need
  // an answer during the leadership transition, and the state machine is already caught up at that point.
  if (raft_state_->GetMyCoordinatorId() == raft_state_->GetLeaderId()) {
    return GetRoutingTableAsLeader(db_name);
  }

  // An unreachable leader means we have no routing table to report.
  return SendReadToLeader<GetRoutingTableRpc>(std::string{db_name}).value_or(RoutingTable{});
}

auto CoordinatorInstance::GetRoutingTableAsLeader(std::string_view const db_name) const -> RoutingTable {
  // Lock needed because we are reading replicas' lag
  auto lock = std::shared_lock{coord_instance_lock_};
  return raft_state_->GetRoutingTable(db_name, replicas_num_txns_cache_);
}

auto CoordinatorInstance::GetInstanceForFailover() const -> std::optional<std::string> {
  metrics::ScopedHistogramTimer const timer{metrics::Metrics().global.get_histories_seconds};

  if (repl_instances_.empty()) {
    return std::nullopt;
  }

  auto const get_instance_info = [](auto const &instance) {
    return instance.GetClient().SendGetDatabaseHistoriesRpc();
  };

  // instance_name -> InstanceInfo
  std::map<std::string, replication_coordination_glue::InstanceInfo> instances_info;

  // In cross-region mode the setting is ignored: only primary-region instances, whose resolved mode is never ASYNC,
  // are candidates.
  auto const sync_failover_only = raft_state_->GetSyncFailoverOnly() || raft_state_->GetPrimaryRegion().has_value();
  auto const data_instances = raft_state_->GetDataInstancesContext();

  auto const max_allowed_lag = raft_state_->GetMaxFailoverReplicaLag();

  for (auto const &instance : repl_instances_) {
    auto const &instance_name = instance.InstanceName();

    bool const skip_instance = [&instance_name, sync_failover_only, &data_instances]() {
      // if sync failover is false then ASYNC instances can also be used for failover
      if (!sync_failover_only) {
        return false;
      }
      // Since there is only a small number of instances in the cluster, this search is cheap
      auto const raft_instance = std::ranges::find_if(data_instances, [instance_name](auto const &local_instance) {
        return local_instance.config.instance_name == instance_name;
      });
      MG_ASSERT(raft_instance != data_instances.cend(),
                "In-memory instance not saved in the Raft. Please submit this bug since this isn't intended state.");
      return raft_instance->config.replication_client_info.replication_mode ==
             replication_coordination_glue::ReplicationMode::ASYNC;
    }();

    if (skip_instance) {
      spdlog::info("Skipping instance {} for a failover since was registered as async replica",
                   instance.InstanceName());
      continue;
    }

    if (auto maybe_instance_info = get_instance_info(instance); maybe_instance_info.has_value()) {
      auto instance_info = *maybe_instance_info;

      bool replica_behind{false};
      for (const auto &[db_uuid, num_committed_txns] : instance_info.dbs_info) {
        auto const main_db_info = main_num_txns_cache_.find(db_uuid);
        // If database got deleted on main but that change still isn't replicated, we cannot conclude that replica is
        // too far behind using such a condition
        if (main_db_info == main_num_txns_cache_.end()) {
          spdlog::trace("No entry for db: {}", db_uuid);
          continue;
        }

        if (main_db_info->second > num_committed_txns && main_db_info->second - num_committed_txns > max_allowed_lag) {
          spdlog::info(
              "Instance {} won't be used in a failover because it's too much behind the current main. Main has "
              "committed "
              "{} txns, while instance {} has committed {} txns for the database {}",
              instance_name,
              main_db_info->second,
              instance_name,
              num_committed_txns,
              main_db_info->first);
          replica_behind = true;
          break;
        }
      }

      if (replica_behind) {
        spdlog::info(
            "Skipping instance {} for a failover because one of its databases is too much behind the main's "
            "database. "
            "The current max replica lag is set to {}",
            instance_name,
            max_allowed_lag);
        continue;
      }

      instances_info.emplace(instance_name, std::move(instance_info));
    } else {
      spdlog::error("Couldn't retrieve failover info for the instance {}", instance_name);
    }
  }

  return ChooseMostUpToDateInstance(instances_info);
}

auto CoordinatorInstance::ShowCoordinatorSettings() const
    -> std::optional<std::vector<std::pair<std::string, std::string>>> {
  if (AmReadyLeader()) {
    return ShowCoordinatorSettingsAsLeader();
  }

  // An unreachable leader (outer nullopt) and a leader which isn't ready (inner nullopt) both mean we have no settings
  // to report.
  return SendReadToLeader<ShowCoordSettingsRpc>().value_or(std::nullopt);
}

auto CoordinatorInstance::ShowCoordinatorSettingsAsLeader() const
    -> std::optional<std::vector<std::pair<std::string, std::string>>> {
  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    spdlog::trace("Leader is not ready, no coordinator settings to report.");
    return std::nullopt;
  }

  std::vector<std::pair<std::string, std::string>> settings{
      std::pair{std::string(kEnabledReadsOnMain), raft_state_->GetEnabledReadsOnMain() ? "true" : "false"},
      std::pair{std::string(kSyncFailoverOnly), raft_state_->GetSyncFailoverOnly() ? "true" : "false"},
      std::pair{std::string(kMaxFailoverLagOnReplica), std::to_string(raft_state_->GetMaxFailoverReplicaLag())},
      std::pair{std::string{kMaxReplicaReadLag}, std::to_string(raft_state_->GetMaxReplicaReadLag())},
      std::pair{std::string{kDeltasBatchProgressSize}, std::to_string(raft_state_->GetDeltasBatchProgressSize())},
      std::pair{std::string{kInstanceDownTimeoutSec}, std::to_string(raft_state_->GetInstanceDownTimeoutSec())},
      std::pair{std::string{kInstanceHealthCheckFreqSec},
                std::to_string(raft_state_->GetInstanceHealthCheckFrequencySec().count())},
      std::pair{std::string{kGlobalReadOnly}, raft_state_->GetGlobalReadOnly() ? "true" : "false"},
      std::pair{std::string{kRegionReplicationMode},
                raft_state_->GetRegionReplicationMode() == replication_coordination_glue::ReplicationMode::STRICT_SYNC
                    ? "STRICT_SYNC"
                    : "SYNC"}};
  return settings;
}

auto CoordinatorInstance::ShowRegionInfo() const -> std::optional<std::vector<RegionInfo>> {
  if (AmReadyLeader()) {
    return ShowRegionInfoAsLeader();
  }

  return SendReadToLeader<ShowRegionInfoRpc>().value_or(std::nullopt);
}

auto CoordinatorInstance::ShowRegionInfoAsLeader() const -> std::optional<std::vector<RegionInfo>> {
  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    spdlog::trace("Leader is not ready, no region info to report.");
    return std::nullopt;
  }

  // Leader writes append to Raft under the unique lock, so regions and instances are read from the same state.
  auto lock = std::shared_lock{coord_instance_lock_};

  // Seeded with every region so empty regions get a row too; the map is ordered, so rows come out sorted by name.
  std::map<std::string, std::vector<std::string>, std::less<>> instances_by_region;
  for (auto const &region : raft_state_->GetRegions()) {
    instances_by_region.try_emplace(region);
  }
  for (auto const &instance : raft_state_->GetDataInstancesContext()) {
    if (auto const &region = instance.config.region; region.has_value()) {
      if (auto it = instances_by_region.find(*region); it != instances_by_region.end()) {
        it->second.emplace_back(instance.config.instance_name);
      }
    }
  }

  auto const primary_region = raft_state_->GetPrimaryRegion();
  std::vector<RegionInfo> result;
  result.reserve(instances_by_region.size());
  for (auto &[region, instances] : instances_by_region) {
    std::ranges::sort(instances);
    result.emplace_back(
        RegionInfo{.name = region, .instances = std::move(instances), .is_primary_region = primary_region == region});
  }
  return result;
}

auto CoordinatorInstance::ShowReplicationLagAsLeader() const -> ReplicationLagResult {
  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    spdlog::trace("Leader is not ready, no replication lag to report.");
    return ReplicationLagResult::Failure(ReplicationLagStatus::LEADER_NOT_READY);
  }

  // The lock is held across the lag RPC because repl_instances_ may be cleared or erased concurrently by the
  // leadership-change and (un)registration paths.
  auto lock = std::shared_lock{coord_instance_lock_};

  for (auto const &repl_instance : repl_instances_) {
    auto const &instance_name = repl_instance.InstanceName();
    if (!raft_state_->IsCurrentMain(instance_name)) {
      continue;
    }

    auto maybe_repl_lag_res = repl_instance.GetClient().SendGetReplicationLagRpc();
    if (!maybe_repl_lag_res.has_value()) {
      return ReplicationLagResult::Failure(maybe_repl_lag_res.error());
    }
    auto &replicas_res = maybe_repl_lag_res->replicas_info_;

    auto const get_repl_db_lag_data =
        [](std::pair<std::string, uint64_t> const &orig_data) -> std::pair<std::string, ReplicaDBLagData> {
      return std::pair{orig_data.first,
                       ReplicaDBLagData{.num_committed_txns_ = orig_data.second, .num_txns_behind_main_ = 0}};
    };

    auto main_data = maybe_repl_lag_res->dbs_main_committed_txns_ | ranges::views::transform(get_repl_db_lag_data) |
                     ranges::to<std::map<std::string, ReplicaDBLagData>>();

    replicas_res.emplace(instance_name, std::move(main_data));
    return ReplicationLagResult::Success(std::move(replicas_res));
  }
  spdlog::error("No instance is annotated as main in Raft logs");
  return ReplicationLagResult::Failure(ReplicationLagStatus::NO_CURRENT_MAIN);
}

auto CoordinatorInstance::ShowReplicationLag() const -> std::optional<ReplicationLagResult> {
  if (AmReadyLeader()) {
    return ShowReplicationLagAsLeader();
  }

  // nullopt only if the leader couldn't be reached; otherwise the leader's own verdict, which names the reason when it
  // has no data.
  return SendReadToLeader<CoordReplicationLagRpc>();
}

auto CoordinatorInstance::GetTelemetryJson() const -> nlohmann::json {
  return nlohmann::json(
      {{"cluster_size", raft_state_->GetCoordinatorInstancesContext().size()},
       {"enabled_reads_on_main", raft_state_->GetEnabledReadsOnMain()},
       {"sync_failover_only", raft_state_->GetSyncFailoverOnly()},
       {"instance_down_timeout_sec", raft_state_->GetInstanceDownTimeoutSec()},
       {"instance_health_check_frequency_sec", raft_state_->GetInstanceHealthCheckFrequencySec().count()}});
}

auto CoordinatorInstance::UpdateConfig(UpdateInstanceConfig const &config) -> UpdateConfigStatus {
  if (config.region.has_value()) {
    if (std::holds_alternative<int32_t>(config.data)) {
      return UpdateConfigStatus::REGION_FOR_COORDINATOR;
    }
    if (config.region->has_value() && !RegionNameIsWellFormed(**config.region)) {
      return UpdateConfigStatus::INVALID_REGION_NAME;
    }
  }

  if (auto const res = ForwardStatusToLeader<UpdateConfigRpc, UpdateConfigStatus>(config); res.has_value()) {
    return *res;
  }

  if (status.load(std::memory_order_acquire) != CoordinatorStatus::LEADER_READY) {
    return UpdateConfigStatus::NOT_LEADER;
  }

  // The whole context is read, modified and committed, so other whole-context writers must not interleave.
  auto lock = std::scoped_lock{coord_instance_lock_};

  if (std::holds_alternative<int32_t>(config.data)) {
    // Need to update coordinator's bolt server
    auto const coord_id = std::get<int32_t>(config.data);

    // A coordinator only has a bolt server to update.
    if (!config.bolt_endpoint.has_value()) {
      return UpdateConfigStatus::NO_CONFIG_CHANGE;
    }

    auto coordinator_instances_context = raft_state_->GetCoordinatorInstancesContext();
    auto new_bolt_server = config.bolt_endpoint->SocketAddress();

    {
      auto const existing_coord =
          std::ranges::find_if(coordinator_instances_context,
                               [&new_bolt_server](auto const &coord) { return coord.bolt_server == new_bolt_server; });

      if (existing_coord != coordinator_instances_context.end()) {
        spdlog::warn(
            "You are trying to set-up a coordinator with the same bolt server as on coordinator {}. That is a valid "
            "option but please double-check that's what you really want.",
            existing_coord->id);
      }
    }

    auto coord_it = std::ranges::find_if(coordinator_instances_context,
                                         [coord_id](auto const &coordinator) { return coordinator.id == coord_id; });
    if (coord_it == std::ranges::end(coordinator_instances_context)) {
      return UpdateConfigStatus::NO_SUCH_COORD;
    }

    coord_it->bolt_server = std::move(new_bolt_server);

    // NOLINTNEXTLINE
    CoordinatorClusterStateDelta const delta_state{.coordinator_instances_ = std::move(coordinator_instances_context)};

    // If we managed to add it to the NuRaft configuration but not to our app logs.
    if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
      spdlog::error("Couldn't append application log when updating the config for the coordinator {}.", coord_id);
      return UpdateConfigStatus::RAFT_FAILURE;
    }

  } else {
    // Updating a config for the replication instance
    if (!config.bolt_endpoint.has_value() && !config.region.has_value()) {
      return UpdateConfigStatus::NO_CONFIG_CHANGE;
    }

    auto const instance_name = std::get<std::string>(config.data);
    auto data_instances_context = raft_state_->GetDataInstancesContext();
    if (config.bolt_endpoint.has_value()) {
      auto const existing_repl_instance = std::ranges::find_if(
          data_instances_context,
          [&config](auto const &repl_instance) { return repl_instance.config.bolt_server == *config.bolt_endpoint; });

      if (existing_repl_instance != data_instances_context.end()) {
        spdlog::warn(
            "You are trying to set-up a repl instance with the same bolt server as on repl instance {}. That is a "
            "valid "
            "option but please double-check that's what you really want.",
            existing_repl_instance->config.instance_name);
      }
    }

    auto repl_instance_it = std::ranges::find_if(data_instances_context, [instance_name](auto const &repl_instance) {
      return repl_instance.config.instance_name == instance_name;
    });
    if (repl_instance_it == std::ranges::end(data_instances_context)) {
      return UpdateConfigStatus::NO_SUCH_REPL_INSTANCE;
    }

    if (config.region.has_value() && config.region->has_value() &&
        !raft_state_->GetRegions().contains(**config.region)) {
      return UpdateConfigStatus::NO_SUCH_REGION;
    }

    auto const primary_region = raft_state_->GetPrimaryRegion();
    if (primary_region.has_value() && config.region.has_value()) {
      if (!config.region->has_value()) {
        return UpdateConfigStatus::REGION_REMOVAL_FORBIDDEN;
      }
      if (*config.region != primary_region &&
          IsLastInstanceInPrimaryRegion(data_instances_context, instance_name, primary_region)) {
        return UpdateConfigStatus::LAST_INSTANCE_IN_PRIMARY_REGION;
      }
    }

    if (config.bolt_endpoint.has_value()) {
      repl_instance_it->config.bolt_server = *config.bolt_endpoint;
    }
    if (config.region.has_value()) {
      repl_instance_it->config.region = *config.region;
      if (primary_region.has_value()) {
        repl_instance_it->config.replication_client_info.replication_mode = ResolveReplicationMode(
            repl_instance_it->config.region, *primary_region, raft_state_->GetRegionReplicationMode());
      }
    }

    // NOLINTNEXTLINE
    CoordinatorClusterStateDelta const delta_state{.data_instances_ = std::move(data_instances_context)};

    // If we managed to add it to the NuRaft configuration but not to our app logs.
    if (!raft_state_->AppendLogAndWaitForCommit(delta_state)) {
      spdlog::error("Couldn't append application log when updating the config for the repl instance {}.",
                    instance_name);
      return UpdateConfigStatus::RAFT_FAILURE;
    }
  }
  return UpdateConfigStatus::SUCCESS;
}

auto CoordinatorInstance::FindClientConnector(int32_t leader_id) const
    -> std::shared_ptr<CoordinatorInstanceConnector> {
  auto connectors = coordinator_connectors_.Lock();
  auto const connector = std::ranges::find_if(
      *connectors, [&leader_id](auto const &local_connector) { return local_connector.first == leader_id; });
  if (connector == connectors->end()) {
    return nullptr;
  }
  // Copy the owner out under the lock; the caller then uses it without holding the spinlock.
  return connector->second;
}

}  // namespace memgraph::coordination
#endif
