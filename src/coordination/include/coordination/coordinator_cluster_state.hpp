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

#pragma once

#ifdef MG_ENTERPRISE

#include <cstdint>
#include <libnuraft/nuraft.hxx>
#include <libnuraft/ptr.hxx>
#include <limits>
#include <mutex>
#include <nlohmann/json_fwd.hpp>
#include <optional>
#include <range/v3/view.hpp>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "coordination/coordinator_instance_context.hpp"
#include "coordination/data_instance_context.hpp"
#include "replication_coordination_glue/common.hpp"
#include "replication_coordination_glue/mode.hpp"
#include "replication_coordination_glue/role.hpp"
#include "utils/resource_lock.hpp"
#include "utils/uuid.hpp"

namespace memgraph::coordination {

using nuraft::buffer;
// NOLINTNEXTLINE
using nuraft::buffer_serializer;
using nuraft::ptr;
// NOLINTNEXTLINE
using replication_coordination_glue::ReplicationRole;

// A coordinator role: a name plus a coordinator permission bitmask. The mask carries auth::Permission bits
// (COORDINATOR_READ / COORDINATOR_WRITE); the coordination layer only stores and replicates it. Roles live solely in
// the Raft-replicated cluster state - there are no user records on coordinators.
struct CoordinatorRole {
  std::string name;
  uint64_t permissions{0};

  bool operator==(CoordinatorRole const &other) const = default;
};

void to_json(nlohmann::json &j, CoordinatorRole const &role);
void from_json(nlohmann::json const &j, CoordinatorRole &role);

struct CoordinatorClusterStateDelta {
  std::optional<std::vector<DataInstanceContext>> data_instances_;
  std::optional<std::vector<CoordinatorInstanceContext>> coordinator_instances_;
  std::optional<utils::UUID> current_main_uuid_;
  std::optional<bool> enabled_reads_on_main_;
  std::optional<bool> sync_failover_only_;
  std::optional<uint64_t> max_failover_replica_lag_;
  std::optional<uint64_t> max_replica_read_lag_;
  std::optional<uint64_t> deltas_batch_progress_size_;
  std::optional<uint32_t> instance_down_timeout_sec_;
  std::optional<uint32_t> instance_health_check_frequency_sec_;
  std::optional<bool> global_read_only_;
  std::optional<std::vector<CoordinatorRole>> roles_;
  std::optional<std::set<std::string>> regions_;
  // Only ever set: once a primary region exists, the cluster can't go back to having none.
  std::optional<std::string> primary_region_;
  std::optional<replication_coordination_glue::ReplicationMode> region_replication_mode_;

  bool operator==(const CoordinatorClusterStateDelta &other) const = default;
};

// Represents the state of the cluster from the coordinator's perspective.
// Source of truth since it is modified only as the result of RAFT's commiting.
// Needs to be thread safe because the NuRaft's thread is committing and changing the state
// while possibly the user thread interacts with the API and asks for information.
class CoordinatorClusterState {
 public:
  CoordinatorClusterState() = default;

  CoordinatorClusterState(CoordinatorClusterState const &);
  CoordinatorClusterState &operator=(CoordinatorClusterState const &);

  CoordinatorClusterState(CoordinatorClusterState &&other) noexcept;
  CoordinatorClusterState &operator=(CoordinatorClusterState &&other) noexcept;
  ~CoordinatorClusterState() = default;

  auto MainExists() const -> bool;

  auto HasMainState(std::string_view instance_name) const -> bool;

  auto IsCurrentMain(std::string_view instance_name) const -> bool;

  auto DoAction(CoordinatorClusterStateDelta delta_state) -> void;

  auto Serialize(ptr<buffer> &data) const -> void;

  static auto Deserialize(buffer &data) -> CoordinatorClusterState;

  auto GetCoordinatorInstancesContext() const -> std::vector<CoordinatorInstanceContext>;

  auto GetDataInstancesContext() const -> std::vector<DataInstanceContext>;

  auto GetCurrentMainUUID() const -> utils::UUID;

  auto GetEnabledReadsOnMain() const -> bool;

  auto GetSyncFailoverOnly() const -> bool;

  auto GetMaxFailoverReplicaLag() const -> uint64_t;

  auto GetMaxReplicaReadLag() const -> uint64_t;

  auto GetDeltasBatchProgressSize() const -> uint64_t;

  auto GetInstanceDownTimeoutSec() const -> uint32_t;

  auto GetInstanceHealthCheckFrequencySec() const -> std::chrono::seconds;

  auto GetGlobalReadOnly() const -> bool;

  auto GetRoles() const -> std::vector<CoordinatorRole>;

  auto GetRegions() const -> std::set<std::string>;

  auto GetPrimaryRegion() const -> std::optional<std::string>;

  auto GetRegionReplicationMode() const -> replication_coordination_glue::ReplicationMode;

  auto TryGetCurrentMainName() const -> std::optional<std::string>;

  // Setter function used on parsing data from json
  void SetCurrentMainUUID(utils::UUID);

  // Setter function used on parsing data from json
  void SetDataInstances(std::vector<DataInstanceContext>);

  // Setter function used on parsing data from json
  void SetCoordinatorInstances(std::vector<CoordinatorInstanceContext>);

  // Setter function used on parsing data from json
  void SetEnabledReadsOnMain(bool enabled_reads_on_main);

  void SetSyncFailoverOnly(bool sync_failover_only);

  void SetMaxFailoverLagOnReplica(uint64_t max_failover_replica_lag);

  void SetMaxReplicaReadLag(uint64_t max_replica_read_lag);

  void SetDeltasBatchProgressSize(uint64_t deltas_batch_progress_size);

  void SetInstanceDownTimeoutSec(uint32_t timeout_sec);

  void SetInstanceHealthCheckFreqSec(uint32_t check_freq_sec);

  void SetGlobalReadOnly(bool global_read_only);

  // Setter function used on parsing data from json
  void SetRoles(std::vector<CoordinatorRole> roles);

  // Setter function used on parsing data from json
  void SetRegions(std::set<std::string> regions);

  // Setter function used on parsing data from json
  void SetPrimaryRegion(std::optional<std::string> primary_region);

  void SetRegionReplicationMode(replication_coordination_glue::ReplicationMode region_replication_mode);

  friend bool operator==(const CoordinatorClusterState &lhs, const CoordinatorClusterState &rhs) {
    if (&lhs == &rhs) {
      return true;
    }
    std::scoped_lock const lock(lhs.app_lock_, rhs.app_lock_);

    return std::tie(lhs.data_instances_,
                    lhs.coordinator_instances_,
                    lhs.current_main_uuid_,
                    lhs.enabled_reads_on_main_,
                    lhs.sync_failover_only_,
                    lhs.max_failover_replica_lag_,
                    lhs.max_replica_read_lag_,
                    lhs.deltas_batch_progress_size_,
                    lhs.instance_down_timeout_sec_,
                    lhs.instance_health_check_frequency_sec_,
                    lhs.global_read_only_,
                    lhs.roles_,
                    lhs.regions_,
                    lhs.primary_region_,
                    lhs.region_replication_mode_) == std::tie(rhs.data_instances_,
                                                              rhs.coordinator_instances_,
                                                              rhs.current_main_uuid_,
                                                              rhs.enabled_reads_on_main_,
                                                              rhs.sync_failover_only_,
                                                              rhs.max_failover_replica_lag_,
                                                              rhs.max_replica_read_lag_,
                                                              rhs.deltas_batch_progress_size_,
                                                              rhs.instance_down_timeout_sec_,
                                                              rhs.instance_health_check_frequency_sec_,
                                                              rhs.global_read_only_,
                                                              rhs.roles_,
                                                              rhs.regions_,
                                                              rhs.primary_region_,
                                                              rhs.region_replication_mode_);
  }

 private:
  std::vector<DataInstanceContext> data_instances_;
  std::vector<CoordinatorInstanceContext> coordinator_instances_;
  utils::UUID current_main_uuid_;
  // The option controls whether reads are enabled from the main instance. The default is set to false so we don't
  // overwhelm main with both read and write requests
  bool enabled_reads_on_main_{false};
  // The option controls whether it is allowed to failover only on sync and strict_sync replicas or async replicas
  // are also supported.
  bool sync_failover_only_{true};
  // The option controls what is the maximum lag allowed on any replica's database so it could be considered a valid
  // failover candidate
  uint64_t max_failover_replica_lag_{std::numeric_limits<uint64_t>::max()};
  // The option controls what is the maximum lag allowed on the replica for the specific database when the routing
  // table is requested.
  uint64_t max_replica_read_lag_{std::numeric_limits<uint64_t>::max()};
  uint64_t deltas_batch_progress_size_{replication_coordination_glue::kDefaultDeltasBatchProgressSize};
  // How long to wait before instance is considered down
  uint32_t instance_down_timeout_sec_{5};
  // How often should leader coordinator ping data instances
  uint32_t instance_health_check_frequency_sec_{1};
  // The option controls whether the whole cluster is in read-only mode. The default is false so upgrading an existing
  // cluster does not unexpectedly freeze writes. It is the durable source of truth projected onto the main's writing
  // flag.
  bool global_read_only_{false};
  // The roles the coordinator accepts from SSO, each with its coordinator permission mask. It is the sole source of
  // truth for coordinator roles and their privileges; there are no user records stored on coordinators.
  std::vector<CoordinatorRole> roles_;
  // Names of the regions data instances can be placed in.
  std::set<std::string> regions_;
  // The region that holds the main and the synchronous replicas. Setting it switches the cluster to cross-region mode.
  std::optional<std::string> primary_region_;
  // The mode of replicas inside the primary region; replicas in other regions are always ASYNC.
  replication_coordination_glue::ReplicationMode region_replication_mode_{
      replication_coordination_glue::ReplicationMode::SYNC};
  mutable utils::ResourceLock app_lock_;
};

void to_json(nlohmann::json &j, CoordinatorClusterState const &state);
void from_json(nlohmann::json const &j, CoordinatorClusterState &instance_state);

}  // namespace memgraph::coordination
#endif
