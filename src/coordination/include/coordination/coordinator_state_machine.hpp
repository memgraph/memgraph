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

#include <spdlog/spdlog.h>
#include <sys/types.h>
#include <atomic>
#include <cstdint>
#include <libnuraft/async.hxx>
#include <libnuraft/basic_types.hxx>
#include <libnuraft/ptr.hxx>
#include <libnuraft/state_machine.hxx>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "coordination/constants.hpp"
#include "coordination/coordinator_cluster_state.hpp"
#include "coordination/coordinator_communication_config.hpp"
#include "coordination/coordinator_instance_context.hpp"
#include "coordination/coordinator_log_store.hpp"
#include "coordination/data_instance_context.hpp"
#include "coordination/logger_wrapper.hpp"
#include "kvstore/kvstore.hpp"
#include "nlohmann/json_fwd.hpp"
#include "utils/uuid.hpp"

namespace memgraph::coordination {

using nuraft::async_result;
using nuraft::buffer;
using nuraft::buffer_serializer;
using nuraft::cluster_config;
using nuraft::int32;
using nuraft::logger;
using nuraft::ptr;
using nuraft::snapshot;
using nuraft::state_machine;

struct SnapshotCtx {
  SnapshotCtx(ptr<snapshot> const &snapshot, CoordinatorClusterState const &cluster_state)
      : snapshot_(snapshot), cluster_state_(cluster_state) {}

  SnapshotCtx() = default;

  ptr<snapshot> snapshot_;
  CoordinatorClusterState cluster_state_;
};

void from_json(nlohmann::json const &j, SnapshotCtx &snapshot_ctx);
void to_json(nlohmann::json &j, SnapshotCtx const &snapshot_ctx);

class CoordinatorStateMachine final : public state_machine {
 public:
  CoordinatorStateMachine(LoggerWrapper logger, LogStoreDurability log_store_durability);
  CoordinatorStateMachine(CoordinatorStateMachine const &) = delete;
  CoordinatorStateMachine &operator=(CoordinatorStateMachine const &) = delete;
  CoordinatorStateMachine(CoordinatorStateMachine &&) = delete;
  CoordinatorStateMachine &operator=(CoordinatorStateMachine &&) = delete;
  ~CoordinatorStateMachine() override = default;

  static auto CreateLog(nlohmann::json const &log) -> ptr<buffer>;

  static auto SerializeUpdateClusterState(CoordinatorClusterStateDelta const &delta_state) -> ptr<buffer>;

  static auto DecodeLog(buffer &data) -> CoordinatorClusterStateDelta;

  auto pre_commit(ulong log_idx, buffer &data) -> ptr<buffer> override;

  auto commit(ulong log_idx, buffer &data) -> ptr<buffer> override;

  auto commit_config(ulong log_idx, ptr<cluster_config> & /*new_conf*/) -> void override;

  auto rollback(ulong log_idx, buffer &data) -> void override;

  auto read_logical_snp_obj(snapshot & /*snapshot*/, void *& /*user_snp_ctx*/, ulong /*obj_id*/, ptr<buffer> &data_out,
                            bool &is_last_obj) -> int override;

  auto save_logical_snp_obj(snapshot &s, ulong &obj_id, buffer & /*data*/, bool /*is_first_obj*/, bool /*is_last_obj*/)
      -> void override;

  auto apply_snapshot(snapshot &s) -> bool override;

  auto free_user_snp_ctx(void *&user_snp_ctx) -> void override;

  auto last_snapshot() -> ptr<snapshot> override;

  auto last_commit_index() -> ulong override;

  auto create_snapshot(snapshot &s, async_result<bool>::handler_type &when_done) -> void override;

  auto GetDataInstancesContext() const -> std::vector<DataInstanceContext>;
  auto GetCoordinatorInstancesContext() const -> std::vector<CoordinatorInstanceContext>;

  void UpdateStateMachineFromSnapshotDurability();

  // Getters
  auto MainExists() const -> bool;
  auto HasMainState(std::string_view instance_name) const -> bool;
  auto IsCurrentMain(std::string_view instance_name) const -> bool;

  auto GetCurrentMainUUID() const -> utils::UUID;
  auto TryGetCurrentMainName() const -> std::optional<std::string>;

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

 private:
  bool HandleMigration(LogStoreVersion stored_version);

  auto CreateSnapshotInternal(ptr<snapshot> const &snapshot) -> void;

  CoordinatorClusterState cluster_state_;
  std::atomic<uint64_t> last_committed_idx_{0};

  std::map<uint64_t, ptr<SnapshotCtx>> snapshots_;
  std::mutex snapshots_lock_;

  LoggerWrapper logger_;
  ptr<snapshot> last_snapshot_;

  std::shared_ptr<kvstore::KVStore> durability_;
};

}  // namespace memgraph::coordination
#endif
