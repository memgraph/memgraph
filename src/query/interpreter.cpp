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

#include "query/interpreter.hpp"
#include <fmt/format.h>
#include <numeric>
#include "ctre.hpp"
#include "memory/db_arena_fwd.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <range/v3/view/join.hpp>
#include <range/v3/view/transform.hpp>
#include <ranges>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <usearch/index_plugins.hpp>
#include <utility>
#include <variant>
#include <vector>

#include "auth/auth.hpp"
#include "auth/crypto.hpp"
#include "auth/exceptions.hpp"
#include "auth/profiles/user_profiles.hpp"
#include "auth/system_user.hpp"
#include "communication/cluster_tls.hpp"
#include "communication/v2/session_registry.hpp"
#include "coordination/constants.hpp"
#include "coordination/coordinator_cert_reloader.hpp"
#include "coordination/coordinator_ops_status.hpp"
#include "coordination/coordinator_state.hpp"
#include "db_accessor.hpp"
#include "dbms/constants.hpp"
#include "dbms/coordinator_handler.hpp"
#include "dbms/dbms_handler.hpp"
#include "dbms/global.hpp"
#include "flags/general.hpp"
#include "flags/isolation_level.hpp"
#include "flags/run_time_configurable.hpp"
#include "flags/storage_mode.hpp"
#include "frontend/ast/query/tenant_profile.hpp"
#include "frontend/ast/query/user_profile.hpp"
#include "frontend/semantic/rw_checker.hpp"
#include "io/network/endpoint.hpp"
#include "license/license.hpp"
#include "memory/global_memory_control.hpp"
#include "memory/query_memory_control.hpp"
#include "metrics/prometheus_metrics.hpp"
#include "metrics/scoped_histogram_timer.hpp"
#include "parameters/parameters.hpp"
#include "query/auth_checker.hpp"
#include "query/auth_query_handler.hpp"
#include "query/common.hpp"
#include "query/config.hpp"
#include "query/constants.hpp"
#include "query/context.hpp"
#include "query/cypher_query_interpreter.hpp"
#include "query/dependant_symbol_visitor.hpp"
#include "query/dump.hpp"
#include "query/embedding_reads.hpp"
#include "query/exceptions.hpp"
#include "query/frame_change_caching.hpp"
#include "query/frontend/ast/ast.hpp"
#include "query/frontend/ast/ast_visitor.hpp"
#include "query/frontend/opencypher/parser.hpp"
#include "query/frontend/semantic/graph_free.hpp"
#include "query/interpret/eval.hpp"
#include "query/interpret/frame.hpp"
#include "query/interpreter_context.hpp"
#include "query/metadata.hpp"
#include "query/parameters.hpp"
#include "query/parse_config_map.hpp"
#include "query/plan/fmt.hpp"
#include "query/plan/hint_provider.hpp"
#include "query/plan/parallel_checker.hpp"
#include "query/plan/planner.hpp"
#include "query/plan/profile.hpp"
#include "query/plan/vertex_count_cache.hpp"
#include "query/procedure/callable_alias_mapper.hpp"
#include "query/procedure/module.hpp"
#include "query/query_user.hpp"
#include "query/replication_query_handler.hpp"
#include "query/storage_access.hpp"
#include "query/stream.hpp"
#include "query/stream/common.hpp"
#include "query/stream/sources.hpp"
#include "query/trigger.hpp"
#include "query/typed_value.hpp"
#include "replication/config.hpp"
#include "replication/state.hpp"
#include "replication_coordination_glue/mode.hpp"
#include "spdlog/spdlog.h"
#include "storage/v2/constraints/constraint_violation.hpp"
#include "storage/v2/constraints/type_constraints_kind.hpp"
#include "storage/v2/fmt.hpp"
#include "storage/v2/hops_limit.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/vector_index.hpp"
#include "storage/v2/indices/vector_index_utils.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/replication/enums.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/storage_error.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/transaction_constants.hpp"
#include "storage/v2/value_field.hpp"
#include "utils/algorithm.hpp"
#include "utils/build_info.hpp"
#include "utils/compile_time.hpp"
#include "utils/exceptions.hpp"
#include "utils/fips.hpp"
#include "utils/functional.hpp"
#include "utils/likely.hpp"
#include "utils/logging.hpp"
#include "utils/memory.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/priority_thread_pool.hpp"
#include "utils/query_memory_tracker.hpp"
#include "utils/readable_size.hpp"
#include "utils/resource_monitoring.hpp"
#include "utils/session_context.hpp"
#include "utils/settings.hpp"
#include "utils/stat.hpp"
#include "utils/string.hpp"
#include "utils/temporal.hpp"
#include "utils/timer.hpp"
#include "utils/tsc.hpp"
#include "utils/typeinfo.hpp"
#include "utils/variant_helpers.hpp"
#ifdef MG_ENTERPRISE
#include "versioning/branch_engine.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/gate.hpp"
#include "versioning/version_store.hpp"
#endif

import memgraph.utils.aws;

namespace r = ranges;
namespace rv = ranges::views;

namespace {

using memgraph::query::Expression;
using memgraph::query::ExpressionVisitor;
using memgraph::query::TypedValue;

struct InstanceStorageInfo {
  uint64_t memory_res;
  uint64_t peak_memory_res;
  uint64_t disk_usage;
  std::optional<uint64_t> disk_available;
  int64_t vm_max_map_count;
};

InstanceStorageInfo GetInstanceStorageInfo() {
  const auto memory_res = memgraph::utils::GetMemoryRES();
  const auto peak_memory_res = memgraph::metrics::Metrics().UpdateAndGetPeakMemoryRes(memory_res);
  const int64_t vm_max_map_count =
      memgraph::utils::GetVmMaxMapCount().value_or(memgraph::utils::VM_MAX_MAP_COUNT_DEFAULT);
  const auto disk_usage = memgraph::utils::GetDirDiskUsage(FLAGS_data_directory);
  const auto disk_available = memgraph::utils::GetDiskAvailable(FLAGS_data_directory);
  return {.memory_res = memory_res,
          .peak_memory_res = peak_memory_res,
          .disk_usage = disk_usage,
          .disk_available = disk_available,
          .vm_max_map_count = vm_max_map_count};
}

TypedValue EvaluateConfigMapToTypedValue(std::unordered_map<Expression *, Expression *> const &config_map,
                                         ExpressionVisitor<TypedValue> &evaluator,
                                         memgraph::utils::MemoryResource *memory) {
  TypedValue::TMap result(memory);
  for (const auto &[key_expr, value_expr] : config_map) {
    auto key_tv = key_expr->Accept(evaluator);
    if (!key_tv.IsString()) {
      throw memgraph::query::QueryRuntimeException("Parameter config map keys must be strings, got {}.", key_tv.type());
    }
    result.emplace(TypedValue::TString(key_tv.ValueString(), memory), value_expr->Accept(evaluator));
  }
  return {std::move(result), memory};
}

}  // namespace

// Accessors need to be able to throw if unable to gain access. Otherwise there could be a deadlock, where some queries
// gained access during prepare, but can't execute (in PULL) because other queries are still preparing/waiting for
// access
void memgraph::query::CurrentDB::SetupDatabaseTransaction(
    std::optional<storage::IsolationLevel> override_isolation_level, bool could_commit,
    storage::StorageAccessType acc_type) {
  if (!db_acc_) {
    throw DatabaseContextRequiredException("Database required for the transaction setup.");
  }
  auto &db_acc = *db_acc_;
  metrics::ScopedHistogramTimer const begin_timer{db_acc->metric_handles()->transaction_begin_seconds.histogram};
  const memory::DbArenaScope db_arena_scope{db_acc.get()};
  const auto timeout = memgraph::flags::run_time::GetStorageAccessTimeoutSec();
#ifdef MG_ENTERPRISE
  if (current_version_) [[unlikely]] {
    ThrowIfBranchGone();
    db_transactional_accessor_ = branch_core_->Access(acc_type, override_isolation_level, timeout);
  } else {
#endif
    switch (acc_type) {
      case storage::StorageAccessType::READ:
        [[fallthrough]];
      case storage::StorageAccessType::WRITE:
        db_transactional_accessor_ = db_acc->Access(acc_type,
                                                    override_isolation_level,
                                                    /*allow timeout*/ timeout);
        break;
      case storage::StorageAccessType::UNIQUE:
        db_transactional_accessor_ = db_acc->UniqueAccess(override_isolation_level, /*allow timeout*/ timeout);
        break;
      case storage::StorageAccessType::READ_ONLY:
        db_transactional_accessor_ = db_acc->ReadOnlyAccess(override_isolation_level, /*allow timeout*/ timeout);
        break;
      default:
        // TODO: no access case
        spdlog::error("Unknown accessor type: {}", static_cast<int>(acc_type));
        throw QueryRuntimeException("Failed to gain storage access! Unknown accessor type.");
    }
#ifdef MG_ENTERPRISE
  }
#endif
  execution_db_accessor_.emplace(db_transactional_accessor_.get());

  transaction_gauge_ = metrics::ScopedGauge{db_acc->metric_handles()->active_transactions.gauge};

#ifdef MG_ENTERPRISE
  // Branch writes are not collected: AFTER-commit triggers would adapt branch-native gids onto main's gid space.
  could_commit = could_commit && !current_version_;
#endif
  if (db_acc->trigger_store()->HasTriggers() && could_commit) {
    trigger_context_collector_.emplace(db_acc->trigger_store()->GetEventTypes());
  }
}

void memgraph::query::CurrentDB::CleanupDBTransaction(bool abort) {
  if (abort && db_transactional_accessor_) {
    db_transactional_accessor_->Abort();
  }
  db_transactional_accessor_.reset();
  execution_db_accessor_.reset();
  trigger_context_collector_.reset();
  // Clear ScopedGauge, which decrements the gauge backing this metric.
  transaction_gauge_ = {};
#ifdef MG_ENTERPRISE
  if (parked_branch_) [[unlikely]] {
    RestoreSessionBranch();
  }
#endif
}

#ifdef MG_ENTERPRISE
void memgraph::query::CurrentDB::AttachBranchOf(versioning::VersionStore *version_store,
                                                versioning::BranchContext const &outer) {
  MG_ASSERT(!branch_core_, "AttachBranchOf: session is already attached to a branch.");
  auto const &name = outer.core()->name();
  auto checkout = version_store->Checkout(name);
  if (!checkout) {
    throw QueryRuntimeException(checkout.error());
  }
  if ((*checkout)->info().id != outer.core()->id()) {
    // `name` now names a re-created branch; outer.core() belongs to the dropped one.
    throw QueryRuntimeException("Branch '{}' no longer exists.", name);
  }
  SetBranch(outer.core(), std::move(*checkout));
}

void memgraph::query::CurrentDB::ClearBranch() {
  if (!branch_core_) {
    return;
  }
  // Drop the core before detaching so this session no longer touches it once the checkout is gone.
  branch_core_.reset();
  branch_plan_cache_.reset();
  foreign_branch_id_.store(0, std::memory_order_release);
  branch_checkout_.reset();
}

bool memgraph::query::CurrentDB::BranchGone() const {
  return current_version_ && (!branch_core_ || branch_checkout_->dropped());
}

void memgraph::query::CurrentDB::ThrowIfBranchGone(bool const on_replica) {
  if (!BranchGone()) return;
  // An open transaction is still reading the branch; the session's core is released once it ends.
  if (branch_core_ && !db_transactional_accessor_) {
    ReleaseDroppedBranch();
  }
  // The session stays on the branch it attached to; a branch re-created under the same name is another one.
  const bool recreated =
      db_acc_ && (*db_acc_)->version_store() && (*db_acc_)->version_store()->Exists(*current_version_);
  // A db-pinned session cannot USE BRANCH or USE DATABASE; only the client changing `db` gets it out.
  if (in_explicit_db_) {
    if (recreated) {
      throw QueryRuntimeException(
          "Branch '{0}' was dropped (a branch with the same name was created since); this connection stays on the "
          "dropped one. Reconnect, or change the client's database, to use the new '{0}'.",
          *current_version_);
    }
    throw QueryRuntimeException("Branch '{}' no longer exists.", *current_version_);
  }
  if (recreated) {
    throw QueryRuntimeException(
        "Branch '{0}' was dropped (a branch with the same name was created since). Run USE BRANCH {0} to use the new "
        "one, or USE DATABASE to continue.",
        *current_version_);
  }
  if (on_replica) {
    throw QueryRuntimeException(
        "Branch '{}' no longer exists: Graph Versioning branches are not supported with replication in v1, and "
        "this instance is a REPLICA. Run USE DATABASE to continue.",
        *current_version_);
  }
  throw QueryRuntimeException("Branch '{}' no longer exists. Run USE BRANCH or USE DATABASE to continue.",
                              *current_version_);
}

void memgraph::query::CurrentDB::ParkSessionBranch() {
  RestoreSessionBranch();
  foreign_branch_id_.store(0, std::memory_order_release);
  parked_branch_.emplace(ParkedBranch{.version = std::move(current_version_),
                                      .core = std::move(branch_core_),
                                      .plan_cache = std::move(branch_plan_cache_),
                                      .checkout = std::move(branch_checkout_)});
  current_version_.reset();
}

void memgraph::query::CurrentDB::RestoreSessionBranch() {
  if (!parked_branch_) return;
  LeaveBranch();
  auto parked = std::move(*parked_branch_);
  parked_branch_.reset();
  current_version_ = std::move(parked.version);
  branch_core_ = std::move(parked.core);
  branch_plan_cache_ = std::move(parked.plan_cache);
  branch_checkout_ = std::move(parked.checkout);
  foreign_branch_id_.store(branch_checkout_ ? branch_checkout_->info().id : 0, std::memory_order_release);
}

void memgraph::query::CurrentDB::DiscardParkedBranch() {
  if (!parked_branch_) return;
  auto parked = std::move(*parked_branch_);
  parked_branch_.reset();
  parked.core.reset();
  parked.plan_cache.reset();
  parked.checkout.reset();
}

#endif
struct QueryLogWrapper {
  std::string_view query;
  const memgraph::storage::ExternalPropertyValue::map_t *metadata;
  std::string_view db_name;
};

#if FMT_VERSION > 90000
template <>
class fmt::formatter<QueryLogWrapper> : public fmt::ostream_formatter {};
#endif

std::ostream &operator<<(std::ostream &os, const QueryLogWrapper &qlw) {
  auto final_query = memgraph::utils::NoCopyStr{qlw.query};
#if MG_ENTERPRISE
  os << "[Run - " << qlw.db_name << "] ";
  if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    if (auto masked = memgraph::logging::MaskSensitiveInformation(final_query.view())) {
      final_query = *std::move(masked);
    }
  }
#else
  os << "[Run] ";
#endif
  os << "'" << final_query.view() << "'";
  if (!qlw.metadata->empty()) {
    os << " - {";
    std::string header;
    for (const auto &[key, val] : *qlw.metadata) {
      os << header << key << ":" << val;
      if (header.empty()) header = ", ";
    }
    os << "}";
  }
  return os;
}

namespace memgraph::query {

constexpr int kSystemTxTryMS = 100;  //!< Duration of the unique try_lock_for

template <typename>
constexpr auto kAlwaysFalse = false;

namespace {
constexpr std::string_view kSocketErrorExplanation =
    "The socket address must be a string defining the address and port, delimited by a "
    "single colon. The address must be valid and the port must be an integer.";

constexpr std::string_view kBrokenDatabaseError =
    "Database is in the broken state because the recovery process failed. Please recover your database "
    "using the RECOVER SNAPSHOT query. If you have a "
    "backup of the whole data directory, please replace the current data directory with the backup one and "
    "restart the process.";

#ifdef MG_ENTERPRISE
constexpr std::string_view kSchemaOnBranchError =
    "Schema and storage-global operations are not allowed on a branch. Run USE BRANCH main first.";
constexpr std::string_view kSchemaInfoOnBranchError =
    "SHOW SCHEMA INFO on a branch is not in v1: schema info is tracked per storage engine, so main's does not include "
    "the branch's changes. Run USE BRANCH main first.";

// In v1 schema and storage-wide state are main's: on a branch these would act on the branch storage (lost when
// it is discarded) or on registries the Database keeps for main.
bool IsSchemaOrStorageGlobalQuery(Query *q) {
  return utils::Downcast<IndexQuery>(q) != nullptr || utils::Downcast<EdgeIndexQuery>(q) != nullptr ||
         utils::Downcast<PointIndexQuery>(q) != nullptr || utils::Downcast<VectorIndexQuery>(q) != nullptr ||
         utils::Downcast<CreateVectorEdgeIndexQuery>(q) != nullptr || utils::Downcast<TextIndexQuery>(q) != nullptr ||
         utils::Downcast<CreateTextEdgeIndexQuery>(q) != nullptr ||
         utils::Downcast<DropAllIndexesQuery>(q) != nullptr || utils::Downcast<DropAllConstraintsQuery>(q) != nullptr ||
         utils::Downcast<ConstraintQuery>(q) != nullptr || utils::Downcast<CreateEnumQuery>(q) != nullptr ||
         utils::Downcast<AlterEnumAddValueQuery>(q) != nullptr ||
         utils::Downcast<AlterEnumUpdateValueQuery>(q) != nullptr || utils::Downcast<AnalyzeGraphQuery>(q) != nullptr ||
         utils::Downcast<DropGraphQuery>(q) != nullptr || utils::Downcast<TtlQuery>(q) != nullptr ||
         utils::Downcast<StorageModeQuery>(q) != nullptr || utils::Downcast<RecoverSnapshotQuery>(q) != nullptr ||
         utils::Downcast<EdgeImportModeQuery>(q) != nullptr || utils::Downcast<TriggerQuery>(q) != nullptr ||
         utils::Downcast<StreamQuery>(q) != nullptr || utils::Downcast<DescriptionQuery>(q) != nullptr;
}

bool IsUseBranchQuery(Query *q) {
  const auto *versioning_query = utils::Downcast<VersioningQuery>(q);
  return versioning_query != nullptr && versioning_query->action_ == VersioningQuery::Action::USE_BRANCH;
}

// Snapshots, memory and the data directory belong to the database, which is main's: a session on a branch must not read
// the result as the branch's.
std::optional<Notification> RanOnMainFromBranchNotice(Query *q, std::string_view branch) {
  std::string_view statement;
  std::string_view description;
  if (utils::Downcast<FreeMemoryQuery>(q) != nullptr) {
    statement = "FREE MEMORY";
    description = "It released memory held by the whole database (main), not only the memory the branch uses.";
  } else if (utils::Downcast<CreateSnapshotQuery>(q) != nullptr) {
    statement = "CREATE SNAPSHOT";
    description = "The snapshot holds main's data; the branch's own changes are not in it.";
  } else if (utils::Downcast<ShowSnapshotsQuery>(q) != nullptr) {
    statement = "SHOW SNAPSHOTS";
    description = "The snapshots are main's; the branch's own changes are not in them.";
  } else if (utils::Downcast<ShowNextSnapshotQuery>(q) != nullptr) {
    statement = "SHOW NEXT SNAPSHOT";
    description = "The snapshot schedule belongs to the whole database (main); the branch's own changes are not in it.";
  } else if (const auto *isolation = utils::Downcast<IsolationLevelQuery>(q);
             isolation != nullptr &&
             isolation->isolation_level_scope_ == IsolationLevelQuery::IsolationLevelScope::GLOBAL) {
    statement = "SET GLOBAL TRANSACTION ISOLATION LEVEL";
    description = "The level is the whole database's (main); branches read it too.";
  } else if (const auto *lock_path = utils::Downcast<LockPathQuery>(q)) {
    switch (lock_path->action_) {
      case LockPathQuery::Action::LOCK_PATH:
        statement = "LOCK DATA DIRECTORY";
        break;
      case LockPathQuery::Action::UNLOCK_PATH:
        statement = "UNLOCK DATA DIRECTORY";
        break;
      case LockPathQuery::Action::STATUS:
        statement = "DATA DIRECTORY LOCK STATUS";
        break;
    }
    description = "The data directory belongs to the whole database (main), not to the branch.";
  } else {
    return std::nullopt;
  }
  return Notification{SeverityLevel::INFO,
                      NotificationCode::RAN_ON_MAIN_FROM_BRANCH,
                      fmt::format("{} ran on main, not on branch '{}'.", statement, branch),
                      std::string{description}};
}

constexpr std::string_view kReplacesBranchData = "it would replace the data every branch reads";
constexpr std::string_view kEnumStoreCopiedPerBranch =
    "in v1 each branch keeps its own copy of the enum store, so the change would not reach it";

void ThrowIfBranchesExist(dbms::Database &db, std::string_view action, std::string_view reason) {
  if (const auto *vs = db.version_store(); vs != nullptr && !vs->Empty()) {
    throw QueryRuntimeException("Cannot {} while branches exist: {}. Drop all branches first.", action, reason);
  }
}

void EnsureMainInstance(InterpreterContext *interpreter_context, const std::string &operation_name) {
  if (interpreter_context->repl_state->ReadLock()->IsReplica()) {
    throw QueryException(
        fmt::format("{} forbidden on REPLICA! This operation must be executed on the MAIN instance.", operation_name));
  }
}
#endif

template <typename T, typename K>
void Sort(std::vector<T, K> &vec) {
  std::ranges::sort(vec);
}

template <typename K>
void Sort(std::vector<TypedValue, K> &vec) {
  std::ranges::sort(vec,
                    [](const TypedValue &lv, const TypedValue &rv) { return lv.ValueString() < rv.ValueString(); });
}

auth::UserOrRoleType ToAuthType(AuthQuery::UserOrRoleType t) {
  switch (t) {
    case AuthQuery::UserOrRoleType::USER:
      return auth::UserOrRoleType::USER;
    case AuthQuery::UserOrRoleType::ROLE:
      return auth::UserOrRoleType::ROLE;
    default:
      return auth::UserOrRoleType::UNSPECIFIED;
  }
}

template <typename T>
std::optional<T> GenOptional(const T &in) {
  return in.empty() ? std::nullopt : std::make_optional<T>(in);
}

struct Callback {
  std::vector<std::string> header;
  using CallbackFunction = std::function<std::vector<std::vector<TypedValue>>()>;
  CallbackFunction fn;
  std::shared_ptr<std::vector<Notification>> notifications_ptr;
};

TypedValue EvaluateOptionalExpression(Expression *expression, ExpressionVisitor<TypedValue> &eval) {
  return expression ? expression->Accept(eval) : TypedValue();
}

template <typename TResult>
std::optional<TResult> GetOptionalValue(query::Expression *expression, ExpressionVisitor<TypedValue> &evaluator) {
  if (expression != nullptr) {
    auto int_value = expression->Accept(evaluator);
    MG_ASSERT(int_value.IsNull() || int_value.IsInt());
    if (int_value.IsInt()) {
      return TResult{int_value.ValueInt()};
    }
  }
  return {};
};

std::optional<std::string> GetOptionalStringValue(query::Expression *expression,
                                                  ExpressionVisitor<TypedValue> &evaluator) {
  if (expression != nullptr) {
    auto value = expression->Accept(evaluator);
    MG_ASSERT(value.IsNull() || value.IsString());
    if (value.IsString()) {
      return {std::string(value.ValueString().begin(), value.ValueString().end())};
    }
  }
  return {};
};

#ifdef MG_ENTERPRISE
constexpr auto convertFromCoordinatorToReplicationMode(const CoordinatorQuery::SyncMode &sync_mode)
    -> replication_coordination_glue::ReplicationMode {
  switch (sync_mode) {
    case CoordinatorQuery::SyncMode::ASYNC: {
      return replication_coordination_glue::ReplicationMode::ASYNC;
    }
    case CoordinatorQuery::SyncMode::SYNC: {
      return replication_coordination_glue::ReplicationMode::SYNC;
    }
    case CoordinatorQuery::SyncMode::STRICT_SYNC: {
      return replication_coordination_glue::ReplicationMode::STRICT_SYNC;
    }
  }
  // TODO: C++23 std::unreachable()
  return replication_coordination_glue::ReplicationMode::ASYNC;
}
#endif

constexpr auto convertToReplicationMode(const ReplicationQuery::SyncMode &sync_mode)
    -> replication_coordination_glue::ReplicationMode {
  switch (sync_mode) {
    case ReplicationQuery::SyncMode::ASYNC: {
      return replication_coordination_glue::ReplicationMode::ASYNC;
    }
    case ReplicationQuery::SyncMode::SYNC: {
      return replication_coordination_glue::ReplicationMode::SYNC;
    }
    case ReplicationQuery::SyncMode::STRICT_SYNC: {
      return replication_coordination_glue::ReplicationMode::STRICT_SYNC;
    }
  }
  // TODO: C++23 std::unreachable()
  return replication_coordination_glue::ReplicationMode::ASYNC;
}

std::string PropertyPathToName(auto &&context, storage::PropertyPath const &property_path) {
  return property_path |
         rv::transform([&](storage::PropertyId property_id) { return context->PropertyToName(property_id); }) |
         rv::join('.') | r::to<std::string>();
};

class ReplQueryHandler {
 public:
  explicit ReplQueryHandler(query::ReplicationQueryHandler &replication_query_handler)
      : handler_{&replication_query_handler} {}

  /// @throw QueryRuntimeException if an error ocurred.
  void SetReplicationRole(ReplicationQuery::ReplicationRole replication_role, std::optional<int64_t> port) {
    auto ValidatePort = [](std::optional<int64_t> port) -> void {
      if (!port || *port < 0 || *port > std::numeric_limits<uint16_t>::max()) {
        throw QueryRuntimeException("Port number invalid!");
      }
    };
    if (replication_role == ReplicationQuery::ReplicationRole::MAIN) {
      if (!handler_->SetReplicationRoleMain()) {
        throw QueryRuntimeException("Couldn't set replication role to main!");
      }
    } else {
      ValidatePort(port);
      auto const config = memgraph::replication::ReplicationServerConfig{
          .repl_server = memgraph::io::network::Endpoint(memgraph::replication::kDefaultReplicationServerIp,
                                                         static_cast<uint16_t>(*port)),
          .tls_config = flags::TlsConfigFromClusterFlags()};

      if (!handler_->TrySetReplicationRoleReplica(config)) {
        throw QueryRuntimeException("Couldn't set role to replica!");
      }
    }
  }

  /// @throw QueryRuntimeException if an error ocurred.
  ReplicationQuery::ReplicationRole ShowReplicationRole() const {
    switch (handler_->GetRole()) {
      case memgraph::replication_coordination_glue::ReplicationRole::MAIN:
        return ReplicationQuery::ReplicationRole::MAIN;
      case memgraph::replication_coordination_glue::ReplicationRole::REPLICA:
        return ReplicationQuery::ReplicationRole::REPLICA;
    }
    throw QueryRuntimeException("Couldn't show replication role - invalid role set!");
  }

  bool IsMainWriteable() const { return handler_->IsMainWriteable(); }

  /// @throw QueryRuntimeException if an error ocurred.
  void RegisterReplica(const std::string &name, const std::string &socket_address,
                       const ReplicationQuery::SyncMode sync_mode, const std::chrono::seconds replica_check_frequency) {
    // Coordinator is main by default so this check is OK although it should actually be nothing (neither main nor
    // replica)
    const auto repl_mode = convertToReplicationMode(sync_mode);

    auto maybe_endpoint = io::network::Endpoint::ParseAndCreateSocketOrAddress(
        socket_address, memgraph::replication::kDefaultReplicationPort);
    if (!maybe_endpoint) {
      throw QueryRuntimeException("Invalid socket address. {}", kSocketErrorExplanation);
    }

    const auto replication_config =
        replication::ReplicationClientConfig{.name = name,
                                             .mode = repl_mode,
                                             .repl_server_endpoint = std::move(*maybe_endpoint),  // don't resolve early
                                             .replica_check_frequency = replica_check_frequency,
                                             .tls_config = flags::TlsConfigFromClusterFlags()};

    const auto error = handler_->TryRegisterReplica(replication_config);

    if (!error) {
      if (error.error() == RegisterReplicaError::NOT_MAIN) {
        throw QueryRuntimeException("Replica can't register another replica!");
      }

      if (error.error() == RegisterReplicaError::ANALYTICAL_MODE) {
        throw QueryRuntimeException(
            "Couldn't register replica {} because a database is in analytical storage mode. Switch every database back "
            "to IN_MEMORY_TRANSACTIONAL and retry.",
            name);
      }

      throw QueryRuntimeException("Couldn't register replica {}. Error: {}", name, static_cast<uint8_t>(error.error()));
    }
  }

  /// @throw QueryRuntimeException if an error occurred.
  void DropReplica(std::string_view replica_name) {
    auto const result = handler_->UnregisterReplica(replica_name);
    switch (result) {
      using enum memgraph::query::UnregisterReplicaResult;
      case NO_ACCESS:
        throw QueryRuntimeException(
            "Failed to unregister replica due to lack of unique access over the cluster state. Please try again later "
            "on.");
      case NOT_MAIN:
        throw QueryRuntimeException(
            "Replica can't unregister a replica! Please rerun the query on main in order to unregister a replica from "
            "the cluster.");
      case COULD_NOT_BE_PERSISTED:
        [[fallthrough]];
      case CANNOT_UNREGISTER:
        throw QueryRuntimeException("Failed to unregister the replica {}.", replica_name);
      case ANALYTICAL_MODE:
        throw QueryRuntimeException(
            "Couldn't unregister replica {} because a database is in analytical storage mode. Switch every database "
            "back to IN_MEMORY_TRANSACTIONAL and retry.",
            replica_name);
      case SUCCESS:
        break;
    }
  }

  std::vector<ReplicasInfo> ShowReplicas() const {
    auto info = handler_->ShowReplicas();
    if (!info) {
      switch (info.error()) {
        case ShowReplicaError::NOT_MAIN:
          throw QueryRuntimeException("Show replicas query should only be run on the main instance.");
      }
    }

    return info->entries_;
  }

 private:
  query::ReplicationQueryHandler *handler_;
};

#ifdef MG_ENTERPRISE
class CoordQueryHandler final : public query::CoordinatorQueryHandler {
 public:
  explicit CoordQueryHandler(coordination::CoordinatorState &coordinator_state)

      : coordinator_handler_(coordinator_state) {}

  void UnregisterInstance(std::string_view instance_name) override {
    auto status = coordinator_handler_.UnregisterReplicationInstance(instance_name);
    switch (status) {
      using enum memgraph::coordination::UnregisterInstanceCoordinatorStatus;
      case NO_INSTANCE_WITH_NAME:
        throw QueryRuntimeException("No instance with such name!");
      case IS_MAIN:
        throw QueryRuntimeException(
            "Alive main instance can't be unregistered! Shut it down to trigger failover and then unregister it!");
      case NOT_COORDINATOR:
        throw QueryRuntimeException("UNREGISTER INSTANCE query can only be run on a coordinator!");
      case NOT_LEADER: {
        auto const maybe_leader_coordinator = coordinator_handler_.GetLeaderCoordinatorData();
        constexpr std::string_view common_message =
            "Couldn't unregister replica instance since coordinator is not a leader!";
        if (maybe_leader_coordinator) {
          throw QueryRuntimeException("{} Current leader is coordinator with id {} with bolt socket address {}",
                                      common_message,
                                      maybe_leader_coordinator->id,
                                      maybe_leader_coordinator->bolt_server);
        }
        throw QueryRuntimeException(
            "{} Try contacting other coordinators as there might be leader election happening or other coordinators "
            "are down.",
            common_message);
      }
      case RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
      case LEADER_NOT_FOUND:
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      case LEADER_FAILED:
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      case SUCCESS:
        break;
    }
  }

  void DemoteInstanceToReplica(std::string_view instance_name) override {
    auto status = coordinator_handler_.DemoteInstanceToReplica(instance_name);
    switch (status) {
      using enum memgraph::coordination::DemoteInstanceCoordinatorStatus;
      case NO_INSTANCE_WITH_NAME:
        throw QueryRuntimeException("No instance with such name!");
      case NOT_COORDINATOR:
        throw QueryRuntimeException("DEMOTE INSTANCE query can only be run on a coordinator!");
      case NOT_LEADER: {
        auto const maybe_leader_coordinator = coordinator_handler_.GetLeaderCoordinatorData();
        constexpr std::string_view common_message =
            "Couldn't demote instance to replica since coordinator is not a leader!";
        if (maybe_leader_coordinator) {
          throw QueryRuntimeException("{} Current leader is coordinator with id {} with bolt socket address {}",
                                      common_message,
                                      maybe_leader_coordinator->id,
                                      maybe_leader_coordinator->bolt_server);
        }
        throw QueryRuntimeException(
            "{} Try contacting other coordinators as there might be leader election happening or other coordinators "
            "are down.",
            common_message);
      }
      case RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
      case LEADER_NOT_FOUND:
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      case LEADER_FAILED:
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      case ALREADY_REPLICA:
        throw QueryRuntimeException("Instance {} is already a replica!", instance_name);
      case SUCCESS:
        break;
    }
  }

  void ForceResetClusterState() override {
    auto status = coordinator_handler_.ForceResetClusterState();
    using enum memgraph::coordination::ReconcileClusterStateStatus;
    switch (status) {
      case SHUTTING_DOWN:
        throw QueryRuntimeException("Couldn't finish force reset as cluster is shutting down!");
      case FAIL:
        throw QueryRuntimeException("Force reset failed, check logs for more details!");
      case NOT_LEADER_ANYMORE:
        throw QueryRuntimeException("Force reset failed since the instance is not leader anymore!");
      case LEADER_NOT_FOUND:
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      case LEADER_FAILED:
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      case SUCCESS:
        break;
    }
  }

  void YieldLeadership() override {
    switch (coordinator_handler_.YieldLeadership()) {
      case coordination::YieldLeadershipStatus::SUCCESS: {
        spdlog::info(
            "The request for yielding leadership was submitted successfully. Please monitor the cluster state with "
            "'SHOW INSTANCES' to see changes applied.");
        break;
      }
      case coordination::YieldLeadershipStatus::NOT_LEADER: {
        throw QueryRuntimeException("Yielding leadership failed since the instance is not leader anymore!");
      }
      case coordination::YieldLeadershipStatus::LEADER_NOT_FOUND: {
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      }
      case coordination::YieldLeadershipStatus::LEADER_FAILED: {
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      }
    }
  }

  void SetCoordinatorSetting(std::string_view const setting_name, std::string_view const setting_value) override {
    switch (coordinator_handler_.SetCoordinatorSetting(setting_name, setting_value)) {
      case coordination::SetCoordinatorSettingStatus::SUCCESS: {
        spdlog::info("The request for updating coordinator setting was accepted by Raft storage.");
        break;
      }
      case coordination::SetCoordinatorSettingStatus::RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
      case coordination::SetCoordinatorSettingStatus::UNKNOWN_SETTING: {
        throw QueryRuntimeException("Setting {} doesn't exist on coordinators.", setting_name);
      }
      case coordination::SetCoordinatorSettingStatus::INVALID_ARGUMENT: {
        throw QueryRuntimeException("Invalid argument detected while trying to update setting {}", setting_name);
      }
      case coordination::SetCoordinatorSettingStatus::NOT_LEADER:
        throw QueryRuntimeException(GetNotLeaderForwardedQueryMessage());
      case coordination::SetCoordinatorSettingStatus::LEADER_NOT_FOUND:
        throw QueryRuntimeException(GetLeaderNotFoundForwardedQueryMessage());
      case coordination::SetCoordinatorSettingStatus::LEADER_FAILED:
        throw QueryRuntimeException(GetLeaderFailedForwardedQueryMessage());
    }
  }

  std::optional<std::vector<std::pair<std::string, std::string>>> ShowCoordinatorSettings() override {
    return coordinator_handler_.ShowCoordinatorSettings();
  }

  void CreateRole(std::string_view const role_name, bool const if_not_exists) override {
    if (auth::IsInternalSystemUsername(role_name)) {
      throw QueryRuntimeException("The name '{}' is reserved for the internal system user.", role_name);
    }
    switch (coordinator_handler_.CreateRole(role_name)) {
      case coordination::CreateRoleStatus::SUCCESS:
        break;
      case coordination::CreateRoleStatus::ROLE_ALREADY_EXISTS:
        if (!if_not_exists) {
          throw QueryRuntimeException("Role '{}' already exists.", role_name);
        }
        spdlog::warn("Role '{}' already exists.", role_name);
        break;
      case coordination::CreateRoleStatus::NOT_LEADER:
        throw QueryRuntimeException(GetNotLeaderForwardedQueryMessage());
      case coordination::CreateRoleStatus::LEADER_NOT_FOUND:
        throw QueryRuntimeException(GetLeaderNotFoundForwardedQueryMessage());
      case coordination::CreateRoleStatus::LEADER_FAILED:
        throw QueryRuntimeException(GetLeaderFailedForwardedQueryMessage());
      case coordination::CreateRoleStatus::RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
      case coordination::CreateRoleStatus::INVALID_ROLE_NAME:
        throw QueryRuntimeException("Invalid role name '{}'. It must match the --auth-user-or-role-name-regex pattern.",
                                    role_name);
    }
  }

  void DropRole(std::string_view const role_name) override {
    switch (coordinator_handler_.DropRole(role_name)) {
      case coordination::DropRoleStatus::SUCCESS:
        break;
      case coordination::DropRoleStatus::NO_SUCH_ROLE:
        throw QueryRuntimeException("Role '{}' doesn't exist.", role_name);
      case coordination::DropRoleStatus::NOT_LEADER:
        throw QueryRuntimeException(GetNotLeaderForwardedQueryMessage());
      case coordination::DropRoleStatus::LEADER_NOT_FOUND:
        throw QueryRuntimeException(GetLeaderNotFoundForwardedQueryMessage());
      case coordination::DropRoleStatus::LEADER_FAILED:
        throw QueryRuntimeException(GetLeaderFailedForwardedQueryMessage());
      case coordination::DropRoleStatus::RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
    }
  }

  std::vector<std::string> ShowRoles() override {
    // Strong read served by the leader; when the leader is unreachable the query fails rather than serving
    // possibly-stale local replicated state.
    auto const roles = coordinator_handler_.GetRoles();
    if (!roles.has_value()) {
      throw QueryRuntimeException(GetLeaderNotFoundForwardedQueryMessage());
    }
    return *roles | rv::transform([](auto const &role) { return role.name; }) | ranges::to_vector;
  }

  void GrantCoordinatorPrivilege(std::string_view const role_name, uint64_t const privileges) override {
    switch (coordinator_handler_.GrantPrivilege(role_name, privileges)) {
      case coordination::GrantPrivilegeStatus::SUCCESS:
        break;
      case coordination::GrantPrivilegeStatus::NO_SUCH_ROLE:
        throw QueryRuntimeException("Role '{}' doesn't exist.", role_name);
      case coordination::GrantPrivilegeStatus::NOT_LEADER:
        throw QueryRuntimeException(GetNotLeaderForwardedQueryMessage());
      case coordination::GrantPrivilegeStatus::LEADER_NOT_FOUND:
        throw QueryRuntimeException(GetLeaderNotFoundForwardedQueryMessage());
      case coordination::GrantPrivilegeStatus::LEADER_FAILED:
        throw QueryRuntimeException(GetLeaderFailedForwardedQueryMessage());
      case coordination::GrantPrivilegeStatus::RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
    }
  }

  void RevokeCoordinatorPrivilege(std::string_view const role_name, uint64_t const privileges) override {
    switch (coordinator_handler_.RevokePrivilege(role_name, privileges)) {
      case coordination::RevokePrivilegeStatus::SUCCESS:
        break;
      case coordination::RevokePrivilegeStatus::NO_SUCH_ROLE:
        throw QueryRuntimeException("Role '{}' doesn't exist.", role_name);
      case coordination::RevokePrivilegeStatus::NOT_LEADER:
        throw QueryRuntimeException(GetNotLeaderForwardedQueryMessage());
      case coordination::RevokePrivilegeStatus::LEADER_NOT_FOUND:
        throw QueryRuntimeException(GetLeaderNotFoundForwardedQueryMessage());
      case coordination::RevokePrivilegeStatus::LEADER_FAILED:
        throw QueryRuntimeException(GetLeaderFailedForwardedQueryMessage());
      case coordination::RevokePrivilegeStatus::RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
    }
  }

  uint64_t ShowRolePrivileges(std::string_view const role_name) override {
    // Strong read served by the leader; when the leader is unreachable the query fails rather than serving
    // possibly-stale local replicated state. The returned pair is {role_found, mask}.
    auto const privileges = coordinator_handler_.GetRolePrivileges(role_name);
    if (!privileges.has_value()) {
      throw QueryRuntimeException(GetLeaderNotFoundForwardedQueryMessage());
    }
    if (!privileges->first) {
      throw QueryRuntimeException("Role '{}' doesn't exist.", role_name);
    }
    return privileges->second;
  }

  std::optional<coordination::ReplicationLagResult> ShowReplicationLag() override {
    return coordinator_handler_.ShowReplicationLag();
  }

  coordination::RoutingTable GetRoutingTable(std::string_view const db_name) override {
    return coordinator_handler_.GetRoutingTable(db_name);
  }

  void RegisterReplicationInstance(std::string_view bolt_server, std::string_view management_server,
                                   std::string_view replication_server, std::string_view instance_name,
                                   CoordinatorQuery::SyncMode sync_mode) override {
    auto const maybe_bolt_server = io::network::Endpoint::ParseAndCreateSocketOrAddress(bolt_server);
    if (!maybe_bolt_server) {
      throw QueryRuntimeException("Invalid bolt socket address. {}", kSocketErrorExplanation);
    }

    auto const maybe_management_server = io::network::Endpoint::ParseAndCreateSocketOrAddress(management_server);
    if (!maybe_management_server) {
      throw QueryRuntimeException("Invalid management socket address. {}", kSocketErrorExplanation);
    }

    auto const maybe_replication_server = io::network::Endpoint::ParseAndCreateSocketOrAddress(replication_server);
    if (!maybe_replication_server) {
      throw QueryRuntimeException("Invalid replication socket address. {}", kSocketErrorExplanation);
    }

    auto const repl_config =
        coordination::ReplicationClientInfo{.instance_name = std::string(instance_name),
                                            .replication_mode = convertFromCoordinatorToReplicationMode(sync_mode),
                                            .replication_server = *maybe_replication_server};

    auto coordinator_client_config = coordination::DataInstanceConfig{.instance_name = std::string(instance_name),
                                                                      .mgt_server = *maybe_management_server,
                                                                      .bolt_server = *maybe_bolt_server,
                                                                      .replication_client_info = repl_config};

    switch (coordinator_handler_.RegisterReplicationInstance(coordinator_client_config)) {
      using enum coordination::RegisterInstanceCoordinatorStatus;
      case STRICT_SYNC_AND_SYNC_FORBIDDEN:
        throw QueryRuntimeException(
            "Cluster cannot consists of both STRICT_SYNC and SYNC replicas. The valid cluster consists of either "
            "STRICT_SYNC and ASYNC or SYNC and ASYNC replicas.");
      case NAME_EXISTS:
        throw QueryRuntimeException("Couldn't register replica instance since instance with such name already exists!");
      case MGMT_ENDPOINT_EXISTS:
        throw QueryRuntimeException(
            "Couldn't register replica instance since instance with such management server already exists!");
      case REPL_ENDPOINT_EXISTS:
        throw QueryRuntimeException(
            "Couldn't register replica instance since instance with such replication endpoint already exists!");
      case NOT_COORDINATOR:
        throw QueryRuntimeException("REGISTER INSTANCE query can only be run on a coordinator!");
      case NOT_LEADER: {
        auto const maybe_leader_coordinator = coordinator_handler_.GetLeaderCoordinatorData();
        auto const *common_message = "Couldn't register replica instance since coordinator is not a leader!";
        if (maybe_leader_coordinator) {
          throw QueryRuntimeException("{} Current leader is coordinator with id {} with bolt socket address {}",
                                      common_message,
                                      maybe_leader_coordinator->id,
                                      maybe_leader_coordinator->bolt_server);
        }
        throw QueryRuntimeException(
            "{} Try contacting other coordinators as there might be leader election happening or other coordinators "
            "are down.",
            common_message);
      }
      case RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
      case LEADER_NOT_FOUND:
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      case LEADER_FAILED:
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      case SUCCESS:
        break;
    }
  }

  void UpdateConfig(std::variant<int32_t, std::string> instance, io::network::Endpoint bolt_endpoint) override {
    coordination::UpdateInstanceConfig const config{.data = std::move(instance),
                                                    .bolt_endpoint = std::move(bolt_endpoint)};
    switch (coordinator_handler_.UpdateConfig(config)) {
      using enum memgraph::coordination::UpdateConfigStatus;
      case NO_SUCH_COORD:
        throw QueryRuntimeException("Couldn't update config for the coordinator {} because it doesn't exist!",
                                    std::get<int32_t>(instance));
      case NO_SUCH_REPL_INSTANCE:
        throw QueryRuntimeException("Couldn't update config for the repl instance {} because it doesn't exist!",
                                    std::get<std::string>(instance));
      case RAFT_FAILURE:
        throw QueryRuntimeException("Couldn't update config because appending to Raft log failed.");
      case NOT_LEADER:
        throw QueryRuntimeException(
            "Couldn't update config since coordinator is not a leader! Try contacting other coordinators as there "
            "might be leader election happening or other coordinators are down.");
      case LEADER_NOT_FOUND:
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      case LEADER_FAILED:
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      case SUCCESS:
        break;
        std::unreachable();
    }
  }

  void RemoveCoordinatorInstance(int32_t coordinator_id) override {
    switch (coordinator_handler_.RemoveCoordinatorInstance(coordinator_id)) {
      using enum memgraph::coordination::RemoveCoordinatorInstanceStatus;  // NOLINT
      case NO_SUCH_ID:
        throw QueryRuntimeException(
            "Couldn't remove coordinator instance because coordinator with id {} doesn't exist!", coordinator_id);
      case NOT_LEADER:
        throw QueryRuntimeException(
            "Couldn't remove coordinator {} since coordinator is not a leader! Try contacting other coordinators as "
            "there might be leader election happening or other coordinators are down.",
            coordinator_id);
      case LEADER_NOT_FOUND:
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      case LEADER_FAILED:
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      case LOCAL_TIMEOUT:
        throw QueryRuntimeException(
            "Request for removing coordinator {} reached a timeout! The removal may still be in progress, retry the "
            "query to finish it.",
            coordinator_id);
      case RAFT_CANCELLED:
        throw QueryRuntimeException("Request for removing coordinator {} was cancelled!", coordinator_id);
      case RAFT_TIMEOUT:
        throw QueryRuntimeException("Request for removing coordinator {} reached a raft timeout!", coordinator_id);
      case RAFT_NOT_LEADER:
        throw QueryRuntimeException(
            "Request for removing coordinator {} failed because the coordinator isn't a leader anymore!",
            coordinator_id);
      case RAFT_BAD_REQUEST:
        throw QueryRuntimeException("Bad request error occurred when removing coordinator {}!", coordinator_id);
      case RAFT_SERVER_ALREADY_EXISTS:
        throw QueryRuntimeException("Request for removing coordinator {} failed because raft server already exists!",
                                    coordinator_id);
      case RAFT_CONFIG_CHANGING:
        throw QueryRuntimeException("Request for removing coordinator {} failed because raft config is changing!",
                                    coordinator_id);
      case RAFT_SERVER_IS_JOINING:
        throw QueryRuntimeException("Request for removing coordinator {} failed because raft server is joining!",
                                    coordinator_id);
      case RAFT_SERVER_NOT_FOUND:
        throw QueryRuntimeException("Request for removing coordinator {} failed because raft server isn't found!",
                                    coordinator_id);
      case RAFT_CANNOT_REMOVE_LEADER:
        throw QueryRuntimeException(
            "Request for removing coordinator {} failed because the current leader cannot be removed!", coordinator_id);
      case RAFT_SERVER_IS_LEAVING:
        throw QueryRuntimeException("Request for removing coordinator {} failed because raft server is leaving!",
                                    coordinator_id);
      case RAFT_TERM_MISMATCH:
        throw QueryRuntimeException("Request for removing coordinator {} failed because of a term mismatch!",
                                    coordinator_id);
      case RAFT_RESULT_NOT_EXIST_YET:
        throw QueryRuntimeException("Request for removing coordinator {} failed because raft result doesn't exist yet!",
                                    coordinator_id);
      case RAFT_FAILED:
        throw QueryRuntimeException("Generic Raft failure occurred when removing coordinator {}!", coordinator_id);
      case SUCCESS:
        break;
    }
    spdlog::info("Removed coordinator {}.", coordinator_id);
  }

  auto AddCoordinatorInstance(int32_t coordinator_id, std::string_view bolt_server, std::string_view coordinator_server,
                              std::string_view management_server) -> void override {
    auto const maybe_coordinator_server = io::network::Endpoint::ParseAndCreateSocketOrAddress(coordinator_server);
    if (!maybe_coordinator_server) {
      throw QueryRuntimeException("Invalid coordinator socket address. {}", kSocketErrorExplanation);
    }

    auto const maybe_management_server = io::network::Endpoint::ParseAndCreateSocketOrAddress(management_server);
    if (!maybe_management_server) {
      throw QueryRuntimeException("Invalid management socket address. {}", kSocketErrorExplanation);
    }

    auto const maybe_bolt_server = io::network::Endpoint::ParseAndCreateSocketOrAddress(bolt_server);
    if (!maybe_bolt_server) {
      throw QueryRuntimeException("Invalid bolt socket address. {}", kSocketErrorExplanation);
    }

    auto const coord_coord_config =
        coordination::CoordinatorInstanceConfig{.coordinator_id = coordinator_id,
                                                .bolt_server = *maybe_bolt_server,
                                                .coordinator_server = *maybe_coordinator_server,
                                                .management_server = *maybe_management_server

        };

    switch (coordinator_handler_.AddCoordinatorInstance(coord_coord_config)) {
      using enum memgraph::coordination::AddCoordinatorInstanceStatus;  // NOLINT
      case ID_ALREADY_EXISTS:
        throw QueryRuntimeException("Couldn't add coordinator since instance with such id already exists!");
      case MGMT_ENDPOINT_ALREADY_EXISTS:
        throw QueryRuntimeException(
            "Couldn't add coordinator since instance with such management endpoint already exists!");
      case COORDINATOR_ENDPOINT_ALREADY_EXISTS:
        throw QueryRuntimeException(
            "Couldn't add coordinator since instance with such coordinator server already exists!");
      case RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
      case NOT_LEADER:
        throw QueryRuntimeException(
            "Couldn't add coordinator {} since coordinator is not a leader! Try contacting other coordinators as there "
            "might be leader election happening or other coordinators are down.",
            coordinator_id);
      case LEADER_NOT_FOUND:
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      case LEADER_FAILED:
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      case LOCAL_TIMEOUT:
        throw QueryRuntimeException(
            "Request for adding coordinator {} reached a timeout! The addition may still be in progress, check SHOW "
            "INSTANCES before retrying.",
            coordinator_id);
      case DIFF_NETWORK_CONFIG:
        throw QueryRuntimeException(
            "Request for adding coordinator {} failed because the coordinator was started with different network "
            "configuration. Check logs for more details.",
            coordinator_id);
      case RAFT_CANCELLED:
        throw QueryRuntimeException("Request for adding coordinator {} was cancelled!", coordinator_id);
      case RAFT_TIMEOUT:
        throw QueryRuntimeException("Request for adding coordinator {} reached a raft timeout!", coordinator_id);
      case RAFT_NOT_LEADER:
        throw QueryRuntimeException(
            "Request for adding coordinator {} failed because the coordinator isn't a leader anymore!", coordinator_id);
      case RAFT_BAD_REQUEST:
        throw QueryRuntimeException("Bad request error occurred when adding coordinator {}!", coordinator_id);
      case RAFT_SERVER_ALREADY_EXISTS:
        throw QueryRuntimeException("Request for adding coordinator {} failed because raft server already exists!",
                                    coordinator_id);
      case RAFT_CONFIG_CHANGING:
        throw QueryRuntimeException("Request for adding coordinator {} failed because raft config is changing!",
                                    coordinator_id);
      case RAFT_SERVER_IS_JOINING:
        throw QueryRuntimeException("Request for adding coordinator {} failed because raft server is joining!",
                                    coordinator_id);
      case RAFT_SERVER_NOT_FOUND:
        throw QueryRuntimeException("Request for adding coordinator {} failed because raft server isn't found!",
                                    coordinator_id);
      case RAFT_CANNOT_REMOVE_LEADER:
        throw QueryRuntimeException(
            "Request for adding coordinator {} failed because the current leader cannot be removed!", coordinator_id);
      case RAFT_SERVER_IS_LEAVING:
        throw QueryRuntimeException("Request for adding coordinator {} failed because raft server is leaving!",
                                    coordinator_id);
      case RAFT_TERM_MISMATCH:
        throw QueryRuntimeException("Request for adding coordinator {} failed because of a term mismatch!",
                                    coordinator_id);
      case RAFT_RESULT_NOT_EXIST_YET:
        throw QueryRuntimeException("Request for adding coordinator {} failed because raft result doesn't exist yet!",
                                    coordinator_id);
      case RAFT_FAILED:
        throw QueryRuntimeException("Generic Raft failure occurred when adding coordinator {}!", coordinator_id);
      case SUCCESS:
        break;
    }
    spdlog::info("Added instance on coordinator server {}", maybe_coordinator_server->SocketAddress());
  }

  void SetReplicationInstanceToMain(std::string_view instance_name) override {
    auto const status = coordinator_handler_.SetReplicationInstanceToMain(instance_name);
    switch (status) {
      using enum memgraph::coordination::SetInstanceToMainCoordinatorStatus;
      case NO_INSTANCE_WITH_NAME:
        throw QueryRuntimeException("No instance with such name!");
      case MAIN_ALREADY_EXISTS:
        throw QueryRuntimeException("Couldn't set instance to main since there is already a main instance in cluster!");
      case NOT_COORDINATOR:
        throw QueryRuntimeException("SET INSTANCE TO MAIN query can only be run on a coordinator!");
      case NOT_LEADER: {
        auto const maybe_leader_coordinator = coordinator_handler_.GetLeaderCoordinatorData();
        constexpr std::string_view common_message = "Couldn't set instance to main since coordinator is not a leader!";
        if (maybe_leader_coordinator) {
          throw QueryRuntimeException("{} Current leader is coordinator with id {} with bolt socket address {}",
                                      common_message,
                                      maybe_leader_coordinator->id,
                                      maybe_leader_coordinator->bolt_server);
        }
        throw QueryRuntimeException(
            "{} Try contacting other coordinators as there might be leader election happening or other coordinators "
            "are down.",
            common_message);
      }
      case RAFT_LOG_ERROR:
        throw QueryRuntimeException("Writing to Raft log failed. Please retry the operation.");
      case LEADER_NOT_FOUND:
        throw QueryRuntimeException(
            "Tried to forward the request to the current leader but the leader couldn't be found!");
      case LEADER_FAILED:
        throw QueryRuntimeException(
            "Request forwarded to the leader but leader failed with request processing! Check logs on the leader to "
            "find out what happened!");
      case SUCCESS:
        break;
    }
  }

  [[nodiscard]] coordination::InstanceStatus ShowInstance() const override {
    return coordinator_handler_.ShowInstance();
  }

  [[nodiscard]] std::optional<std::vector<coordination::InstanceStatus>> ShowInstances() const override {
    return coordinator_handler_.ShowInstances();
  }

 private:
  // Builds a not-leader error message pointing at the current leader when known. Role and setting queries are forwarded
  // to the leader; this is only surfaced if the local leader path is hit while not ready.
  std::string GetNotLeaderForwardedQueryMessage() const {
    constexpr std::string_view common_message = "This query can only be run on the leader coordinator!";
    if (auto const maybe_leader_coordinator = coordinator_handler_.GetLeaderCoordinatorData()) {
      return fmt::format("{} Current leader is coordinator with id {} with bolt socket address {}",
                         common_message,
                         maybe_leader_coordinator->id,
                         maybe_leader_coordinator->bolt_server);
    }
    return fmt::format(
        "{} Try contacting other coordinators as there might be leader election happening or other coordinators "
        "are down.",
        common_message);
  }

  // A forwarded query was routed but no leader could be found (e.g. an election is in progress).
  static constexpr std::string_view GetLeaderNotFoundForwardedQueryMessage() {
    return "Tried to forward the query to the current leader but the leader couldn't be found! Try contacting "
           "other coordinators as there might be leader election happening or other coordinators are down.";
  }

  // A forwarded query reached the leader but the RPC failed. This also covers a mixed-version leader that has no
  // handler for the RPC during a rolling upgrade -- the query fails with an error rather than crashing.
  static constexpr std::string_view GetLeaderFailedForwardedQueryMessage() {
    return "Query forwarded to the leader but it failed to process the request! Check the logs on the leader to "
           "find out what happened.";
  }

  dbms::CoordinatorHandler coordinator_handler_;
};

// Maps a coordinator GRANT/REVOKE to its auth::Permission bitmask. ALL PRIVILEGES maps to both coordinator
// privileges; otherwise the explicit COORDINATOR_READ/COORDINATOR_WRITE list is mapped. The interpreter gate
// (IsCoordinatorPermittedAuthQuery) guarantees only these forms reach here.
uint64_t CoordinatorPrivilegesToMask(AuthQuery const &auth_query) {
  constexpr auto read_bit = static_cast<uint64_t>(auth::Permission::COORDINATOR_READ);
  constexpr auto write_bit = static_cast<uint64_t>(auth::Permission::COORDINATOR_WRITE);
  if (auth_query.all_privileges_) {
    return read_bit | write_bit;
  }
  uint64_t mask = 0;
  for (auto const privilege : auth_query.privileges_) {
    switch (privilege) {
      case AuthQuery::Privilege::COORDINATOR_READ:
        mask |= read_bit;
        break;
      case AuthQuery::Privilege::COORDINATOR_WRITE:
        mask |= write_bit;
        break;
      default:
        throw QueryRuntimeException(
            "Only COORDINATOR_READ and COORDINATOR_WRITE privileges can be granted on a coordinator.");
    }
  }
  return mask;
}

// Coordinators expose only role management (CREATE/DROP/SHOW ROLE), coordinator privilege management on roles
// (GRANT/REVOKE READ|WRITE, SHOW PRIVILEGES FOR <role>) and the self-service identity queries (SHOW CURRENT
// USER|ROLE) out of the whole auth surface. This path is deliberately separate from the data-instance Auth path: roles
// and their masks live in the Raft-replicated coordinator cluster state, not in the auth kvstore. The interpreter gate
// guarantees only these actions reach here on a coordinator.
Callback HandleCoordinatorAuthQuery(AuthQuery *auth_query, coordination::CoordinatorState &coordinator_state,
                                    Interpreter &interpreter) {
  Callback callback;
  auto const if_not_exists = auth_query->if_not_exists_;
  auto roles = auth_query->roles_;
  auto target_role = auth_query->user_or_role_;

  // SSO, role management, privilege grants, SHOW PRIVILEGES FOR and enforcement are enterprise features requiring a
  // valid license. SHOW CURRENT USER and SHOW CURRENT ROLE are exempt: they are self-service identity queries (see
  // IsCoordinatorSelfServiceAuthQuery) that must keep working on the break-glass basic-auth session.
  static constexpr std::array kLicensedActions{AuthQuery::Action::CREATE_ROLE,
                                               AuthQuery::Action::DROP_ROLE,
                                               AuthQuery::Action::SHOW_ROLES,
                                               AuthQuery::Action::GRANT_PRIVILEGE,
                                               AuthQuery::Action::REVOKE_PRIVILEGE,
                                               AuthQuery::Action::SHOW_PRIVILEGES};
  if (auto const license_check_result = license::global_license_checker.IsEnterpriseValid();
      !license_check_result && std::ranges::contains(kLicensedActions, auth_query->action_)) {
    throw QueryRuntimeException(
        license::LicenseCheckErrorToString(license_check_result.error(), "coordinator privilege management"));
  }

  switch (auth_query->action_) {
    case AuthQuery::Action::CREATE_ROLE:
      callback.fn = [coordinator_state = &coordinator_state, roles = std::move(roles), if_not_exists] {
        if (roles.empty()) {
          throw QueryRuntimeException("No role name provided for CREATE ROLE");
        }
        CoordQueryHandler{*coordinator_state}.CreateRole(roles[0], if_not_exists);
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    case AuthQuery::Action::DROP_ROLE:
      callback.fn = [coordinator_state = &coordinator_state, roles = std::move(roles)] {
        if (roles.empty()) {
          throw QueryRuntimeException("No role name provided for DROP ROLE");
        }
        CoordQueryHandler{*coordinator_state}.DropRole(roles[0]);
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    case AuthQuery::Action::SHOW_ROLES:
      callback.header = {"role"};
      callback.fn = [coordinator_state = &coordinator_state] {
        auto const role_names = CoordQueryHandler{*coordinator_state}.ShowRoles();
        std::vector<std::vector<TypedValue>> rows;
        rows.reserve(role_names.size());
        for (auto const &role_name : role_names) {
          rows.emplace_back(std::vector<TypedValue>{TypedValue(role_name)});
        }
        return rows;
      };
      return callback;
    case AuthQuery::Action::SHOW_CURRENT_USER:
      callback.header = {"user"};
      callback.fn = [&interpreter] {
        // The principal recorded at login: the username the SSO module reported for the authenticated identity.
        // Coordinators authorize by Raft-replicated role and build no QueryUserOrRole, so unlike the data-instance
        // path there is no user object to read it from. Purely session-local, so it needs no leader (a session that
        // can't reach the leader can still tell who it is). A basic-auth passthrough session authenticated no
        // principal at all and reports a null row, mirroring the data-instance SHOW CURRENT USER of a userless
        // session.
        auto const &username = interpreter.session_info_.username;
        return std::vector<std::vector<TypedValue>>{{username.empty() ? TypedValue() : TypedValue(username)}};
      };
      return callback;
    case AuthQuery::Action::SHOW_CURRENT_ROLE:
      callback.header = {"role"};
      callback.fn = [coordinator_state = &coordinator_state, &interpreter] {
        // The session's roles are captured at SSO authentication time, so they are reported filtered against the
        // leader's committed role set -- the same live re-derivation the privilege gate does in
        // EffectiveCoordinatorPermissions. Otherwise this keeps naming a role that DROP ROLE already removed, in
        // exactly the situation where somebody runs this query, even though the session is correctly denied privileged
        // queries. A basic-auth passthrough session has no roles and reports a single null row (mirroring the
        // data-instance SHOW CURRENT ROLE of a user with no roles) without needing the leader at all.
        auto const &claimed_roles = interpreter.GetCoordinatorRoles();
        if (claimed_roles.empty()) {
          return std::vector<std::vector<TypedValue>>{{TypedValue()}};
        }

        auto const committed_roles = coordinator_state->GetRoles();
        if (!committed_roles.has_value()) {
          // Fail closed like the privilege gate: report nothing rather than login-time roles that can't be verified.
          throw QueryRuntimeException(
              "Couldn't read the coordinator's role set to verify this session's roles: the leader is unreachable. Try "
              "contacting other coordinators as there might be leader election happening or other coordinators are "
              "down.");
        }

        std::vector<std::vector<TypedValue>> rows;
        rows.reserve(claimed_roles.size());
        for (auto const &role_name : claimed_roles) {
          if (std::ranges::contains(*committed_roles, role_name, &coordination::CoordinatorRole::name)) {
            rows.emplace_back(std::vector<TypedValue>{TypedValue(role_name)});
          }
        }
        // Every role the session authenticated with has since been dropped; same shape as a session with no roles.
        if (rows.empty()) {
          return std::vector<std::vector<TypedValue>>{{TypedValue()}};
        }
        return rows;
      };
      return callback;
    case AuthQuery::Action::GRANT_PRIVILEGE: {
      auto const mask = CoordinatorPrivilegesToMask(*auth_query);
      callback.fn = [coordinator_state = &coordinator_state, target_role = std::move(target_role), mask] {
        CoordQueryHandler{*coordinator_state}.GrantCoordinatorPrivilege(target_role, mask);
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    }
    case AuthQuery::Action::REVOKE_PRIVILEGE: {
      auto const mask = CoordinatorPrivilegesToMask(*auth_query);
      callback.fn = [coordinator_state = &coordinator_state, target_role = std::move(target_role), mask] {
        CoordQueryHandler{*coordinator_state}.RevokeCoordinatorPrivilege(target_role, mask);
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    }
    case AuthQuery::Action::SHOW_PRIVILEGES:
      callback.header = {"privilege"};
      callback.fn = [coordinator_state = &coordinator_state, target_role = std::move(target_role)] {
        auto const mask = CoordQueryHandler{*coordinator_state}.ShowRolePrivileges(target_role);
        std::vector<std::vector<TypedValue>> rows;
        // COORDINATOR_WRITE is a superset of COORDINATOR_READ; report each granted privilege on its own row. A bare
        // role reports nothing.
        if ((mask & static_cast<uint64_t>(auth::Permission::COORDINATOR_READ)) != 0U) {
          rows.emplace_back(std::vector<TypedValue>{TypedValue("COORDINATOR_READ")});
        }
        if ((mask & static_cast<uint64_t>(auth::Permission::COORDINATOR_WRITE)) != 0U) {
          rows.emplace_back(std::vector<TypedValue>{TypedValue("COORDINATOR_WRITE")});
        }
        return rows;
      };
      return callback;
    default:
      throw QueryRuntimeException(
          "Coordinators only support CREATE ROLE, DROP ROLE, SHOW ROLES, SHOW CURRENT USER, SHOW CURRENT ROLE, "
          "GRANT/REVOKE COORDINATOR_READ|COORDINATOR_WRITE and SHOW PRIVILEGES FOR ROLE <role> auth queries.");
  }
}

// Self-service auth queries reveal only the session's own identity and are exempt from the coordinator privilege
// check, so even a bare-role (zero-mask) session can run them: SHOW CURRENT USER and SHOW CURRENT ROLE.
bool IsCoordinatorSelfServiceAuthQuery(Query *query) {
  auto *auth_query = utils::Downcast<AuthQuery>(query);
  return auth_query != nullptr && (auth_query->action_ == AuthQuery::Action::SHOW_CURRENT_USER ||
                                   auth_query->action_ == AuthQuery::Action::SHOW_CURRENT_ROLE);
}

// Classifies a coordinator-runnable query as requiring READ or WRITE. Read-only introspection needs READ; every
// mutating/admin query needs WRITE (a superset of READ). Fails closed to WRITE for anything unrecognized.
auth::Permission RequiredCoordinatorPermission(Query *query) {
  if (auto *coordinator_query = utils::Downcast<CoordinatorQuery>(query)) {
    switch (coordinator_query->action_) {
      case CoordinatorQuery::Action::SHOW_INSTANCE:
      case CoordinatorQuery::Action::SHOW_INSTANCES:
      case CoordinatorQuery::Action::SHOW_COORDINATOR_SETTINGS:
      case CoordinatorQuery::Action::SHOW_REPLICATION_LAG:
      case CoordinatorQuery::Action::SHOW_ROUTING_TABLE:
        return auth::Permission::COORDINATOR_READ;
      default:
        return auth::Permission::COORDINATOR_WRITE;
    }
  }
  if (auto *setting_query = utils::Downcast<SettingQuery>(query)) {
    return setting_query->action_ == SettingQuery::Action::SET_SETTING ? auth::Permission::COORDINATOR_WRITE
                                                                       : auth::Permission::COORDINATOR_READ;
  }
  if (utils::Downcast<ShowConfigQuery>(query) || utils::Downcast<SystemInfoQuery>(query) ||
      utils::Downcast<VersionQuery>(query)) {
    return auth::Permission::COORDINATOR_READ;
  }
  if (auto *auth_query = utils::Downcast<AuthQuery>(query)) {
    switch (auth_query->action_) {
      case AuthQuery::Action::SHOW_ROLES:
      case AuthQuery::Action::SHOW_PRIVILEGES:
        return auth::Permission::COORDINATOR_READ;
      default:  // CREATE_ROLE, DROP_ROLE, GRANT_PRIVILEGE, REVOKE_PRIVILEGE
        return auth::Permission::COORDINATOR_WRITE;
    }
  }
  // ReloadSSLQuery and anything else runnable on a coordinator are mutating/admin operations.
  return auth::Permission::COORDINATOR_WRITE;
}
#endif

/// returns false if the replication role can't be set
/// @throw QueryRuntimeException if an error occurred.

Callback HandleAuthQuery(AuthQuery *auth_query, InterpreterContext *interpreter_context, const Parameters &parameters,
                         Interpreter &interpreter, std::optional<dbms::DatabaseAccess> db_acc) {
  AuthQueryHandler *auth = interpreter_context->auth;
#ifdef MG_ENTERPRISE
  auto *db_handler = interpreter_context->dbms_handler;
#endif
  // TODO: MemoryResource for EvaluationContext, it should probably be passed as
  // the argument to Callback.
  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

  std::string username = auth_query->user_;
  std::string user_or_role = auth_query->user_or_role_;
  auto const entity_type = ToAuthType(auth_query->entity_type_);
  const bool if_not_exists = auth_query->if_not_exists_;
  std::string database = auth_query->database_;
  std::vector<AuthQuery::Privilege> privileges = auth_query->privileges_;
  auto role_databases = auth_query->role_databases_;
#ifdef MG_ENTERPRISE
  auto label_privileges = auth_query->label_privileges_;
  auto label_matching_modes = auth_query->label_matching_modes_;
  auto edge_type_privileges = auth_query->edge_type_privileges_;
  auto impersonation_targets = auth_query->impersonation_targets_;
  auto property_permissions = auth_query->property_permissions_;
  auto property_entity_names = auth_query->property_entity_names_;
  auto property_entity_kind = auth_query->property_entity_kind_ == AuthQuery::PropertyEntityKind::NODE
                                  ? auth::PropertyEntityKind::NODE
                                  : auth::PropertyEntityKind::EDGE;
  auto property_matching_mode = auth_query->property_matching_mode_ == AuthQuery::LabelMatchingMode::EXACTLY
                                    ? auth::MatchingMode::EXACTLY
                                    : auth::MatchingMode::ANY;
  auto property_permission_types = auth_query->property_permission_types_;
#endif
  auto const deny_strength = auth_query->deny_strength_ == AuthQuery::DenyStrength::WEAK ? auth::DenyStrength::WEAK
                                                                                         : auth::DenyStrength::STRONG;
  auto password = EvaluateOptionalExpression(auth_query->password_, evaluator);

  auto oldPassword = EvaluateOptionalExpression(auth_query->old_password_, evaluator);
  auto newPassword = EvaluateOptionalExpression(auth_query->new_password_, evaluator);

#ifdef MG_ENTERPRISE
  // On coordinators only role management, coordinator privilege management and the self-service identity queries are
  // permitted (enforced by the interpreter gate) and they operate on the Raft-replicated coordinator role list rather
  // than the auth kvstore.
  if (interpreter_context->coordinator_state_ && interpreter_context->coordinator_state_->IsCoordinator()) {
    return HandleCoordinatorAuthQuery(auth_query, *interpreter_context->coordinator_state_, interpreter);
  }
#endif

  Callback callback;

  const auto license_check_result = license::global_license_checker.IsEnterpriseValid();

  static const std::unordered_set enterprise_only_methods{AuthQuery::Action::CREATE_ROLE,
                                                          AuthQuery::Action::DROP_ROLE,
                                                          AuthQuery::Action::SET_ROLE,
                                                          AuthQuery::Action::CLEAR_ROLE,
                                                          AuthQuery::Action::GRANT_ROLE,
                                                          AuthQuery::Action::REVOKE_ROLE,
                                                          AuthQuery::Action::GRANT_PRIVILEGE,
                                                          AuthQuery::Action::DENY_PRIVILEGE,
                                                          AuthQuery::Action::REVOKE_PRIVILEGE,
                                                          AuthQuery::Action::SHOW_PRIVILEGES,
                                                          AuthQuery::Action::SHOW_USERS_FOR_ROLE,
                                                          AuthQuery::Action::SHOW_ROLE_FOR_USER,
                                                          AuthQuery::Action::GRANT_DATABASE_TO_USER,
                                                          AuthQuery::Action::DENY_DATABASE_FROM_USER,
                                                          AuthQuery::Action::REVOKE_DATABASE_FROM_USER,
                                                          AuthQuery::Action::SHOW_DATABASE_PRIVILEGES,
                                                          AuthQuery::Action::SET_MAIN_DATABASE};

  if (!license_check_result && enterprise_only_methods.contains(auth_query->action_)) {
    throw utils::BasicException(
        license::LicenseCheckErrorToString(license_check_result.error(), "advanced authentication features"));
  }

  const auto forbid_on_replica = [has_license = !license_check_result.has_value(),
                                  is_replica = interpreter_context->repl_state->ReadLock()->IsReplica()]() {
    if (is_replica) {
#if MG_ENTERPRISE
      if (has_license) {
        throw QueryException(
            "Query forbidden on the replica! Update on MAIN, as it is the only source of truth for authentication "
            "data. MAIN will then replicate the update to connected REPLICAs");
      }
      throw QueryException(
          "Query forbidden on the replica! Switch role to MAIN and update user data, then switch back to REPLICA.");
#else
      throw QueryException(
          "Query forbidden on the replica! Switch role to MAIN and update user data, then switch back to REPLICA.");
#endif
    }
  };

  switch (auth_query->action_) {
    case AuthQuery::Action::CREATE_USER: {
      forbid_on_replica();
      auto runtime_notifications = std::make_shared<std::vector<Notification>>();
      callback.notifications_ptr = runtime_notifications;
      callback.fn = [auth,
                     username,
                     password,
                     if_not_exists,
                     valid_enterprise_license = license_check_result.has_value(),
                     runtime_notifications,
                     interpreter = &interpreter] {
        MG_ASSERT(password.IsString() || password.IsNull());
        auto const result = auth->CreateUser(
            username,
            password.IsString() ? std::make_optional(std::string(password.ValueString())) : std::nullopt,
            interpreter->auth_transaction_ptr(),
            interpreter->system_transaction_ptr());
        if (!result.created) {
          if (!if_not_exists) {
            throw UserAlreadyExistsException(
                "User or role with name '{}' already exists. Use the SHOW USERS or SHOW ROLES query to list all users "
                "and roles. In addition you can rerun the current query with IF NOT EXISTS.",
                username);
          }
          spdlog::warn("User '{}' already exists.", username);
          runtime_notifications->emplace_back(SeverityLevel::WARNING,
                                              NotificationCode::CREATE_USER,
                                              fmt::format("User '{}' already exists.", username));
          return std::vector<std::vector<TypedValue>>{};
        }

        // If the license is not valid we create users with admin access
        if (!valid_enterprise_license) {
          spdlog::warn(
              "Granting all the privileges to {}. You're currently using Memgraph Community License and all the users "
              "will have full privileges to access Memgraph database. If you want to ensure privileges are applied, "
              "please add Memgraph Enterprise License and restart Memgraph for the configuration to apply.",
              username);
          auth->GrantPrivilege(username,
                               kPrivilegesAll
#ifdef MG_ENTERPRISE
                               ,
                               {{{AuthQuery::FineGrainedPrivilege::CREATE, {query::kAsterisk}},
                                 {AuthQuery::FineGrainedPrivilege::DELETE, {query::kAsterisk}}}},
                               {AuthQuery::LabelMatchingMode::ANY},  // matching mode for label privileges
                               {{{AuthQuery::FineGrainedPrivilege::CREATE, {query::kAsterisk}},
                                 {AuthQuery::FineGrainedPrivilege::DELETE, {query::kAsterisk}}}}
#endif
                               ,
                               auth::UserOrRoleType::USER,
                               interpreter->auth_transaction_ptr(),
                               interpreter->system_transaction_ptr());
          runtime_notifications->emplace_back(SeverityLevel::INFO,
                                              NotificationCode::CREATE_USER,
                                              fmt::format("User '{}' created. All privileges granted.", username));
          return std::vector<std::vector<TypedValue>>{};
        }

#ifdef MG_ENTERPRISE
        auto const roles = auth->GetRolenamesForUser(username, std::nullopt, interpreter->auth_transaction_ptr());
        if (!roles.empty()) {
          if (result.builtin_roles_created) {
            runtime_notifications->emplace_back(
                SeverityLevel::INFO,
                NotificationCode::CREATE_USER,
                fmt::format(
                    "User '{}' created. Built-in roles created: 'admin', 'readwrite', 'readonly'. User '{}' assigned "
                    "built-in role 'admin', with full access to all data and privileges.",
                    username,
                    username));
          } else {
            runtime_notifications->emplace_back(
                SeverityLevel::INFO,
                NotificationCode::CREATE_USER,
                fmt::format("User '{}' created. Assigned built-in role 'admin', with full access to all data and "
                            "privileges.",
                            username));
          }
        } else
#endif
        {
          runtime_notifications->emplace_back(
              SeverityLevel::INFO,
              NotificationCode::CREATE_USER,
              result.first_user
                  ? fmt::format("User '{}' created with full access to all data and privileges, and no roles assigned.",
                                username)
                  : fmt::format("User '{}' created. No roles or privileges assigned.", username));
        }
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    }
    case AuthQuery::Action::DROP_USER:
      forbid_on_replica();
      callback.fn = [auth, username, interpreter = &interpreter] {
        if (!auth->DropUser(username, interpreter->auth_transaction_ptr(), interpreter->system_transaction_ptr())) {
          throw QueryRuntimeException(
              "User with username '{}' doesn't exist. A new user can be created via the CREATE USER query.", username);
        }
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::SET_PASSWORD:
      forbid_on_replica();
      callback.fn = [auth, username, password, interpreter = &interpreter] {
        MG_ASSERT(password.IsString() || password.IsNull());
        auth->SetPassword(username,
                          password.IsString() ? std::make_optional(std::string(password.ValueString())) : std::nullopt,
                          interpreter->auth_transaction_ptr(),
                          interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::CHANGE_PASSWORD:
      forbid_on_replica();
      callback.fn = [auth, username, oldPassword, newPassword, interpreter = &interpreter] {
        const std::optional<std::string> username = interpreter->user_or_role_->username();
        if (!username) {
          throw QueryException("You need to be valid user to replace password");
        }

        MG_ASSERT(newPassword.IsString() || newPassword.IsNull());
        MG_ASSERT(oldPassword.IsString() || oldPassword.IsNull());
        auth->ChangePassword(
            *username,
            oldPassword.IsString() ? std::make_optional(std::string(oldPassword.ValueString())) : std::nullopt,
            newPassword.IsString() ? std::make_optional(std::string(newPassword.ValueString())) : std::nullopt,
            interpreter->auth_transaction_ptr(),
            interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::CREATE_ROLE: {
      forbid_on_replica();
      auto runtime_notifications = std::make_shared<std::vector<Notification>>();
      callback.notifications_ptr = runtime_notifications;
      callback.fn = [auth,
                     roles = std::move(auth_query->roles_),
                     if_not_exists,
                     runtime_notifications,
                     interpreter = &interpreter] {
        if (roles.empty()) {
          throw QueryRuntimeException("No role name provided for CREATE ROLE");
        }
        const std::string &rolename = roles[0];

        if (!auth->CreateRole(rolename, interpreter->auth_transaction_ptr(), interpreter->system_transaction_ptr())) {
          if (!if_not_exists) {
            throw QueryRuntimeException(
                "Role or user with name '{}' already exists. Use the SHOW ROLES or SHOW USERS query to list all roles "
                "and users. In addition you can rerun the current query with IF NOT EXISTS.",
                rolename);
          }
          spdlog::warn("Role '{}' already exists.", rolename);
          runtime_notifications->emplace_back(SeverityLevel::WARNING,
                                              NotificationCode::CREATE_ROLE,
                                              fmt::format("Role '{}' already exists.", rolename));
        } else {
          runtime_notifications->emplace_back(
              SeverityLevel::INFO, NotificationCode::CREATE_ROLE, fmt::format("Role '{}' created.", rolename));
        }
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    }
    case AuthQuery::Action::DROP_ROLE:
      forbid_on_replica();
      callback.fn = [auth, roles = std::move(auth_query->roles_), interpreter = &interpreter] {
        if (roles.empty()) {
          throw QueryRuntimeException("No role name provided for DROP ROLE");
        }
        const std::string &rolename = roles[0];

        if (!auth->DropRole(rolename, interpreter->auth_transaction_ptr(), interpreter->system_transaction_ptr())) {
          throw QueryRuntimeException("Role '{}' doesn't exist.", rolename);
        }
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::SHOW_CURRENT_USER:
      callback.header = {"user"};
      callback.fn = [&interpreter] {
        const auto &username = interpreter.user_or_role_->username();
        if (username.has_value()) return std::vector<std::vector<TypedValue>>{{TypedValue(username.value())}};
        // The internal system user's principal carries no username (so fine-grained access control never applies to
        // it); its name is the one recorded at login. Every other unnamed session recorded an empty one.
        auto const &session_username = interpreter.session_info_.username;
        return std::vector<std::vector<TypedValue>>{
            {session_username.empty() ? TypedValue() : TypedValue(session_username)}};
      };
      return callback;
    case AuthQuery::Action::SHOW_CURRENT_ROLE:
      callback.header = {"role"};
      callback.fn = [&interpreter
#ifdef MG_ENTERPRISE
                     ,
                     db_acc = std::move(db_acc)
#endif
      ] {
#ifdef MG_ENTERPRISE
        if (db_acc && (*db_acc)->name() != dbms::kDefaultDB &&
            !license::global_license_checker.IsEnterpriseValidFast()) {
          throw QueryRuntimeException("Multi-database queries are only available in enterprise edition");
        }
        const auto &rolenames =
            interpreter.user_or_role_->GetRolenames(db_acc ? std::make_optional((*db_acc)->name()) : std::nullopt);
#else
        const auto &rolenames = interpreter.user_or_role_->GetRolenames(std::nullopt);
#endif
        if (rolenames.empty()) {
          return std::vector<std::vector<TypedValue>>{{TypedValue()}};
        }
        std::vector<std::vector<TypedValue>> rows;
        rows.reserve(rolenames.size());
        for (const auto &rolename : rolenames) {
          rows.emplace_back(std::vector<TypedValue>{TypedValue{rolename}});
        }
        return rows;
      };
      return callback;
    case AuthQuery::Action::SHOW_USERS:
      callback.header = {"user"};
      callback.fn = [auth, interpreter = &interpreter] {
        std::vector<std::vector<TypedValue>> rows;
        auto usernames = auth->GetUsernames(interpreter->auth_transaction_ptr());
        rows.reserve(usernames.size());
        for (auto &&username : usernames) {
          rows.emplace_back(std::vector<TypedValue>{username});
        }
        return rows;
      };
      return callback;
    case AuthQuery::Action::SHOW_ROLES:
      callback.header = {"role", "builtin"};
      callback.fn = [auth, interpreter = &interpreter] {
        std::vector<std::vector<TypedValue>> rows;
        auto roles = auth->GetRolenames(interpreter->auth_transaction_ptr());
        rows.reserve(roles.size());
        for (auto &&[rolename, is_builtin] : roles) {
          rows.emplace_back(std::vector<TypedValue>{TypedValue(rolename), TypedValue(is_builtin)});
        }
        return rows;
      };
      return callback;
    case AuthQuery::Action::SET_ROLE:
      forbid_on_replica();

      callback.fn = [auth,
                     username,
                     roles = std::move(auth_query->roles_),
                     interpreter = &interpreter,
                     role_databases = std::move(role_databases)] {
#ifdef MG_ENTERPRISE
        auth->SetRoles(username,
                       roles,
                       role_databases,
                       interpreter->auth_transaction_ptr(),
                       interpreter->system_transaction_ptr());
#else
        if (!role_databases.empty()) {
          throw QueryException("Database specification is only available in the enterprise edition");
        }
        auth->SetRoles(username,
                       roles,
                       std::unordered_set<std::string>{},
                       interpreter->auth_transaction_ptr(),
                       interpreter->system_transaction_ptr());
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::CLEAR_ROLE:
      forbid_on_replica();
      callback.fn = [auth, username, interpreter = &interpreter, role_databases = std::move(role_databases)] {
#ifdef MG_ENTERPRISE
        auth->ClearRoles(
            username, role_databases, interpreter->auth_transaction_ptr(), interpreter->system_transaction_ptr());
#else
        if (!role_databases.empty()) {
          throw QueryException("Database specification is only available in the enterprise edition");
        }
        auth->ClearRoles(username,
                         std::unordered_set<std::string>{},
                         interpreter->auth_transaction_ptr(),
                         interpreter->system_transaction_ptr());
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::GRANT_ROLE:
      forbid_on_replica();
      callback.fn = [auth,
                     username,
                     roles = std::move(auth_query->roles_),
                     interpreter = &interpreter,
                     role_databases = std::move(role_databases)] {
#ifdef MG_ENTERPRISE
        auth->AddRoles(username,
                       roles,
                       role_databases,
                       interpreter->auth_transaction_ptr(),
                       interpreter->system_transaction_ptr());
#else
        if (!role_databases.empty()) {
          throw QueryException("Database specification is only available in the enterprise edition");
        }
        auth->AddRoles(username,
                       roles,
                       std::unordered_set<std::string>{},
                       interpreter->auth_transaction_ptr(),
                       interpreter->system_transaction_ptr());
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::REVOKE_ROLE:
      forbid_on_replica();
      callback.fn = [auth,
                     username,
                     roles = std::move(auth_query->roles_),
                     interpreter = &interpreter,
                     role_databases = std::move(role_databases)] {
#ifdef MG_ENTERPRISE
        auth->RevokeRoles(username,
                          roles,
                          role_databases,
                          interpreter->auth_transaction_ptr(),
                          interpreter->system_transaction_ptr());
#else
        if (!role_databases.empty()) {
          throw QueryException("Database specification is only available in the enterprise edition");
        }
        auth->RevokeRoles(username,
                          roles,
                          std::unordered_set<std::string>{},
                          interpreter->auth_transaction_ptr(),
                          interpreter->system_transaction_ptr());
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::GRANT_PRIVILEGE:
      forbid_on_replica();
      callback.fn = [auth,
                     user_or_role,
                     privileges,
                     entity_type,
                     interpreter = &interpreter
#ifdef MG_ENTERPRISE
                     ,
                     label_privileges,
                     label_matching_modes,
                     edge_type_privileges
#endif
      ] {
        auth->GrantPrivilege(user_or_role,
                             privileges
#ifdef MG_ENTERPRISE
                             ,
                             label_privileges,
                             label_matching_modes,
                             edge_type_privileges
#endif
                             ,
                             entity_type,
                             interpreter->auth_transaction_ptr(),
                             interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::DENY_PRIVILEGE:
      forbid_on_replica();
      callback.fn = [auth,
                     user_or_role,
                     privileges,
                     deny_strength,
                     entity_type,
                     interpreter = &interpreter
#ifdef MG_ENTERPRISE
                     ,
                     label_privileges,
                     label_matching_modes,
                     edge_type_privileges
#endif
      ] {
        auth->DenyPrivilege(user_or_role,
                            privileges
#ifdef MG_ENTERPRISE
                            ,
                            label_privileges,
                            label_matching_modes,
                            edge_type_privileges
#endif
                            ,
                            deny_strength,
                            entity_type,
                            interpreter->auth_transaction_ptr(),
                            interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::REVOKE_PRIVILEGE: {
      forbid_on_replica();
      callback.fn = [auth,
                     user_or_role,
                     privileges,
                     entity_type,
                     interpreter = &interpreter
#ifdef MG_ENTERPRISE
                     ,
                     label_privileges,
                     label_matching_modes,
                     edge_type_privileges
#endif
      ] {
        auth->RevokePrivilege(user_or_role,
                              privileges
#ifdef MG_ENTERPRISE
                              ,
                              label_privileges,
                              label_matching_modes,
                              edge_type_privileges
#endif
                              ,
                              entity_type,
                              interpreter->auth_transaction_ptr(),
                              interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    }
    case AuthQuery::Action::SHOW_PRIVILEGES:
      callback.header = {"privilege", "effective", "description"};
      callback.fn = [auth,
                     interpreter = &interpreter,
                     user_or_role,
                     entity_type,
                     database_specification = auth_query->database_specification_
#ifdef MG_ENTERPRISE
                     ,
                     db_acc = std::move(db_acc),
                     database_name = auth_query->database_,
                     db_handler
#endif
      ] {
#ifdef MG_ENTERPRISE
        if (!license::global_license_checker.IsEnterpriseValidFast()) {
          if (database_specification != AuthQuery::DatabaseSpecification::NONE) {
            throw QueryRuntimeException("Multi-database queries are only available in enterprise edition");
          }
          return auth->GetPrivileges(user_or_role, std::nullopt, entity_type, interpreter->auth_transaction_ptr());
        }
        std::optional<std::string> target_db;
        switch (database_specification) {
          case AuthQuery::DatabaseSpecification::NONE: {
            // Allow only if there are no other databases (or for roles)
            // Roles themselves cannot have MT specializations, so no need to filter for them (nullopt)
            // Users can have MT specializations, so we force them to specify the database
            auto const is_role = entity_type == auth::UserOrRoleType::ROLE ||
                                 (entity_type == auth::UserOrRoleType::UNSPECIFIED &&
                                  auth->HasRole(user_or_role, interpreter->auth_transaction_ptr()));
            if (db_handler->Count() > 1 && !is_role) {
              throw QueryRuntimeException(
                  "In a multi-tenant environment, SHOW PRIVILEGES query requires database specification. Use ON MAIN, "
                  "ON CURRENT or ON DATABASE db_name.");
            }
            target_db = dbms::kDefaultDB;  // HOTFIX: REMOVE ONCE MASTER IS FIXED
            break;
          }
          case AuthQuery::DatabaseSpecification::MAIN: {
            auto main_db = auth->GetMainDatabase(user_or_role, entity_type, interpreter->auth_transaction_ptr());
            if (!main_db) {
              throw QueryRuntimeException("No user found for SHOW PRIVILEGES ON MAIN");
            }
            target_db = main_db.value();
          } break;
          case AuthQuery::DatabaseSpecification::CURRENT:
            if (!db_acc) {
              throw QueryRuntimeException("No current database for SHOW PRIVILEGES ON CURRENT");
            }
            target_db = (*db_acc)->name();
            break;
          case AuthQuery::DatabaseSpecification::DATABASE:
            target_db = database_name;
            break;
        }
        std::optional<dbms::DatabaseAccess> target_db_acc;
        if (target_db) {
          // Check that the db exists
          target_db_acc = db_handler->Get(*target_db);
        }
        return auth->GetPrivileges(user_or_role, target_db, entity_type, interpreter->auth_transaction_ptr());
#else
        if (database_specification != AuthQuery::DatabaseSpecification::NONE) {
          throw QueryRuntimeException("Multi-database queries are only available in enterprise edition");
        }
        return auth->GetPrivileges(user_or_role, std::nullopt, entity_type, interpreter->auth_transaction_ptr());
#endif
      };
      return callback;
    case AuthQuery::Action::SHOW_ROLE_FOR_USER:
      callback.header = {"role"};
      callback.fn = [auth,
                     interpreter = &interpreter,
                     username,
                     database_specification = auth_query->database_specification_
#ifdef MG_ENTERPRISE
                     ,
                     db_acc = std::move(db_acc),
                     database_name = auth_query->database_,
                     db_handler
#endif
      ] {
#ifdef MG_ENTERPRISE
        if (database_specification != AuthQuery::DatabaseSpecification::NONE &&
            !license::global_license_checker.IsEnterpriseValidFast()) {
          throw QueryRuntimeException("Multi-database queries are only available in enterprise edition");
        }
        std::optional<std::string> target_db;
        switch (database_specification) {
          case AuthQuery::DatabaseSpecification::NONE:
            break;
          case AuthQuery::DatabaseSpecification::MAIN: {
            auto main_db = auth->GetMainDatabase(username, interpreter->auth_transaction_ptr());
            if (!main_db) {
              throw QueryRuntimeException("No user found!");
            }
            target_db = main_db.value();
          } break;
          case AuthQuery::DatabaseSpecification::CURRENT:
            if (!db_acc) {
              throw QueryRuntimeException("No current database!");
            }
            target_db = (*db_acc)->name();
            break;
          case AuthQuery::DatabaseSpecification::DATABASE:
            target_db = database_name;
            break;
        }
        std::optional<dbms::DatabaseAccess> target_db_acc;
        if (target_db) {
          // Check that the db exists
          target_db_acc = db_handler->Get(target_db.value());
        }
        auto rolenames = auth->GetRolenamesForUser(username, target_db, interpreter->auth_transaction_ptr());
#else
        if (database_specification != AuthQuery::DatabaseSpecification::NONE) {
          throw QueryRuntimeException("Multi-database queries are only available in enterprise edition");
        }
        auto rolenames = auth->GetRolenamesForUser(username, std::nullopt, interpreter->auth_transaction_ptr());
#endif
        if (rolenames.empty()) {
          return std::vector<std::vector<TypedValue>>{};
        }
        std::vector<std::vector<TypedValue>> rows;
        rows.reserve(rolenames.size());
        for (auto &&[rolename, _] : rolenames) {
          rows.emplace_back(std::vector<TypedValue>{TypedValue(rolename)});
        }
        return rows;
      };
      return callback;
    case AuthQuery::Action::SHOW_USERS_FOR_ROLE:
      callback.header = {"users"};
      callback.fn = [auth, roles = std::move(auth_query->roles_), interpreter = &interpreter] {
        if (roles.empty()) {
          throw QueryRuntimeException("No role name provided for SHOW USERS FOR ROLE");
        }
        const std::string &rolename = roles[0];

        std::vector<std::vector<TypedValue>> rows;
        auto usernames = auth->GetUsernamesForRole(rolename, interpreter->auth_transaction_ptr());
        rows.reserve(usernames.size());
        for (auto &&username : usernames) {
          rows.emplace_back(std::vector<TypedValue>{username});
        }
        return rows;
      };
      return callback;
    case AuthQuery::Action::GRANT_DATABASE_TO_USER:
      forbid_on_replica();
#ifdef MG_ENTERPRISE
      callback.fn = [auth, database, user_or_role, entity_type, db_handler, interpreter = &interpreter] {  // NOLINT
        try {
          std::optional<memgraph::dbms::DatabaseAccess> db =
              std::nullopt;  // Hold pointer to database to protect it until query is done
          if (database != memgraph::auth::kAllDatabases) {
            db = db_handler->Get(database);  // Will throw if databases doesn't exist and protect it during pull
            if (auto *tx = interpreter->auth_transaction_ptr()) tx->NameDatabase(database);
          }
          auth->GrantDatabase(database,
                              user_or_role,
                              entity_type,
                              interpreter->auth_transaction_ptr(),
                              interpreter->system_transaction_ptr());  // Can throws query exception
        } catch (memgraph::dbms::UnknownDatabaseException &e) {
          throw QueryRuntimeException(e.what());
        }
#else
      callback.fn = [] {
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::DENY_DATABASE_FROM_USER:
      forbid_on_replica();
#ifdef MG_ENTERPRISE
      callback.fn = [auth, database, user_or_role, entity_type, db_handler, interpreter = &interpreter] {  // NOLINT
        try {
          std::optional<memgraph::dbms::DatabaseAccess> db =
              std::nullopt;  // Hold pointer to database to protect it until query is done
          if (database != memgraph::auth::kAllDatabases) {
            db = db_handler->Get(database);  // Will throw if databases doesn't exist and protect it during pull
            if (auto *tx = interpreter->auth_transaction_ptr()) tx->NameDatabase(database);
          }
          auth->DenyDatabase(database,
                             user_or_role,
                             entity_type,
                             interpreter->auth_transaction_ptr(),
                             interpreter->system_transaction_ptr());  // Can throws query exception
        } catch (memgraph::dbms::UnknownDatabaseException &e) {
          throw QueryRuntimeException(e.what());
        }
#else
      callback.fn = [] {
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::REVOKE_DATABASE_FROM_USER:
      forbid_on_replica();
#ifdef MG_ENTERPRISE
      callback.fn = [auth, database, user_or_role, entity_type, db_handler, interpreter = &interpreter] {  // NOLINT
        try {
          std::optional<memgraph::dbms::DatabaseAccess> db =
              std::nullopt;  // Hold pointer to database to protect it until query is done
          if (database != memgraph::auth::kAllDatabases) {
            db = db_handler->Get(database);  // Will throw if databases doesn't exist and protect it during pull
            if (auto *tx = interpreter->auth_transaction_ptr()) tx->NameDatabase(database);
          }
          auth->RevokeDatabase(database,
                               user_or_role,
                               entity_type,
                               interpreter->auth_transaction_ptr(),
                               interpreter->system_transaction_ptr());  // Can throws query exception
        } catch (memgraph::dbms::UnknownDatabaseException &e) {
          throw QueryRuntimeException(e.what());
        }
#else
      callback.fn = [] {
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::SHOW_DATABASE_PRIVILEGES:
      callback.header = {"grants", "denies"};
#ifdef MG_ENTERPRISE
      callback.fn = [auth, user_or_role, entity_type, interpreter = &interpreter] {  // NOLINT
        return auth->GetDatabasePrivileges(user_or_role, entity_type, interpreter->auth_transaction_ptr());
      };
#else
      callback.fn = [] {  // NOLINT
        return std::vector<std::vector<TypedValue>>();
      };
#endif
      return callback;
    case AuthQuery::Action::SET_MAIN_DATABASE:
      forbid_on_replica();
#ifdef MG_ENTERPRISE
      callback.fn = [auth, database, user_or_role, entity_type, db_handler, interpreter = &interpreter] {  // NOLINT
        try {
          const auto db =
              db_handler->Get(database);  // Will throw if databases doesn't exist and protect it during pull
          if (auto *tx = interpreter->auth_transaction_ptr()) tx->NameDatabase(database);
          auth->SetMainDatabase(database,
                                user_or_role,
                                entity_type,
                                interpreter->auth_transaction_ptr(),
                                interpreter->system_transaction_ptr());  // Can throws query exception
        } catch (memgraph::dbms::UnknownDatabaseException &e) {
          throw QueryRuntimeException(e.what());
        }
#else
      callback.fn = [] {
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::GRANT_IMPERSONATE_USER:
      if (!license::global_license_checker.IsEnterpriseValidFast()) {
        throw QueryRuntimeException(
            license::LicenseCheckErrorToString(license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "impersonate user"));
      }
      forbid_on_replica();
#ifdef MG_ENTERPRISE
      callback.fn = [auth,
                     user_or_role = std::move(user_or_role),
                     targets = std::move(impersonation_targets),
                     entity_type,
                     interpreter = &interpreter] {  // NOLINT
        try {
          auth->GrantImpersonateUser(user_or_role,
                                     targets,
                                     entity_type,
                                     interpreter->auth_transaction_ptr(),
                                     interpreter->system_transaction_ptr());  // Can throws query exception
        } catch (memgraph::dbms::UnknownDatabaseException &e) {
          throw QueryRuntimeException(e.what());
        }
#else
      callback.fn = [] {
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::DENY_IMPERSONATE_USER:
      if (!license::global_license_checker.IsEnterpriseValidFast()) {
        throw QueryRuntimeException(
            license::LicenseCheckErrorToString(license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "impersonate user"));
      }
      forbid_on_replica();
#ifdef MG_ENTERPRISE
      callback.fn = [auth,
                     user_or_role = std::move(user_or_role),
                     targets = std::move(impersonation_targets),
                     entity_type,
                     interpreter = &interpreter] {  // NOLINT
        try {
          auth->DenyImpersonateUser(user_or_role,
                                    targets,
                                    entity_type,
                                    interpreter->auth_transaction_ptr(),
                                    interpreter->system_transaction_ptr());  // Can throws query exception
        } catch (memgraph::dbms::UnknownDatabaseException &e) {
          throw QueryRuntimeException(e.what());
        }
#else
      callback.fn = [] {
#endif
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    case AuthQuery::Action::GRANT_PROPERTY_PERMISSION:
    case AuthQuery::Action::DENY_PROPERTY_PERMISSION:
    case AuthQuery::Action::REVOKE_PROPERTY_PERMISSION:
      if (!license::global_license_checker.IsEnterpriseValidFast()) {
        throw QueryRuntimeException(license::LicenseCheckErrorToString(
            license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "property permissions"));
      }
      forbid_on_replica();
#ifdef MG_ENTERPRISE
      callback.fn = [auth,
                     action = auth_query->action_,
                     user_or_role = std::move(user_or_role),
                     properties = std::move(property_permissions),
                     entity_names = std::move(property_entity_names),
                     property_entity_kind,
                     property_matching_mode,
                     property_permission_types,
                     deny_strength,
                     entity_type,
                     interpreter = &interpreter] {
        auto *auth_tx = interpreter->auth_transaction_ptr();
        auto *system_tx = interpreter->system_transaction_ptr();

        auto dispatch = [&](auth::PropertyPermissionType perm_type) {
          switch (action) {
            case AuthQuery::Action::GRANT_PROPERTY_PERMISSION:
              auth->GrantPropertyPermission(user_or_role,
                                            properties,
                                            entity_names,
                                            property_entity_kind,
                                            property_matching_mode,
                                            entity_type,
                                            perm_type,
                                            auth_tx,
                                            system_tx);
              break;
            case AuthQuery::Action::DENY_PROPERTY_PERMISSION:
              auth->DenyPropertyPermission(user_or_role,
                                           properties,
                                           entity_names,
                                           property_entity_kind,
                                           property_matching_mode,
                                           entity_type,
                                           perm_type,
                                           deny_strength,
                                           auth_tx,
                                           system_tx);
              break;
            case AuthQuery::Action::REVOKE_PROPERTY_PERMISSION:
              auth->RevokePropertyPermission(user_or_role,
                                             properties,
                                             entity_names,
                                             property_entity_kind,
                                             property_matching_mode,
                                             entity_type,
                                             perm_type,
                                             auth_tx,
                                             system_tx);
              break;
            default:
              LOG_FATAL("Unexpected property permission action");
          }
        };

        if ((property_permission_types & AuthQuery::PropertyPermissionType::READ) !=
            AuthQuery::PropertyPermissionType::NONE) {
          dispatch(auth::PropertyPermissionType::READ);
        }
        if ((property_permission_types & AuthQuery::PropertyPermissionType::WRITE) !=
            AuthQuery::PropertyPermissionType::NONE) {
          dispatch(auth::PropertyPermissionType::WRITE);
        }

        return std::vector<std::vector<TypedValue>>();
      };
#else
      callback.fn = [] { return std::vector<std::vector<TypedValue>>(); };
#endif
      return callback;
    default:
      break;
  }
}  // namespace

Callback HandleReplicationQuery(ReplicationQuery *repl_query, const Parameters &parameters,
                                ReplicationQueryHandler &replication_query_handler,
                                const query::InterpreterConfig &config, std::vector<Notification> *notifications
#ifdef MG_ENTERPRISE
                                ,
                                coordination::CoordinatorState *coordinator_state
#endif
) {
  // TODO: MemoryResource for EvaluationContext, it should probably be passed as
  // the argument to Callback.
  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
  auto const is_managed_by_coordinator = [&]() {
#ifdef MG_ENTERPRISE
    return coordinator_state && coordinator_state->IsDataInstance();
#else
    return false;
#endif
  }();  // iile
  Callback callback;
  switch (repl_query->action_) {
    case ReplicationQuery::Action::SET_REPLICATION_ROLE: {
#ifdef MG_ENTERPRISE
      if (is_managed_by_coordinator) {
        throw QueryRuntimeException("Can't set role manually on instance with coordinator server port.");
      }
#endif

      auto port = EvaluateOptionalExpression(repl_query->port_, evaluator);
      std::optional<int64_t> maybe_port;
      if (port.IsInt()) {
        maybe_port = port.ValueInt();
      }
      if (maybe_port == 7687 && repl_query->role_ == ReplicationQuery::ReplicationRole::REPLICA) {
        notifications->emplace_back(SeverityLevel::WARNING,
                                    NotificationCode::REPLICA_PORT_WARNING,
                                    "Be careful the replication port must be different from the memgraph port!");
      }
      callback.fn =
          [handler = ReplQueryHandler{replication_query_handler}, role = repl_query->role_, maybe_port]() mutable {
            handler.SetReplicationRole(role, maybe_port);
            return std::vector<std::vector<TypedValue>>();
          };
      notifications->emplace_back(
          SeverityLevel::INFO,
          NotificationCode::SET_REPLICA,
          fmt::format("Replica role set to {}.",
                      repl_query->role_ == ReplicationQuery::ReplicationRole::MAIN ? "MAIN" : "REPLICA"));
      return callback;
    }
    case ReplicationQuery::Action::REGISTER_REPLICA: {
#ifdef MG_ENTERPRISE
      if (is_managed_by_coordinator) {
        throw QueryRuntimeException("Can't register replica manually on instance with coordinator server port.");
      }
#endif
      const auto &name = repl_query->instance_name_;
      const auto &sync_mode = repl_query->sync_mode_;
      auto socket_address = repl_query->socket_address_->Accept(evaluator);
      const auto replica_check_frequency = config.replication_replica_check_frequency;

      callback.fn = [handler = ReplQueryHandler{replication_query_handler},
                     name,
                     socket_address,
                     sync_mode,
                     replica_check_frequency]() mutable {
        handler.RegisterReplica(name, std::string(socket_address.ValueString()), sync_mode, replica_check_frequency);
        return std::vector<std::vector<TypedValue>>();
      };
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::REGISTER_REPLICA,
                                  fmt::format("Replica {} is registered.", repl_query->instance_name_));
      return callback;
    }

    case ReplicationQuery::Action::DROP_REPLICA: {
#ifdef MG_ENTERPRISE
      if (is_managed_by_coordinator) {
        throw QueryRuntimeException("Can't drop replica manually on instance with coordinator server port.");
      }
#endif
      const auto &name = repl_query->instance_name_;
      callback.fn = [handler = ReplQueryHandler{replication_query_handler}, name]() mutable {
        handler.DropReplica(name);
        return std::vector<std::vector<TypedValue>>();
      };
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::DROP_REPLICA,
                                  fmt::format("Replica {} is dropped.", repl_query->instance_name_));
      return callback;
    }
  }
}

Callback HandleReplicationInfoQuery(ReplicationInfoQuery *repl_query,
                                    ReplicationQueryHandler &replication_query_handler) {
  Callback callback;
  switch (repl_query->action_) {
    case ReplicationInfoQuery::Action::SHOW_REPLICATION_ROLE: {
      callback.header = {"replication role", "writeable"};
      callback.fn = [handler = ReplQueryHandler{replication_query_handler}] {
        const auto mode = handler.ShowReplicationRole();
        switch (mode) {
          case ReplicationQuery::ReplicationRole::MAIN: {
            return std::vector<std::vector<TypedValue>>{{TypedValue("main"), TypedValue(handler.IsMainWriteable())}};
          }
          case ReplicationQuery::ReplicationRole::REPLICA: {
            return std::vector<std::vector<TypedValue>>{{TypedValue("replica"), TypedValue(false)}};
          }
        }
      };
      return callback;
    }
    case ReplicationInfoQuery::Action::SHOW_REPLICAS: {
      bool full_info = false;
#ifdef MG_ENTERPRISE
      full_info = true;
#endif

      callback.header = {"name", "socket_address", "sync_mode", "system_info", "data_info"};

      callback.fn =
          [handler = ReplQueryHandler{replication_query_handler}, replica_nfields = callback.header.size(), full_info] {
            auto const sync_mode_to_tv = [](replication_coordination_glue::ReplicationMode sync_mode) {
              return TypedValue{replication_coordination_glue::ReplicationModeName(sync_mode)};
            };

            auto const replica_sys_state_to_tv = [](replication::ReplicationClient::State state) {
              using namespace std::string_view_literals;
              switch (state) {
                using enum memgraph::replication::ReplicationClient::State;
                case BEHIND:
                  return TypedValue{"invalid"sv};
                case READY:
                  return TypedValue{"ready"sv};
                case RECOVERY:
                  return TypedValue{"recovery"sv};
              }
            };

            auto const sys_info_to_tv = [&](ReplicaSystemInfoState orig) {
              auto info = std::map<std::string, TypedValue>{};
              info.emplace("ts", TypedValue{static_cast<int64_t>(orig.ts_)});
              // TODO: behind not implemented
              info.emplace("behind", TypedValue{/*orig.behind_*/});
              info.emplace("status", replica_sys_state_to_tv(orig.state_));
              return TypedValue{std::move(info)};
            };

            auto const replica_state_to_tv = [](memgraph::storage::replication::ReplicaState state) {
              return TypedValue{memgraph::storage::replication::ReplicaStatusName(state)};
            };

            auto const info_to_tv = [&](ReplicaInfoState orig) {
              auto info = std::map<std::string, TypedValue>{};
              info.emplace("ts", TypedValue{static_cast<int64_t>(orig.ts_)});
              info.emplace("behind", TypedValue{orig.behind_});
              info.emplace("status", replica_state_to_tv(orig.state_));
              return TypedValue{std::move(info)};
            };

            auto const data_info_to_tv = [&](std::map<std::string, ReplicaInfoState> orig) {
              auto data_info = std::map<std::string, TypedValue>{};
              for (auto &[name, info] : orig) {
                data_info.emplace(name, info_to_tv(info));
              }
              return TypedValue{std::move(data_info)};
            };

            const auto replicas = handler.ShowReplicas();
            auto typed_replicas = std::vector<std::vector<TypedValue>>{};
            typed_replicas.reserve(replicas.size());
            for (const auto &replica : replicas) {
              std::vector<TypedValue> typed_replica;
              typed_replica.reserve(replica_nfields);

              typed_replica.emplace_back(replica.name_);
              typed_replica.emplace_back(replica.socket_address_);
              typed_replica.emplace_back(sync_mode_to_tv(replica.sync_mode_));
              if (full_info) {
                typed_replica.emplace_back(sys_info_to_tv(replica.system_info_));
              } else {
                // Set to NULL
                typed_replica.emplace_back();
              }
              typed_replica.emplace_back(data_info_to_tv(replica.data_info_));

              typed_replicas.emplace_back(std::move(typed_replica));
            }
            return typed_replicas;
          };
      return callback;
    }
  }
}

#ifdef MG_ENTERPRISE

int32_t EvaluateCoordinatorId(ExpressionVisitor<TypedValue> &eval, Expression *coordinator_id) {
  const auto value = *EvaluateUint(eval, coordinator_id, "Coordinator id");
  if (value > std::numeric_limits<int32_t>::max()) {
    throw QueryRuntimeException("Coordinator id must fit into 32 bits.");
  }
  return static_cast<int32_t>(value);
}

// SHOW REPLICATION LAG returns no rows whenever the leader has no data. Each reason gets its own message so the user
// isn't told to retry a query that would keep failing for the same reason.
constexpr std::string_view ReplicationLagUnavailableMessage(coordination::ReplicationLagStatus const status) {
  switch (status) {
    case coordination::ReplicationLagStatus::LEADER_NOT_READY:
      return "The leader coordinator hasn't finished taking over the cluster, so the replication lag is unknown. "
             "Please retry the query.";
    case coordination::ReplicationLagStatus::NO_CURRENT_MAIN:
      return "No instance is currently main, so there is no replication lag to report.";
    case coordination::ReplicationLagStatus::MAIN_UNRESPONSIVE:
      return "The current main didn't respond, so the replication lag is unknown. Check whether the main is up.";
    case coordination::ReplicationLagStatus::MAIN_IS_REPLICA:
      return "The instance the leader considers main reports that it is a replica, so the replication lag is unknown. "
             "Please retry the query once the cluster state is reconciled.";
    case coordination::ReplicationLagStatus::SUCCESS:
    case coordination::ReplicationLagStatus::N:
      break;
  }
  return "The replication lag is unknown.";
}

Callback HandleCoordinatorQuery(CoordinatorQuery *coordinator_query, const Parameters &parameters,
                                coordination::CoordinatorState *coordinator_state,
                                std::vector<Notification> *notifications) {
  if (!license::global_license_checker.IsEnterpriseValidFast()) {
    throw QueryRuntimeException(
        license::LicenseCheckErrorToString(license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "high availability"));
  }

  Callback callback;
  switch (coordinator_query->action_) {
    case CoordinatorQuery::Action::REMOVE_COORDINATOR_INSTANCE: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can remove coordinator instance!");
      }

      // TODO: MemoryResource for EvaluationContext, it should probably be passed as
      // the argument to Callback.
      EvaluationContext const evaluation_context{.timestamp = QueryTimestamp(), .parameters = parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

      const auto coord_server_id = EvaluateCoordinatorId(evaluator, coordinator_query->coordinator_id_);

      callback.fn = [handler = CoordQueryHandler{*coordinator_state}, coord_server_id]() mutable {
        handler.RemoveCoordinatorInstance(coord_server_id);
        return std::vector<std::vector<TypedValue>>();
      };

      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::REMOVE_COORDINATOR_INSTANCE,
                                  fmt::format("Coordinator {} has been removed.", coord_server_id));
      return callback;
    }

    case CoordinatorQuery::Action::ADD_COORDINATOR_INSTANCE: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can add coordinator instance!");
      }

      // TODO: MemoryResource for EvaluationContext, it should probably be passed as
      // the argument to Callback.
      EvaluationContext evaluation_context{.timestamp = QueryTimestamp(), .parameters = parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

      auto config_map = ParseConfigMap(coordinator_query->configs_, evaluator);
      if (!config_map) {
        throw QueryRuntimeException("Failed to parse config map!");
      }

      if (config_map->size() != 3) {
        throw QueryRuntimeException("Config map must contain exactly 3 entries: {}, {} and  {}!",
                                    kCoordinatorServer,
                                    kBoltServer,
                                    kManagementServer);
      }

      auto const &coordinator_server_it = config_map->find(kCoordinatorServer);
      if (coordinator_server_it == config_map->end()) {
        throw QueryRuntimeException("Config map must contain {} entry!", kCoordinatorServer);
      }

      auto const &bolt_server_it = config_map->find(kBoltServer);
      if (bolt_server_it == config_map->end()) {
        throw QueryRuntimeException("Config map must contain {} entry!", kBoltServer);
      }

      auto const &management_server_it = config_map->find(kManagementServer);
      if (management_server_it == config_map->end()) {
        throw QueryRuntimeException("Config map must contain {} entry!", kManagementServer);
      }

      const auto coord_server_id = EvaluateCoordinatorId(evaluator, coordinator_query->coordinator_id_);

      callback.fn = [handler = CoordQueryHandler{*coordinator_state},
                     coord_server_id,
                     bolt_server = bolt_server_it->second,
                     coordinator_server = coordinator_server_it->second,
                     management_server = management_server_it->second]() mutable {
        handler.AddCoordinatorInstance(coord_server_id, bolt_server, coordinator_server, management_server);
        return std::vector<std::vector<TypedValue>>();
      };

      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::ADD_COORDINATOR_INSTANCE,
                                  fmt::format("Added coordinator with id {} and coordinator server {}.",
                                              coord_server_id,
                                              coordinator_server_it->second));
      return callback;
    }
    case CoordinatorQuery::Action::UPDATE_CONFIG: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can update config!");
      }

      // TODO: MemoryResource for EvaluationContext, it should probably be passed as
      // the argument to Callback.
      EvaluationContext const evaluation_context{.timestamp = QueryTimestamp(), .parameters = parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
      auto config_map = ParseConfigMap(coordinator_query->configs_, evaluator);

      if (!config_map) {
        throw QueryRuntimeException("Failed to parse config map!");
      }

      if (config_map->size() != 1) {
        throw QueryRuntimeException("Config map must contain exactly 1 entry: {}!", kBoltServer);
      }

      auto const &bolt_server_it = config_map->find(kBoltServer);
      if (bolt_server_it == config_map->end()) {
        throw QueryRuntimeException("Config map must contain {} entry!", kBoltServer);
      }

      auto data = std::invoke([coordinator_query, &evaluator]() -> std::variant<int32_t, std::string> {
        if (!coordinator_query->instance_name_.empty()) {
          return coordinator_query->instance_name_;
        }
        return EvaluateCoordinatorId(evaluator, coordinator_query->coordinator_id_);
      });

      callback.fn =
          [handler = CoordQueryHandler{*coordinator_state}, bolt_server = bolt_server_it->second, data]() mutable {
            auto const maybe_bolt_server = io::network::Endpoint::ParseAndCreateSocketOrAddress(bolt_server);
            if (!maybe_bolt_server) {
              throw QueryRuntimeException("Invalid bolt socket address. {}", kSocketErrorExplanation);
            }
            handler.UpdateConfig(data, *maybe_bolt_server);

            return std::vector<std::vector<TypedValue>>();
          };

      auto const notification_str = std::invoke([coordinator_query, &evaluator]() {
        if (!coordinator_query->instance_name_.empty()) {
          return fmt::format("for instance {}", coordinator_query->instance_name_);
        }
        const auto coord_server_id = EvaluateCoordinatorId(evaluator, coordinator_query->coordinator_id_);
        return fmt::format("for coordinator {}", coord_server_id);
      });
      notifications->emplace_back(
          SeverityLevel::INFO,
          NotificationCode::UPDATE_CONFIG,
          fmt::format("Coordinator has updated bolt server to {} {}.", bolt_server_it->second, notification_str));
      return callback;
    }
    case CoordinatorQuery::Action::REGISTER_INSTANCE: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can register coordinator server!");
      }
      // TODO: MemoryResource for EvaluationContext, it should probably be passed as
      // the argument to Callback.
      EvaluationContext evaluation_context{.timestamp = QueryTimestamp(), .parameters = parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
      auto config_map = ParseConfigMap(coordinator_query->configs_, evaluator);

      if (!config_map) {
        throw QueryRuntimeException("Failed to parse config map!");
      }

      if (config_map->size() != 3) {
        throw QueryRuntimeException("Config map must contain exactly 3 entries: {}, {} and {}!",
                                    kBoltServer,
                                    kManagementServer,
                                    kReplicationServer);
      }

      auto const &replication_server_it = config_map->find(kReplicationServer);
      if (replication_server_it == config_map->end()) {
        throw QueryRuntimeException("Config map must contain {} entry!", kReplicationServer);
      }

      auto const &management_server_it = config_map->find(kManagementServer);
      if (management_server_it == config_map->end()) {
        throw QueryRuntimeException("Config map must contain {} entry!", kManagementServer);
      }

      auto const &bolt_server_it = config_map->find(kBoltServer);
      if (bolt_server_it == config_map->end()) {
        throw QueryRuntimeException("Config map must contain {} entry!", kBoltServer);
      }

      callback.fn = [handler = CoordQueryHandler{*coordinator_state},
                     bolt_server = bolt_server_it->second,
                     management_server = management_server_it->second,
                     replication_server = replication_server_it->second,
                     instance_name = coordinator_query->instance_name_,
                     sync_mode = coordinator_query->sync_mode_]() mutable {
        handler.RegisterReplicationInstance(
            bolt_server, management_server, replication_server, instance_name, sync_mode);
        return std::vector<std::vector<TypedValue>>();
      };

      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::REGISTER_REPLICATION_INSTANCE,
                                  fmt::format("Coordinator has registered replication instance on {} for instance {}.",
                                              bolt_server_it->second,
                                              coordinator_query->instance_name_));
      return callback;
    }
    case CoordinatorQuery::Action::UNREGISTER_INSTANCE: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can unregister instance!");
      }
      callback.fn = [handler = CoordQueryHandler{*coordinator_state},
                     instance_name = coordinator_query->instance_name_]() mutable {
        handler.UnregisterInstance(instance_name);
        return std::vector<std::vector<TypedValue>>();
      };
      notifications->emplace_back(
          SeverityLevel::INFO,
          NotificationCode::UNREGISTER_INSTANCE,
          fmt::format("Coordinator has unregistered instance {}.", coordinator_query->instance_name_));

      return callback;
    }
    case CoordinatorQuery::Action::DEMOTE_INSTANCE: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can demote instance!");
      }
      callback.fn = [handler = CoordQueryHandler{*coordinator_state},
                     instance_name = coordinator_query->instance_name_]() mutable {
        handler.DemoteInstanceToReplica(instance_name);
        return std::vector<std::vector<TypedValue>>();
      };
      notifications->emplace_back(
          SeverityLevel::INFO,
          NotificationCode::DEMOTE_INSTANCE_TO_REPLICA,
          fmt::format("Coordinator has demoted instance to replica {}.", coordinator_query->instance_name_));

      return callback;
    }
    case CoordinatorQuery::Action::FORCE_RESET_CLUSTER_STATE: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can force reset cluster!");
      }
      callback.fn = [handler = CoordQueryHandler{*coordinator_state}]() mutable {
        handler.ForceResetClusterState();
        return std::vector<std::vector<TypedValue>>();
      };
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::FORCE_RESET_CLUSTER_STATE,
                                  fmt::format("Coordinator has force reset cluster state."));

      return callback;
    }
    case CoordinatorQuery::Action::SET_INSTANCE_TO_MAIN: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can register coordinator server!");
      }
      // TODO: MemoryResource for EvaluationContext, it should probably be passed as
      // the argument to Callback.
      EvaluationContext evaluation_context{.timestamp = QueryTimestamp(), .parameters = parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

      callback.fn = [handler = CoordQueryHandler{*coordinator_state},
                     instance_name = coordinator_query->instance_name_]() mutable {
        handler.SetReplicationInstanceToMain(instance_name);
        return std::vector<std::vector<TypedValue>>();
      };

      return callback;
    }
    case CoordinatorQuery::Action::SHOW_INSTANCES: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can run SHOW INSTANCES.");
      }

      callback.header = {
          "name", "bolt_server", "coordinator_server", "management_server", "health", "role", "last_succ_resp_ms"};
      callback.fn = [handler = CoordQueryHandler{*coordinator_state}, notifications]() mutable {
        metrics::Metrics().global.show_instances->Increment();
        auto const instances = handler.ShowInstances();
        if (!instances.has_value()) {
          notifications->emplace_back(SeverityLevel::WARNING,
                                      NotificationCode::LEADER_NOT_REACHABLE,
                                      "Couldn't reach the leader coordinator, so the state of the cluster is unknown. "
                                      "Please retry the query.");
          return std::vector<std::vector<TypedValue>>{};
        }

        auto const converter = [](const auto &status) -> std::vector<TypedValue> {
          return {TypedValue{status.instance_name},
                  TypedValue{status.bolt_server},
                  TypedValue{status.coordinator_server},
                  TypedValue{status.management_server},
                  TypedValue{status.health},
                  TypedValue{status.cluster_role},
                  TypedValue{status.last_succ_resp_ms}};
        };

        return utils::fmap(*instances, converter);
      };
      return callback;
    }
    case CoordinatorQuery::Action::SHOW_INSTANCE: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can run SHOW INSTANCE query.");
      }

      callback.header = {"name", "bolt_server", "coordinator_server", "management_server", "role"};
      callback.fn = [handler = CoordQueryHandler{*coordinator_state}]() mutable {
        auto const instance = handler.ShowInstance();
        std::vector<std::vector<TypedValue>> results;
        auto instance_result = std::vector{
            TypedValue{instance.instance_name},
            TypedValue{instance.bolt_server},
            TypedValue{instance.coordinator_server},
            TypedValue{instance.management_server},
            TypedValue{instance.cluster_role},

        };
        results.push_back(std::move(instance_result));
        return results;
      };
      return callback;
    }
    case CoordinatorQuery::Action::YIELD_LEADERSHIP: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can run YIELD LEADERSHIP query.");
      }
      callback.fn = [handler = CoordQueryHandler{*coordinator_state}]() mutable {
        handler.YieldLeadership();
        return std::vector<std::vector<TypedValue>>();
      };
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::YIELD_LEADERSHIP,
                                  fmt::format("The coordinator has tried to yield the current leadership."));

      return callback;
    }
    case CoordinatorQuery::Action::SET_COORDINATOR_SETTING: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can run SET COORDINATOR SETTING query.");
      }
      EvaluationContext evaluation_context{.timestamp = QueryTimestamp(), .parameters = parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
      const auto setting_name = EvaluateOptionalExpression(coordinator_query->setting_name_, evaluator);

      if (!setting_name.IsString()) {
        throw utils::BasicException("Setting name should be a string literal");
      }

      const auto setting_value = EvaluateOptionalExpression(coordinator_query->setting_value_, evaluator);
      if (!setting_value.IsString()) {
        throw utils::BasicException("Setting value should be a string literal");
      }

      callback.fn = [handler = CoordQueryHandler{*coordinator_state},
                     setting_name = std::string{setting_name.ValueString()},
                     setting_value = std::string{setting_value.ValueString()}]() mutable {
        handler.SetCoordinatorSetting(setting_name, setting_value);
        return std::vector<std::vector<TypedValue>>();
      };
      return callback;
    }
    case CoordinatorQuery::Action::SHOW_COORDINATOR_SETTINGS: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can run SHOW COORDINATOR SETTINGS query.");
      }
      callback.header = {"setting_name", "setting_value"};

      callback.fn = [handler = CoordQueryHandler{*coordinator_state}, notifications]() mutable {
        auto const coord_settings = handler.ShowCoordinatorSettings();
        if (!coord_settings.has_value()) {
          notifications->emplace_back(SeverityLevel::WARNING,
                                      NotificationCode::LEADER_NOT_REACHABLE,
                                      "Couldn't reach the leader coordinator, so the coordinator settings are unknown. "
                                      "Please retry the query.");
          return std::vector<std::vector<TypedValue>>{};
        }

        std::vector<std::vector<TypedValue>> results;
        results.reserve(coord_settings->size());

        for (const auto &[k, v] : *coord_settings) {
          spdlog::info("Setting name: {} Setting value: {}", k, v);
          std::vector<TypedValue> setting_info;
          setting_info.reserve(2);

          setting_info.emplace_back(k);
          setting_info.emplace_back(v);
          results.push_back(std::move(setting_info));
        }
        return results;
      };
      return callback;
    }
    case CoordinatorQuery::Action::SHOW_REPLICATION_LAG: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can run SHOW REPLICATION LAG query.");
      }
      callback.header = {"instance_name", "data_info"};
      callback.fn = [handler = CoordQueryHandler{*coordinator_state}, notifications]() mutable {
        auto const lag_result = handler.ShowReplicationLag();
        if (!lag_result.has_value()) {
          notifications->emplace_back(SeverityLevel::WARNING,
                                      NotificationCode::LEADER_NOT_REACHABLE,
                                      "Couldn't reach the leader coordinator, so the replication lag is unknown. "
                                      "Please retry the query.");
          return std::vector<std::vector<TypedValue>>{};
        }
        if (lag_result->status_ != coordination::ReplicationLagStatus::SUCCESS) {
          notifications->emplace_back(SeverityLevel::WARNING,
                                      NotificationCode::REPLICATION_LAG_UNAVAILABLE,
                                      std::string{ReplicationLagUnavailableMessage(lag_result->status_)});
          return std::vector<std::vector<TypedValue>>{};
        }

        std::vector<std::vector<TypedValue>> results;
        results.reserve(lag_result->data_.size());

        auto const db_lag_data_to_tv = [](coordination::ReplicaDBLagData orig) {
          auto info = std::map<std::string, TypedValue>{};
          info.emplace("num_committed_txns", TypedValue{static_cast<int64_t>(orig.num_committed_txns_)});
          info.emplace("num_txns_behind_main", TypedValue{orig.num_txns_behind_main_});
          return TypedValue{std::move(info)};
        };

        auto const instance_info_to_tv =
            [&db_lag_data_to_tv](std::map<std::string, coordination::ReplicaDBLagData> const &instance_info)
            -> std::map<std::string, TypedValue> {
          auto info = std::map<std::string, TypedValue>{};
          for (auto const &[db_name, db_lag_data] : instance_info) {
            info.emplace(db_name, db_lag_data_to_tv(db_lag_data));
          }
          return info;
        };

        for (auto const &[instance_name, data_info] : lag_result->data_) {
          std::vector<TypedValue> instance_out_info;
          instance_out_info.reserve(2);
          instance_out_info.emplace_back(instance_name);
          instance_out_info.emplace_back(instance_info_to_tv(data_info));
          results.push_back(std::move(instance_out_info));
        }
        return results;
      };
      return callback;
    }
    case CoordinatorQuery::Action::SHOW_ROUTING_TABLE: {
      if (!coordinator_state->IsCoordinator()) {
        throw QueryRuntimeException("Only coordinator can run SHOW ROUTING TABLE query.");
      }
      callback.header = {"role", "servers"};
      callback.fn = [handler = CoordQueryHandler{*coordinator_state}]() mutable {
        auto const routing_table = handler.GetRoutingTable(dbms::kDefaultDB);
        auto const converter = [](auto const &entry) -> std::vector<TypedValue> {
          auto const &[servers, role] = entry;
          auto servers_tv = std::vector<TypedValue>{};
          servers_tv.reserve(servers.size());
          std::ranges::transform(
              servers, std::back_inserter(servers_tv), [](auto const &server) { return TypedValue{server}; });
          return {TypedValue{role}, TypedValue{std::move(servers_tv)}};
        };
        return utils::fmap(routing_table, converter);
      };
      return callback;
    }
  }
}
#endif

namespace {
auto VectorIndexConfigFromTypedMap(std::map<std::string, TypedValue, std::less<>> const &transformed_map)
    -> storage::VectorIndexConfigMap {
  if (transformed_map.empty()) {
    throw std::invalid_argument(
        "Vector index config map is empty. Please provide mandatory fields: dimension and capacity.");
  }
  auto metric_kind_it = transformed_map.find(kMetric);
  auto metric_kind = storage::MetricFromName(
      metric_kind_it != transformed_map.end() ? metric_kind_it->second.ValueString() : kDefaultMetric);
  auto dimension = transformed_map.find(kDimension);
  if (dimension == transformed_map.end()) {
    throw std::invalid_argument("Vector index spec must have a 'dimension' field.");
  }
  auto dimension_value = static_cast<std::uint16_t>(dimension->second.ValueInt());

  auto capacity = transformed_map.find(kCapacity);
  if (capacity == transformed_map.end()) {
    throw std::invalid_argument("Vector index spec must have a 'capacity' field.");
  }
  auto capacity_value = static_cast<std::size_t>(capacity->second.ValueInt());

  auto resize_coefficient_it = transformed_map.find(kResizeCoefficient);
  auto resize_coefficient =
      resize_coefficient_it != transformed_map.end() && resize_coefficient_it->second.ValueInt() > 0
          ? static_cast<std::uint16_t>(resize_coefficient_it->second.ValueInt())
          : kDefaultResizeCoefficient;
  auto scalar_kind_it = transformed_map.find(kScalarKind);
  auto scalar_kind = storage::ScalarFromName(
      scalar_kind_it != transformed_map.end() ? scalar_kind_it->second.ValueString() : storage::kDefaultScalarKind);
  return storage::VectorIndexConfigMap{.metric = metric_kind,
                                       .dimension = dimension_value,
                                       .capacity = capacity_value,
                                       .resize_coefficient = resize_coefficient,
                                       .scalar_kind = scalar_kind};
}
}  // namespace

auto ParseVectorIndexConfigMap(std::unordered_map<query::Expression *, query::Expression *> const &config_map,
                               ExpressionVisitor<TypedValue> &evaluator) -> storage::VectorIndexConfigMap {
  if (config_map.empty()) {
    throw std::invalid_argument(
        "Vector index config map is empty. Please provide mandatory fields: dimension and capacity.");
  }
  auto transformed_map = rv::all(config_map) | rv::transform([&evaluator](const auto &pair) {
                           auto key_expr = pair.first->Accept(evaluator);
                           auto value_expr = pair.second->Accept(evaluator);
                           return std::pair{key_expr.ValueString(), value_expr};
                         }) |
                         ranges::to<std::map<std::string, query::TypedValue, std::less<>>>;
  return VectorIndexConfigFromTypedMap(transformed_map);
}

stream::CommonStreamInfo GetCommonStreamInfo(StreamQuery *stream_query, ExpressionVisitor<TypedValue> &evaluator) {
  return {
      .batch_interval = GetOptionalValue<std::chrono::milliseconds>(stream_query->batch_interval_, evaluator)
                            .value_or(stream::kDefaultBatchInterval),
      .batch_size = GetOptionalValue<int64_t>(stream_query->batch_size_, evaluator).value_or(stream::kDefaultBatchSize),
      .transformation_name = stream_query->transform_name_};
}

std::vector<std::string> EvaluateTopicNames(ExpressionVisitor<TypedValue> &evaluator,
                                            std::variant<Expression *, std::vector<std::string>> topic_variant) {
  return std::visit(utils::Overloaded{[&](Expression *expression) {
                                        auto topic_names = expression->Accept(evaluator);
                                        MG_ASSERT(topic_names.IsString());
                                        return utils::Split(topic_names.ValueString(), ",");
                                      },
                                      [&](std::vector<std::string> topic_names) { return topic_names; }},
                    std::move(topic_variant));
}

Callback::CallbackFunction GetKafkaCreateCallback(StreamQuery *stream_query, ExpressionVisitor<TypedValue> &evaluator,
                                                  memgraph::dbms::DatabaseAccess db_acc,
                                                  InterpreterContext *interpreter_context,
                                                  std::shared_ptr<QueryUserOrRole> user_or_role) {
  static constexpr std::string_view kDefaultConsumerGroup = "mg_consumer";
  std::string consumer_group{stream_query->consumer_group_.empty() ? kDefaultConsumerGroup
                                                                   : stream_query->consumer_group_};

  auto bootstrap = GetOptionalStringValue(stream_query->bootstrap_servers_, evaluator);
  if (bootstrap && bootstrap->empty()) {
    throw SemanticException("Bootstrap servers must not be an empty string!");
  }
  auto common_stream_info = GetCommonStreamInfo(stream_query, evaluator);

  const auto get_config_map = [&evaluator](std::unordered_map<Expression *, Expression *> map,
                                           std::string_view map_name) -> std::unordered_map<std::string, std::string> {
    std::unordered_map<std::string, std::string> config_map;
    for (const auto [key_expr, value_expr] : map) {
      const auto key = key_expr->Accept(evaluator);
      const auto value = value_expr->Accept(evaluator);
      if (!key.IsString() || !value.IsString()) {
        throw SemanticException("{} must contain only string keys and values!", map_name);
      }
      config_map.emplace(key.ValueString(), value.ValueString());
    }
    return config_map;
  };

  db_acc->metric_handles()->streams_created.Increment();

  // Make a copy of the user and pass it to the subsystem
  auto owner = interpreter_context->auth_checker->GenQueryUser(user_or_role->username(), user_or_role->rolenames());

  return [db_acc = std::move(db_acc),
          interpreter_context,
          stream_name = stream_query->stream_name_,
          topic_names = EvaluateTopicNames(evaluator, stream_query->topic_names_),
          consumer_group = std::move(consumer_group),
          common_stream_info = std::move(common_stream_info),
          bootstrap_servers = std::move(bootstrap),
          owner = std::move(owner),
          configs = get_config_map(stream_query->configs_, "Configs"),
          credentials = get_config_map(stream_query->credentials_, "Credentials"),
          default_server = interpreter_context->config.default_kafka_bootstrap_servers]() mutable {
    std::string bootstrap = bootstrap_servers ? std::move(*bootstrap_servers) : std::move(default_server);

    db_acc->streams()->Create<query::stream::KafkaStream>(stream_name,
                                                          {.common_info = std::move(common_stream_info),
                                                           .topics = std::move(topic_names),
                                                           .consumer_group = std::move(consumer_group),
                                                           .bootstrap_servers = std::move(bootstrap),
                                                           .configs = std::move(configs),
                                                           .credentials = std::move(credentials)},
                                                          std::move(owner),
                                                          db_acc,
                                                          interpreter_context);

    return std::vector<std::vector<TypedValue>>{};
  };
}

Callback::CallbackFunction GetPulsarCreateCallback(StreamQuery *stream_query, ExpressionVisitor<TypedValue> &evaluator,
                                                   memgraph::dbms::DatabaseAccess db,
                                                   InterpreterContext *interpreter_context,
                                                   std::shared_ptr<QueryUserOrRole> user_or_role) {
  auto service_url = GetOptionalStringValue(stream_query->service_url_, evaluator);
  if (service_url && service_url->empty()) {
    throw SemanticException("Service URL must not be an empty string!");
  }
  auto common_stream_info = GetCommonStreamInfo(stream_query, evaluator);
  db->metric_handles()->streams_created.Increment();

  // Make a copy of the user and pass it to the subsystem
  auto owner = interpreter_context->auth_checker->GenQueryUser(user_or_role->username(), user_or_role->rolenames());

  return [db = std::move(db),
          interpreter_context,
          stream_name = stream_query->stream_name_,
          topic_names = EvaluateTopicNames(evaluator, stream_query->topic_names_),
          common_stream_info = std::move(common_stream_info),
          service_url = std::move(service_url),
          owner = std::move(owner),
          default_service = interpreter_context->config.default_pulsar_service_url]() mutable {
    std::string url = service_url ? std::move(*service_url) : std::move(default_service);
    db->streams()->Create<query::stream::PulsarStream>(
        stream_name,
        {.common_info = std::move(common_stream_info), .topics = std::move(topic_names), .service_url = std::move(url)},
        std::move(owner),
        db,
        interpreter_context);

    return std::vector<std::vector<TypedValue>>{};
  };
}

Callback HandleStreamQuery(StreamQuery *stream_query, const Parameters &parameters,
                           memgraph::dbms::DatabaseAccess &db_acc, InterpreterContext *interpreter_context,
                           std::shared_ptr<QueryUserOrRole> user_or_role, std::vector<Notification> *notifications) {
  // TODO: MemoryResource for EvaluationContext, it should probably be passed as
  // the argument to Callback.
  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parameters;
  PrimitiveLiteralExpressionEvaluator evaluator{evaluation_context};

  Callback callback;
  switch (stream_query->action_) {
    case StreamQuery::Action::CREATE_STREAM: {
      // A stream runs as its owner, which is persisted by name; the internal system user has none to persist.
      if (user_or_role && user_or_role->IsInternalSystemUser()) {
        throw QueryRuntimeException("The internal system user can't own a stream. Create it as a named user.");
      }
      switch (stream_query->type_) {
        case StreamQuery::Type::KAFKA:
          callback.fn =
              GetKafkaCreateCallback(stream_query, evaluator, db_acc, interpreter_context, std::move(user_or_role));
          break;
        case StreamQuery::Type::PULSAR:
          callback.fn =
              GetPulsarCreateCallback(stream_query, evaluator, db_acc, interpreter_context, std::move(user_or_role));
          break;
      }
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::CREATE_STREAM,
                                  fmt::format("Created stream {}.", stream_query->stream_name_));
      return callback;
    }
    case StreamQuery::Action::START_STREAM: {
      const auto batch_limit = GetOptionalValue<int64_t>(stream_query->batch_limit_, evaluator);
      const auto timeout = GetOptionalValue<std::chrono::milliseconds>(stream_query->timeout_, evaluator);

      if (batch_limit) {
        if (batch_limit.value() < 0) {
          throw utils::BasicException("Parameter BATCH_LIMIT cannot hold negative value");
        }

        callback.fn =
            [db_acc, streams = db_acc->streams(), stream_name = stream_query->stream_name_, batch_limit, timeout]() {
              if (db_acc.is_marked_for_deletion()) {
                throw QueryException("Can not start stream while database is being dropped.");
              }
              streams->StartWithLimit(stream_name, static_cast<uint64_t>(batch_limit.value()), timeout);
              return std::vector<std::vector<TypedValue>>{};
            };
      } else {
        callback.fn = [db_acc, streams = db_acc->streams(), stream_name = stream_query->stream_name_]() {
          if (db_acc.is_marked_for_deletion()) {
            throw QueryException("Can not start stream while database is being dropped.");
          }
          streams->Start(stream_name);
          return std::vector<std::vector<TypedValue>>{};
        };
        notifications->emplace_back(SeverityLevel::INFO,
                                    NotificationCode::START_STREAM,
                                    fmt::format("Started stream {}.", stream_query->stream_name_));
      }
      return callback;
    }
    case StreamQuery::Action::START_ALL_STREAMS: {
      callback.fn = [streams = db_acc->streams()]() {
        streams->StartAll();
        return std::vector<std::vector<TypedValue>>{};
      };
      notifications->emplace_back(SeverityLevel::INFO, NotificationCode::START_ALL_STREAMS, "Started all streams.");
      return callback;
    }
    case StreamQuery::Action::STOP_STREAM: {
      callback.fn = [streams = db_acc->streams(), stream_name = stream_query->stream_name_]() {
        streams->Stop(stream_name);
        return std::vector<std::vector<TypedValue>>{};
      };
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::STOP_STREAM,
                                  fmt::format("Stopped stream {}.", stream_query->stream_name_));
      return callback;
    }
    case StreamQuery::Action::STOP_ALL_STREAMS: {
      callback.fn = [streams = db_acc->streams()]() {
        streams->StopAll();
        return std::vector<std::vector<TypedValue>>{};
      };
      notifications->emplace_back(SeverityLevel::INFO, NotificationCode::STOP_ALL_STREAMS, "Stopped all streams.");
      return callback;
    }
    case StreamQuery::Action::DROP_STREAM: {
      callback.fn = [streams = db_acc->streams(), stream_name = stream_query->stream_name_]() {
        streams->Drop(stream_name);
        return std::vector<std::vector<TypedValue>>{};
      };
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::DROP_STREAM,
                                  fmt::format("Dropped stream {}.", stream_query->stream_name_));
      return callback;
    }
    case StreamQuery::Action::SHOW_STREAMS: {
      callback.header = {"name", "type", "batch_interval", "batch_size", "transformation_name", "owner", "is running"};
      callback.fn = [streams = db_acc->streams()]() {
        auto streams_status = streams->GetStreamInfo();
        std::vector<std::vector<TypedValue>> results;
        results.reserve(streams_status.size());
        auto stream_info_as_typed_stream_info_emplace_in = [](auto &typed_status, const auto &stream_info) {
          typed_status.emplace_back(stream_info.batch_interval.count());
          typed_status.emplace_back(stream_info.batch_size);
          typed_status.emplace_back(stream_info.transformation_name);
        };

        for (const auto &status : streams_status) {
          std::vector<TypedValue> typed_status;
          typed_status.reserve(7);
          typed_status.emplace_back(status.name);
          typed_status.emplace_back(StreamSourceTypeToString(status.type));
          stream_info_as_typed_stream_info_emplace_in(typed_status, status.info);
          if (status.owner.has_value()) {
            typed_status.emplace_back(*status.owner);
          } else {
            typed_status.emplace_back();
          }
          typed_status.emplace_back(status.is_running);
          results.push_back(std::move(typed_status));
        }

        return results;
      };
      return callback;
    }
    case StreamQuery::Action::CHECK_STREAM: {
      callback.header = {"queries", "raw messages"};

      const auto batch_limit = GetOptionalValue<int64_t>(stream_query->batch_limit_, evaluator);
      if (batch_limit.has_value() && batch_limit.value() < 0) {
        throw utils::BasicException("Parameter BATCH_LIMIT cannot hold negative value");
      }

      callback.fn = [db_acc,
                     stream_name = stream_query->stream_name_,
                     timeout = GetOptionalValue<std::chrono::milliseconds>(stream_query->timeout_, evaluator),
                     batch_limit]() mutable {
        // TODO Is this safe
        return db_acc->streams()->Check(stream_name, db_acc, timeout, batch_limit);
      };
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::CHECK_STREAM,
                                  fmt::format("Checked stream {}.", stream_query->stream_name_));
      return callback;
    }
  }
}

Callback HandleConfigQuery() {
  Callback callback;
  callback.header = {"name", "default_value", "current_value", "description"};

  callback.fn = [] {
    std::vector<GFLAGS_NAMESPACE::CommandLineFlagInfo> flags;
    GetAllFlags(&flags);

    std::vector<std::vector<TypedValue>> results;

    for (const auto &flag : flags) {
      if (flag.hidden ||
          // These flags are not defined with gflags macros but are specified in config/flags.yaml
          flag.name == "help" || flag.name == "help_xml" || flag.name == "version") {
        continue;
      }

      std::vector<TypedValue> current_fields;
      current_fields.emplace_back(flag.name);
      current_fields.emplace_back(flag.default_value);
      current_fields.emplace_back(flag.current_value);
      current_fields.emplace_back(flag.description);

      results.emplace_back(std::move(current_fields));
    }

    return results;
  };
  return callback;
}

Callback HandleQueryCallableMappingsQuery() {
  Callback callback;
  callback.header = {"alias_name", "source_name", "type"};

  callback.fn = [] {
    const auto &mapping = procedure::gCallableAliasMapper.GetMapping();

    std::vector<std::vector<TypedValue>> results;
    results.reserve(mapping.size());

    for (const auto &[alias, source] : mapping) {
      const std::string_view type = [&]() -> std::string_view {
        if (procedure::FindProcedure(procedure::gModuleRegistry, source)) return "procedure";
        if (procedure::FindFunction(procedure::gModuleRegistry, source)) return "function";
        return "unknown";
      }();

      std::vector<TypedValue> row;
      row.emplace_back(alias);
      row.emplace_back(source);
      row.emplace_back(type);
      results.emplace_back(std::move(row));
    }

    return results;
  };
  return callback;
}

Callback HandleSettingQuery(SettingQuery *setting_query, const Parameters &parameters,
                            InterpreterContext *interpreter_context) {
  // TODO: MemoryResource for EvaluationContext, it should probably be passed as
  // the argument to Callback.
  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

  Callback callback;
  switch (setting_query->action_) {
    case SettingQuery::Action::SET_SETTING: {
      const auto setting_name = EvaluateOptionalExpression(setting_query->setting_name_, evaluator);
      if (!setting_name.IsString()) {
        throw utils::BasicException("Setting name should be a string literal");
      }

      const auto setting_value = EvaluateOptionalExpression(setting_query->setting_value_, evaluator);
      if (!setting_value.IsString()) {
        throw utils::BasicException("Setting value should be a string literal");
      }

      callback.fn = [setting_name = std::string{setting_name.ValueString()},
                     setting_value = std::string{setting_value.ValueString()},
                     settings = interpreter_context->settings]() mutable {
        if (!settings) {
          throw QueryRuntimeException("Settings are not available");
        }
        if (!settings->SetValue(setting_name, setting_value)) {
          throw utils::BasicException("Unknown setting name '{}'", setting_name);
        }
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    }
    case SettingQuery::Action::SHOW_SETTING: {
      const auto setting_name = EvaluateOptionalExpression(setting_query->setting_name_, evaluator);
      if (!setting_name.IsString()) {
        throw utils::BasicException("Setting name should be a string literal");
      }

      callback.header = {"setting_value"};
      callback.fn = [setting_name = std::string{setting_name.ValueString()}, settings = interpreter_context->settings] {
        if (!settings) {
          throw QueryRuntimeException("Settings are not available");
        }
        auto maybe_value = settings->GetValue(setting_name);
        if (!maybe_value) {
          throw utils::BasicException("Unknown setting name '{}'", setting_name);
        }
        std::vector<std::vector<TypedValue>> results;
        results.reserve(1);

        std::vector<TypedValue> setting_value;
        setting_value.reserve(1);

        setting_value.emplace_back(*maybe_value);
        results.push_back(std::move(setting_value));
        return results;
      };
      return callback;
    }
    case SettingQuery::Action::SHOW_ALL_SETTINGS: {
      callback.header = {"setting_name", "setting_value"};
      callback.fn = [settings = interpreter_context->settings] {
        if (!settings) {
          throw QueryRuntimeException("Settings are not available");
        }
        auto all_settings = settings->AllSettings();
        std::vector<std::vector<TypedValue>> results;
        results.reserve(all_settings.size());

        for (const auto &[k, v] : all_settings) {
          std::vector<TypedValue> setting_info;
          setting_info.reserve(2);

          setting_info.emplace_back(k);
          setting_info.emplace_back(v);
          results.push_back(std::move(setting_info));
        }

        return results;
      };
      return callback;
    }
  }
}

#ifdef MG_ENTERPRISE
namespace {
// Whether a tenant without a valid license accepts the query before it is planned: one that leaves the tenant's data
// and durable state alone, reads them, or copies them out. Each accepted kind is named, so a new kind of query is
// refused until it is added. A Cypher, PROFILE or EXPLAIN query is accepted here and refused after planning if the
// planner types it as a write.
bool AllowedOnUnlicensedTenant(Query *query) {
  if (auto const *parameter_query = utils::Downcast<ParameterQuery>(query)) {
    switch (parameter_query->action_) {
      case ParameterQuery::Action::SHOW_PARAMETERS:
        return true;
      case ParameterQuery::Action::SET_PARAMETER:
      case ParameterQuery::Action::UNSET_PARAMETER:
        return parameter_query->is_global_scope_;
      case ParameterQuery::Action::DELETE_ALL_PARAMETERS:
        break;
    }
    return false;
  }
  if (auto const *isolation_level_query = utils::Downcast<IsolationLevelQuery>(query)) {
    return isolation_level_query->isolation_level_scope_ != IsolationLevelQuery::IsolationLevelScope::GLOBAL;
  }
  if (auto const *trigger_query = utils::Downcast<TriggerQuery>(query)) {
    return trigger_query->action_ == TriggerQuery::Action::SHOW_TRIGGERS;
  }
  if (auto const *stream_query = utils::Downcast<StreamQuery>(query)) {
    return stream_query->action_ == StreamQuery::Action::SHOW_STREAMS;
  }
  if (auto const *description_query = utils::Downcast<DescriptionQuery>(query)) {
    return description_query->action_ == DescriptionQuery::Action::SHOW_ALL;
  }
  return utils::Downcast<CypherQuery>(query) || utils::Downcast<ProfileQuery>(query) ||
         utils::Downcast<ExplainQuery>(query) || utils::Downcast<DatabaseInfoQuery>(query) ||
         utils::Downcast<ShowEnumsQuery>(query) || utils::Downcast<ShowSnapshotsQuery>(query) ||
         utils::Downcast<ShowNextSnapshotQuery>(query) || utils::Downcast<CreateSnapshotQuery>(query) ||
         utils::Downcast<DumpQuery>(query) || utils::Downcast<ShowSchemaInfoQuery>(query) ||
         utils::Downcast<CoordinatorQuery>(query) || utils::Downcast<FreeMemoryQuery>(query) ||
         utils::Downcast<LockPathQuery>(query) || utils::Downcast<MultiDatabaseQuery>(query) ||
         utils::Downcast<ReloadSSLQuery>(query) || utils::Downcast<ReplicationInfoQuery>(query) ||
         utils::Downcast<ReplicationQuery>(query) || utils::Downcast<SessionQuery>(query) ||
         utils::Downcast<SessionSettingQuery>(query) || utils::Downcast<SessionTraceQuery>(query) ||
         utils::Downcast<SettingQuery>(query) || utils::Downcast<ShowConfigQuery>(query) ||
         utils::Downcast<ShowDatabaseQuery>(query) || utils::Downcast<ShowDatabasesQuery>(query) ||
         utils::Downcast<ShowMemoryInfoQuery>(query) || utils::Downcast<ShowQueryCallableMappingsQuery>(query) ||
         utils::Downcast<SystemInfoQuery>(query) || utils::Downcast<TransactionQueueQuery>(query) ||
         utils::Downcast<UseDatabaseQuery>(query) || utils::Downcast<VersionQuery>(query) ||
         utils::Downcast<AuthQuery>(query) || utils::Downcast<UserProfileQuery>(query) ||
         utils::Downcast<TenantProfileQuery>(query);
}

// Whether an unlicensed instance in FIPS mode accepts the query: SHOW LICENSE INFO, so a client can tell why it is
// refused, SHOW DATABASE SETTINGS, and setting one of the two settings that license it, so that a license delivered
// over Bolt can still reach it and a client can read before it writes.
bool AllowedUnlicensedInFipsMode(ParsedQuery const &parsed_query) {
  if (auto const *info_query = utils::Downcast<SystemInfoQuery>(parsed_query.query)) {
    return info_query->info_type_ == SystemInfoQuery::InfoType::LICENSE;
  }
  auto *setting_query = utils::Downcast<SettingQuery>(parsed_query.query);
  if (!setting_query) {
    return false;
  }
  if (setting_query->action_ == SettingQuery::Action::SHOW_ALL_SETTINGS) {
    return true;
  }
  if (setting_query->action_ != SettingQuery::Action::SET_SETTING) {
    return false;
  }
  EvaluationContext evaluation_context;
  evaluation_context.parameters = parsed_query.parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
  auto const setting_name = EvaluateOptionalExpression(setting_query->setting_name_, evaluator);
  if (!setting_name.IsString()) {
    return false;
  }
  auto const name = std::string{setting_name.ValueString()};
  return name == license::kEnterpriseLicenseSettingKey || name == license::kOrganizationNameSettingKey;
}

bool UnlicensedInFipsMode() { return utils::FipsEnabled() && !license::global_license_checker.IsEnterpriseValidFast(); }

[[noreturn]] void ThrowUnlicensedInFipsMode() {
  throw QueryRuntimeException(
      "FIPS mode requires a valid enterprise license. Until one is set, only SHOW LICENSE INFO, SHOW DATABASE "
      "SETTINGS, SET DATABASE SETTING '{}' and SET DATABASE SETTING '{}' are accepted.",
      license::kOrganizationNameSettingKey,
      license::kEnterpriseLicenseSettingKey);
}
}  // namespace
#endif

Callback HandleParameterQuery(ParameterQuery *parameter_query, const Parameters &query_parameters,
                              InterpreterContext *interpreter_context, Interpreter *interpreter) {
  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = query_parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
  const auto scope = std::invoke([&]() -> std::string {
    if (parameter_query->is_global_scope_) return std::string{parameters::kGlobalScope};
    if (!interpreter->current_db_.db_acc_) {
      throw QueryRuntimeException("No current database for parameter scope.");
    }
    return std::string{interpreter->current_db_.db_acc_->get()->uuid()};
  });
  Callback callback;
  switch (parameter_query->action_) {
    case ParameterQuery::Action::SET_PARAMETER: {
      const TypedValue parameter_value = std::visit(
          [&evaluator, &evaluation_context](auto &&arg) -> TypedValue {
            using T = std::decay_t<decltype(arg)>;
            if constexpr (std::is_same_v<T, Expression *>) {
              return EvaluateOptionalExpression(arg, evaluator);
            } else {
              return EvaluateConfigMapToTypedValue(arg, evaluator, evaluation_context.memory);
            }
          },
          parameter_query->parameter_value_);
      nlohmann::json j;
      query::to_json(j, parameter_value);
      auto value_str = j.dump();

      callback.fn = [parameter_name = parameter_query->parameter_name_,
                     value_str,
                     parameters = interpreter_context->parameters,
                     interpreter,
                     scope]() {
        MG_ASSERT(interpreter->system_transaction_, "System transaction is not available");
        auto res = parameters->SetParameter(parameter_name, value_str, scope, interpreter->system_transaction_ptr());
        switch (res) {
          case parameters::SetParameterResult::Success:
            break;
          case parameters::SetParameterResult::StorageError:
            throw QueryRuntimeException("Failed to set parameter '{}' (storage error).", parameter_name);
          default:
            std::unreachable();
        }
        spdlog::info("Set parameter '{}' with value '{}' (scope: {})", parameter_name, value_str, scope);
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    }
    case ParameterQuery::Action::UNSET_PARAMETER: {
      callback.fn = [parameter_name = parameter_query->parameter_name_,
                     parameters = interpreter_context->parameters,
                     interpreter,
                     scope]() {
        MG_ASSERT(interpreter->system_transaction_, "System transaction is not available");
        if (!parameters->UnsetParameter(parameter_name, scope, interpreter->system_transaction_ptr())) {
          throw QueryRuntimeException("Parameter '{}' does not exist", parameter_name);
        }
        spdlog::info("Unset parameter '{}' (scope: {})", parameter_name, scope);
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    }
    case ParameterQuery::Action::SHOW_PARAMETERS: {
      callback.header = {"name", "value", "scope"};
      callback.fn = [parameters = interpreter_context->parameters, interpreter]() {
        std::string db_uuid;
        if (interpreter->current_db_.db_acc_) db_uuid = std::string{interpreter->current_db_.db_acc_->get()->uuid()};
        auto all_params = parameters->GetParameters(db_uuid);
        std::vector<std::vector<TypedValue>> results;
        results.reserve(all_params.size());
        for (const auto &param : all_params) {
          results.emplace_back(std::vector<TypedValue>{
              TypedValue(param.name),
              TypedValue(param.value),
              TypedValue(param.scope_context == parameters::kGlobalScope ? "global" : "database")});
        }
        return results;
      };
      return callback;
    }
    case ParameterQuery::Action::DELETE_ALL_PARAMETERS: {
#ifdef MG_ENTERPRISE
      if (!license::global_license_checker.IsEnterpriseValidFast() && interpreter_context->dbms_handler->Count() > 1) {
        throw QueryException(
            "DELETE ALL PARAMETERS would also delete the parameters of databases that are read-only without a valid "
            "license. Unset parameters one at a time, or check your license status by running SHOW LICENSE INFO.");
      }
#endif
      callback.fn = [parameters = interpreter_context->parameters, interpreter]() {
        MG_ASSERT(interpreter->system_transaction_, "System transaction is not available");
        if (!parameters->DeleteAllParameters(interpreter->system_transaction_ptr())) {
          throw QueryRuntimeException("Failed to delete all parameters");
        }
        spdlog::info("Deleted all parameters");
        return std::vector<std::vector<TypedValue>>{};
      };
      return callback;
    }
  }
}

// Struct for lazy pulling from a vector
struct PullPlanVector {
  explicit PullPlanVector(std::vector<std::vector<TypedValue>> values) : values_(std::move(values)) {}

  // @return true if there are more unstreamed elements in vector,
  // false otherwise.
  bool Pull(AnyStream *stream, std::optional<int> n) {
    int local_counter{0};
    while (global_counter < values_.size() && (!n || local_counter < n)) {
      stream->Result(values_[global_counter]);
      ++global_counter;
      ++local_counter;
    }

    return global_counter == values_.size();
  }

 private:
  int global_counter{0};
  std::vector<std::vector<TypedValue>> values_;
};

struct TxTimeout {
  TxTimeout() = default;

  explicit TxTimeout(std::chrono::duration<double> value) noexcept : value_{std::in_place, value} {
    // validation
    // - negative timeout makes no sense
    // - zero timeout means no timeout
    if (value_ <= std::chrono::milliseconds{0}) value_.reset();
  };

  explicit operator bool() const { return value_.has_value(); }

  /// Must call operator bool() first to know if safe
  auto ValueUnsafe() const -> std::chrono::duration<double> const & { return *value_; }

 private:
  std::optional<std::chrono::duration<double>> value_;
};

struct PullPlan {
  explicit PullPlan(std::shared_ptr<PlanWrapper> plan, const Parameters &parameters, bool is_profile_query,
                    DbAccessor *dba, InterpreterContext *interpreter_context, utils::MemoryResource *execution_memory,
                    utils::QueryMemoryTracker *fallback_memory_tracker, std::shared_ptr<QueryUserOrRole> user_or_role,
                    StoppingContext stopping_context, storage::DatabaseProtectorPtr protector,
                    metrics::DatabaseMetricHandles &metric_handles,
                    FineGrainedAuthChecker const *auth_checker = nullptr,
                    TriggerContextCollector *trigger_context_collector = nullptr,
                    std::optional<size_t> memory_limit = {}, FrameChangeCollector *frame_change_collector_ = nullptr,
                    std::optional<int64_t> hops_limit = {}, utils::PriorityThreadPool *worker_pool = nullptr,
                    memory::ArenaPool *db_arena_pool = nullptr
#ifdef MG_ENTERPRISE
                    ,
                    std::optional<size_t> parallel_execution = std::nullopt,
                    std::shared_ptr<utils::UserResources> user_resource = {}
#endif
  );

  std::optional<plan::ProfilingStatsWithTotalTime> Pull(AnyStream *stream, std::optional<int> n,
                                                        const std::vector<Symbol> &output_symbols,
                                                        std::map<std::string, TypedValue> *summary);

  /// A transaction settles what it charged a user's quota when it commits or aborts. A query that opened
  /// none has neither to reconcile through, so it returns its own charge here, on every way out
  /// including a throw. Without this a session's usage climbs by one query's peak per query, until the
  /// user is refused for memory nothing is holding.
  ~PullPlan() {
#ifdef MG_ENTERPRISE
    if (ctx_.db_accessor == nullptr && user_resource_ && fallback_memory_tracker_ != nullptr) {
      auto const charged = fallback_memory_tracker_->Amount();
      if (charged > 0) user_resource_->DecrementTransactionsMemory(charged);
    }
#endif
  }

  void CommitBatchesWith(
      std::function<std::expected<void, storage::StorageManipulationError>(storage::CommitArgs)> commit_batch) {
    ctx_.commit_batch = std::move(commit_batch);
  }

  PullPlan(const PullPlan &) = delete;
  PullPlan(PullPlan &&) = delete;
  PullPlan &operator=(const PullPlan &) = delete;
  PullPlan &operator=(PullPlan &&) = delete;

 private:
  std::shared_ptr<PlanWrapper> plan_ = nullptr;
  plan::UniqueCursorPtr cursor_ = nullptr;
  Frame frame_;
  ExecutionContext ctx_;
  std::optional<size_t> memory_limit_;
#ifdef MG_ENTERPRISE
  std::shared_ptr<utils::UserResources> user_resource_{};
#endif
  // As it's possible to query execution using multiple pulls
  // we need the keep track of the total execution time across
  // those pulls by accumulating the execution time.
  std::chrono::duration<double> execution_time_{0};

  // To pull the results from a query we call the `Pull` method on
  // the cursor which saves the results in a Frame.
  // Becuase we can't find out if there are some saved results in a frame,
  // and the cursor cannot deduce if the next pull will have a result,
  // we have to keep track of any unsent results from previous `PullPlan::Pull`
  // manually by using this flag.
  bool has_unsent_results_ = false;
  metrics::DatabaseMetricHandles *metric_handles_;
  utils::QueryMemoryTracker *fallback_memory_tracker_;
};

PullPlan::PullPlan(const std::shared_ptr<PlanWrapper> plan, const Parameters &parameters, const bool is_profile_query,
                   DbAccessor *dba, InterpreterContext *interpreter_context, utils::MemoryResource *execution_memory,
                   utils::QueryMemoryTracker *fallback_memory_tracker, std::shared_ptr<QueryUserOrRole> user_or_role,
                   StoppingContext stopping_context, storage::DatabaseProtectorPtr protector,
                   metrics::DatabaseMetricHandles &metric_handles, FineGrainedAuthChecker const *auth_checker,
                   TriggerContextCollector *trigger_context_collector, const std::optional<size_t> memory_limit,
                   FrameChangeCollector *frame_change_collector, const std::optional<int64_t> hops_limit,
                   utils::PriorityThreadPool *worker_pool, memory::ArenaPool *db_arena_pool
#ifdef MG_ENTERPRISE
                   ,
                   std::optional<size_t> parallel_execution, std::shared_ptr<utils::UserResources> user_resource
#endif
                   )
    : plan_(plan),
      cursor_(plan->plan().MakeCursor(execution_memory, metric_handles)),
      frame_(plan->symbol_table().max_position(), execution_memory),
      memory_limit_(memory_limit)
#ifdef MG_ENTERPRISE
      ,
      user_resource_{std::move(user_resource)}
#endif
      ,
      metric_handles_(&metric_handles),
      fallback_memory_tracker_(fallback_memory_tracker) {
  ctx_.profile_execution_time = std::chrono::duration<double>(0.0);
  ctx_.metric_handles = &metric_handles;
  if (hops_limit) {
#ifdef MG_ENTERPRISE
    if (parallel_execution) {
      ctx_.hops_limit = storage::HopsLimit(*hops_limit, utils::SharedQuota::WorkersToBatch(*parallel_execution));
    } else {
      ctx_.hops_limit = storage::HopsLimit(*hops_limit);
    }
#else
    ctx_.hops_limit = storage::HopsLimit(*hops_limit);
#endif
  }
#ifdef MG_ENTERPRISE
  ctx_.parallel_execution = parallel_execution;
#endif
  ctx_.db_accessor = dba;
  ctx_.db_arena_pool = db_arena_pool;
  ctx_.symbol_table = plan->symbol_table();
  ctx_.evaluation_context.timestamp = QueryTimestamp();
  ctx_.evaluation_context.parameters = parameters;
  ctx_.evaluation_context.compact_property_values = EmbeddingsMayStayReferences(plan->rw_type(), dba);
  // Nothing a plan without an accessor can evaluate resolves an id, so there is nothing to resolve.
  if (dba != nullptr) {
    ctx_.evaluation_context.properties = NamesToProperties(plan->ast_storage().properties_, dba);
    ctx_.evaluation_context.labels = NamesToLabels(plan->ast_storage().labels_, dba);
    ctx_.evaluation_context.edgetypes = NamesToEdgeTypes(plan->ast_storage().edge_types_, dba);
  }
  ctx_.evaluation_context.resolved_user_functions = ResolveUserFunctions(plan->ast_storage().user_functions_);
  ctx_.user_or_role = user_or_role;  // Deep copy is not needed here, since it is only used in the current thread
#ifdef MG_ENTERPRISE
  ctx_.auth_checker = auth_checker;
#else
  (void)auth_checker;  // [[maybe_unused]] would be better for this community-only
                       // warning, but the PullPlan constructor argument list
                       // is already too dense to read clearly.
#endif
  ctx_.stopping_context = std::move(stopping_context);
  ctx_.is_profile_query = is_profile_query;
  ctx_.trigger_context_collector = trigger_context_collector;
  ctx_.frame_change_collector = frame_change_collector;
  ctx_.evaluation_context.memory = execution_memory;
  ctx_.protector = std::move(protector);
  ctx_.is_main = interpreter_context->repl_state->ReadLock()->IsMain();
  ctx_.worker_pool = worker_pool;
}

std::optional<plan::ProfilingStatsWithTotalTime> PullPlan::Pull(AnyStream *stream, std::optional<int> n,
                                                                const std::vector<Symbol> &output_symbols,
                                                                std::map<std::string, TypedValue> *summary) {
  // A transaction carries a tracker; without one the query execution's own stands in, so a memory limit
  // and a user's quota are enforced either way.
  auto *memory_tracker =
      ctx_.db_accessor != nullptr ? &ctx_.db_accessor->GetTransactionMemoryTracker() : fallback_memory_tracker_;
  DMG_ASSERT(memory_tracker != nullptr, "A pull without a transaction needs a tracker to stand in for it");

  {  // Thread-local tracking is armed and disarmed together, for the length of this pull only.
    auto stop_tracking = utils::OnScopeExit{[]() {
      // Transaction-level tracking outlives this pull, since a query may be pulled repeatedly; it is
      // stopped in Interpreter::Pull, which also has to handle the pull throwing.
      memgraph::memory::StopTrackingCurrentThread();
#ifdef MG_ENTERPRISE
      memgraph::memory::StopTrackingUserResource();
#endif
    }};

    // Single query memory limit
    memory_tracker->SetQueryLimit(memory_limit_ ? *memory_limit_ : memgraph::memory::UNLIMITED_MEMORY);
    if (memory_limit_) memgraph::memory::StartTrackingCurrentThread(memory_tracker);
#ifdef MG_ENTERPRISE
    // User-specific resource monitoring
    if (user_resource_ &&
        user_resource_->GetTransactionsMemory().second != utils::TransactionsMemoryResource::kUnlimited) {
      memgraph::memory::StartTrackingCurrentThread(memory_tracker);  // Needs the query tracker for accurate tracking
      memgraph::memory::StartTrackingUserResource(user_resource_.get());
    }
#endif

    // Returns true if a result was pulled.
    const auto pull_result = [&]() -> bool { return cursor_->Pull(frame_, ctx_); };

    auto values = std::vector<TypedValue>(output_symbols.size());
    const auto stream_values = [&] {
      for (auto const i : rv::iota(0UL, output_symbols.size())) {
        values[i] = frame_[output_symbols[i]];
      }
      stream->Result(values);
    };

    // Get the execution time of all possible result pulls and streams.
    utils::Timer timer;

    int i = 0;
    if (has_unsent_results_ && !output_symbols.empty()) {
      // stream unsent results from previous pull
      stream_values();
      ++i;
    }

    for (; !n || i < n; ++i) {
      if (!pull_result()) {
        break;
      }

      if (!output_symbols.empty()) {
        stream_values();
      }
    }

    // If we finished because we streamed the requested n results,
    // we try to pull the next result to see if there is more.
    // If there is additional result, we leave the pulled result in the frame
    // and set the flag to true.
    has_unsent_results_ = i == n && pull_result();

    execution_time_ += timer.Elapsed();
  }

  if (has_unsent_results_) {
    return std::nullopt;
  }

  summary->insert_or_assign("plan_execution_time", execution_time_.count());
  summary->insert_or_assign("number_of_hops", ctx_.number_of_hops);

  memgraph::logging::EmitSessionTraceEvent("Query execution time: {}", execution_time_.count());

  metric_handles_->query_execution_latency_seconds.Observe(execution_time_.count());

  // We are finished with pulling all the data, therefore we can send any
  // metadata about the results i.e. notifications and statistics
  const bool is_any_counter_set =
      std::ranges::any_of(ctx_.execution_stats.counters, [](const auto &counter) { return counter > 0; });
  if (is_any_counter_set) {
    std::map<std::string, TypedValue> stats;
    for (size_t i = 0; i < ctx_.execution_stats.counters.size(); ++i) {
      auto key = ExecutionStatsKeyToString(ExecutionStats::Key(i));
      stats.emplace(key, ctx_.execution_stats.counters[i]);
      memgraph::logging::EmitSessionTraceEvent("{}: {}", key, ctx_.execution_stats.counters[i]);
    }
    summary->insert_or_assign("stats", std::move(stats));
  }
  cursor_->Shutdown();
  // NOTE: += because each thread adds its own execution time to the total execution time
  ctx_.profile_execution_time += execution_time_;

  if (!flags::run_time::GetHopsLimitPartialResults() && ctx_.hops_limit.IsLimitReached()) {
    throw QueryException("Query exceeded the maximum number of hops.");
  }

  auto stats_and_total_time = GetStatsWithTotalTime(ctx_);

  if (memgraph::logging::IsSessionTraceEnabled()) {
    memgraph::logging::EmitSessionTraceEvent("Profile plan\n{}", ProfilingStatsToJson(stats_and_total_time).dump());
  }

  return stats_and_total_time;
}

using RWType = plan::ReadWriteTypeChecker::RWType;

bool IsQueryWrite(const query::plan::ReadWriteTypeChecker::RWType query_type) {
  return query_type == RWType::W || query_type == RWType::RW;
}

void AccessorCompliance(PlanWrapper &plan, DbAccessor &dba) {
  const auto rw_type = plan.rw_type();
  if (rw_type == RWType::W || rw_type == RWType::RW) {
    if (dba.type() != storage::StorageAccessType::WRITE) {
      throw QueryRuntimeException("Accessor type {} and query type {} are misaligned!", dba.type(), rw_type);
    }
#ifdef MG_ENTERPRISE
    // Without a valid license branches are read-only; reads and leaving the branch keep working.
    if (dba.branch_context() != nullptr && !license::global_license_checker.IsEnterpriseValidFast()) [[unlikely]] {
      throw QueryRuntimeException(std::string(versioning::GateErrorMessage(versioning::GateError::kNoLicense)));
    }
#endif
  }
}

}  // namespace

Interpreter::Interpreter(InterpreterContext *interpreter_context)
    : cached_fga_(std::make_unique<CachedFineGrainedAuth>()), interpreter_context_(interpreter_context) {
  MG_ASSERT(interpreter_context_, "Interpreter context must not be NULL");
}

Interpreter::Interpreter(InterpreterContext *interpreter_context, memgraph::dbms::DatabaseAccess db)
    : cached_fga_(std::make_unique<CachedFineGrainedAuth>()),
      current_db_{std::move(db)},
      interpreter_context_(interpreter_context) {
  MG_ASSERT(current_db_.db_acc_, "Database accessor needs to be valid");
  MG_ASSERT(interpreter_context_, "Interpreter context must not be NULL");
}

Interpreter::~Interpreter() { Abort(); }

// NOLINTNEXTLINE(readability-make-member-function-const)
void Interpreter::ResetCachedFga() { cached_fga_->Reset(); }

FineGrainedAuthChecker const *Interpreter::GetCachedFga() const { return cached_fga_->get(); }

auto DetermineTxTimeout(std::optional<int64_t> tx_timeout_ms, InterpreterConfig const &config) -> TxTimeout {
  using double_seconds = std::chrono::duration<double>;

  auto const global_tx_timeout = double_seconds{flags::run_time::GetExecutionTimeout()};
  auto const valid_global_tx_timeout = global_tx_timeout > double_seconds{0};

  if (tx_timeout_ms) {
    auto const timeout = std::chrono::duration_cast<double_seconds>(std::chrono::milliseconds{*tx_timeout_ms});
    if (valid_global_tx_timeout) return TxTimeout{std::min(global_tx_timeout, timeout)};
    return TxTimeout{timeout};
  }
  if (valid_global_tx_timeout) {
    return TxTimeout{global_tx_timeout};
  }
  return TxTimeout{};
}

namespace {
auto CreateTimeoutDeadline(QueryExtras const &extras, InterpreterConfig const &config)
    -> std::optional<utils::SteadyTimePoint> {
  if (auto const timeout = DetermineTxTimeout(extras.tx_timeout, config)) {
    // Anchor the deadline on the same cached clock MustAbort() reads, so we don't pay a real
    // steady_clock::now() here. The tick is <=100ms stale, so the timeout may fire up to ~100ms
    // early as well as late -- immaterial for a seconds-scale limit. No overflow/NaN guards: the
    // only value that reaches this is a validated, positive TxTimeout.
    return utils::CoarseSteadyNow() +
           std::chrono::duration_cast<std::chrono::steady_clock::duration>(timeout.ValueUnsafe());
  }
  return std::nullopt;
}
}  // namespace

PreparedQuery Interpreter::PrepareTransactionQuery(Interpreter::TransactionQuery tx_query_enum,
                                                   QueryExtras const &extras) {
  std::function<void()> handler;

  switch (tx_query_enum) {
    case TransactionQuery::BEGIN: {
      // TODO: Evaluate doing move(extras). Currently the extras is very small, but this will be important if it ever
      // becomes large.
      handler = [this, extras = extras] {
#ifdef MG_ENTERPRISE
        // None of the queries an unlicensed FIPS instance accepts can run in an explicit transaction.
        if (UnlicensedInFipsMode()) {
          ThrowUnlicensedInFipsMode();
        }
#endif
        if (in_explicit_transaction_) {
          throw ExplicitTransactionUsageException("Nested transactions are not supported.");
        }
        SetupInterpreterTransaction(extras);
        // Multiple paths can lead to transaction BEGIN, so we need to reset the timer in the handler
        current_timeout_deadline_ = CreateTimeoutDeadline(extras, interpreter_context_->config);
        in_explicit_transaction_ = true;
        expect_rollback_ = false;
        if (!current_db_.db_acc_)
          throw DatabaseContextRequiredException("No current database for transaction defined.");
        // Fail-closed on a broken database: an explicit transaction opens a data accessor and its queries
        // bypass the per-query broken gate (which only runs outside explicit transactions), so reject the
        // BEGIN itself. The tenant must first be recovered via RECOVER SNAPSHOT.
        if ((*current_db_.db_acc_)->storage()->IsBroken()) {
          throw QueryException(kBrokenDatabaseError);
        }
        SetupDatabaseTransaction(true,
                                 extras.is_read ? storage::StorageAccessType::READ : storage::StorageAccessType::WRITE);
      };
    } break;
    case TransactionQuery::COMMIT: {
      handler = [this] {
        if (!in_explicit_transaction_) {
          throw ExplicitTransactionUsageException("No current transaction to commit.");
        }
        if (expect_rollback_) {
          throw ExplicitTransactionUsageException(
              "Transaction can't be committed because there was a previous "
              "error. Please invoke a rollback instead.");
        }

        try {
          Commit();
        } catch (const utils::BasicException &) {
          AbortCommand(nullptr);
          throw;
        }

        expect_rollback_ = false;
        in_explicit_transaction_ = false;
        tx_mode_.reset();
        metadata_ = std::nullopt;
        current_timeout_deadline_.reset();
      };
    } break;
    case TransactionQuery::ROLLBACK: {
      handler = [this] {
        if (!in_explicit_transaction_) {
          throw ExplicitTransactionUsageException("No current transaction to rollback.");
        }

        // Only data transactions are counted. An auth transaction never reaches the commit counter, which sits
        // on the data path, so counting its rollbacks would show a database rolling back more than it committed.
        // `db_acc_` is not the test to use here: it outlives the accessor an auth transaction releases.
        if (tx_mode_ != TxMode::Auth && current_db_.db_acc_) {
          (*current_db_.db_acc_)->metric_handles()->rolled_back_transactions.Increment();
        }

        Abort();
        expect_rollback_ = false;
        in_explicit_transaction_ = false;
        metadata_ = std::nullopt;
        current_timeout_deadline_.reset();
      };
    } break;
    default:
      LOG_FATAL("Should not get here -- unknown transaction query!");
  }

  return {.header = {},
          .privileges = {},
          .query_handler =
              [handler = std::move(handler)](AnyStream *, std::optional<int>) {
                handler();
                return QueryHandlerResult::NOTHING;
              },
          .rw_type = RWType::NONE};
}

namespace {
[[nodiscard]] AbortReason RunTriggersAfterCommit(dbms::DatabaseAccess db_acc, InterpreterContext *interpreter_context,
                                                 TriggerContext original_trigger_context,
                                                 std::shared_ptr<QueryUserOrRole> triggering_user,
                                                 storage::Storage::Accessor &user_transaction,
                                                 StoppingContext const &stopping);

void RunTriggersBeforeCommit(CurrentDB &current_db, InterpreterContext *interpreter_context,
                             std::atomic<TransactionStatus> *transaction_status,
                             std::shared_ptr<QueryUserOrRole> const &user_or_role,
                             TriggerContext const &trigger_context) {
  auto *db = current_db.db_acc_->get();
  for (const auto &trigger : db->trigger_store()->BeforeCommitTriggers().access()) {
    QueryAllocator execution_memory{db->DbQueryMemoryTracker()};
    current_db.db_transactional_accessor_->AdvanceCommand();
    try {
      auto is_main = interpreter_context->repl_state->ReadLock()->IsMain();
      trigger.Execute(&*current_db.execution_db_accessor_,
                      *current_db.db_acc_,
                      execution_memory.resource(),
                      flags::run_time::GetExecutionTimeout(),
                      &interpreter_context->is_shutting_down,
                      transaction_status,
                      trigger_context,
                      is_main,
                      user_or_role,
                      interpreter_context->auth_checker);
    } catch (const utils::BasicException &e) {
      auto message =
          fmt::format("Trigger '{}' caused the transaction to fail.\nException: {}", trigger.Name(), e.what());
      // Preserve the retryability of the original failure: a retryable exception (serialization
      // conflict, HintedAbortError, OOM) must stay retryable after being rewrapped.
      if (dynamic_cast<const utils::RetryableException *>(&e)) {
        throw RetryBasicException(std::move(message));
      }
      throw utils::BasicException(std::move(message));
    }
  }
}

auto DescribeStop(AbortReason reason) -> std::string_view {
  switch (reason) {
    case AbortReason::TERMINATED:
      return "the transaction was terminated";
    case AbortReason::SHUTDOWN:
      return "the database started shutting down";
    case AbortReason::TIMEOUT:
      return "the transaction timed out";
    default:
      return "the transaction was asked to stop";
  }
}

// Set on a thread while it runs AFTER COMMIT triggers, which hold after_commit_triggers_mutex_. A trigger can run a
// query of its own on the same thread (a procedure calling mgp_execute_query), and that query's batches must not run
// the triggers inline, since that would wait for the mutex this thread already holds.
thread_local bool running_after_commit_triggers = false;

// Commits one batch of a periodic commit with the triggers seeing only that batch's changes, so their memory
// follows the batch size rather than the query size. BEFORE COMMIT triggers run inside the batch. AFTER COMMIT
// triggers run once it is committed and before the next batch starts, while what it deleted is still readable.
std::expected<void, storage::StorageManipulationError> CommitBatch(CurrentDB &current_db,
                                                                   InterpreterContext *interpreter_context,
                                                                   StoppingContext const &stopping,
                                                                   std::shared_ptr<QueryUserOrRole> const &user_or_role,
                                                                   storage::CommitArgs commit_args) {
  if (running_after_commit_triggers) {
    // The batch's changes stay in the collector, for the query's own commit to run the triggers over.
    return current_db.execution_db_accessor_->PeriodicCommit(std::move(commit_args));
  }
  auto *db = current_db.db_acc_->get();
  auto &collector = current_db.trigger_context_collector_;
  auto trigger_context = std::move(*collector).TransformToTriggerContext();
  collector.emplace(db->trigger_store()->GetEventTypes());

  RunTriggersBeforeCommit(current_db, interpreter_context, stopping.transaction_status, user_or_role, trigger_context);

  // Runs between the batch's commit and the start of the next batch, where storage forbids a throw: the batch is
  // already committed, so a failing trigger must not fail the query, and nothing may leave this callback.
  auto stopped = AbortReason::NO_ABORT;
  auto const run_after_commit_triggers = [&] {
    if (db->trigger_store()->AfterCommitTriggers().size() == 0) return;
    try {
      stopped = RunTriggersAfterCommit(*current_db.db_acc_,
                                       interpreter_context,
                                       std::move(trigger_context),
                                       user_or_role ? user_or_role->clone() : nullptr,
                                       *current_db.db_transactional_accessor_,
                                       stopping);
    } catch (const std::exception &e) {
      // The failure is often the memory limit, which logging it must not hit again.
      utils::MemoryTracker::OutOfMemoryExceptionBlocker const oom_blocker;
      spdlog::warn("AFTER COMMIT triggers failed for a batch of a periodic commit: {}", e.what());
    } catch (...) {
      utils::MemoryTracker::OutOfMemoryExceptionBlocker const oom_blocker;
      spdlog::warn("AFTER COMMIT triggers failed for a batch of a periodic commit with an unknown error");
    }
  };
  auto result = current_db.execution_db_accessor_->PeriodicCommit(std::move(commit_args), run_after_commit_triggers);
  // The next batch has started, so the query can fail now. Left to the query's next abort check instead, a stop
  // during the last batch's triggers would go unreported. Not retryable: the batches so far are committed, and
  // running the query again would apply them again.
  if (stopped != AbortReason::NO_ABORT) {
    throw PeriodicCommitException(
        "PeriodicCommit stopped: {} before the AFTER COMMIT triggers of a committed batch all ran. The batches "
        "committed so far are kept.",
        DescribeStop(stopped));
  }
  return result;
}

#ifdef MG_ENTERPRISE
std::optional<size_t> EvaluateParallelExecution(CypherQuery *cypher_query,
                                                PrimitiveLiteralExpressionEvaluator &evaluator, uint64_t num_workers) {
  std::optional<size_t> parallel_execution = std::nullopt;
  if (cypher_query->pre_query_directives_.parallel_execution_) {
    parallel_execution = num_workers;
    if (cypher_query->pre_query_directives_.num_threads_) {
      parallel_execution =
          EvaluateUint(evaluator, cypher_query->pre_query_directives_.num_threads_, "Number of threads");
    }
  }
  return parallel_execution;
}

void CheckParallelExecution(std::optional<size_t> &parallel_execution, plan::LogicalOperator const &plan,
                            InterpreterContext *interpreter_context, std::vector<Notification> *notifications,
                            query::DbAccessor *dba) {
  if (parallel_execution) {
    plan::ParallelChecker parallel_checker;
    parallel_checker.CheckParallelized(plan);
    if (parallel_checker.is_parallelized_) {
      // Chunked scans open the branch storage alone, never the main+branch-storage union a branch reads.
      if (dba->branch_context() != nullptr) {
        throw QueryException(
            "USING PARALLEL EXECUTION is not supported on a branch in v1. Remove the directive, or run the query on "
            "main: USE BRANCH main.");
      }
      if (interpreter_context->worker_pool != nullptr) {
        dba->DisableDeltaChainCache();
      } else {
        parallel_execution.reset();
        spdlog::trace(
            R"(Parallel execution is not supported while using "asio" scheduler. Please switch to "priority_queue" scheduler "
            "and try again. Falling back to single threaded execution.)");
        notifications->emplace_back(
            SeverityLevel::INFO,
            NotificationCode::PARALLEL_EXECUTION_FALLBACK,
            R"(Parallel execution is not supported while using "asio" scheduler. Falling back to single threaded execution.)");
      }
    } else {
      parallel_execution.reset();
      spdlog::trace("Query was not parallelized. Falling back to single threaded execution.");
      notifications->emplace_back(SeverityLevel::INFO,
                                  NotificationCode::PARALLEL_EXECUTION_FALLBACK,
                                  "Plan was not successfully parallelized. Falling back to single threaded execution.");
    }
  }
}
#endif

#ifdef MG_ENTERPRISE
// Plans are shaped by the accessor they were built against: branch transactions use the session's branch-local cache.
// Keyed on the open transaction's accessor, so a query without an open branch transaction uses main's cache.
query::PlanCacheLRU *SelectPlanCache(CurrentDB &current_db, bool is_cacheable) {
  if (!is_cacheable) return nullptr;
  if (current_db.execution_db_accessor_ && current_db.execution_db_accessor_->branch_context() != nullptr)
      [[unlikely]] {
    return current_db.branch_plan_cache();
  }
  return current_db.db_acc_->get()->plan_cache();
}

#endif
PreparedQuery PrepareCypherQuery(ParsedQuery parsed_query, std::map<std::string, TypedValue> *summary,
                                 InterpreterContext *interpreter_context, CurrentDB &current_db,
                                 utils::MemoryResource *execution_memory,
                                 utils::QueryMemoryTracker *fallback_memory_tracker,
                                 std::vector<Notification> *notifications,
                                 std::shared_ptr<QueryUserOrRole> user_or_role, StoppingContext stopping_context,
                                 Interpreter &interpreter, FrameChangeCollector *frame_change_collector = nullptr
#ifdef MG_ENTERPRISE
                                 ,
                                 std::shared_ptr<utils::UserResources> user_resource = {}
#endif
) {
  auto *cypher_query = utils::Downcast<CypherQuery>(parsed_query.query);

  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parsed_query.parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

  const auto memory_limit = EvaluateMemoryLimit(evaluator, cypher_query->memory_limit_, cypher_query->memory_scale_);
  if (memory_limit) {
    spdlog::info("Running query with memory limit of {}", utils::GetReadableSize(*memory_limit));
  }

  const auto hops_limit = EvaluateHopsLimit(evaluator, cypher_query->pre_query_directives_.hops_limit_);
  if (hops_limit) {
    spdlog::debug("Running query with hops limit of {}", *hops_limit);
  }

#ifdef MG_ENTERPRISE
  const auto num_workers =
      interpreter_context->worker_pool ? interpreter_context->worker_pool->GetNumMixedWorkers() : 1;
  auto parallel_execution = EvaluateParallelExecution(cypher_query, evaluator, num_workers);
#endif

  auto clauses = cypher_query->single_query_->clauses_;
  if (std::ranges::any_of(clauses, [](const auto *clause) { return clause->GetTypeInfo() == LoadCsv::kType; })) {
    notifications->emplace_back(
        SeverityLevel::INFO,
        NotificationCode::LOAD_CSV_TIP,
        "It's important to note that the parser parses the values as strings. It's up to the user to "
        "convert the parsed row values to the appropriate type. This can be done using the built-in "
        "conversion functions such as ToInteger, ToFloat, ToBoolean etc.");
  }

  // Opening a transaction is what checks the session still has a database, and a session can lose one
  // mid-flight when it is dropped from under it. A query that opens none has to check for itself.
  if (!current_db.db_acc_) {
    throw DatabaseContextRequiredException("Database required for query execution.");
  }
  auto *const dba = current_db.execution_db_accessor_ ? &*current_db.execution_db_accessor_ : nullptr;
  bool const skipped_transaction = dba == nullptr;

#ifdef MG_ENTERPRISE
  auto *plan_cache = SelectPlanCache(current_db, parsed_query.is_cacheable);
#else
  const auto is_cacheable = parsed_query.is_cacheable;
  auto *plan_cache = is_cacheable ? current_db.db_acc_->get()->plan_cache() : nullptr;
#endif

  auto plan = CypherQueryToPlan(parsed_query.stripped_query,
                                std::move(parsed_query.ast_storage),
                                cypher_query,
                                parsed_query.parameters,
                                plan_cache,
                                dba,
                                interpreter.query_planner_context(),
                                parsed_query.module_generation);

  // The plan is what runs, so it decides. Refusing the query is the whole of the response: reaching
  // storage with no transaction open is a crash rather than a wrong answer, and a plan built without one
  // was built without statistics, so carrying on would run a worse plan down a path already known to be
  // mispredicted.
  if (skipped_transaction && plan::PlanRequiresStorageAccess(plan->plan())) [[unlikely]] {
    throw QueryRuntimeException(
        "Query '{}' was found to need no graph, but its plan reaches storage. Please report this query to Memgraph.",
        parsed_query.stripped_query.stripped_query().str());
  }

  auto hints = plan::ProvidePlanHints(&plan->plan(), plan->symbol_table());
  for (const auto &hint : hints) {
    notifications->emplace_back(SeverityLevel::INFO, NotificationCode::PLAN_HINTING, hint);
    memgraph::logging::EmitSessionTraceEvent(hint);
  }

  if (memgraph::logging::IsSessionTraceEnabled()) {
    std::stringstream printed_plan;
    plan::PrettyPrint(dba, &plan->plan(), &printed_plan);
    memgraph::logging::EmitSessionTraceEvent("Explain plan:\n{}", printed_plan.str());
  }

  // Arm only when slow logging may apply; Pull invokes it lazily, past the threshold
  // and while dba is alive, so fast queries don't pay for rendering. plan is a
  // shared_ptr, so the capture keeps the tree alive.
  std::function<std::string()> slow_query_plan_renderer;
  if (flags::run_time::GetEffectiveLogMinDurationMs(*interpreter.GetLogContext()) >= 0) {
    slow_query_plan_renderer = [plan, dba]() {
      std::stringstream printed_plan;
      plan::PrettyPrint(dba, &plan->plan(), &printed_plan);
      return printed_plan.str();
    };
  }

  PrepareCaching(plan->ast_storage(), frame_change_collector);
  summary->insert_or_assign("cost_estimate", plan->cost());
  memgraph::logging::EmitSessionTraceEvent("Plan cost: {}", plan->cost());
  bool is_profile_query = false;
  if (memgraph::logging::IsSessionTraceEnabled()) {
    is_profile_query = true;
  }
  // Only reads the accessor for write plans, and a plan running without one writes nothing.
  if (dba != nullptr) AccessorCompliance(*plan, *dba);
  const auto rw_type = plan->rw_type();

  // A plan is the first thing that knows a vertex will be read more than once. Parallel execution
  // takes this back below, and only an enterprise build can parallelize a plan at all.
  if (dba != nullptr) dba->EnableDeltaChainCache();

#ifdef MG_ENTERPRISE
  CheckParallelExecution(parallel_execution, plan->plan(), interpreter_context, notifications, dba);
#endif

  auto output_symbols = plan->plan().OutputSymbols(plan->symbol_table());
  std::vector<std::string> header;
  header.reserve(output_symbols.size());

  for (const auto &symbol : output_symbols) {
    // When the symbol is aliased or expanded from '*' (inside RETURN or
    // WITH), then there is no token position, so use symbol name.
    // Otherwise, find the name from stripped query.
    // TODO: Think on this (the only use of token_position)
    header.push_back(
        utils::FindOr(parsed_query.stripped_query.named_expressions(), symbol.token_position(), symbol.name()).first);
  }
  // TODO: pass current DB into plan, in future current can change during pull
  auto *trigger_context_collector =
      current_db.trigger_context_collector_ ? &*current_db.trigger_context_collector_ : nullptr;
  auto *db_arena_pool = &current_db.db_acc_->get()->Arena();
  auto batch_stopping_context = stopping_context;
  auto batch_user_or_role = user_or_role;
  auto pull_plan = std::make_shared<PullPlan>(plan,
                                              parsed_query.parameters,
                                              is_profile_query,
                                              dba,
                                              interpreter_context,
                                              execution_memory,
                                              fallback_memory_tracker,
                                              std::move(user_or_role),
                                              std::move(stopping_context),
                                              dbms::DatabaseProtector{*current_db.db_acc_}.clone(),
                                              *(*current_db.db_acc_)->metric_handles(),
                                              interpreter.GetCachedFga(),
                                              trigger_context_collector,
                                              memory_limit,
                                              frame_change_collector->AnyCaches() ? frame_change_collector : nullptr,
                                              hops_limit,
                                              interpreter_context->worker_pool,
                                              db_arena_pool
#ifdef MG_ENTERPRISE
                                              ,
                                              parallel_execution,
                                              user_resource
#endif
  );
  if (trigger_context_collector) {
    pull_plan->CommitBatchesWith([&current_db,
                                  interpreter_context,
                                  stopping = std::move(batch_stopping_context),
                                  user_or_role = std::move(batch_user_or_role)](storage::CommitArgs commit_args) {
      return CommitBatch(current_db, interpreter_context, stopping, user_or_role, std::move(commit_args));
    });
  }
  // The one way a client can tell; such a query is otherwise reported like any other.
  if (skipped_transaction) summary->insert_or_assign("graph_free", true);

  return PreparedQuery{
      .header = std::move(header),
      .privileges = std::move(parsed_query.required_privileges),
      // Nothing to commit, and NOTHING is what disposes of the tracking instead.
      .query_handler =
          [pull_plan = std::move(pull_plan), output_symbols = std::move(output_symbols), summary, skipped_transaction](
              AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
        if (pull_plan->Pull(stream, n, output_symbols, summary)) {
          return skipped_transaction ? QueryHandlerResult::NOTHING : QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = rw_type,
      .db = current_db.db_acc_->get()->name(),
      // Short, and usually a client's health check, so it does not queue behind data queries.
      .priority = skipped_transaction ? utils::Priority::HIGH : utils::Priority::LOW,
      .slow_query_plan_renderer = std::move(slow_query_plan_renderer)};
}

PreparedQuery PrepareExplainQuery(ParsedQuery parsed_query, std::vector<Notification> *notifications,
                                  InterpreterContext *interpreter_context, Interpreter &interpreter,
                                  CurrentDB &current_db) {
  const std::string kExplainQueryStart = "explain ";
  MG_ASSERT(
      utils::StartsWith(utils::ToLowerCase(parsed_query.stripped_query.stripped_query().str()), kExplainQueryStart),
      "Expected stripped query to start with '{}'",
      kExplainQueryStart);

  // Parse and cache the inner query separately (as if it was a standalone
  // query), producing a fresh AST. Note that currently we cannot just reuse
  // part of the already produced AST because the parameters within ASTs are
  // looked up using their positions within the string that was parsed. These
  // wouldn't match up if if we were to reuse the AST (produced by parsing the
  // full query string) when given just the inner query to execute.
  auto inner_query = parsed_query.query_string.substr(kExplainQueryStart.size());
  ParsedQuery parsed_inner_query = ParseQuery(inner_query,
                                              parsed_query.user_parameters,
                                              &interpreter_context->ast_cache,
                                              interpreter_context->config.query,
                                              std::string{current_db.db_acc_->get()->uuid()},
                                              interpreter_context->parameters);

  auto *cypher_query = utils::Downcast<CypherQuery>(parsed_inner_query.query);
  MG_ASSERT(cypher_query, "Cypher grammar should not allow other queries in EXPLAIN");

  MG_ASSERT(current_db.execution_db_accessor_, "Explain query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

#ifdef MG_ENTERPRISE
  auto *plan_cache = SelectPlanCache(current_db, parsed_inner_query.is_cacheable);
#else
  auto *plan_cache = parsed_inner_query.is_cacheable ? current_db.db_acc_->get()->plan_cache() : nullptr;
#endif

  auto cypher_query_plan = CypherQueryToPlan(parsed_inner_query.stripped_query,
                                             std::move(parsed_inner_query.ast_storage),
                                             cypher_query,
                                             parsed_inner_query.parameters,
                                             plan_cache,
                                             dba,
                                             interpreter.query_planner_context(),
                                             parsed_inner_query.module_generation);

  auto hints = plan::ProvidePlanHints(&cypher_query_plan->plan(), cypher_query_plan->symbol_table());
  for (const auto &hint : hints) {
    notifications->emplace_back(SeverityLevel::INFO, NotificationCode::PLAN_HINTING, hint);
    memgraph::logging::EmitSessionTraceEvent(hint);
  }

  std::stringstream printed_plan;
  plan::PrettyPrint(*dba, &cypher_query_plan->plan(), &printed_plan, &parsed_inner_query.parameters);
  // PrettyPrint feeds the EXPLAIN result rows below; only the trace emit is gated.
  if (memgraph::logging::IsSessionTraceEnabled()) {
    memgraph::logging::EmitSessionTraceEvent("Explain plan:\n{}", printed_plan.str());
  }

  std::vector<std::vector<TypedValue>> printed_plan_rows;
  for (const auto &row : utils::Split(utils::RTrim(printed_plan.str()), "\n")) {
    printed_plan_rows.push_back(std::vector<TypedValue>{TypedValue(row)});
  }

  return PreparedQuery{
      .header = {"QUERY PLAN"},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [pull_plan = std::make_shared<PullPlanVector>(std::move(printed_plan_rows))](
                           AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

// The privilege condition is policy, not safety: privileges are validated on either path, but keeping
// privileged queries on one of them means their auditing has one shape.
bool IsGraphFreeCandidate(const CypherQuery &query, const std::vector<AuthQuery::Privilege> &privileges) {
  return privileges.empty() && IsGraphFree(query);
}

PreparedQuery PrepareProfileQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                  std::map<std::string, TypedValue> *summary, std::vector<Notification> *notifications,
                                  InterpreterContext *interpreter_context, Interpreter &interpreter,
                                  CurrentDB &current_db, utils::MemoryResource *execution_memory,
                                  std::shared_ptr<QueryUserOrRole> user_or_role, StoppingContext stopping_context,
                                  FrameChangeCollector *frame_change_collector
#ifdef MG_ENTERPRISE
                                  ,
                                  std::shared_ptr<utils::UserResources> user_resource = {}
#endif
) {
  const std::string kProfileQueryStart = "profile ";

  MG_ASSERT(
      utils::StartsWith(utils::ToLowerCase(parsed_query.stripped_query.stripped_query().str()), kProfileQueryStart),
      "Expected stripped query to start with '{}'",
      kProfileQueryStart);

  // PROFILE isn't allowed inside multi-command (explicit) transactions. This is
  // because PROFILE executes each PROFILE'd query and collects additional
  // perfomance metadata that it displays to the user instead of the results
  // yielded by the query. Because PROFILE has side-effects, each transaction
  // that is used to execute a PROFILE query *MUST* be aborted. That isn't
  // possible when using multicommand (explicit) transactions (because the user
  // controls the lifetime of the transaction) and that is why PROFILE is
  // explicitly disabled here in multicommand (explicit) transactions.
  // NOTE: Unlike PROFILE, EXPLAIN doesn't have any unwanted side-effects (in
  // transaction terms) because it doesn't execute the query, it just prints its
  // query plan. That is why EXPLAIN can be used in multicommand (explicit)
  // transactions.
  if (in_explicit_transaction) {
    throw ProfileInMulticommandTxException();
  }

  if (!memgraph::utils::IsAvailableTSC()) {
    throw QueryException("TSC support is missing for PROFILE");
  }

  // Parse and cache the inner query separately (as if it was a standalone
  // query), producing a fresh AST. Note that currently we cannot just reuse
  // part of the already produced AST because the parameters within ASTs are
  // looked up using their positions within the string that was parsed. These
  // wouldn't match up if if we were to reuse the AST (produced by parsing the
  // full query string) when given just the inner query to execute.
  ParsedQuery parsed_inner_query = ParseQuery(parsed_query.query_string.substr(kProfileQueryStart.size()),
                                              parsed_query.user_parameters,
                                              &interpreter_context->ast_cache,
                                              interpreter_context->config.query,
                                              std::string{current_db.db_acc_->get()->uuid()},
                                              interpreter_context->parameters);

  auto *cypher_query = utils::Downcast<CypherQuery>(parsed_inner_query.query);

  MG_ASSERT(cypher_query, "Cypher grammar should not allow other queries in PROFILE");
  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parsed_inner_query.parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
  const auto memory_limit = EvaluateMemoryLimit(evaluator, cypher_query->memory_limit_, cypher_query->memory_scale_);

  const auto hops_limit = EvaluateHopsLimit(evaluator, cypher_query->pre_query_directives_.hops_limit_);

#ifdef MG_ENTERPRISE
  const auto num_workers = interpreter_context->worker_pool ? interpreter_context->worker_pool->GetNumWorkers() : 1;
  auto parallel_execution = EvaluateParallelExecution(cypher_query, evaluator, num_workers);
#endif

  MG_ASSERT(current_db.execution_db_accessor_, "Profile query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

#ifdef MG_ENTERPRISE
  auto *plan_cache = SelectPlanCache(current_db, parsed_inner_query.is_cacheable);
#else
  auto *plan_cache = parsed_inner_query.is_cacheable ? current_db.db_acc_->get()->plan_cache() : nullptr;
#endif
  auto cypher_query_plan = CypherQueryToPlan(parsed_inner_query.stripped_query,
                                             std::move(parsed_inner_query.ast_storage),
                                             cypher_query,
                                             parsed_inner_query.parameters,
                                             plan_cache,
                                             dba,
                                             interpreter.query_planner_context(),
                                             parsed_inner_query.module_generation);

  if (dba != nullptr) dba->EnableDeltaChainCache();

#ifdef MG_ENTERPRISE
  CheckParallelExecution(parallel_execution, cypher_query_plan->plan(), interpreter_context, notifications, dba);
#endif

  PrepareCaching(cypher_query_plan->ast_storage(), frame_change_collector);

  auto hints = plan::ProvidePlanHints(&cypher_query_plan->plan(), cypher_query_plan->symbol_table());
  for (const auto &hint : hints) {
    notifications->emplace_back(SeverityLevel::INFO, NotificationCode::PLAN_HINTING, hint);
    memgraph::logging::EmitSessionTraceEvent(hint);
  }
  AccessorCompliance(*cypher_query_plan, *dba);
  const auto rw_type = cypher_query_plan->rw_type();

  return PreparedQuery{.header = {"OPERATOR", "ACTUAL HITS", "RELATIVE TIME", "ABSOLUTE TIME"},
                       .privileges = std::move(parsed_query.required_privileges),
                       .query_handler = [plan = std::move(cypher_query_plan),
                                         parameters = std::move(parsed_inner_query.parameters),
                                         summary,
                                         dba,
                                         interpreter_context,
                                         execution_memory,
                                         memory_limit,
                                         user_or_role = std::move(user_or_role),
                                         // We want to execute the query we are profiling lazily, so we delay
                                         // the construction of the corresponding context.
                                         stats_and_total_time = std::optional<plan::ProfilingStatsWithTotalTime>{},
                                         pull_plan = std::shared_ptr<PullPlanVector>(nullptr),
                                         frame_change_collector,
                                         stopping_context = std::move(stopping_context),
                                         db_acc = *current_db.db_acc_,
                                         hops_limit,
                                         db_arena_pool = &current_db.db_acc_->get()->Arena(),
                                         cached_auth_checker = interpreter.GetCachedFga()
#ifdef MG_ENTERPRISE
                                             ,
                                         parallel_execution,
                                         user_resource = std::move(user_resource)
#endif
  ](AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
                         // No output symbols are given so that nothing is streamed.
                         if (!stats_and_total_time) {
                           stats_and_total_time =
                               PullPlan(plan,
                                        parameters,
                                        true,
                                        dba,
                                        interpreter_context,
                                        execution_memory,
                                        nullptr,
                                        std::move(user_or_role),
                                        std::move(stopping_context),
                                        dbms::DatabaseProtector{db_acc}.clone(),
                                        *db_acc->metric_handles(),
                                        cached_auth_checker,
                                        nullptr,
                                        memory_limit,
                                        frame_change_collector->AnyInListCaches() ? frame_change_collector : nullptr,
                                        hops_limit,
                                        interpreter_context->worker_pool,
                                        db_arena_pool
#ifdef MG_ENTERPRISE
                                        ,
                                        parallel_execution,
                                        user_resource
#endif
                                        )
                                   .Pull(stream, {}, {}, summary);
                           pull_plan = std::make_shared<PullPlanVector>(ProfilingStatsToTable(*stats_and_total_time));
                         }

                         MG_ASSERT(stats_and_total_time, "Failed to execute the query!");

                         if (pull_plan->Pull(stream, n)) {
                           summary->insert_or_assign("profile", ProfilingStatsToJson(*stats_and_total_time).dump());
                           return QueryHandlerResult::ABORT;
                         }

                         return std::nullopt;
                       },
                       .rw_type = rw_type};
}

PreparedQuery PrepareDumpQuery(ParsedQuery parsed_query, CurrentDB &current_db,
                               [[maybe_unused]] InterpreterContext *interpreter_context,
                               [[maybe_unused]] std::shared_ptr<QueryUserOrRole> user_or_role) {
  MG_ASSERT(current_db.execution_db_accessor_, "Dump query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  std::unique_ptr<FineGrainedAuthChecker> auth_checker;
#ifdef MG_ENTERPRISE
  if (license::global_license_checker.IsEnterpriseValidFast() && interpreter_context->auth_checker && user_or_role &&
      *user_or_role) {
    auth_checker = interpreter_context->auth_checker->GetFineGrainedAuthChecker(*user_or_role, dba);
    DMG_ASSERT(auth_checker, "Auth checker should not be null");
    if (!auth_checker->NeedsFineGrainedAuthChecker()) {
      auth_checker = nullptr;
    }
  }
#endif
  auto plan = std::make_shared<PullPlanDump>(dba, *current_db.db_acc_, auth_checker.get());
  return PreparedQuery{
      .header = {"QUERY"},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [pull_plan = std::move(plan), auth = std::move(auth_checker)](
                           AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::R};
}

}  // namespace

std::vector<std::vector<TypedValue>> AnalyzeGraphQueryHandler::AnalyzeGraphCreateStatistics(
    const std::span<std::string> labels, DbAccessor *execution_db_accessor) {
  using LPIndex = storage::LabelPropertyIndexEntry;
  auto view = storage::View::OLD;

  auto erase_not_specified_label_indices = [&labels, execution_db_accessor](auto &index_info) {
    if (labels[0] == kAsterisk) {
      return;
    }

    for (auto it = index_info.cbegin(); it != index_info.cend();) {
      if (!std::ranges::contains(labels, execution_db_accessor->LabelToName(*it))) {
        it = index_info.erase(it);
      } else {
        ++it;
      }
    }
  };

  auto erase_not_specified_label_property_indices = [&labels, execution_db_accessor](auto &index_info) {
    if (labels[0] == kAsterisk) {
      return;
    }

    for (auto it = index_info.cbegin(); it != index_info.cend();) {
      if (!std::ranges::contains(labels, execution_db_accessor->LabelToName(it->label))) {
        it = index_info.erase(it);
      } else {
        ++it;
      }
    }
  };

  auto populate_label_stats = [execution_db_accessor, view](auto index_info) {
    std::vector<std::pair<storage::LabelId, storage::LabelIndexStats>> label_stats;
    label_stats.reserve(index_info.size());
    std::for_each(index_info.begin(),
                  index_info.end(),
                  [execution_db_accessor, view, &label_stats](const storage::LabelId &label_id) {
                    auto vertices = execution_db_accessor->Vertices(view, label_id);
                    uint64_t no_vertices{0};
                    uint64_t total_degree{0};
                    std::for_each(
                        vertices.begin(), vertices.end(), [&total_degree, &no_vertices, &view](const auto &vertex) {
                          no_vertices++;
                          total_degree += *vertex.OutDegree(view) + *vertex.InDegree(view);
                        });

                    auto average_degree =
                        no_vertices > 0 ? static_cast<double>(total_degree) / static_cast<double>(no_vertices) : 0;
                    auto index_stats = storage::LabelIndexStats{.count = no_vertices, .avg_degree = average_degree};
                    execution_db_accessor->SetIndexStats(label_id, index_stats);
                    label_stats.emplace_back(label_id, index_stats);
                  });

    return label_stats;
  };

  auto populate_label_property_stats = [execution_db_accessor, view](auto &index_info) {
    std::map<LPIndex, std::map<std::vector<storage::PropertyValue>, int64_t>> label_property_counter;
    std::map<LPIndex, uint64_t> vertex_degree_counter;

    auto const count_vertex_prop_info = [&](LPIndex const &key) {
      struct StatsByPrefix {
        std::map<std::vector<storage::PropertyValue>, int64_t> *properties_value_counter;
        uint64_t *vertex_degree_counter;
      };

      // Cache the stats pointers for the decreasing slices of properties
      // that make up the prefixes.
      auto const uncomputed_stats_by_prefix = std::invoke([&] {
        auto prefix_key = key;
        auto stats_by_prefix = std::vector<StatsByPrefix>();
        stats_by_prefix.reserve(key.properties.size());
        while (!prefix_key.properties.empty()) {
          if (label_property_counter.contains(prefix_key)) {
            // If we've computed the stats for a given prefix, we also know
            // that we've computed stats for every prefix of the prefix and
            // so can stop.
            break;
          }

          stats_by_prefix.emplace_back(&label_property_counter[prefix_key], &vertex_degree_counter[prefix_key]);
          prefix_key.properties.pop_back();
        }

        return stats_by_prefix;
      });

      if (uncomputed_stats_by_prefix.empty()) {
        return;
      }

      auto const &[label, properties, order] = key;

      auto prop_ranges = std::vector<storage::PropertyValueRange>();
      prop_ranges.reserve(properties.size());
      ranges::fill(prop_ranges, storage::PropertyValueRange::IsNotNull());

      // Which of these paths end in the name of a field a value carries, worked out once for
      // the whole scan because it takes the name behind a property id. Counting a record the
      // way the index keyed it is what makes these statistics describe that index.
      auto fields = std::vector<std::optional<storage::ValueField>>{};
      fields.reserve(properties.size());
      for (auto const &property_path : properties) {
        fields.push_back(property_path.size() > 1
                             ? storage::FieldNamed(execution_db_accessor->PropertyToName(property_path.back()))
                             : std::nullopt);
      }

      for (auto const &vertex : execution_db_accessor->Vertices(view, label, properties, prop_ranges, order)) {
        // TODO(colinbarry) currently using a linear pass to get the property
        // values. Instead, gather all in one pass and permute as we usually do.
        // Additional, we should only extract the leaf property rather than
        // the entire one.

        std::vector<storage::PropertyValue> property_values;
        property_values.reserve(properties.size());
        for (auto const &[pos, property_path] : ranges::views::enumerate(properties)) {
          auto property_value = *vertex.GetProperty(view, property_path[0]);
          auto read = storage::ReadPropertyPath(property_value, property_path.as_span(), fields[pos]);
          property_values.push_back(read ? *std::move(read) : storage::PropertyValue{});
        }

        for (auto &stats : uncomputed_stats_by_prefix) {
          // Once we've hit a prefix where all the properties in the prefixes
          // are null, we can stop checking as we know for sure that each
          // smaller slice of prop values will also all be null.
          if (std::ranges::all_of(property_values, [](auto const &prop) { return prop.IsNull(); })) {
            break;
          }

          (*stats.properties_value_counter)[property_values]++;
          (*stats.vertex_degree_counter) += *vertex.OutDegree(view) + *vertex.InDegree(view);

          property_values.pop_back();
        }
      }
    };

    // Compute the stat info in order based on the length of the composite key
    // properties: this ensures we never have to recompute prefixes which we
    // could have computed as part of a longer composite key. For example,
    // in computing the stats for :L1(a, b, c), we can quickly compute them for
    // :L1(a, b) and :L1(a).
    std::ranges::sort(index_info, std::greater{}, [](auto const &entry) { return entry.properties.size(); });

    for (auto const &index : index_info) {
      count_vertex_prop_info(index);
    }

    std::vector<std::pair<LPIndex, storage::LabelPropertyIndexStats>> label_property_stats;
    label_property_stats.reserve(label_property_counter.size());
    std::for_each(
        label_property_counter.begin(),
        label_property_counter.end(),
        [execution_db_accessor, &vertex_degree_counter, &label_property_stats](const auto &counter_entry) {
          const auto &[label_property, values_map] = counter_entry;
          // Extract info
          uint64_t count_property_value = std::accumulate(
              values_map.begin(), values_map.end(), 0, [](uint64_t prev_value, const auto &prop_value_count) {
                return prev_value + prop_value_count.second;
              });
          // num_distinc_values will never be 0
          double avg_group_size = static_cast<double>(count_property_value) / static_cast<double>(values_map.size());
          double chi_squared_stat = std::accumulate(
              values_map.begin(), values_map.end(), 0.0, [avg_group_size](double prev_result, const auto &value_entry) {
                return prev_result + utils::ChiSquaredValue(value_entry.second, avg_group_size);
              });

          double average_degree = count_property_value > 0
                                      ? static_cast<double>(vertex_degree_counter[label_property]) /
                                            static_cast<double>(count_property_value)
                                      : 0;
          auto index_stats =
              storage::LabelPropertyIndexStats{.count = count_property_value,
                                               .distinct_values_count = static_cast<uint64_t>(values_map.size()),
                                               .statistic = chi_squared_stat,
                                               .avg_group_size = avg_group_size,
                                               .avg_degree = average_degree};
          execution_db_accessor->SetIndexStats(label_property.label, label_property.properties, index_stats);
          label_property_stats.push_back(std::make_pair(label_property, index_stats));
        });

    return label_property_stats;
  };

  auto index_info = execution_db_accessor->ListAllIndices();

  std::vector<storage::LabelId> label_indices_info = index_info.label;
  erase_not_specified_label_indices(label_indices_info);
  auto label_stats = populate_label_stats(label_indices_info);

  std::vector<LPIndex> label_property_indices_info = index_info.label_properties;
  erase_not_specified_label_property_indices(label_property_indices_info);
  // Stats are keyed by (label, properties) only; `IndexOrder` does not affect
  // count/chi-squared/avg_degree. Collapse entries that differ only in order
  // so we don't perform a redundant full vertex scan when both ASC and DESC
  // indexes exist on the same key.
  auto const stats_key_proj = [](LPIndex const &e) { return e.stats_key(); };
  std::ranges::sort(label_property_indices_info, std::less{}, stats_key_proj);
  label_property_indices_info.erase(
      std::ranges::unique(label_property_indices_info, std::equal_to{}, stats_key_proj).begin(),
      label_property_indices_info.end());
  auto label_property_stats = populate_label_property_stats(label_property_indices_info);

  std::vector<std::vector<TypedValue>> results;
  results.reserve(label_stats.size() + label_property_stats.size());

  std::ranges::for_each(label_stats, [execution_db_accessor, &results](const auto &stat_entry) {
    std::vector<TypedValue> result;
    result.reserve(kComputeStatisticsNumResults);

    result.emplace_back(execution_db_accessor->LabelToName(stat_entry.first));
    result.emplace_back();
    result.emplace_back(static_cast<int64_t>(stat_entry.second.count));
    result.emplace_back();
    result.emplace_back();
    result.emplace_back();
    result.emplace_back(stat_entry.second.avg_degree);
    results.push_back(std::move(result));
  });

  auto const prop_path_to_name = [execution_db_accessor](auto const &property_path) {
    return PropertyPathToName(execution_db_accessor, property_path);
  };

  std::ranges::for_each(label_property_stats, [&](const auto &stat_entry) {
    std::vector<TypedValue> result;
    result.reserve(kComputeStatisticsNumResults);
    result.emplace_back(execution_db_accessor->LabelToName(stat_entry.first.label));
    result.emplace_back(stat_entry.first.properties | rv::transform(prop_path_to_name) | ranges::to_vector);
    result.emplace_back(static_cast<int64_t>(stat_entry.second.count));
    result.emplace_back(static_cast<int64_t>(stat_entry.second.distinct_values_count));
    result.emplace_back(stat_entry.second.avg_group_size);
    result.emplace_back(stat_entry.second.statistic);
    result.emplace_back(stat_entry.second.avg_degree);
    results.push_back(std::move(result));
  });

  return results;
}

// TODO: these TypedValue should be using the query allocator
std::vector<std::vector<TypedValue>> AnalyzeGraphQueryHandler::AnalyzeGraphDeleteStatistics(
    const std::span<std::string> labels, DbAccessor *execution_db_accessor) {
  auto erase_not_specified_label_indices = [&labels, execution_db_accessor](auto &index_info) {
    if (labels[0] == kAsterisk) {
      return;
    }

    for (auto it = index_info.cbegin(); it != index_info.cend();) {
      if (!std::ranges::contains(labels, execution_db_accessor->LabelToName(*it))) {
        it = index_info.erase(it);
      } else {
        ++it;
      }
    }
  };

  auto erase_not_specified_label_property_indices = [&labels, execution_db_accessor](auto &index_info) {
    if (labels[0] == kAsterisk) {
      return;
    }

    for (auto it = index_info.cbegin(); it != index_info.cend();) {
      if (!std::ranges::contains(labels, execution_db_accessor->LabelToName(it->label))) {
        it = index_info.erase(it);
      } else {
        ++it;
      }
    }
  };

  auto populate_label_results = [execution_db_accessor](auto const &index_info) {
    std::vector<storage::LabelId> label_results;
    label_results.reserve(index_info.size());
    std::for_each(index_info.begin(),
                  index_info.end(),
                  [execution_db_accessor, &label_results](const storage::LabelId &label_id) {
                    const auto res = execution_db_accessor->DeleteLabelIndexStats(label_id);
                    if (res) label_results.emplace_back(label_id);
                  });

    return label_results;
  };

  auto populate_label_property_results = [execution_db_accessor](auto const &index_info) {
    std::vector<std::pair<storage::LabelId, std::vector<storage::PropertyPath>>> label_property_results;
    label_property_results.reserve(index_info.size());
    std::for_each(index_info.begin(),
                  index_info.end(),
                  [execution_db_accessor, &label_property_results](const storage::LabelId &label) {
                    auto res = execution_db_accessor->DeleteLabelPropertyIndexStats(label);
                    label_property_results.insert(
                        label_property_results.end(), std::move_iterator{res.begin()}, std::move_iterator{res.end()});
                  });

    return label_property_results;
  };

  auto index_info = execution_db_accessor->ListAllIndices();

  auto label_indices_info = index_info.label;
  erase_not_specified_label_indices(label_indices_info);
  auto label_results = populate_label_results(label_indices_info);

  auto label_property_indices_info = index_info.label_properties;
  erase_not_specified_label_property_indices(label_property_indices_info);
  // `DeleteLabelPropertyIndexStats` is keyed by label and wipes every
  // (label, properties) entry in one call; collapse to unique labels so
  // repeated entries (different property combos, or ASC/DESC pairs) don't
  // produce redundant replicated metadata deltas.
  auto unique_labels =
      label_property_indices_info | rv::transform(&storage::LabelPropertyIndexEntry::label) | ranges::to<std::vector>();
  std::ranges::sort(unique_labels);
  unique_labels.erase(std::ranges::unique(unique_labels).begin(), unique_labels.end());
  auto label_prop_results = populate_label_property_results(unique_labels);

  std::vector<std::vector<TypedValue>> results;
  results.reserve(label_results.size() + label_prop_results.size());

  std::ranges::transform(label_results, std::back_inserter(results), [execution_db_accessor](const auto &label_index) {
    return std::vector<TypedValue>{TypedValue(execution_db_accessor->LabelToName(label_index)), TypedValue("")};
  });

  auto const prop_path_to_name = [&](storage::PropertyPath const &property_path) {
    return TypedValue{PropertyPathToName(execution_db_accessor, property_path)};
  };

  std::ranges::transform(label_prop_results, std::back_inserter(results), [&](const auto &label_property_index) {
    return std::vector<TypedValue>{
        TypedValue(execution_db_accessor->LabelToName(label_property_index.first)),
        TypedValue(label_property_index.second | rv::transform(prop_path_to_name) | ranges::to_vector),
    };
  });

  return results;
}

namespace {

Callback HandleAnalyzeGraphQuery(AnalyzeGraphQuery *analyze_graph_query, DbAccessor *execution_db_accessor) {
  Callback callback;
  switch (analyze_graph_query->action_) {
    case AnalyzeGraphQuery::Action::ANALYZE: {
      callback.header = {"label",
                         "property",
                         "num estimation nodes",
                         "num groups",
                         "avg group size",
                         "chi-squared value",
                         "avg degree"};
      callback.fn = [handler = AnalyzeGraphQueryHandler(),
                     labels = analyze_graph_query->labels_,
                     execution_db_accessor]() mutable {
        return handler.AnalyzeGraphCreateStatistics(labels, execution_db_accessor);
      };
      break;
    }
    case AnalyzeGraphQuery::Action::DELETE: {
      callback.header = {"label", "property"};
      callback.fn = [handler = AnalyzeGraphQueryHandler(),
                     labels = analyze_graph_query->labels_,
                     execution_db_accessor]() mutable {
        return handler.AnalyzeGraphDeleteStatistics(labels, execution_db_accessor);
      };
      break;
    }
  }

  return callback;
}

PreparedQuery PrepareAnalyzeGraphQuery(ParsedQuery parsed_query, bool in_explicit_transaction, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw AnalyzeGraphInMulticommandTxException();
  }
  MG_ASSERT(current_db.db_acc_, "Analyze Graph query expects a current DB");

  // Creating an index influences computed plan costs.
  auto invalidate_plan_cache = [plan_cache = current_db.db_acc_->get()->plan_cache()] {
    plan_cache->WithLock([&](auto &cache) { cache.reset(); });
  };
  utils::OnScopeExit cache_invalidator(invalidate_plan_cache);

  auto *analyze_graph_query = utils::Downcast<AnalyzeGraphQuery>(parsed_query.query);
  MG_ASSERT(analyze_graph_query);

  MG_ASSERT(current_db.execution_db_accessor_, "Analyze Graph query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  // Walks the vertices of every analyzed index from this thread, so a vertex carrying more than one
  // of them is read once per index.
  dba->EnableDeltaChainCache();

  auto callback = HandleAnalyzeGraphQuery(analyze_graph_query, dba);

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

constexpr auto kCancelPeriodCreateIndex = 10'000;  // TODO: control via flag?

auto make_create_index_cancel_callback(StoppingContext stopping_context) {
  return
      [stopping_context = std::move(stopping_context), counter = utils::ResettableCounter{kCancelPeriodCreateIndex}]() {
        if (!counter()) {
          return false;
        }
        // For now only handle TERMINATED + SHUTDOWN
        // No timeout becasue we expect it would confuse users
        // ie. we don't want to run for 20min and then discard because of timeout
        auto reason = stopping_context.MustAbort();
        return reason == AbortReason::TERMINATED || reason == AbortReason::SHUTDOWN;
      };
}

namespace {
// Resolves `WITH CONFIG {"order": "ASC"|"DESC"}` for CREATE/DROP INDEX. Must run at execution time
// rather than parse time: string literals get stripped into parameters, and the AST is cached across
// calls, so the first call's parameters would be baked into subsequent cache hits.
std::optional<storage::IndexOrder> ResolveIndexConfigOrder(std::unordered_map<Expression *, Expression *> const &config,
                                                           Parameters const &parameters) {
  if (config.empty()) return std::nullopt;

  EvaluationContext const evaluation_context{.timestamp = QueryTimestamp(), .parameters = parameters};
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

  std::optional<storage::IndexOrder> order;
  for (auto const &[key_expr, value_expr] : config) {
    auto key = EvaluateOptionalExpression(key_expr, evaluator);
    auto value = EvaluateOptionalExpression(value_expr, evaluator);
    if (!key.IsString() || !value.IsString()) {
      throw SemanticException("Index config keys and values must be string literals.");
    }
    std::string_view key_sv{key.ValueString()};
    std::string_view value_sv{value.ValueString()};
    if (key_sv != "order") {
      throw SemanticException("Unknown index config key '{}'. Supported keys: 'order'.", key_sv);
    }
    order = std::invoke([&] {
      if (value_sv == "ASC") return storage::IndexOrder::ASC;
      if (value_sv == "DESC") return storage::IndexOrder::DESC;
      throw SemanticException("Invalid index order '{}'. Expected 'ASC' or 'DESC'.", value_sv);
    });
  }
  return order;
}
}  // namespace

PreparedQuery PrepareIndexQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                std::vector<Notification> *notifications, CurrentDB &current_db,
                                StoppingContext stopping_context) {
  if (in_explicit_transaction) {
    throw IndexInMulticommandTxException();
  }

  auto *index_query = utils::Downcast<IndexQuery>(parsed_query.query);
  std::function<void(Notification &)> handler;

  if (index_query->name_) {
    notifications->emplace_back(
        SeverityLevel::WARNING,
        NotificationCode::INDEX_CONSTRAINT_NAME_IGNORED,
        fmt::format("Index name '{}' is ignored. Memgraph does not support named indices.", *index_query->name_));
  }

  // TODO: we will need transaction for replication
  MG_ASSERT(current_db.db_acc_, "Index query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  MG_ASSERT(current_db.db_transactional_accessor_, "Index query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto *storage = db_acc->storage();

  // Global vertex property index: no label, just a property.
  if (index_query->is_global_) {
    MG_ASSERT(index_query->properties_.size() == 1, "Global vertex property index requires exactly one property.");
    auto property = storage->NameToProperty(index_query->properties_[0].path[0].name);
    auto const &prop_name = index_query->properties_[0].path[0].name;

    Notification index_notification(SeverityLevel::INFO);
    std::function<void(Notification &)> handler;

    switch (index_query->action_) {
      case IndexQuery::Action::CREATE: {
        index_notification.code = NotificationCode::CREATE_INDEX;
        index_notification.title = fmt::format("Created global vertex property index on property {}.", prop_name);
        handler = [dba, property, prop_name, stopping_context = std::move(stopping_context)](
                      Notification &index_notification) mutable {
          auto cancel_callback = make_create_index_cancel_callback(stopping_context);
          auto maybe_error = dba->CreateGlobalVertexIndex(property, std::move(cancel_callback));
          if (!maybe_error) {
            std::visit(
                [&]<typename T>(T const &) {
                  if constexpr (std::is_same_v<T, storage::IndexDefinitionCancelationError>) {
                    throw HintedAbortError(AbortReason::TERMINATED);
                  } else {
                    index_notification.code = NotificationCode::EXISTENT_INDEX;
                    index_notification.title =
                        fmt::format("Global vertex property index on property {} already exists.", prop_name);
                  }
                },
                maybe_error.error());
          }
        };
        break;
      }
      case IndexQuery::Action::DROP: {
        index_notification.code = NotificationCode::DROP_INDEX;
        index_notification.title = fmt::format("Dropped global vertex property index on property {}.", prop_name);
        handler = [dba, property, prop_name](Notification &index_notification) mutable {
          auto maybe_error = dba->DropGlobalVertexIndex(property);
          if (!maybe_error) {
            index_notification.code = NotificationCode::NONEXISTENT_INDEX;
            index_notification.title =
                fmt::format("Global vertex property index on property {} doesn't exist.", prop_name);
          }
        };
        break;
      }
    }

    return PreparedQuery{
        .header = {},
        .privileges = std::move(parsed_query.required_privileges),
        .query_handler =
            [handler = std::move(handler), notifications, index_notification = std::move(index_notification)](
                AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
              handler(index_notification);
              notifications->push_back(index_notification);
              return QueryHandlerResult::COMMIT;
            },
        .rw_type = RWType::W};
  }

  auto label = storage->NameToLabel(index_query->label_.name);

  std::vector<storage::PropertyPath> properties;
  std::vector<std::string> properties_string;
  properties.reserve(index_query->properties_.size());
  properties_string.reserve(index_query->properties_.size());

  for (const auto &property_path : index_query->properties_) {
    auto path = property_path.path |
                rv::transform([&](auto &&property) { return storage->NameToProperty(property.name); }) |
                ranges::to_vector;
    properties.push_back(std::move(path));
    properties_string.push_back(property_path.AsPathString());
  }

  auto properties_stringified = utils::Join(properties_string, ", ");
  auto resolved_order = ResolveIndexConfigOrder(index_query->config_, parsed_query.parameters);

  Notification index_notification(SeverityLevel::INFO);
  switch (index_query->action_) {
    case IndexQuery::Action::CREATE: {
      // Creating an index influences computed plan costs.
      index_notification.code = NotificationCode::CREATE_INDEX;
      index_notification.title =
          fmt::format("Created index on label {} on properties {}.", index_query->label_.name, properties_stringified);

      // TODO: not just storage + invalidate_plan_cache. Need a DB transaction (for replication)
      handler = [dba,
                 label,
                 properties_stringified = std::move(properties_stringified),
                 label_name = index_query->label_.name,
                 properties = std::move(properties),
                 order = resolved_order.value_or(storage::IndexOrder::ASC),
                 stopping_context = std::move(stopping_context)](Notification &index_notification) mutable {
        auto cancel_callback = make_create_index_cancel_callback(stopping_context);
        auto maybe_index_error =
            properties.empty() ? dba->CreateIndex(label, std::move(cancel_callback))
                               : dba->CreateIndex(label, std::move(properties), order, std::move(cancel_callback));
        if (!maybe_index_error) {
          auto const error_visitor = [&]<typename T>(T const &) {
            if constexpr (std::is_same_v<T, storage::IndexDefinitionError> ||
                          std::is_same_v<T, storage::IndexDefinitionConfigError> ||
                          std::is_same_v<T, storage::IndexDefinitionAlreadyExistsError>) {
              index_notification.code = NotificationCode::EXISTENT_INDEX;
              index_notification.title =
                  fmt::format("Index on label {} on properties {} already exists.", label_name, properties_stringified);
            } else if constexpr (std::is_same_v<T, storage::IndexDefinitionCancelationError>) {
              // TODO: could also be SHUTDOWN...but this is good enough for now
              throw HintedAbortError(AbortReason::TERMINATED);
            } else {
              static_assert(utils::always_false<T>, "Unhandled error type in error_visitor");
            }
          };

          std::visit(error_visitor, maybe_index_error.error());
        }
      };
      break;
    }
    case IndexQuery::Action::DROP: {
      // Creating an index influences computed plan costs.
      index_notification.code = NotificationCode::DROP_INDEX;
      index_notification.title = fmt::format("Dropped index on label {} on properties {}.",
                                             index_query->label_.name,
                                             utils::Join(properties_string, ", "));
      // TODO: not just storage + invalidate_plan_cache. Need a DB transaction (for replication)
      handler = [dba,
                 label,
                 properties_stringified = std::move(properties_stringified),
                 label_name = index_query->label_.name,
                 properties = std::move(properties),
                 order = resolved_order](Notification &index_notification) mutable {
        auto maybe_index_error =
            properties.empty() ? dba->DropIndex(label) : dba->DropIndex(label, std::move(properties), order);
        if (!maybe_index_error) {
          index_notification.code = NotificationCode::NONEXISTENT_INDEX;
          index_notification.title =
              fmt::format("Index on label {} on properties {} doesn't exist.", label_name, properties_stringified);
        }
      };
      break;
    }
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications, index_notification = std::move(index_notification)](
              AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            handler(index_notification);
            notifications->push_back(index_notification);
            return QueryHandlerResult::COMMIT;  // TODO: Will need to become COMMIT when we fix replication
          },
      .rw_type = RWType::W};
}

PreparedQuery PrepareEdgeIndexQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                    std::vector<Notification> *notifications, CurrentDB &current_db,
                                    StoppingContext stopping_context) {
  if (in_explicit_transaction) {
    throw IndexInMulticommandTxException();
  }

  if (!current_db.db_acc_->get()->config().salient.items.properties_on_edges) {
    throw EdgeIndexDisabledPropertiesOnEdgesException();
  }

  auto *index_query = utils::Downcast<EdgeIndexQuery>(parsed_query.query);
  std::function<void(Notification &)> handler;

  if (index_query->name_) {
    notifications->emplace_back(
        SeverityLevel::WARNING,
        NotificationCode::INDEX_CONSTRAINT_NAME_IGNORED,
        fmt::format("Index name '{}' is ignored. Memgraph does not support named indices.", *index_query->name_));
  }

  MG_ASSERT(current_db.db_acc_, "Index query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  MG_ASSERT(current_db.db_transactional_accessor_, "Index query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto *storage = db_acc->storage();
  auto edge_type = storage->NameToEdgeType(index_query->edge_type_.name);

  std::vector<storage::PropertyId> properties;
  std::vector<std::string> properties_string;
  properties.reserve(index_query->properties_.size());
  properties_string.reserve(index_query->properties_.size());
  for (const auto &prop : index_query->properties_) {
    properties.push_back(storage->NameToProperty(prop.name));
    properties_string.push_back(prop.name);
  }

  if (properties.size() > 1) {
    // TODO(composite_index): extend to also apply for edge type indices
    throw utils::NotYetImplemented("composite indices");
  }

  auto properties_stringified = utils::Join(properties_string, ", ");

  Notification index_notification(SeverityLevel::INFO);
  switch (index_query->action_) {
    case EdgeIndexQuery::Action::CREATE: {
      index_notification.code = NotificationCode::CREATE_INDEX;
      const auto &ix_properties = index_query->properties_;
      if (ix_properties.empty()) {
        index_notification.title = fmt::format("Created index on edge-type {}.", index_query->edge_type_.name);
      } else {
        index_notification.title = fmt::format(
            "Created index on edge-type {} on property {}.", index_query->edge_type_.name, ix_properties.front().name);
      }

      handler = [dba,
                 edge_type,
                 edge_type_name = index_query->edge_type_.name,
                 global_index = index_query->global_,
                 properties_stringified = std::move(properties_stringified),
                 properties = std::move(properties),
                 stopping_context = std::move(stopping_context)](Notification &index_notification) {
        MG_ASSERT(properties.size() <= 1U);

        const std::expected<void, storage::StorageIndexDefinitionError> maybe_index_error = std::invoke([&] {
          auto cancel_check = make_create_index_cancel_callback(stopping_context);
          if (global_index) {
            if (properties.empty()) throw utils::BasicException("Missing property for global edge index.");
            return dba->CreateGlobalEdgeIndex(properties[0], std::move(cancel_check));
          } else if (properties.empty()) {
            return dba->CreateIndex(edge_type, std::move(cancel_check));
          }
          return dba->CreateIndex(edge_type, properties[0], std::move(cancel_check));
        });

        if (!maybe_index_error) {
          auto const error_visitor = [&]<typename T>(T const &) {
            if constexpr (std::is_same_v<T, storage::IndexDefinitionError> ||
                          std::is_same_v<T, storage::IndexDefinitionConfigError> ||
                          std::is_same_v<T, storage::IndexDefinitionAlreadyExistsError>) {
              index_notification.code = NotificationCode::EXISTENT_INDEX;
              index_notification.title = fmt::format(
                  "Index on edge-type {} on properties {} already exists.", edge_type_name, properties_stringified);
            } else if constexpr (std::is_same_v<T, storage::IndexDefinitionCancelationError>) {
              // TODO: could also be SHUTDOWN...but this is good enough for now
              throw HintedAbortError(AbortReason::TERMINATED);
            } else {
              static_assert(utils::always_false<T>, "Unhandled error type in error_visitor");
            }
          };

          std::visit(error_visitor, maybe_index_error.error());
        }
      };
      break;
    }
    case EdgeIndexQuery::Action::DROP: {
      index_notification.code = NotificationCode::DROP_INDEX;
      index_notification.title = fmt::format("Dropped index on edge-type {}.", index_query->edge_type_.name);
      handler = [dba,
                 edge_type,
                 label_name = index_query->edge_type_.name,
                 global_index = index_query->global_,
                 properties_stringified = std::move(properties_stringified),
                 properties = std::move(properties)](Notification &index_notification) {
        MG_ASSERT(properties.size() <= 1U);

        const std::expected<void, storage::StorageIndexDefinitionError> maybe_index_error = std::invoke([&] {
          if (global_index) {
            if (properties.size() != 1) throw utils::BasicException("Missing property for global edge index.");
            return dba->DropGlobalEdgeIndex(properties[0]);
          }
          return properties.empty() ? dba->DropIndex(edge_type) : dba->DropIndex(edge_type, properties[0]);
        });

        if (!maybe_index_error) {
          index_notification.code = NotificationCode::NONEXISTENT_INDEX;
          index_notification.title =
              fmt::format("Index on edge-type {} on {} doesn't exist.", label_name, properties_stringified);
        }
      };
      break;
    }
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications, index_notification = std::move(index_notification)](
              AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            handler(index_notification);
            notifications->push_back(index_notification);
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::W};
}

PreparedQuery PreparePointIndexQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                     std::vector<Notification> *notifications, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw IndexInMulticommandTxException();
  }

  auto *index_query = utils::Downcast<PointIndexQuery>(parsed_query.query);
  std::function<Notification(void)> handler;

  MG_ASSERT(current_db.db_acc_, "Index query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  MG_ASSERT(current_db.db_transactional_accessor_, "Index query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto const invalidate_plan_cache = [plan_cache = db_acc->plan_cache()] {
    plan_cache->WithLock([&](auto &cache) { cache.reset(); });
  };

  auto label_name = index_query->label_.name;
  auto prop_name = index_query->property_.name;
  auto *storage = db_acc->storage();

  switch (index_query->action_) {
    case PointIndexQuery::Action::CREATE: {
      handler = [label_name = std::move(label_name),
                 prop_name = std::move(prop_name),
                 dba,
                 storage,
                 invalidate_plan_cache = std::move(invalidate_plan_cache)]() {
        Notification index_notification(SeverityLevel::INFO);
        index_notification.code = NotificationCode::CREATE_INDEX;
        index_notification.title = fmt::format("Created point index on label {}, property {}.", label_name, prop_name);

        auto label_id = storage->NameToLabel(label_name);
        auto prop_id = storage->NameToProperty(prop_name);

        auto maybe_index_error = dba->CreatePointIndex(label_id, prop_id);
        utils::OnScopeExit const invalidator(invalidate_plan_cache);

        if (!maybe_index_error) {
          index_notification.code = NotificationCode::EXISTENT_INDEX;
          index_notification.title =
              fmt::format("Point index on label {} and property {} already exists.", label_name, prop_name);
        }
        return index_notification;
      };
      break;
    }
    case PointIndexQuery::Action::DROP: {
      handler = [label_name = std::move(label_name),
                 prop_name = std::move(prop_name),
                 dba,
                 storage,
                 invalidate_plan_cache = std::move(invalidate_plan_cache)]() {
        Notification index_notification(SeverityLevel::INFO);
        index_notification.code = NotificationCode::DROP_INDEX;
        index_notification.title = fmt::format("Dropped point index on label {}, property {}.", label_name, prop_name);

        auto label_id = storage->NameToLabel(label_name);
        auto prop_id = storage->NameToProperty(prop_name);

        auto maybe_index_error = dba->DropPointIndex(label_id, prop_id);
        utils::OnScopeExit const invalidator(invalidate_plan_cache);

        if (!maybe_index_error) {
          index_notification.code = NotificationCode::NONEXISTENT_INDEX;
          index_notification.title =
              fmt::format("Point index on label {} and property {} doesn't exist.", label_name, prop_name);
        }
        return index_notification;
      };
      break;
    }
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications](AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            notifications->push_back(handler());
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::W};
}

PreparedQuery PrepareVectorIndexQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                      std::vector<Notification> *notifications, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw IndexInMulticommandTxException();
  }

  auto *vector_index_query = utils::Downcast<VectorIndexQuery>(parsed_query.query);
  std::function<Notification(void)> handler;

  MG_ASSERT(current_db.db_acc_, "Index query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  MG_ASSERT(current_db.db_transactional_accessor_, "Index query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto const invalidate_plan_cache = [plan_cache = db_acc->plan_cache()] {
    plan_cache->WithLock([&](auto &cache) { cache.reset(); });
  };

  auto index_name = vector_index_query->index_name_;
  auto label_mode = vector_index_query->label_mode_;
  std::vector<std::string> label_names;
  label_names.reserve(vector_index_query->labels_.size());
  for (const auto &label : vector_index_query->labels_) label_names.push_back(label.name);
  auto prop_name = vector_index_query->property_.name;
  auto *storage = db_acc->storage();
  const EvaluationContext evaluation_context{.timestamp = QueryTimestamp(), .parameters = parsed_query.parameters};
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context, dba};
  switch (vector_index_query->action_) {
    case VectorIndexQuery::Action::CREATE: {
      const auto vector_index_config = std::visit(
          utils::Overloaded{
              [&evaluator](const ConfigMap &config_map) { return ParseVectorIndexConfigMap(config_map, evaluator); },
              [&evaluator](Expression *expr) {
                auto config_tv = expr->Accept(evaluator);
                if (!config_tv.IsMap()) {
                  throw QueryRuntimeException("WITH CONFIG expression must evaluate to a map.");
                }
                std::map<std::string, TypedValue, std::less<>> transformed_map;
                for (const auto &[k, v] : config_tv.ValueMap()) {
                  transformed_map.emplace(std::string(k), v);
                }
                return VectorIndexConfigFromTypedMap(transformed_map);
              }},
          vector_index_query->config_);
      handler = [dba,
                 storage,
                 vector_index_config,
                 invalidate_plan_cache = std::move(invalidate_plan_cache),
                 query_parameters = std::move(parsed_query.parameters),
                 index_name = std::move(index_name),
                 label_mode,
                 label_names = std::move(label_names),
                 prop_name = std::move(prop_name)]() {
        Notification index_notification(SeverityLevel::INFO);
        index_notification.code = NotificationCode::CREATE_INDEX;
        index_notification.title = fmt::format("Created vector index {}.", index_name);
        std::vector<storage::LabelId> label_ids;
        for (const auto &name : label_names) label_ids.push_back(storage->NameToLabel(name));
        auto prop_id = storage->NameToProperty(prop_name);
        auto maybe_error = dba->CreateVectorIndex(storage::VectorIndexSpec{
            .index_name = index_name,
            .label_filter = storage::VectorLabelFilter{.mode = label_mode, .ids = std::move(label_ids)},
            .property = prop_id,
            .metric_kind = vector_index_config.metric,
            .dimension = vector_index_config.dimension,
            .resize_coefficient = vector_index_config.resize_coefficient,
            .capacity = vector_index_config.capacity,
            .scalar_kind = vector_index_config.scalar_kind,
        });
        utils::OnScopeExit const invalidator(invalidate_plan_cache);
        if (!maybe_error) {
          index_notification.title =
              fmt::format("Error while creating vector index {}, for more information check the logs.", index_name);
        }
        return index_notification;
      };
      break;
    }
    case VectorIndexQuery::Action::DROP: {
      handler = [dba, invalidate_plan_cache = std::move(invalidate_plan_cache), index_name = std::move(index_name)]() {
        Notification index_notification(SeverityLevel::INFO);
        index_notification.code = NotificationCode::DROP_INDEX;
        index_notification.title = fmt::format("Dropped vector index {}.", index_name);

        auto maybe_index_error = dba->DropVectorIndex(index_name);
        utils::OnScopeExit const invalidator(invalidate_plan_cache);
        if (!maybe_index_error) {
          index_notification.code = NotificationCode::NONEXISTENT_INDEX;
          index_notification.title = fmt::format("Vector index {} doesn't exist.", index_name);
        }
        return index_notification;
      };
      break;
    }
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications](AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            notifications->push_back(handler());
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::W};
}

PreparedQuery PrepareCreateVectorEdgeIndexQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                                std::vector<Notification> *notifications, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw IndexInMulticommandTxException();
  }

  if (!current_db.db_acc_->get()->config().salient.items.properties_on_edges) {
    throw EdgeIndexDisabledPropertiesOnEdgesException();
  }

  auto *vector_index_query = utils::Downcast<CreateVectorEdgeIndexQuery>(parsed_query.query);
  std::function<Notification(void)> handler;

  MG_ASSERT(current_db.db_acc_, "Index query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  MG_ASSERT(current_db.db_transactional_accessor_, "Index query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto const invalidate_plan_cache = [plan_cache = db_acc->plan_cache()] {
    plan_cache->WithLock([&](auto &cache) { cache.reset(); });
  };

  auto index_name = vector_index_query->index_name_;
  auto edge_type_mode = vector_index_query->edge_type_mode_;
  std::vector<std::string> edge_type_names;
  edge_type_names.reserve(vector_index_query->edge_types_.size());
  for (const auto &et : vector_index_query->edge_types_) edge_type_names.push_back(et.name);
  auto prop_name = vector_index_query->property_.name;
  auto *storage = db_acc->storage();

  const EvaluationContext evaluation_context{.timestamp = QueryTimestamp(), .parameters = parsed_query.parameters};
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context, dba};
  const auto vector_index_config = std::visit(
      utils::Overloaded{
          [&evaluator](const ConfigMap &config_map) { return ParseVectorIndexConfigMap(config_map, evaluator); },
          [&evaluator](Expression *expr) {
            auto config_tv = expr->Accept(evaluator);
            if (!config_tv.IsMap()) {
              throw QueryRuntimeException("WITH CONFIG expression must evaluate to a map.");
            }
            std::map<std::string, TypedValue, std::less<>> transformed_map;
            for (const auto &[k, v] : config_tv.ValueMap()) {
              transformed_map.emplace(std::string(k), v);
            }
            return VectorIndexConfigFromTypedMap(transformed_map);
          }},
      vector_index_query->config_);
  handler = [dba,
             storage,
             vector_index_config,
             invalidate_plan_cache = std::move(invalidate_plan_cache),
             query_parameters = std::move(parsed_query.parameters),
             index_name = std::move(index_name),
             edge_type_mode,
             edge_type_names = std::move(edge_type_names),
             prop_name = std::move(prop_name)]() {
    Notification index_notification(SeverityLevel::INFO);
    index_notification.code = NotificationCode::CREATE_INDEX;
    index_notification.title = fmt::format("Created vector edge index {}.", index_name);
    std::vector<storage::EdgeTypeId> edge_type_ids;
    for (const auto &name : edge_type_names) edge_type_ids.push_back(storage->NameToEdgeType(name));
    auto prop_id = storage->NameToProperty(prop_name);
    auto maybe_error = dba->CreateVectorEdgeIndex(storage::VectorEdgeIndexSpec{
        .index_name = index_name,
        .edge_type_filter = storage::VectorEdgeTypeFilter{.mode = edge_type_mode, .ids = std::move(edge_type_ids)},
        .property = prop_id,
        .metric_kind = vector_index_config.metric,
        .dimension = vector_index_config.dimension,
        .resize_coefficient = vector_index_config.resize_coefficient,
        .capacity = vector_index_config.capacity,
        .scalar_kind = vector_index_config.scalar_kind,
    });
    utils::OnScopeExit const invalidator(invalidate_plan_cache);
    if (!maybe_error) {
      index_notification.title =
          fmt::format("Error while creating vector edge index {}, for more information check the logs.", index_name);
    }
    return index_notification;
  };

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications](AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            notifications->push_back(handler());
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::W};
}

PreparedQuery PrepareTextIndexQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                    std::vector<Notification> *notifications, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw IndexInMulticommandTxException();
  }
  if (current_db.db_acc_->get()->storage()->GetStorageMode() == storage::StorageMode::IN_MEMORY_ANALYTICAL) {
    throw utils::BasicException("Text index is not supported in analytical storage mode.");
  }
  auto *text_index_query = utils::Downcast<TextIndexQuery>(parsed_query.query);
  std::function<void(Notification &)> handler;

  MG_ASSERT(current_db.db_acc_, "Text index query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  MG_ASSERT(current_db.db_transactional_accessor_, "Text index query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto *storage = db_acc->storage();
  auto label_name = text_index_query->label_.name;
  auto label_id = storage->NameToLabel(label_name);
  auto &index_name = text_index_query->index_name_;
  auto property_ids = text_index_query->properties_ |
                      rv::transform([&](const auto &property) { return storage->NameToProperty(property.name); }) |
                      r::to_vector;

  Notification index_notification(SeverityLevel::INFO);
  switch (text_index_query->action_) {
    case TextIndexQuery::Action::CREATE: {
      index_notification.code = NotificationCode::CREATE_INDEX;
      index_notification.title = fmt::format("Created text index on label {}.", label_name);
      handler = [dba, label_id, index_name, label_name = std::move(label_name), property_ids = std::move(property_ids)](
                    Notification &index_notification) {
        auto maybe_error = dba->CreateTextIndex(storage::TextIndexSpec{index_name, label_id, property_ids});
        if (!maybe_error) {
          index_notification.code = NotificationCode::EXISTENT_INDEX;
          index_notification.title =
              fmt::format("Text index on label {} with name {} already exists.", label_name, index_name);
        }
      };
      break;
    }
    case TextIndexQuery::Action::DROP: {
      index_notification.code = NotificationCode::DROP_INDEX;
      index_notification.title = fmt::format("Dropped text index {}.", index_name);
      handler = [dba, index_name](Notification &index_notification) {
        auto maybe_error = dba->DropTextIndex(index_name);
        if (!maybe_error) {
          index_notification.code = NotificationCode::NONEXISTENT_INDEX;
          index_notification.title = fmt::format("Text index with name {} doesn't exist.", index_name);
        }
      };
      break;
    }
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications, index_notification = std::move(index_notification)](
              AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            handler(index_notification);
            notifications->push_back(index_notification);
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::W};
}

PreparedQuery PrepareCreateTextEdgeIndexQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                              std::vector<Notification> *notifications, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw IndexInMulticommandTxException();
  }

  if (current_db.db_acc_->get()->storage()->GetStorageMode() == storage::StorageMode::IN_MEMORY_ANALYTICAL) {
    throw utils::BasicException("Text index is not supported in analytical storage mode.");
  }

  if (!current_db.db_acc_->get()->config().salient.items.properties_on_edges) {
    throw EdgeIndexDisabledPropertiesOnEdgesException();
  }

  auto *text_edge_index_query = utils::Downcast<CreateTextEdgeIndexQuery>(parsed_query.query);
  std::function<void(Notification &)> handler;

  MG_ASSERT(current_db.db_acc_, "Text index query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  MG_ASSERT(current_db.db_transactional_accessor_, "Text index query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto *storage = db_acc->storage();
  const auto edge_type_id = storage->NameToEdgeType(text_edge_index_query->edge_type_.name);
  const auto &index_name = text_edge_index_query->index_name_;
  auto property_ids = text_edge_index_query->properties_ |
                      rv::transform([&](const auto &property) { return storage->NameToProperty(property.name); }) |
                      r::to_vector;
  Notification index_notification(SeverityLevel::INFO);
  index_notification.code = NotificationCode::CREATE_INDEX;
  index_notification.title = fmt::format("Created text index on label {}.", text_edge_index_query->edge_type_.name);
  handler = [dba,
             edge_type_id,
             index_name,
             edge_type_name = std::move(text_edge_index_query->edge_type_.name),
             property_ids = std::move(property_ids)](Notification &index_notification) {
    auto maybe_error = dba->CreateTextEdgeIndex(storage::TextEdgeIndexSpec{index_name, edge_type_id, property_ids});
    if (!maybe_error) {
      index_notification.code = NotificationCode::EXISTENT_INDEX;
      index_notification.title =
          fmt::format("Text index on label {} with name {} already exists.", edge_type_name, index_name);
    }
  };

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications, index_notification = std::move(index_notification)](
              AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            handler(index_notification);
            notifications->push_back(index_notification);
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::W};
}

PreparedQuery PrepareDropAllIndexesQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                         std::vector<Notification> *notifications, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw IndexInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Drop all indexes query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  std::function<void(Notification &)> handler;

  MG_ASSERT(current_db.db_transactional_accessor_, "Drop all indexes query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto const invalidate_plan_cache = [plan_cache = db_acc->plan_cache()] {
    plan_cache->WithLock([&](auto &cache) { cache.reset(); });
  };

  Notification index_notification(SeverityLevel::INFO);
  index_notification.code = NotificationCode::DROP_INDEX;
  index_notification.title = "Dropped all indexes.";

  handler = [dba, invalidate_plan_cache = std::move(invalidate_plan_cache)](Notification & /**/) {
    utils::OnScopeExit const invalidator(invalidate_plan_cache);
    dba->DropAllIndexes();
  };

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications, index_notification = std::move(index_notification)](
              AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            handler(index_notification);
            notifications->push_back(index_notification);
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::W};
}

PreparedQuery PrepareDropAllConstraintsQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                             std::vector<Notification> *notifications, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw ConstraintInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Drop all constraints query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  std::function<void(Notification &)> handler;

  MG_ASSERT(current_db.db_transactional_accessor_, "Drop all constraints query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto const invalidate_plan_cache = [plan_cache = db_acc->plan_cache()] {
    plan_cache->WithLock([&](auto &cache) { cache.reset(); });
  };

  Notification constraint_notification(SeverityLevel::INFO);
  constraint_notification.code = NotificationCode::DROP_CONSTRAINT;
  constraint_notification.title = "Dropped all constraints.";

  handler = [dba, invalidate_plan_cache = std::move(invalidate_plan_cache)](Notification & /**/) {
    utils::OnScopeExit const invalidator(invalidate_plan_cache);
    dba->DropAllConstraints();
  };

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications, constraint_notification = std::move(constraint_notification)](
              AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            handler(constraint_notification);
            notifications->push_back(constraint_notification);
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareReloadSSLQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                    std::vector<Notification> *notifications, InterpreterContext *interpreter_context) {
  if (in_explicit_transaction) {
    throw ReloadSSLMulticommandTxException();
  }

  auto *reload_query = utils::Downcast<ReloadSSLQuery>(parsed_query.query);

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [interpreter_context, notifications, action_type = reload_query->type_](
              AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            if (action_type == ReloadSSLQuery::Type::BOLT_SERVER) {
              if (auto const res = interpreter_context->bolt_server_context_->reload(); !res.has_value()) {
                throw QueryRuntimeException(res.error().msg);
              }
              notifications->emplace_back(
                  SeverityLevel::INFO, NotificationCode::RELOAD_SSL, "Reloaded TLS on Bolt server");
            } else {
#ifdef MG_ENTERPRISE
              if (!license::global_license_checker.IsEnterpriseValidFast()) {
                throw QueryRuntimeException(license::LicenseCheckErrorToString(
                    license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "RELOAD TLS"));
              }

              // Two-phase commit across the three TLS "kingdoms" on this node:
              //   1. ClusterServerSsl  — every Memgraph cluster-TLS server context (replication,
              //      data-instance management, coordinator-instance management) reads through it.
              //   2. ClusterClientSsl  — every Memgraph cluster-TLS client context (replication,
              //      peer-coordinator, peer data-instance) reads through it.
              //   3. CoordinatorCertReloader — NuRaft's server+client SSL_CTXs, whose cert
              //      hot-swap is done via the SSL_CTX_set_cert_cb path because NuRaft owns the
              //      contexts itself.
              //
              // Each Prepare() builds a candidate from disk into scratch space without touching
              // live state. We only Commit (atomic-store) after every Prepare succeeds, so an
              // unparseable cert/key/CA file leaves the cluster on the previous good state.
              auto srv_prep = communication::ClusterServerSsl::Instance().Prepare();
              if (!srv_prep.has_value()) {
                throw QueryRuntimeException("cluster server TLS: " + srv_prep.error().msg);
              }

              auto cli_prep = communication::ClusterClientSsl::Instance().Prepare();
              if (!cli_prep.has_value()) {
                throw QueryRuntimeException("cluster client TLS: " + cli_prep.error().msg);
              }

              auto raft_prep = coordination::CoordinatorCertReloader::Instance().Prepare();
              if (!raft_prep.has_value()) {
                throw QueryRuntimeException("NuRaft TLS: " + raft_prep.error().msg);
              }

              // All prepares succeeded. Every Commit is now a pure atomic store of an
              // already-built snapshot (NuRaft included — it applies cert+key+CA per-connection
              // via SSL_set1_verify_cert_store, so it no longer mutates a shared SSL_CTX). None
              // can fail, so commit order is irrelevant.
              communication::ClusterServerSsl::Instance().Commit(std::move(*srv_prep));
              communication::ClusterClientSsl::Instance().Commit(std::move(*cli_prep));
              coordination::CoordinatorCertReloader::Instance().Commit(std::move(*raft_prep));
              notifications->emplace_back(
                  SeverityLevel::INFO, NotificationCode::RELOAD_SSL, "Reloaded TLS for intra-cluster communication");

#else
              throw QueryRuntimeException("RELOAD INTRA_CLUSTER TLS cannot be invoked in the community build");
#endif
            }

            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::NONE};
}

#ifdef MG_ENTERPRISE
PreparedQuery PrepareTtlQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                              std::vector<Notification> *notifications, CurrentDB &current_db,
                              InterpreterContext *interpreter_context) {
  if (!license::global_license_checker.IsEnterpriseValidFast()) {
    throw QueryRuntimeException(
        license::LicenseCheckErrorToString(license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "TTL"));
  }

  // Ensure TTL operations are only performed on MAIN instance
  EnsureMainInstance(interpreter_context, "TTL operations");

  if (in_explicit_transaction) {
    throw TtlInMulticommandTxException();
  }

  auto *ttl_query = utils::Downcast<TtlQuery>(parsed_query.query);
  std::function<void(Notification &)> handler;

  MG_ASSERT(current_db.db_acc_, "Time to live query expects a current DB");
  auto db_acc = *current_db.db_acc_;
  MG_ASSERT(current_db.db_transactional_accessor_, "Time to live query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  Notification notification(SeverityLevel::INFO);
  switch (ttl_query->type_) {
    case TtlQuery::Type::START: {
      handler = [db_acc = std::move(db_acc), dba](Notification &notification) mutable {
        dba->StartTtl();
        notification.code = NotificationCode::ENABLE_TTL;
        notification.title = fmt::format("Starting time-to-live worker. Will be executed");
      };
      break;
    }
    case TtlQuery::Type::CONFIGURE: {
      auto evaluation_context = EvaluationContext{.timestamp = QueryTimestamp(), .parameters = parsed_query.parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
      try {
        std::string info;
        std::string period;
        if (ttl_query->period_) {
          auto ttl_period = ttl_query->period_->Accept(evaluator);
          period = ttl_period.ValueString();
        }
        std::string start_time;
        if (ttl_query->specific_time_) {
          auto ttl_start_time = ttl_query->specific_time_->Accept(evaluator);
          start_time = ttl_start_time.ValueString();
        }
        const bool run_edge_ttl = db_acc->config().salient.items.properties_on_edges;
        auto ttl_info = storage::ttl::TtlInfo{period, start_time, run_edge_ttl};
        // TTL could already be configured; use the present config if no user-defined config
        info = "Starting time-to-live worker. Will be executed";
        if (ttl_info)
          info += ttl_info.ToString();
        else {
          // Get current TTL config through DbAccessor
          auto current_ttl_config = dba->GetTtlConfig();
          if (current_ttl_config) info += current_ttl_config.ToString();
        }

        handler =
            [db_acc = std::move(db_acc), dba, ttl_info, info = std::move(info)](Notification &notification) mutable {
              dba->ConfigureTtl(ttl_info);
              dba->StartTtl();
              notification.code = NotificationCode::ENABLE_TTL;
              notification.title = info;
            };
      } catch (const storage::ttl::TtlException &e) {
        throw utils::BasicException(e.what());
      }
      break;
    }
    case TtlQuery::Type::DISABLE: {
      handler = [db_acc = std::move(db_acc), dba](Notification &notification) mutable {
        dba->DisableTtl();
        notification.code = NotificationCode::DISABLE_TTL;
        notification.title = fmt::format("Disabled time-to-live feature.");
      };
      break;
    }
    case TtlQuery::Type::STOP: {
      handler = [db_acc = std::move(db_acc), dba](Notification &notification) mutable {
        dba->StopTtl();
        notification.code = NotificationCode::STOP_TTL;
        notification.title = fmt::format("Stopped time-to-live worker.");
      };
      break;
    }
    default: {
      DMG_ASSERT(false, "Unknown ttl query type");
    }
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), notifications, notification = std::move(notification)](
              AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable {
            handler(notification);
            notifications->push_back(notification);
            return QueryHandlerResult::COMMIT;  // TODO: Will need to become COMMIT when we fix replication
          },
      .rw_type = RWType::NONE};
}
#endif

PreparedQuery PrepareAuthQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                               InterpreterContext *interpreter_context, Interpreter &interpreter,
                               std::optional<memgraph::dbms::DatabaseAccess> db_acc,
                               std::vector<Notification> *notifications) {
  auto *auth_query = utils::Downcast<AuthQuery>(parsed_query.query);

  if (auth_query->uses_deprecated_deny_database_from_) {
    notifications->emplace_back(SeverityLevel::WARNING,
                                NotificationCode::DEPRECATED_QUERY,
                                "DENY DATABASE ... FROM is deprecated since Memgraph 3.15 and will stop working in a "
                                "later release, no earlier than 3.16. Use DENY DATABASE <name> TO <user_or_role> "
                                "instead.");
  }

  // The transaction is created here, on the first auth statement, rather than at BEGIN: a transaction is only known
  // to be an auth one once a statement has classified it, and one that only ever runs data queries must not pay for
  // auth machinery it never uses.
  //
  // BEGIN opened a data accessor speculatively. An auth transaction will never use it, and leaving it open would
  // make COMMIT take the data path instead of flushing the auth overlay, so release it here. TxMode::Auth then
  // rejects any later data query in this transaction, so nothing can want it back.
  if (in_explicit_transaction) {
    interpreter.EnsureAuthTransaction();
    interpreter.current_db_.CleanupDBTransaction(true);
  }

  // Special case for auth queries that don't require any privileges (those that work on the current user only)
  auto target_db = std::string{dbms::kSystemDB};
  if (auth_query->action_ == AuthQuery::Action::SHOW_CURRENT_USER ||
      auth_query->action_ == AuthQuery::Action::SHOW_CURRENT_ROLE ||
      auth_query->action_ == AuthQuery::Action::CHANGE_PASSWORD) {
    target_db = db_acc ? db_acc->get()->name() : "";
  }

  auto callback =
      HandleAuthQuery(auth_query, interpreter_context, parsed_query.parameters, interpreter, std::move(db_acc));

  return PreparedQuery{.header = std::move(callback.header),
                       .privileges = std::move(parsed_query.required_privileges),
                       .query_handler = [handler = std::move(callback.fn),
                                         runtime_notifications = std::move(callback.notifications_ptr),
                                         notifications,
                                         pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](  // NOLINT
                                            AnyStream *stream,
                                            std::optional<int>
                                                n) mutable -> std::optional<QueryHandlerResult> {
                         if (!pull_plan) {
                           auto results = handler();
                           if (runtime_notifications) {
                             for (auto &notif : *runtime_notifications) {
                               notifications->emplace_back(std::move(notif));
                             }
                           }
                           pull_plan = std::make_shared<PullPlanVector>(std::move(results));
                         }

                         if (pull_plan->Pull(stream, n)) {
                           return QueryHandlerResult::COMMIT;
                         }
                         return std::nullopt;
                       },
                       .rw_type = RWType::NONE,
                       .db = target_db};
}

PreparedQuery PrepareReplicationQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                      std::vector<Notification> *notifications,
                                      ReplicationQueryHandler &replication_query_handler, CurrentDB & /*current_db*/,
                                      const InterpreterConfig &config
#ifdef MG_ENTERPRISE
                                      ,
                                      coordination::CoordinatorState *coordinator_state
#endif
) {
  if (in_explicit_transaction) {
    throw ReplicationModificationInMulticommandTxException();
  }

  auto *replication_query = utils::Downcast<ReplicationQuery>(parsed_query.query);
  auto callback = HandleReplicationQuery(replication_query,
                                         parsed_query.parameters,
                                         replication_query_handler,
                                         config,
                                         notifications
#ifdef MG_ENTERPRISE
                                         ,
                                         coordinator_state
#endif
  );

  return PreparedQuery{
      .header = callback.header,
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .db = std::string(dbms::kSystemDB)};
  // False positive report for the std::make_shared above
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks)
}

PreparedQuery PrepareReplicationInfoQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                          ReplicationQueryHandler &replication_query_handler) {
  if (in_explicit_transaction) {
    throw ReplicationModificationInMulticommandTxException();
  }

  auto *replication_query = utils::Downcast<ReplicationInfoQuery>(parsed_query.query);
  auto callback = HandleReplicationInfoQuery(replication_query, replication_query_handler);

  return PreparedQuery{
      .header = callback.header,
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .priority = utils::Priority::HIGH};
  // False positive report for the std::make_shared above
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks)
}

#ifdef MG_ENTERPRISE
PreparedQuery PrepareCoordinatorQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                      std::vector<Notification> *notifications,
                                      coordination::CoordinatorState &coordinator_state,
                                      const InterpreterConfig &config) {
  if (in_explicit_transaction) {
    throw CoordinatorModificationInMulticommandTxException();
  }

  auto *coordinator_query = utils::Downcast<CoordinatorQuery>(parsed_query.query);
  auto callback = HandleCoordinatorQuery(coordinator_query, parsed_query.parameters, &coordinator_state, notifications);

  return PreparedQuery{
      .header = callback.header,
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) [[likely]] {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
  // False positive report for the std::make_shared above
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks)
}
#endif

PreparedQuery PrepareLockPathQuery(ParsedQuery parsed_query, bool in_explicit_transaction, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw LockPathModificationInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Lock Path query expects a current DB");
  storage::Storage *storage = current_db.db_acc_->get()->storage();

  auto *lock_path_query = utils::Downcast<LockPathQuery>(parsed_query.query);

  return PreparedQuery{
      .header = {"STATUS"},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [storage, action = lock_path_query->action_](
                           AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
        auto *mem_storage = static_cast<storage::InMemoryStorage *>(storage);
        std::vector<std::vector<TypedValue>> status;
        std::string res;

        switch (action) {
          case LockPathQuery::Action::LOCK_PATH: {
            const auto lock_success = mem_storage->LockPath();
            if (!lock_success) [[unlikely]] {
              throw QueryRuntimeException("Failed to lock the data directory");
            }
            res = lock_success.value() ? "Data directory is now locked." : "Data directory is already locked.";
            break;
          }
          case LockPathQuery::Action::UNLOCK_PATH: {
            const auto unlock_success = mem_storage->UnlockPath();
            if (!unlock_success) [[unlikely]] {
              throw QueryRuntimeException("Failed to unlock the data directory");
            }
            res = unlock_success.value() ? "Data directory is now unlocked." : "Data directory is already unlocked.";
            break;
          }
          case LockPathQuery::Action::STATUS: {
            const auto locked_status = mem_storage->IsPathLocked();
            if (!locked_status) [[unlikely]] {
              throw QueryRuntimeException("Failed to access the data directory");
            }
            res = locked_status.value() ? "Data directory is locked." : "Data directory is unlocked.";
            break;
          }
        }

        status.emplace_back(std::vector<TypedValue>{TypedValue(res)});
        auto pull_plan = std::make_shared<PullPlanVector>(std::move(status));
        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareFreeMemoryQuery(ParsedQuery parsed_query, bool in_explicit_transaction, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw FreeMemoryModificationInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Free Memory query expects a current DB");
  storage::Storage *storage = current_db.db_acc_->get()->storage();

  return PreparedQuery{.header = {},
                       .privileges = std::move(parsed_query.required_privileges),
                       .query_handler = [storage](AnyStream * /*stream*/,
                                                  std::optional<int> /*n*/) -> std::optional<QueryHandlerResult> {
                         storage->FreeMemory();
                         memory::PurgeUnusedMemory();
                         return QueryHandlerResult::COMMIT;
                       },
                       .rw_type = RWType::NONE};
}

PreparedQuery PrepareShowConfigQuery(ParsedQuery parsed_query, bool in_explicit_transaction) {
  if (in_explicit_transaction) {
    throw ShowConfigModificationInMulticommandTxException();
  }

  auto callback = HandleConfigQuery();

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) [[unlikely]] {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .priority = utils::Priority::HIGH};
}

PreparedQuery PrepareShowQueryCallableMappingsQuery(ParsedQuery parsed_query, bool in_explicit_transaction) {
  if (in_explicit_transaction) {
    throw ShowQueryCallableMappingsInMulticommandTxException();
  }

  auto callback = HandleQueryCallableMappingsQuery();

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) [[unlikely]] {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .priority = utils::Priority::HIGH};
}

TriggerEventType ToTriggerEventType(const TriggerQuery::EventType event_type) {
  switch (event_type) {
    case TriggerQuery::EventType::ANY:
      return TriggerEventType::ANY;

    case TriggerQuery::EventType::CREATE:
      return TriggerEventType::CREATE;

    case TriggerQuery::EventType::VERTEX_CREATE:
      return TriggerEventType::VERTEX_CREATE;

    case TriggerQuery::EventType::EDGE_CREATE:
      return TriggerEventType::EDGE_CREATE;

    case TriggerQuery::EventType::DELETE:
      return TriggerEventType::DELETE;

    case TriggerQuery::EventType::VERTEX_DELETE:
      return TriggerEventType::VERTEX_DELETE;

    case TriggerQuery::EventType::EDGE_DELETE:
      return TriggerEventType::EDGE_DELETE;

    case TriggerQuery::EventType::UPDATE:
      return TriggerEventType::UPDATE;

    case TriggerQuery::EventType::VERTEX_UPDATE:
      return TriggerEventType::VERTEX_UPDATE;

    case TriggerQuery::EventType::EDGE_UPDATE:
      return TriggerEventType::EDGE_UPDATE;
  }
}

Callback CreateTrigger(TriggerQuery *trigger_query, const storage::ExternalPropertyValue::map_t &user_parameters,
                       TriggerStore *trigger_store, InterpreterContext *interpreter_context, DbAccessor *dba,
                       std::shared_ptr<QueryUserOrRole> user_or_role, const std::string &db_name,
                       metrics::DatabaseMetricHandles &metric_handles) {
  // A DEFINER trigger runs as its owner, which is persisted by name; the internal system user has none to persist.
  if (trigger_query->privilege_context_ == TriggerPrivilegeContext::DEFINER && user_or_role->IsInternalSystemUser()) {
    throw QueryRuntimeException(
        "The internal system user can't own a SECURITY DEFINER trigger. Create it with SECURITY INVOKER, or as a "
        "named user.");
  }
  // Make a copy of the user and pass it to the subsystem
  auto owner = interpreter_context->auth_checker->GenQueryUser(user_or_role->username(), user_or_role->rolenames());
  return {.header = {},
          // NOLINTNEXTLINE(bugprone-exception-escape)
          .fn = [trigger_name = std::move(trigger_query->trigger_name_),
                 trigger_statement = std::move(trigger_query->statement_),
                 event_type = trigger_query->event_type_,
                 before_commit = trigger_query->before_commit_,
                 trigger_store,
                 interpreter_context,
                 dba,
                 user_parameters,
                 owner = std::move(owner),
                 db_name,
                 privilege_context = trigger_query->privilege_context_,
                 metric_handles]() mutable -> std::vector<std::vector<TypedValue>> {
            trigger_store->AddTrigger(std::move(trigger_name),
                                      trigger_statement,
                                      user_parameters,
                                      ToTriggerEventType(event_type),
                                      before_commit ? TriggerPhase::BEFORE_COMMIT : TriggerPhase::AFTER_COMMIT,
                                      &interpreter_context->ast_cache,
                                      dba,
                                      interpreter_context->config.query,
                                      std::move(owner),
                                      db_name,
                                      privilege_context,
                                      interpreter_context->parameters);
            metric_handles.triggers_created.Increment();
            return {};
          }};
}

Callback DropTrigger(TriggerQuery *trigger_query, TriggerStore *trigger_store) {
  return {.header = {},
          .fn = [trigger_name = std::move(trigger_query->trigger_name_),
                 trigger_store]() -> std::vector<std::vector<TypedValue>> {
            trigger_store->DropTrigger(trigger_name);
            return {};
          }};
}

Callback ShowTriggers(TriggerStore *trigger_store) {
  return {.header = {"trigger name", "statement", "privilege context", "event type", "phase", "owner"},
          .fn = [trigger_store] {
            std::vector<std::vector<TypedValue>> results;
            auto trigger_infos = trigger_store->GetTriggerInfo();
            results.reserve(trigger_infos.size());
            for (auto &trigger_info : trigger_infos) {
              std::vector<TypedValue> typed_trigger_info;
              typed_trigger_info.reserve(5);
              typed_trigger_info.emplace_back(std::move(trigger_info.name));
              typed_trigger_info.emplace_back(std::move(trigger_info.statement));
              typed_trigger_info.emplace_back(
                  trigger_info.privilege_context == TriggerPrivilegeContext::INVOKER ? "INVOKER" : "DEFINER");
              typed_trigger_info.emplace_back(TriggerEventTypeToString(trigger_info.event_type));
              typed_trigger_info.emplace_back(trigger_info.phase == TriggerPhase::BEFORE_COMMIT ? "BEFORE COMMIT"
                                                                                                : "AFTER COMMIT");
              typed_trigger_info.emplace_back(trigger_info.owner.has_value() ? TypedValue{*trigger_info.owner}
                                                                             : TypedValue{});

              results.push_back(std::move(typed_trigger_info));
            }

            return results;
          }};
}

PreparedQuery PrepareTriggerQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                  std::vector<Notification> *notifications, CurrentDB &current_db,
                                  InterpreterContext *interpreter_context,
                                  std::shared_ptr<QueryUserOrRole> user_or_role) {
  if (in_explicit_transaction) {
    throw TriggerModificationInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Trigger query expects a current DB");
  TriggerStore *trigger_store = current_db.db_acc_->get()->trigger_store();

  auto *trigger_query = utils::Downcast<TriggerQuery>(parsed_query.query);
  MG_ASSERT(trigger_query);

  // Only CREATE TRIGGER opens a storage accessor (READ, to plan the statement); SHOW/DROP TRIGGER
  // are classified NO_ACCESS, so no execution accessor exists for them.
  DbAccessor *dba = nullptr;
  if (trigger_query->action_ == TriggerQuery::Action::CREATE_TRIGGER) {
    MG_ASSERT(current_db.execution_db_accessor_, "CREATE TRIGGER expects a current DB transaction");
    dba = &*current_db.execution_db_accessor_;
  }

  std::optional<Notification> trigger_notification;

  auto *metric_handles = current_db.db_acc_->get()->metric_handles();
  auto callback = std::invoke([trigger_query,
                               trigger_store,
                               interpreter_context,
                               dba,
                               user_parameters = parsed_query.user_parameters,
                               owner = std::move(user_or_role),
                               &trigger_notification,
                               metric_handles,
                               db_name = current_db.db_acc_->get()->name()]() mutable {
    switch (trigger_query->action_) {
      case TriggerQuery::Action::CREATE_TRIGGER:
        trigger_notification.emplace(SeverityLevel::INFO,
                                     NotificationCode::CREATE_TRIGGER,
                                     fmt::format("Created trigger {}.", trigger_query->trigger_name_));
        return CreateTrigger(trigger_query,
                             user_parameters,
                             trigger_store,
                             interpreter_context,
                             dba,
                             std::move(owner),
                             db_name,
                             *metric_handles);
      case TriggerQuery::Action::DROP_TRIGGER:
        trigger_notification.emplace(SeverityLevel::INFO,
                                     NotificationCode::DROP_TRIGGER,
                                     fmt::format("Dropped trigger {}.", trigger_query->trigger_name_));
        return DropTrigger(trigger_query, trigger_store);
      case TriggerQuery::Action::SHOW_TRIGGERS:
        return ShowTriggers(trigger_store);
    }
  });

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn),
                        pull_plan = std::shared_ptr<PullPlanVector>{nullptr},
                        trigger_notification = std::move(trigger_notification),
                        notifications](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          if (trigger_notification) {
            notifications->push_back(std::move(*trigger_notification));
          }
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
  // False positive report for the std::make_shared above
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks)
}

PreparedQuery PrepareStreamQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                 std::vector<Notification> *notifications, CurrentDB &current_db,
                                 InterpreterContext *interpreter_context,
                                 std::shared_ptr<QueryUserOrRole> user_or_role) {
  if (in_explicit_transaction) {
    throw StreamQueryInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Stream query expects a current DB");
  auto &db_acc = *current_db.db_acc_;

  auto *stream_query = utils::Downcast<StreamQuery>(parsed_query.query);
  MG_ASSERT(stream_query);
  auto callback = HandleStreamQuery(
      stream_query, parsed_query.parameters, db_acc, interpreter_context, std::move(user_or_role), notifications);

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
  // False positive report for the std::make_shared above
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks)
}

constexpr auto ToStorageIsolationLevel(const IsolationLevelQuery::IsolationLevel isolation_level) noexcept {
  switch (isolation_level) {
    case IsolationLevelQuery::IsolationLevel::SNAPSHOT_ISOLATION:
      return storage::IsolationLevel::SNAPSHOT_ISOLATION;
    case IsolationLevelQuery::IsolationLevel::READ_COMMITTED:
      return storage::IsolationLevel::READ_COMMITTED;
    case IsolationLevelQuery::IsolationLevel::READ_UNCOMMITTED:
      return storage::IsolationLevel::READ_UNCOMMITTED;
  }
}

/// @throw OnDiskStorageModeRemovedException if the query names the withdrawn on-disk mode, which
/// the grammar still accepts so that an upgrader is told it is gone.
constexpr auto ToStorageMode(const StorageModeQuery::StorageMode storage_mode) {
  switch (storage_mode) {
    case StorageModeQuery::StorageMode::IN_MEMORY_TRANSACTIONAL:
      return storage::StorageMode::IN_MEMORY_TRANSACTIONAL;
    case StorageModeQuery::StorageMode::IN_MEMORY_ANALYTICAL:
      return storage::StorageMode::IN_MEMORY_ANALYTICAL;
    case StorageModeQuery::StorageMode::ON_DISK_TRANSACTIONAL:
      throw OnDiskStorageModeRemovedException();
  }
}

PreparedQuery PrepareIsolationLevelQuery(ParsedQuery parsed_query, const bool in_explicit_transaction,
                                         CurrentDB &current_db, Interpreter *interpreter) {
  if (in_explicit_transaction) {
    throw IsolationLevelModificationInMulticommandTxException();
  }

  auto *isolation_level_query = utils::Downcast<IsolationLevelQuery>(parsed_query.query);
  MG_ASSERT(isolation_level_query);

  const auto isolation_level = ToStorageIsolationLevel(isolation_level_query->isolation_level_);
  MG_ASSERT(current_db.db_acc_, "Storage Isolation Level query expects a current DB");
  storage::Storage *storage = current_db.db_acc_->get()->storage();
  if (storage->GetStorageMode() == storage::StorageMode::IN_MEMORY_ANALYTICAL) {
    throw IsolationLevelModificationInAnalyticsException();
  }

  std::function<void()> callback;
  switch (isolation_level_query->isolation_level_scope_) {
    case IsolationLevelQuery::IsolationLevelScope::GLOBAL: {
      callback = [storage, isolation_level] {
        if (auto res = storage->SetIsolationLevel(isolation_level); !res.has_value()) {
          throw utils::BasicException("Failed setting global isolation level");
        }
      };
      break;
    }
    case IsolationLevelQuery::IsolationLevelScope::SESSION: {
      callback = [interpreter, isolation_level] { interpreter->SetSessionIsolationLevel(isolation_level); };
      break;
    }
    case IsolationLevelQuery::IsolationLevelScope::NEXT: {
      callback = [interpreter, isolation_level] { interpreter->SetNextTransactionIsolationLevel(isolation_level); };
      break;
    }
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback = std::move(callback)](AnyStream * /*stream*/,
                                                        std::optional<int> /*n*/) -> std::optional<QueryHandlerResult> {
        callback();
        return QueryHandlerResult::COMMIT;
      },
      .rw_type = RWType::NONE};
}

Callback DropGraph(memgraph::dbms::DatabaseAccess &db, DbAccessor *dba) {
  Callback callback;
  callback.fn = [&db, dba]() mutable {
    auto storage_mode = db->GetStorageMode();
    if (storage_mode != storage::StorageMode::IN_MEMORY_ANALYTICAL) {
      throw utils::BasicException(
          "Drop graph can only be used in the analytical mode. Switch to analytical mode by executing 'STORAGE MODE "
          "IN_MEMORY_ANALYTICAL'");
    }
    dba->DropGraph();

    auto *trigger_store = db->trigger_store();
    trigger_store->DropAll();

    auto *streams = db->streams();
    streams->DropAll();

    auto &ttl = db->ttl();
    ttl.Disable();

    return std::vector<std::vector<TypedValue>>();
  };

  return callback;
}

bool ActiveTransactionsExist(InterpreterContext *interpreter_context) {
  bool exists_active_transaction = interpreter_context->interpreters.WithLock([](const auto &interpreters_) {
    return std::ranges::any_of(interpreters_, [](const auto &interpreter) {
      return interpreter->transaction_status_.load() != TransactionStatus::IDLE;
    });
  });
  return exists_active_transaction;
}

// foreign_db_view(), not name(), is required: this runs on a foreign thread with no verifier held.
// db_marked_for_deletion is the authoritative Gatekeeper flag, not inferred from a handler-map lookup.
struct ActiveUserInfo {
  Interpreter::SessionInfo session_info;
  std::string db_name;
  bool db_marked_for_deletion{false};
};

std::vector<ActiveUserInfo> GetActiveUsersInfo(InterpreterContext *interpreter_context) {
  std::vector<ActiveUserInfo> active_users = interpreter_context->interpreters.WithLock([](const auto &interpreters_) {
    std::vector<ActiveUserInfo> info;
    info.reserve(interpreters_.size());
    for (const auto &interpreter : interpreters_) {
      // Not an atomic snapshot: db and user come from separate locked reads, so they may skew -- ok here.
      auto db_view = interpreter->current_db_.foreign_db_view();
      auto session_info = interpreter->GetSessionInfoSnapshot();
      info.push_back({std::move(session_info), std::move(db_view.name), db_view.marked_for_deletion});
    }

    return info;
  });

  return active_users;
}

PreparedQuery PrepareStorageModeQuery(ParsedQuery parsed_query, const bool in_explicit_transaction,
                                      CurrentDB &current_db, InterpreterContext *interpreter_context) {
  if (in_explicit_transaction) {
    throw StorageModeModificationInMulticommandTxException();
  }
  MG_ASSERT(current_db.db_acc_, "Storage Mode query expects a current DB");
  memgraph::dbms::DatabaseAccess &db_acc = *current_db.db_acc_;

  auto *storage_mode_query = utils::Downcast<StorageModeQuery>(parsed_query.query);
  MG_ASSERT(storage_mode_query);
  const auto requested_mode = ToStorageMode(storage_mode_query->storage_mode_);

#ifdef MG_ENTERPRISE
  // A request for the current mode replaces nothing. Re-checked under the exclusive hold the switch takes, since a
  // branch can appear after this check.
  if (requested_mode != db_acc->storage()->GetStorageMode()) {
    ThrowIfBranchesExist(*db_acc.get(), "switch storage mode", kReplacesBranchData);
  }
#endif

  std::function<void()> callback;

#ifdef MG_ENTERPRISE
  if (interpreter_context->coordinator_state_ && interpreter_context->coordinator_state_->IsDataInstance() &&
      requested_mode == storage::StorageMode::IN_MEMORY_ANALYTICAL) {
    // Analytical writes bypass the WAL, so a data instance may only enter analytical mode when it is the
    // MAIN and nothing replicates from it. Instance-wide and advisory: replicas can still appear before
    // SetStorageMode stores the mode, which is why that store re-checks under the clients' own lock.
    auto const locked_repl_state = interpreter_context->repl_state->ReadLock();
    if (!locked_repl_state->IsMain()) {
      throw QueryRuntimeException(
          "Only the MAIN data instance can use analytical mode. A REPLICA receives replicated writes, which analytical "
          "mode cannot apply.");
    }
    if (auto const &replicas = locked_repl_state->GetMainRole().registered_replicas_; !replicas.empty()) {
      auto const names = replicas | std::views::transform([](auto const &replica) { return replica.name_; }) |
                         std::ranges::to<std::vector<std::string>>();
      throw QueryRuntimeException(
          "Cannot switch to analytical mode while replicas are registered ({}). Analytical writes are not replicated, "
          "so unregister every replica from the cluster first and register them back after switching to "
          "IN_MEMORY_TRANSACTIONAL.",
          utils::Join(names, ", "));
    }
  }
#endif

  {
    // TODO: this needs to be filtered to just db_acc->storage()
    if (ActiveTransactionsExist(interpreter_context)) {
      spdlog::info(
          "Storage mode will be modified when there are no other active transactions. Check the status of the "
          "transactions using 'SHOW TRANSACTIONS' query and ensure no other transactions are active.");
    }

#ifdef MG_ENTERPRISE
    callback = [requested_mode,
                storage = static_cast<storage::InMemoryStorage *>(db_acc->storage()),
                database = db_acc.get()] {
      storage->SetStorageMode(requested_mode, [&] {
        if (requested_mode != storage->GetStorageMode()) {
          ThrowIfBranchesExist(*database, "switch storage mode", kReplacesBranchData);
        }
      });
    };
#else
    callback = [requested_mode,
                storage = static_cast<storage::InMemoryStorage *>(db_acc->storage())]() -> std::function<void()> {
      // SetStorageMode will probably be handled at the Database level
      return [storage, requested_mode] { storage->SetStorageMode(requested_mode); };
    }();
#endif
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback = std::move(callback)](AnyStream * /*stream*/,
                                                        std::optional<int> /*n*/) -> std::optional<QueryHandlerResult> {
        callback();
        return QueryHandlerResult::COMMIT;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareDropGraphQuery(ParsedQuery parsed_query, CurrentDB &current_db) {
  MG_ASSERT(current_db.db_acc_, "Drop graph query expects a current DB");
  memgraph::dbms::DatabaseAccess &db_acc = *current_db.db_acc_;
#ifdef MG_ENTERPRISE
  ThrowIfBranchesExist(*db_acc.get(), "drop the graph", kReplacesBranchData);
#endif

  MG_ASSERT(current_db.db_transactional_accessor_, "Drop graph query expects a current DB transaction");
  auto *dba = &*current_db.execution_db_accessor_;

  auto *drop_graph_query = utils::Downcast<DropGraphQuery>(parsed_query.query);
  MG_ASSERT(drop_graph_query);

  std::function<void()> callback = DropGraph(db_acc, dba).fn;

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback = std::move(callback)](AnyStream * /*stream*/,
                                                        std::optional<int> /*n*/) -> std::optional<QueryHandlerResult> {
        callback();
        return QueryHandlerResult::COMMIT;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareEdgeImportModeQuery(ParsedQuery /*parsed_query*/, CurrentDB & /*current_db*/) {
  // The edge import mode only ever applied to the on-disk storage mode, which has been removed.
  throw EdgeImportModeRemovedException();
}

// NOLINTNEXTLINE
PreparedQuery PrepareCreateSnapshotQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                         CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw CreateSnapshotInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Create Snapshot query expects a current DB");
  storage::Storage *storage = current_db.db_acc_->get()->storage();

  Callback callback;
  callback.header = {"path"};
  callback.fn = [storage]() mutable -> std::vector<std::vector<TypedValue>> {
    auto *mem_storage = static_cast<storage::InMemoryStorage *>(storage);
    constexpr bool kForce = true;
    const auto maybe_path = mem_storage->CreateSnapshot(kForce, "manual");
    if (!maybe_path) {
      switch (maybe_path.error()) {
        case storage::InMemoryStorage::CreateSnapshotError::ReachedMaxNumTries:
          spdlog::warn("snapshot failed: {}. Please contact support.",
                       storage::InMemoryStorage::CreateSnapshotErrorToString(maybe_path.error()));
          break;
        case storage::InMemoryStorage::CreateSnapshotError::AbortSnapshot:
          throw RetryBasicException("Failed to create snapshot. {}.",
                                    storage::InMemoryStorage::CreateSnapshotErrorToString(maybe_path.error()));
        // NoSpaceLeft and RenameFailed persist until an operator fixes the cause, so retrying cannot succeed.
        case storage::InMemoryStorage::CreateSnapshotError::NoSpaceLeft:
        case storage::InMemoryStorage::CreateSnapshotError::RenameFailed:
          throw utils::BasicException("Failed to create snapshot. {}.",
                                      storage::InMemoryStorage::CreateSnapshotErrorToString(maybe_path.error()));
        case storage::InMemoryStorage::CreateSnapshotError::AlreadyRunning:
          throw RetryBasicException(storage::InMemoryStorage::CreateSnapshotErrorToString(maybe_path.error()));
        case storage::InMemoryStorage::CreateSnapshotError::NothingNewToWrite:
          throw utils::BasicException(storage::InMemoryStorage::CreateSnapshotErrorToString(maybe_path.error()));
      }
    }
    return std::vector<std::vector<TypedValue>>{{TypedValue{maybe_path.value()}}};
  };

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto results = handler();
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareRecoverSnapshotQuery(ParsedQuery parsed_query, bool in_explicit_transaction, CurrentDB &current_db,
                                          replication_coordination_glue::ReplicationRole replication_role) {
  if (in_explicit_transaction) {
    throw RecoverSnapshotInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Recover Snapshot query expects a current DB");
#ifdef MG_ENTERPRISE
  // No Pull-time re-check: main_lock_ UNIQUE, held for the whole statement, excludes CREATE BRANCH (main_lock_ READ).
  ThrowIfBranchesExist(*current_db.db_acc_->get(), "recover a snapshot", kReplacesBranchData);
#endif

  auto *recover_query = utils::Downcast<RecoverSnapshotQuery>(parsed_query.query);
  auto evaluation_context = EvaluationContext{.timestamp = QueryTimestamp(), .parameters = parsed_query.parameters};
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
  auto path_value = recover_query->snapshot_->Accept(evaluator);

  constexpr auto s3_matcher = ctre::starts_with<"s3://">;

  std::optional<utils::S3Config> s3_config;
  if (s3_matcher(path_value.ValueString())) {
    auto maybe_config_map = ParseConfigMap(recover_query->configs_, evaluator);
    if (!maybe_config_map) {
      throw QueryRuntimeException("Failed to parse config map for the RECOVER SNAPSHOT query!");
    }

    if (maybe_config_map->size() > 4) {
      throw QueryRuntimeException("Config map cannot contain > 4 entries. Only {}, {}, {} and {} can be provided",
                                  utils::kAwsRegionQuerySetting,
                                  utils::kAwsAccessKeyQuerySetting,
                                  utils::kAwsSecretKeyQuerySetting,
                                  utils::kAwsEndpointUrlQuerySetting);
    }
    s3_config.emplace(utils::S3Config::Build(std::move(*maybe_config_map), BuildRunTimeS3Config()));
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [db_acc = *current_db.db_acc_,
                        replication_role,
                        path = std::move(path_value.ValueString()),
                        force = recover_query->force_,
                        s3_cfg = std::move(s3_config)](AnyStream * /*stream*/, std::optional<int> /*n*/) mutable
          -> std::optional<QueryHandlerResult> {
        auto *mem_storage = static_cast<storage::InMemoryStorage *>(db_acc->storage());
        if (auto maybe_error = mem_storage->RecoverSnapshot(path, force, replication_role, std::move(s3_cfg));
            !maybe_error.has_value()) {
          switch (maybe_error.error()) {
            using enum storage::InMemoryStorage::RecoverSnapshotError;
            case DisabledForReplica: {
              throw utils::BasicException(
                  "Failed to recover a snapshot. Replica instances are not allowed to create them.");
            }
            case NonEmptyStorage: {
              throw utils::BasicException("Failed to recover a snapshot. Storage is not clean. Try using FORCE.");
            }
            case MissingFile: {
              throw utils::BasicException("Failed to find the defined snapshot file.");
            }
            case CopyFailure: {
              throw utils::BasicException("Failed to copy snapshot over to local snapshots directory.");
            }
            case BackupFailure: {
              throw utils::BasicException(
                  "The snapshot was recovered, but the old wal and snapshots directories could not be archived. "
                  "Please clean them manually, or re-run RECOVER SNAPSHOT ... FORCE.");
            }
            case DownloadFailure: {
              throw RetryBasicException("Failed to download snapshot file from {}", path);
            }
            case S3GetFailure: {
              throw RetryBasicException("Failed to download snapshot file from s3 {}", path);
            }
            case S3MissingAwsRegion: {
              throw utils::BasicException(utils::AwsValidationErrorToStr(utils::AwsValidationError::AWS_REGION));
            }
            case S3MissingAwsAccessKey: {
              throw utils::BasicException(utils::AwsValidationErrorToStr(utils::AwsValidationError::AWS_ACCESS_KEY));
            }
            case S3MissingAwsSecretKey: {
              throw utils::BasicException(utils::AwsValidationErrorToStr(utils::AwsValidationError::AWS_SECRET_KEY));
            }
            case FailedOverwritingUUID: {
              throw utils::BasicException(
                  "The snapshot was recovered, but overwriting it with the new storage UUID failed; the on-disk "
                  "snapshot may not be picked up on restart. Re-run RECOVER SNAPSHOT ... FORCE.");
            }
            default: {
              std::unreachable();
            }
          }
        }
        // REPLICATION
        // Note: This can only be called on MAIN.
        const auto locked_clients = mem_storage->repl_storage_state_.replication_storage_clients_.ReadLock();
        auto protector = dbms::DatabaseProtector{db_acc};
        for (const auto &client : *locked_clients) {
          client->ForceRecoverReplica(mem_storage, protector);
        }
        return QueryHandlerResult::COMMIT;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareShowSnapshotsQuery(ParsedQuery parsed_query, bool in_explicit_transaction, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw ShowSchemaInfoInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Show Snapshots query expects a current DB");
  storage::Storage *storage = current_db.db_acc_->get()->storage();

  Callback callback;
  callback.header = {"path", "timestamp", "creation_time", "size"};
  callback.fn = [storage]() mutable -> std::vector<std::vector<TypedValue>> {
    std::vector<std::vector<TypedValue>> infos;
    const auto res = static_cast<storage::InMemoryStorage *>(storage)->ShowSnapshots();
    infos.reserve(res.size());
    for (const auto &info : res) {
      infos.push_back({TypedValue{info.path.string()},
                       TypedValue{static_cast<int64_t>(info.durable_timestamp)},
                       TypedValue{info.creation_time.ToStringWTZ()},
                       TypedValue{utils::GetReadableSize(static_cast<double>(info.size))}});
    }
    return infos;
  };

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto results = handler();
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::NOTHING;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareShowNextSnapshotQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                           CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw ShowSchemaInfoInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Show Next Snapshot query expects a current DB");
  storage::Storage *storage = current_db.db_acc_->get()->storage();

  Callback callback;
  callback.header = {"path", "creation_time"};
  callback.fn = [storage]() mutable -> std::vector<std::vector<TypedValue>> {
    std::vector<std::vector<TypedValue>> infos;
    const auto res = static_cast<storage::InMemoryStorage *>(storage)->ShowNextSnapshot();

    if (res) {
      infos.push_back({TypedValue{res->path.string()}, TypedValue{res->creation_time.ToStringWTZ()}});
    }
    return infos;
  };

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto results = handler();
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::NOTHING;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

namespace {
PreparedQuery PrepareSettingQuery(ParsedQuery parsed_query, const bool in_explicit_transaction,
                                  InterpreterContext *interpreter_context) {
  if (in_explicit_transaction) {
    throw SettingConfigInMulticommandTxException{};
  }

  auto *setting_query = utils::Downcast<SettingQuery>(parsed_query.query);
  MG_ASSERT(setting_query);

  auto callback = HandleSettingQuery(setting_query, parsed_query.parameters, interpreter_context);

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .priority = utils::Priority::HIGH};
  // False positive report for the std::make_shared above
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks)
}

PreparedQuery PrepareParameterQuery(ParsedQuery parsed_query, const bool in_explicit_transaction,
                                    InterpreterContext *interpreter_context, Interpreter &interpreter) {
  if (in_explicit_transaction) {
    throw SettingConfigInMulticommandTxException{};
  }

  auto *parameter_query = utils::Downcast<ParameterQuery>(parsed_query.query);
  MG_ASSERT(parameter_query);

  auto callback = HandleParameterQuery(parameter_query, parsed_query.parameters, interpreter_context, &interpreter);

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

namespace {
// property-value descriptions are keyed in an ordered std::map; a NaN would violate strict-weak-ordering
bool DescriptionValueContainsNaN(storage::ExternalPropertyValue const &value) {
  if (value.IsDouble()) return std::isnan(value.ValueDouble());
  if (value.IsList()) return std::ranges::any_of(value.ValueList(), DescriptionValueContainsNaN);
  if (value.IsMap())
    return std::ranges::any_of(value.ValueMap(), [](auto const &kv) { return DescriptionValueContainsNaN(kv.second); });
  return false;
}
}  // namespace

PreparedQuery PrepareDescriptionQuery(ParsedQuery parsed_query, CurrentDB &current_db) {
  MG_ASSERT(current_db.db_acc_, "Description query expects a current DB");
  auto *desc_query = utils::Downcast<DescriptionQuery>(parsed_query.query);
  MG_ASSERT(desc_query);

  auto kind = desc_query->target_kind_;
  auto description = std::move(desc_query->description_);
  auto edge_type_name = std::move(desc_query->edge_type_.name);
  auto label_names = desc_query->labels_ | rv::transform([](auto const &label) { return label.name; }) | r::to_vector;
  auto property_names =
      desc_query->properties_ | rv::transform([](auto const &property) { return property.name; }) | r::to_vector;
  auto from_label_names =
      desc_query->from_labels_ | rv::transform([](auto const &label) { return label.name; }) | r::to_vector;
  auto to_label_names =
      desc_query->to_labels_ | rv::transform([](auto const &label) { return label.name; }) | r::to_vector;
  auto database_name = std::move(desc_query->database_name_);
  storage::ExternalPropertyValue value;
  if (desc_query->value_ != nullptr) {
    const EvaluationContext eval_context{.timestamp = QueryTimestamp(), .parameters = parsed_query.parameters};
    PrimitiveLiteralExpressionEvaluator value_evaluator{eval_context};
    value = static_cast<storage::ExternalPropertyValue>(desc_query->value_->Accept(value_evaluator));
    if (value.IsNull()) {
      throw QueryException("A property-value description VALUE must not be null.");
    }
    if (DescriptionValueContainsNaN(value)) {
      throw QueryException("A property-value description VALUE must not contain NaN.");
    }
  }
  auto current_db_name = current_db.db_acc_->get()->name();

  switch (desc_query->action_) {
    case DescriptionQuery::Action::SET:
      return {.header = {},
              .privileges = std::move(parsed_query.required_privileges),
              .query_handler = [dba = *current_db.execution_db_accessor_,
                                kind,
                                label_names = std::move(label_names),
                                edge_type_name = std::move(edge_type_name),
                                property_names = std::move(property_names),
                                from_label_names = std::move(from_label_names),
                                to_label_names = std::move(to_label_names),
                                description = std::move(description),
                                database_name = std::move(database_name),
                                value = std::move(value),
                                current_db_name](AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable
                  -> std::optional<QueryHandlerResult> {
                switch (kind) {
                  case storage::DescriptionTargetKind::LABEL:
                    dba.SetLabelDescription(label_names, description);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE:
                    dba.SetEdgeTypeDescription(edge_type_name, description);
                    break;
                  case storage::DescriptionTargetKind::LABEL_PROPERTY:
                    for (auto const &prop : property_names)
                      dba.SetLabelPropertyDescription(label_names, prop, description);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PROPERTY:
                    for (auto const &prop : property_names)
                      dba.SetEdgeTypePropertyDescription(edge_type_name, prop, description);
                    break;
                  case storage::DescriptionTargetKind::PROPERTY:
                    for (auto const &prop : property_names) dba.SetPropertyDescription(prop, description);
                    break;
                  case storage::DescriptionTargetKind::PROPERTY_VALUE:
                    for (auto const &prop : property_names) dba.SetPropertyValueDescription(prop, value, description);
                    break;
                  case storage::DescriptionTargetKind::DATABASE:
                    if (database_name != current_db_name) {
                      throw QueryException("Cannot set description on database '{}' while using database '{}'.",
                                           database_name,
                                           current_db_name);
                    }
                    dba.SetDatabaseDescription(description);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PATTERN:
                    dba.SetEdgeTypePatternDescription(from_label_names, edge_type_name, to_label_names, description);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PATTERN_PROPERTY:
                    for (auto const &prop : property_names)
                      dba.SetEdgeTypePatternPropertyDescription(
                          from_label_names, edge_type_name, to_label_names, prop, description);
                    break;
                }
                return QueryHandlerResult::COMMIT;
              },
              .rw_type = RWType::W};

    case DescriptionQuery::Action::DELETE:
      return {.header = {},
              .privileges = std::move(parsed_query.required_privileges),
              .query_handler = [dba = *current_db.execution_db_accessor_,
                                kind,
                                label_names = std::move(label_names),
                                edge_type_name = std::move(edge_type_name),
                                property_names = std::move(property_names),
                                from_label_names = std::move(from_label_names),
                                to_label_names = std::move(to_label_names),
                                database_name = std::move(database_name),
                                value = std::move(value),
                                current_db_name](AnyStream * /*stream*/, std::optional<int> /*unused*/) mutable
                  -> std::optional<QueryHandlerResult> {
                switch (kind) {
                  case storage::DescriptionTargetKind::LABEL:
                    dba.DeleteLabelDescription(label_names);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE:
                    dba.DeleteEdgeTypeDescription(edge_type_name);
                    break;
                  case storage::DescriptionTargetKind::LABEL_PROPERTY:
                    for (auto const &prop : property_names) dba.DeleteLabelPropertyDescription(label_names, prop);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PROPERTY:
                    for (auto const &prop : property_names) dba.DeleteEdgeTypePropertyDescription(edge_type_name, prop);
                    break;
                  case storage::DescriptionTargetKind::PROPERTY:
                    for (auto const &prop : property_names) dba.DeletePropertyDescription(prop);
                    break;
                  case storage::DescriptionTargetKind::PROPERTY_VALUE:
                    for (auto const &prop : property_names) dba.DeletePropertyValueDescription(prop, value);
                    break;
                  case storage::DescriptionTargetKind::DATABASE:
                    if (database_name != current_db_name) {
                      throw QueryException("Cannot delete description on database '{}' while using database '{}'.",
                                           database_name,
                                           current_db_name);
                    }
                    dba.DeleteDatabaseDescription();
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PATTERN:
                    dba.DeleteEdgeTypePatternDescription(from_label_names, edge_type_name, to_label_names);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PATTERN_PROPERTY:
                    for (auto const &prop : property_names)
                      dba.DeleteEdgeTypePatternPropertyDescription(
                          from_label_names, edge_type_name, to_label_names, prop);
                    break;
                }
                return QueryHandlerResult::COMMIT;
              },
              .rw_type = RWType::W};

    case DescriptionQuery::Action::SHOW_ALL:
      return PreparedQuery{
          .header = {"type", "label", "start_node_labels", "end_node_labels", "property", "value", "description"},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler = [dba = *current_db.execution_db_accessor_,
                            db_name = current_db.db_acc_->get()->name(),
                            pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                               AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
            if (!pull_plan) {
              auto entries = dba.GetAllDescriptions();
              std::vector<std::vector<TypedValue>> rows;
              rows.reserve(entries.size());
              auto kind_to_str = [](storage::DescriptionTargetKind k) -> std::string_view {
                switch (k) {
                  case storage::DescriptionTargetKind::LABEL:
                    return "label";
                  case storage::DescriptionTargetKind::EDGE_TYPE:
                  case storage::DescriptionTargetKind::EDGE_TYPE_PATTERN:
                    return "edge type";
                  case storage::DescriptionTargetKind::DATABASE:
                    return "database";
                  case storage::DescriptionTargetKind::LABEL_PROPERTY:
                    return "label property";
                  case storage::DescriptionTargetKind::EDGE_TYPE_PROPERTY:
                  case storage::DescriptionTargetKind::EDGE_TYPE_PATTERN_PROPERTY:
                    return "edge type property";
                  case storage::DescriptionTargetKind::PROPERTY:
                    return "property";
                  case storage::DescriptionTargetKind::PROPERTY_VALUE:
                    return "property value";
                }
              };
              auto ids_to_list = [&](auto const &ids) {
                auto result = ids | rv::transform([&](auto id) { return TypedValue{dba.LabelToName(id)}; }) |
                              r::to<std::vector<TypedValue>>();
                return TypedValue{std::move(result)};
              };
              for (auto const &entry : entries) {
                auto type_col = TypedValue{std::string{kind_to_str(entry.kind)}};
                TypedValue label_col;
                TypedValue start_col;
                TypedValue end_col;
                TypedValue prop_col;
                switch (entry.kind) {
                  case storage::DescriptionTargetKind::LABEL:
                    label_col = ids_to_list(entry.labels);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE:
                    label_col = TypedValue{dba.EdgeTypeToName(entry.edge_type)};
                    break;
                  case storage::DescriptionTargetKind::LABEL_PROPERTY:
                    label_col = ids_to_list(entry.labels);
                    prop_col = TypedValue{dba.PropertyToName(entry.property)};
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PROPERTY:
                    label_col = TypedValue{dba.EdgeTypeToName(entry.edge_type)};
                    prop_col = TypedValue{dba.PropertyToName(entry.property)};
                    break;
                  case storage::DescriptionTargetKind::PROPERTY:
                  case storage::DescriptionTargetKind::PROPERTY_VALUE:
                    prop_col = TypedValue{dba.PropertyToName(entry.property)};
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PATTERN:
                    label_col = TypedValue{dba.EdgeTypeToName(entry.edge_type)};
                    start_col = ids_to_list(entry.from_labels);
                    end_col = ids_to_list(entry.to_labels);
                    break;
                  case storage::DescriptionTargetKind::EDGE_TYPE_PATTERN_PROPERTY:
                    label_col = TypedValue{dba.EdgeTypeToName(entry.edge_type)};
                    start_col = ids_to_list(entry.from_labels);
                    end_col = ids_to_list(entry.to_labels);
                    prop_col = TypedValue{dba.PropertyToName(entry.property)};
                    break;
                  case storage::DescriptionTargetKind::DATABASE:
                    label_col = TypedValue{std::string{db_name}};
                    break;
                }
                rows.push_back({std::move(type_col),
                                std::move(label_col),
                                std::move(start_col),
                                std::move(end_col),
                                std::move(prop_col),
                                TypedValue{entry.value},
                                TypedValue{entry.description}});
              }
              pull_plan = std::make_shared<PullPlanVector>(std::move(rows));
            }
            if (pull_plan->Pull(stream, n)) return QueryHandlerResult::COMMIT;
            return std::nullopt;
          },
          .rw_type = RWType::NONE};
  }
  throw utils::NotYetImplemented("Unknown DescriptionQuery action");
}

}  // namespace

// NOTE: Strings must match the ones in grammar
auto TransactionStatusToString(TransactionStatus status) -> char const * {
  switch (status) {
    case TransactionStatus::IDLE:
      return "idle";
    case TransactionStatus::ACTIVE:
      return "running";
    case TransactionStatus::VERIFYING:
      return "verifying";
    case TransactionStatus::TERMINATED:
      return "terminating";
    case TransactionStatus::STARTED_COMMITTING:
      return "committing";
    case TransactionStatus::STARTED_ROLLBACK:
      return "aborting";
  }
  return "unknown";
}

// Glue: maps the runtime TransactionStatus to the grammar-level filter enum.
// States that have no user-visible filter keyword (IDLE, VERIFYING, TERMINATED)
// return nullopt - they are not selectable via SHOW … TRANSACTIONS.
auto ToStatusFilter(TransactionStatus status) -> std::optional<TransactionQueueQuery::StatusFilter> {
  using SF = TransactionQueueQuery::StatusFilter;
  switch (status) {
    case TransactionStatus::ACTIVE:
      return SF::RUNNING;
    case TransactionStatus::STARTED_COMMITTING:
      return SF::COMMITTING;
    case TransactionStatus::STARTED_ROLLBACK:
      return SF::ABORTING;
    default:
      return std::nullopt;
  }
}

auto StartTimeAndElapsedMs(std::chrono::system_clock::time_point start,
                           std::chrono::steady_clock::time_point steady_start) -> std::pair<TypedValue, int64_t> {
  static const utils::Timezone kUtc = utils::DefaultTimezone();
  auto const start_us = std::chrono::duration_cast<std::chrono::microseconds>(start.time_since_epoch());
  TypedValue start_tv(utils::ZonedDateTime(std::chrono::sys_time<std::chrono::microseconds>{start_us}, kUtc));
  auto const elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - steady_start).count();
  return {std::move(start_tv), elapsed_ms};
}

template <typename Func>
auto ShowTransactions(const std::unordered_set<Interpreter *> &interpreters, QueryUserOrRole *user_or_role,
                      Func &&privilege_checker, const std::vector<TransactionQueueQuery::StatusFilter> &status_filter)
    -> std::vector<std::vector<TypedValue>> {
  std::vector<std::vector<TypedValue>> results;
  results.reserve(interpreters.size());
  for (Interpreter *interpreter : interpreters) {
    const auto verifier = interpreter->TryAcquireForVerification();
    if (!verifier) {
      continue;
    }
    std::optional<uint64_t> transaction_id = interpreter->GetTransactionId();
    if (!transaction_id.has_value()) continue;
    // Foreign thread: user_or_role_ is owning-thread state; a raw read here races SetUser/ResetUser.
    // foreign_user_view_ is the published snapshot, loaded once and used for both the identity gate and
    // the username column so the two cannot disagree.
    auto const user_snapshot = interpreter->foreign_user_view_.load(std::memory_order_acquire);
    // Route through foreign_db_view(): this is a foreign thread. The verifier CAS above does NOT order
    // against SetCurrentDB (the Pull path never consults transaction_status_), so an unlocked db_acc_ read
    // could tear against a concurrent USE DATABASE. foreign_db_view() takes db_acc_mutex_ and returns the
    // same name string CurrentDB::name() would ("" when the session holds no database).
    auto db_name = interpreter->current_db_.foreign_db_view().name;
    if (!SameUser(user_snapshot, user_or_role) && !privilege_checker(user_or_role, db_name)) continue;
    auto const runtime_status = verifier->status();
    if (!status_filter.empty()) {
      auto const sf = ToStatusFilter(runtime_status);
      if (!sf || !std::ranges::contains(status_filter, *sf)) continue;
    }
    const auto &typed_queries = interpreter->GetQueries();
    results.push_back({TypedValue((user_snapshot && user_snapshot->username()) ? *user_snapshot->username() : ""),
                       TypedValue(std::to_string(transaction_id.value())),
                       TypedValue(typed_queries),
                       TypedValue(std::string_view{TransactionStatusToString(runtime_status)})});
    // metadata_ is safe to read - we hold CAS protection (status is VERIFYING,
    // cleanup paths spin-wait before modifying fields)
    std::map<std::string, TypedValue> metadata_tv;
    if (interpreter->metadata_) {
      for (const auto &md : *(interpreter->metadata_)) {
        metadata_tv.emplace(md.first, TypedValue(md.second));
      }
    }
    results.back().emplace_back(metadata_tv);
    auto [start_tv, elapsed_ms] =
        StartTimeAndElapsedMs(interpreter->transaction_start_time_, interpreter->transaction_start_steady_);
    results.back().emplace_back(std::move(start_tv));
    results.back().emplace_back(elapsed_ms);
    results.back().emplace_back(std::move(db_name));
  }
  return results;
}

template <typename Func>
auto ShowSessions(const std::unordered_set<Interpreter *> &interpreters, QueryUserOrRole *user_or_role,
                  Func &&privilege_checker) -> std::vector<std::vector<TypedValue>> {
  std::vector<std::vector<TypedValue>> results;
  results.reserve(interpreters.size());
  for (const Interpreter *interpreter : interpreters) {
    auto const session_snapshot = interpreter->foreign_session_view_.load(std::memory_order_acquire);
    if (!session_snapshot) continue;  // null snapshot: session is pre-login (mid-handshake) or logged off — skip
    auto const user_snapshot = interpreter->foreign_user_view_.load(std::memory_order_acquire);
    // Empty db means the session holds no database (db-less); db_for_check falls back to kDefaultDB for the
    // privilege check only — the display value remains empty to reflect the true session state.
    auto db = interpreter->current_db_.foreign_db_view().name;
    auto db_for_check = db.empty() ? std::string{dbms::kDefaultDB} : db;
    if (SameUser(user_snapshot, user_or_role) || privilege_checker(user_or_role, db_for_check)) {
      results.push_back({TypedValue(session_snapshot->uuid),
                         TypedValue(session_snapshot->username),
                         TypedValue(db),
                         TypedValue(session_snapshot->login_timestamp)});
    }
  }
  return results;
}

// Synthetic SHOW TRANSACTIONS row for a background task (snapshot, GC): same
// 8-column "running" shape, differing only in id, query text, metadata, and db name.
std::vector<TypedValue> BuildBackgroundTaskRow(std::string_view transaction_id, std::string_view query_text,
                                               std::map<std::string, TypedValue> metadata, int64_t start_time_us,
                                               int64_t start_steady_ms, std::string_view db_name) {
  // start_time_us == 0 means "not started yet": leave start_time null, elapsed 0.
  auto [start_tv, elapsed_ms] = [&]() -> std::pair<TypedValue, int64_t> {
    if (start_time_us <= 0) return {TypedValue{}, 0};
    auto const start_tp = std::chrono::system_clock::time_point{std::chrono::microseconds{start_time_us}};
    auto const steady_start = std::chrono::steady_clock::time_point{std::chrono::milliseconds{start_steady_ms}};
    return StartTimeAndElapsedMs(start_tp, steady_start);
  }();
  std::vector<TypedValue> row;
  row.reserve(8);
  row.emplace_back("");
  row.emplace_back(transaction_id);
  row.emplace_back(std::vector<TypedValue>{TypedValue(query_text)});
  row.emplace_back("running");
  row.emplace_back(std::move(metadata));
  row.emplace_back(std::move(start_tv));
  row.emplace_back(elapsed_ms);
  row.emplace_back(db_name);
  return row;
}

std::vector<TypedValue> BuildSnapshotTransactionRow(storage::SnapshotProgressView const &progress,
                                                    std::string_view db_name) {
  std::map<std::string, TypedValue> metadata;
  metadata.emplace("phase", storage::SnapshotProgress::PhaseToString(progress.phase));
  metadata.emplace("items_done", static_cast<int64_t>(progress.items_done));
  metadata.emplace("items_total", static_cast<int64_t>(progress.items_total));
  metadata.emplace("db_name", std::string{db_name});
  return BuildBackgroundTaskRow(
      "snapshot", "CREATE SNAPSHOT", std::move(metadata), progress.start_time_us, progress.start_steady_ms, db_name);
}

std::vector<TypedValue> BuildGcTransactionRow(storage::GcRunInfoView const &info, std::string_view db_name) {
  std::map<std::string, TypedValue> metadata;
  metadata.emplace("phase", storage::GcProgress::PhaseToString(info.phase));
  metadata.emplace("trigger", info.periodic ? "periodic" : "forced");
  metadata.emplace("exclusive_lock", TypedValue(info.exclusive_lock));
  metadata.emplace("db_name", std::string{db_name});
  return BuildBackgroundTaskRow(
      "gc", "GARBAGE COLLECTION", std::move(metadata), info.start_time_us, info.start_steady_ms, db_name);
}

namespace {
// TERMINATE TRANSACTIONS "*" terminates every transaction the caller may kill. Matched
// exactly: near-misses are rejected by ParseTransactionId rather than silently ignored.
constexpr std::string_view kTerminateAllWildcard = "*";

bool IsTerminateAllWildcard(TypedValue const &value) {
  return value.IsString() && std::string_view{value.ValueString()} == kTerminateAllWildcard;
}

// Transaction ids arrive as string literals, so the whole string must parse; a partial
// parse would silently target a different transaction than the one named.
uint64_t ParseTransactionId(TypedValue const &value) {
  if (!value.IsString()) {
    throw QueryRuntimeException("Transaction id must be a string.");
  }
  auto const &id_string = value.ValueString();
  auto const *const end = id_string.data() + id_string.size();
  uint64_t transaction_id{};
  auto const [parse_end, ec] = std::from_chars(id_string.data(), end, transaction_id);
  if (ec != std::errc{} || parse_end != end) {
    throw QueryRuntimeException("'{}' is not a valid transaction id.", std::string_view{id_string});
  }
  return transaction_id;
}
}  // namespace

Callback HandleTransactionQueueQuery(TransactionQueueQuery *transaction_query,
                                     std::shared_ptr<QueryUserOrRole> user_or_role, const Parameters &parameters,
                                     InterpreterContext *interpreter_context, Interpreter const *self) {
  auto privilege_checker = [](QueryUserOrRole *user_or_role, std::string const &db_name) {
    return user_or_role &&
           user_or_role->IsAuthorized(
               {query::AuthQuery::Privilege::TRANSACTION_MANAGEMENT}, db_name, &query::up_to_date_policy);
  };

  Callback callback;
  switch (transaction_query->action_) {
    case TransactionQueueQuery::Action::SHOW_TRANSACTIONS: {
      auto show_transactions = [user_or_role = std::move(user_or_role),
                                privilege_checker = std::move(privilege_checker),
                                status_filter = transaction_query->status_filter_](const auto &interpreters) {
        return ShowTransactions(interpreters, user_or_role.get(), privilege_checker, status_filter);
      };
      callback.header = {
          "username", "transaction_id", "query", "status", "metadata", "start_time", "elapsed_ms", "database"};
      // Background-task rows are always "running"; skip them when a status filter
      // excludes RUNNING.
      const bool include_background_tasks =
          transaction_query->status_filter_.empty() ||
          std::ranges::contains(transaction_query->status_filter_, TransactionQueueQuery::StatusFilter::RUNNING);
      callback.fn = [interpreter_context, show_transactions = std::move(show_transactions), include_background_tasks] {
        auto results = interpreter_context->interpreters.WithLock(show_transactions);
        if (include_background_tasks && interpreter_context->dbms_handler) {
          interpreter_context->dbms_handler->ForEach([&results](auto db_acc) {
            auto *mem_storage = static_cast<storage::InMemoryStorage *>(db_acc->storage());
            if (auto snapshot_progress = mem_storage->TryGetSnapshotProgress()) {
              results.emplace_back(BuildSnapshotTransactionRow(*snapshot_progress, db_acc->name()));
            }
            if (auto gc_info = mem_storage->TryGetGcRunInfo()) {
              results.emplace_back(BuildGcTransactionRow(*gc_info, db_acc->name()));
            }
          });
        }
        return results;
      };
      break;
    }
    case TransactionQueueQuery::Action::TERMINATE_TRANSACTIONS: {
      auto evaluation_context = EvaluationContext{.timestamp = QueryTimestamp(), .parameters = parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
      std::vector<TypedValue> id_values;
      std::ranges::transform(transaction_query->transaction_id_list_,
                             std::back_inserter(id_values),
                             [&evaluator](Expression *expression) { return expression->Accept(evaluator); });

      callback.header = {"transaction_id", "killed"};

      if (std::ranges::any_of(id_values, IsTerminateAllWildcard)) {
        // Mixing would make the wildcard's meaning depend on the rest of the list: a named id
        // that the wildcard skips (the caller's own) would silently not be terminated.
        if (id_values.size() != 1) {
          throw QueryRuntimeException("The '{}' wildcard cannot be combined with transaction ids.",
                                      kTerminateAllWildcard);
        }
        callback.fn = [interpreter_context,
                       self,
                       user_or_role = std::move(user_or_role),
                       privilege_checker = std::move(privilege_checker)]() mutable {
          return interpreter_context->interpreters.WithLock([&](auto &interpreters) mutable {
            return InterpreterContext::TerminateAllTransactions(
                interpreters, self, user_or_role.get(), std::move(privilege_checker));
          });
        };
        break;
      }

      std::vector<uint64_t> maybe_kill_transaction_ids;
      std::ranges::transform(id_values, std::back_inserter(maybe_kill_transaction_ids), ParseTransactionId);
      callback.fn = [interpreter_context,
                     maybe_kill_transaction_ids = std::move(maybe_kill_transaction_ids),
                     user_or_role = std::move(user_or_role),
                     privilege_checker = std::move(privilege_checker)]() mutable {
        return interpreter_context->interpreters.WithLock([&](auto &interpreters) mutable {
          return interpreter_context->TerminateTransactions(
              interpreters, std::move(maybe_kill_transaction_ids), user_or_role.get(), std::move(privilege_checker));
        });
      };
      break;
    }
  }

  return callback;
}

PreparedQuery PrepareTransactionQueueQuery(ParsedQuery parsed_query, std::shared_ptr<QueryUserOrRole> user_or_role,
                                           InterpreterContext *interpreter_context, Interpreter const *self) {
  auto *transaction_queue_query = utils::Downcast<TransactionQueueQuery>(parsed_query.query);
  MG_ASSERT(transaction_queue_query);
  auto callback = HandleTransactionQueueQuery(
      transaction_queue_query, std::move(user_or_role), parsed_query.parameters, interpreter_context, self);

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .priority = utils::Priority::HIGH};
}

Callback HandleSessionQuery(SessionQuery *session_query, std::shared_ptr<QueryUserOrRole> user_or_role,
                            const Parameters &parameters, InterpreterContext *interpreter_context,
                            std::string caller_session_uuid) {
  auto privilege_checker = [](QueryUserOrRole *user_or_role, std::string const &db_name) {
    return user_or_role &&
           user_or_role->IsAuthorized(
               {query::AuthQuery::Privilege::TRANSACTION_MANAGEMENT}, db_name, &query::up_to_date_policy);
  };

  Callback callback;
  switch (session_query->action_) {
    case SessionQuery::Action::TERMINATE: {
      auto evaluation_context = EvaluationContext{.timestamp = QueryTimestamp(), .parameters = parameters};
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
      std::vector<std::string> session_ids;
      std::ranges::transform(session_query->session_id_list_,
                             std::back_inserter(session_ids),
                             [&evaluator](Expression *expression) -> std::string {
                               auto value = expression->Accept(evaluator);
                               if (!value.IsString()) {
                                 throw QueryRuntimeException("Session id must be a string.");
                               }
                               return std::string{value.ValueString()};
                             });
      callback.header = {"session_id", "killed"};
      callback.fn = [interpreter_context,
                     session_ids = std::move(session_ids),
                     user_or_role = std::move(user_or_role),
                     privilege_checker = std::move(privilege_checker),
                     caller_session_uuid = std::move(caller_session_uuid)]() mutable {
        auto result = interpreter_context->interpreters.WithLock([&](auto &interpreters) {
          return InterpreterContext::TerminateSessions(
              interpreters, session_ids, user_or_role.get(), privilege_checker, caller_session_uuid);
        });
        // Closing a connection runs that session's destructor chain, which re-enters
        // InterpreterContext::interpreters -- so it must happen only after the lock above is released.
        for (auto const &uuid : result.to_close) {
          if (auto session = communication::v2::SessionRegistry::Instance().Find(uuid)) {
            session->RequestTermination();
          }
        }
        return std::move(result.rows);
      };
      break;
    }
    case SessionQuery::Action::SHOW: {
      auto show_sessions = [user_or_role = std::move(user_or_role),
                            privilege_checker = std::move(privilege_checker)](const auto &interpreters) {
        return ShowSessions(interpreters, user_or_role.get(), privilege_checker);
      };
      callback.header = {"session_id", "username", "database", "login_timestamp"};
      callback.fn = [interpreter_context, show_sessions = std::move(show_sessions)] {
        return interpreter_context->interpreters.WithLock(show_sessions);
      };
      break;
    }
  }

  return callback;
}

PreparedQuery PrepareSessionQuery(ParsedQuery parsed_query, std::shared_ptr<QueryUserOrRole> user_or_role,
                                  InterpreterContext *interpreter_context, std::string caller_session_uuid) {
  auto *session_query = utils::Downcast<SessionQuery>(parsed_query.query);
  MG_ASSERT(session_query);
  auto callback = HandleSessionQuery(session_query,
                                     std::move(user_or_role),
                                     parsed_query.parameters,
                                     interpreter_context,
                                     std::move(caller_session_uuid));

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback_fn = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (UNLIKELY(!pull_plan)) {
          pull_plan = std::make_shared<PullPlanVector>(callback_fn());
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .priority = utils::Priority::HIGH};
}

PreparedQuery PrepareVersionQuery(ParsedQuery parsed_query, bool in_explicit_transaction) {
  if (in_explicit_transaction) {
    throw VersionInfoInMulticommandTxException();
  }

  return PreparedQuery{.header = {"version"},
                       .privileges = std::move(parsed_query.required_privileges),
                       .query_handler =
                           [](AnyStream *stream, std::optional<int> /*n*/) {
                             std::vector<TypedValue> version_value;
                             version_value.reserve(1);

                             version_value.emplace_back(gflags::VersionString());
                             stream->Result(version_value);
                             return QueryHandlerResult::COMMIT;
                           },
                       .rw_type = RWType::NONE,
                       .priority = utils::Priority::HIGH};
}

#ifdef MG_ENTERPRISE
using InfoHandler = std::function<std::pair<std::vector<std::vector<TypedValue>>, QueryHandlerResult>()>;

// On a branch the label and edge-type listings are main's plus the branch storage's (branch-created objects and labels
// written on base vertices). Metadata sets only, no graph scan.
InfoHandler WithBranchNames(InfoHandler main_names, std::shared_ptr<versioning::BranchCore> core,
                            storage::Storage *main, bool labels) {
  return [main_names = std::move(main_names), core = std::move(core), main, labels] {
    auto [rows, result] = main_names();
    std::set<std::string, std::less<>> seen;
    for (auto const &row : rows) seen.emplace(row[0].ValueString());
    auto const add = [&](std::string name) {
      if (seen.insert(name).second) rows.push_back({TypedValue(name)});
    };
    if (labels) {
      for (auto const label : core->branch_storage().ListAllPossiblyPresentVertexLabels())
        add(main->LabelToName(label));
    } else {
      for (auto const type : core->branch_storage().ListAllPossiblyPresentEdgeTypes()) add(main->EdgeTypeToName(type));
    }
    return std::pair{std::move(rows), result};
  };
}

#endif
PreparedQuery PrepareDatabaseInfoQuery(ParsedQuery parsed_query, bool in_explicit_transaction, CurrentDB &current_db,
                                       InterpreterContext * /*interpreter_context*/) {
  if (in_explicit_transaction) {
    throw InfoInMulticommandTxException();
  }

  auto *info_query = utils::Downcast<DatabaseInfoQuery>(parsed_query.query);
  std::vector<std::string> header;
  std::function<std::pair<std::vector<std::vector<TypedValue>>, QueryHandlerResult>()> handler;
  auto *database = current_db.db_acc_->get();
  switch (info_query->info_type_) {
    case DatabaseInfoQuery::InfoType::INDEX: {
      header = {"index type", "label", "property", "count"};
      handler = [database] {
        auto *storage = database->storage();
        constexpr std::string_view label_index_mark{"label"};
        constexpr std::string_view label_property_index_mark{"label+property"};
        constexpr std::string_view edge_type_index_mark{"edge-type"};
        constexpr std::string_view edge_type_property_index_mark{"edge-type+property"};
        constexpr std::string_view edge_property_index_mark{"edge-property"};
        constexpr std::string_view vertex_property_index_mark{"vertex-property"};
        constexpr std::string_view text_label_index_mark{"label_text"};
        constexpr std::string_view text_edge_type_index_mark{"edge-type_text"};
        constexpr std::string_view point_label_property_index_mark{"point"};
        constexpr std::string_view vector_label_property_index_mark{"label+property_vector"};
        constexpr std::string_view vector_edge_property_index_mark{"edge-type+property_vector"};

        auto ai = storage->GetActiveIndices();
        DMG_ASSERT(ai && ai->label_ && ai->label_properties_ && ai->edge_type_ && ai->edge_type_properties_ &&
                       ai->edge_property_ && ai->vertex_property_ && ai->text_ && ai->text_edge_ && ai->point_ &&
                       ai->vector_ && ai->vector_edge_,
                   "DatabaseInfoQuery (INDEX) called with partially-constructed ActiveIndices");
        auto const ts = storage::kLargestCommittedTimestamp;
        storage::IndicesInfo const info{
            .label = ai->label_->ListIndices(ts),
            .label_properties = ai->label_properties_->ListIndices(ts),
            .edge_type = ai->edge_type_->ListIndices(ts),
            .edge_type_property = ai->edge_type_properties_->ListIndices(ts),
            .edge_property = ai->edge_property_->ListIndices(ts),
            .vertex_property = ai->vertex_property_->ListIndices(ts),
            .text_indices = ai->text_->ListIndices(),
            .text_edge_indices = ai->text_edge_->ListIndices(),
            .point_label_property = ai->point_->ListIndices(),
            .vector_indices_spec = ai->vector_->ListIndices(),
            .vector_edge_indices_spec = ai->vector_edge_->ListIndices(),
        };

        std::vector<std::vector<TypedValue>> results;
        results.reserve(info.label.size() + info.label_properties.size() + info.text_indices.size());
        for (const auto &item : info.label) {
          results.push_back({TypedValue(label_index_mark),
                             TypedValue(storage->LabelToName(item)),
                             TypedValue(),
                             TypedValue(static_cast<int>(ai->label_->ApproximateVertexCount(item)))});
        }
        for (const auto &[label, properties, order] : info.label_properties) {
          auto const prop_path_to_name = [&](storage::PropertyPath const &property_path) {
            return TypedValue{PropertyPathToName(storage, property_path)};
          };
          auto props = properties | rv::transform(prop_path_to_name) | ranges::to_vector;
          auto type_mark = order == storage::IndexOrder::DESC ? std::string{label_property_index_mark} + " (DESC)"
                                                              : std::string{label_property_index_mark};
          results.push_back(
              {TypedValue(type_mark),
               TypedValue(storage->LabelToName(label)),
               TypedValue(std::move(props)),
               TypedValue(static_cast<int>(ai->label_properties_->ApproximateVertexCount(label, properties)))});
        }
        for (const auto &item : info.edge_type) {
          results.push_back({TypedValue(edge_type_index_mark),
                             TypedValue(storage->EdgeTypeToName(item)),
                             TypedValue(),
                             TypedValue(static_cast<int>(ai->edge_type_->ApproximateEdgeCount(item)))});
        }
        for (const auto &item : info.edge_type_property) {
          results.push_back(
              {TypedValue(edge_type_property_index_mark),
               TypedValue(storage->EdgeTypeToName(item.first)),
               TypedValue(storage->PropertyToName(item.second)),
               TypedValue(static_cast<int>(ai->edge_type_properties_->ApproximateEdgeCount(item.first, item.second)))});
        }
        for (const auto &item : info.edge_property) {
          results.push_back({TypedValue(edge_property_index_mark),
                             TypedValue(),
                             TypedValue(storage->PropertyToName(item)),
                             TypedValue(static_cast<int>(ai->edge_property_->ApproximateEdgeCount(item)))});
        }
        for (const auto &item : info.vertex_property) {
          results.push_back({TypedValue(vertex_property_index_mark),
                             TypedValue(),
                             TypedValue(storage->PropertyToName(item)),
                             TypedValue(static_cast<int>(ai->vertex_property_->ApproximateVertexCount(item)))});
        }
        for (const auto &[index_name, label, properties] : info.text_indices) {
          auto prop_names =
              properties |
              rv::transform([storage](auto prop_id) { return TypedValue(storage->PropertyToName(prop_id)); }) |
              r::to_vector;
          results.push_back(
              {TypedValue(fmt::format("{} (name: {})", text_label_index_mark, index_name)),
               TypedValue(storage->LabelToName(label)),
               TypedValue(std::move(prop_names)),
               TypedValue(static_cast<int>(ai->text_->ApproximateVerticesTextCount(index_name).value_or(0)))});
        }
        for (const auto &[index_name, label, properties] : info.text_edge_indices) {
          auto prop_names =
              properties |
              rv::transform([storage](auto prop_id) { return TypedValue(storage->PropertyToName(prop_id)); }) |
              r::to_vector;
          results.push_back(
              {TypedValue(fmt::format("{} (name: {})", text_edge_type_index_mark, index_name)),
               TypedValue(storage->EdgeTypeToName(label)),
               TypedValue(std::move(prop_names)),
               TypedValue(static_cast<int>(ai->text_edge_->ApproximateEdgesTextCount(index_name).value_or(0)))});
        }
        for (const auto &[label_id, prop_id] : info.point_label_property) {
          results.push_back(
              {TypedValue(point_label_property_index_mark),
               TypedValue(storage->LabelToName(label_id)),
               TypedValue(storage->PropertyToName(prop_id)),
               TypedValue(static_cast<int>(ai->point_->ApproximatePointCount(label_id, prop_id).value_or(0)))});
        }

        for (const auto &spec : info.vector_indices_spec) {
          const auto count = ai->vector_->ApproximateNodesVectorCount(spec.index_name).value_or(0);
          results.push_back({TypedValue(vector_label_property_index_mark),
                             TypedValue(spec.label_filter.Format([&](auto id) { return storage->LabelToName(id); })),
                             TypedValue(storage->PropertyToName(spec.property)),
                             TypedValue(static_cast<int>(count))});
        }

        for (const auto &spec : info.vector_edge_indices_spec) {
          const auto count = ai->vector_edge_->ApproximateEdgesVectorCount(spec.index_name).value_or(0);
          results.push_back(
              {TypedValue(vector_edge_property_index_mark),
               TypedValue(spec.edge_type_filter.Format([&](auto id) { return storage->EdgeTypeToName(id); })),
               TypedValue(storage->PropertyToName(spec.property)),
               TypedValue(static_cast<int>(count))});
        }

        std::ranges::sort(results, [&label_index_mark](const auto &record_1, const auto &record_2) {
          const auto type_1 = record_1[0].ValueString();
          const auto type_2 = record_2[0].ValueString();

          if (type_1 != type_2) {
            return type_1 < type_2;
          }

          // global edge index doesn't have a label
          const auto label_1 = record_1[1].IsString() ? record_1[1].UnsafeValueString() : "";
          const auto label_2 = record_2[1].IsString() ? record_2[1].UnsafeValueString() : "";
          if (type_1 == label_index_mark || label_1 != label_2) {
            return label_1 < label_2;
          }

          // NOTE: not all "property" are strings, since composite indices it could be a list of strings
          if (record_1[2].type() == TypedValue::Type::String && record_2[2].type() == TypedValue::Type::String) {
            return record_1[2].UnsafeValueString() < record_2[2].UnsafeValueString();
          } else if (record_1[2].type() == TypedValue::Type::List && record_2[2].type() == TypedValue::Type::List) {
            auto as_string = [](TypedValue const &v) -> auto const & { return v.ValueString(); };
            return std::ranges::lexicographical_compare(record_1[2].UnsafeValueList(),
                                                        record_2[2].UnsafeValueList(),
                                                        std::ranges::less{},
                                                        as_string,
                                                        as_string);
          } else {
            return record_1[2].type() < record_2[2].type();
          }
        });

        return std::pair{results, QueryHandlerResult::COMMIT};
      };
      break;
    }
    case DatabaseInfoQuery::InfoType::CONSTRAINT: {
      header = {"constraint type", "label", "properties", "data_type"};
#ifdef MG_ENTERPRISE
      if (current_db.branch_core() != nullptr) {
        // A branch has no constraints in v1; the storage below is main's.
        handler = [] { return std::pair{std::vector<std::vector<TypedValue>>{}, QueryHandlerResult::COMMIT}; };
        break;
      }
#endif
      handler = [storage = current_db.db_acc_->get()->storage()] {
        auto ac = storage->GetActiveConstraints();
        auto const ts = storage::kLargestCommittedTimestamp;
        storage::ConstraintsInfo const info{
            .existence = ac->existence_->ListConstraints(ts),
            .unique = ac->unique_->ListConstraints(ts),
            .type = ac->type_->ListConstraints(ts),
        };

        std::vector<std::vector<TypedValue>> results;
        results.reserve(info.existence.size() + info.unique.size() + info.type.size());
        for (const auto &item : info.existence) {
          results.push_back({TypedValue("exists"),
                             TypedValue(storage->LabelToName(item.first)),
                             TypedValue(storage->PropertyToName(item.second)),
                             TypedValue("")});
        }
        for (const auto &item : info.unique) {
          std::vector<TypedValue> properties;
          properties.reserve(item.second.size());
          for (const auto &property : item.second) {
            properties.emplace_back(storage->PropertyToName(property));
          }
          results.push_back({TypedValue("unique"),
                             TypedValue(storage->LabelToName(item.first)),
                             TypedValue(std::move(properties)),
                             TypedValue("")});
        }
        for (const auto &[label, property, type] : info.type) {
          results.push_back({TypedValue("data_type"),
                             TypedValue(storage->LabelToName(label)),
                             TypedValue(storage->PropertyToName(property)),
                             TypedValue(storage::TypeConstraintKindToString(type))});
        }
        return std::pair{results, QueryHandlerResult::COMMIT};
      };
      break;
    }
    case DatabaseInfoQuery::InfoType::EDGE_TYPES: {
      header = {"edge types"};
      handler = [storage = current_db.db_acc_->get()->storage()] {
        if (!storage->config_.salient.items.enable_schema_metadata) {
          throw QueryRuntimeException(
              "The metadata collection for edge-types is disabled. To enable it, restart your instance and set the "
              "storage-enable-schema-metadata flag to True.");
        }
        auto edge_types = storage->ListAllPossiblyPresentEdgeTypes();
        std::vector<std::vector<TypedValue>> results;
        results.reserve(edge_types.size());
        for (auto &edge_type : edge_types) {
          results.push_back({TypedValue(storage->EdgeTypeToName(edge_type))});
        }

        return std::pair{results, QueryHandlerResult::COMMIT};
      };

      break;
    }
    case DatabaseInfoQuery::InfoType::NODE_LABELS: {
      header = {"node labels"};
      handler = [storage = current_db.db_acc_->get()->storage()] {
        if (!storage->config_.salient.items.enable_schema_metadata) {
          throw QueryRuntimeException(
              "The metadata collection for node-labels is disabled. To enable it, restart your instance and set the "
              "storage-enable-schema-metadata flag to True.");
        }
        auto node_labels = storage->ListAllPossiblyPresentVertexLabels();
        std::vector<std::vector<TypedValue>> results;
        results.reserve(node_labels.size());
        for (auto &node_label : node_labels) {
          results.push_back({TypedValue(storage->LabelToName(node_label))});
        }

        return std::pair{results, QueryHandlerResult::COMMIT};
      };

      break;
    }
    case DatabaseInfoQuery::InfoType::METRICS: {
#ifdef MG_ENTERPRISE
      if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
        throw QueryRuntimeException(license::LicenseCheckErrorToString(
            license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "SHOW METRICS INFO"));
      }
      std::optional<utils::UUID> current_uuid;
      if (current_db.db_acc_) {
        current_uuid = (*current_db.db_acc_)->uuid();
      }
      header = {"name", "type", "metric type", "value"};
      handler = [current_uuid] {
        std::vector<metrics::MetricInfo> metric_rows;
        if (current_uuid) {
          auto result = metrics::Metrics().GetDbMetricsInfo(*current_uuid);
          if (!result) {
            throw QueryRuntimeException("{}", result.error());
          }
          metric_rows = std::move(*result);
        }
        auto const global = metrics::Metrics().GetGlobalMetricsInfo();
        metric_rows.insert(metric_rows.end(), global.begin(), global.end());
        auto const process = metrics::Metrics().GetProcessMetricsInfo();
        metric_rows.insert(metric_rows.end(), process.begin(), process.end());
        std::vector<std::vector<TypedValue>> results;
        results.reserve(metric_rows.size());
        for (auto const &m : metric_rows) {
          results.push_back({TypedValue(m.name),
                             TypedValue(m.type),
                             TypedValue(m.metric_type),
                             std::visit([](auto v) { return TypedValue(v); }, m.value)});
        }
        std::ranges::sort(results, [](auto const &record_1, auto const &record_2) {
          auto const key_1 = std::tie(record_1[1].ValueString(), record_1[2].ValueString(), record_1[0].ValueString());
          auto const key_2 = std::tie(record_2[1].ValueString(), record_2[2].ValueString(), record_2[0].ValueString());
          return key_1 < key_2;
        });
        return std::pair{results, QueryHandlerResult::COMMIT};
      };
#else
      throw EnterpriseOnlyException();
#endif
      break;
    }
    case DatabaseInfoQuery::InfoType::VECTOR_INDEX: {
      header = {
          "index_name", "label", "property", "capacity", "dimension", "metric", "size", "scalar_kind", "index_type"};
      handler = [database] {
        auto *storage = database->storage();
        auto ai = storage->GetActiveIndices();
        auto vector_indices = ai->vector_->ListVectorIndicesInfo();
        auto vector_edge_indices = ai->vector_edge_->ListVectorIndicesInfo();
        std::vector<std::vector<TypedValue>> results;
        results.reserve(vector_indices.size());

        for (const auto &spec : vector_indices) {
          results.push_back({TypedValue(spec.index_name),
                             TypedValue(spec.label_filter.Format([&](auto id) { return storage->LabelToName(id); })),
                             TypedValue(storage->PropertyToName(spec.property)),
                             TypedValue(static_cast<int64_t>(spec.capacity)),
                             TypedValue(spec.dimension),
                             TypedValue(spec.metric),
                             TypedValue(static_cast<int64_t>(spec.size)),
                             TypedValue(spec.scalar_kind),
                             TypedValue(VectorIndexTypeToString(storage::VectorIndexType::ON_NODES))});
        }

        for (const auto &spec : vector_edge_indices) {
          results.push_back(
              {TypedValue(spec.index_name),
               TypedValue(spec.edge_type_filter.Format([&](auto id) { return storage->EdgeTypeToName(id); })),
               TypedValue(storage->PropertyToName(spec.property)),
               TypedValue(static_cast<int64_t>(spec.capacity)),
               TypedValue(spec.dimension),
               TypedValue(spec.metric),
               TypedValue(static_cast<int64_t>(spec.size)),
               TypedValue(spec.scalar_kind),
               TypedValue(VectorIndexTypeToString(storage::VectorIndexType::ON_EDGES))});
        }

        return std::pair{results, QueryHandlerResult::COMMIT};
      };
      break;
    }
  }
#ifdef MG_ENTERPRISE
  if (auto const &branch = current_db.branch_core(); branch != nullptr) [[unlikely]] {
    if (info_query->info_type_ == DatabaseInfoQuery::InfoType::NODE_LABELS ||
        info_query->info_type_ == DatabaseInfoQuery::InfoType::EDGE_TYPES) {
      handler = WithBranchNames(std::move(handler),
                                branch,
                                database->storage(),
                                info_query->info_type_ == DatabaseInfoQuery::InfoType::NODE_LABELS);
    }
  }
#endif

  return PreparedQuery{
      .header = std::move(header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(handler),
                        action = QueryHandlerResult::NOTHING,
                        pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto [results, action_on_complete] = handler();
          action = action_on_complete;
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }

        if (pull_plan->Pull(stream, n)) {
          return action;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

#ifdef MG_ENTERPRISE
// The counts, average degree and unreleased deltas are the branch's; a `branch` row names the branch. Memory, disk and
// isolation figures stay the database's. The vertex count leaves out the base vertices the branch deleted.
std::vector<std::vector<TypedValue>> BranchStorageInfo(std::vector<std::vector<TypedValue>> rows,
                                                       versioning::BranchCore &core, const std::string &branch) {
  auto counts = core.ApproximateCounts();
  // A refused short accessor (timeout, fork pin gone) leaves the count uncorrected rather than failing the query.
  uint64_t deleted = 0;
  try {
    deleted = core.Access(storage::StorageAccessType::READ, std::nullopt, flags::run_time::GetStorageAccessTimeoutSec())
                  ->DeletedBaseVertexCount(storage::View::OLD);
  } catch (const std::exception &) {  // NOLINT(bugprone-empty-catch)
  }
  counts.vertices -= std::min(counts.vertices, deleted);
  for (auto &row : rows) {
    if (auto const &key = row[0].ValueString(); key == "vertex_count") {
      row[1] = TypedValue(static_cast<int64_t>(counts.vertices));
    } else if (key == "edge_count") {
      row[1] = TypedValue(static_cast<int64_t>(counts.edges));
    } else if (key == "unreleased_delta_objects") {
      row[1] = TypedValue(static_cast<int64_t>(core.UnreleasedDeltas()));
    } else if (key == "average_degree") {
      row[1] = TypedValue(
          counts.vertices == 0 ? 0.0 : 2.0 * static_cast<double>(counts.edges) / static_cast<double>(counts.vertices));
    }
  }
  rows.push_back({TypedValue("branch"), TypedValue(branch)});
  return rows;
}

#endif
PreparedQuery PrepareSystemInfoQuery(ParsedQuery parsed_query, bool in_explicit_transaction, CurrentDB &current_db,
                                     std::optional<storage::IsolationLevel> interpreter_isolation_level,
                                     std::optional<storage::IsolationLevel> next_transaction_isolation_level,
                                     InterpreterContext *interpreter_context) {
  if (in_explicit_transaction) {
    throw InfoInMulticommandTxException();
  }

  auto *info_query = utils::Downcast<SystemInfoQuery>(parsed_query.query);
  std::vector<std::string> header;
  std::function<std::pair<std::vector<std::vector<TypedValue>>, QueryHandlerResult>()> handler;

  switch (info_query->info_type_) {
    case SystemInfoQuery::InfoType::STORAGE: {
#ifdef MG_ENTERPRISE
      if (interpreter_context->coordinator_state_ && interpreter_context->coordinator_state_->IsCoordinator()) {
        throw QueryRuntimeException("Coordinators don't have storage!");
      }
#endif
      auto *dbms_handler = interpreter_context->dbms_handler;
#ifdef MG_ENTERPRISE
      // SHOW STORAGE INFO ON <cold> serves the durable as-of-suspend snapshot instead of tripping
      // the Get_ cold seam (which would otherwise error). The numbers are MAIN's as-of-suspend snapshot;
      // physical fields (memory/disk) are MAIN-relative and labelled COLD.
      if (info_query->database_) {
        if (auto cold = dbms_handler->GetColdShowInfo(*info_query->database_)) {
          const auto &db_name = *info_query->database_;
          handler = [db_name,
                     cold = std::move(*cold)]() -> std::pair<std::vector<std::vector<TypedValue>>, QueryHandlerResult> {
            const auto &s = cold.stats;
            // The field set is identical to the HOT path so a client sees the same schema regardless of
            // state. Fields the as-of-suspend snapshot carries (data-shape stats + resident/peak memory)
            // are served from it; live-process-only fields with no snapshot value (query/vector/tenant
            // memory usage and the live tenant limit) default to 0/unlimited, since a COLD tenant runs
            // no queries and holds no live memory.
            const auto zero_bytes = utils::GetReadableSize(0.0);
            const std::vector<std::vector<TypedValue>> results{
                {TypedValue("name"), TypedValue(db_name)},
                {TypedValue("database_uuid"), TypedValue(static_cast<std::string>(cold.uuid))},
                {TypedValue("state"), TypedValue(cold.state)},
                {TypedValue("storage_mode"), TypedValue(StorageModeToString(s.storage_mode))},
                {TypedValue("vertex_count"), TypedValue(static_cast<int64_t>(s.vertex_count))},
                {TypedValue("edge_count"), TypedValue(static_cast<int64_t>(s.edge_count))},
                {TypedValue("average_degree"), TypedValue(s.average_degree)},
                {TypedValue("unreleased_delta_objects"), TypedValue(static_cast<int64_t>(s.unreleased_delta_objects))},
                {TypedValue("disk_usage"), TypedValue(utils::GetReadableSize(static_cast<double>(s.disk_usage)))},
                {TypedValue("graph_memory_tracked"),
                 TypedValue(utils::GetReadableSize(static_cast<double>(s.memory_res)))},
                {TypedValue("query_memory_tracked"), TypedValue(zero_bytes)},
                {TypedValue("vector_index_memory_tracked"), TypedValue(zero_bytes)},
                {TypedValue("tenant_memory_tracked"), TypedValue(zero_bytes)},
                {TypedValue("tenant_peak_memory_tracked"),
                 TypedValue(utils::GetReadableSize(static_cast<double>(s.peak_memory_res)))},
                {TypedValue("tenant_memory_limit"), TypedValue(std::string("unlimited"))},
                {TypedValue("storage_isolation_level"), TypedValue(IsolationLevelToString(s.isolation_level))},
            };
            return std::pair{results, QueryHandlerResult::NOTHING};
          };
          header = {"storage info", "value"};
          break;
        }
      }
#endif
      auto resolve_database = [&]() -> std::optional<dbms::DatabaseAccess> {
        if (info_query->database_) {
          const auto &db_name = *info_query->database_;
#ifdef MG_ENTERPRISE
          auto db = dbms_handler->Get(db_name);
#else
          auto db = dbms_handler->Get();
#endif
          if (!db) {
            throw QueryRuntimeException("Database '{}' was not found.", db_name);
          }
          return db;
        }
        if (info_query->is_current_database_) {
          if (!current_db.db_acc_) {
            throw QueryRuntimeException("No current database for the session.");
          }
          return current_db.db_acc_;
        }
        return std::nullopt;
      };
      auto database = resolve_database();

      if (database) {
#ifdef MG_ENTERPRISE
        // The session's branch applies when the database is the one the session is on.
        std::shared_ptr<versioning::BranchCore> branch_core;
        std::string branch;
        if (current_db.branch_core() != nullptr && current_db.db_acc_ && database->get() == current_db.db_acc_->get())
            [[unlikely]] {
          branch_core = current_db.branch_core();
          branch = branch_core->name();
        }
#endif
        handler = [db_acc = std::move(
                       *database)] mutable -> std::pair<std::vector<std::vector<TypedValue>>, QueryHandlerResult> {
          auto *db = db_acc.get();
          if (!db) throw QueryRuntimeException("Database was dropped during query execution.");
          if (auto *mh = db->metric_handles()) mh->show_storage_info.Increment();
          auto *storage = db->storage();
          auto info = storage->GetBaseInfo();
          const auto db_storage_memory = static_cast<double>(db->DbStorageMemoryUsage());
          const auto db_embedding_memory = static_cast<double>(db->DbEmbeddingMemoryUsage());
          const auto db_query_memory = static_cast<double>(db->DbQueryMemoryUsage());
          const auto db_total_memory = static_cast<double>(db->DbMemoryUsage());
          const auto db_peak_memory = static_cast<double>(db->DbPeakMemoryUsage());
          const auto tenant_limit = db->TenantMemoryLimit();

          const std::vector<std::vector<TypedValue>> results{
              {TypedValue("name"), TypedValue(storage->name())},
              {TypedValue("database_uuid"), TypedValue(static_cast<std::string>(storage->uuid()))},
              {TypedValue("state"), TypedValue(std::string("HOT"))},
              {TypedValue("storage_mode"), TypedValue(StorageModeToString(storage->GetStorageMode()))},
              {TypedValue("vertex_count"), TypedValue(static_cast<int64_t>(info.vertex_count))},
              {TypedValue("edge_count"), TypedValue(static_cast<int64_t>(info.edge_count))},
              {TypedValue("average_degree"), TypedValue(info.average_degree)},
              {TypedValue("unreleased_delta_objects"), TypedValue(static_cast<int64_t>(info.unreleased_delta_objects))},
              {TypedValue("disk_usage"), TypedValue(utils::GetReadableSize(static_cast<double>(info.disk_usage)))},
              {TypedValue("graph_memory_tracked"), TypedValue(utils::GetReadableSize(db_storage_memory))},
              {TypedValue("query_memory_tracked"), TypedValue(utils::GetReadableSize(db_query_memory))},
              {TypedValue("vector_index_memory_tracked"), TypedValue(utils::GetReadableSize(db_embedding_memory))},
              {TypedValue("tenant_memory_tracked"), TypedValue(utils::GetReadableSize(db_total_memory))},
              {TypedValue("tenant_peak_memory_tracked"), TypedValue(utils::GetReadableSize(db_peak_memory))},
              {TypedValue("tenant_memory_limit"),
               TypedValue(tenant_limit > 0 ? utils::GetReadableSize(static_cast<double>(tenant_limit))
                                           : std::string("unlimited"))},
              {TypedValue("storage_isolation_level"), TypedValue(IsolationLevelToString(storage->GetIsolationLevel()))},
              {TypedValue("health"), TypedValue(storage->IsBroken() ? "broken" : "ready")},
          };
          return std::pair{results, QueryHandlerResult::NOTHING};
        };
#ifdef MG_ENTERPRISE
        if (branch_core) [[unlikely]] {
          handler = [main_info = std::move(handler), core = std::move(branch_core), branch = std::move(branch)] {
            auto [rows, result] = main_info();
            return std::pair{BranchStorageInfo(std::move(rows), *core, branch), result};
          };
        }
#endif
      } else {
        handler = [interpreter_isolation_level, next_transaction_isolation_level] {
          metrics::Metrics().global.show_storage_info->Increment();
          const auto instance_info = GetInstanceStorageInfo();
          const std::vector<std::vector<TypedValue>> results{
              {TypedValue("vm_max_map_count"), TypedValue(instance_info.vm_max_map_count)},
              {TypedValue("memory_res"),
               TypedValue(utils::GetReadableSize(static_cast<double>(instance_info.memory_res)))},
              {TypedValue("peak_memory_res"),
               TypedValue(utils::GetReadableSize(static_cast<double>(instance_info.peak_memory_res)))},
              {TypedValue("disk_usage"),
               TypedValue(utils::GetReadableSize(static_cast<double>(instance_info.disk_usage)))},
              {TypedValue("disk_available"),
               TypedValue(instance_info.disk_available
                              ? utils::GetReadableSize(static_cast<double>(*instance_info.disk_available))
                              : std::string("unknown"))},
              {TypedValue("memory_tracked"),
               TypedValue(utils::GetReadableSize(static_cast<double>(utils::total_memory_tracker.Amount())))},
              {TypedValue("memory_limit"),
               TypedValue(utils::GetReadableSize(static_cast<double>(utils::total_memory_tracker.MaximumHardLimit())))},
              {TypedValue("license_memory_limit"), TypedValue([] {
                 auto info = license::global_license_checker.GetLicenseInfo().Lock();
                 const int64_t limit = info->has_value() ? (*info)->license.memory_limit : 0;
                 return limit > 0 ? utils::GetReadableSize(static_cast<double>(limit)) : std::string("unlimited");
               }())},
              {TypedValue("query+graph_memory_tracked"),
               TypedValue(utils::GetReadableSize(static_cast<double>(utils::graph_memory_tracker.Amount())))},
              {TypedValue("vector_index_memory_tracked"),
               TypedValue(utils::GetReadableSize(static_cast<double>(utils::vector_index_memory_tracker.Amount())))},
              {TypedValue("global_isolation_level"), TypedValue(IsolationLevelToString(flags::ParseIsolationLevel()))},
              {TypedValue("session_isolation_level"), TypedValue(IsolationLevelToString(interpreter_isolation_level))},
              {TypedValue("next_session_isolation_level"),
               TypedValue(IsolationLevelToString(next_transaction_isolation_level))},
              {TypedValue("global_storage_mode"), TypedValue(StorageModeToString(flags::ParseStorageMode()))}};
          return std::pair{results, QueryHandlerResult::NOTHING};
        };
      }
      header = {"storage info", "value"};
    } break;
    case SystemInfoQuery::InfoType::BUILD: {
      header = {"build info", "value"};
      handler = [] {
        const std::vector<std::vector<TypedValue>> results{
            {TypedValue("build_type"), TypedValue(utils::GetBuildInfo().build_name)}};
        return std::pair{results, QueryHandlerResult::NOTHING};
      };
    } break;
    case SystemInfoQuery::InfoType::FIPS: {
#ifdef MG_ENTERPRISE
      header = {"fips info", "value"};
      handler = [] {
        auto const fips = utils::GetFipsStatus();
        const std::vector<std::vector<TypedValue>> results{
            {TypedValue("enabled"), TypedValue(fips->enabled)},
            {TypedValue("module_name"), TypedValue(fips->provider_name)},
            {TypedValue("module_version"), TypedValue(fips->provider_version)},
            {TypedValue("password_algorithm"), TypedValue(std::string{auth::AsString(auth::CurrentHashAlgorithm())})},
            {TypedValue("tls_min_version"), TypedValue(fips->tls_min_version)}};
        return std::pair{results, QueryHandlerResult::NOTHING};
      };
#else
      throw EnterpriseOnlyException();
#endif
    } break;
    case SystemInfoQuery::InfoType::ACTIVE_USERS: {
      header = {"username", "session uuid", "login timestamp", "database", "database marked for deletion"};
      handler = [interpreter_context] {
        std::vector<std::vector<TypedValue>> results;
        for (const auto &result : GetActiveUsersInfo(interpreter_context)) {
          results.push_back({TypedValue(result.session_info.username),
                             TypedValue(result.session_info.uuid),
                             TypedValue(result.session_info.login_timestamp),
                             TypedValue(result.db_name),
                             TypedValue(result.db_marked_for_deletion)});
        }
        return std::pair{results, QueryHandlerResult::NOTHING};
      };
    } break;
    case SystemInfoQuery::InfoType::LICENSE: {
      header = {"license info", "value"};
      handler = [] {
        const auto license_info = license::global_license_checker.GetDetailedLicenseInfo();
        std::string memory_limit = "UNLIMITED";
        std::string memory_limit_policy = "Memory usage is not limited.";
        if (license_info.memory_limit != 0) {
          memory_limit = utils::GetReadableSize(static_cast<double>(license_info.memory_limit));
          memory_limit_policy = license_info.license_type == license::kLicenseTypeAiPlatform
                                    ? "Graph and query memory are limited. Vector index memory is not limited."
                                    : "All memory usage is limited.";
        }

        const std::vector<std::vector<TypedValue>> results{
            {TypedValue("organization_name"), TypedValue(license_info.organization_name)},
            {TypedValue("license_key"), TypedValue(license_info.license_key)},
            {TypedValue("is_valid"), TypedValue(license_info.is_valid)},
            {TypedValue("license_type"), TypedValue(license_info.license_type)},
            {TypedValue("valid_until"), TypedValue(license_info.valid_until)},
            {TypedValue("memory_limit"), TypedValue(memory_limit)},
            {TypedValue("status"), TypedValue(license_info.status)},
            {TypedValue("memory_limit_policy"), TypedValue(memory_limit_policy)},
        };

        return std::pair{results, QueryHandlerResult::NOTHING};
      };
    } break;
  }

  return PreparedQuery{
      .header = std::move(header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(handler),
                        action = QueryHandlerResult::NOTHING,
                        pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto [results, action_on_complete] = handler();
          action = action_on_complete;
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }
        if (pull_plan->Pull(stream, n)) {
          return action;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .db = info_query->database_};
}

PreparedQuery PrepareConstraintQuery(ParsedQuery parsed_query, bool in_explicit_transaction,
                                     std::vector<Notification> *notifications, CurrentDB &current_db) {
  if (in_explicit_transaction) {
    throw ConstraintInMulticommandTxException();
  }

  MG_ASSERT(current_db.db_acc_, "Constraint query expects a current DB");
  storage::Storage *storage = current_db.db_acc_->get()->storage();
  MG_ASSERT(current_db.db_transactional_accessor_, "Constraint query expects a DB transactional access");
  auto *dba = &*current_db.execution_db_accessor_;

  auto *constraint_query = utils::Downcast<ConstraintQuery>(parsed_query.query);
  std::function<void(Notification &)> handler;

  if (constraint_query->name_) {
    notifications->emplace_back(
        SeverityLevel::WARNING,
        NotificationCode::INDEX_CONSTRAINT_NAME_IGNORED,
        fmt::format("Constraint name '{}' is ignored. Memgraph does not support named constraints.",
                    *constraint_query->name_));
  }

  auto label = storage->NameToLabel(constraint_query->constraint_.label.name);
  std::vector<storage::PropertyId> properties;
  std::vector<std::string> properties_string;
  properties.reserve(constraint_query->constraint_.properties.size());
  properties_string.reserve(constraint_query->constraint_.properties.size());
  for (const auto &prop : constraint_query->constraint_.properties) {
    properties.push_back(storage->NameToProperty(prop.name));
    properties_string.push_back(prop.name);
  }
  auto properties_stringified = utils::Join(properties_string, ", ");

  Notification constraint_notification(SeverityLevel::INFO);
  switch (constraint_query->action_type_) {
    case ConstraintQuery::ActionType::CREATE: {
      constraint_notification.code = NotificationCode::CREATE_CONSTRAINT;

      switch (constraint_query->constraint_.type) {
        case Constraint::Type::NODE_KEY: {
          throw utils::NotYetImplemented("Node key constraints");
        }
        case Constraint::Type::EXISTS: {
          if (storage->GetStorageMode() == storage::StorageMode::IN_MEMORY_ANALYTICAL) {
            throw QueryRuntimeException("Existence constraints are not supported in analytical storage mode.");
          }
          if (properties.empty() || properties.size() > 1) {
            throw SyntaxException("Exactly one property must be used for existence constraints.");
          }
          constraint_notification.title = fmt::format("Created EXISTS constraint on label {} on properties {}.",
                                                      constraint_query->constraint_.label.name,
                                                      properties_stringified);
          handler = [storage,
                     dba,
                     label,
                     label_name = constraint_query->constraint_.label.name,
                     properties_stringified = std::move(properties_stringified),
                     properties = std::move(properties)](Notification &constraint_notification) {
            auto maybe_constraint_error = dba->CreateExistenceConstraint(label, properties[0]);

            if (!maybe_constraint_error) {
              const auto &error = maybe_constraint_error.error();
              std::visit(
                  [storage, &label_name, &properties_stringified, &constraint_notification]<typename T>(T &&arg) {
                    using ErrorType = std::remove_cvref_t<T>;
                    if constexpr (std::is_same_v<ErrorType, storage::ConstraintViolation>) {
                      auto &violation = arg;
                      MG_ASSERT(violation.properties.size() == 1U);
                      auto property_name = storage->PropertyToName(*violation.properties.begin());
                      throw QueryRuntimeException(
                          "Unable to create existence constraint :{}({}), because an "
                          "existing node violates it.",
                          label_name,
                          property_name);
                    } else if constexpr (std::is_same_v<ErrorType, storage::ConstraintDefinitionError>) {
                      constraint_notification.code = NotificationCode::EXISTENT_CONSTRAINT;
                      constraint_notification.title =
                          fmt::format("Constraint EXISTS on label {} on properties {} already exists.",
                                      label_name,
                                      properties_stringified);
                    } else if constexpr (std::is_same_v<ErrorType, storage::ConstraintDefinitionCancelationError>) {
                      // TODO: could also be SHUTDOWN...but this is good enough for now
                      throw HintedAbortError(AbortReason::TERMINATED);
                    } else {
                      static_assert(kAlwaysFalse<T>, "Missing type from variant visitor");
                    }
                  },
                  error);
            }
          };
          break;
        }
        case Constraint::Type::UNIQUE: {
          if (storage->GetStorageMode() == storage::StorageMode::IN_MEMORY_ANALYTICAL) {
            throw QueryRuntimeException("Unique constraints are not supported in analytical storage mode.");
          }
          std::set<storage::PropertyId> property_set;
          for (const auto &property : properties) {
            property_set.insert(property);
          }
          if (property_set.size() != properties.size()) {
            throw SyntaxException("The given set of properties contains duplicates.");
          }
          constraint_notification.title = fmt::format("Created UNIQUE constraint on label {} on properties {}.",
                                                      constraint_query->constraint_.label.name,
                                                      utils::Join(properties_string, ", "));
          handler = [storage,
                     dba,
                     label,
                     label_name = constraint_query->constraint_.label.name,
                     properties_stringified = std::move(properties_stringified),
                     property_set = std::move(property_set)](Notification &constraint_notification) {
            auto maybe_constraint_error = dba->CreateUniqueConstraint(label, property_set);
            if (!maybe_constraint_error) {
              const auto &error = maybe_constraint_error.error();
              std::visit(
                  [storage, &label_name, &properties_stringified, &constraint_notification]<typename T>(T &&arg) {
                    using ErrorType = std::remove_cvref_t<T>;
                    if constexpr (std::is_same_v<ErrorType, storage::ConstraintViolation>) {
                      auto &violation = arg;
                      auto violation_label_name = storage->LabelToName(violation.label);
                      std::stringstream property_names_stream;
                      utils::PrintIterable(
                          property_names_stream, violation.properties, ", ", [storage](auto &stream, const auto &prop) {
                            stream << storage->PropertyToName(prop);
                          });
                      throw QueryRuntimeException(
                          "Unable to create unique constraint :{}({}), because an "
                          "existing node violates it.",
                          violation_label_name,
                          property_names_stream.str());
                    } else if constexpr (std::is_same_v<ErrorType, storage::ConstraintDefinitionError>) {
                      constraint_notification.code = NotificationCode::EXISTENT_CONSTRAINT;
                      constraint_notification.title =
                          fmt::format("Constraint UNIQUE on label {} and properties {} couldn't be created.",
                                      label_name,
                                      properties_stringified);
                    } else if constexpr (std::is_same_v<ErrorType, storage::ConstraintDefinitionCancelationError>) {
                      // TODO: could also be SHUTDOWN...but this is good enough for now
                      throw HintedAbortError(AbortReason::TERMINATED);
                    } else {
                      static_assert(kAlwaysFalse<T>, "Missing type from variant visitor");
                    }
                  },
                  error);
            }
            switch (maybe_constraint_error.value()) {
              case storage::UniqueConstraints::CreationStatus::EMPTY_PROPERTIES:
                throw SyntaxException(
                    "At least one property must be used for unique "
                    "constraints.");
              case storage::UniqueConstraints::CreationStatus::PROPERTIES_SIZE_LIMIT_EXCEEDED:
                throw SyntaxException(
                    "Too many properties specified. Limit of {} properties "
                    "for unique constraints is exceeded.",
                    storage::kUniqueConstraintsMaxProperties);
              case storage::UniqueConstraints::CreationStatus::ALREADY_EXISTS:
                constraint_notification.code = NotificationCode::EXISTENT_CONSTRAINT;
                constraint_notification.title =
                    fmt::format("Constraint UNIQUE on label {} on properties {} already exists.",
                                label_name,
                                properties_stringified);
                break;
              case storage::UniqueConstraints::CreationStatus::SUCCESS:
                break;
            }
          };
          break;
        }
        case Constraint::Type::TYPE: {
          if (storage->GetStorageMode() == storage::StorageMode::IN_MEMORY_ANALYTICAL) {
            throw QueryRuntimeException("Type constraints are not supported in analytical storage mode.");
          }
          auto const maybe_constraint_type = constraint_query->constraint_.type_constraint;
          MG_ASSERT(maybe_constraint_type);
          auto const constraint_type = *maybe_constraint_type;

          constraint_notification.title = fmt::format("Created IS TYPED {} constraint on label {} on property {}.",
                                                      storage::TypeConstraintKindToString(constraint_type),
                                                      constraint_query->constraint_.label.name,
                                                      properties_stringified);
          handler = [storage,
                     dba,
                     label,
                     label_name = constraint_query->constraint_.label.name,
                     constraint_type,
                     properties_stringified = std::move(properties_stringified),
                     properties = std::move(properties)](Notification & /**/) {
            auto maybe_constraint_error = dba->CreateTypeConstraint(label, properties[0], constraint_type);

            if (!maybe_constraint_error) {
              const auto &error = maybe_constraint_error.error();
              std::visit(
                  [storage,
                   &label_name,
                   &properties_stringified,
                   constraint_type]<typename T>(T const &arg) {  // TODO: using universal reference gives clang tidy
                                                                 // error but it used above with no problem?
                    using ErrorType = std::remove_cvref_t<T>;
                    if constexpr (std::is_same_v<ErrorType, storage::ConstraintViolation>) {
                      auto &violation = arg;
                      MG_ASSERT(violation.properties.size() == 1U);
                      auto property_name = storage->PropertyToName(*violation.properties.begin());
                      throw QueryRuntimeException(
                          "Unable to create IS TYPED {} constraint on :{}({}), because an "
                          "existing node violates it.",
                          storage::TypeConstraintKindToString(constraint_type),
                          label_name,
                          property_name);
                    } else if constexpr (std::is_same_v<ErrorType, storage::ConstraintDefinitionError>) {
                      throw QueryRuntimeException("Constraint IS TYPED {} on :{}({}) already exists",
                                                  storage::TypeConstraintKindToString(constraint_type),
                                                  label_name,
                                                  properties_stringified);
                    } else if constexpr (std::is_same_v<ErrorType, storage::ConstraintDefinitionCancelationError>) {
                      // TODO: could also be SHUTDOWN...but this is good enough for now
                      throw HintedAbortError(AbortReason::TERMINATED);
                    } else {
                      static_assert(kAlwaysFalse<T>, "Missing type from variant visitor");
                    }
                  },
                  error);
            }
          };
          break;
        }
      }
    } break;
    case ConstraintQuery::ActionType::DROP: {
      constraint_notification.code = NotificationCode::DROP_CONSTRAINT;

      switch (constraint_query->constraint_.type) {
        case Constraint::Type::NODE_KEY:
          throw utils::NotYetImplemented("Node key constraints");
        case Constraint::Type::EXISTS: {
          if (properties.empty() || properties.size() > 1) {
            throw SyntaxException("Exactly one property must be used for existence constraints.");
          }
          constraint_notification.title = fmt::format("Dropped EXISTS constraint on label {} on properties {}.",
                                                      constraint_query->constraint_.label.name,
                                                      utils::Join(properties_string, ", "));
          handler = [dba,
                     label,
                     label_name = constraint_query->constraint_.label.name,
                     properties_stringified = std::move(properties_stringified),
                     properties = std::move(properties)](Notification &constraint_notification) {
            auto maybe_constraint_error = dba->DropExistenceConstraint(label, properties[0]);
            if (!maybe_constraint_error) {
              constraint_notification.code = NotificationCode::NONEXISTENT_CONSTRAINT;
              constraint_notification.title = fmt::format(
                  "Constraint EXISTS on label {} on properties {} doesn't exist.", label_name, properties_stringified);
            }
            return std::vector<std::vector<TypedValue>>();
          };
          break;
        }
        case Constraint::Type::UNIQUE: {
          std::set<storage::PropertyId> property_set;
          for (const auto &property : properties) {
            property_set.insert(property);
          }
          if (property_set.size() != properties.size()) {
            throw SyntaxException("The given set of properties contains duplicates.");
          }
          constraint_notification.title = fmt::format("Dropped UNIQUE constraint on label {} on properties {}.",
                                                      constraint_query->constraint_.label.name,
                                                      utils::Join(properties_string, ", "));
          handler = [dba,
                     label,
                     label_name = constraint_query->constraint_.label.name,
                     properties_stringified = std::move(properties_stringified),
                     property_set = std::move(property_set)](Notification &constraint_notification) {
            auto res = dba->DropUniqueConstraint(label, property_set);
            switch (res) {
              case storage::UniqueConstraints::DeletionStatus::EMPTY_PROPERTIES:
                throw SyntaxException(
                    "At least one property must be used for unique "
                    "constraints.");
                break;
              case storage::UniqueConstraints::DeletionStatus::PROPERTIES_SIZE_LIMIT_EXCEEDED:
                throw SyntaxException(
                    "Too many properties specified. Limit of {} properties for "
                    "unique constraints is exceeded.",
                    storage::kUniqueConstraintsMaxProperties);
                break;
              case storage::UniqueConstraints::DeletionStatus::NOT_FOUND:
                constraint_notification.code = NotificationCode::NONEXISTENT_CONSTRAINT;
                constraint_notification.title =
                    fmt::format("Constraint UNIQUE on label {} on properties {} doesn't exist.",
                                label_name,
                                properties_stringified);
                break;
              case storage::UniqueConstraints::DeletionStatus::SUCCESS:
                break;
            }
            return std::vector<std::vector<TypedValue>>();
          };
          break;
        }
        case Constraint::Type::TYPE: {
          auto const maybe_constraint_type = constraint_query->constraint_.type_constraint;
          MG_ASSERT(maybe_constraint_type);
          auto const constraint_type = *maybe_constraint_type;

          constraint_notification.title = fmt::format("Dropped IS TYPED {} constraint on label {} on properties {}.",
                                                      storage::TypeConstraintKindToString(constraint_type),
                                                      constraint_query->constraint_.label.name,
                                                      utils::Join(properties_string, ", "));
          handler = [dba,
                     label,
                     label_name = constraint_query->constraint_.label.name,
                     constraint_type,
                     properties_stringified = std::move(properties_stringified),
                     properties = std::move(properties)](Notification & /**/) {
            auto maybe_constraint_error = dba->DropTypeConstraint(label, properties[0], constraint_type);
            if (!maybe_constraint_error) {
              throw QueryRuntimeException("Constraint IS TYPED {} on :{}({}) doesn't exist",
                                          storage::TypeConstraintKindToString(constraint_type),
                                          label_name,
                                          properties_stringified);
            }
            return std::vector<std::vector<TypedValue>>();
          };
          break;
        }
      }
    } break;
  }

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler =
          [handler = std::move(handler), constraint_notification = std::move(constraint_notification), notifications](
              AnyStream * /*stream*/, std::optional<int> /*n*/) mutable {
            handler(constraint_notification);
            notifications->push_back(constraint_notification);
            return QueryHandlerResult::COMMIT;
          },
      .rw_type = RWType::NONE};
}

#ifdef MG_ENTERPRISE
// Applies only to names minted by CREATE/RENAME; databases restored or replicated under older names are not checked.
constexpr size_t kMaxDatabaseNameLength = 63;
constexpr std::string_view kInvalidDatabaseNameMsg =
    "Invalid database name: a name must be 1-63 bytes long, contain no control characters, and not start or end with "
    "a space.";

bool IsValidDatabaseName(std::string_view name) {
  if (name.empty() || name.size() > kMaxDatabaseNameLength) return false;
  if (name.front() == ' ' || name.back() == ' ') return false;
  return std::ranges::none_of(name, [](char c) {
    const auto u = static_cast<unsigned char>(c);
    return u < 0x20 || u == 0x7F;
  });
}
#endif

PreparedQuery PrepareMultiDatabaseQuery(ParsedQuery parsed_query, InterpreterContext *interpreter_context,
                                        Interpreter &interpreter) {
#ifdef MG_ENTERPRISE
  if (!license::global_license_checker.IsEnterpriseValidFast()) {
    throw QueryRuntimeException(
        license::LicenseCheckErrorToString(license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "multi-tenancy"));
  }

  auto *query = utils::Downcast<MultiDatabaseQuery>(parsed_query.query);
  auto *db_handler = interpreter_context->dbms_handler;

  const bool is_replica = interpreter_context->repl_state->ReadLock()->IsReplica();
  const bool versioning_enabled = db_handler->default_config().experimental_versioning;
  const auto throw_if_reserved = [versioning_enabled](std::string_view name) {
    if (dbms::IsReservedDatabaseName(name, versioning_enabled)) {
      throw QueryException("Database name '{}' is invalid: '@' is reserved for <database>@<branch> addressing.", name);
    }
  };

  switch (query->action_) {
    case MultiDatabaseQuery::Action::CREATE: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }
      if (!IsValidDatabaseName(query->db_name_)) throw QueryRuntimeException(kInvalidDatabaseNameMsg);
      throw_if_reserved(query->db_name_);
      return PreparedQuery{
          .header = {"STATUS"},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler = [db_name = query->db_name_, db_handler, interpreter = &interpreter, interpreter_context](
                               AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
            if (!interpreter->system_transaction_) {
              throw QueryException("Expected to be in a system transaction");
            }
            std::vector<std::vector<TypedValue>> status;
            std::string res;

            const auto success = db_handler->New(db_name, interpreter->system_transaction_ptr());
            if (!success) {
              switch (success.error()) {
                case dbms::NewError::EXISTS:
                  res = db_name + " already exists.";
                  break;
                case dbms::NewError::DEFUNCT:
                  throw QueryRuntimeException(
                      "{} is broken and in an unknown state. Try to delete it again or clean up storage and restart "
                      "Memgraph.");
                case dbms::NewError::GENERIC:
                  throw QueryRuntimeException("Failed while creating {}", db_name);
                case dbms::NewError::NO_CONFIGS:
                  throw QueryRuntimeException("No configuration found while trying to create {}", db_name);
              }
            } else {
              res = "Successfully created database " + db_name;
            }
            status.emplace_back(std::vector<TypedValue>{TypedValue(res)});
            auto pull_plan = std::make_shared<PullPlanVector>(std::move(status));
            if (pull_plan->Pull(stream, n)) {
              return QueryHandlerResult::COMMIT;
            }
            return std::nullopt;
          },
          .rw_type = RWType::W,
          .db = std::string(dbms::kSystemDB)};
    }
    case MultiDatabaseQuery::Action::DROP: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }

      return PreparedQuery{
          .header = {"STATUS"},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler = [db_name = query->db_name_,
                            force = query->force_,
                            db_handler,
                            interpreter_context,
                            auth = interpreter_context->auth,
                            interpreter = &interpreter](
                               AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
            if (!interpreter->system_transaction_) {
              throw QueryException("Expected to be in a system transaction");
            }
            std::vector<std::vector<TypedValue>> status;

            try {
              // Remove database
              dbms::DbmsHandler::DeleteResult success;
              if (force) {
                success = db_handler->Delete(db_name, interpreter->system_transaction_ptr());
                if (success) {
                  // Try to terminate all interpreters using the database
                  // Best effort approach, if it fails, user will continue using the db until they commit/abort
                  // Get access to the interpreter context to notify all active interpreters
                  interpreter_context->interpreters.WithLock(
                      [db_name, interpreter_context, interpreter](auto &interpreters) {
                        auto privilege_checker = [](QueryUserOrRole *user_or_role, std::string const &db_name) {
                          return user_or_role &&
                                 user_or_role->IsAuthorized({query::AuthQuery::Privilege::TRANSACTION_MANAGEMENT},
                                                            db_name,
                                                            &query::up_to_date_policy);
                        };
                        interpreter_context->TerminateTransactions(
                            interpreters,
                            InterpreterContext::ShowTransactionsUsingDBName(interpreters, db_name),
                            interpreter->user_or_role_.get(),
                            privilege_checker);
                      });
                }
              } else {
                success = db_handler->TryDelete(db_name, interpreter->system_transaction_ptr());
              }
              if (success) {
                // Remove from auth
                if (auth) auth->DeleteDatabase(db_name, interpreter->system_transaction_ptr());
              } else {
                switch (success.error()) {
                  case dbms::DeleteError::DEFAULT_DB:
                    throw QueryRuntimeException("Cannot delete the default database.");
                  case dbms::DeleteError::NON_EXISTENT:
                    throw QueryRuntimeException("{} does not exist.", db_name);
                  case dbms::DeleteError::ALREADY_DROPPING:
                    throw QueryRuntimeException("Database {} is currently being dropped.", db_name);
                  case dbms::DeleteError::USING:
                    throw QueryRuntimeException("Cannot delete {}, it is currently being used.", db_name);
                  case dbms::DeleteError::FAIL:
                    throw QueryRuntimeException("Failed while deleting {}", db_name);
                  case dbms::DeleteError::DISK_FAIL:
                    throw QueryRuntimeException("Failed to clean storage of {}", db_name);
                }
              }
            } catch (const utils::BasicException &e) {
              throw QueryRuntimeException(e.what());
            }

            status.emplace_back(std::vector<TypedValue>{TypedValue("Successfully deleted " + db_name)});
            auto pull_plan = std::make_shared<PullPlanVector>(std::move(status));
            if (pull_plan->Pull(stream, n)) {
              return QueryHandlerResult::COMMIT;
            }
            return std::nullopt;
          },
          .rw_type = RWType::W,
          .db = query->db_name_};
    }
    case MultiDatabaseQuery::Action::RENAME: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }

      if (!query->new_db_name_) {
        throw QueryException("New database name is required for RENAME DATABASE query.");
      }
      if (!IsValidDatabaseName(*query->new_db_name_)) throw QueryRuntimeException(kInvalidDatabaseNameMsg);
      throw_if_reserved(*query->new_db_name_);

      return PreparedQuery{
          .header = {"STATUS"},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler =
              [old_name = query->db_name_, new_name = query->new_db_name_, db_handler, interpreter = &interpreter](
                  AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
            if (!interpreter->system_transaction_) {
              throw QueryException("Expected to be in a system transaction");
            }
            std::vector<std::vector<TypedValue>> status;
            std::string res;

            try {
              auto result = db_handler->Rename(old_name, *new_name, interpreter->system_transaction_ptr());
              if (result) {
                res = "Successfully renamed database " + old_name + " to " + *new_name;
              } else {
                switch (result.error()) {
                  case dbms::RenameError::DEFAULT_DB:
                    throw QueryRuntimeException("Cannot rename the default database.");
                  case dbms::RenameError::NON_EXISTENT:
                    throw QueryRuntimeException("Database {} does not exist.", old_name);
                  case dbms::RenameError::ALREADY_EXISTS:
                    throw QueryRuntimeException("Database {} already exists.", new_name);
                  case dbms::RenameError::USING:
                    throw QueryRuntimeException("Cannot rename {}, it is currently being used.", old_name);
                  case dbms::RenameError::FAIL:
                    throw QueryRuntimeException("Failed while renaming {}", old_name);
                  case dbms::RenameError::SAME_NAME:
                    throw QueryRuntimeException("New name cannot be the same as the old name.");
                  case dbms::RenameError::SUSPENDED:
                    throw QueryRuntimeException("Cannot rename database {}: it is suspended (cold). RESUME it first.",
                                                old_name);
                }
              }
            } catch (const utils::BasicException &e) {
              throw QueryRuntimeException(e.what());
            }

            status.emplace_back(std::vector<TypedValue>{TypedValue(res)});
            auto pull_plan = std::make_shared<PullPlanVector>(std::move(status));
            if (pull_plan->Pull(stream, n)) {
              return QueryHandlerResult::COMMIT;
            }
            return std::nullopt;
          },
          .rw_type = RWType::W,
          .db = query->db_name_};
    }
    case MultiDatabaseQuery::Action::SUSPEND: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }
      return PreparedQuery{
          .header = {"STATUS"},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler = [db_name = query->db_name_, db_handler, interpreter = &interpreter](
                               AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
            if (!interpreter->system_transaction_) {
              throw QueryException("Expected to be in a system transaction");
            }
            auto result = db_handler->Suspend(db_name, interpreter->system_transaction_ptr());
            if (!result) {
              switch (result.error()) {
                case dbms::DbmsHandler::SuspendError::DEFAULT_DB:
                  throw QueryRuntimeException("Cannot suspend the default database.");
                case dbms::DbmsHandler::SuspendError::NON_EXISTENT:
                  throw QueryRuntimeException("Database {} does not exist or is already cold.", db_name);
                case dbms::DbmsHandler::SuspendError::NOT_IN_MEMORY:
                  throw QueryRuntimeException(
                      "Database {} is not in-memory mode; only in-memory databases can be suspended.", db_name);
                case dbms::DbmsHandler::SuspendError::DURABILITY_INCOMPLETE:
                  throw QueryRuntimeException(
                      "Database {} does not have periodic snapshot+WAL durability enabled; cannot suspend safely.",
                      db_name);
                case dbms::DbmsHandler::SuspendError::ACTIVE_CONNECTIONS:
                  throw QueryRuntimeException("Database {} has active connections; cannot suspend while in use.",
                                              db_name);
              }
            }
            std::vector<std::vector<TypedValue>> status;
            status.emplace_back(
                std::vector<TypedValue>{TypedValue("Successfully suspended database " + std::string(db_name))});
            auto pull_plan = std::make_shared<PullPlanVector>(std::move(status));
            if (pull_plan->Pull(stream, n)) {
              return QueryHandlerResult::COMMIT;
            }
            return std::nullopt;
          },
          // W (like CREATE/DROP/RENAME DATABASE): SUSPEND mutates+replicates DB lifecycle state, so it
          // must respect the HA IsMainWriteable() gate (rejected on a coordinator-write-disabled MAIN).
          .rw_type = RWType::W,
          .db = query->db_name_};
    }
    case MultiDatabaseQuery::Action::RESUME: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }
      return PreparedQuery{
          .header = {"STATUS"},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler = [db_name = query->db_name_, db_handler, interpreter = &interpreter](
                               AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
            if (!interpreter->system_transaction_) {
              throw QueryException("Expected to be in a system transaction");
            }
            auto result = db_handler->Resume(db_name, interpreter->system_transaction_ptr());
            if (!result) {
              switch (result.error()) {
                case dbms::DbmsHandler::ResumeError::NON_EXISTENT:
                  throw QueryRuntimeException("Database {} does not exist or is not suspended.", db_name);
                case dbms::DbmsHandler::ResumeError::RECOVERY_FAILED:
                  throw QueryRuntimeException(
                      "Database {} failed to recover while resuming; it remains suspended (cold) and the resume can "
                      "be retried.",
                      db_name);
              }
            }
            std::string res;
            if (result->already_hot) {
              // Idempotent no-op (#18): keep the operation successful, but surface a distinguishable
              // STATUS message instead of a plain "Successfully resumed" so the client can tell this
              // apart from an actual COLD -> HOT rebuild.
              res = "Database " + std::string(db_name) + " is already resumed (HOT).";
            } else {
              res = "Successfully resumed database " + std::string(db_name);
            }
            std::vector<std::vector<TypedValue>> status;
            status.emplace_back(std::vector<TypedValue>{TypedValue(res)});
            auto pull_plan = std::make_shared<PullPlanVector>(std::move(status));
            if (pull_plan->Pull(stream, n)) {
              return QueryHandlerResult::COMMIT;
            }
            return std::nullopt;
          },
          // W (like CREATE/DROP/RENAME DATABASE): RESUME mutates+replicates DB lifecycle state, so it
          // must respect the HA IsMainWriteable() gate (rejected on a coordinator-write-disabled MAIN).
          .rw_type = RWType::W,
          .db = query->db_name_};
    }
  }
#else
  // here to satisfy clang-tidy
  (void)parsed_query;
  (void)interpreter_context;
  (void)interpreter;
  throw EnterpriseOnlyException();
#endif
}

#ifdef MG_ENTERPRISE
namespace {
versioning::VersionStore *CheckBranchPrerequisites(InterpreterContext *interpreter_context,
                                                   memgraph::dbms::DatabaseAccess &db_acc,
                                                   versioning::GateOperation op) {
  const auto &config = db_acc->config();
  if (const auto gate = versioning::CheckVersioningGate(
          op,
          {.flag_enabled = config.experimental_versioning,
           .enterprise_valid = license::global_license_checker.IsEnterpriseValidFast(),
           .is_in_memory_transactional =
               db_acc->storage()->GetStorageMode() == storage::StorageMode::IN_MEMORY_TRANSACTIONAL});
      !gate) {
    throw QueryRuntimeException(std::string(versioning::GateErrorMessage(gate.error())));
  }
  // Graph Versioning branches are not supported with replication in v1 (the registry is unreplicated).
  if (interpreter_context->repl_state->ReadLock()->IsReplica()) {
    throw QueryRuntimeException(
        "Graph Versioning branches are not supported with replication in v1: branch operations are refused on a "
        "REPLICA. Run them on the MAIN instance.");
  }
  // No registry unless the database started in IN_MEMORY_TRANSACTIONAL.
  auto *version_store = db_acc->version_store();
  if (version_store == nullptr) {
    throw QueryRuntimeException(
        "Graph versioning is not available for this database: it did not start in IN_MEMORY_TRANSACTIONAL storage "
        "mode.");
  }
  return version_store;
}

TypedValue CreatedAtValue(const versioning::BranchInfo &info) {
  return TypedValue(utils::LocalDateTime(static_cast<int64_t>(info.created_at_us)).ToStringWTZ());
}

size_t SessionsOnBranch(const std::map<uint64_t, size_t> &counts, uint64_t id) {
  const auto it = counts.find(id);
  return it == counts.end() ? 0 : it->second;
}

// The four columns after `current` show what a forgotten branch costs: its fork pin holds main's GC horizon like a
// long-open transaction. `status` is 'unavailable' for a branch whose files could not be recovered at startup.
std::vector<std::string> BranchColumns() {
  return {"name",
          "created_at",
          "sessions",
          "current",
          "fork_timestamp",
          "age_seconds",
          "holds_back_main_gc",
          "main_unreleased_deltas",
          "unreleased_deltas",
          "status",
          "status_reason"};
}

// oldest_fork_ts is the pin holding main's GC horizon back.
struct MainGcView {
  std::optional<uint64_t> oldest_fork_ts;
  int64_t unreleased_deltas;
};

MainGcView ReadMainGc(const versioning::VersionStore &version_store, const storage::Storage &main) {
  MainGcView view{.oldest_fork_ts = std::nullopt,
                  .unreleased_deltas = static_cast<int64_t>(main.metric_handles_.unreleased_delta_objects.Value())};
  for (const auto &listing : version_store.List()) {
    view.oldest_fork_ts = view.oldest_fork_ts ? std::min(*view.oldest_fork_ts, listing.fork_ts) : listing.fork_ts;
  }
  return view;
}

TypedValue AgeSecondsValue(const versioning::BranchInfo &info) {
  const auto now_us =
      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
          .count();
  return TypedValue(std::max<int64_t>(0, (now_us - static_cast<int64_t>(info.created_at_us)) / 1'000'000));
}

// `listing` is null for main, which has no fork.
std::vector<TypedValue> BranchRow(const std::string &name, const versioning::VersionStore::Listing *listing,
                                  size_t sessions, bool current, const MainGcView &gc) {
  return {TypedValue(name),
          listing ? CreatedAtValue(listing->info) : TypedValue(),
          TypedValue(static_cast<int64_t>(sessions)),
          TypedValue(current),
          listing ? TypedValue(static_cast<int64_t>(listing->fork_ts)) : TypedValue(),
          listing ? AgeSecondsValue(listing->info) : TypedValue(),
          listing ? TypedValue(gc.oldest_fork_ts == listing->fork_ts) : TypedValue(),
          TypedValue(gc.unreleased_deltas),
          listing ? TypedValue(static_cast<int64_t>(listing->unreleased_deltas)) : TypedValue(),
          TypedValue(listing && listing->unavailable_reason ? "unavailable" : "available"),
          listing && listing->unavailable_reason ? TypedValue(*listing->unavailable_reason) : TypedValue()};
}

// Keyed by branch id; 0 is main.
std::map<uint64_t, size_t> CountSessionsPerBranch(InterpreterContext *interpreter_context, std::string_view db_name) {
  return interpreter_context->interpreters.WithLock([&](const auto &interpreters) {
    std::map<uint64_t, size_t> counts;
    for (const Interpreter *interpreter : interpreters) {
      if (interpreter->current_db_.foreign_db_view().name != db_name) continue;
      ++counts[interpreter->current_db_.foreign_branch_id()];
    }
    return counts;
  });
}

PreparedQuery PrepareShowBranchQuery(ParsedQuery parsed_query, std::optional<std::string> requested,
                                     InterpreterContext *interpreter_context, CurrentDB &current_db,
                                     versioning::VersionStore *version_store) {
  return PreparedQuery{
      .header = BranchColumns(),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [version_store,
                        &current_db,
                        interpreter_context,
                        requested = std::move(requested),
                        pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          const auto current = current_db.CurrentVersion().value_or("main");
          const auto &branch = requested ? *requested : current;
          std::optional<versioning::VersionStore::Listing> info;
          if (branch != "main") {
            info = version_store->Get(branch);
            if (!info) throw QueryRuntimeException("Branch '{}' does not exist.", branch);
          }
          const auto counts = CountSessionsPerBranch(interpreter_context, (*current_db.db_acc_)->name());
          std::vector<std::vector<TypedValue>> rows;
          rows.push_back(BranchRow(branch,
                                   info ? &*info : nullptr,
                                   SessionsOnBranch(counts, info ? info->info.id : 0),
                                   branch == current,
                                   ReadMainGc(*version_store, *(*current_db.db_acc_)->storage())));
          pull_plan = std::make_shared<PullPlanVector>(std::move(rows));
        }
        if (pull_plan->Pull(stream, n)) return QueryHandlerResult::COMMIT;
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareShowBranchesQuery(ParsedQuery parsed_query, memgraph::dbms::DatabaseAccess target_db_acc,
                                       versioning::VersionStore *version_store, InterpreterContext *interpreter_context,
                                       CurrentDB &current_db) {
  // The Bolt layer authorizes against `.db`, which must be the listed database, not the session's.
  auto db_name = std::string{target_db_acc->name()};
  return PreparedQuery{
      .header = BranchColumns(),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [target_db_acc = std::move(target_db_acc),
                        version_store,
                        &current_db,
                        interpreter_context,
                        pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          const auto counts = CountSessionsPerBranch(interpreter_context, target_db_acc->name());
          // `current` marks the caller's own branch, which is in the caller's database only.
          const bool same_database = current_db.db_acc_ && *current_db.db_acc_ == target_db_acc;
          const auto &session_branch = current_db.CurrentVersion();
          std::vector<std::vector<TypedValue>> rows;
          const auto gc = ReadMainGc(*version_store, *target_db_acc->storage());
          rows.push_back(BranchRow("main", nullptr, SessionsOnBranch(counts, 0), same_database && !session_branch, gc));
          for (const auto &listing : version_store->List()) {
            rows.push_back(BranchRow(listing.name,
                                     &listing,
                                     SessionsOnBranch(counts, listing.info.id),
                                     same_database && session_branch == listing.name,
                                     gc));
          }
          pull_plan = std::make_shared<PullPlanVector>(std::move(rows));
        }
        if (pull_plan->Pull(stream, n)) return QueryHandlerResult::COMMIT;
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .db = std::move(db_name)};
}

PreparedQuery PrepareCreateBranchQuery(ParsedQuery parsed_query, std::string name, storage::Storage *main,
                                       versioning::VersionStore *version_store) {
  if (const auto valid = versioning::ValidateBranchName(name); !valid) throw QueryRuntimeException(valid.error());
  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [version_store, main, name = std::move(name)](
                           AnyStream * /*stream*/, std::optional<int> /*n*/) -> std::optional<QueryHandlerResult> {
        uint64_t id = 0;
        {
          // Shared access to main until the branch is registered keeps out operations that refuse while branches exist
          // (they check under exclusive access), and holds the storage mode checked below. Taken on main, not the
          // branch. Released before the core is built: the build opens main again, and a thread holding main_lock_
          // must not take a second hold.
          const utils::SharedResourceLockGuard main_access{main->main_lock_, utils::SharedResourceLockGuard::READ};
          if (main->GetStorageMode() != storage::StorageMode::IN_MEMORY_TRANSACTIONAL) {
            throw QueryRuntimeException(
                std::string{versioning::GateErrorMessage(versioning::GateError::kUnsupportedStorageMode)});
          }
          // A broken main came up empty; a branch forked from it would hide that.
          if (main->IsBroken()) throw QueryException(kBrokenDatabaseError);
          auto created = version_store->CreateBranch(name);
          if (!created) throw QueryRuntimeException(created.error());
          id = created->id;
        }
        // Every branch has its core from creation on, as after a restart. A branch that cannot be built is dropped
        // again, so a failed CREATE leaves nothing behind. FORCE: a session that raced onto the half-made branch must
        // not keep it registered; it has no core and fails.
        std::string failure;
        {
          auto checkout = version_store->Checkout(name);
          if (!checkout) {
            failure = std::move(checkout.error());
          } else if ((*checkout)->info().id != id) {
            failure = fmt::format("Branch '{}' was dropped while it was being created.", name);
          } else {
            try {
              auto core = (*checkout)->GetOrBuildCore([&] {
                return versioning::BuildCore(*static_cast<storage::InMemoryStorage *>(main),
                                             **checkout,
                                             flags::run_time::GetStorageAccessTimeoutSec());
              });
              if (core) return QueryHandlerResult::COMMIT;
              failure = std::move(core.error());
            } catch (const std::exception &e) {
              failure = e.what();
            }
            // Dropped while the checkout is held: our own checkout counts, and the branch directory goes with it.
            const auto dropped = version_store->DropBranch(name, true, 1, id);
            if (!dropped) {
              spdlog::error("Graph Versioning: cannot drop branch '{}' after its core failed to build: {}",
                            name,
                            dropped.error());
            }
          }
        }
        throw QueryRuntimeException(std::move(failure));
      },
      .rw_type = RWType::W};
}

std::vector<uint64_t> TransactionsOnBranch(const std::unordered_set<Interpreter *> &interpreters,
                                           std::string_view db_name, uint64_t id) {
  std::vector<uint64_t> ids;
  for (Interpreter *interpreter : interpreters) {
    const auto verifier = interpreter->TryAcquireForVerification();
    if (!verifier) continue;
    if (interpreter->current_db_.foreign_branch_id() != id ||
        interpreter->current_db_.foreign_db_view().name != db_name) {
      continue;
    }
    if (auto id = interpreter->GetTransactionId()) ids.push_back(*id);
  }
  return ids;
}

PreparedQuery PrepareDropBranchQuery(ParsedQuery parsed_query, std::string name, bool force,
                                     InterpreterContext *interpreter_context, CurrentDB &current_db,
                                     Interpreter &interpreter, versioning::VersionStore *version_store) {
  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [version_store, &current_db, interpreter_context, &interpreter, name = std::move(name), force](
                           AnyStream * /*stream*/, std::optional<int> /*n*/) -> std::optional<QueryHandlerResult> {
        // No info for an unknown branch: the drop reports it.
        const auto info = version_store->Get(name);
        // The session's own attach is not "in use"; it moves to main only after the drop succeeded.
        const bool on_it = info && current_db.OnBranch(info->info.id);
        const auto observed = info ? std::optional{info->info.id} : std::nullopt;
        auto dropped = version_store->DropBranch(name, force, on_it ? 1 : 0, observed);
        if (!dropped) throw QueryRuntimeException(dropped.error());
        switch (*dropped) {
          using enum versioning::DropResult;
          case kNotFound:
            throw QueryRuntimeException("Branch '{}' does not exist.", name);
          case kInUse:
            throw QueryRuntimeException(
                "Cannot drop branch '{}': it is in use by another session. Use DROP BRANCH '{}' FORCE.", name, name);
          case kDropped:
            break;
        }
        if (on_it) {
          // A client-pinned session never falls back to main; its next query reports the dropped branch.
          if (current_db.in_explicit_db_) {
            current_db.ReleaseDroppedBranch();
          } else {
            current_db.LeaveBranch();
          }
        }
        if (force && info) {
          // Best effort, like DROP DATABASE ... FORCE: an unterminated transaction keeps running.
          const auto db_name = (*current_db.db_acc_)->name();
          interpreter_context->interpreters.WithLock([&](auto &interpreters) {
            auto privilege_checker = [](QueryUserOrRole *user_or_role, std::string const &target_db) {
              return user_or_role &&
                     user_or_role->IsAuthorized(
                         {AuthQuery::Privilege::TRANSACTION_MANAGEMENT}, target_db, &query::up_to_date_policy);
            };
            interpreter_context->TerminateTransactions(interpreters,
                                                       TransactionsOnBranch(interpreters, db_name, info->info.id),
                                                       interpreter.user_or_role_.get(),
                                                       privilege_checker);
          });
        }
        return QueryHandlerResult::COMMIT;
      },
      .rw_type = RWType::W};
}

// Attaches the session to branch `name` with a counted checkout. A failure leaves the session without a branch; the
// checkout is released on unwind.
void AttachBranchEngine(CurrentDB &current_db, versioning::VersionStore *version_store, const std::string &name) {
  auto checkout = version_store->Checkout(name);
  if (!checkout) throw QueryRuntimeException(checkout.error());
  // CREATE BRANCH and startup recovery build every core. None is left only for a branch whose CREATE just failed and
  // is being dropped.
  auto core = (*checkout)->BuiltCore();
  if (!core) throw QueryRuntimeException("Branch '{}' does not exist.", name);
  current_db.SetBranch(std::move(core), std::move(*checkout));
}

// Parks the session's branch and attaches `target` ("main" attaches nothing). A failure restores the parked branch.
void ParkAndAttach(CurrentDB &current_db, versioning::VersionStore *version_store, const std::string &target) {
  current_db.ParkSessionBranch();
  try {
    if (target != "main") AttachBranchEngine(current_db, version_store, target);
  } catch (...) {
    current_db.RestoreSessionBranch();
    throw;
  }
}

// Moves the session to `target` ("main" or a branch); a failure leaves it where it was. False when it already was
// there. A session whose branch was dropped is never on it, even when the name was reused.
bool EnterSessionBranch(CurrentDB &current_db, versioning::VersionStore *version_store, const std::string &target) {
  if (target == "main") {
    if (!current_db.CurrentVersion()) return false;
  } else {
    const auto info = version_store->Get(target);
    if (!info) throw QueryRuntimeException("Branch '{}' does not exist.", target);
    if (current_db.OnBranch(info->info.id)) return false;
  }
  ParkAndAttach(current_db, version_store, target);
  current_db.DiscardParkedBranch();
  return true;
}

PreparedQuery PrepareUseBranchQuery(ParsedQuery parsed_query, std::string target, CurrentDB &current_db,
                                    versioning::VersionStore *version_store) {
  if (current_db.in_explicit_db_) {
    throw QueryException("Branch switching is prohibited if the session explicitly defines the database.");
  }
  // main is the way off a branch, so it needs database access only.
  auto privileges = std::move(parsed_query.required_privileges);
  if (target == "main") std::erase(privileges, AuthQuery::Privilege::BRANCH_USE);
  return PreparedQuery{
      .header = {"STATUS"},
      .privileges = std::move(privileges),
      .query_handler = [version_store,
                        &current_db,
                        target = std::move(target),
                        pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          const bool moved = EnterSessionBranch(current_db, version_store, target);
          std::vector<std::vector<TypedValue>> rows;
          rows.push_back({TypedValue(fmt::format("{} branch {}", moved ? "Using" : "Already using", target))});
          pull_plan = std::make_shared<PullPlanVector>(std::move(rows));
        }
        if (pull_plan->Pull(stream, n)) return QueryHandlerResult::COMMIT;
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

// The refusal Interpreter::CheckAuthorized gives for a missing BRANCH_USE / BRANCH_EDIT.
[[noreturn]] void ThrowMissingBranchPrivileges(std::string_view missing, const std::optional<std::string> &db) {
  if (!db) {
    throw QueryException(
        "You are not authorized to execute this query! Missing privilege: {}. Ask your database administrator to "
        "grant it.",
        missing);
  }
  throw QueryException(
      "You are not authorized to execute this query on database \"{}\"! Missing privilege: {}. Ask your database "
      "administrator to grant it.",
      *db,
      missing);
}

// A transaction binds one storage engine when it begins, so USING BRANCH runs only as an autocommit query. The
// target attaches before the Bolt-level check of Prepare's privileges, so BRANCH_USE is checked here first: a refusal
// must not reveal which branches exist or build their cores.
versioning::VersionStore *CheckUsingBranch(InterpreterContext *interpreter_context, CurrentDB &current_db,
                                           bool in_explicit_transaction, const QueryUserOrRole *user_or_role,
                                           std::string_view target) {
  if (in_explicit_transaction) {
    throw QueryRuntimeException("USING BRANCH is not allowed inside an explicit transaction.");
  }
  if (!current_db.db_acc_) throw DatabaseContextRequiredException("Database required for query execution.");
  if (const auto db = std::optional<std::string>{(*current_db.db_acc_)->name()};
      user_or_role != nullptr && target != "main" &&
      !user_or_role->IsAuthorized({AuthQuery::Privilege::BRANCH_USE}, db, &query::session_long_policy)) {
    ThrowMissingBranchPrivileges("BRANCH_USE", db);
  }
  return CheckBranchPrerequisites(interpreter_context, *current_db.db_acc_, versioning::GateOperation::kObserve);
}

// Runs the next transaction on `target` while the session keeps its branch: CurrentDB::CleanupDBTransaction restores
// the parked one when the transaction ends.
void EnterUsingBranch(CurrentDB &current_db, versioning::VersionStore *version_store, const std::string &target) {
  if (target == "main" ? !current_db.CurrentVersion() : current_db.CurrentVersion() == target) return;
  ParkAndAttach(current_db, version_store, target);
}
}  // namespace

// Branch queries open no storage accessor: the VersionStore has its own locking.
PreparedQuery PrepareVersioningQuery(ParsedQuery parsed_query, InterpreterContext *interpreter_context,
                                     CurrentDB &current_db, Interpreter &interpreter) {
  auto *query = utils::Downcast<VersioningQuery>(parsed_query.query);
  DMG_ASSERT(query);
  // No transaction opens here, which is where a session whose database was dropped from under it is noticed.
  if (!current_db.db_acc_) throw DatabaseContextRequiredException("Database required for query execution.");

  if (query->action_ == VersioningQuery::Action::SHOW_BRANCHES && query->for_database_) {
    // Authorised against the listed database before the lookup, so a refusal does not reveal whether it exists.
    if (auto *user_or_role = interpreter.user_or_role_.get();
        user_or_role != nullptr &&
        !user_or_role->IsAuthorized(
            {AuthQuery::Privilege::BRANCH_USE}, *query->for_database_, &query::session_long_policy)) {
      throw QueryRuntimeException(
          "You are not authorized to show branches of the database \"{}\"! Please contact your database "
          "administrator.",
          *query->for_database_);
    }
    auto target_db_acc = [&] {
      try {
        return interpreter_context->dbms_handler->Get(*query->for_database_);
      } catch (const utils::BasicException &e) {
        throw QueryRuntimeException(e.what());
      }
    }();
    auto *version_store =
        CheckBranchPrerequisites(interpreter_context, target_db_acc, versioning::GateOperation::kObserve);
    return PrepareShowBranchesQuery(
        std::move(parsed_query), std::move(target_db_acc), version_store, interpreter_context, current_db);
  }

  auto db_acc = *current_db.db_acc_;
  // Without a valid license branches are read-only and droppable, so only creating one needs it.
  const auto operation = query->action_ == VersioningQuery::Action::CREATE_BRANCH ? versioning::GateOperation::kCreate
                                                                                  : versioning::GateOperation::kObserve;
  auto *version_store = CheckBranchPrerequisites(interpreter_context, db_acc, operation);
  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parsed_query.parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
  auto name = GetOptionalStringValue(query->name_, evaluator);
  switch (query->action_) {
    case VersioningQuery::Action::SHOW_BRANCH:
      return PrepareShowBranchQuery(
          std::move(parsed_query), std::move(name), interpreter_context, current_db, version_store);
    case VersioningQuery::Action::SHOW_BRANCHES:
      return PrepareShowBranchesQuery(std::move(parsed_query), db_acc, version_store, interpreter_context, current_db);
    case VersioningQuery::Action::CREATE_BRANCH:
      DMG_ASSERT(name, "The grammar requires a branch name");
      return PrepareCreateBranchQuery(std::move(parsed_query), std::move(*name), db_acc->storage(), version_store);
    case VersioningQuery::Action::DROP_BRANCH:
      DMG_ASSERT(name, "The grammar requires a branch name");
      return PrepareDropBranchQuery(std::move(parsed_query),
                                    std::move(*name),
                                    query->force_,
                                    interpreter_context,
                                    current_db,
                                    interpreter,
                                    version_store);
    case VersioningQuery::Action::USE_BRANCH:
      DMG_ASSERT(name, "The grammar requires a branch name");
      return PrepareUseBranchQuery(std::move(parsed_query), std::move(*name), current_db, version_store);
  }
  LOG_FATAL("Should not get here -- unknown VersioningQuery action!");
}
#else
PreparedQuery PrepareVersioningQuery(ParsedQuery /*parsed_query*/, InterpreterContext * /*interpreter_context*/,
                                     CurrentDB & /*current_db*/, Interpreter & /*interpreter*/) {
  throw EnterpriseOnlyException();
}
#endif

PreparedQuery PrepareUseDatabaseQuery(ParsedQuery parsed_query, CurrentDB &current_db,
                                      InterpreterContext *interpreter_context,
                                      std::optional<std::function<void(std::string_view)>> on_change_cb) {
#ifdef MG_ENTERPRISE
  auto *query = utils::Downcast<UseDatabaseQuery>(parsed_query.query);
  auto *db_handler = interpreter_context->dbms_handler;

  if (current_db.in_explicit_db_) {
    throw QueryException("Database switching is prohibited if session explicitly defines the used database");
  }
  return PreparedQuery{
      .header = {"STATUS"},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [db_name = query->db_name_, db_handler, &current_db, on_change = std::move(on_change_cb)](
                           AnyStream *stream, std::optional<int> n) -> std::optional<QueryHandlerResult> {
        std::vector<std::vector<TypedValue>> status;
        std::string res;

        try {
          if (current_db.db_acc_ && db_name == current_db.db_acc_->get()->name()) {
            if (on_change) (*on_change)(db_name);  // Still an explicit choice of database
            // The dead-branch error names USE DATABASE as a way out, and on a REPLICA USE BRANCH is refused.
            if (current_db.BranchGone()) {
              current_db.LeaveBranch();
              res = "Using " + db_name;
            } else {
              res = "Already using " + db_name;
            }
          } else {
            auto tmp = db_handler->Get(db_name);
            if (on_change) (*on_change)(db_name);  // Will trow if cb fails
            current_db.SetCurrentDB(std::move(tmp), false);
            res = "Using " + db_name;
          }
        } catch (const utils::BasicException &e) {
          throw QueryRuntimeException(e.what());
        }

        status.emplace_back(std::vector<TypedValue>{TypedValue(res)});
        auto pull_plan = std::make_shared<PullPlanVector>(std::move(status));
        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .db = query->db_name_,
      .priority = utils::Priority::HIGH};
#else
  // here to satisfy clang-tidy
  (void)parsed_query;
  (void)current_db;
  (void)interpreter_context;
  (void)on_change_cb;
  throw EnterpriseOnlyException();
#endif
}

PreparedQuery PrepareShowDatabaseQuery(ParsedQuery parsed_query, CurrentDB &current_db) {
#ifdef MG_ENTERPRISE
  return PreparedQuery{
      .header = {"Current"},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [db_acc = current_db.db_acc_, pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          std::vector<std::vector<TypedValue>> results;
          auto db_name = db_acc ? TypedValue{db_acc->get()->storage()->name()} : TypedValue{};
          results.push_back({std::move(db_name)});
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::NOTHING;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .priority = utils::Priority::HIGH};
#else
  // here to satisfy clang-tidy
  (void)parsed_query;
  (void)current_db;
  throw EnterpriseOnlyException();
#endif
}

PreparedQuery PrepareShowDatabasesQuery(ParsedQuery parsed_query, InterpreterContext *interpreter_context,
                                        std::shared_ptr<QueryUserOrRole> user_or_role) {
#ifdef MG_ENTERPRISE
  auto *db_handler = interpreter_context->dbms_handler;
  AuthQueryHandler *auth = interpreter_context->auth;

  Callback callback;
  // SHOW DATABASES carries a "state" column (HOT/COLD, or DROPPING for a tenant whose FORCE drop is still
  // draining and has no live same-name replacement) and a "health" column (ready/broken), and lists COLD
  // tenants (which are excluded from All() as no-value shells, so they would otherwise vanish).
  callback.header = std::vector<std::string>{"Name", "State", "Health"};
  callback.fn =
      [auth, db_handler, user_or_role = std::move(user_or_role)]() mutable -> std::vector<std::vector<TypedValue>> {
    std::vector<std::vector<TypedValue>> status;

    // One atomic, de-duplicated read of the HOT ∪ COLD set. The name list (unrestricted paths) and the
    // name->status map (tagging any path, incl. the auth allowed-list) both derive from this single
    // snapshot — no per-row locks, and no duplicate row for a tenant caught mid-suspend
    // (AllWithHotColdStatus de-dups: suspended_ wins).
    std::vector<std::string> all_names;
    std::unordered_map<std::string, std::string> status_of;  // name -> "HOT" | "COLD" | "DROPPING"
    for (auto &[name, st] : db_handler->AllWithHotColdStatus()) {
      all_names.push_back(name);
      status_of.emplace(std::move(name), std::move(st));
    }

    // A database that failed durability recovery comes up broken (see
    // --storage-allow-recovery-failure); report that so operators can spot it.
    auto health_of = [db_handler](std::string_view name) -> std::string {
      try {
        return db_handler->Get(name)->storage()->IsBroken() ? "broken" : "ready";
      } catch (const memgraph::dbms::UnknownDatabaseException &) {
        // The database was dropped between listing and querying; treat it as ready (it is gone).
        return "ready";
      }
    };

    auto gen_status = [&]<typename T, typename K>(T all, K denied) {
      Sort(all);

      status.reserve(all.size());
      for (const auto &name : all) {
        // `name` is a std::string (all_names) or a TypedValue (auth allowed-list); normalize.
        const std::string ns{TypedValue(name).ValueString()};
        // status_of carries the HOT/COLD string. A granted name not in the
        // snapshot (e.g. a stale grant) defaults to HOT, matching the pre-cold-aware listing.
        auto it = status_of.find(ns);
        const std::string state = (it != status_of.end()) ? it->second : std::string{"HOT"};
        // A DROPPING husk has already been erased from items_ by DeferDelete; calling health_of
        // would throw UnknownDatabaseException and fall back to "ready" — misleading.  Report
        // "draining" directly, matching the semantic implied by the DROPPING state.
        const std::string health = (state == "DROPPING") ? std::string{"draining"} : health_of(ns);
        status.push_back({TypedValue(ns), TypedValue(state), TypedValue(health)});
      }

      std::erase_if(status, [&](auto const &row) {
        return std::ranges::any_of(denied, [&](auto const &d) { return d.ValueString() == row[0].ValueString(); });
      });
    };

    if (!user_or_role || !*user_or_role) {
      // No user, return all
      gen_status(std::move(all_names), std::vector<TypedValue>{});
    } else {
      // User has a subset of accessible dbs; this is synched with the SessionContextHandler
      const auto &db_priv =
          auth->GetDatabasePrivileges(user_or_role->username().value(), user_or_role->rolenames(), nullptr);
      if (db_priv.empty()) {
        gen_status(std::vector<TypedValue>{}, std::vector<TypedValue>{});
      } else if (const auto &allowed = db_priv[0][0];
                 allowed.IsString() && allowed.ValueString() == auth::kAllDatabases) {
        // All databases are allowed
        gen_status(std::move(all_names), db_priv[0][1].ValueList());
      } else {
        gen_status(allowed.ValueList(), db_priv[0][1].ValueList());
      }
    }

    return status;
  };

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto results = handler();
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::NOTHING;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
#else
  throw EnterpriseOnlyException();
#endif
}

PreparedQuery PrepareShowMemoryInfoQuery([[maybe_unused]] ParsedQuery parsed_query,
                                         [[maybe_unused]] InterpreterContext *interpreter_context) {
#ifdef MG_ENTERPRISE
  if (!license::global_license_checker.IsEnterpriseValidFast()) {
    throw QueryRuntimeException(
        license::LicenseCheckErrorToString(license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "multi-tenancy"));
  }

  auto *db_handler = interpreter_context->dbms_handler;

  Callback callback;
  callback.header = {"name", "tenant_memory_tracked", "profile", "tenant_memory_limit"};
  callback.fn = [db_handler]() -> std::vector<std::vector<TypedValue>> {
    std::vector<std::vector<TypedValue>> results;

    db_handler->ForEach([&](auto db_acc) {
      auto *db = db_acc.get();
      if (!db) return;
      auto name = db->storage()->name();
      const auto total_mem = static_cast<double>(db->DbMemoryUsage());
      const auto limit = db->TenantMemoryLimit();
      auto profile_name = db_handler->GetTenantProfileForDatabase(name);

      results.emplace_back(std::vector<TypedValue>{
          TypedValue(std::move(name)),
          TypedValue(utils::GetReadableSize(total_mem)),
          profile_name ? TypedValue(std::move(*profile_name)) : TypedValue(),
          limit > 0 ? TypedValue(utils::GetReadableSize(static_cast<double>(limit))) : TypedValue("unlimited")});
    });

    return results;
  };

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto results = handler();
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }
        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::NOTHING;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .priority = utils::Priority::HIGH};
#else
  // here to satisfy clang-tidy
  (void)parsed_query;
  (void)interpreter_context;
  throw EnterpriseOnlyException();
#endif
}

PreparedQuery PrepareCreateEnumQuery(ParsedQuery parsed_query, CurrentDB &current_db) {
  MG_ASSERT(current_db.db_acc_, "Create Enum query expects a current DB");
#ifdef MG_ENTERPRISE
  ThrowIfBranchesExist(*current_db.db_acc_->get(), "create an enum", kEnumStoreCopiedPerBranch);
#endif

  auto *create_enum_query = utils::Downcast<CreateEnumQuery>(parsed_query.query);
  MG_ASSERT(create_enum_query);

  return {.header = {},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler = [dba = *current_db.execution_db_accessor_,
                            enum_name = std::move(create_enum_query->enum_name_),
                            enum_values = std::move(create_enum_query->enum_values_)](
                               AnyStream * /*stream*/,
                               std::optional<int> /*unused*/) mutable -> std::optional<QueryHandlerResult> {
            auto res = dba.CreateEnum(enum_name, enum_values);
            if (!res) {
              switch (res.error()) {
                case storage::EnumStorageError::EnumExists:
                  throw QueryRuntimeException("Enum already exists.");
                case storage::EnumStorageError::InvalidValue:
                  throw QueryRuntimeException("Enum value has duplicate.");
                default:
                  // Should not happen
                  throw QueryRuntimeException("Enum could not be created.");
              }
            }
            return QueryHandlerResult::COMMIT;
          },
          .rw_type = RWType::W};
}

PreparedQuery PrepareShowEnumsQuery(ParsedQuery parsed_query, CurrentDB &current_db) {
  return PreparedQuery{
      .header = {"Enum Name", "Enum Values"},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [dba = *current_db.execution_db_accessor_, pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto enums = dba.ShowEnums();
          auto to_row = [](auto &&p) { return std::vector{TypedValue{p.first}, TypedValue{p.second}}; };
          pull_plan = std::make_shared<PullPlanVector>(enums | rv::transform(to_row) | r::to_vector);
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareEnumAlterAddQuery(ParsedQuery parsed_query, CurrentDB &current_db) {
  MG_ASSERT(current_db.db_acc_, "Alter Enum query expects a current DB");
#ifdef MG_ENTERPRISE
  ThrowIfBranchesExist(*current_db.db_acc_->get(), "alter an enum", kEnumStoreCopiedPerBranch);
#endif

  auto *alter_enum_add_query = utils::Downcast<AlterEnumAddValueQuery>(parsed_query.query);
  MG_ASSERT(alter_enum_add_query);

  return {.header = {},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler = [dba = *current_db.execution_db_accessor_,
                            enum_name = std::move(alter_enum_add_query->enum_name_),
                            enum_value = std::move(alter_enum_add_query->enum_value_)](
                               AnyStream * /*stream*/,
                               std::optional<int> /*unused*/) mutable -> std::optional<QueryHandlerResult> {
            auto res = dba.EnumAlterAdd(enum_name, enum_value);
            if (!res) {
              switch (res.error()) {
                case storage::EnumStorageError::InvalidValue:
                  throw QueryRuntimeException("Enum value already exists.");
                case storage::EnumStorageError::UnknownEnumType:
                  throw QueryRuntimeException("Unknown Enum type.");
                default:
                  // Should not happen
                  throw QueryRuntimeException("Enum could not be altered.");
              }
            }
            return QueryHandlerResult::COMMIT;
          },
          .rw_type = RWType::W};
}

PreparedQuery PrepareEnumAlterUpdateQuery(ParsedQuery parsed_query, CurrentDB &current_db) {
  MG_ASSERT(current_db.db_acc_, "Alter Enum query expects a current DB");
#ifdef MG_ENTERPRISE
  ThrowIfBranchesExist(*current_db.db_acc_->get(), "alter an enum", kEnumStoreCopiedPerBranch);
#endif

  auto *alter_enum_update_query = utils::Downcast<AlterEnumUpdateValueQuery>(parsed_query.query);
  MG_ASSERT(alter_enum_update_query);

  return {.header = {},
          .privileges = std::move(parsed_query.required_privileges),
          .query_handler = [dba = *current_db.execution_db_accessor_,
                            enum_name = std::move(alter_enum_update_query->enum_name_),
                            enum_value_old = std::move(alter_enum_update_query->old_enum_value_),
                            enum_value_new = std::move(alter_enum_update_query->new_enum_value_)](
                               AnyStream * /*stream*/,
                               std::optional<int> /*unused*/) mutable -> std::optional<QueryHandlerResult> {
            auto res = dba.EnumAlterUpdate(enum_name, enum_value_old, enum_value_new);
            if (!res) {
              switch (res.error()) {
                case storage::EnumStorageError::InvalidValue:
                  throw QueryRuntimeException("Enum value {}::{} already exists.", enum_name, enum_value_new);
                case storage::EnumStorageError::UnknownEnumType:
                  throw QueryRuntimeException("Unknown Enum name {}.", enum_name);
                case storage::EnumStorageError::UnknownEnumValue:
                  throw QueryRuntimeException("Unknown Enum value {}::{}.", enum_name, enum_value_old);
                default:
                  // Should not happen
                  throw QueryRuntimeException("Enum could not be altered.");
              }
            }
            return QueryHandlerResult::COMMIT;
          },
          .rw_type = RWType::W};
}

PreparedQuery PrepareSessionTraceQuery(ParsedQuery parsed_query, CurrentDB &current_db, Interpreter *interpreter) {
  MG_ASSERT(current_db.db_acc_, "Session trace query expects a current DB");

  auto *session_trace_query = utils::Downcast<SessionTraceQuery>(parsed_query.query);
  MG_ASSERT(session_trace_query);

  std::function<std::pair<std::vector<std::vector<TypedValue>>, QueryHandlerResult>()> handler;
  handler = [interpreter, session_trace_enabled = session_trace_query->enabled_] {
    std::vector<std::vector<TypedValue>> results;

    interpreter->GetLogContext()->SetTrace(session_trace_enabled);
    if (session_trace_enabled) {
      if (!spdlog::should_log(spdlog::level::info)) {
        spdlog::warn(
            "SET SESSION TRACE ON: trace events emit at INFO, but the current log level filters INFO out. "
            "Lower it at runtime with SET DATABASE SETTING \"log.level\" TO \"INFO\" (or below).");
      }
      memgraph::logging::EmitSessionTraceEvent("Session initialized!");
    }

    results.emplace_back(std::vector<TypedValue>{TypedValue(interpreter->session_info_.uuid)});
    return std::pair{results, QueryHandlerResult::NOTHING};
  };

  return PreparedQuery{
      .header = {"session uuid"},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(handler),
                        action = QueryHandlerResult::NOTHING,
                        pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto [results, action_on_complete] = handler();
          action = action_on_complete;
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }

        if (pull_plan->Pull(stream, n)) {
          return action;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareSessionSettingQuery(ParsedQuery parsed_query, Interpreter *interpreter) {
  auto *query = utils::Downcast<SessionSettingQuery>(parsed_query.query);
  MG_ASSERT(query);

  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parsed_query.parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

  const auto name_tv = EvaluateOptionalExpression(query->setting_name_, evaluator);
  if (!name_tv.IsString()) throw utils::BasicException("Setting name should be a string literal");
  std::string name{name_tv.ValueString()};

  if (!flags::run_time::IsSessionSettable(name)) {
    throw utils::BasicException("Setting \"{}\" cannot be set per-session", name);
  }

  const bool is_set = query->action_ == SessionSettingQuery::Action::SET_SETTING;
  std::string value;
  if (is_set) {
    const auto value_tv = EvaluateOptionalExpression(query->setting_value_, evaluator);
    if (!value_tv.IsString()) throw utils::BasicException("Setting value should be a string literal");
    value = std::string{value_tv.ValueString()};
    if (auto err = flags::run_time::ValidateSessionSettingValue(name, value); err.has_value()) {
      throw utils::BasicException(*err);
    }
  }

  auto handler = [interpreter, action = query->action_, name = std::move(name), value = std::move(value)]() mutable {
    switch (action) {
      case SessionSettingQuery::Action::SET_SETTING:
        interpreter->GetLogContext()->SetSetting(name, std::move(value));
        break;
      case SessionSettingQuery::Action::RESET_SETTING:
        interpreter->GetLogContext()->ResetSetting(name);
        break;
    }
    return std::pair{std::vector<std::vector<TypedValue>>{}, QueryHandlerResult::NOTHING};
  };

  return PreparedQuery{
      .header = {},
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [handler = std::move(handler),
                        action = QueryHandlerResult::NOTHING,
                        pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto [results, action_on_complete] = handler();
          action = action_on_complete;
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }
        if (pull_plan->Pull(stream, n)) return action;
        return std::nullopt;
      },
      .rw_type = RWType::NONE};
}

PreparedQuery PrepareShowSchemaInfoQuery(const ParsedQuery &parsed_query, CurrentDB &current_db
#ifdef MG_ENTERPRISE
                                         ,
                                         InterpreterContext *interpreter_context,
                                         std::shared_ptr<QueryUserOrRole> user_or_role
#endif
) {
  Callback callback;
  callback.header = {"schema"};
  callback.fn = [db = *current_db.db_acc_,
                 db_acc = current_db.execution_db_accessor_,
                 storage_acc = current_db.db_transactional_accessor_.get()
#ifdef MG_ENTERPRISE
                     ,
                 interpreter_context,
                 user_or_role
#endif
  ]() mutable -> std::vector<std::vector<TypedValue>> {
    db->metric_handles()->show_schema.Increment();

    std::vector<std::vector<TypedValue>> schema;
    auto *storage = db->storage();
    if (storage->config_.salient.items.enable_schema_info) {
#if MG_ENTERPRISE
      // Apply fine-grained access control filtering if auth_checker is available
      std::unique_ptr<FineGrainedAuthChecker> auth_checker = nullptr;
      const bool has_user_or_role = user_or_role != nullptr && *user_or_role;
      if (license::global_license_checker.IsEnterpriseValidFast() && interpreter_context &&
          interpreter_context->auth_checker && has_user_or_role && db_acc) {
        auth_checker = interpreter_context->auth_checker->GetFineGrainedAuthChecker(*user_or_role, &*db_acc);
        DMG_ASSERT(auth_checker, "Auth checker should not be null");
        if (!auth_checker->NeedsFineGrainedAuthChecker()) {
          auth_checker = nullptr;
        }
      }

      const auto node_predicate = [&auth_checker](auto const &labels) {
        return auth_checker && auth_checker->Has(std::span<storage::LabelId const>{labels.data(), labels.size()},
                                                 AuthQuery::FineGrainedPrivilege::READ);
      };
      const auto edge_predicate = [&auth_checker](auto edge_type_id) {
        return auth_checker && auth_checker->Has(edge_type_id, AuthQuery::FineGrainedPrivilege::READ);
      };

      const auto node_property_predicate = [&auth_checker](auto const &labels, storage::PropertyId prop) {
        return auth_checker &&
               auth_checker->HasPropertyPermission(std::span<storage::LabelId const>{labels.data(), labels.size()},
                                                   prop,
                                                   AuthQuery::PropertyPermissionType::READ);
      };
      const auto edge_property_predicate = [&auth_checker](storage::EdgeTypeId edge_type, storage::PropertyId prop) {
        return auth_checker &&
               auth_checker->HasPropertyPermission(edge_type, prop, AuthQuery::PropertyPermissionType::READ);
      };

      auto json = auth_checker != nullptr
                      ? storage->schema_info_.ToJson(*storage->name_id_mapper_,
                                                     storage->enum_store_,
                                                     node_predicate,
                                                     edge_predicate,
                                                     node_property_predicate,
                                                     edge_property_predicate)
                      : storage->schema_info_.ToJson(*storage->name_id_mapper_, storage->enum_store_);
#else
      auto json = storage->schema_info_.ToJson(*storage->name_id_mapper_, storage->enum_store_);
#endif

      // INDICES
      auto node_indexes = nlohmann::json::array();
      auto edge_indexes = nlohmann::json::array();
      auto index_info = db_acc->ListAllIndices();
      // Vertex label indices
      for (const auto label_id : index_info.label) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(std::span{&label_id, 1}, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        node_indexes.push_back(nlohmann::json::object({
            {"labels", {storage->LabelToName(label_id)}},
            {"properties", nlohmann::json::array()},
            {"count", storage_acc->ApproximateVertexCount(label_id)},
            {"type", "label"},

        }));
      }
      // Vertex label property indices
      for (const auto &[label_id, property_paths, order] : index_info.label_properties) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(std::span{&label_id, 1}, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        auto const path_to_name = [&](const storage::PropertyPath &property_path) {
          return PropertyPathToName(storage, property_path);
        };

        auto props = property_paths | rv::transform(path_to_name) | r::to_vector;
        const auto *type = order == storage::IndexOrder::DESC ? "label+properties (DESC)" : "label+properties";
        node_indexes.push_back(nlohmann::json::object({
            {"labels", {storage->LabelToName(label_id)}},
            {"properties", props},
            {"count", storage_acc->ApproximateVertexCount(label_id, property_paths)},
            {"type", type},
        }));
      }
      // Vertex label text
      for (const auto &[index_name, label_id, properties] : index_info.text_indices) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(std::span{&label_id, 1}, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        auto prop_names = properties | rv::transform([storage](const storage::PropertyId &property) {
                            return storage->PropertyToName(property);
                          }) |
                          r::to_vector;
        node_indexes.push_back(
            nlohmann::json::object({{"labels", {storage->LabelToName(label_id)}},
                                    {"properties", prop_names},
                                    {"count", storage_acc->ApproximateVerticesTextCount(index_name).value_or(0)},
                                    {"text", index_name},
                                    {"type", "label_text"}}));
      }
      // Vertex label property_point
      for (const auto &[label_id, property] : index_info.point_label_property) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(std::span{&label_id, 1}, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        node_indexes.push_back(nlohmann::json::object(
            {{"labels", {storage->LabelToName(label_id)}},
             {"properties", {storage->PropertyToName(property)}},
             {"count", storage_acc->ApproximateVerticesPointCount(label_id, property).value_or(0)},
             {"type", "label+property_point"}}));
      }

      // Vertex label property_vector
      for (const auto &spec : index_info.vector_indices_spec) {
#ifdef MG_ENTERPRISE
        if (auth_checker) {
          // Wildcard requires global READ on vertices; non-wildcard requires READ on every listed
          // label (Has(span<...>) matches any one, which would leak the full label set).
          const bool authorized =
              spec.label_filter.ids.empty()
                  ? auth_checker->HasGlobalPrivilegeOnVertices(AuthQuery::FineGrainedPrivilege::READ)
                  : std::ranges::all_of(spec.label_filter.ids, [&](auto label) {
                      return auth_checker->Has(std::span{&label, 1}, AuthQuery::FineGrainedPrivilege::READ);
                    });
          if (!authorized) continue;
        }
#endif
        auto label_names = nlohmann::json::array();
        for (const auto &label : spec.label_filter.ids) {
          label_names.push_back(storage->LabelToName(label));
        }
        const auto count = storage_acc->ApproximateVerticesVectorCount(spec.index_name).value_or(0);
        node_indexes.push_back(nlohmann::json::object({{"labels", std::move(label_names)},
                                                       {"properties", {storage->PropertyToName(spec.property)}},
                                                       {"count", count},
                                                       {"type", "label+property_vector"}}));
      }

      // Edge type indices
      for (const auto type : index_info.edge_type) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(type, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        edge_indexes.push_back(nlohmann::json::object({
            {"edge_type", {storage->EdgeTypeToName(type)}},
            {"properties", nlohmann::json::array()},
            {"count", storage_acc->ApproximateEdgeCount(type)},
            {"type", "edge_type"},
        }));
      }
      // Edge type property indices
      for (const auto &[type, property] : index_info.edge_type_property) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(type, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        edge_indexes.push_back(nlohmann::json::object({
            {"edge_type", {storage->EdgeTypeToName(type)}},
            {"properties", {storage->PropertyToName(property)}},
            {"count", storage_acc->ApproximateEdgeCount(type, property)},
            {"type", "edge_type+property"},
        }));
      }
      // Edge property indices
      for (const auto &property : index_info.edge_property) {
        edge_indexes.push_back(nlohmann::json::object({
            {"properties", {storage->PropertyToName(property)}},
            {"count", storage_acc->ApproximateEdgeCount(property)},
            {"type", "edge_property"},
        }));
      }
      // Edge type property_vector
      for (const auto &spec : index_info.vector_edge_indices_spec) {
#ifdef MG_ENTERPRISE
        if (auth_checker) {
          // Wildcard requires global READ on edges; non-wildcard requires READ on every listed edge type.
          const bool authorized = spec.edge_type_filter.ids.empty()
                                      ? auth_checker->HasGlobalPrivilegeOnEdges(AuthQuery::FineGrainedPrivilege::READ)
                                      : std::ranges::all_of(spec.edge_type_filter.ids, [&](auto et) {
                                          return auth_checker->Has(et, AuthQuery::FineGrainedPrivilege::READ);
                                        });
          if (!authorized) continue;
        }
#endif
        auto edge_type_names = nlohmann::json::array();
        for (const auto &et : spec.edge_type_filter.ids) {
          edge_type_names.push_back(storage->EdgeTypeToName(et));
        }
        const auto count = storage_acc->ApproximateEdgesVectorCount(spec.index_name).value_or(0);
        edge_indexes.push_back(nlohmann::json::object({{"edge_type", std::move(edge_type_names)},
                                                       {"properties", {storage->PropertyToName(spec.property)}},
                                                       {"count", count},
                                                       {"type", "edge_type+property_vector"}}));
      }
      // Edge type text
      for (const auto &[index_name, edge_type, properties] : index_info.text_edge_indices) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(edge_type, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        auto prop_names =
            properties |
            rv::transform([storage](storage::PropertyId property_id) { return storage->PropertyToName(property_id); }) |
            r::to_vector;
        node_indexes.push_back(
            nlohmann::json::object({{"edge_type", {storage->EdgeTypeToName(edge_type)}},
                                    {"properties", std::move(prop_names)},
                                    {"count", storage_acc->ApproximateEdgesTextCount(index_name).value_or(0)},
                                    {"type", "edge_type_text"}}));
      }
      json.emplace("node_indexes", std::move(node_indexes));
      json.emplace("edge_indexes", std::move(edge_indexes));

      // CONSTRAINTS
      auto node_constraints = nlohmann::json::array();
      auto constraint_info = db_acc->ListAllConstraints();
      // Existence
      for (const auto &[label_id, property] : constraint_info.existence) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(std::span{&label_id, 1}, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        node_constraints.push_back(nlohmann::json::object({{"type", "existence"},
                                                           {"labels", {storage->LabelToName(label_id)}},
                                                           {"properties", {storage->PropertyToName(property)}}}));
      }
      // Unique
      for (const auto &[label_id, properties] : constraint_info.unique) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(std::span{&label_id, 1}, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        auto json_properties = nlohmann::json::array();
        for (const auto property : properties) {
          json_properties.emplace_back(storage->PropertyToName(property));
        }
        node_constraints.push_back(nlohmann::json::object({{"type", "unique"},
                                                           {"labels", {storage->LabelToName(label_id)}},
                                                           {"properties", std::move(json_properties)}}));
      }
      // Type
      for (const auto &[label_id, property, constraint_kind] : constraint_info.type) {
#ifdef MG_ENTERPRISE
        if (auth_checker && !auth_checker->Has(std::span{&label_id, 1}, AuthQuery::FineGrainedPrivilege::READ)) {
          continue;
        }
#endif
        node_constraints.push_back(
            nlohmann::json::object({{"type", "data_type"},
                                    {"labels", {storage->LabelToName(label_id)}},
                                    {"properties", {storage->PropertyToName(property)}},
                                    {"data_type", TypeConstraintKindToString(constraint_kind)}}));
      }
      json.emplace("node_constraints", std::move(node_constraints));

      // ENUMS
      auto enums = nlohmann::json::array();
      for (auto [type, values] : storage->enum_store_.AllRegistered()) {
        auto json_values = nlohmann::json::array();
        for (const auto &val : values) json_values.push_back(val);
        enums.push_back(nlohmann::json::object({{"name", type}, {"values", std::move(json_values)}}));
      }
      json.emplace("enums", std::move(enums));

      // Enrich with descriptions
      {
        auto const &desc_store = storage->description_store_;

        auto name_to_label = [&](std::string_view name) {
          return storage::LabelId::FromUint(storage->name_id_mapper_->NameToId(name));
        };
        auto name_to_edge_type = [&](std::string_view name) {
          return storage::EdgeTypeId::FromUint(storage->name_id_mapper_->NameToId(name));
        };
        auto name_to_property = [&](std::string_view name) {
          return storage::PropertyId::FromUint(storage->name_id_mapper_->NameToId(name));
        };

        for (auto &node : json["nodes"]) {
          std::vector<storage::LabelId> label_ids;
          label_ids.reserve(node["labels"].size());
          for (auto const &label_name : node["labels"]) {
            label_ids.emplace_back(name_to_label(label_name.get<std::string>()));
          }
          std::ranges::sort(label_ids);
          if (auto desc = desc_store.GetLabel(label_ids)) {
            node["description"] = *desc;
          }
          for (auto &prop : node["properties"]) {
            auto prop_id = name_to_property(prop["key"].get<std::string>());
            if (auto desc = desc_store.GetLabelProperty(label_ids, prop_id)) {
              prop["description"] = *desc;
            } else if (auto gdesc = desc_store.GetProperty(prop_id)) {  // Fallback to global property description
              prop["description"] = *gdesc;
            }
          }
        }

        for (auto &edge : json["edges"]) {
          auto et_id = name_to_edge_type(edge["type"].get<std::string>());
          std::vector<storage::LabelId> from_ids;
          std::vector<storage::LabelId> to_ids;
          to_ids.reserve(edge["end_node_labels"].size());
          from_ids.reserve(edge["start_node_labels"].size());
          for (auto const &name : edge["start_node_labels"]) {
            from_ids.emplace_back(name_to_label(name.get<std::string>()));
          }
          for (auto const &name : edge["end_node_labels"]) {
            to_ids.emplace_back(name_to_label(name.get<std::string>()));
          }
          std::ranges::sort(from_ids);
          std::ranges::sort(to_ids);
          if (auto desc = desc_store.GetEdgeTypePattern(from_ids, et_id, to_ids)) {
            edge["description"] = *desc;
          } else if (auto gdesc = desc_store.GetEdgeType(et_id)) {
            edge["description"] = *gdesc;
          }
          for (auto &prop : edge["properties"]) {
            auto prop_id = name_to_property(prop["key"].get<std::string>());
            if (auto desc = desc_store.GetEdgeTypePatternProperty(from_ids, et_id, to_ids, prop_id)) {
              prop["description"] = *desc;
            } else if (auto desc2 = desc_store.GetEdgeTypeProperty(et_id, prop_id)) {
              prop["description"] = *desc2;
            } else if (auto gdesc = desc_store.GetProperty(prop_id)) {
              prop["description"] = *gdesc;
            }
          }
        }
      }

      // Pack json into query result
      schema.push_back(std::vector<TypedValue>{TypedValue(json.dump())});
    } else {
      throw QueryException(
          "SchemaInfo query is disabled. To enable it, start Memgraph with the --schema-info-enabled flag.");
    }
    return schema;
  };

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = parsed_query.required_privileges,
      .query_handler = [handler = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>(nullptr)](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          auto results = handler();
          pull_plan = std::make_shared<PullPlanVector>(std::move(results));
        }

        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::R};
}  // namespace memgraph::query

PreparedQuery PrepareTenantProfileQuery([[maybe_unused]] ParsedQuery parsed_query,
                                        [[maybe_unused]] InterpreterContext *interpreter_context,
                                        [[maybe_unused]] Interpreter *interpreter) {
#ifdef MG_ENTERPRISE
  if (!license::global_license_checker.IsEnterpriseValidFast()) {
    throw QueryRuntimeException("Tenant profiles require a valid enterprise license.");
  }

  static constexpr std::string_view kMemoryLimitKey = "memory_limit";

  auto *query = utils::Downcast<TenantProfileQuery>(parsed_query.query);

  // A tenant profile write cannot be isolated: it goes straight to the dbms handler and is durable the moment
  // the statement runs, so nothing rolls it back. Reads carry no such risk and stay allowed, as they are
  // outside a transaction. Same rule as a user profile write, for the same reason.
  if (interpreter->in_explicit_transaction_ && IsTenantProfileWrite(query->action_)) {
    throw TenantProfileInMulticommandTxException();
  }

  auto *db_handler = interpreter_context->dbms_handler;
  const bool is_replica = interpreter_context->repl_state->ReadLock()->IsReplica();

  EvaluationContext eval_ctx;
  eval_ctx.timestamp = QueryTimestamp();
  eval_ctx.parameters = parsed_query.parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{eval_ctx};
  for (auto &[key, lv] : query->limits_) {
    if (lv.type == UserProfileQuery::LimitValueResult::Type::MEMORY_LIMIT) {
      const auto val = lv.mem_limit.expr->Accept(evaluator);
      if (val.IsInt() && val.ValueInt() > 0) {
        lv.mem_limit.value = static_cast<uint64_t>(val.ValueInt());
      } else {
        throw QueryException("Expected a positive integer for limit '{}'", key);
      }
    }
  }

  auto extract_memory_limit = [](const TenantProfileQuery::limits_t &limits) -> int64_t {
    for (const auto &[key, lv] : limits) {
      if (key != kMemoryLimitKey) {
        throw QueryException("Unknown tenant profile limit key: '{}'", key);
      }
      if (lv.type == UserProfileQuery::LimitValueResult::Type::MEMORY_LIMIT) {
        const auto result = static_cast<int64_t>(lv.mem_limit.value) * static_cast<int64_t>(lv.mem_limit.scale);
        if (result <= 0) throw QueryException("Memory limit overflow or non-positive value");
        return result;
      }
      if (lv.type == UserProfileQuery::LimitValueResult::Type::UNLIMITED) {
        return 0;
      }
    }
    return 0;
  };

  Callback callback;

  switch (query->action_) {
    case TenantProfileQuery::Action::CREATE: {
      if (is_replica) throw QueryRuntimeException("Query forbidden on the replica!");
      auto memory_limit = extract_memory_limit(query->limits_);
      callback.fn = [db_handler,
                     name = std::move(query->profile_name_),
                     memory_limit,
                     interpreter]() -> std::vector<std::vector<TypedValue>> {
        auto result = db_handler->CreateTenantProfile(name, memory_limit, interpreter->system_transaction_ptr());
        if (!result) {
          switch (result.error()) {
            case dbms::TenantProfiles::CreateError::ALREADY_EXISTS:
              throw QueryRuntimeException("Tenant profile '{}' already exists.", name);
            case dbms::TenantProfiles::CreateError::DURABILITY_ERROR:
              throw QueryRuntimeException("Failed to persist tenant profile '{}'. Disk I/O error.", name);
          }
        }
        return {};
      };
    } break;

    case TenantProfileQuery::Action::ALTER: {
      if (is_replica) throw QueryRuntimeException("Query forbidden on the replica!");
      auto memory_limit = extract_memory_limit(query->limits_);
      callback.fn = [db_handler,
                     name = std::move(query->profile_name_),
                     memory_limit,
                     interpreter]() -> std::vector<std::vector<TypedValue>> {
        auto result = db_handler->AlterTenantProfile(name, memory_limit, interpreter->system_transaction_ptr());
        if (!result) {
          switch (result.error()) {
            case dbms::TenantProfiles::AlterError::NOT_FOUND:
              throw QueryRuntimeException("Tenant profile '{}' not found.", name);
            case dbms::TenantProfiles::AlterError::DURABILITY_ERROR:
              throw QueryRuntimeException("Failed to persist tenant profile '{}'. Disk I/O error.", name);
          }
        }
        return {};
      };
    } break;

    case TenantProfileQuery::Action::DROP: {
      if (is_replica) throw QueryRuntimeException("Query forbidden on the replica!");
      callback.fn =
          [db_handler, name = std::move(query->profile_name_), interpreter]() -> std::vector<std::vector<TypedValue>> {
        auto result = db_handler->DropTenantProfile(name, interpreter->system_transaction_ptr());
        if (!result) {
          switch (result.error()) {
            case dbms::TenantProfiles::DropError::NOT_FOUND:
              throw QueryRuntimeException("Tenant profile '{}' not found.", name);
            case dbms::TenantProfiles::DropError::HAS_ATTACHED_DATABASES:
              throw QueryRuntimeException("Tenant profile '{}' has databases attached. Detach all databases first.",
                                          name);
            case dbms::TenantProfiles::DropError::DURABILITY_ERROR:
              throw QueryRuntimeException("Failed to persist deletion of tenant profile '{}'. Disk I/O error.", name);
          }
        }
        return {};
      };
    } break;

    case TenantProfileQuery::Action::SHOW_ALL: {
      callback.header = {"profile", "memory_limit", "databases"};
      callback.fn = [db_handler]() -> std::vector<std::vector<TypedValue>> {
        std::vector<std::vector<TypedValue>> results;
        for (const auto &profile : db_handler->GetAllTenantProfiles()) {
          auto limit_str = profile.memory_limit > 0 ? utils::GetReadableSize(static_cast<double>(profile.memory_limit))
                                                    : std::string("unlimited");
          auto dbs = profile.databases | std::views::join_with(std::string_view{", "}) | std::ranges::to<std::string>();
          results.push_back({TypedValue(profile.name), TypedValue(limit_str), TypedValue(dbs)});
        }
        return results;
      };
    } break;

    case TenantProfileQuery::Action::SHOW_ONE: {
      callback.header = {"profile", "memory_limit", "databases"};
      callback.fn = [db_handler, name = std::move(query->profile_name_)]() -> std::vector<std::vector<TypedValue>> {
        auto profile = db_handler->GetTenantProfile(name);
        if (!profile) throw QueryRuntimeException("Tenant profile '{}' not found.", name);
        auto limit_str = profile->memory_limit > 0 ? utils::GetReadableSize(static_cast<double>(profile->memory_limit))
                                                   : std::string("unlimited");
        auto dbs = profile->databases | std::views::join_with(std::string_view{", "}) | std::ranges::to<std::string>();
        return {{TypedValue(profile->name), TypedValue(limit_str), TypedValue(dbs)}};
      };
    } break;

    case TenantProfileQuery::Action::SET_ON_DATABASE: {
      if (is_replica) throw QueryRuntimeException("Query forbidden on the replica!");
      callback.fn = [db_handler,
                     profile_name = query->profile_name_,
                     db_name = query->db_name_,
                     interpreter]() -> std::vector<std::vector<TypedValue>> {
        auto result =
            db_handler->SetTenantProfileOnDatabase(profile_name, db_name, interpreter->system_transaction_ptr());
        if (!result) {
          switch (result.error()) {
            case dbms::TenantProfiles::AttachError::PROFILE_NOT_FOUND:
              throw QueryRuntimeException("Tenant profile '{}' not found.", profile_name);
            case dbms::TenantProfiles::AttachError::DURABILITY_ERROR:
              throw QueryRuntimeException(
                  "Failed to persist tenant profile attachment for database '{}'. Disk I/O error.", db_name);
          }
        }
        return {};
      };
    } break;

    case TenantProfileQuery::Action::REMOVE_FROM_DATABASE: {
      if (is_replica) throw QueryRuntimeException("Query forbidden on the replica!");
      callback.fn = [db_handler, db_name = query->db_name_, interpreter]() -> std::vector<std::vector<TypedValue>> {
        auto result = db_handler->RemoveTenantProfileFromDatabase(db_name, interpreter->system_transaction_ptr());
        if (!result) {
          switch (result.error()) {
            case dbms::TenantProfiles::DetachError::NOT_ATTACHED:
              throw QueryRuntimeException("No tenant profile attached to database '{}'.", db_name);
            case dbms::TenantProfiles::DetachError::DURABILITY_ERROR:
              throw QueryRuntimeException(
                  "Failed to persist tenant profile detachment for database '{}'. Disk I/O error.", db_name);
          }
        }
        return {};
      };
    } break;
  }

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [cb = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        if (!pull_plan) {
          pull_plan = std::make_shared<PullPlanVector>(cb());
        }
        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
  };
#else
  throw QueryRuntimeException("Tenant profiles are only available in the enterprise edition.");
#endif
}

PreparedQuery PrepareUserProfileQuery(ParsedQuery parsed_query, InterpreterContext *interpreter_context,
                                      Interpreter *interpreter) {
#ifdef MG_ENTERPRISE
  if (!license::global_license_checker.IsEnterpriseValidFast()) {
    throw QueryRuntimeException(
        license::LicenseCheckErrorToString(license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "user-profiles"));
  }

  auto *query = utils::Downcast<UserProfileQuery>(parsed_query.query);

  // A profile write cannot be isolated: UserProfiles answers from an in-memory cache rather than the store, so
  // the overlay can neither roll it back nor detect a conflict, and it would survive the ROLLBACK.
  //
  // Tested on the explicit transaction rather than on a live auth transaction, which only exists once an auth
  // statement has run: a profile query arriving first would otherwise be let through and write durably at once.
  // Reads carry no such risk and stay allowed, as they are outside a transaction.
  if (interpreter->in_explicit_transaction_ && IsUserProfileWrite(query->action_)) {
    throw UserProfileInMulticommandTxException();
  }
  const bool is_replica = interpreter_context->repl_state->ReadLock()->IsReplica();

  Callback callback;
  // TODO: MemoryResource for EvaluationContext, it should probably be passed as
  // the argument to Callback.
  EvaluationContext evaluation_context;
  evaluation_context.timestamp = QueryTimestamp();
  evaluation_context.parameters = parsed_query.parameters;
  auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};

  auto evaluate_literals = [&evaluator](UserProfileQuery::limits_t &limits) {
    for (auto &[_, limit_value] : limits) {
      switch (limit_value.type) {
        case query::UserProfileQuery::LimitValueResult::Type::UNLIMITED:
          // Nothing to evaluate
          break;
        case query::UserProfileQuery::LimitValueResult::Type::MEMORY_LIMIT: {
          const auto val = limit_value.mem_limit.expr->Accept(evaluator);
          if (val.IsInt() && val.ValueInt() > 0) {
            limit_value.mem_limit.value = val.ValueInt();
          } else {
            throw QueryException("Expected positive integer value for memory limit.");
          }
        } break;
        case query::UserProfileQuery::LimitValueResult::Type::QUANTITY: {
          const auto val = limit_value.quantity.expr->Accept(evaluator);
          if (val.IsInt() && val.ValueInt() > 0) {
            limit_value.quantity.value = val.ValueInt();
          } else {
            throw QueryException("Expected positive integer value for quantity limit.");
          }
        } break;
      }
    }
  };

  // Evaluate expressions and update limits with values (has to be done before callback)
  evaluate_literals(query->limits_);

  switch (query->action_) {
    case UserProfileQuery::Action::CREATE: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }
      callback.fn = [auth = interpreter_context->auth,
                     profile_name = std::move(query->profile_name_),
                     limits = std::move(query->limits_),
                     interpreter]() {
        if (!interpreter->system_transaction_) {
          throw QueryRuntimeException("Expected to be in a system transaction");
        }
        auth->CreateProfile(profile_name, limits, {/* no linked users */}, interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>{};
      };
    } break;
    case UserProfileQuery::Action::UPDATE: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }
      callback.fn = [auth = interpreter_context->auth,
                     profile_name = std::move(query->profile_name_),
                     limits = std::move(query->limits_),
                     interpreter]() {
        if (!interpreter->system_transaction_) {
          throw QueryRuntimeException("Expected to be in a system transaction");
        }
        auth->UpdateProfile(profile_name, limits, interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>{};
      };
    } break;
    case UserProfileQuery::Action::DROP: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }
      callback.fn = [auth = interpreter_context->auth,
                     profile_name = std::move(query->profile_name_),
                     limits = std::move(query->limits_),
                     interpreter]() {
        if (!interpreter->system_transaction_) {
          throw QueryRuntimeException("Expected to be in a system transaction");
        }
        auth->DropProfile(profile_name, interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>{};
      };
    } break;
    case UserProfileQuery::Action::SET: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }
      callback.fn = [auth = interpreter_context->auth,
                     profile_name = std::move(query->profile_name_),
                     user_or_role = std::move(query->user_or_role_),
                     interpreter]() {
        if (!interpreter->system_transaction_) {
          throw QueryRuntimeException("Expected to be in a system transaction");
        }
        if (!user_or_role) {
          throw QueryException("Expected user or role.");
        }
        auth->SetProfile(profile_name, *user_or_role, interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>{};
      };
    } break;
    case UserProfileQuery::Action::CLEAR: {
      if (is_replica) {
        throw QueryException("Query forbidden on the replica!");
      }
      callback.fn = [auth = interpreter_context->auth, user_or_role = std::move(query->user_or_role_), interpreter]() {
        if (!interpreter->system_transaction_) {
          throw QueryRuntimeException("Expected to be in a system transaction");
        }
        if (!user_or_role) {
          throw QueryException("Expected user or role.");
        }
        auth->RevokeProfile(*user_or_role, interpreter->system_transaction_ptr());
        return std::vector<std::vector<TypedValue>>{};
      };
    } break;
    case UserProfileQuery::Action::SHOW_ALL: {
      callback.header = {"profile"};
      callback.fn = [auth = interpreter_context->auth]() {
        std::vector<std::vector<TypedValue>> res;
        for (const auto &[name, _] : auth->AllProfiles()) {
          res.emplace_back(std::vector<TypedValue>{TypedValue(name)});
        }
        return res;
      };
    } break;
    case UserProfileQuery::Action::SHOW_ONE: {
      callback.header = {"limit", "value"};
      callback.fn = [auth = interpreter_context->auth, profile_name = std::move(query->profile_name_)] {
        std::vector<std::vector<TypedValue>> res;
        auto limits = auth->GetProfile(profile_name);
        auto limit_to_tv = [](auto limit) {
          switch (limit.type) {
            case UserProfileQuery::LimitValueResult::Type::UNLIMITED:
              return TypedValue{"UNLIMITED"};
            case UserProfileQuery::LimitValueResult::Type::MEMORY_LIMIT: {
              auto str = std::to_string(limit.mem_limit.value);
              if (limit.mem_limit.scale == 1024) {
                str += "KB";
              } else if (limit.mem_limit.scale == 1024 * 1024) {
                str += "MB";
              } else {
                str = "UNKNOWN";
              }
              return TypedValue{std::move(str)};
            }
            case UserProfileQuery::LimitValueResult::Type::QUANTITY:
              return TypedValue{(int64_t)limit.quantity.value};
          }
        };
        for (const auto &[name, value] : limits) {
          res.emplace_back(std::vector<TypedValue>{TypedValue(name), limit_to_tv(value)});
        }
        return res;
      };
    } break;
    case UserProfileQuery::Action::SHOW_USERS: {
      const bool show_user = query->show_user_.value();  // Distinguish between user/role
      callback.header = {show_user ? "user" : "role"};
      callback.fn = [auth = interpreter_context->auth, profile_name = std::move(query->profile_name_), show_user]() {
        std::vector<std::vector<TypedValue>> res;
        if (show_user) {
          for (const auto &profile : auth->GetUsernamesForProfile(profile_name)) {
            res.emplace_back(std::vector<TypedValue>{TypedValue(profile)});
          }
        } else {
          for (const auto &profile : auth->GetRolenamesForProfile(profile_name)) {
            res.emplace_back(std::vector<TypedValue>{TypedValue(profile)});
          }
        }
        return res;
      };
    } break;
    case UserProfileQuery::Action::SHOW_FOR: {
      callback.header = {"profile"};
      callback.fn = [auth = interpreter_context->auth, user_or_role = std::move(query->user_or_role_)]() {
        if (!user_or_role) {
          throw QueryException("Expected user or role.");
        }
        std::vector<std::vector<TypedValue>> res;
        std::optional<std::string> profile;
        try {
          profile = auth->GetProfileForUser(*user_or_role);
        } catch (const QueryRuntimeException & /*unused*/) {
          try {
            profile = auth->GetProfileForRole(*user_or_role);
          } catch (const QueryRuntimeException & /*unused*/) {
            throw QueryRuntimeException(fmt::format("No user or role named '{}'.", user_or_role));
          }
        }
        if (profile) {
          res.emplace_back(std::vector<TypedValue>{TypedValue(*profile)});
        } else {
          res.emplace_back(std::vector<TypedValue>{TypedValue("null")});
        }
        return res;
      };
    } break;
    case UserProfileQuery::Action::SHOW_RESOURCE_USAGE: {
      callback.header = {"resource", "usage", "limit"};
      callback.fn = [auth = interpreter_context->auth,
                     user_or_role = std::move(query->user_or_role_),
                     resource_monitor = interpreter_context->resource_monitoring]() {
        if (!user_or_role) {
          throw QueryException("Expected user or role.");
        }
        (void)auth->GetProfileForUser(*user_or_role);  // Throws if user doesn't exist
        std::vector<std::vector<TypedValue>> res;
        const auto resource = resource_monitor->GetUser(*user_or_role);
        // Session usage
        const auto [session_usage, session_limit] = resource->GetSessions();
        res.emplace_back(std::vector<TypedValue>{
            TypedValue(auth::UserProfiles::kLimits[(int)auth::UserProfiles::Limits::kSessions]),
            TypedValue(static_cast<int64_t>(session_usage)),
            session_limit == -1 ? TypedValue("UNLIMITED") : TypedValue(static_cast<int64_t>(session_limit))});
        // Transaction memory usage
        const auto [tm_usage, tm_limit] = resource->GetTransactionsMemory();
        const auto unlimited = tm_limit == utils::TransactionsMemoryResource::kUnlimited;
        res.emplace_back(std::vector<TypedValue>{
            TypedValue(auth::UserProfiles::kLimits[(int)auth::UserProfiles::Limits::kTransactionsMemory]),
            unlimited ? TypedValue(/* NA */) : TypedValue(utils::GetReadableSize(tm_usage)),
            TypedValue(unlimited ? "UNLIMITED" : utils::GetReadableSize(tm_limit))});
        return res;
      };
    } break;
  }

  return PreparedQuery{
      .header = std::move(callback.header),
      .privileges = std::move(parsed_query.required_privileges),
      .query_handler = [callback = std::move(callback.fn), pull_plan = std::shared_ptr<PullPlanVector>{nullptr}](
                           AnyStream *stream, std::optional<int> n) mutable -> std::optional<QueryHandlerResult> {
        // First run -> execute
        if (!pull_plan) {
          pull_plan = std::make_shared<PullPlanVector>(callback());
        }
        if (pull_plan->Pull(stream, n)) {
          return QueryHandlerResult::COMMIT;
        }
        return std::nullopt;
      },
      .rw_type = RWType::NONE,
      .db = std::string{dbms::kSystemDB}  // System query => system database
  };
#else
  // here to satisfy clang-tidy
  (void)parsed_query;
  (void)interpreter_context;
  (void)interpreter;
  throw EnterpriseOnlyException();
#endif
}

}  // namespace

std::optional<uint64_t> Interpreter::GetTransactionId() const { return current_transaction_; }

bool Interpreter::IsCurrentTransactionEmpty() const {
  if (!current_db_.db_transactional_accessor_) return false;
  const auto *txn = current_db_.db_transactional_accessor_->GetTransaction();
  return txn->deltas.empty() && txn->md_deltas.empty();
}

void Interpreter::ResetInterpreter() {
  query_executions_.clear();
  system_transaction_.reset();
  auth_transaction_.reset();
  transaction_queries_->clear();
  commit_notification_.reset();
  tx_mode_.reset();
  // A session whose current database was FORCE-dropped releases it here. Only one whose database was named in the Bolt
  // connection metadata is closed (as the drain hook closes idle ones): it cannot switch away and would keep failing.
  // A USE DATABASE session keeps its connection and may switch databases. RequestTermination only posts to the
  // session's strand, so the current message still completes first.
  [[maybe_unused]] auto const released = current_db_.ReleaseDbIfMarked();
#ifdef MG_ENTERPRISE
  if (released && current_db_.in_explicit_db_) {
    auto const session = foreign_session_view_.load(std::memory_order_acquire);
    if (session && !session->uuid.empty()) {
      if (auto s = communication::v2::SessionRegistry::Instance().Find(session->uuid)) s->RequestTermination();
    }
  }
#endif
}

void Interpreter::BeginTransaction(QueryExtras const &extras) {
  if (!in_explicit_transaction_) ResetInterpreter();
  auto prepared_query = PrepareTransactionQuery(TransactionQuery::BEGIN, extras);
  prepared_query.query_handler(nullptr, {});
}

std::optional<Notification> Interpreter::CommitTransaction() {
  auto prepared_query = PrepareTransactionQuery(TransactionQuery::COMMIT);
  prepared_query.query_handler(nullptr, {});
  auto notification = std::exchange(commit_notification_, std::nullopt);
  ResetInterpreter();
  return notification;
}

void Interpreter::RollbackTransaction() {
  auto prepared_query = PrepareTransactionQuery(TransactionQuery::ROLLBACK);
  prepared_query.query_handler(nullptr, {});
  ResetInterpreter();
}

#ifdef MG_ENTERPRISE
uint64_t Interpreter::EffectiveCoordinatorPermissions() const {
  // Role-less (basic-auth passthrough) sessions keep the mask fixed at login. Sessions with coordinator roles derive
  // the mask from the leader's committed role set on every check, so REVOKE/DROP ROLE applies to connected sessions
  // immediately -- long-lived connections (driver routing pools, open admin shells) would otherwise keep revoked
  // privileges until reconnect. A dropped role contributes nothing; an unreachable leader yields no privileges
  // (fail closed) rather than a decision on possibly-stale local state.
  if (coordinator_roles_.empty()) {
    return coordinator_permissions_;
  }
  auto const roles = interpreter_context_->coordinator_state_->GetRoles();
  if (!roles.has_value()) {
    return 0;
  }
  uint64_t mask = 0;
  for (auto const &role_name : coordinator_roles_) {
    if (auto const it = std::ranges::find(*roles, role_name, &coordination::CoordinatorRole::name);
        it != roles->end()) {
      mask |= it->permissions;
    }
  }
  return mask;
}

auto Interpreter::Route(std::optional<std::string> const &db) -> RouteResult {
  if (!interpreter_context_->coordinator_state_) {
    throw QueryException("You cannot fetch routing table from an instance which is not part of a cluster.");
  }
  if (interpreter_context_->coordinator_state_ && interpreter_context_->coordinator_state_->IsDataInstance()) {
    throw QueryException("Cannot fetch routing table from a data instance!");
  }

  // The routing table is a Bolt ROUTE message that bypasses the query privilege path, so gate it here: reading the
  // routing table requires READ (WRITE satisfies it). A basic-auth passthrough session carries full WRITE.
  if (!auth::CoordinatorMaskSatisfies(EffectiveCoordinatorPermissions(), auth::Permission::COORDINATOR_READ)) {
    throw QueryException("You don't have permission to read the routing table on the coordinator!");
  }

  auto const db_name = db.has_value() ? *db : dbms::kDefaultDB;
  return RouteResult{.servers = interpreter_context_->coordinator_state_->GetRoutingTable(db_name)};
}
#endif

#if MG_ENTERPRISE
// Before Prepare or during Prepare, but single-threaded.
// TODO: Is there any cleanup?
void Interpreter::SetCurrentDB(std::string_view db_name, bool in_explicit_db) {
  // Can throw
  // do we lock here?
  SetCurrentDB(interpreter_context_->dbms_handler->Get(db_name), in_explicit_db);
}

void Interpreter::SetCurrentDB(memgraph::dbms::DatabaseAccess db_acc, bool in_explicit_db) {
  // The swap may drop the last gatekeeper pin of a dropped database, so abort a leftover autocommit
  // transaction first (same ordering as Prepare).
  if (current_db_.db_transactional_accessor_) {
    AbortCommand(nullptr);
  }
  current_db_.SetCurrentDB(std::move(db_acc), in_explicit_db);
}

void Interpreter::SelectPinnedBranch(std::optional<std::string> const &branch) {
  DMG_ASSERT(current_db_.db_acc_, "A branch pin needs the session's database.");
  if (!branch) {
    current_db_.LeaveBranch();
    return;
  }
  // The pin is by name: re-selecting the current one (a Configure with changed metadata) keeps the checkout, even a
  // dead one, so a dropped branch is never followed to a re-created namesake.
  if (current_db_.CurrentVersion() == *branch) return;
  auto &db_acc = *current_db_.db_acc_;
  auto *version_store = CheckBranchPrerequisites(interpreter_context_, db_acc, versioning::GateOperation::kObserve);
  EnterSessionBranch(current_db_, version_store, *branch);
}
#else
// Default database only
void Interpreter::SetCurrentDB() { current_db_.SetCurrentDB(interpreter_context_->dbms_handler->Get(), false); }
#endif

Interpreter::ParseRes Interpreter::Parse(const std::string &query_string, UserParameters_fn params_getter,
                                         QueryExtras const &extras) {
  memgraph::logging::EmitSessionTraceEvent("Accepted query: {}", query_string);
#ifdef MG_ENTERPRISE
  if (!flags::CoordinationSetupInstance().IsCoordinator()) {
    MG_ASSERT(user_or_role_, "Trying to prepare a query without a query user.");
  }
#else
  MG_ASSERT(user_or_role_, "Trying to prepare a query without a query user.");
#endif
  // Handle transaction control queries.
  const auto upper_case_query = utils::ToUpperCase(query_string);
  const auto trimmed_query = utils::Trim(upper_case_query);
  const bool is_begin = trimmed_query == "BEGIN";

  // Explicit transactions define the metadata at the beginning and reuse it
  spdlog::debug("{}",
                QueryLogWrapper{.query = query_string,
                                .metadata = (in_explicit_transaction_ && metadata_ && !is_begin) ? &*metadata_
                                                                                                 : &extras.metadata_pv,
                                .db_name = current_db_.name()});

  if (is_begin) {
    return TransactionQuery::BEGIN;
  }
  if (trimmed_query == "COMMIT") {
    return TransactionQuery::COMMIT;
  }
  if (trimmed_query == "ROLLBACK") {
    return TransactionQuery::ROLLBACK;
  }

  const utils::Timer parsing_timer;
  try {
    if (!in_explicit_transaction_) {
      // BEGIN has a different execution path; for implicit transaction start the timer as soon as possible
      current_timeout_deadline_ = CreateTimeoutDeadline(extras, interpreter_context_->config);
    }
    // NOTE: query_string is not BEGIN, COMMIT or ROLLBACK
    memgraph::logging::EmitSessionTraceEvent("Query parsing started.");
    std::string database_uuid;
    if (current_db_.db_acc_) database_uuid = std::string{current_db_.db_acc_->get()->uuid()};
    ParsedQuery parsed_query = ParseQuery(query_string,
                                          params_getter(nullptr),
                                          &interpreter_context_->ast_cache,
                                          interpreter_context_->config.query,
                                          database_uuid,
                                          interpreter_context_->parameters);
    auto parsing_time = parsing_timer.Elapsed().count();
    memgraph::logging::EmitSessionTraceEvent("Query parsing ended.");
    return Interpreter::ParseInfo{.parsed_query = std::move(parsed_query), .parsing_time = parsing_time};
  } catch (const utils::BasicException &e) {
    memgraph::logging::EmitSessionTraceEvent("Failed query: {}", e.what());
    MaybeEmitFailedQueryLog(query_string, e.what());
    // Trigger first failed query
    metrics::FirstFailedQuery();
    // db_acc_ may be absent if the query fails before USE DATABASE; fall back to global counter.
    if (auto *h = current_db_.db_acc_ ? (*current_db_.db_acc_)->metric_handles() : nullptr)
      h->failed_query.Increment();
    else
      metrics::Metrics().global.failed_query->Increment();
    ObserveQueryDuration(parsing_timer.Elapsed().count(), metrics::QueryOutcome::FAILURE);
    AbortCommand({});
    throw;
  }
}

void Interpreter::ObserveQueryDuration(double seconds, metrics::QueryOutcome outcome) {
  auto const index = std::to_underlying(outcome);
  if (auto *h = current_db_.db_acc_ ? (*current_db_.db_acc_)->metric_handles() : nullptr)
    h->query_duration_seconds[index].Observe(seconds);
  else
    metrics::Metrics().global.query_duration_seconds[index].Observe(seconds);
}

bool Interpreter::CountAbortedQuery(utils::BasicException const &e) {
  auto const reason = std::invoke([&e]() -> std::optional<metrics::AbortedQueryReason> {
    if (dynamic_cast<utils::OutOfMemoryException const *>(&e)) return metrics::AbortedQueryReason::MEMORY_LIMIT;
    auto const *abort = dynamic_cast<HintedAbortError const *>(&e);
    if (!abort) return std::nullopt;
    switch (abort->Reason()) {
      case AbortReason::TIMEOUT:
        return metrics::AbortedQueryReason::TIMEOUT;
      case AbortReason::TERMINATED:
        return metrics::AbortedQueryReason::TERMINATED;
      case AbortReason::SHUTDOWN:
        return metrics::AbortedQueryReason::SHUTDOWN;
      case AbortReason::NO_ABORT:
      case AbortReason::EXCEPTION:
        return std::nullopt;
    }
    std::unreachable();
  });
  if (!reason) return false;

  auto const index = std::to_underlying(*reason);
  if (auto *h = current_db_.db_acc_ ? (*current_db_.db_acc_)->metric_handles() : nullptr)
    h->aborted_queries[index].Increment();
  else
    metrics::Metrics().global.aborted_queries[index].Increment();
  return true;
}

Interpreter::PrepareResult Interpreter::Prepare(ParseRes parse_res, UserParameters_fn params_getter,
                                                QueryExtras const &extras) {
  std::optional<memory::DbArenaScope> db_arena_scope;
  if (current_db_.db_acc_) {
    db_arena_scope.emplace(current_db_.db_acc_->get());
  }
  if (std::holds_alternative<TransactionQuery>(parse_res)) {
    const auto tx_query_enum = std::get<TransactionQuery>(parse_res);
    // A BEGIN inside a transaction is refused by its handler, and must leave that transaction as it was.
    if (tx_query_enum == TransactionQuery::BEGIN && !in_explicit_transaction_) {
      ResetInterpreter();
    }
    // Transaction-control queries inherit the current DB tracker when they are
    // part of a DB transaction; system-only control paths keep execution memory
    // outside any DB query-memory budget.
    auto *db_query_tracker = current_db_.db_acc_ ? current_db_.db_acc_->get()->DbQueryMemoryTracker() : nullptr;
    auto &query_execution = query_executions_.emplace_back(QueryExecution::Create(db_query_tracker));
    query_execution->prepared_query = PrepareTransactionQuery(tx_query_enum, extras);
    auto qid = in_explicit_transaction_ ? static_cast<int>(query_executions_.size() - 1) : std::optional<int>{};
    return {query_execution->prepared_query->header, query_execution->prepared_query->privileges, qid, {}};
  }

  MG_ASSERT(std::holds_alternative<ParseInfo>(parse_res), "Unkown ParseRes type");

  auto &parse_info = std::get<ParseInfo>(parse_res);
  utils::Timer const prepare_timer;
  auto const query_seconds = [&] { return parse_info.parsing_time + prepare_timer.Elapsed().count(); };
  auto &parsed_query = parse_info.parsed_query;

  // SHOW TRANSACTIONS lists this text. A statement that sets a password is rebuilt from its parsed fields, so no
  // spelling of the password can reach the listing; any other statement is shown as written, unless an auth
  // statement carries a literal, which is then replaced.
  auto shown_query = std::invoke([&]() -> std::string {
    auto const *auth = utils::Downcast<AuthQuery>(parsed_query.query);
    if (!auth) return parsed_query.query_string;
    auto const user_name = [auth] {
      bool const plain = std::ranges::all_of(auth->user_, [](unsigned char c) { return std::isalnum(c) || c == '_'; });
      return plain ? auth->user_ : fmt::format("`{}`", auth->user_);
    };
    switch (auth->action_) {
      using enum AuthQuery::Action;
      case CREATE_USER:
        if (!auth->password_) return parsed_query.query_string;
        return fmt::format(
            "CREATE USER {}{} IDENTIFIED BY '****'", auth->if_not_exists_ ? "IF NOT EXISTS " : "", user_name());
      case SET_PASSWORD:
        return fmt::format("SET PASSWORD FOR {} TO '****'", user_name());
      case CHANGE_PASSWORD:
        return "SET PASSWORD TO '****' REPLACE '****'";
      default:
        return parsed_query.stripped_query.literals().size() == 0 ? parsed_query.query_string
                                                                  : parsed_query.stripped_query.stripped_query().str();
    }
  });

  // All queries other than transaction control queries advance the command in
  // an explicit transaction block.
  if (in_explicit_transaction_) {
    if (parse_info.parsed_query.using_schema_assert) {
      throw SchemaAssertInMulticommandTxException();
    }

    transaction_queries_->push_back(std::move(shown_query));
    AdvanceCommand();
  } else {
    // Abort any leftover storage transaction BEFORE ResetInterpreter so that db_acc_ still pins
    // the Database/Storage alive during Abort() → CleanupDBTransaction().  ResetInterpreter()
    // calls ReleaseDbIfMarked(), which may drop the last gatekeeper pin on a sealed DB; doing so
    // while db_transactional_accessor_ is alive is a UAF on the Storage (same ordering as ResetDB).
    if (current_db_.db_transactional_accessor_) {
      // Not in an explicit transaction (else branch above); there is an open autocommit transaction
      // left over from a previous query — abort it before starting the next one.
      AbortCommand(nullptr);
    }
    ResetInterpreter();
    transaction_queries_->push_back(std::move(shown_query));

    SetupInterpreterTransaction(extras);
    memgraph::logging::EmitSessionTraceEvent(
        "Query [{}] associated with transaction [{}]", parsed_query.query_string, current_transaction_.value_or(0));
  }

  auto *const cypher_query = utils::Downcast<CypherQuery>(parsed_query.query);

  // Load parquet uses thread safe allocator that's why it is being checked here
  bool has_load_parquet{false};
  bool parallel_execution{false};
  Expression *branch_target{nullptr};  // NOLINT(misc-const-correctness): only the MG_ENTERPRISE build evaluates it

  if (cypher_query) {
    auto clauses = cypher_query->single_query_->clauses_;
    has_load_parquet =
        std::ranges::any_of(clauses, [](const auto *clause) { return clause->GetTypeInfo() == LoadParquet::kType; });
    parallel_execution = cypher_query->pre_query_directives_.parallel_execution_;
    branch_target = cypher_query->pre_query_directives_.branch_target_;
  } else if (const auto *profile = utils::Downcast<ProfileQuery>(parsed_query.query)) {
    parallel_execution = profile->cypher_query_->pre_query_directives_.parallel_execution_;
    branch_target = profile->cypher_query_->pre_query_directives_.branch_target_;
  } else if (const auto *explain = utils::Downcast<ExplainQuery>(parsed_query.query)) {
    branch_target = explain->cypher_query_->pre_query_directives_.branch_target_;
  }

  if (parallel_execution) {
#ifdef MG_ENTERPRISE
    if (!license::global_license_checker.IsEnterpriseValidFast())
#endif
      throw QueryRuntimeException(
          license::LicenseCheckErrorToString(license::LicenseCheckError::NOT_ENTERPRISE_LICENSE, "PARALLEL EXECUTION"));
  }

#ifdef MG_ENTERPRISE
  // FIPS mode is enterprise only, but an instance may start without a license and receive it over Bolt, and a license
  // may expire while it runs. Without one, nothing is served except the license info, reading the settings and the
  // two settings that license it. BEGIN is refused in its handler.
  if (UnlicensedInFipsMode() && !AllowedUnlicensedInFipsMode(parsed_query)) {
    ThrowUnlicensedInFipsMode();
  }
#endif

  std::unique_ptr<QueryExecution> *query_execution_ptr = nullptr;
  try {
    // SetupInterpreterTransaction selected the execution DB for data queries.
    // System-only queries can intentionally have no current DB tracker.
    auto *db_query_tracker = current_db_.db_acc_ ? current_db_.db_acc_->get()->DbQueryMemoryTracker() : nullptr;
    // Setup QueryExecution
    // TODO: Use CreateThreadSafe for multi-threaded queries
    if (has_load_parquet || parallel_execution) {
      query_executions_.emplace_back(QueryExecution::CreateThreadSafe(db_query_tracker));
    } else {
      query_executions_.emplace_back(QueryExecution::Create(db_query_tracker));
    }
    auto &query_execution = query_executions_.back();
    query_execution_ptr = &query_execution;

    std::optional<int> qid =
        in_explicit_transaction_ ? static_cast<int>(query_executions_.size() - 1) : std::optional<int>{};

    query_execution->summary["parsing_time"] = parse_info.parsing_time;
    query_execution->query_string = parse_info.parsed_query.query_string;
#ifdef MG_ENTERPRISE
    // USE DATABASE and USE BRANCH are how a session leaves a branch that is gone.
    if (current_db_.CurrentVersion() && !utils::Downcast<UseDatabaseQuery>(parsed_query.query) &&
        !IsUseBranchQuery(parsed_query.query)) [[unlikely]] {
      if (current_db_.BranchGone()) {
        current_db_.ThrowIfBranchGone(interpreter_context_->repl_state->ReadLock()->IsReplica());
      }
      // A db-pinned session cannot USE BRANCH, so its attach is checked again here; USE BRANCH is checked once.
      if (current_db_.in_explicit_db_ && user_or_role_ && current_db_.db_acc_) {
        const auto db = std::optional<std::string>{(*current_db_.db_acc_)->name()};
        if (!user_or_role_->IsAuthorized({AuthQuery::Privilege::BRANCH_USE}, db, &query::session_long_policy)) {
          Abort();
          ThrowMissingBranchPrivileges("BRANCH_USE", db);
        }
      }
      // Under USING BRANCH the query's target decides (below).
      if ((parsed_query.using_schema_assert && branch_target == nullptr) ||
          IsSchemaOrStorageGlobalQuery(parsed_query.query)) {
        throw QueryRuntimeException(std::string{kSchemaOnBranchError});
      }
      if (utils::Downcast<ShowSchemaInfoQuery>(parsed_query.query) != nullptr) {
        throw QueryRuntimeException(std::string{kSchemaInfoOnBranchError});
      }
      if (auto notice = RanOnMainFromBranchNotice(parsed_query.query, *current_db_.CurrentVersion())) {
        query_execution->notifications.push_back(std::move(*notice));
      }
    }
    // Resolved before parsed_query is moved into a Prepare*Query helper, which may free the AST.
    std::optional<std::string> using_branch;
    versioning::VersionStore *using_branch_store{nullptr};
    if (branch_target != nullptr) [[unlikely]] {
      EvaluationContext evaluation_context;
      evaluation_context.timestamp = QueryTimestamp();
      evaluation_context.parameters = parsed_query.parameters;
      auto evaluator = PrimitiveLiteralExpressionEvaluator{evaluation_context};
      using_branch = GetOptionalStringValue(branch_target, evaluator);
      DMG_ASSERT(using_branch, "The grammar requires a branch name");
      using_branch_store = CheckUsingBranch(
          interpreter_context_, current_db_, in_explicit_transaction_, user_or_role_.get(), *using_branch);
      // The extractor cannot see the target; main needs database access only, as for USE BRANCH main.
      if (*using_branch == "main") std::erase(parsed_query.required_privileges, AuthQuery::Privilege::BRANCH_USE);
      if (parsed_query.using_schema_assert && *using_branch != "main") {
        throw QueryRuntimeException(
            "Schema and storage-global operations are not allowed on a branch. Run the query on main: USING BRANCH "
            "main.");
      }
    }
#else
    if (branch_target != nullptr) throw EnterpriseOnlyException();
#endif
    memgraph::logging::EmitSessionTraceEvent("Query parsing time: {}", parse_info.parsing_time);

#ifdef MG_ENTERPRISE
    // Without a license, databases other than the default are read-only. A query the allowlist refuses, a Cypher
    // query with a writing clause, or a schema.assert call is refused before it waits for storage access; any other
    // write, such as a call to a writing procedure, is refused once planning has typed it.
    bool const on_unlicensed_tenant = !license::global_license_checker.IsEnterpriseValidFast() && current_db_.db_acc_ &&
                                      current_db_.db_acc_->get()->name() != dbms::kDefaultDB;
    if (on_unlicensed_tenant && (!AllowedOnUnlicensedTenant(parsed_query.query) || !parsed_query.is_cypher_read ||
                                 parsed_query.using_schema_assert)) {
      throw WriteQueryOnUnlicensedTenantException(current_db_.db_acc_->get()->name());
    }
#endif

    // The first statement fixes the transaction's mode, and the two are mutually exclusive: an auth transaction
    // releases the accessor BEGIN opened (see PrepareAuthQuery), so a later data query would have none to run
    // against. A refusal fails the transaction like any other error in this block.
    if (in_explicit_transaction_) {
      auto const mode = utils::Downcast<AuthQuery>(parsed_query.query) ? TxMode::Auth : TxMode::Data;
      if (!tx_mode_) {
        tx_mode_ = mode;
      } else if (*tx_mode_ != mode) {
        throw MixedAuthAndDataTxException();
      }
    }

    // Set a default cost estimate of 0. Individual queries can overwrite this
    // field with an improved estimate.
    query_execution->summary["cost_estimate"] = 0.0;

    // System queries require strict ordering; since there is no MVCC-like thing, we allow single queries
    // A profile read publishes nothing, so it needs no system transaction. Taking one would hold the system mutex
    // until the transaction's next statement, since the interpreter keeps it until then: every other session's
    // system query would be refused meanwhile, and a second profile read in the same transaction would find the
    // mutex already taken and fail. The same applies to tenant profiles.
    auto const *user_profile_query = utils::Downcast<UserProfileQuery>(parsed_query.query);
    auto const *tenant_profile_query = utils::Downcast<TenantProfileQuery>(parsed_query.query);
    bool system_queries = utils::Downcast<AuthQuery>(parsed_query.query) ||
                          utils::Downcast<MultiDatabaseQuery>(parsed_query.query) ||
                          utils::Downcast<ReplicationQuery>(parsed_query.query) ||
                          (!in_explicit_transaction_ && user_profile_query != nullptr &&
                           IsUserProfileWrite(user_profile_query->action_)) ||
                          (!in_explicit_transaction_ && tenant_profile_query != nullptr &&
                           IsTenantProfileWrite(tenant_profile_query->action_)) ||
                          utils::Downcast<ParameterQuery>(parsed_query.query);

#ifdef MG_ENTERPRISE
    // Coordinator role queries are the only auth queries allowed on a coordinator and they commit through Raft, not the
    // system-transaction machinery (which would reach into the non-existent replication state on a coordinator).
    if (interpreter_context_->coordinator_state_ && interpreter_context_->coordinator_state_->IsCoordinator()) {
      system_queries = false;
    }
#endif

    // An auth transaction takes its system transaction once, at COMMIT, so its statements must not take one each:
    // holding the system mutex per statement would serialise every other system query behind an open transaction.
    if (tx_mode_ == TxMode::Auth) {
      system_queries = false;
    }

    // TODO Split SHOW REPLICAS (which needs the db) and other replication queries
    auto system_transaction = std::invoke([&]() -> std::optional<memgraph::system::Transaction> {
      if (!system_queries) return std::nullopt;

      // TODO: Ordering between system and data queries
      auto system_txn = interpreter_context_->system_->TryCreateTransaction(std::chrono::milliseconds(kSystemTxTryMS));
      if (!system_txn) {
        throw ConcurrentSystemQueriesException("Multiple concurrent system queries are not supported.");
      }
      return system_txn;
    });

#ifdef MG_ENTERPRISE
    // TODO(antoniofilipovic) extend to cover Lab queries
    // Must run before SetupDatabaseTransaction below: coordinators have no db_acc, so any query that
    // requests a storage accessor (e.g. CypherQuery) would otherwise throw a generic "Database required"
    // error instead of this clearer coordinator-specific message.
    // Coordinators permit only role management (CREATE/DROP/SHOW ROLE), coordinator privilege management on roles
    // (GRANT/REVOKE READ|WRITE, SHOW PRIVILEGES FOR <role>) and the self-service identity queries (SHOW CURRENT
    // USER|ROLE) out of the whole auth surface; every other auth query is rejected with the coordinator-only-queries
    // error below.
    auto const is_coordinator_auth_query = [](Query *query) {
      auto *auth_query = utils::Downcast<AuthQuery>(query);
      return auth_query != nullptr && IsCoordinatorPermittedAuthQuery(*auth_query);
    };
    if (interpreter_context_->coordinator_state_ && interpreter_context_->coordinator_state_->IsCoordinator() &&
        !utils::Downcast<CoordinatorQuery>(parsed_query.query) && !utils::Downcast<SettingQuery>(parsed_query.query) &&
        !utils::Downcast<ReloadSSLQuery>(parsed_query.query) && !utils::Downcast<ShowConfigQuery>(parsed_query.query) &&
        !utils::Downcast<SystemInfoQuery>(parsed_query.query) && !utils::Downcast<VersionQuery>(parsed_query.query) &&
        !is_coordinator_auth_query(parsed_query.query)) {
      throw QueryRuntimeException("Coordinator can run only coordinator queries!");
    }

    // Enforce the coordinator privilege model on the (now allow-listed) query: classify it READ or WRITE and check the
    // session's effective coordinator mask (WRITE satisfies a READ requirement). A basic-auth passthrough session
    // carries full WRITE, so it runs everything; a restricted SSO session (later slice) is denied mutating queries.
    // SHOW CURRENT USER and SHOW CURRENT ROLE are exempt: they only reveal the session's own identity, so they are
    // self-service and need no privilege (mirroring the data-instance auth path), letting even a bare-role session
    // inspect who it is.
    if (interpreter_context_->coordinator_state_ && interpreter_context_->coordinator_state_->IsCoordinator() &&
        !IsCoordinatorSelfServiceAuthQuery(parsed_query.query)) {
      auto const required = RequiredCoordinatorPermission(parsed_query.query);
      if (!auth::CoordinatorMaskSatisfies(EffectiveCoordinatorPermissions(), required)) {
        throw QueryRuntimeException("You don't have the required privilege to run this query on the coordinator!");
      }
    }
#endif

    // Inside BEGIN...COMMIT the accessor is already open, so there is nothing to skip.
    bool graph_free_candidate = false;
    if (!in_explicit_transaction_) {
      if (auto *cypher_query = utils::Downcast<CypherQuery>(parsed_query.query)) {
        graph_free_candidate = IsGraphFreeCandidate(*cypher_query, parsed_query.required_privileges);
      }
    }
    if (!in_explicit_transaction_) {
      auto storage_mode = current_db_.db_acc_
                              ? std::optional<storage::StorageMode>{(*current_db_.db_acc_)->storage()->GetStorageMode()}
                              : std::nullopt;
      // What the query does to the graph, and then whether it needs the graph to itself. The second is an
      // escalation of the first rather than another answer to it: a schema assertion has a read or write
      // nature of its own, which taking the whole graph subsumes.
      auto const to_the_graph = [&]() -> std::optional<HeldAccess> {
        if (graph_free_candidate) return std::nullopt;
        return parsed_query.is_cypher_read ? HeldAccess::kRead : HeldAccess::kWrite;
      }();
      auto const cypher_access =
          parse_info.parsed_query.using_schema_assert ? std::optional{HeldAccess::kUnique} : to_the_graph;
      auto const transaction_requirements = RequiredStorageAccess(*parsed_query.query, cypher_access, storage_mode);

      // Fail-closed gate for broken databases (those that failed durability recovery and
      // came up empty under --storage-allow-recovery-failure). Any query that operates on
      // the current database's data is rejected until it is recovered via RECOVER SNAPSHOT.
      if (current_db_.db_acc_ && (*current_db_.db_acc_)->storage()->IsBroken()) {
        auto *q = parsed_query.query;
        // The refusal reaches queries that only read the metadata describing the graph: from the
        // empty post-recovery-failure storage they report a clean 0-row result rather than
        // surfacing the broken health. RECOVER SNAPSHOT works on that data by replacing it.
        if (q->Traits().operates_on_graph_data && utils::Downcast<RecoverSnapshotQuery>(q) == nullptr) {
          throw QueryException(kBrokenDatabaseError);
        }
      }

      if (transaction_requirements.access) {
        if (transaction_requirements.isolation_override) {
          SetNextTransactionIsolationLevel(*transaction_requirements.isolation_override);
        }
#ifdef MG_ENTERPRISE
        if (using_branch_store != nullptr) [[unlikely]] {
          EnterUsingBranch(current_db_, using_branch_store, *using_branch);
        }
#endif
        SetupDatabaseTransaction(transaction_requirements.could_commit,
                                 ToStorageAccessType(*transaction_requirements.access));

        // SET STORAGE MODE can land between the unlocked read of `storage_mode` and the accessor
        // taking its hold, leaving the access type chosen for a mode no longer in force: an index
        // drop planned as transactional holds READ where analytical wants READ_ONLY. Retrying
        // replans against the pinned mode. The throw unwinds into the catch below, releasing the
        // hold.
        if (transaction_requirements.mode_dependent &&
            current_db_.db_transactional_accessor_->GetPinnedStorageMode() != storage_mode) {
          throw StorageModeChangedDuringSetupException();
        }
      }
    }

    if (current_db_.db_acc_) {
      // fix parameters, enums requires storage to map to correct enum value
      parsed_query.user_parameters = params_getter(current_db_.db_acc_->get()->storage());
      parsed_query.parameters = PrepareQueryParameters(parsed_query.stripped_query,
                                                       parsed_query.user_parameters,
                                                       interpreter_context_->parameters,
                                                       std::string{current_db_.db_acc_->get()->uuid()});
    }

    const utils::Timer planning_timer;  // TODO: Think about moving it to Parse()
    memgraph::logging::EmitSessionTraceEvent("Query planning started!");
    PreparedQuery prepared_query;
    utils::MemoryResource *memory_resource = query_execution->resource();
    frame_change_collector_.reset();
    frame_change_collector_.emplace();

    auto make_stopping_context = [&]() {
      return StoppingContext{
          .transaction_status = &transaction_status_,
          .is_shutting_down = &interpreter_context_->is_shutting_down,
          .deadline = current_timeout_deadline_,
          .exception_occurred = parallel_execution ? std::make_shared<std::atomic<uint8_t>>(false) : nullptr,
      };
    };

#ifdef MG_ENTERPRISE
    if (current_db_.execution_db_accessor_ && interpreter_context_->auth_checker && user_or_role_ && *user_or_role_) {
      auto *dba = &*current_db_.execution_db_accessor_;
      cached_fga_->Refresh(*interpreter_context_->auth_checker, *user_or_role_, dba, dba->DatabaseName());
    } else if (!graph_free_candidate) {
      // No accessor to rebuild from, and nothing read that the cache protects. Dropping it would make
      // the session's next real query pay for the rebuild.
      cached_fga_->Reset();
    }
#endif

    if (utils::Downcast<CypherQuery>(parsed_query.query)) {
      prepared_query = PrepareCypherQuery(std::move(parsed_query),
                                          &query_execution->summary,
                                          interpreter_context_,
                                          current_db_,
                                          memory_resource,
                                          &query_execution->memory_tracker,
                                          &query_execution->notifications,
                                          user_or_role_,
                                          make_stopping_context(),
                                          *this,
                                          &*frame_change_collector_
#ifdef MG_ENTERPRISE
                                          ,
                                          user_resource_
#endif
      );
    } else if (utils::Downcast<ExplainQuery>(parsed_query.query)) {
      prepared_query = PrepareExplainQuery(
          std::move(parsed_query), &query_execution->notifications, interpreter_context_, *this, current_db_);
    } else if (utils::Downcast<ProfileQuery>(parsed_query.query)) {
      prepared_query = PrepareProfileQuery(std::move(parsed_query),
                                           in_explicit_transaction_,
                                           &query_execution->summary,
                                           &query_execution->notifications,
                                           interpreter_context_,
                                           *this,
                                           current_db_,
                                           memory_resource,
                                           user_or_role_,
                                           make_stopping_context(),
                                           &*frame_change_collector_
#ifdef MG_ENTERPRISE
                                           ,
                                           user_resource_
#endif
      );
    } else if (utils::Downcast<DumpQuery>(parsed_query.query)) {
      prepared_query = PrepareDumpQuery(std::move(parsed_query), current_db_, interpreter_context_, user_or_role_);
    } else if (utils::Downcast<IndexQuery>(parsed_query.query)) {
      prepared_query = PrepareIndexQuery(std::move(parsed_query),
                                         in_explicit_transaction_,
                                         &query_execution->notifications,
                                         current_db_,
                                         make_stopping_context());
    } else if (utils::Downcast<DropAllIndexesQuery>(parsed_query.query)) {
      prepared_query = PrepareDropAllIndexesQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, current_db_);
    } else if (utils::Downcast<DropAllConstraintsQuery>(parsed_query.query)) {
      prepared_query = PrepareDropAllConstraintsQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, current_db_);
    } else if (utils::Downcast<EdgeIndexQuery>(parsed_query.query)) {
      prepared_query = PrepareEdgeIndexQuery(std::move(parsed_query),
                                             in_explicit_transaction_,
                                             &query_execution->notifications,
                                             current_db_,
                                             make_stopping_context());
    } else if (utils::Downcast<PointIndexQuery>(parsed_query.query)) {
      prepared_query = PreparePointIndexQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, current_db_);
    } else if (utils::Downcast<TextIndexQuery>(parsed_query.query)) {
      prepared_query = PrepareTextIndexQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, current_db_);
    } else if (utils::Downcast<CreateTextEdgeIndexQuery>(parsed_query.query)) {
      prepared_query = PrepareCreateTextEdgeIndexQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, current_db_);
    } else if (utils::Downcast<VectorIndexQuery>(parsed_query.query)) {
      prepared_query = PrepareVectorIndexQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, current_db_);
    } else if (utils::Downcast<CreateVectorEdgeIndexQuery>(parsed_query.query)) {
      prepared_query = PrepareCreateVectorEdgeIndexQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, current_db_);
      // NOLINTNEXTLINE (bugprone-branch-clone)
    } else if (utils::Downcast<TtlQuery>(parsed_query.query)) {
#ifdef MG_ENTERPRISE
      prepared_query = PrepareTtlQuery(std::move(parsed_query),
                                       in_explicit_transaction_,
                                       &query_execution->notifications,
                                       current_db_,
                                       interpreter_context_);
#else
      throw EnterpriseOnlyException();
#endif  // MG_ENTERPRISE
    } else if (utils::Downcast<ReloadSSLQuery>(parsed_query.query)) {
      prepared_query = PrepareReloadSSLQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, interpreter_context_);
    } else if (utils::Downcast<AnalyzeGraphQuery>(parsed_query.query)) {
      prepared_query = PrepareAnalyzeGraphQuery(std::move(parsed_query), in_explicit_transaction_, current_db_);
    } else if (utils::Downcast<AuthQuery>(parsed_query.query)) {
      /// SYSTEM (Replication) PURE
      prepared_query = PrepareAuthQuery(std::move(parsed_query),
                                        in_explicit_transaction_,
                                        interpreter_context_,
                                        *this,
                                        current_db_.db_acc_,
                                        &query_execution->notifications);
    } else if (utils::Downcast<DatabaseInfoQuery>(parsed_query.query)) {
      prepared_query = PrepareDatabaseInfoQuery(
          std::move(parsed_query), in_explicit_transaction_, current_db_, interpreter_context_);
    } else if (utils::Downcast<SystemInfoQuery>(parsed_query.query)) {
      prepared_query = PrepareSystemInfoQuery(std::move(parsed_query),
                                              in_explicit_transaction_,
                                              current_db_,
                                              interpreter_isolation_level,
                                              next_transaction_isolation_level,
                                              interpreter_context_);
    } else if (utils::Downcast<ConstraintQuery>(parsed_query.query)) {
      prepared_query = PrepareConstraintQuery(
          std::move(parsed_query), in_explicit_transaction_, &query_execution->notifications, current_db_);
    } else if (utils::Downcast<ReplicationQuery>(parsed_query.query)) {
      /// TODO: make replication DB agnostic
      if (!current_db_.db_acc_ ||
          current_db_.db_acc_->get()->GetStorageMode() != storage::StorageMode::IN_MEMORY_TRANSACTIONAL) {
        throw QueryRuntimeException("Replication query requires IN_MEMORY_TRANSACTIONAL mode.");
      }
      prepared_query = PrepareReplicationQuery(std::move(parsed_query),
                                               in_explicit_transaction_,
                                               &query_execution->notifications,
                                               *interpreter_context_->replication_handler_,
                                               current_db_,
                                               interpreter_context_->config
#ifdef MG_ENTERPRISE
                                               ,
                                               interpreter_context_->coordinator_state_
#endif
      );

    } else if (utils::Downcast<ReplicationInfoQuery>(parsed_query.query)) {
      prepared_query = PrepareReplicationInfoQuery(
          std::move(parsed_query), in_explicit_transaction_, *interpreter_context_->replication_handler_);

    } else if (utils::Downcast<CoordinatorQuery>(parsed_query.query)) {
#ifdef MG_ENTERPRISE
      if (!interpreter_context_->coordinator_state_) {
        throw QueryRuntimeException(
            "Coordinator was not initialized as coordinator port, coordinator id or management port were not "
            "set.");
      }
      prepared_query = PrepareCoordinatorQuery(std::move(parsed_query),
                                               in_explicit_transaction_,
                                               &query_execution->notifications,
                                               *interpreter_context_->coordinator_state_,
                                               interpreter_context_->config);
#else
      throw EnterpriseOnlyException();
#endif
    } else if (utils::Downcast<LockPathQuery>(parsed_query.query)) {
      prepared_query = PrepareLockPathQuery(std::move(parsed_query), in_explicit_transaction_, current_db_);
    } else if (utils::Downcast<FreeMemoryQuery>(parsed_query.query)) {
      prepared_query = PrepareFreeMemoryQuery(std::move(parsed_query), in_explicit_transaction_, current_db_);
    } else if (utils::Downcast<ShowConfigQuery>(parsed_query.query)) {
      /// SYSTEM PURE
      prepared_query = PrepareShowConfigQuery(std::move(parsed_query), in_explicit_transaction_);
    } else if (utils::Downcast<ShowQueryCallableMappingsQuery>(parsed_query.query)) {
      /// SYSTEM PURE
      prepared_query = PrepareShowQueryCallableMappingsQuery(std::move(parsed_query), in_explicit_transaction_);
    } else if (utils::Downcast<TriggerQuery>(parsed_query.query)) {
      prepared_query = PrepareTriggerQuery(std::move(parsed_query),
                                           in_explicit_transaction_,
                                           &query_execution->notifications,
                                           current_db_,
                                           interpreter_context_,
                                           user_or_role_);
    } else if (utils::Downcast<StreamQuery>(parsed_query.query)) {
      prepared_query = PrepareStreamQuery(std::move(parsed_query),
                                          in_explicit_transaction_,
                                          &query_execution->notifications,
                                          current_db_,
                                          interpreter_context_,
                                          user_or_role_);
    } else if (utils::Downcast<IsolationLevelQuery>(parsed_query.query)) {
      prepared_query = PrepareIsolationLevelQuery(std::move(parsed_query), in_explicit_transaction_, current_db_, this);
    } else if (utils::Downcast<CreateSnapshotQuery>(parsed_query.query)) {
      prepared_query = PrepareCreateSnapshotQuery(std::move(parsed_query), in_explicit_transaction_, current_db_);
    } else if (utils::Downcast<RecoverSnapshotQuery>(parsed_query.query)) {
      auto const replication_role = interpreter_context_->repl_state->ReadLock()->GetRole();
      prepared_query =
          PrepareRecoverSnapshotQuery(std::move(parsed_query), in_explicit_transaction_, current_db_, replication_role);
    } else if (utils::Downcast<ShowSnapshotsQuery>(parsed_query.query)) {
      prepared_query = PrepareShowSnapshotsQuery(std::move(parsed_query), in_explicit_transaction_, current_db_);
    } else if (utils::Downcast<ShowNextSnapshotQuery>(parsed_query.query)) {
      prepared_query = PrepareShowNextSnapshotQuery(std::move(parsed_query), in_explicit_transaction_, current_db_);
    } else if (utils::Downcast<SettingQuery>(parsed_query.query)) {
      /// SYSTEM PURE
      prepared_query = PrepareSettingQuery(std::move(parsed_query), in_explicit_transaction_, interpreter_context_);
    } else if (utils::Downcast<ParameterQuery>(parsed_query.query)) {
      /// SYSTEM PURE
      prepared_query =
          PrepareParameterQuery(std::move(parsed_query), in_explicit_transaction_, interpreter_context_, *this);
    } else if (utils::Downcast<VersionQuery>(parsed_query.query)) {
      /// SYSTEM PURE
      prepared_query = PrepareVersionQuery(std::move(parsed_query), in_explicit_transaction_);
    } else if (utils::Downcast<StorageModeQuery>(parsed_query.query)) {
      prepared_query =
          PrepareStorageModeQuery(std::move(parsed_query), in_explicit_transaction_, current_db_, interpreter_context_);
    } else if (utils::Downcast<TransactionQueueQuery>(parsed_query.query)) {
      /// INTERPRETER
      if (in_explicit_transaction_) {
        throw TransactionQueueInMulticommandTxException();
      }
      prepared_query = PrepareTransactionQueueQuery(std::move(parsed_query), user_or_role_, interpreter_context_, this);
    } else if (utils::Downcast<SessionQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw SessionQueryInMulticommandTxException();
      }
      prepared_query =
          PrepareSessionQuery(std::move(parsed_query), user_or_role_, interpreter_context_, session_info_.uuid);
    } else if (utils::Downcast<MultiDatabaseQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw MultiDatabaseQueryInMulticommandTxException();
      }
      /// SYSTEM (Replication) + INTERPRETER
      // DMG_ASSERT(system_guard);
      prepared_query = PrepareMultiDatabaseQuery(std::move(parsed_query), interpreter_context_, *this);
    } else if (utils::Downcast<VersioningQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw VersioningQueryInMulticommandTxException();
      }
      prepared_query = PrepareVersioningQuery(std::move(parsed_query), interpreter_context_, current_db_, *this);
    } else if (utils::Downcast<UseDatabaseQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw UseDatabaseQueryInMulticommandTxException();
      }
      prepared_query = PrepareUseDatabaseQuery(std::move(parsed_query), current_db_, interpreter_context_, on_change_);
    } else if (utils::Downcast<ShowDatabaseQuery>(parsed_query.query)) {
      prepared_query = PrepareShowDatabaseQuery(std::move(parsed_query), current_db_);
    } else if (utils::Downcast<ShowDatabasesQuery>(parsed_query.query)) {
      prepared_query = PrepareShowDatabasesQuery(std::move(parsed_query), interpreter_context_, user_or_role_);
    } else if (utils::Downcast<ShowMemoryInfoQuery>(parsed_query.query)) {
      prepared_query = PrepareShowMemoryInfoQuery(std::move(parsed_query), interpreter_context_);
    } else if (utils::Downcast<EdgeImportModeQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw EdgeImportModeModificationInMulticommandTxException();
      }
      prepared_query = PrepareEdgeImportModeQuery(std::move(parsed_query), current_db_);
    } else if (utils::Downcast<DropGraphQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw DropGraphInMulticommandTxException();
      }
      prepared_query = PrepareDropGraphQuery(std::move(parsed_query), current_db_);
    } else if (utils::Downcast<CreateEnumQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw EnumModificationInMulticommandTxException();
      }
      prepared_query = PrepareCreateEnumQuery(std::move(parsed_query), current_db_);
    } else if (utils::Downcast<ShowEnumsQuery>(parsed_query.query)) {
      prepared_query = PrepareShowEnumsQuery(std::move(parsed_query), current_db_);
    } else if (utils::Downcast<AlterEnumAddValueQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw EnumModificationInMulticommandTxException();
      }
      prepared_query = PrepareEnumAlterAddQuery(std::move(parsed_query), current_db_);
    } else if (utils::Downcast<AlterEnumUpdateValueQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw EnumModificationInMulticommandTxException();
      }
      prepared_query = PrepareEnumAlterUpdateQuery(std::move(parsed_query), current_db_);
    } else if (utils::Downcast<AlterEnumRemoveValueQuery>(parsed_query.query)) {
      throw utils::NotYetImplemented("Alter enum remove value");
    } else if (utils::Downcast<DropEnumQuery>(parsed_query.query)) {
      throw utils::NotYetImplemented("Drop enum");
    } else if (utils::Downcast<ShowSchemaInfoQuery>(parsed_query.query)) {
      if (in_explicit_transaction_) {
        throw ShowSchemaInfoInMulticommandTxException();
      }
      prepared_query = PrepareShowSchemaInfoQuery(parsed_query,
                                                  current_db_
#ifdef MG_ENTERPRISE
                                                  ,
                                                  interpreter_context_,
                                                  user_or_role_
#endif
      );
    } else if (utils::Downcast<SessionTraceQuery>(parsed_query.query)) {
      prepared_query = PrepareSessionTraceQuery(std::move(parsed_query), current_db_, this);
    } else if (utils::Downcast<SessionSettingQuery>(parsed_query.query)) {
      prepared_query = PrepareSessionSettingQuery(std::move(parsed_query), this);
    } else if (utils::Downcast<UserProfileQuery>(parsed_query.query)) {
      prepared_query = PrepareUserProfileQuery(std::move(parsed_query), interpreter_context_, this);
    } else if (utils::Downcast<TenantProfileQuery>(parsed_query.query)) {
      prepared_query = PrepareTenantProfileQuery(std::move(parsed_query), interpreter_context_, this);
    } else if (utils::Downcast<DescriptionQuery>(parsed_query.query)) {
      prepared_query = PrepareDescriptionQuery(std::move(parsed_query), current_db_);
    } else {
      LOG_FATAL("Should not get here -- unknown query type!");
    }

    auto planning_time = planning_timer.Elapsed().count();
    query_execution->summary["planning_time"] = planning_time;
    query_execution->prepared_query.emplace(std::move(prepared_query));
    memgraph::logging::EmitSessionTraceEvent("Query planning ended.");
    memgraph::logging::EmitSessionTraceEvent("Query planning time: {}", planning_time);

    const auto rw_type = query_execution->prepared_query->rw_type;
    query_execution->summary["type"] = plan::ReadWriteTypeChecker::TypeToString(rw_type);

    // db_acc_ may be absent for queries that don't require a database (e.g. auth queries); fall back to global counter.
    auto *const qtype_h = current_db_.db_acc_ ? (*current_db_.db_acc_)->metric_handles() : nullptr;
    switch (rw_type) {
      case plan::ReadWriteTypeChecker::RWType::R:
        if (qtype_h)
          qtype_h->read_query.Increment();
        else
          metrics::Metrics().global.read_query->Increment();
        break;
      case plan::ReadWriteTypeChecker::RWType::W:
        if (qtype_h)
          qtype_h->write_query.Increment();
        else
          metrics::Metrics().global.write_query->Increment();
        break;
      case plan::ReadWriteTypeChecker::RWType::RW:
        if (qtype_h)
          qtype_h->read_write_query.Increment();
        else
          metrics::Metrics().global.read_write_query->Increment();
        break;
      default:
        break;
    }

    bool const write_query = IsQueryWrite(rw_type);
    if (write_query) {
      // TODO: This is a catch all for operations that should not be allowed to run via user query on REPLICA
      //       prefer more explicit EnsureMainInstance(interpreter_context, "XYZ operations");
      if (interpreter_context_->repl_state->ReadLock()->IsReplica()) {
        query_execution = nullptr;
        throw WriteQueryOnReplicaException();
      }
#ifdef MG_ENTERPRISE
      if (!interpreter_context_->repl_state->ReadLock()->IsMainWriteable()) {
        query_execution = nullptr;
        throw WriteQueryOnMainException();
      }
#endif
    }
#ifdef MG_ENTERPRISE
    if (on_unlicensed_tenant && IsQueryWrite(rw_type)) {
      throw WriteQueryOnUnlicensedTenantException(current_db_.db_acc_->get()->name());
    }
#endif

    // Set the target db to the current db (some queries have different target from the current db)
    if (!query_execution->prepared_query->db) {
      if (current_db_.db_acc_) {
        query_execution->prepared_query->db = current_db_.db_acc_->get()->name();
      } else {
        query_execution->prepared_query->db = "";
      }
    }
    query_execution->summary["db"] = *query_execution->prepared_query->db;

    // prepare is done, move system txn guard to be owned by interpreter
    system_transaction_ = std::move(system_transaction);
    query_execution->server_seconds = query_seconds();
    return {.headers = query_execution->prepared_query->header,
            .privileges = query_execution->prepared_query->privileges,
            .qid = qid,
            .db = query_execution->prepared_query->db};
  } catch (const utils::BasicException &e) {
    memgraph::logging::EmitSessionTraceEvent("Failed query: {}", e.what());
    // query_execution holds the query string copy that survives Prepare* moving it out.
    const std::string_view failed_query_text = (query_execution_ptr && *query_execution_ptr)
                                                   ? std::string_view{(*query_execution_ptr)->query_string}
                                                   : std::string_view{};
    MaybeEmitFailedQueryLog(failed_query_text, e.what());
    // Trigger first failed query
    metrics::FirstFailedQuery();
    // db_acc_ may be absent if the query fails before USE DATABASE; fall back to global counter.
    if (auto *h = current_db_.db_acc_ ? (*current_db_.db_acc_)->metric_handles() : nullptr)
      h->failed_prepare.Increment();
    else
      metrics::Metrics().global.failed_prepare->Increment();
    ObserveQueryDuration(query_seconds(),
                         CountAbortedQuery(e) ? metrics::QueryOutcome::ABORTED : metrics::QueryOutcome::FAILURE);
    AbortCommand(query_execution_ptr);
    throw;
  }
}

#ifdef MG_ENTERPRISE
namespace {
std::string MissingBranchPrivileges(const QueryUserOrRole &user_or_role,
                                    std::vector<AuthQuery::Privilege> const &privileges,
                                    std::optional<std::string> const &db) {
  std::string missing;
  for (const auto [privilege, name] : {std::pair{AuthQuery::Privilege::BRANCH_USE, std::string_view{"BRANCH_USE"}},
                                       std::pair{AuthQuery::Privilege::BRANCH_EDIT, std::string_view{"BRANCH_EDIT"}}}) {
    if (!std::ranges::contains(privileges, privilege)) continue;
    if (user_or_role.IsAuthorized({privilege}, db, &query::session_long_policy)) continue;
    if (!missing.empty()) missing += ", ";
    missing += name;
  }
  return missing;
}
}  // namespace
#endif

void Interpreter::CheckAuthorized(std::vector<AuthQuery::Privilege> const &privileges, std::optional<std::string> db) {
  if (user_or_role_ && !user_or_role_->IsAuthorized(privileges, db, &query::session_long_policy)) {
    Abort();
#ifdef MG_ENTERPRISE
    if (const auto missing = MissingBranchPrivileges(*user_or_role_, privileges, db); !missing.empty()) {
      ThrowMissingBranchPrivileges(missing, db);
    }
#endif
    if (!db) {
      throw QueryException(
          "You are not authorized to execute this query! Please contact your database administrator. This issue "
          "comes "
          "from the user having not enough role-based access privileges to execute this query. If you want this "
          "issue "
          "to be resolved, ask your database administrator to grant you a specific privilege for query execution.");
    }
    throw QueryException(
        "You are not authorized to execute this query on database \"{}\"! Please contact your database "
        "administrator. This issue comes from the user having not enough role-based access privileges to execute "
        "this "
        "query. If you want this issue to be resolved, ask your database administrator to grant you a specific "
        "privilege for query execution.",
        db.value());
  }
}

void Interpreter::SetupDatabaseTransaction(bool couldCommit, storage::StorageAccessType acc_type) {
  current_db_.SetupDatabaseTransaction(GetIsolationLevelOverride(), couldCommit, acc_type);
}

void Interpreter::SetupInterpreterTransaction(const QueryExtras &extras) {
  auto tx_id = interpreter_context_->id_handler.next();
  current_transaction_ = tx_id;
  transaction_start_time_ = std::chrono::system_clock::now();
  transaction_start_steady_ = std::chrono::steady_clock::now();
  // Release publishes the start-time writes above to verifier-holding readers.
  transaction_status_.store(TransactionStatus::ACTIVE, std::memory_order_release);
  session_log_ctx_.SetTxId(tx_id);
  metadata_ = GenOptional(extras.metadata_pv);
}

void Interpreter::FinishAutocommitNothing() {
  // Returning NOTHING skips the Commit()/Abort() that would dispose of the tracking, so do it here.
  //
  // Every transition is a compare-exchange from an observed state, never a store: ShowTransactions takes
  // ownership by CAS-ing to VERIFYING and reads the fields cleared below while it holds it, and a store
  // would drop that ownership underneath it. TERMINATED is retried rather than waited on, the result
  // having already been produced. An auth commit with nothing to replicate arrives still holding
  // STARTED_COMMITTING, and is retired from there, as `clean_status` does.
  auto expected = TransactionStatus::ACTIVE;
  while (!transaction_status_.compare_exchange_weak(expected, TransactionStatus::IDLE)) {
    if (expected == TransactionStatus::TERMINATED || expected == TransactionStatus::IDLE ||
        expected == TransactionStatus::STARTED_COMMITTING) {
      // compare_exchange_weak has already loaded the observed state into `expected`; retry from it.
      continue;
    }
    expected = TransactionStatus::ACTIVE;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  // Status is now IDLE, so no concurrent ShowTransactions reader holds these fields.
  current_transaction_.reset();
  metadata_ = std::nullopt;
  session_log_ctx_.ClearTxId();
}

std::vector<TypedValue> Interpreter::GetQueries() {
  auto typed_queries = std::vector<TypedValue>();
  transaction_queries_.WithLock([&typed_queries](const auto &transaction_queries) {
    std::ranges::for_each(transaction_queries,
                          [&typed_queries](const auto &query) { typed_queries.emplace_back(query); });
  });
  return typed_queries;
}

void Interpreter::Abort() {
#ifdef MG_ENTERPRISE
  // Note: if the storage layer already aborted the transaction internally (e.g. PeriodicCommit
  // constraint violation), CleanupDBTransaction(false) will have been called first, nulling the
  // accessor. In that case the memory tracking decrement is skipped here.
  if (user_resource_ && current_db_.db_transactional_accessor_) {
    const auto leftover = current_db_.db_transactional_accessor_->GetTransactionMemoryTracker().Amount();
    user_resource_->DecrementTransactionsMemory(leftover);
  }
#endif

  memgraph::logging::EmitSessionTraceEvent("Query abort started.");
  utils::OnScopeExit const abort_end([this]() {
    memgraph::logging::EmitSessionTraceEvent("Query abort ended.");
    this->session_log_ctx_.ClearTxId();
  });

  // System tx
  // TODO Implement system transaction scope and the ability to abort
  system_transaction_.reset();

  // Auth tx: nothing it wrote is durable, so dropping the overlay is the rollback.
  auth_transaction_.reset();

  // Data tx
  // CAS ACTIVE → STARTED_ROLLBACK. Also accept TERMINATED and IDLE (already dead/cleaned up).
  // Use CAS (not unconditional store) for TERMINATED/IDLE to avoid racing with ShowTransactions
  // which may have CAS'd the status to VERIFYING.
  auto expected = TransactionStatus::ACTIVE;
  while (!transaction_status_.compare_exchange_weak(expected, TransactionStatus::STARTED_ROLLBACK)) {
    if (expected == TransactionStatus::TERMINATED || expected == TransactionStatus::IDLE) {
      // Retry CAS from the current expected value (compare_exchange_weak already updated expected)
      continue;
    }
    // VERIFYING or other transient states - wait for ShowTransactions/TerminateTransactions to restore
    expected = TransactionStatus::ACTIVE;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  // Cleanup: transition to IDLE, then clear fields.
  // Spin-wait if ShowTransactions has CAS'd us to VERIFYING - it will restore STARTED_ROLLBACK
  // when done reading, allowing us to proceed.
  const utils::OnScopeExit clean_status([this]() {
    auto expected = TransactionStatus::STARTED_ROLLBACK;
    while (!transaction_status_.compare_exchange_weak(expected, TransactionStatus::IDLE)) {
      if (expected == TransactionStatus::VERIFYING) {
        expected = TransactionStatus::STARTED_ROLLBACK;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      // Unexpected state - force IDLE to avoid deadlock
      transaction_status_.store(TransactionStatus::IDLE, std::memory_order_release);
      break;
    }
    // Status is now IDLE - no concurrent ShowTransactions reader will access our fields
    current_transaction_.reset();
    metadata_ = std::nullopt;
  });

  expect_rollback_ = false;
  in_explicit_transaction_ = false;
  tx_mode_.reset();
  current_timeout_deadline_.reset();

  // Route Abort-path deallocations/cleanup to this DB's arena.
  // Guard against null db_acc_ (accessor already cleaned up by storage layer on internal abort).
  std::optional<memory::DbArenaScope> db_arena_scope;
  if (current_db_.db_acc_) {
    db_arena_scope.emplace(current_db_.db_acc_->get());
  }

  // Plans hold cursors that read the transaction and can run module code as they go away, so they
  // have to be released while the accessor they were built against is still there.
  for (auto &qe : query_executions_) {
    if (qe) qe->CleanRuntimeData();
  }
  current_db_.CleanupDBTransaction(true);
  frame_change_collector_.reset();
}

void Interpreter::ResetForConnectionReuse() {
  // One-shot `SET NEXT TRANSACTION ISOLATION LEVEL`: its target transaction never starts after
  // LogOff, so drop it or it leaks into the next pooled session's first transaction.
  next_transaction_isolation_level.reset();

  // `SET SESSION ISOLATION LEVEL` falls back to the storage/config default.
  interpreter_isolation_level.reset();

  // `SET SESSION TRACE`/`SETTING` mutate the log-context overlay in-band (invisible to Configure()).
  session_log_ctx_.ResetForConnectionReuse();
}

std::optional<Interpreter::TxVerifier> Interpreter::TryAcquireForVerification() {
  constexpr std::array valid_statuses = {
      TransactionStatus::ACTIVE, TransactionStatus::STARTED_COMMITTING, TransactionStatus::STARTED_ROLLBACK};
  TransactionStatus status = transaction_status_.load(std::memory_order_acquire);
  if (std::ranges::find(valid_statuses, status) == valid_statuses.end()) {
    // Transaction is not in a state we can verify
    return std::nullopt;
  }
  // CAS to VERIFYING to own the transaction; in-place construction of the
  // optional avoids any copy/move of the RAII guard, which would prematurely
  // run the destructor's CAS and collapse the verification window.
  if (transaction_status_.compare_exchange_strong(
          status, TransactionStatus::VERIFYING, std::memory_order_acq_rel, std::memory_order_acquire)) {
    return std::optional<TxVerifier>(std::in_place, status, transaction_status_);
  }
  // CAS failed, return to avoid busy loops
  return std::nullopt;
}

namespace {

auto make_commit_arg(bool is_main, dbms::DatabaseAccess const &db_acc) {
  if (is_main) {
    auto protector = dbms::DatabaseProtector{db_acc};
    return storage::CommitArgs::make_main(protector.clone());
  }
  return storage::CommitArgs::make_replica_read();
}

// The user transaction is committed but not yet finalized, which keeps what it deleted readable. Each trigger
// runs in a transaction of its own on the user transaction's hold of the storage lock, borrowed rather than
// taken again: a second hold from this thread would wait behind any pending UNIQUE, which waits for the first.
// `stopping` is what the run stops on: the query's own status, deadline and shutdown for a batch of a periodic
// commit, or the database's after-commit status for a run on the trigger pool. Returns why the run stopped short,
// for the caller to fail with: it cannot throw that itself, since it runs where a throw is forbidden. A run that
// finished every trigger did not stop short, however late it finished.
AbortReason RunTriggersAfterCommit(dbms::DatabaseAccess db_acc, InterpreterContext *interpreter_context,
                                   TriggerContext original_trigger_context,
                                   std::shared_ptr<QueryUserOrRole> triggering_user,
                                   storage::Storage::Accessor &user_transaction, StoppingContext const &stopping) {
  // Whoever holds it never waits on the storage lock, since each trigger borrows the user transaction's hold, so
  // waiting for it cannot close a cycle with a pending UNIQUE. Waiting can take as long as another run, so it
  // gives up once this run is asked to stop.
  constexpr auto kStopCheckInterval = std::chrono::milliseconds{10};
  std::unique_lock one_run_at_a_time{db_acc->after_commit_triggers_mutex(), std::defer_lock};
  while (!one_run_at_a_time.try_lock_for(kStopCheckInterval)) {
    if (auto const reason = stopping.MustAbort(); reason != AbortReason::NO_ABORT) {
      spdlog::warn("AFTER COMMIT triggers on database '{}' were stopped while waiting for another run", db_acc->name());
      return reason;
    }
  }
  running_after_commit_triggers = true;
  utils::OnScopeExit const leave_trigger_run{[] { running_after_commit_triggers = false; }};
  // Run the triggers
  for (const auto &trigger : db_acc->trigger_store()->AfterCommitTriggers().access()) {
    if (!original_trigger_context.ShouldEventTrigger(trigger.EventType())) continue;
    if (auto const reason = stopping.MustAbort(); reason != AbortReason::NO_ABORT) {
      spdlog::warn(
          "AFTER COMMIT triggers on database '{}' were stopped before trigger '{}'", db_acc->name(), trigger.Name());
      return reason;
    }
    QueryAllocator execution_memory{db_acc->DbQueryMemoryTracker()};

    // create a new transaction for each trigger
    auto tx_acc = user_transaction.BorrowHold();
    DbAccessor db_accessor{tx_acc.get()};
    // Runs a plan that revisits vertices, on a transaction only this thread reads.
    db_accessor.EnableDeltaChainCache();

    // On-disk storage removes all Vertex/Edge Accessors because previous trigger tx finished.
    // So we need to adapt TriggerContext based on user transaction which is still alive.
    auto trigger_context = original_trigger_context;
    trigger_context.AdaptForAccessor(&db_accessor);
    try {
      auto is_main = interpreter_context->repl_state->ReadLock()->IsMain();
      trigger.Execute(&db_accessor,
                      db_acc,
                      execution_memory.resource(),
                      flags::run_time::GetExecutionTimeout(),
                      &interpreter_context->is_shutting_down,
                      stopping.transaction_status,
                      trigger_context,
                      is_main,
                      triggering_user,
                      interpreter_context->auth_checker);
    } catch (const utils::BasicException &exception) {
      {
        // A refusal partway through undoing the deltas would leave them half undone, to be aborted again. The
        // failure is often the memory limit, which logging it must not hit again either.
        utils::MemoryTracker::OutOfMemoryExceptionBlocker const oom_blocker;
        spdlog::warn("Trigger '{}' failed with exception:\n{}", trigger.Name(), exception.what());
        db_accessor.Abort();
      }
      // Cut short because the run was asked to stop, rather than by the trigger's own timeout or error.
      if (dynamic_cast<HintedAbortError const *>(&exception) != nullptr) {
        if (auto const reason = stopping.MustAbort(); reason != AbortReason::NO_ABORT) return reason;
      }
      continue;
    }

    auto maybe_commit_error = std::invoke([&]() {
      auto locked_repl_state = interpreter_context->repl_state->ReadLock();
      const bool is_main = locked_repl_state->IsMain();
      return db_accessor.Commit(make_commit_arg(is_main, db_acc));
    });

    if (!maybe_commit_error) {
      const auto &error = maybe_commit_error.error();

      std::visit(
          [&trigger, &db_accessor]<typename T>(T &&arg) {
            using ErrorType = std::remove_cvref_t<T>;
            if constexpr (std::is_same_v<ErrorType, storage::ReplicationError>) {
              spdlog::warn("Trigger '{}' replication: {}", trigger.Name(), storage::FormatReplicationError(arg));
            } else if constexpr (std::is_same_v<ErrorType, storage::ConstraintViolation>) {
              const auto &constraint_violation = arg;
              switch (constraint_violation.type) {
                case storage::ConstraintViolation::Type::EXISTENCE: {
                  const auto &label_name = db_accessor.LabelToName(constraint_violation.label);
                  MG_ASSERT(constraint_violation.properties.size() == 1U);
                  const auto &property_name = db_accessor.PropertyToName(*constraint_violation.properties.begin());
                  spdlog::warn("Trigger '{}' failed to commit due to existence constraint violation on: {}({}) ",
                               trigger.Name(),
                               label_name,
                               property_name);
                  break;
                }
                case storage::ConstraintViolation::Type::UNIQUE: {
                  const auto &label_name = db_accessor.LabelToName(constraint_violation.label);
                  std::stringstream property_names_stream;
                  utils::PrintIterable(
                      property_names_stream,
                      constraint_violation.properties,
                      ", ",
                      [&](auto &stream, const auto &prop) { stream << db_accessor.PropertyToName(prop); });
                  spdlog::warn("Trigger '{}' failed to commit due to unique constraint violation on :{}({})",
                               trigger.Name(),
                               label_name,
                               property_names_stream.str());
                  break;
                }
                case storage::ConstraintViolation::Type::TYPE: {
                  MG_ASSERT(constraint_violation.properties.size() == 1U);
                  const auto &property_name = db_accessor.PropertyToName(*constraint_violation.properties.begin());
                  const auto &label_name = db_accessor.LabelToName(constraint_violation.label);
                  spdlog::warn("Trigger '{}' failed to commit due to type constraint violation on: {}({}) IS TYPED {}",
                               trigger.Name(),
                               label_name,
                               property_name,
                               storage::TypeConstraintKindToString(*constraint_violation.constraint_kind));

                  break;
                }
                default:
                  LOG_FATAL("Unknown ConstraintViolation type");
                  ;
              }
            } else if constexpr (std::is_same_v<ErrorType, storage::SerializationError>) {
              throw QueryException(MessageWithDocsLink(
                  "Unable to commit due to serialization error. Try retrying this transaction when the conflicting "
                  "transaction is finished."));
            } else if constexpr (std::is_same_v<ErrorType, storage::PersistenceError>) {
              throw QueryException("Unable to commit due to persistance error.");
            } else if constexpr (std::is_same_v<ErrorType, storage::ReplicaShouldNotWriteError>) {
              throw QueryException("Queries on replica shouldn't write.");
            } else {
              static_assert(kAlwaysFalse<T>, "Missing type from variant visitor");
            }
          },
          error);
    }
  }
  return AbortReason::NO_ABORT;
}
}  // namespace

// An auth transaction buffered its writes and its replication actions instead of applying them per statement.
// Flush it here, under a system transaction created only now, so the system mutex covers the flush rather than
// the whole time the user held the transaction open.
void Interpreter::CommitAuthTransaction() {
  // Covers every exit of this function, a throw included. On a throw it also drops `system_transaction_`, which
  // would otherwise hold the system mutex until the session next aborts, refusing every other session's
  // system queries meanwhile.
  //
  // On the way out normally, the claim is never given back here. Letting go would put the status back to
  // ACTIVE before the transaction is retired, and a terminate landing in between would report a kill for a
  // transaction that has already committed, which is the false kill the claim exists to prevent. What retires
  // the transaction after this returns, `clean_status` or `FinishAutocommitNothing` in `Commit()`, starts from
  // STARTED_COMMITTING instead.
  //
  // The status half is a no-op until the claim below lands, since only STARTED_COMMITTING is ours to give
  // back.
  utils::OnScopeExit const clear_auth_tx([this, entry_exceptions = std::uncaught_exceptions()]() {
    auth_transaction_.reset();
    // Deferring to whatever retires the transaction is only safe when the commit reaches it. An exception
    // leaving this block skips both, and the claim would be stranded: nothing else gives it back,
    // `TERMINATE TRANSACTIONS` cannot mark a status that is not ACTIVE, and `TERMINATE SESSIONS`
    // (`InterpreterContext::TerminateSessions`) leaves STARTED_COMMITTING to the committing thread that has
    // already gone. Unwinding therefore always releases here, to ACTIVE: a failed commit leaves the transaction
    // open until ROLLBACK, as a failed statement does, so it stays listed and terminable. Abort() accepts it.
    // The COMMIT handler marks that only for a BasicException, and the auth transaction is already gone, so
    // a second COMMIT after any other exception would report success for nothing.
    if (std::uncaught_exceptions() == entry_exceptions) return;
    expect_rollback_ = true;
    system_transaction_.reset();
    auto expected = TransactionStatus::STARTED_COMMITTING;
    while (!transaction_status_.compare_exchange_weak(expected, TransactionStatus::ACTIVE)) {
      if (expected == TransactionStatus::VERIFYING) {
        // A verifier holds the status and restores STARTED_COMMITTING when it is done reading.
        expected = TransactionStatus::STARTED_COMMITTING;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      // A weak compare-exchange can fail spuriously, leaving `expected` at the value it hoped for.
      if (expected == TransactionStatus::STARTED_COMMITTING) continue;
      // Never claimed: the claim below threw before it landed. Nothing to give back.
      break;
    }
  });

  // Termination is cooperative: TERMINATE TRANSACTIONS only marks the status, and refusing to go ahead is the
  // committer's job. The data path in `Commit()` does this; an auth transaction released its accessor and never gets
  // there, so it has to refuse for itself, before the flush makes anything durable.
  //
  // Claiming the status, rather than only reading it, is what makes the refusal binding: a terminate
  // arriving after this point fails its ACTIVE -> VERIFYING compare-exchange and reports that it killed
  // nothing, instead of reporting a kill for a transaction that goes on to commit. VERIFYING means a
  // terminator is mid-decision, so wait for the answer rather than reading past it: it resolves to
  // TERMINATED or back to ACTIVE within one call.
  auto claimed = TransactionStatus::ACTIVE;
  while (!transaction_status_.compare_exchange_weak(claimed, TransactionStatus::STARTED_COMMITTING)) {
    if (claimed == TransactionStatus::TERMINATED) {
      throw RetryBasicException(
          "Aborting transaction commit because the transaction was requested to stop from other session. ");
    }
    MG_ASSERT(claimed == TransactionStatus::ACTIVE || claimed == TransactionStatus::VERIFYING,
              "An auth commit found its transaction in an unexpected state.");
    claimed = TransactionStatus::ACTIVE;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  // A coordinator commits role changes through Raft and has no replication state for a system transaction to
  // reach into, so it must not take one. Mirrors the suppression in Prepare. A coordinator has no database, so
  // it cannot BEGIN and reach here; this guards against that changing.
  bool const on_coordinator =
#ifdef MG_ENTERPRISE
      interpreter_context_->coordinator_state_ && interpreter_context_->coordinator_state_->IsCoordinator();
#else
      false;
#endif
  // Only a transaction with something to replicate needs the system transaction, and taking one blocks every
  // other system query for as long as it is held. A read-only auth transaction would otherwise be refused
  // outright while another session held one, for a commit that publishes nothing.
  //
  // The list is also empty for every auth transaction in a community build, because the actions that would
  // populate it are compiled out there along with the rest of the enterprise auth surface. That is correct
  // rather than incidental: a community build has no auth delta to send.
  // Failing here costs the user the whole transaction, not one statement: the throw leaves through
  // AbortCommand, which sets `expect_rollback_`, and the buffered work goes with it. It is therefore reported
  // as a serialization error, which a driver retries by running the transaction again, rather than as the
  // concurrent-system-query error a single statement gets. `kSystemTxTryMS` is a fixed 100ms shared with the
  // single-statement path above, and is usually shorter than the lock is held, because the holder keeps it
  // across replication. A longer wait would need to stay interruptible, and to apply at both call sites.
#ifdef MG_ENTERPRISE
  bool const names_databases = !auth_transaction_->named_databases().empty();
#else
  bool const names_databases = false;
#endif
  if (!system_transaction_ && !on_coordinator && (!auth_transaction_->pending_actions().empty() || names_databases)) {
    system_transaction_ =
        interpreter_context_->system_->TryCreateTransaction(std::chrono::milliseconds(kSystemTxTryMS));
    if (!system_transaction_) throw TransactionSerializationException();
  }
#ifdef MG_ENTERPRISE
  // DROP DATABASE needs the system transaction held here, so a database that exists now still exists when the
  // overlay flushes.
  try {
    for (auto const &db : auth_transaction_->named_databases()) interpreter_context_->dbms_handler->Get(db);
  } catch (dbms::UnknownDatabaseException const &e) {
    throw QueryRuntimeException(e.what());
  }
#endif
  // The role is checked only when a statement is prepared, and an auth transaction holds no accessor for a
  // demotion to wait on, so it is checked again here. The lock is taken after the system transaction, in the
  // order SET REPLICATION ROLE takes them. A demotion takes it with TryLock, so it fails rather than waits
  // while the check runs. The lock is released before the system transaction commits, which needs the write
  // lock, so a demotion can still land between the two; the change is then durable here and not replicated,
  // as it is for an autocommit system query.
  std::optional<decltype(interpreter_context_->repl_state->ReadLock())> locked_repl_state;
  if (!on_coordinator && auth_transaction_->HasWrites()) {
    locked_repl_state.emplace(interpreter_context_->repl_state->ReadLock());
  }
  bool const demoted = locked_repl_state && !(*locked_repl_state)->IsMain();
  bool const committed =
      !demoted && interpreter_context_->auth->CommitTransaction(*auth_transaction_, system_transaction_ptr());
  locked_repl_state.reset();
  if (!committed) {
    if (demoted) throw QueryException("Cannot commit because instance is not main anymore.");
    throw TransactionSerializationException();
  }
}

void Interpreter::Commit() {
#ifdef MG_ENTERPRISE
  if (user_resource_ && current_db_.db_transactional_accessor_) {
    const auto leftover = current_db_.db_transactional_accessor_->GetTransactionMemoryTracker().Amount();
    user_resource_->DecrementTransactionsMemory(leftover);
  }
#endif

  commit_notification_.reset();

  memgraph::logging::EmitSessionTraceEvent("Query commit started.");
  utils::OnScopeExit const commit_end([this]() {
    memgraph::logging::EmitSessionTraceEvent("Query commit ended.");
    this->session_log_ctx_.ClearTxId();
  });

  // It's possible that some queries did not finish because the user did
  // not pull all of the results from the query.
  // For now, we will not check if there are some unfinished queries.
  // We should document clearly that all results should be pulled to complete
  // a query.
  if (!current_db_.db_transactional_accessor_ || !current_db_.db_acc_) {
    if (auth_transaction_) CommitAuthTransaction();

    // No database nor db transaction; check for system transaction
    if (!system_transaction_) {
      // Nothing to commit (e.g. USE DATABASE), but the status must still leave ACTIVE or the idle session
      // looks mid-transaction to foreign readers such as the deferred-drop drain hook.
      FinishAutocommitNothing();
      return;
    }

    // TODO Distinguish between data and system transaction state
    // Think about updating the status to a struct with bitfield
    // Clean transaction status on exit
    utils::OnScopeExit clean_status([this]() {
      system_transaction_.reset();
      // System transactions are not terminable
      // Durability has happened at time of PULL
      // Commit is doing replication and timestamp update
      // The DBMS does not support MVCC, so doing durability here doesn't change the overall logic; we cannot abort!
      // What we are trying to do is set the transaction back to IDLE
      // We cannot simply put it to IDLE, since the status is used as a synchronization method and we have to follow
      // its logic. There are 2 states when we could update to IDLE (ACTIVE and TERMINATED).
      // ShowTransactions may also CAS us to VERIFYING - the CAS loop naturally spin-waits on that.
      //
      // An auth commit arrives still holding STARTED_COMMITTING: it keeps the claim across the replication
      // below, so a terminate arriving during it reports that it killed nothing rather than reporting a kill
      // for a transaction that goes on to finish. A system query outside a transaction arrives at ACTIVE.
      // Retire either.
      auto expected = TransactionStatus::ACTIVE;
      while (!transaction_status_.compare_exchange_weak(expected, TransactionStatus::IDLE)) {
        if (expected == TransactionStatus::TERMINATED || expected == TransactionStatus::STARTED_COMMITTING) {
          continue;  // retry from what was observed; compare_exchange_weak already loaded it
        }
        expected = TransactionStatus::ACTIVE;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      // Status is now IDLE - safe to clear fields
      current_transaction_.reset();
    });

    auto const main_commit = [&](replication::RoleMainData &mainData) {
    // With valid enterprise license: replicate all. Without license: only parameter-only transactions replicate.
#ifdef MG_ENTERPRISE
      if (license::global_license_checker.IsEnterpriseValidFast() || system_transaction_->CanReplicateInCommunity()) {
        return system_transaction_->Commit(memgraph::system::DoReplication{mainData});
      }
      return system_transaction_->Commit(memgraph::system::DoNothing{});
#else
      return system_transaction_->Commit(memgraph::system::DoReplication{mainData});
#endif
    };

    auto const replica_commit = [&](replication::RoleReplicaData &) {
      return system_transaction_->Commit(memgraph::system::DoNothing{});
    };

    auto const commit_method = utils::Overloaded{main_commit, replica_commit};
    [[maybe_unused]] auto sync_result =
        std::visit(commit_method, interpreter_context_->repl_state->Lock()->ReplicationData());
    // TODO: something with sync_result
    return;
  }
  auto *db = current_db_.db_acc_->get();

  // Route Abort-path deallocations/cleanup to this DB's arena.
  // Guard against null db_acc_ (accessor already cleaned up by storage layer on internal abort).
  const memory::DbArenaScope db_arena_scope(db);

  /*
  At this point we must check that the transaction is alive to start committing. The only other possible state is
  verifying and in that case we must check if the transaction was terminated and if yes abort committing. Exception
  should suffice.
  */
  auto expected = TransactionStatus::ACTIVE;
  while (!transaction_status_.compare_exchange_weak(expected, TransactionStatus::STARTED_COMMITTING)) {
    if (expected == TransactionStatus::TERMINATED) {
      throw RetryBasicException(
          "Aborting transaction commit because the transaction was requested to stop from other session. ");
    }
    expected = TransactionStatus::ACTIVE;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  // Clean transaction status on exit.
  // Spin-wait if ShowTransactions has CAS'd us to VERIFYING - it will restore STARTED_COMMITTING
  // when done reading, allowing us to proceed.
  const utils::OnScopeExit clean_status([this]() {
    auto expected = TransactionStatus::STARTED_COMMITTING;
    while (!transaction_status_.compare_exchange_weak(expected, TransactionStatus::IDLE)) {
      if (expected == TransactionStatus::VERIFYING) {
        expected = TransactionStatus::STARTED_COMMITTING;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      // Unexpected state - force IDLE to avoid deadlock
      transaction_status_.store(TransactionStatus::IDLE, std::memory_order_release);
      break;
    }
    // Status is now IDLE - no concurrent ShowTransactions reader will access our fields
    current_transaction_.reset();
  });

  auto *metric_handles = (*current_db_.db_acc_)->metric_handles();
  utils::OnScopeExit const update_metrics([metric_handles]() { metric_handles->committed_transactions.Increment(); });

  std::optional<TriggerContext> trigger_context = std::nullopt;
  if (current_db_.trigger_context_collector_) {
    trigger_context.emplace(std::move(*current_db_.trigger_context_collector_).TransformToTriggerContext());
    current_db_.trigger_context_collector_.reset();
  }

  if (frame_change_collector_) {
    frame_change_collector_.reset();
  }

  if (trigger_context) {
    RunTriggersBeforeCommit(current_db_, interpreter_context_, &transaction_status_, user_or_role_, *trigger_context);
    SPDLOG_DEBUG("Finished executing before commit triggers");
  }

  const auto reset_necessary_members = [this]() {
    for (auto &qe : query_executions_) {
      if (qe) qe->CleanRuntimeData();
    }
    current_db_.CleanupDBTransaction(false);
  };
  utils::OnScopeExit const reset_members(reset_necessary_members);

  auto locked_repl_state = std::optional{interpreter_context_->repl_state->ReadLock()};
  bool const is_main = (*locked_repl_state)->IsMain();
  auto *curr_txn = current_db_.db_transactional_accessor_->GetTransaction();
  // if I was main with write txn which became replica, abort.
  if (!is_main && !curr_txn->deltas.empty()) {
    throw QueryException("Cannot commit because instance is not main anymore.");
  }
  auto maybe_commit_error =
      current_db_.db_transactional_accessor_->PrepareForCommitPhase(make_commit_arg(is_main, *current_db_.db_acc_));
  // Proactively unlock repl_state
  locked_repl_state.reset();

  std::optional<std::string> replication_error_msg;
  bool replication_error_committed = false;
  if (!maybe_commit_error) {
    const auto &error = maybe_commit_error.error();

    std::visit(
        [&execution_db_accessor = current_db_.execution_db_accessor_,
         &replication_error_msg,
         &replication_error_committed]<typename T>(const T &arg) {
          using ErrorType = std::remove_cvref_t<T>;
          if constexpr (std::is_same_v<ErrorType, storage::ReplicationError>) {
            replication_error_msg = storage::FormatReplicationError(arg);
            replication_error_committed = arg.transaction_committed;
          } else if constexpr (std::is_same_v<ErrorType, storage::ConstraintViolation>) {
            const auto &constraint_violation = arg;
            auto &label_name = execution_db_accessor->LabelToName(constraint_violation.label);
            switch (constraint_violation.type) {
              case storage::ConstraintViolation::Type::EXISTENCE: {
                MG_ASSERT(constraint_violation.properties.size() == 1U);
                auto &property_name = execution_db_accessor->PropertyToName(*constraint_violation.properties.begin());
                throw QueryException(
                    "Unable to commit due to existence constraint violation on :{}({})", label_name, property_name);
              }
              case storage::ConstraintViolation::Type::UNIQUE: {
                std::stringstream property_names_stream;
                utils::PrintIterable(property_names_stream,
                                     constraint_violation.properties,
                                     ", ",
                                     [&execution_db_accessor](auto &stream, const auto &prop) {
                                       stream << execution_db_accessor->PropertyToName(prop);
                                     });
                throw QueryException("Unable to commit due to unique constraint violation on :{}({})",
                                     label_name,
                                     property_names_stream.str());
              }
              case storage::ConstraintViolation::Type::TYPE: {
                // This should never get triggered since type constraints get checked immediately and not at
                // commit time
                MG_ASSERT(false, "Encountered type constraint violation while commiting which should never happen.");
              }
              default:
                LOG_FATAL("Unknown constraint violation type");
            }
          } else if constexpr (std::is_same_v<ErrorType, storage::SerializationError>) {
            throw QueryException("Unable to commit due to serialization error.");
          } else if constexpr (std::is_same_v<ErrorType, storage::PersistenceError>) {
            throw QueryException("Unable to commit due to persistence error.");
          } else if constexpr (std::is_same_v<ErrorType, storage::ReplicaShouldNotWriteError>) {
            throw QueryException("Queries on replica shouldn't write.");
          } else {
            static_assert(kAlwaysFalse<T>, "Missing type from variant visitor");
          }
        },
        error);
  }

  bool const txn_committed = maybe_commit_error.has_value() || replication_error_committed;

  // The ordered execution of after commit triggers is heavily depending on the exclusiveness of
  // db_accessor_->Commit(): only one of the transactions can be commiting at the same time, so when the commit is
  // finished, that transaction probably will schedule its after commit triggers, because the other transactions that
  // want to commit are still waiting for commiting or one of them just started commiting its changes. This means the
  // ordered execution of after commit triggers are not guaranteed.
  auto const after_commit_trigger_count = db->trigger_store()->AfterCommitTriggers().size();
  if (trigger_context && after_commit_trigger_count > 0) {
    // The ReplicationError arm above doesn't throw, so an aborted STRICT_SYNC transaction still reaches here;
    // the throw happens further down. Skip the trigger run so it doesn't fire for rolled-back effects.
    if (txn_committed) {
      db->AddTask([db_acc = *current_db_.db_acc_,
                   interpreter_context = interpreter_context_,
                   trigger_context = std::move(*trigger_context),
                   triggering_user =
                       user_or_role_ ? user_or_role_->clone() : nullptr /* deep copy (otherwise not thread safe) */,
                   user_transaction = std::move(current_db_.db_transactional_accessor_),
                   stopping = StoppingContext{.transaction_status = db->after_commit_trigger_status(),
                                              .is_shutting_down = &interpreter_context_->is_shutting_down}]() {
        // Nothing waits on a run on the pool for it to report that it stopped.
        std::ignore = RunTriggersAfterCommit(
            db_acc, interpreter_context, trigger_context, triggering_user, *user_transaction, stopping);
        user_transaction->FinalizeTransaction();
        SPDLOG_DEBUG("Finished executing after commit triggers");  // NOLINT(bugprone-lambda-function-name)
      });
    } else {
      spdlog::warn("Skipping {} AFTER COMMIT trigger(s) on database '{}' because the transaction was aborted: {}",
                   after_commit_trigger_count,
                   db->name(),
                   replication_error_msg.value_or("no replication error was recorded"));
    }
  }

  SPDLOG_DEBUG("Finished committing the transaction");

  if (replication_error_msg) {
    if (!replication_error_committed) {
      // The transaction was rolled back everywhere (a STRICT_SYNC cluster aborts the 2PC transaction), so the
      // write did not happen and the client must be told with an error.
      throw ReplicationException(*replication_error_msg);
    }
    // The transaction is committed on main and on every reachable replica; only some SYNC replicas are behind
    // and will be recovered automatically. The write succeeded, so report it as a warning instead of an error.
    commit_notification_.emplace(SeverityLevel::WARNING,
                                 NotificationCode::SYNC_REPLICATION_FAILURE,
                                 ReplicationFailureMessage(*replication_error_msg));
  }

  memgraph::logging::EmitSessionTraceEvent("Commit successfully finished!");
}

void Interpreter::AppendNotificationToSummary(const Notification &notification,
                                              std::map<std::string, TypedValue> &summary) {
  auto const it = summary.find("notifications");
  if (it == summary.end()) {
    summary.emplace("notifications", TypedValue{std::vector<TypedValue>{TypedValue{notification.ConvertToMap()}}});
    return;
  }
  it->second.ValueList().emplace_back(notification.ConvertToMap());
}

void Interpreter::AdvanceCommand() {
  if (!current_db_.db_transactional_accessor_) return;
  current_db_.db_transactional_accessor_->AdvanceCommand();
}

void Interpreter::AbortCommand(std::unique_ptr<QueryExecution> *query_execution) {
  if (query_execution) {
    query_execution->reset(nullptr);
  }
  if (in_explicit_transaction_) {
    expect_rollback_ = true;
  } else {
    Abort();
  }
}

std::optional<storage::IsolationLevel> Interpreter::GetIsolationLevelOverride() {
  if (next_transaction_isolation_level) {
    const auto isolation_level = *next_transaction_isolation_level;
    next_transaction_isolation_level.reset();
    return isolation_level;
  }

  return interpreter_isolation_level;
}

void Interpreter::SetNextTransactionIsolationLevel(const storage::IsolationLevel isolation_level) {
  next_transaction_isolation_level.emplace(isolation_level);
}

void Interpreter::SetSessionIsolationLevel(const storage::IsolationLevel isolation_level) {
  interpreter_isolation_level.emplace(isolation_level);
}

void Interpreter::RefreshLogUser() {
  session_log_ctx_.SetUser(user_or_role_ && user_or_role_->username() ? *user_or_role_->username()
                                                                      : session_info_.username);
}

#ifdef MG_ENTERPRISE
void Interpreter::SetUser(std::shared_ptr<QueryUserOrRole> user_or_role,
                          std::shared_ptr<utils::UserResources> user_resource) {
  // Take the session slot before mutating anything so a refused session-limit check leaves the interpreter untouched.
  if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    // Same pointer means same user (one shared_ptr per username): no count change.
    if (user_resource != user_resource_) {
      if (user_resource && !user_resource->IncrementSessions()) {
        throw auth::AuthException("User exceeded session limit.");
      }
      if (user_resource_) {
        user_resource_->DecrementSessions();
      }
      user_resource_ = std::move(user_resource);
    }
  } else if (user_resource_) {
    user_resource_->DecrementSessions();
    user_resource_.reset();
  }
  ResetCachedFga();
  user_or_role_ = std::move(user_or_role);
  foreign_user_view_.store(user_or_role_, std::memory_order_release);
  RefreshLogUser();
}
#else
void Interpreter::SetUser(std::shared_ptr<QueryUserOrRole> user_or_role) {
  ResetCachedFga();
  user_or_role_ = std::move(user_or_role);
  foreign_user_view_.store(user_or_role_, std::memory_order_release);
  RefreshLogUser();
}
#endif

void Interpreter::SetSessionInfo(std::string uuid, std::string username, std::string login_timestamp) {
  session_log_ctx_.SetSessionUuid(uuid);
  const std::scoped_lock lock{session_info_mutex_};
  session_info_ = {
      .uuid = std::move(uuid), .username = std::move(username), .login_timestamp = std::move(login_timestamp)};
  foreign_session_view_.store(std::make_shared<const SessionInfo>(session_info_), std::memory_order_release);
  RefreshLogUser();
}

void Interpreter::ResetUser() {
  user_or_role_.reset();
  foreign_user_view_.store(nullptr, std::memory_order_release);
  // LOGOFF: drop the published session snapshot too, so SHOW/TERMINATE SESSIONS don't see a logged-off session.
  foreign_session_view_.store(nullptr, std::memory_order_release);
  session_log_ctx_.ClearUser();
#ifdef MG_ENTERPRISE
  if (user_resource_) {
    user_resource_->DecrementSessions();
    user_resource_.reset();
  }
#endif
}

}  // namespace memgraph::query
