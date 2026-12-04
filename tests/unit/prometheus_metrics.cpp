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

#include "metrics/prometheus_metrics.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <gtest/gtest.h>
#include <prometheus/metric_family.h>
#include <prometheus/registry.h>

#include "dbms/constants.hpp"
#include "dbms/database.hpp"
#include "disk_test_utils.hpp"
#include "license/license.hpp"
#include "metrics/replication_health.hpp"
#include "metrics/scoped_gauge.hpp"
#include "metrics/scoped_histogram_timer.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/storage.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/build_info.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/on_scope_exit.hpp"

namespace {

namespace r = std::ranges;

std::optional<double> FindSample(std::vector<prometheus::MetricFamily> const &families, std::string_view name,
                                 std::string_view db_name) {
  for (auto const &family : families) {
    if (family.name != name) continue;
    for (auto const &metric : family.metric) {
      auto const has_db_label =
          r::any_of(metric.label, [&](auto const &l) { return l.name == "database" && l.value == db_name; });
      if (!has_db_label) continue;
      if (family.type == prometheus::MetricType::Gauge) return metric.gauge.value;
      if (family.type == prometheus::MetricType::Counter) return metric.counter.value;
    }
  }
  return std::nullopt;
}

std::optional<double> FindSampleByUuid(std::vector<prometheus::MetricFamily> const &families, std::string_view name,
                                       memgraph::utils::UUID const &uuid) {
  auto const wanted = std::string{uuid};
  for (auto const &family : families) {
    if (family.name != name) continue;
    for (auto const &metric : family.metric) {
      auto const has_uuid_label =
          std::ranges::any_of(metric.label, [&](auto const &l) { return l.name == "uuid" && l.value == wanted; });
      if (!has_uuid_label) continue;
      if (family.type == prometheus::MetricType::Gauge) return metric.gauge.value;
      if (family.type == prometheus::MetricType::Counter) return metric.counter.value;
    }
  }
  return std::nullopt;
}

std::optional<double> FindGauge(std::vector<prometheus::MetricFamily> const &families, std::string_view name,
                                prometheus::Labels const &labels = {}) {
  for (auto const &family : families) {
    if (family.name != name) continue;
    for (auto const &metric : family.metric) {
      prometheus::Labels actual;
      for (auto const &label : metric.label) actual.emplace(label.name, label.value);
      if (actual == labels) return metric.gauge.value;
    }
  }
  return std::nullopt;
}

}  // namespace

TEST(PrometheusMetrics, BuildInfoCarriesTheBuildAsLabels) {
  auto const build = memgraph::utils::GetBuildInfo();
  memgraph::metrics::PrometheusMetrics pm;

  EXPECT_EQ(
      FindGauge(
          pm.CollectForScrape(), "memgraph_build_info", {{"version", build.version}, {"build_type", build.build_name}}),
      1.0);
}

TEST(PrometheusMetrics, UpdateGaugesReportsTrackedMemoryAndTheEnforcedLimit) {
  constexpr int64_t kLimit = 64LL * 1024 * 1024 * 1024;
  memgraph::utils::total_memory_tracker.SetHardLimit(kLimit);
  memgraph::utils::OnScopeExit const reset_limit{[] { memgraph::utils::total_memory_tracker.ResetLimit(); }};
  constexpr int64_t kTracked = 1024 * 1024;
  ASSERT_TRUE(memgraph::utils::total_memory_tracker.Alloc(kTracked));
  memgraph::utils::OnScopeExit const free_tracked{[] { memgraph::utils::total_memory_tracker.Free(kTracked); }};
  memgraph::metrics::PrometheusMetrics pm;

  pm.UpdateGauges();

  auto const tracked = static_cast<double>(memgraph::utils::total_memory_tracker.Amount());
  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindGauge(families, "memgraph_memory_limit_bytes"), static_cast<double>(kLimit));
  EXPECT_GT(tracked, 0.0);
  EXPECT_EQ(FindGauge(families, "memgraph_memory_tracked_bytes"), tracked);
}

namespace {

std::optional<double> LicenseExpiryAfterUpdate(std::optional<int64_t> valid_until) {
  auto &checker = memgraph::license::global_license_checker;
  memgraph::utils::OnScopeExit const disable{[&] { checker.DisableTesting(); }};
  if (valid_until) {
    checker.EnableTesting();
    checker.GetLicenseInfo().Lock()->value().license.valid_until = *valid_until;
  }
  memgraph::metrics::PrometheusMetrics pm;
  pm.UpdateGauges();
  return FindGauge(pm.CollectForScrape(), "memgraph_license_expiry_timestamp_seconds");
}

}  // namespace

TEST(PrometheusMetrics, LicenseExpiryIsTheLicenceValidUntil) {
  constexpr int64_t kValidUntil = 1'900'000'000;
  EXPECT_EQ(LicenseExpiryAfterUpdate(kValidUntil), static_cast<double>(kValidUntil));
}

TEST(PrometheusMetrics, LicenseExpiryIsInfiniteForAPerpetualLicence) {
  EXPECT_EQ(LicenseExpiryAfterUpdate(0), std::numeric_limits<double>::infinity());
}

TEST(PrometheusMetrics, LicenseExpiryIsAbsentWithoutALicence) {
  EXPECT_EQ(LicenseExpiryAfterUpdate(std::nullopt), std::nullopt);
}

TEST(PrometheusMetrics, AReplicaWithAnUnknownStateKeepsItsLastState) {
  memgraph::metrics::ReplicationHealth health{.is_main = true,
                                              .writeable = true,
                                              .registered_replicas = 1,
                                              .replicas = {{.replica = "replica_1",
                                                            .database = "memgraph",
                                                            .mode = "sync",
                                                            .states = {{"ready", true}, {"maybe_behind", false}},
                                                            .txns_behind = 0}}};
  memgraph::metrics::PrometheusMetrics pm;
  pm.SetReplicationHealthResolver([&health] { return std::optional{health}; });
  pm.UpdateGauges();

  health.writeable = false;
  auto &replica = health.replicas.front();
  replica.states = {{"ready", false}, {"maybe_behind", false}};
  replica.state_known = false;
  replica.txns_behind = 3;
  pm.UpdateGauges();

  auto const families = pm.CollectForScrape();
  prometheus::Labels const labels{{"mg_instance", "replica_1"}, {"database", "memgraph"}, {"mode", "sync"}};
  auto ready = labels;
  ready.emplace("state", "ready");
  EXPECT_EQ(FindGauge(families, "memgraph_replica_state", ready), 1.0);
  EXPECT_EQ(FindGauge(families, "memgraph_replica_transactions_behind", labels), 3.0);
  EXPECT_EQ(FindGauge(families, "memgraph_accepts_writes"), 0.0);
}

TEST(PrometheusMetrics, LicenseExpiryIsRemovedWhenTheLicenceGoesInvalid) {
  auto &checker = memgraph::license::global_license_checker;
  memgraph::utils::OnScopeExit const disable{[&] { checker.DisableTesting(); }};
  checker.EnableTesting();
  checker.GetLicenseInfo().Lock()->value().license.valid_until = 0;
  memgraph::metrics::PrometheusMetrics pm;
  pm.UpdateGauges();
  ASSERT_TRUE(FindGauge(pm.CollectForScrape(), "memgraph_license_expiry_timestamp_seconds").has_value());

  checker.DisableTesting();
  pm.UpdateGauges();

  EXPECT_EQ(FindGauge(pm.CollectForScrape(), "memgraph_license_expiry_timestamp_seconds"), std::nullopt);
}

TEST(PrometheusMetrics, GetOrAddDatabaseRegistersMetrics) {
  memgraph::metrics::PrometheusMetrics pm;
  auto reg = pm.AddDatabase(memgraph::utils::UUID{}, "db1");

  reg.handles().vertex_count.Set(42.0);
  reg.handles().committed_transactions.Increment(5.0);

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "db1"), 42.0);
  EXPECT_EQ(FindSample(families, "memgraph_committed_transactions_total", "db1"), 5.0);
}

TEST(PrometheusMetrics, ConstraintViolationCountersAreIsolatedAndDeregistered) {
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::utils::UUID const first_uuid{};
  auto first = pm.AddDatabase(first_uuid, "db1");
  auto second = pm.AddDatabase(memgraph::utils::UUID{}, "db2");

  EXPECT_EQ(FindSample(pm.CollectForScrape(), "memgraph_existence_constraint_violations_total", "db1"), 0.0);
  EXPECT_EQ(FindSample(pm.CollectForScrape(), "memgraph_unique_constraint_violations_total", "db1"), 0.0);
  first.handles().existence_constraint_violations.Increment(2);
  second.handles().unique_constraint_violations.Increment(3);

  const auto families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_existence_constraint_violations_total", "db1"), 2.0);
  EXPECT_EQ(FindSample(families, "memgraph_existence_constraint_violations_total", "db2"), 0.0);
  EXPECT_EQ(FindSample(families, "memgraph_unique_constraint_violations_total", "db1"), 0.0);
  EXPECT_EQ(FindSample(families, "memgraph_unique_constraint_violations_total", "db2"), 3.0);

  auto find_counter = [](const auto &info, std::string_view name) -> std::optional<int64_t> {
    const auto found = std::ranges::find(info, name, &memgraph::metrics::MetricInfo::name);
    if (found == info.end()) return std::nullopt;
    EXPECT_EQ(found->type, "Constraint");
    EXPECT_EQ(found->metric_type, "Counter");
    return std::get<int64_t>(found->value);
  };
  const auto db_info = pm.GetDbMetricsInfo(first_uuid);
  ASSERT_TRUE(db_info.has_value());
  EXPECT_EQ(find_counter(*db_info, "ExistenceConstraintViolations"), 2);
  EXPECT_EQ(find_counter(*db_info, "UniqueConstraintViolations"), 0);
  const auto global_info = pm.GetGlobalMetricsInfoForJson();
  EXPECT_EQ(find_counter(global_info, "ExistenceConstraintViolations"), 2);
  EXPECT_EQ(find_counter(global_info, "UniqueConstraintViolations"), 3);

  first = {};
  const auto remaining = pm.CollectForScrape();
  EXPECT_EQ(FindSample(remaining, "memgraph_existence_constraint_violations_total", "db1"), std::nullopt);
  EXPECT_EQ(FindSample(remaining, "memgraph_unique_constraint_violations_total", "db1"), std::nullopt);
  EXPECT_EQ(FindSample(remaining, "memgraph_unique_constraint_violations_total", "db2"), 3.0);
}

TEST(PrometheusMetrics, MultipleDatabasesAreIsolated) {
  memgraph::metrics::PrometheusMetrics pm;
  auto db1 = pm.AddDatabase(memgraph::utils::UUID{}, "db1");
  auto db2 = pm.AddDatabase(memgraph::utils::UUID{}, "db2");

  db1.handles().vertex_count.Set(10.0);
  db2.handles().vertex_count.Set(20.0);

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "db1"), 10.0);
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "db2"), 20.0);
}

TEST(PrometheusMetrics, AReleasedReplicaKeepsItsLatencyInTheTotals) {
  memgraph::metrics::PrometheusMetrics pm;
  auto const p99 = [&pm](std::string_view name) {
    auto const info = pm.GetGlobalMetricsInfo();
    auto const it = std::ranges::find(info, name, &memgraph::metrics::MetricInfo::name);
    return it == info.end() ? std::nullopt : std::optional{std::get<double>(it->value)};
  };
  {
    auto const replica = pm.AddReplica("replica_1");
    auto const instance = pm.AddInstance("instance_1");
    replica.handles().snapshot_rpc_seconds.Observe(0.005);
    instance.handles().state_check_rpc_seconds.Observe(0.005);
  }
  auto const unobserved = pm.AddReplica("replica_2");

  EXPECT_GT(p99("SnapshotRpc_us_99p").value_or(0.0), 0.0);
  EXPECT_GT(p99("StateCheckRpc_us_99p").value_or(0.0), 0.0);
  EXPECT_FALSE(pm.CollectForScrape().empty());
  for (auto const &family : pm.CollectForScrape()) {
    for (auto const &metric : family.metric) {
      for (auto const &label : metric.label) {
        EXPECT_NE(label.value, "replica_1") << family.name << " keeps a released replica's series";
        EXPECT_NE(label.value, "instance_1") << family.name << " keeps a released instance's series";
      }
    }
  }
}

TEST(PrometheusMetrics, PercentileAboveTheTopBucketReportsTheTopBound) {
  memgraph::metrics::PrometheusMetrics pm;
  auto const uuid = memgraph::utils::UUID{};
  auto db = pm.AddDatabase(uuid, "db1");
  db.handles().query_execution_latency_seconds.Observe(7200.0);

  auto const p99 = [](std::vector<memgraph::metrics::MetricInfo> const &info) {
    auto const it = std::ranges::find(info, "QueryExecutionLatency_us_99p", &memgraph::metrics::MetricInfo::name);
    return it == info.end() ? std::nullopt : std::optional{std::get<double>(it->value)};
  };
  EXPECT_EQ(p99(*pm.GetDbMetricsInfo(uuid)), 3600e6);
  EXPECT_EQ(p99(pm.GetGlobalMetricsInfoForJson()), 3600e6);
}

TEST(PrometheusMetrics, ReplicationFailureSeriesExistAtZeroWhileTheReplicaIsAttached) {
  memgraph::metrics::PrometheusMetrics pm;
  auto db = pm.AddDatabase(memgraph::utils::UUID{}, "db1");
  auto const &counters = db.handles().replication_failures;

  auto const replica_series = [&](std::string_view replica) {
    std::vector<double> values;
    for (auto const &family : pm.CollectForScrape()) {
      if (family.name != "memgraph_replication_failures_total") continue;
      for (auto const &metric : family.metric) {
        if (r::any_of(metric.label, [&](auto const &l) { return l.name == "mg_instance" && l.value == replica; })) {
          values.push_back(metric.counter.value);
        }
      }
    }
    return values;
  };

  counters.AddReplica("replica_1");
  counters.AddReplica("replica_2");
  EXPECT_EQ(replica_series("replica_1"), std::vector<double>(8, 0.0)) << "one series per outcome and reason, at 0";

  counters.RemoveReplica("replica_1");
  EXPECT_TRUE(replica_series("replica_1").empty());
  EXPECT_EQ(replica_series("replica_2").size(), 8) << "removing one replica keeps the others";

  counters.Increment("replica_1",
                     memgraph::metrics::ReplicationFailureOutcome::COMMITTED,
                     memgraph::metrics::ReplicationFailureReason::NOT_IN_SYNC);
  EXPECT_TRUE(replica_series("replica_1").empty()) << "a failure counted after removal does not re-create the series";
}

TEST(PrometheusMetrics, ReplicationFailuresSumOnlyTheDatabasesOwnSeries) {
  using enum memgraph::metrics::ReplicationFailureOutcome;
  using enum memgraph::metrics::ReplicationFailureReason;
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::utils::UUID const uuid1{};
  memgraph::utils::UUID const uuid2{};
  auto db1 = pm.AddDatabase(uuid1, "db1");
  auto db2 = pm.AddDatabase(uuid2, "db2");

  for (auto *db : {&db1, &db2}) {
    for (auto const *replica : {"replica_1", "replica_2"}) db->handles().replication_failures.AddReplica(replica);
  }
  db1.handles().replication_failures.Increment("replica_1", COMMITTED, NOT_IN_SYNC);
  db1.handles().replication_failures.Increment("replica_2", COMMITTED, RPC_ERROR);
  db1.handles().replication_failures.Increment("replica_2", COMMITTED, RPC_ERROR);
  db2.handles().replication_failures.Increment("replica_1", ABORTED, TIMEOUT);

  auto const info_value = [&](memgraph::utils::UUID const &uuid, std::string_view name) {
    auto const info = pm.GetDbMetricsInfo(uuid);
    EXPECT_TRUE(info.has_value());
    auto const it = r::find(*info, name, &memgraph::metrics::MetricInfo::name);
    EXPECT_NE(it, info->end());
    return std::get<int64_t>(it->value);
  };
  EXPECT_EQ(info_value(uuid1, "ReplicationFailuresCommitted"), 3);
  EXPECT_EQ(info_value(uuid1, "ReplicationFailuresAborted"), 0);
  EXPECT_EQ(info_value(uuid2, "ReplicationFailuresCommitted"), 0);
  EXPECT_EQ(info_value(uuid2, "ReplicationFailuresAborted"), 1);
}

TEST(PrometheusMetrics, UpdateGaugesSetsStorageValues) {
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::metrics::StorageSnapshot snapshot{.vertex_count = 7,
                                              .edge_count = 3,
                                              .disk_usage = 1024,
                                              .db_memory_tracked = 4096,
                                              .db_peak_memory_tracked = 8192};
  memgraph::utils::UUID const db1_uuid{};
  pm.SetStorageSnapshotResolver(
      [&snapshot, &db1_uuid](memgraph::utils::UUID const &uuid) -> std::optional<memgraph::metrics::StorageSnapshot> {
        if (uuid == db1_uuid) return snapshot;
        return std::nullopt;
      });
  auto const db1 = pm.AddDatabase(db1_uuid, "db1");

  pm.UpdateGauges();

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "db1"), 7.0);
  EXPECT_EQ(FindSample(families, "memgraph_edge_count", "db1"), 3.0);
  EXPECT_EQ(FindSample(families, "memgraph_disk_usage_bytes", "db1"), 1024.0);
  EXPECT_EQ(FindSample(families, "memgraph_db_memory_tracked_bytes", "db1"), 4096.0);
  EXPECT_EQ(FindSample(families, "memgraph_db_peak_memory_tracked_bytes", "db1"), 8192.0);
}

TEST(PrometheusMetrics, UpdateGaugesSetsBackgroundWorkElapsedTimes) {
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::metrics::StorageSnapshot snapshot{.snapshot_running_seconds = 12.5, .gc_running_seconds = 0.25};
  memgraph::utils::UUID const db_uuid{};
  pm.SetStorageSnapshotResolver(
      [&](memgraph::utils::UUID const &uuid) -> std::optional<memgraph::metrics::StorageSnapshot> {
        if (uuid == db_uuid) return snapshot;
        return std::nullopt;
      });
  auto const db = pm.AddDatabase(db_uuid, "db1");

  pm.UpdateGauges();

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_snapshot_running_seconds", "db1"), 12.5);
  EXPECT_EQ(FindSample(families, "memgraph_gc_running_seconds", "db1"), 0.25);
}

TEST(PrometheusMetrics, LongestTransactionIsReportedPerDatabase) {
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::utils::UUID const db1_uuid{};
  memgraph::utils::UUID const dropped_db2_uuid{};
  pm.SetTransactionAgeResolver(
      [&] { return std::map<memgraph::utils::UUID, double>{{db1_uuid, 42.0}, {dropped_db2_uuid, 99.0}}; });
  auto const db1 = pm.AddDatabase(db1_uuid, "db1");
  auto const db2 = pm.AddDatabase(memgraph::utils::UUID{}, "db2");

  pm.UpdateGauges();

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_longest_transaction_seconds", "db1"), 42.0);
  EXPECT_EQ(FindSample(families, "memgraph_longest_transaction_seconds", "db2"), 0.0);
}

TEST(PrometheusMetrics, ProcessStartTimeIsSetAtConstruction) {
  auto const before = std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();
  memgraph::metrics::PrometheusMetrics pm;
  auto const after = std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();

  auto const start = FindGauge(pm.CollectForScrape(), "process_start_time_seconds");
  ASSERT_TRUE(start);
  EXPECT_GE(*start, before);
  EXPECT_LE(*start, after);
}

TEST(PrometheusMetrics, WorkerPoolGaugesReportTheResolvedPool) {
  memgraph::metrics::PrometheusMetrics pm;
  pm.SetWorkerPoolResolver([] { return memgraph::metrics::WorkerPoolStats{.workers = 4, .busy = 2, .queued = 5}; });

  pm.UpdateGauges();

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindGauge(families, "memgraph_workers"), 4.0);
  EXPECT_EQ(FindGauge(families, "memgraph_workers_busy"), 2.0);
  EXPECT_EQ(FindGauge(families, "memgraph_worker_queue_length"), 5.0);
}

TEST(PrometheusMetrics, WorkerPoolGaugesAreAbsentWithoutAPool) {
  memgraph::metrics::PrometheusMetrics pm;

  pm.UpdateGauges();

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindGauge(families, "memgraph_workers"), std::nullopt);
  EXPECT_EQ(FindGauge(families, "memgraph_workers_busy"), std::nullopt);
  EXPECT_EQ(FindGauge(families, "memgraph_worker_queue_length"), std::nullopt);
}

TEST(PrometheusMetrics, GetGlobalMetricsInfoReportsCorrectMemoryUsage) {
  memgraph::metrics::PrometheusMetrics pm;

  auto const global = pm.GetGlobalMetricsInfo();
  auto const value = [&global](std::string_view name) -> std::optional<int64_t> {
    auto const it = std::ranges::find(global, name, &memgraph::metrics::MetricInfo::name);
    if (it == global.end()) return std::nullopt;
    return std::get<int64_t>(it->value);
  };

  auto const memory_res = value("MemoryRes");
  auto const peak_memory_res = value("PeakMemoryRes");
  ASSERT_TRUE(memory_res.has_value());
  ASSERT_TRUE(peak_memory_res.has_value());
  EXPECT_GT(*memory_res, 0);
  EXPECT_GE(*peak_memory_res, *memory_res);
}

TEST(PrometheusMetrics, RemoveDatabaseRemovesMetrics) {
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::utils::UUID const uuid{};
  auto reg = pm.AddDatabase(uuid, "db1");
  reg.handles().vertex_count.Set(99.0);

  reg = {};

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "db1"), std::nullopt);
}

// Metrics survive a deregistration while another registration still holds them.
TEST(PrometheusMetrics, MetricsSurviveWhileAnotherRegistrationHoldsThem) {
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::utils::UUID const uuid{};

  auto first = pm.AddDatabase(uuid, "db1");
  auto second = pm.AddDatabase(uuid, "db1");
  ASSERT_EQ(first.handles().vertex_count.get(), second.handles().vertex_count.get()) << "one label set, one metric";

  first = {};

  // Checked before the handle is used: writing through a dropped metric is the bug under test.
  ASSERT_NE(FindSample(pm.CollectForScrape(), "memgraph_vertex_count", "db1"), std::nullopt);

  second.handles().vertex_count.Set(7.0);
  EXPECT_EQ(FindSample(pm.CollectForScrape(), "memgraph_vertex_count", "db1"), 7.0);

  second = {};
  EXPECT_EQ(FindSample(pm.CollectForScrape(), "memgraph_vertex_count", "db1"), std::nullopt);
}

// A database's metrics are identified by the labels it registered under, so deregistering one name
// must not take the entry a second name registered under the same uuid.
TEST(PrometheusMetrics, RemovingOneNameLeavesTheOtherRegisteredUnderThatUuid) {
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::utils::UUID const uuid{};

  auto under_old_name = pm.AddDatabase(uuid, "old");
  auto under_new_name = pm.AddDatabase(uuid, "new");

  under_new_name = {};

  under_old_name.handles().vertex_count.Set(5.0);
  EXPECT_EQ(FindSample(pm.CollectForScrape(), "memgraph_vertex_count", "old"), 5.0);
  EXPECT_EQ(FindSample(pm.CollectForScrape(), "memgraph_vertex_count", "new"), std::nullopt);
}

TEST(DatabaseMetrics, SwitchToOnDiskUpdatesSnapshotCallback) {
  disk_test_utils::RemoveRocksDbDirs("SwitchToOnDiskMetrics");
  auto config = disk_test_utils::GenerateOnDiskConfig("SwitchToOnDiskMetrics");
  config.durability.storage_directory = std::filesystem::temp_directory_path() / "mg_test_switch_to_on_disk_metrics";
  std::filesystem::remove_all(config.durability.storage_directory);

  {
    memgraph::dbms::Database db{config};
    memgraph::metrics::Metrics().SetStorageSnapshotResolver(
        [&db](memgraph::utils::UUID const &uuid) -> std::optional<memgraph::metrics::StorageSnapshot> {
          if (uuid != db.uuid()) return std::nullopt;
          auto const info = db.storage()->GetBaseInfo();
          return memgraph::metrics::StorageSnapshot{
              .vertex_count = info.vertex_count, .edge_count = info.edge_count, .disk_usage = info.disk_usage};
        });
    memgraph::metrics::Metrics().UpdateGauges();

    db.SwitchToOnDisk();
    EXPECT_NO_FATAL_FAILURE(memgraph::metrics::Metrics().UpdateGauges());

    memgraph::metrics::Metrics().SetStorageSnapshotResolver({});
  }

  std::filesystem::remove_all(config.durability.storage_directory);
  disk_test_utils::RemoveRocksDbDirs("SwitchToOnDiskMetrics");
}

TEST(PrometheusMetrics, UpdateGaugesReturnsZeroAfterDefaultDbUuidChange) {
  memgraph::metrics::PrometheusMetrics pm;

  memgraph::utils::UUID const uuid_a{};
  memgraph::utils::UUID const uuid_b{};
  ASSERT_NE(uuid_a, uuid_b);

  memgraph::metrics::StorageSnapshot const snapshot{.vertex_count = 42, .edge_count = 10, .disk_usage = 2048};

  // Snapshot resolver will simulate return returning "stale" settings if
  // requesting any database with a uuid other than the HA cluster's default
  // db uuid.
  pm.SetStorageSnapshotResolver(
      [&](memgraph::utils::UUID const &uuid) -> std::optional<memgraph::metrics::StorageSnapshot> {
        if (uuid == uuid_b) return snapshot;
        return std::nullopt;
      });

  // Metrics registered with original uuid_a, as happens at startup
  auto const registration = pm.AddDatabase(uuid_a, "memgraph");

  // Simulate HA UUID realignment on joining cluster: storage now answers to
  // uuid_b
  pm.RebindDefaultDatabaseUUID(uuid_b);

  pm.UpdateGauges();

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "memgraph"), 42.0);
  EXPECT_EQ(FindSample(families, "memgraph_edge_count", "memgraph"), 10.0);
  EXPECT_EQ(FindSample(families, "memgraph_disk_usage_bytes", "memgraph"), 2048.0);
}

TEST(PrometheusMetrics, RebindDefaultDatabaseUUIDUpdatesUuidLabel) {
  memgraph::metrics::PrometheusMetrics pm;

  memgraph::utils::UUID const uuid_a{};
  memgraph::utils::UUID const uuid_b{};

  auto reg = pm.AddDatabase(uuid_a, "memgraph");
  pm.RebindDefaultDatabaseUUID(uuid_b);

  auto const families = pm.CollectForScrape();
  auto const find_uuid_label = [&](std::string_view name, std::string_view db_name) -> std::optional<std::string> {
    for (auto const &family : families) {
      if (family.name != name) continue;
      for (auto const &metric : family.metric) {
        auto const has_db =
            r::any_of(metric.label, [&](auto const &l) { return l.name == "database" && l.value == db_name; });
        if (!has_db) continue;
        auto const it = r::find_if(metric.label, [](auto const &l) { return l.name == "uuid"; });
        if (it != metric.label.end()) return it->value;
      }
    }
    return std::nullopt;
  };
  auto const label = find_uuid_label("memgraph_vertex_count", "memgraph");
  ASSERT_TRUE(label.has_value());
  EXPECT_EQ(*label, std::string(uuid_b)) << "uuid label should reflect the new UUID after rebind";

  auto const has_old_uuid = r::any_of(families, [&](auto const &family) {
    return r::any_of(family.metric, [&](auto const &metric) {
      return r::any_of(metric.label, [&](auto const &l) { return l.name == "uuid" && l.value == std::string(uuid_a); });
    });
  });
  EXPECT_FALSE(has_old_uuid) << "the relabelled series must no longer present the pre-rebind uuid";

  auto const leaks_entry_label = r::any_of(families, [](auto const &family) {
    return r::any_of(family.metric, [](auto const &metric) {
      return r::any_of(metric.label, [](auto const &l) { return l.name == "mgentry"; });
    });
  });
  EXPECT_FALSE(leaks_entry_label) << "the entry-id label keys the family internally and must never be scraped";
}

// CollectForScrape snapshots the entries before collecting, so a database registered in between is
// collected without a uuid to present. Dropping those metrics keeps two such series from colliding
// on {database, uuid=""}, which would make Prometheus reject the whole scrape.
TEST(PrometheusMetrics, ScrapeDropsSeriesWithNoLiveEntry) {
  memgraph::metrics::PrometheusMetrics pm;

  auto reg = pm.AddDatabase(memgraph::utils::UUID{}, "present");
  reg.handles().vertex_count.Set(3.0);

  {
    auto orphan = pm.AddDatabase(memgraph::utils::UUID{}, "orphan");
    orphan.handles().vertex_count.Set(9.0);
    ASSERT_EQ(FindSample(pm.CollectForScrape(), "memgraph_vertex_count", "orphan"), 9.0)
        << "a live entry must be scraped normally";
  }

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "present"), 3.0) << "the live series was dropped";
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "orphan"), std::nullopt)
      << "a released database must leave no series behind";

  auto const leaks_entry_label = r::any_of(families, [](auto const &family) {
    return r::any_of(family.metric, [](auto const &metric) {
      return r::any_of(metric.label, [](auto const &l) { return l.name == "mgentry"; });
    });
  });
  EXPECT_FALSE(leaks_entry_label);
}

TEST(PrometheusMetrics, RebindKeepsMetricObjectsAlive) {
  memgraph::metrics::PrometheusMetrics pm;

  memgraph::utils::UUID const uuid_a{};
  memgraph::utils::UUID const uuid_b{};

  auto reg = pm.AddDatabase(uuid_a, "memgraph");
  auto const before = reg.handles();
  reg.handles().vertex_count.Set(7.0);

  auto const after = pm.RebindDefaultDatabaseUUID(uuid_b);

  // Every handle must still name the same object: holders all over the codebase (ScopedGauge,
  // delta_container, per-index gauges, in-flight query snapshots) copied these pointers out and
  // are not reachable from here, so a rebind that replaced them would leave them dangling.
  EXPECT_EQ(after.vertex_count.gauge, before.vertex_count.gauge);
  EXPECT_EQ(after.active_transactions.gauge, before.active_transactions.gauge);
  EXPECT_EQ(after.unreleased_delta_objects.gauge, before.unreleased_delta_objects.gauge);
  EXPECT_EQ(after.query_execution_latency_seconds.histogram, before.query_execution_latency_seconds.histogram);

  // The accumulated value survives, because the series was relabelled rather than recreated.
  EXPECT_EQ(FindSample(pm.CollectForScrape(), "memgraph_vertex_count", "memgraph"), 7.0);
}

TEST(PrometheusMetrics, RenameRelabelsAndKeepsMetricObjectsAlive) {
  memgraph::metrics::PrometheusMetrics pm;
  memgraph::utils::UUID const uuid{};

  auto reg = pm.AddDatabase(uuid, "before");
  reg.handles().vertex_count.Set(7.0);

  reg.Rename("after");

  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "after"), 7.0);
  EXPECT_EQ(FindSample(families, "memgraph_vertex_count", "before"), std::nullopt);
  EXPECT_EQ(FindSampleByUuid(families, "memgraph_vertex_count", uuid), 7.0);
}

TEST(PrometheusMetrics, RebindPropagatesHandlesToIndicesAndConstraints) {
  memgraph::metrics::PrometheusMetrics pm;

  memgraph::utils::UUID const uuid_a{};
  memgraph::utils::UUID const uuid_b{};

  // Register default db with uuid_a and build a storage over those handles.
  auto handles_a = pm.AddDatabase(uuid_a, "memgraph");
  auto storage = std::make_unique<memgraph::storage::InMemoryStorage>(
      memgraph::storage::Config{},
      std::nullopt,
      std::make_unique<memgraph::storage::PlanInvalidatorDefault>(),
      handles_a.handles());

  // Rebind to uuid_b. The storage keeps the handles it was built with: they still point at the
  // same live objects, so nothing needs re-installing.
  pm.RebindDefaultDatabaseUUID(uuid_b);

  // Create index + constraint: these increment gauges via handles stored inside indices_/constraints_
  memgraph::storage::LabelId label;
  memgraph::storage::PropertyId prop;
  {
    auto acc = storage->Access(memgraph::storage::WRITE);
    label = acc->NameToLabel("TestLabel");
    prop = acc->NameToProperty("test_prop");
  }
  {
    auto acc = storage->ReadOnlyAccess();
    ASSERT_TRUE(acc->CreateIndex(label).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = storage->ReadOnlyAccess();
    ASSERT_TRUE(acc->CreateExistenceConstraint(label, prop).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Scrape and verify gauges appear under uuid_b, not the uuid the storage was built with.
  auto const families = pm.CollectForScrape();
  EXPECT_EQ(FindSampleByUuid(families, "memgraph_active_label_indices", uuid_a), std::nullopt)
      << "the series still presents the pre-rebind uuid";
  auto const idx_val = FindSampleByUuid(families, "memgraph_active_label_indices", uuid_b);
  ASSERT_TRUE(idx_val.has_value());
  EXPECT_EQ(*idx_val, 1.0);

  auto const constr_val = FindSampleByUuid(families, "memgraph_active_existence_constraints", uuid_b);
  ASSERT_TRUE(constr_val.has_value());
  EXPECT_EQ(*constr_val, 1.0);
}

TEST(MetricHandles, GaugeHandleNullSafety) {
  memgraph::metrics::GaugeHandle h{};
  EXPECT_NO_FATAL_FAILURE(h.Increment());
  EXPECT_NO_FATAL_FAILURE(h.Decrement());
  EXPECT_NO_FATAL_FAILURE(h.Set(5.0));
  EXPECT_EQ(h.Value(), 0.0);
}

TEST(MetricHandles, CounterHandleNullSafety) {
  memgraph::metrics::CounterHandle h{};
  EXPECT_NO_FATAL_FAILURE(h.Increment());
  EXPECT_NO_FATAL_FAILURE(h.Increment(10.0));
  EXPECT_EQ(h.Value(), 0.0);
}

TEST(MetricHandles, ScopedGaugeIncrementsAndDecrements) {
  auto registry = std::make_shared<prometheus::Registry>();
  auto &gauge = prometheus::BuildGauge().Name("test").Register(*registry).Add({});
  EXPECT_EQ(gauge.Value(), 0.0);
  {
    memgraph::metrics::ScopedGauge scoped{&gauge};
    EXPECT_EQ(gauge.Value(), 1.0);
  }
  EXPECT_EQ(gauge.Value(), 0.0);
}

TEST(MetricHandles, ScopedGaugeNullSafety) {
  EXPECT_NO_FATAL_FAILURE([] { memgraph::metrics::ScopedGauge scoped{nullptr}; }());
}

TEST(MetricHandles, ScopedHistogramTimerNullSafety) {
  EXPECT_NO_FATAL_FAILURE([] { memgraph::metrics::ScopedHistogramTimer timer{nullptr}; }());
}

namespace {

// Samples carry the labels the database registered under, so a stale series is found by its uuid
// rather than by the name a later database may reuse.

auto MakeConfig(std::filesystem::path const &dir, std::string_view name, memgraph::utils::UUID const &uuid)
    -> memgraph::storage::Config {
  memgraph::storage::Config config;
  config.durability.storage_directory = dir;
  config.salient.name = std::string{name};
  config.salient.uuid = uuid;
  return config;
}

}  // namespace

// Two databases can hold one database's identity at once: a resume that rebuilds a tenant before its
// predecessor has finished dying gives both the same name and uuid, and so the same metrics. The
// metrics belong to both until the second one goes.
TEST(DatabaseMetrics, MetricsOutliveADatabaseWhileAnotherSharesItsIdentity) {
  auto const root = std::filesystem::temp_directory_path() / "mg_test_metrics_shared_identity";
  std::filesystem::remove_all(root);
  memgraph::utils::UUID const uuid{};

  {
    memgraph::dbms::Database second{MakeConfig(root / "second", "shared_identity", uuid)};
    {
      memgraph::dbms::Database first{MakeConfig(root / "first", "shared_identity", uuid)};
      ASSERT_NE(FindSampleByUuid(memgraph::metrics::Metrics().CollectForScrape(), "memgraph_vertex_count", uuid),
                std::nullopt);
    }

    // `first` is gone; `second` is still running, and its garbage collector writes to these metrics
    // every pass, so they must still be registered.
    EXPECT_NE(FindSampleByUuid(memgraph::metrics::Metrics().CollectForScrape(), "memgraph_vertex_count", uuid),
              std::nullopt)
        << "the surviving database's metrics were freed with the other's";
  }

  std::filesystem::remove_all(root);
}

// A replica joining a cluster realigns its default database onto the main's uuid in place, which is
// what DbmsHandler::Update does for the default database. The database must still take its metrics
// with it when it goes.
TEST(DatabaseMetrics, ARealignedDatabaseStillTakesItsMetricsWithIt) {
  auto const root = std::filesystem::temp_directory_path() / "mg_test_metrics_realigned";
  std::filesystem::remove_all(root);
  memgraph::utils::UUID const registered_uuid{};
  memgraph::utils::UUID const realigned_uuid{};
  ASSERT_NE(registered_uuid, realigned_uuid);

  {
    memgraph::dbms::Database db{MakeConfig(root, memgraph::dbms::kDefaultDB, registered_uuid)};
    ASSERT_NE(
        FindSampleByUuid(memgraph::metrics::Metrics().CollectForScrape(), "memgraph_vertex_count", registered_uuid),
        std::nullopt);
    memgraph::metrics::Metrics().RebindDefaultDatabaseUUID(realigned_uuid);
  }

  EXPECT_EQ(FindSampleByUuid(memgraph::metrics::Metrics().CollectForScrape(), "memgraph_vertex_count", registered_uuid),
            std::nullopt)
      << "the realigned database left its metrics behind";

  std::filesystem::remove_all(root);
}
