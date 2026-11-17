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

#include <nlohmann/json.hpp>

#include <fmt/format.h>
#include <prometheus/client_metric.h>
#include <prometheus/detail/builder.h>
#include <prometheus/metric_family.h>
#include <array>
#include <chrono>
#include <cmath>
#include <map>
#include <string>

#include <limits>
#include <optional>
#include <ranges>
#include <set>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "dbms/constants.hpp"
#include "flags/coord_flag_env_handler.hpp"
#include "flags/general.hpp"
#include "license/license.hpp"
#include "utils/build_info.hpp"
#include "utils/logging.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/stat.hpp"
#ifdef MG_ENTERPRISE
#include "coordination/include/coordination/instance_status.hpp"
#include "coordination/include/coordination/raft_status.hpp"
#endif

namespace r = std::ranges;
namespace rv = r::views;

namespace memgraph::metrics {

namespace {

// Label that keys a per-database family entry. Internal: CollectForScrape replaces it with the
// entry's current name and uuid, so it must never reach a scrape.
constexpr auto kEntryLabel = "mgentry";

bool IsLegacyCoordinatorDeltaMetric(std::string_view name) {
  static constexpr std::array<std::string_view, 26> kLegacyCoordinatorDeltaMetrics{
      "SuccessfulFailovers",
      "RaftFailedFailovers",
      "NoAliveInstanceFailedFailovers",
      "BecomeLeaderSuccess",
      "FailedToBecomeLeader",
      "ShowInstance",
      "ShowInstances",
      "DemoteInstance",
      "UnregisterReplInstance",
      "RemoveCoordInstance",
      "StateCheckRpcFail",
      "StateCheckRpcSuccess",
      "UnregisterReplicaRpcFail",
      "UnregisterReplicaRpcSuccess",
      "PromoteToMainRpcFail",
      "PromoteToMainRpcSuccess",
      "DemoteMainToReplicaRpcFail",
      "DemoteMainToReplicaRpcSuccess",
      "RegisterReplicaOnMainRpcFail",
      "RegisterReplicaOnMainRpcSuccess",
      "SwapMainUUIDRpcFail",
      "SwapMainUUIDRpcSuccess",
      "GetDatabaseHistoriesRpcFail",
      "GetDatabaseHistoriesRpcSuccess",
      "UpdateDataInstanceConfigRpcFail",
      "UpdateDataInstanceConfigRpcSuccess",
  };
  return r::find(kLegacyCoordinatorDeltaMetrics, name) != kLegacyCoordinatorDeltaMetrics.end();
}

// 20 buckets covering 10µs to 1h
// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
prometheus::Histogram::BucketBoundaries const kLatencyBuckets{0.00001, 0.00005, 0.0001, 0.0005, 0.001,  0.005, 0.01,
                                                              0.05,    0.1,     0.5,    1.0,    5.0,    10.0,  30.0,
                                                              60.0,    120.0,   300.0,  600.0,  1800.0, 3600.0};

inline prometheus::Histogram::BucketBoundaries const kThroughputBuckets{1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9};

template <std::size_t N>
auto AddLabelledCounters(prometheus::Family<prometheus::Counter> &family, prometheus::Labels labels,
                         std::string const &label_name, std::array<CounterLabelValue, N> const &values)
    -> std::array<CounterHandle, N> {
  std::array<CounterHandle, N> counters;
  for (auto const &[counter, value] : rv::zip(counters, values)) {
    labels.insert_or_assign(label_name, std::string{value.label});
    counter.counter = &family.Add(labels);
  }
  return counters;
}

auto ReplicationFailureSeries(prometheus::Labels series, std::string_view const replica,
                              ReplicationFailureOutcome const outcome, ReplicationFailureReason const reason)
    -> prometheus::Labels {
  series.emplace("mg_instance", replica);
  series.emplace("outcome", kReplicationFailureOutcomes[std::to_underlying(outcome)].label);
  series.emplace("reason", kReplicationFailureReasons[std::to_underlying(reason)]);
  return series;
}

void RemoveSeries(prometheus::Family<prometheus::Counter> &family,
                  ReplicationFailureCounters::ReplicaSeries const &series) {
  for (auto const &by_reason : series) {
    for (auto *const counter : by_reason) family.Remove(counter);
  }
}

auto AddQueryDurations(prometheus::Family<prometheus::Histogram> &family, prometheus::Labels labels)
    -> std::array<HistogramHandle, kQueryOutcomes.size()> {
  std::array<HistogramHandle, kQueryOutcomes.size()> histograms;
  for (auto const &[histogram, outcome] : rv::zip(histograms, kQueryOutcomes)) {
    labels.insert_or_assign("outcome", std::string{outcome.label});
    histogram.histogram = &family.Add(labels, kLatencyBuckets);
  }
  return histograms;
}

void RemoveDurabilityThroughput(std::string_view instance_name,
                                prometheus::Family<prometheus::Histogram> &throughput_family,
                                DurabilityThroughput &throughput) {
  std::lock_guard const lock{throughput.mutex};
  if (auto it = throughput.by_instance.find(instance_name); it != throughput.by_instance.end()) {
    throughput_family.Remove(it->second);
    throughput.by_instance.erase(it);
  }
}

void ObserveDurabilityThroughput(std::string const &instance_name, double bytes_per_second,
                                 prometheus::Family<prometheus::Histogram> &throughput_family,
                                 DurabilityThroughput &throughput) {
  std::lock_guard const lock{throughput.mutex};
  auto it = throughput.by_instance.find(instance_name);
  if (it == throughput.by_instance.end()) {
    prometheus::Labels const labels{{"mg_instance", instance_name}};
    it = throughput.by_instance.emplace(instance_name, &throughput_family.Add(labels, kThroughputBuckets)).first;
  }
  it->second->Observe(bytes_per_second);
}

constexpr std::array kReplicaHistograms{&ReplicaMetricHandles::start_txn_replication_seconds,
                                        &ReplicaMetricHandles::finalize_txn_replication_seconds,
                                        &ReplicaMetricHandles::replica_stream_seconds,
                                        &ReplicaMetricHandles::prepare_commit_rpc_seconds,
                                        &ReplicaMetricHandles::heartbeat_rpc_seconds,
                                        &ReplicaMetricHandles::snapshot_rpc_seconds,
                                        &ReplicaMetricHandles::current_wal_rpc_seconds,
                                        &ReplicaMetricHandles::wal_files_rpc_seconds,
                                        &ReplicaMetricHandles::frequent_heartbeat_rpc_seconds,
                                        &ReplicaMetricHandles::system_recovery_rpc_seconds};

// Histograms of one kind share their buckets, so adding the counts bucket by bucket merges them exactly.
void Accumulate(prometheus::ClientMetric::Histogram &into, prometheus::ClientMetric::Histogram const &from) {
  if (into.bucket.empty()) {
    into = from;
    return;
  }
  into.sample_count += from.sample_count;
  into.sample_sum += from.sample_sum;
  for (auto &&[total, bucket] : rv::zip(into.bucket, from.bucket)) total.cumulative_count += bucket.cumulative_count;
}

}  // namespace

void ReplicationFailureCounters::AddReplica(std::string_view const replica) const {
  if (!family) return;
  std::scoped_lock const lock{state->mutex};
  if (state->by_replica.contains(replica)) return;
  ReplicaSeries series{};
  for (std::size_t outcome = 0; outcome < series.size(); ++outcome) {
    for (std::size_t reason = 0; reason < series[outcome].size(); ++reason) {
      series[outcome][reason] = &family->Add(ReplicationFailureSeries(labels,
                                                                      replica,
                                                                      static_cast<ReplicationFailureOutcome>(outcome),
                                                                      static_cast<ReplicationFailureReason>(reason)));
    }
  }
  state->by_replica.emplace(replica, series);
}

void ReplicationFailureCounters::RemoveReplica(std::string_view const replica) const {
  std::scoped_lock const lock{state->mutex};
  auto const it = state->by_replica.find(replica);
  if (it == state->by_replica.end()) return;
  RemoveSeries(*family, it->second);
  state->by_replica.erase(it);
}

void ReplicationFailureCounters::Increment(std::string_view const replica, ReplicationFailureOutcome const outcome,
                                           ReplicationFailureReason const reason) const {
  std::scoped_lock const lock{state->mutex};
  if (auto const it = state->by_replica.find(replica); it != state->by_replica.end()) {
    it->second[std::to_underlying(outcome)][std::to_underlying(reason)]->Increment();
  }
}

auto ReplicationFailureCounters::Total(ReplicationFailureOutcome const outcome) const -> int64_t {
  std::scoped_lock const lock{state->mutex};
  double total = 0;
  for (auto const &series : state->by_replica | rv::values) {
    for (auto const *const counter : series[std::to_underlying(outcome)]) total += counter->Value();
  }
  return static_cast<int64_t>(total);
}

void ReplicationFailureCounters::RemoveAll() const {
  std::scoped_lock const lock{state->mutex};
  for (auto const &series : state->by_replica | rv::values) RemoveSeries(*family, series);
  state->by_replica.clear();
}

PrometheusMetrics::PrometheusMetrics()
    // Per-database families
    : vertex_count_family_{prometheus::BuildGauge()
                               .Name("memgraph_vertex_count")
                               .Help("Number of vertices in the database")
                               .Register(registry_)},
      edge_count_family_{prometheus::BuildGauge()
                             .Name("memgraph_edge_count")
                             .Help("Number of edges in the database")
                             .Register(registry_)},
      disk_usage_family_{prometheus::BuildGauge()
                             .Name("memgraph_disk_usage_bytes")
                             .Help("Disk usage of the database in bytes")
                             .Register(registry_)},
      snapshot_running_seconds_family_{prometheus::BuildGauge()
                                           .Name("memgraph_snapshot_running_seconds")
                                           .Help("Time the running snapshot has taken so far; 0 when none is running")
                                           .Register(registry_)},
      gc_running_seconds_family_{
          prometheus::BuildGauge()
              .Name("memgraph_gc_running_seconds")
              .Help("Time the running garbage collection has taken so far; 0 when none is running")
              .Register(registry_)},
      longest_transaction_seconds_family_{prometheus::BuildGauge()
                                              .Name("memgraph_longest_transaction_seconds")
                                              .Help("Age of the oldest open transaction; 0 when none is open")
                                              .Register(registry_)},
      last_snapshot_timestamp_seconds_family_{
          prometheus::BuildGauge()
              .Name("memgraph_last_snapshot_timestamp_seconds")
              .Help("Unix time of the last snapshot, or of the last check that found nothing new to write; 0 until "
                    "then")
              .Register(registry_)},
      snapshot_failures_family_{
          prometheus::BuildCounter()
              .Name("memgraph_snapshot_failures_total")
              .Help("Snapshots that failed, by reason: no_space or write_error. Rarely, an aborted "
                    "snapshot counts as write_error")
              .Register(registry_)},
      db_memory_tracked_family_{prometheus::BuildGauge()
                                    .Name("memgraph_db_memory_tracked_bytes")
                                    .Help("Total tracked memory usage of the database in bytes")
                                    .Register(registry_)},
      db_peak_memory_tracked_family_{prometheus::BuildGauge()
                                         .Name("memgraph_db_peak_memory_tracked_bytes")
                                         .Help("Peak tracked memory usage of the database in bytes")
                                         .Register(registry_)},
      db_storage_memory_tracked_family_{prometheus::BuildGauge()
                                            .Name("memgraph_db_storage_memory_tracked_bytes")
                                            .Help("Storage memory usage of the database in bytes")
                                            .Register(registry_)},
      db_embedding_memory_tracked_family_{prometheus::BuildGauge()
                                              .Name("memgraph_db_embedding_memory_tracked_bytes")
                                              .Help("Embedding memory usage of the database in bytes")
                                              .Register(registry_)},
      db_query_memory_tracked_family_{prometheus::BuildGauge()
                                          .Name("memgraph_db_query_memory_tracked_bytes")
                                          .Help("Query memory usage of the database in bytes")
                                          .Register(registry_)},
      active_transactions_family_{prometheus::BuildGauge()
                                      .Name("memgraph_active_transactions")
                                      .Help("Number of active transactions")
                                      .Register(registry_)},
      committed_transactions_family_{prometheus::BuildCounter()
                                         .Name("memgraph_committed_transactions_total")
                                         .Help("Total number of committed transactions")
                                         .Register(registry_)},
      rolled_back_transactions_family_{prometheus::BuildCounter()
                                           .Name("memgraph_rolled_back_transactions_total")
                                           .Help("Total number of rolled back transactions")
                                           .Register(registry_)},
      failed_query_family_{prometheus::BuildCounter()
                               .Name("memgraph_failed_queries_total")
                               .Help("Total number of failed queries")
                               .Register(registry_)},
      read_query_family_{prometheus::BuildCounter()
                             .Name("memgraph_read_queries_total")
                             .Help("Total number of read queries")
                             .Register(registry_)},
      write_query_family_{prometheus::BuildCounter()
                              .Name("memgraph_write_queries_total")
                              .Help("Total number of write queries")
                              .Register(registry_)},
      read_write_query_family_{prometheus::BuildCounter()
                                   .Name("memgraph_read_write_queries_total")
                                   .Help("Total number of read-write queries")
                                   .Register(registry_)},
      // Operators
      once_operator_family_{prometheus::BuildCounter()
                                .Name("memgraph_once_operator_total")
                                .Help("Number of times Once operator was used")
                                .Register(registry_)},
      create_node_operator_family_{prometheus::BuildCounter()
                                       .Name("memgraph_create_node_operator_total")
                                       .Help("Number of times CreateNode operator was used")
                                       .Register(registry_)},
      create_expand_operator_family_{prometheus::BuildCounter()
                                         .Name("memgraph_create_expand_operator_total")
                                         .Help("Number of times CreateExpand operator was used")
                                         .Register(registry_)},
      scan_all_operator_family_{prometheus::BuildCounter()
                                    .Name("memgraph_scan_all_operator_total")
                                    .Help("Number of times ScanAll operator was used")
                                    .Register(registry_)},
      scan_all_by_label_operator_family_{prometheus::BuildCounter()
                                             .Name("memgraph_scan_all_by_label_operator_total")
                                             .Help("Number of times ScanAllByLabel operator was used")
                                             .Register(registry_)},
      scan_all_by_label_properties_operator_family_{
          prometheus::BuildCounter()
              .Name("memgraph_scan_all_by_label_properties_operator_total")
              .Help("Number of times ScanAllByLabelProperties operator was used")
              .Register(registry_)},
      scan_all_by_id_operator_family_{prometheus::BuildCounter()
                                          .Name("memgraph_scan_all_by_id_operator_total")
                                          .Help("Number of times ScanAllById operator was used")
                                          .Register(registry_)},
      scan_all_by_edge_operator_family_{prometheus::BuildCounter()
                                            .Name("memgraph_scan_all_by_edge_operator_total")
                                            .Help("Number of times ScanAllByEdge operator was used")
                                            .Register(registry_)},
      scan_all_by_edge_type_operator_family_{prometheus::BuildCounter()
                                                 .Name("memgraph_scan_all_by_edge_type_operator_total")
                                                 .Help("Number of times ScanAllByEdgeType operator was used")
                                                 .Register(registry_)},
      scan_all_by_edge_type_property_operator_family_{
          prometheus::BuildCounter()
              .Name("memgraph_scan_all_by_edge_type_property_operator_total")
              .Help("Number of times ScanAllByEdgeTypeProperty operator was used")
              .Register(registry_)},
      scan_all_by_edge_property_operator_family_{prometheus::BuildCounter()
                                                     .Name("memgraph_scan_all_by_edge_property_operator_total")
                                                     .Help("Number of times ScanAllByEdgeProperty operator was used")
                                                     .Register(registry_)},
      scan_all_by_edge_id_operator_family_{prometheus::BuildCounter()
                                               .Name("memgraph_scan_all_by_edge_id_operator_total")
                                               .Help("Number of times ScanAllByEdgeId operator was used")
                                               .Register(registry_)},
      scan_all_by_vertex_property_operator_family_{
          prometheus::BuildCounter()
              .Name("memgraph_scan_all_by_vertex_property_operator_total")
              .Help("Number of times ScanAllByVertexProperty operator was used")
              .Register(registry_)},
      scan_all_by_point_distance_operator_family_{prometheus::BuildCounter()
                                                      .Name("memgraph_scan_all_by_point_distance_operator_total")
                                                      .Help("Number of times ScanAllByPointDistance operator was used")
                                                      .Register(registry_)},
      scan_all_by_point_withinbbox_operator_family_{
          prometheus::BuildCounter()
              .Name("memgraph_scan_all_by_point_withinbbox_operator_total")
              .Help("Number of times ScanAllByPointWithinbbox operator was used")
              .Register(registry_)},
      expand_operator_family_{prometheus::BuildCounter()
                                  .Name("memgraph_expand_operator_total")
                                  .Help("Number of times Expand operator was used")
                                  .Register(registry_)},
      expand_variable_operator_family_{prometheus::BuildCounter()
                                           .Name("memgraph_expand_variable_operator_total")
                                           .Help("Number of times ExpandVariable operator was used")
                                           .Register(registry_)},
      construct_named_path_operator_family_{prometheus::BuildCounter()
                                                .Name("memgraph_construct_named_path_operator_total")
                                                .Help("Number of times ConstructNamedPath operator was used")
                                                .Register(registry_)},
      filter_operator_family_{prometheus::BuildCounter()
                                  .Name("memgraph_filter_operator_total")
                                  .Help("Number of times Filter operator was used")
                                  .Register(registry_)},
      produce_operator_family_{prometheus::BuildCounter()
                                   .Name("memgraph_produce_operator_total")
                                   .Help("Number of times Produce operator was used")
                                   .Register(registry_)},
      delete_operator_family_{prometheus::BuildCounter()
                                  .Name("memgraph_delete_operator_total")
                                  .Help("Number of times Delete operator was used")
                                  .Register(registry_)},
      set_property_operator_family_{prometheus::BuildCounter()
                                        .Name("memgraph_set_property_operator_total")
                                        .Help("Number of times SetProperty operator was used")
                                        .Register(registry_)},
      set_properties_operator_family_{prometheus::BuildCounter()
                                          .Name("memgraph_set_properties_operator_total")
                                          .Help("Number of times SetProperties operator was used")
                                          .Register(registry_)},
      set_labels_operator_family_{prometheus::BuildCounter()
                                      .Name("memgraph_set_labels_operator_total")
                                      .Help("Number of times SetLabels operator was used")
                                      .Register(registry_)},
      remove_property_operator_family_{prometheus::BuildCounter()
                                           .Name("memgraph_remove_property_operator_total")
                                           .Help("Number of times RemoveProperty operator was used")
                                           .Register(registry_)},
      remove_labels_operator_family_{prometheus::BuildCounter()
                                         .Name("memgraph_remove_labels_operator_total")
                                         .Help("Number of times RemoveLabels operator was used")
                                         .Register(registry_)},
      edge_uniqueness_filter_operator_family_{prometheus::BuildCounter()
                                                  .Name("memgraph_edge_uniqueness_filter_operator_total")
                                                  .Help("Number of times EdgeUniquenessFilter operator was used")
                                                  .Register(registry_)},
      empty_result_operator_family_{prometheus::BuildCounter()
                                        .Name("memgraph_empty_result_operator_total")
                                        .Help("Number of times EmptyResult operator was used")
                                        .Register(registry_)},
      accumulate_operator_family_{prometheus::BuildCounter()
                                      .Name("memgraph_accumulate_operator_total")
                                      .Help("Number of times Accumulate operator was used")
                                      .Register(registry_)},
      aggregate_operator_family_{prometheus::BuildCounter()
                                     .Name("memgraph_aggregate_operator_total")
                                     .Help("Number of times Aggregate operator was used")
                                     .Register(registry_)},
      skip_operator_family_{prometheus::BuildCounter()
                                .Name("memgraph_skip_operator_total")
                                .Help("Number of times Skip operator was used")
                                .Register(registry_)},
      limit_operator_family_{prometheus::BuildCounter()
                                 .Name("memgraph_limit_operator_total")
                                 .Help("Number of times Limit operator was used")
                                 .Register(registry_)},
      order_by_operator_family_{prometheus::BuildCounter()
                                    .Name("memgraph_order_by_operator_total")
                                    .Help("Number of times OrderBy operator was used")
                                    .Register(registry_)},
      merge_operator_family_{prometheus::BuildCounter()
                                 .Name("memgraph_merge_operator_total")
                                 .Help("Number of times Merge operator was used")
                                 .Register(registry_)},
      optional_operator_family_{prometheus::BuildCounter()
                                    .Name("memgraph_optional_operator_total")
                                    .Help("Number of times Optional operator was used")
                                    .Register(registry_)},
      unwind_operator_family_{prometheus::BuildCounter()
                                  .Name("memgraph_unwind_operator_total")
                                  .Help("Number of times Unwind operator was used")
                                  .Register(registry_)},
      cardinality_scale_operator_family_{prometheus::BuildCounter()
                                             .Name("memgraph_cardinality_scale_operator_total")
                                             .Help("Number of times CardinalityScale operator was used")
                                             .Register(registry_)},
      distinct_operator_family_{prometheus::BuildCounter()
                                    .Name("memgraph_distinct_operator_total")
                                    .Help("Number of times Distinct operator was used")
                                    .Register(registry_)},
      union_operator_family_{prometheus::BuildCounter()
                                 .Name("memgraph_union_operator_total")
                                 .Help("Number of times Union operator was used")
                                 .Register(registry_)},
      cartesian_operator_family_{prometheus::BuildCounter()
                                     .Name("memgraph_cartesian_operator_total")
                                     .Help("Number of times Cartesian operator was used")
                                     .Register(registry_)},
      call_procedure_operator_family_{prometheus::BuildCounter()
                                          .Name("memgraph_call_procedure_operator_total")
                                          .Help("Number of times CallProcedure operator was used")
                                          .Register(registry_)},
      foreach_operator_family_{prometheus::BuildCounter()
                                   .Name("memgraph_foreach_operator_total")
                                   .Help("Number of times Foreach operator was used")
                                   .Register(registry_)},
      evaluate_pattern_filter_operator_family_{prometheus::BuildCounter()
                                                   .Name("memgraph_evaluate_pattern_filter_operator_total")
                                                   .Help("Number of times EvaluatePatternFilter operator was used")
                                                   .Register(registry_)},
      apply_operator_family_{prometheus::BuildCounter()
                                 .Name("memgraph_apply_operator_total")
                                 .Help("Number of times Apply operator was used")
                                 .Register(registry_)},
      indexed_join_operator_family_{prometheus::BuildCounter()
                                        .Name("memgraph_indexed_join_operator_total")
                                        .Help("Number of times IndexedJoin operator was used")
                                        .Register(registry_)},
      hash_join_operator_family_{prometheus::BuildCounter()
                                     .Name("memgraph_hash_join_operator_total")
                                     .Help("Number of times HashJoin operator was used")
                                     .Register(registry_)},
      roll_up_apply_operator_family_{prometheus::BuildCounter()
                                         .Name("memgraph_roll_up_apply_operator_total")
                                         .Help("Number of times RollUpApply operator was used")
                                         .Register(registry_)},
      conditional_operator_family_{prometheus::BuildCounter()
                                       .Name("memgraph_conditional_operator_total")
                                       .Help("Number of times Conditional operator was used")
                                       .Register(registry_)},
      periodic_commit_operator_family_{prometheus::BuildCounter()
                                           .Name("memgraph_periodic_commit_operator_total")
                                           .Help("Number of times PeriodicCommit operator was used")
                                           .Register(registry_)},
      periodic_subquery_operator_family_{prometheus::BuildCounter()
                                             .Name("memgraph_periodic_subquery_operator_total")
                                             .Help("Number of times PeriodicSubquery operator was used")
                                             .Register(registry_)},
      set_nested_property_operator_family_{prometheus::BuildCounter()
                                               .Name("memgraph_set_nested_property_operator_total")
                                               .Help("Number of times SetNestedProperty operator was used")
                                               .Register(registry_)},
      remove_nested_property_operator_family_{prometheus::BuildCounter()
                                                  .Name("memgraph_remove_nested_property_operator_total")
                                                  .Help("Number of times RemoveNestedProperty operator was used")
                                                  .Register(registry_)},
      // Index
      active_label_indices_family_{prometheus::BuildGauge()
                                       .Name("memgraph_active_label_indices")
                                       .Help("Number of active label indices")
                                       .Register(registry_)},
      active_label_property_indices_family_{prometheus::BuildGauge()
                                                .Name("memgraph_active_label_property_indices")
                                                .Help("Number of active label property indices")
                                                .Register(registry_)},
      active_edge_type_indices_family_{prometheus::BuildGauge()
                                           .Name("memgraph_active_edge_type_indices")
                                           .Help("Number of active edge type indices")
                                           .Register(registry_)},
      active_edge_type_property_indices_family_{prometheus::BuildGauge()
                                                    .Name("memgraph_active_edge_type_property_indices")
                                                    .Help("Number of active edge type property indices")
                                                    .Register(registry_)},
      active_edge_property_indices_family_{prometheus::BuildGauge()
                                               .Name("memgraph_active_edge_property_indices")
                                               .Help("Number of active edge property indices")
                                               .Register(registry_)},
      active_vertex_property_indices_family_{prometheus::BuildGauge()
                                                 .Name("memgraph_active_vertex_property_indices")
                                                 .Help("Number of active vertex property indices")
                                                 .Register(registry_)},
      active_point_indices_family_{prometheus::BuildGauge()
                                       .Name("memgraph_active_point_indices")
                                       .Help("Number of active point indices")
                                       .Register(registry_)},
      active_text_indices_family_{prometheus::BuildGauge()
                                      .Name("memgraph_active_text_indices")
                                      .Help("Number of active text indices")
                                      .Register(registry_)},
      active_text_edge_indices_family_{prometheus::BuildGauge()
                                           .Name("memgraph_active_text_edge_indices")
                                           .Help("Number of active text edge indices")
                                           .Register(registry_)},
      active_vector_indices_family_{prometheus::BuildGauge()
                                        .Name("memgraph_active_vector_indices")
                                        .Help("Number of active vector indices")
                                        .Register(registry_)},
      active_vector_edge_indices_family_{prometheus::BuildGauge()
                                             .Name("memgraph_active_vector_edge_indices")
                                             .Help("Number of active vector edge indices")
                                             .Register(registry_)},
      // Constraint
      active_existence_constraints_family_{prometheus::BuildGauge()
                                               .Name("memgraph_active_existence_constraints")
                                               .Help("Number of active existence constraints")
                                               .Register(registry_)},
      active_unique_constraints_family_{prometheus::BuildGauge()
                                            .Name("memgraph_active_unique_constraints")
                                            .Help("Number of active unique constraints")
                                            .Register(registry_)},
      active_type_constraints_family_{prometheus::BuildGauge()
                                          .Name("memgraph_active_type_constraints")
                                          .Help("Number of active type constraints")
                                          .Register(registry_)},
      // Stream
      streams_created_family_{prometheus::BuildCounter()
                                  .Name("memgraph_streams_created_total")
                                  .Help("Number of streams created")
                                  .Register(registry_)},
      messages_consumed_family_{prometheus::BuildCounter()
                                    .Name("memgraph_messages_consumed_total")
                                    .Help("Number of consumed streamed messages")
                                    .Register(registry_)},
      // Trigger
      triggers_created_family_{prometheus::BuildCounter()
                                   .Name("memgraph_triggers_created_total")
                                   .Help("Number of triggers created")
                                   .Register(registry_)},
      triggers_executed_family_{prometheus::BuildCounter()
                                    .Name("memgraph_triggers_executed_total")
                                    .Help("Number of triggers executed")
                                    .Register(registry_)},
      // Session
      active_sessions_family_{prometheus::BuildGauge()
                                  .Name("memgraph_active_sessions")
                                  .Help("Number of active connections")
                                  .Register(registry_)},
      active_bolt_sessions_family_{prometheus::BuildGauge()
                                       .Name("memgraph_active_bolt_sessions")
                                       .Help("Number of active Bolt connections")
                                       .Register(registry_)},
      active_tcp_sessions_family_{prometheus::BuildGauge()
                                      .Name("memgraph_active_tcp_sessions")
                                      .Help("Number of active TCP connections")
                                      .Register(registry_)},
      active_ssl_sessions_family_{prometheus::BuildGauge()
                                      .Name("memgraph_active_ssl_sessions")
                                      .Help("Number of active SSL connections")
                                      .Register(registry_)},
      active_websocket_sessions_family_{prometheus::BuildGauge()
                                            .Name("memgraph_active_websocket_sessions")
                                            .Help("Number of active WebSocket connections")
                                            .Register(registry_)},
      bolt_messages_family_{prometheus::BuildCounter()
                                .Name("memgraph_bolt_messages_total")
                                .Help("Number of Bolt messages sent")
                                .Register(registry_)},
      failed_prepare_family_{prometheus::BuildCounter()
                                 .Name("memgraph_failed_prepares_total")
                                 .Help("Total number of failed query preparations")
                                 .Register(registry_)},
      failed_pull_family_{prometheus::BuildCounter()
                              .Name("memgraph_failed_pulls_total")
                              .Help("Total number of failed query pulls")
                              .Register(registry_)},
      successful_query_family_{prometheus::BuildCounter()
                                   .Name("memgraph_successful_queries_total")
                                   .Help("Total number of successful queries")
                                   .Register(registry_)},
      write_write_conflicts_family_{prometheus::BuildCounter()
                                        .Name("memgraph_write_write_conflicts_total")
                                        .Help("Total number of write-write conflicts")
                                        .Register(registry_)},
      transient_errors_family_{prometheus::BuildCounter()
                                   .Name("memgraph_transient_errors_total")
                                   .Help("Total number of transient errors")
                                   .Register(registry_)},
      aborted_queries_family_{
          prometheus::BuildCounter()
              .Name("memgraph_aborted_queries_total")
              .Help("Number of queries aborted, by reason. A memory limit hit inside a procedure counts as a failure.")
              .Register(registry_)},
      replication_failures_family_{prometheus::BuildCounter()
                                       .Name("memgraph_replication_failures_total")
                                       .Help("Number of commits a replica did not confirm, by replica, what happened "
                                             "to the transaction, and why; a commit counts once per such replica")
                                       .Register(registry_)},
      unreleased_delta_objects_family_{prometheus::BuildGauge()
                                           .Name("memgraph_unreleased_delta_objects")
                                           .Help("Total number of unreleased delta objects in memory")
                                           .Register(registry_)},
      // TTL
      deleted_nodes_family_{prometheus::BuildCounter()
                                .Name("memgraph_deleted_nodes_total")
                                .Help("Number of nodes deleted via TTL")
                                .Register(registry_)},
      deleted_edges_family_{prometheus::BuildCounter()
                                .Name("memgraph_deleted_edges_total")
                                .Help("Number of edges deleted via TTL")
                                .Register(registry_)},
      // SchemaInfo
      show_schema_family_{prometheus::BuildCounter()
                              .Name("memgraph_show_schema_total")
                              .Help("Number of times SHOW SCHEMA INFO was called")
                              .Register(registry_)},
      show_storage_info_family_{prometheus::BuildCounter()
                                    .Name("memgraph_show_storage_info_total")
                                    .Help("Number of times SHOW STORAGE INFO was called")
                                    .Register(registry_)},
      // Memory (global)
      memory_res_family_{prometheus::BuildGauge()
                             .Name("memgraph_memory_res_bytes")
                             .Help("Resident memory usage of the process in bytes")
                             .Register(registry_)},
      peak_memory_res_family_{prometheus::BuildGauge()
                                  .Name("memgraph_peak_memory_res_bytes")
                                  .Help("Peak resident memory usage in bytes")
                                  .Register(registry_)},
      // Hot/cold databases (global)
      database_suspends_family_{prometheus::BuildCounter()
                                    .Name("memgraph_database_suspends_total")
                                    .Help("Number of successful database SUSPEND operations")
                                    .Register(registry_)},
      database_resumes_family_{prometheus::BuildCounter()
                                   .Name("memgraph_database_resumes_total")
                                   .Help("Number of successful database RESUME operations")
                                   .Register(registry_)},
      cold_databases_family_{prometheus::BuildGauge()
                                 .Name("memgraph_cold_databases")
                                 .Help("Current number of suspended (cold) databases")
                                 .Register(registry_)},
      workers_family_{prometheus::BuildGauge()
                          .Name("memgraph_workers")
                          .Help("Worker threads that run client queries (--bolt-num-workers)")
                          .Register(registry_)},
      workers_busy_family_{prometheus::BuildGauge()
                               .Name("memgraph_workers_busy")
                               .Help("Worker threads running a query now, including queries waiting on a lock")
                               .Register(registry_)},
      worker_queue_length_family_{prometheus::BuildGauge()
                                      .Name("memgraph_worker_queue_length")
                                      .Help("Tasks queued on worker threads, including parallel query subtasks")
                                      .Register(registry_)},
      process_start_time_family_{prometheus::BuildGauge()
                                     .Name("process_start_time_seconds")
                                     .Help("Start time of the process since the Unix epoch, in seconds")
                                     .Register(registry_)},
      database_suspend_latency_family_{prometheus::BuildHistogram()
                                           .Name("memgraph_database_suspend_latency_seconds")
                                           .Help("Latency of a successful database SUSPEND in seconds")
                                           .Register(registry_)},
      database_resume_latency_family_{prometheus::BuildHistogram()
                                          .Name("memgraph_database_resume_latency_seconds")
                                          .Help("Latency of a successful database RESUME in seconds")
                                          .Register(registry_)},
#ifdef MG_ENTERPRISE
      versioning_branches_created_family_{
          prometheus::BuildCounter()
              .Name("memgraph_versioning_branches_created_total")
              .Help("Total number of branches created, not counting those restored at startup")
              .Register(registry_)},
      versioning_branches_dropped_family_{prometheus::BuildCounter()
                                              .Name("memgraph_versioning_branches_dropped_total")
                                              .Help("Total number of branches dropped, including automatic drops; "
                                                    "branches removed with their database are not counted")
                                              .Register(registry_)},
      versioning_active_branches_family_{prometheus::BuildGauge()
                                             .Name("memgraph_versioning_active_branches")
                                             .Help("Current number of live and unavailable branches of loaded "
                                                   "databases; hidden branches are not counted")
                                             .Register(registry_)},
      versioning_active_sessions_family_{prometheus::BuildGauge()
                                             .Name("memgraph_versioning_active_sessions")
                                             .Help("Current number of sessions checked out on a branch")
                                             .Register(registry_)},
#endif
      // HighAvailability counters
      successful_failovers_family_{prometheus::BuildCounter()
                                       .Name("memgraph_successful_failovers_total")
                                       .Help("Number of successful failovers")
                                       .Register(registry_)},
      raft_failed_failovers_family_{prometheus::BuildCounter()
                                        .Name("memgraph_raft_failed_failovers_total")
                                        .Help("Number of failed failovers due to Raft")
                                        .Register(registry_)},
      no_alive_instance_failed_failovers_family_{prometheus::BuildCounter()
                                                     .Name("memgraph_no_alive_instance_failed_failovers_total")
                                                     .Help("Number of failed failovers due to no alive instance")
                                                     .Register(registry_)},
      become_leader_success_family_{prometheus::BuildCounter()
                                        .Name("memgraph_become_leader_success_total")
                                        .Help("Number of times coordinator became leader successfully")
                                        .Register(registry_)},
      failed_to_become_leader_family_{prometheus::BuildCounter()
                                          .Name("memgraph_failed_to_become_leader_total")
                                          .Help("Number of times coordinator failed to become leader")
                                          .Register(registry_)},
      show_instance_family_{prometheus::BuildCounter()
                                .Name("memgraph_show_instance_total")
                                .Help("Number of times SHOW INSTANCE was called")
                                .Register(registry_)},
      show_instances_family_{prometheus::BuildCounter()
                                 .Name("memgraph_show_instances_total")
                                 .Help("Number of times SHOW INSTANCES was called")
                                 .Register(registry_)},
      demote_instance_family_{prometheus::BuildCounter()
                                  .Name("memgraph_demote_instance_total")
                                  .Help("Number of times DEMOTE INSTANCE was called")
                                  .Register(registry_)},
      unregister_repl_instance_family_{prometheus::BuildCounter()
                                           .Name("memgraph_unregister_repl_instance_total")
                                           .Help("Number of times UNREGISTER INSTANCE was called")
                                           .Register(registry_)},
      remove_coord_instance_family_{prometheus::BuildCounter()
                                        .Name("memgraph_remove_coord_instance_total")
                                        .Help("Number of times REMOVE COORDINATOR was called")
                                        .Register(registry_)},
      replica_recovery_success_family_{prometheus::BuildCounter()
                                           .Name("memgraph_replica_recovery_success_total")
                                           .Help("Number of times replica recovery finished successfully")
                                           .Register(registry_)},
      replica_recovery_fail_family_{prometheus::BuildCounter()
                                        .Name("memgraph_replica_recovery_fail_total")
                                        .Help("Number of times replica recovery finished unsuccessfully")
                                        .Register(registry_)},
      replica_recovery_skip_family_{prometheus::BuildCounter()
                                        .Name("memgraph_replica_recovery_skip_total")
                                        .Help("Number of times replica recovery was skipped")
                                        .Register(registry_)},
      state_check_rpc_success_family_{prometheus::BuildCounter()
                                          .Name("memgraph_state_check_rpc_success_total")
                                          .Help("Number of successful StateCheckRpc calls")
                                          .Register(registry_)},
      state_check_rpc_fail_family_{prometheus::BuildCounter()
                                       .Name("memgraph_state_check_rpc_fail_total")
                                       .Help("Number of failed StateCheckRpc calls")
                                       .Register(registry_)},
      unregister_replica_rpc_success_family_{prometheus::BuildCounter()
                                                 .Name("memgraph_unregister_replica_rpc_success_total")
                                                 .Help("Number of successful UnregisterReplicaRpc calls")
                                                 .Register(registry_)},
      unregister_replica_rpc_fail_family_{prometheus::BuildCounter()
                                              .Name("memgraph_unregister_replica_rpc_fail_total")
                                              .Help("Number of failed UnregisterReplicaRpc calls")
                                              .Register(registry_)},
      promote_to_main_rpc_success_family_{prometheus::BuildCounter()
                                              .Name("memgraph_promote_to_main_rpc_success_total")
                                              .Help("Number of successful PromoteToMainRpc calls")
                                              .Register(registry_)},
      promote_to_main_rpc_fail_family_{prometheus::BuildCounter()
                                           .Name("memgraph_promote_to_main_rpc_fail_total")
                                           .Help("Number of failed PromoteToMainRpc calls")
                                           .Register(registry_)},
      demote_main_to_replica_rpc_success_family_{prometheus::BuildCounter()
                                                     .Name("memgraph_demote_main_to_replica_rpc_success_total")
                                                     .Help("Number of successful DemoteMainToReplicaRpc calls")
                                                     .Register(registry_)},
      demote_main_to_replica_rpc_fail_family_{prometheus::BuildCounter()
                                                  .Name("memgraph_demote_main_to_replica_rpc_fail_total")
                                                  .Help("Number of failed DemoteMainToReplicaRpc calls")
                                                  .Register(registry_)},
      register_replica_on_main_rpc_success_family_{prometheus::BuildCounter()
                                                       .Name("memgraph_register_replica_on_main_rpc_success_total")
                                                       .Help("Number of successful RegisterReplicaOnMainRpc calls")
                                                       .Register(registry_)},
      register_replica_on_main_rpc_fail_family_{prometheus::BuildCounter()
                                                    .Name("memgraph_register_replica_on_main_rpc_fail_total")
                                                    .Help("Number of failed RegisterReplicaOnMainRpc calls")
                                                    .Register(registry_)},
      swap_main_uuid_rpc_success_family_{prometheus::BuildCounter()
                                             .Name("memgraph_swap_main_uuid_rpc_success_total")
                                             .Help("Number of successful SwapMainUUIDRpc calls")
                                             .Register(registry_)},
      swap_main_uuid_rpc_fail_family_{prometheus::BuildCounter()
                                          .Name("memgraph_swap_main_uuid_rpc_fail_total")
                                          .Help("Number of failed SwapMainUUIDRpc calls")
                                          .Register(registry_)},
      get_database_histories_rpc_success_family_{prometheus::BuildCounter()
                                                     .Name("memgraph_get_database_histories_rpc_success_total")
                                                     .Help("Number of successful GetDatabaseHistoriesRpc calls")
                                                     .Register(registry_)},
      get_database_histories_rpc_fail_family_{prometheus::BuildCounter()
                                                  .Name("memgraph_get_database_histories_rpc_fail_total")
                                                  .Help("Number of failed GetDatabaseHistoriesRpc calls")
                                                  .Register(registry_)},
      update_data_instance_config_rpc_success_family_{
          prometheus::BuildCounter()
              .Name("memgraph_update_data_instance_config_rpc_success_total")
              .Help("Number of successful UpdateDataInstanceConfigRpc calls")
              .Register(registry_)},
      update_data_instance_config_rpc_fail_family_{prometheus::BuildCounter()
                                                       .Name("memgraph_update_data_instance_config_rpc_fail_total")
                                                       .Help("Number of failed UpdateDataInstanceConfigRpc calls")
                                                       .Register(registry_)},
      // Histograms
      query_execution_latency_family_{prometheus::BuildHistogram()
                                          .Name("memgraph_query_execution_latency_seconds")
                                          .Help("Query execution latency in seconds")
                                          .Register(registry_)},
      query_duration_family_{prometheus::BuildHistogram()
                                 .Name("memgraph_query_duration_seconds")
                                 .Help("Server time per query, from parsing to its last result or commit, by "
                                       "outcome: success, failure, or aborted")
                                 .Register(registry_)},
      snapshot_creation_latency_family_{prometheus::BuildHistogram()
                                            .Name("memgraph_snapshot_creation_latency_seconds")
                                            .Help("Snapshot creation latency in seconds")
                                            .Register(registry_)},
      snapshot_recovery_latency_family_{prometheus::BuildHistogram()
                                            .Name("memgraph_snapshot_recovery_latency_seconds")
                                            .Help("Snapshot recovery latency in seconds")
                                            .Register(registry_)},
      instance_succ_callback_family_{prometheus::BuildHistogram()
                                         .Name("memgraph_instance_succ_callback_seconds")
                                         .Help("Instance success callback latency in seconds")
                                         .Register(registry_)},
      instance_fail_callback_family_{prometheus::BuildHistogram()
                                         .Name("memgraph_instance_fail_callback_seconds")
                                         .Help("Instance failure callback latency in seconds")
                                         .Register(registry_)},
      choose_most_up_to_date_instance_family_{prometheus::BuildHistogram()
                                                  .Name("memgraph_choose_most_up_to_date_instance_seconds")
                                                  .Help("Latency of choosing next main in seconds")
                                                  .Register(registry_)},
      socket_connect_family_{prometheus::BuildHistogram()
                                 .Name("memgraph_socket_connect_seconds")
                                 .Help("Latency of Socket::Connect in seconds")
                                 .Register(registry_)},
      replica_stream_family_{prometheus::BuildHistogram()
                                 .Name("memgraph_replica_stream_seconds")
                                 .Help("Latency of creating replica stream in seconds")
                                 .Register(registry_)},
      data_failover_family_{prometheus::BuildHistogram()
                                .Name("memgraph_data_failover_seconds")
                                .Help("Latency of the failover procedure in seconds")
                                .Register(registry_)},
      start_txn_replication_family_{prometheus::BuildHistogram()
                                        .Name("memgraph_start_txn_replication_seconds")
                                        .Help("Latency of starting txn replication in seconds")
                                        .Register(registry_)},
      finalize_txn_replication_family_{prometheus::BuildHistogram()
                                           .Name("memgraph_finalize_txn_replication_seconds")
                                           .Help("Latency of finishing txn replication in seconds")
                                           .Register(registry_)},
      promote_to_main_rpc_histogram_family_{prometheus::BuildHistogram()
                                                .Name("memgraph_promote_to_main_rpc_seconds")
                                                .Help("Latency of PromoteToMainRpc in seconds")
                                                .Register(registry_)},
      demote_main_to_replica_rpc_histogram_family_{prometheus::BuildHistogram()
                                                       .Name("memgraph_demote_main_to_replica_rpc_seconds")
                                                       .Help("Latency of DemoteMainToReplicaRpc in seconds")
                                                       .Register(registry_)},
      register_replica_on_main_rpc_histogram_family_{prometheus::BuildHistogram()
                                                         .Name("memgraph_register_replica_on_main_rpc_seconds")
                                                         .Help("Latency of RegisterReplicaOnMainRpc in seconds")
                                                         .Register(registry_)},
      unregister_replica_rpc_histogram_family_{prometheus::BuildHistogram()
                                                   .Name("memgraph_unregister_replica_rpc_seconds")
                                                   .Help("Latency of UnregisterReplicaRpc in seconds")
                                                   .Register(registry_)},
      state_check_rpc_histogram_family_{prometheus::BuildHistogram()
                                            .Name("memgraph_state_check_rpc_seconds")
                                            .Help("Latency of StateCheckRpc in seconds")
                                            .Register(registry_)},
      get_database_histories_rpc_histogram_family_{prometheus::BuildHistogram()
                                                       .Name("memgraph_get_database_histories_rpc_seconds")
                                                       .Help("Latency of GetDatabaseHistoriesRpc in seconds")
                                                       .Register(registry_)},
      heartbeat_rpc_family_{prometheus::BuildHistogram()
                                .Name("memgraph_heartbeat_rpc_seconds")
                                .Help("Latency of HeartbeatRpc in seconds")
                                .Register(registry_)},
      prepare_commit_rpc_family_{prometheus::BuildHistogram()
                                     .Name("memgraph_prepare_commit_rpc_seconds")
                                     .Help("Latency of PrepareCommitRpc in seconds")
                                     .Register(registry_)},
      snapshot_rpc_family_{prometheus::BuildHistogram()
                               .Name("memgraph_snapshot_rpc_seconds")
                               .Help("Latency of SnapshotRpc in seconds")
                               .Register(registry_)},
      current_wal_rpc_family_{prometheus::BuildHistogram()
                                  .Name("memgraph_current_wal_rpc_seconds")
                                  .Help("Latency of CurrentWalRpc in seconds")
                                  .Register(registry_)},
      wal_files_rpc_family_{prometheus::BuildHistogram()
                                .Name("memgraph_wal_files_rpc_seconds")
                                .Help("Latency of WalFilesRpc in seconds")
                                .Register(registry_)},
      frequent_heartbeat_rpc_family_{prometheus::BuildHistogram()
                                         .Name("memgraph_frequent_heartbeat_rpc_seconds")
                                         .Help("Latency of FrequentHeartbeatRpc in seconds")
                                         .Register(registry_)},
      system_recovery_rpc_family_{prometheus::BuildHistogram()
                                      .Name("memgraph_system_recovery_rpc_seconds")
                                      .Help("Latency of SystemRecoveryRpc in seconds")
                                      .Register(registry_)},
      update_data_instance_config_rpc_histogram_family_{prometheus::BuildHistogram()
                                                            .Name("memgraph_update_data_instance_config_rpc_seconds")
                                                            .Help("Latency of UpdateDataInstanceConfigRpc in seconds")
                                                            .Register(registry_)},
      get_histories_family_{prometheus::BuildHistogram()
                                .Name("memgraph_get_histories_seconds")
                                .Help("Latency of retrieving instances history in seconds")
                                .Register(registry_)},
      gc_latency_family_{prometheus::BuildHistogram()
                             .Name("memgraph_gc_latency_seconds")
                             .Help("GC execution latency in seconds")
                             .Register(registry_)},
      gc_skiplist_cleanup_latency_family_{prometheus::BuildHistogram()
                                              .Name("memgraph_gc_skiplist_cleanup_latency_seconds")
                                              .Help("GC skiplist cleanup latency in seconds")
                                              .Register(registry_)},
      transaction_begin_family_{prometheus::BuildHistogram()
                                    .Name("memgraph_transaction_begin_seconds")
                                    .Help("Time to start a query's transaction, mostly waiting for the storage "
                                          "access lock and the engine lock")
                                    .Register(registry_)},
      commit_lock_wait_family_{
          prometheus::BuildHistogram()
              .Name("memgraph_commit_lock_wait_seconds")
              .Help("Time a write commit waits to first take the commit locks; on a replica, the wait "
                    "to apply a replicated commit")
              .Register(registry_)},
      commit_family_{prometheus::BuildHistogram()
                         .Name("memgraph_commit_seconds")
                         .Help("Time spent in each write transaction commit attempt, including the WAL write and SYNC "
                               "replicas; on a replica, the time to apply a replicated commit")
                         .Register(registry_)},
      gc_index_sweeps_family_{prometheus::BuildCounter()
                                  .Name("memgraph_gc_index_sweeps_total")
                                  .Help("Individual indexes swept by GC index cleanup")
                                  .Register(registry_)},
      snapshot_throughput_family_{prometheus::BuildHistogram()
                                      .Name("memgraph_snapshot_throughput_bytes_per_second")
                                      .Help("Throughput of snapshot sent to each replica during recovery, in bytes/s")
                                      .Register(registry_)},

      wal_throughput_family_{prometheus::BuildHistogram()
                                 .Name("memgraph_wal_throughput_bytes_per_second")
                                 .Help("Throughput of WAL files sent to each replica during recovery, in bytes/s")
                                 .Register(registry_)},
      build_info_family_{prometheus::BuildGauge()
                             .Name("memgraph_build_info")
                             .Help("Always 1; the labels describe the running build")
                             .Register(registry_)},
      memory_limit_family_{prometheus::BuildGauge()
                               .Name("memgraph_memory_limit_bytes")
                               .Help("Limit on total tracked memory, in bytes; a licence limit lowers it, except an "
                                     "AI_PLATFORM licence, which limits graph memory instead")
                               .Register(registry_)},
      memory_tracked_family_{prometheus::BuildGauge()
                                 .Name("memgraph_memory_tracked_bytes")
                                 .Help("Memory tracked against the memory limit, in bytes")
                                 .Register(registry_)},
      license_expiry_family_{prometheus::BuildGauge()
                                 .Name("memgraph_license_expiry_timestamp_seconds")
                                 .Help("Unix time the licence expires; +Inf if it never expires")
                                 .Register(registry_)},
      memory_limit_bytes_{memory_limit_family_.Add({})},
      memory_tracked_bytes_{memory_tracked_family_.Add({})},
      replication_role_family_{prometheus::BuildGauge()
                                   .Name("memgraph_replication_role")
                                   .Help("1 if the instance's replication role is the `role` label, otherwise 0")
                                   .Register(registry_)},
      accepts_writes_family_{prometheus::BuildGauge()
                                 .Name("memgraph_accepts_writes")
                                 .Help("1 if replication lets this instance accept writes: it is a main, and in HA "
                                       "its writes are enabled. Doesn't reflect licence or storage limits.")
                                 .Register(registry_)},
      registered_replicas_family_{prometheus::BuildGauge()
                                      .Name("memgraph_registered_replicas")
                                      .Help("Number of replicas registered on the main")
                                      .Register(registry_)},
      replica_state_family_{prometheus::BuildGauge()
                                .Name("memgraph_replica_state")
                                .Help("1 if the replica's state on the database, as seen by the main, is the `state` "
                                      "label, otherwise 0. Keeps its last value while the replica's state is busy.")
                                .Register(registry_)},
      replica_txns_behind_family_{prometheus::BuildGauge()
                                      .Name("memgraph_replica_transactions_behind")
                                      .Help("Number of committed transactions the replica is behind the main on "
                                            "the database")
                                      .Register(registry_)},
      main_role_{replication_role_family_.Add({{"role", "main"}})},
      replica_role_{replication_role_family_.Add({{"role", "replica"}})},
      accepts_writes_{accepts_writes_family_.Add({})},
      registered_replicas_{registered_replicas_family_.Add({})}
#ifdef MG_ENTERPRISE
      ,
      instance_up_family_{prometheus::BuildGauge()
                              .Name("memgraph_instance_up")
                              .Help("1 if the instance is up, 0 if down")
                              .Register(registry_)},
      instance_is_leader_family_{prometheus::BuildGauge()
                                     .Name("memgraph_instance_is_leader")
                                     .Help("1 if the instance is the coordinator leader, 0 otherwise")
                                     .Register(registry_)},
      instance_is_main_family_{prometheus::BuildGauge()
                                   .Name("memgraph_instance_is_main")
                                   .Help("1 if the instance is the replication main, 0 otherwise")
                                   .Register(registry_)},
      instance_last_response_seconds_family_{prometheus::BuildGauge()
                                                 .Name("memgraph_instance_last_response_seconds")
                                                 .Help("Seconds since the last successful response from the instance")
                                                 .Register(registry_)},
      raft_term_family_{prometheus::BuildGauge()
                            .Name("memgraph_raft_term")
                            .Help("Current Raft term of this coordinator")
                            .Register(registry_)},
      raft_has_leader_family_{prometheus::BuildGauge()
                                  .Name("memgraph_raft_has_leader")
                                  .Help("1 if this coordinator knows of a Raft leader, 0 otherwise")
                                  .Register(registry_)},
      raft_follower_lag_entries_family_{prometheus::BuildGauge()
                                            .Name("memgraph_raft_follower_lag_entries")
                                            .Help("Raft log entries the follower is behind the leader; reported by "
                                                  "the leader. A new leader reports stale values until each follower "
                                                  "accepts an append")
                                            .Register(registry_)}
#endif
{
  // Populate GlobalMetricHandles — only session, memory, and HA metrics
  prometheus::Labels const no_labels{};

  process_start_time_ = &process_start_time_family_.Add(no_labels);
  process_start_time_->Set(std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count());
  global.active_sessions = &active_sessions_family_.Add(no_labels);
  global.active_bolt_sessions = &active_bolt_sessions_family_.Add(no_labels);
  global.active_tcp_sessions = &active_tcp_sessions_family_.Add(no_labels);
  global.active_ssl_sessions = &active_ssl_sessions_family_.Add(no_labels);
  global.active_websocket_sessions = &active_websocket_sessions_family_.Add(no_labels);
  global.bolt_messages = &bolt_messages_family_.Add(no_labels);

  global.memory_res_bytes = &memory_res_family_.Add(no_labels);
  global.peak_memory_res_bytes = &peak_memory_res_family_.Add(no_labels);

  auto const build = utils::GetBuildInfo();
  build_info_family_.Add({{"version", build.version}, {"build_type", build.build_name}}).Set(1);

  global.database_suspends = &database_suspends_family_.Add(no_labels);
  global.database_resumes = &database_resumes_family_.Add(no_labels);
  global.cold_databases = &cold_databases_family_.Add(no_labels);
  global.database_suspend_latency_seconds = &database_suspend_latency_family_.Add(no_labels, kLatencyBuckets);
  global.database_resume_latency_seconds = &database_resume_latency_family_.Add(no_labels, kLatencyBuckets);
#ifdef MG_ENTERPRISE
  global.versioning_branches_created = &versioning_branches_created_family_.Add(no_labels);
  global.versioning_branches_dropped = &versioning_branches_dropped_family_.Add(no_labels);
  global.versioning_active_branches = &versioning_active_branches_family_.Add(no_labels);
  global.versioning_active_sessions = &versioning_active_sessions_family_.Add(no_labels);
#endif
  // No-db fallback counters: same family as per-db, but with no database label.
  // Incremented only when a query fires outside any database context.
  global.transient_errors = &transient_errors_family_.Add(no_labels);
  global.aborted_queries = AddLabelledCounters(aborted_queries_family_, no_labels, "reason", kAbortedQueryReasons);
  global.query_duration_seconds = AddQueryDurations(query_duration_family_, no_labels);
  global.failed_query = &failed_query_family_.Add(no_labels);
  global.failed_prepare = &failed_prepare_family_.Add(no_labels);
  global.failed_pull = &failed_pull_family_.Add(no_labels);
  global.successful_query = &successful_query_family_.Add(no_labels);
  global.read_query = &read_query_family_.Add(no_labels);
  global.write_query = &write_query_family_.Add(no_labels);
  global.read_write_query = &read_write_query_family_.Add(no_labels);

  global.successful_failovers = &successful_failovers_family_.Add(no_labels);
  global.raft_failed_failovers = &raft_failed_failovers_family_.Add(no_labels);
  global.no_alive_instance_failed_failovers = &no_alive_instance_failed_failovers_family_.Add(no_labels);
  global.become_leader_success = &become_leader_success_family_.Add(no_labels);
  global.failed_to_become_leader = &failed_to_become_leader_family_.Add(no_labels);
  global.show_instance = &show_instance_family_.Add(no_labels);
  global.show_instances = &show_instances_family_.Add(no_labels);
  global.demote_instance = &demote_instance_family_.Add(no_labels);
  global.unregister_repl_instance = &unregister_repl_instance_family_.Add(no_labels);
  global.remove_coord_instance = &remove_coord_instance_family_.Add(no_labels);
  global.state_check_rpc_success = &state_check_rpc_success_family_.Add(no_labels);
  global.state_check_rpc_fail = &state_check_rpc_fail_family_.Add(no_labels);
  global.unregister_replica_rpc_success = &unregister_replica_rpc_success_family_.Add(no_labels);
  global.unregister_replica_rpc_fail = &unregister_replica_rpc_fail_family_.Add(no_labels);
  global.promote_to_main_rpc_success = &promote_to_main_rpc_success_family_.Add(no_labels);
  global.promote_to_main_rpc_fail = &promote_to_main_rpc_fail_family_.Add(no_labels);
  global.demote_main_to_replica_rpc_success = &demote_main_to_replica_rpc_success_family_.Add(no_labels);
  global.demote_main_to_replica_rpc_fail = &demote_main_to_replica_rpc_fail_family_.Add(no_labels);
  global.register_replica_on_main_rpc_success = &register_replica_on_main_rpc_success_family_.Add(no_labels);
  global.register_replica_on_main_rpc_fail = &register_replica_on_main_rpc_fail_family_.Add(no_labels);
  global.swap_main_uuid_rpc_success = &swap_main_uuid_rpc_success_family_.Add(no_labels);
  global.swap_main_uuid_rpc_fail = &swap_main_uuid_rpc_fail_family_.Add(no_labels);
  global.get_database_histories_rpc_success = &get_database_histories_rpc_success_family_.Add(no_labels);
  global.get_database_histories_rpc_fail = &get_database_histories_rpc_fail_family_.Add(no_labels);
  global.update_data_instance_config_rpc_success = &update_data_instance_config_rpc_success_family_.Add(no_labels);
  global.update_data_instance_config_rpc_fail = &update_data_instance_config_rpc_fail_family_.Add(no_labels);

  global.instance_succ_callback_seconds = &instance_succ_callback_family_.Add(no_labels, kLatencyBuckets);
  global.instance_fail_callback_seconds = &instance_fail_callback_family_.Add(no_labels, kLatencyBuckets);
  global.choose_most_up_to_date_instance_seconds =
      &choose_most_up_to_date_instance_family_.Add(no_labels, kLatencyBuckets);
  global.socket_connect_seconds = &socket_connect_family_.Add(no_labels, kLatencyBuckets);
  global.data_failover_seconds = &data_failover_family_.Add(no_labels, kLatencyBuckets);
  global.promote_to_main_rpc_seconds = &promote_to_main_rpc_histogram_family_.Add(no_labels, kLatencyBuckets);
  global.demote_main_to_replica_rpc_seconds =
      &demote_main_to_replica_rpc_histogram_family_.Add(no_labels, kLatencyBuckets);
  global.register_replica_on_main_rpc_seconds =
      &register_replica_on_main_rpc_histogram_family_.Add(no_labels, kLatencyBuckets);
  global.unregister_replica_rpc_seconds = &unregister_replica_rpc_histogram_family_.Add(no_labels, kLatencyBuckets);
  global.get_database_histories_rpc_seconds =
      &get_database_histories_rpc_histogram_family_.Add(no_labels, kLatencyBuckets);
  global.update_data_instance_config_rpc_seconds =
      &update_data_instance_config_rpc_histogram_family_.Add(no_labels, kLatencyBuckets);
  global.get_histories_seconds = &get_histories_family_.Add(no_labels, kLatencyBuckets);

  // StorageInfo global/system level (no-db fallback, same family as per-db)
  global.show_storage_info = &show_storage_info_family_.Add(no_labels);
}

void PrometheusMetrics::SetTransactionAgeResolver(TransactionAgeResolver resolver) {
  transaction_age_resolver_ = std::move(resolver);
}

void PrometheusMetrics::SetWorkerPoolResolver(WorkerPoolResolver resolver) {
  worker_pool_resolver_ = std::move(resolver);
  workers_ = &workers_family_.Add({});
  workers_busy_ = &workers_busy_family_.Add({});
  worker_queue_length_ = &worker_queue_length_family_.Add({});
}

void PrometheusMetrics::SetStorageSnapshotResolver(StorageSnapshotResolver resolver) {
  storage_snapshot_resolver_ = std::move(resolver);
}

void PrometheusMetrics::SetReplicationHealthResolver(ReplicationHealthResolver resolver) {
  replication_health_resolver_ = std::move(resolver);
}

#ifdef MG_ENTERPRISE
void PrometheusMetrics::SetInstanceStatusResolver(InstanceStatusResolver resolver) {
  instance_status_resolver_ = std::move(resolver);
}

void PrometheusMetrics::SetRaftStatusResolver(RaftStatusResolver resolver) {
  raft_status_resolver_ = std::move(resolver);
}
#endif

StorageSnapshot PrometheusMetrics::ResolveStorageSnapshot(utils::UUID const &uuid) const {
  if (storage_snapshot_resolver_) {
    if (auto const snap = storage_snapshot_resolver_(uuid)) return *snap;
  }
  return StorageSnapshot{};
}

PrometheusMetrics::Registration PrometheusMetrics::AddDatabase(utils::UUID const &uuid, std::string_view name) {
  std::lock_guard const lock{databases_.mutex};

  auto const existing =
      r::find_if(databases_.entries, [&uuid, name](auto const &e) { return e.uuid == uuid && e.db_name == name; });
  if (existing != databases_.entries.end()) {
    ++existing->registrations;
    if (name == dbms::kDefaultDB) {
      default_db_uuid_ = uuid;
    }
    return Registration{this, existing->id, existing->handles};
  }

  auto handles = AddDatabaseUnsafe(uuid, name);
  return Registration{this, databases_.entries.back().id, handles};
}

// Unsafe variants assume the caller already holds databases_.mutex.
DatabaseMetricHandles PrometheusMetrics::CreateHandles(uint64_t entry_id) {
  // Keyed on the entry id alone: a family entry's label set is its map key and so is fixed for the
  // entry's life, whereas a database's name and uuid can both change. CollectForScrape substitutes the
  // current ones.
  prometheus::Labels const labels{{kEntryLabel, std::to_string(entry_id)}};
  return DatabaseMetricHandles{
      .entry_id = entry_id,
      .vertex_count = {&vertex_count_family_.Add(labels)},
      .edge_count = {&edge_count_family_.Add(labels)},
      .disk_usage_bytes = {&disk_usage_family_.Add(labels)},
      .snapshot_running_seconds = {&snapshot_running_seconds_family_.Add(labels)},
      .gc_running_seconds = {&gc_running_seconds_family_.Add(labels)},
      .longest_transaction_seconds = {&longest_transaction_seconds_family_.Add(labels)},
      .last_snapshot_timestamp_seconds = {&last_snapshot_timestamp_seconds_family_.Add(labels)},
      .snapshot_failures_no_space = {&snapshot_failures_family_.Add(
          {{kEntryLabel, std::to_string(entry_id)}, {"reason", "no_space"}})},
      .snapshot_failures_write_error = {&snapshot_failures_family_.Add(
          {{kEntryLabel, std::to_string(entry_id)}, {"reason", "write_error"}})},
      .db_memory_tracked_bytes = {&db_memory_tracked_family_.Add(labels)},
      .db_peak_memory_tracked_bytes = {&db_peak_memory_tracked_family_.Add(labels)},
      .db_storage_memory_tracked_bytes = {&db_storage_memory_tracked_family_.Add(labels)},
      .db_embedding_memory_tracked_bytes = {&db_embedding_memory_tracked_family_.Add(labels)},
      .db_query_memory_tracked_bytes = {&db_query_memory_tracked_family_.Add(labels)},
      .once_operator = {&once_operator_family_.Add(labels)},
      .create_node_operator = {&create_node_operator_family_.Add(labels)},
      .create_expand_operator = {&create_expand_operator_family_.Add(labels)},
      .scan_all_operator = {&scan_all_operator_family_.Add(labels)},
      .scan_all_by_label_operator = {&scan_all_by_label_operator_family_.Add(labels)},
      .scan_all_by_label_properties_operator = {&scan_all_by_label_properties_operator_family_.Add(labels)},
      .scan_all_by_id_operator = {&scan_all_by_id_operator_family_.Add(labels)},
      .scan_all_by_edge_operator = {&scan_all_by_edge_operator_family_.Add(labels)},
      .scan_all_by_edge_type_operator = {&scan_all_by_edge_type_operator_family_.Add(labels)},
      .scan_all_by_edge_type_property_operator = {&scan_all_by_edge_type_property_operator_family_.Add(labels)},
      .scan_all_by_edge_property_operator = {&scan_all_by_edge_property_operator_family_.Add(labels)},
      .scan_all_by_edge_id_operator = {&scan_all_by_edge_id_operator_family_.Add(labels)},
      .scan_all_by_vertex_property_operator = {&scan_all_by_vertex_property_operator_family_.Add(labels)},
      .scan_all_by_point_distance_operator = {&scan_all_by_point_distance_operator_family_.Add(labels)},
      .scan_all_by_point_withinbbox_operator = {&scan_all_by_point_withinbbox_operator_family_.Add(labels)},
      .expand_operator = {&expand_operator_family_.Add(labels)},
      .expand_variable_operator = {&expand_variable_operator_family_.Add(labels)},
      .construct_named_path_operator = {&construct_named_path_operator_family_.Add(labels)},
      .filter_operator = {&filter_operator_family_.Add(labels)},
      .produce_operator = {&produce_operator_family_.Add(labels)},
      .delete_operator = {&delete_operator_family_.Add(labels)},
      .set_property_operator = {&set_property_operator_family_.Add(labels)},
      .set_properties_operator = {&set_properties_operator_family_.Add(labels)},
      .set_labels_operator = {&set_labels_operator_family_.Add(labels)},
      .remove_property_operator = {&remove_property_operator_family_.Add(labels)},
      .remove_labels_operator = {&remove_labels_operator_family_.Add(labels)},
      .edge_uniqueness_filter_operator = {&edge_uniqueness_filter_operator_family_.Add(labels)},
      .empty_result_operator = {&empty_result_operator_family_.Add(labels)},
      .accumulate_operator = {&accumulate_operator_family_.Add(labels)},
      .aggregate_operator = {&aggregate_operator_family_.Add(labels)},
      .skip_operator = {&skip_operator_family_.Add(labels)},
      .limit_operator = {&limit_operator_family_.Add(labels)},
      .order_by_operator = {&order_by_operator_family_.Add(labels)},
      .merge_operator = {&merge_operator_family_.Add(labels)},
      .optional_operator = {&optional_operator_family_.Add(labels)},
      .unwind_operator = {&unwind_operator_family_.Add(labels)},
      .cardinality_scale_operator = {&cardinality_scale_operator_family_.Add(labels)},
      .distinct_operator = {&distinct_operator_family_.Add(labels)},
      .union_operator = {&union_operator_family_.Add(labels)},
      .cartesian_operator = {&cartesian_operator_family_.Add(labels)},
      .call_procedure_operator = {&call_procedure_operator_family_.Add(labels)},
      .foreach_operator = {&foreach_operator_family_.Add(labels)},
      .evaluate_pattern_filter_operator = {&evaluate_pattern_filter_operator_family_.Add(labels)},
      .apply_operator = {&apply_operator_family_.Add(labels)},
      .indexed_join_operator = {&indexed_join_operator_family_.Add(labels)},
      .hash_join_operator = {&hash_join_operator_family_.Add(labels)},
      .roll_up_apply_operator = {&roll_up_apply_operator_family_.Add(labels)},
      .conditional_operator = {&conditional_operator_family_.Add(labels)},
      .periodic_commit_operator = {&periodic_commit_operator_family_.Add(labels)},
      .periodic_subquery_operator = {&periodic_subquery_operator_family_.Add(labels)},
      .set_nested_property_operator = {&set_nested_property_operator_family_.Add(labels)},
      .remove_nested_property_operator = {&remove_nested_property_operator_family_.Add(labels)},
      .active_label_indices = {&active_label_indices_family_.Add(labels)},
      .active_label_property_indices = {&active_label_property_indices_family_.Add(labels)},
      .active_edge_type_indices = {&active_edge_type_indices_family_.Add(labels)},
      .active_edge_type_property_indices = {&active_edge_type_property_indices_family_.Add(labels)},
      .active_edge_property_indices = {&active_edge_property_indices_family_.Add(labels)},
      .active_vertex_property_indices = {&active_vertex_property_indices_family_.Add(labels)},
      .active_point_indices = {&active_point_indices_family_.Add(labels)},
      .active_text_indices = {&active_text_indices_family_.Add(labels)},
      .active_text_edge_indices = {&active_text_edge_indices_family_.Add(labels)},
      .active_vector_indices = {&active_vector_indices_family_.Add(labels)},
      .active_vector_edge_indices = {&active_vector_edge_indices_family_.Add(labels)},
      .active_existence_constraints = {&active_existence_constraints_family_.Add(labels)},
      .active_unique_constraints = {&active_unique_constraints_family_.Add(labels)},
      .active_type_constraints = {&active_type_constraints_family_.Add(labels)},
      .streams_created = {&streams_created_family_.Add(labels)},
      .messages_consumed = {&messages_consumed_family_.Add(labels)},
      .triggers_created = {&triggers_created_family_.Add(labels)},
      .triggers_executed = {&triggers_executed_family_.Add(labels)},
      .active_transactions = {&active_transactions_family_.Add(labels)},
      .committed_transactions = {&committed_transactions_family_.Add(labels)},
      .rolled_back_transactions = {&rolled_back_transactions_family_.Add(labels)},
      .failed_query = {&failed_query_family_.Add(labels)},
      .failed_prepare = {&failed_prepare_family_.Add(labels)},
      .failed_pull = {&failed_pull_family_.Add(labels)},
      .successful_query = {&successful_query_family_.Add(labels)},
      .write_write_conflicts = {&write_write_conflicts_family_.Add(labels)},
      .transient_errors = {&transient_errors_family_.Add(labels)},
      .aborted_queries = AddLabelledCounters(aborted_queries_family_, labels, "reason", kAbortedQueryReasons),
      .query_duration_seconds = AddQueryDurations(query_duration_family_, labels),
      .replication_failures = {.family = &replication_failures_family_, .labels = labels},
      .unreleased_delta_objects = {&unreleased_delta_objects_family_.Add(labels)},
      .read_query = {&read_query_family_.Add(labels)},
      .write_query = {&write_query_family_.Add(labels)},
      .read_write_query = {&read_write_query_family_.Add(labels)},
      .deleted_nodes = {&deleted_nodes_family_.Add(labels)},
      .deleted_edges = {&deleted_edges_family_.Add(labels)},
      .show_schema = {&show_schema_family_.Add(labels)},
      .show_storage_info = {&show_storage_info_family_.Add(labels)},
      .query_execution_latency_seconds = {&query_execution_latency_family_.Add(labels, kLatencyBuckets)},
      .snapshot_creation_latency_seconds = {&snapshot_creation_latency_family_.Add(labels, kLatencyBuckets)},
      .snapshot_recovery_latency_seconds = {&snapshot_recovery_latency_family_.Add(labels, kLatencyBuckets)},
      .gc_latency_seconds = {&gc_latency_family_.Add(labels, kLatencyBuckets)},
      .gc_skiplist_cleanup_latency_seconds = {&gc_skiplist_cleanup_latency_family_.Add(labels, kLatencyBuckets)},
      .transaction_begin_seconds = {&transaction_begin_family_.Add(labels, kLatencyBuckets)},
      .commit_lock_wait_seconds = {&commit_lock_wait_family_.Add(labels, kLatencyBuckets)},
      .commit_seconds = {&commit_family_.Add(labels, kLatencyBuckets)},
      .gc_index_sweeps = {&gc_index_sweeps_family_.Add(labels)},
  };
}

DatabaseMetricHandles PrometheusMetrics::AddDatabaseUnsafe(utils::UUID const &uuid, std::string_view name) {
  auto const entry_id = databases_.next_entry_id++;
  auto handles = CreateHandles(entry_id);
  databases_.entries.push_back({
      .id = entry_id,
      .uuid = uuid,
      .db_name = std::string(name),
      .handles = handles,
  });
  if (name == dbms::kDefaultDB) {
    default_db_uuid_ = uuid;
  }
  return handles;
}

PrometheusMetrics::Registration::~Registration() { Release(); }

PrometheusMetrics::Registration::Registration(Registration &&other) noexcept
    : registry_(std::exchange(other.registry_, nullptr)),
      entry_id_(std::exchange(other.entry_id_, 0)),
      handles_(std::exchange(other.handles_, DatabaseMetricHandles{})) {}

auto PrometheusMetrics::Registration::operator=(Registration &&other) noexcept -> Registration & {
  if (this == &other) return *this;
  Release();
  registry_ = std::exchange(other.registry_, nullptr);
  entry_id_ = std::exchange(other.entry_id_, 0);
  handles_ = std::exchange(other.handles_, DatabaseMetricHandles{});
  return *this;
}

void PrometheusMetrics::Registration::Release() noexcept {
  if (registry_ == nullptr) return;
  std::exchange(registry_, nullptr)->ReleaseRegistration(entry_id_);
  handles_ = {};
}

auto PrometheusMetrics::AddReplica(std::string_view instance_name) -> ReplicaRegistration {
  std::scoped_lock const lock{replicas_.mutex};
  auto key = std::string{instance_name};
  if (auto const it = replicas_.entries.find(key); it != replicas_.entries.end()) {
    auto registration = ReplicaRegistration{this, std::move(key), it->second.handles};
    ++it->second.registrations;
    return registration;
  }
  prometheus::Labels const labels{{"mg_instance", std::string{instance_name}}};
  auto const handles = ReplicaMetricHandles{
      .start_txn_replication_seconds = {&start_txn_replication_family_.Add(labels, kLatencyBuckets)},
      .finalize_txn_replication_seconds = {&finalize_txn_replication_family_.Add(labels, kLatencyBuckets)},
      .replica_stream_seconds = {&replica_stream_family_.Add(labels, kLatencyBuckets)},
      .prepare_commit_rpc_seconds = {&prepare_commit_rpc_family_.Add(labels, kLatencyBuckets)},
      .heartbeat_rpc_seconds = {&heartbeat_rpc_family_.Add(labels, kLatencyBuckets)},
      .snapshot_rpc_seconds = {&snapshot_rpc_family_.Add(labels, kLatencyBuckets)},
      .current_wal_rpc_seconds = {&current_wal_rpc_family_.Add(labels, kLatencyBuckets)},
      .wal_files_rpc_seconds = {&wal_files_rpc_family_.Add(labels, kLatencyBuckets)},
      .frequent_heartbeat_rpc_seconds = {&frequent_heartbeat_rpc_family_.Add(labels, kLatencyBuckets)},
      .system_recovery_rpc_seconds = {&system_recovery_rpc_family_.Add(labels, kLatencyBuckets)},
  };
  auto const it = replicas_.entries.try_emplace(std::move(key), handles).first;
  return ReplicaRegistration{this, it->first, handles};
}

auto PrometheusMetrics::AddReplicaDatabase(uint64_t entry_id, std::string_view instance_name)
    -> ReplicaDatabaseRegistration {
  std::scoped_lock const lock{replicas_.mutex};
  auto key = std::pair{entry_id, std::string{instance_name}};
  if (auto const it = replicas_.databases.find(key); it != replicas_.databases.end()) {
    auto registration = ReplicaDatabaseRegistration{this, std::move(key), it->second.handles};
    ++it->second.registrations;
    return registration;
  }
  prometheus::Labels const labels{{kEntryLabel, std::to_string(entry_id)}, {"mg_instance", std::string{instance_name}}};
  auto const handles = ReplicaDatabaseMetricHandles{
      .replica_recovery_success = {&replica_recovery_success_family_.Add(labels)},
      .replica_recovery_fail = {&replica_recovery_fail_family_.Add(labels)},
      .replica_recovery_skip = {&replica_recovery_skip_family_.Add(labels)},
  };
  auto const it = replicas_.databases.try_emplace(std::move(key), handles).first;
  return ReplicaDatabaseRegistration{this, it->first, handles};
}

auto PrometheusMetrics::AddInstance(std::string_view instance_name) -> InstanceRegistration {
  std::scoped_lock const lock{replicas_.mutex};
  auto key = std::string{instance_name};
  if (auto const it = replicas_.instances.find(key); it != replicas_.instances.end()) {
    auto registration = InstanceRegistration{this, std::move(key), it->second.handles};
    ++it->second.registrations;
    return registration;
  }
  prometheus::Labels const labels{{"mg_instance", std::string{instance_name}}};
  auto const handles = InstanceMetricHandles{
      .state_check_rpc_seconds = {&state_check_rpc_histogram_family_.Add(labels, kLatencyBuckets)},
  };
  auto const it = replicas_.instances.try_emplace(std::move(key), handles).first;
  return InstanceRegistration{this, it->first, handles};
}

void PrometheusMetrics::Release(std::string const &instance_name, ReplicaMetricHandles const &h) {
  std::scoped_lock const lock{replicas_.mutex};
  auto const it = replicas_.entries.find(instance_name);
  DMG_ASSERT(it != replicas_.entries.end(), "Releasing replica {} that holds no registration", instance_name);
  if (--it->second.registrations > 0) return;

  for (auto const [index, member] : rv::enumerate(kReplicaHistograms)) {
    Accumulate(replicas_.released_histograms[static_cast<std::size_t>(index)], (h.*member).Collect().histogram);
  }
  start_txn_replication_family_.Remove(h.start_txn_replication_seconds.get());
  finalize_txn_replication_family_.Remove(h.finalize_txn_replication_seconds.get());
  replica_stream_family_.Remove(h.replica_stream_seconds.get());
  prepare_commit_rpc_family_.Remove(h.prepare_commit_rpc_seconds.get());
  heartbeat_rpc_family_.Remove(h.heartbeat_rpc_seconds.get());
  snapshot_rpc_family_.Remove(h.snapshot_rpc_seconds.get());
  current_wal_rpc_family_.Remove(h.current_wal_rpc_seconds.get());
  wal_files_rpc_family_.Remove(h.wal_files_rpc_seconds.get());
  frequent_heartbeat_rpc_family_.Remove(h.frequent_heartbeat_rpc_seconds.get());
  system_recovery_rpc_family_.Remove(h.system_recovery_rpc_seconds.get());
  replicas_.entries.erase(it);
}

void PrometheusMetrics::Release(std::pair<uint64_t, std::string> const &key, ReplicaDatabaseMetricHandles const &h) {
  std::scoped_lock const lock{replicas_.mutex};
  auto const it = replicas_.databases.find(key);
  DMG_ASSERT(it != replicas_.databases.end(), "Releasing replica {} that holds no registration", key.second);
  if (--it->second.registrations > 0) return;

  replicas_.released_recoveries.Add(h);
  replica_recovery_success_family_.Remove(h.replica_recovery_success.get());
  replica_recovery_fail_family_.Remove(h.replica_recovery_fail.get());
  replica_recovery_skip_family_.Remove(h.replica_recovery_skip.get());
  replicas_.databases.erase(it);
}

void PrometheusMetrics::Release(std::string const &instance_name, InstanceMetricHandles const &h) {
  std::scoped_lock const lock{replicas_.mutex};
  auto const it = replicas_.instances.find(instance_name);
  DMG_ASSERT(it != replicas_.instances.end(), "Releasing instance {} that holds no registration", instance_name);
  if (--it->second.registrations > 0) return;

  Accumulate(replicas_.released_state_checks, h.state_check_rpc_seconds.Collect().histogram);
  state_check_rpc_histogram_family_.Remove(h.state_check_rpc_seconds.get());
  replicas_.instances.erase(it);
}

auto PrometheusMetrics::StateCheckHistograms() const -> std::vector<prometheus::ClientMetric::Histogram> {
  std::scoped_lock const lock{replicas_.mutex};
  auto histograms =
      replicas_.instances | rv::values |
      rv::transform([](auto const &entry) { return entry.handles.state_check_rpc_seconds.Collect().histogram; }) |
      r::to<std::vector>();
  if (!replicas_.released_state_checks.bucket.empty()) histograms.push_back(replicas_.released_state_checks);
  return histograms;
}

auto PrometheusMetrics::ReplicaHistograms(HistogramHandle ReplicaMetricHandles::*member) const
    -> std::vector<prometheus::ClientMetric::Histogram> {
  std::scoped_lock const lock{replicas_.mutex};
  auto histograms = replicas_.entries | rv::values |
                    rv::transform([member](auto const &entry) { return (entry.handles.*member).Collect().histogram; }) |
                    r::to<std::vector>();
  auto const index = static_cast<std::size_t>(r::find(kReplicaHistograms, member) - kReplicaHistograms.begin());
  if (auto const it = replicas_.released_histograms.find(index); it != replicas_.released_histograms.end()) {
    histograms.push_back(it->second);
  }
  return histograms;
}

auto PrometheusMetrics::ReplicaRecoveries() const -> RecoveryTotals {
  std::scoped_lock const lock{replicas_.mutex};
  auto totals = replicas_.released_recoveries;
  for (auto const &entry : replicas_.databases | rv::values) totals.Add(entry.handles);
  return totals;
}

void PrometheusMetrics::Registration::Rebind(utils::UUID const &new_uuid) {
  if (registry_ == nullptr) return;
  registry_->RebindRegistration(entry_id_, new_uuid);
}

void PrometheusMetrics::RebindRegistration(uint64_t entry_id, utils::UUID const &new_uuid) {
  std::scoped_lock const lock{databases_.mutex};
  auto it = r::find_if(databases_.entries, [entry_id](auto const &e) { return e.id == entry_id; });
  if (it == databases_.entries.end() || it->uuid == new_uuid) return;
  if (default_db_uuid_ && *default_db_uuid_ == it->uuid) {
    default_db_uuid_ = new_uuid;
  }
  it->uuid = new_uuid;
}

void PrometheusMetrics::Registration::Rename(std::string_view new_name) {
  if (registry_ == nullptr) return;
  registry_->RenameRegistration(entry_id_, new_name);
}

void PrometheusMetrics::RenameRegistration(uint64_t entry_id, std::string_view new_name) {
  std::scoped_lock const lock{databases_.mutex};
  auto it = r::find_if(databases_.entries, [entry_id](auto const &e) { return e.id == entry_id; });
  if (it == databases_.entries.end()) return;
  it->db_name = new_name;
}

void PrometheusMetrics::ReleaseRegistration(uint64_t entry_id) {
  std::lock_guard const lock{databases_.mutex};
  auto it = r::find_if(databases_.entries, [entry_id](auto const &e) { return e.id == entry_id; });
  if (it == databases_.entries.end()) return;
  if (--it->registrations != 0) return;
  RemoveEntryAt(it);
}

void PrometheusMetrics::RemoveHandlesFromFamilies(DatabaseMetricHandles const &h) {
  vertex_count_family_.Remove(h.vertex_count.get());
  edge_count_family_.Remove(h.edge_count.get());
  disk_usage_family_.Remove(h.disk_usage_bytes.get());
  snapshot_running_seconds_family_.Remove(h.snapshot_running_seconds.get());
  gc_running_seconds_family_.Remove(h.gc_running_seconds.get());
  longest_transaction_seconds_family_.Remove(h.longest_transaction_seconds.get());
  last_snapshot_timestamp_seconds_family_.Remove(h.last_snapshot_timestamp_seconds.get());
  snapshot_failures_family_.Remove(h.snapshot_failures_no_space.get());
  snapshot_failures_family_.Remove(h.snapshot_failures_write_error.get());
  db_memory_tracked_family_.Remove(h.db_memory_tracked_bytes.get());
  db_peak_memory_tracked_family_.Remove(h.db_peak_memory_tracked_bytes.get());
  db_storage_memory_tracked_family_.Remove(h.db_storage_memory_tracked_bytes.get());
  db_embedding_memory_tracked_family_.Remove(h.db_embedding_memory_tracked_bytes.get());
  db_query_memory_tracked_family_.Remove(h.db_query_memory_tracked_bytes.get());
  once_operator_family_.Remove(h.once_operator.get());
  create_node_operator_family_.Remove(h.create_node_operator.get());
  create_expand_operator_family_.Remove(h.create_expand_operator.get());
  scan_all_operator_family_.Remove(h.scan_all_operator.get());
  scan_all_by_label_operator_family_.Remove(h.scan_all_by_label_operator.get());
  scan_all_by_label_properties_operator_family_.Remove(h.scan_all_by_label_properties_operator.get());
  scan_all_by_id_operator_family_.Remove(h.scan_all_by_id_operator.get());
  scan_all_by_edge_operator_family_.Remove(h.scan_all_by_edge_operator.get());
  scan_all_by_edge_type_operator_family_.Remove(h.scan_all_by_edge_type_operator.get());
  scan_all_by_edge_type_property_operator_family_.Remove(h.scan_all_by_edge_type_property_operator.get());
  scan_all_by_edge_property_operator_family_.Remove(h.scan_all_by_edge_property_operator.get());
  scan_all_by_edge_id_operator_family_.Remove(h.scan_all_by_edge_id_operator.get());
  scan_all_by_vertex_property_operator_family_.Remove(h.scan_all_by_vertex_property_operator.get());
  scan_all_by_point_distance_operator_family_.Remove(h.scan_all_by_point_distance_operator.get());
  scan_all_by_point_withinbbox_operator_family_.Remove(h.scan_all_by_point_withinbbox_operator.get());
  expand_operator_family_.Remove(h.expand_operator.get());
  expand_variable_operator_family_.Remove(h.expand_variable_operator.get());
  construct_named_path_operator_family_.Remove(h.construct_named_path_operator.get());
  filter_operator_family_.Remove(h.filter_operator.get());
  produce_operator_family_.Remove(h.produce_operator.get());
  delete_operator_family_.Remove(h.delete_operator.get());
  set_property_operator_family_.Remove(h.set_property_operator.get());
  set_properties_operator_family_.Remove(h.set_properties_operator.get());
  set_labels_operator_family_.Remove(h.set_labels_operator.get());
  remove_property_operator_family_.Remove(h.remove_property_operator.get());
  remove_labels_operator_family_.Remove(h.remove_labels_operator.get());
  edge_uniqueness_filter_operator_family_.Remove(h.edge_uniqueness_filter_operator.get());
  empty_result_operator_family_.Remove(h.empty_result_operator.get());
  accumulate_operator_family_.Remove(h.accumulate_operator.get());
  aggregate_operator_family_.Remove(h.aggregate_operator.get());
  skip_operator_family_.Remove(h.skip_operator.get());
  limit_operator_family_.Remove(h.limit_operator.get());
  order_by_operator_family_.Remove(h.order_by_operator.get());
  merge_operator_family_.Remove(h.merge_operator.get());
  optional_operator_family_.Remove(h.optional_operator.get());
  unwind_operator_family_.Remove(h.unwind_operator.get());
  cardinality_scale_operator_family_.Remove(h.cardinality_scale_operator.get());
  distinct_operator_family_.Remove(h.distinct_operator.get());
  union_operator_family_.Remove(h.union_operator.get());
  cartesian_operator_family_.Remove(h.cartesian_operator.get());
  call_procedure_operator_family_.Remove(h.call_procedure_operator.get());
  foreach_operator_family_.Remove(h.foreach_operator.get());
  evaluate_pattern_filter_operator_family_.Remove(h.evaluate_pattern_filter_operator.get());
  apply_operator_family_.Remove(h.apply_operator.get());
  indexed_join_operator_family_.Remove(h.indexed_join_operator.get());
  hash_join_operator_family_.Remove(h.hash_join_operator.get());
  roll_up_apply_operator_family_.Remove(h.roll_up_apply_operator.get());
  conditional_operator_family_.Remove(h.conditional_operator.get());
  periodic_commit_operator_family_.Remove(h.periodic_commit_operator.get());
  periodic_subquery_operator_family_.Remove(h.periodic_subquery_operator.get());
  set_nested_property_operator_family_.Remove(h.set_nested_property_operator.get());
  remove_nested_property_operator_family_.Remove(h.remove_nested_property_operator.get());
  active_label_indices_family_.Remove(h.active_label_indices.get());
  active_label_property_indices_family_.Remove(h.active_label_property_indices.get());
  active_edge_type_indices_family_.Remove(h.active_edge_type_indices.get());
  active_edge_type_property_indices_family_.Remove(h.active_edge_type_property_indices.get());
  active_edge_property_indices_family_.Remove(h.active_edge_property_indices.get());
  active_vertex_property_indices_family_.Remove(h.active_vertex_property_indices.get());
  active_point_indices_family_.Remove(h.active_point_indices.get());
  active_text_indices_family_.Remove(h.active_text_indices.get());
  active_text_edge_indices_family_.Remove(h.active_text_edge_indices.get());
  active_vector_indices_family_.Remove(h.active_vector_indices.get());
  active_vector_edge_indices_family_.Remove(h.active_vector_edge_indices.get());
  active_existence_constraints_family_.Remove(h.active_existence_constraints.get());
  active_unique_constraints_family_.Remove(h.active_unique_constraints.get());
  active_type_constraints_family_.Remove(h.active_type_constraints.get());
  streams_created_family_.Remove(h.streams_created.get());
  messages_consumed_family_.Remove(h.messages_consumed.get());
  triggers_created_family_.Remove(h.triggers_created.get());
  triggers_executed_family_.Remove(h.triggers_executed.get());
  active_transactions_family_.Remove(h.active_transactions.get());
  committed_transactions_family_.Remove(h.committed_transactions.get());
  rolled_back_transactions_family_.Remove(h.rolled_back_transactions.get());
  failed_query_family_.Remove(h.failed_query.get());
  failed_prepare_family_.Remove(h.failed_prepare.get());
  failed_pull_family_.Remove(h.failed_pull.get());
  successful_query_family_.Remove(h.successful_query.get());
  write_write_conflicts_family_.Remove(h.write_write_conflicts.get());
  transient_errors_family_.Remove(h.transient_errors.get());
  for (auto const &counter : h.aborted_queries) aborted_queries_family_.Remove(counter.get());
  for (auto const &histogram : h.query_duration_seconds) query_duration_family_.Remove(histogram.get());
  h.replication_failures.RemoveAll();
  unreleased_delta_objects_family_.Remove(h.unreleased_delta_objects.get());
  read_query_family_.Remove(h.read_query.get());
  write_query_family_.Remove(h.write_query.get());
  read_write_query_family_.Remove(h.read_write_query.get());
  deleted_nodes_family_.Remove(h.deleted_nodes.get());
  deleted_edges_family_.Remove(h.deleted_edges.get());
  show_schema_family_.Remove(h.show_schema.get());
  show_storage_info_family_.Remove(h.show_storage_info.get());
  query_execution_latency_family_.Remove(h.query_execution_latency_seconds.get());
  snapshot_creation_latency_family_.Remove(h.snapshot_creation_latency_seconds.get());
  snapshot_recovery_latency_family_.Remove(h.snapshot_recovery_latency_seconds.get());
  gc_latency_family_.Remove(h.gc_latency_seconds.get());
  gc_skiplist_cleanup_latency_family_.Remove(h.gc_skiplist_cleanup_latency_seconds.get());
  transaction_begin_family_.Remove(h.transaction_begin_seconds.get());
  commit_lock_wait_family_.Remove(h.commit_lock_wait_seconds.get());
  commit_family_.Remove(h.commit_seconds.get());
  gc_index_sweeps_family_.Remove(h.gc_index_sweeps.get());
}

void PrometheusMetrics::RemoveEntryAt(std::list<DatabaseEntry>::iterator it) {
  RemoveHandlesFromFamilies(it->handles);
  if (default_db_uuid_ && *default_db_uuid_ == it->uuid) {
    default_db_uuid_.reset();
  }
  databases_.entries.erase(it);
}

DatabaseMetricHandles PrometheusMetrics::RebindDefaultDatabaseUUID(utils::UUID const &new_uuid) {
  std::lock_guard const lock{databases_.mutex};
  if (!default_db_uuid_) return {};
  auto const old_uuid = *default_db_uuid_;
  auto it = r::find_if(databases_.entries, [&old_uuid](auto const &e) { return e.uuid == old_uuid; });
  if (it == databases_.entries.end()) return {};
  // Relabel, don't rebind: the metric objects stay put and only the presented uuid changes, so every
  // outstanding handle, ScopedGauge and delta_container keeps pointing at a live object.
  it->uuid = new_uuid;
  default_db_uuid_ = new_uuid;
  return it->handles;
}

std::vector<prometheus::MetricFamily> PrometheusMetrics::CollectForScrape() {
  struct Presented {
    std::string name;
    std::string uuid;
  };

  std::unordered_map<std::string, Presented> by_entry;
  {
    std::shared_lock const lock{databases_.mutex};
    for (auto const &entry : databases_.entries) {
      by_entry.emplace(std::to_string(entry.id), Presented{.name = entry.db_name, .uuid = std::string(entry.uuid)});
    }
  }
  auto families = registry_.Collect();
  for (auto &family : families) {
    // A series whose entry is missing from the snapshot, such as one registered after it, has no
    // name or uuid to present. Drop the whole metric: blanking the labels would collapse two such
    // series onto one label set, and a scrape carrying a duplicate label set is rejected in its entirety.
    std::erase_if(family.metric, [&](auto const &metric) {
      auto const label = r::find(metric.label, kEntryLabel, &prometheus::ClientMetric::Label::name);
      return label != metric.label.end() && !by_entry.contains(label->value);
    });
    for (auto &metric : family.metric) {
      auto const label = r::find(metric.label, kEntryLabel, &prometheus::ClientMetric::Label::name);
      if (label == metric.label.end()) continue;
      auto const &[name, uuid] = by_entry.at(label->value);
      *label = {.name = "uuid", .value = uuid};
      metric.label.insert(label, {.name = "database", .value = name});
    }
  }
  return families;
}

void PrometheusMetrics::UpdateGauges() {
  std::vector<utils::UUID> db_uuids;
  {
    std::shared_lock const lock{databases_.mutex};
    db_uuids.reserve(databases_.entries.size());
    r::transform(databases_.entries, std::back_inserter(db_uuids), [](auto const &e) { return e.uuid; });
  }

  auto const snaps = db_uuids | rv::transform([&](auto const &uuid) { return ResolveStorageSnapshot(uuid); }) |
                     r::to<std::vector<StorageSnapshot>>();
  auto const transaction_ages =
      transaction_age_resolver_ ? transaction_age_resolver_() : std::map<utils::UUID, double>{};

  {
    std::shared_lock const lock{databases_.mutex};
    for (size_t i = 0; i < db_uuids.size(); ++i) {
      auto it = r::find_if(databases_.entries, [&](auto const &e) { return e.uuid == db_uuids[i]; });
      if (it == databases_.entries.end()) continue;
      auto const &snapshot = snaps[i];
      it->handles.vertex_count.Set(static_cast<double>(snapshot.vertex_count));
      it->handles.edge_count.Set(static_cast<double>(snapshot.edge_count));
      it->handles.disk_usage_bytes.Set(static_cast<double>(snapshot.disk_usage));
      it->handles.snapshot_running_seconds.Set(snapshot.snapshot_running_seconds);
      it->handles.gc_running_seconds.Set(snapshot.gc_running_seconds);
      auto const age = transaction_ages.find(it->uuid);
      it->handles.longest_transaction_seconds.Set(age == transaction_ages.end() ? 0.0 : age->second);
      it->handles.db_memory_tracked_bytes.Set(static_cast<double>(snapshot.db_memory_tracked));
      it->handles.db_peak_memory_tracked_bytes.Set(static_cast<double>(snapshot.db_peak_memory_tracked));
      it->handles.db_storage_memory_tracked_bytes.Set(static_cast<double>(snapshot.db_storage_memory_tracked));
      it->handles.db_embedding_memory_tracked_bytes.Set(static_cast<double>(snapshot.db_embedding_memory_tracked));
      it->handles.db_query_memory_tracked_bytes.Set(static_cast<double>(snapshot.db_query_memory_tracked));
    }
  }

  global.memory_res_bytes->Set(static_cast<double>(utils::GetMemoryRES()));
  memory_limit_bytes_.Set(static_cast<double>(utils::total_memory_tracker.HardLimit()));
  memory_tracked_bytes_.Set(static_cast<double>(utils::total_memory_tracker.Amount()));

  auto const valid_until = license::global_license_checker.GetLicenseInfo().WithLock([](auto const &info) {
    return info && info->is_valid ? std::optional{info->license.valid_until} : std::nullopt;
  });
  if (valid_until) {
    license_expiry_family_.Add({}).Set(*valid_until == 0 ? std::numeric_limits<double>::infinity()
                                                         : static_cast<double>(*valid_until));
  } else if (license_expiry_family_.Has({})) {
    license_expiry_family_.Remove(&license_expiry_family_.Add({}));
  }

  if (worker_pool_resolver_) {
    auto const pool = worker_pool_resolver_();
    workers_->Set(static_cast<double>(pool.workers));
    workers_busy_->Set(static_cast<double>(pool.busy));
    worker_queue_length_->Set(static_cast<double>(pool.queued));
  }

  if (replication_health_resolver_) {
    if (auto const health = replication_health_resolver_()) UpdateReplicationGauges(*health);
  }

#ifdef MG_ENTERPRISE
  // The resolver returns nullopt on a data instance, so Raft series exist only on coordinators.
  auto const raft = raft_status_resolver_ ? raft_status_resolver_() : std::nullopt;
  if (raft) {
    raft_term_family_.Add({}).Set(static_cast<double>(raft->term));
    raft_has_leader_family_.Add({}).Set(raft->has_leader ? 1.0 : 0.0);
  }

  {
    // Followers change with elections and membership, so series of coordinators no longer reported are removed.
    std::scoped_lock const lock{raft_followers_.mutex};
    decltype(raft_followers_.gauges) current;
    if (raft) {
      for (auto const &follower : raft->followers) {
        prometheus::Labels const labels{{"mg_instance", follower.name}};
        auto &lag = raft_follower_lag_entries_family_.Add(labels);
        lag.Set(static_cast<double>(follower.lag_entries));
        current.emplace(follower.name, &lag);
      }
    }
    for (auto const &[name, gauge] : raft_followers_.gauges) {
      if (current.contains(name)) continue;
      raft_follower_lag_entries_family_.Remove(gauge);
    }
    raft_followers_.gauges = std::move(current);
  }

  std::vector<coordination::InstanceStatus> instances;
  if (instance_status_resolver_) instances = instance_status_resolver_();

  auto const active_names = instances | rv::transform(&coordination::InstanceStatus::instance_name) |
                            r::to<std::unordered_set<std::string>>();

  std::lock_guard const instance_lock{instance_gauges_.mutex};

  // Remove gauges for instances no longer present
  for (auto it = instance_gauges_.up.begin(); it != instance_gauges_.up.end();) {
    if (!active_names.contains(it->first)) {
      instance_up_family_.Remove(it->second);
      if (auto lit = instance_gauges_.is_leader.find(it->first); lit != instance_gauges_.is_leader.end()) {
        instance_is_leader_family_.Remove(lit->second);
        instance_gauges_.is_leader.erase(lit);
      }
      if (auto mit = instance_gauges_.is_main.find(it->first); mit != instance_gauges_.is_main.end()) {
        instance_is_main_family_.Remove(mit->second);
        instance_gauges_.is_main.erase(mit);
      }
      instance_last_response_seconds_family_.Remove(instance_gauges_.last_response_seconds.at(it->first));
      instance_gauges_.last_response_seconds.erase(it->first);
      it = instance_gauges_.up.erase(it);
    } else {
      ++it;
    }
  }

  // Add or update gauges for current instances
  for (auto const &inst : instances) {
    prometheus::Labels const labels{{"mg_instance", inst.instance_name}};
    auto const is_coordinator = inst.cluster_role == "leader" || inst.cluster_role == "follower";

    if (!instance_gauges_.up.contains(inst.instance_name)) {
      instance_gauges_.up.emplace(inst.instance_name, &instance_up_family_.Add(labels));
      instance_gauges_.last_response_seconds.emplace(inst.instance_name,
                                                     &instance_last_response_seconds_family_.Add(labels));
      if (is_coordinator) {
        instance_gauges_.is_leader.emplace(inst.instance_name, &instance_is_leader_family_.Add(labels));
      } else {
        instance_gauges_.is_main.emplace(inst.instance_name, &instance_is_main_family_.Add(labels));
      }
    }
    instance_gauges_.up.at(inst.instance_name)->Set(inst.health == "up" ? 1.0 : 0.0);
    if (is_coordinator) {
      instance_gauges_.is_leader.at(inst.instance_name)->Set(inst.cluster_role == "leader" ? 1.0 : 0.0);
    } else {
      instance_gauges_.is_main.at(inst.instance_name)->Set(inst.cluster_role == "main" ? 1.0 : 0.0);
    }
    instance_gauges_.last_response_seconds.at(inst.instance_name)
        ->Set(static_cast<double>(inst.last_succ_resp_ms) / 1000.0);
  }
#endif
}

void PrometheusMetrics::UpdateReplicationGauges(ReplicationHealth const &health) {
  main_role_.Set(health.is_main ? 1.0 : 0.0);
  replica_role_.Set(health.is_main ? 0.0 : 1.0);
  accepts_writes_.Set(health.writeable ? 1.0 : 0.0);
  registered_replicas_.Set(static_cast<double>(health.registered_replicas));

  auto const reported = health.replicas | rv::transform([](auto const &replica) {
                          return std::tuple{replica.replica, replica.database, std::string{replica.mode}};
                        }) |
                        r::to<std::set>();

  std::scoped_lock const lock{replica_gauges_.mutex};
  auto &entries = replica_gauges_.entries;
  for (auto it = entries.begin(); it != entries.end();) {
    if (reported.contains(it->first)) {
      ++it;
      continue;
    }
    for (auto *gauge : it->second.states) replica_state_family_.Remove(gauge);
    replica_txns_behind_family_.Remove(it->second.txns_behind);
    it = entries.erase(it);
  }

  for (auto const &replica : health.replicas) {
    auto key = std::tuple{replica.replica, replica.database, std::string{replica.mode}};
    auto it = entries.find(key);
    if (it == entries.end()) {
      prometheus::Labels const labels{
          {"mg_instance", replica.replica}, {"database", replica.database}, {"mode", std::string{replica.mode}}};
      ReplicaGauges gauges{.states = replica.states | rv::keys | rv::transform([&](auto const state) {
                                       auto state_labels = labels;
                                       state_labels.emplace("state", state);
                                       return &replica_state_family_.Add(state_labels);
                                     }) |
                                     r::to<std::vector>(),
                           .txns_behind = &replica_txns_behind_family_.Add(labels)};
      it = entries.emplace(std::move(key), std::move(gauges)).first;
    }
    auto const &gauges = it->second;
    if (replica.state_known) {
      for (auto const &[gauge, state] : rv::zip(gauges.states, replica.states)) gauge->Set(state.second ? 1.0 : 0.0);
    }
    gauges.txns_behind->Set(static_cast<double>(replica.txns_behind));
  }
}

uint64_t PrometheusMetrics::UpdateAndGetPeakMemoryRes(uint64_t const current) const {
  static std::mutex mtx;
  std::lock_guard const lock{mtx};
  auto const peak = static_cast<uint64_t>(global.peak_memory_res_bytes->Value());
  auto const new_peak = std::max(current, peak);
  global.peak_memory_res_bytes->Set(static_cast<double>(new_peak));
  return new_peak;
}

void PrometheusMetrics::ObserveSnapshotThroughput(std::string const &instance_name, double const bytes_per_second) {
  ObserveDurabilityThroughput(instance_name, bytes_per_second, snapshot_throughput_family_, snapshot_throughput_);
}

void PrometheusMetrics::ObserveWalThroughput(std::string const &instance_name, double const bytes_per_second) {
  ObserveDurabilityThroughput(instance_name, bytes_per_second, wal_throughput_family_, wal_throughput_);
}

void PrometheusMetrics::RemoveReplicationThroughput(std::string_view instance_name) {
  RemoveDurabilityThroughput(instance_name, snapshot_throughput_family_, snapshot_throughput_);
  RemoveDurabilityThroughput(instance_name, wal_throughput_family_, wal_throughput_);
}

namespace {

// Compute percentile from a prometheus histogram's cumulative bucket data.
// Returns 0 if there are no observations.
double HistogramPercentile(prometheus::Histogram const &h, double quantile) {
  auto const cm = h.Collect();
  auto const &hdata = cm.histogram;
  if (hdata.sample_count == 0) return 0.0;

  double const target = quantile * static_cast<double>(hdata.sample_count);
  double prev_bound = 0.0;
  uint64_t prev_count = 0;
  for (auto const &bucket : hdata.bucket) {
    if (static_cast<double>(bucket.cumulative_count) >= target) {
      if (bucket.cumulative_count == prev_count || std::isinf(bucket.upper_bound)) return prev_bound;
      double const frac =
          (target - static_cast<double>(prev_count)) / static_cast<double>(bucket.cumulative_count - prev_count);
      return prev_bound + (frac * (bucket.upper_bound - prev_bound));
    }
    prev_bound = bucket.upper_bound;
    prev_count = bucket.cumulative_count;
  }
  return prev_bound;
}

void AppendHistogramPercentiles(std::vector<MetricInfo> &out, std::string const &name, std::string const &type,
                                prometheus::Histogram const &h) {
  // Histograms are stored in seconds; multiply by 1e6 to emit microseconds in SHOW METRICS INFO output.
  for (auto const [quantile, label] :
       {std::pair{0.50, "_us_50p"}, std::pair{0.90, "_us_90p"}, std::pair{0.99, "_us_99p"}}) {
    out.push_back({name + label, type, "Histogram", HistogramPercentile(h, quantile) * 1e6});
  }
}

// Compute percentile from merged cumulative bucket counts (same boundaries across all histograms).
double MergedHistogramPercentile(std::vector<prometheus::ClientMetric::Histogram> const &hdatas, double quantile) {
  if (hdatas.empty()) return 0.0;

  uint64_t total_count = 0;
  for (auto const &hd : hdatas) total_count += hd.sample_count;
  if (total_count == 0) return 0.0;

  std::size_t const nbuckets = hdatas[0].bucket.size();
  double const target = quantile * static_cast<double>(total_count);
  double prev_bound = 0.0;
  uint64_t prev_cumulative = 0;
  for (std::size_t i = 0; i < nbuckets; ++i) {
    uint64_t cumulative = 0;
    for (auto const &hd : hdatas) cumulative += hd.bucket[i].cumulative_count;
    double const upper = hdatas[0].bucket[i].upper_bound;
    if (static_cast<double>(cumulative) >= target) {
      if (cumulative == prev_cumulative || std::isinf(upper)) return prev_bound;
      double const frac =
          (target - static_cast<double>(prev_cumulative)) / static_cast<double>(cumulative - prev_cumulative);
      return prev_bound + (frac * (upper - prev_bound));
    }
    prev_bound = upper;
    prev_cumulative = cumulative;
  }
  return prev_bound;
}

void AppendMergedHistogramPercentiles(std::vector<MetricInfo> &out, std::string const &name, std::string const &type,
                                      std::vector<prometheus::ClientMetric::Histogram> const &hdatas) {
  // Histograms are stored in seconds; multiply by 1e6 to emit microseconds to match legacy JSON naming.
  for (auto const [quantile, label] :
       {std::pair{0.50, "_us_50p"}, std::pair{0.90, "_us_90p"}, std::pair{0.99, "_us_99p"}}) {
    out.push_back({name + label, type, "Histogram", MergedHistogramPercentile(hdatas, quantile) * 1e6});
  }
}

// Appends per-instance throughput percentiles (bytes/second) for every replica tracked in `throughput`. Unlike the
// latency appenders above, throughput is already in its natural unit, so values are emitted unscaled.
void AppendThroughputPercentiles(std::vector<MetricInfo> &out, std::string const &name, std::string const &type,
                                 DurabilityThroughput const &throughput) {
  std::lock_guard const lock{throughput.mutex};
  for (auto const &[instance_name, histogram] : throughput.by_instance) {
    for (auto const [quantile, label] : {std::pair{0.50, "_bytes_per_second_50p"},
                                         std::pair{0.90, "_bytes_per_second_90p"},
                                         std::pair{0.99, "_bytes_per_second_99p"}}) {
      out.push_back({fmt::format("{}[{}]{}", name, instance_name, label),
                     type,
                     "Histogram",
                     HistogramPercentile(*histogram, quantile)});
    }
  }
}

}  // namespace

std::expected<std::vector<MetricInfo>, std::string> PrometheusMetrics::GetDbMetricsInfo(utils::UUID const &uuid) const {
  {
    std::shared_lock const lock{databases_.mutex};
    auto const it = r::find_if(databases_.entries, [&uuid](auto const &e) { return e.uuid == uuid; });
    if (it == databases_.entries.end()) {
      return std::unexpected(fmt::format("Metrics registry has no database with UUID '{}'", std::string(uuid)));
    }
  }

  // ResolveStorageSnapshot cannot be called under `databases_.mutex`, so we
  // have a two-stage resolution with unlock between.

  auto const snapshot = ResolveStorageSnapshot(uuid);
  std::shared_lock const lock{databases_.mutex};
  auto const it = r::find_if(databases_.entries, [&uuid](auto const &e) { return e.uuid == uuid; });
  if (it == databases_.entries.end()) {
    return std::unexpected(fmt::format("Metrics registry has no database with UUID '{}'", std::string(uuid)));
  }

  auto const &h = it->handles;
  std::vector<MetricInfo> out;

  // General
  auto const vertex_count = static_cast<int64_t>(snapshot.vertex_count);
  auto const edge_count = static_cast<int64_t>(snapshot.edge_count);
  out.push_back({"VertexCount", "General", "Gauge", vertex_count});
  out.push_back({"EdgeCount", "General", "Gauge", edge_count});
  out.push_back({"AverageDegree",
                 "General",
                 "Gauge",
                 vertex_count > 0 ? 2.0 * static_cast<double>(edge_count) / static_cast<double>(vertex_count) : 0.0});

  // Memory
  out.push_back({"DiskUsage", "Memory", "Gauge", static_cast<int64_t>(snapshot.disk_usage)});
  out.push_back({"DbMemoryTracked", "Memory", "Gauge", snapshot.db_memory_tracked});
  out.push_back({"DbPeakMemoryTracked", "Memory", "Gauge", snapshot.db_peak_memory_tracked});
  out.push_back({"DbStorageMemoryTracked", "Memory", "Gauge", snapshot.db_storage_memory_tracked});
  out.push_back({"DbEmbeddingMemoryTracked", "Memory", "Gauge", snapshot.db_embedding_memory_tracked});
  out.push_back({"DbQueryMemoryTracked", "Memory", "Gauge", snapshot.db_query_memory_tracked});
  out.push_back(
      {"UnreleasedDeltaObjects", "Memory", "Gauge", static_cast<int64_t>(h.unreleased_delta_objects.Value())});
  AppendHistogramPercentiles(out, "GCLatency", "Memory", *h.gc_latency_seconds.get());
  AppendHistogramPercentiles(out, "GCSkiplistCleanupLatency", "Memory", *h.gc_skiplist_cleanup_latency_seconds.get());
  out.push_back({"GCIndexSweeps", "Memory", "Counter", static_cast<int64_t>(h.gc_index_sweeps.Value())});

  // Operator
  out.push_back({"OnceOperator", "Operator", "Counter", static_cast<int64_t>(h.once_operator.Value())});
  out.push_back({"CreateNodeOperator", "Operator", "Counter", static_cast<int64_t>(h.create_node_operator.Value())});
  out.push_back(
      {"CreateExpandOperator", "Operator", "Counter", static_cast<int64_t>(h.create_expand_operator.Value())});
  out.push_back({"ScanAllOperator", "Operator", "Counter", static_cast<int64_t>(h.scan_all_operator.Value())});
  out.push_back(
      {"ScanAllByLabelOperator", "Operator", "Counter", static_cast<int64_t>(h.scan_all_by_label_operator.Value())});
  out.push_back({"ScanAllByLabelPropertiesOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.scan_all_by_label_properties_operator.Value())});
  out.push_back(
      {"ScanAllByIdOperator", "Operator", "Counter", static_cast<int64_t>(h.scan_all_by_id_operator.Value())});
  out.push_back(
      {"ScanAllByEdgeOperator", "Operator", "Counter", static_cast<int64_t>(h.scan_all_by_edge_operator.Value())});
  out.push_back({"ScanAllByEdgeTypeOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.scan_all_by_edge_type_operator.Value())});
  out.push_back({"ScanAllByEdgeTypePropertyOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.scan_all_by_edge_type_property_operator.Value())});
  out.push_back({"ScanAllByEdgePropertyOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.scan_all_by_edge_property_operator.Value())});
  out.push_back(
      {"ScanAllByEdgeIdOperator", "Operator", "Counter", static_cast<int64_t>(h.scan_all_by_edge_id_operator.Value())});
  out.push_back({"ScanAllByVertexPropertyOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.scan_all_by_vertex_property_operator.Value())});
  out.push_back({"ScanAllByPointDistanceOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.scan_all_by_point_distance_operator.Value())});
  out.push_back({"ScanAllByPointWithinbboxOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.scan_all_by_point_withinbbox_operator.Value())});
  out.push_back({"ExpandOperator", "Operator", "Counter", static_cast<int64_t>(h.expand_operator.Value())});
  out.push_back(
      {"ExpandVariableOperator", "Operator", "Counter", static_cast<int64_t>(h.expand_variable_operator.Value())});
  out.push_back({"ConstructNamedPathOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.construct_named_path_operator.Value())});
  out.push_back({"FilterOperator", "Operator", "Counter", static_cast<int64_t>(h.filter_operator.Value())});
  out.push_back({"ProduceOperator", "Operator", "Counter", static_cast<int64_t>(h.produce_operator.Value())});
  out.push_back({"DeleteOperator", "Operator", "Counter", static_cast<int64_t>(h.delete_operator.Value())});
  out.push_back({"SetPropertyOperator", "Operator", "Counter", static_cast<int64_t>(h.set_property_operator.Value())});
  out.push_back(
      {"SetPropertiesOperator", "Operator", "Counter", static_cast<int64_t>(h.set_properties_operator.Value())});
  out.push_back({"SetLabelsOperator", "Operator", "Counter", static_cast<int64_t>(h.set_labels_operator.Value())});
  out.push_back(
      {"RemovePropertyOperator", "Operator", "Counter", static_cast<int64_t>(h.remove_property_operator.Value())});
  out.push_back(
      {"RemoveLabelsOperator", "Operator", "Counter", static_cast<int64_t>(h.remove_labels_operator.Value())});
  out.push_back({"EdgeUniquenessFilterOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.edge_uniqueness_filter_operator.Value())});
  out.push_back({"EmptyResultOperator", "Operator", "Counter", static_cast<int64_t>(h.empty_result_operator.Value())});
  out.push_back({"AccumulateOperator", "Operator", "Counter", static_cast<int64_t>(h.accumulate_operator.Value())});
  out.push_back({"AggregateOperator", "Operator", "Counter", static_cast<int64_t>(h.aggregate_operator.Value())});
  out.push_back({"SkipOperator", "Operator", "Counter", static_cast<int64_t>(h.skip_operator.Value())});
  out.push_back({"LimitOperator", "Operator", "Counter", static_cast<int64_t>(h.limit_operator.Value())});
  out.push_back({"OrderByOperator", "Operator", "Counter", static_cast<int64_t>(h.order_by_operator.Value())});
  out.push_back({"MergeOperator", "Operator", "Counter", static_cast<int64_t>(h.merge_operator.Value())});
  out.push_back({"OptionalOperator", "Operator", "Counter", static_cast<int64_t>(h.optional_operator.Value())});
  out.push_back({"UnwindOperator", "Operator", "Counter", static_cast<int64_t>(h.unwind_operator.Value())});
  out.push_back({.name = "CardinalityScaleOperator",
                 .type = "Operator",
                 .metric_type = "Counter",
                 .value = static_cast<int64_t>(h.cardinality_scale_operator.Value())});
  out.push_back({"DistinctOperator", "Operator", "Counter", static_cast<int64_t>(h.distinct_operator.Value())});
  out.push_back({"UnionOperator", "Operator", "Counter", static_cast<int64_t>(h.union_operator.Value())});
  out.push_back({"CartesianOperator", "Operator", "Counter", static_cast<int64_t>(h.cartesian_operator.Value())});
  out.push_back(
      {"CallProcedureOperator", "Operator", "Counter", static_cast<int64_t>(h.call_procedure_operator.Value())});
  out.push_back({"ForeachOperator", "Operator", "Counter", static_cast<int64_t>(h.foreach_operator.Value())});
  out.push_back({"EvaluatePatternFilterOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.evaluate_pattern_filter_operator.Value())});
  out.push_back({"ApplyOperator", "Operator", "Counter", static_cast<int64_t>(h.apply_operator.Value())});
  out.push_back({"IndexedJoinOperator", "Operator", "Counter", static_cast<int64_t>(h.indexed_join_operator.Value())});
  out.push_back({"HashJoinOperator", "Operator", "Counter", static_cast<int64_t>(h.hash_join_operator.Value())});
  out.push_back({"RollUpApplyOperator", "Operator", "Counter", static_cast<int64_t>(h.roll_up_apply_operator.Value())});
  out.push_back({.name = "ConditionalOperator",
                 .type = "Operator",
                 .metric_type = "Counter",
                 .value = static_cast<int64_t>(h.conditional_operator.Value())});
  out.push_back(
      {"PeriodicCommitOperator", "Operator", "Counter", static_cast<int64_t>(h.periodic_commit_operator.Value())});
  out.push_back(
      {"PeriodicSubqueryOperator", "Operator", "Counter", static_cast<int64_t>(h.periodic_subquery_operator.Value())});
  out.push_back({"SetNestedPropertyOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.set_nested_property_operator.Value())});
  out.push_back({"RemoveNestedPropertyOperator",
                 "Operator",
                 "Counter",
                 static_cast<int64_t>(h.remove_nested_property_operator.Value())});

  // Index
  out.push_back({"ActiveLabelIndices", "Index", "Gauge", static_cast<int64_t>(h.active_label_indices.Value())});
  out.push_back(
      {"ActiveLabelPropertyIndices", "Index", "Gauge", static_cast<int64_t>(h.active_label_property_indices.Value())});
  out.push_back({"ActiveEdgeTypeIndices", "Index", "Gauge", static_cast<int64_t>(h.active_edge_type_indices.Value())});
  out.push_back({"ActiveEdgeTypePropertyIndices",
                 "Index",
                 "Gauge",
                 static_cast<int64_t>(h.active_edge_type_property_indices.Value())});
  out.push_back(
      {"ActiveEdgePropertyIndices", "Index", "Gauge", static_cast<int64_t>(h.active_edge_property_indices.Value())});
  out.push_back({"ActiveVertexPropertyIndices",
                 "Index",
                 "Gauge",
                 static_cast<int64_t>(h.active_vertex_property_indices.Value())});
  out.push_back({"ActivePointIndices", "Index", "Gauge", static_cast<int64_t>(h.active_point_indices.Value())});
  out.push_back({"ActiveTextIndices", "Index", "Gauge", static_cast<int64_t>(h.active_text_indices.Value())});
  out.push_back({"ActiveTextEdgeIndices", "Index", "Gauge", static_cast<int64_t>(h.active_text_edge_indices.Value())});
  out.push_back({"ActiveVectorIndices", "Index", "Gauge", static_cast<int64_t>(h.active_vector_indices.Value())});
  out.push_back(
      {"ActiveVectorEdgeIndices", "Index", "Gauge", static_cast<int64_t>(h.active_vector_edge_indices.Value())});

  // Constraint
  out.push_back({"ActiveExistenceConstraints",
                 "Constraint",
                 "Gauge",
                 static_cast<int64_t>(h.active_existence_constraints.Value())});
  out.push_back(
      {"ActiveUniqueConstraints", "Constraint", "Gauge", static_cast<int64_t>(h.active_unique_constraints.Value())});
  out.push_back(
      {"ActiveTypeConstraints", "Constraint", "Gauge", static_cast<int64_t>(h.active_type_constraints.Value())});

  // Stream
  out.push_back({"StreamsCreated", "Stream", "Counter", static_cast<int64_t>(h.streams_created.Value())});
  out.push_back({"MessagesConsumed", "Stream", "Counter", static_cast<int64_t>(h.messages_consumed.Value())});

  // Trigger
  out.push_back({"TriggersCreated", "Trigger", "Counter", static_cast<int64_t>(h.triggers_created.Value())});
  out.push_back({"TriggersExecuted", "Trigger", "Counter", static_cast<int64_t>(h.triggers_executed.Value())});

  // Transaction
  out.push_back({"ActiveTransactions", "Transaction", "Gauge", static_cast<int64_t>(h.active_transactions.Value())});
  // NOTE: Typo in CommitedTransactions, preserved for backwards compatibility
  // with existing deployments relying on stable JSON metrics endpoint. Fixed
  // in OpenMetrics endpoint.
  out.push_back(
      {"CommitedTransactions", "Transaction", "Counter", static_cast<int64_t>(h.committed_transactions.Value())});
  out.push_back(
      {"RolledBackTransactions", "Transaction", "Counter", static_cast<int64_t>(h.rolled_back_transactions.Value())});
  out.push_back({"FailedQuery", "Transaction", "Counter", static_cast<int64_t>(h.failed_query.Value())});
  out.push_back({"FailedPrepare", "Transaction", "Counter", static_cast<int64_t>(h.failed_prepare.Value())});
  out.push_back({"FailedPull", "Transaction", "Counter", static_cast<int64_t>(h.failed_pull.Value())});
  out.push_back({"SuccessfulQuery", "Transaction", "Counter", static_cast<int64_t>(h.successful_query.Value())});
  out.push_back(
      {"WriteWriteConflicts", "Transaction", "Counter", static_cast<int64_t>(h.write_write_conflicts.Value())});
  out.push_back({"TransientErrors", "Transaction", "Counter", static_cast<int64_t>(h.transient_errors.Value())});
  for (auto const &[counter, reason] : rv::zip(h.aborted_queries, kAbortedQueryReasons)) {
    out.push_back({.name = std::string{reason.info_name},
                   .type = "Transaction",
                   .metric_type = "Counter",
                   .value = static_cast<int64_t>(counter.Value())});
  }
  for (auto const &[index, outcome] : kReplicationFailureOutcomes | rv::enumerate) {
    out.push_back({.name = std::string{outcome.info_name},
                   .type = "Transaction",
                   .metric_type = "Counter",
                   .value = h.replication_failures.Total(static_cast<ReplicationFailureOutcome>(index))});
  }
  AppendHistogramPercentiles(out, "TransactionBeginLatency", "Transaction", *h.transaction_begin_seconds.get());
  AppendHistogramPercentiles(out, "CommitLockWaitLatency", "Transaction", *h.commit_lock_wait_seconds.get());
  AppendHistogramPercentiles(out, "CommitLatency", "Transaction", *h.commit_seconds.get());

  // QueryType
  out.push_back({"ReadQuery", "QueryType", "Counter", static_cast<int64_t>(h.read_query.Value())});
  out.push_back({"WriteQuery", "QueryType", "Counter", static_cast<int64_t>(h.write_query.Value())});
  out.push_back({"ReadWriteQuery", "QueryType", "Counter", static_cast<int64_t>(h.read_write_query.Value())});

  // TTL
  out.push_back({"DeletedNodes", "TTL", "Counter", static_cast<int64_t>(h.deleted_nodes.Value())});
  out.push_back({"DeletedEdges", "TTL", "Counter", static_cast<int64_t>(h.deleted_edges.Value())});

  // SchemaInfo
  out.push_back({"ShowSchema", "SchemaInfo", "Counter", static_cast<int64_t>(h.show_schema.Value())});

  // StorageInfo
  out.push_back(
      {"ShowStorageInfoOnDatabase", "StorageInfo", "Counter", static_cast<int64_t>(h.show_storage_info.Value())});

  // Query
  AppendHistogramPercentiles(out, "QueryExecutionLatency", "Query", *h.query_execution_latency_seconds.get());
  for (auto const &[histogram, outcome] : rv::zip(h.query_duration_seconds, kQueryOutcomes)) {
    AppendHistogramPercentiles(out, std::string{outcome.info_name}, "Query", *histogram.get());
  }

  // Snapshot
  AppendHistogramPercentiles(out, "SnapshotCreationLatency", "Snapshot", *h.snapshot_creation_latency_seconds.get());
  AppendHistogramPercentiles(out, "SnapshotRecoveryLatency", "Snapshot", *h.snapshot_recovery_latency_seconds.get());
  out.push_back({.name = "SnapshotFailuresNoSpace",
                 .type = "Snapshot",
                 .metric_type = "Counter",
                 .value = static_cast<int64_t>(h.snapshot_failures_no_space.Value())});
  out.push_back({.name = "SnapshotFailuresWriteError",
                 .type = "Snapshot",
                 .metric_type = "Counter",
                 .value = static_cast<int64_t>(h.snapshot_failures_write_error.Value())});

  return out;
}

std::vector<MetricInfo> PrometheusMetrics::GetGlobalMetricsInfoForJson() {
  auto const default_db_uuid = [&] {
    std::shared_lock const lock{databases_.mutex};
    return default_db_uuid_;
  }();
  auto const default_snapshot = default_db_uuid ? ResolveStorageSnapshot(*default_db_uuid) : StorageSnapshot{};

  std::vector<MetricInfo> out;
  auto const default_vertex_count = static_cast<int64_t>(default_snapshot.vertex_count);
  auto const default_edge_count = static_cast<int64_t>(default_snapshot.edge_count);
  out.push_back({"VertexCount", "General", "Gauge", default_vertex_count});
  out.push_back({"EdgeCount", "General", "Gauge", default_edge_count});
  out.push_back({"AverageDegree",
                 "General",
                 "Gauge",
                 default_vertex_count > 0
                     ? 2.0 * static_cast<double>(default_edge_count) / static_cast<double>(default_vertex_count)
                     : 0.0});

  // Aggregate per-db counters/gauges
  int64_t total_once_operator = 0;
  int64_t total_create_node_operator = 0;
  int64_t total_create_expand_operator = 0;
  int64_t total_scan_all_operator = 0;
  int64_t total_scan_all_by_label_operator = 0;
  int64_t total_scan_all_by_label_properties_operator = 0;
  int64_t total_scan_all_by_id_operator = 0;
  int64_t total_scan_all_by_edge_operator = 0;
  int64_t total_scan_all_by_edge_type_operator = 0;
  int64_t total_scan_all_by_edge_type_property_operator = 0;
  int64_t total_scan_all_by_edge_property_operator = 0;
  int64_t total_scan_all_by_edge_id_operator = 0;
  int64_t total_scan_all_by_point_distance_operator = 0;
  int64_t total_scan_all_by_point_withinbbox_operator = 0;
  int64_t total_expand_operator = 0;
  int64_t total_expand_variable_operator = 0;
  int64_t total_construct_named_path_operator = 0;
  int64_t total_filter_operator = 0;
  int64_t total_produce_operator = 0;
  int64_t total_delete_operator = 0;
  int64_t total_set_property_operator = 0;
  int64_t total_set_properties_operator = 0;
  int64_t total_set_labels_operator = 0;
  int64_t total_remove_property_operator = 0;
  int64_t total_remove_labels_operator = 0;
  int64_t total_edge_uniqueness_filter_operator = 0;
  int64_t total_empty_result_operator = 0;
  int64_t total_accumulate_operator = 0;
  int64_t total_aggregate_operator = 0;
  int64_t total_skip_operator = 0;
  int64_t total_limit_operator = 0;
  int64_t total_order_by_operator = 0;
  int64_t total_merge_operator = 0;
  int64_t total_optional_operator = 0;
  int64_t total_unwind_operator = 0;
  int64_t total_cardinality_scale_operator = 0;
  int64_t total_distinct_operator = 0;
  int64_t total_union_operator = 0;
  int64_t total_cartesian_operator = 0;
  int64_t total_call_procedure_operator = 0;
  int64_t total_foreach_operator = 0;
  int64_t total_evaluate_pattern_filter_operator = 0;
  int64_t total_apply_operator = 0;
  int64_t total_indexed_join_operator = 0;
  int64_t total_hash_join_operator = 0;
  int64_t total_roll_up_apply_operator = 0;
  int64_t total_conditional_operator = 0;
  int64_t total_periodic_commit_operator = 0;
  int64_t total_periodic_subquery_operator = 0;
  int64_t total_set_nested_property_operator = 0;
  int64_t total_remove_nested_property_operator = 0;
  int64_t total_active_label_indices = 0;
  int64_t total_active_label_property_indices = 0;
  int64_t total_active_edge_type_indices = 0;
  int64_t total_active_edge_type_property_indices = 0;
  int64_t total_active_edge_property_indices = 0;
  int64_t total_active_point_indices = 0;
  int64_t total_active_text_indices = 0;
  int64_t total_active_text_edge_indices = 0;
  int64_t total_active_vector_indices = 0;
  int64_t total_active_vector_edge_indices = 0;
  int64_t total_active_existence_constraints = 0;
  int64_t total_active_unique_constraints = 0;
  int64_t total_active_type_constraints = 0;
  int64_t total_streams_created = 0;
  int64_t total_messages_consumed = 0;
  int64_t total_triggers_created = 0;
  int64_t total_triggers_executed = 0;
  int64_t total_active_transactions = 0;
  int64_t total_committed_transactions = 0;
  int64_t total_rolled_back_transactions = 0;
  int64_t total_failed_query = 0;
  int64_t total_failed_prepare = 0;
  int64_t total_failed_pull = 0;
  int64_t total_successful_query = 0;
  int64_t total_write_write_conflicts = 0;
  int64_t total_transient_errors = 0;
  int64_t total_read_query = 0;
  int64_t total_write_query = 0;
  int64_t total_read_write_query = 0;
  int64_t total_deleted_nodes = 0;
  int64_t total_deleted_edges = 0;
  int64_t total_show_schema = 0;
  int64_t total_show_storage_info = 0;
  std::vector<prometheus::ClientMetric::Histogram> query_exec_hdatas;
  std::vector<prometheus::ClientMetric::Histogram> snapshot_creation_hdatas;
  std::vector<prometheus::ClientMetric::Histogram> snapshot_recovery_hdatas;
  std::vector<prometheus::ClientMetric::Histogram> gc_hdatas;
  std::vector<prometheus::ClientMetric::Histogram> gc_skiplist_hdatas;
  int64_t total_unreleased_deltas = 0;

  {
    std::shared_lock const lock{databases_.mutex};
    for (auto const &entry : databases_.entries) {
      auto const &h = entry.handles;
      total_once_operator += static_cast<int64_t>(h.once_operator.Value());
      total_create_node_operator += static_cast<int64_t>(h.create_node_operator.Value());
      total_create_expand_operator += static_cast<int64_t>(h.create_expand_operator.Value());
      total_scan_all_operator += static_cast<int64_t>(h.scan_all_operator.Value());
      total_scan_all_by_label_operator += static_cast<int64_t>(h.scan_all_by_label_operator.Value());
      total_scan_all_by_label_properties_operator +=
          static_cast<int64_t>(h.scan_all_by_label_properties_operator.Value());
      total_scan_all_by_id_operator += static_cast<int64_t>(h.scan_all_by_id_operator.Value());
      total_scan_all_by_edge_operator += static_cast<int64_t>(h.scan_all_by_edge_operator.Value());
      total_scan_all_by_edge_type_operator += static_cast<int64_t>(h.scan_all_by_edge_type_operator.Value());
      total_scan_all_by_edge_type_property_operator +=
          static_cast<int64_t>(h.scan_all_by_edge_type_property_operator.Value());
      total_scan_all_by_edge_property_operator += static_cast<int64_t>(h.scan_all_by_edge_property_operator.Value());
      total_scan_all_by_edge_id_operator += static_cast<int64_t>(h.scan_all_by_edge_id_operator.Value());
      total_scan_all_by_point_distance_operator += static_cast<int64_t>(h.scan_all_by_point_distance_operator.Value());
      total_scan_all_by_point_withinbbox_operator +=
          static_cast<int64_t>(h.scan_all_by_point_withinbbox_operator.Value());
      total_expand_operator += static_cast<int64_t>(h.expand_operator.Value());
      total_expand_variable_operator += static_cast<int64_t>(h.expand_variable_operator.Value());
      total_construct_named_path_operator += static_cast<int64_t>(h.construct_named_path_operator.Value());
      total_filter_operator += static_cast<int64_t>(h.filter_operator.Value());
      total_produce_operator += static_cast<int64_t>(h.produce_operator.Value());
      total_delete_operator += static_cast<int64_t>(h.delete_operator.Value());
      total_set_property_operator += static_cast<int64_t>(h.set_property_operator.Value());
      total_set_properties_operator += static_cast<int64_t>(h.set_properties_operator.Value());
      total_set_labels_operator += static_cast<int64_t>(h.set_labels_operator.Value());
      total_remove_property_operator += static_cast<int64_t>(h.remove_property_operator.Value());
      total_remove_labels_operator += static_cast<int64_t>(h.remove_labels_operator.Value());
      total_edge_uniqueness_filter_operator += static_cast<int64_t>(h.edge_uniqueness_filter_operator.Value());
      total_empty_result_operator += static_cast<int64_t>(h.empty_result_operator.Value());
      total_accumulate_operator += static_cast<int64_t>(h.accumulate_operator.Value());
      total_aggregate_operator += static_cast<int64_t>(h.aggregate_operator.Value());
      total_skip_operator += static_cast<int64_t>(h.skip_operator.Value());
      total_limit_operator += static_cast<int64_t>(h.limit_operator.Value());
      total_order_by_operator += static_cast<int64_t>(h.order_by_operator.Value());
      total_merge_operator += static_cast<int64_t>(h.merge_operator.Value());
      total_optional_operator += static_cast<int64_t>(h.optional_operator.Value());
      total_unwind_operator += static_cast<int64_t>(h.unwind_operator.Value());
      total_cardinality_scale_operator += static_cast<int64_t>(h.cardinality_scale_operator.Value());
      total_distinct_operator += static_cast<int64_t>(h.distinct_operator.Value());
      total_union_operator += static_cast<int64_t>(h.union_operator.Value());
      total_cartesian_operator += static_cast<int64_t>(h.cartesian_operator.Value());
      total_call_procedure_operator += static_cast<int64_t>(h.call_procedure_operator.Value());
      total_foreach_operator += static_cast<int64_t>(h.foreach_operator.Value());
      total_evaluate_pattern_filter_operator += static_cast<int64_t>(h.evaluate_pattern_filter_operator.Value());
      total_apply_operator += static_cast<int64_t>(h.apply_operator.Value());
      total_indexed_join_operator += static_cast<int64_t>(h.indexed_join_operator.Value());
      total_hash_join_operator += static_cast<int64_t>(h.hash_join_operator.Value());
      total_roll_up_apply_operator += static_cast<int64_t>(h.roll_up_apply_operator.Value());
      total_conditional_operator += static_cast<int64_t>(h.conditional_operator.Value());
      total_periodic_commit_operator += static_cast<int64_t>(h.periodic_commit_operator.Value());
      total_periodic_subquery_operator += static_cast<int64_t>(h.periodic_subquery_operator.Value());
      total_set_nested_property_operator += static_cast<int64_t>(h.set_nested_property_operator.Value());
      total_remove_nested_property_operator += static_cast<int64_t>(h.remove_nested_property_operator.Value());
      total_active_label_indices += static_cast<int64_t>(h.active_label_indices.Value());
      total_active_label_property_indices += static_cast<int64_t>(h.active_label_property_indices.Value());
      total_active_edge_type_indices += static_cast<int64_t>(h.active_edge_type_indices.Value());
      total_active_edge_type_property_indices += static_cast<int64_t>(h.active_edge_type_property_indices.Value());
      total_active_edge_property_indices += static_cast<int64_t>(h.active_edge_property_indices.Value());
      total_active_point_indices += static_cast<int64_t>(h.active_point_indices.Value());
      total_active_text_indices += static_cast<int64_t>(h.active_text_indices.Value());
      total_active_text_edge_indices += static_cast<int64_t>(h.active_text_edge_indices.Value());
      total_active_vector_indices += static_cast<int64_t>(h.active_vector_indices.Value());
      total_active_vector_edge_indices += static_cast<int64_t>(h.active_vector_edge_indices.Value());
      total_active_existence_constraints += static_cast<int64_t>(h.active_existence_constraints.Value());
      total_active_unique_constraints += static_cast<int64_t>(h.active_unique_constraints.Value());
      total_active_type_constraints += static_cast<int64_t>(h.active_type_constraints.Value());
      total_streams_created += static_cast<int64_t>(h.streams_created.Value());
      total_messages_consumed += static_cast<int64_t>(h.messages_consumed.Value());
      total_triggers_created += static_cast<int64_t>(h.triggers_created.Value());
      total_triggers_executed += static_cast<int64_t>(h.triggers_executed.Value());
      total_active_transactions += static_cast<int64_t>(h.active_transactions.Value());
      total_committed_transactions += static_cast<int64_t>(h.committed_transactions.Value());
      total_rolled_back_transactions += static_cast<int64_t>(h.rolled_back_transactions.Value());
      total_failed_query += static_cast<int64_t>(h.failed_query.Value());
      total_failed_prepare += static_cast<int64_t>(h.failed_prepare.Value());
      total_failed_pull += static_cast<int64_t>(h.failed_pull.Value());
      total_successful_query += static_cast<int64_t>(h.successful_query.Value());
      total_write_write_conflicts += static_cast<int64_t>(h.write_write_conflicts.Value());
      total_transient_errors += static_cast<int64_t>(h.transient_errors.Value());
      total_read_query += static_cast<int64_t>(h.read_query.Value());
      total_write_query += static_cast<int64_t>(h.write_query.Value());
      total_read_write_query += static_cast<int64_t>(h.read_write_query.Value());
      total_deleted_nodes += static_cast<int64_t>(h.deleted_nodes.Value());
      total_deleted_edges += static_cast<int64_t>(h.deleted_edges.Value());
      total_show_schema += static_cast<int64_t>(h.show_schema.Value());
      total_show_storage_info += static_cast<int64_t>(h.show_storage_info.Value());
      query_exec_hdatas.push_back(h.query_execution_latency_seconds.Collect().histogram);
      snapshot_creation_hdatas.push_back(h.snapshot_creation_latency_seconds.Collect().histogram);
      snapshot_recovery_hdatas.push_back(h.snapshot_recovery_latency_seconds.Collect().histogram);
      gc_hdatas.push_back(h.gc_latency_seconds.Collect().histogram);
      gc_skiplist_hdatas.push_back(h.gc_skiplist_cleanup_latency_seconds.Collect().histogram);
      total_unreleased_deltas += static_cast<int64_t>(entry.handles.unreleased_delta_objects.Value());
    }
  }

  out.push_back({"DiskUsage", "Memory", "Gauge", static_cast<int64_t>(default_snapshot.disk_usage)});
  out.push_back({"MemoryRes", "Memory", "Gauge", static_cast<int64_t>(utils::GetMemoryRES())});
  out.push_back({"UnreleasedDeltaObjects", "Memory", "Gauge", total_unreleased_deltas});

  // Operator
  out.push_back({"OnceOperator", "Operator", "Counter", total_once_operator});
  out.push_back({"CreateNodeOperator", "Operator", "Counter", total_create_node_operator});
  out.push_back({"CreateExpandOperator", "Operator", "Counter", total_create_expand_operator});
  out.push_back({"ScanAllOperator", "Operator", "Counter", total_scan_all_operator});
  out.push_back({"ScanAllByLabelOperator", "Operator", "Counter", total_scan_all_by_label_operator});
  out.push_back(
      {"ScanAllByLabelPropertiesOperator", "Operator", "Counter", total_scan_all_by_label_properties_operator});
  out.push_back({"ScanAllByIdOperator", "Operator", "Counter", total_scan_all_by_id_operator});
  out.push_back({"ScanAllByEdgeOperator", "Operator", "Counter", total_scan_all_by_edge_operator});
  out.push_back({"ScanAllByEdgeTypeOperator", "Operator", "Counter", total_scan_all_by_edge_type_operator});
  out.push_back(
      {"ScanAllByEdgeTypePropertyOperator", "Operator", "Counter", total_scan_all_by_edge_type_property_operator});
  out.push_back({"ScanAllByEdgePropertyOperator", "Operator", "Counter", total_scan_all_by_edge_property_operator});
  out.push_back({"ScanAllByEdgeIdOperator", "Operator", "Counter", total_scan_all_by_edge_id_operator});
  out.push_back({"ScanAllByPointDistanceOperator", "Operator", "Counter", total_scan_all_by_point_distance_operator});
  out.push_back(
      {"ScanAllByPointWithinbboxOperator", "Operator", "Counter", total_scan_all_by_point_withinbbox_operator});
  out.push_back({"ExpandOperator", "Operator", "Counter", total_expand_operator});
  out.push_back({"ExpandVariableOperator", "Operator", "Counter", total_expand_variable_operator});
  out.push_back({"ConstructNamedPathOperator", "Operator", "Counter", total_construct_named_path_operator});
  out.push_back({"FilterOperator", "Operator", "Counter", total_filter_operator});
  out.push_back({"ProduceOperator", "Operator", "Counter", total_produce_operator});
  out.push_back({"DeleteOperator", "Operator", "Counter", total_delete_operator});
  out.push_back({"SetPropertyOperator", "Operator", "Counter", total_set_property_operator});
  out.push_back({"SetPropertiesOperator", "Operator", "Counter", total_set_properties_operator});
  out.push_back({"SetLabelsOperator", "Operator", "Counter", total_set_labels_operator});
  out.push_back({"RemovePropertyOperator", "Operator", "Counter", total_remove_property_operator});
  out.push_back({"RemoveLabelsOperator", "Operator", "Counter", total_remove_labels_operator});
  out.push_back({"EdgeUniquenessFilterOperator", "Operator", "Counter", total_edge_uniqueness_filter_operator});
  out.push_back({"EmptyResultOperator", "Operator", "Counter", total_empty_result_operator});
  out.push_back({"AccumulateOperator", "Operator", "Counter", total_accumulate_operator});
  out.push_back({"AggregateOperator", "Operator", "Counter", total_aggregate_operator});
  out.push_back({"SkipOperator", "Operator", "Counter", total_skip_operator});
  out.push_back({"LimitOperator", "Operator", "Counter", total_limit_operator});
  out.push_back({"OrderByOperator", "Operator", "Counter", total_order_by_operator});
  out.push_back({"MergeOperator", "Operator", "Counter", total_merge_operator});
  out.push_back({"OptionalOperator", "Operator", "Counter", total_optional_operator});
  out.push_back({"UnwindOperator", "Operator", "Counter", total_unwind_operator});
  out.push_back({.name = "CardinalityScaleOperator",
                 .type = "Operator",
                 .metric_type = "Counter",
                 .value = total_cardinality_scale_operator});
  out.push_back({"DistinctOperator", "Operator", "Counter", total_distinct_operator});
  out.push_back({"UnionOperator", "Operator", "Counter", total_union_operator});
  out.push_back({"CartesianOperator", "Operator", "Counter", total_cartesian_operator});
  out.push_back({"CallProcedureOperator", "Operator", "Counter", total_call_procedure_operator});
  out.push_back({"ForeachOperator", "Operator", "Counter", total_foreach_operator});
  out.push_back({"EvaluatePatternFilterOperator", "Operator", "Counter", total_evaluate_pattern_filter_operator});
  out.push_back({"ApplyOperator", "Operator", "Counter", total_apply_operator});
  out.push_back({"IndexedJoinOperator", "Operator", "Counter", total_indexed_join_operator});
  out.push_back({"HashJoinOperator", "Operator", "Counter", total_hash_join_operator});
  out.push_back({"RollUpApplyOperator", "Operator", "Counter", total_roll_up_apply_operator});
  out.push_back({.name = "ConditionalOperator",
                 .type = "Operator",
                 .metric_type = "Counter",
                 .value = total_conditional_operator});
  out.push_back({"PeriodicCommitOperator", "Operator", "Counter", total_periodic_commit_operator});
  out.push_back({"PeriodicSubqueryOperator", "Operator", "Counter", total_periodic_subquery_operator});
  out.push_back({"SetNestedPropertyOperator", "Operator", "Counter", total_set_nested_property_operator});
  out.push_back({"RemoveNestedPropertyOperator", "Operator", "Counter", total_remove_nested_property_operator});

  // Index
  out.push_back({"ActiveLabelIndices", "Index", "Gauge", total_active_label_indices});
  out.push_back({"ActiveLabelPropertyIndices", "Index", "Gauge", total_active_label_property_indices});
  out.push_back({"ActiveEdgeTypeIndices", "Index", "Gauge", total_active_edge_type_indices});
  out.push_back({"ActiveEdgeTypePropertyIndices", "Index", "Gauge", total_active_edge_type_property_indices});
  out.push_back({"ActiveEdgePropertyIndices", "Index", "Gauge", total_active_edge_property_indices});
  out.push_back({"ActivePointIndices", "Index", "Gauge", total_active_point_indices});
  out.push_back({"ActiveTextIndices", "Index", "Gauge", total_active_text_indices});
  out.push_back({"ActiveTextEdgeIndices", "Index", "Gauge", total_active_text_edge_indices});
  out.push_back({"ActiveVectorIndices", "Index", "Gauge", total_active_vector_indices});
  out.push_back({"ActiveVectorEdgeIndices", "Index", "Gauge", total_active_vector_edge_indices});

  // Constraint
  out.push_back({"ActiveExistenceConstraints", "Constraint", "Gauge", total_active_existence_constraints});
  out.push_back({"ActiveUniqueConstraints", "Constraint", "Gauge", total_active_unique_constraints});
  out.push_back({"ActiveTypeConstraints", "Constraint", "Gauge", total_active_type_constraints});

  // Stream
  out.push_back({"StreamsCreated", "Stream", "Counter", total_streams_created});
  out.push_back({"MessagesConsumed", "Stream", "Counter", total_messages_consumed});

  // Trigger
  out.push_back({"TriggersCreated", "Trigger", "Counter", total_triggers_created});
  out.push_back({"TriggersExecuted", "Trigger", "Counter", total_triggers_executed});

  // Transaction
  out.push_back({"ActiveTransactions", "Transaction", "Gauge", total_active_transactions});
  // NOTE: Typo in CommitedTransactions, preserved for backwards compatibility
  // with existing deployments relying on stable JSON metrics endpoint. Fixed
  // in OpenMetrics endpoint.
  out.push_back({"CommitedTransactions", "Transaction", "Counter", total_committed_transactions});
  out.push_back({"RolledBackTransactions", "Transaction", "Counter", total_rolled_back_transactions});
  // Add global fallback counters (fired when no db context is available) to the per-db totals
  out.push_back({"TransientErrors",
                 "Transaction",
                 "Counter",
                 total_transient_errors + static_cast<int64_t>(global.transient_errors->Value())});
  out.push_back({"FailedQuery",
                 "Transaction",
                 "Counter",
                 total_failed_query + static_cast<int64_t>(global.failed_query->Value())});
  out.push_back({"FailedPrepare",
                 "Transaction",
                 "Counter",
                 total_failed_prepare + static_cast<int64_t>(global.failed_prepare->Value())});
  out.push_back(
      {"FailedPull", "Transaction", "Counter", total_failed_pull + static_cast<int64_t>(global.failed_pull->Value())});
  out.push_back({"SuccessfulQuery",
                 "Transaction",
                 "Counter",
                 total_successful_query + static_cast<int64_t>(global.successful_query->Value())});
  out.push_back({"WriteWriteConflicts", "Transaction", "Counter", total_write_write_conflicts});

  // QueryType — include global fallback counters for queries fired without a db context
  out.push_back(
      {"ReadQuery", "QueryType", "Counter", total_read_query + static_cast<int64_t>(global.read_query->Value())});
  out.push_back(
      {"WriteQuery", "QueryType", "Counter", total_write_query + static_cast<int64_t>(global.write_query->Value())});
  out.push_back({"ReadWriteQuery",
                 "QueryType",
                 "Counter",
                 total_read_write_query + static_cast<int64_t>(global.read_write_query->Value())});

  // TTL
  out.push_back({"DeletedNodes", "TTL", "Counter", total_deleted_nodes});
  out.push_back({"DeletedEdges", "TTL", "Counter", total_deleted_edges});

  // SchemaInfo
  out.push_back({"ShowSchema", "SchemaInfo", "Counter", total_show_schema});

  // StorageInfo — per-db total (sum across all databases)
  out.push_back({"ShowStorageInfoOnDatabase", "StorageInfo", "Counter", total_show_storage_info});

  // Query
  AppendMergedHistogramPercentiles(out, "QueryExecutionLatency", "Query", query_exec_hdatas);

  // Snapshot
  AppendMergedHistogramPercentiles(out, "SnapshotCreationLatency", "Snapshot", snapshot_creation_hdatas);
  AppendMergedHistogramPercentiles(out, "SnapshotRecoveryLatency", "Snapshot", snapshot_recovery_hdatas);

  // Memory (GC histograms)
  AppendMergedHistogramPercentiles(out, "GCLatency", "Memory", gc_hdatas);
  AppendMergedHistogramPercentiles(out, "GCSkiplistCleanupLatency", "Memory", gc_skiplist_hdatas);

  auto const global_metrics_info = GetGlobalMetricsInfo();
  out.insert(out.end(), global_metrics_info.begin(), global_metrics_info.end());

  if (!flags::CoordinationSetupInstance().IsCoordinator()) {
    return out;
  }

  for (auto &info : out) {
    if (info.type != "HighAvailability" || info.metric_type != "Counter" ||
        !IsLegacyCoordinatorDeltaMetric(info.name)) {
      continue;
    }
    auto *current = std::get_if<int64_t>(&info.value);
    if (current == nullptr) continue;

    auto [it, inserted] = legacy_json_prev_ha_counter_values_.emplace(info.name, *current);
    if (inserted) {
      continue;
    }

    int64_t const delta = *current - it->second;
    it->second = *current;
    info.value = delta;
  }
  return out;
}

std::vector<MetricInfo> PrometheusMetrics::GetProcessMetricsInfo() const {
  std::vector<MetricInfo> out;
  out.push_back({.name = "ProcessStartTime",
                 .type = "General",
                 .metric_type = "Gauge",
                 .value = static_cast<int64_t>(process_start_time_->Value())});
  if (worker_pool_resolver_) {
    auto const pool = worker_pool_resolver_();
    out.push_back(
        {.name = "Workers", .type = "General", .metric_type = "Gauge", .value = static_cast<int64_t>(pool.workers)});
    out.push_back(
        {.name = "WorkersBusy", .type = "General", .metric_type = "Gauge", .value = static_cast<int64_t>(pool.busy)});
    out.push_back({.name = "WorkerQueueLength",
                   .type = "General",
                   .metric_type = "Gauge",
                   .value = static_cast<int64_t>(pool.queued)});
  }
  return out;
}

std::vector<MetricInfo> PrometheusMetrics::GetGlobalMetricsInfo() const {
  std::vector<MetricInfo> out;

  // Memory (global only)
  auto const memory_res = utils::GetMemoryRES();
  out.push_back(
      {.name = "MemoryRes", .type = "Memory", .metric_type = "Gauge", .value = static_cast<int64_t>(memory_res)});
  out.push_back({.name = "PeakMemoryRes",
                 .type = "Memory",
                 .metric_type = "Gauge",
                 .value = static_cast<int64_t>(UpdateAndGetPeakMemoryRes(memory_res))});

  // Hot/cold databases (global only)
  out.push_back({"DatabaseSuspends", "HotCold", "Counter", static_cast<int64_t>(global.database_suspends->Value())});
  out.push_back({"DatabaseResumes", "HotCold", "Counter", static_cast<int64_t>(global.database_resumes->Value())});
  out.push_back({"ColdDatabases", "HotCold", "Gauge", static_cast<int64_t>(global.cold_databases->Value())});
  AppendHistogramPercentiles(out, "DatabaseSuspendLatency", "HotCold", *global.database_suspend_latency_seconds);
  AppendHistogramPercentiles(out, "DatabaseResumeLatency", "HotCold", *global.database_resume_latency_seconds);
#ifdef MG_ENTERPRISE
  // Graph versioning (global only)
  out.push_back({.name = "VersioningBranchesCreated",
                 .type = "Versioning",
                 .metric_type = "Counter",
                 .value = static_cast<int64_t>(global.versioning_branches_created->Value())});
  out.push_back({.name = "VersioningBranchesDropped",
                 .type = "Versioning",
                 .metric_type = "Counter",
                 .value = static_cast<int64_t>(global.versioning_branches_dropped->Value())});
  out.push_back({.name = "VersioningActiveBranches",
                 .type = "Versioning",
                 .metric_type = "Gauge",
                 .value = static_cast<int64_t>(global.versioning_active_branches->Value())});
  out.push_back({.name = "VersioningActiveSessions",
                 .type = "Versioning",
                 .metric_type = "Gauge",
                 .value = static_cast<int64_t>(global.versioning_active_sessions->Value())});
#endif

  // Session
  out.push_back({"ActiveSessions", "Session", "Gauge", static_cast<int64_t>(global.active_sessions->Value())});
  out.push_back({"ActiveBoltSessions", "Session", "Gauge", static_cast<int64_t>(global.active_bolt_sessions->Value())});
  out.push_back({"ActiveTCPSessions", "Session", "Gauge", static_cast<int64_t>(global.active_tcp_sessions->Value())});
  out.push_back({"ActiveSSLSessions", "Session", "Gauge", static_cast<int64_t>(global.active_ssl_sessions->Value())});
  out.push_back(
      {"ActiveWebSocketSessions", "Session", "Gauge", static_cast<int64_t>(global.active_websocket_sessions->Value())});
  out.push_back({"BoltMessages", "Session", "Counter", static_cast<int64_t>(global.bolt_messages->Value())});

  // HighAvailability counters
  out.push_back({"SuccessfulFailovers",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.successful_failovers->Value())});
  out.push_back({"RaftFailedFailovers",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.raft_failed_failovers->Value())});
  out.push_back({"NoAliveInstanceFailedFailovers",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.no_alive_instance_failed_failovers->Value())});
  out.push_back({"BecomeLeaderSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.become_leader_success->Value())});
  out.push_back({"FailedToBecomeLeader",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.failed_to_become_leader->Value())});
  out.push_back({"ShowInstance", "HighAvailability", "Counter", static_cast<int64_t>(global.show_instance->Value())});
  out.push_back({"ShowInstances", "HighAvailability", "Counter", static_cast<int64_t>(global.show_instances->Value())});
  out.push_back(
      {"DemoteInstance", "HighAvailability", "Counter", static_cast<int64_t>(global.demote_instance->Value())});
  out.push_back({"UnregisterReplInstance",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.unregister_repl_instance->Value())});
  out.push_back({"RemoveCoordInstance",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.remove_coord_instance->Value())});
  auto const recoveries = ReplicaRecoveries();
  out.push_back({.name = "ReplicaRecoverySuccess",
                 .type = "HighAvailability",
                 .metric_type = "Counter",
                 .value = recoveries.success});
  out.push_back(
      {.name = "ReplicaRecoveryFail", .type = "HighAvailability", .metric_type = "Counter", .value = recoveries.fail});
  out.push_back(
      {.name = "ReplicaRecoverySkip", .type = "HighAvailability", .metric_type = "Counter", .value = recoveries.skip});
  out.push_back({"StateCheckRpcSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.state_check_rpc_success->Value())});
  out.push_back(
      {"StateCheckRpcFail", "HighAvailability", "Counter", static_cast<int64_t>(global.state_check_rpc_fail->Value())});
  out.push_back({"UnregisterReplicaRpcSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.unregister_replica_rpc_success->Value())});
  out.push_back({"UnregisterReplicaRpcFail",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.unregister_replica_rpc_fail->Value())});
  out.push_back({"PromoteToMainRpcSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.promote_to_main_rpc_success->Value())});
  out.push_back({"PromoteToMainRpcFail",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.promote_to_main_rpc_fail->Value())});
  out.push_back({"DemoteMainToReplicaRpcSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.demote_main_to_replica_rpc_success->Value())});
  out.push_back({"DemoteMainToReplicaRpcFail",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.demote_main_to_replica_rpc_fail->Value())});
  out.push_back({"RegisterReplicaOnMainRpcSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.register_replica_on_main_rpc_success->Value())});
  out.push_back({"RegisterReplicaOnMainRpcFail",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.register_replica_on_main_rpc_fail->Value())});
  out.push_back({"SwapMainUUIDRpcSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.swap_main_uuid_rpc_success->Value())});
  out.push_back({"SwapMainUUIDRpcFail",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.swap_main_uuid_rpc_fail->Value())});
  out.push_back({"GetDatabaseHistoriesRpcSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.get_database_histories_rpc_success->Value())});
  out.push_back({"GetDatabaseHistoriesRpcFail",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.get_database_histories_rpc_fail->Value())});
  out.push_back({"UpdateDataInstanceConfigRpcSuccess",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.update_data_instance_config_rpc_success->Value())});
  out.push_back({"UpdateDataInstanceConfigRpcFail",
                 "HighAvailability",
                 "Counter",
                 static_cast<int64_t>(global.update_data_instance_config_rpc_fail->Value())});

  // HighAvailability histograms
  AppendHistogramPercentiles(out, "InstanceSuccCallback", "HighAvailability", *global.instance_succ_callback_seconds);
  AppendHistogramPercentiles(out, "InstanceFailCallback", "HighAvailability", *global.instance_fail_callback_seconds);
  AppendHistogramPercentiles(
      out, "ChooseMostUpToDateInstance", "HighAvailability", *global.choose_most_up_to_date_instance_seconds);
  AppendHistogramPercentiles(out, "SocketConnect", "HighAvailability", *global.socket_connect_seconds);
  AppendMergedHistogramPercentiles(
      out, "ReplicaStream", "HighAvailability", ReplicaHistograms(&ReplicaMetricHandles::replica_stream_seconds));
  AppendHistogramPercentiles(out, "DataFailover", "HighAvailability", *global.data_failover_seconds);
  AppendMergedHistogramPercentiles(out,
                                   "StartTxnReplication",
                                   "HighAvailability",
                                   ReplicaHistograms(&ReplicaMetricHandles::start_txn_replication_seconds));
  AppendMergedHistogramPercentiles(out,
                                   "FinalizeTxnReplication",
                                   "HighAvailability",
                                   ReplicaHistograms(&ReplicaMetricHandles::finalize_txn_replication_seconds));
  AppendHistogramPercentiles(out, "PromoteToMainRpc", "HighAvailability", *global.promote_to_main_rpc_seconds);
  AppendHistogramPercentiles(
      out, "DemoteMainToReplicaRpc", "HighAvailability", *global.demote_main_to_replica_rpc_seconds);
  AppendHistogramPercentiles(
      out, "RegisterReplicaOnMainRpc", "HighAvailability", *global.register_replica_on_main_rpc_seconds);
  AppendHistogramPercentiles(out, "UnregisterReplicaRpc", "HighAvailability", *global.unregister_replica_rpc_seconds);
  AppendMergedHistogramPercentiles(out, "StateCheckRpc", "HighAvailability", StateCheckHistograms());
  AppendHistogramPercentiles(
      out, "GetDatabaseHistoriesRpc", "HighAvailability", *global.get_database_histories_rpc_seconds);
  AppendMergedHistogramPercentiles(
      out, "HeartbeatRpc", "HighAvailability", ReplicaHistograms(&ReplicaMetricHandles::heartbeat_rpc_seconds));
  AppendMergedHistogramPercentiles(out,
                                   "PrepareCommitRpc",
                                   "HighAvailability",
                                   ReplicaHistograms(&ReplicaMetricHandles::prepare_commit_rpc_seconds));
  AppendMergedHistogramPercentiles(
      out, "SnapshotRpc", "HighAvailability", ReplicaHistograms(&ReplicaMetricHandles::snapshot_rpc_seconds));
  AppendMergedHistogramPercentiles(
      out, "CurrentWalRpc", "HighAvailability", ReplicaHistograms(&ReplicaMetricHandles::current_wal_rpc_seconds));
  AppendMergedHistogramPercentiles(
      out, "WalFilesRpc", "HighAvailability", ReplicaHistograms(&ReplicaMetricHandles::wal_files_rpc_seconds));
  AppendMergedHistogramPercentiles(out,
                                   "FrequentHeartbeatRpc",
                                   "HighAvailability",
                                   ReplicaHistograms(&ReplicaMetricHandles::frequent_heartbeat_rpc_seconds));
  AppendMergedHistogramPercentiles(out,
                                   "SystemRecoveryRpc",
                                   "HighAvailability",
                                   ReplicaHistograms(&ReplicaMetricHandles::system_recovery_rpc_seconds));
  AppendHistogramPercentiles(
      out, "UpdateDataInstanceConfigRpc", "HighAvailability", *global.update_data_instance_config_rpc_seconds);
  AppendHistogramPercentiles(out, "GetHistories", "HighAvailability", *global.get_histories_seconds);

  // Per-instance replication transfer throughput (bytes/s)
  AppendThroughputPercentiles(out, "SnapshotThroughput", "HighAvailability", snapshot_throughput_);
  AppendThroughputPercentiles(out, "WalThroughput", "HighAvailability", wal_throughput_);

  // StorageInfo global/system level (no-db SHOW STORAGE INFO)
  out.push_back({"ShowStorageInfo", "StorageInfo", "Counter", static_cast<int64_t>(global.show_storage_info->Value())});

  return out;
}

nlohmann::json PrometheusMetrics::GetTelemetryCounters() const {
  // Aggregate per-db counters
  int64_t read_query = 0;
  int64_t write_query = 0;
  int64_t read_write_query = 0;
  int64_t once_op = 0;
  int64_t create_node_op = 0;
  int64_t create_expand_op = 0;
  int64_t scan_all_op = 0;
  int64_t scan_all_label_op = 0;
  int64_t scan_all_label_props_op = 0;
  int64_t scan_all_id_op = 0;
  int64_t scan_all_edge_op = 0;
  int64_t scan_all_edge_type_op = 0;
  int64_t scan_all_edge_type_prop_op = 0;
  int64_t scan_all_edge_prop_op = 0;
  int64_t scan_all_edge_id_op = 0;
  int64_t scan_all_point_dist_op = 0;
  int64_t scan_all_point_bbox_op = 0;
  int64_t expand_op = 0;
  int64_t expand_var_op = 0;
  int64_t construct_path_op = 0;
  int64_t filter_op = 0;
  int64_t produce_op = 0;
  int64_t delete_op = 0;
  int64_t set_prop_op = 0;
  int64_t set_props_op = 0;
  int64_t set_labels_op = 0;
  int64_t remove_prop_op = 0;
  int64_t remove_labels_op = 0;
  int64_t edge_uniq_op = 0;
  int64_t empty_result_op = 0;
  int64_t accumulate_op = 0;
  int64_t aggregate_op = 0;
  int64_t skip_op = 0;
  int64_t limit_op = 0;
  int64_t order_by_op = 0;
  int64_t merge_op = 0;
  int64_t optional_op = 0;
  int64_t unwind_op = 0;
  int64_t cardinality_scale_op = 0;
  int64_t distinct_op = 0;
  int64_t union_op = 0;
  int64_t cartesian_op = 0;
  int64_t call_proc_op = 0;
  int64_t foreach_op = 0;
  int64_t eval_pattern_op = 0;
  int64_t apply_op = 0;
  int64_t indexed_join_op = 0;
  int64_t hash_join_op = 0;
  int64_t roll_up_op = 0;
  int64_t conditional_op = 0;
  int64_t periodic_commit_op = 0;
  int64_t periodic_subquery_op = 0;
  int64_t set_nested_prop_op = 0;
  int64_t remove_nested_prop_op = 0;
  int64_t label_idx = 0;
  int64_t label_prop_idx = 0;
  int64_t edge_type_idx = 0;
  int64_t edge_type_prop_idx = 0;
  int64_t edge_prop_idx = 0;
  int64_t point_idx = 0;
  int64_t text_idx = 0;
  int64_t text_edge_idx = 0;
  int64_t vector_idx = 0;
  int64_t vector_edge_idx = 0;
  int64_t exist_constr = 0;
  int64_t unique_constr = 0;
  int64_t type_constr = 0;
  int64_t streams_created = 0;
  int64_t messages_consumed = 0;
  int64_t triggers_created = 0;
  int64_t triggers_executed = 0;
  int64_t active_sessions_v = 0;
  int64_t active_bolt_v = 0;
  int64_t active_tcp_v = 0;
  int64_t active_ssl_v = 0;
  int64_t active_ws_v = 0;
  int64_t bolt_messages_v = 0;
  int64_t active_txn = 0;
  int64_t committed_txn = 0;
  int64_t rolled_back_txn = 0;
  int64_t failed_query = 0;
  int64_t failed_prepare = 0;
  int64_t failed_pull = 0;
  int64_t successful_query = 0;
  int64_t ww_conflicts = 0;
  int64_t transient_errors = 0;
  int64_t unreleased_deltas = 0;
  int64_t deleted_nodes = 0;
  int64_t deleted_edges = 0;
  int64_t show_schema = 0;
  int64_t show_storage_info = 0;

  {
    std::shared_lock const lock{databases_.mutex};
    for (auto const &entry : databases_.entries) {
      auto const &h = entry.handles;
      read_query += static_cast<int64_t>(h.read_query.Value());
      write_query += static_cast<int64_t>(h.write_query.Value());
      read_write_query += static_cast<int64_t>(h.read_write_query.Value());
      once_op += static_cast<int64_t>(h.once_operator.Value());
      create_node_op += static_cast<int64_t>(h.create_node_operator.Value());
      create_expand_op += static_cast<int64_t>(h.create_expand_operator.Value());
      scan_all_op += static_cast<int64_t>(h.scan_all_operator.Value());
      scan_all_label_op += static_cast<int64_t>(h.scan_all_by_label_operator.Value());
      scan_all_label_props_op += static_cast<int64_t>(h.scan_all_by_label_properties_operator.Value());
      scan_all_id_op += static_cast<int64_t>(h.scan_all_by_id_operator.Value());
      scan_all_edge_op += static_cast<int64_t>(h.scan_all_by_edge_operator.Value());
      scan_all_edge_type_op += static_cast<int64_t>(h.scan_all_by_edge_type_operator.Value());
      scan_all_edge_type_prop_op += static_cast<int64_t>(h.scan_all_by_edge_type_property_operator.Value());
      scan_all_edge_prop_op += static_cast<int64_t>(h.scan_all_by_edge_property_operator.Value());
      scan_all_edge_id_op += static_cast<int64_t>(h.scan_all_by_edge_id_operator.Value());
      scan_all_point_dist_op += static_cast<int64_t>(h.scan_all_by_point_distance_operator.Value());
      scan_all_point_bbox_op += static_cast<int64_t>(h.scan_all_by_point_withinbbox_operator.Value());
      expand_op += static_cast<int64_t>(h.expand_operator.Value());
      expand_var_op += static_cast<int64_t>(h.expand_variable_operator.Value());
      construct_path_op += static_cast<int64_t>(h.construct_named_path_operator.Value());
      filter_op += static_cast<int64_t>(h.filter_operator.Value());
      produce_op += static_cast<int64_t>(h.produce_operator.Value());
      delete_op += static_cast<int64_t>(h.delete_operator.Value());
      set_prop_op += static_cast<int64_t>(h.set_property_operator.Value());
      set_props_op += static_cast<int64_t>(h.set_properties_operator.Value());
      set_labels_op += static_cast<int64_t>(h.set_labels_operator.Value());
      remove_prop_op += static_cast<int64_t>(h.remove_property_operator.Value());
      remove_labels_op += static_cast<int64_t>(h.remove_labels_operator.Value());
      edge_uniq_op += static_cast<int64_t>(h.edge_uniqueness_filter_operator.Value());
      empty_result_op += static_cast<int64_t>(h.empty_result_operator.Value());
      accumulate_op += static_cast<int64_t>(h.accumulate_operator.Value());
      aggregate_op += static_cast<int64_t>(h.aggregate_operator.Value());
      skip_op += static_cast<int64_t>(h.skip_operator.Value());
      limit_op += static_cast<int64_t>(h.limit_operator.Value());
      order_by_op += static_cast<int64_t>(h.order_by_operator.Value());
      merge_op += static_cast<int64_t>(h.merge_operator.Value());
      optional_op += static_cast<int64_t>(h.optional_operator.Value());
      unwind_op += static_cast<int64_t>(h.unwind_operator.Value());
      cardinality_scale_op += static_cast<int64_t>(h.cardinality_scale_operator.Value());
      distinct_op += static_cast<int64_t>(h.distinct_operator.Value());
      union_op += static_cast<int64_t>(h.union_operator.Value());
      cartesian_op += static_cast<int64_t>(h.cartesian_operator.Value());
      call_proc_op += static_cast<int64_t>(h.call_procedure_operator.Value());
      foreach_op += static_cast<int64_t>(h.foreach_operator.Value());
      eval_pattern_op += static_cast<int64_t>(h.evaluate_pattern_filter_operator.Value());
      apply_op += static_cast<int64_t>(h.apply_operator.Value());
      indexed_join_op += static_cast<int64_t>(h.indexed_join_operator.Value());
      hash_join_op += static_cast<int64_t>(h.hash_join_operator.Value());
      roll_up_op += static_cast<int64_t>(h.roll_up_apply_operator.Value());
      conditional_op += static_cast<int64_t>(h.conditional_operator.Value());
      periodic_commit_op += static_cast<int64_t>(h.periodic_commit_operator.Value());
      periodic_subquery_op += static_cast<int64_t>(h.periodic_subquery_operator.Value());
      set_nested_prop_op += static_cast<int64_t>(h.set_nested_property_operator.Value());
      remove_nested_prop_op += static_cast<int64_t>(h.remove_nested_property_operator.Value());
      label_idx += static_cast<int64_t>(h.active_label_indices.Value());
      label_prop_idx += static_cast<int64_t>(h.active_label_property_indices.Value());
      edge_type_idx += static_cast<int64_t>(h.active_edge_type_indices.Value());
      edge_type_prop_idx += static_cast<int64_t>(h.active_edge_type_property_indices.Value());
      edge_prop_idx += static_cast<int64_t>(h.active_edge_property_indices.Value());
      point_idx += static_cast<int64_t>(h.active_point_indices.Value());
      text_idx += static_cast<int64_t>(h.active_text_indices.Value());
      text_edge_idx += static_cast<int64_t>(h.active_text_edge_indices.Value());
      vector_idx += static_cast<int64_t>(h.active_vector_indices.Value());
      vector_edge_idx += static_cast<int64_t>(h.active_vector_edge_indices.Value());
      exist_constr += static_cast<int64_t>(h.active_existence_constraints.Value());
      unique_constr += static_cast<int64_t>(h.active_unique_constraints.Value());
      type_constr += static_cast<int64_t>(h.active_type_constraints.Value());
      streams_created += static_cast<int64_t>(h.streams_created.Value());
      messages_consumed += static_cast<int64_t>(h.messages_consumed.Value());
      triggers_created += static_cast<int64_t>(h.triggers_created.Value());
      triggers_executed += static_cast<int64_t>(h.triggers_executed.Value());
      active_txn += static_cast<int64_t>(h.active_transactions.Value());
      committed_txn += static_cast<int64_t>(h.committed_transactions.Value());
      rolled_back_txn += static_cast<int64_t>(h.rolled_back_transactions.Value());
      failed_query += static_cast<int64_t>(h.failed_query.Value());
      failed_prepare += static_cast<int64_t>(h.failed_prepare.Value());
      failed_pull += static_cast<int64_t>(h.failed_pull.Value());
      successful_query += static_cast<int64_t>(h.successful_query.Value());
      ww_conflicts += static_cast<int64_t>(h.write_write_conflicts.Value());
      transient_errors += static_cast<int64_t>(h.transient_errors.Value());
      unreleased_deltas += static_cast<int64_t>(h.unreleased_delta_objects.Value());
      deleted_nodes += static_cast<int64_t>(h.deleted_nodes.Value());
      deleted_edges += static_cast<int64_t>(h.deleted_edges.Value());
      show_schema += static_cast<int64_t>(h.show_schema.Value());
      show_storage_info += static_cast<int64_t>(h.show_storage_info.Value());
    }
  }

  // Global counters (sessions, HA)
  active_sessions_v += static_cast<int64_t>(global.active_sessions->Value());
  active_bolt_v += static_cast<int64_t>(global.active_bolt_sessions->Value());
  active_tcp_v += static_cast<int64_t>(global.active_tcp_sessions->Value());
  active_ssl_v += static_cast<int64_t>(global.active_ssl_sessions->Value());
  active_ws_v += static_cast<int64_t>(global.active_websocket_sessions->Value());
  bolt_messages_v += static_cast<int64_t>(global.bolt_messages->Value());
  auto const recoveries = ReplicaRecoveries();

  // clang-format off
  return {
    {"ReadQuery", read_query},
    {"WriteQuery", write_query},
    {"ReadWriteQuery", read_write_query},
    {"OnceOperator", once_op},
    {"CreateNodeOperator", create_node_op},
    {"CreateExpandOperator", create_expand_op},
    {"ScanAllOperator", scan_all_op},
    {"ScanAllByLabelOperator", scan_all_label_op},
    {"ScanAllByLabelPropertiesOperator", scan_all_label_props_op},
    {"ScanAllByIdOperator", scan_all_id_op},
    {"ScanAllByEdgeOperator", scan_all_edge_op},
    {"ScanAllByEdgeTypeOperator", scan_all_edge_type_op},
    {"ScanAllByEdgeTypePropertyOperator", scan_all_edge_type_prop_op},
    {"ScanAllByEdgePropertyOperator", scan_all_edge_prop_op},
    {"ScanAllByEdgeIdOperator", scan_all_edge_id_op},
    {"ScanAllByPointDistanceOperator", scan_all_point_dist_op},
    {"ScanAllByPointWithinbboxOperator", scan_all_point_bbox_op},
    {"ExpandOperator", expand_op},
    {"ExpandVariableOperator", expand_var_op},
    {"ConstructNamedPathOperator", construct_path_op},
    {"FilterOperator", filter_op},
    {"ProduceOperator", produce_op},
    {"DeleteOperator", delete_op},
    {"SetPropertyOperator", set_prop_op},
    {"SetPropertiesOperator", set_props_op},
    {"SetLabelsOperator", set_labels_op},
    {"RemovePropertyOperator", remove_prop_op},
    {"RemoveLabelsOperator", remove_labels_op},
    {"EdgeUniquenessFilterOperator", edge_uniq_op},
    {"EmptyResultOperator", empty_result_op},
    {"AccumulateOperator", accumulate_op},
    {"AggregateOperator", aggregate_op},
    {"SkipOperator", skip_op},
    {"LimitOperator", limit_op},
    {"OrderByOperator", order_by_op},
    {"MergeOperator", merge_op},
    {"OptionalOperator", optional_op},
    {"UnwindOperator", unwind_op},
    {"CardinalityScaleOperator", cardinality_scale_op},
    {"DistinctOperator", distinct_op},
    {"UnionOperator", union_op},
    {"CartesianOperator", cartesian_op},
    {"CallProcedureOperator", call_proc_op},
    {"ForeachOperator", foreach_op},
    {"EvaluatePatternFilterOperator", eval_pattern_op},
    {"ApplyOperator", apply_op},
    {"IndexedJoinOperator", indexed_join_op},
    {"HashJoinOperator", hash_join_op},
    {"RollUpApplyOperator", roll_up_op},
    {"ConditionalOperator", conditional_op},
    {"PeriodicCommitOperator", periodic_commit_op},
    {"PeriodicSubqueryOperator", periodic_subquery_op},
    {"SetNestedPropertyOperator", set_nested_prop_op},
    {"RemoveNestedPropertyOperator", remove_nested_prop_op},
    {"ActiveLabelIndices", label_idx},
    {"ActiveLabelPropertyIndices", label_prop_idx},
    {"ActiveEdgeTypeIndices", edge_type_idx},
    {"ActiveEdgeTypePropertyIndices", edge_type_prop_idx},
    {"ActiveEdgePropertyIndices", edge_prop_idx},
    {"ActivePointIndices", point_idx},
    {"ActiveTextIndices", text_idx},
    {"ActiveTextEdgeIndices", text_edge_idx},
    {"ActiveVectorIndices", vector_idx},
    {"ActiveVectorEdgeIndices", vector_edge_idx},
    {"ActiveExistenceConstraints", exist_constr},
    {"ActiveUniqueConstraints", unique_constr},
    {"ActiveTypeConstraints", type_constr},
    {"StreamsCreated", streams_created},
    {"MessagesConsumed", messages_consumed},
    {"TriggersCreated", triggers_created},
    {"TriggersExecuted", triggers_executed},
    {"ActiveSessions", active_sessions_v},
    {"ActiveBoltSessions", active_bolt_v},
    {"ActiveTCPSessions", active_tcp_v},
    {"ActiveSSLSessions", active_ssl_v},
    {"ActiveWebSocketSessions", active_ws_v},
    {"BoltMessages", bolt_messages_v},
    {"ActiveTransactions", active_txn},
    {"CommitedTransactions", committed_txn},
    {"RollbackedTransactions", rolled_back_txn},
    {"FailedQuery", failed_query},
    {"FailedPrepare", failed_prepare},
    {"FailedPull", failed_pull},
    {"SuccessfulQuery", successful_query},
    {"WriteWriteConflicts", ww_conflicts},
    {"TransientErrors", transient_errors},
    {"UnreleasedDeltaObjects", unreleased_deltas},
    {"DeletedNodes", deleted_nodes},
    {"DeletedEdges", deleted_edges},
    {"ShowSchema", show_schema},
    {"ShowStorageInfoOnDatabase", show_storage_info},
    {"ShowStorageInfo", static_cast<int64_t>(global.show_storage_info->Value())},
    {"SuccessfulFailovers", static_cast<int64_t>(global.successful_failovers->Value())},
    {"RaftFailedFailovers", static_cast<int64_t>(global.raft_failed_failovers->Value())},
    {"NoAliveInstanceFailedFailovers", static_cast<int64_t>(global.no_alive_instance_failed_failovers->Value())},
    {"BecomeLeaderSuccess", static_cast<int64_t>(global.become_leader_success->Value())},
    {"FailedToBecomeLeader", static_cast<int64_t>(global.failed_to_become_leader->Value())},
    {"ShowInstance", static_cast<int64_t>(global.show_instance->Value())},
    {"ShowInstances", static_cast<int64_t>(global.show_instances->Value())},
    {"DemoteInstance", static_cast<int64_t>(global.demote_instance->Value())},
    {"UnregisterReplInstance", static_cast<int64_t>(global.unregister_repl_instance->Value())},
    {"RemoveCoordInstance", static_cast<int64_t>(global.remove_coord_instance->Value())},
    {"ReplicaRecoverySuccess", recoveries.success},
    {"ReplicaRecoveryFail", recoveries.fail},
    {"ReplicaRecoverySkip", recoveries.skip},
    {"StateCheckRpcSuccess", static_cast<int64_t>(global.state_check_rpc_success->Value())},
    {"StateCheckRpcFail", static_cast<int64_t>(global.state_check_rpc_fail->Value())},
    {"UnregisterReplicaRpcSuccess", static_cast<int64_t>(global.unregister_replica_rpc_success->Value())},
    {"UnregisterReplicaRpcFail", static_cast<int64_t>(global.unregister_replica_rpc_fail->Value())},
    {"PromoteToMainRpcSuccess", static_cast<int64_t>(global.promote_to_main_rpc_success->Value())},
    {"PromoteToMainRpcFail", static_cast<int64_t>(global.promote_to_main_rpc_fail->Value())},
    {"DemoteMainToReplicaRpcSuccess", static_cast<int64_t>(global.demote_main_to_replica_rpc_success->Value())},
    {"DemoteMainToReplicaRpcFail", static_cast<int64_t>(global.demote_main_to_replica_rpc_fail->Value())},
    {"RegisterReplicaOnMainRpcSuccess", static_cast<int64_t>(global.register_replica_on_main_rpc_success->Value())},
    {"RegisterReplicaOnMainRpcFail", static_cast<int64_t>(global.register_replica_on_main_rpc_fail->Value())},
    {"SwapMainUUIDRpcSuccess", static_cast<int64_t>(global.swap_main_uuid_rpc_success->Value())},
    {"SwapMainUUIDRpcFail", static_cast<int64_t>(global.swap_main_uuid_rpc_fail->Value())},
    {"GetDatabaseHistoriesRpcSuccess", static_cast<int64_t>(global.get_database_histories_rpc_success->Value())},
    {"GetDatabaseHistoriesRpcFail", static_cast<int64_t>(global.get_database_histories_rpc_fail->Value())},
    {"UpdateDataInstanceConfigRpcSuccess", static_cast<int64_t>(global.update_data_instance_config_rpc_success->Value())},
    {"UpdateDataInstanceConfigRpcFail", static_cast<int64_t>(global.update_data_instance_config_rpc_fail->Value())},
  };
  // clang-format on
}

PrometheusMetrics &Metrics() {
  static PrometheusMetrics instance;
  return instance;
}

}  // namespace memgraph::metrics
