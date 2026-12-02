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

#include "flags/run_time_configurable.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <variant>

#include "croncpp.h"
#include "flags/coord_flag_env_handler.hpp"
#include "flags/logging.hpp"
#include "gflags/gflags.h"
#include "license/license.hpp"
#include "spdlog/spdlog.h"
#include "utils/exceptions.hpp"
#include "utils/flag_validation.hpp"
#include "utils/logging.hpp"
#include "utils/observer.hpp"
#include "utils/rw_spin_lock.hpp"
#include "utils/scheduler.hpp"
#include "utils/settings.hpp"
#include "utils/string.hpp"
#include "utils/synchronized.hpp"
#include "utils/temporal.hpp"
#include "utils/timezone.hpp"

namespace {
bool ValidTimezone(std::string_view tz);

template <bool FATAL>
bool ValidPeriodicSnapshot(std::string_view def);
template bool ValidPeriodicSnapshot<false>(std::string_view def);
template bool ValidPeriodicSnapshot<true>(std::string_view def);
}  // namespace

/*
 * Setup GFlags
 */

// Bolt server flags.
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_string(bolt_server_name_for_init, "Neo4j/v5.11.0 compatible graph database server - Memgraph",
              "Server name which the database should send to the client in the "
              "Bolt INIT message.");

// Logging flags
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_HIDDEN_bool(also_log_to_stderr, false, "Log messages go to stderr in addition to logfiles");
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables, misc-unused-parameters)
DEFINE_VALIDATED_string(log_level, "WARNING", memgraph::flags::GetLogLevelHelpString(),
                        { return memgraph::flags::ValidLogLevel(value); });

// Query flags
namespace {
// Adding a timeout this large to the current steady-clock reading must not overflow the clock's duration.
constexpr int64_t kMaxQueryTimeoutSec = 1'000'000'000;
static_assert(std::chrono::duration<double>(std::chrono::steady_clock::duration::max()).count() >
              2.0 * kMaxQueryTimeoutSec);
}  // namespace

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_VALIDATED_double(query_execution_timeout_sec, 600,
                        "Maximum allowed query execution time. Queries exceeding this "
                        "limit will be aborted. Value of 0 means no limit.",
                        {
                          if (std::isfinite(value) && value >= 0 && value <= kMaxQueryTimeoutSec) return true;
                          std::cerr << "Expected --" << flagname << " to be in range [0, " << kMaxQueryTimeoutSec
                                    << "]\n";
                          return false;
                        });

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_bool(hops_limit_partial_results, true,
            "If set to true, the query will return partial results if the "
            "hops limit is reached.");

// Query plan flags
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_bool(cartesian_product_enabled, true, "Enable cartesian product expansion.");

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_bool(debug_query_plans, false, "Enable DEBUG logging of potential query plans.");

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables, misc-unused-parameters)
DEFINE_VALIDATED_string(timezone, "UTC", "Define instance's timezone (IANA format).", { return ValidTimezone(value); });

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables, misc-unused-parameters)
DEFINE_string(storage_snapshot_interval, "",
              "Define periodic snapshot schedule via cron format or as a period in seconds.");

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_VALIDATED_uint64(storage_snapshot_interval_sec, 300,
                        "Storage snapshot creation interval (in seconds). Set "
                        "to 0 to disable periodic snapshot creation.",
                        FLAG_IN_RANGE(0, 7LU * 24 * 3600));

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables, misc-unused-parameters)
DEFINE_string(aws_region, "", "Define AWS region which is used for the AWS integration.");

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables, misc-unused-parameters)
DEFINE_string(aws_access_key, "", "Define AWS access key for the AWS integration.");

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables, misc-unused-parameters)
DEFINE_string(aws_secret_key, "", "Define AWS secret key for the AWS integration.");

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables, misc-unused-parameters)
DEFINE_string(aws_endpoint_url, "", "Define AWS endpoint url for the AWS integration.");

// Storage flags
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_bool(storage_gc_aggressive, false, "Enable aggressive garbage collection.");
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_bool(storage_omit_vector_index_properties_on_return, false,
            "If set to true, properties backed by a vector index are omitted when a whole node or relationship is "
            "returned. They remain accessible via explicit property access.");
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables, misc-unused-parameters)
DEFINE_uint64(file_download_conn_timeout_sec, 10,
              "Define a timeout for establishing a connection with a remote server during a file download.");

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_VALIDATED_uint64(storage_access_timeout_sec, 1, "Query's storage level access timeout in seconds.",
                        FLAG_IN_RANGE(1, 1'000'000));

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_int64(log_min_duration_ms, -1,
             "Log queries whose parse+plan+execute time (ms) reaches this threshold with a [slow-query] tag. "
             "-1 disables; 0 logs every successful query.");
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_bool(log_failed_queries, false, "Log each failed query with a [failed-query] tag.");
// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_bool(log_query_plan, true, "Append the query's EXPLAIN plan to its [slow-query] log line.");

namespace {
// Bolt server name
constexpr auto kServerNameSettingKey = "server.name";
constexpr auto kServerNameGFlagsKey = "bolt_server_name_for_init";
// Query timeout
constexpr auto kQueryTxSettingKey = "query.timeout";
constexpr auto kQueryTxGFlagsKey = "query_execution_timeout_sec";

// Hops limit partial results
constexpr auto kHopsLimitPartialResultsSettingKey = "hops_limit_partial_results";
constexpr auto kHopsLimitPartialResultsGFlagsKey = "hops_limit_partial_results";

// Log level
// No default value because it is not persistent
constexpr auto kLogLevelSettingKey = "log.level";
constexpr auto kLogLevelGFlagsKey = "log_level";
// Log to stderr
// No default value because it is not persistent
constexpr auto kLogToStderrSettingKey = "log.to_stderr";
constexpr auto kLogToStderrGFlagsKey = "also_log_to_stderr";

constexpr auto kCartesianProductEnabledSettingKey = "cartesian-product-enabled";
constexpr auto kCartesianProductEnabledGFlagsKey = "cartesian-product-enabled";

constexpr auto kDebugQueryPlansSettingKey = "debug-query-plans";
constexpr auto kDebugQueryPlansGFlagsKey = "debug-query-plans";

constexpr auto kStorageGcAggressiveSettingKey = "storage-gc-aggressive";
constexpr auto kStorageGcAggressiveGFlagsKey = "storage-gc-aggressive";

constexpr auto kOmitVectorIndexPropertiesOnReturnSettingKey = "storage.omit_vector_index_properties_on_return";
constexpr auto kOmitVectorIndexPropertiesOnReturnGFlagsKey = "storage_omit_vector_index_properties_on_return";

constexpr auto kTimezoneSettingKey = "timezone";
constexpr auto kTimezoneGFlagsKey = kTimezoneSettingKey;

constexpr auto kSnapshotPeriodicSettingKey = "storage.snapshot.interval";
constexpr auto kSnapshotPeriodicGFlagsKey = "storage-snapshot-interval";
constexpr std::string_view kCronSnapshotNeedsLicense =
    "Defining snapshot schedule via cron expressions is an enterprise feature. Check your license status by running "
    "SHOW LICENSE INFO.";
constexpr std::string_view kCronSnapshotsSkipped = "Scheduled snapshots are skipped until the license is valid.";

// AWS configuration
constexpr auto kAwsRegionSettingKey = "aws.region";
constexpr auto kAwsRegionGFlagsKey = "aws_region";

constexpr auto kAwsSecretSettingKey = "aws.secret_key";
constexpr auto kAwsSecretGFlagsKey = "aws_secret_key";

constexpr auto kAwsAccessSettingKey = "aws.access_key";
constexpr auto kAwsAccessGFlagsKey = "aws_access_key";

constexpr auto kAwsEndpointUrlSettingKey = "aws.endpoint_url";
constexpr auto kAwsEndpointUrlGFlagsKey = "aws_endpoint_url";

constexpr auto kFileDownloadConnTimeoutSecSettingKey = "file.download_conn_timeout_sec";
constexpr auto kFileDownloadConnTimeoutSecGFlagsKey = "file_download_conn_timeout_sec";

constexpr auto kStorageAccessTimeoutSecSettingKey = "storage.access_timeout_sec";
constexpr auto kStorageAccessTimeoutSecGFlagsKey = "storage_access_timeout_sec";

constexpr auto kLogMinDurationMsGFlagsKey = "log_min_duration_ms";
constexpr auto kLogFailedQueriesGFlagsKey = "log_failed_queries";
constexpr auto kLogQueryPlanGFlagsKey = "log_query_plan";

// NOLINTBEGIN(cppcoreguidelines-avoid-non-const-global-variables)
// Local cache-like thing
std::atomic<double> execution_timeout_sec_;
std::atomic<bool> hops_limit_partial_results{true};
std::atomic<bool> cartesian_product_enabled_{true};
std::atomic<bool> debug_query_plans_{false};
std::atomic<const std::chrono::time_zone *> timezone_{nullptr};
std::atomic<bool> storage_gc_aggressive_{false};
std::atomic<bool> omit_vector_index_properties_on_return_{false};
std::atomic<uint64_t> file_download_conn_timeout_sec_;
std::atomic<uint64_t> storage_access_timeout_sec_{1};
std::atomic<int64_t> log_min_duration_ms_{-1};
std::atomic<bool> log_failed_queries_{false};
std::atomic<bool> log_query_plan_{true};

memgraph::utils::Settings::ValidatorResult ValidInt64Str(std::string_view in) {
  try {
    memgraph::utils::ParseInt(in);
  } catch (const memgraph::utils::BasicException &) {
    return std::unexpected{"Value must be an integer."};
  }
  return {};
}

memgraph::utils::Settings::ValidatorResult ValidQueryTimeoutStr(std::string_view in) {
  const auto error = [] {
    return std::unexpected{fmt::format("Value must be a number in range [0, {}].", kMaxQueryTimeoutSec)};
  };
  const std::string str{in};
  try {
    size_t n_processed = 0;
    const auto value = std::stod(str, &n_processed);
    if (n_processed != str.size() || !std::isfinite(value) || value < 0 || value > kMaxQueryTimeoutSec) {
      return error();
    }
  } catch (const std::logic_error & /* invalid_argument or out_of_range */) {
    return error();
  }
  return {};
}

class PeriodicObservable : public memgraph::utils::Observable<memgraph::utils::SchedulerInterval> {
 public:
  void Accept(std::shared_ptr<memgraph::utils::Observer<memgraph::utils::SchedulerInterval>> observer) override {
    observer->Update(Effective());
  }

  bool IsCron() const { return std::holds_alternative<std::string>(periodic_.ReadLock()->configured.period_or_cron); }

  // A cron schedule is an enterprise feature: without a valid license, snapshots run on its period instead.
  memgraph::utils::SchedulerInterval Effective() const {
    auto const periodic = *periodic_.ReadLock();
    return memgraph::license::global_license_checker.IsEnterpriseValidFast() ? periodic.configured : periodic.as_period;
  }

  void Republish() { Notify(); }

  void Refresh(std::shared_ptr<memgraph::utils::Observer<memgraph::utils::SchedulerInterval>> const &observer) {
    auto const lock = std::unique_lock{mtx_};
    Accept(observer);
  }

  void Modify(std::chrono::seconds pause) { Modify(memgraph::utils::SchedulerInterval(pause, std::nullopt)); }

  void Modify(std::string in) { Modify(memgraph::utils::SchedulerInterval(std::move(in))); }

 private:
  void Modify(memgraph::utils::SchedulerInterval interval) {
    auto as_period = interval.AsPeriod(std::chrono::system_clock::now());
    *periodic_.Lock() = {.configured = std::move(interval), .as_period = std::move(as_period)};
    Notify();
  }

  struct Schedule {
    memgraph::utils::SchedulerInterval configured;
    memgraph::utils::SchedulerInterval as_period;
  };

  memgraph::utils::Synchronized<Schedule, memgraph::utils::RWSpinLock> periodic_;
} snapshot_periodic_;

// NOLINTEND(cppcoreguidelines-avoid-non-const-global-variables)

void LogCronScheduleWithoutLicense() {
  if (!snapshot_periodic_.IsCron() || memgraph::license::global_license_checker.IsEnterpriseValidFast()) return;
  auto const as_period = snapshot_periodic_.Effective();
  auto const *period = std::get_if<memgraph::utils::SchedulerInterval::PeriodStartTime>(&as_period.period_or_cron);
  if (!period) return;  // The license became valid after the check above.
  if (!as_period) {
    spdlog::error("{} {}", kCronSnapshotNeedsLicense, kCronSnapshotsSkipped);
    return;
  }
  spdlog::error("{} Until the license is valid, snapshots are taken every {} seconds, starting at {}.",
                kCronSnapshotNeedsLicense,
                std::chrono::duration_cast<std::chrono::seconds>(period->period).count(),
                memgraph::utils::LocalDateTime{
                    memgraph::utils::NextDue(*period->start_time, period->period, std::chrono::system_clock::now())}
                    .ToStringWTZ());
}

auto ToLLEnum(std::string_view val) {
  const auto ll_enum = memgraph::flags::LogLevelToEnum(val);
  if (!ll_enum) {
    throw memgraph::utils::BasicException("Unsupported log level {}", val);
  }
  return *ll_enum;
}

memgraph::utils::Settings::ValidatorResult ValidBoolStr(std::string_view in) {
  const auto lc = memgraph::utils::ToLowerCase(in);
  if (lc != "false" && lc != "true") {
    return std::unexpected{"Boolean value supports only 'false' or 'true' as the input."};
  }
  return {};
}

auto GenHandler(memgraph::utils::Settings &settings, std::string flag, std::string key) {
  return [key = std::move(key), flag = std::move(flag), &settings]() -> std::string {
    const auto &val = settings.GetValue(key);
    MG_ASSERT(val, "Failed to read value at '{}' from settings.", key);
    gflags::SetCommandLineOption(flag.c_str(), val->c_str());
    return *val;
  };
}

auto GetTimezone(std::string_view tz) -> const std::chrono::time_zone * {
  try {
    return std::chrono::locate_zone(tz);
  } catch (const std::runtime_error &e) {
    spdlog::warn("Unsupported timezone: {}", e.what());
    return nullptr;
  }
}

int64_t ValidPeriod(std::string_view str) {
  try {
    // str = memgraph::utils::Trim(str);
    size_t n_processed = 0;
    const auto period = std::stol(str.data(), &n_processed);
    if (n_processed != str.size()) throw std::invalid_argument{"string contains more than just an integer"};
    return static_cast<int64_t>(period);
  } catch (const std::out_of_range & /* unused */) {
    // convert to invalid arg
    throw std::invalid_argument{"out of range"};
  }
}

bool ValidTimezone(std::string_view tz) { return GetTimezone(tz) != nullptr; }

template <bool FATAL>
bool ValidPeriodicSnapshot(const std::string_view def) {
  bool failure = false;
  // Empty string = disabled
  if (def.empty()) return true;
  try {
    // Try to get a period in seconds
    const auto period = ValidPeriod(def);
    const bool in_range = period >= 0L && period <= 7L * 24 * 3600;
    if constexpr (FATAL) {
      if (!in_range) LOG_FATAL("Snapshot interval must be between 0 and 604800 seconds.");
    }
    return in_range;
  } catch (const std::invalid_argument & /* unused */) {
    // Handled later on
    failure = true;
  }
#ifdef MG_ENTERPRISE
  try {
    // NOTE: Cron is an enterprise feature
    const auto cron = cron::make_cron(def);
    if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
      // At startup an unlicensed cron schedule is kept and runs on its period until the license is valid.
      if constexpr (FATAL) return true;
      spdlog::error(kCronSnapshotNeedsLicense);
      return false;
    }
    return true;
  } catch (const cron::bad_cronexpr & /* unused */) {
    // Handled later on
    failure = true;
  }
#endif
  MG_ASSERT(failure, "Failure not handled correctly.");
  if constexpr (FATAL) {
    LOG_FATAL("Defined snapshot interval not a valid expression.");
  }
  return false;
}
}  // namespace

namespace memgraph::flags::run_time {

// NOTE: settings needs to be stable for the duration of the program
void Initialize(utils::Settings &settings) {
  // How a setting treats the value in the data directory. A kFlagOnly or kRestoreOnce setting never survives a
  // restart; its flag is the only durable source of a value. Older versions restored the kRestoreOnce settings, so a
  // value they left behind is applied one last time and deleted; a kFlagOnly leftover is deleted without being
  // applied. A kPersisted setting survives a restart, and a flag given on the command line replaces the stored value.
  enum class Durability : uint8_t { kFlagOnly, kRestoreOnce, kPersisted };

  /**
   * @brief Helper function that registers a run-time flag
   *
   * @param flag - GFlag name
   * @param key - Settings key used to store the flag
   * @param durability - how the setting treats the value in the data directory
   * @param post_update - user defined callback executed post flag update
   * @param validator - user defined value correctness checker
   * @param validate_startup_value - false applies the startup value without the validator; the caller has validated it.
   *                                 Ignored for kPersisted.
   */
  auto register_flag = [&](
                           const std::string &flag,
                           const std::string &key,
                           Durability durability,
                           std::function<void(const std::string &)> post_update = [](auto) {},
                           utils::Settings::Validation validator =
                               [](std::string_view) -> utils::Settings::ValidatorResult { return {}; },
                           bool validate_startup_value = true) {
    // Get flag info
    gflags::CommandLineFlagInfo info;
    gflags::GetCommandLineFlagInfo(flag.c_str(), &info);

    // Generate settings callback
    auto callback = [update = GenHandler(settings, flag, key), post_update = std::move(post_update)] {
      const auto &val = update();
      post_update(val);
    };

    if (durability == Durability::kPersisted) {
      settings.RegisterSetting(
          key, info.default_value, utils::Settings::Persistence::kPersisted, callback, std::move(validator));
      if (info.is_default) {
        // The stored value is already in the settings map; propagate it to the flag and the caches
        callback();
      } else {
        settings.SetValue(key, info.current_value);
      }
      return;
    }

    // Register setting; a leftover from an older version is deleted from the store and handed back
    const auto leftover = settings.RegisterSetting(
        key, info.default_value, utils::Settings::Persistence::kRuntimeOnly, callback, std::move(validator));

    // Applying through SetValue validates the leftover and runs the callback that propagates it to the flag and the
    // caches. A flag given on the command line always wins over the leftover.
    if (durability == Durability::kRestoreOnce && info.is_default && leftover) {
      try {
        settings.SetValue(key, *leftover);
        return;
      } catch (const utils::BasicException &e) {
        spdlog::warn("Ignoring the stored value of setting '{}': {}", key, e.what());
      }
    }
    if (validate_startup_value) {
      settings.SetValue(key, info.current_value);
    } else {
      settings.SetValueForce(key, info.current_value);
      callback();
    }
  };

  /*
   * Register bolt server name settings
   */
  register_flag(kServerNameGFlagsKey, kServerNameSettingKey, Durability::kRestoreOnce);

  /*
   * Register query timeout
   */
  register_flag(
      kQueryTxGFlagsKey,
      kQueryTxSettingKey,
      Durability::kFlagOnly,
      [&](const std::string &val) {
        execution_timeout_sec_ = std::stod(val);  // Cache for faster reads
      },
      ValidQueryTimeoutStr);

  /*
   * Register hops limit partial results
   */
  register_flag(
      kHopsLimitPartialResultsGFlagsKey,
      kHopsLimitPartialResultsSettingKey,
      Durability::kRestoreOnce,
      [](const std::string &val) { hops_limit_partial_results = val == "true"; },
      ValidBoolStr);

  /*
   * Register log level
   */
  register_flag(
      kLogLevelGFlagsKey,
      kLogLevelSettingKey,
      Durability::kFlagOnly,
      [](const std::string &val) {
        const auto ll_enum = ToLLEnum(val);
        spdlog::set_level(ll_enum);
      },
      [](auto in) -> utils::Settings::ValidatorResult {
        if (!memgraph::flags::ValidLogLevel(in)) {
          return std::unexpected{"Unsupported log level. Log level must be defined as one of the following strings: " +
                                 memgraph::flags::GetAllowedLogLevels()};
        }
        return {};
      });

  /*
   * Register logging to stderr
   */
  register_flag(
      kLogToStderrGFlagsKey,
      kLogToStderrSettingKey,
      Durability::kFlagOnly,
      [](const std::string &val) {
        if (val == "true") {
          TurnOnStdErr();
        } else {
          TurnOffStdErr();
        }
      },
      ValidBoolStr);

  /*
   * Register cartesian enable flag
   */
  register_flag(
      kCartesianProductEnabledGFlagsKey,
      kCartesianProductEnabledSettingKey,
      Durability::kFlagOnly,
      [](const std::string &val) { cartesian_product_enabled_ = val == "true"; },
      ValidBoolStr);

  /*
   * Register debug query plans
   */
  register_flag(
      kDebugQueryPlansGFlagsKey,
      kDebugQueryPlansSettingKey,
      Durability::kFlagOnly,
      [](const std::string &val) { debug_query_plans_ = val == "true"; },
      ValidBoolStr);

  /*
   * Register storage GC aggressive flag
   */
  register_flag(
      kStorageGcAggressiveGFlagsKey,
      kStorageGcAggressiveSettingKey,
      Durability::kRestoreOnce,
      [](const std::string &val) { storage_gc_aggressive_ = val == "true"; },
      ValidBoolStr);

  /*
   * Register omit vector index properties on return flag
   */
  register_flag(
      kOmitVectorIndexPropertiesOnReturnGFlagsKey,
      kOmitVectorIndexPropertiesOnReturnSettingKey,
      Durability::kRestoreOnce,
      [](const std::string &val) { omit_vector_index_properties_on_return_ = val == "true"; },
      ValidBoolStr);

  /*
   * Register timezone setting
   */
  register_flag(
      kTimezoneGFlagsKey,
      kTimezoneSettingKey,
      Durability::kRestoreOnce,
      [](const std::string &val) {
        timezone_ = ::GetTimezone(val);  // Cache for faster access
        utils::SetTimezone(timezone_);   // Propagate to utils layer
      },
      [](auto in) -> utils::Settings::ValidatorResult {
        if (!ValidTimezone(in)) {
          return std::unexpected{
              "Timezone names must follow the IANA standard. Please note that the names are case-sensitive."};
        }
        return {};
      });

  /*
   * Register periodic snapshot setting. In the case both flags are defined, --storage-snapshot-interval flag will be
   * used. Ideally, we rely on just a single flag but --storage-snapshot-interval-sec is for community,
   * --storage-snapshot-interval for enterprise.
   *
   * Coordinators don't support snapshots, so the setting is not registered on them. This also avoids validating
   * a non-empty default value that the coordinator-side validator would otherwise reject.
   */
  if (!memgraph::flags::CoordinationSetupInstance().IsCoordinator()) {
    if (FLAGS_storage_snapshot_interval_sec != 0) {
      if (FLAGS_storage_snapshot_interval.empty()) {
        FLAGS_storage_snapshot_interval = std::to_string(FLAGS_storage_snapshot_interval_sec);
      } else {
        spdlog::warn(
            "Periodic snapshot schedule defined via both --storage-snapshot-interval-sec and "
            "--storage-snapshot-interval. Memgraph will use the configuration flag from --storage-snapshot-interval!");
      }
    }

    // Fatal on an invalid schedule. Not part of the flag definition, because a cron schedule also needs the license,
    // which an unlicensed instance keeps but runs on its period until the license is valid.
    ValidPeriodicSnapshot<true>(FLAGS_storage_snapshot_interval);
    register_flag(
        kSnapshotPeriodicGFlagsKey,
        kSnapshotPeriodicSettingKey,
        Durability::kFlagOnly,
        [](std::string_view val) {
          try {
            const auto period = ValidPeriod(val);
            snapshot_periodic_.Modify(std::chrono::seconds{period});
          } catch (const std::invalid_argument & /* unused */) {
            // String is not a period; pass in as a cron expression
            // Expression is guaranteed to be valid
            snapshot_periodic_.Modify(std::string{val});
          }
        },
        [](auto in) -> utils::Settings::ValidatorResult {
          if (!ValidPeriodicSnapshot<false>(in)) {
            return std::unexpected{
                "Snapshot interval can be defined as an integer period in seconds or as a 6-field cron expression. "
                "Please note that a valid license is needed in order to use cron expressions."};
          }
          return {};
        },
        /*validate_startup_value=*/false);
    LogCronScheduleWithoutLicense();
    static std::once_flag listener_registered;
    std::call_once(listener_registered, [] {
      license::global_license_checker.OnEnterpriseValidityChange([] {
        if (!snapshot_periodic_.IsCron()) return;
        LogCronScheduleWithoutLicense();
        snapshot_periodic_.Republish();
      });
    });
  }

  // AWS Section
  register_flag(kAwsRegionGFlagsKey, kAwsRegionSettingKey, Durability::kPersisted);
  register_flag(kAwsAccessGFlagsKey, kAwsAccessSettingKey, Durability::kPersisted);
  register_flag(kAwsSecretGFlagsKey, kAwsSecretSettingKey, Durability::kPersisted);
  register_flag(kAwsEndpointUrlGFlagsKey, kAwsEndpointUrlSettingKey, Durability::kPersisted);

  register_flag(
      kFileDownloadConnTimeoutSecGFlagsKey,
      kFileDownloadConnTimeoutSecSettingKey,
      Durability::kRestoreOnce,
      [](std::string_view val) {
        file_download_conn_timeout_sec_ = utils::ParseStringToUint<uint64_t>(val);  // throw exception if not ok
      },
      [](auto in) -> utils::Settings::ValidatorResult {
        try {
          utils::ParseStringToUint<uint64_t>(in);
          return {};
        } catch (utils::ParseException const &e) {
          return std::unexpected{"Input for file_download_connection_timeout_sec cannot be parsed as uint64_t"};
        }
      }

  );

  /*
   * Register storage access timeout
   */
  register_flag(
      kStorageAccessTimeoutSecGFlagsKey,
      kStorageAccessTimeoutSecSettingKey,
      Durability::kFlagOnly,
      [](std::string_view val) {
        storage_access_timeout_sec_.store(utils::ParseStringToUint<uint64_t>(val), std::memory_order_release);
      },
      [](auto in) -> utils::Settings::ValidatorResult {
        try {
          const auto v = utils::ParseStringToUint<uint64_t>(in);
          if (v < 1 || v > 1'000'000) {
            return std::unexpected{"storage.access_timeout_sec must be in range [1, 1000000]"};
          }
          return {};
        } catch (utils::ParseException const &) {
          return std::unexpected{"storage.access_timeout_sec must be a valid unsigned integer"};
        }
      });

  register_flag(
      kLogMinDurationMsGFlagsKey,
      std::string{memgraph::flags::run_time::kLogMinDurationMsKey},
      Durability::kRestoreOnce,
      [](const std::string &val) { log_min_duration_ms_.store(utils::ParseInt(val), std::memory_order_release); },
      ValidInt64Str);

  register_flag(
      kLogFailedQueriesGFlagsKey,
      std::string{memgraph::flags::run_time::kLogFailedQueriesKey},
      Durability::kRestoreOnce,
      [](const std::string &val) { log_failed_queries_.store(val == "true", std::memory_order_release); },
      ValidBoolStr);

  register_flag(
      kLogQueryPlanGFlagsKey,
      std::string{memgraph::flags::run_time::kLogQueryPlanKey},
      Durability::kRestoreOnce,
      [](const std::string &val) { log_query_plan_.store(val == "true", std::memory_order_release); },
      ValidBoolStr);
}

std::string GetServerName() {
  std::string s;
  // Thread safe read of gflag
  gflags::GetCommandLineOption(kServerNameGFlagsKey, &s);
  return s;
}

double GetExecutionTimeout() { return execution_timeout_sec_; }

bool GetHopsLimitPartialResults() { return hops_limit_partial_results; }

bool GetCartesianProductEnabled() { return cartesian_product_enabled_; }

bool GetDebugQueryPlans() { return debug_query_plans_; }

bool GetStorageGcAggressive() { return storage_gc_aggressive_; }

bool GetOmitVectorIndexPropertiesOnReturn() { return omit_vector_index_properties_on_return_; }

const std::chrono::time_zone *GetTimezone() { return timezone_; }

bool GetAlsoLogToStderr() {
  std::string v;
  gflags::GetCommandLineOption(kLogToStderrGFlagsKey, &v);
  if (!ValidBoolStr(v).has_value()) {
    throw std::invalid_argument("Wrong value provided for the --also-log-to-stderr value");
  }
  return v == "true";
}

auto GetAwsAccessKey() -> std::string {
  std::string access_key;
  gflags::GetCommandLineOption(kAwsAccessGFlagsKey, &access_key);
  return access_key;
}

auto GetAwsSecretKey() -> std::string {
  std::string secret_key;
  gflags::GetCommandLineOption(kAwsSecretGFlagsKey, &secret_key);
  return secret_key;
}

auto GetAwsRegion() -> std::string {
  std::string region;
  gflags::GetCommandLineOption(kAwsRegionGFlagsKey, &region);
  return region;
}

auto GetAwsEndpointUrl() -> std::string {
  std::string endpoint_url;
  gflags::GetCommandLineOption(kAwsEndpointUrlGFlagsKey, &endpoint_url);
  return endpoint_url;
}

auto GetStorageSnapshotInterval() -> std::string {
  std::string storage_snp_interval;
  gflags::GetCommandLineOption(kSnapshotPeriodicGFlagsKey, &storage_snp_interval);
  return storage_snp_interval;
}

auto GetFileDownloadConnTimeoutSec() -> uint64_t { return file_download_conn_timeout_sec_; }

auto GetStorageAccessTimeoutSec() -> std::chrono::seconds {
  return std::chrono::seconds{storage_access_timeout_sec_.load(std::memory_order_acquire)};
}

void SnapshotPeriodicAttach(std::shared_ptr<utils::Observer<utils::SchedulerInterval>> observer) {
  snapshot_periodic_.Attach(observer);
}

void SnapshotPeriodicDetach(std::shared_ptr<utils::Observer<utils::SchedulerInterval>> observer) {
  snapshot_periodic_.Detach(observer);
}

void SnapshotPeriodicRefresh(std::shared_ptr<utils::Observer<utils::SchedulerInterval>> const &observer) {
  snapshot_periodic_.Refresh(observer);
}

auto GetEffectiveSnapshotInterval() -> utils::SchedulerInterval { return snapshot_periodic_.Effective(); }

int64_t GetLogMinDurationMs() { return log_min_duration_ms_.load(std::memory_order_acquire); }

bool GetLogFailedQueries() { return log_failed_queries_.load(std::memory_order_acquire); }

bool GetLogQueryPlan() { return log_query_plan_.load(std::memory_order_acquire); }

namespace {
// Allow-list of per-session-overridable setting keys.
constexpr std::array<std::string_view, 3> kSessionSettableKeys{
    kLogMinDurationMsKey,
    kLogFailedQueriesKey,
    kLogQueryPlanKey,
};

// Read a bool overlay (stored canonical lowercase by ValidateSessionSettingValue),
// falling back to the cached global when no session override is present.
bool EffectiveBool(const logging::SessionLogContext &ctx, std::string_view key, bool global) {
  if (auto overlay = ctx.GetSetting(key); overlay.has_value()) return *overlay == "true";
  return global;
}
}  // namespace

bool IsSessionSettable(std::string_view key) {
  return std::ranges::find(kSessionSettableKeys, key) != kSessionSettableKeys.end();
}

std::optional<std::string> ValidateSessionSettingValue(std::string_view key, std::string_view value) {
  if (key == kLogMinDurationMsKey) {
    if (!ValidInt64Str(value).has_value()) return fmt::format("Setting '{}' requires an integer value", key);
    return std::nullopt;
  }
  if (key == kLogFailedQueriesKey || key == kLogQueryPlanKey) {
    // The effective-value readers compare verbatim to "true", so only lowercase is valid.
    if (value != "true" && value != "false") return fmt::format("Setting '{}' requires 'true' or 'false'", key);
    return std::nullopt;
  }
  return std::nullopt;  // Not session-settable; callers gate on IsSessionSettable first.
}

int64_t GetEffectiveLogMinDurationMs(const logging::SessionLogContext &ctx) {
  // Overlay was validated before storage (like the global setter), so ParseInt won't fail here.
  if (auto overlay = ctx.GetSetting(kLogMinDurationMsKey); overlay.has_value()) return utils::ParseInt(*overlay);
  return GetLogMinDurationMs();
}

bool GetEffectiveLogFailedQueries(const logging::SessionLogContext &ctx) {
  return EffectiveBool(ctx, kLogFailedQueriesKey, GetLogFailedQueries());
}

bool GetEffectiveLogQueryPlan(const logging::SessionLogContext &ctx) {
  return EffectiveBool(ctx, kLogQueryPlanKey, GetLogQueryPlan());
}

}  // namespace memgraph::flags::run_time
