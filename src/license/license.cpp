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

#include "license/license.hpp"

#include <fmt/format.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <boost/container/container_fwd.hpp>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <functional>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "slk/serialization.hpp"
#include "slk/streams.hpp"
#include "utils/atomic_utils.hpp"
#include "utils/base64.hpp"
#include "utils/logging.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/settings.hpp"
#include "utils/spin_lock.hpp"
#include "utils/string.hpp"
#include "utils/synchronized.hpp"

namespace memgraph::license {

namespace {
inline constexpr std::string_view license_key_prefix = "mglk-";

inline constexpr int64_t kExpirationGraceSeconds = std::chrono::hours{24} / std::chrono::seconds{1};
inline constexpr int64_t kExpiryWarningSeconds = std::chrono::days{30} / std::chrono::seconds{1};
inline constexpr int64_t kSecondsPerDay = std::chrono::days{1} / std::chrono::seconds{1};

bool IsLicenseExpired(int64_t valid_until, int64_t now_seconds) {
  return valid_until != 0 && now_seconds - kExpirationGraceSeconds > valid_until;
}

std::optional<License> GetLicense(std::string_view license_key) {
  if (license_key.empty()) {
    return std::nullopt;
  }

  static utils::Synchronized<std::pair<std::string, License>, utils::SpinLock> cached_license;
  {
    auto cache_locked = cached_license.Lock();
    const auto &[cached_key, license] = *cache_locked;
    if (cached_key == license_key) {
      return license;
    }
  }
  auto license = Decode(license_key);
  if (license) {
    auto cache_locked = cached_license.Lock();
    *cache_locked = std::make_pair(license_key, *license);
  }
  return license;
}

LicenseCheckResult IsValidLicenseInternal(const License &license, std::string_view organization_name) {
  if (license.organization_name != organization_name) {
    return std::unexpected{LicenseCheckError::INVALID_ORGANIZATION_NAME};
  }

  const auto now =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();

  if (IsLicenseExpired(license.valid_until, now)) {
    return std::unexpected{LicenseCheckError::EXPIRED_LICENSE};
  }

  return {};
}

std::string ValidUntilToString(int64_t const valid_until) {
  if (valid_until == 0) return "FOREVER";
  const auto time = static_cast<std::time_t>(valid_until);
  std::tm tm{};
  std::array<char, 30> buffer;
  if (gmtime_r(&time, &tm) != nullptr && std::strftime(buffer.data(), buffer.size(), "%Y-%m-%d", &tm) > 0) {
    return {buffer.data()};
  }
  return "error";
}
}  // namespace

std::string LicenseTypeToString(const LicenseType license_type) {
  switch (license_type) {
    case LicenseType::ENTERPRISE: {
      return std::string{kLicenseTypeEnterprise};
    }
    case LicenseType::OEM_COMMUNITY: {
      return std::string{kLicenseTypeOemCommunity};
    }
    case LicenseType::AI_PLATFORM: {
      return std::string{kLicenseTypeAiPlatform};
    }
    case LicenseType::OEM: {
      return std::string{kLicenseTypeOem};
    }
    case LicenseType::MEMGQL: {
      return std::string{kLicenseTypeMemgql};
    }
  }
  std::unreachable();
}

void RegisterLicenseSettings(LicenseChecker &license_checker, utils::Settings &settings) {
  // Validate that the license key is well-formed and not already expired.
  // Org name mismatch is caught later in RevalidateLicense; the user gets a warning there.
  auto validate_license_key = [](std::string_view new_value) -> utils::Settings::ValidatorResult {
    if (new_value.empty()) return {};
    const auto maybe_license = Decode(new_value);
    if (!maybe_license) {
      return std::unexpected<std::string>{"Invalid license key: could not be decoded."};
    }
    const auto now =
        std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    if (IsLicenseExpired(maybe_license->valid_until, now)) {
      return std::unexpected<std::string>{"Invalid license key: the license has already expired."};
    }
    return {};
  };

  // The license is stored in the data directory and survives a restart.
  settings.RegisterSetting(
      std::string{kEnterpriseLicenseSettingKey},
      "",
      utils::Settings::Persistence::kPersisted,
      [&] { license_checker.RevalidateLicense(settings); },
      validate_license_key);
  settings.RegisterSetting(std::string{kOrganizationNameSettingKey}, "", utils::Settings::Persistence::kPersisted, [&] {
    license_checker.RevalidateLicense(settings);
  });
}

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
LicenseChecker global_license_checker;

LicenseChecker::~LicenseChecker() { Finalize(); }

namespace {
// Shared by RevalidateLicense and the test-only EnableTesting/DisableTesting so tests hit the real routing.
void ApplyLicenseMemoryLimit(int64_t memory_limit, std::optional<LicenseType> license_type) {
  // Passing 0 to SetHardLimit restores the limit to maximum_hard_limit_ (the --memory-limit flag value)
  // if --memory-limit was configured. If it was not (maximum_hard_limit_ == 0), this is a no-op.
  constexpr int64_t kUseDefaultMemoryLimit = 0;

  struct PreviousMemoryState {
    int64_t limit{0};
    std::optional<LicenseType> type{};
    bool operator==(const PreviousMemoryState &) const = default;
  };

  // NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
  static utils::Synchronized<std::optional<PreviousMemoryState>, utils::SpinLock> previous_memory_limit;
  auto locked = previous_memory_limit.Lock();
  const PreviousMemoryState current{.limit = memory_limit, .type = license_type};
  if (*locked && **locked == current) {
    return;
  }

  if (license_type == LicenseType::AI_PLATFORM && memory_limit > 0) {
    // AI_PLATFORM: limit graph memory only; total falls back to --memory-limit
    utils::total_memory_tracker.SetHardLimit(kUseDefaultMemoryLimit);
    utils::graph_memory_tracker.SetHardLimit(memory_limit);
  } else {
    // ENTERPRISE / no license: limit total memory, clear graph limit
    utils::graph_memory_tracker.ResetLimit();
    utils::total_memory_tracker.SetHardLimit(memory_limit);
  }

  *locked = current;
}
}  // namespace

void LicenseChecker::RevalidateLicense(utils::Settings &settings) {
  auto const guard = std::scoped_lock{revalidate_mutex_};
  utils::OnScopeExit const notify_validity_change{[this, was_valid = IsEnterpriseValidFast()] {
    if (IsEnterpriseValidFast() == was_valid) return;
    for (auto const &listener : validity_listeners_) {
      try {
        listener();
      } catch (std::exception const &e) {
        spdlog::error("A license validity listener failed: {}", e.what());
      } catch (...) {
        spdlog::error("A license validity listener failed with an unrecognised exception");
      }
    }
  }};
  spdlog::trace("License revalidation started");

  if (enterprise_enabled_) [[unlikely]] {
    atomic_struct_update<LicenseState>(state_, [](LicenseState s) {
      s.valid = true;
      return s;
    });
    ApplyLicenseMemoryLimit(0, state_.load(std::memory_order_acquire).type);
    return;
  }

  // Collect candidates from all three sources: DB (priority 0), ENV (1), CLI (2).
  struct Candidate {
    License license;
    std::string key;
    std::string org;
    int priority;
  };

  std::vector<Candidate> valid_candidates;
  std::vector<std::string> failures;
  // An incomplete pair is usually a licence still being set up, one setting at a time; it is not a rejected licence.
  bool license_rejected = false;

  auto try_add = [&](std::string_view key, std::string_view org, int priority, std::string_view source_name) {
    auto const reject = [&](std::string_view reason, bool const rejected = true) {
      failures.push_back(fmt::format("[{}] {}", source_name, reason));
      license_rejected |= rejected;
    };
    if (key.empty() && org.empty()) return;
    if (key.empty()) {
      reject("The organization name is set, but the license key is not.", false);
      return;
    }
    if (org.empty()) {
      reject("The license key is set, but the organization name is not.", false);
      return;
    }
    const auto maybe_license = GetLicense(key);
    if (!maybe_license) {
      reject("The license key is not a valid key.");
      return;
    }
    const auto check = IsValidLicenseInternal(*maybe_license, org);
    if (!check) {
      switch (check.error()) {
        case LicenseCheckError::INVALID_ORGANIZATION_NAME:
          reject(fmt::format("The organization name '{}' does not match the license key, which is for '{}'.",
                             org,
                             maybe_license->organization_name));
          break;
        case LicenseCheckError::EXPIRED_LICENSE:
          reject(fmt::format("The license expired on {}.", ValidUntilToString(maybe_license->valid_until)));
          break;
        default:
          reject(LicenseCheckErrorToString(check.error(), "Enterprise features"));
      }
      return;
    }
    valid_candidates.push_back({*maybe_license, std::string{key}, std::string{org}, priority});
  };

  auto db_key = settings.GetValue(std::string{kEnterpriseLicenseSettingKey}).value_or("");
  auto db_org = settings.GetValue(std::string{kOrganizationNameSettingKey}).value_or("");
  try_add(db_key, db_org, 0, "DB");

  if (env_license_info_) try_add(env_license_info_->first, env_license_info_->second, 1, "ENV");
  if (cli_license_info_) try_add(cli_license_info_->first, cli_license_info_->second, 2, "CLI");

  auto const failures_changed = std::exchange(*license_failures_.Lock(), failures) != failures;

  if (valid_candidates.empty()) {
    auto locked = previous_license_info_.Lock();
    if (*locked || (failures_changed && license_rejected)) {
      spdlog::error("No valid license found. Running in community mode.{}",
                    failures.empty() ? "" : " " + utils::Join(failures, " "));
      locked->reset();
    } else if (failures_changed && !failures.empty()) {
      spdlog::warn("No valid license found. {}", utils::Join(failures, " "));
    }
    atomic_struct_update<LicenseState>(state_, [](LicenseState s) {
      s.valid = false;
      return s;
    });
    ApplyLicenseMemoryLimit(0, std::nullopt);
    return;
  }

  // Select the winner: furthest expiry wins; source priority (CLI > ENV > DB) breaks ties.
  // valid_until == 0 means the license never expires, treated as INT64_MAX.
  const auto expiry_of = [](const Candidate &c) -> int64_t {
    return c.license.valid_until == 0 ? std::numeric_limits<int64_t>::max() : c.license.valid_until;
  };
  const auto &winner = *std::ranges::max_element(valid_candidates, [&](const Candidate &a, const Candidate &b) {
    if (expiry_of(a) != expiry_of(b)) return expiry_of(a) < expiry_of(b);
    return a.priority < b.priority;
  });

  if (failures_changed && !failures.empty()) {
    spdlog::warn("Ignoring a license source. {}", utils::Join(failures, " "));
  }

  // Persist winner to Settings so it survives restarts where CLI/ENV are absent.
  settings.SetValueForce(std::string{kEnterpriseLicenseSettingKey}, winner.key);
  settings.SetValueForce(std::string{kOrganizationNameSettingKey}, winner.org);

  // Log and update stored state only when the winner changes.
  {
    auto locked = previous_license_info_.Lock();
    const bool changed = !*locked || (*locked)->license_key != winner.key || (*locked)->organization_name != winner.org;
    if (changed) {
      spdlog::info("{} license is active.", LicenseTypeToString(winner.license.type));
      locked->emplace(winner.key, winner.org);
      (*locked)->is_valid = true;
      (*locked)->license = winner.license;
      ApplyLicenseMemoryLimit(winner.license.memory_limit, winner.license.type);
    }
  }

  state_.store(LicenseState{.valid = true, .type = winner.license.type}, std::memory_order_release);

  const auto now =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
  if (winner.license.valid_until != 0 && winner.license.valid_until - now < kExpiryWarningSeconds &&
      last_expiry_warning_day_.exchange(now / kSecondsPerDay) != now / kSecondsPerDay) {
    spdlog::warn("The license is valid until {}. Enterprise features stop working 24 hours after that.",
                 ValidUntilToString(winner.license.valid_until));
  }
}

void LicenseChecker::EnableTesting(const LicenseType license_type) {
  enterprise_enabled_ = true;
  {
    auto locked = previous_license_info_.Lock();
    locked->emplace("test-key", "test-org");
    (*locked)->is_valid = true;
    (*locked)->license.type = license_type;
  }
  state_.store(LicenseState{.valid = true, .type = license_type}, std::memory_order_release);
  spdlog::info("The license type {} is set for testing.", LicenseTypeToString(license_type));
}

void LicenseChecker::EnableTesting(const LicenseType license_type, const int64_t memory_limit) {
  EnableTesting(license_type);
  ApplyLicenseMemoryLimit(memory_limit, license_type);
}

void LicenseChecker::DisableTesting() {
  enterprise_enabled_ = false;
  {
    auto locked = previous_license_info_.Lock();
    locked->reset();
  }
  // Reset any limit installed by EnableTesting(type, memory_limit).
  ApplyLicenseMemoryLimit(0, std::nullopt);
  atomic_struct_update<LicenseState>(state_, [](LicenseState s) {
    s.valid = false;
    return s;
  });
  spdlog::info("The license is disabled for testing.");
}

void LicenseChecker::CheckEnvLicense() {
  const char *license_key = std::getenv("MEMGRAPH_ENTERPRISE_LICENSE");
  const char *organization_name = std::getenv("MEMGRAPH_ORGANIZATION_NAME");
  if (!license_key && !organization_name) {
    return;
  }
  spdlog::info("License info found in environment variables.");
  env_license_info_.emplace(license_key ? license_key : "", organization_name ? organization_name : "");
}

void LicenseChecker::SetCliLicense(std::string license_key, std::string organization_name, utils::Settings &settings) {
  spdlog::info("License info found in command-line flags.");
  cli_license_info_.emplace(std::move(license_key), std::move(organization_name));
  RevalidateLicense(settings);
}

std::string LicenseCheckErrorToString(LicenseCheckError error, const std::string_view feature) {
  switch (error) {
    case LicenseCheckError::INVALID_LICENSE_KEY_STRING:
      return fmt::format(
          "Invalid license key string. To use {} please set it to a valid string using "
          "the following query:\n"
          "SET DATABASE SETTING \"enterprise.license\" TO \"your-license-key\"",
          feature);
    case LicenseCheckError::INVALID_ORGANIZATION_NAME:
      return fmt::format(
          "The organization name contained in the license key is not the same as the one defined in the settings. To "
          "use {} please set the organization name to a valid string using the following query:\n"
          "SET DATABASE SETTING \"organization.name\" TO \"your-organization-name\"",
          feature);
    case LicenseCheckError::EXPIRED_LICENSE:
      return fmt::format(
          "Your license key has expired. To use {} please renew your license and set the updated license key using the "
          "following query:\n"
          "SET DATABASE SETTING \"enterprise.license\" TO \"your-license-key\"",
          feature);
    case LicenseCheckError::NOT_ENTERPRISE_LICENSE:
      return fmt::format("Access to {} requires an enterprise, ai_platform, or oem license.", feature);
  }
}

LicenseCheckResult LicenseChecker::IsEnterpriseValid(const utils::Settings &settings) const {
  auto license_key = settings.GetValue(std::string{kEnterpriseLicenseSettingKey}).value_or("");
  auto organization_name = settings.GetValue(std::string{kOrganizationNameSettingKey}).value_or("");
  return IsEnterpriseValid(license_key, organization_name);
}

LicenseCheckResult LicenseChecker::IsEnterpriseValid(std::string_view license_key,
                                                     std::string_view organization_name) const {
  if (enterprise_enabled_) [[unlikely]] {
    return {};
  }
  const auto maybe_license = GetLicense(license_key);
  if (!maybe_license) {
    return std::unexpected{LicenseCheckError::INVALID_LICENSE_KEY_STRING};
  }

  if (auto basic = IsValidLicenseInternal(*maybe_license, organization_name); !basic) {
    return basic;
  }

  if (!IsEnterpriseTier(maybe_license->type)) {
    return std::unexpected{LicenseCheckError::NOT_ENTERPRISE_LICENSE};
  }
  return {};
}

LicenseCheckResult LicenseChecker::IsEnterpriseValid() const {
  if (enterprise_enabled_) [[unlikely]] {
    return {};
  }
  auto locked_previous_license_info_ptr = previous_license_info_.Lock();
  const auto &license_info = *locked_previous_license_info_ptr;
  if (!license_info) {
    return std::unexpected{LicenseCheckError::NOT_ENTERPRISE_LICENSE};
  }
  return IsEnterpriseValid(license_info->license_key, license_info->organization_name);
}

void LicenseChecker::OnEnterpriseValidityChange(std::function<void()> listener) {
  auto const guard = std::scoped_lock{revalidate_mutex_};
  validity_listeners_.push_back(std::move(listener));
}

void LicenseChecker::StartBackgroundLicenseChecker(std::weak_ptr<utils::Settings> settings) {
  auto locked_settings = settings.lock();
  MG_ASSERT(locked_settings, "Settings are not available");
  RevalidateLicense(*locked_settings);
  scheduler_.SetInterval(std::chrono::minutes{5});
  scheduler_.Run("licensechecker", [this, settings] {
    if (auto locked_settings = settings.lock()) {
      RevalidateLicense(*locked_settings);
    }
  });
}

utils::Synchronized<std::optional<LicenseInfo>, utils::SpinLock> &LicenseChecker::GetLicenseInfo() {
  return previous_license_info_;
}

DetailedLicenseInfo LicenseChecker::GetDetailedLicenseInfo() {
  DetailedLicenseInfo info;

  auto locked_previous_license_info_ptr = previous_license_info_.Lock();
  auto &locked_previous_license_info = *locked_previous_license_info_ptr;

  if (!locked_previous_license_info) {
    info.is_valid = false;
    auto failures = license_failures_.Lock();
    info.status = failures->empty() ? "You have not provided any license." : utils::Join(*failures, " ");
    return info;
  }

  info.license_key = locked_previous_license_info->license_key;
  info.organization_name = locked_previous_license_info->organization_name;

  const auto maybe_license = GetLicense(locked_previous_license_info->license_key);
  if (!maybe_license) {
    if (info.license_key.empty() && info.organization_name.empty()) {
      info.status = "You have not provided any license.";
    } else {
      info.status = "Invalid license key string!";
    }
    info.is_valid = false;
    return info;
  }

  info.memory_limit = maybe_license->memory_limit;
  info.license_type = LicenseTypeToString(maybe_license->type);

  info.valid_until = ValidUntilToString(maybe_license->valid_until);

  // Use the same validation logic as enterprise feature checks to ensure is_valid is consistent.
  // NOTE: this overload does not re-acquire previous_license_info_ lock, so no deadlock.
  const auto license_check_result = IsEnterpriseValid(info.license_key, info.organization_name);
  if (!license_check_result) {
    info.is_valid = false;
    if (license_check_result.error() == LicenseCheckError::NOT_ENTERPRISE_LICENSE &&
        maybe_license->type == LicenseType::OEM_COMMUNITY) {
      info.status = "You are running a valid Memgraph OEM Community License. Enterprise features are not enabled.";
    } else {
      info.status = LicenseCheckErrorToString(license_check_result.error(), "Memgraph Enterprise");
    }
    return info;
  }

  info.is_valid = true;
  switch (maybe_license->type) {
    case LicenseType::ENTERPRISE:
      info.status = "You are running a valid Memgraph Enterprise License.";
      break;
    case LicenseType::AI_PLATFORM:
      info.status = "You are running a valid Memgraph AI Platform License.";
      break;
    case LicenseType::OEM:
      info.status = "You are running a valid Memgraph OEM License.";
      break;
    case LicenseType::OEM_COMMUNITY:
    case LicenseType::MEMGQL:
      std::unreachable();
  }
  return info;
}

bool LicenseChecker::IsEnterpriseValidFast() const {
  const auto s = state_.load(std::memory_order_acquire);
  return s.valid && IsEnterpriseTier(s.type);
}

std::string Encode(const License &license) {
  std::vector<uint8_t> buffer;
  slk::Builder builder([&buffer](const uint8_t *data, size_t size, bool /*have_more*/) {
    for (size_t i = 0; i < size; ++i) {
      buffer.push_back(data[i]);
    }
  });

  slk::Save(license.organization_name, &builder);
  slk::Save(license.valid_until, &builder);
  slk::Save(license.memory_limit, &builder);
  slk::Save(license.type, &builder);
  slk::Save(license.core_limit, &builder);
  builder.Finalize();

  return std::string{license_key_prefix} + utils::base64_encode(buffer.data(), buffer.size());
}

std::optional<License> Decode(std::string_view license_key) {
  if (!license_key.starts_with(license_key_prefix)) {
    return std::nullopt;
  }

  license_key.remove_prefix(license_key_prefix.size());

  const auto decoded = std::invoke([license_key]() -> std::optional<std::string> {
    try {
      return utils::base64_decode(license_key);
    } catch (const std::runtime_error & /*exception*/) {
      return std::nullopt;
    }
  });

  if (!decoded) {
    return std::nullopt;
  }

  try {
    slk::Reader reader(std::bit_cast<uint8_t *>(decoded->c_str()), decoded->size());
    std::string organization_name;
    slk::Load(&organization_name, &reader);
    int64_t valid_until{0};
    slk::Load(&valid_until, &reader);
    int64_t memory_limit{0};
    slk::Load(&memory_limit, &reader);
    std::underlying_type_t<LicenseType> license_type{0};
    slk::Load(&license_type, &reader);
    int64_t core_limit{0};
    try {
      slk::Load(&core_limit, &reader);
    } catch (const slk::SlkReaderException & /*exception*/) {  // NOLINT(bugprone-empty-catch)
    }
    const auto typed = static_cast<LicenseType>(license_type);
    switch (typed) {
      case LicenseType::ENTERPRISE:
      case LicenseType::OEM_COMMUNITY:
      case LicenseType::AI_PLATFORM:
      case LicenseType::OEM:
        return License{std::move(organization_name), valid_until, memory_limit, typed, core_limit};
      case LicenseType::MEMGQL:
        return std::nullopt;
    }
    return std::nullopt;
  } catch (const slk::SlkReaderException &e) {
    return std::nullopt;
  }
}

}  // namespace memgraph::license
