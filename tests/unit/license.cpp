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

#include <gtest/gtest.h>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <spdlog/sinks/ostream_sink.h>
#include <spdlog/spdlog.h>

#include "license/license.hpp"
#include "slk/serialization.hpp"
#include "slk/streams.hpp"
#include "utils/base64.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/settings.hpp"

class LicenseTest : public ::testing::Test {
 public:
  void SetUp() override {
    settings = std::make_shared<memgraph::utils::Settings>(settings_directory);

    license_checker.emplace();
    memgraph::license::RegisterLicenseSettings(*license_checker, *settings);

    license_checker->StartBackgroundLicenseChecker(settings);
  }

  void TearDown() override { std::filesystem::remove_all(test_directory); }

 protected:
  const std::filesystem::path test_directory{"MG_tests_unit_utils_license"};
  const std::filesystem::path settings_directory{test_directory / "settings"};

  void CheckLicenseValidity(const bool expected_valid) {
    ASSERT_EQ(license_checker->IsEnterpriseValid(*settings).has_value(), expected_valid);
    ASSERT_EQ(license_checker->IsEnterpriseValidFast(), expected_valid);
  }

  std::shared_ptr<memgraph::utils::Settings> settings;
  std::optional<memgraph::license::LicenseChecker> license_checker;
};

TEST_F(LicenseTest, EncodeDecode) {
  const std::array licenses = {
      memgraph::license::License{"Organization", 1, 2, memgraph::license::LicenseType::OEM_COMMUNITY},
      memgraph::license::License{"", -1, 0, memgraph::license::LicenseType::ENTERPRISE},
      memgraph::license::License{
          "Some very long name for the organization Ltd", -999, -9999, memgraph::license::LicenseType::ENTERPRISE},
      memgraph::license::License{"AI Org", 0, 1024, memgraph::license::LicenseType::AI_PLATFORM},
      memgraph::license::License{"Core Org", 0, 0, memgraph::license::LicenseType::ENTERPRISE, 16},
      memgraph::license::License{"Core And Memory Org", 42, 1024, memgraph::license::LicenseType::OEM, 8},
      memgraph::license::License{"Negative Core Org", -1, 0, memgraph::license::LicenseType::OEM_COMMUNITY, -4},
  };

  for (const auto &license : licenses) {
    const auto result = memgraph::license::Encode(license);
    auto maybe_license = memgraph::license::Decode(result);
    ASSERT_TRUE(maybe_license);
    ASSERT_EQ(*maybe_license, license);
    ASSERT_EQ(maybe_license->core_limit, license.core_limit);
  }
}

TEST_F(LicenseTest, DecodeLegacyKeyWithoutCoreLimit) {
  const auto encode_without_core_limit = [](const memgraph::license::License &license) {
    std::vector<uint8_t> buffer;
    memgraph::slk::Builder builder([&buffer](const uint8_t *data, size_t size, bool /*have_more*/) {
      buffer.insert(buffer.end(), data, data + size);
    });
    memgraph::slk::Save(license.organization_name, &builder);
    memgraph::slk::Save(license.valid_until, &builder);
    memgraph::slk::Save(license.memory_limit, &builder);
    memgraph::slk::Save(license.type, &builder);
    builder.Finalize();
    return "mglk-" + memgraph::utils::base64_encode(buffer.data(), buffer.size());
  };

  const memgraph::license::License license{"Legacy Org", 0, 1024, memgraph::license::LicenseType::ENTERPRISE, 0};
  const auto maybe_license = memgraph::license::Decode(encode_without_core_limit(license));
  ASSERT_TRUE(maybe_license);
  ASSERT_EQ(*maybe_license, license);
  ASSERT_EQ(maybe_license->core_limit, 0);
}

TEST_F(LicenseTest, TestingFlag) {
  CheckLicenseValidity(false);

  license_checker->EnableTesting();
  CheckLicenseValidity(true);

  SCOPED_TRACE("EnableTesting shouldn't be affected by settings change");
  settings->SetValue("enterprise.license", "");
  CheckLicenseValidity(true);
}

TEST_F(LicenseTest, LicenseOrganizationName) {
  const std::string organization_name{"Memgraph"};
  memgraph::license::License license{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};

  settings->SetValue("enterprise.license", memgraph::license::Encode(license));
  settings->SetValue("organization.name", organization_name);
  CheckLicenseValidity(true);

  settings->SetValue("organization.name", fmt::format("{}modified", organization_name));
  CheckLicenseValidity(false);

  settings->SetValue("organization.name", organization_name);
  CheckLicenseValidity(true);
}

TEST_F(LicenseTest, ValidityChangeListener) {
  const std::string organization_name{"Memgraph"};
  memgraph::license::License license{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  int changes = 0;
  license_checker->OnEnterpriseValidityChange([&changes] { ++changes; });

  settings->SetValue("enterprise.license", memgraph::license::Encode(license));
  ASSERT_EQ(changes, 0);
  settings->SetValue("organization.name", organization_name);
  ASSERT_EQ(changes, 1);
  settings->SetValue("organization.name", organization_name);
  ASSERT_EQ(changes, 1);
  settings->SetValue("organization.name", fmt::format("{}modified", organization_name));
  ASSERT_EQ(changes, 2);
}

TEST_F(LicenseTest, ThrowingValidityListenerDoesNotStopTheOthers) {
  const std::string organization_name{"Memgraph"};
  memgraph::license::License license{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  int changes = 0;
  license_checker->OnEnterpriseValidityChange([] { throw std::runtime_error{"listener failed"}; });
  license_checker->OnEnterpriseValidityChange([] { throw 1; });
  license_checker->OnEnterpriseValidityChange([&changes] { ++changes; });

  settings->SetValue("enterprise.license", memgraph::license::Encode(license));
  ASSERT_TRUE(settings->SetValue("organization.name", organization_name));
  ASSERT_EQ(changes, 1);
  CheckLicenseValidity(true);
}

TEST_F(LicenseTest, Expiration) {
  const std::string organization_name{"Memgraph"};
  const auto now_sec =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
  constexpr int64_t kGraceSeconds = 24 * 60 * 60;

  // valid_until in the future => valid
  {
    memgraph::license::License license{
        organization_name, now_sec + 3600, 0, memgraph::license::LicenseType::ENTERPRISE};
    const auto key = memgraph::license::Encode(license);
    ASSERT_TRUE(license_checker->IsEnterpriseValid(key, organization_name).has_value());
  }
  // valid_until just passed but within the 24h grace => still valid
  {
    memgraph::license::License license{organization_name, now_sec - 60, 0, memgraph::license::LicenseType::ENTERPRISE};
    const auto key = memgraph::license::Encode(license);
    ASSERT_TRUE(license_checker->IsEnterpriseValid(key, organization_name).has_value());
  }
  // valid_until past the 24h grace => expired
  {
    memgraph::license::License license{
        organization_name, now_sec - kGraceSeconds - 60, 0, memgraph::license::LicenseType::ENTERPRISE};
    const auto key = memgraph::license::Encode(license);
    ASSERT_FALSE(license_checker->IsEnterpriseValid(key, organization_name).has_value());
  }
  {
    SCOPED_TRACE("License with valid_until = 0 is always valid");
    memgraph::license::License license{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
    settings->SetValue("enterprise.license", memgraph::license::Encode(license));
    settings->SetValue("organization.name", organization_name);
    CheckLicenseValidity(true);
  }
}

TEST_F(LicenseTest, CliLicenseCheckSettings) {
  const std::string organization_name{"Memgraph"};
  memgraph::license::License license{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  const std::string license_key = memgraph::license::Encode(license);
  SCOPED_TRACE("Checker should use overrides instead of info from the settings");
  license_checker->SetCliLicense(license_key, organization_name, *settings);
  CheckLicenseValidity(true);
  ASSERT_EQ(settings->GetValue("enterprise.license").value(), license_key);
  ASSERT_EQ(settings->GetValue("organization.name").value(), "Memgraph");
}

TEST_F(LicenseTest, CliLicense) {
  CheckLicenseValidity(false);

  const std::string organization_name{"Memgraph"};
  memgraph::license::License license{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  const std::string license_key = memgraph::license::Encode(license);

  license_checker->SetCliLicense(license_key, organization_name, *settings);
  CheckLicenseValidity(true);
}

TEST_F(LicenseTest, LicenseType) {
  CheckLicenseValidity(false);
  const std::string organization_name{"Memgraph"};
  {
    memgraph::license::License license_entr{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
    const std::string license_key = memgraph::license::Encode(license_entr);
    license_checker->SetCliLicense(license_key, organization_name, *settings);
    CheckLicenseValidity(true);
  }
  {
    memgraph::license::License license_oem{organization_name, 0, 0, memgraph::license::LicenseType::OEM_COMMUNITY};
    const std::string license_key = memgraph::license::Encode(license_oem);
    license_checker->SetCliLicense(license_key, organization_name, *settings);
    CheckLicenseValidity(false);
  }
  {
    memgraph::license::License license_oem{organization_name,
                                           std::numeric_limits<int64_t>::min(),
                                           std::numeric_limits<int64_t>::max(),
                                           memgraph::license::LicenseType::OEM_COMMUNITY};
    const std::string license_key = memgraph::license::Encode(license_oem);
    license_checker->SetCliLicense(license_key, organization_name, *settings);
    CheckLicenseValidity(false);
  }
  {
    memgraph::license::License license_oem{organization_name,
                                           std::numeric_limits<int64_t>::max(),
                                           std::numeric_limits<int64_t>::min(),
                                           memgraph::license::LicenseType::OEM_COMMUNITY};
    const std::string license_key = memgraph::license::Encode(license_oem);
    license_checker->SetCliLicense(license_key, organization_name, *settings);
    CheckLicenseValidity(false);
  }
}

TEST_F(LicenseTest, DetailedLicenseInfo_Enterprise) {
  const std::string organization_name{"Memgraph"};
  memgraph::license::License license_entr{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  const std::string license_key = memgraph::license::Encode(license_entr);
  license_checker->SetCliLicense(license_key, organization_name, *settings);
  auto detailed_license_info = license_checker->GetDetailedLicenseInfo();
  ASSERT_EQ(detailed_license_info.organization_name, "Memgraph");
  ASSERT_TRUE(detailed_license_info.is_valid);
  ASSERT_EQ(detailed_license_info.license_type, memgraph::license::kLicenseTypeEnterprise);
  ASSERT_EQ(detailed_license_info.valid_until, "FOREVER");
  ASSERT_EQ(detailed_license_info.memory_limit, 0);
  ASSERT_EQ(detailed_license_info.status, "You are running a valid Memgraph Enterprise License.");
}

TEST_F(LicenseTest, DetailedLicenseInfo_OemCommunityExpired) {
  // An expired OEM Community key produces no valid candidate; previous_license_info_ is reset.
  // GetDetailedLicenseInfo returns is_valid=false with no license details.
  const std::string organization_name{"Memgraph"};
  memgraph::license::License license_oem{organization_name, 1, 6, memgraph::license::LicenseType::OEM_COMMUNITY};
  const std::string license_key = memgraph::license::Encode(license_oem);
  license_checker->SetCliLicense(license_key, organization_name, *settings);
  auto detailed_license_info = license_checker->GetDetailedLicenseInfo();
  ASSERT_FALSE(detailed_license_info.is_valid);
  EXPECT_TRUE(detailed_license_info.status.contains("[CLI] The license expired on")) << detailed_license_info.status;
}

TEST_F(LicenseTest, DetailedLicenseInfo_OemCommunityNonExpiredIsInvalid) {
  SCOPED_TRACE("Valid non-expired OEM Community license must report is_valid=false (not enterprise tier)");
  const std::string organization_name{"Memgraph"};
  memgraph::license::License license_oem{organization_name, 0, 0, memgraph::license::LicenseType::OEM_COMMUNITY};
  const std::string license_key = memgraph::license::Encode(license_oem);
  license_checker->SetCliLicense(license_key, organization_name, *settings);
  auto detailed_license_info = license_checker->GetDetailedLicenseInfo();
  ASSERT_FALSE(detailed_license_info.is_valid);
  ASSERT_EQ(detailed_license_info.license_type, memgraph::license::kLicenseTypeOemCommunity);
  ASSERT_EQ(detailed_license_info.status,
            "You are running a valid Memgraph OEM Community License. Enterprise features are not enabled.");
}

TEST_F(LicenseTest, DetailedLicenseInfo_MismatchedOrgName) {
  SCOPED_TRACE("Enterprise key with mismatched organization name must report is_valid=false");
  // Org-name mismatch means no valid candidate; previous_license_info_ is reset.
  const std::string organization_name{"Memgraph"};
  memgraph::license::License license{organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  const std::string license_key = memgraph::license::Encode(license);
  license_checker->SetCliLicense(license_key, fmt::format("{}wrong", organization_name), *settings);
  auto detailed_license_info = license_checker->GetDetailedLicenseInfo();
  ASSERT_FALSE(detailed_license_info.is_valid);
  EXPECT_TRUE(detailed_license_info.status.contains(
      "[CLI] The organization name 'Memgraphwrong' does not match the license key, which is for 'Memgraph'."))
      << detailed_license_info.status;
}

TEST_F(LicenseTest, DetailedLicenseInfo_NothingProvided) {
  auto detailed_license_info = license_checker->GetDetailedLicenseInfo();
  ASSERT_FALSE(detailed_license_info.is_valid);
  ASSERT_EQ(detailed_license_info.status, "You have not provided any license.");
}

TEST_F(LicenseTest, DetailedLicenseInfo_ExpiredReportsDate) {
  const std::string organization_name{"Memgraph"};
  constexpr int64_t kSecondDayOfEpoch = 24 * 60 * 60;
  memgraph::license::License license{
      organization_name, kSecondDayOfEpoch, 0, memgraph::license::LicenseType::ENTERPRISE};
  license_checker->SetCliLicense(memgraph::license::Encode(license), organization_name, *settings);
  auto detailed_license_info = license_checker->GetDetailedLicenseInfo();
  ASSERT_FALSE(detailed_license_info.is_valid);
  EXPECT_TRUE(detailed_license_info.status.contains("[CLI] The license expired on 1970-01-02."))
      << detailed_license_info.status;
}

class ScopedEnv {
 public:
  ScopedEnv(char const *name, std::optional<std::string> const &value) : name_{name} {
    if (auto const *previous = std::getenv(name)) previous_ = previous;
    Set(name_, value);
  }

  ScopedEnv(ScopedEnv const &) = delete;
  ScopedEnv &operator=(ScopedEnv const &) = delete;

  ~ScopedEnv() { Set(name_, previous_); }

 private:
  static void Set(char const *name, std::optional<std::string> const &value) {
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    value ? setenv(name, value->c_str(), 1) : unsetenv(name);
  }

  char const *name_;
  std::optional<std::string> previous_;
};

class LicenseLogTest : public LicenseTest {
 protected:
  void SetUp() override {
    LicenseTest::SetUp();
    spdlog::default_logger()->sinks().push_back(sink);
  }

  void TearDown() override {
    std::erase(spdlog::default_logger()->sinks(), sink);
    LicenseTest::TearDown();
  }

  void SetCliLicenseExpiringInDays(int64_t const days) {
    const auto now_sec =
        std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    memgraph::license::License license{
        organization_name, now_sec + days * 24 * 60 * 60, 0, memgraph::license::LicenseType::ENTERPRISE};
    license_checker->SetCliLicense(memgraph::license::Encode(license), organization_name, *settings);
  }

  size_t Logged(std::string_view const message) const {
    auto const text = log.str();
    size_t count = 0;
    for (auto pos = text.find(message); pos != std::string::npos; pos = text.find(message, pos + 1)) ++count;
    return count;
  }

  size_t Warnings() const { return Logged("Enterprise features stop working"); }

  const std::string organization_name{"Memgraph"};
  std::ostringstream log;
  std::shared_ptr<spdlog::sinks::ostream_sink_mt> sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(log);
};

TEST_F(LicenseLogTest, ExpiryNotLoggedForDistantExpiry) {
  SetCliLicenseExpiringInDays(60);
  EXPECT_EQ(Warnings(), 0);
}

TEST_F(LicenseLogTest, ExpiryLoggedOncePerDay) {
  SetCliLicenseExpiringInDays(10);
  EXPECT_EQ(Warnings(), 1);

  settings->SetValue("organization.name", organization_name);
  EXPECT_EQ(Warnings(), 1);
}

TEST_F(LicenseLogTest, RejectedEnvBesideValidCliIsNotALoss) {
  auto const key = memgraph::license::Encode({organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE});
  ScopedEnv const env_key{"MEMGRAPH_ENTERPRISE_LICENSE", key};
  ScopedEnv const env_org{"MEMGRAPH_ORGANIZATION_NAME", "Memgraphwrong"};

  license_checker->CheckEnvLicense();
  license_checker->SetCliLicense(key, organization_name, *settings);

  CheckLicenseValidity(true);
  EXPECT_EQ(Logged("Running in community mode"), 0);
  EXPECT_EQ(Logged("Ignoring a license source. [ENV]"), 1);
}

TEST_F(LicenseLogTest, IncompleteEnvPairIsReported) {
  ScopedEnv const env_key{
      "MEMGRAPH_ENTERPRISE_LICENSE",
      memgraph::license::Encode({organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE})};
  ScopedEnv const env_org{"MEMGRAPH_ORGANIZATION_NAME", std::nullopt};

  license_checker->CheckEnvLicense();
  settings->SetValue("organization.name", "");

  EXPECT_EQ(license_checker->GetDetailedLicenseInfo().status,
            "[ENV] The license key is set, but the organization name is not.");
}

TEST_F(LicenseLogTest, ExpiryNotLoggedForPerpetualLicense) {
  auto const key = memgraph::license::Encode({organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE});
  license_checker->SetCliLicense(key, organization_name, *settings);
  EXPECT_EQ(Warnings(), 0);
}

TEST_F(LicenseLogTest, LossLoggedOncePerChange) {
  settings->SetValue("enterprise.license",
                     memgraph::license::Encode({organization_name, 0, 0, memgraph::license::LicenseType::ENTERPRISE}));
  settings->SetValue("organization.name", organization_name);
  CheckLicenseValidity(true);

  settings->SetValue("organization.name", "Memgraphwrong");
  settings->SetValue("organization.name", "Memgraphwrong");
  CheckLicenseValidity(false);
  EXPECT_EQ(Logged("Running in community mode"), 1);
}

TEST_F(LicenseLogTest, IncompletePairIsNotALoss) {
  settings->SetValue("organization.name", organization_name);
  CheckLicenseValidity(false);
  EXPECT_EQ(Logged("No valid license found. [DB] The organization name is set, but the license key is not."), 1);
  EXPECT_EQ(Logged("Running in community mode"), 0);
}

// ===========================================================================
// Multi-source selection
// ===========================================================================

// DB only valid, no CLI set → DB wins.
TEST_F(LicenseTest, MultiSource_DbOnly) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  settings->SetValue("enterprise.license", memgraph::license::Encode(lic));
  settings->SetValue("organization.name", org);
  CheckLicenseValidity(true);
}

// CLI and DB have same expiry but different keys → CLI wins on source priority.
// We use different memory_limit values to distinguish the keys.
TEST_F(LicenseTest, MultiSource_CliWinsTiebreak) {
  const std::string org{"Memgraph"};
  // DB key: memory_limit=100
  memgraph::license::License db_lic{org, 0, 100, memgraph::license::LicenseType::ENTERPRISE};
  const std::string db_key = memgraph::license::Encode(db_lic);
  // CLI key: memory_limit=200, same expiry (0 = forever)
  memgraph::license::License cli_lic{org, 0, 200, memgraph::license::LicenseType::ENTERPRISE};
  const std::string cli_key = memgraph::license::Encode(cli_lic);

  // Seed DB first.
  settings->SetValue("enterprise.license", db_key);
  settings->SetValue("organization.name", org);
  // Set CLI; same expiry so CLI wins on priority (2 > 0).
  license_checker->SetCliLicense(cli_key, org, *settings);
  CheckLicenseValidity(true);
  // Settings must reflect the CLI winner (cli_key, not db_key).
  ASSERT_EQ(settings->GetValue("enterprise.license").value(), cli_key);
}

// DB has later expiry (forever) than CLI (finite) → DB wins despite lower source priority.
TEST_F(LicenseTest, MultiSource_DbWinsOnExpiry) {
  const std::string org{"Memgraph"};
  const auto now =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();

  // CLI key: expires in 10 seconds.
  memgraph::license::License cli_lic{org, now + 10, 0, memgraph::license::LicenseType::ENTERPRISE};
  license_checker->SetCliLicense(memgraph::license::Encode(cli_lic), org, *settings);

  // DB key: valid_until=0 (forever), treated as INT64_MAX in the comparison.
  memgraph::license::License db_lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  settings->SetValue("enterprise.license", memgraph::license::Encode(db_lic));
  settings->SetValue("organization.name", org);

  CheckLicenseValidity(true);
  // The DB key (forever) must be the winner written back to settings.
  ASSERT_EQ(settings->GetValue("enterprise.license").value(), memgraph::license::Encode(db_lic));
}

// CLI has later expiry (forever) than DB (finite) → CLI wins.
TEST_F(LicenseTest, MultiSource_CliWinsOnExpiry) {
  const std::string org{"Memgraph"};
  const auto now =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();

  // DB key: expires in 10 seconds.
  memgraph::license::License db_lic{org, now + 10, 0, memgraph::license::LicenseType::ENTERPRISE};
  settings->SetValue("enterprise.license", memgraph::license::Encode(db_lic));
  settings->SetValue("organization.name", org);

  // CLI key: valid forever (0).
  memgraph::license::License cli_lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  const std::string cli_key = memgraph::license::Encode(cli_lic);
  license_checker->SetCliLicense(cli_key, org, *settings);

  CheckLicenseValidity(true);
  // CLI (forever) must be the winner persisted to settings.
  ASSERT_EQ(settings->GetValue("enterprise.license").value(), cli_key);
}

// valid_until=0 (forever) beats any finite expiry regardless of source.
TEST_F(LicenseTest, MultiSource_ForeverBeatsFinite) {
  const std::string org{"Memgraph"};
  const auto now =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();

  // DB: large finite expiry.
  memgraph::license::License db_lic{org, now + 10000, 0, memgraph::license::LicenseType::ENTERPRISE};
  settings->SetValue("enterprise.license", memgraph::license::Encode(db_lic));
  settings->SetValue("organization.name", org);

  // CLI: forever (0) — must win even though DB timestamp is numerically large.
  memgraph::license::License cli_lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  const std::string cli_key = memgraph::license::Encode(cli_lic);
  license_checker->SetCliLicense(cli_key, org, *settings);

  CheckLicenseValidity(true);
  ASSERT_EQ(settings->GetValue("enterprise.license").value(), cli_key);
}

// CLI key has mismatched org name, DB has a fully valid key → DB wins, enterprise active.
TEST_F(LicenseTest, MultiSource_DbWinsWhenCliMismatch) {
  const std::string org{"Memgraph"};

  // DB: correct key + org.
  memgraph::license::License db_lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  settings->SetValue("enterprise.license", memgraph::license::Encode(db_lic));
  settings->SetValue("organization.name", org);

  // CLI: same key but presented with the wrong org name → fails validation.
  license_checker->SetCliLicense(memgraph::license::Encode(db_lic), fmt::format("{}wrong", org), *settings);

  CheckLicenseValidity(true);
}

// ===========================================================================
// Validator behavior on SET DATABASE SETTING
// ===========================================================================

// Malformed / garbled key → validator throws immediately; write is rejected.
TEST_F(LicenseTest, Validator_MalformedKeyThrows) {
  EXPECT_THROW(settings->SetValue("enterprise.license", "not-a-valid-key"), memgraph::utils::BasicException);
  CheckLicenseValidity(false);
}

// Already-expired key → validator throws; write is rejected.
TEST_F(LicenseTest, Validator_ExpiredKeyThrows) {
  const std::string org{"Memgraph"};
  // valid_until=1 is epoch 1970-01-01, always expired.
  memgraph::license::License expired{org, 1, 0, memgraph::license::LicenseType::ENTERPRISE};
  EXPECT_THROW(settings->SetValue("enterprise.license", memgraph::license::Encode(expired)),
               memgraph::utils::BasicException);
  CheckLicenseValidity(false);
}

// Valid key with a mismatched org name → write succeeds (validator only checks key format/expiry).
// The org-name mismatch is caught later in RevalidateLicense, not at write time.
TEST_F(LicenseTest, Validator_OrgMismatchWriteSucceeds) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  ASSERT_TRUE(settings->SetValue("enterprise.license", memgraph::license::Encode(lic)));
  settings->SetValue("organization.name", fmt::format("{}wrong", org));
  // Mismatch detected at revalidation, not at write time → invalid.
  CheckLicenseValidity(false);
}

// Empty string → clearing is always allowed; no exception thrown.
TEST_F(LicenseTest, Validator_EmptyStringAllowed) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  settings->SetValue("enterprise.license", memgraph::license::Encode(lic));
  settings->SetValue("organization.name", org);
  CheckLicenseValidity(true);

  ASSERT_TRUE(settings->SetValue("enterprise.license", ""));
  CheckLicenseValidity(false);
}

// ===========================================================================
// Live update while running
// ===========================================================================

// CLI is active; DB is updated with a longer-lived key → DB becomes winner.
TEST_F(LicenseTest, LiveUpdate_DbLongerExpiry) {
  const std::string org{"Memgraph"};
  const auto now =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();

  // Start: CLI key with a finite expiry.
  memgraph::license::License cli_lic{org, now + 10, 0, memgraph::license::LicenseType::ENTERPRISE};
  license_checker->SetCliLicense(memgraph::license::Encode(cli_lic), org, *settings);
  CheckLicenseValidity(true);

  // Update DB with a forever key (longer-lived) → DB becomes the new winner.
  memgraph::license::License db_lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  const std::string db_key = memgraph::license::Encode(db_lic);
  settings->SetValue("enterprise.license", db_key);
  settings->SetValue("organization.name", org);
  CheckLicenseValidity(true);
  // The forever key must now be the winner persisted to settings.
  ASSERT_EQ(settings->GetValue("enterprise.license").value(), db_key);
}

// CLI is active; DB is updated with a shorter-lived key → CLI stays winner.
// SetValueForce re-persists CLI's key back to settings after revalidation.
TEST_F(LicenseTest, LiveUpdate_CliLongerExpiry) {
  const std::string org{"Memgraph"};
  const auto now =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();

  // Start: CLI key with forever validity.
  memgraph::license::License cli_lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  const std::string cli_key = memgraph::license::Encode(cli_lic);
  license_checker->SetCliLicense(cli_key, org, *settings);
  CheckLicenseValidity(true);

  // DB key with a short finite expiry.
  memgraph::license::License db_lic{org, now + 10, 0, memgraph::license::LicenseType::ENTERPRISE};
  settings->SetValue("enterprise.license", memgraph::license::Encode(db_lic));
  settings->SetValue("organization.name", org);
  // CLI (forever) still wins; SetValueForce re-persists CLI key back to settings.
  CheckLicenseValidity(true);
  ASSERT_EQ(settings->GetValue("enterprise.license").value(), cli_key);
}

// ===========================================================================
// Community mode transitions
// ===========================================================================

// Transition: valid license → org name changed to mismatch → community mode.
// All sources fail → is_valid_ goes false, license info cleared.
TEST_F(LicenseTest, CommunityMode_OrgNameMismatch) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 0, memgraph::license::LicenseType::ENTERPRISE};
  settings->SetValue("enterprise.license", memgraph::license::Encode(lic));
  settings->SetValue("organization.name", org);
  CheckLicenseValidity(true);

  // Break the only source: org name mismatch → no valid candidate.
  settings->SetValue("organization.name", "SomeOtherOrg");
  ASSERT_FALSE(license_checker->IsEnterpriseValid(*settings).has_value());
  ASSERT_FALSE(license_checker->IsEnterpriseValidFast());
  auto info = license_checker->GetDetailedLicenseInfo();
  ASSERT_FALSE(info.is_valid);
}

// ===========================================================================
// AI_PLATFORM license type
// ===========================================================================

TEST_F(LicenseTest, AiPlatform_EnterpriseValidation) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 0, memgraph::license::LicenseType::AI_PLATFORM};
  const auto key = memgraph::license::Encode(lic);
  license_checker->SetCliLicense(key, org, *settings);
  CheckLicenseValidity(true);
}

TEST_F(LicenseTest, AiPlatform_DetailedLicenseInfo) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 512, memgraph::license::LicenseType::AI_PLATFORM};
  const auto key = memgraph::license::Encode(lic);
  license_checker->SetCliLicense(key, org, *settings);
  auto info = license_checker->GetDetailedLicenseInfo();
  ASSERT_TRUE(info.is_valid);
  ASSERT_EQ(info.license_type, memgraph::license::kLicenseTypeAiPlatform);
  ASSERT_EQ(info.memory_limit, 512);
  ASSERT_EQ(info.status, "You are running a valid Memgraph AI Platform License.");
}

TEST_F(LicenseTest, AiPlatform_MemoryLimitRoutedToGraphTracker) {
  constexpr int64_t system_limit = 1'000'000'000;
  memgraph::utils::total_memory_tracker.SetMaximumHardLimit(system_limit);
  memgraph::utils::total_memory_tracker.SetHardLimit(system_limit);

  const std::string org{"Memgraph"};
  constexpr int64_t license_limit = 500'000'000;
  memgraph::license::License lic{org, 0, license_limit, memgraph::license::LicenseType::AI_PLATFORM};
  const auto key = memgraph::license::Encode(lic);
  license_checker->SetCliLicense(key, org, *settings);

  ASSERT_EQ(memgraph::utils::graph_memory_tracker.HardLimit(), license_limit);
  ASSERT_EQ(memgraph::utils::total_memory_tracker.HardLimit(), system_limit);

  memgraph::utils::graph_memory_tracker.ResetLimit();
  memgraph::utils::total_memory_tracker.ResetTrackings();
}

TEST_F(LicenseTest, AiPlatform_SwitchToEnterpriseClearsGraphLimit) {
  constexpr int64_t system_limit = 1'000'000'000;
  memgraph::utils::total_memory_tracker.SetMaximumHardLimit(system_limit);
  memgraph::utils::total_memory_tracker.SetHardLimit(system_limit);

  const std::string org{"Memgraph"};
  constexpr int64_t license_limit = 500'000'000;

  {
    memgraph::license::License lic{org, 0, license_limit, memgraph::license::LicenseType::AI_PLATFORM};
    license_checker->SetCliLicense(memgraph::license::Encode(lic), org, *settings);
    ASSERT_EQ(memgraph::utils::graph_memory_tracker.HardLimit(), license_limit);
  }

  {
    memgraph::license::License lic{org, 0, license_limit, memgraph::license::LicenseType::ENTERPRISE};
    license_checker->SetCliLicense(memgraph::license::Encode(lic), org, *settings);
    ASSERT_EQ(memgraph::utils::graph_memory_tracker.HardLimit(), 0);
    ASSERT_EQ(memgraph::utils::total_memory_tracker.HardLimit(), license_limit);
  }

  memgraph::utils::graph_memory_tracker.ResetLimit();
  memgraph::utils::total_memory_tracker.ResetTrackings();
}

TEST_F(LicenseTest, AiPlatform_TestingFlag) {
  license_checker->EnableTesting(memgraph::license::LicenseType::AI_PLATFORM);
  CheckLicenseValidity(true);
}

// ===========================================================================
// OEM license type (enterprise-equivalent, wire value 3)
// ===========================================================================

TEST_F(LicenseTest, Oem_EnterpriseValidation) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 0, memgraph::license::LicenseType::OEM};
  const auto key = memgraph::license::Encode(lic);
  license_checker->SetCliLicense(key, org, *settings);
  CheckLicenseValidity(true);
}

TEST_F(LicenseTest, Oem_DetailedLicenseInfo) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 0, memgraph::license::LicenseType::OEM};
  const auto key = memgraph::license::Encode(lic);
  license_checker->SetCliLicense(key, org, *settings);
  auto info = license_checker->GetDetailedLicenseInfo();
  ASSERT_TRUE(info.is_valid);
  ASSERT_EQ(info.license_type, memgraph::license::kLicenseTypeOem);
  ASSERT_EQ(info.valid_until, "FOREVER");
  ASSERT_EQ(info.status, "You are running a valid Memgraph OEM License.");
}

TEST_F(LicenseTest, Oem_IsEnterpriseValidFastReturnsTrue) {
  const std::string org{"Memgraph"};
  memgraph::license::License lic{org, 0, 0, memgraph::license::LicenseType::OEM};
  license_checker->SetCliLicense(memgraph::license::Encode(lic), org, *settings);
  ASSERT_TRUE(license_checker->IsEnterpriseValidFast());
}

TEST_F(LicenseTest, Oem_MemoryLimitTreatedAsTotal) {
  constexpr int64_t system_limit = 1'000'000'000;
  memgraph::utils::total_memory_tracker.SetMaximumHardLimit(system_limit);
  memgraph::utils::total_memory_tracker.SetHardLimit(system_limit);

  const std::string org{"Memgraph"};
  constexpr int64_t license_limit = 500'000'000;
  memgraph::license::License lic{org, 0, license_limit, memgraph::license::LicenseType::OEM};
  license_checker->SetCliLicense(memgraph::license::Encode(lic), org, *settings);

  ASSERT_EQ(memgraph::utils::total_memory_tracker.HardLimit(), license_limit);
  ASSERT_EQ(memgraph::utils::graph_memory_tracker.HardLimit(), 0);

  memgraph::utils::graph_memory_tracker.ResetLimit();
  memgraph::utils::total_memory_tracker.ResetTrackings();
}

// ===========================================================================
// Wire-format compat for existing OEM license keys
// ===========================================================================

TEST_F(LicenseTest, BackwardCompat_WireValue1RoundTripsAsOem) {
  const auto fixture = memgraph::license::License{"FixtureOrg", 0, 0, static_cast<memgraph::license::LicenseType>(1)};
  const auto encoded = memgraph::license::Encode(fixture);
  const auto decoded = memgraph::license::Decode(encoded);
  ASSERT_TRUE(decoded.has_value());
  EXPECT_EQ(decoded->type, memgraph::license::LicenseType::OEM);
  EXPECT_EQ(static_cast<uint8_t>(decoded->type), 1);
  EXPECT_EQ(decoded->organization_name, "FixtureOrg");
}

TEST_F(LicenseTest, Decode_RejectsUnknownLicenseTypeByte) {
  const auto crafted = memgraph::license::License{"Memgraph", 0, 0, static_cast<memgraph::license::LicenseType>(0xFF)};
  const auto encoded = memgraph::license::Encode(crafted);
  EXPECT_FALSE(memgraph::license::Decode(encoded).has_value());
}

TEST_F(LicenseTest, Decode_RejectsMemgqlLicense) {
  const auto memgql = memgraph::license::License{"Memgraph", 0, 0, memgraph::license::LicenseType::MEMGQL, 16};
  EXPECT_FALSE(memgraph::license::Decode(memgraph::license::Encode(memgql)).has_value());
  EXPECT_FALSE(memgraph::license::IsEnterpriseTier(memgraph::license::LicenseType::MEMGQL));
}
