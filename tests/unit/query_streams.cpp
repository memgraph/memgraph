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

#include <unistd.h>
#include <algorithm>
#include <filesystem>
#include <optional>
#include <string>
#include <utility>

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "dbms/constants.hpp"
#include "integrations/constants.hpp"
#include "integrations/kafka/exceptions.hpp"
#include "kafka_mock.hpp"
#include "memory/query_memory_control.hpp"
#include "query/auth_checker.hpp"
#include "query/config.hpp"
#include "query/interpreter.hpp"
#include "query/interpreter_context.hpp"
#include "query/query_user.hpp"
#include "query/stream/streams.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "test_utils.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/query_memory_tracker.hpp"

using Streams = memgraph::query::stream::Streams;
using StreamInfo = memgraph::query::stream::KafkaStream::StreamInfo;
using StreamStatus = memgraph::query::stream::StreamStatus<memgraph::query::stream::KafkaStream>;

DECLARE_string(kafka_additional_allowed_configs);

namespace {
// How far past its timeout Check may be seen to return. The consumer notices the deadline between
// batches, so the overshoot is a batch interval plus however long a loaded machine leaves the process
// unscheduled. Well under kDefaultCheckTimeout, so a Check that ignored its timeout still fails.
inline constexpr auto kTimeoutOvershoot = std::chrono::seconds{10};

const static std::string kTopicName{"TrialTopic"};

struct FakeUser : memgraph::query::QueryUserOrRole {
  FakeUser() : memgraph::query::QueryUserOrRole{std::nullopt, {}} {}

  bool IsAuthorized(const std::vector<memgraph::query::AuthQuery::Privilege> &privileges,
                    std::optional<std::string_view> db_name, memgraph::query::UserPolicy *policy) const override {
    return true;
  }

  std::vector<std::string> GetRolenames(std::optional<std::string> db_name) const override { return {}; }
#ifdef MG_ENTERPRISE
  bool CanImpersonate(const std::string &target, memgraph::query::UserPolicy *policy,
                      std::optional<std::string_view> db_name = std::nullopt) const override {
    return true;
  }

  std::string GetDefaultDB() const override { return "memgraph"; }
#endif

  std::shared_ptr<memgraph::query::QueryUserOrRole> clone() const override { return std::make_shared<FakeUser>(*this); }
};

struct StreamCheckData {
  std::string name;
  StreamInfo info;
  bool is_running;
  std::shared_ptr<memgraph::query::QueryUserOrRole> owner;
};

std::string GetDefaultStreamName() {
  return std::string{::testing::UnitTest::GetInstance()->current_test_info()->name()};
}

std::filesystem::path GetCleanDataDirectory() {
  // Emptied on every fixture construction, so the path must be private to this process: a path
  // shared with a concurrently running test deletes that test's storage out from under it.
  // Resolved once, so a directory is removed under the name it was created under even if the
  // process forks in between.
  static const std::string id = std::to_string(static_cast<int>(getpid()));
  const auto path = std::filesystem::temp_directory_path() / ("query-streams-" + id);
  std::filesystem::remove_all(path);
  return path;
}
}  // namespace

// We need this proxy class because we can't make template class a friend in different file.
class StreamsTest {
 public:
  std::optional<Streams> streams_;
  using KafkaStream = memgraph::query::stream::Streams::StreamData<memgraph::query::stream::KafkaStream>;

  auto ReadLock() { return streams_->streams_.ReadLock(); }
};

class StreamsTestFixture : public ::testing::Test {
 public:
  StreamsTestFixture() { ResetStreamsObject(); }

 protected:
  std::filesystem::path data_directory_{GetCleanDataDirectory()};
  KafkaClusterMock mock_cluster_{std::vector<std::string>{kTopicName}};
  // Though there is a Streams object in interpreter context, it makes more sense to use a separate object to test,
  // because that provides a way to recreate the streams object and also give better control over the arguments of the
  // Streams constructor.
  // InterpreterContext::auth_checker_ is used in the Streams object, but only in the message processing part. Because
  // these tests don't send any messages, the auth_checker_ pointer can be left as nullptr.

  memgraph::storage::Config config{
      [&]() {
        memgraph::storage::Config config{};
        config.salient.name = memgraph::dbms::kDefaultDB;
        config.durability.storage_directory = data_directory_;
        return config;
      }()  // iile
  };

  memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state{
      memgraph::storage::ReplicationStateRootPath(config)};
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> db_gk{config};
  memgraph::dbms::DatabaseAccess db_{
      [&]() {
        auto db_acc_opt = db_gk.access();
        MG_ASSERT(db_acc_opt, "Failed to access db");
        auto &db_acc = *db_acc_opt;
        MG_ASSERT(db_acc->GetStorageMode() == memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL,
                  "Wrong storage mode!");
        return db_acc;
      }()  // iile
  };
  memgraph::system::System system_state;
  memgraph::query::AllowEverythingAuthChecker auth_checker;
  memgraph::query::InterpreterContext interpreter_context_{memgraph::query::InterpreterConfig{},
                                                           nullptr,
                                                           nullptr,
                                                           nullptr,
                                                           &repl_state,
                                                           system_state,
                                                           nullptr,
#ifdef MG_ENTERPRISE
                                                           nullptr,
                                                           nullptr,
#endif
                                                           nullptr,
                                                           &auth_checker};
  std::filesystem::path streams_data_directory_{data_directory_ / "separate-dir-for-test"};
  std::optional<StreamsTest> proxyStreams_;

  void TearDown() override {
    db_->StopAllBackgroundTasks();
    std::filesystem::remove_all(data_directory_);
  }

  void ResetStreamsObject() {
    proxyStreams_.emplace();
    proxyStreams_->streams_.emplace(streams_data_directory_);
  }

  void CheckStreamStatus(const StreamCheckData &check_data) {
    SCOPED_TRACE(fmt::format("Checking status of '{}'", check_data.name));
    const auto &stream_statuses = proxyStreams_->streams_->GetStreamInfo();
    auto it = std::find_if(stream_statuses.begin(), stream_statuses.end(), [&check_data](const auto &stream_status) {
      return stream_status.name == check_data.name;
    });
    ASSERT_NE(it, stream_statuses.end());
    const auto &status = *it;
    EXPECT_EQ(check_data.info.common_info.batch_interval, status.info.batch_interval);
    EXPECT_EQ(check_data.info.common_info.batch_size, status.info.batch_size);
    EXPECT_EQ(check_data.info.common_info.transformation_name, status.info.transformation_name);
    EXPECT_EQ(check_data.is_running, status.is_running);
  }

  void CheckConfigAndCredentials(const StreamCheckData &check_data) {
    const auto locked_streams = proxyStreams_->ReadLock();
    const auto &stream = locked_streams->at(check_data.name);
    const auto *stream_data = std::get_if<StreamsTest::KafkaStream>(&stream);
    ASSERT_NE(stream_data, nullptr);
    const auto stream_info =
        stream_data->stream_source->ReadLock()->Info(check_data.info.common_info.transformation_name);
    EXPECT_TRUE(
        std::equal(check_data.info.configs.begin(), check_data.info.configs.end(), stream_info.configs.begin()));
  }

  void StartStream(StreamCheckData &check_data) {
    proxyStreams_->streams_->Start(check_data.name);
    check_data.is_running = true;
  }

  void StopStream(StreamCheckData &check_data) {
    proxyStreams_->streams_->Stop(check_data.name);
    check_data.is_running = false;
  }

  StreamInfo CreateDefaultStreamInfo() {
    return StreamInfo{.common_info{
                          .batch_interval = memgraph::query::stream::kDefaultBatchInterval,
                          .batch_size = memgraph::query::stream::kDefaultBatchSize,
                          .transformation_name = "not used in the tests",
                      },
                      .topics = {kTopicName},
                      .consumer_group = "ConsumerGroup " + GetDefaultStreamName(),
                      .bootstrap_servers = mock_cluster_.Bootstraps()};
  }

  StreamCheckData CreateDefaultStreamCheckData() {
    return {GetDefaultStreamName(), CreateDefaultStreamInfo(), false, std::make_shared<FakeUser>()};
  }

  void Clear() {
    if (!std::filesystem::exists(data_directory_)) return;
    std::filesystem::remove_all(data_directory_);
  }
};

TEST_F(StreamsTestFixture, SimpleStreamManagement) {
  auto check_data = CreateDefaultStreamCheckData();
  proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
      check_data.name, check_data.info, check_data.owner, db_, &interpreter_context_);
  EXPECT_NO_FATAL_FAILURE(CheckStreamStatus(check_data));

  EXPECT_NO_THROW(proxyStreams_->streams_->Start(check_data.name));
  check_data.is_running = true;
  EXPECT_NO_FATAL_FAILURE(CheckStreamStatus(check_data));

  EXPECT_NO_THROW(proxyStreams_->streams_->StopAll());
  check_data.is_running = false;
  EXPECT_NO_FATAL_FAILURE(CheckStreamStatus(check_data));

  EXPECT_NO_THROW(proxyStreams_->streams_->StartAll());
  check_data.is_running = true;
  EXPECT_NO_FATAL_FAILURE(CheckStreamStatus(check_data));

  EXPECT_NO_THROW(proxyStreams_->streams_->Stop(check_data.name));
  check_data.is_running = false;
  EXPECT_NO_FATAL_FAILURE(CheckStreamStatus(check_data));

  EXPECT_NO_THROW(proxyStreams_->streams_->Drop(check_data.name));
  EXPECT_TRUE(proxyStreams_->streams_->GetStreamInfo().empty());
}

TEST_F(StreamsTestFixture, CreateAlreadyExisting) {
  auto stream_info = CreateDefaultStreamInfo();
  auto stream_name = GetDefaultStreamName();
  proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
      stream_name, stream_info, std::make_shared<FakeUser>(), db_, &interpreter_context_);

  try {
    proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
        stream_name, stream_info, std::make_shared<FakeUser>(), db_, &interpreter_context_);
    FAIL() << "Creating already existing stream should throw\n";
  } catch (memgraph::query::stream::StreamsException &exception) {
    EXPECT_EQ(exception.what(), fmt::format("Stream already exists with name '{}'", stream_name));
  }
}

TEST_F(StreamsTestFixture, DropNotExistingStream) {
  const auto stream_info = CreateDefaultStreamInfo();
  const auto stream_name = GetDefaultStreamName();
  const std::string not_existing_stream_name{"ThisDoesn'tExists"};
  proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
      stream_name, stream_info, std::make_shared<FakeUser>(), db_, &interpreter_context_);

  try {
    proxyStreams_->streams_->Drop(not_existing_stream_name);
    FAIL() << "Dropping not existing stream should throw\n";
  } catch (memgraph::query::stream::StreamsException &exception) {
    EXPECT_EQ(exception.what(), fmt::format("Couldn't find stream '{}'", not_existing_stream_name));
  }
}

TEST_F(StreamsTestFixture, RestoreStreams) {
  std::array stream_check_datas{
      CreateDefaultStreamCheckData(),
      CreateDefaultStreamCheckData(),
      CreateDefaultStreamCheckData(),
      CreateDefaultStreamCheckData(),
  };

  // make the stream infos unique
  for (auto i = 0; i < stream_check_datas.size(); ++i) {
    auto &stream_check_data = stream_check_datas[i];
    auto &stream_info = stream_check_data.info;
    auto iteration_postfix = std::to_string(i);

    stream_check_data.name += iteration_postfix;
    stream_info.topics[0] += iteration_postfix;
    stream_info.consumer_group += iteration_postfix;
    stream_info.common_info.transformation_name += iteration_postfix;
    if (i > 0) {
      stream_info.common_info.batch_interval = std::chrono::milliseconds((i + 1) * 10);
      stream_info.common_info.batch_size = 1000 + i;
      stream_check_data.owner = std::make_shared<FakeUser>();

      // These are just random numbers to make the CONFIGS and CREDENTIALS map vary between consumers:
      // - 0 means no config, no credential
      // - 1 means only config
      // - 2 means only credential
      // - 3 means both configuration and credential is set
      if (i == 1 || i == 3) {
        stream_info.configs.emplace(std::string{"sasl.username"}, std::string{"username"} + iteration_postfix);
      }
      if (i == 2 || i == 3) {
        stream_info.credentials.emplace(std::string{"sasl.password"}, std::string{"password"} + iteration_postfix);
      }
    }

    mock_cluster_.CreateTopic(stream_info.topics[0]);
  }

  stream_check_datas[3].owner = std::make_shared<FakeUser>();

  const auto check_restore_logic = [&stream_check_datas, this]() {
    // Reset the Streams object to trigger reloading
    ResetStreamsObject();
    EXPECT_TRUE(proxyStreams_->streams_->GetStreamInfo().empty());
    proxyStreams_->streams_->RestoreStreams(db_, &interpreter_context_);
    EXPECT_EQ(stream_check_datas.size(), proxyStreams_->streams_->GetStreamInfo().size());
    for (const auto &check_data : stream_check_datas) {
      ASSERT_NO_FATAL_FAILURE(CheckStreamStatus(check_data));
      ASSERT_NO_FATAL_FAILURE(CheckConfigAndCredentials(check_data));
    }
  };

  proxyStreams_->streams_->RestoreStreams(db_, &interpreter_context_);
  EXPECT_TRUE(proxyStreams_->streams_->GetStreamInfo().empty());

  for (auto &check_data : stream_check_datas) {
    proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
        check_data.name, check_data.info, check_data.owner, db_, &interpreter_context_);
  }
  {
    SCOPED_TRACE("After streams are created");
    check_restore_logic();
  }

  for (auto &check_data : stream_check_datas) {
    StartStream(check_data);
  }
  {
    SCOPED_TRACE("After starting streams");
    check_restore_logic();
  }

  // Stop two of the streams
  StopStream(stream_check_datas[1]);
  StopStream(stream_check_datas[3]);
  {
    SCOPED_TRACE("After stopping two streams");
    check_restore_logic();
  }

  // Stop the rest of the streams
  StopStream(stream_check_datas[0]);
  StopStream(stream_check_datas[2]);
  check_restore_logic();
  {
    SCOPED_TRACE("After stopping all streams");
    check_restore_logic();
  }
}

TEST_F(StreamsTestFixture, CheckWithTimeout) {
  const auto stream_info = CreateDefaultStreamInfo();
  const auto stream_name = GetDefaultStreamName();
  proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
      stream_name, stream_info, std::make_shared<FakeUser>(), db_, &interpreter_context_);

  std::chrono::milliseconds timeout{3000};

  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(proxyStreams_->streams_->Check(stream_name, db_, timeout, std::nullopt),
               memgraph::integrations::kafka::ConsumerCheckFailedException);
  const auto end = std::chrono::steady_clock::now();

  const auto elapsed = (end - start);
  EXPECT_LE(timeout, elapsed);
  EXPECT_LE(elapsed, timeout + kTimeoutOvershoot);
}

TEST_F(StreamsTestFixture, CheckInvalidConfig) {
  auto stream_info = CreateDefaultStreamInfo();
  const auto stream_name = GetDefaultStreamName();
  static constexpr auto kConfigName = "session.timeout.ms";
  static constexpr auto kInvalidConfigValue = "myprecious";
  stream_info.configs.emplace(kConfigName, kInvalidConfigValue);
  const auto checker = [](const std::string_view message) {
    EXPECT_TRUE(message.find(kConfigName) != std::string::npos) << message;
    EXPECT_TRUE(message.find(kInvalidConfigValue) != std::string::npos) << message;
  };
  EXPECT_THROW_WITH_MSG(proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
                            stream_name, stream_info, std::make_shared<FakeUser>(), db_, &interpreter_context_),
                        memgraph::integrations::kafka::SettingCustomConfigFailed,
                        checker);
}

TEST_F(StreamsTestFixture, CheckInvalidCredentials) {
  auto stream_info = CreateDefaultStreamInfo();
  const auto stream_name = GetDefaultStreamName();
  static constexpr auto kCredentialName = "session.timeout.ms";
  static constexpr auto kInvalidCredentialValue = "myprecious";
  stream_info.credentials.emplace(kCredentialName, kInvalidCredentialValue);
  const auto checker = [](const std::string_view message) {
    EXPECT_TRUE(message.find(kCredentialName) != std::string::npos) << message;
    EXPECT_TRUE(message.find(memgraph::integrations::kReducted) != std::string::npos) << message;
    EXPECT_TRUE(message.find(kInvalidCredentialValue) == std::string::npos) << message;
  };
  EXPECT_THROW_WITH_MSG(proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
                            stream_name, stream_info, std::make_shared<FakeUser>(), db_, &interpreter_context_),
                        memgraph::integrations::kafka::SettingCustomConfigFailed,
                        checker);
}

TEST_F(StreamsTestFixture, CheckDisallowedConfig) {
  const auto stream_name = GetDefaultStreamName();
  static constexpr auto kDisallowedConfigName = "sasl.kerberos.kinit.cmd";
  static constexpr auto kConfigValue = "myprecious";
  const auto checker = [](const std::string_view message) {
    EXPECT_TRUE(message.find(kDisallowedConfigName) != std::string::npos) << message;
    EXPECT_TRUE(message.find(kConfigValue) == std::string::npos) << message;
  };

  auto stream_info = CreateDefaultStreamInfo();
  stream_info.configs.emplace(kDisallowedConfigName, kConfigValue);
  EXPECT_THROW_WITH_MSG(proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
                            stream_name, stream_info, std::make_shared<FakeUser>(), db_, &interpreter_context_),
                        memgraph::integrations::kafka::CustomConfigNotAllowed,
                        checker);

  stream_info = CreateDefaultStreamInfo();
  stream_info.credentials.emplace(kDisallowedConfigName, kConfigValue);
  EXPECT_THROW_WITH_MSG(proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
                            stream_name, stream_info, std::make_shared<FakeUser>(), db_, &interpreter_context_),
                        memgraph::integrations::kafka::CustomConfigNotAllowed,
                        checker);

  EXPECT_TRUE(proxyStreams_->streams_->GetStreamInfo().empty());
}

TEST_F(StreamsTestFixture, RestoreStreamWithDisallowedConfig) {
  static constexpr auto kConfigName = "ssl.ca.location";
  auto check_data = CreateDefaultStreamCheckData();
  check_data.info.configs.emplace(kConfigName, "/path/to/ca.pem");

  const auto restore = [this] {
    ResetStreamsObject();
    proxyStreams_->streams_->RestoreStreams(db_, &interpreter_context_);
  };

  {
    gflags::FlagSaver flag_saver;
    FLAGS_kafka_additional_allowed_configs = kConfigName;
    proxyStreams_->streams_->template Create<memgraph::query::stream::KafkaStream>(
        check_data.name, check_data.info, check_data.owner, db_, &interpreter_context_);
  }

  EXPECT_NO_THROW(restore());
  EXPECT_TRUE(proxyStreams_->streams_->GetStreamInfo().empty());

  gflags::FlagSaver flag_saver;
  FLAGS_kafka_additional_allowed_configs = kConfigName;
  restore();
  EXPECT_NO_FATAL_FAILURE(CheckStreamStatus(check_data));
}

#if USE_JEMALLOC
// A database registers the stream procedures through the C procedure API whenever it is created or
// resumed. Those entry points report a refused allocation as an error return, and the registration
// has no way to act on one, so an instance whose allocations are being refused must still construct
// its Streams object rather than terminate.
//
// The refusal is provoked through a per-thread limit because that is charged for every allocation,
// where the instance-wide limit is charged for every extent the allocator takes from the operating
// system. Both decide whether to refuse in the same place, so either reaches the registration.
TEST(StreamsProcedureRegistration, ConstructsWhileAllocationsAreRefused) {
  // Earlier tests in this binary leave storage threads running, and a fork()-based death test hands
  // the child threads it cannot use, so the child re-executes the binary instead.
  GTEST_FLAG_SET(death_test_style, "threadsafe");

  // Named after the test rather than the process, so the re-executed child resolves the same path
  // as the parent that cleans it up.
  const auto directory = std::filesystem::temp_directory_path() / "query-streams-refused-allocations";
  std::filesystem::remove_all(directory);
  const memgraph::utils::OnScopeExit cleanup{[&directory] { std::filesystem::remove_all(directory); }};

  // The limit is set only in the death test's child, so nothing the rest of the suite allocates is
  // refused.
  EXPECT_EXIT(
      {
        memgraph::utils::QueryMemoryTracker query_tracker;
        query_tracker.SetQueryLimit(1);
        memgraph::memory::StartTrackingCurrentThread(&query_tracker);
        {
          Streams streams{directory};
        }
        memgraph::memory::StopTrackingCurrentThread();
        std::exit(0);
      },
      ::testing::ExitedWithCode(0),
      "");
}
#endif
