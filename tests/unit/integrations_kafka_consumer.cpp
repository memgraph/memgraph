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

#include <array>
#include <atomic>
#include <chrono>
#include <latch>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <fmt/format.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "integrations/kafka/consumer.hpp"
#include "integrations/kafka/exceptions.hpp"
#include "kafka_mock.hpp"
#include "utils/string.hpp"

using namespace memgraph::integrations::kafka;

DECLARE_string(kafka_additional_allowed_configs);

namespace {
const auto kDummyConsumerFunction = [](const auto & /*messages*/) {};
inline constexpr std::optional<std::chrono::milliseconds> kDontCareTimeout = std::nullopt;

int SpanToInt(std::span<const char> span) {
  int result{0};
  if (span.size() != sizeof(int)) {
    std::runtime_error("Invalid span size");
  }
  std::memcpy(&result, span.data(), sizeof(int));
  return result;
}

inline constexpr std::chrono::milliseconds kDefaultBatchInterval{100};
inline constexpr int64_t kDefaultBatchSize{1000};

inline constexpr double kTimingTolerance = 1.2;  // tolerance for all timings to prevent flakes

// How far past its timeout Check or StartWithLimit may be seen to return. The deadline is checked
// between batches, so the overshoot is one batch interval plus however long a loaded machine leaves
// the process unscheduled, which no multiple of the timeout covers. Kept well under
// kDefaultCheckTimeout so a call that ignored the timeout it was given still fails.
inline constexpr auto kTimeoutOvershoot = std::chrono::seconds{10};

// How long a test will wait for messages it has already sent. Generous, because it exists to turn a
// consumer that never delivers into a failure with the counts in hand rather than a hung job; a
// working consumer reaches the condition long before this and stops waiting.
inline constexpr auto kConsumerReadyTimeout = std::chrono::seconds{60};

// Deliveries land on the consumer's own thread, so every wait here is a poll. The interval only
// sets how promptly the condition is noticed once it holds.
inline constexpr auto kPollInterval = std::chrono::milliseconds{50};

// The warm-up retry sends a message on every attempt, so its pacing decides how much traffic a slow
// leader election puts on the topic that the rest of the test then has to consume. It is spaced out
// where an ordinary wait, which only reads a counter, is not.
inline constexpr auto kWarmUpSeedInterval = std::chrono::milliseconds{500};

std::chrono::steady_clock::time_point Now() { return std::chrono::steady_clock::now(); }

// Polls until the condition holds or the deadline passes. The condition is checked before the
// clock, so a caller that arrives after the deadline still reports a condition that has already
// come true rather than one it never looked at.
template <typename Condition>
bool WaitForConditionUntil(Condition condition, std::chrono::steady_clock::time_point deadline,
                           std::chrono::milliseconds poll_interval) {
  while (true) {
    if (condition()) return true;
    if (Now() >= deadline) return false;
    std::this_thread::sleep_for(poll_interval);
  }
}

// Waits for a named condition, and fails the test naming it if it never holds. Naming the condition
// is what makes the failure readable: a timed-out poll otherwise reports only that some loop ran
// out of time.
template <typename Condition>
bool ExpectEventually(std::string_view what, Condition condition, std::chrono::seconds timeout = kConsumerReadyTimeout,
                      std::chrono::milliseconds poll_interval = kPollInterval) {
  if (WaitForConditionUntil(std::move(condition), Now() + timeout, poll_interval)) return true;
  ADD_FAILURE() << "Timed out after " << timeout.count() << "s waiting for " << what;
  return false;
}

// Waiting for a counter to reach a target is the shape almost every wait in this file takes, and
// how far it got is worth more than the bare fact that it stopped short, so the failure carries it.
bool ExpectCountReaches(std::string_view what, const std::atomic<int> &counter, int target,
                        std::chrono::seconds timeout = kConsumerReadyTimeout) {
  const auto reached = [&] { return counter.load(std::memory_order_acquire) >= target; };
  if (WaitForConditionUntil(reached, Now() + timeout, kPollInterval)) return true;
  ADD_FAILURE() << "Timed out after " << timeout.count() << "s waiting for " << what << ": reached "
                << counter.load(std::memory_order_acquire) << " of " << target;
  return false;
}
}  // namespace

struct ConsumerTest : public ::testing::Test {
  ConsumerTest() = default;

  ConsumerInfo CreateDefaultConsumerInfo() const {
    const auto test_name = std::string{::testing::UnitTest::GetInstance()->current_test_info()->name()};
    return ConsumerInfo{
        .consumer_name = "Consumer" + test_name,
        .topics = {kTopicName},
        .consumer_group = "ConsumerGroup " + test_name,
        .bootstrap_servers = cluster.Bootstraps(),
        .batch_interval = kDefaultBatchInterval,
        .batch_size = kDefaultBatchSize,
        .public_configs = {},
        .private_configs = {},
    };
  };

  std::unique_ptr<Consumer> CreateConsumer(ConsumerInfo &&info, ConsumerFunction consumer_function) {
    EXPECT_EQ(1, info.topics.size());
    EXPECT_EQ(info.topics.at(0), kTopicName);
    auto last_received_message = std::make_shared<std::atomic<int>>(0);
    const auto consumer_function_wrapper = [weak_last_received_message = std::weak_ptr{last_received_message},
                                            consumer_function =
                                                std::move(consumer_function)](const std::vector<Message> &messages) {
      auto last_received_message = weak_last_received_message.lock();

      EXPECT_FALSE(messages.empty());
      for (const auto &message : messages) {
        EXPECT_EQ(message.TopicName(), kTopicName);
      }
      if (last_received_message != nullptr) {
        *last_received_message = SpanToInt(messages.back().Payload());
      } else {
        consumer_function(messages);
      }
    };

    auto consumer = std::make_unique<Consumer>(std::move(info), std::move(consumer_function_wrapper));
    int sent_messages{1};
    SeedTopicWithInt(kTopicName, sent_messages);

    consumer->Start();
    if (!consumer->IsRunning()) {
      return nullptr;
    }

    // For the first few seconds the consumer receives nothing, because its group has no leader yet,
    // and librdkafka offers no way to shorten that election. Sending again on every attempt is what
    // makes this a retry rather than a wait: there is nothing in flight to wait for, because a
    // consumer without a group leader never received what was sent before it.
    if (!ExpectEventually(
            "the warming-up consumer to receive a first message",
            [&] {
              if (last_received_message->load() != 0) return true;
              SeedTopicWithInt(kTopicName, ++sent_messages);
              return false;
            },
            kConsumerReadyTimeout,
            kWarmUpSeedInterval)) {
      return nullptr;
    }

    // Each message carries its own sequence number, so the last one received tells us how far the
    // consumer has got without counting anything.
    if (!ExpectCountReaches("the warming-up consumer to catch up with the messages sent to it",
                            *last_received_message,
                            sent_messages)) {
      return nullptr;
    }

    consumer->Stop();
    std::this_thread::sleep_for(std::chrono::seconds(4));
    return consumer;
  }

  // Starts a consumer in the same group as the rest of the test and waits for it to receive
  // expected_count messages. Returns the value carried by the first message it received, or -1 if
  // it received none, which is what a consumer reading from the end of the topic sees.
  int FirstValueReceivedByAConsumerJoiningTheGroup(std::string_view what, int expected_count) {
    std::atomic<int> first_received{-1};
    std::atomic<int> received_count{0};
    const auto record = [&](const std::vector<Message> &messages) {
      for (const auto &message : messages) {
        auto unset = -1;
        first_received.compare_exchange_strong(unset, SpanToInt(message.Payload()));
        received_count.fetch_add(1, std::memory_order_release);
      }
    };

    Consumer consumer{CreateDefaultConsumerInfo(), record};
    consumer.Start();
    ExpectCountReaches(what, received_count, expected_count);
    consumer.Stop();
    return first_received.load();
  }

  void SeedTopicWithInt(const std::string &topic_name, int value) {
    std::array<char, sizeof(int)> int_as_char{};
    std::memcpy(int_as_char.data(), &value, int_as_char.size());
    cluster.SeedTopic(topic_name, int_as_char);
  }

  static const std::string kTopicName;
  KafkaClusterMock cluster{{kTopicName}};
};

const std::string ConsumerTest::kTopicName{"FirstTopic"};

TEST_F(ConsumerTest, BatchInterval) {
  // There might be ~300ms delay in message delivery with librdkafka mock, thus the batch interval cannot be too small.
  static constexpr auto kBatchInterval = std::chrono::milliseconds{500};
  static constexpr std::string_view kMessage = "BatchIntervalTestMessage";
  auto info = CreateDefaultConsumerInfo();
  std::vector<std::pair<size_t, std::chrono::steady_clock::time_point>> received_timestamps{};
  info.batch_interval = kBatchInterval;
  auto expected_messages_received = true;
  static constexpr auto kMessageCount = 7;
  std::latch sent_messages{kMessageCount};
  auto consumer_function = [&](const std::vector<Message> &messages) mutable {
    received_timestamps.emplace_back(messages.size(), std::chrono::steady_clock::now());
    for (const auto &message : messages) {
      expected_messages_received &= (kMessage == std::string_view(message.Payload().data(), message.Payload().size()));
    }
    sent_messages.count_down(messages.size());
  };

  auto consumer = CreateConsumer(std::move(info), std::move(consumer_function));
  ASSERT_NE(nullptr, consumer);
  consumer->Start();
  ASSERT_TRUE(consumer->IsRunning());

  for (auto sent_messages = 0; sent_messages < kMessageCount; ++sent_messages) {
    cluster.SeedTopic(kTopicName, kMessage);
    // Spacing the messages out is what puts each one in a batch of its own, which is the point of
    // this test rather than a wait for something to happen.
    std::this_thread::sleep_for(kBatchInterval);
  }
  // try_wait is allowed to report false even once the count has reached zero, so a single reading of
  // it cannot be trusted; polling it until the deadline turns that into an answer.
  ExpectEventually("every message to be delivered", [&] { return sent_messages.try_wait(); });

  consumer->Stop();
  EXPECT_TRUE(expected_messages_received) << "Some unexpected message has been received";

  auto check_received_timestamp = [&received_timestamps](size_t index) {
    SCOPED_TRACE("Checking index " + std::to_string(index));
    const auto [message_count, timestamp] = received_timestamps[index];
    const auto [_, previous_timestamp] = received_timestamps[index - 1];
    EXPECT_LE(1, message_count);

    auto actual_diff = std::chrono::duration_cast<std::chrono::milliseconds>(timestamp - previous_timestamp);
    // Since the default batch size is large, we expect that the batch interval is always hit.
    EXPECT_LE(kBatchInterval / kTimingTolerance, actual_diff);
  };

  ASSERT_FALSE(received_timestamps.empty());
  // Check that not all messages are received in one batch
  EXPECT_LE(2, received_timestamps.size());

  auto msgsCnt = received_timestamps[0].first;
  for (auto i = 1; i < received_timestamps.size(); ++i) {
    msgsCnt += received_timestamps[i].first;
    check_received_timestamp(i);
  }
  EXPECT_EQ(kMessageCount, msgsCnt);
}

TEST_F(ConsumerTest, StartStop) {
  Consumer consumer{CreateDefaultConsumerInfo(), kDummyConsumerFunction};

  auto stop = [&consumer](const bool use_conditional) {
    if (use_conditional) {
      consumer.StopIfRunning();
    } else {
      consumer.Stop();
    }
  };

  auto check_config = [&stop, &consumer](const bool use_conditional_stop) mutable {
    SCOPED_TRACE(fmt::format("Start and conditionally stop {}", use_conditional_stop));
    EXPECT_FALSE(consumer.IsRunning());
    EXPECT_THROW(consumer.Stop(), ConsumerStoppedException);
    consumer.StopIfRunning();
    EXPECT_FALSE(consumer.IsRunning());

    consumer.Start();
    EXPECT_TRUE(consumer.IsRunning());
    EXPECT_THROW(consumer.Start(), ConsumerRunningException);

    EXPECT_TRUE(consumer.IsRunning());

    stop(use_conditional_stop);
    EXPECT_FALSE(consumer.IsRunning());
  };

  static constexpr auto kSimpleStop = false;
  static constexpr auto kConditionalStop = true;

  check_config(kSimpleStop);
  check_config(kConditionalStop);
}

TEST_F(ConsumerTest, BatchSize) {
  // A batch ends on whichever comes first: batch_size messages, or batch_interval elapsing. The
  // interval is a budget for assembling the whole batch, not an idle timeout - it is charged for
  // the time every message takes to arrive, not only for gaps - so a batch of batch_size messages
  // only ever comes out full if the interval outlasts the delivery of all of them. This is the
  // mirror of BatchInterval, which leaves the batch size at its large default so that only the
  // interval can end a batch; here the interval is generous enough that only the size can. The mock
  // delivers with a delay of a few hundred milliseconds per message, so an interval anywhere near
  // the time batch_size of them take ends batches early and the sizes stop being predictable.
  // The interval is also the timeout the polling thread blocks in, and Stop() joins that thread, so
  // it is this test's shutdown cost as well. Keep it comfortably above the delivery time of a full
  // batch without paying for more than that.
  static constexpr auto kBatchInterval = std::chrono::seconds{5};
  static constexpr auto kBatchSize = 3;
  static constexpr auto kFullBatchCount = 3;
  // One message beyond a whole number of batches, so the last batch is short and is flushed by the
  // interval rather than by the size. Both halves of the rule stay covered.
  static constexpr auto kMessageCount = kFullBatchCount * kBatchSize + 1;
  static constexpr std::string_view kMessage = "BatchSizeTestMessage";

  auto info = CreateDefaultConsumerInfo();
  info.batch_interval = kBatchInterval;
  info.batch_size = kBatchSize;

  std::vector<size_t> batch_sizes{};
  auto expected_messages_received = true;
  std::atomic<int> received_count{0};
  auto consumer_function = [&](const std::vector<Message> &messages) mutable {
    batch_sizes.push_back(messages.size());
    for (const auto &message : messages) {
      expected_messages_received &= (kMessage == std::string_view(message.Payload().data(), message.Payload().size()));
    }
    received_count.fetch_add(static_cast<int>(messages.size()), std::memory_order_release);
  };

  auto consumer = CreateConsumer(std::move(info), std::move(consumer_function));
  ASSERT_NE(nullptr, consumer);
  consumer->Start();
  ASSERT_TRUE(consumer->IsRunning());

  for (auto sent_messages = 0; sent_messages < kMessageCount; ++sent_messages) {
    cluster.SeedTopic(kTopicName, kMessage);
  }

  ExpectCountReaches("every message to be delivered", received_count, kMessageCount);
  // Stop() joins the polling thread, which publishes batch_sizes to this one.
  consumer->Stop();

  EXPECT_TRUE(expected_messages_received) << "Some unexpected message has been received";
  ASSERT_EQ(kMessageCount, received_count.load(std::memory_order_acquire));
  ASSERT_EQ(kFullBatchCount + 1, batch_sizes.size());
  for (auto i = 0; i < kFullBatchCount; ++i) {
    EXPECT_EQ(kBatchSize, batch_sizes[i]) << "Batch " << i << " should have been ended by its size";
  }
  EXPECT_EQ(1, batch_sizes.back()) << "The trailing batch should have been ended by the interval";
}

TEST_F(ConsumerTest, InvalidBootstrapServers) {
  auto info = CreateDefaultConsumerInfo();
  info.bootstrap_servers = "non.existing.host:9092";

  EXPECT_THROW(Consumer(std::move(info), kDummyConsumerFunction), ConsumerFailedToInitializeException);
}

TEST_F(ConsumerTest, InvalidTopic) {
  auto info = CreateDefaultConsumerInfo();
  info.topics = {"Nonexistingtopic"};
  EXPECT_THROW(Consumer(std::move(info), kDummyConsumerFunction), TopicNotFoundException);
}

TEST_F(ConsumerTest, InvalidBatchInterval) {
  auto info = CreateDefaultConsumerInfo();

  info.batch_interval = std::chrono::milliseconds{0};
  EXPECT_THROW(Consumer(info, kDummyConsumerFunction), ConsumerFailedToInitializeException);

  info.batch_interval = std::chrono::milliseconds{-1};
  EXPECT_THROW(Consumer(info, kDummyConsumerFunction), ConsumerFailedToInitializeException);

  info.batch_interval = std::chrono::milliseconds{1};
  EXPECT_NO_THROW(Consumer(info, kDummyConsumerFunction));
}

TEST_F(ConsumerTest, InvalidBatchSize) {
  auto info = CreateDefaultConsumerInfo();

  info.batch_size = 0;
  EXPECT_THROW(Consumer(info, kDummyConsumerFunction), ConsumerFailedToInitializeException);

  info.batch_size = -1;
  EXPECT_THROW(Consumer(info, kDummyConsumerFunction), ConsumerFailedToInitializeException);

  info.batch_size = 1;
  EXPECT_NO_THROW(Consumer(info, kDummyConsumerFunction));
}

TEST_F(ConsumerTest, ForbiddenCustomConfigs) {
  static constexpr std::array kForbiddenConfigs{
      "bootstrap.servers",
      "enable.auto.commit",
      "enable.partition.eof",
      "group.id",
      "internal.termination.signal",
      "metadata.broker.list",
      "offset.store.path",
      "plugin.library.paths",
      "sasl.jaas.config",
      "sasl.kerberos.keytab",
      "sasl.kerberos.kinit.cmd",
      "sasl.kerberos.min.time.before.relogin",
      "sasl.kerberos.principal",
      "ssl.engine.id",
      "ssl.engine.location",
      "ssl.providers",
  };
  gflags::FlagSaver flag_saver;

  for (const auto *config : kForbiddenConfigs) {
    SCOPED_TRACE(config);
    EXPECT_TRUE(gflags::SetCommandLineOption("kafka_additional_allowed_configs", config).empty());
    // Assigning skips the validator, which leaves the consumer as the only thing refusing the config.
    FLAGS_kafka_additional_allowed_configs = config;

    auto info = CreateDefaultConsumerInfo();
    info.public_configs.emplace(config, "value");
    EXPECT_THROW(Consumer(info, kDummyConsumerFunction), CustomConfigNotAllowed);

    info = CreateDefaultConsumerInfo();
    info.private_configs.emplace(config, "value");
    EXPECT_THROW(Consumer(info, kDummyConsumerFunction), CustomConfigNotAllowed);
  }
}

TEST_F(ConsumerTest, CustomConfigsOutsideOfAllowList) {
  gflags::FlagSaver flag_saver;
  auto info = CreateDefaultConsumerInfo();
  // Neither file is opened, because the consumer doesn't use TLS.
  info.public_configs.emplace("ssl.ca.location", "/path/to/ca.pem");
  info.private_configs.emplace("ssl.key.location", "/path/to/key.pem");

  EXPECT_THROW(Consumer(info, kDummyConsumerFunction), CustomConfigNotAllowed);

  FLAGS_kafka_additional_allowed_configs = "ssl.ca.location";
  EXPECT_THROW(Consumer(info, kDummyConsumerFunction), CustomConfigNotAllowed);

  FLAGS_kafka_additional_allowed_configs = "ssl.ca.location, ssl.key.location";
  EXPECT_NO_THROW(Consumer(info, kDummyConsumerFunction));
}

// A stream already names the broker it connects to, so how carefully that connection is verified is its own
// business and takes no operator involvement.
TEST_F(ConsumerTest, TlsVerificationConfigsNeedNoOperator) {
  auto info = CreateDefaultConsumerInfo();
  info.public_configs.emplace("enable.ssl.certificate.verification", "false");
  info.public_configs.emplace("ssl.endpoint.identification.algorithm", "none");

  EXPECT_NO_THROW(Consumer(info, kDummyConsumerFunction));
}

TEST_F(ConsumerTest, AllowedCustomConfigs) {
  auto info = CreateDefaultConsumerInfo();
  info.public_configs = {
      {"auto.offset.reset", "earliest"}, {"sasl.username", "username"}, {"session.timeout.ms", "10000"}};
  info.private_configs = {{"sasl.password", "password"}};
  EXPECT_NO_THROW(Consumer(info, kDummyConsumerFunction));

  info.public_configs["session.timeout.ms"] = "not a number";
  EXPECT_THROW(Consumer(info, kDummyConsumerFunction), SettingCustomConfigFailed);
}

TEST_F(ConsumerTest, DISABLED_StartsFromPreviousOffset) {
  static constexpr auto kBatchSize = 1;
  auto info = CreateDefaultConsumerInfo();
  info.batch_size = kBatchSize;
  std::atomic<int> received_message_count{0};
  const std::string kMessagePrefix{"Message"};
  auto expected_messages_received = true;
  auto consumer_function = [&](const std::vector<Message> &messages) mutable {
    auto message_count = received_message_count.load();
    EXPECT_EQ(messages.size(), 1);
    for (const auto &message : messages) {
      std::string message_payload = kMessagePrefix + std::to_string(message_count++);
      expected_messages_received &=
          (message_payload == std::string_view(message.Payload().data(), message.Payload().size()));
    }
    received_message_count = message_count;
  };

  {
    // This test depends on CreateConsumer starts and stops the consumer, so the offset is stored
    auto consumer = CreateConsumer(ConsumerInfo{info}, consumer_function);
    ASSERT_FALSE(consumer->IsRunning());
  }

  auto send_and_consume_messages = [&](int batch_count) {
    SCOPED_TRACE(fmt::format("Already received messages: {}", received_message_count.load()));

    for (auto sent_messages = 0; sent_messages < batch_count; ++sent_messages) {
      cluster.SeedTopic(kTopicName,
                        std::string_view{kMessagePrefix + std::to_string(received_message_count + sent_messages)});
    }
    auto expected_total_messages = received_message_count + batch_count;
    auto consumer = std::make_unique<Consumer>(ConsumerInfo{info}, consumer_function);
    ASSERT_FALSE(consumer->IsRunning());
    consumer->Start();
    ASSERT_TRUE(consumer->IsRunning());

    ExpectCountReaches("the messages just sent to be delivered", received_message_count, expected_total_messages);
    // it is stopped because of limited batches
    EXPECT_EQ(expected_total_messages, received_message_count);
    EXPECT_NO_THROW(consumer->Stop());
    ASSERT_FALSE(consumer->IsRunning());
    EXPECT_TRUE(expected_messages_received) << "Some unexpected message has been received";
  };

  ASSERT_NO_FATAL_FAILURE(send_and_consume_messages(2));
  ASSERT_NO_FATAL_FAILURE(send_and_consume_messages(2));
}

// Setting an offset asks the group to remember a position, so a consumer joining that group later
// resumes from it. Reading it back through a second consumer is what makes this a test of the
// group's committed offset rather than of one consumer's in-memory assignment, and a consumer that
// is never started is the case where nothing else would commit it.
TEST_F(ConsumerTest, SetOffsetOnStoppedConsumerIsCommittedForTheGroup) {
  static constexpr auto kSeededMessages = 20;
  static constexpr auto kOffsetToSet = 10;

  for (auto value = 0; value < kSeededMessages; ++value) {
    SeedTopicWithInt(kTopicName, value);
  }

  {
    Consumer offset_setter{CreateDefaultConsumerInfo(), kDummyConsumerFunction};
    const auto set = offset_setter.SetConsumerOffsets(kOffsetToSet);
    ASSERT_TRUE(set.has_value()) << set.error();
  }

  // Without the position committed, a consumer joining the group reads from the end of the topic
  // instead, which is no message at all.
  EXPECT_EQ(kOffsetToSet,
            FirstValueReceivedByAConsumerJoiningTheGroup(
                "a later consumer in the group to receive the messages from the offset that was set",
                kSeededMessages - kOffsetToSet));
}

// Asking for the beginning of a topic names a position just as a number does, so the group has to
// remember it the same way. It is committed as the position it resolves to, because a group stores
// positions and has no way to record the instruction itself.
TEST_F(ConsumerTest, SetOffsetToBeginningIsCommittedForTheGroup) {
  static constexpr auto kSeededMessages = 20;
  static constexpr auto kBeginning = -1;

  for (auto value = 0; value < kSeededMessages; ++value) {
    SeedTopicWithInt(kTopicName, value);
  }

  {
    Consumer offset_setter{CreateDefaultConsumerInfo(), kDummyConsumerFunction};
    const auto set = offset_setter.SetConsumerOffsets(kBeginning);
    ASSERT_TRUE(set.has_value()) << set.error();
  }

  EXPECT_EQ(
      0,
      FirstValueReceivedByAConsumerJoiningTheGroup(
          "a later consumer in the group to receive every message from the beginning of the topic", kSeededMessages));
}

// Dropping a stream destroys its consumer while holding the lock that guards every stream, so the
// wait inside that destruction decides how long an unrelated query is held up. Leaving the group
// waits for a reply, which puts that wait at the mercy of the broker.
TEST_F(ConsumerTest, DestroyingAConsumerIsBoundedWhenTheBrokerIsSlow) {
  static constexpr auto kDestructionDeadline = std::chrono::seconds{25};

  auto received = std::make_shared<std::atomic<int>>(0);
  auto consumer = std::make_unique<Consumer>(
      CreateDefaultConsumerInfo(),
      [received](const std::vector<Message> & /*messages*/) { received->fetch_add(1, std::memory_order_release); });
  consumer->Start();
  ASSERT_TRUE(consumer->IsRunning());

  // Having joined the group is what gives the consumer something to leave, and leaving is the part
  // that waits for the broker. Receiving a message is the evidence of it, since the group has to
  // have assigned a partition first. A consumer that never joined closes with nothing to do.
  ASSERT_TRUE(ExpectEventually(
      "the consumer to receive a message, which it can only do once the group has assigned it a partition",
      [&] {
        if (received->load(std::memory_order_acquire) > 0) return true;
        SeedTopicWithInt(kTopicName, 1);
        return false;
      },
      kConsumerReadyTimeout,
      kWarmUpSeedInterval));
  consumer->Stop();

  // Long enough that a wait for any reply outlasts this test, so what is measured is the bound the
  // consumer applies rather than how quickly the broker got back to it.
  cluster.AnswerSlowly(std::chrono::minutes{5});

  auto destroyed = std::make_shared<std::atomic<bool>>(false);
  const auto start = Now();
  std::thread destroyer([consumer = std::move(consumer), destroyed]() mutable {
    consumer.reset();
    destroyed->store(true, std::memory_order_release);
  });

  const auto finished = WaitForConditionUntil(
      [&] { return destroyed->load(std::memory_order_acquire); }, start + kDestructionDeadline, kPollInterval);
  const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Now() - start);

  if (finished) {
    destroyer.join();
  } else {
    // Joining a thread stuck in a wait that has no end would hang the whole binary, which reports
    // nothing. Reporting the stall and leaving the thread is what turns it into a failure.
    destroyer.detach();
  }
  EXPECT_TRUE(finished) << "destroying the consumer took longer than " << kDestructionDeadline.count()
                        << "s; it was still going after " << elapsed.count() << "ms";
}

TEST_F(ConsumerTest, CheckMethodWorks) {
  static constexpr auto kBatchSize = 1;
  auto info = CreateDefaultConsumerInfo();
  info.batch_size = kBatchSize;
  const std::string kMessagePrefix{"Message"};

  // This test depends on CreateConsumer starts and stops the consumer, so the offset is stored
  auto consumer = CreateConsumer(std::move(info), kDummyConsumerFunction);
  ASSERT_NE(nullptr, consumer);

  static constexpr auto kMessageCount = 4;
  for (auto sent_messages = 0; sent_messages < kMessageCount; ++sent_messages) {
    cluster.SeedTopic(kTopicName, std::string_view{kMessagePrefix + std::to_string(sent_messages)});
  }

  // The test shouldn't commit the offsets, so it is possible to consume the same messages multiple times.
  auto check_test_method = [&]() {
    std::atomic<int> received_message_count{0};
    auto expected_messages_received = true;

    ASSERT_FALSE(consumer->IsRunning());

    consumer->Check(kDontCareTimeout, kMessageCount, [&](const std::vector<Message> &messages) mutable {
      auto message_count = received_message_count.load();
      for (const auto &message : messages) {
        std::string message_payload = kMessagePrefix + std::to_string(message_count++);
        expected_messages_received &=
            (message_payload == std::string_view(message.Payload().data(), message.Payload().size()));
      }
      received_message_count = message_count;
    });
    ASSERT_FALSE(consumer->IsRunning());

    EXPECT_TRUE(expected_messages_received) << "Some unexpected message has been received";
    EXPECT_EQ(received_message_count, kMessageCount);
  };

  {
    SCOPED_TRACE("First run");
    EXPECT_NO_FATAL_FAILURE(check_test_method());
  }
  {
    SCOPED_TRACE("Second run");
    EXPECT_NO_FATAL_FAILURE(check_test_method());
  }
}

TEST_F(ConsumerTest, CheckMethodTimeout) {
  Consumer consumer{CreateDefaultConsumerInfo(), kDummyConsumerFunction};

  std::chrono::milliseconds timeout{3000};

  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(consumer.Check(timeout, std::nullopt, kDummyConsumerFunction), ConsumerCheckFailedException);
  const auto end = std::chrono::steady_clock::now();

  const auto elapsed = (end - start);
  EXPECT_LE(timeout, elapsed);
  EXPECT_LE(elapsed, timeout + kTimeoutOvershoot);
}

TEST_F(ConsumerTest, CheckWithInvalidTimeout) {
  Consumer consumer{CreateDefaultConsumerInfo(), kDummyConsumerFunction};

  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(consumer.Check(std::chrono::milliseconds{0}, std::nullopt, kDummyConsumerFunction),
               ConsumerCheckFailedException);
  const auto end = std::chrono::steady_clock::now();

  static constexpr std::chrono::seconds kMaxExpectedTimeout{2};
  EXPECT_LE((end - start), kMaxExpectedTimeout) << "The check most probably failed because of an actual timeout and "
                                                   "not because of the invalid value for timeout.";
}

TEST_F(ConsumerTest, CheckWithInvalidBatchSize) {
  Consumer consumer{CreateDefaultConsumerInfo(), kDummyConsumerFunction};

  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(consumer.Check(std::nullopt, 0, kDummyConsumerFunction), ConsumerCheckFailedException);
  const auto end = std::chrono::steady_clock::now();

  static constexpr std::chrono::seconds kMaxExpectedTimeout{2};
  EXPECT_LE((end - start), kMaxExpectedTimeout) << "The check most probably failed because of an actual timeout and "
                                                   "not because of the invalid value for batch size.";
}

TEST_F(ConsumerTest, ConsumerStatus) {
  const std::string kConsumerName = "ConsumerGroupNameAAAA";
  const std::vector<std::string> topics = {"Topic1QWER", "Topic2XCVBB"};
  const std::string kConsumerGroupName = "ConsumerGroupTestAsdf";
  static constexpr auto kBatchInterval = std::chrono::milliseconds{111};
  static constexpr auto kBatchSize = 222;

  for (const auto &topic : topics) {
    cluster.CreateTopic(topic);
  }

  auto check_info = [&](const ConsumerInfo &info) {
    EXPECT_EQ(kConsumerName, info.consumer_name);
    EXPECT_EQ(kConsumerGroupName, info.consumer_group);
    EXPECT_EQ(kBatchInterval, info.batch_interval);
    EXPECT_EQ(kBatchSize, info.batch_size);
    EXPECT_EQ(2, info.topics.size()) << memgraph::utils::Join(info.topics, ",");
    ASSERT_LE(2, info.topics.size());
    EXPECT_EQ(topics[0], info.topics[0]);
    EXPECT_EQ(topics[1], info.topics[1]);
  };

  Consumer consumer{
      ConsumerInfo{kConsumerName, topics, kConsumerGroupName, cluster.Bootstraps(), kBatchInterval, kBatchSize},
      kDummyConsumerFunction};

  check_info(consumer.Info());
  consumer.Start();
  check_info(consumer.Info());
  consumer.StopIfRunning();
  check_info(consumer.Info());
}

TEST_F(ConsumerTest, LimitBatches_CannotStartIfAlreadyRunning) {
  static constexpr auto kLimitBatches = 3;

  auto info = CreateDefaultConsumerInfo();

  auto consumer = CreateConsumer(std::move(info), kDummyConsumerFunction);
  ASSERT_NE(nullptr, consumer);

  consumer->Start();
  ASSERT_TRUE(consumer->IsRunning());

  EXPECT_THROW(consumer->StartWithLimit(kLimitBatches, std::nullopt /*timeout*/), ConsumerRunningException);

  EXPECT_TRUE(consumer->IsRunning());

  consumer->Stop();
  EXPECT_FALSE(consumer->IsRunning());
}

TEST_F(ConsumerTest, LimitBatches_SendingMoreThanLimit) {
  /*
  We send more messages than the BatchSize*LimitBatches:
  -Consumer should receive 2*3=6 messages.
  -Consumer should not be running afterwards.
  */
  static constexpr auto kBatchSize = 2;
  static constexpr auto kLimitBatches = 3;
  static constexpr auto kNumberOfMessagesToSend = 20;
  static constexpr auto kNumberOfMessagesExpected = kBatchSize * kLimitBatches;
  static constexpr auto kBatchInterval =
      std::chrono::seconds{2};  // We do not want the batch interval to be the limiting factor here.

  auto info = CreateDefaultConsumerInfo();
  info.batch_size = kBatchSize;
  info.batch_interval = kBatchInterval;

  static constexpr std::string_view kMessage = "LimitBatchesTestMessage";

  auto expected_messages_received = true;
  auto number_of_messages_received = 0;
  auto consumer_function = [&expected_messages_received,
                            &number_of_messages_received](const std::vector<Message> &messages) mutable {
    number_of_messages_received += messages.size();
    for (const auto &message : messages) {
      expected_messages_received &= (kMessage == std::string_view(message.Payload().data(), message.Payload().size()));
    }
  };

  auto consumer = CreateConsumer(std::move(info), consumer_function);
  ASSERT_NE(nullptr, consumer);

  for (auto sent_messages = 0; sent_messages <= kNumberOfMessagesToSend; ++sent_messages) {
    cluster.SeedTopic(kTopicName, kMessage);
  }

  consumer->StartWithLimit(kLimitBatches, kDontCareTimeout);

  EXPECT_FALSE(consumer->IsRunning());
  EXPECT_EQ(number_of_messages_received, kNumberOfMessagesExpected);
  EXPECT_TRUE(expected_messages_received) << "Some unexpected message has been received";
}

TEST_F(ConsumerTest, LimitBatches_Timeout_Reached) {
  // We do not send any messages, we expect an exeption to be thrown.
  static constexpr auto kLimitBatches = 3;

  auto info = CreateDefaultConsumerInfo();

  auto consumer = CreateConsumer(std::move(info), kDummyConsumerFunction);
  ASSERT_NE(nullptr, consumer);

  std::chrono::milliseconds timeout{3000};

  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(consumer->StartWithLimit(kLimitBatches, timeout), ConsumerStartFailedException);
  const auto end = std::chrono::steady_clock::now();
  const auto elapsed = (end - start);

  EXPECT_LE(timeout, elapsed);
  EXPECT_LE(elapsed, timeout + kTimeoutOvershoot);
}
