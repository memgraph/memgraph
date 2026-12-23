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

#include "integrations/kafka/consumer.hpp"

#include <fmt/format.h>
#include <librdkafka/rdkafka.h>

#include <librdkafka/rdkafkacpp.h>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <compare>
#include <cstddef>
#include <exception>
#include <iterator>
#include <memory>
#include <string_view>
#include <unordered_set>
#include <utility>

#include "integrations/constants.hpp"
#include "integrations/kafka/exceptions.hpp"
#include "integrations/kafka/fmt.hpp"
#include "utils/flag_validation.hpp"
#include "utils/logging.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/string.hpp"
#include "utils/thread.hpp"

namespace {
// A stream may pass on only properties whose value is a protocol, authentication or tuning setting. librdkafka also
// has properties that name a command, a library, a local path or a URL, and gains more with every release.
constexpr auto kAllowedCustomConfigs = std::to_array<std::string_view>({
    "allow.auto.create.topics",
    "api.version.request.timeout.ms",
    "auto.offset.reset",
    "broker.address.family",
    "broker.address.ttl",
    "check.crcs",
    "client.dns.lookup",
    "client.id",
    "client.rack",
    "connections.max.idle.ms",
    "coordinator.query.interval.ms",
    "enable.metrics.push",
    "enable.ssl.certificate.verification",
    "fetch.error.backoff.ms",
    "fetch.max.bytes",
    "fetch.message.max.bytes",
    "fetch.min.bytes",
    "fetch.queue.backoff.ms",
    "fetch.wait.max.ms",
    "group.instance.id",
    "heartbeat.interval.ms",
    "isolation.level",
    "max.partition.fetch.bytes",
    "max.poll.interval.ms",
    "metadata.max.age.ms",
    "metadata.recovery.rebootstrap.trigger.ms",
    "metadata.recovery.strategy",
    "partition.assignment.strategy",
    "queued.max.messages.kbytes",
    "queued.min.messages",
    "receive.message.max.bytes",
    "reconnect.backoff.max.ms",
    "reconnect.backoff.ms",
    "retry.backoff.max.ms",
    "retry.backoff.ms",
    "sasl.kerberos.service.name",
    "sasl.mechanism",
    "sasl.mechanisms",
    "sasl.password",
    "sasl.username",
    "security.protocol",
    "session.timeout.ms",
    "socket.connection.setup.timeout.ms",
    "socket.keepalive.enable",
    "socket.max.fails",
    "socket.nagle.disable",
    "socket.receive.buffer.bytes",
    "socket.send.buffer.bytes",
    "socket.timeout.ms",
    "ssl.ca.pem",
    "ssl.certificate.pem",
    "ssl.cipher.suites",
    "ssl.curves.list",
    "ssl.endpoint.identification.algorithm",
    "ssl.key.password",
    "ssl.key.pem",
    "ssl.sigalgs.list",
    "topic.metadata.propagation.max.ms",
    "topic.metadata.refresh.fast.interval.ms",
    "topic.metadata.refresh.interval.ms",
    "topic.metadata.refresh.sparse",
});

// Run a command or load a library inside this process.
constexpr auto kCodeExecutingConfigs = std::to_array<std::string_view>({
    "plugin.library.paths",
    "sasl.kerberos.keytab",
    "sasl.kerberos.kinit.cmd",
    "sasl.kerberos.min.time.before.relogin",
    "sasl.kerberos.principal",
    "ssl.engine.id",
    "ssl.engine.location",
    "ssl.providers",
});

// Point this process at a resource it then acts on: a file to write, a signal to raise, or classes to load. No
// deployment has a reason to let a stream choose any of these, so an operator cannot allow them either. A
// topic-level property set on the global config reaches the default topic config, which is how offset.store.path
// arrives at a filesystem path of the stream's choosing.
constexpr auto kProcessDirectingConfigs = std::to_array<std::string_view>({
    "internal.termination.signal",
    "offset.store.path",
    "sasl.jaas.config",
});

// Set by the consumer from the stream definition.
constexpr auto kManagedConfigs = std::to_array<std::string_view>({
    "bootstrap.servers",
    "enable.auto.commit",
    "enable.partition.eof",
    "group.id",
    "metadata.broker.list",
});
}  // namespace

// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_VALIDATED_string(kafka_additional_allowed_configs, "",
                        "Comma separated list of librdkafka configuration properties that Kafka streams are allowed "
                        "to set in CONFIGS and CREDENTIALS in addition to the built-in list. Properties that make "
                        "Memgraph act on something other than the broker connection, and properties that Memgraph "
                        "sets itself, cannot be allowed.",
                        {
                          for (const auto &config : memgraph::utils::Split(value, ",")) {
                            const auto key = memgraph::utils::Trim(config);
                            if (std::ranges::contains(kCodeExecutingConfigs, key) ||
                                std::ranges::contains(kProcessDirectingConfigs, key) ||
                                std::ranges::contains(kManagedConfigs, key)) {
                              std::cerr << "Expected --" << flagname << " not to contain " << key << ".\n";
                              return false;
                            }
                          }
                          return true;
                        });

namespace memgraph::integrations::kafka {

namespace {
// How long setting an offset waits for the group to assign partitions before giving up on
// committing it. A group not yet joined takes seconds to assign, so the wait has to allow for one,
// and the caller holds the lock guarding every stream, so it cannot allow for many. Giving up
// costs only the commit: the offset still applies when the stream next starts.
inline constexpr std::chrono::seconds kAssignmentTimeout{10};

// How long each consume call spends serving the queue while waiting for that assignment.
inline constexpr std::chrono::milliseconds kAssignmentPollInterval{100};

// How long reading a topic's first and last position may take when an offset asks for one of them.
inline constexpr std::chrono::milliseconds kWatermarkQueryTimeout{5'000};

std::expected<std::vector<Message>, std::string> GetBatch(RdKafka::KafkaConsumer &consumer, const ConsumerInfo &info,
                                                          std::atomic<bool> &is_running) {
  std::vector<Message> batch{};

  batch.reserve(info.batch_size);

  auto remaining_timeout_in_ms = info.batch_interval.count();
  auto start = std::chrono::steady_clock::now();

  bool run_batch = true;
  for (int64_t i = 0; remaining_timeout_in_ms > 0 && i < info.batch_size && is_running.load(); ++i) {
    std::unique_ptr<RdKafka::Message> msg(consumer.consume(remaining_timeout_in_ms));
    switch (msg->err()) {
      case RdKafka::ERR__TIMED_OUT:
        run_batch = false;
        break;

      case RdKafka::ERR_NO_ERROR:
        batch.emplace_back(std::move(msg));
        break;
      case RdKafka::ERR__MAX_POLL_EXCEEDED:
        // max.poll.interval.ms reached between two calls of poll, just continue
        spdlog::info("Consumer {} reached the max.poll.interval.ms.", info.consumer_name);
        break;
      default:
        auto error = msg->errstr();
        spdlog::warn("Unexpected error while consuming message in consumer {}, error: {} (code {})!",
                     info.consumer_name,
                     msg->errstr(),
                     msg->err());
        return std::unexpected{std::move(error)};
    }

    if (!run_batch) {
      break;
    }

    auto now = std::chrono::steady_clock::now();
    auto took = std::chrono::duration_cast<std::chrono::milliseconds>(now - start);
    remaining_timeout_in_ms = remaining_timeout_in_ms - took.count();
    start = now;
  }

  return batch;
}

void CheckAndDestroyLastAssignmentIfNeeded(RdKafka::KafkaConsumer &consumer, const ConsumerInfo &info,
                                           std::vector<RdKafka::TopicPartition *> &last_assignment) {
  if (!last_assignment.empty()) {
    if (const auto err = consumer.assign(last_assignment); err != RdKafka::ERR_NO_ERROR) {
      throw ConsumerStartFailedException(info.consumer_name,
                                         fmt::format("Couldn't restore commited offsets: '{}'", RdKafka::err2str(err)));
    }
    RdKafka::TopicPartition::destroy(last_assignment);
  }
}

void TryToConsumeBatch(RdKafka::KafkaConsumer &consumer, const ConsumerInfo &info,
                       const ConsumerFunction &consumer_function, const std::vector<Message> &batch) {
  consumer_function(batch);
  std::vector<RdKafka::TopicPartition *> partitions;
  utils::OnScopeExit clear_partitions([&]() { RdKafka::TopicPartition::destroy(partitions); });

  if (const auto err = consumer.assignment(partitions); err != RdKafka::ERR_NO_ERROR) {
    throw ConsumerCommitFailedException(
        info.consumer_name, fmt::format("Couldn't get assignment to commit offsets: {}", RdKafka::err2str(err)));
  }
  if (const auto err = consumer.position(partitions); err != RdKafka::ERR_NO_ERROR) {
    throw ConsumerCommitFailedException(info.consumer_name,
                                        fmt::format("Couldn't get offsets from librdkafka {}", RdKafka::err2str(err)));
  }
  if (const auto err = consumer.commitSync(partitions); err != RdKafka::ERR_NO_ERROR) {
    throw ConsumerCommitFailedException(info.consumer_name, RdKafka::err2str(err));
  }
}
}  // namespace

Message::Message(std::unique_ptr<RdKafka::Message> &&message) : message_{std::move(message)} {
  // Because of these asserts, the message can be safely accessed in the member function functions, because it cannot
  // be null and always points to a valid message (not to a wrapped error)
  MG_ASSERT(message_.get() != nullptr, "Kafka message cannot be null!");
  MG_ASSERT(message_->err() == 0 && message_->c_ptr() != nullptr, "Invalid kafka message!");
};

std::span<const char> Message::Key() const {
  const auto *c_message = message_->c_ptr();
  return {static_cast<const char *>(c_message->key), c_message->key_len};
}

std::string_view Message::TopicName() const {
  const auto *c_message = message_->c_ptr();
  return c_message->rkt == nullptr ? std::string_view{} : rd_kafka_topic_name(c_message->rkt);
}

std::span<const char> Message::Payload() const {
  const auto *c_message = message_->c_ptr();
  return {static_cast<const char *>(c_message->payload), c_message->len};
}

int64_t Message::Timestamp() const {
  const auto *c_message = message_->c_ptr();
  return rd_kafka_message_timestamp(c_message, nullptr);
}

int64_t Message::Offset() const {
  const auto *c_message = message_->c_ptr();
  return c_message->offset;
}

namespace {
ConsumerThreadFactory DefaultThreadFactory() {
  return [](std::function<void()> task) { return std::thread(std::move(task)); };
}

void ThrowIfCustomConfigIsNotAllowed(const std::string_view consumer_name, const std::string_view key,
                                     const std::vector<std::string> &additional_allowed_configs) {
  if (std::ranges::contains(kCodeExecutingConfigs, key)) {
    throw CustomConfigNotAllowed(consumer_name, key, "it can run a command or load a library");
  }
  if (std::ranges::contains(kProcessDirectingConfigs, key)) {
    throw CustomConfigNotAllowed(
        consumer_name, key, "it points Memgraph at a resource instead of configuring the broker connection");
  }
  if (std::ranges::contains(kManagedConfigs, key)) {
    throw CustomConfigNotAllowed(consumer_name, key, "it is set by Memgraph");
  }
  if (std::ranges::contains(kAllowedCustomConfigs, key)) {
    return;
  }
  if (!std::ranges::contains(additional_allowed_configs, key, [](const auto &config) { return utils::Trim(config); })) {
    throw CustomConfigNotAllowed(consumer_name,
                                 key,
                                 "it is not on the list of allowed configs, which an operator can extend with "
                                 "--kafka-additional-allowed-configs");
  }
}
}  // namespace

Consumer::Consumer(ConsumerInfo info, ConsumerFunction consumer_function, ConsumerThreadFactory thread_factory)
    : info_{std::move(info)},
      consumer_function_(std::move(consumer_function)),
      thread_factory_(thread_factory ? std::move(thread_factory) : DefaultThreadFactory()),
      cb_(info_.consumer_name) {
  MG_ASSERT(consumer_function_, "Empty consumer function for Kafka consumer");
  // NOLINTNEXTLINE (modernize-use-nullptr)
  if (info_.batch_interval < kMinimumInterval) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, "Batch interval has to be positive!");
  }
  if (info_.batch_size < kMinimumSize) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, "Batch size has to be positive!");
  }

  std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
  if (conf == nullptr) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, "Couldn't create Kafka configuration!");
  }

  std::string error;

  const auto additional_allowed_configs = utils::Split(FLAGS_kafka_additional_allowed_configs, ",");

  for (const auto &[key, value] : info_.public_configs) {
    ThrowIfCustomConfigIsNotAllowed(info_.consumer_name, key, additional_allowed_configs);
    if (conf->set(key, value, error) != RdKafka::Conf::CONF_OK) {
      throw SettingCustomConfigFailed(info_.consumer_name, error, key, value);
    }
  }

  for (const auto &[key, value] : info_.private_configs) {
    ThrowIfCustomConfigIsNotAllowed(info_.consumer_name, key, additional_allowed_configs);
    if (conf->set(key, value, error) != RdKafka::Conf::CONF_OK) {
      throw SettingCustomConfigFailed(info_.consumer_name, error, key, kReducted);
    }
  }

  if (conf->set("event_cb", this, error) != RdKafka::Conf::CONF_OK) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, error);
  }

  if (conf->set("rebalance_cb", &cb_, error) != RdKafka::Conf::CONF_OK) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, error);
  }

  if (conf->set("enable.partition.eof", "false", error) != RdKafka::Conf::CONF_OK) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, error);
  }

  if (conf->set("enable.auto.commit", "false", error) != RdKafka::Conf::CONF_OK) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, error);
  }

  // With any other value librdkafka passes sasl.kerberos.kinit.cmd to system() when a GSSAPI client is created.
  if (conf->set("sasl.kerberos.min.time.before.relogin", "0", error) != RdKafka::Conf::CONF_OK) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, error);
  }

  if (conf->set("bootstrap.servers", info_.bootstrap_servers, error) != RdKafka::Conf::CONF_OK) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, error);
  }

  if (conf->set("group.id", info_.consumer_group, error) != RdKafka::Conf::CONF_OK) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, error);
  }

  consumer_ = std::unique_ptr<RdKafka::KafkaConsumer, std::move_only_function<void(RdKafka::KafkaConsumer *)>>(
      RdKafka::KafkaConsumer::create(conf.get(), error), [this](auto *consumer) {
        this->StopConsuming();
        consumer->close();
        delete consumer;
      });

  if (consumer_ == nullptr) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, error);
  }

  RdKafka::Metadata *raw_metadata = nullptr;
  if (const auto err = consumer_->metadata(true, nullptr, &raw_metadata, 1000); err != RdKafka::ERR_NO_ERROR) {
    delete raw_metadata;
    throw ConsumerFailedToInitializeException(info_.consumer_name, RdKafka::err2str(err));
  }
  std::unique_ptr<RdKafka::Metadata> metadata(raw_metadata);

  std::unordered_set<std::string> topic_names_from_metadata{};
  std::transform(metadata->topics()->begin(),
                 metadata->topics()->end(),
                 std::inserter(topic_names_from_metadata, topic_names_from_metadata.begin()),
                 [](const auto topic_metadata) { return topic_metadata->topic(); });

  static constexpr size_t max_topic_name_length = 249;
  static constexpr auto is_valid_topic_name = [](const auto c) {
    return std::isalnum(c) || c == '.' || c == '_' || c == '-';
  };

  for (const auto &topic_name : info_.topics) {
    if (topic_name.size() > max_topic_name_length ||
        std::ranges::any_of(topic_name, [&](const auto c) { return !is_valid_topic_name(c); })) {
      throw ConsumerFailedToInitializeException(info_.consumer_name,
                                                fmt::format("'{}' is an invalid topic name", topic_name));
    }

    if (!topic_names_from_metadata.contains(topic_name)) {
      throw TopicNotFoundException(info_.consumer_name, topic_name);
    }
  }

  if (const auto err = consumer_->subscribe(info_.topics); err != RdKafka::ERR_NO_ERROR) {
    throw ConsumerFailedToInitializeException(info_.consumer_name, RdKafka::err2str(err));
  }
}

Consumer::~Consumer() {
  StopIfRunning();
  // Closing is the deleter's job, which also covers a constructor that threw after creating the
  // consumer. Closing here as well would leave the group twice for every consumer.
  RdKafka::TopicPartition::destroy(last_assignment_);
}

void Consumer::Start() {
  if (is_running_) {
    throw ConsumerRunningException(info_.consumer_name);
  }

  StartConsuming();
}

void Consumer::StartWithLimit(const uint64_t limit_batches, std::optional<std::chrono::milliseconds> timeout) const {
  if (is_running_) {
    throw ConsumerRunningException(info_.consumer_name);
  }
  if (limit_batches < kMinimumStartBatchLimit) {
    throw ConsumerStartFailedException(
        info_.consumer_name, fmt::format("Batch limit has to be greater than or equal to {}", kMinimumStartBatchLimit));
  }
  if (timeout.value_or(kMinimumInterval) < kMinimumInterval) {
    throw ConsumerStartFailedException(
        info_.consumer_name,
        fmt::format("Timeout has to be greater than or equal to {} milliseconds", kMinimumInterval.count()));
  }

  StartConsumingWithLimit(limit_batches, timeout);
}

void Consumer::Stop() {
  if (!is_running_) {
    throw ConsumerStoppedException(info_.consumer_name);
  }

  StopConsuming();
}

void Consumer::StopIfRunning() {
  if (is_running_) {
    StopConsuming();
  }
  if (thread_.joinable()) {
    thread_.join();
  }
}

void Consumer::Check(std::optional<std::chrono::milliseconds> timeout, std::optional<uint64_t> limit_batches,
                     const ConsumerFunction &check_consumer_function) const {
  // NOLINTNEXTLINE (modernize-use-nullptr)
  if (timeout.value_or(kMinimumInterval) < kMinimumInterval) {
    throw ConsumerCheckFailedException(info_.consumer_name, "Timeout has to be positive!");
  }
  if (limit_batches.value_or(kMinimumSize) < kMinimumSize) {
    throw ConsumerCheckFailedException(info_.consumer_name, "Batch limit has to be positive!");
  }
  // The implementation of this function is questionable: it is const qualified, though it changes the inner state of
  // KafkaConsumer. Though it changes the inner state, it saves the current assignment for future Check/Start calls to
  // restore the current state, so the changes made by this function shouldn't be visible for the users of the class. It
  // also passes a non const reference of KafkaConsumer to GetBatch function. That means the object is bitwise const
  // (KafkaConsumer is stored in unique_ptr) and internally mostly synchronized. Mostly, because as Start/Stop requires
  // exclusive access to consumer, so we don't have to deal with simultaneous calls to those functions. The only concern
  // in this function is to prevent executing this function on multiple threads simultaneously.
  if (is_running_.exchange(true)) {
    throw ConsumerRunningException(info_.consumer_name);
  }
  utils::OnScopeExit restore_is_running([this] { is_running_.store(false); });

  if (last_assignment_.empty()) {
    auto throw_consumer_check_failed = [this](const auto err) {
      throw ConsumerCheckFailedException(info_.consumer_name,
                                         fmt::format("Couldn't save commited offsets: '{}'", RdKafka::err2str(err)));
    };
    if (const auto err = consumer_->assignment(last_assignment_); err != RdKafka::ERR_NO_ERROR) {
      spdlog::warn("Saving the assignment of consumer {} failed: {}", info_.consumer_name, RdKafka::err2str(err));
      throw_consumer_check_failed(err);
    }
    if (const auto err = consumer_->position(last_assignment_); err != RdKafka::ERR_NO_ERROR) {
      spdlog::warn("Saving the position offset assignment of consumer {} failed: {}",
                   info_.consumer_name,
                   RdKafka::err2str(err));
      throw_consumer_check_failed(err);
    }
  } else {
    if (const auto err = consumer_->assign(last_assignment_); err != RdKafka::ERR_NO_ERROR) {
      throw ConsumerCheckFailedException(info_.consumer_name,
                                         fmt::format("Couldn't restore commited offsets: '{}'", RdKafka::err2str(err)));
    }
  }

  const auto num_of_batches = limit_batches.value_or(kDefaultCheckBatchLimit);
  const auto timeout_to_use = timeout.value_or(kDefaultCheckTimeout);
  const auto start = std::chrono::steady_clock::now();
  for (int64_t i = 0; i < num_of_batches;) {
    const auto now = std::chrono::steady_clock::now();
    // NOLINTNEXTLINE (modernize-use-nullptr)
    if (now - start >= timeout_to_use) {
      throw ConsumerCheckFailedException(info_.consumer_name, "timeout reached");
    }
    auto maybe_batch = GetBatch(*consumer_, info_, is_running_);

    if (!maybe_batch) {
      throw ConsumerCheckFailedException(info_.consumer_name, maybe_batch.error());
    }

    const auto &batch = maybe_batch.value();

    if (batch.empty()) {
      continue;
    }
    ++i;

    try {
      check_consumer_function(batch);
    } catch (const std::exception &e) {
      spdlog::warn("Kafka consumer {} check failed with error {}", info_.consumer_name, e.what());
      throw ConsumerCheckFailedException(info_.consumer_name, e.what());
    }
  }
}

bool Consumer::IsRunning() const { return is_running_; }

const ConsumerInfo &Consumer::Info() const { return info_; }

void Consumer::SetThreadFactory(ConsumerThreadFactory thread_factory) {
  thread_factory_ = thread_factory ? std::move(thread_factory) : DefaultThreadFactory();
}

void Consumer::event_cb(RdKafka::Event &event) {
  switch (event.type()) {
    case RdKafka::Event::Type::EVENT_ERROR:
      spdlog::warn("Kafka consumer {} received an error: {}", info_.consumer_name, RdKafka::err2str(event.err()));
      break;
    case RdKafka::Event::Type::EVENT_STATS:
    case RdKafka::Event::Type::EVENT_LOG:
    case RdKafka::Event::Type::EVENT_THROTTLE:
      break;
  }
}

void Consumer::StartConsuming() {
  MG_ASSERT(!is_running_, "Cannot start already running consumer!");

  if (thread_.joinable()) {
    // This can happen if the thread just finished its last batch, already set is_running_ to false and currently
    // shutting down.
    thread_.join();
  };

  is_running_.store(true);

  CheckAndDestroyLastAssignmentIfNeeded(*consumer_, info_, last_assignment_);

  thread_ = thread_factory_([this] {
    static constexpr auto kMaxThreadNameSize = utils::GetMaxThreadNameSize();
    const auto full_thread_name = "Cons#" + info_.consumer_name;

    utils::ThreadSetName(full_thread_name.substr(0, kMaxThreadNameSize));

    while (is_running_) {
      auto maybe_batch = GetBatch(*consumer_, info_, is_running_);
      if (!maybe_batch) {
        throw ConsumerReadMessagesFailedException(info_.consumer_name, maybe_batch.error());
      }
      const auto &batch = maybe_batch.value();

      if (batch.empty()) {
        continue;
      }

      spdlog::info("Kafka consumer {} is processing a batch", info_.consumer_name);

      try {
        TryToConsumeBatch(*consumer_, info_, consumer_function_, batch);
      } catch (const std::exception &e) {
        spdlog::warn("Error happened in consumer {} while processing a batch: {}!", info_.consumer_name, e.what());
        break;
      }
      spdlog::info("Kafka consumer {} finished processing", info_.consumer_name);
    }
    is_running_.store(false);
  });
}

void Consumer::StartConsumingWithLimit(uint64_t limit_batches, std::optional<std::chrono::milliseconds> timeout) const {
  MG_ASSERT(!is_running_, "Cannot start already running consumer!");

  if (is_running_.exchange(true)) {
    throw ConsumerRunningException(info_.consumer_name);
  }
  utils::OnScopeExit restore_is_running([this] { is_running_.store(false); });

  CheckAndDestroyLastAssignmentIfNeeded(*consumer_, info_, last_assignment_);

  const auto timeout_to_use = timeout.value_or(kDefaultCheckTimeout);
  const auto start = std::chrono::steady_clock::now();

  for (uint64_t batch_count = 0; batch_count < limit_batches;) {
    const auto now = std::chrono::steady_clock::now();
    if (now - start >= timeout_to_use) {
      throw ConsumerStartFailedException(info_.consumer_name, "Timeout reached");
    }

    const auto maybe_batch = GetBatch(*consumer_, info_, is_running_);
    if (!maybe_batch) {
      throw ConsumerReadMessagesFailedException(info_.consumer_name, maybe_batch.error());
    }
    const auto &batch = maybe_batch.value();

    if (batch.empty()) {
      continue;
    }
    ++batch_count;

    spdlog::info("Kafka consumer {} is processing a batch", info_.consumer_name);

    TryToConsumeBatch(*consumer_, info_, consumer_function_, batch);

    spdlog::info("Kafka consumer {} finished processing", info_.consumer_name);
  }
}

void Consumer::StopConsuming() {
  is_running_.store(false);
  if (thread_.joinable()) thread_.join();
}

void Consumer::CommitRequestedOffset(int64_t offset) {
  // A group stores positions, so the beginning and the end of a topic are committed as the
  // position each names at the time of the call. Any other negative value names no position.
  const auto resolve_against_topic = offset == RD_KAFKA_OFFSET_BEGINNING || offset == RD_KAFKA_OFFSET_END;
  if (offset < 0 && !resolve_against_topic) {
    return;
  }

  // The group hands the new assignment to this consumer's queue, and only a consume call serves
  // it, so serving it here is what keeps the commit below on this thread.
  const auto deadline = std::chrono::steady_clock::now() + kAssignmentTimeout;
  while (!cb_.HasAppliedOffset() && std::chrono::steady_clock::now() < deadline) {
    // Serving the queue is the point of this call; a message it hands back still has to be freed.
    const std::unique_ptr<RdKafka::Message> served{consumer_->consume(kAssignmentPollInterval.count())};
  }

  if (!cb_.HasAppliedOffset()) {
    spdlog::warn("Consumer {} did not receive an assignment in time, so the offset it was given is not committed yet.",
                 info_.consumer_name);
    return;
  }

  std::vector<RdKafka::TopicPartition *> partitions;
  utils::OnScopeExit destroy_partitions([&] { RdKafka::TopicPartition::destroy(partitions); });
  if (const auto err = consumer_->assignment(partitions); err != RdKafka::ERR_NO_ERROR) {
    spdlog::warn("Couldn't get the assignment of consumer {} to commit its offset: {}",
                 info_.consumer_name,
                 RdKafka::err2str(err));
    return;
  }
  if (partitions.empty()) {
    spdlog::warn("Consumer {} has no assigned partition to commit an offset for.", info_.consumer_name);
    return;
  }

  for (auto *partition : partitions) {
    auto position = offset;
    if (resolve_against_topic) {
      int64_t low{};
      int64_t high{};
      if (const auto err = consumer_->query_watermark_offsets(
              partition->topic(), partition->partition(), &low, &high, kWatermarkQueryTimeout.count());
          err != RdKafka::ERR_NO_ERROR) {
        spdlog::warn("Couldn't read the bounds of topic {} to commit the offset of consumer {}: {}",
                     partition->topic(),
                     info_.consumer_name,
                     RdKafka::err2str(err));
        return;
      }
      position = offset == RD_KAFKA_OFFSET_BEGINNING ? low : high;
    }
    partition->set_offset(position);
  }

  // Serving the queue above may have consumed a message and moved the read position past the
  // requested offset, so the position is set again from the offset that is about to be committed.
  if (const auto err = consumer_->assign(partitions); err != RdKafka::ERR_NO_ERROR) {
    spdlog::warn("Assigning offset of consumer {} failed: {}", info_.consumer_name, RdKafka::err2str(err));
    return;
  }
  if (const auto err = consumer_->commitSync(partitions); err != RdKafka::ERR_NO_ERROR) {
    spdlog::warn("Commiting offsets of consumer {} failed: {}", info_.consumer_name, RdKafka::err2str(err));
  }
}

std::expected<void, std::string> Consumer::SetConsumerOffsets(int64_t offset) {
  if (is_running_) {
    throw ConsumerRunningException(info_.consumer_name);
  }

  if (offset == -1) {
    offset = RD_KAFKA_OFFSET_BEGINNING;
  } else if (offset == -2) {
    offset = RD_KAFKA_OFFSET_END;
  }

  cb_.set_offset(offset);
  if (const auto err = consumer_->subscribe(info_.topics); err != RdKafka::ERR_NO_ERROR) {
    return std::unexpected{
        fmt::format("Could not set offset of consumer: {}. Error: {}", info_.consumer_name, RdKafka::err2str(err))};
  }

  CommitRequestedOffset(offset);
  return {};
}

Consumer::ConsumerRebalanceCb::ConsumerRebalanceCb(std::string consumer_name)
    : consumer_name_(std::move(consumer_name)) {}

void Consumer::ConsumerRebalanceCb::rebalance_cb(RdKafka::KafkaConsumer *consumer, RdKafka::ErrorCode err,
                                                 std::vector<RdKafka::TopicPartition *> &partitions) {
  if (err == RdKafka::ERR__REVOKE_PARTITIONS) {
    consumer->unassign();
    return;
  }
  if (err != RdKafka::ERR__ASSIGN_PARTITIONS) {
    spdlog::critical("Consumer {} received an unexpected error {}", consumer_name_, RdKafka::err2str(err));
    return;
  }
  auto applied_requested_offset = false;
  if (offset_) {
    for (auto &partition : partitions) {
      partition->set_offset(*offset_);
    }
    offset_.reset();
    applied_requested_offset = true;
  }
  const auto maybe_error = consumer->assign(partitions);
  if (maybe_error != RdKafka::ErrorCode::ERR_NO_ERROR) {
    spdlog::warn("Assigning offset of consumer {} failed: {}", consumer_name_, RdKafka::err2str(maybe_error));
    return;
  }
  if (applied_requested_offset) {
    offset_applied_.store(true, std::memory_order_release);
  }
}

void Consumer::ConsumerRebalanceCb::set_offset(int64_t offset) {
  offset_ = offset;
  offset_applied_.store(false, std::memory_order_release);
}

bool Consumer::ConsumerRebalanceCb::HasAppliedOffset() const { return offset_applied_.load(std::memory_order_acquire); }
}  // namespace memgraph::integrations::kafka
