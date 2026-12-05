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

#include <chrono>
#include <exception>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "communication/bolt/metrics.hpp"
#include "communication/bolt/v1/codes.hpp"
#include "communication/bolt/v1/constants.hpp"
#include "communication/bolt/v1/exceptions.hpp"
#include "communication/bolt/v1/state.hpp"
#include "communication/bolt/v1/value.hpp"
#include "communication/exceptions.hpp"
#include "license/license_sender.hpp"
#include "metrics/prometheus_metrics.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/exceptions.hpp"
#include "utils/logging.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/message.hpp"

namespace memgraph::communication::bolt {
// TODO: Revise these error messages
inline std::pair<std::string, std::string> ExceptionToErrorMessage(const std::exception &e,
                                                                   metrics::DatabaseMetricHandles *metric_handles) {
  if (const auto *verbose = dynamic_cast<const VerboseError *>(&e)) {
    return {verbose->code(), verbose->what()};
  }
  if (dynamic_cast<const ClientError *>(&e)) {
    // Clients expect 4 strings separated by dots. First being database name
    // (for example: Neo, Memgraph...), second being either ClientError,
    // TransientError or DatabaseError (or ClientNotification for warnings).
    // ClientError means wrong query, do not retry. DatabaseError means
    // something wrong in database, do not retry. TransientError means query
    // failed, but if retried it may succeed, retry it.
    //
    // Third and fourth strings being namespace and specific error name.
    // It is not really important what we put there since we don't expect
    // any special handling of specific exceptions on client side, but we
    // need to make sure that we don't accidentally return some exception
    // name which clients handle in a special way. For example, if client
    // receives *.TransientError.Transaction.Terminate it will not rerun
    // query even though TransientError was returned, because of Neo's
    // semantics of that error.
    return {"Memgraph.ClientError.MemgraphError.MemgraphError", e.what()};
  }
  if (dynamic_cast<const utils::RetryableException *>(&e)) {
    // Only RetryableException is transient; every other BasicException is a ClientError below.
    // If this is in the context of a database (i.e., we have database
    // `metric_handles`), then log count failure in the db metrics;
    // otherwise, count in the global metrics.
    if (metric_handles)
      metric_handles->transient_errors.Increment();
    else
      metrics::Metrics().global.transient_errors->Increment();
    return {"Memgraph.TransientError.MemgraphError.MemgraphError", e.what()};
  }
  if (dynamic_cast<const utils::BasicException *>(&e)) {
    return {"Memgraph.ClientError.MemgraphError.MemgraphError", e.what()};
  }
  if (dynamic_cast<const std::bad_alloc *>(&e)) {
    {
      // It is possible that something used C based memory allocation and hence we didn't pick up the MemoryErrorStatus
      // that corresponds to memory tracker errors. It is possible that 3rd party code or something following C++
      // conventions will throw std::bad_alloc. We will check here and handle as an OutOfMemoryException if that is the
      // case.
      [[maybe_unused]] auto blocker = memgraph::utils::MemoryTracker::OutOfMemoryExceptionBlocker{};
      if (auto maybe_msg = memgraph::utils::MemoryErrorStatus().msg(); maybe_msg) {
        DMG_ASSERT(false,
                   "Something is using C based allocation and triggering MemoryTracker. This should not happen, go via "
                   "C++ new/delete where possible");
        return {"Memgraph.TransientError.MemgraphError.MemgraphError", std::move(*maybe_msg)};
      }
    }

    // std::bad_alloc was thrown, God knows in which state is database ->
    // terminate.
    LOG_FATAL("Memgraph is out of memory");
  }
  // All exceptions used in memgraph are derived from BasicException. Since
  // we caught some other exception we don't know what is going on. Return
  // DatabaseError, log real message and return generic string.
  spdlog::error(utils::MessageWithLink(
      "Unknown exception occurred during query execution {}.", e.what(), "https://memgr.ph/unknown"));
  return {"Memgraph.DatabaseError.MemgraphError.MemgraphError",
          "An unknown exception occurred, this is unexpected. Real message "
          "should be in database logs."};
}

namespace details {

// Bolt v3 renamed the two per-statement timings; a client speaking an earlier version expects the
// original names.
template <typename TSession>
const char *TimeToAvailableKey(const TSession &session) {
  return session.version_.major < 3 ? "result_available_after" : "t_first";
}

template <typename TSession>
const char *TimeToConsumedKey(const TSession &session) {
  return session.version_.major < 3 ? "result_consumed_after" : "t_last";
}

// Bolt carries both timings as a whole number of milliseconds.
inline int64_t AsMilliseconds(std::chrono::steady_clock::duration duration) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
}

// A RUN starts a new statement, so both of its timings start over.
template <typename TSession>
void StartStatementTiming(TSession &session) {
  session.statement_started_ = std::chrono::steady_clock::now();
  // A stream abandoned without a summary leaves its consumption unreported, so clear it here
  // rather than charging it to this statement.
  session.consumed_for_ = {};
}

template <bool is_pull, typename TSession>
State HandlePullDiscard(TSession &session, std::optional<int> n, std::optional<int> qid) {
  try {
    map_t summary;
    const auto consume_started = std::chrono::steady_clock::now();
    if constexpr (is_pull) {
      // Pull can throw.
      summary = session.Pull(n, qid);
    } else {
      summary = session.Discard(n, qid);
    }
    // A throw from here reaches the client as a FAILURE, which carries no timing, so the time it
    // took leaves no report to belong to and the next statement clears it.
    session.consumed_for_ += std::chrono::steady_clock::now() - consume_started;

    const auto has_more_it = summary.find("has_more");
    const bool has_more =
        has_more_it != summary.end() && has_more_it->second.IsBool() && has_more_it->second.ValueBool();

    if (!has_more) {
      // This summary ends the result stream, so it is the one that reports the whole consumption.
      summary.insert_or_assign(TimeToConsumedKey(session), Value{AsMilliseconds(session.consumed_for_)});
      session.consumed_for_ = {};
    }

    if (!session.encoder_.MessageSuccess(summary)) {
      spdlog::trace("Couldn't send query summary!");
      return State::Close;
    }

    return has_more ? State::Result : State::Idle;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}

template <bool is_pull, typename TSession>
State HandlePullDiscardV1(TSession &session, const State state, const Marker marker) {
  const auto expected_marker = Marker::TinyStruct;
  if (marker != expected_marker) {
    spdlog::trace("Expected TinyStruct marker, but received 0x{:02X}!", std::to_underlying(marker));
    return State::Close;
  }

  if (state != State::Result) {
    if constexpr (is_pull) {
      spdlog::trace("Unexpected PULL!");
    } else {
      spdlog::trace("Unexpected DISCARD!");
    }
    // Same as `unexpected RUN` case.
    return State::Close;
  }

  return HandlePullDiscard<is_pull, TSession>(session, std::nullopt, std::nullopt);
}

template <bool is_pull, typename TSession>
State HandlePullDiscardV4(TSession &session, const State state, const Marker marker) {
  const auto expected_marker = Marker::TinyStruct1;
  if (marker != expected_marker) {
    spdlog::trace("Expected TinyStruct1 marker, but received 0x{:02X}!", std::to_underlying(marker));
    return State::Close;
  }

  if (state != State::Result) {
    if constexpr (is_pull) {
      spdlog::trace("Unexpected PULL!");
    } else {
      spdlog::trace("Unexpected DISCARD!");
    }
    // Same as `unexpected RUN` case.
    return State::Close;
  }
  std::optional<int> n;
  std::optional<int> qid;
  Value extra;
  if (!session.decoder_.ReadValue(&extra, Value::Type::Map)) {
    spdlog::trace("Couldn't read extra field!");
  }
  const auto &extra_map = extra.ValueMap();
  auto n_it = extra_map.find("n");
  if (n_it != extra_map.end() && n_it->second.IsInt()) {
    if (const auto n_value = n_it->second.ValueInt(); n_value != kPullAll) {
      n = n_value;
    }
  }

  auto qid_it = extra_map.find("qid");
  if (qid_it != extra_map.end() && qid_it->second.IsInt()) {
    if (const auto qid_value = qid_it->second.ValueInt(); qid_value != kPullLast) {
      qid = qid_value;
    }
  }
  return HandlePullDiscard<is_pull, TSession>(session, n, qid);
}
}  // namespace details

template <typename TSession>
inline State HandleFailure(TSession &session, const std::exception &e) {
  spdlog::trace("Error message: {}", e.what());
  if (const auto *p = dynamic_cast<const utils::StacktraceException *>(&e)) {
    spdlog::trace("Error trace: {}", p->trace());
  }
  // Complete any record already partially on the wire (64 KiB auto-flush split) before the summary.
  if (!session.encoder_buffer_.FlushFinalized()) {
    spdlog::trace("Couldn't flush finalized record chunks!");
    return State::Close;
  }

  auto code_message = ExceptionToErrorMessage(e, session.GetMetricHandles());
  bool fail_sent = session.encoder_.MessageFailure({{"code", code_message.first}, {"message", code_message.second}});
  if (!fail_sent) {
    spdlog::trace("Couldn't send failure message!");
    return State::Close;
  }
  return State::Error;
}

template <typename TSession>
State HandlePrepare(TSession &session) {
  try {
    // Interpret can throw.
    const auto [header, qid] = session.InterpretPrepare();
    // Convert std::string to Value
    std::vector<Value> vec;
    map_t data;
    vec.reserve(header.size());
    for (auto &i : header) vec.emplace_back(std::move(i));
    data.emplace("fields", std::move(vec));
    if (session.version_.major > 1) {
      if (qid) {
        data.emplace("qid", Value{*qid});
      }
    }
    // Results are produced on demand, so the client may start consuming as soon as this reply
    // reaches it; the time reported here is what the server spent getting to that point.
    data.emplace(details::TimeToAvailableKey(session),
                 Value{details::AsMilliseconds(std::chrono::steady_clock::now() - session.statement_started_)});

    // Send the header.
    if (!session.encoder_.MessageSuccess(data)) {
      spdlog::trace("Couldn't send query header!");
      return State::Close;
    }
    return State::Result;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}

template <typename TSession>
State HandleRunV1(TSession &session, const State state, const Marker marker) {
  const auto expected_marker = Marker::TinyStruct2;
  if (marker != expected_marker) {
    spdlog::trace("Expected {} marker, but received 0x{:02X}!",
                  session.version_.major == 1 ? "TinyStruct2" : "TinyStruct3",
                  std::to_underlying(marker));
    return State::Close;
  }
  Value query;
  Value params;
  if (!session.decoder_.ReadValue(&query, Value::Type::String)) {
    spdlog::trace("Couldn't read query string!");
    return State::Close;
  }

  if (!session.decoder_.ReadValue(&params, Value::Type::Map)) {
    spdlog::trace("Couldn't read parameters!");
    return State::Close;
  }

  if (state != State::Idle) {
    // Client could potentially recover if we move to error state, but there is
    // no legitimate situation in which well working client would end up in this
    // situation.
    spdlog::trace("Unexpected RUN command!");
    return State::Close;
  }

  DMG_ASSERT(!session.encoder_buffer_.HasData(), "There should be no data to write in this state");

  // Increment number of queries in the metrics
  IncrementQueryMetrics(session);

  details::StartStatementTiming(session);

  try {
    // Split in 2 parts: Parsing and Preparing
    // Parsing generates ast tree and metadata
    //  - here we figure out which query has been sent and its priority
    // Prepare actually makes the plan
    //  - here we take the storage accessors, so priority is important to know
    session.InterpretParse(query.ValueString(), params.ValueMap(), {});
    return State::Parsed;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}

template <typename TSession>
State HandleRunV4(TSession &session, const State state, const Marker marker) {
  const auto expected_marker = Marker::TinyStruct3;
  if (marker != expected_marker) {
    spdlog::trace("Expected TinyStruct3 marker, but received 0x{:02X}!", std::to_underlying(marker));
    return State::Close;
  }
  Value query;
  Value params;
  Value extra;
  if (!session.decoder_.ReadValue(&query, Value::Type::String)) {
    spdlog::trace("Couldn't read query string!");
    return State::Close;
  }

  if (!session.decoder_.ReadValue(&params, Value::Type::Map)) {
    spdlog::trace("Couldn't read parameters!");
    return State::Close;
  }

  // Even though this part seems unnecessary it is needed to move the buffer
  if (!session.decoder_.ReadValue(&extra, Value::Type::Map)) {
    spdlog::trace("Couldn't read extra field!");
    return State::Close;
  }

  if (state != State::Idle) {
    // Client could potentially recover if we move to error state, but there is
    // no legitimate situation in which well working client would end up in this
    // situation.
    spdlog::trace("Unexpected RUN command!");
    return State::Close;
  }

  DMG_ASSERT(!session.encoder_buffer_.HasData(), "There should be no data to write in this state");

  try {
    session.Configure(extra.ValueMap());
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }

  // Increment number of queries in the metrics
  IncrementQueryMetrics(session);

  details::StartStatementTiming(session);

  try {
    // Split in 2 parts: Parsing and Preparing
    // Parsing generates ast tree and metadata
    //  - here we figure out which query has been sent and its priority
    // Prepare actually makes the plan
    //  - here we take the storage accessors, so priority is important to know
    session.InterpretParse(query.ValueString(), params.ValueMap(), extra.ValueMap());
    return State::Parsed;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}

template <typename TSession>
State HandleRunV5(TSession &session, const State state, const Marker marker) {
  // Using V4 on purpose
  return HandleRunV4<TSession>(session, state, marker);
}

template <typename TSession>
State HandlePullV1(TSession &session, const State state, const Marker marker) {
  return details::HandlePullDiscardV1<true>(session, state, marker);
}

template <typename TSession>
State HandlePullV4(TSession &session, const State state, const Marker marker) {
  return details::HandlePullDiscardV4<true>(session, state, marker);
}

template <typename TSession>
State HandlePullV5(TSession &session, const State state, const Marker marker) {
  // Using V4 on purpose
  return HandlePullV4<TSession>(session, state, marker);
}

template <typename TSession>
State HandleDiscardV1(TSession &session, const State state, const Marker marker) {
  spdlog::trace("Received DISCARD message");
  return details::HandlePullDiscardV1<false>(session, state, marker);
}

template <typename TSession>
State HandleDiscardV4(TSession &session, const State state, const Marker marker) {
  spdlog::trace("Received DISCARD message");
  return details::HandlePullDiscardV4<false>(session, state, marker);
}

template <typename TSession>
State HandleDiscardV5(TSession &session, const State state, const Marker marker) {
  spdlog::trace("Received DISCARD message");
  // Using V4 on purpose
  return HandleDiscardV4<TSession>(session, state, marker);
}

template <typename TSession>
State HandleReset(TSession &session, const Marker marker) {
  // IMPORTANT: This implementation of the Bolt RESET command isn't fully
  // compliant to the protocol definition. In the protocol it is defined
  // that this command should immediately stop any running commands and
  // reset the session to a clean state. That means that we should always
  // make a look-ahead for the RESET command before processing anything.
  // Our implementation, for now, does everything in a blocking fashion
  // so we cannot simply "kill" a transaction while it is running. So
  // now this command only resets the session to a clean state. It
  // does not IGNORE running and pending commands as it should.
  spdlog::trace("Received RESET message");
  if (marker != Marker::TinyStruct) {
    spdlog::trace("Expected TinyStruct marker, but received 0x{:02X}!", std::to_underlying(marker));
    return State::Close;
  }

  try {
    session.Abort();
    if (!session.encoder_.MessageSuccess({})) {
      spdlog::trace("Couldn't send success message!");
      return State::Close;
    }
    spdlog::trace("Session reset!");
    return State::Idle;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}

template <typename TSession>
State HandleBegin(TSession &session, const State state, const Marker marker) {
  spdlog::trace("Received BEGIN message");
  if (marker != Marker::TinyStruct1) {
    spdlog::trace("Expected TinyStruct1 marker, but received 0x{:02x}!", std::to_underlying(marker));
    return State::Close;
  }

  Value extra;
  if (!session.decoder_.ReadValue(&extra, Value::Type::Map)) {
    spdlog::trace("Couldn't read extra fields!");
    return State::Close;
  }

  if (state != State::Idle) {
    spdlog::trace("Unexpected BEGIN command!");
    return State::Close;
  }

  DMG_ASSERT(!session.encoder_buffer_.HasData(), "There should be no data to write in this state");

  try {
    session.Configure(extra.ValueMap());
    session.BeginTransaction(extra.ValueMap());
    if (!session.encoder_.MessageSuccess({})) {
      spdlog::trace("Couldn't send success message!");
      return State::Close;
    }
    return State::Idle;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}

template <typename TSession>
State HandleCommit(TSession &session, const State state, const Marker marker) {
  spdlog::trace("Received COMMIT message");
  if (marker != Marker::TinyStruct) {
    spdlog::trace("Expected TinyStruct marker, but received 0x{:02x}!", std::to_underlying(marker));
    return State::Close;
  }

  if (state != State::Idle) {
    spdlog::trace("Unexpected COMMIT command!");
    return State::Close;
  }

  DMG_ASSERT(!session.encoder_buffer_.HasData(), "There should be no data to write in this state");

  try {
    if (!session.encoder_.MessageSuccess(session.CommitTransaction())) {
      spdlog::trace("Couldn't send success message!");
      return State::Close;
    }
    return State::Idle;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}

template <typename TSession>
State HandleRollback(TSession &session, const State state, const Marker marker) {
  if (marker != Marker::TinyStruct) {
    spdlog::trace("Expected TinyStruct marker, but received 0x{:02x}!", std::to_underlying(marker));
    return State::Close;
  }

  if (state != State::Idle) {
    spdlog::trace("Unexpected ROLLBACK command!");
    return State::Close;
  }

  DMG_ASSERT(!session.encoder_buffer_.HasData(), "There should be no data to write in this state");

  try {
    session.RollbackTransaction();
    if (!session.encoder_.MessageSuccess({})) {
      spdlog::trace("Couldn't send success message!");
      return State::Close;
    }
    return State::Idle;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}

template <typename TSession>
State HandleNoop(const State state) {
  spdlog::trace("Received NOOP message");
  return state;
}

template <typename TSession>
State HandleGoodbye(TSession &session) {
  // Deliver any responses deferred by encoder response-batching before the connection closes; the flush
  // result is moot since the SessionClosedException below closes the connection regardless.
  static_cast<void>(session.encoder_buffer_.FlushFinalized());
  throw SessionClosedException("Closing connection.");
}

template <typename TSession, int bolt_major, int bolt_minor = 0>
auto ReadDB(TSession &session) -> std::optional<std::string> {
  // The ROUTE message carries the database name differently across Bolt versions: 4.3 sends it as a standalone
  // string field, while 4.4+ (and all of 5.x) moved it inside the trailing `extra` map. The third struct field
  // must be consumed regardless so the decoder stays aligned, hence the explicit branch per layout.
  if constexpr (bolt_major == 5 || (bolt_major == 4 && bolt_minor >= 4)) {
    Value extra;
    if (!session.decoder_.ReadValue(&extra, Value::Type::Map)) {
      spdlog::trace("Couldn't read extra field!");
      return std::nullopt;
    }
    auto const extra_map = extra.ValueMap();
    auto const db_it = extra_map.find("db");
    if (db_it == extra_map.end() || !db_it->second.IsString()) {
      spdlog::trace("Couldn't read db field inside extra!");
      return std::nullopt;
    }
    return db_it->second.ValueString();
  }
  if constexpr (bolt_major == 4 && bolt_minor == 3) {
    Value val_db;
    if (!session.decoder_.ReadValue(&val_db, Value::Type::String)) {
      spdlog::trace("Couldn't read db field!");
      return std::nullopt;
    }
    return val_db.ValueString();
  }
  return std::nullopt;
}

template <typename TSession, int bolt_major, int bolt_minor = 0>
State HandleRoute(TSession &session, const Marker marker) {
  spdlog::trace("Received ROUTE message");
  if (marker != Marker::TinyStruct3) {
    spdlog::trace("Expected TinyStruct3 marker, but received 0x{:02x}!", std::to_underlying(marker));
    return State::Close;
  }
  Value routing;
  if (!session.decoder_.ReadValue(&routing, Value::Type::Map)) {
    spdlog::trace("Couldn't read routing field!");
    return State::Close;
  }

  Value bookmarks;
  if (!session.decoder_.ReadValue(&bookmarks, Value::Type::List)) {
    spdlog::trace("Couldn't read bookmarks field!");
    return State::Close;
  }

  auto const db = ReadDB<TSession, bolt_major, bolt_minor>(session);

#ifdef MG_ENTERPRISE
  try {
    if (auto res = session.Route(routing.ValueMap(), bookmarks.ValueList(), db, {});
        !session.encoder_.MessageSuccess(std::move(res))) {
      spdlog::trace("Couldn't send result of routing!");
      return State::Close;
    }
    return State::Idle;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }

#else
  // Deliver any responses deferred earlier in this burst before the FAILURE, rather than discarding them.
  static_cast<void>(session.encoder_buffer_.FlushFinalized());
  bool fail_sent =
      session.encoder_.MessageFailure({{"code", "66"}, {"message", "Route message is not supported in Memgraph!"}});
  if (!fail_sent) {
    spdlog::trace("Couldn't send failure message!");
    return State::Close;
  }
  return State::Error;
#endif
}

template <typename TSession>
State HandleLogOff(TSession &session) {
  try {
    session.LogOff();
    if (!session.encoder_.MessageSuccess({})) {
      spdlog::trace("Couldn't send success message!");
      return State::Close;
    }
    return State::Init;
  } catch (const std::exception &e) {
    return HandleFailure(session, e);
  }
}
}  // namespace memgraph::communication::bolt
