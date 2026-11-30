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

#include "utils/scheduler.hpp"

#include <algorithm>
#include <charconv>
#include <ctime>
#include <optional>
#include <ranges>
#include <sstream>
#include <utility>
#include <vector>

#include "croncpp.h"
#include "utils/logging.hpp"
#include "utils/string.hpp"
#include "utils/synchronized.hpp"
#include "utils/temporal.hpp"
#include "utils/thread.hpp"
#include "utils/variant_helpers.hpp"

namespace memgraph::utils {

/**
 * @param pause - Duration between two function executions. If function is
 * still running when it should be ran again, it will run right after it
 * finishes its previous run.
 * @param f - Function
 * @Tparam TRep underlying arithmetic type in duration
 * @Tparam TPeriod duration in seconds between two ticks
 * @throw std::system_error if thread could not be started.
 * @throw std::bad_alloc
 */
void Scheduler::Run(const std::string &service_name, const std::function<void()> &f) {
  // stop any running thread
  thread_.request_stop();

  // Thread setup
  thread_ = std::jthread([this, f = f, service_name = service_name](std::stop_token token) mutable {
    ThreadRun(std::move(service_name), std::move(f), token);
  });
}

void Scheduler::SetInterval(const SchedulerInterval &setup) {
  if (!setup) {  // Un-setup; let the scheduler wait till infinity
    *find_next_.Lock() = [](auto && /* unused */, bool /* unused */) { return time_point::max(); };
    return;
  }
  setup.Execute(utils::Overloaded{
      [this](std::chrono::milliseconds pause, std::optional<std::chrono::system_clock::time_point> start_time) {
        SetInterval_(pause, start_time);
      },
      [this](std::string_view cron) { SetInterval_(cron); }});
}

void Scheduler::SetInterval_(std::chrono::milliseconds pause,
                             std::optional<std::chrono::system_clock::time_point> start_time) {
  DMG_ASSERT(pause > std::chrono::milliseconds(0), "Pause is invalid. Expected > 0, got {}.", pause.count());

  // Setup
  std::chrono::system_clock::time_point next_execution;
  const auto now = std::chrono::system_clock::now();
  if (start_time) {
    while (*start_time < now) *start_time += pause;
    next_execution = *start_time;
  } else {
    next_execution = now;
  }

  // Function to calculate next
  *find_next_.Lock() = [=](const auto &now, const bool incr) mutable {
    if (!incr) return std::max(now, next_execution);
    if (now > next_execution) {
      next_execution += pause;
      // If multiple periods are missed, execute as soon as possible once
      const auto delta = now - next_execution;
      const int n_periods = delta / pause;
      next_execution += n_periods * pause;  // Closest previous execution
    }
    return next_execution;
  };
}

namespace {
auto NextCronFire(cron::cronexpr const &cron, std::chrono::system_clock::time_point now)
    -> std::chrono::system_clock::time_point {
  // Hack to force the mktime to reinterpret the time as is in the system tz
  const auto in_system_tz = [](std::tm value) {
    value.tm_gmtoff = 0;
    value.tm_isdst = -1;
    value.tm_zone = nullptr;
    return value;
  };

  auto tm_cursor = in_system_tz(LocalDateTime{now}.tm());

  // A repeated hour can map the calendar time a cron names to an instant already gone, which the
  // worker would not wait for. Each match is later in calendar terms, so the search ends.
  while (true) {
    const auto tm_next = cron::cron_next(cron, tm_cursor);
    if (tm_next.tm_mday == 0) {
      // croncpp reports no match by returning a zeroed tm, and no calendar time has a zeroth
      // day. Every other field being zero too is what makes the one field safe to test on, so a
      // release that reported no match some other way stops here rather than passing it off as a
      // date.
      DMG_ASSERT(tm_next.tm_mon == 0 && tm_next.tm_year == 0 && tm_next.tm_hour == 0 && tm_next.tm_min == 0 &&
                     tm_next.tm_sec == 0,
                 "croncpp reported no next match for a cron expression in an unrecognised shape");
      return std::chrono::system_clock::time_point::max();
    }
    const auto next = LocalDateTime{tm_next}.us_since_epoch_;
    if (next > now) return next;
    // cron_next normalises its answer through mktime, which fills in the fields cleared above.
    tm_cursor = in_system_tz(tm_next);
  }
}

// The smallest distance between two set bits, counting the wrap from the last back to the first.
std::optional<std::size_t> ShortestGap(std::string_view bits) {
  auto const set = std::views::iota(0UZ, bits.size()) | std::views::filter([bits](auto i) { return bits[i] == '1'; }) |
                   std::ranges::to<std::vector>();
  if (set.size() < 2) return std::nullopt;
  auto gap = bits.size() - set.back() + set.front();
  for (auto const [lhs, rhs] : set | std::views::pairwise) gap = std::min(gap, rhs - lhs);
  return gap;
}
}  // namespace

void Scheduler::SetInterval_(std::string_view cron_expr) {
  *find_next_.Lock() = [cron = cron::make_cron(cron_expr)](const auto &now, bool /* unused */) -> time_point {
    return NextCronFire(cron, now);
  };
}

SchedulerInterval::SchedulerInterval(std::string str) {
  str = utils::Trim(str);
  if (str.empty()) return;  // Default period_or_cron -> evaluates to false

  // A plain number is a period in seconds. Checked first and without exceptions: this runs for every
  // scheduler on startup, and probing the cron parser with a period would throw as control flow.
  auto const *begin = str.data() + (str.front() == '+' ? 1 : 0);
  auto const *end = str.data() + str.size();
  if (int64_t seconds{0};
      begin != end && std::from_chars(begin, end, seconds) == std::from_chars_result{.ptr = end, .ec = std::errc{}}) {
    period_or_cron = PeriodStartTime{std::chrono::seconds(seconds), std::nullopt};
    return;
  }

#ifdef MG_ENTERPRISE
  try {
    (void)cron::make_cron(str);
    period_or_cron = str;
    return;
  } catch (cron::bad_cronexpr & /* unused */) {
    // Not a cron expression either; fatal below.
  }
#endif
  LOG_FATAL("Scheduler setup not an interval or cron expression");
}

SchedulerInterval::operator bool() const {
  return std::visit(
      utils::Overloaded{[](const PeriodStartTime &pst) { return pst.period != std::chrono::milliseconds(0); },
                        [](const std::string &cron) { return !cron.empty(); }},
      period_or_cron);
}

SchedulerInterval SchedulerInterval::AsPeriod(std::chrono::system_clock::time_point now) const {
  using namespace std::chrono_literals;
  auto const *cron_expr = std::get_if<std::string>(&period_or_cron);
  if (!cron_expr) return *this;
  auto const cron = cron::make_cron(*cron_expr);
  auto const next = NextCronFire(cron, now);
  if (next == std::chrono::system_clock::time_point::max()) return {};

  // cron::to_string lists the parsed fields as bit strings, seconds first.
  std::istringstream fields{cron::to_string(cron)};
  std::string seconds;
  std::string minutes;
  std::string hours;
  fields >> seconds >> minutes >> hours;
  for (auto const &[bits, unit] : {std::pair{std::string_view{seconds}, 1s}, {minutes, 1min}, {hours, 1h}}) {
    if (auto const gap = ShortestGap(bits)) return SchedulerInterval{*gap * unit, next};
  }
  return SchedulerInterval{24h, next};
}

// Checking stop_possible() is necessary because otherwise calling IsRunning
// on a non-started Scheduler would return true.
bool Scheduler::IsRunning() {
  const auto token = thread_.get_stop_token();
  return token.stop_possible() && !token.stop_requested();
}

void Scheduler::SpinOnce() {
  {
    auto lk = std::unique_lock{mutex_};
    spin_once_ = true;
  }
  condition_variable_.notify_one();
}

void Scheduler::ThreadRun(std::string service_name, std::function<void()> f, std::stop_token token) {
  utils::ThreadSetName(service_name);

  while (true) {
    // First wait then execute the function. We do that in that order
    // because most of the schedulers are started at the beginning of the
    // program and there is probably no work to do in scheduled function at
    // the start of the program. Since Server will log some messages on
    // the program start we let him log first and we make sure by first
    // waiting that function f will not log before it.
    // Check for pause also.
    const auto now = std::chrono::system_clock::now();
    time_point next{};
    {
      auto find_locked = find_next_.Lock();
      DMG_ASSERT(*find_locked, "Scheduler not setup properly");
      next = find_locked->operator()(now, true);
    }

    {
      auto lk = std::unique_lock{mutex_};
      if (next > now) {
        condition_variable_.wait_until(lk, token, next, [&] { return spin_once_; });
      }
      if (is_paused_) {
        condition_variable_.wait(lk, token, [&] { return !is_paused_ || spin_once_; });
      }

      if (token.stop_requested()) break;
      if (spin_once_) {
        spin_once_ = false;
        continue;
      }
    }

    // An exception leaving the task would terminate the process, and the schedule outlives any one
    // execution. Computing the next time, above, is not covered.
    try {
      f();
    } catch (const std::exception &e) {
      spdlog::error("Scheduled task '{}' failed: {}", service_name, e.what());
    } catch (...) {
      spdlog::error("Scheduled task '{}' failed with an unrecognised exception", service_name);
    }
  }
}

// Concurrent threads may request stopping the scheduler. In that case only one of them will
// actually stop the scheduler, the other one won't. We need to know which one is the successful
// one so that we don't try to join thread concurrently since this could cause undefined behavior.
void Scheduler::Stop() {
  if (thread_.request_stop()) {
    {
      // Lock needs to be held when modifying cv even if atomic
      auto lk = std::unique_lock{mutex_};
      is_paused_ = false;
    }
    condition_variable_.notify_one();
    if (thread_.joinable()) thread_.join();
  }
}

// Sets atomic is_paused_ to true.
void Scheduler::Pause() {
  // Lock needs to be held when modifying cv even if atomic
  auto lk = std::unique_lock{mutex_};
  is_paused_ = true;
}

// Sets atomic is_paused_ to false and notifies thread
void Scheduler::Resume() {
  {
    // Lock needs to be held when modifying cv even if atomic
    auto lk = std::unique_lock{mutex_};
    if (!is_paused_) return;
    is_paused_ = false;
  }
  condition_variable_.notify_one();
}

}  // namespace memgraph::utils
