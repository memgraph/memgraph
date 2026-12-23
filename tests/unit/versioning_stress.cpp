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

// Multi-threaded stress tests for the shared per-branch branch storages, meant to run under TSan/ASan (races, crashes
// and invariant violations, not throughput). Every thread owns its own Interpreter (one Bolt session) on ONE database.
// VERSIONING_STRESS_SCALE (double, default 1.0, clamped to [0.05, 100]) multiplies every per-thread op count;
// VERSIONING_STRESS_SEED (default 0x5eed5eed) seeds every RNG and is printed by every test.

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <typeinfo>
#include <utility>
#include <vector>

#include <unistd.h>

#include "gtest/gtest.h"

#include "communication/bolt/v1/value.hpp"
#include "flags/general.hpp"
#include "kvstore/kvstore.hpp"
#include "license/license.hpp"
#include "query/exceptions.hpp"
#include "query/interpreter.hpp"
#include "query/interpreter_context.hpp"
#include "replication/state.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "utils/exceptions.hpp"
#include "utils/gatekeeper.hpp"
#include "utils/logging.hpp"
#include "utils/synchronized.hpp"
#include "utils/uuid.hpp"
#include "versioning/version_store.hpp"
#include "versioning_fixture.hpp"

namespace {

using BoltValue = memgraph::communication::bolt::Value;
using BoltRows = std::vector<std::vector<BoltValue>>;
using memgraph::tests::versioning_fixture::ThrownMessage;

constexpr int64_t kSeedVertices = 2000;
constexpr int64_t kSeedEdges = 6000;
// Id ranges (ids are never reused, so "committed" bookkeeping is exact):
constexpr int64_t kBranchNativeBase = 1'000'000;  // branch writer t: kBranchNativeBase * (t + 1) + k
constexpr int64_t kMainNativeBase = 50'000'000;   // main writer w:   kMainNativeBase + w * 1'000'000 + k
// Random branch writers only touch ids below kRandomIds.
constexpr int64_t kRandomIds = 1800;
// [1900, 1930): DETACH DELETEd on main after the fork and never touched on the branch, which must keep seeing them.
constexpr int64_t kMainDeleteFirst = 1900;
constexpr int64_t kMainDeleteCount = 30;
// Values: branch writers set v in [1, kMainValueBase), main writers set v >= kMainValueBase. A main value visible on
// the branch is therefore a fork-isolation violation.
constexpr int64_t kMainValueBase = 1'000'000'000;
// Two :M vertices whose `v` sum stays constant on main: a main writer moves value between them in one transaction.
constexpr int64_t kMoverStart = kMainValueBase + 1'000'000;
constexpr int64_t kMoverSum = 2 * kMoverStart;

// A number from the environment (any strtod syntax, so 0x... works); `fallback` when unset or malformed.
double EnvNumber(const char *name, double fallback) {
  const char *env = std::getenv(name);
  if (env == nullptr || *env == '\0') return fallback;
  char *end = nullptr;
  const double v = std::strtod(env, &end);
  return end == env ? fallback : v;
}

uint64_t Seed() {
  static const auto seed = static_cast<uint64_t>(std::max(0.0, EnvNumber("VERSIONING_STRESS_SEED", 0x5eed5eed)));
  return seed;
}

double Scale() {
  static const double scale = [] {
    const double v = EnvNumber("VERSIONING_STRESS_SCALE", 1.0);
    return v > 0.0 ? std::clamp(v, 0.05, 100.0) : 1.0;
  }();
  return scale;
}

int Scaled(int base) { return std::max(1, static_cast<int>(base * Scale())); }

// Threads released together by a start gate. A stuck worker cannot be joined, so Run() aborts the process (with the
// seed in the log) when they do not all finish in time instead of hanging the test.
class Workers {
 public:
  Workers() = default;
  Workers(const Workers &) = delete;
  Workers &operator=(const Workers &) = delete;

  // Reached without Run() (an earlier ASSERT): release the gate with the work cancelled, then join.
  ~Workers() {
    cancelled_.store(true, std::memory_order_relaxed);
    go_.store(true, std::memory_order_release);
    go_.notify_all();
    for (auto &t : threads_) t.join();
  }

  template <class F>
  void Spawn(F &&f) {
    threads_.emplace_back([this, fn = std::forward<F>(f)]() mutable {
      go_.wait(false, std::memory_order_acquire);
      if (!cancelled_.load(std::memory_order_relaxed)) fn();
      {
        std::lock_guard lock{mutex_};
        ++finished_;
      }
      done_.notify_all();
    });
  }

  void Run() {
    go_.store(true, std::memory_order_release);
    go_.notify_all();
    const auto limit = std::chrono::seconds(static_cast<int>(900 * std::max(1.0, Scale())));
    std::unique_lock lock{mutex_};
    if (!done_.wait_for(lock, limit, [&] { return finished_ == threads_.size(); })) {
      std::cerr << "[ STRESS ] seed=" << Seed() << " workers did not finish within " << limit.count()
                << " s (deadlock?)" << std::endl;
      std::abort();
    }
    lock.unlock();
    for (auto &t : threads_) t.join();
    threads_.clear();
  }

 private:
  std::vector<std::thread> threads_;
  std::mutex mutex_;
  std::condition_variable done_;
  size_t finished_{0};
  std::atomic<bool> go_{false};
  std::atomic<bool> cancelled_{false};
};

// Thread-safe sink for unexpected events; asserted empty from the main thread (no gtest assertions off-thread).
class FailureLog {
 public:
  void Add(std::string msg) {
    std::lock_guard lock{mutex_};
    ++count_;
    if (msgs_.size() < 40) msgs_.push_back(std::move(msg));
  }

  size_t Count() const {
    std::lock_guard lock{mutex_};
    return count_;
  }

  std::string Dump() const {
    std::lock_guard lock{mutex_};
    std::ostringstream os;
    os << "seed=" << Seed() << " " << count_ << " failure(s)";
    for (const auto &m : msgs_) os << "\n  - " << m;
    return os.str();
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> msgs_;
  size_t count_{0};
};

enum class Outcome { kOk, kConflict, kError };

struct Counters {
  std::atomic<uint64_t> ops{0};
  std::atomic<uint64_t> conflicts{0};
  std::atomic<uint64_t> errors{0};
  std::atomic<uint64_t> rollbacks{0};
};

// Runs one query on `s`; never throws. Only TransactionSerializationException is kConflict; any other error (including
// other RetryBasicException subtypes such as HintedAbortError) is kError and is logged.
Outcome Exec(InterpreterFaker &s, const std::string &query, FailureLog &log, Counters &c, std::string_view who,
             BoltRows *rows = nullptr) {
  c.ops.fetch_add(1, std::memory_order_relaxed);
  try {
    auto stream = s.Interpret(query);
    if (rows != nullptr) *rows = stream.GetResults();
    return Outcome::kOk;
  } catch (const memgraph::query::TransactionSerializationException &) {
    c.conflicts.fetch_add(1, std::memory_order_relaxed);
    return Outcome::kConflict;
  } catch (const std::exception &e) {
    c.errors.fetch_add(1, std::memory_order_relaxed);
    log.Add(std::string{who} + ": '" + query + "' threw " + typeid(e).name() + ": " + e.what());
    return Outcome::kError;
  }
}

void SwallowRollback(InterpreterFaker &s) {
  try {
    s.Interpret("ROLLBACK");
  } catch (...) {
  }
}

// One database plus its interpreter context, destroyed and rebuilt on the same directory to restart "the server".
class StressEngine {
 public:
  // `ledger_store` holds the branch ledger and must outlive the engine, so a restart finds the branches again.
  StressEngine(const std::filesystem::path &directory, bool narrowing, memgraph::kvstore::KVStore *ledger_store,
               const memgraph::utils::UUID &uuid)
      : config_{[&] {
          memgraph::storage::Config config{};
          config.salient.uuid = uuid;
          config.durability.storage_directory = directory;
          config.experimental_versioning = true;
          config.experimental_commit_lock_narrowing = narrowing;
          config.durability.recover_on_startup = true;
          // Periodic GC must run while the workers do, so main's GC horizon is exercised against the branch's fork pin.
          config.gc.interval = std::chrono::milliseconds(10);
          config.durability.snapshot_wal_mode =
              memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL;
          config.salient.items.enable_schema_metadata = true;  // SHOW NODE_LABELS / EDGE_TYPES INFO
          return config;
        }()},
        repl_state_{memgraph::storage::ReplicationStateRootPath(config_)},
        db_gk_{config_, ledger_store, directory.filename()},
        db_{[&] {
          auto db_acc_opt = db_gk_.access();
          MG_ASSERT(db_acc_opt, "Failed to access db");
          return std::move(*db_acc_opt);
        }()},
        interpreter_context_{{},
                             nullptr,
                             nullptr,
                             nullptr,
                             &repl_state_,
                             system_state_,
                             nullptr
#ifdef MG_ENTERPRISE
                             ,
                             nullptr,
                             nullptr
#endif
        } {
  }

  ~StressEngine() {
    interpreter_context_.auth_checker = &auth_checker_;
    sessions_.clear();
  }

  StressEngine(const StressEngine &) = delete;
  StressEngine &operator=(const StressEngine &) = delete;

  // Sessions are created on the calling thread (the faker rewrites interpreter_context.auth_checker, which is not
  // synchronized) and only used from workers.
  InterpreterFaker &NewSession() {
    sessions_.push_back(std::make_unique<InterpreterFaker>(&interpreter_context_, db_));
    return *sessions_.back();
  }

  InterpreterFaker &NewBranchSession(const std::string &branch) {
    auto &s = NewSession();
    s.Interpret("USE BRANCH '" + branch + "'");
    return s;
  }

  memgraph::dbms::DatabaseAccess &db() { return db_; }

 private:
  memgraph::storage::Config config_;
  memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state_;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> db_gk_;
  memgraph::dbms::DatabaseAccess db_;
  memgraph::system::System system_state_;
  memgraph::query::AllowEverythingAuthChecker auth_checker_;
  memgraph::query::InterpreterContext interpreter_context_;
  std::vector<std::unique_ptr<InterpreterFaker>> sessions_;
};

int64_t Scalar(InterpreterFaker &s, const std::string &query) {
  auto stream = s.Interpret(query);
  EXPECT_EQ(stream.GetResults().size(), 1U) << query;
  return stream.GetResults().at(0).at(0).ValueInt();
}

}  // namespace

// Restart() rebuilds the engine on the same directory; a throwing restart fails the test (a branch must always replay).
class VersioningStressBase : public ::testing::Test {
 protected:
  virtual bool Narrowing() const { return false; }

  std::filesystem::path data_directory;
  std::filesystem::path ledger_directory;
  std::unique_ptr<memgraph::kvstore::KVStore> ledger_store;
  memgraph::utils::UUID db_uuid;
  std::unique_ptr<StressEngine> engine;

  void SetUp() override {
    memgraph::license::global_license_checker.EnableTesting();
    std::cerr << "[ STRESS ] seed=" << Seed() << std::endl;
    std::string test_name = ::testing::UnitTest::GetInstance()->current_test_info()->name();
    std::ranges::replace(test_name, '/', '_');
    data_directory = std::filesystem::temp_directory_path() /
                     ("MG_tests_unit_versioning_stress_" + std::to_string(::getpid()) + "_" + test_name);
    ledger_directory = data_directory.string() + "_ledger";
    std::filesystem::remove_all(data_directory);
    std::filesystem::remove_all(ledger_directory);
    ledger_store = std::make_unique<memgraph::kvstore::KVStore>(ledger_directory);
    engine = std::make_unique<StressEngine>(data_directory, Narrowing(), ledger_store.get(), db_uuid);
  }

  void TearDown() override {
    engine.reset();
    ledger_store.reset();
    memgraph::license::global_license_checker.DisableTesting();
    std::filesystem::remove_all(data_directory);
    std::filesystem::remove_all(ledger_directory);
  }

  bool Restart() {
    engine.reset();
    try {
      engine = std::make_unique<StressEngine>(data_directory, Narrowing(), ledger_store.get(), db_uuid);
    } catch (const std::exception &e) {
      ADD_FAILURE() << "the server refused to start after a restart: " << e.what();
      return false;
    }
    return true;
  }
};

// The parameter is main's experimental_commit_lock_narrowing: branches must behave the same under both commit modes.
class VersioningStressTest : public VersioningStressBase, public ::testing::WithParamInterface<bool> {
 protected:
  bool Narrowing() const override { return GetParam(); }
};

namespace {

struct BranchPending {
  std::vector<int64_t> created;
  std::vector<int64_t> deleted;
  std::vector<int64_t> incremented;  // base ids whose `v` was incremented
  std::vector<int64_t> removed_w;    // base ids whose `w` was removed
};

struct BranchOp {
  std::string query;
  int64_t created{-1};
  int64_t deleted{-1};
  int64_t incremented{-1};
  int64_t removed_w{-1};
};

struct CommittedBranchState {
  std::mutex mutex;
  std::set<int64_t> deleted;  // base ids whose DETACH DELETE committed
  std::atomic<int64_t> created{0};
  // `SET n.v = n.v + 1` commits are serialised per vertex (first-writer-wins), so the final `v` of a surviving base
  // vertex is exactly the number of committed increments; a lost update or a resurrected older version breaks that.
  std::array<std::atomic<int64_t>, kRandomIds> increments{};
  std::array<std::atomic<bool>, kRandomIds> w_removed{};

  void Publish(const BranchPending &p) {
    created.fetch_add(static_cast<int64_t>(p.created.size()), std::memory_order_relaxed);
    for (const auto id : p.incremented) increments[static_cast<size_t>(id)].fetch_add(1, std::memory_order_relaxed);
    for (const auto id : p.removed_w) w_removed[static_cast<size_t>(id)].store(true, std::memory_order_relaxed);
    if (p.deleted.empty()) return;
    std::lock_guard lock{mutex};
    deleted.insert(p.deleted.begin(), p.deleted.end());
  }
};

BranchOp MakeBranchOp(std::mt19937_64 &rng, int tid, int64_t &next_native) {
  auto id = [&] { return static_cast<int64_t>(rng() % kRandomIds); };
  const int64_t x = id();
  const int64_t y = id();
  const int64_t val = 1 + static_cast<int64_t>(rng() % 900'000'000);
  const auto w = static_cast<int64_t>(rng() % 100'000);
  const int pick = static_cast<int>(rng() % 100);
  BranchOp op;
  if (pick < 22) {
    op.query = "MATCH (n:P {id:" + std::to_string(x) + "}) SET n.v = n.v + 1";
    op.incremented = x;
  } else if (pick < 32) {
    op.query = "MATCH (n:P {id:" + std::to_string(x) + "}) REMOVE n.w";
    op.removed_w = x;
  } else if (pick < 40) {
    op.query = "MATCH (n:P {id:" + std::to_string(x) + "}) SET n:L";
  } else if (pick < 48) {
    op.query = "MATCH (n:P {id:" + std::to_string(x) + "}) REMOVE n:L";
  } else if (pick < 60) {
    op.query = "MATCH (a:P {id:" + std::to_string(x) + "}), (b:P {id:" + std::to_string(y) +
               "}) CREATE (a)-[:R {w:" + std::to_string(w) + "}]->(b)";
  } else if (pick < 72) {
    op.query = "MATCH (:P {id:" + std::to_string(x) + "})-[r:R]->() WITH r LIMIT 1 SET r.w = " + std::to_string(w);
  } else if (pick < 80) {
    op.query = "MATCH (:P {id:" + std::to_string(x) + "})-[r:R]->() WITH r LIMIT 1 DELETE r";
  } else if (pick < 82) {
    op.query = "MATCH (n:P {id:" + std::to_string(x) + "}) DETACH DELETE n";
    op.deleted = x;
  } else if (pick < 91) {
    op.created = kBranchNativeBase * (tid + 1) + next_native++;
    op.query = "CREATE (:P {id:" + std::to_string(op.created) + ", v:" + std::to_string(val) +
               ", w:" + std::to_string(w) + "})";
  } else {
    // Native vertex + edge into the fork: the vertex is created even if the MATCHed base vertex was deleted.
    op.created = kBranchNativeBase * (tid + 1) + next_native++;
    op.query = "CREATE (n:P {id:" + std::to_string(op.created) + ", v:" + std::to_string(val) +
               ", w:" + std::to_string(w) + "}) WITH n MATCH (a:P {id:" + std::to_string(x) +
               "}) CREATE (a)-[:R {w:" + std::to_string(w) + "}]->(n)";
  }
  return op;
}

void Record(const BranchOp &op, BranchPending &p) {
  if (op.created >= 0) p.created.push_back(op.created);
  if (op.deleted >= 0) p.deleted.push_back(op.deleted);
  if (op.incremented >= 0) p.incremented.push_back(op.incremented);
  if (op.removed_w >= 0) p.removed_w.push_back(op.removed_w);
}

void BranchWriter(InterpreterFaker &s, int tid, int ops, CommittedBranchState &committed, FailureLog &log,
                  Counters &c) {
  std::mt19937_64 rng{Seed() + 100 + static_cast<uint64_t>(tid)};
  int64_t next_native = 0;
  const std::string who = "branch-writer-" + std::to_string(tid);
  for (int i = 0; i < ops; ++i) {
    if (rng() % 3 != 0) {
      auto op = MakeBranchOp(rng, tid, next_native);
      if (Exec(s, op.query, log, c, who) == Outcome::kOk) {
        BranchPending p;
        Record(op, p);
        committed.Publish(p);
      }
      continue;
    }
    if (Exec(s, "BEGIN", log, c, who) != Outcome::kOk) continue;
    BranchPending pending;
    bool failed = false;
    const int n = 1 + static_cast<int>(rng() % 3);
    for (int j = 0; j < n && !failed; ++j) {
      auto op = MakeBranchOp(rng, tid, next_native);
      if (Exec(s, op.query, log, c, who) != Outcome::kOk) {
        failed = true;
        break;
      }
      Record(op, pending);
    }
    if (failed) {
      SwallowRollback(s);
      continue;
    }
    if (rng() % 8 == 0) {
      c.rollbacks.fetch_add(1, std::memory_order_relaxed);
      if (Exec(s, "ROLLBACK", log, c, who) != Outcome::kOk) SwallowRollback(s);
      continue;
    }
    if (Exec(s, "COMMIT", log, c, who) == Outcome::kOk) {
      committed.Publish(pending);
    } else {
      SwallowRollback(s);
    }
  }
}

void BranchReader(InterpreterFaker &s, int tid, int iters, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 200 + static_cast<uint64_t>(tid)};
  const std::string who = "branch-reader-" + std::to_string(tid);
  BoltRows rows;
  for (int i = 0; i < iters; ++i) {
    const int64_t x = static_cast<int64_t>(rng() % kSeedVertices);
    std::string q;
    rows.clear();
    switch (rng() % 5) {
      case 0: {
        q = "MATCH (n:P {id:" + std::to_string(x) + "}) RETURN n.id, properties(n)";
        if (Exec(s, q, log, c, who, &rows) != Outcome::kOk) break;
        if (rows.size() > 1) log.Add(who + ": id lookup returned " + std::to_string(rows.size()) + " rows: " + q);
        for (const auto &r : rows) {
          if (!r[0].IsInt() || r[0].ValueInt() != x) log.Add(who + ": wrong/missing id for " + q);
          if (!r[1].ValueMap().contains("id")) log.Add(who + ": properties(n) lacks `id` for " + q);
        }
        break;
      }
      case 1: {
        q = "MATCH (n:L) RETURN n.id LIMIT 100";
        if (Exec(s, q, log, c, who, &rows) != Outcome::kOk) break;
        for (const auto &r : rows) {
          if (!r[0].IsInt()) log.Add(who + ": :L vertex without id: " + q);
        }
        break;
      }
      case 2: {
        q = "MATCH (n:P {id:" + std::to_string(x) + "})-[r:R]->(m) RETURN n.id, m.id, r.w";
        if (Exec(s, q, log, c, who, &rows) != Outcome::kOk) break;
        for (const auto &r : rows) {
          if (!r[0].IsInt() || r[0].ValueInt() != x) log.Add(who + ": wrong source id for " + q);
          if (!r[1].IsInt()) log.Add(who + ": expand reached a vertex without `id`: " + q);
          if (!r[2].IsInt()) log.Add(who + ": expanded edge lost its `w`: " + q);
        }
        break;
      }
      case 3: {
        q = "MATCH (n:P) WHERE n.id IS NULL RETURN count(*)";
        if (Exec(s, q, log, c, who, &rows) == Outcome::kOk && (rows.size() != 1 || rows[0][0].ValueInt() != 0)) {
          log.Add(who + ": a branch vertex without `id` is visible");
        }
        break;
      }
      default: {  // fork isolation: no main value may ever be visible on the branch
        q = "MATCH (n:P {id:" + std::to_string(x) + "}) RETURN n.v";
        if (Exec(s, q, log, c, who, &rows) != Outcome::kOk) break;
        for (const auto &r : rows) {
          if (r[0].IsInt() && r[0].ValueInt() >= kMainValueBase) {
            log.Add(who + ": main-writer value leaked into the branch: " + q);
          }
        }
        break;
      }
    }
  }
}

struct MainBookkeeping {
  std::map<int64_t, int64_t> last_v;  // seeded id -> last committed v (single writer per id)
  std::vector<int64_t> seeded_deleted;
  int64_t created = 0;
  int64_t deleted = 0;
};

bool InMainDeleteRange(int64_t id) { return id >= kMainDeleteFirst && id < kMainDeleteFirst + kMainDeleteCount; }

// The seed edge i runs from i % kSeedVertices to (i * 7 + 13) % kSeedVertices.
std::pair<int64_t, int64_t> SeedEdgeEnds(int64_t i) { return {i % kSeedVertices, (i * 7 + 13) % kSeedVertices}; }

// Seeded ids a main writer may SET: not the DETACH DELETE range nor its neighbours (the delete writes their edge
// lists).
std::vector<bool> MainSetAllowed() {
  std::vector<bool> allowed(kSeedVertices, true);
  for (int64_t i = 0; i < kSeedEdges; ++i) {
    const auto [a, b] = SeedEdgeEnds(i);
    if (InMainDeleteRange(a) || InMainDeleteRange(b))
      allowed[static_cast<size_t>(a)] = allowed[static_cast<size_t>(b)] = false;
  }
  return allowed;
}

// Main writers own disjoint data: seeded ids with id % 2 == w for SET, and their own native (edge-less) vertices for
// CREATE/DELETE. Writer 0 also DETACH DELETEs every fork-visible seeded vertex of the delete range (spread over its
// run, the rest at the end), so GC unlinks what the branch still reads. Therefore ANY conflict or error here is caused
// by the branch machinery.
void MainWriter(InterpreterFaker &s, int w, int ops, const std::vector<bool> &set_allowed, MainBookkeeping &book,
                FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 300 + static_cast<uint64_t>(w)};
  const std::string who = "main-writer-" + std::to_string(w);
  std::vector<int64_t> live;
  int64_t next_native = 0;
  const auto no_conflict = [&](Outcome o, std::string_view what) {
    if (o == Outcome::kConflict) log.Add(who + ": branch-caused serialization conflict on " + std::string{what});
    return o == Outcome::kOk;
  };
  const auto delete_seeded = [&] {
    const int64_t id = kMainDeleteFirst + static_cast<int64_t>(book.seeded_deleted.size());
    if (no_conflict(Exec(s, "MATCH (n:P {id:" + std::to_string(id) + "}) DETACH DELETE n", log, c, who),
                    "DETACH DELETE")) {
      book.seeded_deleted.push_back(id);
    }
  };
  const auto deletes_left = [&] {
    return w == 0 && book.seeded_deleted.size() < static_cast<size_t>(kMainDeleteCount);
  };
  for (int i = 0; i < ops; ++i) {
    const int pick = static_cast<int>(rng() % 10);
    if (i % 4 == 3 && deletes_left()) {
      delete_seeded();
    } else if (pick < 6) {
      const int64_t x = (static_cast<int64_t>(rng() % (kSeedVertices / 2))) * 2 + w;
      if (!set_allowed[static_cast<size_t>(x)]) continue;
      const int64_t v = kMainValueBase + static_cast<int64_t>(rng() % 900'000'000);
      if (no_conflict(Exec(s, "MATCH (n:P {id:" + std::to_string(x) + "}) SET n.v = " + std::to_string(v), log, c, who),
                      "SET")) {
        book.last_v[x] = v;
      }
    } else if (pick < 9 || live.empty()) {
      const int64_t id = kMainNativeBase + w * 1'000'000 + next_native++;
      if (no_conflict(Exec(s, "CREATE (:P {id:" + std::to_string(id) + ", v:0, w:0})", log, c, who), "CREATE")) {
        live.push_back(id);
        ++book.created;
      }
    } else {
      const size_t at = rng() % live.size();
      if (no_conflict(Exec(s, "MATCH (n:P {id:" + std::to_string(live[at]) + "}) DELETE n", log, c, who), "DELETE")) {
        live.erase(live.begin() + static_cast<std::ptrdiff_t>(at));
        ++book.deleted;
      }
    }
  }
  while (deletes_left()) {
    const auto before = book.seeded_deleted.size();
    delete_seeded();
    if (book.seeded_deleted.size() == before) return;  // already logged
  }
}

// Moves value between the two :M vertices in one transaction, so their sum is constant in every snapshot of main.
void MainMover(InterpreterFaker &s, int ops, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 350};
  for (int i = 0; i < ops; ++i) {
    const auto d = std::to_string(static_cast<int64_t>(rng() % 2001) - 1000);
    const auto o =
        Exec(s, "MATCH (a:M {id:0}), (b:M {id:1}) SET a.v = a.v + " + d + ", b.v = b.v - " + d, log, c, "mover");
    if (o == Outcome::kConflict) log.Add("mover: branch-caused serialization conflict on main");
  }
}

// Runs `query`; true on success. A failure whose message contains `refusal` is the expected refusal (false, not
// logged); any other failure is logged.
bool TryStep(InterpreterFaker &s, const std::string &query, std::string_view refusal, FailureLog &log, Counters &c,
             std::string_view who) {
  c.ops.fetch_add(1, std::memory_order_relaxed);
  try {
    s.Interpret(query);
    return true;
  } catch (const std::exception &e) {
    if (refusal.empty() || std::string_view{e.what()}.find(refusal) == std::string_view::npos) {
      c.errors.fetch_add(1, std::memory_order_relaxed);
      log.Add(std::string{who} + ": '" + query + "' threw " + typeid(e).name() + ": " + e.what());
    }
    return false;
  }
}

// Two sessions run the same lifecycle on the same branch names, in lock step (barriers; a step that fails is logged and
// the protocol goes on, so a failure never deadlocks the pair): both CREATE (exactly one wins), both USE it, the
// winner writes, both leave and both DROP (exactly one wins).
struct LifecycleRace {
  explicit LifecycleRace(int iters) : created(static_cast<size_t>(iters)), dropped(static_cast<size_t>(iters)) {}

  std::barrier<> sync{2};
  std::vector<std::atomic<int>> created, dropped;
};

void Lifecycle(InterpreterFaker &s, int self, int iters, LifecycleRace &race, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 400};  // both threads draw the same stream; only the creator writes
  const std::string who = "lifecycle-" + std::to_string(self);
  for (int i = 0; i < iters; ++i) {
    const auto at = static_cast<size_t>(i);
    const std::string name = "tmp" + std::to_string(i);
    const std::string quoted = "'" + name + "'";
    race.sync.arrive_and_wait();
    const bool creator = TryStep(s, "CREATE BRANCH " + quoted, "already exists", log, c, who);
    if (creator) race.created[at].fetch_add(1, std::memory_order_relaxed);
    race.sync.arrive_and_wait();
    if (self == 0 && race.created[at].load() != 1) {
      log.Add(who + ": " + std::to_string(race.created[at].load()) + " CREATE BRANCH " + quoted + " won the race");
    }
    TryStep(s, "USE BRANCH " + quoted, "", log, c, who);
    race.sync.arrive_and_wait();
    if (creator) {
      auto step = [&](const std::string &q) { return Exec(s, q, log, c, who) == Outcome::kOk; };
      const int writes = 2 + static_cast<int>(rng() % 6);
      for (int j = 0; j < writes; ++j) {
        const auto x = static_cast<int64_t>(rng() % kSeedVertices);
        step("MATCH (n:P {id:" + std::to_string(x) + "}) SET n.v = " + std::to_string(j + 1) + ", n:L");
      }
      step("CREATE (:P {id:-" + std::to_string(i + 1) + ", v:1, w:1})");
      BoltRows rows;
      if (Exec(s, "MATCH (n:P) WHERE n.id < 0 RETURN count(*)", log, c, who, &rows) == Outcome::kOk &&
          (rows.size() != 1 || rows[0][0].ValueInt() != 1)) {
        log.Add(who + ": tmp branch native vertex count != 1 (another tmp's writes leaked in?)");
      }
      // tmp forks main, so branch b's natives must not be visible (main natives, >= kMainNativeBase, legitimately are).
      if (Exec(s,
               "MATCH (n:P) WHERE n.id >= " + std::to_string(kBranchNativeBase) + " AND n.id < " +
                   std::to_string(kMainNativeBase) + " RETURN count(*)",
               log,
               c,
               who,
               &rows) == Outcome::kOk &&
          (rows.size() != 1 || rows[0][0].ValueInt() != 0)) {
        log.Add(who + ": branch b's native vertices leaked into tmp");
      }
      // tmp is a consistent cut of main: the mover's transactions are all-or-nothing in it.
      if (Exec(s, "MATCH (m:M) RETURN sum(m.v)", log, c, who, &rows) == Outcome::kOk &&
          (rows.size() != 1 || rows[0][0].ValueInt() != kMoverSum)) {
        log.Add(who + ": tmp forked main mid-transaction: the :M sum is not " + std::to_string(kMoverSum));
      }
    }
    race.sync.arrive_and_wait();
    TryStep(s, "USE BRANCH 'main'", "", log, c, who);
    race.sync.arrive_and_wait();
    if (TryStep(s, "DROP BRANCH " + quoted, "does not exist", log, c, who)) {
      race.dropped[at].fetch_add(1, std::memory_order_relaxed);
    }
    race.sync.arrive_and_wait();
    if (self == 0 && race.dropped[at].load() != 1) {
      log.Add(who + ": " + std::to_string(race.dropped[at].load()) + " DROP BRANCH " + quoted + " won the race");
    }
  }
}

void SeedMain(InterpreterFaker &s) {
  s.Interpret("CREATE INDEX ON :P");
  s.Interpret("CREATE INDEX ON :P(id)");
  s.Interpret("CREATE INDEX ON :L");
  s.Interpret("CREATE INDEX ON :M");
  s.Interpret("UNWIND range(0," + std::to_string(kSeedVertices - 1) + ") AS i CREATE (:P {id:i, v:0, w:i})");
  s.Interpret("UNWIND range(0," + std::to_string(kSeedEdges - 1) + ") AS i MATCH (a:P {id: i % " +
              std::to_string(kSeedVertices) + "}), (b:P {id: (i * 7 + 13) % " + std::to_string(kSeedVertices) +
              "}) CREATE (a)-[:R {w:i}]->(b)");
  s.Interpret("CREATE (:M {id:0, v:" + std::to_string(kMoverStart) + "}), (:M {id:1, v:" + std::to_string(kMoverStart) +
              "})");
}

std::vector<std::string> StateSnapshot(InterpreterFaker &s);
std::string FirstDifference(const std::vector<std::string> &want, const std::vector<std::string> &got);

}  // namespace

TEST_P(VersioningStressTest, WritersReadersMainWritersAndLifecycleChurn) {
  SeedMain(engine->NewSession());
  engine->NewSession().Interpret("CREATE BRANCH 'b'");

  constexpr int kBranchWriters = 4;
  constexpr int kBranchReaders = 2;
  constexpr int kMainWriters = 2;
  std::vector<InterpreterFaker *> bw, br, mw;
  for (int i = 0; i < kBranchWriters; ++i) bw.push_back(&engine->NewBranchSession("b"));
  for (int i = 0; i < kBranchReaders; ++i) br.push_back(&engine->NewBranchSession("b"));
  for (int i = 0; i < kMainWriters; ++i) mw.push_back(&engine->NewSession());
  auto &mover = engine->NewSession();
  std::array<InterpreterFaker *, 2> life{&engine->NewSession(), &engine->NewSession()};

  FailureLog log;
  CommittedBranchState committed;
  std::vector<MainBookkeeping> main_books(kMainWriters);
  const auto set_allowed = MainSetAllowed();
  Counters bw_c, br_c, mw_c, mover_c, life_c;
  const int writer_ops = Scaled(250);
  const int reader_ops = Scaled(300);
  const int main_ops = Scaled(300);
  const int life_iters = Scaled(8);
  const bool full_scale = Scale() >= 0.5;  // scale-dependent minimums are waived below this

  Workers workers;
  for (int i = 0; i < kBranchWriters; ++i) {
    workers.Spawn([&, i] { BranchWriter(*bw[i], i, writer_ops, committed, log, bw_c); });
  }
  for (int i = 0; i < kBranchReaders; ++i) {
    workers.Spawn([&, i] { BranchReader(*br[i], i, reader_ops, log, br_c); });
  }
  for (int i = 0; i < kMainWriters; ++i) {
    workers.Spawn([&, i] { MainWriter(*mw[i], i, main_ops, set_allowed, main_books[i], log, mw_c); });
  }
  workers.Spawn([&] { MainMover(mover, main_ops, log, mover_c); });
  LifecycleRace race{life_iters};
  for (int i = 0; i < 2; ++i) workers.Spawn([&, i] { Lifecycle(*life[i], i, life_iters, race, log, life_c); });
  workers.Run();

  std::cerr << "[ STRESS ] scale=" << Scale() << " branch-writers: ops=" << bw_c.ops << " conflicts=" << bw_c.conflicts
            << " rollbacks=" << bw_c.rollbacks << " committed-created=" << committed.created
            << " committed-deleted=" << committed.deleted.size() << " | readers: ops=" << br_c.ops
            << " conflicts=" << br_c.conflicts << " | main: ops=" << mw_c.ops << " conflicts=" << mw_c.conflicts
            << " | lifecycle: ops=" << life_c.ops << std::endl;

  ASSERT_EQ(log.Count(), 0U) << log.Dump();
  ASSERT_EQ(mw_c.conflicts.load(), 0U) << "main writers (disjoint data) must never conflict because of a branch";
  ASSERT_EQ(mw_c.errors.load(), 0U);
  ASSERT_EQ(life_c.errors.load() + life_c.conflicts.load(), 0U) << "branch lifecycle churn must always succeed";
  ASSERT_EQ(br_c.conflicts.load(), 0U) << "branch readers must never conflict";
  ASSERT_EQ(br_c.errors.load(), 0U);
  if (full_scale) {
    ASSERT_GT(committed.created.load(), 0) << "no branch-native vertex was ever committed";
    for (size_t w = 0; w < main_books.size(); ++w) {
      ASSERT_FALSE(main_books[w].last_v.empty()) << "main writer " << w << " committed no SET";
      ASSERT_GT(main_books[w].created, 0) << "main writer " << w << " committed no CREATE";
    }
  }
  ASSERT_EQ(main_books[0].seeded_deleted.size(), static_cast<size_t>(kMainDeleteCount))
      << "main must have deleted every fork-visible vertex of the delete range";

  auto &chk = engine->NewBranchSession("b");
  const int64_t deleted = static_cast<int64_t>(committed.deleted.size());
  const int64_t branch_vertices = Scalar(chk, "MATCH (n:P) RETURN count(*)");
  EXPECT_EQ(branch_vertices, kSeedVertices + committed.created - deleted)
      << "branch vertex count != seed + committed native creates - committed base deletes";
  EXPECT_EQ(Scalar(chk, "MATCH (n) WHERE NOT n:M RETURN count(*)"), branch_vertices)
      << "a vertex without :P is visible on the branch";
  {
    // Main DETACH DELETEd these after the fork while GC ran: the branch keeps them and their base out-edges, minus the
    // edges to targets its own committed deletes removed. No branch writer touches their out-edges.
    const std::string range = "n.id >= " + std::to_string(kMainDeleteFirst) + " AND n.id < " +
                              std::to_string(kMainDeleteFirst + kMainDeleteCount);
    EXPECT_EQ(Scalar(chk, "MATCH (n:P) WHERE " + range + " RETURN count(*)"), kMainDeleteCount)
        << "a vertex main deleted after the fork vanished from the branch";
    int64_t want_out = 0;
    for (int64_t i = 0; i < kSeedEdges; ++i) {
      const auto [a, b] = SeedEdgeEnds(i);
      want_out += InMainDeleteRange(a) && !committed.deleted.contains(b) ? 1 : 0;
    }
    EXPECT_EQ(Scalar(chk, "MATCH (n:P) WHERE " + range + " OPTIONAL MATCH (n)-[r:R]->() RETURN count(r)"), want_out)
        << "base out-edges of a vertex main deleted after the fork changed on the branch";
    auto rows = chk.Interpret("MATCH (m:M) RETURN m.v").GetResults();
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_TRUE(rows[0][0].ValueInt() == kMoverStart && rows[1][0].ValueInt() == kMoverStart)
        << "the branch sees main's later :M writes";
  }
  EXPECT_EQ(Scalar(chk, "MATCH (n:P) WHERE n.id >= " + std::to_string(kBranchNativeBase) + " RETURN count(*)"),
            committed.created)
      << "committed branch-native vertices missing/extra (or main natives leaked in)";
  EXPECT_EQ(Scalar(chk, "MATCH (n:P) WHERE n.v >= " + std::to_string(kMainValueBase) + " RETURN count(*)"), 0)
      << "main writes are visible on the branch";
  {
    // Last-writer oracle for the random base ids: v == number of committed increments, w removed iff a REMOVE
    // committed.
    const auto rows =
        chk.Interpret("MATCH (n:P) WHERE n.id < " + std::to_string(kRandomIds) + " RETURN n.id, n.v, n.w").GetResults();
    size_t want_rows = 0;
    for (int64_t id = 0; id < kRandomIds; ++id) want_rows += committed.deleted.contains(id) ? 0 : 1;
    EXPECT_EQ(rows.size(), want_rows);
    for (const auto &r : rows) {
      const auto id = r[0].ValueInt();
      const auto at = static_cast<size_t>(id);
      EXPECT_TRUE(r[1].IsInt() && r[1].ValueInt() == committed.increments[at].load())
          << "base vertex " << id << ": v=" << r[1] << ", committed increments=" << committed.increments[at].load();
      const bool removed = committed.w_removed[at].load();
      EXPECT_TRUE(removed ? r[2].type() == BoltValue::Type::Null : (r[2].IsInt() && r[2].ValueInt() == id))
          << "base vertex " << id << ": w=" << r[2] << ", REMOVE committed=" << removed;
    }
  }
  EXPECT_EQ(Scalar(chk, "MATCH (n:L) RETURN count(*)"),
            Scalar(chk, "MATCH (n) WITH n WHERE 'L' IN labels(n) RETURN count(*)"))
      << "label-index scan disagrees with a full scan on the branch";
  {
    std::string ids;
    for (auto id : committed.deleted) ids += (ids.empty() ? "" : ",") + std::to_string(id);
    EXPECT_EQ(Scalar(chk, "MATCH (n:P) WHERE n.id IN [" + ids + "] RETURN count(*)"), 0)
        << "vertices DETACH DELETEd by a committed branch txn are still visible";
    // Start from SURVIVING endpoints (WITH pins the order): no edge may reach a deleted vertex.
    EXPECT_EQ(Scalar(chk,
                     "MATCH (n:P) WHERE NOT n.id IN [" + ids + "] WITH n MATCH (n)-[r:R]-(m) WHERE m.id IN [" + ids +
                         "] RETURN count(r)"),
              0)
        << "a surviving vertex still has an edge to a deleted branch vertex";
  }
  EXPECT_EQ(Scalar(chk, "MATCH ()-[r:R]->() RETURN count(r)"),
            Scalar(chk, "MATCH (n) OPTIONAL MATCH (n)-[r:R]->() RETURN count(r)"))
      << "edge count differs between an edge scan and per-vertex expansion";

  auto &mchk = engine->NewSession();
  int64_t created = 0, deleted_main = 0;
  std::map<int64_t, int64_t> expected_v;
  std::set<int64_t> seeded_deleted;
  for (const auto &b : main_books) {
    created += b.created;
    deleted_main += b.deleted;
    expected_v.insert(b.last_v.begin(), b.last_v.end());
    seeded_deleted.insert(b.seeded_deleted.begin(), b.seeded_deleted.end());
  }
  int64_t main_edges = kSeedEdges;
  for (int64_t i = 0; i < kSeedEdges; ++i) {
    const auto [a, b] = SeedEdgeEnds(i);
    main_edges -= seeded_deleted.contains(a) || seeded_deleted.contains(b) ? 1 : 0;
  }
  const auto seeded_alive = kSeedVertices - static_cast<int64_t>(seeded_deleted.size());
  EXPECT_EQ(Scalar(mchk, "MATCH (n:P) RETURN count(*)"), seeded_alive + created - deleted_main)
      << "main vertex count != bookkeeping of main creates/deletes";
  EXPECT_EQ(Scalar(mchk, "MATCH ()-[r:R]->() RETURN count(r)"), main_edges) << "branch writes changed main's edges";
  EXPECT_EQ(Scalar(mchk, "MATCH (m:M) RETURN sum(m.v)"), kMoverSum) << "main lost the mover's constant sum";
  EXPECT_EQ(Scalar(mchk, "MATCH (n:L) RETURN count(*)"), 0) << "a branch label leaked to main";
  EXPECT_EQ(Scalar(mchk,
                   "MATCH (n:P) WHERE n.id < " + std::to_string(kSeedVertices) +
                       " AND (n.w IS NULL OR n.w <> n.id) RETURN count(*)"),
            0)
      << "a branch REMOVE/SET of `w` leaked to main";
  {
    // Every seeded vertex holds main's last committed `v` (0 when main never wrote it): no branch value leaked.
    auto stream = mchk.Interpret("MATCH (n:P) WHERE n.id < " + std::to_string(kSeedVertices) + " RETURN n.id, n.v");
    EXPECT_EQ(stream.GetResults().size(), static_cast<size_t>(seeded_alive));
    for (const auto &row : stream.GetResults()) {
      const auto id = row[0].ValueInt();
      const auto it = expected_v.find(id);
      const int64_t want = it == expected_v.end() ? 0 : it->second;
      if (row[1].ValueInt() != want) {
        ADD_FAILURE() << "main vertex " << id << ": v=" << row[1].ValueInt() << ", last committed main write=" << want;
        break;
      }
    }
  }

  for (int i = 0; i < life_iters; ++i) {
    EXPECT_FALSE(engine->db()->version_store()->Exists("tmp" + std::to_string(i)))
        << "tmp" << i << " survived DROP BRANCH (or churn aborted early)";
  }

  // After the churn the server restarts: exactly {b} is back (no dropped tmp branch), and b and main replay unchanged.
  const auto branch_names = [&] {
    std::vector<std::string> names;
    for (const auto &listing : engine->db()->version_store()->List()) names.push_back(listing.name);
    std::ranges::sort(names);
    return names;
  };
  ASSERT_EQ(branch_names(), std::vector<std::string>{"b"});
  const auto branch_before = StateSnapshot(chk);
  const auto main_before = StateSnapshot(mchk);
  ASSERT_TRUE(Restart());
  EXPECT_EQ(branch_names(), std::vector<std::string>{"b"}) << "the restart changed the set of branches";
  const auto branch_after = StateSnapshot(engine->NewBranchSession("b"));
  EXPECT_EQ(branch_before, branch_after) << "restart changed the branch: "
                                         << FirstDifference(branch_before, branch_after);
  EXPECT_EQ(main_before, StateSnapshot(engine->NewSession())) << "restart changed main";
}

namespace {

// Order-insensitive for lists of strings (labels(), keys()), so two reads of one vertex compare equal.
std::string Canon(const BoltValue &v) {
  using Type = BoltValue::Type;
  switch (v.type()) {
    case Type::List: {
      std::vector<std::string> parts;
      bool all_strings = true;
      for (const auto &e : v.ValueList()) {
        all_strings = all_strings && e.IsString();
        parts.push_back(Canon(e));
      }
      if (all_strings) std::ranges::sort(parts);
      std::string out = "[";
      for (const auto &p : parts) out += p + ",";
      return out + "]";
    }
    case Type::Map: {
      std::string out = "{";
      for (const auto &[k, e] : v.ValueMap()) out += k + ":" + Canon(e) + ",";
      return out + "}";
    }
    case Type::Vertex: {
      auto labels = v.ValueVertex().labels;
      std::ranges::sort(labels);
      std::string out = "(";
      for (const auto &l : labels) out += ":" + l;
      out += " {";
      for (const auto &[k, e] : v.ValueVertex().properties) out += k + ":" + Canon(e) + ",";
      return out + "})";
    }
    case Type::Edge: {
      std::string out = "[:" + v.ValueEdge().type + " {";
      for (const auto &[k, e] : v.ValueEdge().properties) out += k + ":" + Canon(e) + ",";
      return out + "}]";
    }
    default: {
      std::ostringstream os;
      os << v;
      return os.str();
    }
  }
}

std::string Canon(const std::vector<BoltValue> &row) {
  std::string out;
  for (const auto &v : row) out += Canon(v) + "|";
  return out;
}

// Every vertex and edge of the session's current branch/main as sorted canonical strings: equal snapshots mean equal
// user-visible state (ignores internal ids).
std::vector<std::string> StateSnapshot(InterpreterFaker &s) {
  std::vector<std::string> out;
  for (const auto &row : s.Interpret("MATCH (n) RETURN labels(n), properties(n)").GetResults()) {
    out.push_back("V" + Canon(row));
  }
  for (const auto &row :
       s.Interpret("MATCH (a)-[r]->(b) RETURN properties(a), properties(b), type(r), properties(r)").GetResults()) {
    out.push_back("E" + Canon(row));
  }
  std::ranges::sort(out);
  return out;
}

std::string FirstDifference(const std::vector<std::string> &want, const std::vector<std::string> &got) {
  std::vector<std::string> missing, extra;
  std::ranges::set_difference(want, got, std::back_inserter(missing));
  std::ranges::set_difference(got, want, std::back_inserter(extra));
  std::ostringstream os;
  os << "want " << want.size() << " items, got " << got.size() << "; missing " << missing.size() << ", extra "
     << extra.size();
  if (!missing.empty()) os << "; first missing: " << missing.front();
  if (!extra.empty()) os << "; first extra: " << extra.front();
  return os.str();
}

}  // namespace

// Hot base-edge hammer: many sessions concurrently write the same few base edges and their endpoints, and attach native
// edges to the same base vertices while others DETACH DELETE them.

namespace {

constexpr int64_t kHotVertices = 12;
constexpr int64_t kHotStable = 8;  // ids [0, 8) are never deleted; [8, 12) may be DETACH DELETEd
constexpr int64_t kHotEdges = kHotVertices * 3;
constexpr int64_t kRemoved = -1;  // committed "w and z removed"

int64_t HotSrc(int64_t eid) { return eid / 3; }

int64_t HotDst(int64_t eid) { return (HotSrc(eid) + 1 + 2 * (eid % 3)) % kHotVertices; }

struct NativeEdge {
  int64_t nid, src, dst;
};

// One committed write of an object: `version` is the object's own write counter after the write (every write bumps
// `ver`), `value` what it left in w/z (or v).
struct HotWrite {
  int64_t id, version, value;
};

struct HotPending {
  std::vector<HotWrite> edge_writes;
  std::vector<HotWrite> vertex_writes;
  std::vector<int64_t> deleted_edges;
  std::vector<int64_t> deleted_vertices;
  std::vector<NativeEdge> natives;
};

// What committed. Writes to one object are serialised (first-writer-wins) and each bumps the object's `ver`, so the
// committed (version -> value) map of an object is gap-free and its newest entry is exactly what must be read back:
// a lost update, a resurrected older value or a doubly committed version shows up.
struct HotCommitted {
  std::mutex mutex;
  std::array<std::map<int64_t, int64_t>, kHotEdges> edge_writes;
  std::array<std::map<int64_t, int64_t>, kHotVertices> vertex_writes;
  size_t duplicate_versions{0};
  std::set<int64_t> deleted_edges;
  std::set<int64_t> deleted_vertices;
  std::vector<NativeEdge> natives;

  HotCommitted() {
    for (auto &m : edge_writes) m.emplace(0, 0);
    for (auto &m : vertex_writes) m.emplace(0, 0);
  }

  void Publish(const HotPending &p) {
    std::lock_guard lock{mutex};
    for (const auto &w : p.edge_writes) {
      duplicate_versions += edge_writes[static_cast<size_t>(w.id)].emplace(w.version, w.value).second ? 0 : 1;
    }
    for (const auto &w : p.vertex_writes) {
      duplicate_versions += vertex_writes[static_cast<size_t>(w.id)].emplace(w.version, w.value).second ? 0 : 1;
    }
    deleted_edges.insert(p.deleted_edges.begin(), p.deleted_edges.end());
    deleted_vertices.insert(p.deleted_vertices.begin(), p.deleted_vertices.end());
    natives.insert(natives.end(), p.natives.begin(), p.natives.end());
  }
};

enum class HotKind { kEdgeSet, kEdgeRemove, kEdgeDelete, kEndpoints, kNative, kVertexDelete, kReadOut };

struct HotOp {
  HotKind kind;
  std::string query;
  int64_t eid{-1};
  int64_t a{-1};
  int64_t b{-1};
  int64_t value{0};
};

struct HotRun {
  int phase{0};
  bool deletes{true};  // deleting edges (only eid % 3 == 2, so most edges stay) and DETACH DELETE of the victim
                       // vertices [kHotStable, kHotVertices)
};

void SetupHot(InterpreterFaker &s) {
  s.Interpret("CREATE INDEX ON :H");
  s.Interpret("CREATE INDEX ON :H(id)");
  s.Interpret("CREATE EDGE INDEX ON :E(eid)");
  s.Interpret("UNWIND range(0," + std::to_string(kHotVertices - 1) + ") AS i CREATE (:H {id:i, v:0, ver:0})");
  for (int64_t e = 0; e < kHotEdges; ++e) {
    s.Interpret("MATCH (a:H {id:" + std::to_string(HotSrc(e)) + "}), (b:H {id:" + std::to_string(HotDst(e)) +
                "}) CREATE (a)-[:E {eid:" + std::to_string(e) + ", w:0, z:0, ver:0}]->(b)");
  }
  s.Interpret("CREATE BRANCH 'hot'");
}

// Delete picks are skipped (re-drawn) when the run does not delete.
template <typename NextValue>
HotOp MakeHotOp(std::mt19937_64 &rng, const HotRun &run, NextValue &&next_value) {
  const auto eid = static_cast<int64_t>(rng() % kHotEdges);
  const auto any_vertex = [&] { return static_cast<int64_t>(rng() % kHotVertices); };
  const auto eid_s = std::to_string(eid);
  int pick;
  do {
    pick = static_cast<int>(rng() % 100);
  } while (!run.deletes && ((pick >= 34 && pick < 43) || (pick >= 77 && pick < 81)));
  HotOp op;
  op.eid = eid;
  if (pick < 26) {
    op.kind = HotKind::kEdgeSet;
    op.value = next_value();
    const auto v = std::to_string(op.value);
    op.query = "MATCH ()-[r:E {eid:" + eid_s + "}]->() SET r.w = " + v + ", r.z = " + v +
               ", r.ver = r.ver + 1 RETURN r.w, r.z, r.ver";
  } else if (pick < 34) {
    op.kind = HotKind::kEdgeRemove;
    op.query = "MATCH ()-[r:E {eid:" + eid_s + "}]->() REMOVE r.w, r.z SET r.ver = r.ver + 1 RETURN r.ver";
  } else if (pick < 43) {
    op.kind = HotKind::kEdgeDelete;
    op.eid = eid - eid % 3 + 2;
    op.query = "MATCH ()-[r:E {eid:" + std::to_string(op.eid) + "}]->() DELETE r RETURN 1";
  } else if (pick < 63) {
    op.kind = HotKind::kEndpoints;
    op.value = next_value();
    const auto v = std::to_string(op.value);
    op.a = HotSrc(eid);
    op.b = HotDst(eid);
    op.query =
        "MATCH (a:H {id:" + std::to_string(op.a) + "})-[r:E {eid:" + eid_s + "}]->(b:H {id:" + std::to_string(op.b) +
        "}) SET a.v = " + v + ", b.v = " + v + ", r.w = " + v + ", r.z = " + v +
        ", a.ver = a.ver + 1, b.ver = b.ver + 1, r.ver = r.ver + 1 RETURN a.v, b.v, r.w, r.z, a.ver, b.ver, r.ver";
  } else if (pick < 77) {
    op.kind = HotKind::kNative;
    op.value = next_value();
    op.a = any_vertex();
    op.b = any_vertex();
    op.query = "MATCH (a:H {id:" + std::to_string(op.a) + "}), (b:H {id:" + std::to_string(op.b) +
               "}) CREATE (a)-[r:N {nid:" + std::to_string(op.value) + "}]->(b) RETURN r.nid";
  } else if (pick < 81) {
    op.kind = HotKind::kVertexDelete;
    op.a = kHotStable + static_cast<int64_t>(rng() % (kHotVertices - kHotStable));
    op.query = "MATCH (n:H {id:" + std::to_string(op.a) + "}) DETACH DELETE n RETURN 1";
  } else {
    op.kind = HotKind::kReadOut;
    op.a = any_vertex();
    op.query = "MATCH (a:H {id:" + std::to_string(op.a) + "})-[r:E]->(b) RETURN r.eid, r.w, r.z, b.id";
  }
  return op;
}

// Validates what one statement returned and records what it changed (only if it matched, i.e. returned a row).
void RecordHotOp(const HotOp &op, const BoltRows &rows, HotPending &p, FailureLog &log, std::string_view who) {
  const auto bad = [&](const std::string &what) { log.Add(std::string{who} + ": " + what + " in '" + op.query + "'"); };
  const auto is_value = [&](const BoltValue &v) { return v.IsInt() && v.ValueInt() == op.value; };
  switch (op.kind) {
    case HotKind::kEdgeSet:
    case HotKind::kEdgeRemove:
    case HotKind::kEdgeDelete:
    case HotKind::kEndpoints:
    case HotKind::kNative:
    case HotKind::kVertexDelete:
      if (rows.size() > 1) bad("statement matched " + std::to_string(rows.size()) + " rows (duplicated edge/vertex)");
      if (rows.size() != 1) return;
      break;
    default:
      break;
  }
  switch (op.kind) {
    case HotKind::kEdgeSet:
      if (!is_value(rows[0][0]) || !is_value(rows[0][1])) bad("read-your-writes violated");
      if (!rows[0][2].IsInt()) return bad("edge lost its `ver`");
      p.edge_writes.push_back({op.eid, rows[0][2].ValueInt(), op.value});
      break;
    case HotKind::kEdgeRemove:
      if (!rows[0][0].IsInt()) return bad("edge lost its `ver`");
      p.edge_writes.push_back({op.eid, rows[0][0].ValueInt(), kRemoved});
      break;
    case HotKind::kEdgeDelete:
      p.deleted_edges.push_back(op.eid);
      break;
    case HotKind::kEndpoints:
      for (size_t i = 0; i < 4; ++i) {
        if (!is_value(rows[0][i])) bad("read-your-writes violated");
      }
      if (!rows[0][4].IsInt() || !rows[0][5].IsInt() || !rows[0][6].IsInt()) return bad("object lost its `ver`");
      p.vertex_writes.push_back({op.a, rows[0][4].ValueInt(), op.value});
      p.vertex_writes.push_back({op.b, rows[0][5].ValueInt(), op.value});
      p.edge_writes.push_back({op.eid, rows[0][6].ValueInt(), op.value});
      break;
    case HotKind::kNative:
      if (!is_value(rows[0][0])) bad("native edge lost its nid");
      p.natives.push_back({op.value, op.a, op.b});
      break;
    case HotKind::kVertexDelete:
      p.deleted_vertices.push_back(op.a);
      break;
    case HotKind::kReadOut: {
      std::set<int64_t> seen;
      for (const auto &r : rows) {
        if (!r[0].IsInt() || !r[3].IsInt()) {
          bad("edge row without eid / neighbour id");
          continue;
        }
        const auto eid = r[0].ValueInt();
        if (eid < 0 || eid >= kHotEdges || !seen.insert(eid).second) {
          bad("bad or duplicated base edge " + std::to_string(eid));
          continue;
        }
        if (HotSrc(eid) != op.a || r[3].ValueInt() != HotDst(eid)) {
          bad("edge " + std::to_string(eid) + " reached through the wrong endpoints");
        }
        if (Canon(r[1]) != Canon(r[2])) bad("torn edge write (w != z) on edge " + std::to_string(eid));
        if (r[1].IsInt() && r[1].ValueInt() >= kMainValueBase) bad("main-writer value leaked into the branch");
      }
      break;
    }
  }
}

void HotWriter(InterpreterFaker &s, int tid, int ops, const HotRun &run, HotCommitted &committed, FailureLog &log,
               Counters &c) {
  std::mt19937_64 rng{Seed() + 600 + static_cast<uint64_t>(run.phase) * 100 + static_cast<uint64_t>(tid)};
  const std::string who = "hot-writer-" + std::to_string(tid);
  int64_t counter = 0;
  const auto next_value = [&] { return (static_cast<int64_t>(run.phase) * 16 + tid + 1) * 1'000'000 + counter++; };
  for (int i = 0; i < ops; ++i) {
    const bool explicit_txn = rng() % 3 == 0;
    const int n = explicit_txn ? 1 + static_cast<int>(rng() % 3) : 1;
    if (explicit_txn && Exec(s, "BEGIN", log, c, who) != Outcome::kOk) continue;
    HotPending pending;
    bool failed = false;
    for (int j = 0; j < n && !failed; ++j) {
      const auto op = MakeHotOp(rng, run, next_value);
      BoltRows rows;
      if (Exec(s, op.query, log, c, who, &rows) != Outcome::kOk) {
        failed = true;
        break;
      }
      RecordHotOp(op, rows, pending, log, who);
    }
    if (failed) {
      if (explicit_txn) SwallowRollback(s);
      continue;
    }
    if (explicit_txn) {
      if (rng() % 6 == 0) {
        c.rollbacks.fetch_add(1, std::memory_order_relaxed);
        if (Exec(s, "ROLLBACK", log, c, who) != Outcome::kOk) SwallowRollback(s);
        continue;
      }
      if (Exec(s, "COMMIT", log, c, who) != Outcome::kOk) {
        SwallowRollback(s);
        continue;
      }
    }
    committed.Publish(pending);
  }
}

// One snapshot-isolated read-only transaction reads the same aggregates twice with a pause in between: concurrent
// commits must not change the answer, and no edge may be counted twice.
void HotSnapshotReader(InterpreterFaker &s, int tid, int iters, const HotRun &run, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 700 + static_cast<uint64_t>(run.phase) * 100 + static_cast<uint64_t>(tid)};
  const std::string who = "hot-snapshot-reader-" + std::to_string(tid);
  const std::string edge_q =
      "MATCH ()-[r]->() RETURN count(r), count(DISTINCT r.eid), count(DISTINCT r.nid), sum(coalesce(r.w, 0))";
  const std::string vertex_q = "MATCH (n:H) RETURN count(n), sum(coalesce(n.v, 0))";
  for (int i = 0; i < iters; ++i) {
    if (Exec(s, "BEGIN", log, c, who) != Outcome::kOk) continue;
    BoltRows e1, v1, e2, v2;
    if (Exec(s, edge_q, log, c, who, &e1) != Outcome::kOk || Exec(s, vertex_q, log, c, who, &v1) != Outcome::kOk) {
      SwallowRollback(s);
      continue;
    }
    std::this_thread::sleep_for(std::chrono::microseconds(rng() % 800));
    if (Exec(s, edge_q, log, c, who, &e2) != Outcome::kOk || Exec(s, vertex_q, log, c, who, &v2) != Outcome::kOk) {
      SwallowRollback(s);
      continue;
    }
    if (e1.size() != 1 || e2.size() != 1 || v1.size() != 1 || v2.size() != 1) {
      log.Add(who + ": aggregate returned no single row");
    } else {
      if (Canon(e1[0]) != Canon(e2[0])) {
        log.Add(who + ": edge aggregates changed inside one snapshot txn: " + Canon(e1[0]) + " -> " + Canon(e2[0]));
      }
      if (Canon(v1[0]) != Canon(v2[0])) {
        log.Add(who + ": vertex aggregates changed inside one snapshot txn: " + Canon(v1[0]) + " -> " + Canon(v2[0]));
      }
      if (e1[0][0].ValueInt() != e1[0][1].ValueInt() + e1[0][2].ValueInt()) {
        log.Add(who + ": duplicated edges visible: " + Canon(e1[0]));
      }
    }
    Exec(s, "COMMIT", log, c, who);
  }
}

// Main edges/vertices of the hot graph: written on main only, concurrently, never conflicting with the branch.
void HotMainWriter(InterpreterFaker &s, int ops, const HotRun &run, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 800 + static_cast<uint64_t>(run.phase)};
  for (int i = 0; i < ops; ++i) {
    const auto value = std::to_string(kMainValueBase + static_cast<int64_t>(rng() % 900'000'000));
    const auto o = rng() % 2 == 0
                       ? Exec(s,
                              "MATCH ()-[r:E {eid:" + std::to_string(rng() % kHotEdges) + "}]->() SET r.w = " + value +
                                  ", r.z = " + value,
                              log,
                              c,
                              "hot-main-writer")
                       : Exec(s,
                              "MATCH (a:H {id:" + std::to_string(rng() % kHotVertices) + "}) SET a.v = " + value,
                              log,
                              c,
                              "hot-main-writer");
    if (o == Outcome::kConflict) log.Add("hot-main-writer: branch-caused serialization conflict on main");
  }
}

struct HotStats {
  Counters writers, readers, main;
};

// Sessions are prepared by the caller (on its thread): kHotWriters + kHotReaders on the branch, one on main.
constexpr int kHotWriters = 6;
constexpr int kHotReaders = 2;

void RunHotStress(const std::vector<InterpreterFaker *> &writers, const std::vector<InterpreterFaker *> &readers,
                  InterpreterFaker &main_writer, const HotRun &run, HotCommitted &committed, FailureLog &log,
                  HotStats &stats) {
  const int writer_ops = Scaled(800);
  Workers workers;
  for (size_t i = 0; i < writers.size(); ++i) {
    workers.Spawn(
        [&, i] { HotWriter(*writers[i], static_cast<int>(i), writer_ops, run, committed, log, stats.writers); });
  }
  for (size_t i = 0; i < readers.size(); ++i) {
    workers.Spawn(
        [&, i] { HotSnapshotReader(*readers[i], static_cast<int>(i), Scaled(150), run, log, stats.readers); });
  }
  workers.Spawn([&] { HotMainWriter(main_writer, Scaled(400), run, log, stats.main); });
  workers.Run();
  std::cerr << "[ STRESS ] hot base edges phase " << run.phase << " seed=" << Seed() << " scale=" << Scale()
            << " writers: ops=" << stats.writers.ops << " conflicts=" << stats.writers.conflicts
            << " rollbacks=" << stats.writers.rollbacks << " | snapshot readers: ops=" << stats.readers.ops
            << " | main: ops=" << stats.main.ops << std::endl;
  EXPECT_EQ(stats.main.conflicts.load(), 0U) << "main writer (disjoint from the branch) conflicted because of a branch";
  EXPECT_EQ(stats.readers.conflicts.load(), 0U) << "read-only snapshot transactions never conflict";
  EXPECT_EQ(stats.main.errors.load() + stats.readers.errors.load() + stats.writers.errors.load(), 0U);
}

// Quiescent checks against the committed bookkeeping: no lost/duplicated edge, every value committed, sane degrees.
void VerifyHotBranch(InterpreterFaker &chk, HotCommitted &c, std::string_view when) {
  SCOPED_TRACE(std::string{when});
  const auto rows_of = [&](const std::string &q) { return chk.Interpret(q).GetResults(); };
  const auto alive = [&](int64_t v) { return !c.deleted_vertices.contains(v); };

  EXPECT_EQ(c.duplicate_versions, 0U) << "two committed writes produced the same version of one object (lost update)";
  // The newest committed write of an object is exactly its final state.
  const auto expect_last_writer =
      [&](const std::map<int64_t, int64_t> &writes, const BoltValue &ver, int64_t value, const std::string &what) {
        if (!ver.IsInt()) {
          ADD_FAILURE() << what << " lost its `ver`";
          return;
        }
        EXPECT_EQ(writes.rbegin()->first, ver.ValueInt()) << what << ": last committed version != final `ver`";
        EXPECT_EQ(writes.size(), static_cast<size_t>(ver.ValueInt()) + 1) << what << ": a committed write is missing";
        const auto it = writes.find(ver.ValueInt());
        EXPECT_TRUE(it != writes.end() && it->second == value)
            << what << ": final value " << value << " != value of the last committed write";
      };

  const auto vertices = rows_of("MATCH (n:H) RETURN n.id, n.v, n.ver");
  std::set<int64_t> seen_vertices;
  for (const auto &r : vertices) {
    const auto id = r[0].ValueInt();
    EXPECT_TRUE(seen_vertices.insert(id).second) << "vertex " << id << " visible twice";
    EXPECT_TRUE(alive(id)) << "DETACH DELETEd vertex " << id << " still visible";
    EXPECT_TRUE(r[1].IsInt()) << "vertex " << id << " lost its `v`";
    expect_last_writer(c.vertex_writes[static_cast<size_t>(id)],
                       r[2],
                       r[1].IsInt() ? r[1].ValueInt() : kRemoved,
                       "vertex " + std::to_string(id));
  }
  EXPECT_EQ(vertices.size(), static_cast<size_t>(kHotVertices) - c.deleted_vertices.size());

  std::map<int64_t, std::pair<int64_t, int64_t>> base_edges;  // eid -> (src, dst)
  for (const auto &r : rows_of("MATCH (a)-[r:E]->(b) RETURN r.eid, r.w, r.z, a.id, b.id, r.ver")) {
    const auto eid = r[0].ValueInt();
    EXPECT_TRUE(base_edges.emplace(eid, std::pair{r[3].ValueInt(), r[4].ValueInt()}).second)
        << "base edge " << eid << " visible twice";
    EXPECT_EQ(Canon(r[1]), Canon(r[2])) << "torn edge " << eid;
    const int64_t w = r[1].IsInt() ? r[1].ValueInt() : kRemoved;
    expect_last_writer(c.edge_writes[static_cast<size_t>(eid)], r[5], w, "base edge " + std::to_string(eid));
  }
  size_t want_base = 0;
  for (int64_t e = 0; e < kHotEdges; ++e) {
    const bool want = !c.deleted_edges.contains(e) && alive(HotSrc(e)) && alive(HotDst(e));
    want_base += want ? 1 : 0;
    const auto it = base_edges.find(e);
    EXPECT_EQ(it != base_edges.end(), want) << "base edge " << e << (want ? " lost" : " resurrected");
    if (it != base_edges.end()) {
      EXPECT_EQ(it->second, std::pair(HotSrc(e), HotDst(e))) << "base edge " << e << " changed endpoints";
    }
  }

  std::map<int64_t, NativeEdge> want_natives;
  for (const auto &n : c.natives) {
    if (alive(n.src) && alive(n.dst)) want_natives.emplace(n.nid, n);
  }
  std::map<int64_t, std::pair<int64_t, int64_t>> got_natives;
  for (const auto &r : rows_of("MATCH (a)-[r:N]->(b) RETURN r.nid, a.id, b.id")) {
    EXPECT_TRUE(got_natives.emplace(r[0].ValueInt(), std::pair{r[1].ValueInt(), r[2].ValueInt()}).second)
        << "native edge " << r[0].ValueInt() << " visible twice";
  }
  EXPECT_EQ(got_natives.size(), want_natives.size()) << "native edges lost or kept after their endpoint was deleted";
  for (const auto &[nid, n] : want_natives) {
    const auto it = got_natives.find(nid);
    ASSERT_TRUE(it != got_natives.end()) << "committed native edge " << nid << " is missing";
    EXPECT_EQ(it->second, std::pair(n.src, n.dst)) << "native edge " << nid << " has wrong endpoints";
  }

  for (int64_t v = 0; v < kHotVertices; ++v) {
    if (!alive(v)) continue;
    int64_t want_out = 0, want_in = 0;
    for (const auto &[eid, ends] : base_edges) {
      want_out += ends.first == v ? 1 : 0;
      want_in += ends.second == v ? 1 : 0;
    }
    for (const auto &[nid, n] : want_natives) {
      want_out += n.src == v ? 1 : 0;
      want_in += n.dst == v ? 1 : 0;
    }
    const auto id = std::to_string(v);
    EXPECT_EQ(Scalar(chk, "MATCH (n:H {id:" + id + "}) OPTIONAL MATCH (n)-[r]->() RETURN count(r)"), want_out)
        << "out-degree of base vertex " << v;
    EXPECT_EQ(Scalar(chk, "MATCH (n:H {id:" + id + "}) OPTIONAL MATCH (n)<-[r]-() RETURN count(r)"), want_in)
        << "in-degree of base vertex " << v;
  }
  EXPECT_EQ(Scalar(chk, "MATCH ()-[r]->() RETURN count(r)"), static_cast<int64_t>(want_base + want_natives.size()))
      << "edge count differs from committed bookkeeping";
  EXPECT_EQ(Scalar(chk, "MATCH (n) RETURN count(*)"), static_cast<int64_t>(vertices.size()));
}

void VerifyHotMain(InterpreterFaker &mchk) {
  const auto rows = mchk.Interpret("MATCH (a)-[r:E]->(b) RETURN r.eid, r.w, r.z, a.id, b.id, r.ver").GetResults();
  ASSERT_EQ(rows.size(), static_cast<size_t>(kHotEdges)) << "main lost or gained base edges";
  for (const auto &r : rows) {
    const auto eid = r[0].ValueInt();
    EXPECT_EQ(Canon(r[1]), Canon(r[2])) << "main edge " << eid;
    EXPECT_TRUE(r[1].ValueInt() == 0 || r[1].ValueInt() >= kMainValueBase)
        << "branch value " << r[1].ValueInt() << " leaked onto main edge " << eid;
    EXPECT_EQ(r[3].ValueInt(), HotSrc(eid));
    EXPECT_EQ(r[4].ValueInt(), HotDst(eid));
    EXPECT_EQ(r[5].ValueInt(), 0) << "a branch write bumped `ver` of main edge " << eid;
  }
  EXPECT_EQ(mchk.Interpret("MATCH ()-[r:N]->() RETURN count(r)").GetResults().at(0).at(0).ValueInt(), 0)
      << "a branch-native edge leaked onto main";
  const auto vertices = mchk.Interpret("MATCH (n:H) RETURN n.id, n.v, n.ver").GetResults();
  ASSERT_EQ(vertices.size(), static_cast<size_t>(kHotVertices)) << "main lost or gained hot vertices";
  for (const auto &r : vertices) {
    EXPECT_TRUE(r[1].ValueInt() == 0 || r[1].ValueInt() >= kMainValueBase)
        << "branch value leaked onto main vertex " << r[0].ValueInt();
    EXPECT_EQ(r[2].ValueInt(), 0) << "a branch write bumped `ver` of main vertex " << r[0].ValueInt();
  }
}

}  // namespace

// Random REMOVE/SET/DELETE on a branch checked against an exact single-threaded model.

namespace {

constexpr int64_t kModelVertices = 40;
constexpr int64_t kModelEdges = 120;
constexpr std::array<std::string_view, 4> kVertexKeys{"a", "b", "c", "d"};
constexpr std::array<std::string_view, 4> kEdgeKeys{"x", "y", "z", "u"};
constexpr std::array<std::string_view, 3> kModelLabels{"A", "B", "C"};

using PropMap = std::map<std::string, int64_t>;

struct ModelVertex {
  std::set<std::string> labels;
  PropMap props;
};

struct ModelEdge {
  int64_t src, dst;
  PropMap props;
};

struct Model {
  std::map<int64_t, ModelVertex> vertices;
  std::map<int64_t, ModelEdge> edges;
};

std::string PropText(const PropMap &p) {
  std::string out = "{";
  for (const auto &[k, v] : p) out += (out.size() > 1 ? ", " : "") + k + ":" + std::to_string(v);
  return out + "}";
}

void SeedModel(InterpreterFaker &s, Model &m) {
  s.Interpret("CREATE INDEX ON :P");
  s.Interpret("CREATE INDEX ON :P(id)");
  for (const auto l : kModelLabels) s.Interpret("CREATE INDEX ON :" + std::string{l});
  s.Interpret("CREATE EDGE INDEX ON :R(x)");
  for (int64_t i = 0; i < kModelVertices; ++i) {
    ModelVertex v{{"A"}, {{"id", i}, {"a", i}, {"b", i + 1}, {"c", i + 2}, {"d", i + 3}}};
    if (i % 2 == 0) v.labels.insert("B");
    if (i % 3 == 0) v.labels.insert("C");
    std::string labels = ":P";
    for (const auto &l : v.labels) labels += ":" + l;
    s.Interpret("CREATE (" + labels + " " + PropText(v.props) + ")");
    m.vertices.emplace(i, std::move(v));
  }
  for (int64_t e = 0; e < kModelEdges; ++e) {
    const int64_t src = e % kModelVertices;
    const int64_t dst = (e * 7 + 3) % kModelVertices;
    ModelEdge edge{src, dst, {{"eid", e}, {"x", e}, {"y", e + 1}, {"z", e + 2}, {"u", e + 3}}};
    s.Interpret("MATCH (a:P {id:" + std::to_string(src) + "}), (b:P {id:" + std::to_string(dst) + "}) CREATE (a)-[:R " +
                PropText(edge.props) + "]->(b)");
    m.edges.emplace(e, std::move(edge));
  }
}

// One random property op on the entity matched by `match` (bound to `var`); `props` follows.
void RandomPropOp(InterpreterFaker &s, std::mt19937_64 &rng, const std::string &match, const std::string &var,
                  std::string_view id_key, int64_t id, const std::array<std::string_view, 4> &keys, PropMap &props) {
  const auto i = rng() % keys.size();
  const std::string k{keys[i]}, k2{keys[(i + 1 + rng() % 3) % keys.size()]};
  const auto val = static_cast<int64_t>(rng() % 100'000);
  const auto vs = std::to_string(val);
  const std::string v = match + "SET " + var;
  switch (rng() % 7) {
    case 0:
      s.Interpret(v + "." + k + " = " + vs);
      props[k] = val;
      break;
    case 1:
      s.Interpret(match + "REMOVE " + var + "." + k);
      props.erase(k);
      break;
    case 2:
      s.Interpret(v + "." + k + " = null");
      props.erase(k);
      break;
    case 3:
      s.Interpret(v + " = {" + std::string{id_key} + ":" + std::to_string(id) + ", " + k + ":" + vs + "}");
      props = {{std::string{id_key}, id}, {k, val}};
      break;
    case 4:
      s.Interpret(v + " += {" + k + ":" + vs + ", " + k2 + ":null}");
      props[k] = val;
      props.erase(k2);
      break;
    case 5:
      s.Interpret(v + "." + k + " = " + vs + " REMOVE " + var + "." + k2);
      props[k] = val;
      props.erase(k2);
      break;
    default:
      s.Interpret(match + "REMOVE " + var + "." + k + ", " + var + "." + k2);
      props.erase(k);
      props.erase(k2);
      break;
  }
}

// One random removal/overwrite/delete on the branch; the model follows. Single-threaded (no conflicts), so exact.
void RandomModelOp(InterpreterFaker &s, Model &m, std::mt19937_64 &rng) {
  if (m.vertices.empty() || m.edges.empty()) return;
  const auto op = rng() % 10;
  if (op < 7) {
    auto it = std::next(m.vertices.begin(), static_cast<std::ptrdiff_t>(rng() % m.vertices.size()));
    auto &[x, v] = *it;
    const std::string match = "MATCH (n:P {id:" + std::to_string(x) + "}) ";
    const std::string label{kModelLabels[rng() % kModelLabels.size()]};
    if (op < 4) {
      RandomPropOp(s, rng, match, "n", "id", x, kVertexKeys, v.props);
    } else if (op < 6) {
      const bool add = rng() % 2 == 0;
      s.Interpret(match + (add ? "SET n:" : "REMOVE n:") + label);
      if (add)
        v.labels.insert(label);
      else
        v.labels.erase(label);
    } else if (rng() % 4 == 0) {
      s.Interpret(match + "DETACH DELETE n");
      std::erase_if(m.edges, [&, id = x](const auto &e) { return e.second.src == id || e.second.dst == id; });
      m.vertices.erase(it);
    }
    return;
  }
  auto it = std::next(m.edges.begin(), static_cast<std::ptrdiff_t>(rng() % m.edges.size()));
  const std::string match = "MATCH ()-[r:R {eid:" + std::to_string(it->first) + "}]->() ";
  if (op == 9 && rng() % 2 == 0) {
    s.Interpret(match + "DELETE r");
    m.edges.erase(it);
  } else {
    RandomPropOp(s, rng, match, "r", "eid", it->first, kEdgeKeys, it->second.props);
  }
}

std::set<std::string> NameSet(const std::vector<BoltValue> &list) {
  std::set<std::string> out;
  for (const auto &e : list) out.insert(e.IsString() ? e.ValueString() : "<non-string>");
  return out;
}

std::set<std::string> KeySet(const PropMap &p) {
  std::set<std::string> out;
  for (const auto &[k, v] : p) out.insert(k);
  return out;
}

PropMap Ints(const memgraph::communication::bolt::map_t &props) {
  PropMap out;
  for (const auto &[k, v] : props) {
    EXPECT_TRUE(v.IsInt()) << "property " << k << " is not an int";
    if (v.IsInt()) out.emplace(k, v.ValueInt());
  }
  return out;
}

// The branch seen through vertex/edge RETURN, labels(), keys(), properties(), degrees and index scans equals the model.
void CheckModel(InterpreterFaker &s, const Model &m, std::string_view when) {
  SCOPED_TRACE(std::string{when});
  const auto rows_of = [&](const std::string &q) { return s.Interpret(q).GetResults(); };
  const auto vrows = rows_of("MATCH (n:P) RETURN n, labels(n), keys(n), properties(n)");
  EXPECT_EQ(vrows.size(), m.vertices.size());
  EXPECT_EQ(Scalar(s, "MATCH (n) RETURN count(*)"), static_cast<int64_t>(m.vertices.size()));
  std::set<int64_t> seen;
  for (const auto &row : vrows) {
    const auto &vertex = row[0].ValueVertex();
    const auto props = Ints(vertex.properties);
    const auto id = props.contains("id") ? props.at("id") : -1;
    const auto it = m.vertices.find(id);
    if (it == m.vertices.end() || !seen.insert(id).second) {
      ADD_FAILURE() << "deleted or duplicated vertex " << id << " is visible";
      continue;
    }
    const auto &mv = it->second;
    const std::string tag = "vertex " + std::to_string(id);
    std::set<std::string> labels{vertex.labels.begin(), vertex.labels.end()};
    labels.erase("P");
    EXPECT_EQ(props, mv.props) << tag << " RETURN n";
    EXPECT_EQ(labels, mv.labels) << tag << " RETURN n labels";
    labels = NameSet(row[1].ValueList());
    labels.erase("P");
    EXPECT_EQ(labels, mv.labels) << tag << " labels()";
    EXPECT_EQ(NameSet(row[2].ValueList()), KeySet(mv.props)) << tag << " keys()";
    EXPECT_EQ(Ints(row[3].ValueMap()), mv.props) << tag << " properties()";
  }

  const auto erows = rows_of("MATCH (a)-[r:R]->(b) RETURN r, keys(r), a.id, b.id");
  EXPECT_EQ(erows.size(), m.edges.size());
  std::set<int64_t> seen_edges;
  for (const auto &row : erows) {
    const auto props = Ints(row[0].ValueEdge().properties);
    const auto eid = props.contains("eid") ? props.at("eid") : -1;
    const auto it = m.edges.find(eid);
    if (it == m.edges.end() || !seen_edges.insert(eid).second) {
      ADD_FAILURE() << "deleted or duplicated edge " << eid << " is visible";
      continue;
    }
    EXPECT_EQ(props, it->second.props) << "edge " << eid << " RETURN r";
    EXPECT_EQ(NameSet(row[1].ValueList()), KeySet(it->second.props)) << "edge " << eid << " keys()";
    EXPECT_TRUE(row[2].ValueInt() == it->second.src && row[3].ValueInt() == it->second.dst)
        << "edge " << eid << " has wrong endpoints";
  }

  for (const bool out : {true, false}) {
    std::map<int64_t, int64_t> want, got;
    for (const auto &[id, v] : m.vertices) want[id] = 0;
    for (const auto &[eid, e] : m.edges) ++want[out ? e.src : e.dst];
    const std::string expand = out ? "(n)-[r]->()" : "(n)<-[r]-()";
    for (const auto &row : rows_of("MATCH (n:P) OPTIONAL MATCH " + expand + " RETURN n.id, count(r)")) {
      got[row[0].ValueInt()] = row[1].ValueInt();
    }
    EXPECT_EQ(got, want) << "degrees via " << expand;
  }

  const auto ids_of = [&](const std::string &q) {
    std::set<int64_t> out;
    for (const auto &row : rows_of(q)) out.insert(row[0].ValueInt());
    return out;
  };
  for (const auto label : kModelLabels) {
    std::set<int64_t> want;
    for (const auto &[id, v] : m.vertices) {
      if (v.labels.contains(std::string{label})) want.insert(id);
    }
    EXPECT_EQ(ids_of("MATCH (n:" + std::string{label} + ") RETURN n.id"), want) << "label scan :" << label;
  }
  for (const auto key : kVertexKeys) {
    std::set<int64_t> want;
    for (const auto &[id, v] : m.vertices) {
      if (!v.props.contains(std::string{key})) want.insert(id);
    }
    EXPECT_EQ(ids_of("MATCH (n:P) WHERE n." + std::string{key} + " IS NULL RETURN n.id"), want)
        << "IS NULL filter on n." << key;
  }
  int64_t want_x = 0;
  for (const auto &[eid, e] : m.edges) want_x += e.props.contains("x") ? 1 : 0;
  EXPECT_EQ(Scalar(s, "MATCH ()-[r:R]->() WHERE r.x IS NOT NULL RETURN count(r)"), want_x) << "edge index :R(x)";
}

}  // namespace

// Single-threaded: the commit-lock mode does not matter, so it runs once.
TEST_F(VersioningStressBase, RandomRemovalsAndDeletesMatchAModelAcrossARestart) {
  Model model;
  SeedModel(engine->NewSession(), model);
  engine->NewSession().Interpret("CREATE BRANCH 'model'");

  const int total_ops = Scaled(400);
  constexpr int kCheckEvery = 25;
  std::mt19937_64 rng{Seed() + 900};
  auto *branch = &engine->NewBranchSession("model");
  auto *main_session = &engine->NewSession();
  const auto main_before = StateSnapshot(*main_session);
  ASSERT_EQ(main_before.size(), static_cast<size_t>(kModelVertices + kModelEdges));

  const auto check_all = [&](std::string_view when) {
    CheckModel(*branch, model, when);
    const auto main_now = StateSnapshot(*main_session);
    EXPECT_EQ(main_now, main_before) << when << ": main changed: " << FirstDifference(main_before, main_now);
  };
  check_all("after the fork");
  for (int i = 0; i < total_ops && !HasFailure(); ++i) {
    RandomModelOp(*branch, model, rng);
    if ((i + 1) % kCheckEvery == 0) check_all("after op " + std::to_string(i + 1));
    if (i + 1 == total_ops / 2) {
      const auto branch_before = StateSnapshot(*branch);
      ASSERT_TRUE(Restart());
      branch = &engine->NewBranchSession("model");
      main_session = &engine->NewSession();
      const auto branch_after = StateSnapshot(*branch);
      ASSERT_EQ(branch_before, branch_after)
          << "restart changed the branch: " << FirstDifference(branch_before, branch_after);
      check_all("after the restart");
    }
  }
  check_all("at the end");
  std::cerr << "[ STRESS ] removal model seed=" << Seed() << " ops=" << total_ops
            << " live vertices=" << model.vertices.size() << " live edges=" << model.edges.size() << std::endl;
  ASSERT_GE(model.vertices.size(), 10U) << "the workload deleted nearly everything: the checks became vacuous";
}

TEST_P(VersioningStressTest, HotBaseEdgesWithEndpointDeletesSurviveRestarts) {
  SetupHot(engine->NewSession());
  HotCommitted committed;
  FailureLog log;

  constexpr int kPhases = 2;
  for (int phase = 0; phase < kPhases; ++phase) {
    std::vector<InterpreterFaker *> writers, readers;
    for (int i = 0; i < kHotWriters; ++i) writers.push_back(&engine->NewBranchSession("hot"));
    for (int i = 0; i < kHotReaders; ++i) readers.push_back(&engine->NewBranchSession("hot"));
    auto &main_writer = engine->NewSession();

    // Deletes only in phase 0 (afterwards the victims are gone).
    const HotRun run{.phase = phase, .deletes = phase == 0};
    HotStats stats;
    RunHotStress(writers, readers, main_writer, run, committed, log, stats);
    ASSERT_EQ(log.Count(), 0U) << log.Dump();
    if (phase == 0) {
      ASSERT_FALSE(committed.deleted_vertices.empty()) << "no endpoint DETACH DELETE committed: workload is vacuous";
      ASSERT_FALSE(committed.deleted_edges.empty()) << "no base-edge DELETE committed: workload is vacuous";
    }
    ASSERT_FALSE(committed.natives.empty()) << "no branch-native edge was committed: workload is vacuous";

    auto &chk = engine->NewBranchSession("hot");
    auto &mchk = engine->NewSession();
    VerifyHotBranch(chk, committed, "phase " + std::to_string(phase));
    VerifyHotMain(mchk);
    if (HasFatalFailure()) return;

    const auto branch_before = StateSnapshot(chk);
    const auto main_before = StateSnapshot(mchk);
    ASSERT_TRUE(Restart());
    auto &chk_after = engine->NewBranchSession("hot");
    const auto branch_after = StateSnapshot(chk_after);
    ASSERT_EQ(branch_before, branch_after)
        << "restart changed the branch: " << FirstDifference(branch_before, branch_after);
    ASSERT_EQ(main_before, StateSnapshot(engine->NewSession())) << "restart changed main";
    VerifyHotBranch(chk_after, committed, "after restart " + std::to_string(phase));
    if (HasFatalFailure()) return;
  }
}

namespace {

constexpr int kRcN = 200;         // paired range [0,200): branch-written, never deleted
constexpr int kRcDelFirst = 200;  // [200,230): materialised then DETACH DELETEd on the branch
constexpr int kRcDelCount = 30;

struct RcShared {
  std::array<std::atomic<int64_t>, kRcN> committed_seq{};
  std::array<std::atomic<bool>, kRcDelCount> deleted{};
  std::atomic<int> deleted_count{0};
  std::atomic<uint64_t> point_checks{0};
  std::atomic<uint64_t> scan_checks{0};
  std::atomic<uint64_t> own_read_checks{0};
};

std::string RcPairQuery(int64_t x) {
  return "MATCH (n:P {id:" + std::to_string(x) + "}) RETURN n:T, n.t, n.u, n:MT, n.m";
}

bool RcCheckPair(const std::vector<BoltValue> &r, int64_t lo, const std::string &who, const std::string &q,
                 FailureLog &log) {
  if (r.size() != 5 || !r[0].IsBool() || !r[2].IsInt() || !r[3].IsBool()) {
    log.Add(who + ": malformed row for " + q);
    return false;
  }
  const bool has_t = r[0].ValueBool();
  const int64_t u = r[2].ValueInt();
  if (has_t != (u % 2 == 1))
    log.Add(who + ": label :T=" + std::to_string(has_t) + " disagrees with u=" + std::to_string(u) + " for " + q);
  if (has_t != !(r[1].type() == BoltValue::Type::Null))
    log.Add(who + ": label :T and property t disagree (torn pair) u=" + std::to_string(u) + " for " + q);
  if (has_t && r[1].IsInt() && r[1].ValueInt() != u)
    log.Add(who + ": t=" + std::to_string(r[1].ValueInt()) + " != u=" + std::to_string(u) + " for " + q);
  if (u < lo)
    log.Add(who + ": STALE read u=" + std::to_string(u) + " < committed-before-start " + std::to_string(lo) + " for " +
            q);
  if (r[3].ValueBool() || !(r[4].type() == BoltValue::Type::Null))
    log.Add(who + ": main-side :MT/m visible on the branch for " + q);
  return true;
}

void RcBranchWriter(InterpreterFaker &s, int tid, int writers, int ops, RcShared &sh, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 1000 + static_cast<uint64_t>(tid)};
  const std::string who = "rc-branch-writer-" + std::to_string(tid);
  std::vector<int64_t> mine;
  for (int x = 0; x < kRcN; ++x) {
    if (x % writers == tid) mine.push_back(x);
  }
  std::vector<int64_t> seq(kRcN, 0);
  int next_del = 0;
  for (int i = 0; i < ops; ++i) {
    if (tid == 0 && i % 12 == 11 && next_del < kRcDelCount) {
      const auto id = std::to_string(kRcDelFirst + next_del);
      if (Exec(s, "MATCH (n:P {id:" + id + "}) SET n:T, n.t = 1, n.u = 1", log, c, who) != Outcome::kOk) continue;
      if (Exec(s, "MATCH (n:P {id:" + id + "}) DETACH DELETE n", log, c, who) == Outcome::kOk) {
        sh.deleted[next_del].store(true, std::memory_order_release);
        sh.deleted_count.fetch_add(1, std::memory_order_release);
        ++next_del;
      }
      continue;
    }
    const int64_t x = mine[rng() % mine.size()];
    const int64_t next = seq[x] + 1;
    const bool set = next % 2 == 1;
    const auto xs = std::to_string(x);
    const auto ns = std::to_string(next);
    const std::string match = "MATCH (n:P {id:" + xs + "}) ";
    bool ok = false;
    if (rng() % 3 != 0) {
      const auto q = match + (set ? "SET n:T, n.t = " + ns + ", n.u = " + ns : "REMOVE n:T, n.t SET n.u = " + ns);
      ok = Exec(s, q, log, c, who) == Outcome::kOk;
    } else {
      if (Exec(s, "BEGIN", log, c, who) != Outcome::kOk) continue;
      const auto q1 = match + (set ? std::string{"SET n:T"} : std::string{"REMOVE n.t"});
      const auto q2 = match + (set ? "SET n.t = " + ns + ", n.u = " + ns : "REMOVE n:T SET n.u = " + ns);
      BoltRows rows;
      bool good = Exec(s, q1, log, c, who) == Outcome::kOk && Exec(s, q2, log, c, who) == Outcome::kOk &&
                  Exec(s, RcPairQuery(x), log, c, who, &rows) == Outcome::kOk;
      if (good) {
        // own uncommitted writes must be visible, whole
        if (rows.size() != 1 || !RcCheckPair(rows[0], next, who + "(own)", RcPairQuery(x), log) ||
            rows[0][2].ValueInt() != next) {
          log.Add(who + ": own-write read-back wrong, wanted u=" + ns);
        }
        sh.own_read_checks.fetch_add(1, std::memory_order_relaxed);
      }
      if (!good) {
        SwallowRollback(s);
        continue;
      }
      if (rng() % 8 == 0) {
        c.rollbacks.fetch_add(1, std::memory_order_relaxed);
        if (Exec(s, "ROLLBACK", log, c, who) != Outcome::kOk) SwallowRollback(s);
        continue;
      }
      ok = Exec(s, "COMMIT", log, c, who) == Outcome::kOk;
      if (!ok) SwallowRollback(s);
    }
    if (ok) {
      seq[x] = next;
      sh.committed_seq[x].store(next, std::memory_order_release);
    }
  }
}

void RcPointReader(InterpreterFaker &s, int tid, int iters, RcShared &sh, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 2000 + static_cast<uint64_t>(tid)};
  const std::string who = "rc-point-reader-" + std::to_string(tid);
  for (int i = 0; i < iters; ++i) {
    const int64_t x = static_cast<int64_t>(rng() % kRcN);
    const int64_t lo = sh.committed_seq[x].load(std::memory_order_acquire);
    const auto q = RcPairQuery(x);
    BoltRows r1, r2;
    if (rng() % 2 == 0) {
      if (Exec(s, q, log, c, who, &r1) != Outcome::kOk) continue;
      if (r1.size() != 1) {
        log.Add(who + ": row count " + std::to_string(r1.size()) + " for " + q);
        continue;
      }
      RcCheckPair(r1[0], lo, who, q, log);
      sh.point_checks.fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    if (Exec(s, "BEGIN", log, c, who) != Outcome::kOk) continue;
    if (Exec(s, q, log, c, who, &r1) != Outcome::kOk) {
      SwallowRollback(s);
      continue;
    }
    std::this_thread::sleep_for(std::chrono::microseconds(rng() % 400));
    if (Exec(s, q, log, c, who, &r2) != Outcome::kOk) {
      SwallowRollback(s);
      continue;
    }
    if (r1.size() != 1 || r2.size() != 1) {
      log.Add(who + ": row count in txn");
    } else {
      RcCheckPair(r1[0], lo, who, q, log);
      if (Canon(r1[0]) != Canon(r2[0]))
        log.Add(who + ": non-repeatable read in one txn: " + Canon(r1[0]) + " -> " + Canon(r2[0]));
    }
    sh.point_checks.fetch_add(1, std::memory_order_relaxed);
    Exec(s, "COMMIT", log, c, who);
  }
}

void RcScanReader(InterpreterFaker &s, int tid, int iters, RcShared &sh, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 3000 + static_cast<uint64_t>(tid)};
  const std::string who = "rc-scan-reader-" + std::to_string(tid);
  const std::string q1 =
      "MATCH (n:P) WHERE n.id < 200 RETURN count(n), sum(CASE WHEN n:T THEN 1 ELSE 0 END), count(n.t)";
  const std::string q2 = "MATCH (n:T) RETURN count(n), count(n.t)";
  const std::string q3 = "MATCH (n:P) WHERE n.id >= 200 AND n.id < 230 RETURN count(n)";
  for (int i = 0; i < iters; ++i) {
    const int dlo = sh.deleted_count.load(std::memory_order_acquire);
    if (Exec(s, "BEGIN", log, c, who) != Outcome::kOk) continue;
    std::array<BoltRows, 3> a, b;
    const std::array<const std::string *, 3> qs{&q1, &q2, &q3};
    bool good = true;
    for (int k = 0; k < 3 && good; ++k) good = Exec(s, *qs[k], log, c, who, &a[k]) == Outcome::kOk;
    if (!good) {
      SwallowRollback(s);
      continue;
    }
    std::this_thread::sleep_for(std::chrono::microseconds(rng() % 600));
    for (int k = 0; k < 3 && good; ++k) good = Exec(s, *qs[k], log, c, who, &b[k]) == Outcome::kOk;
    if (!good) {
      SwallowRollback(s);
      continue;
    }
    const int dhi = sh.deleted_count.load(std::memory_order_acquire);
    for (int k = 0; k < 3; ++k) {
      if (a[k].size() != 1 || b[k].size() != 1) {
        log.Add(who + ": agg row count");
        good = false;
        break;
      }
      if (Canon(a[k][0]) != Canon(b[k][0]))
        log.Add(who + ": non-repeatable scan in one txn " + *qs[k] + ": " + Canon(a[k][0]) + " -> " + Canon(b[k][0]));
    }
    if (good) {
      const auto &r1 = a[0][0], &r2 = a[1][0], &r3 = a[2][0];
      if (r1[0].ValueInt() != kRcN) log.Add(who + ": paired range lost vertices: " + Canon(r1));
      if (r1[1].ValueInt() != r1[2].ValueInt()) log.Add(who + ": scan: #:T=" + Canon(r1[1]) + " != #t=" + Canon(r1[2]));
      // Every :T vertex has t, so the index scan count equals count(t).
      if (r2[0].ValueInt() != r2[1].ValueInt()) log.Add(who + ": :T index scan count != count(t): " + Canon(r2));
      const int64_t cnt = r3[0].ValueInt();
      if (cnt < kRcDelCount - dhi || cnt > kRcDelCount - dlo)
        log.Add(who + ": delete-range count " + std::to_string(cnt) + " outside [" + std::to_string(kRcDelCount - dhi) +
                "," + std::to_string(kRcDelCount - dlo) + "]");
      sh.scan_checks.fetch_add(1, std::memory_order_relaxed);
    }
    Exec(s, "COMMIT", log, c, who);
  }
}

void RcMainWriter(InterpreterFaker &s, int w, int writers, int ops, FailureLog &log, Counters &c) {
  std::mt19937_64 rng{Seed() + 4000 + static_cast<uint64_t>(w)};
  const std::string who = "rc-main-writer-" + std::to_string(w);
  std::vector<int64_t> seq(kRcN, 0);
  for (int i = 0; i < ops; ++i) {
    int64_t x;
    do {
      x = static_cast<int64_t>(rng() % kRcN);
    } while (x % writers != w);
    const int64_t next = ++seq[x];
    const auto q = "MATCH (n:P {id:" + std::to_string(x) + "}) " +
                   (next % 2 == 1 ? "SET n:MT, n.m = " + std::to_string(next) : std::string{"REMOVE n:MT, n.m"});
    // Disjoint from the branch's data and from the other main writer: a conflict can only come from the branch.
    if (Exec(s, q, log, c, who) == Outcome::kConflict) log.Add(who + ": branch-caused serialization conflict on main");
  }
}

}  // namespace

// Branch writers, point/scan readers and main writers race on one fork: label/property pairs are never torn, reads
// are repeatable within a transaction, commits before a read are visible, and main-side changes never leak.
TEST_P(VersioningStressTest, BranchWritersReadersAndMainWritersStayConsistent) {
  auto &setup = engine->NewSession();
  setup.Interpret("CREATE INDEX ON :P");
  setup.Interpret("CREATE INDEX ON :P(id)");
  setup.Interpret("CREATE INDEX ON :T");
  setup.Interpret("CREATE INDEX ON :MT");
  setup.Interpret("UNWIND range(0,229) AS i CREATE (:P {id:i, u:0})");
  setup.Interpret("CREATE BRANCH 'rc'");
  constexpr int kBW = 3, kPR = 2, kSR = 2, kMW = 2;
  std::vector<InterpreterFaker *> bw, pr, sr, mw;
  for (int i = 0; i < kBW; ++i) bw.push_back(&engine->NewBranchSession("rc"));
  for (int i = 0; i < kPR; ++i) pr.push_back(&engine->NewBranchSession("rc"));
  for (int i = 0; i < kSR; ++i) sr.push_back(&engine->NewBranchSession("rc"));
  for (int i = 0; i < kMW; ++i) mw.push_back(&engine->NewSession());
  auto &chk = engine->NewBranchSession("rc");
  FailureLog log;
  RcShared sh;
  Counters bw_c, pr_c, sr_c, mw_c;
  const int wops = Scaled(400), rops = Scaled(400), sops = Scaled(150), mops = Scaled(500);
  Workers workers;
  for (int i = 0; i < kBW; ++i) workers.Spawn([&, i] { RcBranchWriter(*bw[i], i, kBW, wops, sh, log, bw_c); });
  for (int i = 0; i < kPR; ++i) workers.Spawn([&, i] { RcPointReader(*pr[i], i, rops, sh, log, pr_c); });
  for (int i = 0; i < kSR; ++i) workers.Spawn([&, i] { RcScanReader(*sr[i], i, sops, sh, log, sr_c); });
  for (int i = 0; i < kMW; ++i) workers.Spawn([&, i] { RcMainWriter(*mw[i], i, kMW, mops, log, mw_c); });
  workers.Run();
  std::cerr << "[ RC ] writers ops=" << bw_c.ops << " conflicts=" << bw_c.conflicts << " rollbacks=" << bw_c.rollbacks
            << " | point reader checks=" << sh.point_checks << " | scan checks=" << sh.scan_checks
            << " | own-read checks=" << sh.own_read_checks << " | deleted=" << sh.deleted_count
            << " | main ops=" << mw_c.ops << " conflicts=" << mw_c.conflicts << std::endl;
  ASSERT_EQ(log.Count(), 0U) << log.Dump();
  ASSERT_EQ(bw_c.errors.load() + pr_c.errors.load() + sr_c.errors.load() + mw_c.errors.load(), 0U);
  ASSERT_EQ(bw_c.conflicts.load(), 0U) << "disjoint branch writers must not conflict";
  ASSERT_EQ(pr_c.conflicts.load() + sr_c.conflicts.load(), 0U);
  // final state: every vertex shows its last committed seq
  for (int x = 0; x < kRcN; ++x) {
    auto stream = chk.Interpret(RcPairQuery(x));
    const auto &rows = stream.GetResults();
    ASSERT_EQ(rows.size(), 1U);
    ASSERT_TRUE(RcCheckPair(rows[0], sh.committed_seq[x].load(), "final", RcPairQuery(x), log));
    ASSERT_EQ(rows[0][2].ValueInt(), sh.committed_seq[x].load())
        << "final u of " << x << " is not the last committed seq";
  }
  ASSERT_EQ(log.Count(), 0U) << log.Dump();
  ASSERT_EQ(Scalar(chk, "MATCH (n:P) WHERE n.id >= 200 AND n.id < 230 RETURN count(n)"),
            kRcDelCount - sh.deleted_count.load());
  ASSERT_GT(sh.point_checks.load(), 0U);
  ASSERT_GT(sh.scan_checks.load(), 0U);

  auto &main_chk = engine->NewSession();
  const int64_t main_vertices = Scalar(main_chk, "MATCH (n:P) RETURN count(n)");
  ASSERT_EQ(Scalar(main_chk, "MATCH (n:T) RETURN count(n)"), 0) << "a branch label leaked to main";
  ASSERT_EQ(Scalar(main_chk, "MATCH (n:P) WHERE n.u <> 0 OR n.t IS NOT NULL RETURN count(n)"), 0)
      << "a branch write leaked to main";

  // DROP BRANCH while other sessions hold 'rc': one in an open transaction with an uncommitted write, one idle. Both
  // are refused from then on (never served from main), their rollback works, and nothing of theirs reaches main.
  auto &in_txn = engine->NewBranchSession("rc");
  auto &idle = engine->NewBranchSession("rc");
  in_txn.Interpret("BEGIN");
  in_txn.Interpret("MATCH (n:P {id:0}) SET n.u = -1");
  ASSERT_NO_THROW(main_chk.Interpret("DROP BRANCH 'rc'"));
  for (auto *s : {&in_txn, &idle}) {
    const auto msg = ThrownMessage([&] { s->Interpret("MATCH (n:P) RETURN count(n)"); });
    EXPECT_TRUE(msg.starts_with("Branch 'rc' no longer exists")) << msg;
  }
  EXPECT_NO_THROW(in_txn.Interpret("ROLLBACK"));
  EXPECT_FALSE(engine->db()->version_store()->Exists("rc"));
  EXPECT_EQ(Scalar(main_chk, "MATCH (n:P) RETURN count(n)"), main_vertices);
  EXPECT_EQ(Scalar(main_chk, "MATCH (n:P) WHERE n.u <> 0 RETURN count(n)"), 0) << "an uncommitted write reached main";
}

INSTANTIATE_TEST_SUITE_P(CommitLock, VersioningStressTest, ::testing::Bool(),
                         [](const auto &info) { return info.param ? "Narrowing" : "FullLock"; });
