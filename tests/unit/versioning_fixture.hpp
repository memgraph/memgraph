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

// Interpreter-level fixture for Graph Versioning: an in-process Database driven through Interpreter::Prepare/Pull.
// Attach/Fork put a session on a branch through the C++ API, bypassing the gate that USE BRANCH checks.
#pragma once

#include <errno.h>  // program_invocation_short_name

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <exception>
#include <expected>
#include <filesystem>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include "dbms/constants.hpp"
#include "dbms/database.hpp"
#include "interpreter_faker.hpp"
#include "kvstore/kvstore.hpp"
#include "license/license.hpp"
#include "query/interpreter.hpp"
#include "query/interpreter_context.hpp"
#include "query/query_user.hpp"
#include "replication/state.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "utils/gatekeeper.hpp"
#include "utils/logging.hpp"
#include "utils/synchronized.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/gate.hpp"
#include "versioning/version_store.hpp"

namespace memgraph::tests::versioning_fixture {

constexpr auto kNoHandler = nullptr;

using Rows = std::vector<std::vector<int64_t>>;

inline std::string GateMessage(memgraph::versioning::GateError err) {
  return std::string{memgraph::versioning::GateErrorMessage(err)};
}

inline Rows IntRows(InterpreterFaker &session, const std::string &query) {
  auto stream = session.Interpret(query);
  Rows rows;
  for (const auto &row : stream.GetResults()) {
    auto &out = rows.emplace_back();
    for (const auto &value : row) {
      out.push_back(value.ValueInt());
    }
  }
  return rows;
}

inline std::vector<std::string> SortedNames(const memgraph::communication::bolt::Value &list) {
  std::vector<std::string> out;
  for (const auto &elem : list.ValueList()) out.emplace_back(elem.ValueString());
  std::ranges::sort(out);
  return out;
}

inline std::string ExplainText(InterpreterFaker &session, const std::string &query) {
  auto stream = session.Interpret("EXPLAIN " + query);
  std::string plan;
  for (const auto &row : stream.GetResults()) {
    plan += row[0].ValueString();
    plan += '\n';
  }
  return plan;
}

template <typename Fn>
std::string ThrownMessage(Fn &&fn) {
  try {
    fn();
  } catch (const std::exception &e) {
    return e.what();
  }
  return "<no exception>";
}

// True when `plan` contains the operator named exactly `op`, not merely as the prefix of a longer operator name
// (ScanAllByLabel inside ScanAllByLabelProperties).
inline bool PlanHasOperator(std::string_view plan, std::string_view op) {
  auto const is_identifier_char = [](char c) { return std::isalnum(static_cast<unsigned char>(c)) || c == '_'; };
  for (auto pos = plan.find(op); pos != std::string_view::npos; pos = plan.find(op, pos + 1)) {
    auto const end = pos + op.size();
    if ((pos == 0 || !is_identifier_char(plan[pos - 1])) && (end == plan.size() || !is_identifier_char(plan[end]))) {
      return true;
    }
  }
  return false;
}

// Authorizes every privilege except `denied_`, but only on the databases it was built with, and records what each
// database was asked for.
struct ScopedDatabaseUser final : memgraph::query::QueryUserOrRole {
  using Asked = std::vector<std::pair<std::string, std::vector<memgraph::query::AuthQuery::Privilege>>>;

  explicit ScopedDatabaseUser(std::set<std::string, std::less<>> dbs)
      : memgraph::query::QueryUserOrRole{"scoped", {}}, dbs_{std::move(dbs)} {}

  bool IsAuthorized(const std::vector<memgraph::query::AuthQuery::Privilege> &privileges,
                    std::optional<std::string_view> db_name, memgraph::query::UserPolicy * /*policy*/) const override {
    if (db_name) asked_->emplace_back(std::string{*db_name}, privileges);
    if (db_name && !dbs_.contains(*db_name)) return false;
    return std::ranges::none_of(privileges, [this](auto privilege) { return denied_.contains(privilege); });
  }

  std::shared_ptr<QueryUserOrRole> clone() const override { return std::make_shared<ScopedDatabaseUser>(*this); }

  std::vector<std::string> GetRolenames(std::optional<std::string> /*db_name*/) const override { return {}; }

  bool CanImpersonate(const std::string & /*target*/, memgraph::query::UserPolicy * /*policy*/,
                      std::optional<std::string_view> /*db_name*/) const override {
    return false;
  }

  std::string GetDefaultDB() const override { return "memgraph"; }

  std::set<std::string, std::less<>> dbs_;
  std::set<memgraph::query::AuthQuery::Privilege> denied_;
  std::shared_ptr<Asked> asked_ = std::make_shared<Asked>();
};

}  // namespace memgraph::tests::versioning_fixture

class VersioningFixture : public ::testing::Test {
 protected:
  // Per test binary: ctest runs the versioning suites in parallel and they all share this fixture.
  std::filesystem::path data_directory =
      std::filesystem::temp_directory_path() / (std::string{program_invocation_short_name} + "_interpreter");

  memgraph::storage::Config config{[&] {
    memgraph::storage::Config config{};
    config.salient.name = memgraph::dbms::kDefaultDB;
    config.durability.storage_directory = data_directory;
    config.experimental_versioning = true;
    config.durability.recover_on_startup = true;
    config.durability.snapshot_wal_mode =
        memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL;
    return config;
  }()};

  memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state{
      memgraph::storage::ReplicationStateRootPath(config)};
  // The DBMS durability store that holds the branch ledger; recreated per test.
  memgraph::kvstore::KVStore kv{[&] {
    auto directory = data_directory;
    directory += "_kv";
    std::filesystem::remove_all(directory);
    return directory;
  }()};
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> db_gk{config, &kv, "db"};
  memgraph::dbms::DatabaseAccess db{[&] {
    auto db_acc_opt = db_gk.access();
    MG_ASSERT(db_acc_opt, "Failed to access db");
    auto &db_acc = *db_acc_opt;
    MG_ASSERT(db_acc->GetStorageMode() == memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL,
              "Wrong storage mode!");
    return db_acc;
  }()};

  memgraph::system::System system_state;
  memgraph::query::InterpreterContext interpreter_context{{},
                                                          nullptr,
                                                          nullptr,
                                                          memgraph::tests::versioning_fixture::kNoHandler,
                                                          &repl_state,
                                                          system_state,
                                                          nullptr,
                                                          nullptr,
                                                          nullptr};

  InterpreterFaker faker{&interpreter_context, db};

  void SetUp() override { SetVersioningFlag(false); }

  // The flag is a startup setting; flipping it on the live config is how these tests exercise the gate.
  void SetVersioningFlag(bool enabled) { db->storage()->config_.experimental_versioning = enabled; }

  void TearDown() override {
    memgraph::license::global_license_checker.DisableTesting();
    std::filesystem::remove_all(data_directory);
  }

  void SatisfyGate() {
    SetVersioningFlag(true);
    memgraph::license::global_license_checker.EnableTesting();
  }

  // Attaches the session behind `current_db` to the existing branch `name` the way a session checkout does, building
  // the branch's core on first use.
  void Attach(memgraph::query::CurrentDB &current_db, const std::string &name) {
    auto branch = db->version_store()->Checkout(name);
    ASSERT_TRUE(branch) << branch.error();
    if ((*branch)->core() == nullptr) {
      auto *main = static_cast<memgraph::storage::InMemoryStorage *>(db->storage());
      const auto &info = (*branch)->info();
      auto guard =
          memgraph::storage::AcquireGuardOrThrow(main, memgraph::storage::StorageAccessType::READ, std::nullopt);
      auto core = memgraph::versioning::BranchCore::Build(
          *main, info.fork, (*branch)->fork_ts(), info.id, memgraph::storage::LentHold{guard});
      ASSERT_TRUE(core) << core.error().message;
      (*branch)->AttachCore(std::move(*core));
    }
    current_db.SetBranch(std::move(*branch));
  }

  void Fork(const std::string &name = "b") {
    auto created = db->version_store()->CreateBranch(name);
    ASSERT_TRUE(created) << created.error();
    Attach(faker.interpreter.current_db_, name);
    ASSERT_EQ(faker.interpreter.current_db_.CurrentVersion(), name);
    ASSERT_NE(faker.interpreter.current_db_.branch(), nullptr);
  }

  // Drops `name`, which a session still holds, and returns its directory: that goes with the last holder, so a
  // released hold is observable as the directory being gone.
  std::filesystem::path DropHeld(const std::string &name) {
    auto const directory = db->version_store()->Checkout(name).value()->directory();
    EXPECT_EQ(db->version_store()->DropBranch(name).value(), memgraph::versioning::DropResult::kDropped);
    EXPECT_TRUE(std::filesystem::exists(directory)) << "a holder keeps the dropped branch's directory";
    return directory;
  }
};

using VersioningInterpreterTest = VersioningFixture;

class VersioningGatedTest : public VersioningInterpreterTest {
 protected:
  void SetUp() override {
    VersioningInterpreterTest::SetUp();
    SatisfyGate();
  }
};
