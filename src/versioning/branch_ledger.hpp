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

#include <cstdint>
#include <expected>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "kvstore/kvstore.hpp"
#include "versioning/branch_info.hpp"

namespace memgraph::versioning {

struct LedgerBranch {
  std::string name;
  BranchInfo info;
};

struct LedgerContents {
  // Id the next created branch gets. Ids are never reused, even across drops. 1 is main (implicit, never stored), so
  // the first branch is 2.
  uint64_t next_branch_id{2};
  std::vector<LedgerBranch> branches;
};

inline constexpr std::string_view kBranchLedgerKeyPrefix = "branches:";

// Key of the ledger of the database stored in `rel_dir`, its directory relative to the DBMS root.
inline std::string BranchLedgerKey(const std::filesystem::path &rel_dir) {
  return std::string{kBranchLedgerKeyPrefix} + rel_dir.generic_string();
}

// Durable registry of one database's branches: a single JSON value under BranchLedgerKey(rel_dir) in the DBMS
// durability KVStore. Read rejects a bad payload, version or registry. Not thread-safe: the owner serializes
// Write/Read. The store is the DBMS durability KVStore owned by DbmsHandler; it must outlive every BranchLedger.
class BranchLedger {
 public:
  static constexpr uint32_t kVersion = 1;

  BranchLedger(kvstore::KVStore &store, const std::filesystem::path &rel_dir);

  // Refuses an invalid registry; the write is durable (WAL synced) on success. On error the value may still have
  // been stored (Put succeeded, WAL sync failed), so the previous registry is not guaranteed intact.
  std::expected<void, std::string> Write(const LedgerContents &contents) const;

  // Empty contents if the database has no ledger; branches ordered by durable_fork_ts. An error message (no trailing
  // period) if the stored value is unreadable or invalid.
  std::expected<LedgerContents, std::string> Read() const;

 private:
  kvstore::KVStore &store_;
  std::string key_;
};

}  // namespace memgraph::versioning
