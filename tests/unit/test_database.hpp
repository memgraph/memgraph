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

#include <filesystem>
#include <utility>

#include "dbms/constants.hpp"
#include "dbms/database.hpp"
#include "dbms/database_protector.hpp"
#include "storage/v2/config.hpp"
#include "utils/gatekeeper.hpp"
#include "utils/logging.hpp"

namespace memgraph::tests {

// The default database under a given directory. storage::Config is an aggregate, so a field can
// only be set on a named object; a function returning one is what lets a fixture give a Config a
// member initialiser.
inline storage::Config DefaultDatabaseConfig(std::filesystem::path storage_directory) {
  storage::Config config{};
  config.salient.name = dbms::kDefaultDB;
  config.durability.storage_directory = std::move(storage_directory);
  return config;
}

// The one access a test takes from its gatekeeper. A gatekeeper that refuses leaves the fixture
// with no database to run against, which is a setup failure rather than a test result.
inline dbms::DatabaseAccess AccessDatabase(utils::Gatekeeper<dbms::Database> &gatekeeper) {
  auto db_acc = gatekeeper.access();
  MG_ASSERT(db_acc, "Failed to access db");
  return *db_acc;
}

}  // namespace memgraph::tests
