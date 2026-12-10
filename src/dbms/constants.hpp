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

#include <string_view>

namespace memgraph::dbms {

constexpr std::string_view kDefaultDB = "memgraph";        //!< Name of the default database
constexpr std::string_view kSystemDB = kDefaultDB;         //!< Name of the system database (same as default)
constexpr std::string_view kMultiTenantDir = "databases";  //!< Name of the multi-tenant directory
#ifdef MG_ENTERPRISE

// With versioning on, '@' is reserved: a Bolt "db" value "<database>@<branch>" addresses a branch. With it off, a name
// is any name, as before the feature existed.
inline bool IsReservedDatabaseName(std::string_view name, bool versioning_enabled) {
  return versioning_enabled && name.contains('@');
}
#endif

}  // namespace memgraph::dbms
