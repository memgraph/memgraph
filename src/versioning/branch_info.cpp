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

#include "versioning/branch_info.hpp"

#include "utils/string.hpp"

namespace memgraph::versioning {

std::expected<void, std::string> ValidateBranchName(std::string_view name) {
  if (!utils::IsValidObjectName(name)) {
    return std::unexpected(std::string{
        "Invalid branch name: a name must be 1-63 bytes long, contain no control characters, and not start or end with "
        "a space."});
  }
  if (name == kMainBranchName) {
    return std::unexpected(std::string{"'main' is a reserved branch name."});
  }
  if (name.contains('@')) {
    return std::unexpected(std::string{"Branch name must not contain '@': it names a branch as <database>@<branch>."});
  }
  return {};
}

}  // namespace memgraph::versioning
