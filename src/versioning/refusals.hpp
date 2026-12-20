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

namespace memgraph::versioning {

// In v1 schema and storage-wide state are main's: on a branch these would act on the branch storage (lost when it is
// discarded) or on registries the Database keeps for main.
inline constexpr std::string_view kSchemaOnBranch =
    "Schema and storage-global operations are not allowed on a branch. Run it on main instead.";
inline constexpr std::string_view kSchemaInfoOnBranch =
    "SHOW SCHEMA INFO on a branch is not in v1: schema info is tracked per storage engine, so main's does not include "
    "the branch's changes. Run it on main instead.";

// Text and vector indexes are not branch-aware, so a search on a branch errors instead of answering without the fork's
// state and the branch's changes.
inline constexpr std::string_view kTextSearchOnBranch =
    "Text search is not supported on a branch in v1. Run it on main instead.";
inline constexpr std::string_view kVectorSearchOnBranch =
    "Vector search is not supported on a branch in v1. Run it on main instead.";

// Chunked scans open the branch storage alone, never the main+branch-storage union a branch reads.
inline constexpr std::string_view kParallelExecutionOnBranch =
    "USING PARALLEL EXECUTION is not supported on a branch in v1. Remove the directive, or run it on main.";

inline constexpr std::string_view kReplacesBranchDataWhileBranchesExist =
    "Cannot run this query while branches exist: it would replace the data every branch reads. Drop all branches "
    "first.";
inline constexpr std::string_view kEnumChangeWhileBranchesExist =
    "Cannot change enums while branches exist: in v1 each branch keeps its own copy of the enum store, so the change "
    "would not reach it. Drop all branches first.";
inline constexpr std::string_view kStorageModeSwitchWhileBranchesExist =
    "Cannot switch storage mode while branches exist: it would replace the data every branch reads. Drop all branches "
    "first.";

}  // namespace memgraph::versioning
