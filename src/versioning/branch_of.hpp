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

#ifndef MG_ENTERPRISE
#error "versioning/branch_of.hpp is enterprise-only"
#endif

#include "storage/v2/transaction.hpp"

namespace memgraph::versioning {

// The branch whose own transaction this is. The fork reader points at its branch too but is not its transaction.
inline BranchContext *BranchOf(const storage::Transaction &transaction) {
  return transaction.is_historical_ ? nullptr : transaction.branch_ctx;
}

}  // namespace memgraph::versioning
