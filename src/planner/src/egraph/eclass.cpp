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

module;

#include <algorithm>
#include <cassert>

#include <boost/container/small_vector.hpp>
#include <boost/unordered/unordered_flat_set.hpp>

module memgraph.planner.core.egraph;

// The EClassBase members are defined inline in the :eclass partition so that
// importers can inline them.
