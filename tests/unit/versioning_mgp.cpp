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

// Graph Versioning: the procedure API on a branch. mgp_execute_query needs the DbmsHandler and interpreter-context
// singletons, so its nested session is covered by tests/e2e/versioning/versioning_mgp_test.py.

#include <cstdint>
#include <optional>
#include <string>

#include <gtest/gtest.h>

#include "mg_procedure.h"
#include "query/procedure/mg_procedure_impl.hpp"
#include "versioning_fixture.hpp"

namespace {

class VersioningMgpTest : public VersioningGatedTest {
 protected:
  void Begin() {
    faker.Interpret("BEGIN");
    auto &dba = *faker.interpreter.current_db_.execution_db_accessor_;
    graph_.emplace(&dba, memgraph::storage::View::NEW, nullptr, dba.GetStorageMode());
  }

  int64_t Id(const std::string &query) { return faker.Interpret(query).GetResults().at(0).at(0).ValueInt(); }

  mgp_vertex Vertex(int64_t id) {
    auto vertex = graph_->getImpl()->FindVertex(memgraph::storage::Gid::FromInt(id), memgraph::storage::View::NEW);
    EXPECT_TRUE(vertex);
    return mgp_vertex{*vertex, &*graph_, mgp_vertex::allocator_type{memgraph::utils::NewDeleteResource()}};
  }

  static bool IsDeleted(mgp_vertex &vertex) {
    int deleted = -1;
    EXPECT_EQ(mgp_vertex_is_deleted(&vertex, &deleted), mgp_error::MGP_ERROR_NO_ERROR);
    return deleted == 1;
  }

  std::optional<mgp_graph> graph_;
};

}  // namespace

// A base vertex is deleted only if the branch deleted it: main deleting it after the fork does not show through. A
// branch-created vertex reports its own delete.
TEST_F(VersioningMgpTest, VertexIsDeletedFollowsTheBranch) {
  faker.Interpret("CREATE (:V {id: 1}), (:V {id: 2})");
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("MATCH (n:V {id: 2}) DELETE n");
  faker.Interpret("USE BRANCH b");
  faker.Interpret("CREATE (:Native)");

  Begin();
  auto deleted_on_main = Vertex(Id("MATCH (n:V {id: 2}) RETURN id(n)"));
  auto base_vertex = Vertex(Id("MATCH (n:V {id: 1}) RETURN id(n)"));
  auto native = Vertex(Id("MATCH (n:Native) RETURN id(n)"));
  EXPECT_FALSE(IsDeleted(deleted_on_main));
  EXPECT_FALSE(IsDeleted(base_vertex));
  EXPECT_FALSE(IsDeleted(native));

  faker.Interpret("MATCH (n:V {id: 1}) DELETE n");
  faker.Interpret("MATCH (n:Native) DELETE n");
  EXPECT_TRUE(IsDeleted(base_vertex));
  EXPECT_TRUE(IsDeleted(native));
  faker.Interpret("ROLLBACK");
}
