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

#include <gtest/gtest.h>

#include <set>
#include <vector>

import memgraph.planner.core.union_find;

namespace memgraph::planner::core {

TEST(Core_UnionFind, InitAndMergeSets) {
  UnionFind uf;

  auto id1 = uf.MakeSet();
  auto id2 = uf.MakeSet();
  auto id3 = uf.MakeSet();

  EXPECT_EQ(uf.Size(), 3);
  EXPECT_EQ(uf.ComponentCount(), 3);
  EXPECT_FALSE(uf.Connected(id1, id2));
  EXPECT_FALSE(uf.Connected(id2, id3));
  EXPECT_FALSE(uf.Connected(id1, id3));

  uf.UnionSets(id1, id2);

  EXPECT_EQ(uf.Size(), 3);
  EXPECT_EQ(uf.ComponentCount(), 2);
  EXPECT_TRUE(uf.Connected(id1, id2));
  EXPECT_FALSE(uf.Connected(id2, id3));
  EXPECT_FALSE(uf.Connected(id1, id3));

  auto root = uf.UnionSets(id2, id3);

  EXPECT_EQ(uf.Size(), 3);
  EXPECT_EQ(uf.ComponentCount(), 1);
  EXPECT_EQ(uf.Find(id1), root);
  EXPECT_EQ(uf.Find(id2), root);
  EXPECT_EQ(uf.Find(id3), root);
}

TEST(Core_UnionFind, BulkUnionMultipleSets) {
  UnionFind uf;
  UnionFindContext ctx;

  // Create three separate components
  auto a1 = uf.MakeSet();
  auto a2 = uf.MakeSet();
  uf.UnionSets(a1, a2);

  auto b1 = uf.MakeSet();
  auto b2 = uf.MakeSet();
  uf.UnionSets(b1, b2);

  auto c1 = uf.MakeSet();
  auto c2 = uf.MakeSet();
  uf.UnionSets(c1, c2);

  EXPECT_EQ(uf.ComponentCount(), 3);
  EXPECT_TRUE(uf.Find(a1) == uf.Find(a2));
  EXPECT_TRUE(uf.Find(b1) == uf.Find(b2));
  EXPECT_TRUE(uf.Find(c1) == uf.Find(c2));

  // Bulk union representatives from each component
  std::vector<UnionFind::id_t> representatives = {a1, b1, c1};
  uf.UnionSets(representatives, ctx);

  // All should now be in one component
  EXPECT_EQ(uf.ComponentCount(), 1);
  EXPECT_TRUE(uf.Connected(a1, b1));
  EXPECT_TRUE(uf.Connected(b1, c1));
  EXPECT_TRUE(uf.Connected(a2, b2));
  EXPECT_TRUE(uf.Connected(b2, c2));
}

TEST(Core_UnionFind, BulkUnionCountsOneMergePerSetAbsorbed) {
  UnionFind uf;
  UnionFindContext ctx;

  // A rank-2 component, so that the bulk union below keeps it as the surviving
  // root and the duplicated ids name a root that is absorbed.
  auto b1 = uf.MakeSet();
  auto b2 = uf.MakeSet();
  auto b3 = uf.MakeSet();
  auto b4 = uf.MakeSet();
  uf.UnionSets(b1, b2);
  uf.UnionSets(b3, b4);
  uf.UnionSets(b1, b3);

  auto a1 = uf.MakeSet();
  auto a2 = uf.MakeSet();
  uf.UnionSets(a1, a2);

  EXPECT_EQ(uf.ComponentCount(), 2);

  // Two of the three ids are already in one set, so one set is absorbed.
  std::vector<UnionFind::id_t> ids = {a1, a2, b1};
  uf.UnionSets(ids, ctx);

  EXPECT_EQ(uf.ComponentCount(), 1);
  EXPECT_TRUE(uf.Connected(a1, b4));
}

// ComponentCount is maintained as the unions happen, so it is checked against
// the count a sweep of every element's root gives, over every bulk union of
// three ids. The pre-unions leave unequal ranks, so the id given first is not
// always the root that survives.
TEST(Core_UnionFind, BulkUnionKeepsComponentCountAgreeingWithTheRoots) {
  constexpr UnionFind::id_t kSize = 6;

  for (UnionFind::id_t choice = 0; choice < kSize * kSize * kSize; ++choice) {
    UnionFind uf;
    UnionFindContext ctx;
    for (UnionFind::id_t i = 0; i < kSize; ++i) uf.MakeSet();
    uf.UnionSets(0, 1);
    uf.UnionSets(2, 3);
    uf.UnionSets(0, 2);

    std::vector<UnionFind::id_t> ids = {static_cast<UnionFind::id_t>(choice % kSize),
                                        static_cast<UnionFind::id_t>((choice / kSize) % kSize),
                                        static_cast<UnionFind::id_t>(choice / (kSize * kSize))};
    uf.UnionSets(ids, ctx);

    std::set<UnionFind::id_t> roots;
    for (UnionFind::id_t i = 0; i < kSize; ++i) roots.insert(uf.Find(i));
    EXPECT_EQ(uf.ComponentCount(), roots.size()) << "bulk union of " << ids[0] << ", " << ids[1] << ", " << ids[2];
  }
}

TEST(Core_UnionFind, UnionWithSelf) {
  UnionFind uf;

  auto id1 = uf.MakeSet();
  auto id2 = uf.MakeSet();

  EXPECT_EQ(uf.ComponentCount(), 2);
  auto root = uf.UnionSets(id1, id1);

  EXPECT_EQ(uf.Find(id1), root);
  EXPECT_NE(uf.Find(id2), root);
  EXPECT_EQ(uf.ComponentCount(), 2);
}

TEST(Core_UnionFind, ClearResetsStructure) {
  UnionFind uf;

  auto id1 = uf.MakeSet();
  auto id2 = uf.MakeSet();
  uf.UnionSets(id1, id2);

  EXPECT_EQ(uf.Size(), 2);
  EXPECT_EQ(uf.ComponentCount(), 1);

  uf.Clear();

  EXPECT_EQ(uf.Size(), 0);
  EXPECT_EQ(uf.ComponentCount(), 0);
}

}  // namespace memgraph::planner::core
