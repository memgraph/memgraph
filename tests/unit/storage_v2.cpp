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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <limits>
#include <map>
#include <thread>

#include "disk_test_utils.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/embedding_read.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/vertex_info_cache.hpp"
#include "storage_test_utils.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/on_scope_exit.hpp"

using testing::Types;
using testing::UnorderedElementsAre;

template <typename StorageType>
class StorageV2Test : public testing::Test {
 public:
  StorageV2Test() {
    config_ = disk_test_utils::GenerateOnDiskConfig(testSuite);
    config_.track_label_counts = true;
    store = std::make_unique<StorageType>(config_);
  }

  void TearDown() override {
    if (std::is_same<StorageType, memgraph::storage::DiskStorage>::value) {
      disk_test_utils::RemoveRocksDbDirs(testSuite);
    }
    store.reset(nullptr);
  }

  const std::string testSuite = "storage_v2";
  memgraph::storage::Config config_;
  std::unique_ptr<memgraph::storage::Storage> store;
};

using StorageTypes = ::testing::Types<memgraph::storage::InMemoryStorage, memgraph::storage::DiskStorage>;
TYPED_TEST_SUITE(StorageV2Test, StorageTypes);

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, Commit) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 1U);
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);
    acc->Abort();
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto res = acc->DeleteVertex(&*vertex);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);

    acc->AdvanceCommand();
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, Abort) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);
    acc->Abort();
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)

// A read at a view sees the writes of the commands before it, and `OLD` means the command before
// this one rather than the start of the transaction. Three commands each write the property, so the
// two views name two of the three states and the first is not among them.
TYPED_TEST(StorageV2Test, AViewNamesTheCommandBeforeItRatherThanTheFirst) {
  auto acc = this->store->Access(memgraph::storage::WRITE);
  auto const prop = acc->NameToProperty("p");

  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(0)).has_value());
  acc->AdvanceCommand();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(1)).has_value());
  acc->AdvanceCommand();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(2)).has_value());

  auto const at_new = vertex.GetProperty(prop, memgraph::storage::View::NEW);
  ASSERT_TRUE(at_new.has_value());
  EXPECT_EQ(at_new->ValueInt(), 2) << "NEW is the state this command left";

  auto const at_old = vertex.GetProperty(prop, memgraph::storage::View::OLD);
  ASSERT_TRUE(at_old.has_value());
  EXPECT_EQ(at_old->ValueInt(), 1) << "OLD is the command before this one, not the first";

  acc->Abort();
}

// A read names the commands it is allowed to see, rather than choosing between the current one and
// the one before it. The same three writes are then all reachable: the state after any command is
// the state a read excluding every later command sees.
TYPED_TEST(StorageV2Test, AReadNamesTheCommandsItSees) {
  auto acc = this->store->Access(memgraph::storage::WRITE);
  auto const prop = acc->NameToProperty("p");

  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(0)).has_value());
  acc->AdvanceCommand();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(1)).has_value());
  acc->AdvanceCommand();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(2)).has_value());

  auto const read = [&](uint64_t before) {
    auto got = vertex.GetProperty(prop, memgraph::storage::BeforeCommand{before});
    EXPECT_TRUE(got.has_value());
    return got->ValueInt();
  };

  // The state the first command left, which neither view can name.
  EXPECT_EQ(read(1), 0);
  EXPECT_EQ(read(2), 1);
  EXPECT_EQ(read(3), 2);

  acc->Abort();
}

// What a read can tell apart is a write, not a command. A stretch of commands that wrote nothing is
// one state however long it is, so coordinates inside it may be given the same number: that is what
// lets reads between two writes share a coordinate, and so share whatever is cached under it.
//
// Both directions are asked for here. Without the second, a rule that answered the same thing to
// every coordinate would satisfy the first.
TYPED_TEST(StorageV2Test, OnlyAWriteSeparatesTwoCoordinates) {
  auto acc = this->store->Access(memgraph::storage::WRITE);
  auto const prop = acc->NameToProperty("p");

  auto const read = [&](auto const &vertex, uint64_t before) {
    auto got = vertex.GetProperty(prop, memgraph::storage::BeforeCommand{before});
    EXPECT_TRUE(got.has_value());
    return got->ValueInt();
  };

  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(7)).has_value());
  acc->AdvanceCommand();  // command 1 writes nothing
  acc->AdvanceCommand();  // command 2 writes nothing
  acc->AdvanceCommand();  // command 3 writes nothing

  // Every coordinate after the one write and before the next sees the same state, so a planner may
  // hand them all one number.
  EXPECT_EQ(read(vertex, 1), 7);
  EXPECT_EQ(read(vertex, 2), 7);
  EXPECT_EQ(read(vertex, 3), 7);
  EXPECT_EQ(read(vertex, 4), 7);

  // A write separates the coordinate it was made at from the one before it, so those two may not be
  // given the same number.
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(8)).has_value());
  EXPECT_EQ(read(vertex, 3), 7) << "a coordinate before the write still sees the old state";
  EXPECT_EQ(read(vertex, 4), 8) << "the coordinate the write was made at sees the new one";

  acc->Abort();
}

TYPED_TEST(StorageV2Test, AdvanceCommandCommit) {
  memgraph::storage::Gid gid1 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid2 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);

    auto vertex1 = acc->CreateVertex();
    gid1 = vertex1.Gid();
    ASSERT_FALSE(acc->FindVertex(gid1, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);

    acc->AdvanceCommand();

    auto vertex2 = acc->CreateVertex();
    gid2 = vertex2.Gid();
    ASSERT_FALSE(acc->FindVertex(gid2, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 1U);
    ASSERT_TRUE(acc->FindVertex(gid2, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 2U);

    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::OLD).has_value());
    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::NEW).has_value());

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::OLD).has_value());
    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::NEW).has_value());
    ASSERT_TRUE(acc->FindVertex(gid2, memgraph::storage::View::OLD).has_value());
    ASSERT_TRUE(acc->FindVertex(gid2, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 2U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 2U);
    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, AdvanceCommandAbort) {
  memgraph::storage::Gid gid1 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid2 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);

    auto vertex1 = acc->CreateVertex();
    gid1 = vertex1.Gid();
    ASSERT_FALSE(acc->FindVertex(gid1, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);

    acc->AdvanceCommand();

    auto vertex2 = acc->CreateVertex();
    gid2 = vertex2.Gid();
    ASSERT_FALSE(acc->FindVertex(gid2, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 1U);
    ASSERT_TRUE(acc->FindVertex(gid2, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 2U);

    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::OLD).has_value());
    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::NEW).has_value());

    acc->Abort();
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    ASSERT_FALSE(acc->FindVertex(gid1, memgraph::storage::View::OLD).has_value());
    ASSERT_FALSE(acc->FindVertex(gid1, memgraph::storage::View::NEW).has_value());
    ASSERT_FALSE(acc->FindVertex(gid2, memgraph::storage::View::OLD).has_value());
    ASSERT_FALSE(acc->FindVertex(gid2, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, SnapshotIsolation) {
  auto acc1 = this->store->Access(memgraph::storage::WRITE);
  auto acc2 = this->store->Access(memgraph::storage::WRITE);

  auto vertex = acc1->CreateVertex();
  auto gid = vertex.Gid();

  ASSERT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 0U);
  EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 1U);
  EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 0U);

  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  ASSERT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 0U);

  acc2->Abort();

  auto acc3 = this->store->Access(memgraph::storage::WRITE);
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::OLD), 1U);
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::NEW), 1U);
  acc3->Abort();
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, AccessorMove) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();

    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);

    auto moved(std::move(acc));

    ASSERT_FALSE(moved->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*moved, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(moved->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*moved, memgraph::storage::View::NEW), 1U);

    ASSERT_TRUE(moved->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 1U);
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);
    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexDeleteCommit) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  auto acc1 = this->store->Access(memgraph::storage::WRITE);  // read transaction
  auto acc2 = this->store->Access(memgraph::storage::WRITE);  // write transaction

  // Create the vertex in transaction 2
  {
    auto vertex = acc2->CreateVertex();
    gid = vertex.Gid();
    ASSERT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 1U);
    ASSERT_TRUE(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc3 = this->store->Access(memgraph::storage::WRITE);  // read transaction
  auto acc4 = this->store->Access(memgraph::storage::WRITE);  // write transaction

  // Check whether the vertex exists in transaction 1
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 0U);

  // Check whether the vertex exists in transaction 3
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::OLD), 1U);
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::NEW), 1U);

  // Delete the vertex in transaction 4
  {
    auto vertex = acc4->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::NEW), 1U);

    auto res = acc4->DeleteVertex(&*vertex);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::NEW), 0U);

    acc4->AdvanceCommand();
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::NEW), 0U);

    ASSERT_TRUE(acc4->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc5 = this->store->Access(memgraph::storage::WRITE);  // read transaction

  // Check whether the vertex exists in transaction 1
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 0U);

  // Check whether the vertex exists in transaction 3
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::OLD), 1U);
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::NEW), 1U);

  // Check whether the vertex exists in transaction 5
  ASSERT_FALSE(acc5->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc5, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc5->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc5, memgraph::storage::View::NEW), 0U);
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexDeleteAbort) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  auto acc1 = this->store->Access(memgraph::storage::WRITE);  // read transaction
  auto acc2 = this->store->Access(memgraph::storage::WRITE);  // write transaction

  // Create the vertex in transaction 2
  {
    auto vertex = acc2->CreateVertex();
    gid = vertex.Gid();
    ASSERT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 1U);
    ASSERT_TRUE(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc3 = this->store->Access(memgraph::storage::WRITE);  // read transaction
  auto acc4 = this->store->Access(memgraph::storage::WRITE);  // write transaction (aborted)

  // Check whether the vertex exists in transaction 1
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 0U);

  // Check whether the vertex exists in transaction 3
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::OLD), 1U);
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::NEW), 1U);

  // Delete the vertex in transaction 4, but abort the transaction
  {
    auto vertex = acc4->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::NEW), 1U);

    auto res = acc4->DeleteVertex(&*vertex);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::NEW), 0U);

    acc4->AdvanceCommand();
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc4, memgraph::storage::View::NEW), 0U);

    acc4->Abort();
  }

  auto acc5 = this->store->Access(memgraph::storage::WRITE);  // read transaction
  auto acc6 = this->store->Access(memgraph::storage::WRITE);  // write transaction

  // Check whether the vertex exists in transaction 1
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 0U);

  // Check whether the vertex exists in transaction 3
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::OLD), 1U);
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::NEW), 1U);

  // Check whether the vertex exists in transaction 5
  ASSERT_TRUE(acc5->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc5, memgraph::storage::View::OLD), 1U);
  ASSERT_TRUE(acc5->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc5, memgraph::storage::View::NEW), 1U);

  // Delete the vertex in transaction 6
  {
    auto vertex = acc6->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);
    EXPECT_EQ(CountVertices(*acc6, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc6, memgraph::storage::View::NEW), 1U);

    auto res = acc6->DeleteVertex(&*vertex);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(CountVertices(*acc6, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc6, memgraph::storage::View::NEW), 0U);

    acc6->AdvanceCommand();
    EXPECT_EQ(CountVertices(*acc6, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc6, memgraph::storage::View::NEW), 0U);

    ASSERT_TRUE(acc6->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc7 = this->store->Access(memgraph::storage::WRITE);  // read transaction

  // Check whether the vertex exists in transaction 1
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 0U);

  // Check whether the vertex exists in transaction 3
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::OLD), 1U);
  ASSERT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc3, memgraph::storage::View::NEW), 1U);

  // Check whether the vertex exists in transaction 5
  ASSERT_TRUE(acc5->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc5, memgraph::storage::View::OLD), 1U);
  ASSERT_TRUE(acc5->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc5, memgraph::storage::View::NEW), 1U);

  // Check whether the vertex exists in transaction 7
  ASSERT_FALSE(acc7->FindVertex(gid, memgraph::storage::View::OLD).has_value());
  EXPECT_EQ(CountVertices(*acc7, memgraph::storage::View::OLD), 0U);
  ASSERT_FALSE(acc7->FindVertex(gid, memgraph::storage::View::NEW).has_value());
  EXPECT_EQ(CountVertices(*acc7, memgraph::storage::View::NEW), 0U);

  // Commit all accessors
  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  ASSERT_TRUE(acc3->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  ASSERT_TRUE(acc5->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  ASSERT_TRUE(acc7->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexDeleteSerializationError) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertex
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc1 = this->store->Access(memgraph::storage::WRITE);
  auto acc2 = this->store->Access(memgraph::storage::WRITE);

  // Delete vertex in accessor 1
  {
    auto vertex = acc1->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 1U);

    {
      auto res = acc1->DeleteVertex(&*vertex);
      ASSERT_TRUE(res.has_value());
      ASSERT_TRUE(res.value());
      EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 1U);
      EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 0U);
    }

    {
      auto res = acc1->DeleteVertex(&*vertex);
      ASSERT_TRUE(res.has_value());
      ASSERT_FALSE(res.value());
      EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 1U);
      EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 0U);
    }

    acc1->AdvanceCommand();
    EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc1, memgraph::storage::View::NEW), 0U);
  }

  // Delete vertex in accessor 2
  {
    auto vertex = acc2->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::OLD), 1U);
    EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 1U);
    auto res = acc2->DeleteVertex(&*vertex);
    if (std::is_same<TypeParam, memgraph::storage::InMemoryStorage>::value) {
      // Serialization error for disk will be on commit
      ASSERT_FALSE(res.has_value());
      ASSERT_EQ(res.error(), memgraph::storage::Error::SERIALIZATION_ERROR);
    }

    EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::OLD), 1U);
    if (std::is_same<TypeParam, memgraph::storage::InMemoryStorage>::value) {
      // Beucase of pessimistic Serialization error happened on DeleteVertex() function
      EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 1U);
    } else {
      EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 0U);
    }

    acc2->AdvanceCommand();
    if (std::is_same<TypeParam, memgraph::storage::InMemoryStorage>::value) {
      EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::OLD), 1U);
      EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 1U);
    } else {
      EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::OLD), 0U);
      EXPECT_EQ(CountVertices(*acc2, memgraph::storage::View::NEW), 0U);
    }
  }

  // Finalize both accessors
  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  if (std::is_same<TypeParam, memgraph::storage::InMemoryStorage>::value) {
    acc2->Abort();
  } else {
    auto res = acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs());
    ASSERT_FALSE(res.has_value());
    ASSERT_EQ(std::get<memgraph::storage::SerializationError>(res.error()), memgraph::storage::SerializationError());
  }

  // Check whether the vertex exists
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_FALSE(vertex);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexDeleteSpecialCases) {
  memgraph::storage::Gid gid1 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid2 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertex and delete it in the same transaction, but abort the
  // transaction
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid1 = vertex.Gid();
    ASSERT_FALSE(acc->FindVertex(gid1, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc->FindVertex(gid1, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);
    auto res = acc->DeleteVertex(&vertex);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    acc->AdvanceCommand();
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    acc->Abort();
  }

  // Create vertex and delete it in the same transaction
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid2 = vertex.Gid();
    ASSERT_FALSE(acc->FindVertex(gid2, memgraph::storage::View::OLD).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    ASSERT_TRUE(acc->FindVertex(gid2, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 1U);
    auto res = acc->DeleteVertex(&vertex);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    acc->AdvanceCommand();
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the vertices exist
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    ASSERT_FALSE(acc->FindVertex(gid1, memgraph::storage::View::OLD).has_value());
    ASSERT_FALSE(acc->FindVertex(gid1, memgraph::storage::View::NEW).has_value());
    ASSERT_FALSE(acc->FindVertex(gid2, memgraph::storage::View::OLD).has_value());
    ASSERT_FALSE(acc->FindVertex(gid2, memgraph::storage::View::NEW).has_value());
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::OLD), 0U);
    EXPECT_EQ(CountVertices(*acc, memgraph::storage::View::NEW), 0U);
    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexDeleteLabel) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create the vertex
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Add label, delete the vertex and check the label API (same command)
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    // Check whether label 5 exists
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    // Add label 5
    ASSERT_TRUE(vertex->AddLabel(label).value());

    // Check whether label 5 exists
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    // Delete the vertex
    ASSERT_TRUE(acc->DeleteVertex(&*vertex).value());

    // Check whether label 5 exists
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_EQ(vertex->HasLabel(label, memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);

    // Try to add the label
    {
      auto ret = vertex->AddLabel(label);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::DELETED_OBJECT);
    }

    // Try to remove the label
    {
      auto ret = vertex->RemoveLabel(label);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::DELETED_OBJECT);
    }

    acc->Abort();
  }

  // Add label, delete the vertex and check the label API (different command)
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    // Check whether label 5 exists
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    // Add label 5
    ASSERT_TRUE(vertex->AddLabel(label).value());

    // Check whether label 5 exists
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    // Advance command
    acc->AdvanceCommand();

    // Check whether label 5 exists
    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    // Delete the vertex
    ASSERT_TRUE(acc->DeleteVertex(&*vertex).value());

    // Check whether label 5 exists
    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_EQ(vertex->HasLabel(label, memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);

    // Advance command
    acc->AdvanceCommand();

    // Check whether label 5 exists
    ASSERT_EQ(vertex->HasLabel(label, memgraph::storage::View::OLD).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex->HasLabel(label, memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);

    // Try to add the label
    {
      auto ret = vertex->AddLabel(label);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::DELETED_OBJECT);
    }

    // Try to remove the label
    {
      auto ret = vertex->RemoveLabel(label);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::DELETED_OBJECT);
    }

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexDeleteProperty) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create the vertex
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD).has_value());
    ASSERT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Set property, delete the vertex and check the property API (same command)
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    // Check whether property 5 exists
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    // Set property 5 to "nandare"
    ASSERT_TRUE(vertex->SetProperty(property, memgraph::storage::PropertyValue("nandare"))->IsNull());

    // Check whether property 5 exists
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    // Delete the vertex
    ASSERT_TRUE(acc->DeleteVertex(&*vertex).value());

    // Check whether label 5 exists
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW).error(),
              memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);

    // Try to set the property
    {
      auto ret = vertex->SetProperty(property, memgraph::storage::PropertyValue("haihai"));
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::DELETED_OBJECT);
    }

    acc->Abort();
  }

  // Set property, delete the vertex and check the property API (different
  // command)
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    // Check whether property 5 exists
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    // Set property 5 to "nandare"
    ASSERT_TRUE(vertex->SetProperty(property, memgraph::storage::PropertyValue("nandare"))->IsNull());

    // Check whether property 5 exists
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    // Advance command
    acc->AdvanceCommand();

    // Check whether property 5 exists
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    // Delete the vertex
    ASSERT_TRUE(acc->DeleteVertex(&*vertex).value());

    // Check whether property 5 exists
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW).error(),
              memgraph::storage::Error::DELETED_OBJECT);
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);

    // Advance command
    acc->AdvanceCommand();

    // Check whether property 5 exists
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD).error(),
              memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW).error(),
              memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);

    // Try to set the property
    {
      auto ret = vertex->SetProperty(property, memgraph::storage::PropertyValue("haihai"));
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::DELETED_OBJECT);
    }

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexLabelCommit) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();

    auto label = acc->NameToLabel("label5");

    ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex.Labels(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex.AddLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_TRUE(res.value());
    }

    ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
    {
      auto labels = vertex.Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    {
      auto res = vertex.AddLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_FALSE(res.value());
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    spdlog::debug("Commit done");
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    auto other_label = acc->NameToLabel("other");

    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::NEW).value());

    acc->Abort();
    spdlog::debug("Abort done");
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    {
      auto res = vertex->RemoveLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_TRUE(res.value());
    }

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex->RemoveLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_FALSE(res.value());
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    spdlog::debug("Commit done");
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    auto other_label = acc->NameToLabel("other");

    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::NEW).value());

    acc->Abort();
    spdlog::debug("Abort done");
  }
}

// Whether a vertex carries any label is what the `%` label wildcard asks. It answers for the label set of the
// view it is given, so an uncommitted change is visible under NEW and not under OLD.
TYPED_TEST(StorageV2Test, VertexHasAnyLabel) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Whatever the answer, it is the one the label set gives: the two must not drift apart.
  auto agrees_with_the_label_set = [](const auto &vertex, memgraph::storage::View view) {
    auto any = vertex.HasAnyLabel(view);
    auto labels = vertex.Labels(view);
    ASSERT_EQ(any.has_value(), labels.has_value());
    if (any.has_value()) EXPECT_EQ(*any, !labels->empty());
  };

  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();

    EXPECT_FALSE(vertex.HasAnyLabel(memgraph::storage::View::NEW).value());
    agrees_with_the_label_set(vertex, memgraph::storage::View::NEW);

    ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("label5")).has_value());

    EXPECT_TRUE(vertex.HasAnyLabel(memgraph::storage::View::NEW).value());
    agrees_with_the_label_set(vertex, memgraph::storage::View::NEW);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    EXPECT_TRUE(vertex->HasAnyLabel(memgraph::storage::View::OLD).value());
    EXPECT_TRUE(vertex->HasAnyLabel(memgraph::storage::View::NEW).value());

    // Dropping the only label empties the set under NEW, while OLD still reads the committed one.
    ASSERT_TRUE(vertex->RemoveLabel(acc->NameToLabel("label5")).has_value());

    EXPECT_TRUE(vertex->HasAnyLabel(memgraph::storage::View::OLD).value());
    EXPECT_FALSE(vertex->HasAnyLabel(memgraph::storage::View::NEW).value());
    agrees_with_the_label_set(*vertex, memgraph::storage::View::OLD);
    agrees_with_the_label_set(*vertex, memgraph::storage::View::NEW);

    acc->Abort();
  }
  {
    // The abort put the label back, so the committed answer is the one that stands.
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    EXPECT_TRUE(vertex->HasAnyLabel(memgraph::storage::View::OLD).value());
    EXPECT_TRUE(vertex->HasAnyLabel(memgraph::storage::View::NEW).value());

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexLabelAbort) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create the vertex.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Add label 5, but abort the transaction.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex->AddLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_TRUE(res.value());
    }

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    {
      auto res = vertex->AddLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_FALSE(res.value());
    }

    acc->Abort();
  }

  // Check that label 5 doesn't exist.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    auto other_label = acc->NameToLabel("other");

    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::NEW).value());

    acc->Abort();
  }

  // Add label 5.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex->AddLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_TRUE(res.value());
    }

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    {
      auto res = vertex->AddLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_FALSE(res.value());
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check that label 5 exists.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    auto other_label = acc->NameToLabel("other");

    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::NEW).value());

    acc->Abort();
  }

  // Remove label 5, but abort the transaction.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    {
      auto res = vertex->RemoveLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_TRUE(res.value());
    }

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex->RemoveLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_FALSE(res.value());
    }

    acc->Abort();
  }

  // Check that label 5 exists.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    auto other_label = acc->NameToLabel("other");

    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::NEW).value());

    acc->Abort();
  }

  // Remove label 5.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    {
      auto res = vertex->RemoveLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_TRUE(res.value());
    }

    ASSERT_TRUE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label);
    }

    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex->RemoveLabel(label);
      ASSERT_TRUE(res.has_value());
      ASSERT_FALSE(res.value());
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check that label 5 doesn't exist.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label = acc->NameToLabel("label5");

    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    auto other_label = acc->NameToLabel("other");

    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(other_label, memgraph::storage::View::NEW).value());

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexLabelSerializationError) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc1 = this->store->Access(memgraph::storage::WRITE);
  auto acc2 = this->store->Access(memgraph::storage::WRITE);

  // Add label 1 in accessor 1.
  {
    auto vertex = acc1->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label1 = acc1->NameToLabel("label1");
    auto label2 = acc1->NameToLabel("label2");

    ASSERT_FALSE(vertex->HasLabel(label1, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label1, memgraph::storage::View::NEW).value());
    ASSERT_FALSE(vertex->HasLabel(label2, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label2, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex->AddLabel(label1);
      ASSERT_TRUE(res.has_value());
      ASSERT_TRUE(res.value());
    }

    ASSERT_FALSE(vertex->HasLabel(label1, memgraph::storage::View::OLD).value());
    ASSERT_TRUE(vertex->HasLabel(label1, memgraph::storage::View::NEW).value());
    ASSERT_FALSE(vertex->HasLabel(label2, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label2, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label1);
    }

    {
      auto res = vertex->AddLabel(label1);
      ASSERT_TRUE(res.has_value());
      ASSERT_FALSE(res.value());
    }
  }

  // Add label 2 in accessor 2.
  {
    auto vertex = acc2->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label1 = acc2->NameToLabel("label1");
    auto label2 = acc2->NameToLabel("label2");

    ASSERT_FALSE(vertex->HasLabel(label1, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label1, memgraph::storage::View::NEW).value());
    ASSERT_FALSE(vertex->HasLabel(label2, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label2, memgraph::storage::View::NEW).value());
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Labels(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex->AddLabel(label2);
      if (std::is_same<TypeParam, memgraph::storage::InMemoryStorage>::value) {
        // InMemoryStorage works with pessimistic transactions.
        ASSERT_FALSE(res.has_value());
        ASSERT_EQ(res.error(), memgraph::storage::Error::SERIALIZATION_ERROR);
      } else {
        // Disk storage works with optimistic transactions.
        ASSERT_TRUE(res.has_value());
        ASSERT_TRUE(res.value());
      }
    }
  }

  // Finalize both accessors.
  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  if (std::is_same<TypeParam, memgraph::storage::InMemoryStorage>::value) {
    acc2->Abort();
  } else {
    // Disk storage works with optimistic transactions. So on write conflict, transaction fails on commit.
    auto res = acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs());
    ASSERT_FALSE(res.has_value());
    ASSERT_EQ(std::get<memgraph::storage::SerializationError>(res.error()), memgraph::storage::SerializationError());
  }

  // Check which labels exist.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto label1 = acc->NameToLabel("label1");
    auto label2 = acc->NameToLabel("label2");

    ASSERT_TRUE(vertex->HasLabel(label1, memgraph::storage::View::OLD).value());
    ASSERT_FALSE(vertex->HasLabel(label2, memgraph::storage::View::OLD).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::OLD).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label1);
    }

    ASSERT_TRUE(vertex->HasLabel(label1, memgraph::storage::View::NEW).value());
    ASSERT_FALSE(vertex->HasLabel(label2, memgraph::storage::View::NEW).value());
    {
      auto labels = vertex->Labels(memgraph::storage::View::NEW).value();
      ASSERT_EQ(labels.size(), 1);
      ASSERT_EQ(labels[0], label1);
    }

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexPropertyCommit) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = vertex.SetProperty(property, memgraph::storage::PropertyValue("temporary"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "temporary");
    {
      auto properties = vertex.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "temporary");
    }

    {
      auto old_value = vertex.SetProperty(property, memgraph::storage::PropertyValue("nandare"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    {
      auto old_value = vertex->SetProperty(property, memgraph::storage::PropertyValue());
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = vertex->SetProperty(property, memgraph::storage::PropertyValue());
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexPropertyAbort) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create the vertex.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Set property 5 to "nandare", but abort the transaction.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = vertex->SetProperty(property, memgraph::storage::PropertyValue("temporary"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "temporary");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "temporary");
    }

    {
      auto old_value = vertex->SetProperty(property, memgraph::storage::PropertyValue("nandare"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    acc->Abort();
  }

  // Check that property 5 is null.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }

  // Set property 5 to "nandare".
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = vertex->SetProperty(property, memgraph::storage::PropertyValue("temporary"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "temporary");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "temporary");
    }

    {
      auto old_value = vertex->SetProperty(property, memgraph::storage::PropertyValue("nandare"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check that property 5 is "nandare".
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }

  // Set property 5 to null, but abort the transaction.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    {
      auto old_value = vertex->SetProperty(property, memgraph::storage::PropertyValue());
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    acc->Abort();
  }

  // Check that property 5 is "nandare".
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }

  // Set property 5 to null.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    {
      auto old_value = vertex->SetProperty(property, memgraph::storage::PropertyValue());
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(vertex->GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check that property 5 is null.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexPropertySerializationError) {
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc1 = this->store->Access(memgraph::storage::WRITE);
  auto acc2 = this->store->Access(memgraph::storage::WRITE);

  // Set property 1 to 123 in accessor 1.
  {
    auto vertex = acc1->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property1 = acc1->NameToProperty("property1");
    auto property2 = acc1->NameToProperty("property2");

    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = vertex->SetProperty(property1, memgraph::storage::PropertyValue(123));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::OLD)->IsNull());
    ASSERT_EQ(vertex->GetProperty(property1, memgraph::storage::View::NEW)->ValueInt(), 123);
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property1].ValueInt(), 123);
    }
  }

  // Set property 2 to "nandare" in accessor 2.
  {
    auto vertex = acc2->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property1 = acc2->NameToProperty("property1");
    auto property2 = acc2->NameToProperty("property2");

    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = vertex->SetProperty(property2, memgraph::storage::PropertyValue("nandare"));
      if (std::is_same<TypeParam, memgraph::storage::InMemoryStorage>::value) {
        // InMemoryStorage works with pessimistic transactions.
        ASSERT_FALSE(res.has_value());
        ASSERT_EQ(res.error(), memgraph::storage::Error::SERIALIZATION_ERROR);
      } else {
        // Disk storage works with optimistic transactions.
        ASSERT_TRUE(res.has_value());
        ASSERT_TRUE(res->IsNull());
      }
    }
  }

  // Finalize both accessors.
  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  if (std::is_same<TypeParam, memgraph::storage::InMemoryStorage>::value) {
    acc2->Abort();
  } else {
    // Disk storage works with optimistic transactions. So on write conflict, transaction fails on commit.
    auto res = acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs());
    ASSERT_FALSE(res.has_value());
    ASSERT_EQ(std::get<memgraph::storage::SerializationError>(res.error()), memgraph::storage::SerializationError());
  }

  // Check which properties exist.
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto property1 = acc->NameToProperty("property1");
    auto property2 = acc->NameToProperty("property2");

    ASSERT_EQ(vertex->GetProperty(property1, memgraph::storage::View::OLD)->ValueInt(), 123);
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    {
      auto properties = vertex->Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property1].ValueInt(), 123);
    }

    ASSERT_EQ(vertex->GetProperty(property1, memgraph::storage::View::NEW)->ValueInt(), 123);
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    {
      auto properties = vertex->Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property1].ValueInt(), 123);
    }

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, VertexLabelPropertyMixed) {
  auto acc = this->store->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();

  auto label = acc->NameToLabel("label5");
  auto property = acc->NameToProperty("property5");

  // Check whether label 5 and property 5 exist
  ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::NEW)->size(), 0);
  ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::NEW)->size(), 0);

  // Add label 5
  ASSERT_TRUE(vertex.AddLabel(label).value());

  // Check whether label 5 and property 5 exist
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  {
    auto labels = vertex.Labels(memgraph::storage::View::NEW).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::NEW)->size(), 0);

  // Advance command
  acc->AdvanceCommand();

  // Check whether label 5 and property 5 exist
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  {
    auto labels = vertex.Labels(memgraph::storage::View::OLD).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  {
    auto labels = vertex.Labels(memgraph::storage::View::NEW).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::OLD)->IsNull());
  ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::OLD)->size(), 0);
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::NEW)->size(), 0);

  // Set property 5 to "nandare"
  ASSERT_TRUE(vertex.SetProperty(property, memgraph::storage::PropertyValue("nandare"))->IsNull());

  // Check whether label 5 and property 5 exist
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  {
    auto labels = vertex.Labels(memgraph::storage::View::OLD).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  {
    auto labels = vertex.Labels(memgraph::storage::View::NEW).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::OLD)->IsNull());
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::OLD)->size(), 0);
  {
    auto properties = vertex.Properties(memgraph::storage::View::NEW).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "nandare");
  }

  // Advance command
  acc->AdvanceCommand();

  // Check whether label 5 and property 5 exist
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  {
    auto labels = vertex.Labels(memgraph::storage::View::OLD).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  {
    auto labels = vertex.Labels(memgraph::storage::View::NEW).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
  {
    auto properties = vertex.Properties(memgraph::storage::View::OLD).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "nandare");
  }
  {
    auto properties = vertex.Properties(memgraph::storage::View::NEW).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "nandare");
  }

  // Set property 5 to "haihai"
  ASSERT_FALSE(vertex.SetProperty(property, memgraph::storage::PropertyValue("haihai"))->IsNull());

  // Check whether label 5 and property 5 exist
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  {
    auto labels = vertex.Labels(memgraph::storage::View::OLD).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  {
    auto labels = vertex.Labels(memgraph::storage::View::NEW).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "haihai");
  {
    auto properties = vertex.Properties(memgraph::storage::View::OLD).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "nandare");
  }
  {
    auto properties = vertex.Properties(memgraph::storage::View::NEW).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "haihai");
  }

  // Advance command
  acc->AdvanceCommand();

  // Check whether label 5 and property 5 exist
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  {
    auto labels = vertex.Labels(memgraph::storage::View::OLD).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  {
    auto labels = vertex.Labels(memgraph::storage::View::NEW).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "haihai");
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "haihai");
  {
    auto properties = vertex.Properties(memgraph::storage::View::OLD).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "haihai");
  }
  {
    auto properties = vertex.Properties(memgraph::storage::View::NEW).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "haihai");
  }

  // Remove label 5
  ASSERT_TRUE(vertex.RemoveLabel(label).value());

  // Check whether label 5 and property 5 exist
  ASSERT_TRUE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  {
    auto labels = vertex.Labels(memgraph::storage::View::OLD).value();
    ASSERT_EQ(labels.size(), 1);
    ASSERT_EQ(labels[0], label);
  }
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::NEW)->size(), 0);
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "haihai");
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "haihai");
  {
    auto properties = vertex.Properties(memgraph::storage::View::OLD).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "haihai");
  }
  {
    auto properties = vertex.Properties(memgraph::storage::View::NEW).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "haihai");
  }

  // Advance command
  acc->AdvanceCommand();

  // Check whether label 5 and property 5 exist
  ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::OLD)->size(), 0);
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::NEW)->size(), 0);
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "haihai");
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "haihai");
  {
    auto properties = vertex.Properties(memgraph::storage::View::OLD).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "haihai");
  }
  {
    auto properties = vertex.Properties(memgraph::storage::View::NEW).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "haihai");
  }

  // Set property 5 to null
  ASSERT_FALSE(vertex.SetProperty(property, memgraph::storage::PropertyValue())->IsNull());

  // Check whether label 5 and property 5 exist
  ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::OLD)->size(), 0);
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::NEW)->size(), 0);
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "haihai");
  ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
  {
    auto properties = vertex.Properties(memgraph::storage::View::OLD).value();
    ASSERT_EQ(properties.size(), 1);
    ASSERT_EQ(properties[property].ValueString(), "haihai");
  }
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::NEW)->size(), 0);

  // Advance command
  acc->AdvanceCommand();

  // Check whether label 5 and property 5 exist
  ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::OLD).value());
  ASSERT_FALSE(vertex.HasLabel(label, memgraph::storage::View::NEW).value());
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::OLD)->size(), 0);
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::NEW)->size(), 0);
  ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
  ASSERT_TRUE(vertex.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::OLD)->size(), 0);
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::NEW)->size(), 0);

  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

TYPED_TEST(StorageV2Test, VertexPropertyClear) {
  memgraph::storage::Gid gid;
  auto property1 = this->store->NameToProperty("property1");
  auto property2 = this->store->NameToProperty("property2");
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();

    auto old_value = vertex.SetProperty(property1, memgraph::storage::PropertyValue("value"));
    ASSERT_TRUE(old_value.has_value());
    ASSERT_TRUE(old_value->IsNull());

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    ASSERT_EQ(vertex->GetProperty(property1, memgraph::storage::View::OLD)->ValueString(), "value");
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    ASSERT_THAT(vertex->Properties(memgraph::storage::View::OLD).value(),
                UnorderedElementsAre(std::pair(property1, memgraph::storage::PropertyValue("value"))));

    {
      auto old_values = vertex->ClearProperties();
      ASSERT_TRUE(old_values.has_value());
      ASSERT_FALSE(old_values->empty());
    }

    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW).value().size(), 0);

    {
      auto old_values = vertex->ClearProperties();
      ASSERT_TRUE(old_values.has_value());
      ASSERT_TRUE(old_values->empty());
    }

    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW).value().size(), 0);

    acc->Abort();
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    auto old_value = vertex->SetProperty(property2, memgraph::storage::PropertyValue(42));
    ASSERT_TRUE(old_value.has_value());
    ASSERT_TRUE(old_value->IsNull());

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    ASSERT_EQ(vertex->GetProperty(property1, memgraph::storage::View::OLD)->ValueString(), "value");
    ASSERT_EQ(vertex->GetProperty(property2, memgraph::storage::View::OLD)->ValueInt(), 42);
    ASSERT_THAT(vertex->Properties(memgraph::storage::View::OLD).value(),
                UnorderedElementsAre(std::pair(property1, memgraph::storage::PropertyValue("value")),
                                     std::pair(property2, memgraph::storage::PropertyValue(42))));

    {
      auto old_values = vertex->ClearProperties();
      ASSERT_TRUE(old_values.has_value());
      ASSERT_FALSE(old_values->empty());
    }

    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW).value().size(), 0);

    {
      auto old_values = vertex->ClearProperties();
      ASSERT_TRUE(old_values.has_value());
      ASSERT_TRUE(old_values->empty());
    }

    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW).value().size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    ASSERT_TRUE(vertex->GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(vertex->GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(vertex->Properties(memgraph::storage::View::NEW).value().size(), 0);

    acc->Abort();
  }
}

TYPED_TEST(StorageV2Test, VertexNonexistentLabelPropertyEdgeAPI) {
  auto label = this->store->NameToLabel("label");
  auto property = this->store->NameToProperty("property");

  auto acc = this->store->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();

  // Check state before (OLD view).
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.HasLabel(label, memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::OLD).error(),
            memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.InEdges(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.OutEdges(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.InDegree(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.OutDegree(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);

  // Check state before (NEW view).
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::NEW)->size(), 0);
  ASSERT_EQ(*vertex.HasLabel(label, memgraph::storage::View::NEW), false);
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::NEW)->size(), 0);
  ASSERT_EQ(*vertex.GetProperty(property, memgraph::storage::View::NEW), memgraph::storage::PropertyValue());
  ASSERT_EQ(vertex.InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
  ASSERT_EQ(vertex.OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
  ASSERT_EQ(*vertex.InDegree(memgraph::storage::View::NEW), 0);
  ASSERT_EQ(*vertex.OutDegree(memgraph::storage::View::NEW), 0);

  // Modify vertex.
  ASSERT_TRUE(vertex.AddLabel(label).has_value());
  ASSERT_TRUE(vertex.SetProperty(property, memgraph::storage::PropertyValue("value")).has_value());
  ASSERT_TRUE(acc->CreateEdge(&vertex, &vertex, acc->NameToEdgeType("edge")).has_value());

  // Check state after (OLD view).
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.HasLabel(label, memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.GetProperty(property, memgraph::storage::View::OLD).error(),
            memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.InEdges(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.OutEdges(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.InDegree(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(vertex.OutDegree(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);

  // Check state after (NEW view).
  ASSERT_EQ(vertex.Labels(memgraph::storage::View::NEW)->size(), 1);
  ASSERT_EQ(*vertex.HasLabel(label, memgraph::storage::View::NEW), true);
  ASSERT_EQ(vertex.Properties(memgraph::storage::View::NEW)->size(), 1);
  ASSERT_EQ(*vertex.GetProperty(property, memgraph::storage::View::NEW), memgraph::storage::PropertyValue("value"));
  ASSERT_EQ(vertex.InEdges(memgraph::storage::View::NEW)->edges.size(), 1);
  ASSERT_EQ(vertex.OutEdges(memgraph::storage::View::NEW)->edges.size(), 1);
  ASSERT_EQ(*vertex.InDegree(memgraph::storage::View::NEW), 1);
  ASSERT_EQ(*vertex.OutDegree(memgraph::storage::View::NEW), 1);

  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

TYPED_TEST(StorageV2Test, VertexVisibilitySingleTransaction) {
  auto acc1 = this->store->Access(memgraph::storage::WRITE);
  auto acc2 = this->store->Access(memgraph::storage::WRITE);

  auto vertex = acc1->CreateVertex();
  auto gid = vertex.Gid();

  EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

  ASSERT_TRUE(vertex.AddLabel(acc1->NameToLabel("label")).has_value());

  EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

  ASSERT_TRUE(vertex.SetProperty(acc1->NameToProperty("meaning"), memgraph::storage::PropertyValue(42)).has_value());

  auto acc3 = this->store->Access(memgraph::storage::WRITE);

  EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
  EXPECT_FALSE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

  ASSERT_TRUE(acc1->DeleteVertex(&vertex).has_value());

  EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
  EXPECT_FALSE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

  acc1->AdvanceCommand();
  acc3->AdvanceCommand();

  EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
  EXPECT_FALSE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
  EXPECT_FALSE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

  acc1->Abort();
  acc2->Abort();
  acc3->Abort();
}

TYPED_TEST(StorageV2Test, VertexVisibilityMultipleTransactions) {
  memgraph::storage::Gid gid;

  {
    auto acc1 = this->store->Access(memgraph::storage::WRITE);
    auto acc2 = this->store->Access(memgraph::storage::WRITE);

    auto vertex = acc1->CreateVertex();
    gid = vertex.Gid();

    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

    acc2->AdvanceCommand();

    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

    acc1->AdvanceCommand();

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

    ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    ASSERT_TRUE(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  {
    auto acc1 = this->store->Access(memgraph::storage::WRITE);
    auto acc2 = this->store->Access(memgraph::storage::WRITE);

    auto vertex = acc1->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

    ASSERT_TRUE(vertex->AddLabel(acc1->NameToLabel("label")).has_value());

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

    acc1->AdvanceCommand();

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

    acc2->AdvanceCommand();

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));

    ASSERT_TRUE(vertex->SetProperty(acc1->NameToProperty("meaning"), memgraph::storage::PropertyValue(42)).has_value());

    auto acc3 = this->store->Access(memgraph::storage::WRITE);

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc1->AdvanceCommand();

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc2->AdvanceCommand();

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc3->AdvanceCommand();

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    ASSERT_TRUE(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    ASSERT_TRUE(acc3->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  {
    auto acc1 = this->store->Access(memgraph::storage::WRITE);
    auto acc2 = this->store->Access(memgraph::storage::WRITE);

    auto vertex = acc1->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    ASSERT_TRUE(acc1->DeleteVertex(&*vertex).has_value());

    auto acc3 = this->store->Access(memgraph::storage::WRITE);

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc2->AdvanceCommand();

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc1->AdvanceCommand();

    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc3->AdvanceCommand();

    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc1->Abort();
    acc2->Abort();
    acc3->Abort();
  }

  {
    auto acc = this->store->Access(memgraph::storage::WRITE);

    EXPECT_TRUE(acc->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW));

    acc->AdvanceCommand();

    EXPECT_TRUE(acc->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc->FindVertex(gid, memgraph::storage::View::NEW));

    acc->Abort();
  }

  {
    auto acc1 = this->store->Access(memgraph::storage::WRITE);
    auto acc2 = this->store->Access(memgraph::storage::WRITE);

    auto vertex = acc1->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);

    ASSERT_TRUE(acc1->DeleteVertex(&*vertex).has_value());

    auto acc3 = this->store->Access(memgraph::storage::WRITE);

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc2->AdvanceCommand();

    EXPECT_TRUE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc1->AdvanceCommand();

    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    acc3->AdvanceCommand();

    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc1->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc2->FindVertex(gid, memgraph::storage::View::NEW));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_TRUE(acc3->FindVertex(gid, memgraph::storage::View::NEW));

    ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    ASSERT_TRUE(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    ASSERT_TRUE(acc3->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  {
    auto acc = this->store->Access(memgraph::storage::WRITE);

    EXPECT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc->FindVertex(gid, memgraph::storage::View::NEW));

    acc->AdvanceCommand();

    EXPECT_FALSE(acc->FindVertex(gid, memgraph::storage::View::OLD));
    EXPECT_FALSE(acc->FindVertex(gid, memgraph::storage::View::NEW));

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(StorageV2Test, DeletedVertexAccessor) {
  const auto property = this->store->NameToProperty("property");
  const memgraph::storage::PropertyValue property_value{"property_value"};

  std::optional<memgraph::storage::Gid> gid;
  // Create the vertex
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(vertex.SetProperty(property, property_value).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc = this->store->Access(memgraph::storage::WRITE);
  auto vertex = acc->FindVertex(*gid, memgraph::storage::View::OLD);
  ASSERT_TRUE(vertex);
  auto maybe_deleted_vertex = acc->DeleteVertex(&*vertex);
  ASSERT_TRUE(maybe_deleted_vertex.has_value());

  auto deleted_vertex = maybe_deleted_vertex.value();
  ASSERT_TRUE(deleted_vertex);
  // you cannot modify deleted vertex
  ASSERT_FALSE(deleted_vertex->ClearProperties().has_value());

  // you can call read only methods
  const auto maybe_property = deleted_vertex->GetProperty(property, memgraph::storage::View::OLD);
  ASSERT_TRUE(maybe_property.has_value());
  ASSERT_EQ(property_value, *maybe_property);
  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  {
    // you can call read only methods and get valid results even after the
    // transaction which deleted the vertex committed, but only if the transaction
    // accessor is still alive
    const auto maybe_property = deleted_vertex->GetProperty(property, memgraph::storage::View::OLD);
    ASSERT_TRUE(maybe_property.has_value());
    ASSERT_EQ(property_value, *maybe_property);
  }
}

TYPED_TEST(StorageV2Test, UpdatesLabelsCountAfterCommit) {
  auto label1 = this->store->NameToLabel("Person");
  auto label2 = this->store->NameToLabel("Customer");
  auto label3 = this->store->NameToLabel("Employee");

  memgraph::storage::Gid v1_gid, v2_gid;

  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto v1 = acc->CreateVertex();
    v1_gid = v1.Gid();
    auto v2 = acc->CreateVertex();
    v2_gid = v2.Gid();

    ASSERT_TRUE(v1.AddLabel(label1));
    ASSERT_TRUE(v2.AddLabel(label1));
    ASSERT_TRUE(v2.AddLabel(label2));

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 2);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 0);
  }

  // Check commited AddLabel
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto v1 = acc->FindVertex(v1_gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(v1->AddLabel(label3));
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 2);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 1);
  }

  // Check commited RemoveLabel
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto v2 = acc->FindVertex(v2_gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(v2->RemoveLabel(label1));
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 1);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 1);
  }

  // Check commited CreateVertex
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();

    ASSERT_TRUE(vertex.AddLabel(label3));
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 1);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 2);
  }

  // Check commited DeleteVertex
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto v2 = acc->FindVertex(v2_gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(v2);
    ASSERT_TRUE(acc->DeleteVertex(&*v2));
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 1);
    ASSERT_EQ(counts[label2], 0);
    ASSERT_EQ(counts[label3], 2);
  }
}

TYPED_TEST(StorageV2Test, UpdatesLabelsCountAfterAbort) {
  auto label1 = this->store->NameToLabel("Person");
  auto label2 = this->store->NameToLabel("Customer");
  auto label3 = this->store->NameToLabel("Employee");

  memgraph::storage::Gid v1_gid, v2_gid;

  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto v1 = acc->CreateVertex();
    v1_gid = v1.Gid();
    auto v2 = acc->CreateVertex();
    v2_gid = v2.Gid();

    ASSERT_TRUE(v1.AddLabel(label1));
    ASSERT_TRUE(v2.AddLabel(label1));
    ASSERT_TRUE(v2.AddLabel(label2));

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 2);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 0);
  }

  // Check aborted AddLabel
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto v1 = acc->FindVertex(v1_gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(v1->AddLabel(label3));
    acc->Abort();
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 2);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 0);
  }

  // Check aborted RemoveLabel
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto v2 = acc->FindVertex(v2_gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(v2->RemoveLabel(label1));
    acc->Abort();
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 2);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 0);
  }

  // Check aborted CreateVertex
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();

    ASSERT_TRUE(vertex.AddLabel(label3));

    acc->Abort();
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 2);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 0);
  }

  // Check aborted DeleteVertex
  {
    auto acc = this->store->Access(memgraph::storage::WRITE);
    auto v2 = acc->FindVertex(v2_gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(v2);
    ASSERT_TRUE(acc->DeleteVertex(&*v2));
    acc->Abort();
  }

  {
    auto counts = this->store->GetLabelCounts();
    ASSERT_EQ(counts[label1], 2);
    ASSERT_EQ(counts[label2], 1);
    ASSERT_EQ(counts[label3], 0);
  }
}

// A GC pass in analytical mode must never block a UNIQUE acquirer out. GC picks its lock mode by
// reading storage_mode_ under a shared hold; escalating that hold rather than replacing it would
// deadlock against a UNIQUE acquirer registering as pending in between, since the WRITE guard
// condition is gated on unique_pending_ and that acquirer waits on the READ still held.
//
// The acquirers take a timeout so such a deadlock reports as a timeout instead of hanging the
// binary. GC holds one mode at a time, so its holds are short and no acquirer should time out.
TEST(StorageAnalyticalGcTest, GcDoesNotBlockOutUniqueAcquirers) {
  using namespace std::chrono_literals;
  constexpr auto kUniqueTimeout = 500ms;
  constexpr auto kDuration = 2s;
  constexpr int kGcThreads = 4;
  constexpr int kUniqueThreads = 1;

  memgraph::storage::InMemoryStorage store{memgraph::storage::Config{
      .transaction{.isolation_level = memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION}}};
  store.SetStorageMode(memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL);

  std::atomic<bool> stop{false};
  std::atomic<int> unique_timeouts{0};
  std::atomic<int> unique_acquisitions{0};

  std::vector<std::jthread> threads;
  threads.reserve(kGcThreads + kUniqueThreads);

  for (int i = 0; i < kGcThreads; ++i) {
    threads.emplace_back([&] {
      // Qualified: InMemoryStorage's two-arg override hides the base's no-arg convenience overload.
      while (!stop.load(std::memory_order_relaxed)) store.Storage::FreeMemory();
    });
  }

  for (int i = 0; i < kUniqueThreads; ++i) {
    threads.emplace_back([&] {
      while (!stop.load(std::memory_order_relaxed)) {
        try {
          auto acc = store.UniqueAccess(std::nullopt, kUniqueTimeout);
          unique_acquisitions.fetch_add(1, std::memory_order_relaxed);
          acc->Abort();
        } catch (memgraph::storage::UniqueAccessTimeout const &) {
          unique_timeouts.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }

  std::this_thread::sleep_for(kDuration);
  stop.store(true, std::memory_order_relaxed);
  threads.clear();

  EXPECT_GT(unique_acquisitions.load(), 0) << "no UNIQUE acquirer ever got in; the test proved nothing";
  EXPECT_EQ(unique_timeouts.load(), 0) << "a UNIQUE acquirer was blocked out for " << kUniqueTimeout.count()
                                       << "ms by a concurrent analytical GC pass";
}

// UNIQUE stays exclusive while SetStorageMode runs. It holds UNIQUE across the mode switch and
// hands that same hold on to FreeMemory(), so the hold must have exactly one owner throughout: a
// hold released twice is admitted to a second thread while the first still believes it holds it.
//
// Detected by symptom rather than mechanism: probers take UNIQUE and check no other prober holds
// it at the same time. Two simultaneous holders are only reachable if a hold was released twice.
// A short timeout keeps a prober from parking behind the mode-switcher for the whole run, so the
// probers stay dense enough to catch the overlap; a timeout is not itself a failure here.
TEST(StorageSetStorageModeTest, ConcurrentUniqueHoldersAreNeverBothAdmitted) {
  using namespace std::chrono_literals;
  constexpr auto kDuration = 3s;
  constexpr auto kProbeTimeout = 50ms;
  constexpr int kProbers = 4;

  // Switching to analytical writes a snapshot, so give it a scratch directory rather than the
  // default relative "storage" path in the working directory.
  const auto data_directory = std::filesystem::temp_directory_path() / "MG_test_unit_storage_v2_set_storage_mode";
  std::filesystem::remove_all(data_directory);
  const memgraph::utils::OnScopeExit cleanup{[&] { std::filesystem::remove_all(data_directory); }};

  memgraph::storage::InMemoryStorage store{memgraph::storage::Config{
      .durability{.storage_directory = data_directory},
      .transaction{.isolation_level = memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION}}};

  std::atomic<bool> stop{false};
  std::atomic<int> concurrent_holders{0};
  std::atomic<int> violations{0};
  std::atomic<int> acquisitions{0};

  std::vector<std::jthread> threads;
  threads.reserve(kProbers + 1);

  for (int i = 0; i < kProbers; ++i) {
    threads.emplace_back([&] {
      while (!stop.load(std::memory_order_relaxed)) {
        try {
          auto acc = store.UniqueAccess(std::nullopt, kProbeTimeout);
          if (concurrent_holders.fetch_add(1, std::memory_order_acq_rel) != 0) {
            violations.fetch_add(1, std::memory_order_relaxed);
          }
          acquisitions.fetch_add(1, std::memory_order_relaxed);
          concurrent_holders.fetch_sub(1, std::memory_order_acq_rel);
          acc->Abort();
        } catch (memgraph::storage::UniqueAccessTimeout const &) {
          // Expected under contention; only simultaneous holders are a failure.
        }
      }
    });
  }

  threads.emplace_back([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      store.SetStorageMode(memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL);
      store.SetStorageMode(memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL);
    }
  });

  std::this_thread::sleep_for(kDuration);
  stop.store(true, std::memory_order_relaxed);
  threads.clear();

  EXPECT_GT(acquisitions.load(), 0) << "no prober ever acquired UNIQUE; the test proved nothing";
  EXPECT_EQ(violations.load(), 0) << "two threads held the UNIQUE lock at the same time";
}

// Accessor::type() reports the mode currently held, and that changes during an accessor's life:
// a READ_ONLY hold downgrades to READ, and handing the UNIQUE hold away leaves nothing held. The
// mode is therefore runtime state, not a property of the accessor's type, and type() must be
// derived from the hold itself rather than from what was originally requested.
class StorageAccessorLockModeTest : public ::testing::Test {
 protected:
  using InMemoryAccessor = memgraph::storage::InMemoryStorage::InMemoryAccessor;

  static InMemoryAccessor &AsInMemory(std::unique_ptr<memgraph::storage::Storage::Accessor> &acc) {
    return static_cast<InMemoryAccessor &>(*acc);
  }

  memgraph::storage::InMemoryStorage store{memgraph::storage::Config{
      .transaction{.isolation_level = memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION}}};
};

TEST_F(StorageAccessorLockModeTest, ReportsTheModeItHolds) {
  using namespace memgraph::storage;

  auto read = store.Access(READ);
  EXPECT_EQ(read->type(), READ);
  read.reset();

  auto write = store.Access(WRITE);
  EXPECT_EQ(write->type(), WRITE);
  write.reset();

  auto read_only = store.ReadOnlyAccess();
  EXPECT_EQ(read_only->type(), READ_ONLY);
  read_only.reset();

  auto unique = store.UniqueAccess();
  EXPECT_EQ(unique->type(), UNIQUE);
}

// The downgrade is what lets an index build stop excluding writers partway through, so type() has
// to follow the hold rather than the original request.
TEST_F(StorageAccessorLockModeTest, ReadOnlyDowngradesToRead) {
  using namespace memgraph::storage;

  auto acc = store.ReadOnlyAccess();
  ASSERT_EQ(acc->type(), READ_ONLY);
  // READ_ONLY excludes WRITE; READ does not. The downgrade is observable through that.
  EXPECT_FALSE(store.main_lock_.try_lock_shared<memgraph::utils::ResourceLock::LockReq::WRITE>());

  AsInMemory(acc).DowngradeToReadIfValid();

  EXPECT_EQ(acc->type(), READ);
  EXPECT_EQ(acc->original_access_type(), READ_ONLY) << "the original request must survive the downgrade";
  ASSERT_TRUE(store.main_lock_.try_lock_shared<memgraph::utils::ResourceLock::LockReq::WRITE>());
  store.main_lock_.unlock_shared<memgraph::utils::ResourceLock::LockReq::WRITE>();
}

// SetStorageMode's hand-off: after releasing the hold the accessor owns nothing, so it must not
// release anything at destruction. The returned lock is the sole owner until it goes away.
TEST_F(StorageAccessorLockModeTest, ReleasingTheGuardLeavesNothingHeld) {
  using namespace memgraph::storage;

  auto acc = store.UniqueAccess();
  ASSERT_EQ(acc->type(), UNIQUE);

  {
    auto released = acc->ReleaseGuard();
    EXPECT_EQ(acc->type(), NO_ACCESS);
    EXPECT_TRUE(released.owns_lock());
    EXPECT_FALSE(store.main_lock_.try_lock()) << "the released lock is still the sole owner";
  }

  // The lock went away with the released owner, and destroying the accessor must not release it a
  // second time.
  ASSERT_TRUE(store.main_lock_.try_lock());
  store.main_lock_.unlock();
}

TEST_F(StorageAccessorLockModeTest, MovePreservesTheHold) {
  using namespace memgraph::storage;

  auto acc = store.Access(WRITE);
  ASSERT_EQ(acc->type(), WRITE);

  auto moved = InMemoryAccessor{std::move(AsInMemory(acc))};

  EXPECT_EQ(moved.type(), WRITE);
  EXPECT_EQ(acc->type(), NO_ACCESS) << "the moved-from accessor must no longer own the hold";
  EXPECT_FALSE(store.main_lock_.try_lock()) << "the hold must survive the move, not be dropped";
}

// storage_mode_ and isolation_level_ are written by SetStorageMode/SetIsolationLevel under a
// UNIQUE hold on main_lock_. The blocking accessor factories read them to build the accessor, so
// those reads must happen under a hold too. They are evaluated as constructor arguments, i.e.
// before the constructor acquires anything, so an unsynchronised read races the locked write.
//
// This is a race detector's test: without -fsanitize=thread it passes whether or not the reads are
// synchronised, because a torn or stale enum read is not observable here. Under TSan it reports
// the write/read pair directly.
TEST(StorageAccessRaceTest, ReadsModeAndIsolationWithoutRacingTheWriter) {
  using namespace std::chrono_literals;
  constexpr auto kDuration = 2s;
  constexpr int kReaders = 4;

  // Switching to analytical writes a snapshot, so keep it out of the working directory.
  const auto data_directory = std::filesystem::temp_directory_path() / "MG_test_unit_storage_v2_access_race";
  std::filesystem::remove_all(data_directory);
  const memgraph::utils::OnScopeExit cleanup{[&] { std::filesystem::remove_all(data_directory); }};

  memgraph::storage::InMemoryStorage store{memgraph::storage::Config{
      .durability{.storage_directory = data_directory},
      .transaction{.isolation_level = memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION}}};

  std::atomic<bool> stop{false};
  std::atomic<int> accessors{0};

  std::vector<std::jthread> threads;
  threads.reserve(kReaders + 2);

  for (int i = 0; i < kReaders; ++i) {
    threads.emplace_back([&] {
      while (!stop.load(std::memory_order_relaxed)) {
        try {
          auto acc = store.Access(memgraph::storage::READ, std::nullopt, 50ms);
          accessors.fetch_add(1, std::memory_order_relaxed);
          acc->Abort();
        } catch (memgraph::storage::SharedAccessTimeout const &) {
          // Expected while the mode switch holds UNIQUE.
        }
      }
    });
  }

  threads.emplace_back([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      store.SetStorageMode(memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL);
      store.SetStorageMode(memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL);
    }
  });

  threads.emplace_back([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      [[maybe_unused]] auto ignored = store.SetIsolationLevel(memgraph::storage::IsolationLevel::READ_COMMITTED);
      ignored = store.SetIsolationLevel(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    }
  });

  std::this_thread::sleep_for(kDuration);
  stop.store(true, std::memory_order_relaxed);
  threads.clear();

  EXPECT_GT(accessors.load(), 0) << "no accessor was ever created; the test raced nothing";
}

// InMemoryStorage::TryAccess: acquire an accessor if main_lock_ admits it right now, or return
// nullptr. Outside the TYPED_TEST_SUITE because it is InMemoryStorage's alone; DiskStorage has no
// probe rather than a probe that always fails.
class StorageTryAccessTest : public ::testing::Test {
 protected:
  memgraph::storage::InMemoryStorage store{memgraph::storage::Config{
      .transaction{.isolation_level = memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION}}};
};

// Snapshot creation is multi-threaded and single-pass, so it depends on the cache staying off unless
// a caller asks for it.
TEST_F(StorageTryAccessTest, DeltaChainCacheIsOffUntilACallerAsksForIt) {
  using namespace memgraph::storage;

  auto acc = store.TryAccess(READ);
  ASSERT_NE(acc, nullptr);
  auto *transaction = acc->GetTransaction();
  ASSERT_EQ(transaction->isolation_level, IsolationLevel::SNAPSHOT_ISOLATION)
      << "the cache is only ever eligible under snapshot isolation, so the rest of this test is vacuous";

  EXPECT_FALSE(transaction->UseCache()) << "a transaction must not cache before a caller asks for it";

  transaction->EnableDeltaChainCache();
  EXPECT_TRUE(transaction->UseCache());

  transaction->DisableDeltaChainCache();
  EXPECT_FALSE(transaction->UseCache()) << "a caller must be able to take the cache away again";

  transaction->EnableDeltaChainCache();
  EXPECT_FALSE(transaction->UseCache())
      << "once several threads have read a transaction, a later statement must not cache it again";

  acc->Abort();
}

TEST_F(StorageTryAccessTest, SucceedsAndReturnsUsableAccessorWhenFree) {
  using namespace memgraph::storage;

  auto acc = store.TryAccess(READ);
  ASSERT_NE(acc, nullptr);
  EXPECT_EQ(acc->type(), READ);
  EXPECT_NO_THROW(acc->CreateVertex());
  EXPECT_NO_THROW(acc->Abort());
  acc.reset();  // destroy the accessor to release its main_lock_ share (Abort() alone does not)

  auto write_acc = store.TryAccess(WRITE);
  ASSERT_NE(write_acc, nullptr);
  EXPECT_EQ(write_acc->type(), WRITE);
  EXPECT_NO_THROW(write_acc->Abort());
  write_acc.reset();

  auto unique_acc = store.TryAccess(UNIQUE);
  ASSERT_NE(unique_acc, nullptr);
  EXPECT_EQ(unique_acc->type(), UNIQUE);
  EXPECT_NO_THROW(unique_acc->Abort());
  unique_acc.reset();

  auto ro_acc = store.TryAccess(READ_ONLY);
  ASSERT_NE(ro_acc, nullptr);
  EXPECT_EQ(ro_acc->type(), READ_ONLY);
  EXPECT_NO_THROW(ro_acc->Abort());
}

// UNIQUE held -> every probe returns nullopt without throwing or creating a transaction. The
// "no transaction created" part is proven via the strictly-monotonic transaction_id: it only
// advances on CreateTransaction(), so a spurious probe would make the next id jump by >1.
TEST_F(StorageTryAccessTest, UniqueHeldBlocksNewSharedWithoutCreatingATransaction) {
  using namespace memgraph::storage;

  auto unique_acc = store.UniqueAccess();  // blocking call; trivially succeeds, nothing else held
  ASSERT_NE(unique_acc, nullptr);
  const uint64_t unique_id = unique_acc->GetTransaction()->transaction_id;

  EXPECT_EQ(store.TryAccess(READ), nullptr);
  EXPECT_EQ(store.TryAccess(WRITE), nullptr);
  EXPECT_EQ(store.TryAccess(READ_ONLY), nullptr);
  EXPECT_EQ(store.TryAccess(UNIQUE), nullptr);

  unique_acc->Abort();
  unique_acc.reset();  // releases the UNIQUE hold on main_lock_

  auto after = store.TryAccess(READ);
  ASSERT_NE(after, nullptr);
  EXPECT_EQ(after->GetTransaction()->transaction_id, unique_id + 1)
      << "a TryAccess nullopt path created a transaction it "
         "should not have";
  after->Abort();
}

// Mirror of the above but the OTHER conflict direction: a held shared (READ) lock must block a
// new TryAccess(UNIQUE), while still allowing further compatible shared acquisitions through.
TEST_F(StorageTryAccessTest, SharedHeldBlocksNewUniqueButNotNewCompatibleShared) {
  using namespace memgraph::storage;

  auto read_acc = store.Access(READ);  // blocking call; trivially succeeds
  ASSERT_NE(read_acc, nullptr);

  EXPECT_EQ(store.TryAccess(UNIQUE), nullptr);

  // READ is not exclusive with itself/WRITE -- a second READ probe should still succeed.
  auto another_read = store.TryAccess(READ);
  ASSERT_NE(another_read, nullptr);
  EXPECT_NO_THROW(another_read->Abort());

  read_acc->Abort();
}

// READ_ONLY held -> conflicts with WRITE (both directly and via TryAccess(WRITE)), matching the
// existing WRITE vs READ_ONLY mutual exclusion enforced by ResourceLock.
TEST_F(StorageTryAccessTest, ReadOnlyHeldBlocksNewWrite) {
  using namespace memgraph::storage;

  auto ro_acc = store.ReadOnlyAccess();  // blocking call; trivially succeeds
  ASSERT_NE(ro_acc, nullptr);

  EXPECT_EQ(store.TryAccess(WRITE), nullptr);

  ro_acc->Abort();
  ro_acc.reset();  // destroy the accessor to release its READ_ONLY main_lock_ share (Abort() alone does not)

  auto write_acc = store.TryAccess(WRITE);
  ASSERT_NE(write_acc, nullptr);
  EXPECT_NO_THROW(write_acc->Abort());
}

// A thread that holds main_lock_ and needs a second transaction borrows its hold. Taking a second
// hold would wait behind a pending UNIQUE, and that UNIQUE waits for the first hold.
TEST_F(StorageTryAccessTest, BorrowedHoldDoesNotWaitBehindAPendingUnique) {
  using namespace memgraph::storage;

  auto lender = store.Access(WRITE);
  ASSERT_TRUE(lender->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  std::atomic<bool> unique_acquired{false};
  std::jthread unique_taker{[&] {
    auto unique = store.UniqueAccess();
    unique_acquired = true;
    unique->Abort();
  }};
  // A pending UNIQUE refuses new shared holds even where the held ones would admit them.
  for (auto probe = store.TryAccess(WRITE); probe != nullptr; probe = store.TryAccess(WRITE)) {
    probe->Abort();
    probe.reset();
    std::this_thread::yield();
  }

  {
    auto borrower = lender->BorrowHold();
    EXPECT_EQ(lender->type(), NO_ACCESS);
    EXPECT_EQ(borrower->type(), WRITE);
    borrower->CreateVertex();
    ASSERT_TRUE(borrower->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  EXPECT_EQ(lender->type(), WRITE) << "the borrowed hold must come back to its lender";
  EXPECT_FALSE(unique_acquired) << "the hold was never let go, so the UNIQUE must still be waiting";

  lender.reset();
  unique_taker.join();
  EXPECT_TRUE(unique_acquired);

  auto reader = store.Access(READ);
  EXPECT_EQ(reader->ApproximateVertexCount(), 1) << "the borrower's transaction must have committed";
  reader->Abort();
}

// In analytical mode an expansion is only ever the copy taken under the vertex's lock, with no
// deltas to replay over it afterwards.
//
// The filtered collect reserves room for the whole edge list before it starts. These pin that the
// reservation changes how much room is asked for and nothing else: a selective filter still hands
// back only what matches, and an unfiltered expansion still hands back everything.
TEST(StorageV2Analytical, ExpansionFiltersByEdgeType) {
  memgraph::storage::InMemoryStorage store;
  store.SetStorageMode(memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL);

  auto acc = store.Access(memgraph::storage::WRITE);
  auto from = acc->CreateVertex();
  auto to = acc->CreateVertex();
  auto const wanted = acc->NameToEdgeType("wanted");
  auto const other = acc->NameToEdgeType("other");

  // Deliberately lopsided: the type asked for is the rare one, which is the case the reservation
  // over-allocates for.
  ASSERT_TRUE(acc->CreateEdge(&from, &to, wanted).has_value());
  for (int i = 0; i != 32; ++i) ASSERT_TRUE(acc->CreateEdge(&from, &to, other).has_value());

  auto const all = from.OutEdges(memgraph::storage::View::NEW);
  ASSERT_TRUE(all.has_value());
  EXPECT_EQ(all->edges.size(), 33);
  EXPECT_EQ(all->expanded_count, 33);

  auto const filtered = from.OutEdges(memgraph::storage::View::NEW, {wanted});
  ASSERT_TRUE(filtered.has_value());
  ASSERT_EQ(filtered->edges.size(), 1);
  EXPECT_EQ(filtered->edges.At(0).EdgeType(), wanted);
  // Every edge is walked to decide, whether or not it is kept.
  EXPECT_EQ(filtered->expanded_count, 33);

  auto const none = from.OutEdges(memgraph::storage::View::NEW, {acc->NameToEdgeType("absent")});
  ASSERT_TRUE(none.has_value());
  EXPECT_EQ(none->edges.size(), 0);

  auto const incoming = to.InEdges(memgraph::storage::View::NEW, {wanted});
  ASSERT_TRUE(incoming.has_value());
  ASSERT_EQ(incoming->edges.size(), 1);
  EXPECT_EQ(incoming->edges.At(0).EdgeType(), wanted);
}

TEST(StorageV2Analytical, ExpansionSeesWhatThisAccessorJustWrote) {
  memgraph::storage::InMemoryStorage store;
  store.SetStorageMode(memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL);

  auto acc = store.Access(memgraph::storage::WRITE);
  auto from = acc->CreateVertex();
  auto to = acc->CreateVertex();
  auto const type = acc->NameToEdgeType("type");
  ASSERT_TRUE(acc->CreateEdge(&from, &to, type).has_value());

  // Without deltas there is nothing to replay, so a write is visible because it is in the record
  // rather than because a chain says so.
  auto const edges = from.OutEdges(memgraph::storage::View::NEW);
  ASSERT_TRUE(edges.has_value());
  ASSERT_EQ(edges->edges.size(), 1);
  EXPECT_EQ(edges->edges.At(0).EdgeType(), type);
  EXPECT_EQ(edges->edges.At(0).ToVertex(), to);
  EXPECT_EQ(edges->edges.At(0).FromVertex(), from);
}

TEST(StorageV2, UpdatePropertiesHonoursDeltaOnIdenticalPropertyUpdate) {
  using namespace memgraph::storage;

  for (bool const delta_on_identical : {true, false}) {
    SCOPED_TRACE(delta_on_identical);
    Config config{};
    config.salient.items.delta_on_identical_property_update = delta_on_identical;
    InMemoryStorage store{config};

    Gid gid;
    PropertyId prop;
    {
      auto acc = store.Access(WRITE);
      auto vertex = acc->CreateVertex();
      gid = vertex.Gid();
      prop = acc->NameToProperty("p");
      ASSERT_TRUE(vertex.SetProperty(prop, PropertyValue(1)).has_value());
      ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }

    auto acc = store.Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex.has_value());
    auto *transaction = acc->GetTransaction();
    auto const before = transaction->deltas.size();
    std::map<PropertyId, PropertyValue> update{{prop, PropertyValue(1)}};
    ASSERT_TRUE(vertex->UpdateProperties(update).has_value());
    EXPECT_EQ(transaction->deltas.size() - before, delta_on_identical ? 1U : 0U);
    acc->Abort();
  }
}

// Values come back in the order the read needed, which is not the order they were named in, so each
// one is found through the paths rather than by the position it was asked at.
auto ValueOf(memgraph::storage::OrderedPropertyPaths const &ordered,
             std::span<memgraph::storage::PropertyValue const> values, memgraph::storage::PropertyId property)
    -> memgraph::storage::PropertyValue const & {
  auto const paths = ordered.paths();
  auto const it = std::ranges::find(paths, memgraph::storage::PropertyPath{property});
  MG_ASSERT(it != paths.end(), "The property was not among those read");
  return values[std::distance(paths.begin(), it)];
}

// Reading a set of properties walks the record once, forward, so it can only find a property it has
// not already passed. The order the caller asks in is its own business: it may group them however
// suits it, and nothing about a property id tells a caller where the record keeps it. So the read
// establishes the order it needs rather than answering Null for whatever arrived out of it.
TEST(StorageV2PropertySet, AVertexAnswersPropertiesAskedForInAnyOrder) {
  memgraph::storage::InMemoryStorage store;
  auto acc = store.Access(memgraph::storage::WRITE);

  // Interned in this order, so "zebra" holds the lower id while sorting after "apple".
  auto const zebra = acc->NameToProperty("zebra");
  auto const apple = acc->NameToProperty("apple");
  ASSERT_LT(zebra.AsUint(), apple.AsUint());

  auto v = acc->CreateVertex();
  ASSERT_TRUE(v.SetProperty(zebra, memgraph::storage::PropertyValue(1)).has_value());
  ASSERT_TRUE(v.SetProperty(apple, memgraph::storage::PropertyValue(2)).has_value());

  auto const descending = std::array{apple, zebra};
  auto const ordered = memgraph::storage::OrderedPropertyPaths::FromPropertyIds(descending);
  auto values = std::vector<memgraph::storage::PropertyValue>(ordered.size());
  ASSERT_TRUE(
      v.ReadPropertyValues<memgraph::storage::EmbeddingRead::Value>(ordered, values, memgraph::storage::View::NEW)
          .has_value());

  EXPECT_EQ(ValueOf(ordered, values, zebra).ValueInt(), 1);
  EXPECT_EQ(ValueOf(ordered, values, apple).ValueInt(), 2);
}

TEST(StorageV2PropertySet, AnEdgeAnswersPropertiesAskedForInAnyOrder) {
  memgraph::storage::InMemoryStorage store{
      memgraph::storage::Config{.salient = {.items = {.properties_on_edges = true}}}};
  auto acc = store.Access(memgraph::storage::WRITE);

  auto const zebra = acc->NameToProperty("zebra");
  auto const apple = acc->NameToProperty("apple");
  ASSERT_LT(zebra.AsUint(), apple.AsUint());

  auto from = acc->CreateVertex();
  auto to = acc->CreateVertex();
  auto edge = acc->CreateEdge(&from, &to, acc->NameToEdgeType("et")).value();
  ASSERT_TRUE(edge.SetProperty(zebra, memgraph::storage::PropertyValue(1)).has_value());
  ASSERT_TRUE(edge.SetProperty(apple, memgraph::storage::PropertyValue(2)).has_value());

  auto const descending = std::array{apple, zebra};
  auto const ordered = memgraph::storage::OrderedPropertyPaths::FromPropertyIds(descending);
  auto values = std::vector<memgraph::storage::PropertyValue>(ordered.size());
  ASSERT_TRUE(
      edge.ReadPropertyValues<memgraph::storage::EmbeddingRead::Value>(ordered, values, memgraph::storage::View::NEW)
          .has_value());

  EXPECT_EQ(ValueOf(ordered, values, zebra).ValueInt(), 1);
  EXPECT_EQ(ValueOf(ordered, values, apple).ValueInt(), 2);
}

// A coordinate names which of the transaction's own commands a read may see, so a read can ask for
// a command that is neither the current one nor the one before it. Two views cannot name the middle
// of three commands at all.
//
// In memory only: disk storage rebuilds a record from its own store rather than by undoing deltas,
// so the only coordinates it can answer are the two a view names.
TEST(StorageV2Coordinate, ReadAtACommandNeitherViewCanName) {
  using memgraph::storage::BeforeCommand;
  auto store = std::make_unique<memgraph::storage::InMemoryStorage>();
  auto acc = store->Access(memgraph::storage::WRITE);

  auto const first = acc->NameToLabel("First");
  auto const second = acc->NameToLabel("Second");
  auto const prop = acc->NameToProperty("p");

  // command 0 creates the vertex, gives it one label and sets the property once
  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.AddLabel(first).has_value());
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(1)).has_value());
  acc->AdvanceCommand();

  // command 1 adds the second label, overwrites the property and adds an edge
  ASSERT_TRUE(vertex.AddLabel(second).has_value());
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(2)).has_value());
  auto other = acc->CreateVertex();
  ASSERT_TRUE(acc->CreateEdge(&vertex, &other, acc->NameToEdgeType("E")).has_value());
  acc->AdvanceCommand();

  // Now at command 2. `OLD` is coordinate 2 and `NEW` is coordinate 3, so neither reaches the state
  // command 0 left, which is coordinate 1.
  EXPECT_THAT(vertex.Labels(BeforeCommand{1}).value(), UnorderedElementsAre(first));
  EXPECT_TRUE(vertex.HasLabel(first, BeforeCommand{1}).value());
  EXPECT_FALSE(vertex.HasLabel(second, BeforeCommand{1}).value());
  EXPECT_EQ(vertex.GetProperty(prop, BeforeCommand{1}).value(), memgraph::storage::PropertyValue(1));
  EXPECT_EQ(vertex.OutDegree(BeforeCommand{1}).value(), 0U);

  // coordinate 2 is the state command 1 left, which is what `OLD` reaches from here
  EXPECT_THAT(vertex.Labels(BeforeCommand{2}).value(), UnorderedElementsAre(first, second));
  EXPECT_EQ(vertex.GetProperty(prop, BeforeCommand{2}).value(), memgraph::storage::PropertyValue(2));
  EXPECT_EQ(vertex.OutDegree(BeforeCommand{2}).value(), 1U);
  EXPECT_THAT(vertex.Properties(BeforeCommand{2}).value(),
              UnorderedElementsAre(std::pair{prop, memgraph::storage::PropertyValue(2)}));

  // coordinate 0 is before the vertex was created, so it is not there at all
  EXPECT_FALSE(vertex.IsVisible(BeforeCommand{0}));
  EXPECT_TRUE(vertex.IsVisible(BeforeCommand{1}));
}

// The delta chain cache must not change an answer. It only stores once a read has undone a run of
// deltas, so the threshold is lowered to make every such read store, and the same reads are taken
// with it storing nothing. Both arms owe the value the reader's snapshot was opened on.
class StorageV2CacheAnswers : public ::testing::TestWithParam<uint64_t> {
 public:
  void SetUp() override {
    saved_ = FLAGS_delta_chain_cache_threshold;
    FLAGS_delta_chain_cache_threshold = GetParam();
  }

  void TearDown() override { FLAGS_delta_chain_cache_threshold = saved_; }

 private:
  uint64_t saved_ = 0;
};

TEST_P(StorageV2CacheAnswers, ASnapshotReadsPastAnotherTransactionsVersions) {
  auto store = std::make_unique<memgraph::storage::InMemoryStorage>();
  auto const prop = store->NameToProperty("p");
  auto const label = store->NameToLabel("L");

  memgraph::storage::Gid gid{};
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(vertex.AddLabel(label).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(0)).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // The reader's snapshot is opened here, so none of the versions below belong to it.
  auto reader = store->Access(memgraph::storage::READ);
  reader->GetTransaction()->EnableDeltaChainCache();

  for (int i = 1; i <= 200; ++i) {
    auto writer = store->Access(memgraph::storage::WRITE);
    auto vertex = writer->FindVertex(gid, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_TRUE(vertex->SetProperty(prop, memgraph::storage::PropertyValue(i)).has_value());
    ASSERT_TRUE(writer->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto vertex = reader->FindVertex(gid, memgraph::storage::View::NEW);
  ASSERT_TRUE(vertex.has_value());

  // Each of these has to undo every version committed after the snapshot, which is what fills the
  // cache, and the repeats are what read it back.
  for (int repeat = 0; repeat < 3; ++repeat) {
    EXPECT_EQ(vertex->GetProperty(prop, memgraph::storage::View::NEW).value(), memgraph::storage::PropertyValue(0));
    EXPECT_EQ(vertex->GetProperty(prop, memgraph::storage::View::OLD).value(), memgraph::storage::PropertyValue(0));
    EXPECT_TRUE(vertex->HasLabel(label, memgraph::storage::View::NEW).value());
    EXPECT_THAT(vertex->Labels(memgraph::storage::View::NEW).value(), UnorderedElementsAre(label));
    EXPECT_EQ(vertex->Properties(memgraph::storage::View::NEW).value().at(prop), memgraph::storage::PropertyValue(0));
  }

  // An advance keeps the entries the newer view filled, because the older view now names the same
  // deltas. The answers cannot move with it.
  reader->AdvanceCommand();
  EXPECT_EQ(vertex->GetProperty(prop, memgraph::storage::View::OLD).value(), memgraph::storage::PropertyValue(0));
  EXPECT_EQ(vertex->GetProperty(prop, memgraph::storage::View::NEW).value(), memgraph::storage::PropertyValue(0));
  EXPECT_THAT(vertex->Labels(memgraph::storage::View::OLD).value(), UnorderedElementsAre(label));
}

INSTANTIATE_TEST_SUITE_P(StoringEveryChainAndNone, StorageV2CacheAnswers,
                         ::testing::Values(uint64_t{1}, std::numeric_limits<uint64_t>::max()));

// Entries belong to the coordinate they were read at. Asking in decreasing order is the only way to
// catch an entry filed under the wrong one, and it is a thing only a coordinate can ask for: a view
// always names the command the transaction is on.
TEST(StorageV2Coordinate, AnEntryAnswersOnlyItsOwnCoordinate) {
  using memgraph::storage::BeforeCommand;
  auto const saved = FLAGS_delta_chain_cache_threshold;
  auto const restore = memgraph::utils::OnScopeExit{[saved] { FLAGS_delta_chain_cache_threshold = saved; }};
  FLAGS_delta_chain_cache_threshold = 1;  // store on the first delta undone

  auto store = std::make_unique<memgraph::storage::InMemoryStorage>();
  auto acc = store->Access(memgraph::storage::WRITE);
  acc->GetTransaction()->EnableDeltaChainCache();
  auto const prop = acc->NameToProperty("p");

  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(1)).has_value());
  acc->AdvanceCommand();
  ASSERT_TRUE(vertex.SetProperty(prop, memgraph::storage::PropertyValue(2)).has_value());
  acc->AdvanceCommand();

  // Reading down the commands. Each read undoes at least one delta, so each one stores, and a
  // later read of a lower coordinate must not be answered by an entry from a higher one.
  EXPECT_EQ(vertex.GetProperty(prop, BeforeCommand{2}).value(), memgraph::storage::PropertyValue(2));
  EXPECT_EQ(vertex.GetProperty(prop, BeforeCommand{1}).value(), memgraph::storage::PropertyValue(1));
  // the vertex itself was created by command 0, so below it there is nothing to read
  EXPECT_EQ(vertex.GetProperty(prop, BeforeCommand{0}).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);

  // and again, now that every one of them is cached
  EXPECT_EQ(vertex.GetProperty(prop, BeforeCommand{2}).value(), memgraph::storage::PropertyValue(2));
  EXPECT_EQ(vertex.GetProperty(prop, BeforeCommand{1}).value(), memgraph::storage::PropertyValue(1));
  // the vertex itself was created by command 0, so below it there is nothing to read
  EXPECT_EQ(vertex.GetProperty(prop, BeforeCommand{0}).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
}
