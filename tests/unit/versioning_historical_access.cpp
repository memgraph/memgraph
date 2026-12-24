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

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "storage/v2/exceptions.hpp"
#include "storage/v2/indices/index_order.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/indices/property_path.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/point.hpp"
#include "storage/v2/property_value.hpp"
#include "storage_test_utils.hpp"
#include "storage_v2_gc_metrics_fixture.hpp"
#include "tests/test_commit_args_helper.hpp"

namespace ms = memgraph::storage;

namespace {

// Whether fork_ts still has a live pin: HistoricalAccess refuses only an unpinned fork_ts.
bool ForkTsPinned(ms::InMemoryStorage &storage, uint64_t fork_ts) {
  auto historical = storage.HistoricalAccess(fork_ts);
  return historical.has_value() ||
         historical.error() != ms::InMemoryStorage::HistoricalAccessError::ForkTimestampNotPinned;
}

constexpr int kGcRounds = 6;

void Commit(ms::Storage::Accessor &acc) {
  ASSERT_TRUE(acc.PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

void Gc(ms::Storage &storage) {
  for (int i = 0; i < kGcRounds; ++i) storage.FreeMemory();
}

ms::Gid CommitNewVertex(ms::Storage &storage, ms::PropertyId prop, int64_t value) {
  auto acc = storage.Access(ms::WRITE);
  auto v = acc->CreateVertex();
  const auto gid = v.Gid();
  EXPECT_TRUE(v.SetProperty(prop, ms::PropertyValue(value)).has_value());
  Commit(*acc);
  return gid;
}

void CommitSetProp(ms::Storage &storage, ms::Gid gid, ms::PropertyId prop, int64_t value) {
  auto acc = storage.Access(ms::WRITE);
  auto v = acc->FindVertex(gid, ms::View::OLD);
  ASSERT_TRUE(v.has_value());
  ASSERT_TRUE(v->SetProperty(prop, ms::PropertyValue(value)).has_value());
  Commit(*acc);
}

// One commit per label "L0".."L<n-1>", so every commit leaves a delta on the vertex.
void CommitLabels(ms::Storage &storage, ms::Gid gid, int n) {
  for (int i = 0; i < n; ++i) {
    auto acc = storage.Access(ms::WRITE);
    auto v = acc->FindVertex(gid, ms::View::OLD);
    ASSERT_TRUE(v.has_value());
    ASSERT_TRUE(v->AddLabel(acc->NameToLabel("L" + std::to_string(i))).has_value());
    Commit(*acc);
  }
}

void ExpectNoLabels(ms::Storage::Accessor &acc, ms::Gid gid, int n) {
  auto v = acc.FindVertex(gid, ms::View::OLD);
  ASSERT_TRUE(v.has_value());
  for (int i = 0; i < n; ++i) {
    EXPECT_FALSE(v->HasLabel(acc.NameToLabel("L" + std::to_string(i)), ms::View::OLD).value_or(true))
        << "the pinned snapshot must not see post-fork label L" << i;
  }
}

auto Val(int64_t value) { return std::optional{ms::PropertyValue(value)}; }

std::optional<ms::PropertyValue> ReadProp(ms::Storage::Accessor &acc, ms::Gid gid, ms::PropertyId prop) {
  auto v = acc.FindVertex(gid, ms::View::OLD);
  if (!v) return std::nullopt;
  auto p = v->GetProperty(prop, ms::View::OLD);
  if (!p) return std::nullopt;
  return *p;
}

template <typename Create>
void CommitIndex(ms::Storage &storage, Create &&create) {
  auto acc = storage.ReadOnlyAccess();
  ASSERT_TRUE(create(*acc).has_value());
  Commit(*acc);
}

// Metrics-backed storage (PERIODIC GC with a 1h interval, so GC runs only via Gc()): unreleased_delta_objects tells
// "retained" from "wrongly reclaimed".
class VersioningHistoricalAccessTest : public StorageV2GcMetricsTest {
 protected:
  auto *Mem() { return static_cast<ms::InMemoryStorage *>(storage.get()); }

  auto Unreleased() { return handles().unreleased_delta_objects.Value(); }

  std::optional<ms::PropertyValue> ReadPropAt(uint64_t fork_ts, ms::Gid gid, ms::PropertyId prop) {
    auto historical = Mem()->HistoricalAccess(fork_ts);
    if (!historical) return std::nullopt;
    return ReadProp(**historical, gid, prop);
  }

  void ExpectTransientReadsKeepForkTsUnfinished();
  void ExpectCommitAfterForkInvisibleToHistoricalReads();
};

// Same fixture with commit-lock narrowing, where RegisterForkPin also waits for in-flight commits to publish.
class VersioningHistoricalAccessNarrowingTest : public VersioningHistoricalAccessTest {
 protected:
  void SetUp() override {
    VersioningHistoricalAccessTest::SetUp();
    InitStorage(std::chrono::seconds(3600), true);
  }
};

// HistoricalAccess must force SNAPSHOT_ISOLATION: under an inherited READ_COMMITTED/READ_UNCOMMITTED ambient level the
// post-fork commit would be visible.
TEST(VersioningHistoricalAccess, ReconstructsMainAsOfForkUnderAnyAmbientIsolation) {
  for (auto ambient_level : {ms::IsolationLevel::SNAPSHOT_ISOLATION,
                             ms::IsolationLevel::READ_COMMITTED,
                             ms::IsolationLevel::READ_UNCOMMITTED}) {
    SCOPED_TRACE(testing::Message() << "ambient isolation level = " << static_cast<int>(ambient_level));

    ms::Config config;
    config.gc = {.type = ms::Config::Gc::Type::NONE};
    config.transaction.isolation_level = ambient_level;
    ms::InMemoryStorage storage(config);
    const auto prop = storage.NameToProperty("p");

    const auto gid = CommitNewVertex(storage, prop, 1);
    const uint64_t fork_ts = storage.RegisterForkPin();
    {
      auto acc = storage.Access(ms::WRITE);
      auto v = acc->FindVertex(gid, ms::View::OLD);
      ASSERT_TRUE(v.has_value());
      ASSERT_TRUE(v->SetProperty(prop, ms::PropertyValue(2)).has_value());
      (void)acc->CreateVertex();
      Commit(*acc);
    }

    {
      auto historical = storage.HistoricalAccess(fork_ts);
      ASSERT_TRUE(historical.has_value());
      EXPECT_EQ(ReadProp(**historical, gid, prop), Val(1)) << "must see main as of fork_ts, not the post-fork edit";
      EXPECT_EQ(CountVertices(**historical, ms::View::OLD), 1U) << "the post-fork vertex must not be visible";
    }
    {
      auto acc = storage.Access(ms::WRITE);
      EXPECT_EQ(ReadProp(*acc, gid, prop), Val(2));
      EXPECT_EQ(CountVertices(*acc, ms::View::OLD), 2U);
    }
    storage.ReleaseForkPin(fork_ts);
  }
}

// A never-pinned or released fork_ts is rejected even while another pin is live.
TEST_F(VersioningHistoricalAccessTest, RejectsUnpinnedForkTimestamp) {
  const auto prop = storage->NameToProperty("p");
  auto expect_rejected = [&](uint64_t fork_ts) {
    auto result = Mem()->HistoricalAccess(fork_ts);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ms::InMemoryStorage::HistoricalAccessError::ForkTimestampNotPinned);
  };

  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t older = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);
  const uint64_t newer = Mem()->RegisterForkPin();
  ASSERT_LT(older, newer);

  // Above every live pin, so a range check (fork_ts >= oldest pin) would wrongly accept it.
  expect_rejected(newer + 1);

  Mem()->ReleaseForkPin(older);
  expect_rejected(older);
  Mem()->ReleaseForkPin(newer);
}

// Releasing the older of two pins must keep the newer pin's history reconstructible; until then both are exact.
TEST_F(VersioningHistoricalAccessTest, NewerPinHistorySurvivesOlderPinRelease) {
  const auto prop = storage->NameToProperty("p");

  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t pin_a = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);
  const uint64_t pin_b = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 3);

  Gc(*storage);
  EXPECT_EQ(ReadPropAt(pin_a, gid, prop), Val(1));
  EXPECT_EQ(ReadPropAt(pin_b, gid, prop), Val(2));

  Mem()->ReleaseForkPin(pin_a);
  Gc(*storage);
  EXPECT_EQ(ReadPropAt(pin_b, gid, prop), Val(2)) << "history needed for pin B must be retained";
  Mem()->ReleaseForkPin(pin_b);
}

// Transient historical readers each release only their own reference: while the branch still pins fork_ts it stays
// unfinished, so GC keeps the post-fork history.
void VersioningHistoricalAccessTest::ExpectTransientReadsKeepForkTsUnfinished() {
  const auto gid = CommitNewVertex(*storage, storage->NameToProperty("p"), 1);
  const uint64_t fork_ts = Mem()->RegisterForkPin();

  for (int i = 0; i < 5; ++i) {
    auto historical = Mem()->HistoricalAccess(fork_ts);
    ASSERT_TRUE(historical.has_value());
    ASSERT_TRUE((*historical)->FindVertex(gid, ms::View::OLD).has_value());
  }

  CommitLabels(*storage, gid, 5);
  Gc(*storage);
  EXPECT_GT(Unreleased(), 0) << "transient historical reads finished fork_ts while the branch still pins it";
  {
    auto historical = Mem()->HistoricalAccess(fork_ts);
    ASSERT_TRUE(historical.has_value());
    ExpectNoLabels(**historical, gid, 5);
  }

  Mem()->ReleaseForkPin(fork_ts);
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

TEST_F(VersioningHistoricalAccessTest, TransientReadsDoNotReleaseSharedForkTimestamp) {
  ExpectTransientReadsKeepForkTsUnfinished();
}

TEST_F(VersioningHistoricalAccessNarrowingTest, TransientReadsDoNotReleaseSharedForkTimestamp) {
  ExpectTransientReadsKeepForkTsUnfinished();
}

// Dropping the branch (ReleaseForkPin) while a historical reader is open must not let GC reclaim its history; the
// reader's release then finishes fork_ts, so OldestActive moves past it.
TEST_F(VersioningHistoricalAccessTest, DropDuringOpenReadDoesNotReclaim) {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t fork_ts = Mem()->RegisterForkPin();
  CommitLabels(*storage, gid, 5);
  ASSERT_GT(Unreleased(), 0);

  auto historical = Mem()->HistoricalAccess(fork_ts);
  ASSERT_TRUE(historical.has_value());

  Mem()->ReleaseForkPin(fork_ts);
  EXPECT_TRUE(ForkTsPinned(*Mem(), fork_ts)) << "reader must self-pin fork_ts";
  Gc(*storage);
  EXPECT_GT(Unreleased(), 0) << "the reader's self-pin must keep the history alive after the branch pin is released";
  ExpectNoLabels(**historical, gid, 5);
  EXPECT_TRUE(ForkTsPinned(*Mem(), fork_ts));

  historical->reset();
  EXPECT_FALSE(ForkTsPinned(*Mem(), fork_ts));
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
  CommitSetProp(*storage, gid, prop, 2);
  EXPECT_EQ(0, Unreleased()) << "fork_ts still holds OldestActive back: a lone commit was not fast-discarded";
}

// A commit of a writer opened pre-fork and committed post-fork must stay invisible at the pin, through later writes and
// GC. The exact commit_ts == fork_ts boundary is only reachable under narrowing, with an in-flight commit (see
// HistoricalReadAtForkStableWhenInFlightCommitPublishes_ON).
void VersioningHistoricalAccessTest::ExpectCommitAfterForkInvisibleToHistoricalReads() {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  auto expect_fork_state = [&](ms::Storage::Accessor &acc) {
    EXPECT_EQ(ReadProp(acc, gid, prop), Val(1));
    EXPECT_EQ(CountVertices(acc, ms::View::OLD), 1U);
  };

  auto writer = storage->Access(ms::WRITE);
  {
    auto v = writer->FindVertex(gid, ms::View::OLD);
    ASSERT_TRUE(v.has_value());
    ASSERT_TRUE(v->SetProperty(prop, ms::PropertyValue(2)).has_value());
    (void)writer->CreateVertex();
  }

  const uint64_t fork_ts = Mem()->RegisterForkPin();
  ASSERT_LE(writer->GetStartTimestamp(), fork_ts) << "test precondition: the writer began before the fork";
  auto historical = Mem()->HistoricalAccess(fork_ts);
  ASSERT_TRUE(historical.has_value());
  expect_fork_state(**historical);

  Commit(*writer);
  writer.reset();
  for (int64_t value = 3; value < 6; ++value) {
    expect_fork_state(**historical);
    CommitSetProp(*storage, gid, prop, value);
  }

  Gc(*storage);
  EXPECT_GT(Unreleased(), 0) << "the pin must keep the deltas the fork reads through";
  expect_fork_state(**historical);
  {
    auto fresh = Mem()->HistoricalAccess(fork_ts);
    ASSERT_TRUE(fresh.has_value());
    expect_fork_state(**fresh);
  }

  historical->reset();
  Mem()->ReleaseForkPin(fork_ts);
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

TEST_F(VersioningHistoricalAccessTest, HistoricalReadStableAcrossCommitAfterForkAndLaterWrites) {
  ExpectCommitAfterForkInvisibleToHistoricalReads();
}

TEST_F(VersioningHistoricalAccessNarrowingTest, HistoricalReadStableAcrossCommitAfterForkAndLaterWrites) {
  ExpectCommitAfterForkInvisibleToHistoricalReads();
}

// Main writers commit while historical readers open and read at one pin and GC runs: every read returns the fork state.
TEST_F(VersioningHistoricalAccessTest, ConcurrentMainWritersAndHistoricalReadersSeeForkState) {
  const auto prop = storage->NameToProperty("p");
  constexpr int kVertices = 4;
  constexpr int kWriters = 2;
  constexpr int kReaders = 3;
  constexpr int kWriterIterations = 200;

  std::vector<ms::Gid> gids;
  {
    auto acc = storage->Access(ms::WRITE);
    for (int i = 0; i < kVertices; ++i) {
      auto v = acc->CreateVertex();
      ASSERT_TRUE(v.SetProperty(prop, ms::PropertyValue(i)).has_value());
      gids.push_back(v.Gid());
    }
    Commit(*acc);
  }
  const uint64_t fork_ts = Mem()->RegisterForkPin();

  std::atomic<bool> stop{false};
  std::atomic<int> mismatches{0};
  std::atomic<int> reads{0};
  std::vector<std::jthread> threads;
  for (int w = 0; w < kWriters; ++w) {
    threads.emplace_back([&, w] {
      for (int it = 0; it < kWriterIterations; ++it) {
        auto acc = storage->Access(ms::WRITE);
        // Disjoint vertices per writer, so no serialization conflicts.
        for (int i = w; i < kVertices; i += kWriters) {
          auto v = acc->FindVertex(gids[i], ms::View::OLD);
          if (!v || !v->SetProperty(prop, ms::PropertyValue(1000 + it)).has_value()) ++mismatches;
        }
        (void)acc->CreateVertex();
        if (!acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value()) ++mismatches;
      }
    });
  }
  for (int r = 0; r < kReaders; ++r) {
    threads.emplace_back([&] {
      while (!stop.load(std::memory_order_acquire)) {
        auto historical = Mem()->HistoricalAccess(fork_ts);
        if (!historical) {
          ++mismatches;
          continue;
        }
        bool ok = CountVertices(**historical, ms::View::OLD) == kVertices;
        for (int i = 0; i < kVertices; ++i) ok = ok && ReadProp(**historical, gids[i], prop) == Val(i);
        if (!ok) ++mismatches;
        ++reads;
      }
    });
  }
  threads.emplace_back([&] {
    while (!stop.load(std::memory_order_acquire)) storage->FreeMemory();
  });
  for (int w = 0; w < kWriters; ++w) threads[w].join();
  stop.store(true, std::memory_order_release);
  threads.clear();

  EXPECT_EQ(mismatches.load(), 0);
  EXPECT_GT(reads.load(), 0);
  Mem()->ReleaseForkPin(fork_ts);
  EXPECT_FALSE(ForkTsPinned(*Mem(), fork_ts));
}

// A historical reader open across an unlink defers freeing what it may still reach, even after its own branch pin is
// released: its own commit-log id keeps the free back.
TEST_F(VersioningHistoricalAccessTest, OpenReaderDefersFreeOfHistoryUnlinkedUnderIt) {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t pin_a = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);
  const uint64_t pin_b = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 3);
  auto reader = Mem()->HistoricalAccess(pin_b);  // its read walks the 3-delta and stops on the 2-delta
  ASSERT_TRUE(reader.has_value());
  EXPECT_EQ(ReadProp(**reader, gid, prop), Val(2));
  Gc(*storage);
  ASSERT_EQ(2, Unreleased());

  Mem()->ReleaseForkPin(pin_a);  // the 2-delta is now below OldestActive: unlinked this cycle
  Gc(*storage);
  EXPECT_EQ(2, Unreleased()) << "freed under a historical reader opened before the unlink";
  EXPECT_EQ(ReadProp(**reader, gid, prop), Val(2));

  Mem()->ReleaseForkPin(pin_b);
  Gc(*storage);
  EXPECT_EQ(2, Unreleased()) << "freed under a historical reader whose branch pin was released";
  EXPECT_EQ(ReadProp(**reader, gid, prop), Val(2));

  reader->reset();
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

// Same, with both pins released while the reader is open: only its own commit-log id holds the free back.
TEST_F(VersioningHistoricalAccessTest, OpenReaderDefersFreeAfterEveryPinIsReleased) {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t pin_a = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);
  const uint64_t pin_b = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 3);
  auto reader = Mem()->HistoricalAccess(pin_b);
  ASSERT_TRUE(reader.has_value());
  EXPECT_EQ(ReadProp(**reader, gid, prop), Val(2));

  Mem()->ReleaseForkPin(pin_a);
  Mem()->ReleaseForkPin(pin_b);
  Gc(*storage);
  EXPECT_EQ(2, Unreleased()) << "freed under a historical reader with no pin left";
  EXPECT_EQ(ReadProp(**reader, gid, prop), Val(2));

  reader->reset();
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

// A reader opened after the unlink cannot have loaded a pointer to what was unlinked, so it does not defer the free.
TEST_F(VersioningHistoricalAccessTest, ReaderOpenedAfterUnlinkDoesNotDeferFree) {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t pin_a = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);
  const uint64_t pin_b = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 3);
  ASSERT_EQ(2, Unreleased());

  // A transaction older than the unlink keeps what GC unlinks waiting for the free.
  auto older_txn = storage->Access(ms::READ);
  Mem()->ReleaseForkPin(pin_a);
  Gc(*storage);
  ASSERT_EQ(2, Unreleased()) << "freed under an older transaction";

  auto reader = Mem()->HistoricalAccess(pin_b);
  ASSERT_TRUE(reader.has_value());
  older_txn.reset();
  Gc(*storage);
  EXPECT_EQ(1, Unreleased()) << "a reader opened after the unlink deferred its free";
  EXPECT_EQ(ReadProp(**reader, gid, prop), Val(2));

  reader->reset();
  Mem()->ReleaseForkPin(pin_b);
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

// GC keeps a scan hint between runs while pins are live; it must never pass a reader opened after the run that set it.
TEST_F(VersioningHistoricalAccessTest, ScanHintFromEarlierGcRunsDoesNotSkipALaterReader) {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t pin_a = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);
  const uint64_t pin_b = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 3);
  Gc(*storage);  // pins live: the hint advances to the first non-pin unfinished id
  Gc(*storage);
  ASSERT_EQ(2, Unreleased());

  auto reader = Mem()->HistoricalAccess(pin_b);
  ASSERT_TRUE(reader.has_value());
  Gc(*storage);  // the hint from the runs above is carried over
  Mem()->ReleaseForkPin(pin_a);
  Gc(*storage);
  EXPECT_EQ(2, Unreleased()) << "the carried-over hint skipped a reader opened after it was set";
  EXPECT_EQ(ReadProp(**reader, gid, prop), Val(2));

  reader->reset();
  Mem()->ReleaseForkPin(pin_b);
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

// A borrowed (LentHold) reader finishes its id exactly once, on abort.
TEST_F(VersioningHistoricalAccessTest, LentHoldReaderAbortFinishesItsReaderId) {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t pin_a = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);
  const uint64_t pin_b = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 3);
  {
    auto guard = ms::AcquireGuardOrThrow(storage.get(), ms::StorageAccessType::READ, std::nullopt);
    auto reader = Mem()->HistoricalAccess(pin_b, ms::LentHold{guard});
    ASSERT_TRUE(reader.has_value());
    EXPECT_EQ(ReadProp(**reader, gid, prop), Val(2));
    (*reader)->Abort();
  }
  Mem()->ReleaseForkPin(pin_a);
  Gc(*storage);
  EXPECT_EQ(1, Unreleased()) << "the borrowed reader's id still holds the free back";
  Mem()->ReleaseForkPin(pin_b);
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

// A refused open (analytical mode) on either overload finishes its pin reference and reader id: afterwards GC frees
// all.
TEST_F(VersioningHistoricalAccessTest, RefusedOpenOnBothOverloadsLeavesNoPinOrReaderId) {
  auto const dir = std::filesystem::temp_directory_path() / "MG_test_versioning_historical_refused_open";
  std::filesystem::remove_all(dir);
  InitStorage(std::chrono::seconds(3600), false, dir);

  struct RemoveDir {
    std::filesystem::path path;

    ~RemoveDir() { std::filesystem::remove_all(path); }
  } const cleanup{dir};

  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t pin_a = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);
  const uint64_t pin_b = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 3);

  Mem()->SetStorageMode(ms::StorageMode::IN_MEMORY_ANALYTICAL);
  {
    auto result = Mem()->HistoricalAccess(pin_b);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ms::InMemoryStorage::HistoricalAccessError::StorageModeNotTransactional);
  }
  {
    auto guard = ms::AcquireGuardOrThrow(storage.get(), ms::StorageAccessType::READ, std::nullopt);
    auto result = Mem()->HistoricalAccess(pin_b, ms::LentHold{guard});
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ms::InMemoryStorage::HistoricalAccessError::StorageModeNotTransactional);
    EXPECT_TRUE(guard.owns_lock());
  }
  Mem()->SetStorageMode(ms::StorageMode::IN_MEMORY_TRANSACTIONAL);

  Mem()->ReleaseForkPin(pin_a);
  Mem()->ReleaseForkPin(pin_b);
  Gc(*storage);
  EXPECT_EQ(0, Unreleased()) << "a refused open left a pin reference or reader id unfinished";
}

// An open that fails (unpinned fork_ts, or the shared lock timing out after the self-pin) leaves no reference: the
// branch's release finishes fork_ts and GC frees as if no reader had been opened.
TEST_F(VersioningHistoricalAccessTest, FailedOpenLeaksNoSelfPin) {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t fork_ts = Mem()->RegisterForkPin();
  CommitSetProp(*storage, gid, prop, 2);

  EXPECT_FALSE(Mem()->HistoricalAccess(fork_ts + 1000).has_value());
  {
    auto unique = storage->UniqueAccess();
    EXPECT_THROW((void)Mem()->HistoricalAccess(fork_ts, std::chrono::milliseconds{10}), ms::SharedAccessTimeout);
  }
  Gc(*storage);
  ASSERT_EQ(1, Unreleased());

  Mem()->ReleaseForkPin(fork_ts);
  Gc(*storage);
  EXPECT_EQ(0, Unreleased()) << "a failed open left a reference that keeps fork_ts unfinished";
}

// Commits made while a historical reader is open keep their deltas: the reader's self-pin forbids fast-discard.
TEST_F(VersioningHistoricalAccessTest, CommitWhileHistoricalReaderOpenIsNotFastDiscarded) {
  const auto prop = storage->NameToProperty("p");
  const auto gid = CommitNewVertex(*storage, prop, 1);
  const uint64_t fork_ts = Mem()->RegisterForkPin();
  auto reader = Mem()->HistoricalAccess(fork_ts);
  ASSERT_TRUE(reader.has_value());
  Mem()->ReleaseForkPin(fork_ts);  // only the reader's self-pin remains

  CommitSetProp(*storage, gid, prop, 2);
  EXPECT_GT(Unreleased(), 0) << "the commit's deltas were discarded under an open historical reader";
  EXPECT_EQ(ReadProp(**reader, gid, prop), Val(1));

  reader->reset();
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

// The older of two pins is released mid-run, so the history only it needed is unlinked and freed while readers keep
// opening and reading at the newer pin: every read must still return the state at that pin.
TEST_F(VersioningHistoricalAccessTest, ConcurrentReadersWhileOlderPinReleasedSeeForkState) {
  const auto prop = storage->NameToProperty("p");
  constexpr int kVertices = 4;
  constexpr int kWriters = 2;
  constexpr int kReaders = 3;
  constexpr int kWriterIterations = 1000;
  constexpr int kReleaseAfterCommits = 20;

  std::vector<ms::Gid> gids;
  {
    auto acc = storage->Access(ms::WRITE);
    for (int i = 0; i < kVertices; ++i) {
      auto v = acc->CreateVertex();
      ASSERT_TRUE(v.SetProperty(prop, ms::PropertyValue(0)).has_value());
      gids.push_back(v.Gid());
    }
    Commit(*acc);
  }
  const uint64_t pin_a = Mem()->RegisterForkPin();
  {
    auto acc = storage->Access(ms::WRITE);
    for (auto gid : gids) {
      auto v = acc->FindVertex(gid, ms::View::OLD);
      ASSERT_TRUE(v.has_value());
      ASSERT_TRUE(v->SetProperty(prop, ms::PropertyValue(1)).has_value());
    }
    Commit(*acc);
  }
  const uint64_t pin_b = Mem()->RegisterForkPin();

  std::atomic<bool> stop{false};
  std::atomic<int> mismatches{0};
  std::atomic<int> reads{0};
  std::atomic<int> commits{0};
  std::vector<std::jthread> threads;
  for (int w = 0; w < kWriters; ++w) {
    threads.emplace_back([&, w] {
      for (int it = 0; it < kWriterIterations; ++it) {
        auto acc = storage->Access(ms::WRITE);
        for (int i = w; i < kVertices; i += kWriters) {
          auto v = acc->FindVertex(gids[i], ms::View::OLD);
          if (!v || !v->SetProperty(prop, ms::PropertyValue(1000 + it)).has_value()) ++mismatches;
        }
        if (!acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value()) ++mismatches;
        ++commits;
      }
    });
  }
  for (int r = 0; r < kReaders; ++r) {
    threads.emplace_back([&] {
      while (!stop.load(std::memory_order_acquire)) {
        auto historical = Mem()->HistoricalAccess(pin_b);
        if (!historical) {
          ++mismatches;
          continue;
        }
        bool ok = true;
        for (int i = 0; i < kVertices; ++i) ok = ok && ReadProp(**historical, gids[i], prop) == Val(1);
        if (!ok) ++mismatches;
        ++reads;
      }
    });
  }
  threads.emplace_back([&] {
    while (!stop.load(std::memory_order_acquire)) storage->FreeMemory();
  });

  while (commits.load() < kReleaseAfterCommits) std::this_thread::yield();
  Mem()->ReleaseForkPin(pin_a);
  for (int w = 0; w < kWriters; ++w) threads[w].join();
  stop.store(true, std::memory_order_release);
  threads.clear();

  EXPECT_EQ(mismatches.load(), 0);
  EXPECT_GT(reads.load(), 0);
  // pin_b still live, no reader open: the first write's history is freed, every later commit's deltas stay linked.
  Gc(*storage);
  EXPECT_EQ(kWriters * kWriterIterations * (kVertices / kWriters), Unreleased());
  Mem()->ReleaseForkPin(pin_b);
  Gc(*storage);
  EXPECT_EQ(0, Unreleased());
}

// Full GC under a live pin: GC's unlink horizon is clamped to it, and the historical label+property scan returns
// exactly the fork state in index order (ASC and DESC).
TEST_F(VersioningHistoricalAccessTest, FullGcUnderForkPinKeepsForkStateVisibleAndIndexed) {
  const auto label = storage->NameToLabel("Person");
  const auto age_prop = storage->NameToProperty("age");

  for (auto order : {ms::IndexOrder::ASC, ms::IndexOrder::DESC}) {
    CommitIndex(*storage, [&](auto &acc) { return acc.CreateIndex(label, {ms::PropertyPath{age_prop}}, order); });
  }

  // Created out of order so that gid order != age order.
  ms::Gid v20_gid;
  ms::Gid v40_gid;
  {
    auto acc = storage->Access(ms::WRITE);
    for (int64_t age : {50, 20, 40, 10, 30}) {
      auto v = acc->CreateVertex();
      ASSERT_TRUE(v.AddLabel(label).has_value());
      ASSERT_TRUE(v.SetProperty(age_prop, ms::PropertyValue(age)).has_value());
      if (age == 20) v20_gid = v.Gid();
      if (age == 40) v40_gid = v.Gid();
    }
    Commit(*acc);
  }

  const uint64_t fork_ts = Mem()->RegisterForkPin();
  {
    auto acc = storage->Access(ms::WRITE);
    auto v20 = acc->FindVertex(v20_gid, ms::View::OLD);
    ASSERT_TRUE(v20.has_value());
    ASSERT_TRUE(v20->SetProperty(age_prop, ms::PropertyValue(999)).has_value());
    auto v5 = acc->CreateVertex();
    ASSERT_TRUE(v5.AddLabel(label).has_value());
    ASSERT_TRUE(v5.SetProperty(age_prop, ms::PropertyValue(5)).has_value());
    auto v40 = acc->FindVertex(v40_gid, ms::View::OLD);
    ASSERT_TRUE(v40.has_value());
    ASSERT_TRUE(acc->DetachDeleteVertex(&*v40).has_value());
    Commit(*acc);
  }
  Gc(*storage);

  auto historical = Mem()->HistoricalAccess(fork_ts);
  ASSERT_TRUE(historical.has_value());
  auto &hist_acc = **historical;
  EXPECT_EQ(ReadProp(hist_acc, v20_gid, age_prop), Val(20)) << "GC must keep the pre-fork property value";
  EXPECT_TRUE(hist_acc.FindVertex(v40_gid, ms::View::OLD).has_value())
      << "GC must keep the vertex that was deleted after the fork";

  for (auto order : {ms::IndexOrder::ASC, ms::IndexOrder::DESC}) {
    SCOPED_TRACE(order == ms::IndexOrder::ASC ? "ASC" : "DESC");
    std::vector<int64_t> expected{10, 20, 30, 40, 50};
    if (order == ms::IndexOrder::DESC) std::ranges::reverse(expected);

    std::vector<int64_t> ages;
    for (auto v : hist_acc.Vertices(label,
                                    std::array{ms::PropertyPath{age_prop}},
                                    std::array{ms::PropertyValueRange::IsNotNull()},
                                    ms::View::OLD,
                                    order)) {
      auto p = v.GetProperty(age_prop, ms::View::OLD);
      ASSERT_TRUE(p.has_value());
      ages.push_back(p->ValueInt());
    }
    EXPECT_THAT(ages, ::testing::ElementsAreArray(expected))
        << "expected exactly the pre-fork ages in property order: 20 not 999, no 5, 40 present";
  }
  historical->reset();
  Mem()->ReleaseForkPin(fork_ts);
}

// Edge-type index scan through a historical accessor returns fork-state edges only.
TEST_F(VersioningHistoricalAccessTest, HistoricalEdgeTypeIndexScanReturnsForkState) {
  const auto knows_type = storage->NameToEdgeType("KNOWS");
  const auto likes_type = storage->NameToEdgeType("LIKES");
  CommitIndex(*storage, [&](auto &acc) { return acc.CreateIndex(knows_type); });

  // A-[:LIKES]->C is a distractor that must never appear in a KNOWS scan.
  ms::Gid a_gid;
  ms::Gid b_gid;
  ms::Gid c_gid;
  {
    auto acc = storage->Access(ms::WRITE);
    auto a = acc->CreateVertex();
    auto b = acc->CreateVertex();
    auto c = acc->CreateVertex();
    a_gid = a.Gid();
    b_gid = b.Gid();
    c_gid = c.Gid();
    ASSERT_TRUE(acc->CreateEdge(&a, &b, knows_type).has_value());
    ASSERT_TRUE(acc->CreateEdge(&b, &c, knows_type).has_value());
    ASSERT_TRUE(acc->CreateEdge(&a, &c, likes_type).has_value());
    Commit(*acc);
  }

  const uint64_t fork_ts = Mem()->RegisterForkPin();
  {
    auto acc = storage->Access(ms::WRITE);
    auto a = acc->FindVertex(a_gid, ms::View::OLD);
    auto c = acc->FindVertex(c_gid, ms::View::OLD);
    ASSERT_TRUE(a.has_value() && c.has_value());
    ASSERT_TRUE(acc->CreateEdge(&*a, &*c, knows_type).has_value());

    auto out_edges = a->OutEdges(ms::View::OLD, {knows_type});
    ASSERT_TRUE(out_edges.has_value());
    bool deleted_ab = false;
    for (auto edge : out_edges->edges) {
      if (edge.ToVertex().Gid() == b_gid) {
        ASSERT_TRUE(acc->DeleteEdge(&edge).has_value());
        deleted_ab = true;
        break;
      }
    }
    ASSERT_TRUE(deleted_ab) << "setup bug: pre-fork A-[:KNOWS]->B edge not found for deletion";
    Commit(*acc);
  }

  auto historical = Mem()->HistoricalAccess(fork_ts);
  ASSERT_TRUE(historical.has_value());
  std::vector<std::pair<uint64_t, uint64_t>> seen;
  for (auto edge : (*historical)->Edges(knows_type, ms::View::OLD)) {
    EXPECT_EQ(edge.EdgeType(), knows_type) << "scan must only yield :KNOWS edges, never the :LIKES distractor";
    seen.emplace_back(edge.FromVertex().Gid().AsUint(), edge.ToVertex().Gid().AsUint());
  }
  EXPECT_THAT(seen,
              ::testing::UnorderedElementsAre(std::pair{a_gid.AsUint(), b_gid.AsUint()},
                                              std::pair{b_gid.AsUint(), c_gid.AsUint()}))
      << "expected the 2 fork-time KNOWS edges: post-fork-deleted A->B visible, post-fork-created A->C absent";
  historical->reset();
  Mem()->ReleaseForkPin(fork_ts);
}

// An index committed after fork_ts is not listed for that reader (the fork state was never indexed by it), while plain
// accessors and a later-pinned reader list it. The fork consumes its own timestamp, so an index whose commit began
// after the fork (even with the fork registered mid-commit) is not listed for it, but its scan still returns the fork
// state.
TEST_F(VersioningHistoricalAccessTest, IndexVisibilityAtForkTimestampBoundary) {
  const auto label = storage->NameToLabel("L");
  const auto edge_type = storage->NameToEdgeType("E");
  const auto prop = storage->NameToProperty("p");

  const uint64_t pin_before = Mem()->RegisterForkPin();
  CommitIndex(*storage, [&](auto &acc) { return acc.CreateIndex(label); });
  CommitIndex(*storage, [&](auto &acc) { return acc.CreateIndex(label, {ms::PropertyPath{prop}}); });
  CommitIndex(*storage, [&](auto &acc) { return acc.CreateIndex(edge_type); });
  CommitIndex(*storage, [&](auto &acc) { return acc.CreateIndex(edge_type, prop); });
  CommitIndex(*storage, [&](auto &acc) { return acc.CreateGlobalEdgeIndex(prop); });
  CommitIndex(*storage, [&](auto &acc) { return acc.CreateGlobalVertexIndex(prop); });
  const uint64_t pin_after = Mem()->RegisterForkPin();

  const ms::LabelPropertyIndexEntry label_prop_entry{.label = label, .properties = {ms::PropertyPath{prop}}};
  auto expect_all_listed = [&](ms::Storage::Accessor &acc, bool expected) {
    const auto info = acc.ListAllIndices();
    if (expected) {
      EXPECT_THAT(info.label, ::testing::ElementsAre(label));
      EXPECT_THAT(info.label_properties, ::testing::ElementsAre(label_prop_entry));
      EXPECT_THAT(info.edge_type, ::testing::ElementsAre(edge_type));
      EXPECT_THAT(info.edge_type_property, ::testing::ElementsAre(std::pair{edge_type, prop}));
      EXPECT_THAT(info.edge_property, ::testing::ElementsAre(prop));
      EXPECT_THAT(info.vertex_property, ::testing::ElementsAre(prop));
    } else {
      EXPECT_THAT(info.label, ::testing::IsEmpty());
      EXPECT_THAT(info.label_properties, ::testing::IsEmpty());
      EXPECT_THAT(info.edge_type, ::testing::IsEmpty());
      EXPECT_THAT(info.edge_type_property, ::testing::IsEmpty());
      EXPECT_THAT(info.edge_property, ::testing::IsEmpty());
      EXPECT_THAT(info.vertex_property, ::testing::IsEmpty());
    }
  };
  {
    SCOPED_TRACE("plain accessor");
    expect_all_listed(*storage->Access(ms::READ), true);
  }
  for (auto [pin, expected] : {std::pair{pin_before, false}, std::pair{pin_after, true}}) {
    SCOPED_TRACE(expected ? "historical reader pinned after the index commit"
                          : "historical reader pinned before the index commit");
    auto historical = Mem()->HistoricalAccess(pin);
    ASSERT_TRUE(historical.has_value());
    expect_all_listed(**historical, expected);
  }
  Mem()->ReleaseForkPin(pin_before);
  Mem()->ReleaseForkPin(pin_after);

  // Index committed after fork_ts (the fork is registered while the index accessor is open), on a fresh label/property.
  const auto label2 = storage->NameToLabel("L2");
  const auto prop2 = storage->NameToProperty("q");
  const std::array paths2{ms::PropertyPath{prop2}};
  ms::Gid v10_gid;
  ms::Gid v20_gid;
  {
    auto acc = storage->Access(ms::WRITE);
    for (int64_t value : {20, 10}) {
      auto v = acc->CreateVertex();
      ASSERT_TRUE(v.AddLabel(label2).has_value());
      ASSERT_TRUE(v.SetProperty(prop2, ms::PropertyValue(value)).has_value());
      (value == 10 ? v10_gid : v20_gid) = v.Gid();
    }
    Commit(*acc);
  }

  uint64_t fork_ts = 0;
  {
    auto index_acc = storage->ReadOnlyAccess();
    ASSERT_TRUE(index_acc->CreateIndex(label2, {ms::PropertyPath{prop2}}).has_value());
    fork_ts = Mem()->RegisterForkPin();
    Commit(*index_acc);
  }

  {
    auto acc = storage->Access(ms::WRITE);
    auto v10 = acc->FindVertex(v10_gid, ms::View::OLD);
    ASSERT_TRUE(v10.has_value());
    ASSERT_TRUE(v10->SetProperty(prop2, ms::PropertyValue(999)).has_value());
    auto v5 = acc->CreateVertex();
    ASSERT_TRUE(v5.AddLabel(label2).has_value());
    ASSERT_TRUE(v5.SetProperty(prop2, ms::PropertyValue(5)).has_value());
    auto v20 = acc->FindVertex(v20_gid, ms::View::OLD);
    ASSERT_TRUE(v20.has_value());
    ASSERT_TRUE(acc->DetachDeleteVertex(&*v20).has_value());
    Commit(*acc);
  }

  auto historical = Mem()->HistoricalAccess(fork_ts);
  ASSERT_TRUE(historical.has_value());
  auto &hist_acc = **historical;
  EXPECT_THAT(hist_acc.ListAllIndices().label_properties,
              ::testing::ElementsAre(label_prop_entry));  // L2(q) committed after the fork: not listed
  std::vector<int64_t> values;
  for (auto v : hist_acc.Vertices(label2, paths2, std::array{ms::PropertyValueRange::IsNotNull()}, ms::View::OLD)) {
    values.push_back(v.GetProperty(prop2, ms::View::OLD).value_or(ms::PropertyValue()).ValueInt());
  }
  EXPECT_THAT(values, ::testing::ElementsAre(10, 20));
  historical->reset();
  Mem()->ReleaseForkPin(fork_ts);
}

// Each end path of a historical accessor (commit, abort, destruction) releases the reader's reference exactly once.
TEST_F(VersioningHistoricalAccessTest, EveryEndPathReleasesSelfPinOnce) {
  const uint64_t fork_ts = Mem()->RegisterForkPin();
  {
    auto reader = Mem()->HistoricalAccess(fork_ts);
    ASSERT_TRUE(reader.has_value());
    Commit(**reader);
    EXPECT_TRUE(ForkTsPinned(*Mem(), fork_ts));
  }
  EXPECT_TRUE(ForkTsPinned(*Mem(), fork_ts)) << "a committed reader released its pin again on destruction";
  {
    auto reader = Mem()->HistoricalAccess(fork_ts);
    ASSERT_TRUE(reader.has_value());
    (*reader)->Abort();
  }
  EXPECT_TRUE(ForkTsPinned(*Mem(), fork_ts)) << "an aborted reader released its pin again on destruction";
  {
    auto reader = Mem()->HistoricalAccess(fork_ts);
    ASSERT_TRUE(reader.has_value());
  }
  EXPECT_TRUE(ForkTsPinned(*Mem(), fork_ts));
  Mem()->ReleaseForkPin(fork_ts);
  EXPECT_FALSE(ForkTsPinned(*Mem(), fork_ts));
}

// Each end path also finishes the reader's own commit-log id: a leaked id would hold the free back for good.
TEST_F(VersioningHistoricalAccessTest, EveryEndPathFinishesReaderId) {
  const auto prop = storage->NameToProperty("p");
  auto const run = [&](auto &&end_reader) {
    const auto gid = CommitNewVertex(*storage, prop, 1);
    const uint64_t pin_a = Mem()->RegisterForkPin();
    CommitSetProp(*storage, gid, prop, 2);
    const uint64_t pin_b = Mem()->RegisterForkPin();
    CommitSetProp(*storage, gid, prop, 3);
    {
      auto reader = Mem()->HistoricalAccess(pin_b);
      ASSERT_TRUE(reader.has_value());
      end_reader(**reader);
    }
    Mem()->ReleaseForkPin(pin_a);
    Gc(*storage);
    EXPECT_EQ(1, Unreleased()) << "the reader's id still holds the free back";
    Mem()->ReleaseForkPin(pin_b);
    Gc(*storage);
    EXPECT_EQ(0, Unreleased());
  };
  run([](ms::Storage::Accessor &reader) { Commit(reader); });
  run([](ms::Storage::Accessor &reader) { reader.Abort(); });
  run([](ms::Storage::Accessor &) {});
}

// A historical open that cannot get the shared lock in time throws and leaves the pins untouched.
TEST_F(VersioningHistoricalAccessTest, TimeoutThrowsAndKeepsPins) {
  const uint64_t fork_ts = Mem()->RegisterForkPin();
  {
    auto unique = storage->UniqueAccess();
    EXPECT_THROW((void)Mem()->HistoricalAccess(fork_ts, std::chrono::milliseconds{10}), ms::SharedAccessTimeout);
  }
  EXPECT_TRUE(ForkTsPinned(*Mem(), fork_ts)) << "the failed open must release its self-pin";
  {
    auto historical = Mem()->HistoricalAccess(fork_ts, std::chrono::milliseconds{10});
    ASSERT_TRUE(historical.has_value());
  }
  Mem()->ReleaseForkPin(fork_ts);
  EXPECT_FALSE(ForkTsPinned(*Mem(), fork_ts));
}

// Only IN_MEMORY_TRANSACTIONAL keeps MVCC history; elsewhere a historical read would silently see live data.
TEST_F(VersioningHistoricalAccessTest, RejectsNonTransactionalStorageMode) {
  const uint64_t fork_ts = Mem()->RegisterForkPin();
  Mem()->SetStorageMode(ms::StorageMode::IN_MEMORY_ANALYTICAL);

  auto result = Mem()->HistoricalAccess(fork_ts);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error(), ms::InMemoryStorage::HistoricalAccessError::StorageModeNotTransactional);
  EXPECT_TRUE(ForkTsPinned(*Mem(), fork_ts)) << "the refused open kept its self-pin";
  Mem()->ReleaseForkPin(fork_ts);
  EXPECT_FALSE(ForkTsPinned(*Mem(), fork_ts)) << "the refused open leaked its self-pin";
}

}  // namespace
