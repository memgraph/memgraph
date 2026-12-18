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

// What the branch-recovery tests share: a durable database with a base graph and branches, a dump of what a session
// reads on a branch (and its bookkeeping), and WAL files as bytes. Each executable uses its own storage directory.
#pragma once

#include <errno.h>  // program_invocation_short_name

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "dbms/database.hpp"
#include "kvstore/kvstore.hpp"
#include "license/license.hpp"
#include "memory/db_arena.hpp"
#include "storage/v2/durability/serialization.hpp"
#include "storage/v2/durability/wal.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/view.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "tests/versioning_durable_files.hpp"
#include "tests/versioning_ledger_kv.hpp"
#include "utils/file.hpp"
#include "utils/scheduler.hpp"
#include "utils/uuid.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/branch_recovery.hpp"
#include "versioning/version_store.hpp"

import memgraph.storage.property_value;

namespace memgraph::tests::versioning_recovery {

namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;
namespace dur = memgraph::storage::durability;
namespace fs = std::filesystem;

inline const std::filesystem::path kStorageDirectory{std::filesystem::temp_directory_path() /
                                                     program_invocation_short_name};
inline const std::filesystem::path kKvDirectory{std::filesystem::temp_directory_path() /
                                                (std::string{program_invocation_short_name} + "_kv")};

// One DBMS durability KVStore holds the branch ledgers.
inline const memgraph::utils::UUID kDbUuid;

inline memgraph::tests::LedgerKv ledger_kv{kKvDirectory};

inline std::optional<std::string> ReadLedger() { return ledger_kv.Get()->Get(ledger_kv.Key(kStorageDirectory)); }

inline void WriteLedger(const std::string &value) {
  ASSERT_TRUE(ledger_kv.Get()->Put(ledger_kv.Key(kStorageDirectory), value));
}

// A fresh database directory with a fresh ledger; no Database may be alive.
inline void ResetStorage() {
  ledger_kv.Reset();
  std::filesystem::remove_all(kStorageDirectory);
}

struct Options {
  bool properties_on_edges{true};
  bool auto_index{false};
  bool light_edges{false};     // forces properties_on_edges
  bool edges_metadata{false};  // needs properties_on_edges
  bool main_enum{false};       // main holds an enum, which a branch build mirrors
  bool key_indices{false};     // main has label+property indexes on (L, p) and (L, p, q) when the branch forks
};

inline ms::Config MakeConfig(bool recover_on_startup, Options options = {}) {
  ms::Config config{
      .durability = {.storage_directory = kStorageDirectory,
                     .recover_on_startup = recover_on_startup,
                     .snapshot_wal_mode = ms::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL,
                     // Effectively disable periodic snapshotting so recovery is WAL-only.
                     .snapshot_interval = memgraph::utils::SchedulerInterval{std::chrono::hours(24)}},
      .experimental_versioning = true,
  };
  config.salient.items.properties_on_edges = options.properties_on_edges || options.light_edges;
  config.salient.items.storage_light_edge = options.light_edges;
  config.salient.items.enable_edges_metadata = options.edges_metadata && config.salient.items.properties_on_edges;
  config.salient.items.enable_label_index_auto_creation = options.auto_index;
  config.salient.items.enable_edge_type_index_auto_creation = options.auto_index;
  config.salient.uuid = kDbUuid;
  return config;
}

// A Database wired to the test's ledger store.
struct TestDatabase : memgraph::dbms::Database {
  explicit TestDatabase(ms::Config config)
      : memgraph::dbms::Database(config, ledger_kv.Get(), ledger_kv.RelDir(config.durability.storage_directory)) {}
};

inline auto *Mem(memgraph::dbms::Database &db) { return static_cast<ms::InMemoryStorage *>(db.storage()); }

inline void Commit(ms::Storage::Accessor &acc) {
  ASSERT_TRUE(acc.PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

inline std::optional<ms::Gid> NewMainVertex(memgraph::dbms::Database &db) {
  auto acc = db.Access(ms::WRITE);
  const auto gid = acc->CreateVertex().Gid();
  if (!acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value()) return std::nullopt;
  return gid;
}

// Why each branch a start sets aside is unavailable, by name; a start that throws fails the test.
inline std::map<std::string, std::string> UnavailableAfterAStart() {
  std::map<std::string, std::string> unavailable;
  try {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    for (const auto &listing : db.version_store()->List()) {
      if (listing.unavailable_reason) unavailable.emplace(listing.name, *listing.unavailable_reason);
    }
  } catch (const std::exception &e) {
    ADD_FAILURE() << "the start must not fail over a damaged branch: " << e.what();
  }
  return unavailable;
}

inline std::filesystem::path BranchWalDir(uint64_t id) {
  return kStorageDirectory / "branches" / std::to_string(id) / "wal";
}

inline std::vector<std::filesystem::path> WalFilesIn(const std::filesystem::path &dir) {
  std::vector<std::filesystem::path> files;
  if (!std::filesystem::exists(dir)) return files;
  for (const auto &entry : std::filesystem::directory_iterator(dir)) {
    if (entry.is_regular_file()) files.push_back(entry.path());
  }
  std::ranges::sort(files);
  return files;
}

inline std::vector<std::filesystem::path> WalFiles(uint64_t id) { return WalFilesIn(BranchWalDir(id)); }

// v1(:L:M {p:1, q:5}) -e1[:T {w:1}]-> v2(:M);  v3(:L) -e2[:T {w:2}]-> v1;  v4 -e3[:T {w:3}]-> v4.
struct Base {
  ms::Gid v1, v2, v3, v4, e1, e2, e3;
};

inline Base CreateBase(memgraph::dbms::Database &db, bool properties_on_edges = true) {
  auto *st = db.storage();
  auto acc = db.Access(ms::WRITE);
  auto v1 = acc->CreateVertex();
  auto v2 = acc->CreateVertex();
  auto v3 = acc->CreateVertex();
  auto v4 = acc->CreateVertex();
  EXPECT_TRUE(v1.AddLabel(st->NameToLabel("L")).has_value());
  EXPECT_TRUE(v1.AddLabel(st->NameToLabel("M")).has_value());
  EXPECT_TRUE(v1.SetProperty(st->NameToProperty("p"), ms::PropertyValue(1)).has_value());
  EXPECT_TRUE(v1.SetProperty(st->NameToProperty("q"), ms::PropertyValue(5)).has_value());
  EXPECT_TRUE(v2.AddLabel(st->NameToLabel("M")).has_value());
  EXPECT_TRUE(v3.AddLabel(st->NameToLabel("L")).has_value());
  auto e1 = acc->CreateEdge(&v1, &v2, st->NameToEdgeType("T"));
  auto e2 = acc->CreateEdge(&v3, &v1, st->NameToEdgeType("T"));
  auto e3 = acc->CreateEdge(&v4, &v4, st->NameToEdgeType("T"));
  EXPECT_TRUE(e1.has_value() && e2.has_value() && e3.has_value());
  if (properties_on_edges) {
    EXPECT_TRUE(e1->SetProperty(st->NameToProperty("w"), ms::PropertyValue(1)).has_value());
    EXPECT_TRUE(e2->SetProperty(st->NameToProperty("w"), ms::PropertyValue(2)).has_value());
    EXPECT_TRUE(e3->SetProperty(st->NameToProperty("w"), ms::PropertyValue(3)).has_value());
  }
  Base base{v1.Gid(), v2.Gid(), v3.Gid(), v4.Gid(), e1->Gid(), e2->Gid(), e3->Gid()};
  Commit(*acc);
  return base;
}

// What a session reads of the branch, as plain data by names, plus what the branch's bookkeeping says about it.
struct EdgeDump {
  uint64_t gid;
  std::string type;
  uint64_t from;
  uint64_t to;
  std::map<std::string, std::string> props;
};

struct VertexDump {
  uint64_t gid;
  std::set<std::string> labels;
  std::map<std::string, std::string> props;
  std::vector<EdgeDump> out;
  std::vector<EdgeDump> in;
};

struct Captured {
  std::vector<VertexDump> vertices;
  std::string bookkeeping;

  const VertexDump *Find(ms::Gid gid) const {
    const auto it = std::ranges::find(vertices, gid.AsUint(), &VertexDump::gid);
    return it == vertices.end() ? nullptr : &*it;
  }

  // The vertex a test expects to exist; a missing one fails the test and yields an empty dump.
  const VertexDump &At(ms::Gid gid) const {
    static const VertexDump kMissing{};
    const auto *found = Find(gid);
    if (found == nullptr) ADD_FAILURE() << "vertex " << gid.AsUint() << " is not in the branch";
    return found != nullptr ? *found : kMissing;
  }

  std::string Render() const {
    std::ostringstream out;
    for (const auto &v : vertices) {
      out << "v" << v.gid << " [";
      for (const auto &label : v.labels) out << label << ",";
      out << "] {";
      for (const auto &[k, value] : v.props) out << k << "=" << value << ";";
      out << "}\n";
      for (const auto &e : v.out) {
        out << "  e" << e.gid << " " << e.type << " -> v" << e.to << " {";
        for (const auto &[k, value] : e.props) out << k << "=" << value << ";";
        out << "}\n";
      }
      for (const auto &e : v.in) {
        out << "  in e" << e.gid << " " << e.type << " <- v" << e.from << " {";
        for (const auto &[k, value] : e.props) out << k << "=" << value << ";";
        out << "}\n";
      }
    }
    out << bookkeeping;
    return out.str();
  }
};

inline std::string Show(const ms::PropertyValue &value) {
  if (value.IsNull()) return "null";
  if (value.IsBool()) return value.ValueBool() ? "true" : "false";
  if (value.IsInt()) return std::to_string(value.ValueInt());
  if (value.IsString()) return "\"" + std::string{std::string_view{value.ValueString()}} + "\"";
  return "?";
}

inline std::map<std::string, std::string> Named(ms::Storage &st,
                                                const std::map<ms::PropertyId, ms::PropertyValue> &props) {
  std::map<std::string, std::string> named;
  for (const auto &[pid, value] : props) named.emplace(st.PropertyToName(pid), Show(value));
  return named;
}

// Touched gates of every name the workloads use, and change filters of every base object. Replay records only logged
// changes, so it must leave the same traces as the live run.
inline std::string Bookkeeping(memgraph::dbms::Database &db, const std::shared_ptr<mv::Branch> &branch,
                               const Base &base) {
  auto &st = *db.storage();
  auto &core = *branch->core();
  std::ostringstream out;
  for (const auto *name : {"L", "M", "X", "NewL", "N"}) {
    out << "label " << name << ":" << core.change_filters().MayHaveLabelTouched(st.NameToLabel(name)) << "\n";
  }
  for (const auto *name : {"p", "q", "w", "a"}) {
    out << "prop " << name << ":" << core.change_filters().MayHavePropertyTouched(st.NameToProperty(name)) << "\n";
  }
  for (const auto gid : {base.v1, base.v2, base.v3, base.v4}) {
    out << "filter v" << gid.AsUint() << " label=" << core.change_filters().MayHaveLabelChange(gid)
        << " prop=" << core.change_filters().MayHavePropertyChange(gid)
        << " overlay=" << (core.overlay_index().Find(gid).overlay != nullptr)
        << " deleted=" << core.change_filters().MayHaveVertexDeleted(gid) << "\n";
  }
  for (const auto gid : {base.e1, base.e2, base.e3}) {
    out << "filter e" << gid.AsUint() << " overlay=" << (core.edge_overlay_index().Find(gid) != nullptr) << "\n";
  }
  return out.str();
}

inline std::vector<VertexDump> ReadVertices(memgraph::dbms::Database &db, mv::BranchContext &ctx) {
  auto &st = *db.storage();
  std::vector<VertexDump> vertices;
  for (auto v : ctx.BranchVertices(ms::View::NEW)) {
    VertexDump d;
    d.gid = v.Gid().AsUint();
    for (const auto label : *ctx.Labels(v, ms::View::NEW)) d.labels.insert(st.LabelToName(label));
    d.props = Named(st, *ctx.Properties(v, ms::View::NEW));
    const auto read_edges = [&](auto &&expanded, std::vector<EdgeDump> &into) {
      EXPECT_TRUE(expanded.has_value());
      for (const auto &e : *expanded) {
        into.push_back({.gid = e.Gid().AsUint(),
                        .type = st.EdgeTypeToName(e.EdgeType()),
                        .from = e.FromVertex().Gid().AsUint(),
                        .to = e.ToVertex().Gid().AsUint(),
                        .props = Named(st, *ctx.Properties(e, ms::View::NEW))});
      }
      std::ranges::sort(into, {}, &EdgeDump::gid);
    };
    read_edges(ctx.OutEdges(v, ms::View::NEW), d.out);
    read_edges(ctx.InEdges(v, ms::View::NEW), d.in);
    vertices.push_back(std::move(d));
  }
  std::ranges::sort(vertices, {}, &VertexDump::gid);
  return vertices;
}

inline Captured Capture(memgraph::dbms::Database &db, const std::shared_ptr<mv::Branch> &branch, const Base &base) {
  Captured captured;
  captured.vertices = ReadVertices(db, *branch->core()->Access(branch, ms::READ));
  captured.bookkeeping = Bookkeeping(db, branch, base);
  return captured;
}

// Main as a reader sees it: a branch's writes must never reach it.
inline std::string DumpMain(memgraph::dbms::Database &db) {
  auto &st = *db.storage();
  std::ostringstream out;
  auto acc = db.Access(ms::READ);
  for (auto v : acc->Vertices(ms::View::OLD)) {
    out << "v" << v.Gid().AsUint() << " [";
    for (const auto label : *v.Labels(ms::View::OLD)) out << st.LabelToName(label) << ",";
    out << "] {";
    for (const auto &[k, value] : Named(st, *v.Properties(ms::View::OLD))) out << k << "=" << value << ";";
    out << "}\n";
    for (const auto &e : v.OutEdges(ms::View::OLD)->edges) {
      out << "  e" << e.Gid().AsUint() << " -> v" << e.ToVertex().Gid().AsUint() << "\n";
    }
  }
  return out.str();
}

// A core of `name`'s recorded fork (its gid floors shifted by `floor_shift`, to feed the replay a misread log).
inline std::expected<std::unique_ptr<mv::BranchCore>, std::string> BuildCore(memgraph::dbms::Database &db,
                                                                             const mv::Branch &branch,
                                                                             int64_t floor_shift = 0) {
  auto fork = branch.info().fork;
  fork.vertex_gid_floor += floor_shift;
  fork.edge_gid_floor += floor_shift;
  auto built = mv::BranchCore::Build(*Mem(db), fork, branch.fork_ts(), branch.info().id);
  if (!built) return std::unexpected(built.error().message);
  return std::move(*built);
}

// Attaches to `name`: the registry's branch, its core built on first use from the branch's recorded fork.
inline std::shared_ptr<mv::Branch> Checkout(memgraph::dbms::Database &db, std::string_view name,
                                            bool *built = nullptr) {
  auto branch = db.version_store()->Checkout(name);
  EXPECT_TRUE(branch.has_value());
  if (!branch) return nullptr;
  if ((*branch)->core() == nullptr) {
    if (built != nullptr) *built = true;
    auto core = BuildCore(db, **branch);
    EXPECT_TRUE(core.has_value());
    if (!core) return nullptr;
    (*branch)->AttachCore(std::move(*core));
  }
  return *branch;
}

// Why Database startup set `name` aside, nullopt when it recovered.
inline std::optional<std::string> UnavailableReason(memgraph::dbms::Database &db, std::string_view name) {
  const auto listing = db.version_store()->Get(name);
  EXPECT_TRUE(listing.has_value());
  return listing ? listing->unavailable_reason : std::nullopt;
}

struct Env {
  memgraph::dbms::Database &db;
  std::shared_ptr<mv::Branch> branch;
  Base base;
  // The transaction Txn is running; null outside it.
  mv::BranchContext *open{nullptr};

  ms::LabelId Label(std::string_view name) { return db.storage()->NameToLabel(name); }

  ms::PropertyId Prop(std::string_view name) { return db.storage()->NameToProperty(name); }

  ms::EdgeTypeId EdgeType(std::string_view name) { return db.storage()->NameToEdgeType(name); }

  ms::VertexAccessor BaseVertex(ms::Gid gid) {
    auto base_vertex = open->FindBaseVertex(gid);
    EXPECT_TRUE(base_vertex.has_value());
    return std::move(*base_vertex);
  }

  ms::EdgeAccessor BaseEdge(ms::Gid edge, ms::Gid from) {
    auto base_edge = open->FindBaseEdge(edge, from);
    EXPECT_TRUE(base_edge.has_value());
    return std::move(*base_edge);
  }

  ms::VertexAccessor Overlay(ms::Gid gid) {
    auto overlay = open->VertexForWrite(gid);
    EXPECT_TRUE(overlay.has_value());
    return std::move(*overlay);
  }

  template <typename Body>
  void Txn(Body &&body) {
    auto ctx = branch->core()->Access(branch, ms::WRITE);
    open = ctx.get();
    body(*ctx);
    open = nullptr;
    ASSERT_TRUE(ctx->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
};

class RecoveryTest : public ::testing::Test {
 protected:
  void SetUp() override {
    memgraph::license::global_license_checker.EnableTesting();
    ResetStorage();
  }

  void TearDown() override { ResetStorage(); }
};

struct RoundTrip {
  Captured live;
  Captured replayed;
  Base base;
};

// Runs `workload` on a durable branch, restarts the database, replays the branch WAL, and requires everything the
// session reads and everything the branch's bookkeeping says to be the same as before, and main untouched.
inline RoundTrip RunRoundTrip(const std::function<void(Env &)> &workload, Options options = {}) {
  RoundTrip out;
  std::string main_before;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false, options)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    if (options.main_enum) {
      auto unique = db.UniqueAccess();
      EXPECT_TRUE(unique->CreateEnum("Color", std::vector<std::string>{"red", "green"}).has_value());
      Commit(*unique);
    }
    out.base = CreateBase(db, options.properties_on_edges);
    EXPECT_TRUE(db.version_store()->CreateBranch("b").has_value());
    auto ctx = Checkout(db, "b");
    EXPECT_NE(ctx, nullptr);
    if (ctx == nullptr) return out;
    Env env{db, ctx, out.base};
    workload(env);
    if (::testing::Test::HasFatalFailure()) return out;
    out.live = Capture(db, ctx, out.base);
    main_before = DumpMain(db);
  }
  TestDatabase db{MakeConfig(/*recover_on_startup=*/true, options)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(UnavailableReason(db, "b"), std::nullopt);
  bool built = false;
  auto ctx = Checkout(db, "b", &built);
  EXPECT_NE(ctx, nullptr);
  EXPECT_FALSE(built) << "recovery registered the core";
  if (ctx == nullptr) return out;
  out.replayed = Capture(db, ctx, out.base);
  EXPECT_EQ(out.replayed.Render(), out.live.Render());
  EXPECT_EQ(DumpMain(db), main_before) << "branch writes must not reach main";
  return out;
}

inline std::string ReadFile(const fs::path &path) {
  std::ifstream in(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

inline void WriteFile(const fs::path &path, std::string_view data) {
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  out.write(data.data(), static_cast<std::streamsize>(data.size()));
}

struct DeltaSpan {
  uint64_t begin{0};
  uint64_t end{0};
  bool on_base{false};
};

struct TxnSpan {
  uint64_t begin{0};
  uint64_t end{0};
  std::vector<DeltaSpan> deltas;
};

// The byte range of every transaction of a WAL holding whole transactions; `on_base` classifies each record.
inline std::vector<TxnSpan> ReadWalSpans(
    const fs::path &wal,
    const std::function<bool(const dur::WalDeltaData &)> &on_base = [](const auto &) { return false; }) {
  std::vector<TxnSpan> txns;
  const auto header = dur::ReadWalHeader(wal);
  dur::Decoder decoder;
  const auto version = decoder.Initialize(wal, dur::kWalMagic);
  if (!version || !decoder.SetPosition(header.offset_deltas)) {
    ADD_FAILURE() << "cannot open " << wal;
    return txns;
  }
  const uint64_t size = decoder.GetSize();
  bool in_txn = false;
  while (decoder.GetPosition() < size) {
    const uint64_t begin = decoder.GetPosition();
    static_cast<void>(dur::ReadWalDeltaHeader(&decoder));
    const auto delta = dur::ReadWalDeltaData(&decoder, *version);
    const uint64_t end = decoder.GetPosition();
    if (!in_txn) {
      txns.push_back({.begin = begin});
      in_txn = true;
    }
    txns.back().deltas.push_back({.begin = begin, .end = end, .on_base = on_base(delta)});
    if (dur::IsWalDeltaDataTransactionEnd(delta, *version)) {
      txns.back().end = end;
      in_txn = false;
    }
  }
  EXPECT_FALSE(in_txn) << "the file ends inside a transaction";
  return txns;
}

// The summary region of a never-finalized file (three zeros and their CRC), written by the encoder WalFile uses.
inline std::string SummaryPlaceholder() {
  const fs::path scratch{kStorageDirectory.string() + "_summary"};
  {
    dur::Encoder<memgraph::utils::OutputFile> encoder;
    EXPECT_TRUE(encoder.Initialize(scratch));
    encoder.ResetCrcAcc();
    encoder.WriteUint(0);
    encoder.WriteUint(0);
    encoder.WriteUint(0);
    encoder.WriteCrc();
    encoder.Close();
  }
  auto bytes = ReadFile(scratch);
  fs::remove(scratch);
  return bytes;
}

// Renames a finalized WAL file to the name of the file being written, as a crash leaves it; returns the new path.
inline fs::path MarkUnfinalized(const fs::path &wal) {
  const auto name = wal.filename().string();
  auto current = wal.parent_path() / (name.substr(0, name.find("_from_")) + "_current");
  fs::rename(wal, current);
  return current;
}

// Leaves finalized `wal` as a crash would: its first `keep` bytes, no summary, renamed `_current` (into `crashed`).
inline void CrashAt(const fs::path &wal, uint64_t keep, fs::path *crashed = nullptr) {
  const auto header = dur::ReadWalHeader(wal);
  constexpr uint64_t kSummaryBytes = 4 * (sizeof(dur::Marker) + sizeof(uint64_t));
  const auto placeholder = SummaryPlaceholder();
  ASSERT_EQ(placeholder.size(), kSummaryBytes);
  ASSERT_GE(header.offset_deltas, kSummaryBytes);
  auto bytes = ReadFile(wal);
  bytes.replace(header.offset_deltas - kSummaryBytes, kSummaryBytes, placeholder);
  bytes.resize(std::min<uint64_t>(keep, bytes.size()));
  WriteFile(wal, bytes);
  if (keep >= header.offset_deltas) {
    ASSERT_FALSE(dur::ReadWalHeader(wal).summary.has_value()) << "the crash image must read as unfinalized";
  }
  const auto current = MarkUnfinalized(wal);
  if (crashed != nullptr) *crashed = current;
}

}  // namespace memgraph::tests::versioning_recovery
