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

#include "versioning/branch_recovery.hpp"

#include <algorithm>
#include <expected>
#include <filesystem>
#include <memory>
#include <new>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include "memory/db_arena.hpp"
#include "storage/v2/commit_args.hpp"
#include "storage/v2/durability/durability.hpp"
#include "storage/v2/durability/exceptions.hpp"
#include "storage/v2/durability/serialization.hpp"
#include "storage/v2/durability/wal.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/atomic_utils.hpp"
#include "utils/crc_accumulator.hpp"
#include "utils/exceptions.hpp"
#include "utils/file.hpp"
#include "utils/logging.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/variant_helpers.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/version_store.hpp"

namespace memgraph::versioning {

namespace {

namespace dur = storage::durability;

struct TxnState {
  std::unique_ptr<BranchContext> acc;
  uint64_t timestamp{0};
  bool skip{false};
};

// Replays a branch's WAL into its freshly built core. A record on an object below the gid floors is a base-object write
// and goes through the BranchContext write resolver, as the live write did: the first one materializes the overlay with
// the base's labels, so a label record lands on the full set, a null SET_PROPERTY is an explicit null, a vertex DELETE
// a delete mark and an edge DELETE the base-edge delete. A native object gets the stock operation at its recorded gid.
class BranchWalReplayer {
 public:
  explicit BranchWalReplayer(std::shared_ptr<Branch> branch)
      : branch_(std::move(branch)),
        core_(*branch_->core()),
        branch_storage_(core_.branch_storage()),
        mapper_(branch_storage_.GetSharedNameIdMapper().get()) {}

  // @throw std::exception the WAL is corrupt or does not fit the base state
  void Run(std::span<const dur::WalDurabilityInfo> files) {
    for (const auto &file : files) ReplayFile(file);
    branch_storage_.BumpClockPastDurable();
    branch_storage_.SetNextWalSeqNum(files.back().seq_num + 1);
  }

 private:
  void ReplayFile(const dur::WalDurabilityInfo &file) {
    try {
      dur::ForEachWalTransaction(
          file.path, dur::ReadWalContents(file.path), [this](dur::BaseDecoder &decoder, uint64_t version) {
            return ReplayTransaction(decoder, version);
          });
    } catch (const utils::OutOfMemoryException &e) {
      throw utils::BasicException(
          "Ran out of memory replaying the branch WAL file '{}': {}", file.path.string(), e.what());
    } catch (const std::bad_alloc &e) {
      throw utils::BasicException(
          "Ran out of memory replaying the branch WAL file '{}': {}", file.path.string(), e.what());
    } catch (const std::exception &e) {
      throw utils::BasicException("The branch WAL file '{}' is damaged: {}", file.path.string(), e.what());
    }
  }

  uint64_t ReplayTransaction(dur::BaseDecoder &decoder, uint64_t version) {
    decoder.ResetCrcAcc();
    TxnState txn;
    uint64_t consumed = 0;
    bool complete = false;
    while (!complete) {
      const auto timestamp = dur::ReadWalDeltaHeader(&decoder);
      const auto delta = dur::ReadWalDeltaData(&decoder, version);
      ++consumed;
      complete = dur::IsWalDeltaDataTransactionEnd(delta, version);
      Apply(txn, decoder, timestamp, delta);
    }
    return consumed;
  }

  BranchContext &Acc(TxnState &txn, uint64_t timestamp) {
    if (txn.acc == nullptr) {
      txn.acc = branch_->Access(storage::WRITE);
      txn.timestamp = timestamp;
    } else if (txn.timestamp != timestamp) {
      throw utils::BasicException("A WAL transaction mixes timestamps {} and {}.", txn.timestamp, timestamp);
    }
    return *txn.acc;
  }

  [[noreturn]] static void Fail(std::string_view what, storage::Gid gid, storage::Error error) {
    throw utils::BasicException(
        "Replaying the branch WAL failed: {} {} (storage error {}).", what, gid.AsUint(), static_cast<int>(error));
  }

  template <typename T>
  static T Require(storage::Result<T> result, std::string_view what, storage::Gid gid) {
    if (!result) Fail(what, gid, result.error());
    return std::move(*result);
  }

  std::pair<BranchContext &, storage::VertexAccessor> Vertex(TxnState &txn, uint64_t ts, storage::Gid gid) {
    auto &acc = Acc(txn, ts);
    auto vertex = acc.ResolveVertex(gid, storage::View::NEW);
    if (!vertex) throw utils::BasicException("Vertex {} is not in the branch.", gid.AsUint());
    return {acc, *vertex};
  }

  // The record carries the FROM gid, as an edge id names no endpoints.
  std::pair<BranchContext &, storage::EdgeAccessor> Edge(TxnState &txn, uint64_t ts, storage::Gid gid,
                                                         std::optional<storage::Gid> from) {
    auto &acc = Acc(txn, ts);
    if (!from || *from == storage::kInvalidGid) {
      throw utils::BasicException("Edge {} names no endpoints.", gid.AsUint());
    }
    auto edge = acc.ResolveEdge(gid, *from, storage::View::NEW);
    if (!edge) throw utils::BasicException("Edge {} is not in the branch.", gid.AsUint());
    return {acc, *edge};
  }

  void ToggleLabel(TxnState &txn, uint64_t ts, storage::Gid gid, const std::string &name, bool add) {
    auto [acc, vertex] = Vertex(txn, ts, gid);
    const auto label = branch_storage_.NameToLabel(name);
    const bool changed = Require(add ? acc.AddLabel(vertex, label) : acc.RemoveLabel(vertex, label),
                                 add ? "adding a label to vertex" : "removing a label from vertex",
                                 gid);
    // The overlay starts from the base's labels, so a logged change always changes the set.
    if (!changed) {
      throw utils::BasicException("Label '{}' of vertex {} is already as the WAL states it.", name, gid.AsUint());
    }
  }

  void Apply(TxnState &txn, dur::BaseDecoder &decoder, uint64_t ts, const dur::WalDeltaData &delta) {
    // An uncommitted transaction's deltas only feed its CRC.
    if (txn.skip && !std::holds_alternative<dur::WalTransactionStart>(delta.data_) &&
        !std::holds_alternative<dur::WalTransactionEnd>(delta.data_)) {
      return;
    }
    std::visit(
        utils::Overloaded{
            [&](const dur::WalTransactionStart &start) {
              txn.skip = !start.commit.value_or(true);
              if (!txn.skip) Acc(txn, ts);
            },
            [&](const dur::WalTransactionEnd &end) {
              // A skipped transaction's too, as main does: a damaged commit flag must not drop a committed one.
              if (end.txn_crc.has_value() && !utils::CrcAccumulator::Verify(decoder.CrcAccValue())) {
                throw utils::BasicException(
                    "WAL CRC mismatch (stored {}, residue {}).", *end.txn_crc, decoder.CrcAccValue());
              }
              decoder.ResetCrcAcc();
              if (txn.skip) return;
              if (txn.acc == nullptr || txn.timestamp != ts) throw utils::BasicException("Invalid commit data.");
              Commit(txn);
            },
            [&](const dur::WalVertexCreate &d) {
              auto &acc = Acc(txn, ts);
              if (acc.IsBaseVertexGid(d.gid)) {
                throw utils::BasicException("The branch WAL creates vertex {}, a gid of the base state.",
                                            d.gid.AsUint());
              }
              if (!acc.CreateVertexEx(d.gid)) {
                throw utils::BasicException("Vertex {} already exists in the branch.", d.gid.AsUint());
              }
            },
            [&](const dur::WalVertexDelete &d) {
              auto &acc = Acc(txn, ts);
              if (acc.IsBaseVertexGid(d.gid)) {
                // Not a detach, as stock replay: the WAL records every edge delete of the vertex before its own, so an
                // edge left over is an inconsistent WAL and fails the replay (VERTEX_HAS_EDGES).
                auto base_vertex = acc.FindBaseVertex(d.gid);
                if (!base_vertex) Fail("deleting base vertex", d.gid, storage::Error::NONEXISTENT_OBJECT);
                if (!Require(acc.DetachDelete({&*base_vertex}, {}, /*detach=*/false), "deleting base vertex", d.gid)) {
                  throw utils::BasicException("Base vertex {} is already deleted in the branch.", d.gid.AsUint());
                }
                return;
              }
              auto [vertex_acc, vertex] = Vertex(txn, ts, d.gid);
              auto deleted = vertex_acc.DeleteVertex(&vertex);
              if (!deleted || !deleted.value()) {
                throw utils::BasicException("Deleting vertex {} failed.", d.gid.AsUint());
              }
            },
            [&](const dur::WalVertexAddLabel &d) { ToggleLabel(txn, ts, d.gid, d.label, /*add=*/true); },
            [&](const dur::WalVertexRemoveLabel &d) { ToggleLabel(txn, ts, d.gid, d.label, /*add=*/false); },
            [&](const dur::WalVertexSetProperty &d) {
              auto [acc, vertex] = Vertex(txn, ts, d.gid);
              Require(
                  acc.SetProperty(
                      vertex, branch_storage_.NameToProperty(d.property), storage::ToPropertyValue(d.value, mapper_)),
                  "setting a property of vertex",
                  d.gid);
            },
            [&](const dur::WalEdgeCreate &d) {
              auto &acc = Acc(txn, ts);
              if (acc.IsBaseEdgeGid(d.gid)) {
                throw utils::BasicException("The branch WAL creates edge {}, a gid of the base state.", d.gid.AsUint());
              }
              // Stock edge creation aborts on a taken gid. A deleted edge stays in the store until GC.
              if (branch_storage_.HoldsEdgeObject(d.gid)) {
                throw utils::BasicException("Edge {} already exists in the branch.", d.gid.AsUint());
              }
              auto from = Require(acc.VertexForWrite(d.from_vertex), "attaching an edge to vertex", d.from_vertex);
              auto to = Require(acc.VertexForWrite(d.to_vertex), "attaching an edge to vertex", d.to_vertex);
              Require(acc.CreateEdgeAt(d.gid, from, to, branch_storage_.NameToEdgeType(d.edge_type)),
                      "creating edge",
                      d.gid);
            },
            [&](const dur::WalEdgeDelete &d) {
              auto [acc, edge] = Edge(txn, ts, d.gid, d.from_vertex);
              if (acc.IsBaseEdgeGid(d.gid)) {
                Require(acc.DetachDelete({}, {&edge}, /*detach=*/false), "deleting base edge", d.gid);
                return;
              }
              if (!acc.DeleteEdge(&edge)) throw utils::BasicException("Deleting edge {} failed.", d.gid.AsUint());
            },
            [&](const dur::WalEdgeSetProperty &d) {
              auto [acc, edge] = Edge(txn, ts, d.gid, d.from_gid);
              Require(acc.SetProperty(
                          edge, branch_storage_.NameToProperty(d.property), storage::ToPropertyValue(d.value, mapper_)),
                      "setting a property of edge",
                      d.gid);
            },
            [&](const auto & /*unsupported*/) {
              throw utils::BasicException("A branch WAL holds a delta that a branch storage never writes.");
            }},
        delta.data_);
  }

  static void Commit(TxnState &txn) {
    auto committed = txn.acc->PrepareForCommitPhase(
        storage::CommitArgs::make_replica_write(txn.timestamp, /*two_phase_commit=*/false, [] {}).without_wal());
    if (!committed) throw utils::BasicException("Committing the replayed transaction {} failed.", txn.timestamp);
    txn.acc.reset();
  }

  std::shared_ptr<Branch> branch_;
  BranchCore &core_;
  storage::InMemoryStorage &branch_storage_;
  storage::NameIdMapper *mapper_;
};

}  // namespace

namespace {

// A file that no longer ends in "_current" was finalized by a clean close, so it held committed transactions.
bool IsFinalizedWalFile(const std::filesystem::path &path) { return !path.filename().string().ends_with("_current"); }

// GetWalFiles warns about and skips a file it cannot read, as main does for the file still being written. A finalized
// file skipped that way would silently lose the branch's committed writes, so it makes the replay fail.
// @throw utils::BasicException a finalized file is in `wal_dir` but not in `files`
void CheckFinalizedFilesWereRead(const std::filesystem::path &wal_dir, std::span<const dur::WalDurabilityInfo> files) {
  std::error_code ec;
  for (const auto &item : std::filesystem::directory_iterator(wal_dir, ec)) {
    if (!dur::ValidateDurabilityFile(item) || !IsFinalizedWalFile(item.path())) continue;
    if (std::ranges::any_of(files, [&](const auto &file) { return file.path == item.path(); })) continue;
    std::string error = "it cannot be read";
    try {
      (void)dur::ReadWalContents(item.path());
    } catch (const dur::RecoveryFailure &e) {
      error = e.what();
    }
    while (error.ends_with('.') || error.ends_with('!')) error.pop_back();
    throw utils::BasicException("The finalized branch WAL file '{}' is damaged: {}", item.path().string(), error);
  }
}

// Main's chain failure text, naming the file where the chain breaks.
std::string ChainFailureReason(std::span<const dur::WalDurabilityInfo> files, std::string_view what) {
  while (what.ends_with('.') || what.ends_with('!')) what.remove_suffix(1);
  if (files.front().seq_num != 0) {
    return fmt::format("There are missing prefix WAL files: '{}' has sequence number {}, not 0",
                       files.front().path.string(),
                       files.front().seq_num);
  }
  for (const auto &[previous, current] : std::views::pairwise(files)) {
    if (current.seq_num - previous.seq_num > 1) {
      return fmt::format("{}: '{}' follows the gap", what, current.path.string());
    }
  }
  return std::string{what};
}

}  // namespace

std::expected<void, std::string> ReplayBranchWal(const std::shared_ptr<Branch> &branch,
                                                 const std::filesystem::path &wal_dir) {
  MG_ASSERT(branch->core() != nullptr, "ReplayBranchWal needs a branch with a core.");
  const memory::DbArenaScope arena_scope{branch->core()->main().DbArenaPool()};
  try {
    // An empty uuid takes every file: the branch storage's uuid is fresh on each build.
    const auto files = dur::GetWalFiles(wal_dir, "");
    if (!files) throw utils::BasicException("Cannot list the WAL files in '{}'.", wal_dir.string());
    CheckFinalizedFilesWereRead(wal_dir, *files);
    if (files->empty()) return {};
    // Main's chain rules with no snapshot. Run continues the numbering across runs, so a missing file anywhere shows as
    // a gap; a skipped newest file leaves none, as its number is reused.
    try {
      dur::CheckWalChain(*files, std::nullopt);
    } catch (const dur::RecoveryFailure &e) {
      throw utils::BasicException("{}", ChainFailureReason(*files, e.what()));
    }
    BranchWalReplayer{branch}.Run(*files);
    return {};
  } catch (const std::exception &e) {
    return std::unexpected(std::string{e.what()});
  }
}

namespace {

struct GidCounters {
  uint64_t vertex;
  uint64_t edge;
};

// Builds `name`'s core in the store with its WAL replayed, or returns the reason it cannot. Once a core exists,
// `counters` is raised to its storage's id counters (the floors and every native gid replayed), also when the replay
// fails partway. A branch with no WAL file gets a core with nothing replayed.
std::expected<void, std::string> RecoverBranch(VersionStore &store, storage::InMemoryStorage &main,
                                               const std::string &name, uint64_t branch_id, GidCounters &counters) {
  try {
    auto branch = store.Checkout(name);
    if (!branch) return std::unexpected(std::move(branch.error()));
    // CREATE BRANCH makes the branch directory and its WAL directory, so a missing one means the files were removed,
    // not that the branch never wrote.
    const auto &directory = (*branch)->directory();
    const auto wal_dir = BranchWalDirectory(directory);
    if (!utils::DirExists(directory)) {
      throw utils::BasicException("The branch directory '{}' is missing, so the branch's committed writes are lost",
                                  directory.string());
    }
    if (!utils::DirExists(wal_dir)) {
      throw utils::BasicException("The WAL directory '{}' is missing, so the branch's committed writes are lost",
                                  wal_dir.string());
    }
    const auto &info = (*branch)->info();
    // Held for the build only: the replay's transactions take their own holds, and a second hold on this thread would
    // wait for good behind a queued exclusive request that this one blocks.
    auto built = [&] {
      auto main_guard = storage::AcquireGuardOrThrow(&main, storage::StorageAccessType::READ, std::nullopt);
      return BranchCore::Build(main, info.fork, (*branch)->fork_ts(), info.id, storage::LentHold{main_guard});
    }();
    if (!built) return std::unexpected(std::move(built.error().message));
    store.SetCore(info.id, std::move(*built));
    auto replayed = ReplayBranchWal(*branch, wal_dir);
    // Read before a failed replay drops the core: the natives it got through (a partial transaction's too) must not
    // be handed out again by main.
    const auto &branch_storage = (*branch)->core()->branch_storage();
    counters.vertex = std::max(counters.vertex, branch_storage.vertex_id_.load(std::memory_order_acquire));
    counters.edge = std::max(counters.edge, branch_storage.edge_id_.load(std::memory_order_acquire));
    // A failed replay leaves the branch without a core.
    if (!replayed) {
      store.SetCore(info.id, nullptr);
      return std::unexpected(std::move(replayed.error()));
    }
    return {};
  } catch (const std::exception &e) {
    store.SetCore(branch_id, nullptr);
    return std::unexpected(std::string{e.what()});
  }
}

}  // namespace

void RecoverBranches(VersionStore &store, storage::InMemoryStorage &main) {
  const memory::DbArenaScope arena_scope{main.DbArenaPool()};
  const auto listings = store.List();
  for (const auto &listing : listings) {
    // A branch without a replayed core raises main only to its fork floors (the known limit in the header).
    GidCounters counters{.vertex = listing.info.fork.vertex_gid_floor, .edge = listing.info.fork.edge_gid_floor};
    if (!listing.unavailable_reason) {
      if (auto recovered = RecoverBranch(store, main, listing.name, listing.info.id, counters); !recovered) {
        store.MarkUnavailable(listing.info.id, recovered.error());
        std::string_view reason = recovered.error();
        while (reason.ends_with('.')) reason.remove_suffix(1);
        spdlog::warn("Graph Versioning: branch '{}' of database '{}' cannot be recovered and is unavailable: {}.",
                     listing.name,
                     main.config_.salient.name.str(),
                     reason);
      }
    }
    // Main recovers its counters from the gids it holds, which can be below a floor when the last gids before a fork
    // went to an aborted transaction; a native created later must still get a gid at or above its branch's floor.
    atomic_fetch_max_explicit(&main.vertex_id_, counters.vertex, std::memory_order_acq_rel);
    atomic_fetch_max_explicit(&main.edge_id_, counters.edge, std::memory_order_acq_rel);
  }
}

}  // namespace memgraph::versioning
