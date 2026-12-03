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
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include "memory/db_arena.hpp"
#include "storage/v2/commit_args.hpp"
#include "storage/v2/durability/durability.hpp"
#include "storage/v2/durability/exceptions.hpp"
#include "storage/v2/durability/serialization.hpp"
#include "storage/v2/durability/version.hpp"
#include "storage/v2/durability/wal.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/crc_accumulator.hpp"
#include "utils/exceptions.hpp"
#include "utils/variant_helpers.hpp"
#include "versioning/branch_engine.hpp"

namespace memgraph::versioning {

namespace {

namespace dur = storage::durability;

struct WalFileEntry {
  std::filesystem::path path;
  dur::WalInfo info;
};

// Selects files as main's GetWalFiles does: unreadable ones and ones with no complete transaction are warned about and
// skipped, never renamed or deleted. Except a finalized (`_from_`) file: FinalizeWal renames a file (RemakeWalName)
// only after syncing its summary, so it held a transaction and a read failure is damage, and an error.
std::vector<WalFileEntry> ListWalFiles(const std::filesystem::path &dir) {
  std::vector<WalFileEntry> files;
  std::error_code ec;
  for (const auto &entry : std::filesystem::directory_iterator(dir, ec)) {
    if (!dur::ValidateDurabilityFile(entry)) continue;
    try {
      auto header = dur::ReadWalHeader(entry.path());
      auto info = dur::ReadWalContents(entry.path(), std::move(header));
      files.push_back({.path = entry.path(), .info = std::move(info)});
    } catch (const dur::RecoveryFailure &e) {
      if (entry.path().filename().string().contains("_from_")) {
        throw utils::BasicException(
            "The finalized branch WAL file '{}' is damaged: {}", entry.path().string(), e.what());
      }
      spdlog::warn("Failed to read branch WAL file '{}'. Error: {}", entry.path().string(), e.what());
    }
  }
  if (ec) throw utils::BasicException("Cannot list '{}': {}", dir.string(), ec.message());
  std::ranges::sort(files, [](const WalFileEntry &a, const WalFileEntry &b) {
    return std::tie(a.info.from_timestamp, a.info.seq_num) < std::tie(b.info.from_timestamp, b.info.seq_num);
  });
  return files;
}

// Main's chain rules (RecoverData) with no snapshot. Run continues the numbering across runs, so a missing file
// anywhere shows as a gap; a skipped newest file leaves none, as its number is reused.
void CheckWalChain(const std::vector<WalFileEntry> &files) {
  if (files.empty()) return;
  if (files.front().info.seq_num != 0) {
    throw utils::BasicException("There are missing prefix WAL files: '{}' has sequence number {}, not 0.",
                                files.front().path.string(),
                                files.front().info.seq_num);
  }
  for (size_t i = 1; i < files.size(); ++i) {
    const uint64_t previous = files[i - 1].info.seq_num;
    if (files[i].info.seq_num <= previous) {
      throw utils::BasicException(
          "The WAL files '{}' and '{}' have sequence numbers {} and {}, repeated or out of order.",
          files[i - 1].path.string(),
          files[i].path.string(),
          previous,
          files[i].info.seq_num);
    }
    if (files[i].info.seq_num != previous + 1) {
      throw utils::BasicException(
          "You are missing a WAL file with the sequence number {} before '{}'.", previous + 1, files[i].path.string());
    }
  }
}

uint64_t OpenAtDeltas(dur::Decoder &decoder, const WalFileEntry &file) {
  const auto version = decoder.Initialize(file.path, dur::kWalMagic);
  if (!version) throw utils::BasicException("Cannot read the WAL magic and version of '{}'.", file.path.string());
  if (!dur::IsVersionSupported(*version)) {
    throw utils::BasicException("WAL '{}' has an unsupported version {}.", file.path.string(), *version);
  }
  if (!decoder.SetPosition(file.info.offset_deltas)) {
    throw utils::BasicException("Cannot seek to the deltas of WAL '{}'.", file.path.string());
  }
  return *version;
}

struct TxnState {
  std::unique_ptr<BranchContext> acc;
  uint64_t timestamp{0};
  bool skip{false};
  std::vector<storage::Gid> base_vertex_deletes;
  // Edges created or found in this transaction: later records name them by gid only.
  std::unordered_map<uint64_t, storage::EdgeAccessor> edges;
};

// Replays a branch's WAL into its freshly built core. A record on an object below the gid floors is a base-object write
// and goes through the BranchContext write resolver, as the live write did: the first one materializes the overlay with
// the base's labels, so a label record lands on the full set, a null SET_PROPERTY is an explicit null, a vertex DELETE
// a delete mark and an edge DELETE the base-edge delete. A native object gets the stock operation at its recorded gid.
class BranchWalReplayer {
 public:
  explicit BranchWalReplayer(BranchCore &core)
      : core_(core), branch_storage_(core.branch_storage()), mapper_(branch_storage_.GetSharedNameIdMapper().get()) {}

  // @throw std::exception the WAL is corrupt or does not fit the base state
  NativeGidEnds Run(const std::vector<WalFileEntry> &files) {
    // PublishCommit asserts ldt_ never decreases, and Build's mirror commits already published their own.
    auto info = branch_storage_.repl_storage_state_.commit_ts_info_.load(std::memory_order_acquire);
    info.ldt_ = 0;
    branch_storage_.repl_storage_state_.commit_ts_info_.store(info, std::memory_order_release);

    for (const auto &file : files) ReplayFile(file);
    branch_storage_.BumpClockPastDurable();
    if (!files.empty()) branch_storage_.SetNextWalSeqNum(files.back().info.seq_num + 1);
    return native_ends_;
  }

 private:
  void ReplayFile(const WalFileEntry &file) {
    dur::Decoder decoder;
    const auto version = OpenAtDeltas(decoder, file);

    uint64_t consumed = 0;
    while (consumed < file.info.num_deltas) consumed += ReplayTransaction(decoder, version);
    // A transaction runs to its end marker, so overshooting means a marker rotted into another delta.
    if (consumed != file.info.num_deltas) {
      throw utils::BasicException("WAL '{}' states {} deltas but replaying it consumed {}.",
                                  file.path.string(),
                                  file.info.num_deltas,
                                  consumed);
    }
  }

  uint64_t ReplayTransaction(dur::Decoder &decoder, uint64_t version) {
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
      txn.acc = core_.Access(storage::WRITE);
      txn.timestamp = timestamp;
    } else if (txn.timestamp != timestamp) {
      throw utils::BasicException("A WAL transaction mixes timestamps {} and {}.", txn.timestamp, timestamp);
    }
    return *txn.acc;
  }

  template <typename T>
  static T Require(storage::Result<T> result, std::string_view what, storage::Gid gid) {
    if (!result) {
      throw utils::BasicException("Replaying the branch WAL failed: {} {} (storage error {}).",
                                  what,
                                  gid.AsUint(),
                                  static_cast<int>(result.error()));
    }
    return std::move(*result);
  }

  // The vertex a record names: a base vertex of main at the fork, or the branch storage's native one.
  static storage::VertexAccessor Vertex(TxnState &txn, storage::Gid gid, std::string_view what) {
    if (!txn.acc->IsBaseVertexGid(gid)) {
      auto native = txn.acc->FindVertex(gid, storage::View::NEW);
      if (!native) throw utils::BasicException("Vertex {} to {} is not in the branch.", gid.AsUint(), what);
      return *native;
    }
    // A vertex the replay touched before has an overlay, which FindBaseVertex reads first: no walk of main's history.
    auto base_vertex = txn.acc->FindBaseVertex(gid);
    if (!base_vertex) throw utils::BasicException("Vertex {} to {} is not in the branch.", gid.AsUint(), what);
    return *base_vertex;
  }

  // The edge a record names without the transaction having created it: the record carries the FROM gid.
  static storage::EdgeAccessor FindEdge(TxnState &txn, storage::Gid gid, std::optional<storage::Gid> from) {
    if (auto const known = txn.edges.find(gid.AsUint()); known != txn.edges.end()) return known->second;
    if (!from || *from == storage::kInvalidGid) {
      throw utils::BasicException("Edge {} names no endpoints.", gid.AsUint());
    }
    auto edge = txn.acc->IsBaseEdgeGid(gid) ? txn.acc->FindBaseEdge(gid, *from)
                                            : txn.acc->FindCreatedEdge(gid, *from, storage::View::NEW);
    if (!edge) throw utils::BasicException("Edge {} is not in the branch.", gid.AsUint());
    return txn.edges.emplace(gid.AsUint(), *edge).first->second;
  }

  void ToggleLabel(TxnState &txn, uint64_t ts, storage::Gid gid, const std::string &name, bool add) {
    auto &acc = Acc(txn, ts);
    auto vertex = Vertex(txn, gid, add ? "label" : "unlabel");
    const auto label = core_.NameToLabel(name);
    const bool changed = Require(add ? acc.AddLabel(vertex, label) : acc.RemoveLabel(vertex, label),
                                 add ? "adding a label to vertex" : "removing a label from vertex",
                                 gid);
    // The overlay starts from the base's labels, so a logged change always changes the set.
    if (!changed) {
      throw utils::BasicException("Label '{}' of vertex {} is already as the WAL states it.", name, gid.AsUint());
    }
  }

  void Apply(TxnState &txn, dur::Decoder &decoder, uint64_t ts, const dur::WalDeltaData &delta) {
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
              if (txn.skip) return;
              auto &acc = Acc(txn, ts);
              if (acc.IsBaseVertexGid(d.gid)) {
                throw utils::BasicException("The branch WAL creates vertex {}, a gid of the base state.",
                                            d.gid.AsUint());
              }
              if (!acc.CreateVertexEx(d.gid)) {
                throw utils::BasicException("Vertex {} already exists in the branch.", d.gid.AsUint());
              }
              native_ends_.vertex = std::max(native_ends_.vertex, d.gid.AsUint() + 1);
            },
            [&](const dur::WalVertexDelete &d) {
              if (txn.skip) return;
              auto &acc = Acc(txn, ts);
              if (acc.IsBaseVertexGid(d.gid)) {
                // Deferred to commit: the record precedes the deletes of the vertex's native and base edges, which need
                // it alive.
                txn.base_vertex_deletes.push_back(d.gid);
                return;
              }
              auto vertex = Vertex(txn, d.gid, "delete");
              auto deleted = acc.DeleteVertex(&vertex);
              if (!deleted || !deleted.value()) {
                throw utils::BasicException("Deleting vertex {} failed.", d.gid.AsUint());
              }
            },
            [&](const dur::WalVertexAddLabel &d) {
              if (!txn.skip) ToggleLabel(txn, ts, d.gid, d.label, /*add=*/true);
            },
            [&](const dur::WalVertexRemoveLabel &d) {
              if (!txn.skip) ToggleLabel(txn, ts, d.gid, d.label, /*add=*/false);
            },
            [&](const dur::WalVertexSetProperty &d) {
              if (txn.skip) return;
              auto &acc = Acc(txn, ts);
              auto vertex = Vertex(txn, d.gid, "modify");
              Require(
                  acc.SetProperty(vertex, core_.NameToProperty(d.property), storage::ToPropertyValue(d.value, mapper_)),
                  "setting a property of vertex",
                  d.gid);
            },
            [&](const dur::WalEdgeCreate &d) {
              if (txn.skip) return;
              auto &acc = Acc(txn, ts);
              if (acc.IsBaseEdgeGid(d.gid)) {
                throw utils::BasicException("The branch WAL creates edge {}, a gid of the base state.", d.gid.AsUint());
              }
              if (acc.FindCreatedEdge(d.gid, d.from_vertex, storage::View::NEW)) {
                throw utils::BasicException("Edge {} already exists in the branch.", d.gid.AsUint());
              }
              auto from = Require(acc.FindStorageVertex(d.from_vertex), "attaching an edge to vertex", d.from_vertex);
              auto to = Require(acc.FindStorageVertex(d.to_vertex), "attaching an edge to vertex", d.to_vertex);
              auto edge =
                  Require(acc.CreateEdgeAt(d.gid, from, to, core_.NameToEdgeType(d.edge_type)), "creating edge", d.gid);
              txn.edges.emplace(d.gid.AsUint(), edge);
              native_ends_.edge = std::max(native_ends_.edge, d.gid.AsUint() + 1);
            },
            [&](const dur::WalEdgeDelete &d) {
              if (txn.skip) return;
              auto &acc = Acc(txn, ts);
              auto edge = FindEdge(txn, d.gid, d.from_vertex);
              if (acc.IsBaseEdgeGid(d.gid)) {
                if (!Require(acc.DeleteBaseEdge(edge), "deleting base edge", d.gid)) {
                  throw utils::BasicException("Base edge {} is already deleted in the branch.", d.gid.AsUint());
                }
                return;
              }
              if (!acc.DeleteEdge(&edge)) throw utils::BasicException("Deleting edge {} failed.", d.gid.AsUint());
              txn.edges.erase(d.gid.AsUint());
            },
            [&](const dur::WalEdgeSetProperty &d) {
              if (txn.skip) return;
              auto &acc = Acc(txn, ts);
              auto edge = FindEdge(txn, d.gid, d.from_gid);
              Require(
                  acc.SetProperty(edge, core_.NameToProperty(d.property), storage::ToPropertyValue(d.value, mapper_)),
                  "setting a property of edge",
                  d.gid);
            },
            [&](const auto & /*unsupported*/) {
              throw utils::BasicException("A branch WAL holds a delta that a branch storage never writes.");
            }},
        delta.data_);
  }

  static void Commit(TxnState &txn) {
    // Not a detach, as stock replay (InMemoryStorage wal_apply.cpp, WalVertexDelete -> Accessor::DeleteVertex): the WAL
    // records every edge delete of the vertex, applied above, so an edge left over is an inconsistent WAL and fails the
    // replay (VERTEX_HAS_EDGES) instead of deleting edges the WAL never recorded.
    for (const auto gid : txn.base_vertex_deletes) {
      if (!Require(txn.acc->DeleteBaseVertex(gid, /*detach=*/false), "deleting base vertex", gid)) {
        throw utils::BasicException("Base vertex {} is already deleted in the branch.", gid.AsUint());
      }
    }
    auto committed = txn.acc->PrepareForCommitPhase(
        storage::CommitArgs::make_replica_write(txn.timestamp, /*two_phase_commit=*/false, [] {}).without_wal());
    if (!committed) throw utils::BasicException("Committing the replayed transaction {} failed.", txn.timestamp);
    txn.edges.clear();
    txn.acc.reset();
  }

  BranchCore &core_;
  storage::InMemoryStorage &branch_storage_;
  storage::NameIdMapper *mapper_;
  NativeGidEnds native_ends_;
};

}  // namespace

std::expected<NativeGidEnds, std::string> ReplayBranchWal(std::shared_ptr<BranchCore> core,
                                                          const std::filesystem::path &wal_dir) {
  const memory::DbArenaScope arena_scope{core->main().DbArenaPool()};
  try {
    const auto files = ListWalFiles(wal_dir);
    CheckWalChain(files);
    if (files.empty()) return NativeGidEnds{};
    return BranchWalReplayer{*core}.Run(files);
  } catch (const std::exception &e) {
    return std::unexpected(std::string{e.what()});
  }
}

}  // namespace memgraph::versioning
