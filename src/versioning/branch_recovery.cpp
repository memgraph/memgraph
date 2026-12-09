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

#include <expected>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "memory/db_arena.hpp"
#include "storage/v2/commit_args.hpp"
#include "storage/v2/durability/durability.hpp"
#include "storage/v2/durability/serialization.hpp"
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
  explicit BranchWalReplayer(BranchCore &core)
      : core_(core), branch_storage_(core.branch_storage()), mapper_(branch_storage_.GetSharedNameIdMapper().get()) {}

  // @throw std::exception the WAL is corrupt or does not fit the base state
  void Run(std::span<const dur::WalDurabilityInfo> files) {
    for (const auto &file : files) ReplayFile(file);
    branch_storage_.BumpClockPastDurable();
    branch_storage_.SetNextWalSeqNum(files.back().seq_num + 1);
  }

 private:
  void ReplayFile(const dur::WalDurabilityInfo &file) {
    try {
      const auto info = dur::ReadWalContents(file.path);
      dur::Decoder decoder;
      const auto version = dur::OpenWalAtDeltas(decoder, file.path, info);

      uint64_t consumed = 0;
      while (consumed < info.num_deltas) consumed += ReplayTransaction(decoder, version);
      // A transaction runs to its end marker, so overshooting means a marker rotted into another delta.
      if (consumed != info.num_deltas) {
        throw utils::BasicException(
            "WAL '{}' states {} deltas but replaying it consumed {}.", file.path.string(), info.num_deltas, consumed);
      }
    } catch (const std::exception &e) {
      throw utils::BasicException("The branch WAL file '{}' is damaged: {}", file.path.string(), e.what());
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
            },
            [&](const dur::WalVertexDelete &d) {
              if (txn.skip) return;
              auto &acc = Acc(txn, ts);
              if (acc.IsBaseVertexGid(d.gid)) {
                // Not a detach, as stock replay: the WAL records every edge delete of the vertex before its own, so an
                // edge left over is an inconsistent WAL and fails the replay (VERTEX_HAS_EDGES).
                if (!Require(acc.DeleteBaseVertex(d.gid, /*detach=*/false), "deleting base vertex", d.gid)) {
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
            [&](const dur::WalVertexAddLabel &d) {
              if (!txn.skip) ToggleLabel(txn, ts, d.gid, d.label, /*add=*/true);
            },
            [&](const dur::WalVertexRemoveLabel &d) {
              if (!txn.skip) ToggleLabel(txn, ts, d.gid, d.label, /*add=*/false);
            },
            [&](const dur::WalVertexSetProperty &d) {
              if (txn.skip) return;
              auto [acc, vertex] = Vertex(txn, ts, d.gid);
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
              // Stock edge creation aborts on a taken gid. A deleted edge stays in the store until GC, and
              // FindCreatedEdge no longer sees it.
              if (acc.FindCreatedEdge(d.gid, d.from_vertex, storage::View::NEW) ||
                  branch_storage_.HoldsEdgeObject(d.gid)) {
                throw utils::BasicException("Edge {} already exists in the branch.", d.gid.AsUint());
              }
              auto from = Require(acc.FindStorageVertex(d.from_vertex), "attaching an edge to vertex", d.from_vertex);
              auto to = Require(acc.FindStorageVertex(d.to_vertex), "attaching an edge to vertex", d.to_vertex);
              Require(acc.CreateEdgeAt(d.gid, from, to, core_.NameToEdgeType(d.edge_type)), "creating edge", d.gid);
            },
            [&](const dur::WalEdgeDelete &d) {
              if (txn.skip) return;
              auto [acc, edge] = Edge(txn, ts, d.gid, d.from_vertex);
              if (acc.IsBaseEdgeGid(d.gid)) {
                Require(acc.DeleteBaseEdge(edge), "deleting base edge", d.gid);
                return;
              }
              if (!acc.DeleteEdge(&edge)) throw utils::BasicException("Deleting edge {} failed.", d.gid.AsUint());
            },
            [&](const dur::WalEdgeSetProperty &d) {
              if (txn.skip) return;
              auto [acc, edge] = Edge(txn, ts, d.gid, d.from_gid);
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
    auto committed = txn.acc->PrepareForCommitPhase(
        storage::CommitArgs::make_replica_write(txn.timestamp, /*two_phase_commit=*/false, [] {}).without_wal());
    if (!committed) throw utils::BasicException("Committing the replayed transaction {} failed.", txn.timestamp);
    txn.acc.reset();
  }

  BranchCore &core_;
  storage::InMemoryStorage &branch_storage_;
  storage::NameIdMapper *mapper_;
};

}  // namespace

std::expected<void, std::string> ReplayBranchWal(std::shared_ptr<BranchCore> core,
                                                 const std::filesystem::path &wal_dir) {
  const memory::DbArenaScope arena_scope{core->main().DbArenaPool()};
  try {
    // An empty uuid takes every file: the branch storage's uuid is fresh on each build.
    const auto files = dur::GetWalFiles(wal_dir, "");
    if (!files) throw utils::BasicException("Cannot list the WAL files in '{}'.", wal_dir.string());
    if (files->empty()) return {};
    // Main's chain rules (RecoverData) with no snapshot. Run continues the numbering across runs, so a missing file
    // anywhere shows as a gap; a skipped newest file leaves none, as its number is reused.
    if (files->front().seq_num != 0) {
      throw utils::BasicException("There are missing prefix WAL files: '{}' has sequence number {}, not 0.",
                                  files->front().path.string(),
                                  files->front().seq_num);
    }
    std::optional<uint64_t> previous_seq_num;
    for (const auto &file : *files) {
      dur::CheckWalSeqNumFollows(previous_seq_num, file.seq_num);
      previous_seq_num = file.seq_num;
    }
    BranchWalReplayer{*core}.Run(*files);
    return {};
  } catch (const std::exception &e) {
    return std::unexpected(std::string{e.what()});
  }
}

}  // namespace memgraph::versioning
