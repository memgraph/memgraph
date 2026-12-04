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

/// Procedures that each do one part of what a MAGE algorithm does and nothing
/// else, so the cost of a real procedure can be attributed rather than guessed.
///
/// A classic MAGE procedure does four things: it is called, it reads the graph
/// through the query module API, it runs a kernel, and it emits one row per
/// node. Only the kernel is the algorithm. These procedures isolate the other
/// three, and the two emission styles the MAGE tree actually uses: the C API
/// with a per-row lookup of the node by id, and the C++ RecordFactory with node
/// handles carried from iteration.

#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <utility>
#include <vector>

#include <mg_procedure.h>
#include <mg_graph.hpp>
#include <mg_utils.hpp>
#include <mgp.hpp>

namespace {

constexpr char const *kFieldValue = "value";
constexpr char const *kFieldNodes = "nodes";
constexpr char const *kFieldEdges = "edges";
constexpr char const *kFieldNode = "node";

void Noop(mgp_list * /*args*/, mgp_graph * /*graph*/, mgp_result *result, mgp_memory *memory) {
  auto *record = mgp::result_new_record(result);
  mg_utility::InsertIntValueResult(record, kFieldValue, 0, memory);
}

/// Reads every node through the C++ iteration API. No view is built and no row
/// is produced, so this is the floor for touching the whole graph.
void ScanVertices(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  const mgp::MemoryDispatcherGuard guard{memory};
  std::int64_t count = 0;
  for (const auto &node : mgp::Graph(memgraph_graph).Nodes()) {
    count += static_cast<std::int64_t>(node.Id().AsInt() != -1);
  }
  auto *record = mgp::result_new_record(result);
  mg_utility::InsertIntValueResult(record, kFieldValue, static_cast<int>(count), memory);
}

/// Adds reading every node's out relationships to the node scan.
void ScanEdges(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  const mgp::MemoryDispatcherGuard guard{memory};
  std::int64_t count = 0;
  for (const auto &node : mgp::Graph(memgraph_graph).Nodes()) {
    for (const auto &relationship : node.OutRelationships()) {
      count += static_cast<std::int64_t>(relationship.Id().AsInt() != -1);
    }
  }
  auto *record = mgp::result_new_record(result);
  mg_utility::InsertIntValueResult(record, kFieldValue, static_cast<int>(count), memory);
}

/// Builds the adjacency copy that every mg_utils based algorithm starts with.
void BuildView(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  auto graph = mg_utility::GetGraphView(memgraph_graph, result, memory, mg_graph::GraphType::kDirectedGraph);
  auto *record = mgp::result_new_record(result);
  mg_utility::InsertIntValueResult(record, kFieldNodes, static_cast<int>(graph->Nodes().size()), memory);
  mg_utility::InsertIntValueResult(record, kFieldEdges, static_cast<int>(graph->Edges().size()), memory);
}

/// The same information as the directed `mg_graph` view, in compressed sparse
/// row form: an id map, an edge array, and out and in offset arrays, all
/// reserved up front from the engine's approximate counts. Carries both
/// directions, so it is comparable with what `GetGraphView` produces, and
/// prices the representation against the one in use.
void BuildViewCsr(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  const auto approximate_nodes = static_cast<std::size_t>(mgp::graph_approximate_vertex_count(memgraph_graph));
  const auto approximate_edges = static_cast<std::size_t>(mgp::graph_approximate_edge_count(memgraph_graph));

  std::unordered_map<std::uint64_t, std::uint32_t> inner_id;
  inner_id.reserve(approximate_nodes);
  std::vector<std::uint64_t> memgraph_id;
  memgraph_id.reserve(approximate_nodes);
  std::vector<std::pair<std::uint32_t, std::uint32_t>> edges;
  edges.reserve(approximate_edges);

  const auto intern = [&](std::uint64_t id) {
    auto [it, inserted] = inner_id.try_emplace(id, static_cast<std::uint32_t>(memgraph_id.size()));
    if (inserted) memgraph_id.push_back(id);
    return it->second;
  };

  auto *vertices_it = mgp::graph_iter_vertices(memgraph_graph, memory);
  const mg_utility::OnScopeExit drop_vertices([&vertices_it] { mgp::vertices_iterator_destroy(vertices_it); });
  for (auto *source = mgp::vertices_iterator_get(vertices_it); source;
       source = mgp::vertices_iterator_next(vertices_it)) {
    const auto from = intern(mgp::vertex_get_id(source).as_int);
    auto *edges_it = mgp::vertex_iter_out_edges(source, memory);
    const mg_utility::OnScopeExit drop_edges([&edges_it] { mgp::edges_iterator_destroy(edges_it); });
    for (auto *edge = mgp::edges_iterator_get(edges_it); edge; edge = mgp::edges_iterator_next(edges_it)) {
      const auto to = intern(mgp::vertex_get_id(mgp::edge_get_to(edge)).as_int);
      edges.emplace_back(from, to);
    }
  }

  const auto node_count = memgraph_id.size();
  std::vector<std::uint32_t> out_offsets(node_count + 1, 0);
  std::vector<std::uint32_t> in_offsets(node_count + 1, 0);
  for (const auto &[from, to] : edges) {
    ++out_offsets[from + 1];
    ++in_offsets[to + 1];
  }
  for (std::size_t i = 0; i < node_count; ++i) {
    out_offsets[i + 1] += out_offsets[i];
    in_offsets[i + 1] += in_offsets[i];
  }
  std::vector<std::uint32_t> out_targets(edges.size());
  std::vector<std::uint32_t> in_targets(edges.size());
  auto out_cursor = out_offsets;
  auto in_cursor = in_offsets;
  for (const auto &[from, to] : edges) {
    out_targets[out_cursor[from]++] = to;
    in_targets[in_cursor[to]++] = from;
  }

  auto *record = mgp::result_new_record(result);
  mg_utility::InsertIntValueResult(record, kFieldNodes, static_cast<int>(node_count), memory);
  mg_utility::InsertIntValueResult(record, kFieldEdges, static_cast<int>(out_targets.size()), memory);
}

/// The view plus a kernel cheap enough to be free: summing each node's degree.
/// Against `build_view` this says what the kernel of a linear algorithm costs.
void ViewDegrees(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  auto graph = mg_utility::GetGraphView(memgraph_graph, result, memory, mg_graph::GraphType::kDirectedGraph);
  std::int64_t total = 0;
  for (const auto &node : graph->Nodes()) {
    total += static_cast<std::int64_t>(graph->Neighbours(node.id).size());
  }
  auto *record = mgp::result_new_record(result);
  mg_utility::InsertIntValueResult(record, kFieldValue, static_cast<int>(total), memory);
}

/// Walks every node's neighbour list through the concrete type, where the
/// accessor inlines.
std::int64_t WalkConcrete(const mg_graph::Graph<> &graph) {
  std::int64_t total = 0;
  for (const auto &node : graph.Nodes()) {
    for (const auto &neighbour : graph.Neighbours(node.id)) {
      total += static_cast<std::int64_t>(neighbour.node_id);
    }
  }
  return total;
}

/// The same walk through the abstract view, which is how the module algorithms
/// receive the graph. Every accessor becomes an indirect call that cannot
/// inline. Kept in a separate translation-unit-visible function so the compiler
/// cannot see through the reference.
std::int64_t WalkAbstract(const mg_graph::GraphView<> &graph) {
  std::int64_t total = 0;
  for (const auto &node : graph.Nodes()) {
    for (const auto &neighbour : graph.Neighbours(node.id)) {
      total += static_cast<std::int64_t>(neighbour.node_id);
    }
  }
  return total;
}

/// Pair with `walk_abstract` to price the virtual dispatch the algorithms pay
/// on a per-node and per-edge path.
void WalkViaConcrete(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  auto graph = mg_utility::GetGraphView(memgraph_graph, result, memory, mg_graph::GraphType::kDirectedGraph);
  const auto total = WalkConcrete(*graph);
  auto *record = mgp::result_new_record(result);
  mg_utility::InsertIntValueResult(record, kFieldValue, static_cast<int>(total), memory);
}

void WalkViaAbstract(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  auto graph = mg_utility::GetGraphView(memgraph_graph, result, memory, mg_graph::GraphType::kDirectedGraph);
  const auto total = WalkAbstract(*graph);
  auto *record = mgp::result_new_record(result);
  mg_utility::InsertIntValueResult(record, kFieldValue, static_cast<int>(total), memory);
}

/// One row per node carrying only an integer. The floor for result emission.
void EmitInts(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  const mgp::MemoryDispatcherGuard guard{memory};
  for (const auto &node : mgp::Graph(memgraph_graph).Nodes()) {
    auto *record = mgp::result_new_record(result);
    mg_utility::InsertIntValueResult(record, kFieldValue, static_cast<int>(node.Id().AsInt()), memory);
  }
}

/// One row per node carrying the node, emitted the way the newer C++ modules
/// do it: the handle comes from iteration and goes straight into the record.
void EmitNodes(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  const mgp::MemoryDispatcherGuard guard{memory};
  const auto record_factory = mgp::RecordFactory(result);
  for (const auto &node : mgp::Graph(memgraph_graph).Nodes()) {
    auto record = record_factory.NewRecord();
    record.Insert(kFieldNode, node);
  }
}

/// One row per node carrying the node, emitted the way the mg_utils based
/// modules do it: the kernel kept an id, so the node is looked up again per row.
void EmitNodesById(mgp_list * /*args*/, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  auto graph = mg_utility::GetGraphView(memgraph_graph, result, memory, mg_graph::GraphType::kDirectedGraph);
  for (const auto &node : graph->Nodes()) {
    auto *vertex =
        mg_utility::GetNodeForInsertion(static_cast<int>(graph->GetMemgraphNodeId(node.id)), memgraph_graph, memory);
    if (!vertex) continue;
    auto *record = mgp::result_new_record(result);
    mg_utility::InsertNodeValueResult(record, kFieldNode, vertex, memory);
    mg_utility::InsertDoubleValueResult(record, kFieldValue, 1.0, memory);
  }
}

}  // namespace

extern "C" int mgp_init_module(struct mgp_module *module, struct mgp_memory *memory) {
  try {
    const std::vector<mgp::Return> int_return{mgp::Return(kFieldValue, mgp::Type::Int)};
    mgp::AddProcedure(Noop, "noop", mgp::ProcedureType::Read, {}, int_return, module, memory);
    mgp::AddProcedure(ScanVertices, "scan_vertices", mgp::ProcedureType::Read, {}, int_return, module, memory);
    mgp::AddProcedure(ScanEdges, "scan_edges", mgp::ProcedureType::Read, {}, int_return, module, memory);
    mgp::AddProcedure(ViewDegrees, "view_degrees", mgp::ProcedureType::Read, {}, int_return, module, memory);
    mgp::AddProcedure(EmitInts, "emit_ints", mgp::ProcedureType::Read, {}, int_return, module, memory);
    mgp::AddProcedure(WalkViaConcrete, "walk_concrete", mgp::ProcedureType::Read, {}, int_return, module, memory);
    mgp::AddProcedure(WalkViaAbstract, "walk_abstract", mgp::ProcedureType::Read, {}, int_return, module, memory);

    mgp::AddProcedure(BuildView,
                      "build_view",
                      mgp::ProcedureType::Read,
                      {},
                      {mgp::Return(kFieldNodes, mgp::Type::Int), mgp::Return(kFieldEdges, mgp::Type::Int)},
                      module,
                      memory);
    mgp::AddProcedure(BuildViewCsr,
                      "build_view_csr",
                      mgp::ProcedureType::Read,
                      {},
                      {mgp::Return(kFieldNodes, mgp::Type::Int), mgp::Return(kFieldEdges, mgp::Type::Int)},
                      module,
                      memory);
    mgp::AddProcedure(EmitNodes,
                      "emit_nodes",
                      mgp::ProcedureType::Read,
                      {},
                      {mgp::Return(kFieldNode, mgp::Type::Node)},
                      module,
                      memory);
    mgp::AddProcedure(EmitNodesById,
                      "emit_nodes_by_id",
                      mgp::ProcedureType::Read,
                      {},
                      {mgp::Return(kFieldNode, mgp::Type::Node), mgp::Return(kFieldValue, mgp::Type::Double)},
                      module,
                      memory);
  } catch (const std::exception &) {
    return 1;
  }
  return 0;
}

extern "C" int mgp_shutdown_module() { return 0; }
