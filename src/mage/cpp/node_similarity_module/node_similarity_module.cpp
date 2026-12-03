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

#include <algorithm>
#include <cstdint>
#include <mg_exceptions.hpp>
#include <mgp.hpp>
#include <unordered_map>
#include <unordered_set>

#include <mg_utils.hpp>

#include "algorithms/all_pairs_similarity.hpp"
#include "algorithms/node_similarity.hpp"

// Methods
constexpr char const *jaccardAll = "jaccard";
constexpr char const *jaccardPairwise = "jaccard_pairwise";
constexpr char const *overlapAll = "overlap";
constexpr char const *overlapPairwise = "overlap_pairwise";
constexpr char const *cosineAll = "cosine";
constexpr char const *cosinePairwise = "cosine_pairwise";
// Parameter object names
constexpr char const *src_nodes = "src_nodes";
constexpr char const *dst_nodes = "dst_nodes";
constexpr char const *prop_vector = "property";
constexpr char const *similarity_cutoff = "similarity_cutoff";
constexpr char const *top_k_name = "top_k";

namespace {

// Return object names
constexpr char const *node1_name = "node1";
constexpr char const *node2_name = "node2";
constexpr char const *similarity_name = "similarity";

void insert_results(const std::vector<std::tuple<mgp::Node, mgp::Node, double>> &results,
                    const mgp::RecordFactory &record_factory) {
  for (const auto &[node1, node2, similarity] : results) {
    auto new_record = record_factory.NewRecord();
    new_record.Insert(node1_name, node1);
    new_record.Insert(node2_name, node2);
    new_record.Insert(similarity_name, similarity);
  }
}

/*
Calculates Jaccard similarity between given pairs of nodes.
*/
void JaccardPairwise(mgp_list *args, mgp_graph * /*memgraph_graph*/, mgp_result *result, mgp_memory *memory) {
  const mgp::MemoryDispatcherGuard guard{memory};
  const auto record_factory = mgp::RecordFactory(result);
  const auto &arguments = mgp::List(args);
  try {
    insert_results(node_similarity_algs::CalculateSimilarityPairwise(
                       arguments[0].ValueList(), arguments[1].ValueList(), node_similarity_util::Similarity::jaccard),
                   record_factory);
  } catch (const mgp::ValueException &e) {
    record_factory.SetErrorMessage(e.what());
  }
}

/*
Calculates overlap similarity between given pairs of nodes.
*/
void OverlapPairwise(mgp_list *args, mgp_graph * /*memgraph_graph*/, mgp_result *result, mgp_memory *memory) {
  const mgp::MemoryDispatcherGuard guard{memory};
  const auto &arguments = mgp::List(args);
  const auto record_factory = mgp::RecordFactory(result);
  try {
    insert_results(node_similarity_algs::CalculateSimilarityPairwise(
                       arguments[0].ValueList(), arguments[1].ValueList(), node_similarity_util::Similarity::overlap),
                   record_factory);
  } catch (const mgp::ValueException &e) {
    record_factory.SetErrorMessage(e.what());
  }
}

/*
Calculates Jaccard similarity between all pairs of nodes.
Jacc. similarity of two nodes can be calculated as len(intersection(neighbours(node1), neighbours(node2))) /
len(union(neighbours(node1), neighbours(node2)))
*/
/// Emits the pairs a view-based kernel produced, naming the nodes the kernel
/// knew only by the view's own ids.
void InsertViewResults(const std::vector<node_similarity_alg::SimilarPair> &pairs, const mg_graph::GraphView<> &view,
                       mgp_graph *memgraph_graph, const mgp::RecordFactory &record_factory) {
  auto graph = mgp::Graph(memgraph_graph);
  for (const auto &pair : pairs) {
    auto record = record_factory.NewRecord();
    record.Insert(node1_name, graph.GetNodeById(mgp::Id::FromUint(view.GetMemgraphNodeId(pair.first))));
    record.Insert(node2_name, graph.GetNodeById(mgp::Id::FromUint(view.GetMemgraphNodeId(pair.second))));
    record.Insert(similarity_name, pair.similarity);
  }
}

/// A cutoff of zero keeps every pair, including those sharing no neighbour,
/// and a top_k of zero keeps all of them, so a call with no arguments returns
/// what it always has.
std::pair<double, std::uint64_t> ReadLimits(const mgp::List &arguments) {
  const double cutoff = arguments.Size() > 0 ? arguments[0].ValueDouble() : 0.0;
  const auto top_k = arguments.Size() > 1 ? static_cast<std::uint64_t>(arguments[1].ValueInt()) : 0;
  return {cutoff, top_k};
}

void AllPairs(mgp_list *args, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory,
              node_similarity_alg::Similarity mode) {
  const mgp::MemoryDispatcherGuard guard{memory};
  const auto record_factory = mgp::RecordFactory(result);
  try {
    const auto [cutoff, top_k] = ReadLimits(mgp::List(args));
    const auto view = mg_utility::GetGraphView(memgraph_graph, result, memory, mg_graph::GraphType::kDirectedGraph);
    InsertViewResults(
        node_similarity_alg::AllPairsSimilarity(*view, mode, cutoff, top_k), *view, memgraph_graph, record_factory);
  } catch (const mgp::ValueException &e) {
    record_factory.SetErrorMessage(e.what());
  } catch (const std::exception &e) {
    record_factory.SetErrorMessage(e.what());
  }
}

void Jaccard(mgp_list *args, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  AllPairs(args, memgraph_graph, result, memory, node_similarity_alg::Similarity::kJaccard);
}

/*
Calculates overlap similarity between all pairs of nodes.
Overlap similarity of two nodes can be calculated as len(intersection(neighbours(node1), neighbours(node2))) /
min(len(neighbours(node1), len(node2)))
*/
void Overlap(mgp_list *args, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  AllPairs(args, memgraph_graph, result, memory, node_similarity_alg::Similarity::kOverlap);
}

/*
Calculates cosine similarity between all pairs of nodes.
*/
void Cosine(mgp_list *args, mgp_graph *memgraph_graph, mgp_result *result, mgp_memory *memory) {
  const mgp::MemoryDispatcherGuard guard{memory};
  const auto record_factory = mgp::RecordFactory(result);
  const auto &arguments = mgp::List(args);
  try {
    const std::string prop_str(arguments[0].ValueString());
    insert_results(node_similarity_algs::CalculateSimilarityCartesian(
                       mgp::Graph(memgraph_graph), node_similarity_util::Similarity::cosine, prop_str),
                   record_factory);
  } catch (const mgp::ValueException &e) {
    record_factory.SetErrorMessage(e.what());
  }
}

/*
Calculates overlap similarity between given pairs of nodes.
*/
void CosinePairwise(mgp_list *args, mgp_graph * /*memgraph_graph*/, mgp_result *result, mgp_memory *memory) {
  const mgp::MemoryDispatcherGuard guard{memory};
  const auto record_factory = mgp::RecordFactory(result);
  const auto &arguments = mgp::List(args);
  try {
    const std::string prop_str(arguments[0].ValueString());
    insert_results(
        node_similarity_algs::CalculateSimilarityPairwise(
            arguments[1].ValueList(), arguments[2].ValueList(), node_similarity_util::Similarity::cosine, prop_str),
        record_factory);
  } catch (const mgp::ValueException &e) {
    record_factory.SetErrorMessage(e.what());
  }
}

}  // namespace

extern "C" int mgp_init_module(struct mgp_module *module, struct mgp_memory *memory) {
  try {
    const mgp::MemoryDispatcherGuard guard{memory};
    // method objects
    const std::vector<mgp::Return> returns = {mgp::Return(node1_name, mgp::Type::Node),
                                              mgp::Return(node2_name, mgp::Type::Node),
                                              mgp::Return(similarity_name, mgp::Type::Double)};
    // Normal params
    const std::vector<mgp::Parameter> params{mgp::Parameter(src_nodes, {mgp::Type::List, mgp::Type::Node}),
                                             mgp::Parameter(dst_nodes, {mgp::Type::List, mgp::Type::Node})};
    // Cosine params
    const std::vector<mgp::Parameter> cosine_params_pairwise{
        mgp::Parameter(prop_vector, mgp::Type::String),
        mgp::Parameter(src_nodes, {mgp::Type::List, mgp::Type::Node}),
        mgp::Parameter(dst_nodes, {mgp::Type::List, mgp::Type::Node})};
    // Narrowing the output is optional, and off by default.
    const std::vector<mgp::Parameter> limits{
        mgp::Parameter(similarity_cutoff, mgp::Type::Double, mgp::Value(0.0)),
        mgp::Parameter(top_k_name, mgp::Type::Int, mgp::Value(static_cast<int64_t>(0)))};
    // Add Jaccard algorithm
    mgp::AddProcedure(Jaccard, jaccardAll, mgp::ProcedureType::Read, limits, returns, module, memory);
    mgp::AddProcedure(JaccardPairwise, jaccardPairwise, mgp::ProcedureType::Read, params, returns, module, memory);
    // Add Overlap algorithm
    mgp::AddProcedure(Overlap, overlapAll, mgp::ProcedureType::Read, limits, returns, module, memory);
    mgp::AddProcedure(OverlapPairwise, overlapPairwise, mgp::ProcedureType::Read, params, returns, module, memory);
    // // Add Cosine algorithm
    mgp::AddProcedure(Cosine,
                      cosineAll,
                      mgp::ProcedureType::Read,
                      {mgp::Parameter(prop_vector, mgp::Type::String)},
                      returns,
                      module,
                      memory);
    mgp::AddProcedure(
        CosinePairwise, cosinePairwise, mgp::ProcedureType::Read, cosine_params_pairwise, returns, module, memory);
  } catch (const std::exception &e) {
    return 1;
  }
  return 0;
}

extern "C" int mgp_shutdown_module() { return 0; }
