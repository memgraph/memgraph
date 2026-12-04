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

/// @file mg_traverse.hpp
/// The walk the graph algorithms share.
///
/// A depth-first search is the same walk whichever algorithm is doing it: enter
/// a node, try each neighbour, descend into the ones not yet seen, and come
/// back up. What differs is what an algorithm does at those four moments. The
/// walk is here once, so that the depth lives in a vector rather than in call
/// frames, and so that the size of graph an algorithm survives does not depend
/// on which algorithm it is.

#pragma once

#include <cstdint>
#include <limits>
#include <vector>

#include "mg_graph.hpp"

namespace mg_traverse {

/// The four moments of the walk, each doing nothing. A visitor may derive from
/// this and override what it needs, or provide all four itself.
struct DepthFirstVisitor {
  /// `parent` is the node the walk arrived from, and is `node` itself at the
  /// root of each component.
  void OnEnter(std::uint64_t /*node*/, std::uint64_t /*parent*/) {}

  /// A neighbour the walk has already entered, including the parent it arrived
  /// from, and including a second edge to a neighbour already reached. The walk
  /// does not decide what that means: an algorithm that must ignore the edge it
  /// came in on compares `neighbour.node_id` with `parent` itself.
  void OnSkip(std::uint64_t /*node*/, std::uint64_t /*parent*/, const mg_graph::Neighbour<> & /*neighbour*/) {}

  /// About to enter `neighbour`, which has not been seen.
  void OnDescend(std::uint64_t /*node*/, const mg_graph::Neighbour<> & /*neighbour*/) {}

  /// That neighbour's subtree is finished and the walk is back at `node`.
  void OnReturn(std::uint64_t /*node*/, const mg_graph::Neighbour<> & /*neighbour*/) {}

  /// Everything reachable from `root` has been entered. An algorithm that
  /// accumulates per component closes it off here.
  void OnFinishComponent(std::uint64_t /*root*/) {}
};

namespace detail {

/// One node's place in the walk: which of its neighbours have been tried, and
/// the one it is waiting on.
struct Frame {
  std::uint64_t node_id;
  std::uint64_t parent_id;
  std::size_t next_neighbour = 0;
  std::size_t pending_neighbour = 0;
  bool waiting = false;
};

}  // namespace detail

/// Walks every node of the graph once, depth first, starting a new walk at each
/// node no earlier walk reached.
///
/// The visitor is taken by reference and is where the algorithm's state lives.
/// Nothing is dispatched at run time: the calls inline, which matters because
/// there is one per node and one per edge.
template <typename TVisitor>
void DepthFirst(const mg_graph::GraphView<> &graph, TVisitor &visitor) {
  const auto node_count = graph.Nodes().size();
  std::vector<bool> entered(node_count, false);
  std::vector<detail::Frame> frames;

  for (const auto &start : graph.Nodes()) {
    if (entered[start.id]) continue;

    entered[start.id] = true;
    visitor.OnEnter(start.id, start.id);
    frames.push_back({.node_id = start.id, .parent_id = start.id});

    while (!frames.empty()) {
      auto &frame = frames.back();
      const auto current = frame.node_id;
      const auto adjacency = graph.Neighbours(current);

      if (frame.waiting) {
        frame.waiting = false;
        visitor.OnReturn(current, adjacency[frame.pending_neighbour]);
      }

      bool descended = false;
      while (frames.back().next_neighbour < adjacency.size()) {
        const auto index = frames.back().next_neighbour++;
        const auto &neighbour = adjacency[index];

        if (entered[neighbour.node_id]) {
          visitor.OnSkip(current, frames.back().parent_id, neighbour);
          continue;
        }

        frames.back().pending_neighbour = index;
        frames.back().waiting = true;
        visitor.OnDescend(current, neighbour);

        entered[neighbour.node_id] = true;
        visitor.OnEnter(neighbour.node_id, current);
        frames.push_back({.node_id = neighbour.node_id, .parent_id = current});
        descended = true;
        break;
      }

      if (!descended) frames.pop_back();
    }
    visitor.OnFinishComponent(start.id);
  }
}

}  // namespace mg_traverse
