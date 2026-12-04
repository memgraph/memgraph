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
/// walk is here once, holding the depth in a vector, so no algorithm's own
/// recursion decides how large a graph it survives.

#pragma once

#include <cstdint>
#include <limits>
#include <vector>

#include "mg_graph.hpp"

namespace mg_traverse {

/// The moments of the walk a visitor may name, each optional. A visitor writes
/// the ones it cares about and leaves out the rest, which are then not called
/// at all. There is nothing to derive from.
///
/// OnEnter(node, parent)
///   `parent` is the node the walk arrived from, and is `node` itself at the
///   root of each component.
///
/// OnSkip(node, parent, neighbour)
///   A neighbour the walk has already entered, including the parent it arrived
///   from, and including a second edge to a neighbour already reached. The walk
///   does not decide what that means: an algorithm that must ignore the edge it
///   came in on compares `neighbour.node_id` with `parent` itself.
///
/// OnDescend(node, neighbour)
///   About to enter `neighbour`, which has not been seen.
///
/// OnReturn(node, neighbour)
///   That neighbour's subtree is finished and the walk is back at `node`.
///
/// OnFinishComponent(root)
///   Everything reachable from `root` has been entered. An algorithm that
///   accumulates per component closes it off here.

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
    if constexpr (requires { visitor.OnEnter(start.id, start.id); }) visitor.OnEnter(start.id, start.id);
    frames.push_back({.node_id = start.id, .parent_id = start.id});

    while (!frames.empty()) {
      auto &frame = frames.back();
      const auto current = frame.node_id;
      const auto adjacency = graph.Neighbours(current);

      if (frame.waiting) {
        frame.waiting = false;
        if constexpr (requires { visitor.OnReturn(current, adjacency[frame.pending_neighbour]); }) {
          visitor.OnReturn(current, adjacency[frame.pending_neighbour]);
        }
      }

      bool descended = false;
      while (frames.back().next_neighbour < adjacency.size()) {
        const auto index = frames.back().next_neighbour++;
        const auto &neighbour = adjacency[index];

        if (entered[neighbour.node_id]) {
          if constexpr (requires { visitor.OnSkip(current, frames.back().parent_id, neighbour); }) {
            visitor.OnSkip(current, frames.back().parent_id, neighbour);
          }
          continue;
        }

        frames.back().pending_neighbour = index;
        frames.back().waiting = true;
        if constexpr (requires { visitor.OnDescend(current, neighbour); }) visitor.OnDescend(current, neighbour);

        entered[neighbour.node_id] = true;
        if constexpr (requires { visitor.OnEnter(neighbour.node_id, current); }) {
          visitor.OnEnter(neighbour.node_id, current);
        }
        frames.push_back({.node_id = neighbour.node_id, .parent_id = current});
        descended = true;
        break;
      }

      if (!descended) frames.pop_back();
    }
    if constexpr (requires { visitor.OnFinishComponent(start.id); }) visitor.OnFinishComponent(start.id);
  }
}

}  // namespace mg_traverse
