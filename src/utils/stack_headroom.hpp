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

#pragma once

#include <cstddef>
#include <optional>

#if defined(__linux__) || defined(__FreeBSD__)
#include <pthread.h>
#endif

namespace memgraph::utils {

/// How much of this thread's stack is left below the caller.
///
/// A recursive walk over something a client sends has to be bounded by the stack it actually has,
/// which varies with the thread, the build and whether a sanitizer is instrumenting the frames.
/// Counting the input instead needs a cost per element, and that cost differs by more than an order
/// of magnitude between the constructs a query can nest.
///
/// Returns nothing where the bounds cannot be read, so a caller that cannot find out imposes no
/// limit rather than guessing one.
inline auto StackHeadroom() -> std::optional<std::size_t> {
#if defined(__linux__) || defined(__FreeBSD__)
  // The bounds are a property of the thread, so they are read once and kept.
  struct Bounds {
    char const *lowest{nullptr};
    bool known{false};
  };

  static thread_local Bounds bounds = [] {
    pthread_attr_t attr;
#if defined(__linux__)
    if (pthread_getattr_np(pthread_self(), &attr) != 0) return Bounds{};
#else
    if (pthread_attr_get_np(pthread_self(), &attr) != 0) return Bounds{};
#endif
    void *addr = nullptr;
    std::size_t size = 0;
    auto const failed = pthread_attr_getstack(&attr, &addr, &size) != 0;
    pthread_attr_destroy(&attr);
    if (failed || addr == nullptr) return Bounds{};
    return Bounds{.lowest = static_cast<char const *>(addr), .known = true};
  }();

  if (!bounds.known) return std::nullopt;

  // The stack grows down on every platform this runs on, so a local sits above the lowest address
  // the thread may use and the difference is what is left.
  char probe = 0;
  auto const *here = &probe;
  if (here <= bounds.lowest) return 0;
  return static_cast<std::size_t>(here - bounds.lowest);
#else
  return std::nullopt;
#endif
}

/// Whether fewer than `reserve` bytes of stack are left. False where the bounds cannot be read.
inline bool StackHeadroomBelow(std::size_t reserve) {
  auto const headroom = StackHeadroom();
  return headroom.has_value() && *headroom < reserve;
}

/// What to keep in hand when stopping a recursive descent over something a client sent. It has to
/// cover the work still owed below the point the check refuses at, which for a descent that checks
/// once per level is one level of that descent, and leave room to report the refusal.
constexpr std::size_t kRecursionStackReserve = 256UL * 1024UL;

}  // namespace memgraph::utils
