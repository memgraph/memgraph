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

#include <algorithm>
#include <cstddef>

#if defined(__linux__) || defined(__FreeBSD__)
#include <pthread.h>
#endif

namespace memgraph::utils {

/// A stack larger than this is not believed. An unlimited RLIMIT_STACK is reported as a size in the
/// tens of terabytes, which would leave any reserve satisfied for ever.
constexpr std::size_t kPlausibleMaxStack = 1UL << 30U;

/// How far a descent may go when the stack it runs on cannot be measured, counted from where that
/// descent started rather than from the stack's base. Conservative: a descent already some way down
/// when it first asks gets less than this, which costs a refusal rather than a crash.
constexpr std::size_t kAssumedUsableStack = 8UL << 20U;

/// How much of this thread's stack is left below the caller.
///
/// A recursive walk over something a client sends has to be bounded by the stack it actually has,
/// which varies with the thread, the build and whether a sanitizer is instrumenting the frames. A
/// bound on the input needs a cost per element, and that cost is a property of the element rather
/// than a constant.
///
/// Always answers, and never with more than it can account for: where the thread's own bounds are
/// unreadable or implausible, what is left is counted from the first frame that asked.
inline auto StackHeadroom() -> std::size_t {
  // Not the address of a local: a sanitizer may place an address-taken local in its own shadow
  // stack, off the real one, and the difference then says nothing about the stack.
  auto const *here = static_cast<char const *>(__builtin_frame_address(0));

  // Where this thread first asked, which bounds the descent even when nothing else does.
  static thread_local char const *base = here;
  auto const used_since_base = here < base ? static_cast<std::size_t>(base - here) : 0UL;
  auto const from_base = used_since_base < kAssumedUsableStack ? kAssumedUsableStack - used_since_base : 0UL;

#if defined(__linux__) || defined(__FreeBSD__)
  struct Bounds {
    char const *lowest{nullptr};
    std::size_t size{0};
    bool known{false};
  };

  static thread_local Bounds const bounds = [] {
    pthread_attr_t attr;
    // FreeBSD reads into the attr and so requires it initialised; glibc initialises it itself.
    pthread_attr_init(&attr);
#if defined(__linux__)
    auto const read = pthread_getattr_np(pthread_self(), &attr) == 0;
#else
    auto const read = pthread_attr_get_np(pthread_self(), &attr) == 0;
#endif
    void *addr = nullptr;
    std::size_t size = 0;
    auto const got = read && pthread_attr_getstack(&attr, &addr, &size) == 0;
    pthread_attr_destroy(&attr);
    if (!got || addr == nullptr || size == 0 || size > kPlausibleMaxStack) return Bounds{};
    return Bounds{.lowest = static_cast<char const *>(addr), .size = size, .known = true};
  }();

  // The stack grows down on every platform this runs on, so a frame sits above the lowest address
  // the thread may use. A frame outside the reported range means the two are not describing the
  // same stack, and the range is no use whatever it says.
  if (bounds.known && here > bounds.lowest && here <= bounds.lowest + bounds.size) {
    return std::min(static_cast<std::size_t>(here - bounds.lowest), from_base);
  }
#endif

  return from_base;
}

/// Whether fewer than `reserve` bytes of stack are left.
inline bool StackHeadroomBelow(std::size_t reserve) { return StackHeadroom() < reserve; }

/// What to keep in hand when stopping a recursive descent over something a client sent. It has to
/// cover the work still owed below the point the check refuses at, which for a descent that checks
/// once per level is one level of that descent, and leave room to report the refusal.
constexpr std::size_t kRecursionStackReserve = 256UL * 1024UL;

}  // namespace memgraph::utils
