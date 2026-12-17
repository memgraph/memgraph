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
#include <cstdint>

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
  // Addresses of separate frames are not in one object, so subtracting or ordering them as pointers
  // is undefined. They are held and compared as integers throughout for that reason.
  //
  // Not the address of a local: a sanitizer may place an address-taken local in its own shadow
  // stack, off the real one, and the difference then says nothing about the stack.
  auto const here = reinterpret_cast<std::uintptr_t>(__builtin_frame_address(0));

  // Where this thread first asked, which bounds the descent even when nothing else does.
  static thread_local std::uintptr_t const base = here;
  auto const used_since_base = here < base ? static_cast<std::size_t>(base - here) : 0UL;
  auto const from_base = used_since_base < kAssumedUsableStack ? kAssumedUsableStack - used_since_base : 0UL;

#if defined(__linux__) || defined(__FreeBSD__)
  struct Bounds {
    std::uintptr_t lowest{0};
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
    return Bounds{.lowest = reinterpret_cast<std::uintptr_t>(addr), .size = size, .known = true};
  }();

  // The stack grows down on every platform this runs on, so a frame sits above the lowest address
  // the thread may use. A frame outside the reported range means the two are not describing the
  // same stack, and the range is no use whatever it says.
  //
  // What the thread reports about itself is the answer where it is available, rather than the
  // smaller of that and the guess below. Taking the smaller held every thread to the guess, so a
  // thread given a large stack could not use it and a query's fate stopped depending on the stack
  // it actually ran on.
  if (bounds.known && here > bounds.lowest && here - bounds.lowest <= bounds.size) {
    return static_cast<std::size_t>(here - bounds.lowest);
  }
#endif

  return from_base;
}

/// Whether fewer than `reserve` bytes of stack are left.
inline bool StackHeadroomBelow(std::size_t reserve) { return StackHeadroom() < reserve; }

/// How much stack this thread has in total, or what is assumed where that cannot be read.
inline auto StackSize() -> std::size_t {
#if defined(__linux__) || defined(__FreeBSD__)
  static thread_local std::size_t const size = [] {
    pthread_attr_t attr;
    pthread_attr_init(&attr);
#if defined(__linux__)
    auto const read = pthread_getattr_np(pthread_self(), &attr) == 0;
#else
    auto const read = pthread_attr_get_np(pthread_self(), &attr) == 0;
#endif
    void *addr = nullptr;
    std::size_t bytes = 0;
    auto const got = read && pthread_attr_getstack(&attr, &addr, &bytes) == 0;
    pthread_attr_destroy(&attr);
    if (!got || bytes == 0 || bytes > kPlausibleMaxStack) return kAssumedUsableStack;
    return bytes;
  }();
  return size;
#else
  return kAssumedUsableStack;
#endif
}

/// What to keep in hand when stopping a recursive descent over something a client sent. It has to
/// cover the work still owed below the point the check refuses at, which for a descent that checks
/// once per level is one level of that descent, and leave room to report the refusal.
constexpr std::size_t kRecursionStackReserve = 256UL * 1024UL;

/// The share of a thread's stack a parse keeps in hand.
///
/// Predicting at some depth costs a frame per rule context already on the stack, and reaching that
/// depth cost a frame per level too, so what prediction needs is a share of what the parse spent
/// rather than an amount. Measured, a prediction frame is about half a parse frame, which makes
/// half the stack the smallest share that covers it; a smaller share leaves a depth that parses and
/// then overflows while predicting.
constexpr std::size_t kParsingReserveShare = 2;

/// What a parse has to keep in hand, which is a share of the stack rather than a fixed amount.
///
/// Choosing which alternative a rule takes can walk every rule context already on the stack, in one
/// recursion inside the parser runtime that no check of ours sits in. That walk costs a frame per
/// level the parse has reached, so what it needs grows with the depth already reached, and any
/// constant is too small at some depth. A share leaves the untouched part of the stack in
/// proportion to the part a parse was allowed to use.
inline auto ParsingStackReserve() -> std::size_t {
  return std::max(kRecursionStackReserve, StackSize() / kParsingReserveShare);
}

/// How much of the stack each of the two depths below may claim.
///
/// A query has two of them, and the stack has to hold both at once: a plan is pulled through to its
/// full depth, and the expression at the bottom of that pull is then walked to its full depth. If
/// each were allowed half, a query using both would need all of it and leave nothing for the frames
/// in between. A quarter each leaves half the stack for everything that is not one of these two.
constexpr std::size_t kDepthBudgetShare = 4;

/// What one level of a left-associative chain costs the walk that evaluates it. Measured by finding
/// the length at which evaluation runs out, and rounded up.
constexpr std::size_t kBytesPerChainLevel = 256;

/// How deep an expression tree this thread can walk.
///
/// `a OR b OR c` is a tree as deep as the chain is long, and it is built by a loop rather than by
/// recursing, so no check on the way in sees any depth at all. What bounds it is the walks that come
/// afterwards, and the hungriest of those evaluates it once per row. A depth is the only measure
/// available where the chain is built, since the stack spent there says nothing about the stack the
/// walk will have.
inline auto MaxExpressionDepth() -> std::size_t { return StackSize() / (kBytesPerChainLevel * kDepthBudgetShare); }

/// What one operator costs the pull that runs it. Larger than a chain level, because a cursor that
/// writes builds an evaluator in its own frame. Measured by finding the length at which a chain of
/// SET runs out, and rounded up.
constexpr std::size_t kBytesPerOperatorFrame = 512;

/// The longest chain of cursors a plan may have.
///
/// Running a plan pulls through it one frame per operator, and that pull happens per row, long after
/// the plan was built. Counting what the client wrote does not reach it: one clause becomes as many
/// operators as it likes, so a count of clauses reads twenty thousand writes as one. This counts the
/// cursors as they are built, which is the same chain the pull descends.
inline auto MaxCursorChainDepth() -> std::size_t { return StackSize() / (kBytesPerOperatorFrame * kDepthBudgetShare); }

}  // namespace memgraph::utils
