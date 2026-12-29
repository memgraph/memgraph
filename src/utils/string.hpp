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

/** @file */
#pragma once

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iterator>
#include <locale>
#include <random>
#include <ranges>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "utils/exceptions.hpp"

namespace memgraph::utils {

/** Remove whitespace characters from the start of a string. */
inline std::string_view LTrim(const std::string_view s) {
  size_t start = 0;
  while (start < s.size() && isspace(s[start])) {
    ++start;
  }
  return std::string_view(s.data() + start, s.size() - start);
}

/** Remove characters found in `chars` from the start of a string. */
inline std::string_view LTrim(const std::string_view s, const std::string_view chars) {
  size_t start = 0;
  while (start < s.size() && chars.contains(s[start])) {
    ++start;
  }
  return std::string_view(s.data() + start, s.size() - start);
}

/** Remove whitespace characters from the end of a string. */
inline std::string_view RTrim(const std::string_view s) {
  size_t count = s.size();
  while (count > static_cast<size_t>(0) && isspace(s[count - 1])) {
    --count;
  }
  return std::string_view(s.data(), count);
}

/** Remove characters found in `chars` from the end of a string. */
inline std::string_view RTrim(const std::string_view s, const std::string_view chars) {
  size_t count = s.size();
  while (count > 0UZ && chars.contains(s[count - 1])) {
    --count;
  }
  return std::string_view(s.data(), count);
}

/** Remove whitespace characters from the start and from the end of a string. */
inline std::string_view Trim(const std::string_view s) {
  size_t start = 0;
  size_t count = s.size();
  while (start < s.size() && isspace(s[start])) {
    ++start;
  }
  while (count > start && isspace(s[count - 1])) {
    --count;
  }
  return std::string_view(s.data() + start, count - start);
}

/** Remove characters found in `chars` from the start and the end of `s`. */
inline std::string_view Trim(const std::string_view s, const std::string_view chars) {
  size_t start = 0;
  size_t count = s.size();
  while (start < s.size() && chars.contains(s[start])) {
    ++start;
  }
  while (count > start && chars.contains(s[count - 1])) {
    --count;
  }
  return std::string_view(s.data() + start, count - start);
}

/**
 * Lowercase all characters of a string and store the result in `out`.
 * Transformation is locale independent.
 * @return pointer to `out`.
 */
template <class TAllocator>
std::basic_string<char, std::char_traits<char>, TAllocator> *ToLowerCase(
    std::basic_string<char, std::char_traits<char>, TAllocator> *out, const std::string_view s) {
  out->resize(s.size());
  std::transform(s.begin(), s.end(), out->begin(), [](char c) { return tolower(c); });
  return out;
}

/**
 * Lowercase all characters of a string.
 * Transformation is locale independent.
 */
inline std::string ToLowerCase(const std::string_view s) {
  std::string res;
  ToLowerCase(&res, s);
  return res;
}

/**
 * Whether `c` continues a UTF-8 sequence rather than starting one.
 *
 * Exactly one byte per code point is not a continuation, so code points can be
 * counted and sought without decoding their values.
 */
constexpr bool IsUtf8Continuation(const char c) { return (static_cast<unsigned char>(c) & 0xC0U) == 0x80U; }

/**
 * Reverse the order of the UTF-8 code points of `s` and store the result in
 * `out`.
 *
 * A combining mark is a code point of its own and does not travel with the
 * character it follows. Bytes that do not introduce a well-formed sequence are
 * carried across as they are, so malformed input is reordered, not rejected.
 *
 * `out` must not share storage with `s`.
 *
 * @return pointer to `out`.
 */
template <class TAllocator>
std::basic_string<char, std::char_traits<char>, TAllocator> *ReverseUtf8(
    std::basic_string<char, std::char_traits<char>, TAllocator> *out, const std::string_view s) {
  // Reading forwards while placing from the back keeps this to one pass over
  // the input, with each output byte written exactly once.
  out->resize_and_overwrite(s.size(), [s](char *buffer, const size_t size) {
    auto *tail = buffer + size;
    for (const auto *sequence = s.begin(); sequence != s.end();) {
      const auto *const next = std::find_if_not(std::next(sequence), s.end(), IsUtf8Continuation);
      tail -= std::distance(sequence, next);
      std::copy(sequence, next, tail);
      sequence = next;
    }
    return size;
  });
  return out;
}

/**
 * Reverse the order of the UTF-8 code points of `s`.
 */
inline std::string ReverseUtf8(const std::string_view s) {
  std::string res;
  ReverseUtf8(&res, s);
  return res;
}

/**
 * Count the UTF-8 code points of `s`.
 *
 * A code point counts once however many bytes encode it. A combining mark is a
 * code point of its own, so a decomposed character counts as more than one.
 *
 * Bytes that do not introduce a well-formed sequence each count once, so a
 * malformed string still yields a length rather than an error.
 */
inline size_t CountUtf8CodePoints(const std::string_view s) {
  return static_cast<size_t>(std::ranges::count_if(s, [](char c) { return !IsUtf8Continuation(c); }));
}

/**
 * Byte offset at which the code point numbered `index` starts, or the size of
 * `s` when it holds fewer than `index + 1` of them.
 *
 * Reaching the n-th code point means reading what precedes it, which a
 * variable-width encoding leaves no way around.
 */
inline size_t Utf8OffsetOfCodePoint(const std::string_view s, const size_t index) {
  size_t seen = 0;
  for (size_t offset = 0; offset != s.size(); ++offset) {
    if (IsUtf8Continuation(s[offset])) continue;
    if (seen == index) return offset;
    ++seen;
  }
  return s.size();
}

/**
 * Byte offset at which the last `count` code points of `s` begin, or 0 when it
 * holds no more than that many.
 *
 * Walking back from the end costs only what it returns, where counting the
 * whole string and subtracting would cost its whole length.
 */
inline size_t Utf8OffsetOfLastCodePoints(const std::string_view s, const size_t count) {
  if (count == 0) return s.size();
  size_t seen = 0;
  size_t offset = s.size();
  while (offset != 0) {
    --offset;
    if (IsUtf8Continuation(s[offset])) continue;
    if (++seen == count) return offset;
  }
  return 0;
}

/**
 * Substring of `s` starting at code point `pos` and running for at most `count`
 * code points, so a multi-byte character is never cut in half.
 *
 * Out-of-range positions and lengths clamp rather than throw.
 */
inline std::string_view SubstrUtf8(const std::string_view s, const size_t pos,
                                   const size_t count = std::string_view::npos) {
  const auto begin = Utf8OffsetOfCodePoint(s, pos);
  if (count == std::string_view::npos) return s.substr(begin);
  const auto rest = s.substr(begin);
  return rest.substr(0, Utf8OffsetOfCodePoint(rest, count));
}

/**
 * Uppercase all characters of a string and store the result in `out`.
 * Transformation is locale independent.
 * @return pointer to `out`.
 */
template <class TAllocator>
std::basic_string<char, std::char_traits<char>, TAllocator> *ToUpperCase(
    std::basic_string<char, std::char_traits<char>, TAllocator> *out, const std::string_view s) {
  out->resize(s.size());
  std::transform(s.begin(), s.end(), out->begin(), [](char c) { return toupper(c); });
  return out;
}

/**
 * Uppercase all characters of a string and store the result in `out`.
 * Transformation is locale independent.
 */
inline std::string ToUpperCase(const std::string_view s) {
  std::string res;
  ToUpperCase(&res, s);
  return res;
}

/**
 * Join the `strings` collection separated by a given separator into `out`.
 * @return pointer to `out`.
 */
template <class TAllocator, std::ranges::forward_range Range>
auto Join(std::basic_string<char, std::char_traits<char>, TAllocator> *out, Range const &strings,
          const std::string_view separator) -> std::basic_string<char, std::char_traits<char>, TAllocator> * {
  out->clear();
  if (strings.empty()) return out;

  if constexpr (std::ranges::sized_range<Range>) {
    // Initial pass to precompute total size
    int64_t total_size = separator.size() * (static_cast<int64_t>(strings.size()) - 1);
    for (const auto &x : strings) {
      total_size += x.size();
    }
    out->reserve(total_size);
  }

  *out += *strings.begin();
  auto const e = strings.end();
  for (auto it = std::next(strings.begin()); it != e; ++it) {
    *out += separator;
    *out += *it;
  }
  return out;
}

/**
 * Join the `strings` collection separated by a given separator.
 */
inline std::string Join(std::ranges::forward_range auto const &strings, const std::string_view separator) {
  std::string res;
  Join(&res, strings, separator);
  return res;
}

/**
 * Replace all occurrences of `match` in `src` with `replacement`.
 * @return pointer to `out`.
 */
template <class TAllocator>
std::basic_string<char, std::char_traits<char>, TAllocator> *Replace(
    std::basic_string<char, std::char_traits<char>, TAllocator> *out, const std::string_view src,
    const std::string_view match, const std::string_view replacement) {
  if (match.empty()) {  // empty match inserts replacement at every byte boundary, matching std::regex_replace
    out->clear();
    out->reserve(src.size() + (src.size() + 1) * replacement.size());
    out->append(replacement);
    for (const char c : src) {
      out->push_back(c);
      out->append(replacement);
    }
    return out;
  }
  // TODO: This could be implemented much more efficiently.
  *out = src;
  for (size_t pos = out->find(match); pos != std::string::npos; pos = out->find(match, pos + replacement.size())) {
    out->erase(pos, match.length()).insert(pos, replacement);
  }
  return out;
}

/** Replace all occurrences of `match` in `src` with `replacement`. */
inline std::string Replace(const std::string_view src, const std::string_view match,
                           const std::string_view replacement) {
  std::string res;
  Replace(&res, src, match, replacement);
  return res;
}

/**
 * Split a string by `delimiter` with a maximum of `splits` into a vector.
 * The vector will have at most `splits` + 1 elements. Negative value of
 * `splits` indicates to perform all possible splits.
 * @return pointer to `out`.
 */
template <class TString, class TAllocator>
std::vector<TString, TAllocator> *Split(std::vector<TString, TAllocator> *out, const std::string_view src,
                                        const std::string_view delimiter, int splits = -1) {
  out->clear();
  if (src.empty()) return out;
  size_t index = 0;
  while (splits < 0 || splits-- != 0) {
    size_t n = 0;
    if (delimiter.empty()) {  // Special case where we just return characters
      // A character is a whole UTF-8 code point, not a byte (ADR 008).
      n = index + 1;
      while (n < src.size() && IsUtf8Continuation(src[n])) {
        ++n;
      }
    } else {
      n = src.find(delimiter, index);
    }
    if (n >= src.size()) break;
    out->emplace_back(src.substr(index, n - index));
    index = n + delimiter.size();
  }
  out->emplace_back(src.substr(index));
  return out;
}

/**
 * Split a string by `delimiter` with a maximum of `splits` into a vector.
 * The vector will have at most `splits` + 1 elements. Negative value of
 * `splits` indicates to perform all possible splits.
 */
inline std::vector<std::string> Split(const std::string_view src, const std::string_view delimiter, int splits = -1) {
  std::vector<std::string> res;
  Split(&res, src, delimiter, splits);
  return res;
}

inline std::vector<std::string_view> SplitView(const std::string_view src, const std::string_view delimiter,
                                               int splits = -1) {
  std::vector<std::string_view> res;
  Split(&res, src, delimiter, splits);
  return res;
}

/**
 * Split a string by whitespace into a vector.
 * Runs of consecutive whitespace are regarded as a single delimiter.
 * Additionally, the result will not contain empty strings at the start or end
 * as if the string was trimmed before splitting.
 */
std::vector<std::string> Split(const std::string_view src);

/**
 * Like `Split` but string is processed from right to left.
 * For example, RSplit("a.b.c.", ".", 1) results in {"a.b", "c"}.
 * The returned vector and its elements use `std::allocator<>`. The vector will
 * have at most `splits` + 1 elements. Negative value of `splits` indicates to
 * perform all possible splits.
 * @return pointer to `out`.
 */
template <class TString, class TAllocator>
std::vector<TString, TAllocator> *RSplit(std::vector<TString, TAllocator> *out, const std::string_view src,
                                         const std::string_view delimiter, int splits = -1) {
  out->clear();
  if (src.empty()) return out;
  size_t index = src.size();
  while (splits < 0 || splits-- != 0) {
    auto n = src.rfind(delimiter, index - 1);
    if (n == std::string::npos) break;
    out->emplace_back(src.substr(n + delimiter.size(), index - n - delimiter.size()));
    index = n;
    if (n == 0) break;
  }
  out->emplace_back(src.substr(0, index));
  std::reverse(out->begin(), out->end());
  return out;
}

/**
 * Like `Split` but string is processed from right to left.
 * For example, RSplit("a.b.c.", ".", 1) results in {"a.b", "c"}.
 * The returned vector and its elements use `std::allocator<>`. The vector will
 * have at most `splits` + 1 elements. Negative value of `splits` indicates to
 * perform all possible splits.
 */
inline std::vector<std::string> RSplit(const std::string_view src, const std::string_view delimiter, int splits = -1) {
  std::vector<std::string> res;
  RSplit(&res, src, delimiter, splits);
  return res;
}

/**
 * Parse a signed integer value from a string using classic locale.
 * Note, the current implementation copies the given string which may perform a
 * heap allocation if the string is big enough.
 *
 * @throw BasicException if unable to parse the whole string.
 */
inline int64_t ParseInt(const std::string_view s) {
  // stol would be nicer but it uses current locale so we shouldn't use it.
  int64_t t = 0;
  // NOTE: Constructing std::istringstream will make a copy of the string, which
  // may make a heap allocation if string is large enough. There is no
  // std::istringstream constructor accepting a custom allocator. We could pass
  // a std::basic_string with a custom allocator, but std::istringstream will
  // probably invoke
  // std::allocator_traits<>::select_on_container_copy_construction which
  // doesn't really help as most allocators default to global new/delete
  // allocator.
  std::istringstream iss(std::string(s.data(), s.size()));
  iss.imbue(std::locale::classic());
  iss >> t;
  if (iss.fail() || !iss.eof()) {
    throw BasicException("Couldn't parse string");
  }
  return t;
}

template <typename TNum>
  requires std::is_same_v<TNum, uint32_t> || std::is_same_v<TNum, uint64_t>
inline TNum ParseStringToUint(const std::string_view s) {
  // from_chars only parses a prefix; require the whole string be consumed so trailing garbage (e.g. "10-0")
  // is rejected rather than silently returning the parsed prefix.
  TNum value = 0;
  auto const [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), value);
  if (ec == std::errc{} && ptr == s.data() + s.size()) {
    return value;
  }
  throw utils::ParseException(s);
}

/**
 * Parse a double floating point value from a string using classic locale.
 * Note, the current implementation copies the given string which may perform a
 * heap allocation if the string is big enough.
 *
 * @throw BasicException if unable to parse the whole string.
 */
inline double ParseDouble(const std::string_view s) {
  // stod would be nicer but it uses current locale so we shouldn't use it.
  double t = 0.0;
  // NOTE: Constructing std::istringstream will make a copy of the string, which
  // may make a heap allocation if string is large enough. There is no
  // std::istringstream constructor accepting a custom allocator. We could pass
  // a std::basic_string with a custom allocator, but std::istringstream will
  // probably invoke
  // std::allocator_traits<>::select_on_container_copy_construction which
  // doesn't really help as most allocators default to global new/delete
  // allocator.
  std::istringstream iss(std::string(s.data(), s.size()));
  iss.imbue(std::locale::classic());
  iss >> t;
  if (iss.fail() || !iss.eof()) {
    throw BasicException("Couldn't parse string");
  }
  return t;
}

/** Check if the given string `s` ends with the given `suffix`. */
inline bool EndsWith(const std::string_view s, const std::string_view suffix) {
  return s.size() >= suffix.size() && s.compare(s.size() - suffix.size(), std::string::npos, suffix) == 0;
}

/** Check if the given string `s` starts with the given `prefix`. */
inline bool StartsWith(const std::string_view s, const std::string_view prefix) {
  return s.size() >= prefix.size() && s.compare(0, prefix.size(), prefix) == 0;
}

/** Perform case-insensitive string equality test. */
inline bool IEquals(const std::string_view lhs, const std::string_view rhs) {
  return std::ranges::equal(lhs, rhs, [](char a, char b) { return tolower(a) == tolower(b); });
}

/**
 * Create a random alphanumeric string of the given length.
 * @return pointer to `out`.
 */
template <class TAllocator>
std::basic_string<char, std::char_traits<char>, TAllocator> *RandomString(
    std::basic_string<char, std::char_traits<char>, TAllocator> *out, size_t length) {
  static const char charset[] =
      "0123456789"
      "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
      "abcdefghijklmnopqrstuvwxyz";
  static thread_local std::mt19937 pseudo_rand_gen{std::random_device{}()};
  static thread_local std::uniform_int_distribution<size_t> rand_dist{
      0, std::size(charset) - 2};  // -1 for the NUL, -1 for inclusive bound
  out->resize(length);
  std::ranges::generate(*out, [] { return charset[rand_dist(pseudo_rand_gen)]; });
  return out;
}

/** Create a random alphanumeric string of the given length. */
inline std::string RandomString(size_t length) {
  std::string res;
  RandomString(&res, length);
  return res;
}

/**
 * Escape all whitespace and quotation characters in the given string.
 * @return pointer to `out`.
 */
template <class TAllocator>
std::basic_string<char, std::char_traits<char>, TAllocator> *Escape(
    std::basic_string<char, std::char_traits<char>, TAllocator> *out, const std::string_view src) {
  out->clear();
  out->reserve(src.size() + 2);
  out->append(1, '"');
  for (auto c : src) {
    if (c == '\\' || c == '\'' || c == '"') {
      out->append(1, '\\');
      out->append(1, c);
    } else if (c == '\b') {
      out->append("\\b");
    } else if (c == '\f') {
      out->append("\\f");
    } else if (c == '\n') {
      out->append("\\n");
    } else if (c == '\r') {
      out->append("\\r");
    } else if (c == '\t') {
      out->append("\\t");
    } else {
      out->append(1, c);
    }
  }
  out->append(1, '"');
  return out;
}

/** Escape all whitespace and quotation characters in the given string. */
inline std::string Escape(const std::string_view src) {
  std::string res;
  Escape(&res, src);
  return res;
}

/**
 * Return a view into substring [pos, pos+count).
 * If the bounds extend past the length of the string then both sides are
 * clamped to a valid interval. Therefore, this function never throws
 * std::out_of_range, unlike std::basic_string::substr.
 */
inline std::string_view Substr(const std::string_view string, size_t pos = 0, size_t count = std::string::npos) {
  if (pos >= string.size()) return std::string_view(string.data(), 0);
  auto len = std::min(string.size() - pos, count);
  return string.substr(pos, len);
}

/**
 * Convert a double value to a string representation.
 * Precision of converted value is 16.
 * Function also removes trailing zeros after the dot.
 *
 * @param value The double value to be converted.
 *
 * @return The string representation of the double value.
 *
 * @throws None
 */
inline std::string DoubleToString(const double value) {
  static const int PRECISION = 15;

  std::stringstream ss;
  ss << std::setprecision(PRECISION) << std::fixed << value;
  auto sv = ss.view();

  // Because of setprecision and fixed manipulator we are guaranteed to have the dot
  sv = sv.substr(0, sv.find_last_not_of('0') + 1);
  if (sv.ends_with('.')) {
    sv = sv.substr(0, sv.size() - 1);
  }
  return std::string(sv);
}

// Avoids copies if possible
struct NoCopyStr {
  explicit NoCopyStr(std::string_view view_in) : sv{view_in} {}

  NoCopyStr &operator=(std::string &&str_in) {
    str = std::move(str_in);
    sv = str;
    return *this;
  }

  std::string_view view() const { return sv; }

  ~NoCopyStr() = default;
  NoCopyStr(NoCopyStr &) = delete;
  NoCopyStr &operator=(NoCopyStr &) = delete;
  NoCopyStr(NoCopyStr &&) = delete;
  NoCopyStr &operator=(NoCopyStr &&) = delete;

 private:
  std::string str;
  std::string_view sv;
};

// Rule for user-chosen object names (databases, branches): 1-63 bytes, no control characters, no leading or trailing
// space.
inline constexpr size_t kMaxObjectNameLength = 63;

constexpr bool IsValidObjectName(std::string_view name) {
  if (name.empty() || name.size() > kMaxObjectNameLength) return false;
  if (name.front() == ' ' || name.back() == ' ') return false;
  return std::ranges::none_of(name, [](char c) {
    const auto u = static_cast<unsigned char>(c);
    return u < 0x20 || u == 0x7F;
  });
}

}  // namespace memgraph::utils
