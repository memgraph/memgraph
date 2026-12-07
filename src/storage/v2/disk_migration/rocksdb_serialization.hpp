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

#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "storage/v2/id_types.hpp"

/// Reads the keys and values the withdrawn on-disk storage mode wrote. Only the fields the
/// migration needs are decoded, and nothing here produces that encoding: the format is read once
/// and never written again.
namespace memgraph::utils {

struct StartEndPositions {
  size_t start;
  size_t end;

  size_t Size() const { return end - start; }

  bool Valid() const { return start != std::string::npos && start <= end; }
};

template <typename T>
inline std::string_view FindPartOfStringView(const std::string_view str, const char delim, T partNumber) {
  StartEndPositions startEndPos{.start = 0, .end = 0};
  for (int i = 0; i < partNumber; ++i) {
    startEndPos.start = startEndPos.end;
    startEndPos.end = str.find(delim, startEndPos.start);
    if (i < partNumber - 1) {
      if (startEndPos.end == std::string::npos) {
        // We didn't find enough parts.
        startEndPos.start = std::string::npos;
        break;
      }
      ++startEndPos.end;
    }
  }
  return startEndPos.Valid() ? str.substr(startEndPos.start, startEndPos.Size()) : str;
}

inline bool SerializedVertexHasLabels(std::string_view labels) { return !labels.empty(); }

inline storage::Gid ExtractSrcVertexGidFromEdgeValue(const std::string value) {
  return storage::Gid::FromString(FindPartOfStringView(value, '|', 1));
}

inline storage::Gid ExtractDstVertexGidFromEdgeValue(const std::string value) {
  return storage::Gid::FromString(FindPartOfStringView(value, '|', 2));
}

inline storage::EdgeTypeId ExtractEdgeTypeIdFromEdgeValue(const std::string_view value) {
  return storage::EdgeTypeId::FromString(FindPartOfStringView(value, '|', 3));
}

inline std::string_view ExtractGidFromKey(std::string_view key) { return FindPartOfStringView(key, '|', 2); }

/// Writes the native byte order, which is the order the on-disk mode wrote and so the order its
/// timestamps have to be read back in. An archive is therefore readable only on a machine of the
/// same endianness as the one that wrote it.
inline void PutFixed64(std::string *dst, uint64_t value) {
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast)
  dst->append(const_cast<const char *>(reinterpret_cast<char *>(&value)), sizeof(value));
}

inline uint64_t DecodeFixed64(const char *ptr) {
  // Load the raw bytes
  uint64_t result = 0;
  memcpy(&result, ptr, sizeof(result));  // gcc optimizes this to a plain load
  return result;
}

inline std::string StringTimestamp(uint64_t ts) {
  std::string ret;
  PutFixed64(&ret, ts);
  return ret;
}

}  // namespace memgraph::utils
