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

#include "flags/storage_mode.hpp"

#include <fmt/format.h>
#include <algorithm>
#include <array>
#include <expected>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "gflags/gflags.h"
#include "storage/v2/storage_mode.hpp"
#include "utils/enum.hpp"
#include "utils/flag_validation.hpp"
#include "utils/logging.hpp"

const std::string storage_mode_help_string =
    fmt::format("Default storage mode Memgraph uses. Allowed values: {}",
                memgraph::utils::GetAllowedEnumValuesString(memgraph::storage::storage_mode_mappings));

// NOLINTNEXTLINE (cppcoreguidelines-avoid-non-const-global-variables)
DEFINE_VALIDATED_string(storage_mode, "IN_MEMORY_TRANSACTIONAL", storage_mode_help_string.c_str(), {
  // Named explicitly rather than left to the enum check below, so an operator upgrading from a
  // release that offered the mode is told it is gone instead of reading a list of valid values.
  // Independent of storage_mode_mappings, so it outlives the enumerator's removal.
  if (std::string_view{value} == "ON_DISK_TRANSACTIONAL") {
    std::cerr << "The on-disk storage mode has been removed. Use IN_MEMORY_TRANSACTIONAL or IN_MEMORY_ANALYTICAL."
              << std::endl;
    return false;
  }
  if (const auto result = memgraph::utils::IsValidEnumValueString(value, memgraph::storage::storage_mode_mappings);
      !result.has_value()) {
    switch (result.error()) {
      case memgraph::utils::ValidationError::EmptyValue: {
        std::cerr << "Storage mode cannot be empty." << std::endl;
        break;
      }
      case memgraph::utils::ValidationError::InvalidValue: {
        std::cerr << "Invalid value for storage mode. Allowed values: "
                  << memgraph::utils::GetAllowedEnumValuesString(memgraph::storage::storage_mode_mappings) << std::endl;
        break;
      }
    }
    return false;
  }
  return true;
});

memgraph::storage::StorageMode memgraph::flags::ParseStorageMode() {
  const auto storage_mode = memgraph::utils::StringToEnum<memgraph::storage::StorageMode>(
      FLAGS_storage_mode, memgraph::storage::storage_mode_mappings);
  MG_ASSERT(storage_mode, "Invalid storage mode");
  return *storage_mode;
}
