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

#include <filesystem>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <unistd.h>

namespace memgraph::tests {

// A directory under the system temp directory, emptied when it is constructed and removed when it
// goes out of scope.
//
// The pid in the name is what makes it safe: a fixed path such as /tmp/MG_tests_unit_auth is shared
// by every concurrent run of the binary, so two checkouts running the same suite at once write over
// each other's data. The label is kept in front of the pid so a directory left behind by a crash
// still says which test owned it.
//
// It is a std::filesystem::path so that the call sites it replaces -- which pass the member to
// path operators, to the filesystem free functions and into storage::Config -- need no change.
class ScratchDir : public std::filesystem::path {
 public:
  explicit ScratchDir(std::string_view const label) : std::filesystem::path{Reserve(label)} {}

  ScratchDir(ScratchDir const &) = delete;
  ScratchDir(ScratchDir &&) = delete;
  ScratchDir &operator=(ScratchDir const &) = delete;
  ScratchDir &operator=(ScratchDir &&) = delete;

  ~ScratchDir() {
    std::error_code ec;
    std::filesystem::remove_all(*this, ec);
  }

 private:
  static std::filesystem::path Reserve(std::string_view const label) {
    auto path = std::filesystem::temp_directory_path() / (std::string{label} + "." + std::to_string(::getpid()));
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    return path;
  }
};

}  // namespace memgraph::tests
