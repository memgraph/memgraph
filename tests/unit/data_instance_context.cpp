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

#include "coordination/data_instance_context.hpp"
#include <gtest/gtest.h>
#include <filesystem>
#include <nlohmann/json.hpp>
#include "scratch_dir.hpp"
#include "utils/uuid.hpp"

#ifdef MG_ENTERPRISE

using memgraph::coordination::DataInstanceConfig;
using memgraph::coordination::DataInstanceContext;
using memgraph::replication_coordination_glue::ReplicationMode;
using memgraph::utils::UUID;

class DataInstanceContextTest : public ::testing::Test {
 protected:
  memgraph::tests::ScratchDir test_folder_{"MG_tests_unit_data_instance_context"};
};

TEST_F(DataInstanceContextTest, Marshalling) {
  DataInstanceConfig config{.instance_name = "instance3",
                            .mgt_server = {"127.0.0.1", 10'112},
                            .bolt_server = {"127.0.0.1", 7687},
                            .replication_client_info = {.instance_name = "instance_name",
                                                        .replication_mode = ReplicationMode::ASYNC,
                                                        .replication_server = {"127.0.0.1", 10'001}}};

  nlohmann::json j;
  memgraph::coordination::to_json(j, config);

  DataInstanceConfig deserialized_config;
  memgraph::coordination::from_json(j, deserialized_config);

  EXPECT_EQ(config, deserialized_config);
}

#endif
