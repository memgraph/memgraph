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

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdlib>
#include <iostream>
#include <optional>
#include <string>
#include <unordered_set>

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "auth/auth.hpp"
#include "auth/crypto.hpp"
#include "auth/models.hpp"
#include "auth/profiles/user_profiles.hpp"
#include "auth_test_utils.hpp"
#include "glue/auth_global.hpp"
#include "kvstore/kvstore.hpp"
#include "license/license.hpp"
#include "utils/file.hpp"
#include "utils/fips.hpp"

#include <boost/dll/runtime_symbol_info.hpp>
#include <nlohmann/json.hpp>

using namespace memgraph::auth;
using namespace std::literals;
namespace fs = std::filesystem;

DECLARE_string(password_encryption_algorithm);

class AuthWithStorage : public ::testing::Test {
 protected:
  void SetUp() override {
    memgraph::utils::EnsureDir(test_folder);
    memgraph::license::global_license_checker.EnableTesting();
    ResetAuth(auth_config);
  }

  void TearDown() override { fs::remove_all(test_folder); }

  // Auth lives inside a SynchedAuth so logins go through the production free functions. Tests are single-threaded, so
  // `auth` is a plain pointer to the wrapped Auth.
  void ResetAuth(Auth::Config config) {
    synched_auth.emplace(test_folder / ("unit_auth_test_" + std::to_string(static_cast<int>(getpid()))),
                         std::move(config));
    auth = &*synched_auth->Lock();
  }

  std::optional<UserOrRole> Authenticate(const std::string &username, const std::string &password) {
    return memgraph::auth::Authenticate(*synched_auth, username, password);
  }

  fs::path test_folder{fs::temp_directory_path() / "MG_tests_unit_auth"};
  Auth::Config auth_config{};
  std::optional<SynchedAuth> synched_auth{};
  Auth *auth{};
};

class V1Auth : public ::testing::Test {
 protected:
  void SetUp() override {
    fs::remove_all(work_folder);
    fs::copy(source_folder, work_folder, fs::copy_options::recursive);
    memgraph::license::global_license_checker.EnableTesting();
    {
      memgraph::kvstore::KVStore store{work_folder};
      auto version = store.Get("version");
      ASSERT_TRUE(version.has_value()) << "Expected version key in kvstore";
      ASSERT_EQ(*version, "V1") << "Expected on-disk store to be V1 before migration";
    }
    auth.emplace(work_folder, auth_config);
  }

  void TearDown() override { fs::remove_all(work_folder); }

  fs::path source_folder{fs::path{boost::dll::program_location().parent_path().string()} / "auth_kvstore/v1"};
  fs::path work_folder{fs::temp_directory_path() / "mg_tests_unit_auth_v1"};
  Auth::Config auth_config{};
  std::optional<Auth> auth{};
};

class V3Auth : public ::testing::Test {
 protected:
  void SetUp() override {
    fs::remove_all(work_folder);
    fs::copy(source_folder, work_folder, fs::copy_options::recursive);
    memgraph::license::global_license_checker.EnableTesting();
    {
      memgraph::kvstore::KVStore store{work_folder};
      auto version = store.Get("version");
      ASSERT_TRUE(version.has_value()) << "Expected version key in kvstore";
      ASSERT_EQ(*version, "V3") << "Expected on-disk store to be V3 before migration";
    }
    auth.emplace(work_folder, auth_config);
  }

  void TearDown() override { fs::remove_all(work_folder); }

  fs::path source_folder{fs::path{boost::dll::program_location().parent_path().string()} / "auth_kvstore/v3"};
  fs::path work_folder{fs::temp_directory_path() / "MG_tests_unit_auth_v3"};
  Auth::Config auth_config{};
  std::optional<Auth> auth{};
};

class V2Auth : public ::testing::Test {
 protected:
  void SetUp() override {
    fs::remove_all(work_folder);
    fs::copy(source_folder, work_folder, fs::copy_options::recursive);
    memgraph::license::global_license_checker.EnableTesting();
    {
      memgraph::kvstore::KVStore store{work_folder};
      auto version = store.Get("version");
      ASSERT_TRUE(version.has_value()) << "Expected version key in kvstore";
      ASSERT_EQ(*version, "V2") << "Expected on-disk store to be V2 before migration";
    }
    auth.emplace(work_folder, auth_config);
  }

  void TearDown() override { fs::remove_all(work_folder); }

  fs::path source_folder{fs::path{boost::dll::program_location().parent_path().string()} / "auth_kvstore/v2"};
  fs::path work_folder{fs::temp_directory_path() / "mg_tests_unit_auth_v2"};
  Auth::Config auth_config{};
  std::optional<Auth> auth{};
};

TEST_F(AuthWithStorage, AddRole) {
  ASSERT_TRUE(auth->AddRole("admin"));
  ASSERT_TRUE(auth->AddRole("user"));
  ASSERT_FALSE(auth->AddRole("admin"));
}

TEST_F(AuthWithStorage, RemoveRole) {
  ASSERT_TRUE(auth->AddRole("admin"));
  ASSERT_TRUE(auth->RemoveRole("admin"));
  ASSERT_FALSE(auth->HasUsers());
  ASSERT_FALSE(auth->RemoveUser("test2"));
  ASSERT_FALSE(auth->RemoveUser("test"));
  ASSERT_FALSE(auth->HasUsers());
}

TEST_F(AuthWithStorage, Authenticate) {
  ASSERT_FALSE(auth->HasUsers());

  auto user = AddUser(*auth, "test");
  ASSERT_NE(user, std::nullopt);
  ASSERT_TRUE(auth->HasUsers());

  ASSERT_TRUE(Authenticate("test", "123"));
  ASSERT_TRUE(Authenticate("test", ""));

  user->UpdatePassword("123");
  auth->SaveUser(*user);

  ASSERT_NE(Authenticate("test", "123"), std::nullopt);

  ASSERT_EQ(Authenticate("test", "456"), std::nullopt);
  ASSERT_NE(Authenticate("test", "123"), std::nullopt);

  const auto bcrpyt_hash = HashPassword("456", PasswordHashAlgorithm::BCRYPT);
  user->UpdateHash(bcrpyt_hash);
  auth->SaveUser(*user);

  ASSERT_NE(Authenticate("test", "456"), std::nullopt);

  ASSERT_EQ(Authenticate("test", "123"), std::nullopt);
  ASSERT_NE(Authenticate("test", "456"), std::nullopt);

  const auto sha256_hash = HashPassword("789", PasswordHashAlgorithm::SHA256);
  user->UpdateHash(sha256_hash);
  auth->SaveUser(*user);

  ASSERT_NE(Authenticate("test", "789"), std::nullopt);

  ASSERT_EQ(Authenticate("test", "456"), std::nullopt);
  ASSERT_NE(Authenticate("test", "789"), std::nullopt);

  const auto sha256_mul_hash = HashPassword("012", PasswordHashAlgorithm::SHA256_MULTIPLE);
  user->UpdateHash(sha256_mul_hash);
  auth->SaveUser(*user);

  ASSERT_NE(Authenticate("test", "012"), std::nullopt);

  ASSERT_EQ(Authenticate("test", "567"), std::nullopt);
  ASSERT_NE(Authenticate("test", "012"), std::nullopt);

  user->UpdatePassword();
  auth->SaveUser(*user);

  ASSERT_NE(Authenticate("test", "123"), std::nullopt);
  ASSERT_NE(Authenticate("test", "456"), std::nullopt);
  ASSERT_NE(Authenticate("test", "789"), std::nullopt);
  ASSERT_NE(Authenticate("test", "012"), std::nullopt);

  ASSERT_EQ(Authenticate("nonexistant", "123"), std::nullopt);
}

TEST_F(AuthWithStorage, UserRolePermissions) {
  ASSERT_FALSE(auth->HasUsers());
  ASSERT_TRUE(AddUser(*auth, "test"));
  ASSERT_TRUE(auth->HasUsers());

  auto user = auth->GetUser("test");
  ASSERT_NE(user, std::nullopt);

  // Test initial user permissions.
  ASSERT_EQ(user->permissions().Has(Permission::MATCH), PermissionLevel::NEUTRAL);
  ASSERT_EQ(user->permissions().Has(Permission::CREATE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(user->permissions().Has(Permission::MERGE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(user->permissions().Has(Permission::DELETE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(user->permissions(), user->GetPermissions());

  // Change one user permission.
  user->permissions().Grant(Permission::MATCH);

  // Check permissions.
  ASSERT_EQ(user->permissions().Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(user->permissions().Has(Permission::CREATE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(user->permissions().Has(Permission::MERGE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(user->permissions().Has(Permission::DELETE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(user->permissions(), user->GetPermissions());

  // Create role.
  ASSERT_TRUE(auth->AddRole("admin"));
  auto role = auth->GetRole("admin");
  ASSERT_NE(role, std::nullopt);

  // Assign permissions to role and role to user.
  role->permissions().Grant(Permission::DELETE);
  user->ClearAllRoles();
  user->AddRole(*role);

  // Check permissions.
  {
    auto permissions = user->GetPermissions();
    ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
    ASSERT_EQ(permissions.Has(Permission::DELETE), PermissionLevel::GRANT);
    ASSERT_EQ(permissions.Has(Permission::CREATE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
  }

  // Add explicit deny to role.
  role->permissions().Deny(Permission::MATCH);
  user->ClearAllRoles();
  user->AddRole(*role);

  // Check permissions.
  {
    auto permissions = user->GetPermissions();
    ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::DENY);
    ASSERT_EQ(permissions.Has(Permission::DELETE), PermissionLevel::GRANT);
    ASSERT_EQ(permissions.Has(Permission::CREATE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
  }
}

#ifdef MG_ENTERPRISE

TEST_F(AuthWithStorage, UserRoleFineGrainedAccessHandler) {
  ASSERT_FALSE(auth->HasUsers());
  ASSERT_TRUE(AddUser(*auth, "test"));
  ASSERT_TRUE(auth->HasUsers());

  auto user = auth->GetUser("test");
  ASSERT_NE(user, std::nullopt);

  // Test initial user fine grained access permissions.
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions(), FineGrainedAccessPermissions{});
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions(), FineGrainedAccessPermissions{});
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions(), user->GetFineGrainedAccessLabelPermissions());
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions(),
            user->GetFineGrainedAccessEdgeTypePermissions());

  // Grant one label to user .
  user->fine_grained_access_handler().label_permissions().Grant({"labelTest"s}, FineGrainedPermission::CREATE);
  user->fine_grained_access_handler().label_permissions().Grant({"labelTest"s}, kVertexLabelUpdatePermissions);
  // Grant one edge type to user .
  user->fine_grained_access_handler().edge_type_permissions().Grant({"edgeTypeTest"s}, FineGrainedPermission::READ);
  user->fine_grained_access_handler().edge_type_permissions().Grant({"edgeTypeTest"s}, FineGrainedPermission::DELETE);

  // Check permissions.
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions().Has(std::array{"labelTest"s},
                                                                        FineGrainedPermission::CREATE),
            PermissionLevel::GRANT);
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions().Has(std::array{"labelTest"s},
                                                                        FineGrainedPermission::READ),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions().Has(std::array{"labelTest"s},
                                                                        kVertexLabelUpdatePermissions),
            PermissionLevel::GRANT);
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions().Has(std::array{"labelTest"s},
                                                                        FineGrainedPermission::DELETE),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions().Has(std::array{"edgeTypeTest"s},
                                                                            FineGrainedPermission::CREATE),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions().Has(std::array{"edgeTypeTest"s},
                                                                            FineGrainedPermission::READ),
            PermissionLevel::GRANT);
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions().Has(std::array{"edgeTypeTest"s},
                                                                            FineGrainedPermission::SET_PROPERTY),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions().Has(std::array{"edgeTypeTest"s},
                                                                            FineGrainedPermission::DELETE),
            PermissionLevel::GRANT);
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions(), user->GetFineGrainedAccessLabelPermissions());
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions(),
            user->GetFineGrainedAccessEdgeTypePermissions());

  // Check permissions on labels and edge types to which the user has no privileges
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions().Has(std::array{"labelTest1"s},
                                                                        FineGrainedPermission::CREATE),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions().Has(std::array{"labelTest1"s},
                                                                        FineGrainedPermission::READ),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions().Has(std::array{"labelTest1"s},
                                                                        kVertexLabelUpdatePermissions),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions().Has(std::array{"labelTest1"s},
                                                                        FineGrainedPermission::DELETE),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions().Has(std::array{"edgeTypeTest1"s},
                                                                            FineGrainedPermission::CREATE),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions().Has(std::array{"edgeTypeTest1"s},
                                                                            FineGrainedPermission::READ),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions().Has(std::array{"edgeTypeTest1"s},
                                                                            FineGrainedPermission::SET_PROPERTY),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions().Has(std::array{"edgeTypeTest1"s},
                                                                            FineGrainedPermission::DELETE),
            PermissionLevel::DENY);
  ASSERT_EQ(user->fine_grained_access_handler().label_permissions(), user->GetFineGrainedAccessLabelPermissions());
  ASSERT_EQ(user->fine_grained_access_handler().edge_type_permissions(),
            user->GetFineGrainedAccessEdgeTypePermissions());

  // Create role.
  ASSERT_TRUE(auth->AddRole("admin"));
  auto role = auth->GetRole("admin");
  ASSERT_NE(role, std::nullopt);

  // Grant label and edge type to role, and role to user.
  role->fine_grained_access_handler().label_permissions().Grant({"roleLabelTest"s}, FineGrainedPermission::CREATE);
  role->fine_grained_access_handler().label_permissions().Grant({"roleLabelTest"s}, FineGrainedPermission::READ);
  role->fine_grained_access_handler().edge_type_permissions().Grant({"roleEdgeTypeTest"s},
                                                                    FineGrainedPermission::SET_PROPERTY);
  role->fine_grained_access_handler().edge_type_permissions().Grant({"roleEdgeTypeTest"s},
                                                                    FineGrainedPermission::DELETE);
  user->AddRole(*role);

  // Check permissions.
  {
    ASSERT_EQ(
        user->GetFineGrainedAccessLabelPermissions().Has(std::array{"roleLabelTest"s}, FineGrainedPermission::CREATE),
        PermissionLevel::GRANT);
    ASSERT_EQ(
        user->GetFineGrainedAccessLabelPermissions().Has(std::array{"roleLabelTest"s}, FineGrainedPermission::READ),
        PermissionLevel::GRANT);
    ASSERT_EQ(
        user->GetFineGrainedAccessLabelPermissions().Has(std::array{"roleLabelTest"s}, kVertexLabelUpdatePermissions),
        PermissionLevel::DENY);
    ASSERT_EQ(
        user->GetFineGrainedAccessLabelPermissions().Has(std::array{"roleLabelTest"s}, FineGrainedPermission::DELETE),
        PermissionLevel::DENY);
    ASSERT_EQ(user->GetFineGrainedAccessEdgeTypePermissions().Has(std::array{"roleEdgeTypeTest"s},
                                                                  FineGrainedPermission::CREATE),
              PermissionLevel::DENY);
    ASSERT_EQ(user->GetFineGrainedAccessEdgeTypePermissions().Has(std::array{"roleEdgeTypeTest"s},
                                                                  FineGrainedPermission::READ),
              PermissionLevel::DENY);
    ASSERT_EQ(user->GetFineGrainedAccessEdgeTypePermissions().Has(std::array{"roleEdgeTypeTest"s},
                                                                  FineGrainedPermission::SET_PROPERTY),
              PermissionLevel::GRANT);
    ASSERT_EQ(user->GetFineGrainedAccessEdgeTypePermissions().Has(std::array{"roleEdgeTypeTest"s},
                                                                  FineGrainedPermission::DELETE),
              PermissionLevel::GRANT);
  }

  user->ClearAllRoles();
  user->AddRole(*role);

  // Check silent deny permissions against labels to which the role has no privileges.
  {
    ASSERT_EQ(
        user->GetFineGrainedAccessLabelPermissions().Has(std::array{"roleLabelTest1"s}, FineGrainedPermission::CREATE),
        PermissionLevel::DENY);
    ASSERT_EQ(
        user->GetFineGrainedAccessLabelPermissions().Has(std::array{"roleLabelTest1"s}, FineGrainedPermission::READ),
        PermissionLevel::DENY);
    ASSERT_EQ(
        user->GetFineGrainedAccessLabelPermissions().Has(std::array{"roleLabelTest1"s}, kVertexLabelUpdatePermissions),
        PermissionLevel::DENY);
    ASSERT_EQ(
        user->GetFineGrainedAccessLabelPermissions().Has(std::array{"roleLabelTest1"s}, FineGrainedPermission::DELETE),
        PermissionLevel::DENY);
    ASSERT_EQ(user->GetFineGrainedAccessEdgeTypePermissions().Has(std::array{"roleEdgeTypeTest1"s},
                                                                  FineGrainedPermission::CREATE),
              PermissionLevel::DENY);
    ASSERT_EQ(user->GetFineGrainedAccessEdgeTypePermissions().Has(std::array{"roleEdgeTypeTest1"s},
                                                                  FineGrainedPermission::READ),
              PermissionLevel::DENY);
    ASSERT_EQ(user->GetFineGrainedAccessEdgeTypePermissions().Has(std::array{"roleEdgeTypeTest1"s},
                                                                  FineGrainedPermission::SET_PROPERTY),
              PermissionLevel::DENY);
    ASSERT_EQ(user->GetFineGrainedAccessEdgeTypePermissions().Has(std::array{"roleEdgeTypeTest1"s},
                                                                  FineGrainedPermission::DELETE),
              PermissionLevel::DENY);
  }
}

TEST_F(AuthWithStorage, DatabaseSpecificAccess) {
  // Create a user and multiple roles with different database access
  auto user = AddUser(*auth, "user");
  ASSERT_TRUE(user);
  auto role1 = auth->AddRole("role1");
  auto role2 = auth->AddRole("role2");
  auto role3 = auth->AddRole("role3");
  ASSERT_TRUE(role1);
  ASSERT_TRUE(role2);
  ASSERT_TRUE(role3);

  // Grant different fine-grained permissions to each role
  role1->fine_grained_access_handler().label_permissions().Grant({"label1"s}, FineGrainedPermission::CREATE);
  role1->fine_grained_access_handler().label_permissions().Grant({"label1"s}, FineGrainedPermission::READ);
  role1->fine_grained_access_handler().label_permissions().Grant({"label1"s}, kVertexLabelUpdatePermissions);
  role1->fine_grained_access_handler().label_permissions().Grant({"label1"s}, FineGrainedPermission::DELETE);
  role1->fine_grained_access_handler().edge_type_permissions().Grant({"edge1"s}, FineGrainedPermission::READ);

  role2->fine_grained_access_handler().label_permissions().Grant({"label2"s}, FineGrainedPermission::READ);
  role2->fine_grained_access_handler().label_permissions().Grant({"label2"s}, kVertexLabelUpdatePermissions);
  role2->fine_grained_access_handler().edge_type_permissions().Grant({"edge2"s}, FineGrainedPermission::CREATE);
  role2->fine_grained_access_handler().edge_type_permissions().Grant({"edge2"s}, FineGrainedPermission::READ);
  role2->fine_grained_access_handler().edge_type_permissions().Grant({"edge2"s}, FineGrainedPermission::SET_PROPERTY);
  role2->fine_grained_access_handler().edge_type_permissions().Grant({"edge2"s}, FineGrainedPermission::DELETE);

  role3->fine_grained_access_handler().label_permissions().Grant({"label3"s}, FineGrainedPermission::READ);
  role3->fine_grained_access_handler().edge_type_permissions().Grant({"edge3"s}, FineGrainedPermission::READ);
  role3->fine_grained_access_handler().edge_type_permissions().Grant({"edge3"s}, FineGrainedPermission::SET_PROPERTY);

  // Grant database access to roles
  role1->db_access().Grant("db1");
  role2->db_access().Grant("db2");
  role3->db_access().Grant("db3");
  role3->db_access().Deny("db4");

  // Add all roles to user
  user->AddRole(*role1);
  user->AddRole(*role2);
  user->AddRole(*role3);

  // Update storage
  auth->SaveRole(*role1);
  auth->SaveRole(*role2);
  auth->SaveRole(*role3);
  auth->SaveUser(*user);
  user = auth->GetUser("user");

  // Test -1: check that correct roles are returned
  {
    auto roles = user->GetRoles();
    ASSERT_EQ(roles.size(), 3);
    ASSERT_EQ(roles.count(*role1), 1);
    ASSERT_EQ(roles.count(*role2), 1);
    ASSERT_EQ(roles.count(*role3), 1);

    auto roles_db1 = user->GetRoles("db1");
    ASSERT_EQ(roles_db1.size(), 1);
    ASSERT_EQ(roles_db1.count(*role1), 1);

    auto roles_db2 = user->GetRoles("db2");
    ASSERT_EQ(roles_db2.size(), 1);
    ASSERT_EQ(roles_db2.count(*role2), 1);

    auto roles_db3 = user->GetRoles("db3");
    ASSERT_EQ(roles_db3.size(), 1);
    ASSERT_EQ(roles_db3.count(*role3), 1);

    auto roles_db4 = user->GetRoles("db4");
    ASSERT_EQ(roles_db4.size(), 0);
  }

  // Test 0: Generic access check
  {
    ASSERT_TRUE(user->HasAccess("db1"));
    ASSERT_TRUE(user->HasAccess("db2"));
    ASSERT_TRUE(user->HasAccess("db3"));
    ASSERT_FALSE(user->HasAccess("db4"));

    ASSERT_FALSE(user->has_access("db1"));
    ASSERT_FALSE(user->has_access("db2"));
    ASSERT_FALSE(user->has_access("db3"));
    ASSERT_FALSE(user->has_access("db4"));
    user->db_access().Grant("db4");
    ASSERT_TRUE(user->has_access("db4"));
    ASSERT_FALSE(user->HasAccess("db4"));

    role3->db_access().Grant("db4");

    // Update linkage
    auth->SaveRole(*role3);
    auth->SaveUser(*user);
    user = auth->GetUser("user");

    ASSERT_TRUE(user->HasAccess("db4"));
  }

  // Test 1: No database filter - should include all roles
  {
    auto all_label_perms = user->GetFineGrainedAccessLabelPermissions();
    auto all_edge_perms = user->GetFineGrainedAccessEdgeTypePermissions();

    // Should have permissions from all roles
    ASSERT_EQ(all_label_perms.Has(std::array{"label1"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(all_label_perms.Has(std::array{"label2"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(all_label_perms.Has(std::array{"label3"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);

    ASSERT_EQ(all_edge_perms.Has(std::array{"edge1"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(all_edge_perms.Has(std::array{"edge2"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(all_edge_perms.Has(std::array{"edge3"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
  }

  // Test 2: Filter by db1 - should only include role1
  {
    auto db1_label_perms = user->GetFineGrainedAccessLabelPermissions("db1");
    auto db1_edge_perms = user->GetFineGrainedAccessEdgeTypePermissions("db1");

    // Should have permissions from role1 only
    ASSERT_EQ(db1_label_perms.Has(std::array{"label1"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(db1_label_perms.Has(std::array{"label2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db1_label_perms.Has(std::array{"label3"s}, FineGrainedPermission::READ), PermissionLevel::DENY);

    ASSERT_EQ(db1_edge_perms.Has(std::array{"edge1"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(db1_edge_perms.Has(std::array{"edge2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db1_edge_perms.Has(std::array{"edge3"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  // Test 3: Filter by db2 - should only include role2
  {
    auto db2_label_perms = user->GetFineGrainedAccessLabelPermissions("db2");
    auto db2_edge_perms = user->GetFineGrainedAccessEdgeTypePermissions("db2");

    // Should have permissions from role2 only
    ASSERT_EQ(db2_label_perms.Has(std::array{"label1"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db2_label_perms.Has(std::array{"label2"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(db2_label_perms.Has(std::array{"label3"s}, FineGrainedPermission::READ), PermissionLevel::DENY);

    ASSERT_EQ(db2_edge_perms.Has(std::array{"edge1"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db2_edge_perms.Has(std::array{"edge2"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(db2_edge_perms.Has(std::array{"edge3"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  // Test 4: Filter by db3 - should only include role3
  {
    auto db3_label_perms = user->GetFineGrainedAccessLabelPermissions("db3");
    auto db3_edge_perms = user->GetFineGrainedAccessEdgeTypePermissions("db3");

    // Should have permissions from role3 only
    ASSERT_EQ(db3_label_perms.Has(std::array{"label1"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db3_label_perms.Has(std::array{"label2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db3_label_perms.Has(std::array{"label3"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);

    ASSERT_EQ(db3_edge_perms.Has(std::array{"edge1"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db3_edge_perms.Has(std::array{"edge2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db3_edge_perms.Has(std::array{"edge3"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
  }

  // Test 5: Filter by non-existent database - should have no permissions
  {
    auto none_label_perms = user->GetFineGrainedAccessLabelPermissions("nonexistent");
    auto none_edge_perms = user->GetFineGrainedAccessEdgeTypePermissions("nonexistent");

    // Should have no permissions since no roles grant access to this database
    ASSERT_EQ(none_label_perms.Has(std::array{"label1"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(none_label_perms.Has(std::array{"label2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(none_label_perms.Has(std::array{"label3"s}, FineGrainedPermission::READ), PermissionLevel::DENY);

    ASSERT_EQ(none_edge_perms.Has(std::array{"edge1"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(none_edge_perms.Has(std::array{"edge2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(none_edge_perms.Has(std::array{"edge3"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  // Test 6: Test with user's own fine-grained permissions
  {
    // Grant user's own permissions
    user->fine_grained_access_handler().label_permissions().Grant({"user_label"s}, FineGrainedPermission::READ);
    user->fine_grained_access_handler().edge_type_permissions().Grant({"user_edge"s},
                                                                      FineGrainedPermission::SET_PROPERTY);

    // Test that user's own permissions are always included regardless of database filter
    auto db1_perms = user->GetFineGrainedAccessLabelPermissions("db1");
    auto db1_edge_perms = user->GetFineGrainedAccessEdgeTypePermissions("db1");

    ASSERT_EQ(db1_perms.Has(std::array{"user_label"s}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(db1_perms.Has(std::array{"user_label"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(db1_perms.Has(std::array{"user_label"s}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(db1_perms.Has(std::array{"user_label"s}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
    ASSERT_EQ(db1_edge_perms.Has(std::array{"user_edge"s}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(db1_edge_perms.Has(std::array{"user_edge"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db1_edge_perms.Has(std::array{"user_edge"s}, FineGrainedPermission::SET_PROPERTY),
              PermissionLevel::GRANT);
    ASSERT_EQ(db1_edge_perms.Has(std::array{"user_edge"s}, FineGrainedPermission::DELETE), PermissionLevel::DENY);

    // Test with non-existent database - user permissions should still be included
    auto none_perms = user->GetFineGrainedAccessLabelPermissions("nonexistent");
    auto none_edge_perms = user->GetFineGrainedAccessEdgeTypePermissions("nonexistent");

    ASSERT_EQ(none_perms.Has(std::array{"user_label"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(none_edge_perms.Has(std::array{"user_edge"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  // Test 7: Test role-specific methods with database filtering
  {
    auto db1_role_label_perms = user->GetRoleFineGrainedAccessLabelPermissions("db1");
    auto db1_role_edge_perms = user->GetRoleFineGrainedAccessEdgeTypePermissions("db1");

    // Should only include role1 permissions
    ASSERT_EQ(db1_role_label_perms.Has(std::array{"label1"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(db1_role_label_perms.Has(std::array{"label2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db1_role_label_perms.Has(std::array{"label3"s}, FineGrainedPermission::READ), PermissionLevel::DENY);

    ASSERT_EQ(db1_role_edge_perms.Has(std::array{"edge1"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(db1_role_edge_perms.Has(std::array{"edge2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(db1_role_edge_perms.Has(std::array{"edge3"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  // Test 8: Test GetPermissions with database filtering
  {
    // Grant different permissions to each role
    role1->permissions().Grant(Permission::MATCH);
    role1->permissions().Deny(Permission::CREATE);

    role2->permissions().Grant(Permission::DELETE);
    role2->permissions().Grant(Permission::MERGE);

    role3->permissions().Grant(Permission::SET);
    role3->permissions().Grant(Permission::REMOVE);

    // Update storage
    auth->SaveUser(*user);
    auth->SaveRole(*role1);
    auth->SaveRole(*role2);
    auth->SaveRole(*role3);

    user = auth->GetUser("user");

    // Test GetPermissions without database filter - should include all roles
    auto all_permissions = user->GetPermissions();
    EXPECT_EQ(all_permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
    EXPECT_EQ(all_permissions.Has(Permission::CREATE), PermissionLevel::DENY);
    EXPECT_EQ(all_permissions.Has(Permission::DELETE), PermissionLevel::GRANT);
    EXPECT_EQ(all_permissions.Has(Permission::MERGE), PermissionLevel::GRANT);
    EXPECT_EQ(all_permissions.Has(Permission::SET), PermissionLevel::GRANT);
    EXPECT_EQ(all_permissions.Has(Permission::REMOVE), PermissionLevel::GRANT);

    // Test GetPermissions with db1 filter - should only include role1
    auto db1_permissions = user->GetPermissions("db1");
    EXPECT_EQ(db1_permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
    EXPECT_EQ(db1_permissions.Has(Permission::CREATE), PermissionLevel::DENY);
    EXPECT_EQ(db1_permissions.Has(Permission::DELETE), PermissionLevel::NEUTRAL);
    EXPECT_EQ(db1_permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
    EXPECT_EQ(db1_permissions.Has(Permission::SET), PermissionLevel::NEUTRAL);
    EXPECT_EQ(db1_permissions.Has(Permission::REMOVE), PermissionLevel::NEUTRAL);

    // Test GetPermissions with db2 filter - should only include role2
    auto db2_permissions = user->GetPermissions("db2");
    ASSERT_EQ(db2_permissions.Has(Permission::MATCH), PermissionLevel::NEUTRAL);
    ASSERT_EQ(db2_permissions.Has(Permission::CREATE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(db2_permissions.Has(Permission::DELETE), PermissionLevel::GRANT);
    ASSERT_EQ(db2_permissions.Has(Permission::MERGE), PermissionLevel::GRANT);
    ASSERT_EQ(db2_permissions.Has(Permission::SET), PermissionLevel::NEUTRAL);
    ASSERT_EQ(db2_permissions.Has(Permission::REMOVE), PermissionLevel::NEUTRAL);

    // Test GetPermissions with db3 filter - should only include role3
    auto db3_permissions = user->GetPermissions("db3");
    ASSERT_EQ(db3_permissions.Has(Permission::MATCH), PermissionLevel::NEUTRAL);
    ASSERT_EQ(db3_permissions.Has(Permission::CREATE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(db3_permissions.Has(Permission::DELETE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(db3_permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(db3_permissions.Has(Permission::SET), PermissionLevel::GRANT);
    ASSERT_EQ(db3_permissions.Has(Permission::REMOVE), PermissionLevel::GRANT);

    // Test GetPermissions with non-existent database - should have no permissions
    auto none_permissions = user->GetPermissions("nonexistent");
    ASSERT_EQ(none_permissions.Has(Permission::MATCH), PermissionLevel::NEUTRAL);
    ASSERT_EQ(none_permissions.Has(Permission::CREATE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(none_permissions.Has(Permission::DELETE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(none_permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
    ASSERT_EQ(none_permissions.Has(Permission::SET), PermissionLevel::NEUTRAL);
    ASSERT_EQ(none_permissions.Has(Permission::REMOVE), PermissionLevel::NEUTRAL);
  }

  // Test 9: Test GetPermissions with user's own permissions
  {
    // Grant user's own permissions
    user->permissions().Grant(Permission::INDEX);
    user->permissions().Grant(Permission::STATS);
    user->permissions().Deny(Permission::MATCH);
    user->permissions().Grant(Permission::CREATE);

    auto db1_permissions = user->GetPermissions("db1");
    EXPECT_FALSE(user->has_access("db1"));
    EXPECT_TRUE(user->HasAccess("db1"));
    EXPECT_EQ(db1_permissions.Has(Permission::INDEX), PermissionLevel::NEUTRAL);
    EXPECT_EQ(db1_permissions.Has(Permission::STATS), PermissionLevel::NEUTRAL);
    EXPECT_EQ(db1_permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
    EXPECT_EQ(db1_permissions.Has(Permission::CREATE), PermissionLevel::DENY);
    EXPECT_EQ(db1_permissions.Has(Permission::DELETE), PermissionLevel::NEUTRAL);
    EXPECT_EQ(db1_permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
    EXPECT_EQ(db1_permissions.Has(Permission::SET), PermissionLevel::NEUTRAL);
    EXPECT_EQ(db1_permissions.Has(Permission::REMOVE), PermissionLevel::NEUTRAL);

    auto db4_permissions = user->GetPermissions("db4");
    EXPECT_TRUE(user->has_access("db4"));
    EXPECT_TRUE(user->HasAccess("db4"));
    EXPECT_EQ(db4_permissions.Has(Permission::INDEX), PermissionLevel::GRANT);
    EXPECT_EQ(db4_permissions.Has(Permission::STATS), PermissionLevel::GRANT);
    EXPECT_EQ(db4_permissions.Has(Permission::MATCH), PermissionLevel::DENY);
    EXPECT_EQ(db4_permissions.Has(Permission::CREATE), PermissionLevel::GRANT);
    ASSERT_EQ(db4_permissions.Has(Permission::SET), PermissionLevel::GRANT);
    ASSERT_EQ(db4_permissions.Has(Permission::REMOVE), PermissionLevel::GRANT);

    auto none_permissions = user->GetPermissions("nonexistent");
    EXPECT_FALSE(user->has_access("nonexistent"));
    EXPECT_FALSE(user->HasAccess("nonexistent"));
    EXPECT_EQ(none_permissions.Has(Permission::INDEX), PermissionLevel::NEUTRAL);
    EXPECT_EQ(none_permissions.Has(Permission::STATS), PermissionLevel::NEUTRAL);
    EXPECT_EQ(none_permissions.Has(Permission::MATCH), PermissionLevel::NEUTRAL);
    EXPECT_EQ(none_permissions.Has(Permission::CREATE), PermissionLevel::NEUTRAL);
  }

  // Test 10: Test CanImpersonate with database filtering
  {
    // Create a target user to impersonate
    auto target_user = AddUser(*auth, "target_user");
    ASSERT_TRUE(target_user);

    // Grant impersonation permissions to roles
    role1->permissions().Grant(Permission::IMPERSONATE_USER);
    role2->permissions().Grant(Permission::IMPERSONATE_USER);
    role3->permissions().Grant(Permission::IMPERSONATE_USER);

    // Grant impersonation access to roles
    role1->GrantUserImp({*target_user});
    role2->GrantUserImp({*target_user});
    role3->GrantUserImp({*target_user});

    // Update storage
    auth->SaveRole(*role1);
    auth->SaveRole(*role2);
    auth->SaveRole(*role3);
    auth->SaveUser(*user);
    user = auth->GetUser("user");

    // Test CanImpersonate without database filter - should include all roles
    ASSERT_TRUE(user->CanImpersonate(*target_user));

    // Test CanImpersonate with db1 filter - should only include role1
    ASSERT_TRUE(user->CanImpersonate(*target_user, "db1"));

    // Test CanImpersonate with db2 filter - should only include role2
    ASSERT_TRUE(user->CanImpersonate(*target_user, "db2"));

    // Test CanImpersonate with db3 filter - should only include role3
    ASSERT_TRUE(user->CanImpersonate(*target_user, "db3"));

    // Test CanImpersonate with non-existent database - should fail
    ASSERT_FALSE(user->CanImpersonate(*target_user, "nonexistent"));

    // Test with role that denies impersonation
    role1->DenyUserImp({*target_user});
    auth->SaveRole(*role1);
    user = auth->GetUser("user");

    // Should still work for other databases
    ASSERT_TRUE(user->CanImpersonate(*target_user, "db2"));
    ASSERT_TRUE(user->CanImpersonate(*target_user, "db3"));

    // But should fail for db1 due to deny
    ASSERT_FALSE(user->CanImpersonate(*target_user, "db1"));
  }

  // Test 11: Test CanImpersonate with different permission levels
  {
    auto target_user = auth->GetUser("target_user");
    ASSERT_TRUE(target_user);
    // Create additional target users
    auto neutral_target_user = AddUser(*auth, "neutral_target_user");
    auto denied_target_user = AddUser(*auth, "denied_target_user");
    auto ungranted_target_user = AddUser(*auth, "ungranted_target_user");
    ASSERT_TRUE(neutral_target_user);
    ASSERT_TRUE(denied_target_user);
    ASSERT_TRUE(ungranted_target_user);

    // Set up different permission levels for each role:
    // role1: Grant impersonation permission and access to target_user
    // role2: Neutral impersonation permission (no explicit grant/deny)
    // role3: Deny impersonation permission for target_user
    role1->permissions().Grant(Permission::IMPERSONATE_USER);
    role1->GrantUserImp({*target_user});

    // role2 has no impersonation permissions set (neutral)
    role2->permissions().Revoke(Permission::IMPERSONATE_USER);
    role2->GrantUserImp({*neutral_target_user});

    role3->permissions().Deny(Permission::IMPERSONATE_USER);
    role3->GrantUserImp({*denied_target_user});

    // Update storage
    auth->SaveRole(*role1);
    auth->SaveRole(*role2);
    auth->SaveRole(*role3);
    auth->SaveUser(*user);
    user = auth->GetUser("user");

    // Test CanImpersonate with neutral permission - should fail
    ASSERT_FALSE(user->CanImpersonate(*neutral_target_user, "db2"));

    // Test CanImpersonate with denied permission - should fail
    ASSERT_FALSE(user->CanImpersonate(*denied_target_user, "db3"));

    // Test CanImpersonate with ungranted user - should fail
    ASSERT_FALSE(user->CanImpersonate(*ungranted_target_user, "db1"));
    ASSERT_FALSE(user->CanImpersonate(*ungranted_target_user, "db2"));
    ASSERT_FALSE(user->CanImpersonate(*ungranted_target_user, "db3"));
    ASSERT_FALSE(user->CanImpersonate(*ungranted_target_user));
  }

  // Test 12: Test CanImpersonate with role that changes from grant to neutral
  {
    auto target_user = auth->GetUser("target_user");
    ASSERT_TRUE(target_user);
    // Reset role1 to grant permission
    role1->permissions().Grant(Permission::IMPERSONATE_USER);
    role1->GrantUserImp({*target_user});
    auth->SaveRole(*role1);
    user = auth->GetUser("user");

    // Should work initially
    ASSERT_TRUE(user->CanImpersonate(*target_user, "db1"));

    // Remove impersonation permission (neutral)
    role1->permissions().Revoke(Permission::IMPERSONATE_USER);
    auth->SaveRole(*role1);
    user = auth->GetUser("user");

    // Should now fail due to neutral permission
    ASSERT_FALSE(user->CanImpersonate(*target_user, "db1"));
  }
}

TEST(RolesImpersonate, RequiresImpersonateUserPermission) {
  memgraph::license::global_license_checker.EnableTesting();

  User const target{"target"};
  auto const role = [&target](std::string const &name,
                              bool const lists_target,
                              std::optional<PermissionLevel> const level,
                              bool const denies_db = false) {
    Role role{name};
    if (denies_db) {
      role.db_access().Deny("db1");
    } else {
      role.db_access().Grant("db1");
    }
    if (lists_target) role.GrantUserImp({target});
    if (level == PermissionLevel::GRANT) role.permissions().Grant(Permission::IMPERSONATE_USER);
    if (level == PermissionLevel::DENY) role.permissions().Deny(Permission::IMPERSONATE_USER);
    return role;
  };
  auto const can_impersonate = [&target](std::unordered_set<Role> roles) {
    return Roles{std::move(roles)}.CanImpersonate(target, "db1");
  };

  EXPECT_TRUE(can_impersonate({role("role", true, PermissionLevel::GRANT)}));
  EXPECT_FALSE(can_impersonate({role("role", true, std::nullopt)}));
  EXPECT_FALSE(can_impersonate({role("role", true, PermissionLevel::DENY)}));
  EXPECT_TRUE(can_impersonate({role("grants", false, PermissionLevel::GRANT), role("lists", true, std::nullopt)}));
  EXPECT_FALSE(
      can_impersonate({role("grants", true, PermissionLevel::GRANT), role("denies", false, PermissionLevel::DENY)}));
  EXPECT_FALSE(can_impersonate(
      {role("grants", true, PermissionLevel::GRANT), role("denies_db", true, PermissionLevel::GRANT, true)}));
}

TEST(RolesFga, PerDatabaseRoleAssignmentScopesFga) {
  memgraph::license::global_license_checker.EnableTesting();

  Role role1{"role1"};
  role1.fine_grained_access_handler().label_permissions().Grant({"l1"}, FineGrainedPermission::READ);
  role1.db_access().Grant("db2");
  role1.db_access().Grant("db4");

  Role role2{"role2"};
  role2.fine_grained_access_handler().label_permissions().Grant({"l2"}, FineGrainedPermission::READ);
  role2.db_access().Grant("db3");
  role2.db_access().Grant("db4");

  User user{"test"};
  user.AddMultiTenantRole(role1, "db2");
  user.AddMultiTenantRole(role2, "db3");
  user.AddMultiTenantRole(role1, "db4");
  user.AddMultiTenantRole(role2, "db4");

  std::vector<std::string> const l1{"l1"};
  std::vector<std::string> const l2{"l2"};

  // db1: no roles assigned so all access denied
  {
    auto perms = user.GetFineGrainedAccessLabelPermissions("db1");
    ASSERT_EQ(perms.Has(l1, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(l2, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  // db2: role1 assigned, so l1 granted, l2 denied
  {
    auto perms = user.GetFineGrainedAccessLabelPermissions("db2");
    ASSERT_EQ(perms.Has(l1, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(perms.Has(l2, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  // db3: role2 assigned, so l2 granted, l1 denied
  {
    auto perms = user.GetFineGrainedAccessLabelPermissions("db3");
    ASSERT_EQ(perms.Has(l1, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(l2, FineGrainedPermission::READ), PermissionLevel::GRANT);
  }

  // db4: both roles assigned, so l1 and l2 granted
  {
    auto perms = user.GetFineGrainedAccessLabelPermissions("db4");
    ASSERT_EQ(perms.Has(l1, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(perms.Has(l2, FineGrainedPermission::READ), PermissionLevel::GRANT);
  }
}

TEST(RolesFga, GlobalRoleFgaIsFilteredByDatabase) {
  memgraph::license::global_license_checker.EnableTesting();

  Role role1{"role1"};
  role1.fine_grained_access_handler().label_permissions().Grant({"l1"}, FineGrainedPermission::READ);
  role1.db_access().Grant("db1");

  Role role2{"role2"};
  role2.fine_grained_access_handler().label_permissions().Grant({"l2"}, FineGrainedPermission::READ);
  role2.db_access().Grant("db2");

  User user{"test"};
  user.roles().AddRole(role1);
  user.roles().AddRole(role2);

  std::vector<std::string> const l1{"l1"};
  std::vector<std::string> const l2{"l2"};

  // db1: role1 applies so l1 granted, l2 denied
  {
    auto perms = user.GetFineGrainedAccessLabelPermissions("db1");
    ASSERT_EQ(perms.Has(l1, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(perms.Has(l2, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  // db2: role2 applies so l2 granted, l1 denied
  {
    auto perms = user.GetFineGrainedAccessLabelPermissions("db2");
    ASSERT_EQ(perms.Has(l1, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(l2, FineGrainedPermission::READ), PermissionLevel::GRANT);
  }
}

#endif  // MG_ENTERPRISE

TEST_F(AuthWithStorage, RoleManipulations) {
  {
    auto user1 = AddUser(*auth, "user1");
    ASSERT_TRUE(user1);
    auto role1 = auth->AddRole("role1");
    ASSERT_TRUE(role1);
    user1->ClearAllRoles();
    user1->AddRole(*role1);
    auth->SaveUser(*user1);

    auto user2 = AddUser(*auth, "user2");
    ASSERT_TRUE(user2);
    auto role2 = auth->AddRole("role2");
    ASSERT_TRUE(role2);
    user2->ClearAllRoles();
    user2->AddRole(*role2);
    auth->SaveUser(*user2);
  }

  {
    auto user1 = auth->GetUser("user1");
    ASSERT_TRUE(user1);
    const auto &roles = user1->roles();
    ASSERT_EQ(roles.size(), 1);
    ASSERT_EQ(roles.rolenames().front(), "role1");

    auto user2 = auth->GetUser("user2");
    ASSERT_TRUE(user2);
    const auto &roles2 = user2->roles();
    ASSERT_EQ(roles2.size(), 1);
    ASSERT_EQ(roles2.rolenames().front(), "role2");
  }

  {
    auto user1 = auth->GetUser("user1");
    ASSERT_TRUE(user1);
    user1->ClearAllRoles();
    auth->SaveUser(*user1);
  }
  ASSERT_TRUE(auth->RemoveRole("role1"));

  {
    auto user1 = auth->GetUser("user1");
    ASSERT_TRUE(user1);
    const auto &roles = user1->roles();
    ASSERT_EQ(roles.size(), 0);

    auto user2 = auth->GetUser("user2");
    ASSERT_TRUE(user2);
    const auto &roles2 = user2->roles();
    ASSERT_EQ(roles2.size(), 1);
    ASSERT_EQ(roles2.rolenames().front(), "role2");
  }

  {
    auto role1 = auth->AddRole("role1");
    ASSERT_TRUE(role1);
  }

  {
    auto user1 = auth->GetUser("user1");
    ASSERT_TRUE(user1);
    const auto &roles = user1->roles();
    ASSERT_EQ(roles.size(), 0);

    auto user2 = auth->GetUser("user2");
    ASSERT_TRUE(user2);
    const auto &roles2 = user2->roles();
    ASSERT_EQ(roles2.size(), 1);
    ASSERT_EQ(roles2.rolenames().front(), "role2");
  }

  {
    const auto all = auth->AllUsernames();
    for (const auto &user : all) std::cout << user << std::endl;
    auto users = auth->AllUsers();
    std::sort(users.begin(), users.end(), [](const User &a, const User &b) { return a.username() < b.username(); });
    ASSERT_EQ(users.size(), 2);
    ASSERT_EQ(users[0].username(), "user1");
    ASSERT_EQ(users[1].username(), "user2");
  }

  {
    auto roles = auth->AllRoles();
    std::sort(roles.begin(), roles.end(), [](const Role &a, const Role &b) { return a.rolename() < b.rolename(); });
    ASSERT_EQ(roles.size(), 2);
    ASSERT_EQ(roles[0].rolename(), "role1");
    ASSERT_EQ(roles[1].rolename(), "role2");
  }

  {
    auto users = auth->AllUsersForRole("role2");
    ASSERT_EQ(users.size(), 1);
    ASSERT_EQ(users[0].username(), "user2");
  }
}

TEST_F(AuthWithStorage, UserRoleLinkUnlink) {
  {
    auto user = AddUser(*auth, "user");
    ASSERT_TRUE(user);
    auto role = auth->AddRole("role");
    ASSERT_TRUE(role);
    user->ClearAllRoles();
    user->AddRole(*role);
    auth->SaveUser(*user);
  }

  {
    auto user = auth->GetUser("user");
    ASSERT_TRUE(user);
    const auto &roles = user->roles();
    ASSERT_EQ(roles.size(), 1);
    ASSERT_EQ(roles.rolenames().front(), "role");
  }

  {
    auto user = auth->GetUser("user");
    ASSERT_TRUE(user);
    user->ClearAllRoles();
    auth->SaveUser(*user);
  }

  {
    auto user = auth->GetUser("user");
    ASSERT_TRUE(user);
    ASSERT_EQ(user->roles().size(), 0);
  }
}

TEST_F(AuthWithStorage, UserPasswordCreation) {
  {
    auto user = AddUser(*auth, "test");
    ASSERT_TRUE(user);
    ASSERT_TRUE(Authenticate("test", "123"));
    ASSERT_TRUE(Authenticate("test", ""));
    ASSERT_TRUE(auth->RemoveUser(user->username()));
  }

  {
    auto user = AddUser(*auth, "test", "123");
    ASSERT_TRUE(user);
    ASSERT_TRUE(Authenticate("test", "123"));
    ASSERT_FALSE(Authenticate("test", "456"));
    ASSERT_TRUE(auth->RemoveUser(user->username()));
  }

  {
    auto user =
        AddUser(*auth, "test", "sha256:d74ff0ee8da3b9806b18c877dbf29bbde50b5bd8e4dad7a3a725000feb82e8f1" /* pass */);
    ASSERT_TRUE(user);
    ASSERT_TRUE(Authenticate("test", "pass"));
    ASSERT_FALSE(Authenticate("test", "word"));
    ASSERT_TRUE(auth->GetUser("test")->password_hash()->IsSalted());  // legacy hash upgraded on login
    ASSERT_TRUE(auth->RemoveUser(user->username()));
  }

  {
    auto user =
        AddUser(*auth, "test", "bcrypt:$2a$12$laGNZfDIHu3t6jGr4Xm9i.siwQ78xfEb2VgXNqNGBV8FEbpHgNiQS" /* pass */);
    ASSERT_TRUE(user);
    ASSERT_TRUE(Authenticate("test", "pass"));
    ASSERT_FALSE(Authenticate("test", "word"));
    ASSERT_TRUE(auth->RemoveUser(user->username()));
  }

  {
    auto user = AddUser(*auth,
                        "test",
                        "pbkdf2-sha256:600000:000102030405060708090a0b0c0d0e0f:"
                        "0f2f8ea738901d7afee33ef32d3a4358619f9f6e24a1f1b6a6ca81310858fcd7" /* hello */);
    ASSERT_TRUE(user);
    ASSERT_EQ(user->PasswordHashAlgo(), PasswordHashAlgorithm::PBKDF2_SHA256);
    ASSERT_TRUE(Authenticate("test", "hello"));
    ASSERT_FALSE(Authenticate("test", "hellp"));
    ASSERT_TRUE(auth->RemoveUser(user->username()));
  }
}

#ifndef MG_ENTERPRISE
TEST_F(AuthWithStorage, CommunityFirstUserHasAllPermissions) {
  memgraph::license::global_license_checker.DisableTesting();
  ASSERT_FALSE(memgraph::license::global_license_checker.IsEnterpriseValidFast());

  auto user = AddUser(*auth, "admin");
  ASSERT_TRUE(user);
  auth->InitialiseFirstUser(*user, nullptr);

  auto saved = auth->GetUser("admin");
  ASSERT_TRUE(saved);
  for (auto const permission : memgraph::auth::kPermissionsAll) {
    EXPECT_EQ(saved->permissions().Has(permission), memgraph::auth::PermissionLevel::GRANT);
  }
  EXPECT_EQ(saved->permissions().strong_denies(), 0);
}
#endif

TEST_F(AuthWithStorage, PasswordStrength) {
  const std::string kWeakRegex = ".+";
  // https://stackoverflow.com/questions/5142103/regex-to-validate-password-strength
  const std::string kStrongRegex =
      "^(?=.*[A-Z].*[A-Z])(?=.*[!@#$&*])(?=.*[0-9].*[0-9])(?=.*[a-z].*[a-z].*["
      "a-z]).{8,}$";

  const std::string kWeakPassword = "weak";
  const std::string kAlmostStrongPassword = "ThisPasswordMeetsAllButOneCriterion1234";
  const std::string kStrongPassword = "ThisIsAVeryStrongPassword123$";

  {
    ResetAuth(Auth::Config{std::string{memgraph::glue::kDefaultUserRoleRegex}, kWeakRegex, true});
    ASSERT_NO_THROW(auth->ValidatePassword(std::nullopt));
    ASSERT_NO_THROW(auth->ValidatePassword(kWeakPassword));
    ASSERT_NO_THROW(auth->ValidatePassword(kAlmostStrongPassword));
    ASSERT_NO_THROW(auth->ValidatePassword(kStrongPassword));
  }

  {
    ResetAuth(Auth::Config{std::string{memgraph::glue::kDefaultUserRoleRegex}, kWeakRegex, false});
    ASSERT_THROW(AddUser(*auth, "user2", std::nullopt), AuthException);
    ASSERT_TRUE(AddUser(*auth, "user2", kWeakPassword));
    ASSERT_NO_THROW(auth->ValidatePassword(kWeakPassword));
    ASSERT_NO_THROW(auth->ValidatePassword(kAlmostStrongPassword));
    ASSERT_NO_THROW(auth->ValidatePassword(kStrongPassword));
  }

  {
    ResetAuth(Auth::Config{std::string{memgraph::glue::kDefaultUserRoleRegex}, kStrongRegex, true});
    ASSERT_NO_THROW(auth->ValidatePassword(std::nullopt));
    ASSERT_THROW(auth->ValidatePassword(kWeakPassword), AuthException);
    ASSERT_THROW(auth->ValidatePassword(kAlmostStrongPassword), AuthException);
    ASSERT_NO_THROW(auth->ValidatePassword(kStrongPassword));
  }

  {
    ResetAuth(Auth::Config{std::string{memgraph::glue::kDefaultUserRoleRegex}, kStrongRegex, false});
    ASSERT_THROW(AddUser(*auth, "user4", std::nullopt);, AuthException);
    ASSERT_THROW(AddUser(*auth, "user4", kWeakPassword);, AuthException);
    ASSERT_THROW(AddUser(*auth, "user4", kAlmostStrongPassword);, AuthException);
    ASSERT_TRUE(AddUser(*auth, "user4", kStrongPassword));
    ASSERT_NO_THROW(auth->ValidatePassword(kStrongPassword));
  }
}

TEST(AuthWithoutStorage, Permissions) {
  Permissions permissions;
  ASSERT_EQ(permissions.grants(), 0);
  ASSERT_EQ(permissions.strong_denies(), 0);

  permissions.Grant(Permission::MATCH);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(permissions.grants(), std::to_underlying(Permission::MATCH));
  ASSERT_EQ(permissions.strong_denies(), 0);

  permissions.Revoke(Permission::MATCH);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::NEUTRAL);
  ASSERT_EQ(permissions.grants(), 0);
  ASSERT_EQ(permissions.strong_denies(), 0);

  permissions.Deny(Permission::MATCH);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::DENY);
  ASSERT_EQ(permissions.strong_denies(), std::to_underlying(Permission::MATCH));
  ASSERT_EQ(permissions.grants(), 0);

  permissions.Grant(Permission::MATCH);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(permissions.grants(), std::to_underlying(Permission::MATCH));
  ASSERT_EQ(permissions.strong_denies(), 0);

  permissions.Deny(Permission::CREATE);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(permissions.Has(Permission::CREATE), PermissionLevel::DENY);
  ASSERT_EQ(permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(permissions.grants(), std::to_underlying(Permission::MATCH));
  ASSERT_EQ(permissions.strong_denies(), std::to_underlying(Permission::CREATE));

  permissions.Grant(Permission::DELETE);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(permissions.Has(Permission::CREATE), PermissionLevel::DENY);
  ASSERT_EQ(permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(permissions.Has(Permission::DELETE), PermissionLevel::GRANT);
  ASSERT_EQ(permissions.grants(), std::to_underlying(Permission::MATCH) | std::to_underlying(Permission::DELETE));
  ASSERT_EQ(permissions.strong_denies(), std::to_underlying(Permission::CREATE));

  permissions.Revoke(Permission::DELETE);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(permissions.Has(Permission::CREATE), PermissionLevel::DENY);
  ASSERT_EQ(permissions.Has(Permission::MERGE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(permissions.Has(Permission::DELETE), PermissionLevel::NEUTRAL);
  ASSERT_EQ(permissions.grants(), std::to_underlying(Permission::MATCH));
  ASSERT_EQ(permissions.strong_denies(), std::to_underlying(Permission::CREATE));
}

TEST(AuthWithoutStorage, PermissionsMaskTest) {
  Permissions p1(0, 0);
  ASSERT_EQ(p1.grants(), 0);
  ASSERT_EQ(p1.strong_denies(), 0);

  Permissions p2(1, 0);
  ASSERT_EQ(p2.grants(), 1);
  ASSERT_EQ(p2.strong_denies(), 0);

  Permissions p3(1, 1);
  ASSERT_EQ(p3.grants(), 0);
  ASSERT_EQ(p3.strong_denies(), 1);

  Permissions p4(3, 2);
  ASSERT_EQ(p4.grants(), 1);
  ASSERT_EQ(p4.strong_denies(), 2);

  Permissions p5(1, 0, 1);
  ASSERT_EQ(p5.grants(), 1);
  ASSERT_EQ(p5.strong_denies(), 0);
  ASSERT_EQ(p5.weak_denies(), 1);
}

TEST(AuthWithoutStorage, PermissionsWeakDeny) {
  auto const match = std::to_underlying(Permission::MATCH);
  Permissions permissions;

  permissions.Deny(Permission::MATCH, DenyStrength::WEAK);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::DENY);
  ASSERT_EQ(permissions.strong_denies(), 0);
  ASSERT_EQ(permissions.weak_denies(), match);

  permissions.Deny(Permission::MATCH);
  ASSERT_EQ(permissions.strong_denies(), match);
  ASSERT_EQ(permissions.weak_denies(), 0);

  permissions.Deny(Permission::MATCH, DenyStrength::WEAK);
  ASSERT_EQ(permissions.strong_denies(), 0);
  ASSERT_EQ(permissions.weak_denies(), match);
  permissions.Grant(Permission::MATCH);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(permissions.weak_denies(), 0);

  permissions.Deny(Permission::MATCH, DenyStrength::WEAK);
  permissions.Revoke(Permission::MATCH);
  ASSERT_EQ(permissions.Has(Permission::MATCH), PermissionLevel::NEUTRAL);
  ASSERT_EQ(permissions.weak_denies(), 0);
}

TEST(AuthWithoutStorage, PermissionsMergeWeakDeny) {
  Permissions grant;
  grant.Grant(Permission::MATCH);
  Permissions weak;
  weak.Deny(Permission::MATCH, DenyStrength::WEAK);
  Permissions strong;
  strong.Deny(Permission::MATCH);

  ASSERT_EQ(Merge(weak, grant).Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(Merge(grant, weak).Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(Merge(weak, Permissions{}).Has(Permission::MATCH), PermissionLevel::DENY);
  ASSERT_EQ(Merge(strong, grant).Has(Permission::MATCH), PermissionLevel::DENY);
  ASSERT_EQ(Merge(Merge(weak, grant), strong).Has(Permission::MATCH), PermissionLevel::DENY);
  ASSERT_EQ(Merge(Merge(strong, grant), weak).Has(Permission::MATCH), PermissionLevel::DENY);
}

TEST(AuthWithoutStorage, PermissionsSerializeWeakDeny) {
  Permissions permissions;
  permissions.Deny(Permission::MATCH, DenyStrength::WEAK);
  permissions.Deny(Permission::CREATE);
  auto const loaded = Permissions::Deserialize(permissions.Serialize());
  ASSERT_EQ(loaded, permissions);
  ASSERT_EQ(loaded.weak_denies(), std::to_underlying(Permission::MATCH));

  auto json = permissions.Serialize();
  json.erase("weak_denies");
  ASSERT_EQ(Permissions::Deserialize(json).strong_denies(),
            std::to_underlying(Permission::MATCH) | std::to_underlying(Permission::CREATE));

  auto const legacy =
      Permissions::Deserialize({{"grants", uint64_t{0}}, {"denies", std::to_underlying(Permission::MATCH)}});
  ASSERT_EQ(legacy.weak_denies(), 0);
  ASSERT_EQ(legacy.Has(Permission::MATCH), PermissionLevel::DENY);

  auto const weak_only = Permissions::Deserialize(
      {{"grants", uint64_t{0}}, {"denies", uint64_t{0}}, {"weak_denies", std::to_underlying(Permission::MATCH)}});
  ASSERT_EQ(weak_only.Has(Permission::MATCH), PermissionLevel::DENY);

  ASSERT_THROW(Permissions::Deserialize({{"grants", uint64_t{0}}, {"denies", uint64_t{0}}, {"weak_denies", "MATCH"}}),
               AuthException);
}

TEST(AuthWithoutStorage, UserRolePermissionsWeakDeny) {
  Permissions weak;
  weak.Deny(Permission::MATCH, DenyStrength::WEAK);
  Permissions grant;
  grant.Grant(Permission::MATCH);

  User user_grant{"alice", std::nullopt, grant};
  user_grant.AddRole(Role{"engineer", weak});
  ASSERT_EQ(user_grant.GetPermissions().Has(Permission::MATCH), PermissionLevel::GRANT);

  User user_weak{"bob", std::nullopt, weak};
  user_weak.AddRole(Role{"hr", grant});
  ASSERT_EQ(user_weak.GetPermissions().Has(Permission::MATCH), PermissionLevel::GRANT);

  User user_roles{"carol"};
  user_roles.AddRole(Role{"engineer", weak});
  user_roles.AddRole(Role{"hr", grant});
  ASSERT_EQ(user_roles.GetPermissions().Has(Permission::MATCH), PermissionLevel::GRANT);

  Role worker{"worker", weak};
  worker.db_access().Grant("db1");
  worker.db_access().Grant("db2");
  Role ceo{"ceo", grant};
  ceo.db_access().Grant("db1");
  User user_scoped{"dave"};
  user_scoped.AddRole(worker);
  user_scoped.AddRole(ceo);
  ASSERT_EQ(user_scoped.GetPermissions("db1").Has(Permission::MATCH), PermissionLevel::GRANT);
  ASSERT_EQ(user_scoped.GetPermissions("db2").Has(Permission::MATCH), PermissionLevel::DENY);
}

#ifdef MG_ENTERPRISE
TEST(AuthWithoutStorage, FineGrainedAccessPermissions) {
  const std::string any_label = "AnyString";
  const std::string check_label = "Label";
  const std::string non_check_label = "OtherLabel";
  const std::string asterisk = "*";

  // @TODO these tests should use EXPECT_, not ASSERT_, so we can test
  // multiple things in once run.

  {
    FineGrainedAccessPermissions fga_permissions1, fga_permissions2;
    ASSERT_TRUE(fga_permissions1 == fga_permissions2);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    ASSERT_TRUE(fga_permissions.GetRules().empty());
    ASSERT_EQ(fga_permissions.GetGlobalGrants(), std::nullopt);
    ASSERT_EQ(fga_permissions.GetGlobalStrongDenies(), std::nullopt);

    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.Grant({any_label}, FineGrainedPermission::DELETE);

    ASSERT_EQ(fga_permissions.GetGlobalGrants(), std::nullopt);
    ASSERT_FALSE(fga_permissions.GetRules().empty());
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.GrantGlobal(FineGrainedPermission::CREATE);
    fga_permissions.GrantGlobal(FineGrainedPermission::READ);
    fga_permissions.GrantGlobal(kVertexLabelUpdatePermissions);
    fga_permissions.GrantGlobal(FineGrainedPermission::DELETE);

    ASSERT_EQ(fga_permissions.GetGlobalGrants(), static_cast<uint64_t>(kAllLabelPermissions));
    ASSERT_TRUE(fga_permissions.GetRules().empty());
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.GrantGlobal(FineGrainedPermission::CREATE);
    fga_permissions.GrantGlobal(FineGrainedPermission::READ);
    fga_permissions.GrantGlobal(kVertexLabelUpdatePermissions);
    fga_permissions.GrantGlobal(FineGrainedPermission::DELETE);

    // Test that revoking a label-specific permission doesn't affect global permissions
    fga_permissions.Revoke({any_label}, FineGrainedPermission::CREATE, MatchingMode::ANY);

    ASSERT_EQ(fga_permissions.GetGlobalGrants(), static_cast<uint64_t>(kAllLabelPermissions));
    ASSERT_TRUE(fga_permissions.GetRules().empty());
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.Grant({any_label}, FineGrainedPermission::DELETE);
    fga_permissions.Revoke({any_label}, FineGrainedPermission::DELETE, MatchingMode::ANY);

    ASSERT_EQ(fga_permissions.GetGlobalGrants(), std::nullopt);
    ASSERT_TRUE(fga_permissions.GetRules().empty());
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.Grant({any_label}, FineGrainedPermission::CREATE);
    fga_permissions.RevokeAll();

    ASSERT_EQ(fga_permissions.GetGlobalGrants(), std::nullopt);
    ASSERT_TRUE(fga_permissions.GetRules().empty());
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.GrantGlobal(FineGrainedPermission::CREATE);
    fga_permissions.GrantGlobal(kVertexLabelUpdatePermissions);

    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::CREATE), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.GrantGlobal(kVertexLabelUpdatePermissions);
    fga_permissions.GrantGlobal(FineGrainedPermission::CREATE);

    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::CREATE), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.GrantGlobal(FineGrainedPermission::READ);
    fga_permissions.Grant({check_label}, FineGrainedPermission::READ);
    fga_permissions.Grant({check_label}, kVertexLabelUpdatePermissions);

    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{non_check_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{non_check_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{non_check_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{non_check_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.Grant({check_label}, FineGrainedPermission::READ);
    fga_permissions.Grant({check_label}, kVertexLabelUpdatePermissions);
    fga_permissions.Grant({check_label}, FineGrainedPermission::DELETE);

    fga_permissions.Revoke({check_label}, kVertexLabelUpdatePermissions);

    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::DELETE), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.GrantGlobal(FineGrainedPermission::READ);
    fga_permissions.GrantGlobal(kVertexLabelUpdatePermissions);
    fga_permissions.GrantGlobal(FineGrainedPermission::CREATE);
    fga_permissions.GrantGlobal(FineGrainedPermission::DELETE);

    fga_permissions.RevokeGlobal(FineGrainedPermission::DELETE);

    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::CREATE), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{any_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.Grant({check_label}, FineGrainedPermission::READ);

    fga_permissions.Revoke({check_label}, FineGrainedPermission::READ);

    ASSERT_TRUE(fga_permissions.GetRules().empty());
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::READ), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.Grant({check_label}, FineGrainedPermission::READ);

    fga_permissions.Revoke({check_label}, kVertexLabelUpdatePermissions);

    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions;
    fga_permissions.Grant({check_label}, FineGrainedPermission::READ);
    fga_permissions.Grant({check_label}, kVertexLabelUpdatePermissions);
    fga_permissions.Grant({check_label}, FineGrainedPermission::DELETE);

    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::DELETE), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions.Has(std::array{check_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissions) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};
  std::vector<std::string> const other = {"Other"};

  // Default: no rules → NEUTRAL (no opinion)
  {
    PropertyAccessPermissions perms;
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  }

  // Explicit grant
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
    EXPECT_EQ(perms.Has(other, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  }

  // Explicit deny
  {
    PropertyAccessPermissions perms;
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  }

  // Wildcard grant, specific deny
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "*", PropertyPermissionType::READ);
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "salary", PropertyPermissionType::READ), PermissionLevel::GRANT);
  }

  // Wildcard deny, specific grant
  {
    PropertyAccessPermissions perms;
    perms.Deny({"Employee"}, "*", PropertyPermissionType::READ);
    perms.Grant({"Employee"}, "name", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  }

  // Revoke removes the rule, falls back to wildcard
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "*", PropertyPermissionType::READ);
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  }

  // Revoke on nonexistent entity/property is a no-op
  {
    PropertyAccessPermissions perms;
    perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_TRUE(perms.GetRules().empty());
  }

  // Revoke last property removes entity entry
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_TRUE(perms.GetRules().empty());
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsRevokeWildcardKeepsNamedRecords) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};

  PropertyAccessPermissions perms;
  perms.Grant({"Employee"}, "*", PropertyPermissionType::READ);
  perms.Grant({"Employee"}, "*", PropertyPermissionType::WRITE);
  perms.Grant({"Employee"}, "name", PropertyPermissionType::READ);
  perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
  perms.Revoke({"Employee"}, "*", PropertyPermissionType::READ);
  EXPECT_EQ(perms.Has(emp, "age", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  EXPECT_EQ(perms.Has(emp, "age", PropertyPermissionType::WRITE), PermissionLevel::GRANT);

  perms.Revoke({"Employee"}, "name", PropertyPermissionType::READ);
  perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::READ);
  perms.Revoke({"Employee"}, "*", PropertyPermissionType::WRITE);
  EXPECT_TRUE(perms.GetRules().empty());
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsGrantWildcardKeepsNamedRecords) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};

  PropertyAccessPermissions perms;
  perms.Grant({"Employee"}, "name", PropertyPermissionType::READ);
  perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);

  perms.Grant({"Employee"}, "*", PropertyPermissionType::READ);
  auto const &rules = perms.GetRules();
  ASSERT_EQ(rules.size(), 1);
  EXPECT_EQ(rules[0].properties.size(), 3);
  EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(perms.Has(emp, "salary", PropertyPermissionType::READ), PermissionLevel::GRANT);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsDenyWildcardKeepsNamedRecords) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};

  PropertyAccessPermissions perms;
  perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
  perms.Grant({"Employee"}, "name", PropertyPermissionType::READ);

  perms.Deny({"Employee"}, "*", PropertyPermissionType::READ);
  auto const &rules = perms.GetRules();
  ASSERT_EQ(rules.size(), 1);
  EXPECT_EQ(rules[0].properties.size(), 3);
  EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  EXPECT_EQ(perms.Has(emp, "salary", PropertyPermissionType::READ), PermissionLevel::DENY);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsWildcardDenyOrderDoesNotMatter) {
  using memgraph::auth::Merge;
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};

  PropertyAccessPermissions other;
  other.Grant({"Employee"}, "salary", PropertyPermissionType::READ);

  PropertyAccessPermissions named_first;
  named_first.Deny({"Employee"}, "salary", PropertyPermissionType::READ);
  named_first.Deny({"Employee"}, "*", PropertyPermissionType::READ);

  PropertyAccessPermissions wildcard_first;
  wildcard_first.Deny({"Employee"}, "*", PropertyPermissionType::READ);
  wildcard_first.Deny({"Employee"}, "salary", PropertyPermissionType::READ);

  EXPECT_EQ(Merge(named_first, other).Has(emp, "salary", PropertyPermissionType::READ), PermissionLevel::DENY);
  EXPECT_EQ(Merge(wildcard_first, other).Has(emp, "salary", PropertyPermissionType::READ), PermissionLevel::DENY);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsRevokeGlobalWildcardKeepsNamedRecords) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;

  PropertyAccessPermissions perms;
  perms.GrantGlobal("*", PropertyPermissionType::READ);
  perms.GrantGlobal("*", PropertyPermissionType::WRITE);
  perms.GrantGlobal("name", PropertyPermissionType::READ);
  perms.DenyGlobal("ssn", PropertyPermissionType::READ);
  perms.RevokeGlobal("*", PropertyPermissionType::READ);
  EXPECT_EQ(perms.HasGlobal("age", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  EXPECT_EQ(perms.HasGlobal("name", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(perms.HasGlobal("ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  EXPECT_EQ(perms.HasGlobal("age", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsDenyWildcardPreservesNamedDenyOnOtherBit) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};

  PropertyAccessPermissions perms;
  perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);

  perms.Deny({"Employee"}, "*", PropertyPermissionType::WRITE);
  EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::DENY);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsGrantWildcardPreservesNamedGrantOnOtherBit) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};

  PropertyAccessPermissions perms;
  perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);

  perms.Grant({"Employee"}, "*", PropertyPermissionType::WRITE);
  EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsMatchingAny) {
  using memgraph::auth::MatchingMode;
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;

  PropertyAccessPermissions perms;
  perms.Grant({"A", "B"}, "ssn", memgraph::auth::PropertyPermissionType::READ, MatchingMode::ANY);

  // Node with just :A matches (ANY = at least one label in the rule)
  EXPECT_EQ(perms.Has(std::vector<std::string>{"A"}, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  // Node with just :B matches
  EXPECT_EQ(perms.Has(std::vector<std::string>{"B"}, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  // Node with :A, :B matches
  EXPECT_EQ(perms.Has(std::vector<std::string>{"A", "B"}, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  // Node with :C does not match
  EXPECT_EQ(perms.Has(std::vector<std::string>{"C"}, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  // Node with :A, :C matches (A is in the rule)
  EXPECT_EQ(perms.Has(std::vector<std::string>{"A", "C"}, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsMatchingExactly) {
  using memgraph::auth::MatchingMode;
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;

  PropertyAccessPermissions perms;
  perms.Grant({"A", "B"}, "ssn", memgraph::auth::PropertyPermissionType::READ, MatchingMode::EXACTLY);

  // Node with just :A does NOT match (EXACTLY requires all labels in the rule, same count)
  EXPECT_EQ(perms.Has(std::vector<std::string>{"A"}, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  // Node with just :B does NOT match
  EXPECT_EQ(perms.Has(std::vector<std::string>{"B"}, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  // Node with :A, :B matches exactly
  EXPECT_EQ(perms.Has(std::vector<std::string>{"A", "B"}, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  // Node with :A, :B, :C does NOT match (extra label)
  EXPECT_EQ(perms.Has(std::vector<std::string>{"A", "B", "C"}, "ssn", PropertyPermissionType::READ),
            PermissionLevel::NEUTRAL);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsMatchingExactlyDenyOverridesAny) {
  using memgraph::auth::MatchingMode;
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;

  PropertyAccessPermissions perms;
  perms.Grant({"A"}, "ssn", memgraph::auth::PropertyPermissionType::READ, MatchingMode::ANY);
  perms.Deny({"A", "B"}, "ssn", memgraph::auth::PropertyPermissionType::READ, MatchingMode::EXACTLY);

  // Node :A only — ANY rule grants, EXACTLY rule doesn't match → GRANT
  EXPECT_EQ(perms.Has(std::vector<std::string>{"A"}, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  // Node :A, :B — ANY rule grants, EXACTLY rule denies → DENY wins
  EXPECT_EQ(perms.Has(std::vector<std::string>{"A", "B"}, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsDeserializeEmpty) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;

  std::vector<std::string> const emp = {"Employee"};

  // Empty object → no rules
  auto perms = PropertyAccessPermissions::Deserialize(nlohmann::json::object());
  EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);

  // Non-object → no rules
  auto perms2 = PropertyAccessPermissions::Deserialize(nlohmann::json(42));
  EXPECT_EQ(perms2.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
}

TEST(AuthWithoutStorage, PropertyAccessHandlerSerializeRoundtrip) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessHandler;
  std::vector<std::string> const emp = {"Employee"};
  std::vector<std::string> const paid = {"PAID"};

  PropertyAccessHandler handler;
  handler.label_properties().Grant({"Employee"}, "*", PropertyPermissionType::READ);
  handler.label_properties().Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
  handler.edge_type_properties().Grant({"PAID"}, "amount", PropertyPermissionType::READ);

  auto json = handler.Serialize();
  auto deserialized = PropertyAccessHandler::Deserialize(json);

  EXPECT_EQ(deserialized.label_properties().Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  EXPECT_EQ(deserialized.label_properties().Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(deserialized.edge_type_properties().Has(paid, "amount", PropertyPermissionType::READ),
            PermissionLevel::GRANT);
  EXPECT_EQ(handler, deserialized);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsSerializeWeakDeny) {
  auto const read = PropertyPermissionType::READ;
  PropertyAccessPermissions perms;
  perms.Deny({"Employee"}, "salary", read, MatchingMode::ANY, DenyStrength::WEAK);
  perms.DenyGlobal("amount", read, DenyStrength::WEAK);
  EXPECT_EQ(PropertyAccessPermissions::Deserialize(perms.Serialize()), perms);

  auto json = perms.Serialize();
  json["global"]["amount"].erase("weak_denies");
  json["rules"][0]["properties"]["salary"].erase("weak_denies");
  auto const legacy = PropertyAccessPermissions::Deserialize(json);
  EXPECT_EQ(legacy.GetGlobalRules().at("amount").weak_denies, PropertyPermissionType::NONE);
  EXPECT_EQ(legacy.GetRules()[0].properties.at("salary").weak_denies, PropertyPermissionType::NONE);
  EXPECT_EQ(legacy.GetGlobalRules().at("amount").strong_denies, read);
  EXPECT_EQ(legacy.GetRules()[0].properties.at("salary").strong_denies, read);
}

TEST(AuthWithoutStorage, PropertyAccessHandlerDeserializeMissingKey) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessHandler;

  std::vector<std::string> const emp = {"Employee"};
  std::vector<std::string> const paid = {"PAID"};

  // Old format with no property access key → default empty handler
  auto handler = PropertyAccessHandler::Deserialize(nlohmann::json::object());
  EXPECT_EQ(handler.label_properties().Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  EXPECT_EQ(handler.edge_type_properties().Has(paid, "amount", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsMerge) {
  using memgraph::auth::Merge;
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};

  // DENY in second overrides GRANT in first
  {
    PropertyAccessPermissions first;
    first.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    PropertyAccessPermissions second;
    second.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  }

  // GRANT in second does NOT override DENY in first
  {
    PropertyAccessPermissions first;
    first.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    PropertyAccessPermissions second;
    second.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  }

  // GRANT in second fills NEUTRAL in first
  {
    PropertyAccessPermissions first;
    PropertyAccessPermissions second;
    second.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  }

  // Merge with empty is identity
  {
    PropertyAccessPermissions first;
    first.Grant({"Employee"}, "name", PropertyPermissionType::READ);
    first.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    PropertyAccessPermissions second;
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  }

  // Wildcard in first, specific DENY in second
  {
    PropertyAccessPermissions first;
    first.Grant({"Employee"}, "*", PropertyPermissionType::READ);
    PropertyAccessPermissions second;
    second.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(merged.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
  }

  // Merge must be commutative for global deny + per-entity grant
  {
    PropertyAccessPermissions global_deny;
    global_deny.DenyGlobal("ssn", PropertyPermissionType::READ);
    PropertyAccessPermissions entity_grant;
    entity_grant.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);

    EXPECT_EQ(Merge(global_deny, entity_grant), Merge(entity_grant, global_deny));
  }

  // Merge must be commutative for global grant + per-entity deny
  {
    PropertyAccessPermissions global_grant;
    global_grant.GrantGlobal("ssn", PropertyPermissionType::READ);
    PropertyAccessPermissions entity_deny;
    entity_deny.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);

    EXPECT_EQ(Merge(global_grant, entity_deny), Merge(entity_deny, global_grant));
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsReadWriteIndependence) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  using memgraph::auth::PropertyPermissionType;
  std::vector<std::string> const emp = {"Employee"};

  // Grant READ only — WRITE stays NEUTRAL
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::NEUTRAL);
  }

  // Grant WRITE only — READ stays NEUTRAL
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  }

  // Grant both READ and WRITE
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  }

  // Deny READ only — WRITE stays NEUTRAL
  {
    PropertyAccessPermissions perms;
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::NEUTRAL);
  }

  // Deny WRITE only — READ stays NEUTRAL
  {
    PropertyAccessPermissions perms;
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::DENY);
  }

  // Grant READ, Deny WRITE on same property
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::DENY);
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsReadWriteWildcard) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  using memgraph::auth::PropertyPermissionType;
  std::vector<std::string> const emp = {"Employee"};

  // Wildcard READ grant, specific WRITE deny
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "*", PropertyPermissionType::READ);
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::DENY);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::WRITE), PermissionLevel::NEUTRAL);
  }

  // Wildcard WRITE grant, specific READ deny
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "*", PropertyPermissionType::WRITE);
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  }

  // Wildcard grant both, specific deny READ
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "*", PropertyPermissionType::READ);
    perms.Grant({"Employee"}, "*", PropertyPermissionType::WRITE);
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsReadWriteRevoke) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  using memgraph::auth::PropertyPermissionType;
  std::vector<std::string> const emp = {"Employee"};

  // Revoke READ leaves WRITE intact
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  }

  // Revoke WRITE leaves READ intact
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::NEUTRAL);
  }

  // Revoke both removes the entry entirely
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    EXPECT_TRUE(perms.GetRules().empty());
  }

  // Revoke READ with wildcard fallback
  {
    PropertyAccessPermissions perms;
    perms.Grant({"Employee"}, "*", PropertyPermissionType::READ);
    perms.Grant({"Employee"}, "*", PropertyPermissionType::WRITE);
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    perms.Revoke({"Employee"}, "ssn", PropertyPermissionType::READ);
    // After revoking specific READ deny, falls back to wildcard READ grant
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsReadWriteSerializeRoundtrip) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  using memgraph::auth::PropertyPermissionType;
  std::vector<std::string> const emp = {"Employee"};
  std::vector<std::string> const paid = {"PAID"};

  PropertyAccessPermissions perms;
  perms.Grant({"Employee"}, "*", PropertyPermissionType::READ);
  perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
  perms.Grant({"Employee"}, "salary", PropertyPermissionType::WRITE);
  perms.Grant({"PAID"}, "amount", PropertyPermissionType::READ);
  perms.Grant({"PAID"}, "amount", PropertyPermissionType::WRITE);

  auto json = perms.Serialize();
  auto deserialized = PropertyAccessPermissions::Deserialize(json);

  EXPECT_EQ(deserialized.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  EXPECT_EQ(deserialized.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::NEUTRAL);
  EXPECT_EQ(deserialized.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(deserialized.Has(emp, "salary", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(deserialized.Has(emp, "salary", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  EXPECT_EQ(deserialized.Has(paid, "amount", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(deserialized.Has(paid, "amount", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  EXPECT_EQ(perms, deserialized);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsReadWriteMerge) {
  using memgraph::auth::Merge;
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  using memgraph::auth::PropertyPermissionType;
  std::vector<std::string> const emp = {"Employee"};

  // DENY READ in second overrides GRANT READ in first; WRITE unaffected
  {
    PropertyAccessPermissions first;
    first.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    first.Grant({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    PropertyAccessPermissions second;
    second.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  }

  // DENY WRITE in second overrides GRANT WRITE in first; READ unaffected
  {
    PropertyAccessPermissions first;
    first.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    first.Grant({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    PropertyAccessPermissions second;
    second.Deny({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::DENY);
  }

  // GRANT WRITE in second fills NEUTRAL WRITE in first
  {
    PropertyAccessPermissions first;
    first.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    PropertyAccessPermissions second;
    second.Grant({"Employee"}, "ssn", PropertyPermissionType::WRITE);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
  }

  // GRANT READ in second does NOT override DENY READ in first
  {
    PropertyAccessPermissions first;
    first.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    PropertyAccessPermissions second;
    second.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsGlobalEntity) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};
  std::vector<std::string> const person = {"Person"};

  // Global grant applies to any entity
  {
    PropertyAccessPermissions perms;
    perms.GrantGlobal("name", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(person, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  }

  // Global wildcard grant: all properties on all entities
  {
    PropertyAccessPermissions perms;
    perms.GrantGlobal("*", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(person, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  }

  // Global deny overrides global grant (specific property beats wildcard)
  {
    PropertyAccessPermissions perms;
    perms.GrantGlobal("*", PropertyPermissionType::READ);
    perms.DenyGlobal("ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(perms.Has(person, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  }

  // Per-entity rules override global rules
  {
    PropertyAccessPermissions perms;
    perms.GrantGlobal("*", PropertyPermissionType::READ);
    perms.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(person, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
  }

  // Per-entity rules take precedence: entity grant overrides global deny
  {
    PropertyAccessPermissions perms;
    perms.DenyGlobal("ssn", PropertyPermissionType::READ);
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(perms.Has(person, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  }

  // No entity rules and no global rules → NEUTRAL
  {
    PropertyAccessPermissions perms;
    perms.GrantGlobal("name", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  }

  // Revoke global
  {
    PropertyAccessPermissions perms;
    perms.GrantGlobal("*", PropertyPermissionType::READ);
    perms.RevokeGlobal("*", PropertyPermissionType::READ);
    EXPECT_EQ(perms.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::NEUTRAL);
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsGlobalEntityMerge) {
  using memgraph::auth::Merge;
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyAccessPermissions;
  std::vector<std::string> const emp = {"Employee"};
  std::vector<std::string> const person = {"Person"};

  // First has global grant, second has global deny on specific property
  {
    PropertyAccessPermissions first;
    first.GrantGlobal("*", PropertyPermissionType::READ);
    PropertyAccessPermissions second;
    second.DenyGlobal("ssn", PropertyPermissionType::READ);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
  }

  // Merge global with per-entity
  {
    PropertyAccessPermissions first;
    first.GrantGlobal("*", PropertyPermissionType::READ);
    PropertyAccessPermissions second;
    second.Deny({"Employee"}, "ssn", PropertyPermissionType::READ);
    auto merged = Merge(first, second);
    EXPECT_EQ(merged.Has(emp, "ssn", PropertyPermissionType::READ), PermissionLevel::DENY);
    EXPECT_EQ(merged.Has(person, "name", PropertyPermissionType::READ), PermissionLevel::GRANT);
  }
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsWeakDeny) {
  std::vector<std::string> const emp = {"Employee"};
  auto const read = PropertyPermissionType::READ;

  PropertyAccessPermissions weak;
  weak.Deny({"Employee"}, "salary", read, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(weak.Has(emp, "salary", read), PermissionLevel::DENY);

  PropertyAccessPermissions grant;
  grant.Grant({"Employee"}, "salary", read);
  EXPECT_EQ(Merge(weak, grant).Has(emp, "salary", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(grant, weak).Has(emp, "salary", read), PermissionLevel::GRANT);

  PropertyAccessPermissions strong;
  strong.Deny({"Employee"}, "salary", read);
  EXPECT_EQ(Merge(Merge(weak, grant), strong).Has(emp, "salary", read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(strong, Merge(weak, grant)).Has(emp, "salary", read), PermissionLevel::DENY);

  PropertyAccessPermissions other_rule;
  other_rule.Grant({"Employee", "Contractor"}, "salary", read);
  EXPECT_EQ(Merge(weak, other_rule).Has(emp, "salary", read), PermissionLevel::GRANT);

  PropertyAccessPermissions wildcard;
  wildcard.Grant({"Employee"}, "*", read);
  auto const with_wildcard = Merge(weak, wildcard);
  EXPECT_EQ(with_wildcard.Has(emp, "salary", read), PermissionLevel::DENY);
  EXPECT_EQ(with_wildcard.Has(emp, "name", read), PermissionLevel::GRANT);

  PropertyAccessPermissions regranted = weak;
  regranted.Grant({"Employee"}, "salary", read);
  EXPECT_EQ(regranted, grant);

  PropertyAccessPermissions weakened = strong;
  weakened.Deny({"Employee"}, "salary", read, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(weakened, weak);
  PropertyAccessPermissions strengthened = weak;
  strengthened.Deny({"Employee"}, "salary", read);
  EXPECT_EQ(strengthened, strong);

  PropertyAccessPermissions weak_wildcard_after_strong = strong;
  weak_wildcard_after_strong.Deny({"Employee"}, "*", read, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(Merge(weak_wildcard_after_strong, grant).Has(emp, "salary", read), PermissionLevel::DENY);

  PropertyAccessPermissions weak_wildcard;
  weak_wildcard.Deny({"Employee"}, "*", read, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(Merge(weak_wildcard, wildcard).Has(emp, "name", read), PermissionLevel::GRANT);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsGlobalWeakDeny) {
  std::vector<std::string> const emp = {"Employee"};
  auto const read = PropertyPermissionType::READ;

  PropertyAccessPermissions weak;
  weak.DenyGlobal("salary", read, DenyStrength::WEAK);
  EXPECT_EQ(weak.Has(emp, "salary", read), PermissionLevel::DENY);

  PropertyAccessPermissions grant;
  grant.GrantGlobal("salary", read);
  EXPECT_EQ(Merge(weak, grant).Has(emp, "salary", read), PermissionLevel::GRANT);

  PropertyAccessPermissions strong;
  strong.DenyGlobal("salary", read);
  EXPECT_EQ(Merge(Merge(weak, grant), strong).Has(emp, "salary", read), PermissionLevel::DENY);

  PropertyAccessPermissions regranted = weak;
  regranted.GrantGlobal("salary", read);
  EXPECT_EQ(regranted, grant);
}

TEST(AuthWithoutStorage, UserPropertyPermissionsWeakDeny) {
  std::vector<std::string> const emp = {"Employee"};
  auto const read = PropertyPermissionType::READ;

  Role worker{"worker"};
  worker.db_access().Grant("db1");
  worker.db_access().Grant("db2");
  worker.property_access_handler().label_properties().Deny(
      {"Employee"}, "salary", read, MatchingMode::ANY, DenyStrength::WEAK);
  Role ceo{"ceo"};
  ceo.db_access().Grant("db1");
  ceo.property_access_handler().label_properties().Grant({"Employee"}, "salary", read);

  User user_roles{"alice"};
  user_roles.AddRole(worker);
  user_roles.AddRole(ceo);
  EXPECT_EQ(user_roles.GetPropertyLabelPermissions("db1").Has(emp, "salary", read), PermissionLevel::GRANT);
  EXPECT_EQ(user_roles.GetPropertyLabelPermissions("db2").Has(emp, "salary", read), PermissionLevel::DENY);

  User user_grant{"bob"};
  user_grant.property_access_handler().label_properties().Grant({"Employee"}, "salary", read);
  user_grant.AddRole(worker);
  EXPECT_EQ(user_grant.GetPropertyLabelPermissions("db2").Has(emp, "salary", read), PermissionLevel::GRANT);

  User user_other_rule{"carol"};
  user_other_rule.property_access_handler().label_properties().Grant({"Employee", "Contractor"}, "salary", read);
  user_other_rule.AddRole(worker);
  EXPECT_EQ(user_other_rule.GetPropertyLabelPermissions("db2").Has(emp, "salary", read), PermissionLevel::GRANT);
}

// A user's weak deny meets each role in turn, never all roles merged first.
TEST(AuthWithoutStorage, UserPropertyPermissionsFoldEachRoleIntoTheUser) {
  memgraph::license::global_license_checker.EnableTesting();
  auto const read = PropertyPermissionType::READ;
  auto const role = [](std::string name) {
    Role role{std::move(name)};
    role.db_access().Grant("db1");
    return role;
  };

  User weak_c{"weak_c"};
  weak_c.property_access_handler().label_properties().Deny({"C"}, "name", read, MatchingMode::ANY, DenyStrength::WEAK);
  auto grants_c = role("grants_c");
  grants_c.property_access_handler().label_properties().Grant({"C"}, "name", read);
  grants_c.property_access_handler().label_properties().Deny({"A"}, "*", read);
  auto grants_a = role("grants_a");
  grants_a.property_access_handler().label_properties().Grant({"A"}, "name", read);
  weak_c.AddRole(grants_c);
  weak_c.AddRole(grants_a);
  EXPECT_EQ(weak_c.GetPropertyLabelPermissions("db1").Has(std::vector<std::string>{"A", "C"}, "name", read),
            PermissionLevel::DENY);

  User weak_b{"weak_b"};
  weak_b.property_access_handler().label_properties().Deny({"B"}, "*", read, MatchingMode::ANY, DenyStrength::WEAK);
  weak_b.property_access_handler().label_properties().Grant({"A"}, "name", read);
  auto denies_a = role("denies_a");
  denies_a.property_access_handler().label_properties().Deny({"A"}, "*", read);
  auto grants_b = role("grants_b");
  grants_b.property_access_handler().label_properties().Grant({"B"}, "*", read);
  weak_b.AddRole(denies_a);
  weak_b.AddRole(grants_b);
  EXPECT_EQ(weak_b.GetPropertyLabelPermissions("db1").Has(std::vector<std::string>{"A", "B"}, "name", read),
            PermissionLevel::GRANT);
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsWeakDenyOverriddenOnOtherMatchingRule) {
  std::vector<std::string> const a = {"A"};
  std::vector<std::string> const ab = {"A", "B"};
  std::vector<std::string> const b = {"B"};
  auto const read = PropertyPermissionType::READ;

  PropertyAccessPermissions weak;
  weak.Deny({"A", "B"}, "foo", read, MatchingMode::ANY, DenyStrength::WEAK);
  PropertyAccessPermissions grant;
  grant.Grant({"A"}, "foo", read);
  auto const merged = Merge(weak, grant);
  EXPECT_EQ(merged.Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(merged.Has(ab, "foo", read), PermissionLevel::DENY);
  EXPECT_EQ(merged.Has(b, "foo", read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(grant, weak).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(Merge(weak, PropertyAccessPermissions{}), grant).Has(a, "foo", read), PermissionLevel::GRANT);

  PropertyAccessPermissions exactly;
  exactly.Grant({"A"}, "foo", read, MatchingMode::EXACTLY);
  EXPECT_EQ(Merge(weak, exactly).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak, exactly).Has(ab, "foo", read), PermissionLevel::DENY);

  PropertyAccessPermissions self = weak;
  self.Grant({"A"}, "foo", read);
  EXPECT_EQ(self.Has(a, "foo", read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(self, PropertyAccessPermissions{}).Has(a, "foo", read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(self, grant).Has(a, "foo", read), PermissionLevel::GRANT);

  PropertyAccessPermissions wildcard;
  wildcard.Grant({"A"}, "*", read);
  EXPECT_EQ(Merge(weak, wildcard).Has(a, "foo", read), PermissionLevel::DENY);

  PropertyAccessPermissions weak_wildcard;
  weak_wildcard.Deny({"A", "B"}, "*", read, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(Merge(weak_wildcard, grant).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak_wildcard, wildcard).Has(a, "foo", read), PermissionLevel::GRANT);

  PropertyAccessPermissions global;
  global.GrantGlobal("foo", read);
  EXPECT_EQ(Merge(weak, global).Has(a, "foo", read), PermissionLevel::DENY);

  PropertyAccessPermissions strong;
  strong.Deny({"A"}, "foo", read);
  EXPECT_EQ(Merge(Merge(weak, grant), strong).Has(a, "foo", read), PermissionLevel::DENY);

  EXPECT_EQ(merged.Has(std::vector<std::string>{"A", "C"}, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(merged.Has(std::vector<std::string>{"A", "B", "C"}, "foo", read), PermissionLevel::DENY);

  PropertyAccessPermissions strong_wildcard;
  strong_wildcard.Deny({"A"}, "*", read);
  PropertyAccessPermissions weak_a;
  weak_a.Deny({"A"}, "foo", read, MatchingMode::ANY, DenyStrength::WEAK);
  PropertyAccessPermissions grant_ab;
  grant_ab.Grant({"A", "B"}, "foo", read);
  EXPECT_EQ(Merge(strong_wildcard, grant_ab).Has(a, "foo", read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(Merge(strong_wildcard, grant_ab), weak_a).Has(a, "foo", read), PermissionLevel::DENY);

  EXPECT_EQ(Merge(grant, strong_wildcard).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(Merge(grant, strong_wildcard), weak_a).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(Merge(grant, weak_a), strong_wildcard).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(Merge(strong_wildcard, weak_a), grant).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(grant, Merge(strong_wildcard, weak_a)).Has(a, "foo", read), PermissionLevel::GRANT);

  PropertyAccessPermissions crossed_a;
  crossed_a.Grant({"A"}, "foo", read);
  crossed_a.Deny({"B"}, "foo", read, MatchingMode::ANY, DenyStrength::WEAK);
  PropertyAccessPermissions crossed_b;
  crossed_b.Grant({"B"}, "foo", read);
  crossed_b.Deny({"A"}, "foo", read, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(Merge(crossed_a, crossed_b).Has(ab, "foo", read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(crossed_a, crossed_b).Has(a, "foo", read), PermissionLevel::GRANT);

  PropertyAccessPermissions clone;
  clone.Deny({"A", "B"}, "foo", read, MatchingMode::EXACTLY, DenyStrength::WEAK);
  clone.Grant({"A"}, "foo", read);
  clone.Grant({"B"}, "foo", read);
  EXPECT_EQ(Merge(clone, clone).Has(ab, "foo", read), PermissionLevel::DENY);

  PropertyAccessPermissions named_weak_under_wildcard;
  named_weak_under_wildcard.Grant({"A"}, "*", read);
  named_weak_under_wildcard.Deny({"A"}, "foo", read, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(Merge(weak_wildcard, named_weak_under_wildcard).Has(a, "foo", read), PermissionLevel::DENY);

  PropertyAccessPermissions wildcard_denying_other;
  wildcard_denying_other.Grant({"A"}, "*", read);
  wildcard_denying_other.Deny({"A"}, "bar", read);
  EXPECT_EQ(Merge(weak_wildcard, wildcard_denying_other).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak_wildcard, wildcard_denying_other).Has(a, "bar", read), PermissionLevel::DENY);

  auto const write = PropertyPermissionType::WRITE;
  PropertyAccessPermissions weak_read_write;
  weak_read_write.Deny({"A", "B"}, "foo", read | write, MatchingMode::ANY, DenyStrength::WEAK);
  PropertyAccessPermissions grant_read_weak_write;
  grant_read_weak_write.Grant({"A"}, "foo", read);
  grant_read_weak_write.Deny({"A"}, "foo", write, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(Merge(weak_read_write, grant_read_weak_write).Has(a, "foo", read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak_read_write, grant_read_weak_write).Has(a, "foo", read | write), PermissionLevel::DENY);

  EXPECT_NE(self, Merge(weak, grant));
}

TEST(AuthWithoutStorage, PropertyAccessPermissionsHasUnrestrictedAccess) {
  using memgraph::auth::PropertyAccessPermissions;
  using memgraph::auth::PropertyPermissionType;

  {
    // Empty rules and empty global means not configured
    PropertyAccessPermissions perms;
    EXPECT_FALSE(perms.HasUnrestrictedAccess());
  }
  {
    // Global * with READ+WRITE, no denies means unrestricted
    PropertyAccessPermissions perms;
    perms.GrantGlobal("*", kAllPropertyPermissionTypes);
    EXPECT_TRUE(perms.HasUnrestrictedAccess());
  }
  {
    // Global * with READ only, restricted
    PropertyAccessPermissions perms;
    perms.GrantGlobal("*", PropertyPermissionType::READ);
    EXPECT_FALSE(perms.HasUnrestrictedAccess());
  }
  {
    // Entity rule present, restricted
    PropertyAccessPermissions perms;
    perms.GrantGlobal("*", kAllPropertyPermissionTypes);
    perms.Grant({"Employee"}, "ssn", PropertyPermissionType::READ);
    EXPECT_FALSE(perms.HasUnrestrictedAccess());
  }
  {
    // Global * grant + global DENY on ssn, restricted
    PropertyAccessPermissions perms;
    perms.GrantGlobal("*", kAllPropertyPermissionTypes);
    perms.DenyGlobal("ssn", PropertyPermissionType::READ);
    EXPECT_FALSE(perms.HasUnrestrictedAccess());
  }
  {
    // Global * weak deny overridden by a global * grant from another role, unrestricted
    PropertyAccessPermissions weak;
    weak.DenyGlobal("*", PropertyPermissionType::READ, DenyStrength::WEAK);
    PropertyAccessPermissions grant;
    grant.GrantGlobal("*", kAllPropertyPermissionTypes);
    EXPECT_TRUE(Merge(weak, grant).HasUnrestrictedAccess());
  }
}

TEST_F(AuthWithStorage, FineGrainedAccessCheckerMerge) {
  const std::string any_label = "AnyString";
  const std::string check_label = "Label";
  const std::string asterisk = "*";

  {
    FineGrainedAccessPermissions fga_permissions1, fga_permissions2;
    fga_permissions1.GrantGlobal(FineGrainedPermission::READ);

    auto fga_permissions3 = memgraph::auth::Merge(fga_permissions1, fga_permissions2);

    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions1, fga_permissions2;
    fga_permissions2.GrantGlobal(FineGrainedPermission::READ);
    fga_permissions2.GrantGlobal(FineGrainedPermission::CREATE);

    auto fga_permissions3 = memgraph::auth::Merge(fga_permissions1, fga_permissions2);

    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::CREATE), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions1, fga_permissions2;
    fga_permissions1.GrantGlobal(FineGrainedPermission::CREATE);
    fga_permissions2.GrantGlobal(kVertexLabelUpdatePermissions);

    auto fga_permissions3 = memgraph::auth::Merge(fga_permissions1, fga_permissions2);

    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::CREATE), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions1, fga_permissions2;
    fga_permissions1.GrantGlobal(FineGrainedPermission::READ);
    fga_permissions1.Grant({check_label}, kVertexLabelUpdatePermissions);
    fga_permissions2.GrantGlobal(FineGrainedPermission::DELETE);

    auto fga_permissions3 = memgraph::auth::Merge(fga_permissions1, fga_permissions2);

    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions1, fga_permissions2;
    fga_permissions1.GrantGlobal(FineGrainedPermission::READ);
    fga_permissions1.Grant({check_label}, FineGrainedPermission::CREATE);
    fga_permissions2.GrantGlobal(kVertexLabelUpdatePermissions);
    fga_permissions2.Grant({check_label}, FineGrainedPermission::READ);

    auto fga_permissions3 = memgraph::auth::Merge(fga_permissions1, fga_permissions2);

    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::CREATE), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions1, fga_permissions2;
    fga_permissions1.Grant({check_label}, FineGrainedPermission::READ);
    fga_permissions2.Deny({check_label}, kAllLabelPermissions);

    auto fga_permissions3 = memgraph::auth::Merge(fga_permissions1, fga_permissions2);

    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{check_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions fga_permissions1, fga_permissions2;
    fga_permissions1.GrantGlobal(FineGrainedPermission::READ);
    fga_permissions2.DenyGlobal(kAllLabelPermissions);

    auto fga_permissions3 = memgraph::auth::Merge(fga_permissions1, fga_permissions2);

    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, kVertexLabelUpdatePermissions), PermissionLevel::DENY);
    ASSERT_EQ(fga_permissions3.Has(std::array{any_label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }
}

// DROP DATABASE rewrites only principals that reference the database; "x" is carol's main but no longer contained.
TEST_F(AuthWithStorage, DeleteDatabaseRewritesOnlyAffectedPrincipals) {
  {
    auto alice = AddUser(*auth, "alice");
    ASSERT_TRUE(alice.has_value());
    alice->db_access().Grant("y");
    auth->SaveUser(*alice);

    auto role = auth->AddRole("readers");
    ASSERT_TRUE(role.has_value());
    role->db_access().Grant("y");
    auth->SaveRole(*role);

    auto carol = AddUser(*auth, "carol");
    ASSERT_TRUE(carol.has_value());
    carol->db_access().GrantAll();
    ASSERT_TRUE(carol->db_access().SetMain("x"));
    carol->db_access().Grant("y");
    auth->SaveUser(*carol);
  }
  Auth::Epoch epoch;
  auth->UpToDate(epoch);

  auth->DeleteDatabase("z");
  EXPECT_TRUE(auth->UpToDate(epoch)) << "unaffected principal was rewritten";

  auth->DeleteDatabase("y");
  EXPECT_FALSE(auth->UpToDate(epoch));
  EXPECT_FALSE(auth->GetUser("alice")->db_access().Grants("y"));
  EXPECT_FALSE(auth->GetRole("readers")->db_access().Grants("y"));

  auth->DeleteDatabase("x");
  auto carol = auth->GetUser("carol");
  ASSERT_TRUE(carol.has_value());
  EXPECT_EQ(carol->db_access().Serialize().at("default"), "");
}

TEST(AuthWithFineGrainedTest, NoPermissionsNeededForUnlabelledNodes) {
  FineGrainedAccessPermissions label_perms, edge_perms;

  label_perms.Grant({"Person"}, FineGrainedPermission::CREATE);

  ASSERT_EQ(label_perms.Has(std::span<const std::string>{}, FineGrainedPermission::CREATE), PermissionLevel::GRANT);
}

TEST(AuthWithFineGrainedTest, MultipleMatchingModesOnSameLabel) {
  FineGrainedAccessPermissions perms;

  perms.Grant({"Person"}, FineGrainedPermission::READ, MatchingMode::EXACTLY);
  perms.Grant({"Person", "Employee"}, kVertexLabelUpdatePermissions, MatchingMode::ANY);

  ASSERT_EQ(perms.Has(std::array{"Person"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
  ASSERT_EQ(perms.Has(std::array{"Person"s}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);

  ASSERT_EQ(perms.Has(std::array{"Person"s, "Employee"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  ASSERT_EQ(perms.Has(std::array{"Person"s, "Employee"s}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);

  ASSERT_EQ(perms.Has(std::array{"Employee"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  ASSERT_EQ(perms.Has(std::array{"Employee"s}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
}

// An EXACTLY rule compares sizes, so a permission check must name each label once.
TEST(AuthWithFineGrainedDeathTest, PermissionCheckRefusesARepeatedLabel) {
  memgraph::license::global_license_checker.EnableTesting();
  FineGrainedAccessPermissions labels;
  labels.Grant({"A"}, FineGrainedPermission::CREATE, MatchingMode::EXACTLY);
  EXPECT_DEBUG_DEATH((void)labels.Has(std::array{"A"s, "A"s}, FineGrainedPermission::CREATE), "");

  memgraph::auth::PropertyAccessPermissions properties;
  properties.Grant({"A"}, "p", PropertyPermissionType::READ, MatchingMode::EXACTLY);
  EXPECT_DEBUG_DEATH((void)properties.Has(std::array{"A"s, "A"s}, "p", PropertyPermissionType::READ), "");
}

TEST(AuthWithFineGrainedTest, MultipleExactlyRulesForSamePermission) {
  FineGrainedAccessPermissions perms;

  perms.Grant({"Person", "Actor"}, FineGrainedPermission::READ, MatchingMode::EXACTLY);
  perms.Grant({"Person", "Director"}, FineGrainedPermission::READ, MatchingMode::EXACTLY);

  ASSERT_EQ(perms.Has(std::array{"Person"s, "Actor"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
  ASSERT_EQ(perms.Has(std::array{"Person"s, "Director"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
  ASSERT_EQ(perms.Has(std::array{"Person"s, "Actor"s, "Director"s}, FineGrainedPermission::READ),
            PermissionLevel::DENY);
}

TEST(AuthWithFineGrainedTest, UniversalRevokeRemovesNothingRules) {
  FineGrainedAccessPermissions perms;

  perms.Grant({"Label1"}, FineGrainedPermission::READ);
  perms.Deny({"Label2"}, kAllLabelPermissions);

  ASSERT_EQ(perms.Has(std::array{"Label1"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
  ASSERT_EQ(perms.Has(std::array{"Label2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);

  perms.RevokeAll();

  ASSERT_EQ(perms.Has(std::array{"Label1"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  ASSERT_EQ(perms.Has(std::array{"Label2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);

  perms.Grant({"Label2"}, FineGrainedPermission::READ);
  ASSERT_EQ(perms.Has(std::array{"Label2"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
}

TEST(AuthWithFineGrainedTest, DenyBehavior) {
  FineGrainedAccessPermissions perms;

  // Deny a specific label
  perms.Deny({"Label1"}, FineGrainedPermission::READ);
  ASSERT_EQ(perms.Has(std::array{"Label1"s}, FineGrainedPermission::READ), PermissionLevel::DENY);
  // Revoke the deny
  perms.Revoke({"Label1"}, FineGrainedPermission::READ);
  ASSERT_EQ(perms.Has(std::array{"Label1"s}, FineGrainedPermission::READ),
            PermissionLevel::DENY);  // No grant, so still deny

  // Grant READ on Label2
  perms.Grant({"Label2"}, FineGrainedPermission::READ);
  ASSERT_EQ(perms.Has(std::array{"Label2"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
  // Deny READ on Label2 - deny overrides grant
  perms.Deny({"Label2"}, FineGrainedPermission::READ);
  ASSERT_EQ(perms.Has(std::array{"Label2"s}, FineGrainedPermission::READ), PermissionLevel::DENY);

  // Test global deny
  perms.DenyGlobal(FineGrainedPermission::READ);
  ASSERT_TRUE(perms.GetGlobalStrongDenies().has_value());
  ASSERT_EQ(perms.GetGlobalStrongDenies().value(), static_cast<uint64_t>(FineGrainedPermission::READ));
  // Revoke global deny
  perms.RevokeGlobal(FineGrainedPermission::READ);
  ASSERT_FALSE(perms.GetGlobalStrongDenies().has_value());

  // Grant global READ, then deny - deny should clear grant
  perms.GrantGlobal(FineGrainedPermission::READ);
  ASSERT_TRUE(perms.GetGlobalGrants().has_value());
  perms.DenyGlobal(FineGrainedPermission::READ);
  ASSERT_FALSE(perms.GetGlobalGrants().has_value());
  ASSERT_TRUE(perms.GetGlobalStrongDenies().has_value());
}

TEST(AuthWithFineGrainedTest, WeakDeny) {
  memgraph::license::global_license_checker.EnableTesting();
  auto const person = std::array{"Person"s};
  auto const read = FineGrainedPermission::READ;

  FineGrainedAccessPermissions weak;
  weak.Deny({"Person"}, read, MatchingMode::ANY, DenyStrength::WEAK);
  ASSERT_EQ(weak.Has(person, read), PermissionLevel::DENY);

  FineGrainedAccessPermissions grant;
  grant.Grant({"Person"}, read);
  ASSERT_EQ(Merge(weak, grant).Has(person, read), PermissionLevel::GRANT);
  ASSERT_EQ(Merge(grant, weak).Has(person, read), PermissionLevel::GRANT);

  FineGrainedAccessPermissions strong;
  strong.Deny({"Person"}, read);
  ASSERT_EQ(Merge(Merge(weak, grant), strong).Has(person, read), PermissionLevel::DENY);
  ASSERT_EQ(Merge(strong, Merge(weak, grant)).Has(person, read), PermissionLevel::DENY);

  FineGrainedAccessPermissions other_rule;
  other_rule.Grant({"Person", "Employee"}, read);
  ASSERT_EQ(Merge(weak, other_rule).Has(person, read), PermissionLevel::GRANT);

  FineGrainedAccessPermissions global_grant;
  global_grant.GrantGlobal(read);
  ASSERT_EQ(Merge(weak, global_grant).Has(person, read), PermissionLevel::DENY);

  FineGrainedAccessPermissions regranted = weak;
  regranted.Grant({"Person"}, read);
  ASSERT_EQ(regranted, grant);

  FineGrainedAccessPermissions weakened = strong;
  weakened.Deny({"Person"}, read, MatchingMode::ANY, DenyStrength::WEAK);
  ASSERT_EQ(weakened, weak);
  FineGrainedAccessPermissions strengthened = weak;
  strengthened.Deny({"Person"}, read);
  ASSERT_EQ(strengthened, strong);

  Role worker{"worker"};
  worker.db_access().Grant("db1");
  worker.db_access().Grant("db2");
  worker.fine_grained_access_handler().label_permissions() = weak;
  Role ceo{"ceo"};
  ceo.db_access().Grant("db1");
  ceo.fine_grained_access_handler().label_permissions() = grant;
  User user{"alice"};
  user.AddRole(worker);
  user.AddRole(ceo);
  ASSERT_EQ(user.GetFineGrainedAccessLabelPermissions("db1").Has(person, read), PermissionLevel::GRANT);
  ASSERT_EQ(user.GetFineGrainedAccessLabelPermissions("db2").Has(person, read), PermissionLevel::DENY);
}

TEST(AuthWithFineGrainedTest, WeakDenyOverriddenOnOtherMatchingRule) {
  memgraph::license::global_license_checker.EnableTesting();
  auto const a = std::array{"A"s};
  auto const ab = std::array{"A"s, "B"s};
  auto const b = std::array{"B"s};
  auto const read = FineGrainedPermission::READ;

  FineGrainedAccessPermissions weak;
  weak.Deny({"A", "B"}, read, MatchingMode::ANY, DenyStrength::WEAK);
  FineGrainedAccessPermissions grant;
  grant.Grant({"A"}, read);
  auto const merged = Merge(weak, grant);
  ASSERT_EQ(merged.Has(a, read), PermissionLevel::GRANT);
  ASSERT_EQ(merged.Has(ab, read), PermissionLevel::DENY);
  ASSERT_EQ(merged.Has(b, read), PermissionLevel::DENY);
  ASSERT_EQ(Merge(grant, weak).Has(a, read), PermissionLevel::GRANT);
  ASSERT_EQ(Merge(Merge(weak, FineGrainedAccessPermissions{}), grant).Has(a, read), PermissionLevel::GRANT);

  FineGrainedAccessPermissions exactly;
  exactly.Grant({"A"}, read, MatchingMode::EXACTLY);
  ASSERT_EQ(Merge(weak, exactly).Has(a, read), PermissionLevel::GRANT);
  ASSERT_EQ(Merge(weak, exactly).Has(ab, read), PermissionLevel::DENY);

  FineGrainedAccessPermissions self = weak;
  self.Grant({"A"}, read);
  ASSERT_EQ(self.Has(a, read), PermissionLevel::DENY);
  ASSERT_EQ(Merge(self, FineGrainedAccessPermissions{}).Has(a, read), PermissionLevel::DENY);
  ASSERT_EQ(Merge(self, grant).Has(a, read), PermissionLevel::GRANT);

  FineGrainedAccessPermissions strong;
  strong.Deny({"A"}, read);
  ASSERT_EQ(Merge(Merge(weak, grant), strong).Has(a, read), PermissionLevel::DENY);

  EXPECT_EQ(merged.Has(std::array{"A"s, "C"s}, read), PermissionLevel::GRANT);
  EXPECT_EQ(merged.Has(std::array{"A"s, "B"s, "C"s}, read), PermissionLevel::DENY);

  FineGrainedAccessPermissions other;
  other.Grant({"C"}, read);
  EXPECT_EQ(Merge(Merge(grant, other), weak).Has(a, read), PermissionLevel::GRANT);

  FineGrainedAccessPermissions weak_exactly;
  weak_exactly.Deny({"A", "B"}, read, MatchingMode::EXACTLY, DenyStrength::WEAK);
  FineGrainedAccessPermissions grant_each = grant;
  grant_each.Grant({"B"}, read);
  EXPECT_EQ(Merge(weak_exactly, grant_each).Has(ab, read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak_exactly, grant).Has(ab, read), PermissionLevel::DENY);

  FineGrainedAccessPermissions clone = weak_exactly;
  clone.Grant({"A"}, read);
  clone.Grant({"B"}, read);
  EXPECT_EQ(clone.Has(ab, read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(clone, clone).Has(ab, read), PermissionLevel::DENY);

  FineGrainedAccessPermissions crossed_a;
  crossed_a.Grant({"A"}, read);
  crossed_a.Deny({"B"}, read, MatchingMode::ANY, DenyStrength::WEAK);
  FineGrainedAccessPermissions crossed_b;
  crossed_b.Grant({"B"}, read);
  crossed_b.Deny({"A"}, read, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(crossed_a.Has(ab, read), PermissionLevel::DENY);
  EXPECT_EQ(crossed_b.Has(ab, read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(crossed_a, crossed_b).Has(ab, read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(crossed_a, crossed_b).Has(a, read), PermissionLevel::GRANT);

  EXPECT_NE(self, Merge(weak, grant));

  Role worker{"worker"};
  worker.fine_grained_access_handler().label_permissions() = weak;
  Role unrelated{"unrelated"};
  unrelated.fine_grained_access_handler().label_permissions() = other;
  Role ceo{"ceo"};
  ceo.fine_grained_access_handler().label_permissions() = grant;
  User user{"alice"};
  user.AddRole(worker);
  user.AddRole(unrelated);
  user.AddRole(ceo);
  EXPECT_EQ(user.GetFineGrainedAccessLabelPermissions().Has(a, read), PermissionLevel::GRANT);
  EXPECT_EQ(user.GetFineGrainedAccessLabelPermissions().Has(ab, read), PermissionLevel::DENY);

  User user_grant{"bob"};
  user_grant.fine_grained_access_handler().label_permissions().Grant({"A"}, read);
  user_grant.AddRole(worker);
  EXPECT_EQ(user_grant.GetFineGrainedAccessLabelPermissions().Has(a, read), PermissionLevel::GRANT);
  EXPECT_EQ(user_grant.GetFineGrainedAccessLabelPermissions().Has(ab, read), PermissionLevel::DENY);

  auto const set_label = FineGrainedPermission::SET_LABEL;
  auto const remove_label = FineGrainedPermission::REMOVE_LABEL;
  FineGrainedAccessPermissions weak_update;
  weak_update.Deny({"A", "B"}, set_label | remove_label, MatchingMode::ANY, DenyStrength::WEAK);
  FineGrainedAccessPermissions grant_set_label;
  grant_set_label.Grant({"A"}, set_label);
  EXPECT_EQ(Merge(weak_update, grant_set_label).Has(a, set_label), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak_update, grant_set_label).Has(a, remove_label), PermissionLevel::DENY);
  EXPECT_EQ(Merge(weak_update, grant_set_label).Has(a, set_label | remove_label), PermissionLevel::GRANT);

  FineGrainedAccessPermissions grant_set_weak_remove = grant_set_label;
  grant_set_weak_remove.Deny({"A"}, remove_label, MatchingMode::ANY, DenyStrength::WEAK);
  EXPECT_EQ(Merge(weak_update, grant_set_weak_remove).Has(a, set_label), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak_update, grant_set_weak_remove).Has(a, set_label | remove_label), PermissionLevel::DENY);

  FineGrainedAccessPermissions grant_denying_elsewhere = grant;
  grant_denying_elsewhere.Deny({"C"}, read);
  EXPECT_EQ(Merge(weak, grant_denying_elsewhere).Has(a, read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak, grant_denying_elsewhere).Has(std::array{"A"s, "C"s}, read), PermissionLevel::DENY);

  auto const c = std::array{"C"s};
  FineGrainedAccessPermissions grant_under_global_deny = grant;
  grant_under_global_deny.DenyGlobal(read);
  EXPECT_EQ(grant_under_global_deny.Has(a, read), PermissionLevel::GRANT);
  EXPECT_EQ(grant_under_global_deny.Has(c, read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(weak, grant_under_global_deny).Has(a, read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak, grant_under_global_deny).Has(ab, read), PermissionLevel::DENY);
  EXPECT_EQ(Merge(weak, grant_under_global_deny).Has(c, read), PermissionLevel::DENY);
}

TEST(AuthWithFineGrainedTest, EdgeTypeWeakDenyOverriddenOnOtherMatchingRule) {
  memgraph::license::global_license_checker.EnableTesting();
  auto const read = FineGrainedPermission::READ;

  FineGrainedAccessPermissions weak;
  weak.Deny({"T1", "T2"}, read, MatchingMode::ANY, DenyStrength::WEAK);
  FineGrainedAccessPermissions grant;
  grant.Grant({"T1"}, read);
  EXPECT_EQ(Merge(weak, grant).Has(std::array{"T1"s}, read), PermissionLevel::GRANT);
  EXPECT_EQ(Merge(weak, grant).Has(std::array{"T2"s}, read), PermissionLevel::DENY);
}

TEST(AuthWithFineGrainedTest, GlobalWeakDeny) {
  memgraph::license::global_license_checker.EnableTesting();
  auto const read = FineGrainedPermission::READ;

  FineGrainedAccessPermissions weak;
  weak.DenyGlobal(read, DenyStrength::WEAK);
  ASSERT_EQ(weak.HasGlobal(read), PermissionLevel::DENY);
  ASSERT_EQ(weak.GetGlobalWeakDenies(), std::to_underlying(read));

  FineGrainedAccessPermissions grant;
  grant.GrantGlobal(read);
  ASSERT_EQ(Merge(weak, grant).HasGlobal(read), PermissionLevel::GRANT);
  ASSERT_EQ(Merge(grant, weak).HasGlobal(read), PermissionLevel::GRANT);

  FineGrainedAccessPermissions strong;
  strong.DenyGlobal(read);
  ASSERT_EQ(Merge(Merge(weak, grant), strong).HasGlobal(read), PermissionLevel::DENY);

  FineGrainedAccessPermissions regranted = weak;
  regranted.GrantGlobal(read);
  ASSERT_EQ(regranted, grant);
}

TEST(AuthWithFineGrainedTest, SerializeWeakDeny) {
  FineGrainedAccessPermissions perms;
  perms.Deny({"Person"}, FineGrainedPermission::READ, MatchingMode::ANY, DenyStrength::WEAK);
  perms.Deny({"Person"}, FineGrainedPermission::CREATE);
  perms.DenyGlobal(FineGrainedPermission::DELETE, DenyStrength::WEAK);
  ASSERT_EQ(FineGrainedAccessPermissions::Deserialize(perms.Serialize()), perms);

  auto json = perms.Serialize();
  json.erase("global_weak_denies");
  json["permissions"][0].erase("weak_denied");
  auto const legacy = FineGrainedAccessPermissions::Deserialize(json);
  ASSERT_EQ(legacy.GetGlobalWeakDenies(), 0);
  ASSERT_EQ(legacy.GetRules()[0].weak_denies, FineGrainedPermission::NONE);
  ASSERT_EQ(legacy.GetGlobalStrongDenies(), static_cast<uint64_t>(FineGrainedPermission::DELETE));
  ASSERT_EQ(legacy.GetRules()[0].strong_denies, FineGrainedPermission::READ | FineGrainedPermission::CREATE);
}

TEST(AuthWithFineGrainedTest, SerializeWeakDenyOnlyRule) {
  FineGrainedAccessPermissions perms;
  perms.Deny({"Secret"}, FineGrainedPermission::READ, MatchingMode::ANY, DenyStrength::WEAK);
  ASSERT_EQ(FineGrainedAccessPermissions::Deserialize(perms.Serialize()), perms);

  auto json = perms.Serialize();
  json["permissions"][0].erase("weak_denied");
  auto const legacy = FineGrainedAccessPermissions::Deserialize(json);
  ASSERT_EQ(legacy.GetRules().size(), 1);
  ASSERT_EQ(legacy.GetRules()[0].strong_denies, FineGrainedPermission::READ);
}

TEST(AuthWithFineGrainedTest, RevokeClearsWeakDenies) {
  FineGrainedAccessPermissions labels;
  labels.Deny({"Secret"}, FineGrainedPermission::READ, MatchingMode::ANY, DenyStrength::WEAK);
  labels.DenyGlobal(FineGrainedPermission::CREATE, DenyStrength::WEAK);
  labels.Revoke({"Secret"}, FineGrainedPermission::READ);
  labels.RevokeGlobal(FineGrainedPermission::CREATE);
  ASSERT_EQ(labels, FineGrainedAccessPermissions{});

  PropertyAccessPermissions props;
  props.Deny({"Employee"}, "salary", PropertyPermissionType::READ, MatchingMode::ANY, DenyStrength::WEAK);
  props.DenyGlobal("ssn", PropertyPermissionType::READ, DenyStrength::WEAK);
  props.Revoke({"Employee"}, "salary", PropertyPermissionType::READ);
  props.RevokeGlobal("ssn", PropertyPermissionType::READ);
  ASSERT_EQ(props, PropertyAccessPermissions{});
}

TEST(AuthWithFineGrainedTest, DeserializeIgnoresNonNumericWeakDenies) {
  FineGrainedAccessPermissions perms;
  perms.Deny({"Person"}, FineGrainedPermission::READ);
  auto json = perms.Serialize();
  json["global_weak_denies"] = "corrupt";
  json["permissions"][0]["weak_denied"] = "corrupt";
  auto const loaded = FineGrainedAccessPermissions::Deserialize(json);
  ASSERT_EQ(loaded.GetGlobalWeakDenies(), 0);
  ASSERT_EQ(loaded.GetRules()[0].weak_denies, FineGrainedPermission::NONE);
}

TEST(AuthWithFineGrainedTest, FineGrainedAccessPermissionsSerializeDeserialize) {
  FineGrainedAccessPermissions label_perms;
  FineGrainedAccessPermissions edge_perms;

  label_perms.Grant({"Person"}, FineGrainedPermission::READ, MatchingMode::ANY);
  label_perms.Grant({"Employee", "Manager"}, kVertexLabelUpdatePermissions, MatchingMode::ANY);
  label_perms.Grant({"Admin"}, FineGrainedPermission::CREATE, MatchingMode::EXACTLY);
  label_perms.Grant({"User", "Active"}, FineGrainedPermission::DELETE, MatchingMode::EXACTLY);

  edge_perms.Grant({"KNOWS"}, FineGrainedPermission::READ);
  edge_perms.Grant({"MANAGES", "SUPERVISES"}, FineGrainedPermission::SET_PROPERTY);

  auto label_data = label_perms.Serialize();
  auto edge_data = edge_perms.Serialize();

  auto label_output = FineGrainedAccessPermissions::Deserialize(label_data);
  auto edge_output = FineGrainedAccessPermissions::Deserialize(edge_data);

  ASSERT_EQ(label_perms, label_output);
  ASSERT_EQ(edge_perms, edge_output);

  ASSERT_EQ(label_output.Has(std::array{"Person"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);
  ASSERT_EQ(label_output.Has(std::array{"Person"s, "Employee"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);

  ASSERT_EQ(label_output.Has(std::array{"Employee"s}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
  ASSERT_EQ(label_output.Has(std::array{"Manager"s}, kVertexLabelUpdatePermissions), PermissionLevel::GRANT);
  ASSERT_EQ(label_output.Has(std::array{"Employee"s, "Manager"s}, kVertexLabelUpdatePermissions),
            PermissionLevel::GRANT);

  ASSERT_EQ(label_output.Has(std::array{"Admin"s}, FineGrainedPermission::CREATE), PermissionLevel::GRANT);
  ASSERT_EQ(label_output.Has(std::array{"Admin"s, "SuperAdmin"s}, FineGrainedPermission::CREATE),
            PermissionLevel::DENY);

  ASSERT_EQ(label_output.Has(std::array{"User"s, "Active"s}, FineGrainedPermission::DELETE), PermissionLevel::GRANT);
  ASSERT_EQ(label_output.Has(std::array{"User"s}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  ASSERT_EQ(label_output.Has(std::array{"User"s, "Active"s, "Premium"s}, FineGrainedPermission::DELETE),
            PermissionLevel::DENY);

  ASSERT_EQ(edge_output.Has(std::array{"KNOWS"s}, FineGrainedPermission::READ), PermissionLevel::GRANT);

  ASSERT_EQ(edge_output.Has(std::array{"MANAGES"s}, FineGrainedPermission::SET_PROPERTY), PermissionLevel::GRANT);
  ASSERT_EQ(edge_output.Has(std::array{"SUPERVISES"s}, FineGrainedPermission::SET_PROPERTY), PermissionLevel::GRANT);
}
#endif  // MG_ENTERPRISE

TEST(AuthWithoutStorage, UserSerializeDeserialize) {
  auto user = User("test");
  user.permissions().Grant(Permission::MATCH);
  user.permissions().Deny(Permission::MERGE);
  user.UpdatePassword("world");

  auto data = user.Serialize();

  auto output = User::Deserialize(data);
  ASSERT_EQ(user, output);
}

TEST(AuthWithoutStorage, UserSerializeDeserializeWithOutPassword) {
  auto user = User("test");
  user.permissions().Grant(Permission::MATCH);
  user.permissions().Deny(Permission::MERGE);

  auto data = user.Serialize();

  auto output = User::Deserialize(data);
  ASSERT_EQ(user, output);
}

TEST(AuthWithoutStorage, RoleSerializeDeserialize) {
  auto role = Role("test");
  role.permissions().Grant(Permission::MATCH);
  role.permissions().Deny(Permission::MERGE);

  auto data = role.Serialize();

  auto output = Role::Deserialize(data);
  ASSERT_EQ(role, output);
}

#ifdef MG_ENTERPRISE
TEST(AuthWithoutStorage, UserDeserializeMigrationAddsGlobalPropertyGrants) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyPermissionType;

  // Simulate a pre-PBAC user: has permissions but no property_access_permissions key
  auto user = User("migrated_user");
  user.permissions().Grant(Permission::MATCH);
  auto data = user.Serialize();
  data.erase("property_access_permissions");

  auto output = User::Deserialize(data);

  // Should have global {*} READ+WRITE on both label and edge properties
  auto const &label_props = output.property_access_handler().label_properties();
  EXPECT_EQ(label_props.HasGlobal("anything", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(label_props.HasGlobal("anything", PropertyPermissionType::WRITE), PermissionLevel::GRANT);

  auto const &edge_props = output.property_access_handler().edge_type_properties();
  EXPECT_EQ(edge_props.HasGlobal("anything", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(edge_props.HasGlobal("anything", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
}

TEST(AuthWithoutStorage, UserDeserializeNoMigrationWhenPropertyRulesExist) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyPermissionType;

  // User with explicit property rules should not get migration
  auto user = User("existing_user");
  user.permissions().Grant(Permission::MATCH);
  user.property_access_handler().label_properties().Grant({"Employee"}, "name", PropertyPermissionType::READ);

  auto data = user.Serialize();
  auto output = User::Deserialize(data);

  // Should have the explicit rule, no global grants
  std::vector<std::string> const emp = {"Employee"};
  EXPECT_EQ(output.property_access_handler().label_properties().Has(emp, "name", PropertyPermissionType::READ),
            PermissionLevel::GRANT);
  EXPECT_EQ(output.property_access_handler().label_properties().HasGlobal("name", PropertyPermissionType::READ),
            PermissionLevel::NEUTRAL);
}

TEST(AuthWithoutStorage, RoleDeserializeMigrationAddsGlobalPropertyGrants) {
  using memgraph::auth::PermissionLevel;
  using memgraph::auth::PropertyPermissionType;

  auto role = Role("migrated_role");
  role.permissions().Grant(Permission::MATCH);
  auto data = role.Serialize();
  data.erase("property_access_permissions");

  auto output = Role::Deserialize(data);

  auto const &label_props = output.property_access_handler().label_properties();
  EXPECT_EQ(label_props.HasGlobal("anything", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(label_props.HasGlobal("anything", PropertyPermissionType::WRITE), PermissionLevel::GRANT);

  auto const &edge_props = output.property_access_handler().edge_type_properties();
  EXPECT_EQ(edge_props.HasGlobal("anything", PropertyPermissionType::READ), PermissionLevel::GRANT);
  EXPECT_EQ(edge_props.HasGlobal("anything", PropertyPermissionType::WRITE), PermissionLevel::GRANT);
}
#endif

TEST_F(AuthWithStorage, FineGrainedPermissionsGrantDenyRevoke) {
  std::string const label = "Person";

  {
    FineGrainedAccessPermissions perms;
    perms.Grant({label}, FineGrainedPermission::READ | FineGrainedPermission::DELETE);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::DELETE), PermissionLevel::GRANT);

    perms.Deny({label}, FineGrainedPermission::DELETE);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions perms;
    perms.Deny({label}, FineGrainedPermission::READ | FineGrainedPermission::CREATE);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);

    perms.Grant({label}, FineGrainedPermission::READ);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions perms;
    perms.Grant({label}, FineGrainedPermission::READ);
    perms.Deny({label}, FineGrainedPermission::DELETE);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::READ), PermissionLevel::GRANT);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);

    perms.Revoke({label}, FineGrainedPermission::READ | FineGrainedPermission::DELETE);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
  }

  {
    FineGrainedAccessPermissions perms;
    perms.Grant({label}, FineGrainedPermission::READ | FineGrainedPermission::CREATE);
    perms.Deny({label}, FineGrainedPermission::DELETE | FineGrainedPermission::SET_PROPERTY);
    perms.GrantGlobal(FineGrainedPermission::SET_LABEL);
    perms.DenyGlobal(FineGrainedPermission::REMOVE_LABEL);

    perms.Revoke({label}, kAllLabelPermissions);
    perms.RevokeGlobal(kAllLabelPermissions);

    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::READ), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::CREATE), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::DELETE), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::SET_LABEL), PermissionLevel::DENY);
    ASSERT_EQ(perms.Has(std::array{label}, FineGrainedPermission::REMOVE_LABEL), PermissionLevel::DENY);
  }
}

TEST_F(AuthWithStorage, UserWithRoleSerializeDeserialize) {
  auto role = auth->AddRole("role");
  ASSERT_TRUE(role);
  role->permissions().Grant(Permission::MATCH);
  role->permissions().Deny(Permission::MERGE);
  auth->SaveRole(*role);

  auto user = AddUser(*auth, "user");
  ASSERT_TRUE(user);
  user->permissions().Grant(Permission::MATCH);
  user->permissions().Deny(Permission::MERGE);
  user->UpdatePassword("world");
  user->ClearAllRoles();
  user->AddRole(*role);
  auth->SaveUser(*user);

  auto new_user = auth->GetUser("user");
  ASSERT_TRUE(new_user);
  ASSERT_EQ(*user, *new_user);
}

TEST_F(AuthWithStorage, MultipleRoles) {
  // Create a user and multiple roles
  auto user = AddUser(*auth, "user");
  ASSERT_TRUE(user);
  auto role1 = auth->AddRole("role1");
  auto role2 = auth->AddRole("role2");
  auto role3 = auth->AddRole("role3");
  ASSERT_TRUE(role1);
  ASSERT_TRUE(role2);
  ASSERT_TRUE(role3);

  // Add roles to user
  user->AddRole(*role1);
  user->AddRole(*role2);
  user->AddRole(*role3);
  auth->SaveUser(*user);

  // Verify user has all roles
  auto retrieved_user = auth->GetUser("user");
  ASSERT_TRUE(retrieved_user);
  ASSERT_EQ(retrieved_user->roles().size(), 3);

  const auto &roles = retrieved_user->roles();
  ASSERT_EQ(roles.size(), 3);
  ASSERT_TRUE(std::find(roles.rolenames().begin(), roles.rolenames().end(), "role1") != roles.rolenames().end());
  ASSERT_TRUE(std::find(roles.rolenames().begin(), roles.rolenames().end(), "role2") != roles.rolenames().end());
  ASSERT_TRUE(std::find(roles.rolenames().begin(), roles.rolenames().end(), "role3") != roles.rolenames().end());

  // Test removing a specific role
  retrieved_user->RemoveRole("role2");
  auth->SaveUser(*retrieved_user);

  auto updated_user = auth->GetUser("user");
  ASSERT_TRUE(updated_user);
  ASSERT_EQ(updated_user->roles().size(), 2);

  // Verify role2 was removed
  bool has_role2 = std::find_if(updated_user->roles().begin(), updated_user->roles().end(), [](const auto &role) {
                     return role.rolename() == "role2";
                   }) != updated_user->roles().end();
  ASSERT_FALSE(has_role2);

  // Test adding a duplicate role (should be ignored)
  updated_user->AddRole(*role1);
  ASSERT_EQ(updated_user->roles().size(), 2);  // Should still be 2

  // Test clearing all roles
  updated_user->ClearAllRoles();
  auth->SaveUser(*updated_user);

  auto cleared_user = auth->GetUser("user");
  ASSERT_TRUE(cleared_user);
  ASSERT_EQ(cleared_user->roles().size(), 0);
}

TEST(AuthWithoutStorage, CaseInsensitivity) {
  {
    auto user1 = User("test");
    auto user2 = User("Test");
    ASSERT_EQ(user1, user2);
    ASSERT_EQ(user1.username(), user2.username());
    ASSERT_EQ(user1.username(), "test");
    ASSERT_EQ(user2.username(), "test");
  }
  {
    auto perms = Permissions();
    auto fine_grained_access_handler = FineGrainedAccessHandler();
    auto passwordHash = HashPassword("pw");
    auto user1 = User("test", passwordHash, perms, fine_grained_access_handler);
    auto user2 = User("Test", passwordHash, perms, fine_grained_access_handler);
    ASSERT_EQ(user1, user2);
    ASSERT_EQ(user1.username(), user2.username());
    ASSERT_EQ(user1.username(), "test");
    ASSERT_EQ(user2.username(), "test");
  }
  {
    auto role1 = Role("role");
    auto role2 = Role("Role");
    ASSERT_EQ(role1, role2);
    ASSERT_EQ(role1.rolename(), role2.rolename());
    ASSERT_EQ(role1.rolename(), "role");
    ASSERT_EQ(role2.rolename(), "role");
  }
  {
    auto perms = Permissions();
    auto fine_grained_access_handler = FineGrainedAccessHandler();
    auto role1 = Role("role", perms, fine_grained_access_handler);
    auto role2 = Role("Role", perms, fine_grained_access_handler);
    ASSERT_EQ(role1, role2);
    ASSERT_EQ(role1.rolename(), role2.rolename());
    ASSERT_EQ(role1.rolename(), "role");
    ASSERT_EQ(role2.rolename(), "role");
  }
}

TEST_F(AuthWithStorage, CaseInsensitivity) {
  // AddUser
  {
    auto user = AddUser(*auth, "Alice", "alice");
    ASSERT_TRUE(user);
    ASSERT_EQ(user->username(), "alice");
    ASSERT_FALSE(AddUser(*auth, "alice"));
    ASSERT_FALSE(AddUser(*auth, "alicE"));
  }
  {
    auto user = AddUser(*auth, "BoB", "bob");
    ASSERT_TRUE(user);
    ASSERT_EQ(user->username(), "bob");
    ASSERT_FALSE(AddUser(*auth, "bob"));
    ASSERT_FALSE(AddUser(*auth, "bOb"));
  }

  // Authenticate
  {
    auto user_or_role = Authenticate("alice", "alice");
    ASSERT_TRUE(user_or_role);
    const auto &user = std::get<memgraph::auth::User>(*user_or_role);
    ASSERT_EQ(user.username(), "alice");
  }
  {
    auto user_or_role = Authenticate("alICe", "alice");
    ASSERT_TRUE(user_or_role);
    const auto &user = std::get<memgraph::auth::User>(*user_or_role);
    ASSERT_EQ(user.username(), "alice");
  }

  // GetUser
  {
    auto user = auth->GetUser("alice");
    ASSERT_TRUE(user);
    ASSERT_EQ(user->username(), "alice");
  }
  {
    auto user = auth->GetUser("aLicE");
    ASSERT_TRUE(user);
    ASSERT_EQ(user->username(), "alice");
  }
  ASSERT_FALSE(auth->GetUser("carol"));

  // RemoveUser
  {
    auto user = AddUser(*auth, "caRol", "carol");
    ASSERT_TRUE(user);
    ASSERT_EQ(user->username(), "carol");
    ASSERT_TRUE(auth->RemoveUser("cAROl"));
    ASSERT_FALSE(auth->RemoveUser("carol"));
    ASSERT_FALSE(auth->GetUser("CAROL"));
  }

  // AllUsers
  {
    const auto all = auth->AllUsernames();
    for (const auto &user : all) std::cout << user << std::endl;
    auto users = auth->AllUsers();
    ASSERT_EQ(users.size(), 2);
    std::sort(users.begin(), users.end(), [](const auto &a, const auto &b) { return a.username() < b.username(); });
    ASSERT_EQ(users[0].username(), "alice");
    ASSERT_EQ(users[1].username(), "bob");
  }

  // AddRole
  {
    auto role = auth->AddRole("Moderator");
    ASSERT_TRUE(role);
    ASSERT_EQ(role->rolename(), "moderator");
    ASSERT_FALSE(auth->AddRole("moderator"));
    ASSERT_FALSE(auth->AddRole("MODERATOR"));
  }
  ASSERT_FALSE(auth->AddRole("moderator"));
  ASSERT_FALSE(auth->AddRole("MODERATOR"));

  // GetRole
  {
    auto role = auth->GetRole("moderator");
    ASSERT_TRUE(role);
    ASSERT_EQ(role->rolename(), "moderator");
  }
  {
    auto role = auth->GetRole("MoDERATOR");
    ASSERT_TRUE(role);
    ASSERT_EQ(role->rolename(), "moderator");
  }
  ASSERT_FALSE(auth->GetRole("root"));

  // RemoveRole
  {
    auto role = auth->AddRole("RooT");
    ASSERT_TRUE(role);
    ASSERT_EQ(role->rolename(), "root");
    ASSERT_TRUE(auth->RemoveRole("rOOt"));
    ASSERT_FALSE(auth->RemoveRole("RoOt"));
    ASSERT_FALSE(auth->GetRole("RoOt"));
  }

  // AllRoles
  {
    auto roles = auth->AllRoles();
    ASSERT_TRUE(std::ranges::find_if(roles, [](auto const &r) { return r.rolename() == "moderator"; }) != roles.end());
  }

  // SaveRole
  {
    auto role = auth->GetRole("MODErator");
    ASSERT_TRUE(role);
    ASSERT_EQ(role->rolename(), "moderator");
    role->permissions().Grant(memgraph::auth::Permission::MATCH);
    auth->SaveRole(*role);
  }
  {
    auto role = auth->GetRole("modeRATOR");
    ASSERT_TRUE(role);
    ASSERT_EQ(role->rolename(), "moderator");
    ASSERT_EQ(role->permissions().Has(memgraph::auth::Permission::MATCH), memgraph::auth::PermissionLevel::GRANT);
  }

  // SaveUser
  {
    auto user = auth->GetUser("aLice");
    ASSERT_TRUE(user);
    ASSERT_EQ(user->username(), "alice");
    auto role = auth->GetRole("moderAtor");
    ASSERT_TRUE(role);
    ASSERT_EQ(role->rolename(), "moderator");
    user->ClearAllRoles();
    user->AddRole(*role);
    auth->SaveUser(*user);
  }
  {
    auto user = auth->GetUser("aLIce");
    ASSERT_TRUE(user);
    ASSERT_EQ(user->username(), "alice");
    const auto &roles = user->roles();
    ASSERT_EQ(roles.size(), 1);
    ASSERT_EQ(roles.rolenames().front(), "moderator");
  }

  // AllUsersForRole
  {
    auto carol = AddUser(*auth, "caROl");
    ASSERT_TRUE(carol);
    ASSERT_EQ(carol->username(), "carol");
    auto dave = AddUser(*auth, "daVe");
    ASSERT_TRUE(dave);
    ASSERT_EQ(dave->username(), "dave");
    auto moderator = auth->GetRole("moDErator");
    ASSERT_TRUE(moderator);
    ASSERT_EQ(moderator->rolename(), "moderator");
    carol->ClearAllRoles();
    carol->AddRole(*moderator);
    auth->SaveUser(*carol);
    dave->ClearAllRoles();
    dave->AddRole(*moderator);
    auth->SaveUser(*dave);
  }
  {
    auto users = auth->AllUsersForRole("modeRAtoR");
    ASSERT_EQ(users.size(), 3);
    std::sort(users.begin(), users.end(), [](const auto &a, const auto &b) { return a.username() < b.username(); });
    ASSERT_EQ(users[0].username(), "alice");
    ASSERT_EQ(users[1].username(), "carol");
    ASSERT_EQ(users[2].username(), "dave");
  }
}

TEST(AuthWithoutStorage, Crypto) {
  auto hash = HashPassword("hello");
  ASSERT_TRUE(hash.VerifyPassword("hello"));
  ASSERT_FALSE(hash.VerifyPassword("hello1"));
}

class AuthWithVariousEncryptionAlgorithms : public ::testing::Test {
 protected:
  void SetUp() override { SetHashAlgorithm("bcrypt"); }
};

TEST_F(AuthWithVariousEncryptionAlgorithms, VerifyPasswordDefault) {
  auto hash = HashPassword("hello");
  ASSERT_TRUE(hash.VerifyPassword("hello"));
  ASSERT_FALSE(hash.VerifyPassword("hello1"));
}

TEST_F(AuthWithVariousEncryptionAlgorithms, CorruptSaltFailsVerificationWithoutAborting) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");

  for (auto const algo :
       {PasswordHashAlgorithm::SHA256, PasswordHashAlgorithm::SHA256_MULTIPLE, PasswordHashAlgorithm::PBKDF2_SHA256}) {
    auto hash = HashedPassword{algo, std::string(HashSize(algo).salted, 'z')};
    // Exit 0 means it returned false, 1 means it wrongly accepted the password,
    // and a signal means it aborted.
    EXPECT_EXIT(std::exit(hash.VerifyPassword("hello") ? 1 : 0), ::testing::ExitedWithCode(0), "") << AsString(algo);
  }
}

TEST_F(AuthWithVariousEncryptionAlgorithms, VerifyPasswordSHA256) {
  SetHashAlgorithm("sha256");
  auto hash = HashPassword("hello");
  ASSERT_TRUE(hash.VerifyPassword("hello"));
  ASSERT_FALSE(hash.VerifyPassword("hello1"));
}

TEST_F(AuthWithVariousEncryptionAlgorithms, VerifyPasswordSHA256_1024) {
  SetHashAlgorithm("sha256-multiple");
  auto hash = HashPassword("hello");
  ASSERT_TRUE(hash.VerifyPassword("hello"));
  ASSERT_FALSE(hash.VerifyPassword("hello1"));
}

// Known-answer tests for the stored salted form, hex(salt) || hex(SHA256(salt || password x N)).
// Hashes stored by earlier versions must keep verifying however new salts are generated.
// Reproduce with:
//
//   python3 -c 'import hashlib; s = bytes(range(16)); print(s.hex() + hashlib.sha256(s + b"hello").hexdigest())'
//
// and `b"hello" * 1024` for sha256-multiple.
TEST_F(AuthWithVariousEncryptionAlgorithms, SHA256SaltedKnownAnswer) {
  auto sha256 = HashedPassword{PasswordHashAlgorithm::SHA256,
                               "000102030405060708090a0b0c0d0e0f"
                               "7c9f5b9e4cc36c703715bb6eedcbb8bd80840fd48d135a07af861d1a027be360"};
  ASSERT_TRUE(sha256.IsSalted());
  ASSERT_TRUE(sha256.VerifyPassword("hello"));
  ASSERT_FALSE(sha256.VerifyPassword("hellp"));

  auto sha256_multiple = HashedPassword{PasswordHashAlgorithm::SHA256_MULTIPLE,
                                        "000102030405060708090a0b0c0d0e0f"
                                        "adbccd61954d4ee79b2e0649ce9591503ede274bd0ac13082dd6a7f826238346"};
  ASSERT_TRUE(sha256_multiple.IsSalted());
  ASSERT_TRUE(sha256_multiple.VerifyPassword("hello"));
  ASSERT_FALSE(sha256_multiple.VerifyPassword("hellp"));
}

// The 128-bit salt must carry 128 bits of entropy. A generator seeded from one
// 32-bit value can only produce 2^32 distinct salts, so among 2^18 of them about
// eight repeats are expected; from OpenSSL's DRBG a repeat is practically impossible.
TEST_F(AuthWithVariousEncryptionAlgorithms, SHA256SaltsDoNotRepeat) {
  SetHashAlgorithm("sha256");
  constexpr auto kSamples = std::size_t{1} << 18U;
  constexpr auto kSaltHexLength = std::size_t{32};
  auto salts = std::unordered_set<std::string>{};
  salts.reserve(kSamples);
  for (auto i = std::size_t{0}; i < kSamples; ++i) {
    nlohmann::json const j = HashPassword("hello");
    salts.insert(j.at("password_hash").get<std::string>().substr(0, kSaltHexLength));
  }
  ASSERT_EQ(salts.size(), kSamples);
}

TEST_F(AuthWithVariousEncryptionAlgorithms, VerifyPasswordPBKDF2SHA256) {
  SetHashAlgorithm("pbkdf2-sha256");
  auto hash = HashPassword("hello");
  ASSERT_EQ(hash.HashAlgo(), PasswordHashAlgorithm::PBKDF2_SHA256);
  ASSERT_TRUE(hash.VerifyPassword("hello"));
  ASSERT_FALSE(hash.VerifyPassword("hello1"));
}

// Known-answer test. The expected value was produced independently of our
// EVP_KDF wiring, so it catches a wrong digest, a swapped password/salt, or a
// wrong iteration count -- the realistic parameter mistakes. Reproduce with:
//
//   python3 -c 'import hashlib; print(hashlib.pbkdf2_hmac(
//       "sha256", b"hello", bytes(range(16)), 600000, 32).hex())'
//
// Formal CAVP coverage of PBKDF2 itself is the validated module's, not ours.
TEST_F(AuthWithVariousEncryptionAlgorithms, PBKDF2SHA256KnownAnswer) {
  static constexpr auto kSaltHex = "000102030405060708090a0b0c0d0e0f";
  static constexpr auto kDerivedHex = "0f2f8ea738901d7afee33ef32d3a4358619f9f6e24a1f1b6a6ca81310858fcd7";

  auto hash = HashedPassword{PasswordHashAlgorithm::PBKDF2_SHA256, std::string{kSaltHex} + kDerivedHex};
  ASSERT_TRUE(hash.VerifyPassword("hello"));
  ASSERT_FALSE(hash.VerifyPassword("hellp"));
}

// The salt is 128-bit and comes from OpenSSL's DRBG, so hashing the same
// password twice must not collide.
TEST_F(AuthWithVariousEncryptionAlgorithms, PBKDF2SHA256SaltIsRandomAndSized) {
  SetHashAlgorithm("pbkdf2-sha256");
  auto const first = HashPassword("hello");
  auto const second = HashPassword("hello");
  ASSERT_NE(first, second);
  ASSERT_TRUE(first.IsSalted());

  nlohmann::json j = first;
  ASSERT_EQ(j.at("password_hash").get<std::string>().size(), 96);
}

namespace {
// The known-answer vector above as a pre-computed literal. The stored hash
// carries no iteration count, so the literal has to name it.
constexpr auto kPbkdf2Salt = "000102030405060708090a0b0c0d0e0f"sv;
constexpr auto kPbkdf2HelloKey = "0f2f8ea738901d7afee33ef32d3a4358619f9f6e24a1f1b6a6ca81310858fcd7"sv;
auto const kPbkdf2HelloLiteral =
    std::string{"pbkdf2-sha256:600000:"} + std::string{kPbkdf2Salt} + ":" + std::string{kPbkdf2HelloKey};
}  // namespace

// A literal derived anywhere else (Python's hashlib, Go's crypto/pbkdf2) reads
// into the same hash Memgraph would have stored, and verifies like one.
TEST_F(AuthWithVariousEncryptionAlgorithms, PBKDF2SHA256ReadsUserSuppliedHash) {
  ASSERT_TRUE(IsUserDefinedHashFormat(kPbkdf2HelloLiteral));
  auto hash = UserDefinedHash(kPbkdf2HelloLiteral);
  ASSERT_TRUE(hash.has_value());
  ASSERT_EQ(hash->HashAlgo(), PasswordHashAlgorithm::PBKDF2_SHA256);
  ASSERT_EQ(
      *hash,
      (HashedPassword{PasswordHashAlgorithm::PBKDF2_SHA256, std::string{kPbkdf2Salt} + std::string{kPbkdf2HelloKey}}));
  ASSERT_TRUE(hash->VerifyPassword("hello"));
  ASSERT_FALSE(hash->VerifyPassword("hellp"));
}

// Accepting a literal without Memgraph's own iteration count would mean
// verifying a possibly far weaker hash (the SP 800-132 floor is 1000) as
// though it were as strong, so such literals stay unrecognised, as does any
// other malformed one.
TEST_F(AuthWithVariousEncryptionAlgorithms, PBKDF2SHA256RejectsUserSuppliedHashWithoutMemgraphsIterationCount) {
  auto const salt = std::string{kPbkdf2Salt};
  auto const key = std::string{kPbkdf2HelloKey};
  auto uppercase_key = key;
  std::ranges::transform(uppercase_key, uppercase_key.begin(), [](unsigned char ch) { return std::toupper(ch); });
  auto const cases = std::array{
      "pbkdf2-sha256:" + salt + key,               // no iteration count
      "pbkdf2-sha256:1000:" + salt + ":" + key,    // the SP 800-132 floor
      "pbkdf2-sha256:600001:" + salt + ":" + key,  // anything but Memgraph's own
      "pbkdf2-sha256:600000:" + salt + key,        // no separator
      "pbkdf2-sha256:600000:" + salt + ":" + key.substr(1),
      "pbkdf2-sha256:600000:" + salt + ":" + key + "0",
      "pbkdf2-sha256:600000:" + salt + ":" + uppercase_key,
      "pbkdf2-sha256:600000:" + salt + ":" + key.substr(1) + "g",
      "PBKDF2-SHA256:600000:" + salt + ":" + key,
  };
  for (auto const &supplied : cases) {
    EXPECT_FALSE(IsUserDefinedHashFormat(supplied)) << supplied;
    EXPECT_FALSE(UserDefinedHash(supplied).has_value()) << supplied;
  }
}

// A near-miss of a pre-hashed literal is refused rather than stored as a plaintext password equal to it.
TEST_F(AuthWithStorage, MalformedUserDefinedHashIsRefused) {
  auto const salt = std::string{kPbkdf2Salt};
  auto const key = std::string{kPbkdf2HelloKey};
  auto const malformed = std::array{
      "PBKDF2-SHA256:600000:" + salt + ":" + key,
      "pbkdf2-sha256:1000:" + salt + ":" + key,
      "pbkdf2-sha256:600000:" + salt + ":" + key.substr(1),
      std::string{"BCRYPT:$2a$12$ueWpo7FfYrBwoFwBhaCD1ucO4hbwKtOtr9MvxCELJaNq746xhvqYy"},
      std::string{"sha256:abc"},
      std::string{"Sha256-Multiple:abc"},
  };
  for (auto const &supplied : malformed) {
    EXPECT_THROW(auth->ValidatePassword(supplied), AuthException) << supplied;
  }

  // Valid literals and passwords that merely mention an algorithm are unaffected.
  auto const accepted = std::array{
      kPbkdf2HelloLiteral,
      std::string{"bcrypt:$2a$12$ueWpo7FfYrBwoFwBhaCD1ucO4hbwKtOtr9MvxCELJaNq746xhvqYy"},
      std::string{"bcrypt"},
      std::string{"bcrypt-password"},
      std::string{"my bcrypt:password"},
  };
  for (auto const &supplied : accepted) {
    EXPECT_NO_THROW(auth->ValidatePassword(supplied)) << supplied;
  }
}

// FIPS policy is process-global, so it must be reset even when a test fails.
class AuthFipsMode : public ::testing::Test {
 protected:
  void SetUp() override { SetHashAlgorithm("bcrypt"); }

  void TearDown() override {
    memgraph::utils::SetFipsStatus({});
    SetHashAlgorithm("bcrypt");
  }
};

TEST_F(AuthFipsMode, OnlyPBKDF2IsApproved) {
  ASSERT_FALSE(IsFipsApproved(PasswordHashAlgorithm::BCRYPT));
  ASSERT_FALSE(IsFipsApproved(PasswordHashAlgorithm::SHA256));
  ASSERT_FALSE(IsFipsApproved(PasswordHashAlgorithm::SHA256_MULTIPLE));
  ASSERT_TRUE(IsFipsApproved(PasswordHashAlgorithm::PBKDF2_SHA256));
}

// `EnableFipsMode` is enterprise-only, so these two are compiled out with it.
#ifdef MG_ENTERPRISE
TEST_F(AuthFipsMode, EnableSelectsApprovedAlgorithmWhenUnset) {
  SetHashAlgorithm("bcrypt");

  EnableFipsMode(/*algorithm_flag_is_default=*/true);

  EXPECT_EQ(CurrentHashAlgorithm(), PasswordHashAlgorithm::PBKDF2_SHA256);

  // FIPS mode overrides the flag itself, so it now reports the approved algorithm.
  EXPECT_EQ(FLAGS_password_encryption_algorithm, "pbkdf2-sha256");
}

TEST_F(AuthFipsMode, EnableKeepsAnExplicitlyChosenApprovedAlgorithm) {
  SetHashAlgorithm("pbkdf2-sha256");

  EnableFipsMode(/*algorithm_flag_is_default=*/false);

  EXPECT_EQ(CurrentHashAlgorithm(), PasswordHashAlgorithm::PBKDF2_SHA256);
}
#endif

TEST_F(AuthFipsMode, HashingRefusesNonApprovedAlgorithms) {
  memgraph::utils::SetFipsStatus({.enabled = true});
  for (auto const algo :
       {PasswordHashAlgorithm::BCRYPT, PasswordHashAlgorithm::SHA256, PasswordHashAlgorithm::SHA256_MULTIPLE}) {
    ASSERT_THROW(HashPassword("hello", algo), AuthException) << AsString(algo);
  }
  ASSERT_NO_THROW(HashPassword("hello", PasswordHashAlgorithm::PBKDF2_SHA256));
}

// bcrypt never calls OpenSSL, so an active FIPS provider does nothing to stop
// it -- this gate is the only thing that does.
TEST_F(AuthFipsMode, VerificationRefusesLegacyHashes) {
  auto legacy = HashPassword("hello", PasswordHashAlgorithm::BCRYPT);
  ASSERT_TRUE(legacy.VerifyPassword("hello"));

  memgraph::utils::SetFipsStatus({.enabled = true});
  ASSERT_THROW(legacy.VerifyPassword("hello"), AuthException);
}

TEST_F(AuthFipsMode, UserSuppliedLegacyHashIsRejected) {
  auto const supplied = std::string{"bcrypt:$2a$12$ueWpo7FfYrBwoFwBhaCD1ucO4hbwKtOtr9MvxCELJaNq746xhvqYy"};
  ASSERT_TRUE(UserDefinedHash(supplied).has_value());

  memgraph::utils::SetFipsStatus({.enabled = true});
  ASSERT_THROW(UserDefinedHash(supplied), AuthException);
}

// pbkdf2-sha256 is the approved algorithm, so its pre-computed hash is the one
// FIPS mode accepts.
TEST_F(AuthFipsMode, UserSuppliedPBKDF2HashIsAccepted) {
  memgraph::utils::SetFipsStatus({.enabled = true});
  auto hash = UserDefinedHash(kPbkdf2HelloLiteral);
  ASSERT_TRUE(hash.has_value());
  ASSERT_EQ(hash->HashAlgo(), PasswordHashAlgorithm::PBKDF2_SHA256);
  ASSERT_TRUE(hash->VerifyPassword("hello"));
  ASSERT_FALSE(hash->VerifyPassword("hellp"));
}

// Everything must behave exactly as before when the flag is off.
TEST_F(AuthFipsMode, LegacyAlgorithmsUnaffectedWhenDisabled) {
  ASSERT_FALSE(memgraph::utils::FipsEnabled());
  for (auto const *algo : {"bcrypt", "sha256", "sha256-multiple", "pbkdf2-sha256"}) {
    SetHashAlgorithm(algo);
    auto hash = HashPassword("hello");
    ASSERT_TRUE(hash.VerifyPassword("hello")) << algo;
    ASSERT_FALSE(hash.VerifyPassword("hello1")) << algo;
  }
}

TEST_F(AuthWithVariousEncryptionAlgorithms, SetEncryptionAlgorithmNonsenseThrow) {
  ASSERT_THROW(SetHashAlgorithm("abcd"), AuthException);
}

TEST_F(AuthWithVariousEncryptionAlgorithms, SetEncryptionAlgorithmEmptyThrow) {
  ASSERT_THROW(SetHashAlgorithm(""), AuthException);
}

class AuthWithStorageWithVariousEncryptionAlgorithms : public ::testing::Test {
 protected:
  void SetUp() override {
    memgraph::utils::EnsureDir(test_folder);
    SetHashAlgorithm("bcrypt");

    memgraph::license::global_license_checker.EnableTesting();
  }

  void TearDown() override { fs::remove_all(test_folder); }

  fs::path test_folder{fs::temp_directory_path() / "MG_tests_unit_auth"};

  std::optional<UserOrRole> Authenticate(const std::string &username, const std::string &password) {
    return memgraph::auth::Authenticate(synched_auth, username, password);
  }

  Auth::Config auth_config{};
  SynchedAuth synched_auth{test_folder / ("unit_auth_test_" + std::to_string(static_cast<int>(getpid()))), auth_config};
  Auth &auth{*synched_auth.Lock()};
};

TEST_F(AuthWithStorageWithVariousEncryptionAlgorithms, AddUserDefault) {
  auto user = AddUser(auth, "Alice", "alice");
  ASSERT_TRUE(user);
  ASSERT_EQ(user->username(), "alice");
}

TEST_F(AuthWithStorageWithVariousEncryptionAlgorithms, AddUserSha256) {
  SetHashAlgorithm("sha256");
  auto user = AddUser(auth, "Alice", "alice");
  ASSERT_TRUE(user);
  ASSERT_EQ(user->username(), "alice");
}

TEST_F(AuthWithStorageWithVariousEncryptionAlgorithms, AddUserSha256_1024) {
  SetHashAlgorithm("sha256-multiple");
  auto user = AddUser(auth, "Alice", "alice");
  ASSERT_TRUE(user);
  ASSERT_EQ(user->username(), "alice");
}

TEST_F(AuthWithStorageWithVariousEncryptionAlgorithms, AddUserPBKDF2Sha256) {
  SetHashAlgorithm("pbkdf2-sha256");
  auto user = AddUser(auth, "Alice", "alice");
  ASSERT_TRUE(user);
  ASSERT_EQ(user->username(), "alice");
  ASSERT_TRUE(Authenticate("Alice", "alice"));
  ASSERT_FALSE(Authenticate("Alice", "bob"));
}

TEST(Serialize, HashedPassword) {
  for (auto algo : {PasswordHashAlgorithm::BCRYPT,
                    PasswordHashAlgorithm::SHA256,
                    PasswordHashAlgorithm::SHA256_MULTIPLE,
                    PasswordHashAlgorithm::PBKDF2_SHA256}) {
    auto sut = HashPassword("password", algo);
    nlohmann::json j = sut;
    auto ret = j.get<HashedPassword>();
    ASSERT_EQ(sut, ret);
    ASSERT_TRUE(ret.VerifyPassword("password"));
  }
}

#ifdef MG_ENTERPRISE

TEST_F(AuthWithStorage, UserImpersonationWUser) {
  ASSERT_TRUE(AddUser(*auth, "admin"));
  ASSERT_TRUE(AddUser(*auth, "user"));
  ASSERT_TRUE(AddUser(*auth, "another_user"));

  // User has no permissions by deafult; add some
  auto user = auth->GetUser("user");
  auto another_user = auth->GetUser("another_user");
  ASSERT_TRUE(user);
  ASSERT_TRUE(another_user);

  // it's not enough to have permission, you need to specify who you are allowed to impersonate
  auto admin = auth->GetUser("admin");
  ASSERT_TRUE(admin);
  admin->permissions().Grant(Permission::IMPERSONATE_USER);
  ASSERT_FALSE(admin->CanImpersonate(*user));
  ASSERT_FALSE(admin->CanImpersonate(*another_user));

  // allow impersonation of only "another_user"
  admin->GrantUserImp({*another_user});
  ASSERT_FALSE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));

  // allow admin to impersonate anyone
  admin->GrantUserImp();
  ASSERT_TRUE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));

  // deny impersonation of only "user"
  admin->DenyUserImp({*user});
  ASSERT_FALSE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));

  // Reload user
  auth->SaveUser(*admin);
  admin = auth->GetUser("admin");
  ASSERT_TRUE(admin);
  // deny impersonation of only "user"
  admin->DenyUserImp({*user});
  ASSERT_FALSE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));
}

TEST_F(AuthWithStorage, UserImpersonationWRole) {
  ASSERT_TRUE(auth->AddRole("admin"));
  ASSERT_TRUE(AddUser(*auth, "user"));
  ASSERT_TRUE(AddUser(*auth, "another_user"));

  // User has no permissions by deafult; add some
  auto user = auth->GetUser("user");
  auto another_user = auth->GetUser("another_user");
  ASSERT_TRUE(user);
  ASSERT_TRUE(another_user);
  user->permissions().Grant(Permission::MATCH);

  // even the admin can impersonate by default
  auto admin = auth->GetRole("admin");
  ASSERT_TRUE(admin);
  admin->permissions().Grant(Permission::IMPERSONATE_USER);
  auto const role_can_impersonate = [&admin](User const &target) {
    return Roles{std::unordered_set<Role>{*admin}}.CanImpersonate(target);
  };
  ASSERT_FALSE(role_can_impersonate(*user));
  ASSERT_FALSE(role_can_impersonate(*another_user));

  // allow impersonation of only "another_user"
  admin->GrantUserImp({*another_user});
  ASSERT_FALSE(role_can_impersonate(*user));
  ASSERT_TRUE(role_can_impersonate(*another_user));

  // allow admin to impersonate anyone
  admin->GrantUserImp();
  ASSERT_TRUE(role_can_impersonate(*user));
  ASSERT_TRUE(role_can_impersonate(*another_user));

  // deny impersonation of only "user"
  admin->DenyUserImp({*user});
  ASSERT_FALSE(role_can_impersonate(*user));
  ASSERT_TRUE(role_can_impersonate(*another_user));

  // user should have the same provoledges as its role
  user->ClearAllRoles();
  user->AddRole(*admin);
  ASSERT_FALSE(user->CanImpersonate(*user));
  ASSERT_TRUE(user->CanImpersonate(*another_user));

  // Reload role
  auth->SaveRole(*admin);
  admin = auth->GetRole("admin");
  ASSERT_TRUE(admin);
  ASSERT_FALSE(user->CanImpersonate(*user));
  ASSERT_TRUE(user->CanImpersonate(*another_user));
}

TEST_F(AuthWithStorage, UserImpersonationWUserAndRole) {
  ASSERT_TRUE(AddUser(*auth, "admin"));
  ASSERT_TRUE(auth->AddRole("admin_role"));
  ASSERT_TRUE(AddUser(*auth, "user"));
  ASSERT_TRUE(AddUser(*auth, "another_user"));

  // User has no permissions by default; add some
  auto user = auth->GetUser("user");
  auto another_user = auth->GetUser("another_user");
  ASSERT_TRUE(user);
  ASSERT_TRUE(another_user);
  user->permissions().Grant(Permission::MATCH);

  // even the admin can impersonate by default
  auto admin_role = auth->GetRole("admin_role");
  ASSERT_TRUE(admin_role);
  auto admin = auth->GetUser("admin");
  ASSERT_TRUE(admin);
  admin->permissions().Grant(Permission::IMPERSONATE_USER);
  admin->ClearAllRoles();
  admin->AddRole(*admin_role);
  ASSERT_FALSE(admin->CanImpersonate(*user));
  ASSERT_FALSE(admin->CanImpersonate(*another_user));

  // allow impersonation of only "another_user"
  admin->GrantUserImp({*another_user});
  ASSERT_FALSE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));

  // allow role to impersonate "user"
  admin_role->GrantUserImp({*user});
  admin->ClearAllRoles();
  admin->AddRole(*admin_role);  // update role
  ASSERT_TRUE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));

  // allow admin to impersonate anyone
  admin->GrantUserImp();
  ASSERT_TRUE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));

  // deny role to impersonate "user"
  admin_role->DenyUserImp({*user});
  admin->ClearAllRoles();
  admin->AddRole(*admin_role);  // update role
  ASSERT_FALSE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));

  // allow role to impersonate anyone
  admin_role->GrantUserImp();
  admin->ClearAllRoles();
  admin->AddRole(*admin_role);  // update role
  ASSERT_TRUE(admin->CanImpersonate(*user));
  ASSERT_TRUE(admin->CanImpersonate(*another_user));

  // deny admin to impersonate "another_user"
  admin->DenyUserImp({*another_user});
  ASSERT_TRUE(admin->CanImpersonate(*user));
  ASSERT_FALSE(admin->CanImpersonate(*another_user));
}

TEST_F(V1Auth, MigrationTestV1ToV2) {
  // Check if migration was successful
  ASSERT_TRUE(auth->HasUsers());
  ASSERT_FALSE(auth->AllRoles().empty());

  // Check for specific users
  auto user1 = auth->GetUser("user1");
  auto user2 = auth->GetUser("user2");
  ASSERT_TRUE(user1);
  ASSERT_TRUE(user2);

  // Check for specific roles
  auto role1 = auth->GetRole("role1");
  auto role2 = auth->GetRole("role2");
  ASSERT_TRUE(role1);
  ASSERT_TRUE(role2);

  // Check that each user is connected to a role
  ASSERT_EQ(user1->roles().size(), 1);
  ASSERT_EQ(user2->roles().size(), 1);

  // Verify the role assignments
  ASSERT_EQ(user1->roles().rolenames().front(), "role1");
  ASSERT_EQ(user2->roles().rolenames().front(), "role2");
}

TEST_F(V2Auth, MigrationTestV2ToV3) {
  ASSERT_TRUE(auth->HasUsers());
  ASSERT_FALSE(auth->AllRoles().empty());

  auto const user1 = auth->GetUser("user1");
  ASSERT_TRUE(user1);
  auto const &user1_label_perms = user1->GetFineGrainedAccessLabelPermissions();
  ASSERT_FALSE(user1_label_perms.GetGlobalGrants().has_value());
  ASSERT_FALSE(user1_label_perms.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(user1_label_perms.GetRules().empty());
  auto const &user1_edge_perms = user1->GetFineGrainedAccessEdgeTypePermissions();
  ASSERT_FALSE(user1_edge_perms.GetGlobalGrants().has_value());
  ASSERT_FALSE(user1_edge_perms.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(user1_edge_perms.GetRules().empty());

  auto const user2 = auth->GetUser("user2");
  ASSERT_TRUE(user2);
  auto const &user2_label_perms = user2->GetFineGrainedAccessLabelPermissions();
  // Legacy NOTHING (0) is migrated to global deny of all permissions
  ASSERT_TRUE(user2_label_perms.GetGlobalStrongDenies().has_value());
  ASSERT_EQ(user2_label_perms.GetGlobalStrongDenies().value(), static_cast<uint64_t>(kAllLabelPermissions));
  ASSERT_TRUE(user2_label_perms.GetRules().empty());
  auto const &user2_edge_perms = user2->GetFineGrainedAccessEdgeTypePermissions();
  ASSERT_TRUE(user2_edge_perms.GetGlobalGrants().has_value());
  ASSERT_EQ(user2_edge_perms.GetGlobalGrants().value(), static_cast<uint64_t>(FineGrainedPermission::READ));
  ASSERT_TRUE(user2_edge_perms.GetRules().empty());

  auto const role1 = auth->GetRole("role1");
  ASSERT_TRUE(role1);
  auto const &role1_label_perms = role1->GetFineGrainedAccessLabelPermissions();
  ASSERT_TRUE(role1_label_perms.GetGlobalGrants().has_value());
  ASSERT_EQ(role1_label_perms.GetGlobalGrants().value(),
            static_cast<uint64_t>(kVertexLabelUpdatePermissions | FineGrainedPermission::READ));
  ASSERT_TRUE(role1_label_perms.GetRules().empty());
  auto const &role1_edge_perms = role1->GetFineGrainedAccessEdgeTypePermissions();
  ASSERT_TRUE(role1_edge_perms.GetGlobalGrants().has_value());
  ASSERT_EQ(role1_edge_perms.GetGlobalGrants().value(),
            static_cast<uint64_t>(FineGrainedPermission::CREATE | FineGrainedPermission::DELETE |
                                  FineGrainedPermission::SET_PROPERTY | FineGrainedPermission::READ));
  ASSERT_TRUE(role1_edge_perms.GetRules().empty());
}

TEST_F(V3Auth, MigrationTestV3ToV4) {
  ASSERT_TRUE(auth->HasUsers());
  ASSERT_FALSE(auth->AllRoles().empty());

  // user1: no fine-grained permissions of their own — check user-level only (role perms are separate)
  auto const user1 = auth->GetUser("user1");
  ASSERT_TRUE(user1);
  auto const u1_label = user1->GetUserFineGrainedAccessLabelPermissions();
  ASSERT_FALSE(u1_label.GetGlobalGrants().has_value());
  ASSERT_FALSE(u1_label.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(u1_label.GetRules().empty());
  auto const u1_edge = user1->GetUserFineGrainedAccessEdgeTypePermissions();
  ASSERT_FALSE(u1_edge.GetGlobalGrants().has_value());
  ASSERT_FALSE(u1_edge.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(u1_edge.GetRules().empty());

  // user2: label global_permission=0 (NOTHING) -> deny all; edge unset
  auto const user2 = auth->GetUser("user2");
  ASSERT_TRUE(user2);
  auto const u2_label = user2->GetUserFineGrainedAccessLabelPermissions();
  ASSERT_FALSE(u2_label.GetGlobalGrants().has_value());
  ASSERT_TRUE(u2_label.GetGlobalStrongDenies().has_value());
  ASSERT_EQ(u2_label.GetGlobalStrongDenies().value(), static_cast<uint64_t>(kAllLabelPermissions));
  ASSERT_TRUE(u2_label.GetRules().empty());
  auto const u2_edge = user2->GetUserFineGrainedAccessEdgeTypePermissions();
  ASSERT_FALSE(u2_edge.GetGlobalGrants().has_value());
  ASSERT_FALSE(u2_edge.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(u2_edge.GetRules().empty());

  // user3: label global_permission=3 (READ|UPDATE) -> UPDATE expands for labels
  //        edge global_permission=1 (READ) -> unchanged
  auto const user3 = auth->GetUser("user3");
  ASSERT_TRUE(user3);
  auto const u3_label = user3->GetUserFineGrainedAccessLabelPermissions();
  ASSERT_TRUE(u3_label.GetGlobalGrants().has_value());
  ASSERT_EQ(u3_label.GetGlobalGrants().value(),
            static_cast<uint64_t>(FineGrainedPermission::READ | kVertexLabelUpdatePermissions));
  ASSERT_FALSE(u3_label.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(u3_label.GetRules().empty());
  auto const u3_edge = user3->GetUserFineGrainedAccessEdgeTypePermissions();
  ASSERT_TRUE(u3_edge.GetGlobalGrants().has_value());
  ASSERT_EQ(u3_edge.GetGlobalGrants().value(), static_cast<uint64_t>(FineGrainedPermission::READ));
  ASSERT_FALSE(u3_edge.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(u3_edge.GetRules().empty());

  // role1: label per-entity rule granted=0 (NOTHING) -> deny all rule; edge unset
  auto const role1 = auth->GetRole("role1");
  ASSERT_TRUE(role1);
  auto const &r1_label = role1->GetFineGrainedAccessLabelPermissions();
  ASSERT_FALSE(r1_label.GetGlobalGrants().has_value());
  ASSERT_FALSE(r1_label.GetGlobalStrongDenies().has_value());
  ASSERT_EQ(r1_label.GetRules().size(), 1);
  ASSERT_EQ(r1_label.GetRules()[0].strong_denies, kAllLabelPermissions);
  ASSERT_EQ(r1_label.GetRules()[0].grants, FineGrainedPermission::NONE);
  auto const &r1_edge = role1->GetFineGrainedAccessEdgeTypePermissions();
  ASSERT_FALSE(r1_edge.GetGlobalGrants().has_value());
  ASSERT_FALSE(r1_edge.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(r1_edge.GetRules().empty());

  // role2: label global_permission=27 (READ|UPDATE|CREATE|DELETE) -> UPDATE expands
  //        edge per-entity rule granted=3 (READ|UPDATE=SET_PROPERTY) -> granted=READ|SET_PROPERTY, denied=0
  auto const role2 = auth->GetRole("role2");
  ASSERT_TRUE(role2);
  auto const &r2_label = role2->GetFineGrainedAccessLabelPermissions();
  ASSERT_TRUE(r2_label.GetGlobalGrants().has_value());
  ASSERT_EQ(r2_label.GetGlobalGrants().value(),
            static_cast<uint64_t>(FineGrainedPermission::READ | kVertexLabelUpdatePermissions |
                                  FineGrainedPermission::CREATE | FineGrainedPermission::DELETE));
  ASSERT_FALSE(r2_label.GetGlobalStrongDenies().has_value());
  ASSERT_TRUE(r2_label.GetRules().empty());
  auto const &r2_edge = role2->GetFineGrainedAccessEdgeTypePermissions();
  ASSERT_FALSE(r2_edge.GetGlobalGrants().has_value());
  ASSERT_FALSE(r2_edge.GetGlobalStrongDenies().has_value());
  ASSERT_EQ(r2_edge.GetRules().size(), 1);
  ASSERT_EQ(r2_edge.GetRules()[0].grants, FineGrainedPermission::READ | FineGrainedPermission::SET_PROPERTY);
  ASSERT_EQ(r2_edge.GetRules()[0].strong_denies, FineGrainedPermission::NONE);
}

TEST_F(AuthWithStorage, MultiTenantRoleManagement) {
  // Create roles with database access
  ASSERT_TRUE(auth->AddRole("role1"));
  ASSERT_TRUE(auth->AddRole("role2"));

  auto role1 = auth->GetRole("role1");
  auto role2 = auth->GetRole("role2");
  ASSERT_NE(role1, std::nullopt);
  ASSERT_NE(role2, std::nullopt);

  role1->db_access().Grant("db1");
  role1->db_access().Grant("db2");
  role2->db_access().Grant("db2");
  role2->db_access().Grant("db3");

  auth->SaveRole(*role1);
  auth->SaveRole(*role2);

  // Create a user
  ASSERT_TRUE(AddUser(*auth, "test_user"));
  auto user = auth->GetUser("test_user");
  ASSERT_NE(user, std::nullopt);

  // Set multi-tenant roles
  user->AddMultiTenantRole(*role1, "db1");
  user->AddMultiTenantRole(*role1, "db2");
  user->AddMultiTenantRole(*role2, "db2");
  auth->SaveUser(*user);

  // Verify roles are set correctly
  {
    auto roles_db1 = user->GetMultiTenantRoles("db1");
    ASSERT_EQ(roles_db1.size(), 1);
    ASSERT_EQ(roles_db1.begin()->rolename(), "role1");

    auto roles_db2 = user->GetMultiTenantRoles("db2");
    ASSERT_EQ(roles_db2.size(), 2);  // Both role1 and role2 have access to db2
    std::set<std::string> role_names;
    for (const auto &role : roles_db2) {
      role_names.insert(role.rolename());
    }
    ASSERT_EQ(role_names.size(), 2);
    ASSERT_TRUE(role_names.count("role1"));
    ASSERT_TRUE(role_names.count("role2"));

    auto roles_db3 = user->GetMultiTenantRoles("db3");
    ASSERT_EQ(roles_db3.size(), 0);

    // Trying to add a role that doesn't have access to the database should throw
    ASSERT_THROW(user->AddMultiTenantRole(*role1, "db3"), AuthException);
  }

  // Verify durability
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);

    auto roles_db1 = updated_user->GetMultiTenantRoles("db1");
    ASSERT_EQ(roles_db1.size(), 1);
    ASSERT_EQ(roles_db1.begin()->rolename(), "role1");

    auto roles_db2 = updated_user->GetMultiTenantRoles("db2");
    ASSERT_EQ(roles_db2.size(), 2);  // Both role1 and role2 have access to db2
    std::set<std::string> role_names;
    for (const auto &role : roles_db2) {
      role_names.insert(role.rolename());
    }
    ASSERT_EQ(role_names.size(), 2);
    ASSERT_TRUE(role_names.count("role1"));
    ASSERT_TRUE(role_names.count("role2"));

    auto roles_db3 = updated_user->GetMultiTenantRoles("db3");
    ASSERT_EQ(roles_db3.size(), 0);

    // Trying to add a role that doesn't have access to the database should throw
    ASSERT_THROW(updated_user->AddMultiTenantRole(*role1, "db3"), AuthException);
  }
}

TEST_F(AuthWithStorage, MultiTenantRoleClearRole) {
  // Create a role with database access
  ASSERT_TRUE(auth->AddRole("test_role"));
  auto role = auth->GetRole("test_role");
  ASSERT_NE(role, std::nullopt);

  role->db_access().Grant("db1");
  role->db_access().Grant("db2");
  auth->SaveRole(*role);

  // Create a user and set multi-tenant roles
  ASSERT_TRUE(AddUser(*auth, "test_user"));
  auto user = auth->GetUser("test_user");
  ASSERT_NE(user, std::nullopt);

  user->AddMultiTenantRole(*role, "db1");
  user->AddMultiTenantRole(*role, "db2");
  auth->SaveUser(*user);

  // Verify roles are set
  auto updated_user = auth->GetUser("test_user");
  ASSERT_NE(updated_user, std::nullopt);
  ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
  ASSERT_EQ(updated_user->GetMultiTenantRoles("db2").size(), 1);

  // Clear all roles (should clear multi-tenant roles too)
  updated_user->ClearAllRoles();
  auth->SaveUser(*updated_user);

  // Verify all roles are cleared
  auto final_user = auth->GetUser("test_user");
  ASSERT_NE(final_user, std::nullopt);
  ASSERT_EQ(final_user->GetMultiTenantRoles("db1").size(), 0);
  ASSERT_EQ(final_user->GetMultiTenantRoles("db2").size(), 0);
  ASSERT_TRUE(final_user->roles().empty());
}

TEST_F(AuthWithStorage, MultiTenantRoleRemoveUser) {
  // Create a role with database access
  ASSERT_TRUE(auth->AddRole("test_role"));
  auto role = auth->GetRole("test_role");
  ASSERT_NE(role, std::nullopt);

  role->db_access().Grant("db1");
  auth->SaveRole(*role);

  // Create a user and set multi-tenant role
  ASSERT_TRUE(AddUser(*auth, "test_user"));
  auto user = auth->GetUser("test_user");
  ASSERT_NE(user, std::nullopt);

  user->AddMultiTenantRole(*role, "db1");
  auth->SaveUser(*user);

  // Verify user exists with multi-tenant role
  auto existing_user = auth->GetUser("test_user");
  ASSERT_NE(existing_user, std::nullopt);
  ASSERT_EQ(existing_user->GetMultiTenantRoles("db1").size(), 1);

  // Remove the user
  ASSERT_TRUE(auth->RemoveUser("test_user", nullptr));

  // Verify user is removed
  auto removed_user = auth->GetUser("test_user");
  ASSERT_EQ(removed_user, std::nullopt);
}

TEST_F(AuthWithStorage, MultiTenantRoleWithGlobalRoles) {
  // Create roles
  ASSERT_TRUE(auth->AddRole("global_role"));
  ASSERT_TRUE(auth->AddRole("mt_role"));

  auto global_role = auth->GetRole("global_role");
  auto mt_role = auth->GetRole("mt_role");
  ASSERT_NE(global_role, std::nullopt);
  ASSERT_NE(mt_role, std::nullopt);

  global_role->db_access().Grant("db1");
  global_role->db_access().Grant("db2");
  mt_role->db_access().Grant("db1");

  auth->SaveRole(*global_role);
  auth->SaveRole(*mt_role);

  // Create a user
  ASSERT_TRUE(AddUser(*auth, "test_user"));
  auto user = auth->GetUser("test_user");
  ASSERT_NE(user, std::nullopt);

  // Set global role
  user->ClearAllRoles();
  user->AddRole(*global_role);
  auth->SaveUser(*user);

  // Try to set the same role as multi-tenant role (should fail)
  ASSERT_THROW(user->AddMultiTenantRole(*global_role, "db1"), AuthException);

  // Try to set different role as multi-tenant role (should succeed)
  ASSERT_NO_THROW(user->AddMultiTenantRole(*mt_role, "db1"));
  auth->SaveUser(*user);

  // Verify both roles are present
  auto updated_user = auth->GetUser("test_user");
  ASSERT_NE(updated_user, std::nullopt);
  ASSERT_EQ(updated_user->roles().size(), 2);  // global_role + mt_role
  ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
  ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").begin()->rolename(), "mt_role");

  // Clear global roles
  updated_user->ClearAllRoles();
  auth->SaveUser(*updated_user);

  // Now should be able to set global_role as multi-tenant role
  ASSERT_NO_THROW(updated_user->AddMultiTenantRole(*global_role, "db1"));
  auth->SaveUser(*updated_user);

  auto final_user = auth->GetUser("test_user");
  ASSERT_NE(final_user, std::nullopt);
  ASSERT_EQ(final_user->GetMultiTenantRoles("db1").size(), 1);
  ASSERT_EQ(final_user->GetMultiTenantRoles("db1").begin()->rolename(), "global_role");
}

TEST_F(AuthWithStorage, MultiTenantRoleEdgeCases) {
  // Create a user without any multi-tenant roles
  ASSERT_TRUE(AddUser(*auth, "test_user"));
  auto user = auth->GetUser("test_user");
  ASSERT_NE(user, std::nullopt);

  // Test getting roles for non-existent database
  auto roles = user->GetMultiTenantRoles("non_existent_db");
  ASSERT_EQ(roles.size(), 0);

  // Test clearing roles for non-existent database
  ASSERT_NO_THROW(user->ClearMultiTenantRoles("non_existent_db"));

  // Test with role that has access to multiple databases
  ASSERT_TRUE(auth->AddRole("test_role"));
  auto role = auth->GetRole("test_role");
  ASSERT_NE(role, std::nullopt);

  role->db_access().Grant("db1");
  role->db_access().Grant("db2");
  auth->SaveRole(*role);

  user->AddMultiTenantRole(*role, "db1");
  auth->SaveUser(*user);

  // Verify role is set for db1 but not db2
  auto updated_user = auth->GetUser("test_user");
  ASSERT_NE(updated_user, std::nullopt);
  ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
  ASSERT_EQ(updated_user->GetMultiTenantRoles("db2").size(), 0);

  // Test setting role for db2 as well
  updated_user->AddMultiTenantRole(*role, "db2");
  auth->SaveUser(*updated_user);

  auto final_user = auth->GetUser("test_user");
  ASSERT_NE(final_user, std::nullopt);
  ASSERT_EQ(final_user->GetMultiTenantRoles("db1").size(), 1);
  ASSERT_EQ(final_user->GetMultiTenantRoles("db2").size(), 1);

  // Test clearing one database
  final_user->ClearMultiTenantRoles("db1");
  auth->SaveUser(*final_user);

  auto cleared_user = auth->GetUser("test_user");
  ASSERT_NE(cleared_user, std::nullopt);
  ASSERT_EQ(cleared_user->GetMultiTenantRoles("db1").size(), 0);
  ASSERT_EQ(cleared_user->GetMultiTenantRoles("db2").size(), 1);
}

TEST_F(AuthWithStorage, MultiTenantRoleRemoveRole) {
  // Create a role with database access
  ASSERT_TRUE(auth->AddRole("test_role"));
  auto role = auth->GetRole("test_role");
  ASSERT_NE(role, std::nullopt);

  role->db_access().Grant("db1");
  auth->SaveRole(*role);

  // Create a user and set multi-tenant role
  ASSERT_TRUE(AddUser(*auth, "test_user"));
  auto user = auth->GetUser("test_user");
  ASSERT_NE(user, std::nullopt);

  user->AddMultiTenantRole(*role, "db1");
  auth->SaveUser(*user);

  // Verify user is updated
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
    ASSERT_EQ(updated_user->roles().size(), 1);
  }

  // Unassign role before removing
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    updated_user->ClearAllRoles();
    auth->SaveUser(*updated_user);
  }

  // Remove the role
  ASSERT_TRUE(auth->RemoveRole("test_role"));

  // Verify role is removed
  auto removed_role = auth->GetRole("test_role");
  ASSERT_EQ(removed_role, std::nullopt);

  // Re-add the role
  ASSERT_TRUE(auth->AddRole("test_role"));
  role = auth->GetRole("test_role");
  ASSERT_NE(role, std::nullopt);

  role->db_access().Grant("db1");
  auth->SaveRole(*role);

  // Verify user still does not have the role
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 0);
    ASSERT_EQ(updated_user->roles().size(), 0);
  }

  user = auth->GetUser("test_user");
  ASSERT_NE(user, std::nullopt);
  user->AddMultiTenantRole(*role, "db1");
  auth->SaveUser(*user);

  // Verify user is updated
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
    ASSERT_EQ(updated_user->roles().size(), 1);
  }
}

TEST_F(AuthWithStorage, MultiTenantRoleAtDifferentDBs) {
  // Create a role with database access
  ASSERT_TRUE(auth->AddRole("test_role"));
  auto role = auth->GetRole("test_role");
  ASSERT_NE(role, std::nullopt);

  role->db_access().Grant("db1");
  role->db_access().Grant("db2");
  auth->SaveRole(*role);

  // Create a user
  ASSERT_TRUE(AddUser(*auth, "test_user"));
  auto user = auth->GetUser("test_user");
  ASSERT_NE(user, std::nullopt);

  // Verify user has no access to db1 or db2
  ASSERT_FALSE(user->HasAccess("db1"));
  ASSERT_FALSE(user->HasAccess("db2"));

  // Set multi-tenant role
  user->AddMultiTenantRole(*role, "db1");
  auth->SaveUser(*user);

  // Verify user has access to db1 but not db2
  ASSERT_TRUE(user->HasAccess("db1"));
  ASSERT_FALSE(user->HasAccess("db2"));

  // Verify user is updated
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db2").size(), 0);
  }

  // Add role to db2
  user->AddMultiTenantRole(*role, "db2");
  auth->SaveUser(*user);

  // Verify user has access to db1 and db2
  ASSERT_TRUE(user->HasAccess("db1"));
  ASSERT_TRUE(user->HasAccess("db2"));

  // Verify user is updated
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db2").size(), 1);
  }

  // Remove role from db1
  user->ClearMultiTenantRoles("db1");
  auth->SaveUser(*user);

  // Verify user has no access to db1 or db2
  ASSERT_FALSE(user->HasAccess("db1"));
  ASSERT_TRUE(user->HasAccess("db2"));

  // Verify user is updated
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 0);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db2").size(), 1);
  }

  // Remove role from db2
  user->ClearMultiTenantRoles("db2");
  auth->SaveUser(*user);

  // Verify user has no access
  ASSERT_FALSE(user->HasAccess("db1"));
  ASSERT_FALSE(user->HasAccess("db2"));

  // Verify user is updated
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 0);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db2").size(), 0);
  }

  // Re-add role to db1
  user->AddMultiTenantRole(*role, "db1");
  auth->SaveUser(*user);

  // Verify user has access to db1 but not db2
  ASSERT_TRUE(user->HasAccess("db1"));
  ASSERT_FALSE(user->HasAccess("db2"));

  // Verify user is updated
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db2").size(), 0);
  }

  // Re-add role to db2
  user->AddMultiTenantRole(*role, "db2");
  auth->SaveUser(*user);

  // Verify user is updated
  {
    auto updated_user = auth->GetUser("test_user");
    ASSERT_NE(updated_user, std::nullopt);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db1").size(), 1);
    ASSERT_EQ(updated_user->GetMultiTenantRoles("db2").size(), 1);
  }

  // Verify user has access to both databases
  ASSERT_TRUE(user->HasAccess("db1"));
  ASSERT_TRUE(user->HasAccess("db2"));
}

TEST_F(AuthWithStorage, AddProfile) {
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  ASSERT_FALSE(auth->CreateProfile("profile", {}));
}

TEST_F(AuthWithStorage, UpdateProfile) {
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  ASSERT_TRUE(auth->UpdateProfile(
      "profile", {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  ASSERT_TRUE(auth->UpdateProfile("other_profile", {}));
  ASSERT_FALSE(auth->UpdateProfile("non_profile", {}));
}

TEST_F(AuthWithStorage, DropProfile) {
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  ASSERT_TRUE(auth->UpdateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  ASSERT_EQ(auth->DropProfile("profile"), memgraph::auth::UserProfiles::DropResult::kDropped);
  ASSERT_EQ(auth->DropProfile("other_profile"), memgraph::auth::UserProfiles::DropResult::kDropped);
  ASSERT_EQ(auth->DropProfile("non_profile"), memgraph::auth::UserProfiles::DropResult::kAbsent);
}

TEST_F(AuthWithStorage, GetProfile) {
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile("other_profile", {}));
  ASSERT_TRUE(auth->UpdateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  {
    const auto profile = auth->GetProfile("profile");
    ASSERT_TRUE(profile);
    ASSERT_EQ(profile->name, "profile");
    ASSERT_EQ(profile->limits.size(), 0);
  }
  {
    const auto profile = auth->GetProfile("other_profile");
    ASSERT_TRUE(profile);
    ASSERT_EQ(profile->name, "other_profile");
    ASSERT_EQ(profile->limits.size(), 1);
  }
  ASSERT_EQ(auth->DropProfile("profile"), memgraph::auth::UserProfiles::DropResult::kDropped);
  ASSERT_FALSE(auth->GetProfile("profile"));
  ASSERT_EQ(auth->DropProfile("other_profile"), memgraph::auth::UserProfiles::DropResult::kDropped);
  ASSERT_FALSE(auth->GetProfile("other_profile"));
  ASSERT_FALSE(auth->GetProfile("non_profile"));
}

TEST_F(AuthWithStorage, AllProfiles) {
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile("other_profile", {}));
  ASSERT_TRUE(auth->UpdateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  {
    const auto profiles = auth->AllProfiles();
    ASSERT_EQ(profiles.size(), 2);
    for (const auto &profile : profiles) {
      if (profile.name == "profile") {
        ASSERT_EQ(profile.limits.size(), 0);
      } else if (profile.name == "other_profile") {
        ASSERT_EQ(profile.limits.size(), 1);
      } else {
        FAIL() << "Unexpected profile name: " << profile.name;
      }
    }
  }
  ASSERT_EQ(auth->DropProfile("profile"), memgraph::auth::UserProfiles::DropResult::kDropped);
  {
    const auto profiles = auth->AllProfiles();
    ASSERT_EQ(profiles.size(), 1);
    for (const auto &profile : profiles) {
      if (profile.name == "other_profile") {
        ASSERT_EQ(profile.limits.size(), 1);
      } else {
        FAIL() << "Unexpected profile name: " << profile.name;
      }
    }
  }
  ASSERT_EQ(auth->DropProfile("other_profile"), memgraph::auth::UserProfiles::DropResult::kDropped);
  ASSERT_EQ(auth->AllProfiles().size(), 0);
}

TEST_F(AuthWithStorage, SetProfile) {
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile("other_profile", {}));
  ASSERT_TRUE(auth->UpdateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));

  ASSERT_TRUE(AddUser(*auth, "user"));

  ASSERT_NO_THROW(auth->SetProfile("profile", "user"));
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_TRUE(profile);
    ASSERT_EQ(*profile, "profile");
  }
  ASSERT_NO_THROW(auth->SetProfile("other_profile", "user"));
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_TRUE(profile);
    ASSERT_EQ(*profile, "other_profile");
  }
  ASSERT_THROW(auth->SetProfile("non_profile", "user"), memgraph::auth::AuthException);
  // NOTE: We don't check for non-existing profiles in the new architecture
  ASSERT_NO_THROW(auth->SetProfile("profile", "non_user"));
}

TEST_F(AuthWithStorage, SetProfileFoldsUsernameAcrossProfileOps) {
  ASSERT_TRUE(auth->CreateProfile(
      "profile", {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  ASSERT_TRUE(auth->CreateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{2UL}}}));
  ASSERT_TRUE(AddUser(*auth, "alice"));

  ASSERT_TRUE(auth->SetProfile("profile", "Alice").has_value());
  EXPECT_EQ(auth->GetProfileForUsername("alice"), "profile");
  EXPECT_EQ(auth->GetProfileForUsername("ALICE"), "profile");
  EXPECT_EQ(auth->GetProfileForUsername("Alice"), "profile");

  ASSERT_TRUE(auth->SetProfile("other_profile", "ALICE").has_value());
  EXPECT_TRUE(auth->GetUsernamesForProfile("profile").empty());
  {
    const auto members = auth->GetUsernamesForProfile("other_profile");
    EXPECT_EQ(members.size(), 1U);
    EXPECT_TRUE(members.contains("alice"));
  }

  auth->RevokeProfile("AliCe");
  EXPECT_FALSE(auth->GetProfileForUsername("alice"));
}

TEST_F(AuthWithStorage, CreateOrUpdateProfileFoldsReplicaPayload) {
  ASSERT_TRUE(auth->CreateOrUpdateProfile(
      "limited",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}},
      {"TestUser"}));
  EXPECT_EQ(auth->GetProfileForUsername("testuser"), "limited");
  EXPECT_EQ(auth->GetProfileForUsername("TestUser"), "limited");

  ASSERT_TRUE(auth->CreateOrUpdateProfile(
      "limited",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}},
      {"TESTUSER"}));
  {
    const auto members = auth->GetUsernamesForProfile("limited");
    EXPECT_EQ(members.size(), 1U);
    EXPECT_TRUE(members.contains("testuser"));
  }
}

// Role-based profile management is no longer supported in the new architecture

TEST_F(AuthWithStorage, SetProfileUserWRole) {
  // In the new architecture, only users can have profiles, not roles
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile("other_profile", {}));
  ASSERT_TRUE(auth->UpdateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{10UL}}}));

  ASSERT_TRUE(AddUser(*auth, "user"));
  ASSERT_TRUE(auth->AddRole("role"));

  // Set role for user
  auto user = auth->GetUser("user");
  user->ClearAllRoles();
  user->AddRole(*auth->GetRole("role"));
  auth->SaveUser(*user);

  // Set profile for user
  ASSERT_NO_THROW(auth->SetProfile("profile", "user"));
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_TRUE(profile);
    ASSERT_EQ(*profile, "profile");
  }

  // Change profile for user
  ASSERT_NO_THROW(auth->SetProfile("other_profile", "user"));
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_TRUE(profile);
    ASSERT_EQ(*profile, "other_profile");
  }

  // Update profile and set it again
  auth->UpdateProfile("profile",
                      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}});
  ASSERT_NO_THROW(auth->SetProfile("profile", "user"));
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_TRUE(profile);
    ASSERT_EQ(*profile, "profile");
  }

  // Unassign role before removing
  {
    auto u = auth->GetUser("user");
    u->ClearAllRoles();
    auth->SaveUser(*u);
  }

  // Remove role and verify profile is still there
  auth->RemoveRole("role");
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_TRUE(profile);
    ASSERT_EQ(*profile, "profile");
  }
}

TEST_F(AuthWithStorage, RevokeProfile) {
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile("other_profile", {}));
  ASSERT_TRUE(auth->UpdateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));

  ASSERT_TRUE(AddUser(*auth, "user"));

  ASSERT_NO_THROW(auth->SetProfile("profile", "user"));
  ASSERT_TRUE(auth->GetProfileForUsername("user"));
  ASSERT_NO_THROW(auth->RevokeProfile("user"));
  ASSERT_FALSE(auth->GetProfileForUsername("user"));
  ASSERT_NO_THROW(auth->RevokeProfile("user"));
  // NOTE: We don't check for non-existing users in the new architecture
  ASSERT_NO_THROW(auth->RevokeProfile("non_user"));

  ASSERT_NO_THROW(auth->SetProfile("profile", "user"));
  ASSERT_EQ(auth->DropProfile("profile"), memgraph::auth::UserProfiles::DropResult::kDropped);
  ASSERT_FALSE(auth->GetProfileForUsername("user"));
}

// Role-based profile management is no longer supported in the new architecture

TEST_F(AuthWithStorage, RevokeProfileUserWRole) {
  // In the new architecture, only users can have profiles, not roles
  ASSERT_TRUE(auth->CreateProfile(
      "profile", {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));
  ASSERT_TRUE(auth->CreateProfile("other_profile", {}));
  ASSERT_TRUE(auth->UpdateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{10UL}}}));

  ASSERT_TRUE(AddUser(*auth, "user"));
  ASSERT_TRUE(auth->AddRole("role"));

  // Set role for user
  auto user = auth->GetUser("user");
  user->ClearAllRoles();
  user->AddRole(*auth->GetRole("role"));
  auth->SaveUser(*user);

  // Set profile for user
  ASSERT_NO_THROW(auth->SetProfile("profile", "user"));
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_TRUE(profile);
    ASSERT_EQ(*profile, "profile");
  }

  // Change profile for user
  ASSERT_NO_THROW(auth->SetProfile("other_profile", "user"));
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_TRUE(profile);
    ASSERT_EQ(*profile, "other_profile");
  }

  // Revoke profile from user
  ASSERT_NO_THROW(auth->RevokeProfile("user"));
  {
    const auto profile = auth->GetProfileForUsername("user");
    ASSERT_FALSE(profile);
  }
}

TEST_F(AuthWithStorage, GetUsersForProfile) {
  ASSERT_TRUE(auth->CreateProfile("profile", {}));
  ASSERT_TRUE(auth->CreateProfile("other_profile", {}));
  ASSERT_TRUE(auth->UpdateProfile(
      "other_profile",
      {{memgraph::auth::UserProfiles::Limits::kSessions, memgraph::auth::UserProfiles::limit_t{1UL}}}));

  ASSERT_TRUE(AddUser(*auth, "user1"));
  ASSERT_TRUE(AddUser(*auth, "user2"));
  ASSERT_TRUE(AddUser(*auth, "user3"));
  ASSERT_TRUE(AddUser(*auth, "user4"));

  ASSERT_NO_THROW(auth->SetProfile("profile", "user1"));
  {
    const auto users = auth->GetUsernamesForProfile("profile");
    ASSERT_EQ(users.size(), 1);
    ASSERT_TRUE(users.find("user1") != users.end());
  }
  ASSERT_NO_THROW(auth->RevokeProfile("user1"));
  {
    const auto users = auth->GetUsernamesForProfile("profile");
    ASSERT_EQ(users.size(), 0);
  }

  ASSERT_NO_THROW(auth->SetProfile("profile", "user1"));
  ASSERT_NO_THROW(auth->SetProfile("profile", "user2"));
  ASSERT_NO_THROW(auth->SetProfile("profile", "user3"));
  {
    const auto users = auth->GetUsernamesForProfile("profile");
    ASSERT_EQ(users.size(), 3);
    for (const auto &user : users) {
      ASSERT_TRUE(user == "user1" || user == "user2" || user == "user3");
    }
  }
  ASSERT_NO_THROW(auth->RevokeProfile("user3"));
  {
    const auto users = auth->GetUsernamesForProfile("profile");
    ASSERT_EQ(users.size(), 2);
    for (const auto &user : users) {
      ASSERT_TRUE(user == "user1" || user == "user2");
    }
  }
  ASSERT_TRUE(auth->RemoveUser("user2"));
  {
    const auto users = auth->GetUsernamesForProfile("profile");
    // ASSERT_EQ(users.size(), 1);
    // ASSERT_EQ(users[0], "user1");
    // NOTE: We don't check for non-existing users in the new architecture
    ASSERT_EQ(users.size(), 2);
    for (const auto &user : users) {
      ASSERT_TRUE(user == "user1" || user == "user2");
    }
  }
  ASSERT_EQ(auth->DropProfile("profile"), memgraph::auth::UserProfiles::DropResult::kDropped);
  ASSERT_THROW(auth->GetUsernamesForProfile("profile"), memgraph::auth::AuthException);

  ASSERT_EQ(auth->GetUsernamesForProfile("other_profile").size(), 0);
}

// Role-based profile management is no longer supported in the new architecture

TEST(MigrateAuthJson, MigratingCurrentVersionIsIdempotent) {
  memgraph::license::global_license_checker.EnableTesting();

  Role role{"test_role"};
  role.permissions().Grant(Permission::MATCH);
  role.fine_grained_access_handler().label_permissions().Grant({"Person"}, FineGrainedPermission::SET_PROPERTY);
  role.fine_grained_access_handler().label_permissions().GrantGlobal(FineGrainedPermission::READ);
  role.fine_grained_access_handler().edge_type_permissions().Grant({"KNOWS"}, FineGrainedPermission::READ);

  auto const original = role.Serialize();
  auto data = original;
  MigrateAuthJson(data);
  EXPECT_EQ(data, original);
}

#endif  // MG_ENTERPRISE

namespace {
using memgraph::auth::FineGrainedPermission;
using memgraph::auth::kAllEdgeTypePermissions;
using memgraph::auth::kAllLabelPermissions;

constexpr auto kAllLabel = std::to_underlying(kAllLabelPermissions);
constexpr auto kAllEdgeType = std::to_underlying(kAllEdgeTypePermissions);
constexpr auto kRead = std::to_underlying(FineGrainedPermission::READ);
constexpr auto kReadOrSetProperty =
    std::to_underlying(FineGrainedPermission::READ | FineGrainedPermission::SET_PROPERTY);
constexpr auto kLabelUpdateExpanded =
    std::to_underlying(memgraph::auth::kVertexLabelUpdatePermissions | FineGrainedPermission::READ);
constexpr int64_t kUnset = -1;
}  // namespace

TEST(MigrateAuthJson, V4MigrationToCurrentVersion) {
  auto data = nlohmann::json::parse(R"({
    "rolename": "r",
    "permissions": {"grants": 0, "denies": 2},
    "version": 4
  })");
  MigrateAuthJson(data);
  ASSERT_EQ(data["version"], kCurrentEntityVersion);
  auto const role = Role::Deserialize(data);
  ASSERT_EQ(role.permissions().strong_denies(), 2);
  ASSERT_EQ(role.permissions().weak_denies(), 0);
}

TEST(MigrateAuthJson, V2MigrationToCurrentVersion) {
  // CREATE_DELETE (7) -> full label grants
  {
    auto data = nlohmann::json::parse(R"({
      "rolename": "r",
      "permissions": {"grants": 0, "denies": 0},
      "fine_grained_access_handler": {
        "label_permissions": {
          "global_permission": 7
        },
        "edge_type_permissions": {
          "global_permission": 1
        }
      }
    })");
    MigrateAuthJson(data);
    ASSERT_EQ(data["version"], kCurrentEntityVersion);

    ASSERT_FALSE(data.contains("fine_grained_access_handler"));
    ASSERT_TRUE(data.contains("fine_grained_permissions"));

    auto const &lp = data["fine_grained_permissions"]["label_permissions"];
    ASSERT_FALSE(lp.contains("global_permission"));
    ASSERT_TRUE(lp.contains("global_grants"));
    ASSERT_TRUE(lp.contains("global_denies"));
    // V2 CREATE_DELETE (7) -> V3 READ|UPDATE|CREATE|DELETE (27) -> V4 label expansion
    EXPECT_EQ(lp["global_grants"], kAllLabel);
    EXPECT_EQ(lp["global_denies"], kUnset);

    auto const &ep = data["fine_grained_permissions"]["edge_type_permissions"];
    EXPECT_EQ(ep["global_grants"], kRead);
    EXPECT_EQ(ep["global_denies"], kUnset);
  }

  // UPDATE (3) -> label expansion, edge stays as-is
  {
    auto data = nlohmann::json::parse(R"({
      "rolename": "r",
      "permissions": {"grants": 0, "denies": 0},
      "fine_grained_access_handler": {
        "label_permissions": {
          "global_permission": 3
        },
        "edge_type_permissions": {
          "global_permission": 3
        }
      }
    })");
    MigrateAuthJson(data);
    ASSERT_EQ(data["version"], kCurrentEntityVersion);

    auto const &lp = data["fine_grained_permissions"]["label_permissions"];
    // V2 UPDATE (3) -> V3 UPDATE|READ (3) -> V4 label expansion
    EXPECT_EQ(lp["global_grants"], kLabelUpdateExpanded);
    EXPECT_EQ(lp["global_denies"], kUnset);

    auto const &ep = data["fine_grained_permissions"]["edge_type_permissions"];
    // V2 UPDATE (3) -> V3 UPDATE|READ (3) -> V4 edge: no expansion
    EXPECT_EQ(ep["global_grants"], kReadOrSetProperty);
    EXPECT_EQ(ep["global_denies"], kUnset);
  }
}

TEST(MigrateAuthJson, V3MigrationToCurrentVersion) {
  // READ global permission -> global_grants/global_denies
  {
    auto data = nlohmann::json::parse(R"({
      "rolename": "r",
      "permissions": {"grants": 0, "denies": 0},
      "fine_grained_permissions": {
        "label_permissions": {
          "global_permission": 1,
          "permissions": []
        },
        "edge_type_permissions": {
          "global_permission": -1,
          "permissions": []
        }
      }
    })");
    MigrateAuthJson(data);
    ASSERT_EQ(data["version"], kCurrentEntityVersion);

    auto const &lp = data["fine_grained_permissions"]["label_permissions"];
    ASSERT_FALSE(lp.contains("global_permission"));
    EXPECT_EQ(lp["global_grants"], kRead);
    EXPECT_EQ(lp["global_denies"], kUnset);

    auto const &ep = data["fine_grained_permissions"]["edge_type_permissions"];
    ASSERT_FALSE(ep.contains("global_permission"));
    EXPECT_EQ(ep["global_grants"], kUnset);
    EXPECT_EQ(ep["global_denies"], kUnset);
  }

  // NOTHING -> deny all
  {
    auto data = nlohmann::json::parse(R"({
      "username": "u",
      "permissions": {"grants": 0, "denies": 0},
      "fine_grained_permissions": {
        "label_permissions": {
          "global_permission": 0,
          "permissions": []
        },
        "edge_type_permissions": {
          "global_permission": 0,
          "permissions": []
        }
      }
    })");
    MigrateAuthJson(data);
    ASSERT_EQ(data["version"], kCurrentEntityVersion);

    auto const &lp = data["fine_grained_permissions"]["label_permissions"];
    ASSERT_FALSE(lp.contains("global_permission"));
    EXPECT_EQ(lp["global_grants"], kUnset);
    EXPECT_EQ(lp["global_denies"], kAllLabel);

    auto const &ep = data["fine_grained_permissions"]["edge_type_permissions"];
    ASSERT_FALSE(ep.contains("global_permission"));
    EXPECT_EQ(ep["global_grants"], kUnset);
    EXPECT_EQ(ep["global_denies"], kAllEdgeType);
  }

  // Label UPDATE expands to fine-grained bits; edge UPDATE stays as SET_PROPERTY
  {
    auto data = nlohmann::json::parse(R"({
      "rolename": "r",
      "permissions": {"grants": 0, "denies": 0},
      "fine_grained_permissions": {
        "label_permissions": {
          "global_permission": 3,
          "permissions": []
        },
        "edge_type_permissions": {
          "global_permission": 3,
          "permissions": []
        }
      }
    })");
    MigrateAuthJson(data);
    ASSERT_EQ(data["version"], kCurrentEntityVersion);

    auto const &lp = data["fine_grained_permissions"]["label_permissions"];
    ASSERT_FALSE(lp.contains("global_permission"));
    EXPECT_EQ(lp["global_grants"], kLabelUpdateExpanded);

    auto const &ep = data["fine_grained_permissions"]["edge_type_permissions"];
    ASSERT_FALSE(ep.contains("global_permission"));
    EXPECT_EQ(ep["global_grants"], kReadOrSetProperty);
  }

  // Per-entity rules gain denied field and label UPDATE is expanded
  {
    auto data = nlohmann::json::parse(R"({
      "rolename": "r",
      "permissions": {"grants": 0, "denies": 0},
      "fine_grained_permissions": {
        "label_permissions": {
          "global_permission": -1,
          "permissions": [
            {"symbols": ["Person"], "granted": 0, "matching": "ANY"},
            {"symbols": ["Car"], "granted": 3, "matching": "EXACTLY"}
          ]
        },
        "edge_type_permissions": {
          "global_permission": -1,
          "permissions": []
        }
      }
    })");
    MigrateAuthJson(data);
    ASSERT_EQ(data["version"], kCurrentEntityVersion);

    auto const &rules = data["fine_grained_permissions"]["label_permissions"]["permissions"];
    ASSERT_EQ(rules.size(), 2);
    ASSERT_TRUE(rules[0].contains("denied"));

    EXPECT_EQ(rules[0]["granted"], 0);
    EXPECT_EQ(rules[0]["denied"], kAllLabel);
    EXPECT_EQ(rules[0]["matching"], "ANY");

    EXPECT_EQ(rules[1]["granted"], kLabelUpdateExpanded);
    EXPECT_EQ(rules[1]["denied"], 0);
    EXPECT_EQ(rules[1]["matching"], "EXACTLY");
  }
}

// 3.9 stores V3-style bitmasks and a permissions array under the old
// `fine_grained_access_handler` key. The migration must not misclassify this
// as V2 (which would corrupt the bitmasks and wipe the rules array).
TEST(MigrateAuthJson, V39OldKeyWithV3Content) {
  auto data = nlohmann::json::parse(R"({
    "rolename": "system_admin",
    "permissions": {"grants": 0, "denies": 0},
    "fine_grained_access_handler": {
      "label_permissions": {
        "global_permission": 27,
        "permissions": [
          {"symbols": ["Person"], "granted": 1, "matching": "ANY"}
        ]
      },
      "edge_type_permissions": {
        "global_permission": 27,
        "permissions": [
          {"symbols": ["KNOWS"], "granted": 27, "matching": "ANY"}
        ]
      }
    }
  })");
  MigrateAuthJson(data);
  ASSERT_EQ(data["version"], kCurrentEntityVersion);

  ASSERT_FALSE(data.contains("fine_grained_access_handler"));
  ASSERT_TRUE(data.contains("fine_grained_permissions"));

  auto const &lp = data["fine_grained_permissions"]["label_permissions"];
  ASSERT_FALSE(lp.contains("global_permission"));
  // V3 READ|UPDATE|CREATE|DELETE (27) -> V4 label expansion
  EXPECT_EQ(lp["global_grants"], kAllLabel);
  EXPECT_EQ(lp["global_denies"], kUnset);

  // Per-entity rule: READ (1) stays as READ, gains denied=0
  auto const &lp_rules = lp["permissions"];
  ASSERT_EQ(lp_rules.size(), 1);
  EXPECT_EQ(lp_rules[0]["granted"], kRead);
  EXPECT_EQ(lp_rules[0]["denied"], 0);

  auto const &ep = data["fine_grained_permissions"]["edge_type_permissions"];
  ASSERT_FALSE(ep.contains("global_permission"));
  // V3 edge 27 -> V4: no expansion for edge types
  EXPECT_EQ(ep["global_grants"], kAllEdgeType);
  EXPECT_EQ(ep["global_denies"], kUnset);

  // Per-entity rule preserved
  auto const &ep_rules = ep["permissions"];
  ASSERT_EQ(ep_rules.size(), 1);
  EXPECT_EQ(ep_rules[0]["granted"], kAllEdgeType);
  EXPECT_EQ(ep_rules[0]["denied"], 0);
}

TEST(MigrateAuthJson, NoFgaFieldNeedsNoMigration) {
  auto data = nlohmann::json::parse(R"({
    "username": "basic_user",
    "password_hash": null,
    "permissions": {"grants": 0, "denies": 0}
  })");
  auto const original = data;
  MigrateAuthJson(data);
  ASSERT_EQ(data["version"], kCurrentEntityVersion);

  for (auto const &[key, value] : original.items()) {
    EXPECT_EQ(data[key], value) << "Mismatch for key: " << key;
  }
}

// Coordinator privilege model: a session's effective mask is the union of its roles' masks, and a query requiring READ
// is satisfied by READ or WRITE while a query requiring WRITE needs WRITE. A bare role (mask 0) confers nothing.
TEST(CoordinatorPrivileges, EffectiveMaskUnionAndAuthorization) {
  auto const read = static_cast<uint64_t>(Permission::COORDINATOR_READ);
  auto const write = static_cast<uint64_t>(Permission::COORDINATOR_WRITE);

  // Union across multiple role masks (bitwise OR).
  EXPECT_EQ(CoordinatorEffectiveMask(std::vector<uint64_t>{}), 0U);
  EXPECT_EQ(CoordinatorEffectiveMask(std::vector<uint64_t>{0U}), 0U);
  EXPECT_EQ(CoordinatorEffectiveMask(std::vector<uint64_t>{read, 0U}), read);
  EXPECT_EQ(CoordinatorEffectiveMask(std::vector<uint64_t>{read, write}), read | write);
  EXPECT_EQ(CoordinatorEffectiveMask(std::vector<uint64_t>{write, write}), write);

  // A READ requirement is satisfied by READ or WRITE.
  EXPECT_TRUE(CoordinatorMaskSatisfies(read, Permission::COORDINATOR_READ));
  EXPECT_TRUE(CoordinatorMaskSatisfies(write, Permission::COORDINATOR_READ));
  EXPECT_TRUE(CoordinatorMaskSatisfies(read | write, Permission::COORDINATOR_READ));

  // A WRITE requirement needs WRITE; READ alone does not satisfy it.
  EXPECT_TRUE(CoordinatorMaskSatisfies(write, Permission::COORDINATOR_WRITE));
  EXPECT_TRUE(CoordinatorMaskSatisfies(read | write, Permission::COORDINATOR_WRITE));
  EXPECT_FALSE(CoordinatorMaskSatisfies(read, Permission::COORDINATOR_WRITE));

  // A bare role (empty mask) confers nothing.
  EXPECT_FALSE(CoordinatorMaskSatisfies(0U, Permission::COORDINATOR_READ));
  EXPECT_FALSE(CoordinatorMaskSatisfies(0U, Permission::COORDINATOR_WRITE));
}
