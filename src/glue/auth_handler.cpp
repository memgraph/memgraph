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

#include "glue/auth_handler.hpp"
#include <algorithm>
#include <array>
#include <exception>
#include <functional>
#include <map>
#include <range/v3/all.hpp>

#include <optional>
#include <ranges>
#include <sstream>
#include <string_view>
#include <utility>

#include <fmt/format.h>

#include "auth/auth.hpp"
#include "auth/models.hpp"
#include "auth/profiles/user_profiles.hpp"
#include "dbms/constants.hpp"
#include "frontend/ast/ast_visitor.hpp"
#include "glue/auth.hpp"
#include "license/license.hpp"
#include "query/constants.hpp"
#include "query/exceptions.hpp"
#include "utils/logging.hpp"
#include "utils/resource_monitoring.hpp"
#include "utils/string.hpp"
#include "utils/variant_helpers.hpp"

#ifdef MG_ENTERPRISE
namespace r = std::ranges;
#endif

namespace {

struct PermissionForPrivilegeResult {
  std::string permission;
  memgraph::auth::PermissionLevel permission_level;
  std::string description;
  bool weak_deny{false};
};

struct FineGrainedPermissionForPrivilegeResult {
  std::string permission;
#ifdef MG_ENTERPRISE
  uint64_t permission_bitmask{0};
  memgraph::auth::PermissionLevel grant_or_deny{memgraph::auth::PermissionLevel::NEUTRAL};
  bool is_label{false};
  bool weak_deny{false};
#endif
  std::string description;
};

constexpr std::string_view DenyEffective(bool const weak) { return weak ? "WEAK DENY" : "STRONG DENY"; }

constexpr std::string_view DescriptionVerb(memgraph::auth::PermissionLevel const level, bool const weak) {
  if (level == memgraph::auth::PermissionLevel::GRANT) return "GRANTED";
  return weak ? "WEAKLY DENIED" : "DENIED";
}

constexpr int Rank(memgraph::auth::PermissionLevel const level, bool const weak) {
  if (level == memgraph::auth::PermissionLevel::GRANT) return 0;
  return weak ? 2 : 1;
}

PermissionForPrivilegeResult GetPermissionForPrivilegeForUserOrRole(
    const memgraph::auth::Permissions &permissions, const memgraph::query::AuthQuery::Privilege &privilege,
    const std::string &user_or_role) {
  PermissionForPrivilegeResult container;

  const auto permission = memgraph::glue::PrivilegeToPermission(privilege);
  container.permission = memgraph::auth::PermissionToString(permission);
  container.permission_level = permissions.Has(permission);

  switch (container.permission_level) {
    case memgraph::auth::PermissionLevel::GRANT:
      container.description = "GRANTED TO " + user_or_role;
      break;
    case memgraph::auth::PermissionLevel::DENY:
      container.weak_deny = (permissions.strong_denies() & std::to_underlying(permission)) == 0;
      container.description =
          fmt::format("{} TO {}", DescriptionVerb(container.permission_level, container.weak_deny), user_or_role);
      break;
    case memgraph::auth::PermissionLevel::NEUTRAL:
      break;
  }

  return container;
}

std::vector<std::vector<memgraph::query::TypedValue>> ConstructPrivilegesResult(
    const std::vector<PermissionForPrivilegeResult> &privileges) {
  std::vector<std::vector<memgraph::query::TypedValue>> grants;

  grants.reserve(privileges.size());
  for (const auto &permission : privileges) {
    auto const effective = permission.permission_level == memgraph::auth::PermissionLevel::DENY
                               ? std::string{DenyEffective(permission.weak_deny)}
                               : memgraph::auth::PermissionLevelToString(permission.permission_level);
    grants.push_back({memgraph::query::TypedValue(permission.permission),
                      memgraph::query::TypedValue(effective),
                      memgraph::query::TypedValue(permission.description)});
  }

  return grants;
}

std::vector<std::vector<memgraph::query::TypedValue>> ShowUserPrivileges(
    const std::optional<memgraph::auth::User> &user, std::optional<std::string_view> db_name) {
  std::vector<PermissionForPrivilegeResult> privilege_results;

  const auto &permissions = user->GetPermissions(db_name);
  memgraph::auth::Permissions user_level_permissions =
#ifdef MG_ENTERPRISE
      (!db_name || user->has_access(db_name.value())) ? user->permissions() : memgraph::auth::Permissions{};
#else
      user->permissions();
#endif
  const auto &roles_permissions = user->roles().GetPermissions(db_name);

  for (const auto &privilege : memgraph::query::kPrivilegesAll) {
    auto user_permission_result = GetPermissionForPrivilegeForUserOrRole(permissions, privilege, "USER");
    auto user_only_permissions_result =
        GetPermissionForPrivilegeForUserOrRole(user_level_permissions, privilege, "USER");
    auto role_permission_result = GetPermissionForPrivilegeForUserOrRole(roles_permissions, privilege, "ROLE");

    if (user_permission_result.permission_level != memgraph::auth::PermissionLevel::NEUTRAL) {
      std::vector<std::string> full_description;
      if (user_only_permissions_result.permission_level != memgraph::auth::PermissionLevel::NEUTRAL) {
        full_description.emplace_back(user_only_permissions_result.description);
      }
      if (role_permission_result.permission_level != memgraph::auth::PermissionLevel::NEUTRAL) {
        full_description.emplace_back(role_permission_result.description);
      }
      user_permission_result.description = memgraph::utils::Join(full_description, ", ");
      privilege_results.push_back(std::move(user_permission_result));
    }
  }

  return ConstructPrivilegesResult(privilege_results);
}

std::vector<std::vector<memgraph::query::TypedValue>> ShowRolePrivileges(
    const std::optional<memgraph::auth::Role> &role, std::optional<std::string_view> db_name = std::nullopt) {
  std::vector<PermissionForPrivilegeResult> privilege_results;
#ifdef MG_ENTERPRISE
  const auto &permissions = role->GetPermissions(db_name);
#else
  const auto &permissions = role->permissions();
#endif
  for (const auto &privilege : memgraph::query::kPrivilegesAll) {
    auto role_permission_result = GetPermissionForPrivilegeForUserOrRole(permissions, privilege, "ROLE");
    if (role_permission_result.permission_level != memgraph::auth::PermissionLevel::NEUTRAL) {
      privilege_results.push_back(role_permission_result);
    }
  }

  return ConstructPrivilegesResult(privilege_results);
}

#ifdef MG_ENTERPRISE
std::vector<std::vector<memgraph::query::TypedValue>> ShowDatabasePrivileges(
    const std::optional<memgraph::auth::User> &user, const std::optional<memgraph::auth::Roles> &roles) {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast() || (!user && !roles)) {
    return {};
  }

  bool allows = false;
  std::set<std::string> grants;
  std::set<std::string> denies;

  const memgraph::auth::Roles *roles_obj = roles ? &*roles : nullptr;

  if (user) {
    const auto &db = user->db_access();
    allows |= db.GetAllowAll();
    grants.insert(db.GetGrants().begin(), db.GetGrants().end());
    denies.insert(db.GetDenies().begin(), db.GetDenies().end());
    roles_obj = &user->roles();
  }
  if (roles_obj) {
    for (const auto &role : *roles_obj) {
      const auto &role_db = role.db_access();
      allows |= role_db.GetAllowAll();
      grants.insert(role_db.GetGrants().begin(), role_db.GetGrants().end());
      denies.insert(role_db.GetDenies().begin(), role_db.GetDenies().end());
    }
  }

  std::vector<memgraph::query::TypedValue> res;  // First element is a list of granted databases, second of revoked ones
  if (allows) {
    res.emplace_back("*");
  } else {
    std::vector<memgraph::query::TypedValue> grants_vec(grants.cbegin(), grants.cend());
    res.emplace_back(std::move(grants_vec));
  }
  std::vector<memgraph::query::TypedValue> denies_vec(denies.cbegin(), denies.cend());
  res.emplace_back(std::move(denies_vec));
  return {res};
}

std::vector<std::vector<memgraph::query::TypedValue>> ShowDatabasePrivileges(
    const std::optional<memgraph::auth::User> &user) {
  return ShowDatabasePrivileges(user, std::nullopt);
}

std::vector<std::vector<memgraph::query::TypedValue>> ShowDatabasePrivileges(
    const std::optional<memgraph::auth::Roles> &roles) {
  return ShowDatabasePrivileges(std::nullopt, roles);
}

struct FineGrainedMasks {
  uint64_t grants{0};
  uint64_t strong_denies{0};
  uint64_t weak_denies{0};
};

using FineGrainedSources =
    std::vector<std::pair<memgraph::auth::FineGrainedAccessPermissions const *, std::string_view>>;

using FGP = memgraph::auth::FineGrainedPermission;
constexpr std::array kFineGrainedPermissions{FGP::READ,
                                             FGP::SET_PROPERTY,
                                             FGP::CREATE,
                                             FGP::DELETE,
                                             FGP::SET_LABEL,
                                             FGP::REMOVE_LABEL,
                                             FGP::DELETE_EDGE,
                                             FGP::CREATE_EDGE};
static_assert(r::fold_left(kFineGrainedPermissions, FGP::NONE, std::bit_or{}) ==
              (memgraph::auth::kAllLabelPermissions | memgraph::auth::kAllEdgeTypePermissions));

// Returns one entry per resolved level of `merged`, whose description names the sources holding those bits.
std::vector<FineGrainedPermissionForPrivilegeResult> GetFineGrainedPermissionForPrivilege(
    memgraph::auth::FineGrainedAccessPermissions const &merged, FineGrainedSources const &sources,
    std::string const &permission_type) {
  using memgraph::auth::PermissionLevel;
  std::vector<FineGrainedPermissionForPrivilegeResult> fine_grained_permissions;
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return fine_grained_permissions;
  }

  auto const global_masks = [](memgraph::auth::FineGrainedAccessPermissions const &perms) {
    return FineGrainedMasks{.grants = perms.GetGlobalGrants().value_or(0),
                            .strong_denies = perms.GetGlobalStrongDenies().value_or(0),
                            .weak_denies = perms.GetGlobalWeakDenies()};
  };
  auto const rule_masks = [](memgraph::auth::FineGrainedAccessPermissions const &perms,
                             memgraph::auth::FineGrainedAccessRule const &rule) {
    auto const it = r::find_if(perms.GetRules(), [&](auto const &other) {
      return other.symbols == rule.symbols && other.matching_mode == rule.matching_mode;
    });
    if (it == perms.GetRules().end()) return FineGrainedMasks{};
    return FineGrainedMasks{.grants = static_cast<uint64_t>(it->grants),
                            .strong_denies = static_cast<uint64_t>(it->strong_denies),
                            .weak_denies = static_cast<uint64_t>(it->weak_denies)};
  };

  auto add_resolved = [&](std::string const &entity_name,
                          FineGrainedMasks const &masks,
                          std::vector<std::pair<FineGrainedMasks, std::string_view>> const &source_masks,
                          bool is_global) {
    // Keyed by (rank, description) so entries come out as GRANT, then STRONG DENY, then WEAK DENY.
    std::map<std::pair<int, std::string>, FineGrainedPermissionForPrivilegeResult> groups;
    auto const all_bits = masks.grants | masks.strong_denies | masks.weak_denies;
    for (auto const permission : kFineGrainedPermissions) {
      auto const bit = std::to_underlying(permission);
      if ((all_bits & bit) == 0) continue;
      auto const level = memgraph::auth::Resolve(masks.grants, masks.strong_denies, masks.weak_denies, bit);
      if (level == PermissionLevel::NEUTRAL) continue;
      auto const weak = (masks.strong_denies & bit) == 0;

      std::vector<std::string> parts;
      for (auto const &[source, name] : source_masks) {
        auto const source_level = memgraph::auth::Resolve(source.grants, source.strong_denies, source.weak_denies, bit);
        if (source_level == PermissionLevel::NEUTRAL) continue;
        parts.push_back(fmt::format("{}{} PERMISSION {} TO {}",
                                    is_global ? "GLOBAL " : "",
                                    permission_type,
                                    DescriptionVerb(source_level, (source.strong_denies & bit) == 0),
                                    name));
      }
      auto const rank = Rank(level, weak);
      auto description = memgraph::utils::Join(parts, ", ");
      auto &entry = groups[{rank, description}];
      entry.permission = entity_name;
      entry.permission_bitmask |= bit;
      entry.grant_or_deny = level;
      entry.is_label = permission_type == "LABEL";
      entry.weak_deny = level == PermissionLevel::DENY && weak;
      entry.description = std::move(description);
    }
    for (auto &[key, entry] : groups) fine_grained_permissions.push_back(std::move(entry));
  };

  auto build_entity_name = [&](const memgraph::auth::FineGrainedAccessRule &rule) {
    if (rule.symbols.size() == 1 && rule.symbols.contains("*")) {
      return fmt::format("ALL {}S", permission_type);
    }

    std::vector<std::string> sorted_symbols = rule.symbols | ranges::to_vector;
    ranges::sort(sorted_symbols);

    auto const *entity_type = (permission_type == "LABEL") ? "NODES CONTAINING LABELS" : "EDGES OF TYPE";
    std::string entity_name = entity_type;

    auto formatted = sorted_symbols | ranges::views::transform([](auto const &s) { return fmt::format(":{}", s); });
    entity_name += " " + memgraph::utils::Join(formatted, ", ");

    if (permission_type == "LABEL") {
      auto const *matching_str = (rule.matching_mode == memgraph::auth::MatchingMode::EXACTLY) ? "EXACTLY" : "ANY";
      entity_name += fmt::format(" MATCHING {}", matching_str);
    }
    return entity_name;
  };

  std::vector<std::pair<FineGrainedMasks, std::string_view>> source_masks;
  for (auto const &[perms, name] : sources) source_masks.emplace_back(global_masks(*perms), name);
  add_resolved(fmt::format("ALL {}S", permission_type), global_masks(merged), source_masks, true);

  for (auto const &rule : merged.GetRules()) {
    source_masks.clear();
    for (auto const &[perms, name] : sources) source_masks.emplace_back(rule_masks(*perms, rule), name);
    add_resolved(build_entity_name(rule), rule_masks(merged, rule), source_masks, false);
  }

  return fine_grained_permissions;
}

std::vector<std::vector<memgraph::query::TypedValue>> ConstructFineGrainedPrivilegesResult(
    const std::vector<FineGrainedPermissionForPrivilegeResult> &privileges) {
  std::vector<std::vector<memgraph::query::TypedValue>> grants;
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return {};
  }
  grants.reserve(privileges.size());
  for (const auto &permission : privileges) {
    auto const permission_types =
        memgraph::auth::FineGrainedPermissionToString(permission.permission_bitmask, permission.is_label);
    auto const combined_privilege = fmt::format("{} ON {}", permission_types, permission.permission);

    auto const effective = permission.grant_or_deny == memgraph::auth::PermissionLevel::DENY
                               ? DenyEffective(permission.weak_deny)
                               : std::string_view{"GRANT"};

    grants.push_back({memgraph::query::TypedValue(combined_privilege),
                      memgraph::query::TypedValue(effective),
                      memgraph::query::TypedValue(permission.description)});
  }

  return grants;
}

std::vector<std::vector<memgraph::query::TypedValue>> ShowFineGrainedUserPrivileges(
    const std::optional<memgraph::auth::User> &user, std::optional<std::string_view> db_name = std::nullopt) {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return {};
  }

  auto const user_labels = user->GetUserFineGrainedAccessLabelPermissions(db_name);
  auto const role_labels = user->GetRoleFineGrainedAccessLabelPermissions(db_name);
  auto const user_edge_types = user->GetUserFineGrainedAccessEdgeTypePermissions(db_name);
  auto const role_edge_types = user->GetRoleFineGrainedAccessEdgeTypePermissions(db_name);

  auto all_fine_grained_permissions = GetFineGrainedPermissionForPrivilege(
      Merge(user_labels, role_labels), {{&user_labels, "USER"}, {&role_labels, "ROLE"}}, "LABEL");
  all_fine_grained_permissions.append_range(GetFineGrainedPermissionForPrivilege(
      Merge(user_edge_types, role_edge_types), {{&user_edge_types, "USER"}, {&role_edge_types, "ROLE"}}, "EDGE_TYPE"));
  return ConstructFineGrainedPrivilegesResult(all_fine_grained_permissions);
}

std::vector<std::vector<memgraph::query::TypedValue>> ShowFineGrainedRolePrivileges(
    const std::optional<memgraph::auth::Role> &role, std::optional<std::string_view> db_name = std::nullopt) {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return {};
  }
  const auto &label_permissions = role->GetFineGrainedAccessLabelPermissions(db_name);
  const auto &edge_type_permissions = role->GetFineGrainedAccessEdgeTypePermissions(db_name);

  auto all_fine_grained_permissions =
      GetFineGrainedPermissionForPrivilege(label_permissions, {{&label_permissions, "ROLE"}}, "LABEL");
  all_fine_grained_permissions.append_range(
      GetFineGrainedPermissionForPrivilege(edge_type_permissions, {{&edge_type_permissions, "ROLE"}}, "EDGE_TYPE"));
  return ConstructFineGrainedPrivilegesResult(all_fine_grained_permissions);
}

using PropertyMap = std::unordered_map<std::string, memgraph::auth::PropertyPermission>;
using PropertySources = std::vector<std::pair<PropertyMap const *, std::string_view>>;

// Emits one row per resolved level. `merged` decides the effective level; each source that holds an entry for the
// property adds its own level to the description.
void EmitPropertyMap(PropertyMap const &merged, PropertySources const &sources, std::string_view scope, bool is_global,
                     std::vector<std::vector<memgraph::query::TypedValue>> &result) {
  using memgraph::auth::PermissionLevel;
  using PPT = memgraph::auth::PropertyPermissionType;
  auto const level_of = [](memgraph::auth::PropertyPermission const &perm, PPT bit) {
    return memgraph::auth::Resolve(perm.grants, perm.strong_denies, perm.weak_denies, bit);
  };

  struct Group {
    std::string_view effective;
    std::vector<std::string> read;
    std::vector<std::string> write;
  };

  // Keyed by (rank, description) so rows come out as GRANT, then STRONG DENY, then WEAK DENY.
  std::map<std::pair<int, std::string>, Group> groups;
  for (auto const &[prop, perm] : merged) {
    for (auto const bit : {PPT::READ, PPT::WRITE}) {
      auto const level = level_of(perm, bit);
      if (level == PermissionLevel::NEUTRAL) continue;
      auto const weak = (perm.strong_denies & bit) == PPT::NONE;
      auto const effective = level == PermissionLevel::GRANT ? std::string_view{"GRANT"} : DenyEffective(weak);
      auto const rank = Rank(level, weak);

      std::vector<std::string> parts;
      for (auto const &[source, name] : sources) {
        if (!source) continue;
        auto const it = source->find(prop);
        if (it == source->end()) continue;
        auto const source_level = level_of(it->second, bit);
        if (source_level == PermissionLevel::NEUTRAL) continue;
        parts.push_back(fmt::format("{}PROPERTY PERMISSION {} TO {}",
                                    is_global ? "GLOBAL " : "",
                                    DescriptionVerb(source_level, (it->second.strong_denies & bit) == PPT::NONE),
                                    name));
      }
      auto &group = groups[{rank, memgraph::utils::Join(parts, ", ")}];
      group.effective = effective;
      (bit == PPT::READ ? group.read : group.write).push_back(prop);
    }
  }

  auto emit_row = [&](std::string_view type_label,
                      std::vector<std::string> const &props,
                      std::string_view level,
                      std::string const &description) {
    auto privilege = fmt::format("{} {{{}}} ON {}", type_label, memgraph::utils::Join(props, ", "), scope);
    result.push_back({memgraph::query::TypedValue(privilege),
                      memgraph::query::TypedValue(std::string(level)),
                      memgraph::query::TypedValue(description)});
  };

  for (auto &[key, group] : groups) {
    r::sort(group.read);
    r::sort(group.write);
    if (!group.read.empty() && group.read == group.write) {
      emit_row("READ, SET PROPERTY", group.read, group.effective, key.second);
    } else {
      if (!group.read.empty()) emit_row("READ", group.read, group.effective, key.second);
      if (!group.write.empty()) emit_row("SET PROPERTY", group.write, group.effective, key.second);
    }
  }
}

void EmitPropertyPermissions(
    memgraph::auth::PropertyAccessPermissions const &merged,
    std::vector<std::pair<memgraph::auth::PropertyAccessPermissions const *, std::string_view>> const &sources,
    memgraph::auth::PropertyEntityKind kind, std::vector<std::vector<memgraph::query::TypedValue>> &result) {
  auto const is_node = kind == memgraph::auth::PropertyEntityKind::NODE;
  auto const *entity_kind = is_node ? "NODES CONTAINING LABELS" : "EDGES OF TYPE";
  auto const *global_entity_kind = is_node ? "ALL LABELS" : "ALL EDGE_TYPES";

  if (!merged.GetGlobalRules().empty()) {
    PropertySources global_sources;
    for (auto const &[perms, name] : sources) global_sources.emplace_back(&perms->GetGlobalRules(), name);
    EmitPropertyMap(merged.GetGlobalRules(), global_sources, global_entity_kind, true, result);
  }
  for (auto const &rule : merged.GetRules()) {
    PropertySources rule_sources;
    for (auto const &[perms, name] : sources) {
      auto const it = r::find_if(perms->GetRules(), [&](auto const &other) {
        return other.entities == rule.entities && other.matching_mode == rule.matching_mode;
      });
      rule_sources.emplace_back(it == perms->GetRules().end() ? nullptr : &it->properties, name);
    }
    std::vector<std::string> sorted_entities(rule.entities.begin(), rule.entities.end());
    r::sort(sorted_entities);
    auto formatted = sorted_entities | std::views::transform([](auto const &e) { return fmt::format(":{}", e); });
    auto entity_str = memgraph::utils::Join(formatted, ", ");
    if (is_node) {
      entity_str += rule.matching_mode == memgraph::auth::MatchingMode::EXACTLY ? " MATCHING EXACTLY" : " MATCHING ANY";
    }
    EmitPropertyMap(rule.properties, rule_sources, fmt::format("{} {}", entity_kind, entity_str), false, result);
  }
}

std::vector<std::vector<memgraph::query::TypedValue>> ShowRolePropertyPermissions(memgraph::auth::Role const &role) {
  auto const &handler = role.property_access_handler();
  std::vector<std::vector<memgraph::query::TypedValue>> result;
  EmitPropertyPermissions(handler.label_properties(),
                          {{&handler.label_properties(), "ROLE"}},
                          memgraph::auth::PropertyEntityKind::NODE,
                          result);
  EmitPropertyPermissions(handler.edge_type_properties(),
                          {{&handler.edge_type_properties(), "ROLE"}},
                          memgraph::auth::PropertyEntityKind::EDGE,
                          result);
  return result;
}

std::vector<std::vector<memgraph::query::TypedValue>> ShowUserPropertyPermissions(
    memgraph::auth::User const &user, std::optional<std::string_view> db_name) {
  auto const user_labels = user.GetUserPropertyLabelPermissions(db_name);
  auto const role_labels = user.GetRolePropertyLabelPermissions(db_name);
  auto const user_edge_types = user.GetUserPropertyEdgeTypePermissions(db_name);
  auto const role_edge_types = user.GetRolePropertyEdgeTypePermissions(db_name);
  std::vector<std::vector<memgraph::query::TypedValue>> result;
  EmitPropertyPermissions(user.GetPropertyLabelPermissions(db_name),
                          {{&user_labels, "USER"}, {&role_labels, "ROLE"}},
                          memgraph::auth::PropertyEntityKind::NODE,
                          result);
  EmitPropertyPermissions(user.GetPropertyEdgeTypePermissions(db_name),
                          {{&user_edge_types, "USER"}, {&role_edge_types, "ROLE"}},
                          memgraph::auth::PropertyEntityKind::EDGE,
                          result);
  return result;
}

// Converting values from query to user profile framework
memgraph::auth::UserProfiles::Limits name_to_limit(const auto &name) {
  auto it = std::find(memgraph::auth::UserProfiles::kLimits.begin(), memgraph::auth::UserProfiles::kLimits.end(), name);
  if (it == memgraph::auth::UserProfiles::kLimits.end()) {
    throw memgraph::query::QueryRuntimeException(
        "Unknown limit '{}'. Currently implemented limits: {}", name, memgraph::auth::UserProfiles::AllLimits());
  }
  return static_cast<memgraph::auth::UserProfiles::Limits>(
      std::distance(memgraph::auth::UserProfiles::kLimits.begin(), it));
}

void is_limit_supported(memgraph::query::UserProfileQuery::LimitValueResult::Type value_type,
                        memgraph::auth::UserProfiles::Limits limit_type) {
  // Unlimited is always supported
  if (value_type == memgraph::query::UserProfileQuery::LimitValueResult::Type::UNLIMITED) return;
  // Different limits support different values
  switch (limit_type) {
    case memgraph::auth::UserProfiles::Limits::kSessions:
      if (value_type != memgraph::query::UserProfileQuery::LimitValueResult::Type::QUANTITY) {
        throw memgraph::query::QueryRuntimeException("Limit 'sessions' only supports integer values.");
      }
      break;
    case memgraph::auth::UserProfiles::Limits::kTransactionsMemory:
      if (value_type != memgraph::query::UserProfileQuery::LimitValueResult::Type::MEMORY_LIMIT) {
        throw memgraph::query::QueryRuntimeException(
            "Limit 'sessions' only supports memory limit values. Example: 100MB");
      }
      break;
  }
}

auto convert_limit_value(const memgraph::auth::UserProfiles::Profile &profile) {
  memgraph::query::UserProfileQuery::limits_t query_profile;
  for (const auto &[limit_type, limit_value] : profile.limits) {
    memgraph::query::UserProfileQuery::LimitValueResult limit_value_result;
    if (std::holds_alternative<memgraph::auth::UserProfiles::unlimitted_t>(limit_value)) {
      limit_value_result.type = memgraph::query::UserProfileQuery::LimitValueResult::Type::UNLIMITED;
    } else if (limit_type == memgraph::auth::UserProfiles::Limits::kSessions) {
      limit_value_result.type = memgraph::query::UserProfileQuery::LimitValueResult::Type::QUANTITY;
      limit_value_result.quantity.value = std::get<uint64_t>(limit_value);
    } else if (limit_type == memgraph::auth::UserProfiles::Limits::kTransactionsMemory) {
      limit_value_result.type = memgraph::query::UserProfileQuery::LimitValueResult::Type::MEMORY_LIMIT;
      if (std::get<uint64_t>(limit_value) >= 1024UL * 1024UL) {  // Convert to MB
        limit_value_result.mem_limit.value = std::get<uint64_t>(limit_value) / 1024 / 1024;
        limit_value_result.mem_limit.scale = 1024UL * 1024UL;
      } else {  // Convert to KB
        limit_value_result.mem_limit.value = std::get<uint64_t>(limit_value) / 1024;
        limit_value_result.mem_limit.scale = 1024;
      }
    }
    query_profile.emplace_back(memgraph::auth::UserProfiles::kLimits[static_cast<int>(limit_type)], limit_value_result);
  }
  return query_profile;
}
#endif

// Hashes without any auth lock; a hashing error is rethrown by Take() only where the hash is used.
class DeferredPasswordHash {
 public:
  explicit DeferredPasswordHash(const std::optional<std::string> &password) {
    try {
      hash_ = memgraph::auth::Auth::ComputePasswordHash(password);
    } catch (...) {
      error_ = std::current_exception();
    }
  }

  std::optional<memgraph::auth::HashedPassword> Take() {
    if (error_) std::rethrow_exception(error_);
    return std::move(hash_);
  }

 private:
  std::optional<memgraph::auth::HashedPassword> hash_;
  std::exception_ptr error_;
};
}  // namespace

namespace memgraph::glue {

AuthQueryHandler::AuthQueryHandler(memgraph::auth::SynchedAuth *auth) : layer_(*auth) {}

bool AuthQueryHandler::CommitTransaction(memgraph::auth::AuthTransaction &tx,
                                         memgraph::system::Transaction *system_tx) {
  try {
    return layer_.Commit(tx, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

query::CreateUserResult AuthQueryHandler::CreateUser(const std::string &username,
                                                     const std::optional<std::string> &password,
                                                     memgraph::auth::AuthTransaction *auth_tx,
                                                     system::Transaction *system_tx) {
  try {
    DeferredPasswordHash pending{password};

    auto locked_auth = Lock(auth_tx);
    const auto first_user = !locked_auth->HasUsers();
    locked_auth->ValidateName(username);
    if (locked_auth->GetUser(username)) return {.created = false, .first_user = false};
    locked_auth->ValidatePassword(password);

    auto new_user = locked_auth->AddUserWithHash(username, pending.Take(), system_tx);
    if (first_user && new_user) {
#ifdef MG_ENTERPRISE
      bool const builtin_roles_created = locked_auth->CreateBuiltinRoles(system_tx);
      locked_auth->InitialiseFirstUser(*new_user, system_tx);
      return {
          .created = new_user.has_value(), .first_user = first_user, .builtin_roles_created = builtin_roles_created};
#else
      locked_auth->InitialiseFirstUser(*new_user, system_tx);
#endif
    }
    return {.created = new_user.has_value(), .first_user = first_user};
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

bool AuthQueryHandler::DropUser(const std::string &username, memgraph::auth::AuthTransaction *auth_tx,
                                system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) return false;
    const auto res = locked_auth->RemoveUser(username, system_tx);
    return res;
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::SetPassword(const std::string &username, const std::optional<std::string> &password,
                                   memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  try {
    DeferredPasswordHash pending{password};
    auto locked_auth = Lock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) {
      throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", username);
    }
    locked_auth->ValidatePassword(password);
    user->SetPasswordHash(pending.Take());
    locked_auth->SaveUser(*user, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::ChangePassword(const std::string &username, const std::optional<std::string> &oldPassword,
                                      const std::optional<std::string> &newPassword,
                                      memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  try {
    // bcrypt runs without the auth lock; if the stored hash changed meanwhile, the old password is re-verified under
    // the lock.
    std::optional<auth::User> user_snap;
    {
      auto r = ReadLock(auth_tx);
      user_snap = r->GetUser(username);
      if (!user_snap) {
        throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", username);
      }
    }
    if (!user_snap->CheckPasswordExplicit(*oldPassword)) {
      throw memgraph::query::QueryRuntimeException("Old password is not correct.");
    }
    DeferredPasswordHash pending{newPassword};
    auto locked_auth = Lock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) {
      throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", username);
    }
    if (user->password_hash() != user_snap->password_hash()) {
      // Rare: hash upgraded concurrently (e.g. legacy→salted); re-verify before rejecting.
      if (!user->CheckPasswordExplicit(*oldPassword)) {
        throw memgraph::query::QueryRuntimeException("Old password is not correct.");
      }
    }
    locked_auth->ValidatePassword(newPassword);
    user->SetPasswordHash(pending.Take());
    locked_auth->SaveUser(*user, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

bool AuthQueryHandler::CreateRole(const std::string &rolename, memgraph::auth::AuthTransaction *auth_tx,
                                  system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    return locked_auth->AddRole(rolename, system_tx).has_value();
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

#ifdef MG_ENTERPRISE
void AuthQueryHandler::GrantDatabase(const std::string &db_name, const std::string &user_or_role,
                                     auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx,
                                     system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    const auto res = locked_auth->GrantDatabase(db_name, user_or_role, type, system_tx);
    switch (res) {
      using enum auth::Auth::Result;
      case SUCCESS:
        return;
      case NO_USER_ROLE:
        throw query::QueryRuntimeException("No user nor role '{}' found.", user_or_role);
    }
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::DenyDatabase(const std::string &db_name, const std::string &user_or_role,
                                    auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx,
                                    system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    const auto res = locked_auth->DenyDatabase(db_name, user_or_role, type, system_tx);
    switch (res) {
      using enum auth::Auth::Result;
      case SUCCESS:
        return;
      case NO_USER_ROLE:
        throw query::QueryRuntimeException("No user nor role '{}' found.", user_or_role);
    }
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::RevokeDatabase(const std::string &db_name, const std::string &user_or_role,
                                      auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx,
                                      system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    const auto res = locked_auth->RevokeDatabase(db_name, user_or_role, type, system_tx);
    switch (res) {
      using enum auth::Auth::Result;
      case SUCCESS:
        return;
      case NO_USER_ROLE:
        throw query::QueryRuntimeException("No user nor role '{}' found.", user_or_role);
    }
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

std::vector<std::vector<memgraph::query::TypedValue>> AuthQueryHandler::GetDatabasePrivileges(
    const std::string &user, const std::vector<std::string> &roles, auth::UserOrRoleType type,
    memgraph::auth::AuthTransaction *auth_tx) {
  try {
    auto locked_auth = ReadLock(auth_tx);
    auto local_user = (type != auth::UserOrRoleType::ROLE) ? locked_auth->GetUser(user) : std::nullopt;
    auto has_role = [&](const std::vector<std::string> &role_names) {
      return r::any_of(role_names, [&](const auto &role_name) { return locked_auth->GetRole(role_name).has_value(); });
    };

    if (type == auth::UserOrRoleType::UNSPECIFIED && local_user && has_role(roles)) {
      throw memgraph::query::QueryRuntimeException("Ambiguous: '{}' is both a user and a role. Specify USER or ROLE.",
                                                   user);
    }

    if (local_user) {
      return ShowDatabasePrivileges(local_user);
    }

    // User doesn't exist, check if any of the roles exist (this can happen when auth module is used).
    std::optional<memgraph::auth::Roles> roles_obj;
    if (type != auth::UserOrRoleType::USER) {
      for (const auto &role : roles) {
        if (auto role_obj = locked_auth->GetRole(role)) {
          if (!roles_obj) roles_obj.emplace();
          roles_obj->AddRole(*role_obj);
        }
      }
    }
    if (roles_obj) {
      return ShowDatabasePrivileges(roles_obj);
    }

    if (type == auth::UserOrRoleType::USER) {
      throw memgraph::query::QueryRuntimeException("Missing user '{}'.", user);
    }
    if (type == auth::UserOrRoleType::ROLE) {
      throw memgraph::query::QueryRuntimeException("Missing one of roles: {}.",
                                                   memgraph::utils::JoinVector(roles, ", "));
    }

    throw memgraph::query::QueryRuntimeException(
        "Missing user '{}' or one of role: {}.", user, memgraph::utils::JoinVector(roles, ", "));
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::SetMainDatabase(std::string_view db_name, const std::string &user_or_role,
                                       auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx,
                                       system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    const auto res = locked_auth->SetMainDatabase(db_name, user_or_role, type, system_tx);
    switch (res) {
      using enum auth::Auth::Result;
      case SUCCESS:
        return;
      case NO_USER_ROLE:
        throw query::QueryRuntimeException("No user nor role '{}' found.", user_or_role);
    }
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::DeleteDatabase(std::string_view db_name, system::Transaction *system_tx) {
  try {
    layer_.Lock()->DeleteDatabase(std::string(db_name), system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

std::optional<std::string> AuthQueryHandler::GetMainDatabase(const std::string &user_or_role, auth::UserOrRoleType type,
                                                             memgraph::auth::AuthTransaction *auth_tx) {
  try {
    auto locked_auth = ReadLock(auth_tx);
    auto user = (type != auth::UserOrRoleType::ROLE) ? locked_auth->GetUser(user_or_role) : std::nullopt;
    auto role = (type != auth::UserOrRoleType::USER) ? locked_auth->GetRole(user_or_role) : std::nullopt;

    if (type == auth::UserOrRoleType::UNSPECIFIED && user && role) {
      throw memgraph::query::QueryRuntimeException("Ambiguous: '{}' is both a user and a role. Specify USER or ROLE.",
                                                   user_or_role);
    }

    if (user) {
      try {
        return user->GetMain();
      } catch (const memgraph::auth::AuthException &) {
        return std::nullopt;  // User has no main database set
      }
    }

    if (role) {
      try {
        return role->GetMain();
      } catch (const memgraph::auth::AuthException &) {
        return std::nullopt;  // Role has no main database set
      }
    }

    return std::nullopt;  // User/role doesn't exist
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}
#endif

bool AuthQueryHandler::DropRole(const std::string &rolename, memgraph::auth::AuthTransaction *auth_tx,
                                system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    auto role = locked_auth->GetRole(rolename);

    if (!role) {
      return false;
    };

    return locked_auth->RemoveRole(rolename, false, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

bool AuthQueryHandler::HasRole(const std::string &rolename, memgraph::auth::AuthTransaction *auth_tx) {
  try {
    auto locked_auth = ReadLock(auth_tx);
    return locked_auth->GetRole(rolename).has_value();
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

std::vector<memgraph::query::TypedValue> AuthQueryHandler::GetUsernames(memgraph::auth::AuthTransaction *auth_tx) {
  try {
    auto locked_auth = ReadLock(auth_tx);
    std::vector<memgraph::query::TypedValue> usernames;
    const auto &users = locked_auth->AllUsernames();
    usernames.reserve(users.size());
    for (const auto &user : users) {
      usernames.emplace_back(user);
    }
    return usernames;
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

std::vector<query::RolenameResult> AuthQueryHandler::GetRolenames(memgraph::auth::AuthTransaction *auth_tx) {
  try {
    auto locked_auth = ReadLock(auth_tx);
    std::vector<query::RolenameResult> rolenames;
    const auto &roles = locked_auth->AllRoles();
    rolenames.reserve(roles.size());
    for (const auto &role : roles) {
      rolenames.emplace_back(role.rolename(), role.IsBuiltIn());
    }
    return rolenames;
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

std::vector<query::RolenameResult> AuthQueryHandler::GetRolenamesForUser(
    const std::string &username, [[maybe_unused]] std::optional<std::string> db_name,
    memgraph::auth::AuthTransaction *auth_tx) {
  try {
    auto locked_auth = ReadLock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) {
      throw query::QueryRuntimeException("User '{}' doesn't exist.", username);
    }

    std::vector<query::RolenameResult> rolenames;
    auto roles = user->roles().GetRoles();
#ifdef MG_ENTERPRISE
    if (db_name) {
      roles = user->GetMultiTenantRoles(db_name.value());
    }
#endif
    if (!roles.empty()) {
      rolenames.reserve(roles.size());
      for (const auto &role : roles) {
        rolenames.emplace_back(role.rolename(), role.IsBuiltIn());
      }
    }
    return rolenames;
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

std::vector<memgraph::query::TypedValue> AuthQueryHandler::GetUsernamesForRole(
    const std::string &rolename, memgraph::auth::AuthTransaction *auth_tx) {
  try {
    auto locked_auth = ReadLock(auth_tx);
    auto role = locked_auth->GetRole(rolename);
    if (!role) {
      throw memgraph::query::QueryRuntimeException("Role '{}' doesn't exist.", rolename);
    }
    std::vector<memgraph::query::TypedValue> usernames;
    const auto &users = locked_auth->AllUsersForRole(rolename);
    usernames.reserve(users.size());
    for (const auto &user : users) {
      usernames.emplace_back(user.username());
    }
    return usernames;
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::SetRoles(const std::string &username, const std::vector<std::string> &roles,
                                [[maybe_unused]] const std::unordered_set<std::string> &role_databases,
                                memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) {
      throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", username);
    }

#ifdef MG_ENTERPRISE
    // Multi-tenant support
    if (!role_databases.empty()) {
      for (const auto &db_name : role_databases) {
        user->ClearMultiTenantRoles(db_name);
        for (const auto &role : roles) {
          auto role_obj = locked_auth->GetRole(role);
          if (!role_obj) {
            throw memgraph::query::QueryRuntimeException("Role '{}' doesn't exist.", role);
          }
          user->AddMultiTenantRole(*role_obj, db_name);
        }
      }
      locked_auth->SaveUser(*user, system_tx);
      return;
    }
#endif

    // Clear existing roles first
    user->ClearAllRoles();

    // Add each role
    for (const auto &rolename : roles) {
      auto role = locked_auth->GetRole(rolename);
      if (!role) {
        throw memgraph::query::QueryRuntimeException("Role '{}' doesn't exist.", rolename);
      }
      user->AddRole(*role);
    }

    locked_auth->SaveUser(*user, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::ClearRoles(const std::string &username, const std::unordered_set<std::string> &role_databases,
                                  memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) {
      throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", username);
    }

#ifdef MG_ENTERPRISE
    if (!role_databases.empty()) {
      for (const auto &db_name : role_databases) {
        user->ClearMultiTenantRoles(db_name);
      }
      locked_auth->SaveUser(*user, system_tx);
      return;
    }
#endif

    user->ClearAllRoles();
    locked_auth->SaveUser(*user, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::AddRoles(const std::string &username, const std::vector<std::string> &roles,
                                [[maybe_unused]] const std::unordered_set<std::string> &role_databases,
                                memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) {
      throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", username);
    }

#ifdef MG_ENTERPRISE
    if (!role_databases.empty()) {
      for (const auto &db_name : role_databases) {
        for (const auto &rolename : roles) {
          auto role = locked_auth->GetRole(rolename);
          if (!role) {
            throw memgraph::query::QueryRuntimeException("Role '{}' doesn't exist.", rolename);
          }
          user->AddMultiTenantRole(*role, db_name);
        }
      }
      locked_auth->SaveUser(*user, system_tx);
      return;
    }
#endif

    for (const auto &rolename : roles) {
      auto role = locked_auth->GetRole(rolename);
      if (!role) {
        throw memgraph::query::QueryRuntimeException("Role '{}' doesn't exist.", rolename);
      }
      user->AddRole(*role);
    }
    locked_auth->SaveUser(*user, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::RevokeRoles(const std::string &username, const std::vector<std::string> &roles,
                                   [[maybe_unused]] const std::unordered_set<std::string> &role_databases,
                                   memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) {
      throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", username);
    }

#ifdef MG_ENTERPRISE
    if (!role_databases.empty()) {
      for (const auto &db_name : role_databases) {
        for (const auto &rolename : roles) {
          user->RemoveMultiTenantRole(rolename, db_name);
        }
      }
      locked_auth->SaveUser(*user, system_tx);
      return;
    }
#endif

    for (const auto &rolename : roles) {
      user->RemoveRole(rolename);
    }
    locked_auth->SaveUser(*user, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::RemoveRole(const std::string &username, const std::string &rolename,
                                  memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);
    auto user = locked_auth->GetUser(username);
    if (!user) {
      throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", username);
    }

    // Check if user has this role
    bool has_role = false;
    for (const auto &role : user->roles()) {
      if (role.rolename() == rolename) {
        has_role = true;
        break;
      }
    }

    if (!has_role) {
      throw memgraph::query::QueryRuntimeException("User '{}' is not a member of role '{}'.", username, rolename);
    }

    user->RemoveRole(rolename);
    locked_auth->SaveUser(*user, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

std::vector<std::vector<memgraph::query::TypedValue>> AuthQueryHandler::GetPrivileges(
    const std::string &user_or_role, std::optional<std::string> db_name, auth::UserOrRoleType type,
    memgraph::auth::AuthTransaction *auth_tx) {
  try {
    auto locked_auth = ReadLock(auth_tx);
    auto user = (type != auth::UserOrRoleType::ROLE) ? locked_auth->GetUser(user_or_role) : std::nullopt;
    auto role = (type != auth::UserOrRoleType::USER) ? locked_auth->GetRole(user_or_role) : std::nullopt;
    if (user && role)
      throw memgraph::query::QueryRuntimeException("Ambiguous: '{}' is both a user and a role. Specify USER or ROLE.",
                                                   user_or_role);
    std::vector<std::vector<memgraph::query::TypedValue>> grants;
#ifdef MG_ENTERPRISE
    std::vector<std::vector<memgraph::query::TypedValue>> fine_grained_grants;
#endif
    if (user) {
      grants = ShowUserPrivileges(user, db_name);
#ifdef MG_ENTERPRISE
      if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
        fine_grained_grants = ShowFineGrainedUserPrivileges(user, db_name);
        fine_grained_grants.append_range(ShowUserPropertyPermissions(*user, db_name));
      }
#endif
    } else if (role) {
      grants = ShowRolePrivileges(role, db_name);
#ifdef MG_ENTERPRISE
      if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
        fine_grained_grants = ShowFineGrainedRolePrivileges(role, db_name);
        fine_grained_grants.append_range(ShowRolePropertyPermissions(*role));
      }
#endif
    } else {
      throw memgraph::query::QueryRuntimeException("User or role '{}' doesn't exist.", user_or_role);
    }

#ifdef MG_ENTERPRISE
    if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
      grants.insert(grants.end(), fine_grained_grants.begin(), fine_grained_grants.end());
    }
#endif
    return grants;
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::GrantPrivilege(
    const std::string &user_or_role, const std::vector<memgraph::query::AuthQuery::Privilege> &privileges
#ifdef MG_ENTERPRISE
    ,
    const std::vector<std::unordered_map<memgraph::query::AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
        &label_privileges,
    const std::vector<memgraph::query::AuthQuery::LabelMatchingMode> &label_matching_modes,
    const std::vector<std::unordered_map<memgraph::query::AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
        &edge_type_privileges
#endif
    ,
    auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  EditPermissions(
      user_or_role,
      privileges,
#ifdef MG_ENTERPRISE
      label_privileges,
      label_matching_modes,
      edge_type_privileges,
#endif
      [](auto &permissions, const auto &permission) {
        // TODO (mferencevic): should we first check that the
        // privilege is granted/denied/revoked before
        // unconditionally granting/denying/revoking it?
        permissions.Grant(permission);
      }
#ifdef MG_ENTERPRISE
      ,
      [](auto &fine_grained_permissions,
         auto const &privilege_collection,
         auto const &matching_mode,
         FineGrainedPermissionType perm_type) {
        for (const auto &[privilege, entities] : privilege_collection) {
          auto const &permission = memgraph::glue::FineGrainedPrivilegeToFineGrainedPermission(privilege, perm_type);

          if (entities.size() == 1 && entities[0] == "*") {
            fine_grained_permissions.GrantGlobal(permission);
          } else {
            std::unordered_set<std::string> const entity_set(entities.begin(), entities.end());
            auto mode = (matching_mode == memgraph::query::AuthQuery::LabelMatchingMode::EXACTLY)
                            ? memgraph::auth::MatchingMode::EXACTLY
                            : memgraph::auth::MatchingMode::ANY;
            fine_grained_permissions.Grant(entity_set, permission, mode);
          }
        }
      }
#endif
      ,
      type,
      auth_tx,
      system_tx);
}  // namespace memgraph::glue

void AuthQueryHandler::DenyPrivilege(
    const std::string &user_or_role, const std::vector<memgraph::query::AuthQuery::Privilege> &privileges
#ifdef MG_ENTERPRISE
    ,
    const std::vector<std::unordered_map<memgraph::query::AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
        &label_privileges,
    const std::vector<memgraph::query::AuthQuery::LabelMatchingMode> &label_matching_modes,
    const std::vector<std::unordered_map<memgraph::query::AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
        &edge_type_privileges
#endif
    ,
    auth::DenyStrength strength, auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx,
    system::Transaction *system_tx) {
  EditPermissions(
      user_or_role,
      privileges,
#ifdef MG_ENTERPRISE
      label_privileges,
      label_matching_modes,
      edge_type_privileges,
#endif
      [strength](auto &permissions, const auto &permission) {
        // TODO (mferencevic): should we first check that the
        // privilege is granted/denied/revoked before
        // unconditionally granting/denying/revoking it?
        permissions.Deny(permission, strength);
      }
#ifdef MG_ENTERPRISE
      ,
      [strength](auto &fine_grained_permissions,
                 auto const &privilege_collection,
                 auto const &matching_mode,
                 FineGrainedPermissionType perm_type) {
        for (const auto &[privilege, entities] : privilege_collection) {
          auto const &permission = memgraph::glue::FineGrainedPrivilegeToFineGrainedPermission(privilege, perm_type);

          if (entities.size() == 1 && entities[0] == "*") {
            fine_grained_permissions.DenyGlobal(permission, strength);
          } else {
            std::unordered_set<std::string> const entity_set(entities.begin(), entities.end());
            auto mode = (matching_mode == memgraph::query::AuthQuery::LabelMatchingMode::EXACTLY)
                            ? memgraph::auth::MatchingMode::EXACTLY
                            : memgraph::auth::MatchingMode::ANY;
            fine_grained_permissions.Deny(entity_set, permission, mode, strength);
          }
        }
      }
#endif
      ,
      type,
      auth_tx,
      system_tx);
}

void AuthQueryHandler::RevokePrivilege(
    const std::string &user_or_role, const std::vector<memgraph::query::AuthQuery::Privilege> &privileges
#ifdef MG_ENTERPRISE
    ,
    const std::vector<std::unordered_map<memgraph::query::AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
        &label_privileges,
    const std::vector<memgraph::query::AuthQuery::LabelMatchingMode> &label_matching_modes,
    const std::vector<std::unordered_map<memgraph::query::AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
        &edge_type_privileges
#endif
    ,
    auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  EditPermissions(
      user_or_role,
      privileges,
#ifdef MG_ENTERPRISE
      label_privileges,
      label_matching_modes,
      edge_type_privileges,
#endif
      [](auto &permissions, const auto &permission) {
        // TODO (mferencevic): should we first check that the
        // privilege is granted/denied/revoked before
        // unconditionally granting/denying/revoking it?
        permissions.Revoke(permission);
      }
#ifdef MG_ENTERPRISE
      ,
      [](auto &fine_grained_permissions,
         auto const &privilege_collection,
         auto const &matching_mode,
         FineGrainedPermissionType perm_type) {
        for (const auto &[privilege, entities] : privilege_collection) {
          auto const &permission = memgraph::glue::FineGrainedPrivilegeToFineGrainedPermission(privilege, perm_type);

          if (entities.size() == 1 && entities[0] == "*") {
            fine_grained_permissions.RevokeAll(permission);
          } else {
            std::unordered_set<std::string> const entity_set(entities.cbegin(), entities.cend());
            auto mode = (matching_mode == memgraph::query::AuthQuery::LabelMatchingMode::EXACTLY)
                            ? memgraph::auth::MatchingMode::EXACTLY
                            : memgraph::auth::MatchingMode::ANY;
            fine_grained_permissions.Revoke(entity_set, permission, mode);
          }
        }
      }
#endif
      ,
      type,
      auth_tx,
      system_tx);
}  // namespace memgraph::glue

template <class TEditPermissionsFun
#ifdef MG_ENTERPRISE
          ,
          class TEditFineGrainedPermissionsFun
#endif
          >
void AuthQueryHandler::EditPermissions(
    const std::string &user_or_role, const std::vector<memgraph::query::AuthQuery::Privilege> &privileges
#ifdef MG_ENTERPRISE
    ,
    const std::vector<std::unordered_map<memgraph::query::AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
        &label_privileges,
    const std::vector<memgraph::query::AuthQuery::LabelMatchingMode> &label_matching_modes,
    const std::vector<std::unordered_map<memgraph::query::AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
        &edge_type_privileges
#endif
    ,
    const TEditPermissionsFun &edit_permissions_fun
#ifdef MG_ENTERPRISE
    ,
    const TEditFineGrainedPermissionsFun &edit_fine_grained_permissions_fun
#endif
    ,
    auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx, system::Transaction *system_tx) {
  try {
    std::vector<memgraph::auth::Permission> permissions;
    permissions.reserve(privileges.size());
    for (const auto &privilege : privileges) {
      if (privilege == memgraph::query::AuthQuery::Privilege::COORDINATOR_READ ||
          privilege == memgraph::query::AuthQuery::Privilege::COORDINATOR_WRITE) {
        throw memgraph::query::QueryRuntimeException(
            "COORDINATOR_READ and COORDINATOR_WRITE are coordinator-only privileges and cannot be granted, denied, or "
            "revoked on a data instance.");
      }
      permissions.push_back(memgraph::glue::PrivilegeToPermission(privilege));
    }
    auto locked_auth = Lock(auth_tx);

    auto user = (type != auth::UserOrRoleType::ROLE) ? locked_auth->GetUser(user_or_role) : std::nullopt;
    auto role = (type != auth::UserOrRoleType::USER) ? locked_auth->GetRole(user_or_role) : std::nullopt;
    if (user && role)
      throw memgraph::query::QueryRuntimeException("Ambiguous: '{}' is both a user and a role. Specify USER or ROLE.",
                                                   user_or_role);

    if (user) {
      for (const auto &permission : permissions) {
        edit_permissions_fun(user->permissions(), permission);
      }
#ifdef MG_ENTERPRISE
      if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
        DMG_ASSERT(label_privileges.size() == label_matching_modes.size(),
                   "AuthQuery invariant: label_privileges and label_matching_modes have equal size");
        for (auto const &[label_privilege_collection, matching_mode] :
             std::views::zip(label_privileges, label_matching_modes)) {
          edit_fine_grained_permissions_fun(user->fine_grained_access_handler().label_permissions(),
                                            label_privilege_collection,
                                            matching_mode,
                                            FineGrainedPermissionType::LABEL);
        }
        for (const auto &edge_type_privilege_collection : edge_type_privileges) {
          // Edge types rules always use ANY mode as edges have only one type
          edit_fine_grained_permissions_fun(user->fine_grained_access_handler().edge_type_permissions(),
                                            edge_type_privilege_collection,
                                            memgraph::query::AuthQuery::LabelMatchingMode::ANY,
                                            FineGrainedPermissionType::EDGE_TYPE);
        }
      }
#endif
      locked_auth->SaveUser(*user, system_tx);
    } else if (role) {
      role->SetBuiltIn(false);
      for (const auto &permission : permissions) {
        edit_permissions_fun(role->permissions(), permission);
      }
#ifdef MG_ENTERPRISE
      if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
        DMG_ASSERT(label_privileges.size() == label_matching_modes.size(),
                   "AuthQuery invariant: label_privileges and label_matching_modes have equal size");
        for (auto const &[label_privilege, matching_mode] : std::views::zip(label_privileges, label_matching_modes)) {
          edit_fine_grained_permissions_fun(role->fine_grained_access_handler().label_permissions(),
                                            label_privilege,
                                            matching_mode,
                                            FineGrainedPermissionType::LABEL);
        }
        for (const auto &edge_type_privilege : edge_type_privileges) {
          // Edge types rules always use ANY mode as edges have only one type
          edit_fine_grained_permissions_fun(role->fine_grained_access_handler().edge_type_permissions(),
                                            edge_type_privilege,
                                            memgraph::query::AuthQuery::LabelMatchingMode::ANY,
                                            FineGrainedPermissionType::EDGE_TYPE);
        }
      }
#endif
      locked_auth->SaveRole(*role, system_tx);
    } else {
      throw memgraph::query::QueryRuntimeException("User or role '{}' doesn't exist.", user_or_role);
    }
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

#ifdef MG_ENTERPRISE
void AuthQueryHandler::GrantImpersonateUser(const std::string &user_or_role, const std::vector<std::string> &targets,
                                            auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx,
                                            system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);

    const bool all = targets.size() == 1 && targets[0] == "*";
    std::vector<auth::User> target_users;  // TODO User or UserId?
    if (!all) {
      for (const auto &target : targets) {
        auto user = locked_auth->GetUser(target);
        if (!user) {
          throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", target);
        }
        target_users.emplace_back(std::move(*user));
      }
    }

    auto user = (type != auth::UserOrRoleType::ROLE) ? locked_auth->GetUser(user_or_role) : std::nullopt;
    auto role = (type != auth::UserOrRoleType::USER) ? locked_auth->GetRole(user_or_role) : std::nullopt;
    if (user && role)
      throw memgraph::query::QueryRuntimeException("Ambiguous: '{}' is both a user and a role. Specify USER or ROLE.",
                                                   user_or_role);

    if (user) {
      user->permissions().Grant(auth::Permission::IMPERSONATE_USER);
      if (all) {
        user->GrantUserImp();
      } else {
        user->GrantUserImp(target_users);
      }
      locked_auth->SaveUser(*user, system_tx);
    } else if (role) {
      role->permissions().Grant(auth::Permission::IMPERSONATE_USER);
      if (all) {
        role->GrantUserImp();
      } else {
        role->GrantUserImp(target_users);
      }
      locked_auth->SaveRole(*role, system_tx);
    } else {
      throw memgraph::query::QueryRuntimeException("User or role '{}' doesn't exist.", user_or_role);
    }
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::DenyImpersonateUser(const std::string &user_or_role, const std::vector<std::string> &targets,
                                           auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx,
                                           system::Transaction *system_tx) {
  try {
    auto locked_auth = Lock(auth_tx);

    const bool all = targets.size() == 1 && targets[0] == "*";
    if (all) {
      throw memgraph::query::QueryRuntimeException(
          "Cannot deny all users. Instead try to revoke the IMPERSONATE_USER privilege.");
    }
    std::vector<auth::User> target_users;  // TODO User or UserId?
    for (const auto &target : targets) {
      auto user = locked_auth->GetUser(target);
      if (!user) {
        throw memgraph::query::QueryRuntimeException("User '{}' doesn't exist.", target);
      }
      target_users.emplace_back(std::move(*user));
    }

    auto user = (type != auth::UserOrRoleType::ROLE) ? locked_auth->GetUser(user_or_role) : std::nullopt;
    auto role = (type != auth::UserOrRoleType::USER) ? locked_auth->GetRole(user_or_role) : std::nullopt;
    if (user && role)
      throw memgraph::query::QueryRuntimeException("Ambiguous: '{}' is both a user and a role. Specify USER or ROLE.",
                                                   user_or_role);

    if (user) {
      user->DenyUserImp(target_users);
      locked_auth->SaveUser(*user, system_tx);
    } else if (role) {
      role->DenyUserImp(target_users);
      locked_auth->SaveRole(*role, system_tx);
    } else {
      throw memgraph::query::QueryRuntimeException("User or role '{}' doesn't exist.", user_or_role);
    }
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

namespace {
auto &SelectPropertyPermissions(auth::PropertyAccessHandler &handler, auth::PropertyEntityKind entity_kind) {
  return entity_kind == auth::PropertyEntityKind::NODE ? handler.label_properties() : handler.edge_type_properties();
}
}  // namespace

template <typename EditFn>
void AuthQueryHandler::EditPropertyPermission(const std::string &user_or_role,
                                              const std::vector<std::string> &properties,
                                              const std::vector<std::string> &entity_names,
                                              auth::PropertyEntityKind entity_kind, auth::MatchingMode matching_mode,
                                              auth::UserOrRoleType type, memgraph::auth::AuthTransaction *auth_tx,
                                              system::Transaction *system_tx, EditFn const &edit_fn) {
  try {
    auto locked_auth = Lock(auth_tx);

    auto user = (type != auth::UserOrRoleType::ROLE) ? locked_auth->GetUser(user_or_role) : std::nullopt;
    auto role = (type != auth::UserOrRoleType::USER) ? locked_auth->GetRole(user_or_role) : std::nullopt;
    if (user && role)
      throw query::QueryRuntimeException("Ambiguous: '{}' is both a user and a role. Specify USER or ROLE.",
                                         user_or_role);

    if (user) {
      auto &perms = SelectPropertyPermissions(user->property_access_handler(), entity_kind);
      for (auto const &prop : properties) {
        edit_fn(perms, entity_names, matching_mode, prop);
      }
      locked_auth->SaveUser(*user, system_tx);
    } else if (role) {
      auto &perms = SelectPropertyPermissions(role->property_access_handler(), entity_kind);
      for (auto const &prop : properties) {
        edit_fn(perms, entity_names, matching_mode, prop);
      }
      locked_auth->SaveRole(*role, system_tx);
    } else {
      throw query::QueryRuntimeException("User or role '{}' doesn't exist.", user_or_role);
    }
  } catch (const auth::AuthException &e) {
    throw query::QueryRuntimeException(e.what());
  }
}

namespace {
auto MakePropertyEditFn(auto global_fn, auto per_entity_fn, auth::PropertyPermissionType perm_type, auto... args) {
  return [=](auth::PropertyAccessPermissions &perms, auto const &entities, auto mm, auto const &prop) {
    bool const is_global = entities.size() == 1 && entities[0] == "*";
    if (is_global) {
      (perms.*global_fn)(prop, perm_type, args...);
    } else {
      (perms.*per_entity_fn)({entities.begin(), entities.end()}, prop, perm_type, mm, args...);
    }
  };
}
}  // namespace

void AuthQueryHandler::GrantPropertyPermission(const std::string &user_or_role,
                                               const std::vector<std::string> &properties,
                                               const std::vector<std::string> &entity_names,
                                               auth::PropertyEntityKind entity_kind, auth::MatchingMode matching_mode,
                                               auth::UserOrRoleType type, auth::PropertyPermissionType perm_type,
                                               memgraph::auth::AuthTransaction *auth_tx,
                                               system::Transaction *system_tx) {
  EditPropertyPermission(
      user_or_role,
      properties,
      entity_names,
      entity_kind,
      matching_mode,
      type,
      auth_tx,
      system_tx,
      MakePropertyEditFn(
          &auth::PropertyAccessPermissions::GrantGlobal, &auth::PropertyAccessPermissions::Grant, perm_type));
}

void AuthQueryHandler::DenyPropertyPermission(const std::string &user_or_role,
                                              const std::vector<std::string> &properties,
                                              const std::vector<std::string> &entity_names,
                                              auth::PropertyEntityKind entity_kind, auth::MatchingMode matching_mode,
                                              auth::UserOrRoleType type, auth::PropertyPermissionType perm_type,
                                              auth::DenyStrength strength, memgraph::auth::AuthTransaction *auth_tx,
                                              system::Transaction *system_tx) {
  EditPropertyPermission(
      user_or_role,
      properties,
      entity_names,
      entity_kind,
      matching_mode,
      type,
      auth_tx,
      system_tx,
      MakePropertyEditFn(
          &auth::PropertyAccessPermissions::DenyGlobal, &auth::PropertyAccessPermissions::Deny, perm_type, strength));
}

void AuthQueryHandler::RevokePropertyPermission(const std::string &user_or_role,
                                                const std::vector<std::string> &properties,
                                                const std::vector<std::string> &entity_names,
                                                auth::PropertyEntityKind entity_kind, auth::MatchingMode matching_mode,
                                                auth::UserOrRoleType type, auth::PropertyPermissionType perm_type,
                                                memgraph::auth::AuthTransaction *auth_tx,
                                                system::Transaction *system_tx) {
  EditPropertyPermission(
      user_or_role,
      properties,
      entity_names,
      entity_kind,
      matching_mode,
      type,
      auth_tx,
      system_tx,
      MakePropertyEditFn(
          &auth::PropertyAccessPermissions::RevokeGlobal, &auth::PropertyAccessPermissions::Revoke, perm_type));
}

void AuthQueryHandler::CreateProfile(const std::string &profile_name,
                                     const query::UserProfileQuery::limits_t &defined_limits,
                                     const std::unordered_set<std::string> &usernames, system::Transaction *system_tx) {
  auth::UserProfiles::limits_t limits;
  for (const auto &[limit_name, limit_value] : defined_limits) {
    const auto limit_type = name_to_limit(limit_name);
    is_limit_supported(limit_value.type, limit_type);  // throw on failure
    switch (limit_value.type) {
      case query::UserProfileQuery::LimitValueResult::Type::UNLIMITED:
        limits.emplace(limit_type, auth::UserProfiles::unlimitted_t{});
        break;
      case query::UserProfileQuery::LimitValueResult::Type::MEMORY_LIMIT: {
        limits.emplace(limit_type, limit_value.mem_limit.value * limit_value.mem_limit.scale);
      } break;
      case query::UserProfileQuery::LimitValueResult::Type::QUANTITY: {
        limits.emplace(limit_type, limit_value.quantity.value);
      } break;
    }
  }
  auto locked_auth = layer_.Lock();
  if (!locked_auth->CreateProfile(profile_name, std::move(limits), usernames, system_tx)) {
    throw memgraph::query::QueryRuntimeException("Profile '{}' already exists.", profile_name);
  }
}

void AuthQueryHandler::UpdateProfile(const std::string &profile_name,
                                     const query::UserProfileQuery::limits_t &updated_limits,
                                     system::Transaction *system_tx) {
  auth::UserProfiles::limits_t limits;
  for (const auto &[limit_name, limit_value] : updated_limits) {
    const auto limit_type = name_to_limit(limit_name);
    is_limit_supported(limit_value.type, limit_type);  // throw on failure
    switch (limit_value.type) {
      case query::UserProfileQuery::LimitValueResult::Type::UNLIMITED:
        limits.emplace(limit_type, auth::UserProfiles::unlimitted_t{});
        break;
      case query::UserProfileQuery::LimitValueResult::Type::MEMORY_LIMIT: {
        limits.emplace(limit_type, limit_value.mem_limit.value * limit_value.mem_limit.scale);
      } break;
      case query::UserProfileQuery::LimitValueResult::Type::QUANTITY: {
        limits.emplace(limit_type, limit_value.quantity.value);
      } break;
    }
  }
  auto locked_auth = layer_.Lock();
  const auto &profile = locked_auth->UpdateProfile(profile_name, limits, system_tx);
  if (!profile) {
    throw memgraph::query::QueryRuntimeException("Profile '{}' does not exist.", profile_name);
  }
}

void AuthQueryHandler::DropProfile(const std::string &profile_name, system::Transaction *system_tx) {
  auto locked_auth = layer_.Lock();
  if (locked_auth->DropProfile(profile_name, system_tx) != auth::UserProfiles::DropResult::kDropped) {
    throw memgraph::query::QueryRuntimeException("Profile '{}' does not exist.", profile_name);
  }
}

query::UserProfileQuery::limits_t AuthQueryHandler::GetProfile(std::string_view profile_name) {
  auto locked_auth = layer_.ReadLock();
  auto profile = locked_auth->GetProfile(profile_name);
  if (!profile) {
    throw query::QueryRuntimeException("Profile '{}' does not exist.", profile_name);
  }
  // Fill missing/unlimited limits
  for (size_t e_id = 0; e_id < auth::UserProfiles::kLimits.size(); ++e_id) {
    const auto limit = static_cast<auth::UserProfiles::Limits>(e_id);
    if (!profile->limits.contains(limit)) {
      profile->limits.emplace(limit, auth::UserProfiles::unlimitted_t{});
    }
  }
  return convert_limit_value(*profile);
}

std::vector<std::pair<std::string, query::UserProfileQuery::limits_t>> AuthQueryHandler::AllProfiles() {
  std::vector<std::pair<std::string, query::UserProfileQuery::limits_t>> res;
  auto locked_auth = layer_.ReadLock();
  for (const auto &profile : locked_auth->AllProfiles()) {
    // Fill missing/unlimited limits
    for (size_t e_id = 0; e_id < auth::UserProfiles::kLimits.size(); ++e_id) {
      const auto limit = static_cast<auth::UserProfiles::Limits>(e_id);
      if (!profile.limits.contains(limit)) {
        profile.limits.emplace(limit, auth::UserProfiles::unlimitted_t{});
      }
    }
    auto limits = convert_limit_value(profile);
    res.emplace_back(profile.name, limits);
  }
  return res;
}

void AuthQueryHandler::SetProfile(const std::string &profile_name, const std::string &user_or_role,
                                  system::Transaction *system_tx) {
  try {
    auto locked_auth = layer_.Lock();
    const auto profile = locked_auth->SetProfile(profile_name, user_or_role, system_tx);
    DMG_ASSERT(profile, "Missing profile");
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

void AuthQueryHandler::RevokeProfile(const std::string &user_or_role, system::Transaction *system_tx) {
  try {
    auto locked_auth = layer_.Lock();
    locked_auth->RevokeProfile(user_or_role, system_tx);
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

std::optional<std::string> AuthQueryHandler::GetProfileForUser(const std::string &user_or_role) {
  auto locked_auth = layer_.ReadLock();
  return locked_auth->GetProfileForUsername(user_or_role);
}

std::vector<std::string> AuthQueryHandler::GetUsernamesForProfile(const std::string &profile_name) {
  try {
    auto locked_auth = layer_.ReadLock();
    auto usernames_set = locked_auth->GetUsernamesForProfile(profile_name);
    return {usernames_set.begin(), usernames_set.end()};
  } catch (const memgraph::auth::AuthException &e) {
    throw memgraph::query::QueryRuntimeException(e.what());
  }
}

// Role-based profile management is no longer supported in the new architecture
std::optional<std::string> AuthQueryHandler::GetProfileForRole(const std::string & /*user_or_role*/) {
  throw memgraph::query::QueryRuntimeException("Role-based profile management is no longer supported.");
}

std::vector<std::string> AuthQueryHandler::GetRolenamesForProfile(const std::string & /*profile_name*/) {
  throw memgraph::query::QueryRuntimeException("Role-based profile management is no longer supported.");
}
#endif

}  // namespace memgraph::glue
