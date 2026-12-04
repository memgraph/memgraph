// Copyright 2026 Memgraph Ltd.
//
// Licensed as a Memgraph Enterprise file under the Memgraph Enterprise
// License (the "License"); by using this file, you agree to be bound by the terms of the License, and you may not use
// this file except in compliance with the License. You may obtain a copy of the License at https://memgraph.com/legal.
//
//

#include "auth/models.hpp"

#include <algorithm>
#include <bit>
#include <functional>
#include <iterator>
#include <nlohmann/json.hpp>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "auth/crypto.hpp"
#include "auth/exceptions.hpp"
#include "license/license.hpp"
#include "spdlog/spdlog.h"
#include "utils/logging.hpp"
#include "utils/string.hpp"
#include "utils/uuid.hpp"
#include "utils/variant_helpers.hpp"

namespace memgraph::auth {
namespace {

constexpr auto kVersion = "version";
constexpr auto kRoleName = "rolename";
constexpr auto kBuiltIn = "builtin";
constexpr auto kPermissions = "permissions";
constexpr auto kGrants = "grants";
constexpr auto kDenies = "denies";
constexpr auto kWeakDenies = "weak_denies";
constexpr auto kUsername = "username";
constexpr auto kUUID = "uuid";
constexpr auto kPasswordHash = "password_hash";

constexpr auto kGlobalGrants = "global_grants";
constexpr auto kGlobalDenies = "global_denies";
constexpr auto kGlobalWeakDenies = "global_weak_denies";
constexpr auto kFineGrainedPermissions = "fine_grained_permissions";
constexpr auto kFineGrainedAccessHandler = "fine_grained_access_handler";
constexpr auto kLabelPermissions = "label_permissions";
constexpr auto kEdgeTypePermissions = "edge_type_permissions";
constexpr auto kSymbols = "symbols";
constexpr auto kGranted = "granted";
constexpr auto kDenied = "denied";
constexpr auto kWeakDenied = "weak_denied";
constexpr auto kMatching = "matching";

#ifdef MG_ENTERPRISE
namespace r = std::ranges;

constexpr auto kAllowAll = "allow_all";
constexpr auto kDefault = "default";
constexpr auto kDatabases = "databases";
constexpr auto kUserImp = "user_imp";
constexpr auto kUserImpGranted = "user_imp_granted";
constexpr auto kUserImpDenied = "user_imp_denied";
constexpr auto kUserImpId = "user_imp_id";
constexpr auto kUserImpName = "user_imp_name";
constexpr auto kPropertyAccessPermissions = "property_access_permissions";
constexpr auto kLabelPropertyPermissions = "label_property_permissions";
constexpr auto kEdgeTypePropertyPermissions = "edge_type_property_permissions";
#endif

#ifdef MG_ENTERPRISE
const FineGrainedAccessPermissions empty_permissions{};
#endif

template <typename Mask>
void AddDeny(Mask &strong_denies, Mask &weak_denies, Mask const bits, DenyStrength const strength) {
  auto &added = strength == DenyStrength::WEAK ? weak_denies : strong_denies;
  auto &removed = strength == DenyStrength::WEAK ? strong_denies : weak_denies;
  added = added | bits;
  removed = removed & ~bits;
}

#ifdef MG_ENTERPRISE
// An EXACTLY rule compares sizes, so `Has` needs each symbol once; `glue::FineGrainedAuthChecker` ensures it.
[[maybe_unused]] bool NamesEachOnce(std::span<std::string const> symbols) {
  for (auto it = symbols.begin(); it != symbols.end(); ++it) {
    if (std::ranges::find(std::next(it), symbols.end(), *it) != symbols.end()) return false;
  }
  return true;
}

bool RuleMatches(std::unordered_set<std::string> const &rule_symbols, MatchingMode const matching_mode,
                 std::span<std::string const> symbols) {
  if (matching_mode == MatchingMode::EXACTLY) {
    return rule_symbols.size() == symbols.size() &&
           r::all_of(symbols, [&](auto const &symbol) { return rule_symbols.contains(symbol); });
  }
  return r::any_of(symbols, [&](auto const &symbol) { return rule_symbols.contains(symbol); });
}

// A strong deny wins, then a weak deny unless overridden, then a grant.
template <typename Mask, typename Overridden>
PermissionLevel ResolveWeak(Mask const grants, Mask const strong_denies, Mask const weak_denies, Mask const bits,
                            Overridden const &overridden) {
  if ((strong_denies & bits) != Mask{}) return PermissionLevel::DENY;
  if ((weak_denies & bits) != Mask{} && !overridden()) return PermissionLevel::DENY;
  if ((grants & bits) != Mask{}) return PermissionLevel::GRANT;
  return PermissionLevel::NEUTRAL;
}

// A merged weak deny holds on each symbol it names, unless some source vouches for that symbol: it grants on a rule
// that matches the symbols and names the symbol, and denies on no rule that matches them. `vouched` is a sufficient
// condition precomputed at merge time for a single permission bit; `could_vouch` is a necessary one.
template <typename Source, typename Vouched, typename CouldVouch, typename DeniesNode, typename GrantsSymbol>
bool OverriddenBySources(std::vector<Source> const &sources, std::unordered_set<std::string> const &denied,
                         std::span<std::string const> symbols, Vouched const &vouched, CouldVouch const &could_vouch,
                         DeniesNode const &denies_node, GrantsSymbol const &grants_symbol) {
  auto const is_denied = [&](std::string const &symbol) { return denied.contains(symbol); };
  if (r::none_of(symbols, is_denied) || !r::all_of(symbols | std::views::filter(is_denied), could_vouch)) {
    return false;
  }
  if (r::all_of(symbols | std::views::filter(is_denied), vouched)) return true;
  return r::all_of(symbols | std::views::filter(is_denied), [&](std::string const &symbol) {
    return r::any_of(sources,
                     [&](Source const &source) { return grants_symbol(source, symbol) && !denies_node(source); });
  });
}
#endif

}  // namespace

#ifdef MG_ENTERPRISE
void to_json(nlohmann::json &data, const std::optional<UserImpersonation> &usr_imp) {
  if (usr_imp) {
    data = *usr_imp;
  } else {
    data = nlohmann::json();  // null
  }
}

void from_json(const nlohmann::json &data, std::optional<UserImpersonation> &usr_imp) {
  if (data.is_null()) {
    usr_imp.reset();
  } else {
    usr_imp = std::make_optional<UserImpersonation>(data);
  }
}
#endif

std::string PermissionToString(Permission permission) {
  switch (permission) {
    case Permission::MATCH:
      return "MATCH";
    case Permission::CREATE:
      return "CREATE";
    case Permission::MERGE:
      return "MERGE";
    case Permission::DELETE:
      return "DELETE";
    case Permission::SET:
      return "SET";
    case Permission::REMOVE:
      return "REMOVE";
    case Permission::INDEX:
      return "INDEX";
    case Permission::STATS:
      return "STATS";
    case Permission::CONSTRAINT:
      return "CONSTRAINT";
    case Permission::DUMP:
      return "DUMP";
    case Permission::REPLICATION:
      return "REPLICATION";
    case Permission::DURABILITY:
      return "DURABILITY";
    case Permission::READ_FILE:
      return "READ_FILE";
    case Permission::FREE_MEMORY:
      return "FREE_MEMORY";
    case Permission::TRIGGER:
      return "TRIGGER";
    case Permission::CONFIG:
      return "CONFIG";
    case Permission::AUTH:
      return "AUTH";
    case Permission::STREAM:
      return "STREAM";
    case Permission::MODULE_READ:
      return "MODULE_READ";
    case Permission::MODULE_WRITE:
      return "MODULE_WRITE";
    case Permission::WEBSOCKET:
      return "WEBSOCKET";
    case Permission::TRANSACTION_MANAGEMENT:
      return "TRANSACTION_MANAGEMENT";
    case Permission::STORAGE_MODE:
      return "STORAGE_MODE";
    case Permission::MULTI_DATABASE_EDIT:
      return "MULTI_DATABASE_EDIT";
    case Permission::MULTI_DATABASE_USE:
      return "MULTI_DATABASE_USE";
    case Permission::IMPERSONATE_USER:
      return "IMPERSONATE_USER";
    case Permission::PROFILE_RESTRICTION:
      return "PROFILE_RESTRICTION";
    case Permission::PARALLEL_EXECUTION:
      return "PARALLEL_EXECUTION";
    case Permission::SERVER_SIDE_PARAMETERS:
      return "SERVER_SIDE_PARAMETERS";
    case Permission::SERVER_SIDE_DESCRIPTIONS:
      return "SERVER_SIDE_DESCRIPTIONS";
    case Permission::RELOAD_TLS:
      return "RELOAD_TLS";
    case Permission::COORDINATOR_READ:
      return "COORDINATOR_READ";
    case Permission::COORDINATOR_WRITE:
      return "COORDINATOR_WRITE";
  }
}

std::string PermissionLevelToString(PermissionLevel level) {
  switch (level) {
    case PermissionLevel::GRANT:
      return "GRANT";
    case PermissionLevel::NEUTRAL:
      return "NEUTRAL";
    case PermissionLevel::DENY:
      return "DENY";
  }
}

#ifdef MG_ENTERPRISE
std::string FineGrainedPermissionToString(uint64_t const permission, bool const is_label) {
  std::vector<std::string> permissions;
  if (permission & FineGrainedPermission::CREATE) {
    permissions.emplace_back("CREATE");
  }
  if (permission & FineGrainedPermission::READ) {
    permissions.emplace_back("READ");
  }

  if (is_label && (permission & static_cast<uint64_t>(kVertexLabelUpdatePermissions)) ==
                      static_cast<uint64_t>(kVertexLabelUpdatePermissions)) {
    permissions.emplace_back("UPDATE(SET LABEL, REMOVE LABEL, SET PROPERTY, CREATE EDGE, DELETE EDGE)");
  } else if (!is_label && (permission & FineGrainedPermission::SET_PROPERTY)) {
    permissions.emplace_back("UPDATE(SET PROPERTY)");
  } else {
    if (permission & FineGrainedPermission::SET_LABEL) {
      permissions.emplace_back("SET LABEL");
    }
    if (permission & FineGrainedPermission::REMOVE_LABEL) {
      permissions.emplace_back("REMOVE LABEL");
    }
    if (permission & FineGrainedPermission::SET_PROPERTY) {
      permissions.emplace_back("SET PROPERTY");
    }
    if (permission & FineGrainedPermission::DELETE_EDGE) {
      permissions.emplace_back("DELETE EDGE");
    }
    if (permission & FineGrainedPermission::CREATE_EDGE) {
      permissions.emplace_back("CREATE EDGE");
    }
  }

  if (permission & FineGrainedPermission::DELETE) {
    permissions.emplace_back("DELETE");
  }

  return utils::Join(permissions, ", ");
}

FineGrainedAccessPermissions Merge(FineGrainedAccessPermissions const &first,
                                   FineGrainedAccessPermissions const &second) {
  auto merge_opt = [](std::optional<uint64_t> a, std::optional<uint64_t> b) -> std::optional<uint64_t> {
    if (!a) return b;
    if (!b) return a;
    return *a | *b;
  };

  auto global_grants = merge_opt(first.GetGlobalGrants(), second.GetGlobalGrants());
  auto global_denies = merge_opt(first.GetGlobalStrongDenies(), second.GetGlobalStrongDenies());
  auto global_weak_denies = first.GetGlobalWeakDenies() | second.GetGlobalWeakDenies();

  // Merge rules
  auto merged_rules = first.GetRules();
  for (auto &&rule2 : second.GetRules()) {
    auto it = r::find_if(merged_rules, [&](auto const &rule1) {
      return rule1.symbols == rule2.symbols && rule1.matching_mode == rule2.matching_mode;
    });

    if (it != merged_rules.end()) {
      // Merge grants and denies separately
      it->weak_denies = it->weak_denies | rule2.weak_denies;
      it->grants = it->grants | rule2.grants;
      it->strong_denies = it->strong_denies | rule2.strong_denies;
    } else {
      merged_rules.push_back(rule2);
    }
  }

  FineGrainedAccessPermissions merged(global_grants, global_denies, std::move(merged_rules), global_weak_denies);
  if (r::any_of(merged.rules_, [](auto const &rule) { return rule.weak_denies != FineGrainedPermission::NONE; })) {
    auto const sources_of = [](FineGrainedAccessPermissions const &p) {
      return p.sources_.empty() ? std::vector{p} : p.sources_;
    };
    merged.sources_ = sources_of(first);
    r::copy(sources_of(second), std::back_inserter(merged.sources_));
    for (auto const &rule : merged.rules_) {
      for (auto const &symbol : rule.symbols) merged.rule_grants_[symbol] |= rule.grants;
    }
    // A source denies no node a permission when none of its rules deny it; then every grant it makes on an ANY rule
    // naming a symbol vouches for that symbol.
    for (auto const &source : merged.sources_) {
      auto const denies = r::fold_left(
          source.rules_ | std::views::transform([](auto const &rule) { return rule.strong_denies | rule.weak_denies; }),
          FineGrainedPermission::NONE,
          std::bit_or<>{});
      for (auto const &rule : source.rules_ | std::views::filter([](auto const &rule) {
                                return rule.matching_mode == MatchingMode::ANY;
                              })) {
        for (auto const &symbol : rule.symbols) merged.vouched_[symbol] |= rule.grants & ~denies;
      }
    }
  }
  return merged;
}
#endif

Permissions::Permissions(uint64_t grants, uint64_t strong_denies, uint64_t weak_denies)
    : grants_{grants & ~strong_denies}, strong_denies_{strong_denies}, weak_denies_{weak_denies} {}

PermissionLevel Permissions::Has(Permission permission) const {
  return Resolve(grants_, strong_denies_, weak_denies_, std::to_underlying(permission));
}

void Permissions::Grant(Permission permission) {
  // Remove the possible deny.
  strong_denies_ &= ~std::to_underlying(permission);
  weak_denies_ &= ~std::to_underlying(permission);
  // Now we grant the permission.
  grants_ |= std::to_underlying(permission);
}

void Permissions::Revoke(Permission permission) {
  // Remove the possible grant.
  grants_ &= ~std::to_underlying(permission);
  // Remove the possible deny.
  strong_denies_ &= ~std::to_underlying(permission);
  weak_denies_ &= ~std::to_underlying(permission);
}

void Permissions::Deny(Permission permission, DenyStrength strength) {
  // First deny the permission.
  AddDeny(strong_denies_, weak_denies_, std::to_underlying(permission), strength);
  // Remove the possible grant.
  grants_ &= ~std::to_underlying(permission);
}

std::vector<Permission> Permissions::GetGrants() const {
  std::vector<Permission> ret;
  for (const auto &permission : kPermissionsAll) {
    if (Has(permission) == PermissionLevel::GRANT) {
      ret.push_back(permission);
    }
  }
  return ret;
}

std::vector<Permission> Permissions::GetDenies() const {
  std::vector<Permission> ret;
  for (const auto &permission : kPermissionsAll) {
    if (Has(permission) == PermissionLevel::DENY) {
      ret.push_back(permission);
    }
  }
  return ret;
}

nlohmann::json Permissions::Serialize() const {
  nlohmann::json data = nlohmann::json::object();

  data[kGrants] = grants_;
  data[kDenies] = strong_denies_ | weak_denies_;
  data[kWeakDenies] = weak_denies_;
  return data;
}

Permissions Permissions::Deserialize(const nlohmann::json &data) {
  if (!data.is_object()) {
    throw AuthException("Couldn't load permissions data!");
  }
  auto grants = data.find(kGrants);
  auto denies = data.find(kDenies);
  if (grants == data.end() || denies == data.end()) {
    throw AuthException("Couldn't load permissions data!");
  }
  if (!grants->is_number_unsigned() || !denies->is_number_unsigned()) {
    throw AuthException("Couldn't load permissions data!");
  }
  auto const weak_denies = data.find(kWeakDenies);
  if (weak_denies != data.end() && !weak_denies->is_number_unsigned()) {
    throw AuthException("Couldn't load permissions data!");
  }
  auto const weak = weak_denies != data.end() ? weak_denies->get<uint64_t>() : 0;
  return Permissions{grants->get<uint64_t>(), denies->get<uint64_t>() & ~weak, weak};
}

Permissions Merge(Permissions const &first, Permissions const &second) {
  return Permissions{first.grants() | second.grants(),
                     first.strong_denies() | second.strong_denies(),
                     first.weak_denies() | second.weak_denies()};
}

bool operator==(const Permissions &first, const Permissions &second) {
  return first.grants() == second.grants() && first.strong_denies() == second.strong_denies() &&
         first.weak_denies() == second.weak_denies();
}

bool operator!=(const Permissions &first, const Permissions &second) { return !(first == second); }

#ifdef MG_ENTERPRISE
FineGrainedAccessPermissions::FineGrainedAccessPermissions(std::optional<uint64_t> global_grants,
                                                           std::optional<uint64_t> global_denies,
                                                           std::vector<FineGrainedAccessRule> rules,
                                                           uint64_t global_weak_denies)
    : global_grants_(global_grants),
      global_strong_denies_(global_denies),
      rules_{std::move(rules)},
      global_weak_denies_{global_weak_denies} {}

PermissionLevel FineGrainedAccessPermissions::Has(std::span<std::string const> symbols,
                                                  const FineGrainedPermission fine_grained_permission) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return PermissionLevel::GRANT;
  }

  if (symbols.empty()) {
    return PermissionLevel::GRANT;
  }
  DMG_ASSERT(NamesEachOnce(symbols), "A label or edge type is named twice");

  // A matching rule that resolves to DENY wins, and specific rules on labels or
  // edge types take priority over global rules. Finally, if no rules apply, this is a
  // silent DENY.

  bool any_rule_matched = false;
  bool any_grant = false;

  for (auto &&rule : rules_) {
    if (RuleMatches(rule.symbols, rule.matching_mode, symbols)) {
      any_rule_matched = true;
      auto const level = ResolveWeak(rule.grants, rule.strong_denies, rule.weak_denies, fine_grained_permission, [&] {
        return WeakDenyOverridden(rule, symbols, fine_grained_permission);
      });
      if (level == PermissionLevel::DENY) {
        return PermissionLevel::DENY;
      }
      if (level == PermissionLevel::GRANT) {
        any_grant = true;
      }
    }
  }

  if (any_grant) {
    return PermissionLevel::GRANT;
  }

  if (any_rule_matched) {
    return PermissionLevel::DENY;
  }

  return HasGlobal(fine_grained_permission);
}

bool FineGrainedAccessPermissions::WeakDenyOverridden(FineGrainedAccessRule const &rule,
                                                      std::span<std::string const> symbols,
                                                      FineGrainedPermission const fine_grained_permission) const {
  auto const granted_in = [&](std::unordered_map<std::string, FineGrainedPermission> const &grants_by_symbol) {
    return [&](std::string const &symbol) {
      auto const it = grants_by_symbol.find(symbol);
      return it != grants_by_symbol.end() && (it->second & fine_grained_permission) != FineGrainedPermission::NONE;
    };
  };
  auto const vouched = [&, in_vouched = granted_in(vouched_)](std::string const &symbol) {
    return std::has_single_bit(std::to_underlying(fine_grained_permission)) && in_vouched(symbol);
  };
  auto const level_in = [&](FineGrainedAccessRule const &other) {
    if (!RuleMatches(other.symbols, other.matching_mode, symbols)) return PermissionLevel::NEUTRAL;
    return Resolve(other.grants, other.strong_denies, other.weak_denies, fine_grained_permission);
  };
  auto const denies_node = [&](FineGrainedAccessPermissions const &source) {
    return r::any_of(source.rules_, [&](auto const &other) { return level_in(other) == PermissionLevel::DENY; });
  };
  auto const grants_symbol = [&](FineGrainedAccessPermissions const &source, std::string const &symbol) {
    return r::any_of(source.rules_, [&](auto const &other) {
      return other.symbols.contains(symbol) && level_in(other) == PermissionLevel::GRANT;
    });
  };
  return OverriddenBySources(
      sources_, rule.symbols, symbols, vouched, granted_in(rule_grants_), denies_node, grants_symbol);
}

PermissionLevel FineGrainedAccessPermissions::HasGlobal(const FineGrainedPermission fine_grained_permission) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return PermissionLevel::GRANT;
  }

  auto const level = Resolve(global_grants_.value_or(0),
                             global_strong_denies_.value_or(0),
                             global_weak_denies_,
                             static_cast<uint64_t>(fine_grained_permission));
  return level == PermissionLevel::GRANT ? PermissionLevel::GRANT : PermissionLevel::DENY;
}

void FineGrainedAccessPermissions::Grant(std::unordered_set<std::string> const &symbols,
                                         FineGrainedPermission const fine_grained_permission,
                                         MatchingMode const matching_mode) {
  auto it = r::find_if(
      rules_, [&](auto const &rule) { return rule.symbols == symbols && rule.matching_mode == matching_mode; });

  if (it != rules_.end()) {
    it->strong_denies = it->strong_denies & ~fine_grained_permission;
    it->weak_denies = it->weak_denies & ~fine_grained_permission;
    it->grants = it->grants | fine_grained_permission;
  } else {
    rules_.push_back({.symbols = symbols, .grants = fine_grained_permission, .matching_mode = matching_mode});
  }
}

void FineGrainedAccessPermissions::GrantGlobal(FineGrainedPermission const fine_grained_permission) {
  if (global_strong_denies_.has_value()) {
    global_strong_denies_ = global_strong_denies_.value() & ~static_cast<uint64_t>(fine_grained_permission);
    if (global_strong_denies_.value() == 0) {
      global_strong_denies_ = std::nullopt;
    }
  }
  global_weak_denies_ &= ~static_cast<uint64_t>(fine_grained_permission);

  global_grants_ = global_grants_.value_or(0) | static_cast<uint64_t>(fine_grained_permission);
}

void FineGrainedAccessPermissions::Deny(std::unordered_set<std::string> const &symbols,
                                        FineGrainedPermission const fine_grained_permission,
                                        MatchingMode const matching_mode, DenyStrength const strength) {
  auto it = r::find_if(
      rules_, [&](auto const &rule) { return rule.symbols == symbols && rule.matching_mode == matching_mode; });

  if (it == rules_.end()) {
    it = rules_.insert(rules_.end(), FineGrainedAccessRule{.symbols = symbols, .matching_mode = matching_mode});
  }
  it->grants = it->grants & ~fine_grained_permission;
  AddDeny(it->strong_denies, it->weak_denies, fine_grained_permission, strength);
}

void FineGrainedAccessPermissions::DenyGlobal(FineGrainedPermission const fine_grained_permission,
                                              DenyStrength const strength) {
  if (global_grants_.has_value()) {
    global_grants_ = global_grants_.value() & ~static_cast<uint64_t>(fine_grained_permission);
    if (global_grants_.value() == 0) {
      global_grants_ = std::nullopt;
    }
  }

  auto strong_denies = global_strong_denies_.value_or(0);
  AddDeny(strong_denies, global_weak_denies_, static_cast<uint64_t>(fine_grained_permission), strength);
  global_strong_denies_ = strong_denies != 0 ? std::optional{strong_denies} : std::nullopt;
}

void FineGrainedAccessPermissions::Revoke(std::unordered_set<std::string> const &symbols,
                                          FineGrainedPermission const fine_grained_permission,
                                          MatchingMode const matching_mode) {
  auto it = r::find_if(
      rules_, [&](auto const &rule) { return rule.symbols == symbols && rule.matching_mode == matching_mode; });

  if (it != rules_.end()) {
    it->grants = it->grants & ~fine_grained_permission;
    it->strong_denies = it->strong_denies & ~fine_grained_permission;
    it->weak_denies = it->weak_denies & ~fine_grained_permission;

    if (it->grants == FineGrainedPermission::NONE && it->strong_denies == FineGrainedPermission::NONE &&
        it->weak_denies == FineGrainedPermission::NONE) {
      rules_.erase(it);
    }
  }
}

void FineGrainedAccessPermissions::RevokeGlobal(FineGrainedPermission const fine_grained_permission) {
  if (global_grants_.has_value()) {
    global_grants_ = global_grants_.value() & ~static_cast<uint64_t>(fine_grained_permission);
    if (global_grants_.value() == 0) {
      global_grants_ = std::nullopt;
    }
  }

  if (global_strong_denies_.has_value()) {
    global_strong_denies_ = global_strong_denies_.value() & ~static_cast<uint64_t>(fine_grained_permission);
    if (global_strong_denies_.value() == 0) {
      global_strong_denies_ = std::nullopt;
    }
  }
  global_weak_denies_ &= ~static_cast<uint64_t>(fine_grained_permission);
}

void FineGrainedAccessPermissions::RevokeAll() {
  global_grants_ = std::nullopt;
  global_strong_denies_ = std::nullopt;
  global_weak_denies_ = 0;
  rules_.clear();
}

void FineGrainedAccessPermissions::RevokeAll(FineGrainedPermission const fine_grained_permission) {
  if (global_grants_.has_value()) {
    global_grants_ = global_grants_.value() & ~static_cast<uint64_t>(fine_grained_permission);
    if (global_grants_.value() == 0) {
      global_grants_ = std::nullopt;
    }
  }

  if (global_strong_denies_.has_value()) {
    global_strong_denies_ = global_strong_denies_.value() & ~static_cast<uint64_t>(fine_grained_permission);
    if (global_strong_denies_.value() == 0) {
      global_strong_denies_ = std::nullopt;
    }
  }
  global_weak_denies_ &= ~static_cast<uint64_t>(fine_grained_permission);

  for (auto it = rules_.begin(); it != rules_.end();) {
    it->grants = it->grants & ~fine_grained_permission;
    it->strong_denies = it->strong_denies & ~fine_grained_permission;
    it->weak_denies = it->weak_denies & ~fine_grained_permission;
    if (it->grants == FineGrainedPermission::NONE && it->strong_denies == FineGrainedPermission::NONE &&
        it->weak_denies == FineGrainedPermission::NONE) {
      it = rules_.erase(it);
    } else {
      ++it;
    }
  }
}

nlohmann::json FineGrainedAccessPermissions::Serialize() const {
  nlohmann::json data = nlohmann::json::object();
  if (global_grants_) {
    data[kGlobalGrants] = global_grants_.value();
  } else {
    data[kGlobalGrants] = -1;
  }
  if (auto const denies = global_strong_denies_.value_or(0) | global_weak_denies_; denies != 0) {
    data[kGlobalDenies] = denies;
  } else {
    data[kGlobalDenies] = -1;
  }
  data[kGlobalWeakDenies] = global_weak_denies_;

  nlohmann::json rules_json = nlohmann::json::array();
  for (const auto &rule : rules_) {
    nlohmann::json rule_json;
    rule_json[kSymbols] = std::vector<std::string>(rule.symbols.begin(), rule.symbols.end());
    rule_json[kGranted] = static_cast<uint64_t>(rule.grants);
    rule_json[kDenied] = static_cast<uint64_t>(rule.strong_denies | rule.weak_denies);
    rule_json[kWeakDenied] = static_cast<uint64_t>(rule.weak_denies);
    rule_json[kMatching] = (rule.matching_mode == MatchingMode::EXACTLY) ? "EXACTLY" : "ANY";
    rules_json.push_back(rule_json);
  }
  data[kPermissions] = rules_json;

  return data;
}

FineGrainedAccessPermissions FineGrainedAccessPermissions::Deserialize(const nlohmann::json &data) {
  if (!data.is_object()) {
    throw AuthException("Couldn't load permissions data!");
  }

  std::optional<uint64_t> global_grants;
  std::optional<uint64_t> global_denies;

  if (data.contains(kGlobalGrants)) {
    auto val = data.find(kGlobalGrants);
    if (val != data.end() && val->is_number_integer() && *val != -1) {
      global_grants = *val;
    }
  }
  if (data.contains(kGlobalDenies)) {
    auto val = data.find(kGlobalDenies);
    if (val != data.end() && val->is_number_integer() && *val != -1) {
      global_denies = *val;
    }
  }

  std::vector<FineGrainedAccessRule> rules;

  auto rules_json = data.find(kPermissions);
  if (rules_json != data.end() && rules_json->is_array()) {
    for (const auto &rule_json : *rules_json) {
      if (!rule_json.is_object()) continue;

      std::unordered_set<std::string> symbols;
      if (rule_json.contains(kSymbols) && rule_json[kSymbols].is_array()) {
        for (const auto &symbol : rule_json[kSymbols]) {
          if (symbol.is_string()) {
            symbols.insert(symbol.get<std::string>());
          }
        }
      }

      auto grants = FineGrainedPermission::NONE;
      auto denies = FineGrainedPermission::NONE;

      if (rule_json.contains(kGranted) && rule_json[kGranted].is_number()) {
        grants = static_cast<FineGrainedPermission>(rule_json[kGranted].get<uint64_t>());
      }
      if (rule_json.contains(kDenied) && rule_json[kDenied].is_number()) {
        denies = static_cast<FineGrainedPermission>(rule_json[kDenied].get<uint64_t>());
      }

      auto matching_mode = MatchingMode::ANY;
      if (rule_json.contains(kMatching) && rule_json[kMatching].is_string()) {
        std::string const mode_str = rule_json[kMatching].get<std::string>();
        if (mode_str == "EXACTLY") {
          matching_mode = MatchingMode::EXACTLY;
        }
      }

      auto weak_denies = FineGrainedPermission::NONE;
      if (rule_json.contains(kWeakDenied) && rule_json[kWeakDenied].is_number_unsigned()) {
        weak_denies = static_cast<FineGrainedPermission>(rule_json[kWeakDenied].get<uint64_t>());
      }
      if (grants == FineGrainedPermission::NONE && denies == FineGrainedPermission::NONE &&
          weak_denies == FineGrainedPermission::NONE) {
        continue;
      }
      rules.push_back({.symbols = symbols,
                       .grants = grants,
                       .strong_denies = denies & ~weak_denies,
                       .matching_mode = matching_mode,
                       .weak_denies = weak_denies});
    }
  }

  uint64_t global_weak_denies = 0;
  if (data.contains(kGlobalWeakDenies) && data[kGlobalWeakDenies].is_number_unsigned()) {
    global_weak_denies = data[kGlobalWeakDenies].get<uint64_t>();
  }
  if (global_denies) {
    *global_denies &= ~global_weak_denies;
    if (*global_denies == 0) global_denies.reset();
  }
  return FineGrainedAccessPermissions(global_grants, global_denies, std::move(rules), global_weak_denies);
}

bool operator==(const FineGrainedAccessPermissions &first, const FineGrainedAccessPermissions &second) {
  return first.GetGlobalGrants() == second.GetGlobalGrants() &&
         first.GetGlobalStrongDenies() == second.GetGlobalStrongDenies() &&
         first.GetGlobalWeakDenies() == second.GetGlobalWeakDenies() && first.GetRules() == second.GetRules() &&
         first.sources_ == second.sources_;
}

bool operator!=(const FineGrainedAccessPermissions &first, const FineGrainedAccessPermissions &second) {
  return !(first == second);
}

FineGrainedAccessHandler::FineGrainedAccessHandler(FineGrainedAccessPermissions labelPermissions,
                                                   FineGrainedAccessPermissions edgeTypePermissions)
    : label_permissions_(std::move(labelPermissions)), edge_type_permissions_(std::move(edgeTypePermissions)) {}

nlohmann::json FineGrainedAccessHandler::Serialize() const {
  nlohmann::json data = nlohmann::json::object();
  data[kLabelPermissions] = label_permissions_.Serialize();
  data[kEdgeTypePermissions] = edge_type_permissions_.Serialize();
  return data;
}

FineGrainedAccessHandler FineGrainedAccessHandler::Deserialize(const nlohmann::json &data) {
  if (!data.is_object()) {
    throw AuthException("Couldn't load fine grained access data!");
  }

  auto label_permissions = data.find(kLabelPermissions);
  if (label_permissions == data.end() || !label_permissions->is_object()) {
    throw AuthException("Couldn't load fine grained access data!");
  }

  auto edge_type_permissions = data.find(kEdgeTypePermissions);
  if (edge_type_permissions == data.end() || !edge_type_permissions->is_object()) {
    throw AuthException("Couldn't load fine grained access data!");
  }

  return FineGrainedAccessHandler(FineGrainedAccessPermissions::Deserialize(*label_permissions),
                                  FineGrainedAccessPermissions::Deserialize(*edge_type_permissions));
}

bool operator==(const FineGrainedAccessHandler &first, const FineGrainedAccessHandler &second) {
  return first.label_permissions_ == second.label_permissions_ &&
         first.edge_type_permissions_ == second.edge_type_permissions_;
}

bool operator!=(const FineGrainedAccessHandler &first, const FineGrainedAccessHandler &second) {
  return !(first == second);
}

// PropertyAccessPermissions

namespace {
PermissionLevel CheckBit(PropertyPermission const &perm, PropertyPermissionType bit) {
  return Resolve(perm.grants, perm.strong_denies, perm.weak_denies, bit);
}
}  // namespace

PropertyAccessRule &PropertyAccessPermissions::FindOrCreateRule(std::unordered_set<std::string> const &entities,
                                                                MatchingMode matching_mode) {
  auto it = r::find_if(
      rules_, [&](auto const &rule) { return rule.entities == entities && rule.matching_mode == matching_mode; });
  if (it != rules_.end()) return *it;
  return rules_.emplace_back(
      PropertyAccessRule{.entities = entities, .matching_mode = matching_mode, .properties = {}});
}

void PropertyAccessPermissions::Grant(std::unordered_set<std::string> const &entities, std::string const &property,
                                      PropertyPermissionType type, MatchingMode matching_mode) {
  auto &rule = FindOrCreateRule(entities, matching_mode);
  auto &perm = rule.properties[property];
  perm.grants |= type;
  perm.strong_denies &= ~type;
  perm.weak_denies &= ~type;
}

void PropertyAccessPermissions::Deny(std::unordered_set<std::string> const &entities, std::string const &property,
                                     PropertyPermissionType type, MatchingMode matching_mode, DenyStrength strength) {
  auto &rule = FindOrCreateRule(entities, matching_mode);
  auto &perm = rule.properties[property];
  AddDeny(perm.strong_denies, perm.weak_denies, type, strength);
  perm.grants &= ~type;
}

namespace {
void RevokeProperty(std::unordered_map<std::string, PropertyPermission> &props, std::string const &property,
                    PropertyPermissionType type) {
  auto it = props.find(property);
  if (it == props.end()) return;
  it->second.grants &= ~type;
  it->second.strong_denies &= ~type;
  it->second.weak_denies &= ~type;
  if (it->second.grants == PropertyPermissionType::NONE && it->second.strong_denies == PropertyPermissionType::NONE &&
      it->second.weak_denies == PropertyPermissionType::NONE) {
    props.erase(it);
  }
}
}  // namespace

void PropertyAccessPermissions::Revoke(std::unordered_set<std::string> const &entities, std::string const &property,
                                       PropertyPermissionType type, MatchingMode matching_mode) {
  auto it = r::find_if(
      rules_, [&](auto const &rule) { return rule.entities == entities && rule.matching_mode == matching_mode; });
  if (it == rules_.end()) return;
  RevokeProperty(it->properties, property, type);
  if (it->properties.empty()) {
    rules_.erase(it);
  }
}

void PropertyAccessPermissions::GrantGlobal(std::string const &property, PropertyPermissionType type) {
  auto &perm = global_[property];
  perm.grants |= type;
  perm.strong_denies &= ~type;
  perm.weak_denies &= ~type;
}

void PropertyAccessPermissions::DenyGlobal(std::string const &property, PropertyPermissionType type,
                                           DenyStrength strength) {
  auto &perm = global_[property];
  AddDeny(perm.strong_denies, perm.weak_denies, type, strength);
  perm.grants &= ~type;
}

void PropertyAccessPermissions::RevokeGlobal(std::string const &property, PropertyPermissionType type) {
  RevokeProperty(global_, property, type);
}

namespace {
PermissionLevel CheckPropertyMap(std::unordered_map<std::string, PropertyPermission> const &props,
                                 std::string const &property, PropertyPermissionType bit) {
  auto prop_it = props.find(property);
  if (prop_it != props.end()) {
    auto level = CheckBit(prop_it->second, bit);
    if (level != PermissionLevel::NEUTRAL) return level;
  }
  auto wildcard_it = props.find("*");
  if (wildcard_it != props.end()) {
    return CheckBit(wildcard_it->second, bit);
  }
  return PermissionLevel::NEUTRAL;
}
}  // namespace

PermissionLevel PropertyAccessPermissions::Has(std::span<std::string const> entities, std::string const &property,
                                               PropertyPermissionType type) const {
  DMG_ASSERT(NamesEachOnce(entities), "A label is named twice");
  auto const resolve_entry = [&](PropertyAccessRule const &rule, std::string const &key, bool const wildcard) {
    auto const it = rule.properties.find(key);
    if (it == rule.properties.end()) return PermissionLevel::NEUTRAL;
    auto const &perm = it->second;
    return ResolveWeak(perm.grants, perm.strong_denies, perm.weak_denies, type, [&] {
      return WeakDenyOverridden(rule, entities, property, wildcard, type);
    });
  };

  bool any_grant = false;

  for (auto const &rule : rules_) {
    if (RuleMatches(rule.entities, rule.matching_mode, entities)) {
      auto level = resolve_entry(rule, property, false);
      if (level == PermissionLevel::NEUTRAL) level = resolve_entry(rule, "*", true);
      if (level == PermissionLevel::DENY) return PermissionLevel::DENY;
      if (level == PermissionLevel::GRANT) any_grant = true;
    }
  }

  if (any_grant) return PermissionLevel::GRANT;

  if (!global_.empty()) {
    return CheckPropertyMap(global_, property, type);
  }

  return PermissionLevel::NEUTRAL;
}

bool PropertyAccessPermissions::WeakDenyOverridden(PropertyAccessRule const &rule,
                                                   std::span<std::string const> entities, std::string const &property,
                                                   bool const wildcard, PropertyPermissionType const type) const {
  auto const grants = [&](std::unordered_map<std::string, PropertyPermission> const &properties,
                          std::string const &key) {
    auto const it = properties.find(key);
    return it != properties.end() && CheckBit(it->second, type) == PermissionLevel::GRANT;
  };
  auto const granted_in = [&](auto const &grants_by_entity) {
    return [&](std::string const &entity) {
      auto const it = grants_by_entity.find(entity);
      if (it == grants_by_entity.end()) return false;
      auto const granted = [&](std::string const &key) {
        auto const bits = it->second.find(key);
        return bits != it->second.end() && (bits->second & type) != PropertyPermissionType::NONE;
      };
      return granted(property) || (wildcard && granted("*"));
    };
  };
  auto const level_in = [&](PropertyAccessRule const &other) {
    if (!RuleMatches(other.entities, other.matching_mode, entities)) return PermissionLevel::NEUTRAL;
    return CheckPropertyMap(other.properties, property, type);
  };
  auto const denies_node = [&](PropertyAccessPermissions const &source) {
    return r::any_of(source.rules_, [&](auto const &other) { return level_in(other) == PermissionLevel::DENY; });
  };
  auto const grants_entity = [&](PropertyAccessPermissions const &source, std::string const &entity) {
    return r::any_of(source.rules_, [&](auto const &other) {
      return other.entities.contains(entity) && level_in(other) == PermissionLevel::GRANT &&
             (wildcard || grants(other.properties, property));
    });
  };
  auto const vouched = [&, in_vouched = granted_in(vouched_)](std::string const &entity) {
    return std::has_single_bit(std::to_underlying(type)) && in_vouched(entity);
  };
  return OverriddenBySources(
      sources_, rule.entities, entities, vouched, granted_in(rule_grants_), denies_node, grants_entity);
}

PermissionLevel PropertyAccessPermissions::HasGlobal(std::string const &property, PropertyPermissionType type) const {
  if (global_.empty()) return PermissionLevel::NEUTRAL;
  return CheckPropertyMap(global_, property, type);
}

namespace {
nlohmann::json SerializePropertyMap(std::unordered_map<std::string, PropertyPermission> const &props) {
  nlohmann::json props_json = nlohmann::json::object();
  for (auto const &[prop, perm] : props) {
    props_json[prop] = {{"grants", std::to_underlying(perm.grants)},
                        {"denies", std::to_underlying(perm.strong_denies | perm.weak_denies)},
                        {kWeakDenies, std::to_underlying(perm.weak_denies)}};
  }
  return props_json;
}

void DeserializePropertyMap(nlohmann::json const &props_json,
                            std::unordered_map<std::string, PropertyPermission> &out) {
  for (auto const &[prop, perm_json] : props_json.items()) {
    if (!perm_json.is_object()) continue;
    auto &perm = out[prop];
    perm.grants = static_cast<PropertyPermissionType>(perm_json.value("grants", uint8_t{0}));
    perm.weak_denies = static_cast<PropertyPermissionType>(perm_json.value(kWeakDenies, uint8_t{0}));
    perm.strong_denies = static_cast<PropertyPermissionType>(perm_json.value("denies", uint8_t{0})) & ~perm.weak_denies;
  }
}
}  // namespace

bool PropertyAccessPermissions::HasUnrestrictedAccess() const {
  if (!rules_.empty()) return false;
  if (global_.size() != 1) return false;
  auto it = global_.find("*");
  if (it == global_.end()) return false;
  return it->second.grants == kAllPropertyPermissionTypes && it->second.strong_denies == PropertyPermissionType::NONE;
}

nlohmann::json PropertyAccessPermissions::Serialize() const {
  nlohmann::json data = nlohmann::json::object();
  if (!global_.empty()) {
    data["global"] = SerializePropertyMap(global_);
  }
  if (!rules_.empty()) {
    nlohmann::json rules_json = nlohmann::json::array();
    for (auto const &rule : rules_) {
      nlohmann::json rule_json;
      rule_json[kSymbols] = nlohmann::json::array();
      for (auto const &e : rule.entities) {
        rule_json[kSymbols].push_back(e);
      }
      rule_json[kMatching] = rule.matching_mode == MatchingMode::EXACTLY ? "EXACTLY" : "ANY";
      rule_json["properties"] = SerializePropertyMap(rule.properties);
      rules_json.push_back(std::move(rule_json));
    }
    data["rules"] = std::move(rules_json);
  }
  return data;
}

PropertyAccessPermissions PropertyAccessPermissions::Deserialize(nlohmann::json const &data) {
  PropertyAccessPermissions result;
  if (!data.is_object()) return result;

  if (data.contains("global") && data["global"].is_object()) {
    DeserializePropertyMap(data["global"], result.global_);
  }

  if (data.contains("rules") && data["rules"].is_array()) {
    for (auto const &rule_json : data["rules"]) {
      if (!rule_json.is_object()) {
        throw AuthException("Couldn't load property access rule data!");
      }
      PropertyAccessRule rule;
      if (rule_json.contains(kSymbols)) {
        for (auto const &e : rule_json[kSymbols]) {
          rule.entities.insert(e.get<std::string>());
        }
      }
      if (rule_json.contains(kMatching)) {
        rule.matching_mode = rule_json[kMatching] == "EXACTLY" ? MatchingMode::EXACTLY : MatchingMode::ANY;
      }
      if (rule_json.contains("properties") && rule_json["properties"].is_object()) {
        DeserializePropertyMap(rule_json["properties"], rule.properties);
      }
      result.rules_.push_back(std::move(rule));
    }
  }
  return result;
}

// PropertyAccessHandler

PropertyAccessPermissions const &PropertyAccessHandler::label_properties() const { return label_properties_; }

PropertyAccessPermissions &PropertyAccessHandler::label_properties() { return label_properties_; }

PropertyAccessPermissions const &PropertyAccessHandler::edge_type_properties() const { return edge_type_properties_; }

PropertyAccessPermissions &PropertyAccessHandler::edge_type_properties() { return edge_type_properties_; }

nlohmann::json PropertyAccessHandler::Serialize() const {
  nlohmann::json data = nlohmann::json::object();
  data[kLabelPropertyPermissions] = label_properties_.Serialize();
  data[kEdgeTypePropertyPermissions] = edge_type_properties_.Serialize();
  return data;
}

PropertyAccessHandler PropertyAccessHandler::Deserialize(nlohmann::json const &data) {
  PropertyAccessHandler handler;
  if (!data.is_object()) return handler;
  if (data.contains(kLabelPropertyPermissions) && data[kLabelPropertyPermissions].is_object()) {
    handler.label_properties_ = PropertyAccessPermissions::Deserialize(data[kLabelPropertyPermissions]);
  }
  if (data.contains(kEdgeTypePropertyPermissions) && data[kEdgeTypePropertyPermissions].is_object()) {
    handler.edge_type_properties_ = PropertyAccessPermissions::Deserialize(data[kEdgeTypePropertyPermissions]);
  }
  return handler;
}

PropertyAccessPermissions Merge(PropertyAccessPermissions const &first, PropertyAccessPermissions const &second) {
  auto const merge_props = [](std::unordered_map<std::string, PropertyPermission> &dst,
                              std::unordered_map<std::string, PropertyPermission> const &src) {
    for (auto const &[prop, perm] : src) {
      auto &d = dst[prop];
      d.weak_denies |= perm.weak_denies;
      d.grants |= perm.grants;
      d.strong_denies |= perm.strong_denies;
    }
  };

  auto merged_rules = first.GetRules();
  for (auto const &rule : second.GetRules()) {
    auto it = r::find_if(merged_rules, [&](auto const &r) {
      return r.entities == rule.entities && r.matching_mode == rule.matching_mode;
    });
    if (it != merged_rules.end()) {
      merge_props(it->properties, rule.properties);
    } else {
      merged_rules.push_back(rule);
    }
  }

  auto merged_global = first.GetGlobalRules();
  merge_props(merged_global, second.GetGlobalRules());

  PropertyAccessPermissions merged{std::move(merged_rules), std::move(merged_global)};
  if (r::any_of(merged.rules_, [](auto const &rule) {
        return r::any_of(rule.properties,
                         [](auto const &entry) { return entry.second.weak_denies != PropertyPermissionType::NONE; });
      })) {
    auto const sources_of = [](PropertyAccessPermissions const &p) {
      return p.sources_.empty() ? std::vector{p} : p.sources_;
    };
    merged.sources_ = sources_of(first);
    r::copy(sources_of(second), std::back_inserter(merged.sources_));
    for (auto const &rule : merged.rules_) {
      for (auto const &entity : rule.entities) {
        for (auto const &[property, perm] : rule.properties) merged.rule_grants_[entity][property] |= perm.grants;
      }
    }
    // A source denies no node a permission on a property when none of its rules deny that permission on the property
    // or on `*`; then every grant it makes on an ANY rule naming an entity vouches for that entity.
    for (auto const &source : merged.sources_) {
      std::unordered_map<std::string, PropertyPermissionType> denies;
      for (auto const &rule : source.rules_) {
        for (auto const &[property, perm] : rule.properties) denies[property] |= perm.strong_denies | perm.weak_denies;
      }
      auto const denies_wildcard = denies["*"];
      auto const denies_any = r::fold_left(denies | std::views::values, PropertyPermissionType::NONE, std::bit_or<>{});
      for (auto const &rule : source.rules_ | std::views::filter([](auto const &rule) {
                                return rule.matching_mode == MatchingMode::ANY;
                              })) {
        for (auto const &entity : rule.entities) {
          for (auto const &[property, perm] : rule.properties) {
            auto const blocked = property == "*" ? denies_any : denies[property] | denies_wildcard;
            merged.vouched_[entity][property] |= perm.grants & ~blocked;
          }
        }
      }
    }
  }
  return merged;
}

#endif

Role::Role(const std::string &rolename) : rolename_(utils::ToLowerCase(rolename)) {}

Role::Role(const std::string &rolename, const Permissions &permissions)
    : rolename_(utils::ToLowerCase(rolename)), permissions_(permissions) {}
#ifdef MG_ENTERPRISE
Role::Role(const std::string &rolename, const Permissions &permissions,
           FineGrainedAccessHandler fine_grained_access_handler, Databases db_access,
           std::optional<UserImpersonation> usr_imp, PropertyAccessHandler property_access_handler)
    : rolename_(utils::ToLowerCase(rolename)),
      permissions_(permissions),
      fine_grained_access_handler_(std::move(fine_grained_access_handler)),
      property_access_handler_(std::move(property_access_handler)),
      db_access_(std::move(db_access)),
      user_impersonation_{std::move(usr_imp)} {}
#endif

#ifdef MG_ENTERPRISE
const FineGrainedAccessPermissions &Role::GetFineGrainedAccessLabelPermissions(
    std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return empty_permissions;
  }

  // If db_name is provided, check if the role has access to that database
  if (db_name && !HasAccess(*db_name)) {
    return empty_permissions;
  }

  return fine_grained_access_handler_.label_permissions();
}

const FineGrainedAccessPermissions &Role::GetFineGrainedAccessEdgeTypePermissions(
    std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return empty_permissions;
  }

  // If db_name is provided, check if the role has access to that database
  if (db_name && !HasAccess(*db_name)) {
    return empty_permissions;
  }

  return fine_grained_access_handler_.edge_type_permissions();
}
#endif

nlohmann::json Role::Serialize() const {
  nlohmann::json data = nlohmann::json::object();
  data[kVersion] = kCurrentEntityVersion;
  data[kRoleName] = rolename_;
  data[kBuiltIn] = is_builtin_;
  data[kPermissions] = permissions_.Serialize();
#ifdef MG_ENTERPRISE
  data[kFineGrainedPermissions] = fine_grained_access_handler_.Serialize();
  data[kPropertyAccessPermissions] = property_access_handler_.Serialize();
  data[kDatabases] = db_access_.Serialize();
  data[kUserImp] = user_impersonation_;
#endif
  return data;
}

#ifdef MG_ENTERPRISE
namespace {
void MigratePropertyAccessDefaults(PropertyAccessHandler &handler) {
  handler.label_properties().GrantGlobal("*", kAllPropertyPermissionTypes);
  handler.edge_type_properties().GrantGlobal("*", kAllPropertyPermissionTypes);
}
}  // namespace
#endif

Role Role::Deserialize(const nlohmann::json &data) {
  if (!data.is_object()) {
    throw AuthException("Couldn't load role data!");
  }
  auto role_name_it = data.find(kRoleName);
  auto permissions_it = data.find(kPermissions);
  if (role_name_it == data.end() || permissions_it == data.end()) {
    throw AuthException("Couldn't load role data!");
  }
  if (!role_name_it->is_string() || !permissions_it->is_object()) {
    throw AuthException("Couldn't load role data!");
  }
  auto permissions = Permissions::Deserialize(*permissions_it);

  bool is_builtin = false;
  if (auto it = data.find(kBuiltIn); it != data.end() && it->is_boolean()) {
    is_builtin = it->get<bool>();
  }

#ifdef MG_ENTERPRISE
  Databases db_access;
  auto db_access_it = data.find(kDatabases);
  if (db_access_it != data.end() && db_access_it->is_structured()) {
    db_access = Databases::Deserialize(*db_access_it);
  } else {
    spdlog::warn("Role without specified database access. Given access to the default database.");
  }

  FineGrainedAccessHandler fine_grained_access_handler{};
  // We can have an empty fine_grained if the user was created without a valid license
  auto fine_grainged_access_it = data.find(kFineGrainedPermissions);
  if (fine_grainged_access_it != data.end() && fine_grainged_access_it->is_object()) {
    fine_grained_access_handler = FineGrainedAccessHandler::Deserialize(*fine_grainged_access_it);
  } else {
    spdlog::warn("Role without fine grained access. Defaulting to none.");
  }

  std::optional<UserImpersonation> usr_imp = std::nullopt;
  auto imp_data = data.find(kUserImp);
  if (imp_data != data.end()) {
    usr_imp = imp_data->get<std::optional<UserImpersonation>>();
  } else {
    spdlog::warn("Role without impersonation information; defaulting to no impersonation ability.");
  }
  PropertyAccessHandler property_access_handler{};
  auto property_it = data.find(kPropertyAccessPermissions);
  if (property_it != data.end() && property_it->is_object()) {
    property_access_handler = PropertyAccessHandler::Deserialize(*property_it);
  } else {
    MigratePropertyAccessDefaults(property_access_handler);
  }

  auto role = Role{*role_name_it,
                   permissions,
                   std::move(fine_grained_access_handler),
                   std::move(db_access),
                   std::move(usr_imp),
                   std::move(property_access_handler)};
#else
  auto role = Role{*role_name_it, permissions};
#endif
  role.SetBuiltIn(is_builtin);
  return role;
}

bool operator==(const Role &first, const Role &second) {
#ifdef MG_ENTERPRISE
  if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return first.rolename_ == second.rolename_ && first.permissions_ == second.permissions_ &&
           first.fine_grained_access_handler_ == second.fine_grained_access_handler_ &&
           first.property_access_handler_ == second.property_access_handler_;
  }
#endif
  return first.rolename_ == second.rolename_ && first.permissions_ == second.permissions_;
}

#ifdef MG_ENTERPRISE
void Databases::Grant(std::string_view db) {
  if (allow_all_) {
    grants_dbs_.clear();
    allow_all_ = false;
  }
  grants_dbs_.emplace(db);
  denies_dbs_.erase(std::string{db});  // TODO: C++23 use transparent key compare
}

void Databases::Deny(const std::string &db) {
  denies_dbs_.emplace(db);
  grants_dbs_.erase(db);
}

bool Databases::Revoke(const std::string &db) {
  bool changed = denies_dbs_.erase(db) > 0;
  if (!allow_all_) {
    changed |= grants_dbs_.erase(db) > 0;
  }
  // Reset if default deleted
  if (main_db_ == db) {
    main_db_ = "";
    changed = true;
  }
  return changed;
}

void Databases::GrantAll() {
  allow_all_ = true;
  grants_dbs_.clear();
  denies_dbs_.clear();
}

void Databases::DenyAll() {
  allow_all_ = false;
  grants_dbs_.clear();
  denies_dbs_.clear();
}

void Databases::RevokeAll() {
  allow_all_ = false;
  grants_dbs_.clear();
  denies_dbs_.clear();
  main_db_ = "";
}

bool Databases::SetMain(std::string_view db) {
  if (!Contains(db)) return false;
  main_db_ = db;
  return true;
}

[[nodiscard]] bool Databases::Contains(std::string_view db) const {
  return !denies_dbs_.contains(db) && (allow_all_ || grants_dbs_.contains(db));
}

const std::string &Databases::GetMain() const {
  if (!Contains(main_db_)) {
    throw AuthException("No access to the set default database \"{}\".", main_db_);
  }
  return main_db_;
}

nlohmann::json Databases::Serialize() const {
  nlohmann::json data = nlohmann::json::object();
  data[kGrants] = grants_dbs_;
  data[kDenies] = denies_dbs_;
  data[kAllowAll] = allow_all_;
  data[kDefault] = main_db_;
  return data;
}

Databases Databases::Deserialize(const nlohmann::json &data) {
  if (!data.is_object()) {
    throw AuthException("Couldn't load database data!");
  }
  auto grants_it = data.find(kGrants);
  auto denies_it = data.find(kDenies);
  auto allow_all_it = data.find(kAllowAll);
  auto default_it = data.find(kDefault);
  if (grants_it == data.end() || denies_it == data.end() || allow_all_it == data.end() || default_it == data.end()) {
    throw AuthException("Couldn't load database data!");
  }
  if (!grants_it->is_structured() || !denies_it->is_structured() || !allow_all_it->is_boolean() ||
      !default_it->is_string()) {
    throw AuthException("Couldn't load database data!");
  }
  return {*allow_all_it, *grants_it, *denies_it, *default_it};
}
#endif

User::User() = default;

User::User(const std::string &username) : username_(utils::ToLowerCase(username)) {}

User::User(const std::string &username, std::optional<HashedPassword> password_hash, const Permissions &permissions,
           utils::UUID uuid)
    : username_(utils::ToLowerCase(username)),
      password_hash_(std::move(password_hash)),
      permissions_(permissions),
      uuid_(uuid) {}

#ifdef MG_ENTERPRISE
User::User(const std::string &username, std::optional<HashedPassword> password_hash, const Permissions &permissions,
           FineGrainedAccessHandler fine_grained_access_handler, Databases db_access, utils::UUID uuid,
           std::optional<UserImpersonation> usr_imp, PropertyAccessHandler property_access_handler)
    : username_(utils::ToLowerCase(username)),
      password_hash_(std::move(password_hash)),
      permissions_(permissions),
      fine_grained_access_handler_(std::move(fine_grained_access_handler)),
      property_access_handler_(std::move(property_access_handler)),
      database_access_(std::move(db_access)),
      user_impersonation_{std::move(usr_imp)},
      uuid_(uuid) {}
#endif

bool User::CheckPassword(const std::string &password) {
  return password_hash_ ? password_hash_->VerifyPassword(password) : true;
}

bool User::CheckPasswordExplicit(const std::string &password) {
  return password_hash_ ? password_hash_->VerifyPassword(password) : password.empty();
}

void User::UpdatePassword(const std::optional<std::string> &password,
                          std::optional<PasswordHashAlgorithm> algo_override) {
  if (!password) {
    password_hash_.reset();
    return;
  }
  password_hash_ = HashPassword(*password, algo_override);
}

void User::UpdateHash(HashedPassword hashed_password) { password_hash_ = std::move(hashed_password); }

void User::ClearAllRoles() {
  // Clear all roles by creating a new empty Roles object
  roles_ = Roles{};
#ifdef MG_ENTERPRISE
  // Clear all multi-tenant mappings
  role_db_map_.clear();
  db_role_map_.clear();
#endif
}

// New methods for multiple roles
void User::AddRole(const Role &role) {
  // If role is set to a specific database, convert it to a global role
#ifdef MG_ENTERPRISE
  if (role_db_map_.contains(role.rolename())) {
    throw AuthException("Role '{}' is already specified as a multi-tenant role", role.rolename());
  }
#endif
  roles_.AddRole(role);
}

#ifdef MG_ENTERPRISE
void User::AddMultiTenantRole(Role role, const std::string &db_name) {
  // Nothing to do if role is already in the map
  if (db_role_map_.contains(db_name) && db_role_map_[db_name].contains(role.rolename())) {
    return;
  }

  // Global roles are not allowed to be specified on a database
  if (!role_db_map_.contains(role.rolename()) && roles_.GetRole(role.rolename())) {
    throw AuthException("Role '{}' is already specified as a global role", role.rolename());
  }

  // Role has to have access to the database in question
  if (!role.HasAccess(db_name)) {
    throw AuthException("Roles need access to the database to be specified on it");
  }

  // Check if user already has this role
  if (auto it = std::find_if(
          roles().begin(), roles().end(), [&role](const auto &in) { return role.rolename() == in.rolename(); });
      it != roles().end()) {
    // Role is already present (the original role has access to the database)
    // Add access if the user's role does't already have access to the database
    if (!it->HasAccess(db_name)) {
      role = *it;
      role.db_access().Grant(db_name);
    }
  } else {
    // Specify role to the target database and add role to user
    role.db_access().DenyAll();
    role.db_access().Grant(db_name);
    role.db_access().SetMain(db_name);
  }

  // Add role to map
  role_db_map_[role.rolename()].insert(db_name);
  db_role_map_[db_name].insert(role.rolename());
  // Update role in roles_
  roles_.RemoveRole(role.rolename());
  roles_.AddRole(role);
}

void User::RemoveMultiTenantRole(const std::string &rolename, const std::string &db_name) {
  auto db_it = db_role_map_.find(db_name);
  if (db_it == db_role_map_.end() || !db_it->second.contains(rolename)) {
    return;
  }

  role_db_map_[rolename].erase(db_name);
  db_it->second.erase(rolename);
  if (db_it->second.empty()) {
    db_role_map_.erase(db_it);
  }

  auto role = roles_.GetRole(rolename);
  if (!role) {
    return;
  }
  roles_.RemoveRole(rolename);
  if (role->db_access().GetGrants().size() > 1) {
    role->db_access().Deny(db_name);
    roles_.AddRole(*role);
  }
}

void User::ClearMultiTenantRoles(const std::string &db_name) {
  // If role is specified on a database, that means it couldn't have been specified as a global role
  // In turn this means that we need to:
  // 1. Remove the role from the role_db_map_
  // 2. Remove the role from the roles_, but only if it's not specified on any other database
  auto it = db_role_map_.find(db_name);
  if (it != db_role_map_.end()) {
    for (const auto &role_name : it->second) {
      // Remove from the reverse map
      role_db_map_[role_name].erase(db_name);
      // Remove from the roles_
      auto role = roles_.GetRole(role_name);
      if (!role) {
        // This should never happen, but we'll just continue
        continue;
      }
      roles_.RemoveRole(role_name);
      // If user had role on other databases, we need to add it back
      if (role->HasAccess(db_name) && role->db_access().GetGrants().size() > 1) {
        role->db_access().Deny(db_name);
        roles_.AddRole(*role);
      }
    }
    db_role_map_.erase(it);
  }
}
#endif

#ifdef MG_ENTERPRISE
FineGrainedAccessPermissions User::GetFineGrainedAccessLabelPermissions(std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return FineGrainedAccessPermissions{};
  }

  return Merge(GetUserFineGrainedAccessLabelPermissions(db_name), GetRoleFineGrainedAccessLabelPermissions(db_name));
}

FineGrainedAccessPermissions User::GetFineGrainedAccessEdgeTypePermissions(
    std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return FineGrainedAccessPermissions{};
  }

  return Merge(GetUserFineGrainedAccessEdgeTypePermissions(db_name),
               GetRoleFineGrainedAccessEdgeTypePermissions(db_name));
}

FineGrainedAccessPermissions User::GetUserFineGrainedAccessEdgeTypePermissions(
    std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return FineGrainedAccessPermissions{};
  }

  if (db_name && !HasAccess(*db_name)) return FineGrainedAccessPermissions{};  // Users+role level access check
  return fine_grained_access_handler_.edge_type_permissions();
}

FineGrainedAccessPermissions User::GetUserFineGrainedAccessLabelPermissions(
    std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return FineGrainedAccessPermissions{};
  }

  if (db_name && !HasAccess(*db_name)) return FineGrainedAccessPermissions{};  // Users+role level access check
  return fine_grained_access_handler_.label_permissions();
}

FineGrainedAccessPermissions User::GetRoleFineGrainedAccessEdgeTypePermissions(
    std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return FineGrainedAccessPermissions{};
  }

  if (db_name && !HasAccess(*db_name)) return FineGrainedAccessPermissions{};  // Users+role level access check
  FineGrainedAccessPermissions combined_permissions{};
  for (const auto &role : roles_) {
    // If db_name is provided, only include roles that grant access to that database
    if (!db_name || role.HasAccess(*db_name)) {  // Role level access check
      combined_permissions = Merge(combined_permissions, role.fine_grained_access_handler().edge_type_permissions());
    }
  }
  return combined_permissions;
}

FineGrainedAccessPermissions User::GetRoleFineGrainedAccessLabelPermissions(
    std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return FineGrainedAccessPermissions{};
  }

  if (db_name && !HasAccess(*db_name)) return FineGrainedAccessPermissions{};  // Users+role level access check
  FineGrainedAccessPermissions combined_permissions{};
  for (const auto &role : roles_) {
    // If db_name is provided, only include roles that grant access to that database
    if (!db_name || role.HasAccess(*db_name)) {  // Role level access check
      combined_permissions = Merge(combined_permissions, role.fine_grained_access_handler().label_permissions());
    }
  }
  return combined_permissions;
}

PropertyAccessPermissions User::GetPropertyLabelPermissions(std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return PropertyAccessPermissions{};
  }
  if (db_name && !HasAccess(*db_name)) return PropertyAccessPermissions{};

  // Each role merges into the result in turn: a weak deny's overrides are tracked per merge, so merging
  // the roles first would change which grants override the user's weak denies.
  auto result = property_access_handler_.label_properties();
  for (auto const &role : roles_) {
    if (!db_name || role.HasAccess(*db_name)) {
      result = Merge(result, role.property_access_handler().label_properties());
    }
  }
  return result;
}

PropertyAccessPermissions User::GetUserPropertyLabelPermissions(std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return PropertyAccessPermissions{};
  }
  if (db_name && !HasAccess(*db_name)) return PropertyAccessPermissions{};
  return property_access_handler_.label_properties();
}

PropertyAccessPermissions User::GetPropertyEdgeTypePermissions(std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return PropertyAccessPermissions{};
  }
  if (db_name && !HasAccess(*db_name)) return PropertyAccessPermissions{};

  auto result = property_access_handler_.edge_type_properties();
  for (auto const &role : roles_) {
    if (!db_name || role.HasAccess(*db_name)) {
      result = Merge(result, role.property_access_handler().edge_type_properties());
    }
  }
  return result;
}

PropertyAccessPermissions User::GetUserPropertyEdgeTypePermissions(std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return PropertyAccessPermissions{};
  }
  if (db_name && !HasAccess(*db_name)) return PropertyAccessPermissions{};
  return property_access_handler_.edge_type_properties();
}

PropertyAccessPermissions User::GetRolePropertyLabelPermissions(std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return PropertyAccessPermissions{};
  }
  if (db_name && !HasAccess(*db_name)) return PropertyAccessPermissions{};
  PropertyAccessPermissions result;
  for (auto const &role : roles_) {
    if (!db_name || role.HasAccess(*db_name)) {
      result = Merge(result, role.property_access_handler().label_properties());
    }
  }
  return result;
}

PropertyAccessPermissions User::GetRolePropertyEdgeTypePermissions(std::optional<std::string_view> db_name) const {
  if (!memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return PropertyAccessPermissions{};
  }
  if (db_name && !HasAccess(*db_name)) return PropertyAccessPermissions{};
  PropertyAccessPermissions result;
  for (auto const &role : roles_) {
    if (!db_name || role.HasAccess(*db_name)) {
      result = Merge(result, role.property_access_handler().edge_type_properties());
    }
  }
  return result;
}
#endif

#ifdef MG_ENTERPRISE
#endif

nlohmann::json User::Serialize() const {
  // NOTE: Role and Profile are stored as links to the role and profile lists.
  nlohmann::json data = nlohmann::json::object();
  data[kVersion] = kCurrentEntityVersion;
  data[kUsername] = username_;
  data[kUUID] = uuid_;
  if (password_hash_) {
    data[kPasswordHash] = *password_hash_;
  } else {
    data[kPasswordHash] = nullptr;
  }
  data[kPermissions] = permissions_.Serialize();
#ifdef MG_ENTERPRISE
  data[kFineGrainedPermissions] = fine_grained_access_handler_.Serialize();
  data[kPropertyAccessPermissions] = property_access_handler_.Serialize();
  data[kDatabases] = database_access_.Serialize();
  data[kUserImp] = user_impersonation_;
#endif
  // The role shouldn't be serialized here, it is stored as a foreign key.
  return data;
}

User User::Deserialize(const nlohmann::json &data) {
  if (!data.is_object()) {
    throw AuthException("Couldn't load user data!");
  }
  auto username_it = data.find(kUsername);
  auto hash_it = data.find(kPasswordHash);
  auto permissions_it = data.find(kPermissions);
  if (username_it == data.end() || hash_it == data.end() || permissions_it == data.end()) {
    throw AuthException("Couldn't load user data!");
  }
  if (!username_it->is_string() || !(hash_it->is_object() || hash_it->is_null()) || !permissions_it->is_object()) {
    throw AuthException("Couldn't load user data!");
  }

  // If UUID is not present, default to an auto-generated one
  utils::UUID uuid{};
  auto uuid_it = data.find(kUUID);
  if (uuid_it != data.end() && uuid_it->is_array()) uuid = *uuid_it;

  std::optional<HashedPassword> password_hash{};
  if (hash_it->is_object()) {
    try {
      password_hash = hash_it->get<HashedPassword>();
    } catch (const nlohmann::detail::exception & /* unused */) {
      throw AuthException("Failed to read user's password hash.");
    }
  }

  auto permissions = Permissions::Deserialize(*permissions_it);

#ifdef MG_ENTERPRISE
  // Set initially to default database access; overwrite if access present in the json
  Databases db_access;
  auto db_access_it = data.find(kDatabases);
  if (db_access_it != data.end() && db_access_it->is_structured()) {
    db_access = Databases::Deserialize(*db_access_it);
  } else {
    spdlog::warn("User without specified database access. Given access to the default database.");
  }

  // We can have an empty fine_grained if the user was created without a valid license
  FineGrainedAccessHandler fine_grained_access_handler{};
  auto fine_grainged_access_it = data.find(kFineGrainedPermissions);
  if (fine_grainged_access_it != data.end() && fine_grainged_access_it->is_object()) {
    fine_grained_access_handler = FineGrainedAccessHandler::Deserialize(*fine_grainged_access_it);
  } else {
    spdlog::warn("User without fine grained access. Defaulting to none.");
  }

  std::optional<UserImpersonation> usr_imp = std::nullopt;
  auto imp_data = data.find(kUserImp);
  if (imp_data != data.end()) {
    usr_imp = imp_data->get<std::optional<UserImpersonation>>();
  } else {
    spdlog::warn("User without impersonation information; defaulting to no impersonation ability.");
  }

  PropertyAccessHandler property_access_handler{};
  auto property_it = data.find(kPropertyAccessPermissions);
  if (property_it != data.end() && property_it->is_object()) {
    property_access_handler = PropertyAccessHandler::Deserialize(*property_it);
  } else {
    MigratePropertyAccessDefaults(property_access_handler);
  }

  auto user = User{*username_it,
                   std::move(password_hash),
                   permissions,
                   std::move(fine_grained_access_handler),
                   std::move(db_access),
                   uuid,
                   std::move(usr_imp),
                   std::move(property_access_handler)};
  return user;
#else
  return {*username_it, std::move(password_hash), permissions, uuid};
#endif
}

bool operator==(const User &first, const User &second) {
#ifdef MG_ENTERPRISE
  if (memgraph::license::global_license_checker.IsEnterpriseValidFast()) {
    return first.username_ == second.username_ && first.password_hash_ == second.password_hash_ &&
           first.permissions_ == second.permissions_ && first.roles_ == second.roles_ &&
           first.fine_grained_access_handler_ == second.fine_grained_access_handler_ &&
           first.property_access_handler_ == second.property_access_handler_;
  }
#endif
  return first.username_ == second.username_ && first.password_hash_ == second.password_hash_ &&
         first.permissions_ == second.permissions_ && first.roles_ == second.roles_;
}

#ifdef MG_ENTERPRISE
// Overrides any pervious granted or denied sets
void UserImpersonation::GrantAll() {
  // Remove any denied users
  denied_.clear();
  // Set granted to all
  granted_ = GrantAllUsers{};
}

// Overrides the previous granted set, but not the denied set
void UserImpersonation::Grant(const std::vector<User> &users) {
  granted_ = std::set<UserId>{};
  for (const auto &user : users) {
    grant_one(user);
  }
}

// Overrides the previous denied set, but not the granted set
void UserImpersonation::Deny(const std::vector<User> &users) {
  denied_.clear();
  for (const auto &user : users) {
    deny_one(user);
  }
}

bool UserImpersonation::CanImpersonate(const User &user) const { return !IsDenied(user) && IsGranted(user); }

bool UserImpersonation::IsDenied(const User &user) const {
  const std::string_view username = user.username();
  // Check denied
  //  check if username is denied
  //    check if uuid is the same
  //      yes -> return true
  //      no -> remove user from the list and return false
  auto user_denied = find_denied(username);
  if (user_denied) {
    if ((*user_denied)->uuid == user.uuid()) return true;
    erase_denied(*user_denied);  // Stale user; remove
  }
  return false;
}

bool UserImpersonation::IsGranted(const User &user) const {
  const std::string_view username = user.username();
  // Check grant
  //  all -> return true
  //  check if username is in the list
  //    check if uuid is the same
  //      yes -> return true
  //      no -> remove user from the list and proceed
  if (grants_all()) return true;
  auto user_granted = find_granted(username);
  if (user_granted) {
    if ((*user_granted)->uuid == user.uuid()) return true;
    erase_granted(*user_granted);  // Stale user; remove
  }
  return false;
}

void UserImpersonation::grant_one(const User &user) {
  // Check if user is denied
  //  update denied_
  auto denied_user = find_denied(user.username());
  if (denied_user) {
    erase_denied(*denied_user);  // Stale user; remove
  }

  // Check if all are granted
  //  yes -> return
  //  no
  //    check if current username is in the list
  //      no -> add
  //      yes -> remove old one and add the current one
  if (grants_all()) return;
  auto granted_user = find_granted(user.username());
  if (granted_user) {
    if ((*granted_user)->uuid == user.uuid()) return;
    erase_granted(*granted_user);  // Stale user; remove
  }
  emplace_granted(user.username(), user.uuid());
}

void UserImpersonation::deny_one(const User &user) {
  // Check granted
  //  all -> skip
  //  check if user is granted
  //    remove irelevent of the uuid
  if (!grants_all()) {
    auto granted_user = find_granted(user.username());
    if (granted_user) {
      // remove user irrelevant of the uuid
      erase_granted(*granted_user);  // Stale user; remove
    }
  }

  // Check denied
  //  check if user is in the list
  //    no -> add
  //    yes
  //      check if uuids match
  //        no -> remove and add
  //        yes -> return
  auto denied_user = find_denied(user.username());
  if (denied_user) {
    if ((*denied_user)->uuid == user.uuid()) return;
    erase_denied(*denied_user);  // Stale user; remove
  }
  denied_.emplace(user.username(), user.uuid());
}

void to_json(nlohmann::json &data, const UserImpersonation::UserId &uid) {
  data = nlohmann::json::object({{kUserImpId, uid.uuid}, {kUserImpName, uid.name}});
}

void from_json(const nlohmann::json &data, UserImpersonation::UserId &uid) {
  uid = {data.at(kUserImpName), data.at(kUserImpId)};
}

void to_json(nlohmann::json &data, const UserImpersonation::GrantAllUsers & /* unused */) {
  data = nlohmann::json::object();
}

void from_json(const nlohmann::json &data, UserImpersonation::GrantAllUsers & /* unused */) {
  // Empty struct
}

// Empty object = all users
// Empty array = no users
// Array of objects = specific users
void to_json(nlohmann::json &data, const UserImpersonation &usr_imp) {
  data = nlohmann::json::object();

  std::visit(utils::Overloaded{[&](std::set<UserImpersonation::UserId> granted) {
                                 auto res = nlohmann::json::array();
                                 for (const auto &uid : granted) {
                                   res.push_back({{kUserImpId, uid.uuid}, {kUserImpName, uid.name}});
                                 }
                                 // Empty array if no granted users
                                 data[kUserImpGranted] = std::move(res);
                               },
                               [&](UserImpersonation::GrantAllUsers obj) { data[kUserImpGranted] = obj; }},
             usr_imp.granted_);

  auto res = nlohmann::json::array();
  for (const auto &uid : usr_imp.denied_) {
    res.emplace_back(uid);
  }
  data[kUserImpDenied] = std::move(res);
}

void from_json(const nlohmann::json &data, UserImpersonation &usr_imp) {
  if (!data.is_object()) {
    throw AuthException("Couldn't load user impersonation data!");
  }
  auto grants_it = data.find(kUserImpGranted);
  auto denied_it = data.find(kUserImpDenied);
  if (grants_it == data.end() || denied_it == data.end()) {
    throw AuthException("Couldn't load user impersonation data!");
  }

  UserImpersonation::GrantedUsers granted;
  if (grants_it->is_array()) {
    try {
      granted = {grants_it->get<std::set<UserImpersonation::UserId>>()};
    } catch (nlohmann::detail::exception & /* unused */) {
      throw AuthException("Couldn't load user impersonation data!");
    }
  } else if (grants_it->is_object()) {
    granted = UserImpersonation::GrantAllUsers{};
  } else {
    throw AuthException("Couldn't load user impersonation data!");
  }

  UserImpersonation::DeniedUsers denied{};
  if (!denied_it->is_array()) {
    throw AuthException("Couldn't load user impersonation data!");
  }
  try {
    denied = *denied_it;
  } catch (nlohmann::detail::exception & /* unused */) {
    throw AuthException("Couldn't load user impersonation data!");
  }

  usr_imp = {std::move(granted), std::move(denied)};
}

FineGrainedAccessPermissions Roles::GetFineGrainedAccessLabelPermissions(
    std::optional<std::string_view> db_name) const {
  FineGrainedAccessPermissions combined_permissions;
  for (const auto &role : roles_) {
    if (!db_name || role.HasAccess(*db_name)) {
      combined_permissions = Merge(combined_permissions, role.fine_grained_access_handler().label_permissions());
    }
  }
  return combined_permissions;
}

FineGrainedAccessPermissions Roles::GetFineGrainedAccessEdgeTypePermissions(
    std::optional<std::string_view> db_name) const {
  FineGrainedAccessPermissions combined_permissions;
  for (const auto &role : roles_) {
    if (!db_name || role.HasAccess(*db_name)) {
      combined_permissions = Merge(combined_permissions, role.fine_grained_access_handler().edge_type_permissions());
    }
  }
  return combined_permissions;
}

PropertyAccessPermissions Roles::GetPropertyLabelPermissions(std::optional<std::string_view> db_name) const {
  PropertyAccessPermissions combined;
  for (auto const &role : roles_) {
    if (!db_name || role.HasAccess(*db_name)) {
      combined = Merge(combined, role.property_access_handler().label_properties());
    }
  }
  return combined;
}

PropertyAccessPermissions Roles::GetPropertyEdgeTypePermissions(std::optional<std::string_view> db_name) const {
  PropertyAccessPermissions combined;
  for (auto const &role : roles_) {
    if (!db_name || role.HasAccess(*db_name)) {
      combined = Merge(combined, role.property_access_handler().edge_type_properties());
    }
  }
  return combined;
}
#endif  // MG_ENTERPRISE

namespace {
// Deduce the auth version from its shape. Returns nullopt if the format is
// unrecognised (which will happen for community users without any fine-grained
// permissions.)
std::optional<int> DeduceVersion(nlohmann::json const &data) {
  if (auto it = data.find(kVersion); it != data.end() && it->is_number_integer()) {
    return it->get<int>();
  }
  // Check both old and new key names for the fine-grained permissions block.
  // 3.9 uses kFineGrainedAccessHandler but with V3-style content (V3
  // bitmasks + permissions array); true V2 (pre-3.8) also uses that key but
  // with V2-style enum values and no permissions array. We must inspect the
  // sub-objects to distinguish them.
  for (auto const &fg_key : {kFineGrainedPermissions, kFineGrainedAccessHandler}) {
    if (auto fg = data.find(fg_key); fg != data.end() && fg->is_object()) {
      for (auto const &key : {kLabelPermissions, kEdgeTypePermissions}) {
        if (auto sub = fg->find(key); sub != fg->end() && sub->is_object()) {
          if (sub->contains(kGlobalGrants)) return 4;
          if (sub->contains("global_permission") && sub->contains("permissions") && (*sub)["permissions"].is_array())
            return 3;
          if (sub->contains("global_permission")) return 2;
        }
      }
      if (std::string_view{fg_key} == kFineGrainedAccessHandler) return 2;
    }
  }
  return std::nullopt;
}

// V2 → V3: rename fine_grained_access_handler to fine_grained_permissions,
//           convert global_permission values from V2 enum to V3 bitmask,
//           add empty permissions array per sub-object.
void MigrateV2ToV3(nlohmann::json &data) {
  // Guaranteed to exist as its presence and type is what identified this as V2
  auto fg_it = data.find(kFineGrainedAccessHandler);

  constexpr uint64_t kV2Read = 1;
  constexpr uint64_t kV2Update = 3;
  constexpr uint64_t kV2CreateDelete = 7;
  constexpr uint64_t kV3Read = 1;
  constexpr uint64_t kV3Update = 2;
  constexpr uint64_t kV3Create = 8;
  constexpr uint64_t kV3Delete = 16;

  auto const convert_v2_to_v3 = [](uint64_t v2_perm) -> uint64_t {
    switch (v2_perm) {
      case kV2Read:
        return kV3Read;
      case kV2Update:
        return kV3Update | kV3Read;
      case kV2CreateDelete:
        return kV3Create | kV3Delete | kV3Update | kV3Read;
      default:
        return 0;
    }
  };

  for (auto const &perm_type : {kLabelPermissions, kEdgeTypePermissions}) {
    auto perm_it = fg_it->find(perm_type);
    if (perm_it != fg_it->end() && perm_it->is_object()) {
      auto global_it = perm_it->find("global_permission");
      if (global_it != perm_it->end() && global_it->is_number_integer()) {
        auto const v2_perm = global_it->get<int64_t>();
        if (v2_perm >= 0) {
          *global_it = convert_v2_to_v3(static_cast<uint64_t>(v2_perm));
        }
      }
      if (!perm_it->contains("permissions") || !(*perm_it)["permissions"].is_array()) {
        (*perm_it)["permissions"] = nlohmann::json::array();
      }
    }
  }

  data[kFineGrainedPermissions] = std::move(*fg_it);
  data.erase(kFineGrainedAccessHandler);
}

// V3 → V4: split global_permission into global_grants/global_denies,
//           add denied field to per-entity rules,
//           expand UPDATE bit for labels.
void MigrateV3ToV4(nlohmann::json &data) {
  // Handle V3 content stored under the old key name (pre-3.8 transitional)
  if (data.contains(kFineGrainedAccessHandler) && !data.contains(kFineGrainedPermissions)) {
    data[kFineGrainedPermissions] = std::move(data[kFineGrainedAccessHandler]);
    data.erase(kFineGrainedAccessHandler);
  }

  // Guaranteed to exist as its presence and type is what identified this as V3
  auto fg_it = data.find(kFineGrainedPermissions);

  auto const migrate_label_permissions = [](uint64_t v3_perm) -> uint64_t {
    constexpr auto kUpdate = std::to_underlying(FineGrainedPermission::SET_PROPERTY);  // Old UPDATE bit, same position
    uint64_t result = v3_perm;
    if (result & kUpdate) {
      result = (result & ~kUpdate) |
               std::to_underlying(FineGrainedPermission::SET_LABEL | FineGrainedPermission::REMOVE_LABEL |
                                  FineGrainedPermission::SET_PROPERTY | FineGrainedPermission::DELETE_EDGE |
                                  FineGrainedPermission::CREATE_EDGE);
    }
    return result;
  };

  for (auto const &perm_type : {kLabelPermissions, kEdgeTypePermissions}) {
    bool const is_label = std::string_view{perm_type} == kLabelPermissions;
    auto perm_it = fg_it->find(perm_type);
    if (perm_it == fg_it->end() || !perm_it->is_object()) continue;
    auto &perm_data = *perm_it;

    auto global_it = perm_data.find("global_permission");
    if (global_it != perm_data.end() && global_it->is_number_integer()) {
      auto const old_perm = global_it->get<int64_t>();
      if (old_perm == 0) {
        perm_data[kGlobalGrants] = -1;
        perm_data[kGlobalDenies] = std::to_underlying(is_label ? kAllLabelPermissions : kAllEdgeTypePermissions);
      } else if (old_perm == -1) {
        perm_data[kGlobalGrants] = -1;
        perm_data[kGlobalDenies] = -1;
      } else {
        auto new_perm = static_cast<uint64_t>(old_perm);
        if (is_label) new_perm = migrate_label_permissions(new_perm);
        perm_data[kGlobalGrants] = new_perm;
        perm_data[kGlobalDenies] = -1;
      }
      perm_data.erase("global_permission");
    }

    auto perms_it = perm_data.find("permissions");
    if (perms_it == perm_data.end() || !perms_it->is_array()) continue;

    nlohmann::json new_permissions = nlohmann::json::array();
    for (auto const &old_rule : *perms_it) {
      nlohmann::json new_rule;
      new_rule[kSymbols] = old_rule.value(kSymbols, nlohmann::json::array());
      new_rule[kMatching] = old_rule.value(kMatching, "ANY");

      auto const granted = old_rule.value(kGranted, int64_t{0});
      if (granted == 0) {
        new_rule[kGranted] = 0;
        new_rule[kDenied] = std::to_underlying(is_label ? kAllLabelPermissions : kAllEdgeTypePermissions);
      } else {
        auto new_granted = static_cast<uint64_t>(granted);
        if (is_label) new_granted = migrate_label_permissions(new_granted);
        new_rule[kGranted] = new_granted;
        new_rule[kDenied] = 0;
      }
      new_permissions.push_back(std::move(new_rule));
    }
    perm_data["permissions"] = std::move(new_permissions);
  }
}
}  // namespace

void MigrateAuthJson(nlohmann::json &data) {
  if (!data.is_object()) return;

  auto version = DeduceVersion(data);
  if (!version.has_value() || version == kCurrentEntityVersion) {
    if (!data.contains(kVersion)) data[kVersion] = kCurrentEntityVersion;
    return;
  }

  if (*version > kCurrentEntityVersion) {
    spdlog::warn("Auth entity has version {} which is newer than the current version {}; leaving unmodified",
                 *version,
                 kCurrentEntityVersion);
    return;
  }

  if (version == 2) {
    MigrateV2ToV3(data);
    version = 3;
  }

  if (version == 3) {
    MigrateV3ToV4(data);
  }

  data[kVersion] = kCurrentEntityVersion;
}

}  // namespace memgraph::auth
