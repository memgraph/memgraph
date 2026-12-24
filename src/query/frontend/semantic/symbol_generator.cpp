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

// Copyright 2017 Memgraph
//
// Created by Teon Banek on 24-03-2017

#include "query/frontend/semantic/symbol_generator.hpp"

#include <algorithm>
#include <map>
#include <optional>
#include <ranges>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <variant>
#include <vector>

#include "exceptions.hpp"
#include "query/frontend/ast/ast.hpp"
#include "query/frontend/ast/ast_visitor.hpp"
#include "utils/logging.hpp"

namespace memgraph::query {

namespace {
std::unordered_map<std::string, Identifier *> GeneratePredefinedIdentifierMap(
    const std::vector<Identifier *> &predefined_identifiers) {
  std::unordered_map<std::string, Identifier *> identifier_map;
  for (const auto &identifier : predefined_identifiers) {
    identifier_map.emplace(identifier->name_, identifier);
  }

  return identifier_map;
}
}  // namespace

SymbolGenerator::SymbolGenerator(SymbolTable *symbol_table, const std::vector<Identifier *> &predefined_identifiers)
    : symbol_table_(symbol_table),
      predefined_identifiers_{GeneratePredefinedIdentifierMap(predefined_identifiers)},
      scopes_(1, Scope()),
      global_scope_(Scope()) {}

std::optional<Symbol> SymbolGenerator::FindSymbolInScope(const std::string &name, const Scope &scope,
                                                         Symbol::Type type) {
  if (auto it = scope.symbols.find(name); it != scope.symbols.end()) {
    const auto &symbol = it->second;
    // Unless we have `ANY` type, check that types match.
    if (type != Symbol::Type::ANY && symbol.type() != Symbol::Type::ANY && type != symbol.type()) {
      throw TypeMismatchError(name, Symbol::TypeToString(symbol.type()), Symbol::TypeToString(type));
    }
    return symbol;
  }
  return std::nullopt;
}

auto SymbolGenerator::CreateSymbol(const std::string &name, bool user_declared, Symbol::Type type, int token_position) {
  auto const &symbol = symbol_table_->CreateSymbol(name, user_declared, type, token_position);
  scopes_.back().symbols[name] = symbol;
  return symbol;
}

void SymbolGenerator::RecordSubqueryReference(const Symbol &symbol) {
  for (auto &subquery : open_subqueries_) {
    subquery.referenced.insert(symbol);
  }
  if (!list_element_symbols_in_scope_.contains(symbol)) return;
  // The outermost comprehension opened after the element. It runs once per row, unless a subquery body holds it.
  auto const comprehension = std::ranges::upper_bound(open_comprehension_first_positions_, symbol.position());
  if (comprehension == open_comprehension_first_positions_.end()) return;
  auto const runs_per_element = std::ranges::any_of(open_subqueries_, [&](auto const &body) {
    return symbol.position() < body.first_own_position && body.first_own_position <= *comprehension;
  });
  if (!runs_per_element) {
    throw SemanticException(
        "A pattern comprehension cannot yet read '{}', which an enclosing list expression binds once per element.",
        symbol.name());
  }
}

auto SymbolGenerator::CreateAnonymousSymbol() { return symbol_table_->CreateAnonymousSymbol(); }

// TODO: When is fetching from previous scopes ok?
auto SymbolGenerator::GetOrCreateSymbol(const std::string &name, bool user_declared, Symbol::Type type) {
  // NOLINTNEXTLINE
  for (auto scope = scopes_.rbegin(); scope != scopes_.rend(); ++scope) {
    if (auto maybe_symbol = FindSymbolInScope(name, *scope, type); maybe_symbol) {
      return *maybe_symbol;
    }
  }
  return CreateSymbol(name, user_declared, type);
}

auto SymbolGenerator::TypeProjectedBy(NamedExpression const &named_expr) const -> Symbol::Type {
  auto const *identifier = utils::Downcast<Identifier>(named_expr.expression_);
  if (identifier == nullptr || identifier->symbol_pos_ < 0) return Symbol::Type::ANY;
  return symbol_table_->at(*identifier).type();
}

void SymbolGenerator::VisitReturnBody(ReturnBody &body, Where *where) {
  for (auto &expr : body.named_expressions) {
    expr->Accept(*this);
  }
  // Note: We use scope_idx instead of references because pattern comprehensions
  // in expressions push/pop scopes, which can cause vector reallocation and
  // invalidate references. Indices remain valid across reallocation.
  auto const scope_idx = scopes_.size() - 1;

  std::vector<Symbol> user_symbols;
  if (body.all_identifiers) {
    // Carry over user symbols because '*' appeared.
    for (const auto &sym_pair : scopes_[scope_idx].symbols) {
      if (!sym_pair.second.user_declared()) {
        continue;
      }
      user_symbols.emplace_back(sym_pair.second);
    }
    if (scopes_[scope_idx].in_return && user_symbols.empty()) {
      throw SemanticException("There are no variables in scope to use for '*'.");
    }
  }
  // WITH/RETURN clause removes declarations of all the previous variables and
  // declares only those established through named expressions. New declarations
  // must not be visible inside named expressions themselves.
  bool removed_old_names = false;
  if ((!where && body.order_by.empty()) || scopes_[scope_idx].has_aggregation) {
    // WHERE and ORDER BY need to see both the old and new symbols, unless we
    // have an aggregation. Therefore, we can clear the symbols immediately if
    // there is neither ORDER BY nor WHERE, or we have an aggregation.
    scopes_[scope_idx].symbols.clear();
    removed_old_names = true;
  }
  // Create symbols for named expressions.
  std::unordered_set<std::string> new_names;
  for (const auto &user_sym : user_symbols) {
    new_names.insert(user_sym.name());
    scopes_[scope_idx].symbols[user_sym.name()] = user_sym;
  }
  for (auto &named_expr : body.named_expressions) {
    const auto &name = named_expr->name_;
    if (!new_names.insert(name).second) {
      throw SemanticException("Multiple results with the same name '{}' are not allowed.", name);
    }
    named_expr->MapTo(CreateSymbol(name, true, TypeProjectedBy(*named_expr), named_expr->token_position_));
  }
  // Scoped `CALL (v1, v2, ...) { ... }` imports survive WITH/RETURN narrowing
  // inside the subquery body. Re-inject any that weren't explicitly redeclared
  // by a named expression, and mark them as "new" so the cleanup step keeps
  // them.
  for (const auto &[name, symbol] : scopes_[scope_idx].call_subquery_imports) {
    if (new_names.insert(name).second) {
      scopes_[scope_idx].symbols[name] = symbol;
    }
  }
  scopes_[scope_idx].in_order_by = true;
  for (const auto &order_pair : body.order_by) {
    order_pair.expression->Accept(*this);
  }
  scopes_[scope_idx].in_order_by = false;
  if (body.skip) {
    scopes_[scope_idx].in_skip = true;
    body.skip->Accept(*this);
    scopes_[scope_idx].in_skip = false;
  }
  if (body.limit) {
    scopes_[scope_idx].in_limit = true;
    body.limit->Accept(*this);
    scopes_[scope_idx].in_limit = false;
  }
  if (where) where->Accept(*this);
  if (!removed_old_names) {
    // We have an ORDER BY or WHERE, but no aggregation, which means we didn't
    // clear the old symbols, so do it now. We cannot just call clear, because
    // we've added new symbols.
    auto &symbols = scopes_[scope_idx].symbols;
    for (auto sym_it = symbols.begin(); sym_it != symbols.end();) {
      if (!new_names.contains(sym_it->first)) {
        sym_it = symbols.erase(sym_it);
      } else {
        ++sym_it;
      }
    }
  }
  scopes_[scope_idx].has_aggregation = false;
}

// CypherQuery

bool SymbolGenerator::PreVisit(CypherQuery &cypher_query) {
  bool const has_commit_frequency = !!cypher_query.pre_query_directives_.commit_frequency_;

  if (global_scope_.has_periodic_commit && has_commit_frequency) {
    throw SemanticException("You can specify periodic commit only once during a query!");
  }

  if (has_commit_frequency) {
    global_scope_.has_periodic_commit = true;
  }

  return true;
}

// Query

bool SymbolGenerator::PreVisit(SingleQuery &) {
  auto &scope = scopes_.back();

  scope.prev_return_names = scope.curr_return_names;
  scope.curr_return_names.clear();
  return true;
}

// Union

bool SymbolGenerator::PreVisit(CypherUnion &) {
  auto const &prev_scope = scopes_.back();

  auto next_scope = Scope();
  next_scope.curr_return_names = prev_scope.curr_return_names;
  // Preserve subquery context flags so that proper scoping is enforced in UNION branches.
  // Without this, subsequent UNION branches incorrectly access outer scope symbols directly
  // instead of requiring explicit WITH imports.
  // Currently only CALL and EXISTS subqueries can contain complete queries with UNION.
  next_scope.in_call_subquery = prev_scope.in_call_subquery;
  next_scope.in_subquery_body = prev_scope.in_subquery_body;
  next_scope.call_subquery_base = prev_scope.call_subquery_base;
  // Carry over explicit `CALL (v1, v2) { ... }` imports so each UNION branch
  // within the subquery still sees the imported variables.
  next_scope.call_subquery_imports = prev_scope.call_subquery_imports;
  for (const auto &[name, symbol] : next_scope.call_subquery_imports) {
    next_scope.symbols[name] = symbol;
  }

  scopes_.pop_back();
  scopes_.push_back(std::move(next_scope));

  return true;
}

bool SymbolGenerator::PostVisit(CypherUnion &cypher_union) {
  auto &scope = scopes_.back();

  if (scope.prev_return_names != scope.curr_return_names) {
    throw SemanticException("All subqueries in an UNION must have the same column names.");
  }

  // The union's columns are the user's RETURN names, so a later `*` sees them. A column named like a scoped CALL
  // import stays a column, so a distinct UNION keys on it, but is hidden: after the CALL that name is the import.
  for (const auto &name : scope.curr_return_names) {
    auto symbol = CreateSymbol(name, !scope.call_subquery_imports.contains(name));
    cypher_union.union_symbols_.push_back(symbol);
  }

  return true;
}

// Clauses

bool SymbolGenerator::PreVisit(Create &) {
  scopes_.back().in_create = true;
  // Always empty: siblings run in sequence and PostVisit clears, and a CREATE cannot nest.
  DMG_ASSERT(written_pattern_symbols_.empty(), "a CREATE or MERGE pattern left its declared symbols behind");
  return true;
}

bool SymbolGenerator::PostVisit(Create &) {
  scopes_.back().in_create = false;
  // A later clause reads these through a frame slot that is written by then, so it must not be rejected.
  written_pattern_symbols_.clear();
  return true;
}

bool SymbolGenerator::PreVisit(CallProcedure &call_proc) {
  for (auto *expr : call_proc.arguments_) {
    expr->Accept(*this);
  }
  return false;
}

bool SymbolGenerator::PostVisit(CallProcedure &call_proc) {
  for (auto *ident : call_proc.result_identifiers_) {
    if (HasSymbol(ident->name_)) {
      throw RedeclareVariableError(ident->name_);
    }
    ident->MapTo(CreateSymbol(ident->name_, true));
  }
  if (call_proc.where_) {
    call_proc.where_->Accept(*this);
  }
  return true;
}

bool SymbolGenerator::PreVisit(CallSubquery &call_sub) {
  Scope new_scope{.in_call_subquery = true};
  // The scope about to be pushed is the subquery's outermost one; names below it need an explicit import.
  new_scope.call_subquery_base = scopes_.size();

  if (call_sub.has_variable_scope_) {
    // `CALL (...) { ... }`: resolve imports against the current outer scope
    auto const &outer_scope = scopes_.back();
    if (call_sub.all_variables_scoped_) {
      // `CALL (*) { ... }`: import every user-declared variable currently in scope
      for (const auto &[name, symbol] : outer_scope.symbols) {
        if (!symbol.user_declared()) continue;
        new_scope.symbols[name] = symbol;
        new_scope.call_subquery_imports[name] = symbol;
      }
    } else {
      // For `CALL (v1, v2, ...) { ... }`, `ne->expression_` is the outer
      // identifier we resolve against the enclosing scope, and `ne->name_`
      // is the same name bound into the subquery scope
      for (auto *ne : call_sub.scoped_variables_) {
        auto *ident = utils::Downcast<Identifier>(ne->expression_);
        auto found = FindSymbolInScope(ident->name_, outer_scope, Symbol::Type::ANY);
        if (!found) {
          throw UnboundVariableError(ident->name_);
        }
        ident->MapTo(*found);
        new_scope.symbols[ne->name_] = *found;
        new_scope.call_subquery_imports[ne->name_] = *found;
      }
    }
  }

  scopes_.emplace_back(std::move(new_scope));
  return true;
}

bool SymbolGenerator::PostVisit(CallSubquery & /*call_sub*/) {
  // no need to set the flag to true as we are popping the scope
  auto subquery_scope = scopes_.back();
  scopes_.pop_back();
  auto &main_query_scope = scopes_.back();

  if (!subquery_scope.has_return) {
    return true;
  }

  // Drop scoped `CALL (v1, v2, ...)` imports from the merge — they already
  // exist in the outer scope (that's where they came from). Without this,
  // every import would collide with itself in the outer scope check below.
  for (const auto &[name, _] : subquery_scope.call_subquery_imports) {
    subquery_scope.symbols.erase(name);
  }

  // append symbols returned in from subquery to outer scope
  for (const auto &[symbol_name, symbol] : subquery_scope.symbols) {
    if (main_query_scope.symbols.contains(symbol_name)) {
      throw SemanticException("Variable '{}' in subquery already declared in outer scope!", symbol_name);
    }

    main_query_scope.symbols[symbol_name] = symbol;
  }

  return true;
}

namespace {

/// The columns a body's RETURN writes. `all` also holds every import, which each RETURN re-injects; `*` writes none.
std::unordered_set<std::string> WrittenColumns(const CypherQuery &query, const std::unordered_set<std::string> &all,
                                               const std::map<std::string, Symbol> &imports) {
  const auto *last = query.single_query_->clauses_.back();
  if (const auto *nested = utils::Downcast<const ConditionalBranches>(last)) {
    return WrittenColumns(*nested->branches_.front().body, all, imports);
  }
  const auto *ret = utils::Downcast<const Return>(last);
  if (!ret) return all;
  if (ret->body_.all_identifiers) {
    return all | std::views::filter([&](const auto &name) { return !imports.contains(name); }) |
           std::ranges::to<std::unordered_set<std::string>>();
  }
  return ret->body_.named_expressions | std::views::transform([](const auto *expr) { return expr->name_; }) |
         std::ranges::to<std::unordered_set<std::string>>();
}

}  // namespace

bool SymbolGenerator::PreVisit(ConditionalBranches &branches) {
  // A trigger that is not cacheable analyses the same AST again on every firing.
  branches.output_symbols_.clear();
  // The predicates, and each branch, get a scope of their own above the CALL body's, which holds the imports, so
  // nothing they bind reaches the CALL body, and no branch sees another's variables, as no UNION part does.
  // Scopes are re-read by index: a body can push scopes and reallocate the stack.
  auto const call_scope = scopes_.size() - 1;
  auto const push_imports_scope = [&] {
    auto const &outer = scopes_[call_scope];
    scopes_.push_back(Scope{.in_subquery_body = outer.in_subquery_body,
                            .in_call_subquery = outer.in_call_subquery,
                            .symbols = outer.call_subquery_imports,
                            .call_subquery_imports = outer.call_subquery_imports,
                            .call_subquery_base = outer.call_subquery_base});
  };

  // Each predicate is a `Where`, so it gets the WHERE rules.
  push_imports_scope();
  for (auto const &branch : branches.branches_) {
    if (branch.predicate) branch.predicate->Accept(*this);
  }
  scopes_.pop_back();

  // The parser checked that all branches agree on whether they return rows.
  std::unordered_set<std::string> first_names;
  std::unordered_set<std::string> first_written;
  bool has_return = false;
  // Only a single branch reads its own column symbols.
  std::map<std::string, Symbol> single_branch_symbols;
  for (auto *body : branches.branches_ | std::views::transform(&ConditionalBranches::Branch::body)) {
    push_imports_scope();
    body->Accept(*this);
    auto &branch = scopes_.back();
    auto written = WrittenColumns(*body, branch.curr_return_names, scopes_[call_scope].call_subquery_imports);
    if (body == branches.branches_.front().body) {
      first_names = std::move(branch.curr_return_names);
      first_written = std::move(written);
      has_return = branch.has_return;
    } else if (written.size() != first_written.size()) {
      throw SemanticException("All WHEN branches must return the same number of columns.");
    } else if (written != first_written) {
      throw SemanticException("All WHEN branches must have the same column names.");
    }
    if (branches.branches_.size() == 1) single_branch_symbols = std::move(branch.symbols);
    scopes_.pop_back();
  }

  auto &scope = scopes_.back();
  scope.has_return = has_return;
  if (!scope.has_return) return false;
  // The columns a branch writes, not every import its RETURN puts back in scope; a `RETURN *` that sees only the
  // imports returns them. Sorted, so the order does not depend on the hash set's.
  auto const &written = first_written.empty() ? first_names : first_written;
  auto columns = std::vector<std::string>(written.begin(), written.end());
  std::ranges::sort(columns);
  scope.curr_return_names = std::move(first_names);
  for (const auto &name : columns) {
    // A column named after an import is the import: the caller keeps its own value, as after a plain `CALL`.
    if (auto const import = scope.call_subquery_imports.find(name); import != scope.call_subquery_imports.end()) {
      branches.output_symbols_.push_back(import->second);
      continue;
    }
    // One branch needs no union. Several share a user symbol per column, so a later `*` sees it.
    auto const symbol = branches.branches_.size() == 1 ? single_branch_symbols.at(name) : CreateSymbol(name, true);
    scope.symbols[name] = symbol;
    branches.output_symbols_.push_back(symbol);
  }
  return false;
}

bool SymbolGenerator::PreVisit(LoadCsv &load_csv) { return false; }

bool SymbolGenerator::PostVisit(LoadCsv &load_csv) {
  if (HasSymbol(load_csv.row_var_->name_)) {
    throw RedeclareVariableError(load_csv.row_var_->name_);
  }
  load_csv.row_var_->MapTo(CreateSymbol(load_csv.row_var_->name_, true));
  return true;
}

bool SymbolGenerator::PreVisit(LoadParquet & /*load_parquet*/) { return false; }

bool SymbolGenerator::PostVisit(LoadParquet &load_parquet) {
  if (HasSymbol(load_parquet.row_var_->name_)) {
    throw RedeclareVariableError(load_parquet.row_var_->name_);
  }
  load_parquet.row_var_->MapTo(CreateSymbol(load_parquet.row_var_->name_, true));
  return true;
}

bool SymbolGenerator::PreVisit(LoadJsonl & /*load_jsonl*/) { return false; }

bool SymbolGenerator::PostVisit(LoadJsonl &load_jsonl) {
  if (HasSymbol(load_jsonl.row_var_->name_)) {
    throw RedeclareVariableError(load_jsonl.row_var_->name_);
  }
  load_jsonl.row_var_->MapTo(CreateSymbol(load_jsonl.row_var_->name_, true));
  return true;
}

bool SymbolGenerator::PreVisit(Return &ret) {
  auto &scope = scopes_.back();
  scope.in_return = true;
  scope.has_return = true;

  VisitReturnBody(ret.body_);

  // We should retake scope for current level after visiting other nodes,
  // because they can add more scopes to the end and reallocate the vector.
  scopes_.back().in_return = false;
  return false;  // We handled the traversal ourselves.
}

bool SymbolGenerator::PostVisit(Return &) {
  auto &scope = scopes_.back();

  for (const auto &name_symbol : scope.symbols) scope.curr_return_names.insert(name_symbol.first);
  return true;
}

bool SymbolGenerator::PreVisit(With &with) {
  auto &scope = scopes_.back();
  scope.in_with = true;
  VisitReturnBody(with.body_, with.where_);

  // We should retake scope for current level after visiting other nodes,
  // because they can add more scopes to the end and reallocate the vector.
  scopes_.back().in_with = false;
  return false;  // We handled the traversal ourselves.
}

bool SymbolGenerator::PreVisit(Where &) {
  scopes_.back().in_where = true;
  return true;
}

bool SymbolGenerator::PostVisit(Where &) {
  scopes_.back().in_where = false;
  return true;
}

bool SymbolGenerator::PreVisit(Merge &) {
  scopes_.back().in_merge = true;
  DMG_ASSERT(written_pattern_symbols_.empty(), "a CREATE or MERGE pattern left its declared symbols behind");
  return true;
}

bool SymbolGenerator::PostVisit(Merge &) {
  scopes_.back().in_merge = false;
  return true;
}

bool SymbolGenerator::PostVisit(Unwind &unwind) {
  auto &scope = scopes_.back();
  const auto &name = unwind.named_expression_->name_;
  if (FindSymbolInScope(name, scope, Symbol::Type::ANY).has_value()) {
    throw RedeclareVariableError(name);
  }
  unwind.named_expression_->MapTo(CreateSymbol(name, true));
  return true;
}

bool SymbolGenerator::PreVisit(Match &) {
  scopes_.back().in_match = true;
  return true;
}

bool SymbolGenerator::PostVisit(Match &) {
  auto &scope = scopes_.back();
  scope.in_match = false;
  // Check variables in property maps after visiting Match, so that they can
  // reference symbols out of bind order.
  // Same boundary as `Visit(Identifier &)`: inside `CALL {}` an un-imported outer name is not visible.
  auto const from = scope.call_subquery_base.value_or(0);
  for (auto &ident : scope.identifiers_in_match) {
    if (!HasSymbol(ident->name_, from) && !ConsumePredefinedIdentifier(ident->name_))
      throw UnboundVariableError(ident->name_);
    auto const &symbol = GetOrCreateSymbol(ident->name_, ident->user_declared_, Symbol::Type::ANY);
    ident->MapTo(symbol);
  }
  scope.identifiers_in_match.clear();
  for (const auto &name : scope.names_declared_in_label_leaves) {
    if (scope.symbols.contains(name)) {
      throw SemanticException(
          "A pattern in a MATCH label cannot declare '{}', which the same MATCH binds. Test the label in WHERE.", name);
    }
  }
  scope.names_declared_in_label_leaves.clear();
  return true;
}

bool SymbolGenerator::PreVisit(Foreach &for_each) {
  const auto &name = for_each.named_expression_->name_;
  auto const call_subquery_base = scopes_.back().call_subquery_base;
  scopes_.emplace_back(Scope());
  scopes_.back().in_foreach = true;
  scopes_.back().call_subquery_base = call_subquery_base;
  for_each.named_expression_->MapTo(
      CreateSymbol(name, true, Symbol::Type::ANY, for_each.named_expression_->token_position_));
  return true;
}

bool SymbolGenerator::PostVisit([[maybe_unused]] Foreach &for_each) {
  scopes_.pop_back();
  return true;
}

// Expressions

Symbol SymbolGenerator::DeclareInPattern(Identifier &ident, Symbol::Type type, bool shadows_outer_name,
                                         bool mark_undeclared) {
  if (ident.user_declared_) {
    // At any depth. TODO: stop at a `CALL {}` floor once a subquery body admits CALL; none does today.
    for (auto &outer : scopes_) {
      if (outer.in_match && outer.in_label_leaf) outer.names_declared_in_label_leaves.push_back(ident.name_);
    }
  }
  if (mark_undeclared) ident.user_declared_ = false;
  // Shadowed: GetOrCreateSymbol would find the outer symbol, so declare here.
  return shadows_outer_name ? CreateSymbol(ident.name_, ident.user_declared_, type)
                            : GetOrCreateSymbol(ident.name_, ident.user_declared_, type);
}

bool SymbolGenerator::LabelLeafSees(const std::string &name) const {
  auto const &scope = scopes_.back();
  // Outside MATCH, a `CALL {}` WITH reads every outer name; a body reads only from its import floor up.
  if (!scope.in_match) {
    auto const call_scope = std::ranges::find_if(scopes_ | std::views::reverse, &Scope::in_call_subquery);
    // TODO: too permissive: `CALL (m) { WITH m, x ... }` reads `x`, which it does not import. This copies how
    // `Visit(Identifier &)` reads any name in a body's WITH; fix both: only the importing WITH may read outer names.
    if (call_scope != std::ranges::rend(scopes_) && call_scope->in_with) return HasSymbol(name);
  }
  return HasSymbol(name, scope.call_subquery_base.value_or(0));
}

SymbolGenerator::ReturnType SymbolGenerator::Visit(Identifier &ident) {
  auto &scope = scopes_.back();
  if (scope.in_skip || scope.in_limit) {
    throw SemanticException("Variables are not allowed in {}.", scope.in_skip ? "SKIP" : "LIMIT");
  }

  // Inside a `CALL {}` subquery only its own scopes outwards are visible. A pattern occurrence of an un-imported
  // outer name declares a fresh variable, rather than writing through the frame slot the caller shares.
  auto const from = scope.in_pattern ? scope.call_subquery_base.value_or(0) : 0;
  // Treated as undeclared below: patterns declare it afresh, `exists()` rejects it.
  const bool name_in_scope = HasSymbol(ident.name_, from);
  const bool shadows_outer_name = !name_in_scope && from != 0 && HasSymbol(ident.name_);

  const bool is_in_pattern_comprehension_filter =
      scope.in_pattern_comprehension && scopes_.size() > 1 && scopes_[scopes_.size() - 2].in_where;

  Symbol symbol;
  if (scope.in_label_leaf) {
    if (!LabelLeafSees(ident.name_)) {
      // MATCH may bind the name later in the clause; one the leaf binds itself is visible only now.
      if (scope.in_match) {
        scope.identifiers_in_match.emplace_back(&ident);
        return true;
      }
      if (!ConsumePredefinedIdentifier(ident.name_)) throw UnboundVariableError(ident.name_);
    }
    symbol = GetOrCreateSymbol(ident.name_, ident.user_declared_, Symbol::Type::ANY);
  } else if (scope.in_subquery_pattern && (scope.visiting_edge || scope.in_node_atom) && !name_in_scope &&
             !ConsumePredefinedIdentifier(ident.name_) && ident.user_declared_) {
    // Below the label-leaf branch, so a leaf reports an unbound name as anywhere else.
    throw SemanticException("Unbounded variables are not allowed in {}!",
                            SubqueryExpression::FoldName(scope.subquery_fold));
  } else if ((scope.in_subquery_body || is_in_pattern_comprehension_filter) &&
             (scope.visiting_edge || scope.in_node_atom)) {
    if (!name_in_scope) {
      // A relationship matched over a variable length binds the list it matched, here as anywhere.
      auto const type = [&scope] {
        if (scope.in_node_atom) return Symbol::Type::VERTEX;
        return scope.visiting_edge->IsVariable() ? Symbol::Type::EDGE_LIST : Symbol::Type::EDGE;
      }();
      symbol = DeclareInPattern(ident, type, shadows_outer_name, /*mark_undeclared=*/true);
    } else {
      // A bound node correlates: `Expand` can check the expansion reaches it. An edge has no `existing_edge`
      // counterpart, so there is no operator to emit. The ORDER BY spelling is already rejected below.
      if (scope.in_pattern_atom_identifier && scope.visiting_edge) {
        throw SemanticException("Cannot use the already bound relationship '{}' in a pattern here.", ident.name_);
      }
      symbol = GetOrCreateSymbol(ident.name_, ident.user_declared_, Symbol::Type::ANY);
    }
  } else if (scope.in_pattern && !(scope.in_node_atom || scope.visiting_edge)) {
    // Outside a node or an edge, the identifier is the pattern name. A pattern name declares, where a node atom
    // in the same body correlates to the name outside it, so one name would mean two things in one expression.
    if (scope.in_subquery_body && name_in_scope) {
      throw SemanticException("Cannot name a pattern '{}' in {}, because that variable is already declared outside it.",
                              ident.name_,
                              SubqueryExpression::FoldName(scope.subquery_fold));
    }
    symbol = name_in_scope ? GetOrCreateSymbol(ident.name_, ident.user_declared_, Symbol::Type::PATH)
                           : DeclareInPattern(ident, Symbol::Type::PATH, shadows_outer_name, /*mark_undeclared=*/false);
    // MERGE also rebinds a bound name at each match, before the next candidate's labels read it.
    if (scope.in_merge || (scope.in_create && !name_in_scope)) {
      written_pattern_symbols_.emplace(symbol, Written::kWithPattern);
    }
  } else if (scope.in_pattern && scope.in_pattern_atom_identifier) {
    //  Patterns used to create nodes and edges cannot redeclare already
    //  established bindings. Declaration only happens in single node
    //  patterns and in edge patterns. OpenCypher example,
    //  `MATCH (n) CREATE (n)` should throw an error that `n` is already
    //  declared. While `MATCH (n) CREATE (n) -[:R]-> (n)` is allowed,
    //  since `n` now references the bound node instead of declaring it.
    if ((scope.in_create_node || scope.in_create_edge) && name_in_scope) {
      throw RedeclareVariableError(ident.name_);
    }
    auto type = Symbol::Type::VERTEX;
    if (scope.visiting_edge) {
      // Edge referencing is not allowed (like in Neo4j):
      // `MATCH (n) - [r] -> (n) - [r] -> (n) RETURN r` is not allowed.
      if (name_in_scope) {
        throw RedeclareVariableError(ident.name_);
      }
      type = scope.visiting_edge->IsVariable() ? Symbol::Type::EDGE_LIST : Symbol::Type::EDGE;
    }
    // A leaf can be a filter, and a filter waits for every user-declared name its comprehension pattern holds.
    symbol = name_in_scope ? GetOrCreateSymbol(ident.name_, ident.user_declared_, type)
                           : DeclareInPattern(ident,
                                              type,
                                              shadows_outer_name,
                                              scope.in_pattern_comprehension && scopes_.size() > 1 &&
                                                  scopes_[scopes_.size() - 2].in_label_leaf);
    // Not already in scope, so this CREATE or MERGE is what binds it.
    if ((scope.in_create || scope.in_merge) && !name_in_scope) {
      written_pattern_symbols_.emplace(symbol, Written::kWithNode);
    }
  } else if (scope.in_pattern && !scope.in_pattern_atom_identifier && scope.in_match) {
    if (scope.in_edge_range && scope.visiting_edge && scope.visiting_edge->identifier_ &&
        scope.visiting_edge->identifier_->name_ == ident.name_) {
      // Prevent variable path bounds to reference the identifier which is bound
      // by the variable path itself.
      throw UnboundVariableError(ident.name_);
    }
    // Variables in property maps or bounds of variable length path during MATCH
    // can reference symbols bound later in the same MATCH. We collect them
    // here, so that they can be checked after visiting Match.
    scope.identifiers_in_match.emplace_back(&ident);
    // Resolved in `PostVisit(Match &)`. `symbol` is unset, so skip the shared tail.
    return true;
  } else if (scope.in_call_subquery && !scope.in_with) {
    // Currently only CALL uses WITH to import symbols from outer scope
    // EXISTS implicitly imports outer scope symbols
    if (!scope.symbols.contains(ident.name_) && !ConsumePredefinedIdentifier(ident.name_)) {
      throw UnboundVariableError(ident.name_);
    }
    // TODO: we know the symbol is in scope, so can we avoid searching for it again in GetOrCreateSymbol?
    //       ConsumePredefinedIdentifier will also put the symbol on top of scope
    symbol = GetOrCreateSymbol(ident.name_, ident.user_declared_, Symbol::Type::ANY);
  } else {
    // Everything else references a bound symbol.
    if (!HasSymbol(ident.name_) && !ConsumePredefinedIdentifier(ident.name_)) {
      throw UnboundVariableError(ident.name_);
    }
    symbol = GetOrCreateSymbol(ident.name_, ident.user_declared_, Symbol::Type::ANY);
  }

  if (auto const entry = written_pattern_symbols_.find(symbol); entry != written_pattern_symbols_.end()) {
    // The operator evaluates a node's labels before it writes the node, the edge into it and the path.
    auto const in_written_label = [](const Scope &s) { return s.in_label_leaf && (s.in_create || s.in_merge); };
    if (entry->second != Written::kYes && std::ranges::any_of(scopes_, in_written_label)) {
      throw SemanticException(
          "A dynamic label in CREATE or MERGE cannot read '{}', which the pattern writes with the label or after it. "
          "Compute the label in an earlier clause, as in: WITH 'Admin' AS label CREATE (n:$(label)).",
          ident.name_);
    }
    // The operator that binds the symbol reads the comprehension's result, so no placement works. Any enclosing
    // one: a subquery inside a comprehension reads the symbol when the comprehension does.
    if (std::ranges::any_of(scopes_, &Scope::in_pattern_comprehension)) {
      throw SemanticException(
          "Entity '{}' cannot be created and referenced by a pattern comprehension in the same clause.", ident.name_);
    }
  }

  RecordSubqueryReference(symbol);
  ident.MapTo(symbol);
  return true;
}

bool SymbolGenerator::PreVisit(Aggregation &aggr) {
  auto &scope = scopes_.back();
  // Check if the aggregation can be used in this context. This check should
  // probably move to a separate phase, which checks if the query is well
  // formed.
  if ((!scope.in_return && !scope.in_with) || scope.in_order_by || scope.in_skip || scope.in_limit || scope.in_where) {
    throw SemanticException("Aggregation functions are only allowed in WITH and RETURN.");
  }
  if (scope.in_aggregation) {
    throw SemanticException(
        "Using aggregation functions inside aggregation functions is not "
        "allowed.");
  }
  if (scope.element_lambda_depth > 0) {
    // The body runs once per element of a list, and an aggregation answers for a whole group of rows. The identifier
    // the lambda binds is not on the frame the Aggregate writes, so nothing here can carry an element to it.
    throw SemanticException("Using aggregation functions inside an expression over a list is not allowed.");
  }
  // Create a virtual symbol for aggregation result.
  // Currently, we only have aggregation operators which return numbers.
  auto aggr_name = Aggregation::OpToString(aggr.op_) + std::to_string(aggr.symbol_pos_);
  aggr.MapTo(CreateSymbol(aggr_name, false, Symbol::Type::NUMBER));
  scope.in_aggregation = true;
  scope.has_aggregation = true;
  return true;
}

bool SymbolGenerator::PostVisit(Aggregation &) {
  scopes_.back().in_aggregation = false;
  return true;
}

bool SymbolGenerator::PreVisit(All &all) {
  all.list_expression_->Accept(*this);
  VisitWithIdentifiers({all.where_->expression_}, {all.identifier_}, Binder::kListExpression);
  return false;
}

bool SymbolGenerator::PreVisit(Single &single) {
  single.list_expression_->Accept(*this);
  VisitWithIdentifiers({single.where_->expression_}, {single.identifier_}, Binder::kListExpression);
  return false;
}

bool SymbolGenerator::PreVisit(Any &any) {
  any.list_expression_->Accept(*this);
  VisitWithIdentifiers({any.where_->expression_}, {any.identifier_}, Binder::kListExpression);
  return false;
}

bool SymbolGenerator::PreVisit(None &none) {
  none.list_expression_->Accept(*this);
  VisitWithIdentifiers({none.where_->expression_}, {none.identifier_}, Binder::kListExpression);
  return false;
}

bool SymbolGenerator::PreVisit(Reduce &reduce) {
  auto &scope = scopes_.back();
  scope.in_reduce = true;
  reduce.initializer_->Accept(*this);
  reduce.list_->Accept(*this);
  VisitWithIdentifiers({reduce.expression_}, {reduce.accumulator_, reduce.identifier_}, Binder::kListExpression);
  return false;
}

bool SymbolGenerator::PostVisit(Reduce & /*reduce*/) {
  auto &scope = scopes_.back();
  scope.in_reduce = false;
  return true;
}

bool SymbolGenerator::PreVisit(Extract &extract) {
  extract.list_->Accept(*this);
  VisitWithIdentifiers({extract.expression_}, {extract.identifier_}, Binder::kListExpression);
  return false;
}

bool SymbolGenerator::PreVisit(ListComprehension &list_comprehension) {
  auto &scope = scopes_.back();
  scope.in_list_comprehension = true;
  list_comprehension.list_->Accept(*this);

  std::vector<Expression *> exprs;
  exprs.reserve(2);
  if (list_comprehension.where_) {
    exprs.push_back(list_comprehension.where_->expression_);
  }
  if (list_comprehension.expression_) {
    exprs.push_back(list_comprehension.expression_);
  }

  VisitWithIdentifiers(exprs, {list_comprehension.identifier_}, Binder::kListExpression);
  return false;
}

bool SymbolGenerator::PostVisit(ListComprehension & /*list_comprehension*/) {
  auto &scope = scopes_.back();
  scope.in_list_comprehension = false;
  return true;
}

bool SymbolGenerator::IsSupportedSubqueryPosition(const Scope &scope) {
  // A WHERE outside a return body: a MATCH's filter or a pattern comprehension's. It becomes a deferred closure on
  // the owning Filter, evaluated where the expression sits, so a per-element lambda is fine here.
  if (scope.in_where && !scope.in_with && !scope.in_return) return true;

  // Everything below is a forced fold spliced onto the main chain, out of reach of a per-element lambda body: the
  // branch would run once above the Produce and read an unbound element variable.
  if (scope.element_lambda_depth > 0) return false;
  // A WHERE of a WITH, consumed by a Filter above any OrderBy.
  if (scope.in_where) return true;
  // ORDER BY of a WITH/RETURN. The value is read by the OrderBy's collection sweep.
  if (scope.in_order_by) return true;
  // A WITH/RETURN named expression. SKIP and LIMIT share those flags but have no splice point of their own.
  return (scope.in_with || scope.in_return) && !scope.in_skip && !scope.in_limit;
}

bool SymbolGenerator::PreVisit(SubqueryExpression &subquery) {
  auto &scope = scopes_.back();

  if (!subquery.HasPattern() && !subquery.HasSubquery()) {
    throw SemanticException(
        "{} semantic hold neither pattern or subquery part! Please contact Memgraph support as this scenario "
        "should not happen!",
        subquery.FoldName());
  }

  // Narrowed refusals, kept ahead of the position check because they name a specific construct rather than a position.
  if (scope.in_reduce) {
    throw utils::NotYetImplemented("{} cannot be used within REDUCE!", subquery.FoldName());
  }

  // A CASE holds no position of its own, so it is not consulted here.
  // The fold does not change which positions work; only what is written into the frame slot differs.
  if (!IsSupportedSubqueryPosition(scope)) {
    throw utils::NotYetImplemented("{} is not supported in this position yet!", subquery.FoldName());
  }

  const auto &symbol = CreateAnonymousSymbol();
  subquery.MapTo(symbol);

  // Each form declares only its own variables, so each gets a scope; the pattern form's are named at parse time, so
  // leaving them outside redeclared them wherever one expression is reached twice, as a simple CASE reaches its test.
  // Carry the subquery boundary in, so a pattern inside cannot reach an un-imported outer name, and the fold name
  // with it, so a diagnostic raised inside names the construct the user wrote.
  // NOLINTNEXTLINE(hicpp-use-emplace,modernize-use-emplace)
  scopes_.emplace_back(Scope{.in_subquery_pattern = subquery.HasPattern(),
                             .in_subquery_body = subquery.HasSubquery(),
                             .subquery_fold = subquery.fold_,
                             .call_subquery_base = scope.call_subquery_base});
  open_subqueries_.emplace_back(OpenSubquery{.first_own_position = symbol_table_->max_position()});

  return true;
}

bool SymbolGenerator::PostVisit(SubqueryExpression &subquery) {
  const auto &body = open_subqueries_.back();
  // A simple `CASE` visits its test once per WHEN arm. Keep the last visit's set: its symbols are the ones in the AST.
  subquery.outer_read_symbols_.clear();
  for (const auto &symbol : body.referenced) {
    if (symbol.position() < body.first_own_position) {
      subquery.outer_read_symbols_.insert(symbol);
    }
  }
  open_subqueries_.pop_back();
  scopes_.pop_back();
  return true;
}

bool SymbolGenerator::PreVisit(NamedExpression &named_expression) {
  if (auto &scope = scopes_.back(); scope.in_call_subquery && scope.in_return &&
                                    !utils::Downcast<Identifier>(named_expression.expression_) &&
                                    !named_expression.is_aliased_) {
    throw SemanticException("Expression returned from subquery must be aliased (use AS)!");
  }
  return true;
}

bool SymbolGenerator::PostVisit(SetProperty &set_property) {
  // `n[key]` writes one top-level property; there is no nested path to rewrite.
  auto *maybe_lookup = std::get_if<PropertyLookup *>(&set_property.target_);
  if (!maybe_lookup) return true;
  auto *property_lookup = *maybe_lookup;
  auto &scope = scopes_.back();
  if (property_lookup->property_path_.size() <= 1 &&
      property_lookup->lookup_mode_ == PropertyLookup::LookupMode::REPLACE) {
    return true;
  }

  PropertyLookupBaseIdentifierVisitor visitor;
  property_lookup->Accept(visitor);

  if (!visitor.base_identifier) {
    return true;
  }

  auto maybe_symbol = FindSymbolInScope(visitor.base_identifier->name_, scope, Symbol::Type::ANY);

  if (!maybe_symbol) {
    throw SemanticException("Symbol not found when setting property, please contact Memgraph support!");
  }

  if (auto type = maybe_symbol->type(); type != Symbol::Type::VERTEX && type != Symbol::Type::EDGE) {
    return true;
  }

  property_lookup->expression_ = visitor.base_identifier;
  property_lookup->use_nested_property_update_ = true;

  return true;
}

bool SymbolGenerator::PostVisit(RemoveProperty &remove_property) {
  // `n[key]` writes one top-level property; there is no nested path to rewrite.
  auto *maybe_lookup = std::get_if<PropertyLookup *>(&remove_property.target_);
  if (!maybe_lookup) return true;
  auto *property_lookup = *maybe_lookup;
  auto &scope = scopes_.back();
  if (property_lookup->property_path_.size() <= 1) {
    return true;
  }

  PropertyLookupBaseIdentifierVisitor visitor;
  property_lookup->Accept(visitor);

  if (!visitor.base_identifier) {
    return true;
  }

  auto maybe_symbol = FindSymbolInScope(visitor.base_identifier->name_, scope, Symbol::Type::ANY);

  if (!maybe_symbol) {
    throw SemanticException("Symbol not found when removing property, please contact Memgraph support!");
  }

  if (auto type = maybe_symbol->type(); type != Symbol::Type::VERTEX && type != Symbol::Type::EDGE) {
    return true;
  }

  property_lookup->expression_ = visitor.base_identifier;
  return true;
}

bool SymbolGenerator::PreVisit(Delete & /*delete*/) {
  global_scope_.has_delete = true;
  return true;
}

// Pattern and its subparts.

bool SymbolGenerator::PreVisit(Pattern &pattern) {
  auto &scope = scopes_.back();
  scope.in_pattern = true;
  if ((scope.in_create || scope.in_merge) && pattern.atoms_.size() == 1U) {
    MG_ASSERT(utils::IsSubtype(*pattern.atoms_[0], NodeAtom::kType), "Expected a single NodeAtom in Pattern");
    scope.in_create_node = true;
  }

  return true;
}

bool SymbolGenerator::PostVisit(Pattern &) {
  auto &scope = scopes_.back();
  scope.in_pattern = false;
  // Only a write pattern: a nested pattern's scope has neither flag, so it leaves the outer pattern's map alone.
  if (scope.in_merge) {
    // MERGE binds its pattern before ON MATCH and ON CREATE SET run, so those may read it from a comprehension.
    written_pattern_symbols_.clear();
  } else if (scope.in_create) {
    for (auto &written : written_pattern_symbols_ | std::views::values) written = Written::kYes;
  }
  scope.in_create_node = false;
  return true;
}

namespace {

// A read position takes every leaf but a property lookup, which only CREATE, SET and REMOVE write.
void RefusePropertyLookupRead(const LabelTerm::Dynamic &leaf) {
  if (!leaf.IsPropertyLookup()) return;
  const auto written = leaf.LookupText();
  throw SemanticException(
      "A label named by a property lookup ('{}') can only be written by CREATE, SET and REMOVE. Use $({}) to match "
      "or test it; for a label whose name contains a dot, put the name in backticks.",
      written,
      written);
}

}  // namespace

bool SymbolGenerator::PreVisit(LabelsTest &labels_test) {
  if (const auto *term = labels_test.Term()) term->ForEachDynamic(RefusePropertyLookupRead);
  return true;
}

bool SymbolGenerator::PreVisit(NodeAtom &node_atom) {
  // A label leaf's `Accept` can push onto `scopes_` and reallocate it, so `scope` serves only up to the
  // first one; `scopes_[scope_idx]` names the same scope after it.
  auto const scope_idx = scopes_.size() - 1;
  auto &scope = scopes_[scope_idx];
  const auto labels = node_atom.LabelConjunction();
  const bool writes_node = scope.in_create || scope.in_merge;
  if (writes_node && node_atom.label_term_ &&
      node_atom.label_term_->AnyDynamic([](const LabelTerm::Dynamic &leaf) { return !leaf.RequiresEveryLabel(); })) {
    throw SemanticException("$any cannot write labels: CREATE and MERGE need every label. Use $(...) or $all(...).");
  }
  if (writes_node && !labels) {
    throw SemanticException(
        "Only label conjunctions are allowed when creating or merging a node; '|', '!' and '%' are for MATCH and "
        "expressions.");
  }
  const auto &node_name = node_atom.identifier_->name_;
  if (writes_node && node_atom.HasLabelsOrProperties() && HasSymbol(node_name)) {
    throw SemanticException("Cannot create node '" + node_name +
                            "' with labels or properties, because it is already declared.");
  }
  scope.in_node_atom = true;
  scope.in_pattern_atom_identifier = true;
  node_atom.identifier_->Accept(*this);
  scope.in_pattern_atom_identifier = false;

  // Like the properties, after the node's symbol: a read pattern may test the node it binds, per row, while
  // CREATE and MERGE refuse a read of the node they write (by symbol, in `Visit(Identifier &)`).
  if (node_atom.label_term_) {
    const bool in_create = scopes_[scope_idx].in_create;
    scopes_[scope_idx].in_label_leaf = true;
    node_atom.label_term_->ForEachDynamic([&](const LabelTerm::Dynamic &leaf) {
      if (!in_create) RefusePropertyLookupRead(leaf);
      leaf.expression->Accept(*this);
    });
    scopes_[scope_idx].in_label_leaf = false;
  }

  if (auto *properties = std::get_if<std::unordered_map<PropertyIx, Expression *>>(&node_atom.properties_)) {
    for (auto kv : *properties) {
      kv.second->Accept(*this);
    }

    return false;
  }
  std::get<ParameterLookup *>(node_atom.properties_)->Accept(*this);
  return false;
}

bool SymbolGenerator::PostVisit(NodeAtom &) {
  auto &scope = scopes_.back();
  scope.in_node_atom = false;
  // The operator writes the node, and the edge into it, once its labels and properties are evaluated.
  if (scope.in_create || scope.in_merge) {
    for (auto &written : written_pattern_symbols_ | std::views::values) {
      if (written == Written::kWithNode) written = Written::kYes;
    }
  }
  return true;
}

bool SymbolGenerator::PreVisit(EdgeAtom &edge_atom) {
  // Not a `Scope &`: an `Accept` below can push onto `scopes_`, reallocating it.
  auto const scope_idx = scopes_.size() - 1;
  scopes_[scope_idx].visiting_edge = &edge_atom;
  if (scopes_[scope_idx].in_create || scopes_[scope_idx].in_merge) {
    scopes_[scope_idx].in_create_edge = true;
    if (edge_atom.edge_types_.size() != 1U) {
      throw SemanticException(
          "A single relationship type must be specified "
          "when creating an edge.");
    }
    if (scopes_[scope_idx].in_create &&  // Merge allows bidirectionality
        edge_atom.direction_ == EdgeAtom::Direction::BOTH) {
      throw SemanticException(
          "Bidirectional relationship are not supported "
          "when creating an edge");
    }
    if (edge_atom.IsVariable()) {
      throw SemanticException(
          "Variable length relationships are not supported when creating an "
          "edge.");
    }
  }

  bool has_expressions = false;
  for (auto &edge_type : edge_atom.edge_types_) {
    if (auto *expression = std::get_if<Expression *>(&edge_type)) {
      (*expression)->Accept(*this);
      has_expressions = true;
    }
  }

  if (!scopes_[scope_idx].in_create && has_expressions) {
    throw SemanticException("You can use expressions with edge types only with CREATE!");
  }

  if (auto *properties = std::get_if<std::unordered_map<PropertyIx, Expression *>>(&edge_atom.properties_)) {
    for (auto kv : *properties) {
      kv.second->Accept(*this);
    }
  } else {
    std::get<ParameterLookup *>(edge_atom.properties_)->Accept(*this);
  }
  if (edge_atom.IsVariable()) {
    scopes_[scope_idx].in_edge_range = true;
    if (edge_atom.lower_bound_) {
      edge_atom.lower_bound_->Accept(*this);
    }
    if (edge_atom.upper_bound_) {
      edge_atom.upper_bound_->Accept(*this);
    }
    // This `PreVisit` returns false, so the generic traversal never reaches the limit and its
    // identifiers would keep `symbol_pos_ == -1`.
    if (edge_atom.limit_) {
      edge_atom.limit_->Accept(*this);
    }
    scopes_[scope_idx].in_edge_range = false;
    scopes_[scope_idx].in_pattern = false;
    if (edge_atom.filter_lambda_.expression) {
      std::vector<Identifier *> filter_lambda_identifiers{edge_atom.filter_lambda_.inner_edge,
                                                          edge_atom.filter_lambda_.inner_node};
      if (edge_atom.filter_lambda_.accumulated_path) {
        filter_lambda_identifiers.emplace_back(edge_atom.filter_lambda_.accumulated_path);

        if (edge_atom.filter_lambda_.accumulated_weight) {
          filter_lambda_identifiers.emplace_back(edge_atom.filter_lambda_.accumulated_weight);
        }
      }
      VisitWithIdentifiers({edge_atom.filter_lambda_.expression}, filter_lambda_identifiers, Binder::kEdgeLambda);
    } else {
      // Create inner symbols, but don't bind them in scope, since they are to
      // be used in the missing filter expression.
      auto *inner_edge = edge_atom.filter_lambda_.inner_edge;
      inner_edge->MapTo(symbol_table_->CreateSymbol(inner_edge->name_, inner_edge->user_declared_, Symbol::Type::EDGE));
      auto *inner_node = edge_atom.filter_lambda_.inner_node;
      inner_node->MapTo(
          symbol_table_->CreateSymbol(inner_node->name_, inner_node->user_declared_, Symbol::Type::VERTEX));
      if (edge_atom.filter_lambda_.accumulated_path) {
        auto *accumulated_path = edge_atom.filter_lambda_.accumulated_path;
        accumulated_path->MapTo(
            symbol_table_->CreateSymbol(accumulated_path->name_, accumulated_path->user_declared_, Symbol::Type::PATH));

        if (edge_atom.filter_lambda_.accumulated_weight) {
          auto *accumulated_weight = edge_atom.filter_lambda_.accumulated_weight;
          accumulated_weight->MapTo(symbol_table_->CreateSymbol(
              accumulated_weight->name_, accumulated_weight->user_declared_, Symbol::Type::NUMBER));
        }
      }
    }
    if (edge_atom.weight_lambda_.expression) {
      VisitWithIdentifiers({edge_atom.weight_lambda_.expression},
                           {edge_atom.weight_lambda_.inner_edge, edge_atom.weight_lambda_.inner_node},
                           Binder::kEdgeLambda);
    }
    scopes_[scope_idx].in_pattern = true;
  }
  scopes_[scope_idx].in_pattern_atom_identifier = true;
  edge_atom.identifier_->Accept(*this);
  scopes_[scope_idx].in_pattern_atom_identifier = false;
  if (edge_atom.total_weight_) {
    if (HasSymbol(edge_atom.total_weight_->name_)) {
      throw RedeclareVariableError(edge_atom.total_weight_->name_);
    }
    edge_atom.total_weight_->MapTo(DeclareInPattern(*edge_atom.total_weight_,
                                                    Symbol::Type::NUMBER,
                                                    /*shadows_outer_name=*/false,
                                                    /*mark_undeclared=*/false));
  }
  return false;
}

bool SymbolGenerator::PostVisit(EdgeAtom &) {
  auto &scope = scopes_.back();
  scope.visiting_edge = nullptr;
  scope.in_create_edge = false;
  return true;
}

bool SymbolGenerator::PreVisit(PatternComprehension &pc) {
  // Carry the subquery boundary in, so a pattern inside cannot reach an un-imported outer name.
  scopes_.emplace_back(
      Scope{.in_pattern_comprehension = true, .call_subquery_base = scopes_.back().call_subquery_base});
  open_comprehension_first_positions_.push_back(symbol_table_->max_position());

  const auto &symbol = CreateAnonymousSymbol();
  pc.MapTo(symbol);

  // If there's a named path variable (e.g., [path = (a)-[]->(b) | ...]),
  // create a PATH symbol for it before the children are visited.
  // This is necessary because variable_ is visited before pattern_,
  // so in_pattern is not yet true when Visit(Identifier) is called for variable_.
  // Without this, Visit(Identifier) will throw UnboundVariableError.
  if (pc.variable_) {
    // Always this comprehension's own declaration, so create it here: resolving outward would bind an outer path of
    // the same name and overwrite its frame slot.
    auto path_symbol = CreateSymbol(pc.variable_->name_, pc.variable_->user_declared_, Symbol::Type::PATH);
    pc.variable_->MapTo(path_symbol);
  }

  return true;
}

bool SymbolGenerator::PostVisit(PatternComprehension & /*pc*/) {
  open_comprehension_first_positions_.pop_back();
  scopes_.pop_back();
  return true;
}

void SymbolGenerator::VisitWithIdentifiers(std::vector<Expression *> exprs,
                                           const std::vector<Identifier *> &identifiers, Binder binder) {
  // Index rather than hold a reference: the body may push a Scope, and scopes_ reallocating would dangle it.
  const auto scope_idx = scopes_.size() - 1;
  std::vector<std::pair<std::optional<Symbol>, Identifier *>> prev_symbols;
  // Collect previous symbols if they exist.
  for (const auto &identifier : identifiers) {
    std::optional<Symbol> prev_symbol;
    auto &symbols = scopes_[scope_idx].symbols;
    auto prev_symbol_it = symbols.find(identifier->name_);
    if (prev_symbol_it != symbols.end()) {
      prev_symbol = prev_symbol_it->second;
    }
    auto const symbol = CreateSymbol(identifier->name_, identifier->user_declared_);
    identifier->MapTo(symbol);
    if (binder == Binder::kListExpression) list_element_symbols_in_scope_.insert(symbol);
    prev_symbols.emplace_back(prev_symbol, identifier);
  }
  // Visit the expressions with the new symbols bound. Every construct binding a per-element identifier funnels
  // through here, so this is the one place that marks the body as element-scoped.
  ++scopes_[scope_idx].element_lambda_depth;
  for (auto *expr : exprs) {
    expr->Accept(*this);
  }
  --scopes_[scope_idx].element_lambda_depth;
  if (binder == Binder::kListExpression) {
    for (const auto *identifier : identifiers) list_element_symbols_in_scope_.erase(symbol_table_->at(*identifier));
  }
  // Restore back to previous symbols.
  for (const auto &prev : prev_symbols) {
    const auto &prev_symbol = prev.first;
    const auto &identifier = prev.second;
    if (prev_symbol) {
      scopes_[scope_idx].symbols[identifier->name_] = *prev_symbol;
    } else {
      scopes_[scope_idx].symbols.erase(identifier->name_);
    }
  }
}

bool SymbolGenerator::HasSymbol(const std::string &name, size_t from) const {
  auto const visible = std::ranges::subrange(scopes_.begin() + static_cast<std::ptrdiff_t>(from), scopes_.end());
  return std::ranges::any_of(visible, [&name](const auto &scope) { return scope.symbols.contains(name); });
}

bool SymbolGenerator::ConsumePredefinedIdentifier(const std::string &name) {
  auto it = predefined_identifiers_.find(name);

  if (it == predefined_identifiers_.end()) {
    return false;
  }

  // we can only use the predefined identifier in a single scope so we remove it after creating
  // a symbol for it
  auto &identifier = it->second;
  MG_ASSERT(!identifier->user_declared_, "Predefined symbols cannot be user declared!");
  identifier->MapTo(CreateSymbol(identifier->name_, identifier->user_declared_));
  predefined_identifiers_.erase(it);
  return true;
}

void PropertyLookupBaseIdentifierVisitor::Visit(PropertyLookup &property_lookup) {
  if (property_lookup.expression_->GetTypeInfo() != Identifier::kType) {
    property_lookup.expression_->Accept(*this);
  } else {
    base_identifier = static_cast<Identifier *>(property_lookup.expression_);
  }
}

}  // namespace memgraph::query
