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

#include <cstdio>          // Ensure EOF macro is defined
#pragma push_macro("EOF")  // hide EOF for antlr headers
#include <support/Any.h>
#include "query/frontend/opencypher/generated/MemgraphCypherBaseVisitor.h"
#pragma pop_macro("EOF")  // bring EOF back

#include "query/exceptions.hpp"
#include "query/frontend/ast/ast.hpp"
#include "query/frontend/ast/query/subquery_expression.hpp"  // BuildSubqueryFold names SubqueryExpression::Fold
#include "query/parameters.hpp"
#include "utils/exceptions.hpp"
#include "utils/logging.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/stack_headroom.hpp"

#include <cstdint>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace memgraph::query {
class Query;
class Expression;
class Identifier;
class AuthQuery;
}  // namespace memgraph::query

namespace memgraph::query::frontend {

using antlropencypher::MemgraphCypher;

struct ParsingContext {
  bool is_query_cached = false;
};

template <typename LabelOrEdgeTypeIx>
struct VectorIndexLabelsInfo {
  storage::VectorMatchMode mode;
  std::vector<LabelOrEdgeTypeIx> ids;
  PropertyIx property;
};

class CypherMainVisitor : public antlropencypher::MemgraphCypherBaseVisitor {
 public:
  explicit CypherMainVisitor(ParsingContext context, AstStorage *storage, Parameters *parameters)
      : context_(context), storage_(storage), parameters_(parameters) {}

 private:
  Expression *CreateBinaryOperatorByToken(size_t token, Expression *e1, Expression *e2);

  Expression *CreateUnaryOperatorByToken(size_t token, Expression *e);

  auto ExtractOperators(std::vector<antlr4::tree::ParseTree *> &all_children,
                        const std::vector<size_t> &allowed_operators) -> std::vector<size_t>;

  /**
   * Convert opencypher's n-ary production to ast binary operators.
   *
   * @param _expressions Subexpressions of child for which we construct ast
   * operators, for example expression5 if we want to create ast nodes for
   * expression6.
   */
  template <typename TExpression>
  Expression *LeftAssociativeOperatorExpression(std::vector<TExpression *> _expressions,
                                                std::vector<antlr4::tree::ParseTree *> all_children,
                                                const std::vector<size_t> &allowed_operators) {
    DMG_ASSERT(_expressions.size(), "can't happen");
    // The loop below turns N operands into a tree N deep without recursing once, so every stop that
    // reads the stack sees a chain of any length as costing nothing. Each walk that comes later pays
    // a frame per level, and the one that evaluates it pays that per row.
    //
    // What has to be bounded is how deep the tree ends up, which is not this chain's length. A chain
    // written inside an operand of another chain adds its depth to that one, and a reader counting
    // each chain alone sees four chains of sixteen thousand as four separate small numbers. So the
    // count carried here is the depth down the path currently being built: the operands are visited
    // while it is raised, which is what makes a chain inside one of them add rather than replace.
    auto const levels_added = _expressions.size() - 1;
    expression_depth_ += levels_added;
    auto const leaving = utils::OnScopeExit{[this, levels_added] { expression_depth_ -= levels_added; }};
    if (expression_depth_ > utils::MaxExpressionDepth()) {
      throw NestingTooDeepException("Query's expression is too deep to evaluate.");
    }
    std::vector<Expression *> expressions;
    auto operators = ExtractOperators(all_children, allowed_operators);

    for (auto *expression : _expressions) {
      expressions.push_back(std::any_cast<Expression *>(expression->accept(this)));
    }

    Expression *first_operand = expressions[0];
    for (int i = 1; i < (int)expressions.size(); ++i) {
      first_operand = CreateBinaryOperatorByToken(operators[i - 1], first_operand, expressions[i]);
    }
    return first_operand;
  }

  template <typename TExpression>
  Expression *PrefixUnaryOperator(TExpression *_expression, std::vector<antlr4::tree::ParseTree *> all_children,
                                  const std::vector<size_t> &allowed_operators) {
    DMG_ASSERT(_expression, "can't happen");
    auto operators = ExtractOperators(all_children, allowed_operators);

    // A run of prefix operators stacks the same way a chain of binary ones does, and is built by the
    // same kind of loop, so it adds to the same count.
    expression_depth_ += operators.size();
    auto const leaving = utils::OnScopeExit{[this, added = operators.size()] { expression_depth_ -= added; }};
    if (expression_depth_ > utils::MaxExpressionDepth()) {
      throw NestingTooDeepException("Query's expression is too deep to evaluate.");
    }

    Expression *expression = std::any_cast<Expression *>(_expression->accept(this));
    for (int i = (int)operators.size() - 1; i >= 0; --i) {
      expression = CreateUnaryOperatorByToken(operators[i], expression);
    }
    return expression;
  }

  /**
   * @return CypherQuery*
   */
  antlrcpp::Any visitCypherQuery(MemgraphCypher::CypherQueryContext *ctx) override;

  /**
   * @return PreQueryDirectives*
   */
  antlrcpp::Any visitPreQueryDirectives(MemgraphCypher::PreQueryDirectivesContext *ctx) override;

  /**
   * @return IndexQuery*
   */
  antlrcpp::Any visitIndexQuery(MemgraphCypher::IndexQueryContext *ctx) override;

  /**
   * @return IndexQuery*
   */
  antlrcpp::Any visitEdgeIndexQuery(MemgraphCypher::EdgeIndexQueryContext *ctx) override;

  /**
   * @return PointIndexQuery*
   */
  antlrcpp::Any visitPointIndexQuery(MemgraphCypher::PointIndexQueryContext *ctx) override;

  /**
   * @return TextIndexQuery*
   */
  antlrcpp::Any visitTextIndexQuery(MemgraphCypher::TextIndexQueryContext *ctx) override;

  /**
   * @return VectorIndexQuery*
   */
  antlrcpp::Any visitVectorIndexQuery(MemgraphCypher::VectorIndexQueryContext *ctx) override;

  /**
   * @return ExplainQuery*
   */
  antlrcpp::Any visitExplainQuery(MemgraphCypher::ExplainQueryContext *ctx) override;

  /**
   * @return ProfileQuery*
   */
  antlrcpp::Any visitProfileQuery(MemgraphCypher::ProfileQueryContext *ctx) override;

  /**
   * @return DatabaseInfoQuery*
   */
  antlrcpp::Any visitDatabaseInfoQuery(MemgraphCypher::DatabaseInfoQueryContext *ctx) override;

  /**
   * @return SystemInfoQuery*
   */
  antlrcpp::Any visitSystemInfoQuery(MemgraphCypher::SystemInfoQueryContext *ctx) override;
  antlrcpp::Any visitTenantProfileQuery(MemgraphCypher::TenantProfileQueryContext *ctx) override;
  antlrcpp::Any visitCreateTenantProfile(MemgraphCypher::CreateTenantProfileContext *ctx) override;
  antlrcpp::Any visitAlterTenantProfile(MemgraphCypher::AlterTenantProfileContext *ctx) override;
  antlrcpp::Any visitDropTenantProfile(MemgraphCypher::DropTenantProfileContext *ctx) override;
  antlrcpp::Any visitShowTenantProfiles(MemgraphCypher::ShowTenantProfilesContext *ctx) override;
  antlrcpp::Any visitShowTenantProfile(MemgraphCypher::ShowTenantProfileContext *ctx) override;
  antlrcpp::Any visitSetTenantProfileOnDatabase(MemgraphCypher::SetTenantProfileOnDatabaseContext *ctx) override;
  antlrcpp::Any visitRemoveTenantProfileFromDatabase(
      MemgraphCypher::RemoveTenantProfileFromDatabaseContext *ctx) override;

  /**
   * @return Constraint
   */
  antlrcpp::Any visitConstraint(MemgraphCypher::ConstraintContext *ctx) override;

  /**
   * @return ConstraintQuery*
   */
  antlrcpp::Any visitConstraintQuery(MemgraphCypher::ConstraintQueryContext *ctx) override;

  /**
   * @return ConstraintQuery*
   */
  antlrcpp::Any visitOriginalConstraintQuery(MemgraphCypher::OriginalConstraintQueryContext *ctx) override;

  /**
   * @return ConstraintQuery*
   */
  antlrcpp::Any visitAlternativeConstraintSyntax(MemgraphCypher::AlternativeConstraintSyntaxContext *ctx) override;

  /**
   * @return TypeConstraintType
   */
  antlrcpp::Any visitTypeConstraintType(MemgraphCypher::TypeConstraintTypeContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitAuthQuery(MemgraphCypher::AuthQueryContext *ctx) override;

  /**
   * @return DumpQuery*
   */
  antlrcpp::Any visitDumpQuery(MemgraphCypher::DumpQueryContext *ctx) override;

  /**
  @return std::vector<std::string>
  */
  antlrcpp::Any visitListOfColonSymbolicNames(MemgraphCypher::ListOfColonSymbolicNamesContext *ctx) override;

  /**
  @return std::vector<std::string>
  */
  antlrcpp::Any visitListOfSymbolicNames(MemgraphCypher::ListOfSymbolicNamesContext *ctx) override;

  /**
   * @return std::vector<std::string>
   */
  antlrcpp::Any visitWildcardListOfSymbolicNames(MemgraphCypher::WildcardListOfSymbolicNamesContext *ctx) override;

  /**
   * @return AnalyzeGraphQuery*
   */
  antlrcpp::Any visitAnalyzeGraphQuery(MemgraphCypher::AnalyzeGraphQueryContext *ctx) override;

  /**
   * @return ReplicationQuery*
   */
  antlrcpp::Any visitReplicationQuery(MemgraphCypher::ReplicationQueryContext *ctx) override;

  /**
   * @return EdgeImportModeQuery*
   */
  antlrcpp::Any visitEdgeImportModeQuery(MemgraphCypher::EdgeImportModeQueryContext *ctx) override;

  /**
   * @return ReplicationQuery*
   */
  antlrcpp::Any visitSetReplicationRole(MemgraphCypher::SetReplicationRoleContext *ctx) override;

  /**
   * @return ReplicationQuery*
   */
  antlrcpp::Any visitRegisterReplica(MemgraphCypher::RegisterReplicaContext *ctx) override;

  /**
   * @return ReplicationQuery*
   */
  antlrcpp::Any visitDropReplica(MemgraphCypher::DropReplicaContext *ctx) override;

  /**
   * @return ReplicationInfoQuery*
   */
  antlrcpp::Any visitReplicationInfoQuery(MemgraphCypher::ReplicationInfoQueryContext *ctx) override;

  /**
   * @return ReplicationInfoQuery*
   */
  antlrcpp::Any visitShowReplicationRole(MemgraphCypher::ShowReplicationRoleContext *ctx) override;

  /**
   * @return ReplicationInfoQuery*
   */
  antlrcpp::Any visitShowReplicas(MemgraphCypher::ShowReplicasContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitCoordinatorQuery(MemgraphCypher::CoordinatorQueryContext *ctx) override;

  /**
   * @return DropAllIndexesQuery*
   */
  antlrcpp::Any visitDropAllIndexesQuery(MemgraphCypher::DropAllIndexesQueryContext *ctx) override;

  /**
   * @return DropAllConstraintsQuery*
   */
  antlrcpp::Any visitDropAllConstraintsQuery(MemgraphCypher::DropAllConstraintsQueryContext *ctx) override;

  /**
   * @return DropGraphQuery*
   */
  antlrcpp::Any visitDropGraphQuery(MemgraphCypher::DropGraphQueryContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitRegisterInstanceOnCoordinator(MemgraphCypher::RegisterInstanceOnCoordinatorContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitUnregisterInstanceOnCoordinator(
      MemgraphCypher::UnregisterInstanceOnCoordinatorContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitSetInstanceToMain(MemgraphCypher::SetInstanceToMainContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitAddCoordinatorInstance(MemgraphCypher::AddCoordinatorInstanceContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitRemoveCoordinatorInstance(MemgraphCypher::RemoveCoordinatorInstanceContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitUpdateConfig(MemgraphCypher::UpdateConfigContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitForceResetClusterStateOnCoordinator(
      MemgraphCypher::ForceResetClusterStateOnCoordinatorContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitDemoteInstanceOnCoordinator(MemgraphCypher::DemoteInstanceOnCoordinatorContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitShowInstance(MemgraphCypher::ShowInstanceContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitShowInstances(MemgraphCypher::ShowInstancesContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitYieldLeadership(MemgraphCypher::YieldLeadershipContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitSetCoordinatorSetting(MemgraphCypher::SetCoordinatorSettingContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitShowCoordinatorSettings(MemgraphCypher::ShowCoordinatorSettingsContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitShowReplicationLag(MemgraphCypher::ShowReplicationLagContext *ctx) override;

  /**
   * @return CoordinatorQuery*
   */
  antlrcpp::Any visitShowRoutingTable(MemgraphCypher::ShowRoutingTableContext *ctx) override;

  /**
   * @return LockPathQuery*
   */
  antlrcpp::Any visitLockPathQuery(MemgraphCypher::LockPathQueryContext *ctx) override;

  /**
   * @return LoadCsvQuery*
   */
  antlrcpp::Any visitLoadCsv(MemgraphCypher::LoadCsvContext *ctx) override;

  /**
   * @return LoadParquetQuery*
   */
  antlrcpp::Any visitLoadParquet(MemgraphCypher::LoadParquetContext *ctx) override;

  /**
   * @return LoadJsonlQuery*
   */
  antlrcpp::Any visitLoadJsonl(MemgraphCypher::LoadJsonlContext *ctx) override;

  /**
   * @return FreeMemoryQuery*
   */
  antlrcpp::Any visitFreeMemoryQuery(MemgraphCypher::FreeMemoryQueryContext *ctx) override;

  /**
   * @return TriggerQuery*
   */
  antlrcpp::Any visitTriggerQuery(MemgraphCypher::TriggerQueryContext *ctx) override;

  /**
   * @return CreateTrigger*
   */
  antlrcpp::Any visitCreateTrigger(MemgraphCypher::CreateTriggerContext *ctx) override;

  /**
   * @return DropTrigger*
   */
  antlrcpp::Any visitDropTrigger(MemgraphCypher::DropTriggerContext *ctx) override;

  /**
   * @return ShowTriggers*
   */
  antlrcpp::Any visitShowTriggers(MemgraphCypher::ShowTriggersContext *ctx) override;

  /**
   * @return IsolationLevelQuery*
   */
  antlrcpp::Any visitIsolationLevelQuery(MemgraphCypher::IsolationLevelQueryContext *ctx) override;

  /**
   * @return StorageModeQuery*
   */
  antlrcpp::Any visitStorageModeQuery(MemgraphCypher::StorageModeQueryContext *ctx) override;

  /**
   * @return CreateSnapshotQuery*
   */
  antlrcpp::Any visitCreateSnapshotQuery(MemgraphCypher::CreateSnapshotQueryContext *ctx) override;

  /**
   * @return RecoverSnapshotQuery*
   */
  antlrcpp::Any visitRecoverSnapshotQuery(MemgraphCypher::RecoverSnapshotQueryContext *ctx) override;

  /**
   * @return ShowSnapshotsQuery*
   */
  antlrcpp::Any visitShowSnapshotsQuery(MemgraphCypher::ShowSnapshotsQueryContext *ctx) override;

  /**
   * @return ShowNextSnapshotQuery*
   */
  antlrcpp::Any visitShowNextSnapshotQuery(MemgraphCypher::ShowNextSnapshotQueryContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitStreamQuery(MemgraphCypher::StreamQueryContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitCreateStream(MemgraphCypher::CreateStreamContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitConfigKeyValuePair(MemgraphCypher::ConfigKeyValuePairContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitConfigMap(MemgraphCypher::ConfigMapContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitKafkaCreateStream(MemgraphCypher::KafkaCreateStreamContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitKafkaCreateStreamConfig(MemgraphCypher::KafkaCreateStreamConfigContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitPulsarCreateStreamConfig(MemgraphCypher::PulsarCreateStreamConfigContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitPulsarCreateStream(MemgraphCypher::PulsarCreateStreamContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitCommonCreateStreamConfig(MemgraphCypher::CommonCreateStreamConfigContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitDropStream(MemgraphCypher::DropStreamContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitStartStream(MemgraphCypher::StartStreamContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitStartAllStreams(MemgraphCypher::StartAllStreamsContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitStopStream(MemgraphCypher::StopStreamContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitStopAllStreams(MemgraphCypher::StopAllStreamsContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitShowStreams(MemgraphCypher::ShowStreamsContext *ctx) override;

  /**
   * @return StreamQuery*
   */
  antlrcpp::Any visitCheckStream(MemgraphCypher::CheckStreamContext *ctx) override;

  /**
   * @return SettingQuery*
   */
  antlrcpp::Any visitSettingQuery(MemgraphCypher::SettingQueryContext *ctx) override;

  /**
   * @return SetSetting*
   */
  antlrcpp::Any visitSetSetting(MemgraphCypher::SetSettingContext *ctx) override;

  /**
   * @return ShowSetting*
   */
  antlrcpp::Any visitShowSetting(MemgraphCypher::ShowSettingContext *ctx) override;

  /**
   * @return ShowSettings*
   */
  antlrcpp::Any visitShowSettings(MemgraphCypher::ShowSettingsContext *ctx) override;

  /**
   * @return TransactionQueueQuery*
   */
  antlrcpp::Any visitTransactionQueueQuery(MemgraphCypher::TransactionQueueQueryContext *ctx) override;

  /**
   * @return SessionQuery*
   */
  antlrcpp::Any visitSessionQuery(MemgraphCypher::SessionQueryContext *ctx) override;

  /**
   * @return ShowTransactions*
   */
  antlrcpp::Any visitShowTransactions(MemgraphCypher::ShowTransactionsContext *ctx) override;

  /**
   * @return TerminateTransactions*
   */
  antlrcpp::Any visitTerminateTransactions(MemgraphCypher::TerminateTransactionsContext *ctx) override;

  /**
   * @return TransactionIdList*
   */
  antlrcpp::Any visitTransactionIdList(MemgraphCypher::TransactionIdListContext *ctx) override;

  /**
   * @return TerminateSessions*
   */
  antlrcpp::Any visitTerminateSessions(MemgraphCypher::TerminateSessionsContext *ctx) override;

  /**
   * @return TransactionQueueQuery*
   */
  antlrcpp::Any visitShowSessions(MemgraphCypher::ShowSessionsContext *ctx) override;

  /**
   * @return SessionIdList*
   */
  antlrcpp::Any visitSessionIdList(MemgraphCypher::SessionIdListContext *ctx) override;

  /**
   * @return VersionQuery*
   */
  antlrcpp::Any visitVersionQuery(MemgraphCypher::VersionQueryContext *ctx) override;

  /**
   * @return CypherUnion*
   */
  antlrcpp::Any visitCypherUnion(MemgraphCypher::CypherUnionContext *ctx) override;

  /**
   * @return SingleQuery*
   */
  antlrcpp::Any visitSingleQuery(MemgraphCypher::SingleQueryContext *ctx) override;

  /**
   * @return Clause* or vector<Clause*>!!!
   */
  antlrcpp::Any visitClause(MemgraphCypher::ClauseContext *ctx) override;

  /**
   * @return Match*
   */
  antlrcpp::Any visitCypherMatch(MemgraphCypher::CypherMatchContext *ctx) override;

  /**
   * @return Create*
   */
  antlrcpp::Any visitCreate(MemgraphCypher::CreateContext *ctx) override;

  /**
   * @return CallProcedure*
   */
  antlrcpp::Any visitCallProcedure(MemgraphCypher::CallProcedureContext *ctx) override;

  /**
   * @return std::string
   */
  antlrcpp::Any visitUserOrRoleName(MemgraphCypher::UserOrRoleNameContext *ctx) override;

  /**
   * @return std::pair<std::string, AuthQuery::UserOrRoleType>
   */
  antlrcpp::Any visitUserOrRole(MemgraphCypher::UserOrRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitCreateRole(MemgraphCypher::CreateRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitDropRole(MemgraphCypher::DropRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitShowRoles(MemgraphCypher::ShowRolesContext *ctx) override;

  /**
   * @return IndexQuery*
   */
  antlrcpp::Any visitCreateIndex(MemgraphCypher::CreateIndexContext *ctx) override;

  /**
   * @return IndexQuery*
   */
  antlrcpp::Any visitDropIndex(MemgraphCypher::DropIndexContext *ctx) override;

  antlrcpp::Any visitCreateGlobalVertexIndex(MemgraphCypher::CreateGlobalVertexIndexContext *ctx) override;

  antlrcpp::Any visitDropGlobalVertexIndex(MemgraphCypher::DropGlobalVertexIndexContext *ctx) override;

  /**
   * @return EdgeIndexQuery*
   */
  antlrcpp::Any visitCreateEdgeIndex(MemgraphCypher::CreateEdgeIndexContext *ctx) override;

  /**
   * @return EdgeIndexQuery*
   */
  antlrcpp::Any visitCreateEdgeIndexAlternativeSyntax(
      MemgraphCypher::CreateEdgeIndexAlternativeSyntaxContext *ctx) override;

  /**
   * @return EdgeIndexQuery*
   */
  antlrcpp::Any visitCreateGlobalEdgeIndex(MemgraphCypher::CreateGlobalEdgeIndexContext *ctx) override;

  /**
   * @return DropEdgeIndex*
   */
  antlrcpp::Any visitDropEdgeIndex(MemgraphCypher::DropEdgeIndexContext *ctx) override;

  /**
   * @return DropEdgeIndex*
   */
  antlrcpp::Any visitDropGlobalEdgeIndex(MemgraphCypher::DropGlobalEdgeIndexContext *ctx) override;

  /**
   * @return CreatePointIndexQuery*
   */
  antlrcpp::Any visitCreatePointIndex(MemgraphCypher::CreatePointIndexContext *ctx) override;

  /**
   * @return DropPointIndexQuery*
   */
  antlrcpp::Any visitDropPointIndex(MemgraphCypher::DropPointIndexContext *ctx) override;

  /**
   * @return CreateTextIndexQuery*
   */
  antlrcpp::Any visitCreateTextIndex(MemgraphCypher::CreateTextIndexContext *ctx) override;

  /**
   * @return DropTextIndexQuery*
   */
  antlrcpp::Any visitDropTextIndex(MemgraphCypher::DropTextIndexContext *ctx) override;

  /**
   * @return CreateTextEdgeIndexQuery*
   */
  antlrcpp::Any visitCreateTextEdgeIndex(MemgraphCypher::CreateTextEdgeIndexContext *ctx) override;

  template <typename LabelOrEdgeTypeIx>
  VectorIndexLabelsInfo<LabelOrEdgeTypeIx> ParseVectorIndexLabels(MemgraphCypher::VectorIndexLabelsContext *ctx);

  /**
   * @return CreateVectorIndexQuery*
   */
  antlrcpp::Any visitCreateVectorIndex(MemgraphCypher::CreateVectorIndexContext *ctx) override;

  /**
   * @return DropVectorIndexQuery*
   */
  antlrcpp::Any visitDropVectorIndex(MemgraphCypher::DropVectorIndexContext *ctx) override;

  /**
   * @return CreateCreateVectorEdgeIndexQuery*
   */
  antlrcpp::Any visitCreateVectorEdgeIndex(MemgraphCypher::CreateVectorEdgeIndexContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitCreateUser(MemgraphCypher::CreateUserContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitSetPassword(MemgraphCypher::SetPasswordContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitChangePassword(MemgraphCypher::ChangePasswordContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitDropUser(MemgraphCypher::DropUserContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitShowCurrentUser(MemgraphCypher::ShowCurrentUserContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitShowCurrentRole(MemgraphCypher::ShowCurrentRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitShowUsers(MemgraphCypher::ShowUsersContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitSetRole(MemgraphCypher::SetRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitClearRole(MemgraphCypher::ClearRoleContext *ctx) override;

  antlrcpp::Any visitGrantRole(MemgraphCypher::GrantRoleContext *ctx) override;

  antlrcpp::Any visitRevokeRole(MemgraphCypher::RevokeRoleContext *ctx) override;

  void extractPrivilege(AuthQuery *auth, antlropencypher::MemgraphCypher::PrivilegeContext *privilege);

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitGrantPrivilege(MemgraphCypher::GrantPrivilegeContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitDenyPrivilege(MemgraphCypher::DenyPrivilegeContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitPrivilegesList(MemgraphCypher::PrivilegesListContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitRevokePrivilege(MemgraphCypher::RevokePrivilegeContext *ctx) override;

  /**
   * @return std::pair<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>,
                       std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>>
   */
  antlrcpp::Any visitEntityPrivilegeList(MemgraphCypher::EntityPrivilegeListContext *ctx) override;

  antlrcpp::Any visitGrantPropertyPermission(MemgraphCypher::GrantPropertyPermissionContext *ctx) override;
  antlrcpp::Any visitDenyPropertyPermission(MemgraphCypher::DenyPropertyPermissionContext *ctx) override;
  antlrcpp::Any visitRevokePropertyPermission(MemgraphCypher::RevokePropertyPermissionContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitGrantImpersonateUser(MemgraphCypher::GrantImpersonateUserContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitDenyImpersonateUser(MemgraphCypher::DenyImpersonateUserContext *ctx) override;

  /**
   * @return std::vector<std::string>
   */
  antlrcpp::Any visitLabelEntitiesList(MemgraphCypher::LabelEntitiesListContext *ctx) override;

  /**
   * @return std::vector<std::string>
   */
  antlrcpp::Any visitEdgeTypeEntity(MemgraphCypher::EdgeTypeEntityContext *ctx) override;

  /**
   * @return std::string
   */
  antlrcpp::Any visitWildcardName(MemgraphCypher::WildcardNameContext *ctx) override;

  /**
   * @return AuthQuery::FineGrainedPrivilege
   */
  antlrcpp::Any visitGranularPrivilege(MemgraphCypher::GranularPrivilegeContext *ctx) override;

  /**
   * @return std::vector<AuthQuery::FineGrainedPrivilege>
   */
  antlrcpp::Any visitGranularPrivilegeList(MemgraphCypher::GranularPrivilegeListContext *ctx) override;

  /**
   * @return AuthQuery::Privilege
   */
  antlrcpp::Any visitPrivilege(MemgraphCypher::PrivilegeContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitShowPrivileges(MemgraphCypher::ShowPrivilegesContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitShowRoleForUser(MemgraphCypher::ShowRoleForUserContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitShowUsersForRole(MemgraphCypher::ShowUsersForRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitGrantDatabaseToUserOrRole(MemgraphCypher::GrantDatabaseToUserOrRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitDenyDatabaseToUserOrRole(MemgraphCypher::DenyDatabaseToUserOrRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitRevokeDatabaseFromUserOrRole(MemgraphCypher::RevokeDatabaseFromUserOrRoleContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitShowDatabasePrivileges(MemgraphCypher::ShowDatabasePrivilegesContext *ctx) override;

  /**
   * @return AuthQuery*
   */
  antlrcpp::Any visitSetMainDatabase(MemgraphCypher::SetMainDatabaseContext *ctx) override;

  /**
   * @return Return*
   */
  antlrcpp::Any visitCypherReturn(MemgraphCypher::CypherReturnContext *ctx) override;

  /**
   * @return Return*
   */
  antlrcpp::Any visitReturnBody(MemgraphCypher::ReturnBodyContext *ctx) override;

  /**
   * @return ReturnBody holding only ORDER BY, SKIP and LIMIT: those of a WITH or RETURN projection, or of a
   * standalone clause, which `visitClause` makes a `WITH *`.
   */
  antlrcpp::Any visitOrderSkipLimit(MemgraphCypher::OrderSkipLimitContext *ctx) override;

  /**
   * @return pair<bool, vector<NamedExpression*>> first member is true if
   * asterisk was found in return
   * expressions.
   */
  antlrcpp::Any visitReturnItems(MemgraphCypher::ReturnItemsContext *ctx) override;

  /**
   * @return vector<NamedExpression*>
   */
  antlrcpp::Any visitReturnItem(MemgraphCypher::ReturnItemContext *ctx) override;

  /**
   * @return vector<SortItem>
   */
  antlrcpp::Any visitOrder(MemgraphCypher::OrderContext *ctx) override;

  /**
   * @return SortItem
   */
  antlrcpp::Any visitSortItem(MemgraphCypher::SortItemContext *ctx) override;

  /**
   * @return NodeAtom*
   */
  antlrcpp::Any visitNodePattern(MemgraphCypher::NodePatternContext *ctx) override;

  /**
   * @return vector<LabelIx>
   */
  antlrcpp::Any visitNodeLabels(MemgraphCypher::NodeLabelsContext *ctx) override;

  /**
   * @return LabelTerm
   */
  antlrcpp::Any visitNodeLabelExpression(MemgraphCypher::NodeLabelExpressionContext *ctx) override;

  antlrcpp::Any visitPatternLabelExpression(MemgraphCypher::PatternLabelExpressionContext *ctx) override;

  /// The label term a ':'-separated run of segments names. Shared by the two label-expression rules, which
  /// carry the same segments and differ only in how their '|' loop decides to leave.
  template <typename TSegment>
  LabelTerm LabelExpressionFrom(const std::vector<TSegment *> &segments);

  /**
   * @return unordered_map<PropertyIx, Expression*>
   */
  antlrcpp::Any visitProperties(MemgraphCypher::PropertiesContext *ctx) override;

  /**
   * @return map<std::string, Expression*>
   */
  antlrcpp::Any visitMapLiteral(MemgraphCypher::MapLiteralContext *ctx) override;

  /**
   * @return MapProjectionData
   */
  antlrcpp::Any visitMapProjectionLiteral(MemgraphCypher::MapProjectionLiteralContext *ctx) override;

  /**
   * @return vector<Expression*>
   */
  antlrcpp::Any visitListLiteral(MemgraphCypher::ListLiteralContext *ctx) override;

  /**
   * @return PropertyIx
   */
  antlrcpp::Any visitPropertyKeyName(MemgraphCypher::PropertyKeyNameContext *ctx) override;

  /**
   * @return string
   */
  antlrcpp::Any visitSymbolicName(MemgraphCypher::SymbolicNameContext *ctx) override;

  /**
   * @return vector<Pattern*>
   */
  antlrcpp::Any visitPattern(MemgraphCypher::PatternContext *ctx) override;

  /**
   * @return Pattern*
   */
  antlrcpp::Any visitPatternPart(MemgraphCypher::PatternPartContext *ctx) override;

  /**
   * @return Pattern*
   */
  antlrcpp::Any visitForcePatternPart(MemgraphCypher::ForcePatternPartContext *ctx) override;

  /**
   * @return Pattern*
   */
  antlrcpp::Any visitPatternElement(MemgraphCypher::PatternElementContext *ctx) override;

  /**
   * @return Pattern*
   */
  antlrcpp::Any visitRelationshipsPattern(MemgraphCypher::RelationshipsPatternContext *ctx) override;

  /**
   * @return vector<pair<EdgeAtom*, NodeAtom*>>
   */
  antlrcpp::Any visitPatternElementChain(MemgraphCypher::PatternElementChainContext *ctx) override;

  /**
   *@return EdgeAtom*
   */
  antlrcpp::Any visitRelationshipPattern(MemgraphCypher::RelationshipPatternContext *ctx) override;

  /**
   * This should never be called. Everything is done directly in
   * visitRelationshipPattern.
   */
  antlrcpp::Any visitRelationshipDetail(MemgraphCypher::RelationshipDetailContext *ctx) override;

  /**
   * This should never be called. Everything is done directly in
   * visitRelationshipPattern.
   */
  antlrcpp::Any visitRelationshipLambda(MemgraphCypher::RelationshipLambdaContext *ctx) override;

  /**
   * @return vector<EdgeTypeIx>
   */
  antlrcpp::Any visitRelationshipTypes(MemgraphCypher::RelationshipTypesContext *ctx) override;

  /**
   * @return std::tuple<EdgeAtom::Type, Expression*, Expression*, Expression*>.
   */
  antlrcpp::Any visitVariableExpansion(MemgraphCypher::VariableExpansionContext *ctx) override;

  /**
   * Top level expression, does nothing.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression(MemgraphCypher::ExpressionContext *ctx) override;

  /**
   * OR.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression12(MemgraphCypher::Expression12Context *ctx) override;

  /**
   * XOR.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression11(MemgraphCypher::Expression11Context *ctx) override;

  /**
   * AND.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression10(MemgraphCypher::Expression10Context *ctx) override;

  /**
   * NOT.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression9(MemgraphCypher::Expression9Context *ctx) override;

  /**
   * Comparisons.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression8(MemgraphCypher::Expression8Context *ctx) override;

  /**
   * Never call this. Everything related to generating code for comparison
   * operators should be done in visitExpression8.
   */
  antlrcpp::Any visitPartialComparisonExpression(MemgraphCypher::PartialComparisonExpressionContext *ctx) override;

  /**
   * IS NULL, IS NOT NULL, STARTS WITH, ENDS WITH, =~, ...
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression7(MemgraphCypher::Expression7Context *ctx) override;

  /**
   * Addition and subtraction.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression6(MemgraphCypher::Expression6Context *ctx) override;

  /**
   * Multiplication, division, modding.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression5(MemgraphCypher::Expression5Context *ctx) override;

  /**
   * Exponentiation.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression4(MemgraphCypher::Expression4Context *ctx) override;

  /**
   * Unary minus and plus.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression3(MemgraphCypher::Expression3Context *ctx) override;

  /**
   * Does nothing, everything is done in visitExpression7.
   *
   * @return Expression*
   */
  antlrcpp::Any visitStringAndNullOperators(MemgraphCypher::StringAndNullOperatorsContext *ctx) override;

  /**
   * Does nothing, everything is done in visitExpression2b.
   */
  antlrcpp::Any visitListIndexingOrSlicing(MemgraphCypher::ListIndexingOrSlicingContext *ctx) override;

  /**
   * Node labels test.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression2a(MemgraphCypher::Expression2aContext *ctx) override;

  /**
   * Property lookup, list indexing and slicing.
   *
   * @return Expression*
   */
  antlrcpp::Any visitExpression2b(MemgraphCypher::Expression2bContext *ctx) override;

  /**
   * Literals, params, list comprehension...
   *
   * @return Expression*
   */
  antlrcpp::Any visitAtom(MemgraphCypher::AtomContext *ctx) override;

  /**
   * @return ParameterLookup*
   */
  antlrcpp::Any visitParameter(MemgraphCypher::ParameterContext *ctx) override;

  /**
   * @return SubqueryExpression* (Expression)
   */
  antlrcpp::Any visitExistsExpression(MemgraphCypher::ExistsExpressionContext *ctx) override;

  /**
   * The body every brace form shares. The spellings differ only in their fold - and the construct their errors name
   * follows from it - so the keyword is read at the `atom` level and passed in here.
   *
   * @return SubqueryExpression* (Expression)
   */
  Expression *BuildSubqueryFold(MemgraphCypher::SubqueryBodyContext *ctx, SubqueryExpression::Fold fold);

  /**
   * @return pattern comprehension (Expression)
   */
  antlrcpp::Any visitPatternComprehension(MemgraphCypher::PatternComprehensionContext *ctx) override;

  /**
   * @return SubqueryExpression* (Expression)
   * PatternExpression behaves the same way as ExistsExpression
   */
  antlrcpp::Any visitPatternExpression(MemgraphCypher::PatternExpressionContext *ctx) override;

  /**
   * @return Expression*
   */
  antlrcpp::Any visitParenthesizedExpression(MemgraphCypher::ParenthesizedExpressionContext *ctx) override;

  /**
   * @return Expression*
   */
  antlrcpp::Any visitFunctionInvocation(MemgraphCypher::FunctionInvocationContext *ctx) override;

  /**
   * @return string - uppercased
   */
  antlrcpp::Any visitFunctionName(MemgraphCypher::FunctionNameContext *ctx) override;

  /**
   * @return Expression*
   */
  antlrcpp::Any visitLiteral(MemgraphCypher::LiteralContext *ctx) override;

  /**
   * Convert escaped string from a query to unescaped utf8 string.
   *
   * @return string
   */
  antlrcpp::Any visitStringLiteral(const std::string &escaped);

  /**
   * @return bool
   */
  antlrcpp::Any visitBooleanLiteral(MemgraphCypher::BooleanLiteralContext *ctx) override;

  /**
   * @return TypedValue with either double or int
   */
  antlrcpp::Any visitNumberLiteral(MemgraphCypher::NumberLiteralContext *ctx) override;

  /**
   * @return int64_t
   */
  antlrcpp::Any visitIntegerLiteral(MemgraphCypher::IntegerLiteralContext *ctx) override;

  /**
   * @return double
   */
  antlrcpp::Any visitDoubleLiteral(MemgraphCypher::DoubleLiteralContext *ctx) override;

  /**
   * @return Delete*
   */
  antlrcpp::Any visitCypherDelete(MemgraphCypher::CypherDeleteContext *ctx) override;

  /**
   * @return Where*
   */
  antlrcpp::Any visitWhere(MemgraphCypher::WhereContext *ctx) override;

  /**
   * return vector<Clause*>
   */
  antlrcpp::Any visitSet(MemgraphCypher::SetContext *ctx) override;

  /**
   * @return Clause*
   */
  antlrcpp::Any visitSetItem(MemgraphCypher::SetItemContext *ctx) override;

  /**
   * return vector<Clause*>
   */
  antlrcpp::Any visitRemove(MemgraphCypher::RemoveContext *ctx) override;

  /**
   * @return Clause*
   */
  antlrcpp::Any visitRemoveItem(MemgraphCypher::RemoveItemContext *ctx) override;

  /**
   * @return PropertyLookup*
   */
  antlrcpp::Any visitPropertyExpression(MemgraphCypher::PropertyExpressionContext *ctx) override;

  /**
   * @return IfOperator*
   */
  antlrcpp::Any visitCaseExpression(MemgraphCypher::CaseExpressionContext *ctx) override;

  /**
   * Never call this. Ast generation for this production is done in
   * @c visitCaseExpression.
   */
  antlrcpp::Any visitCaseAlternatives(MemgraphCypher::CaseAlternativesContext *ctx) override;

  /**
   * @return With*
   */
  antlrcpp::Any visitWith(MemgraphCypher::WithContext *ctx) override;

  /**
   * @return Merge*
   */
  antlrcpp::Any visitMerge(MemgraphCypher::MergeContext *ctx) override;

  /**
   * @return Unwind*
   */
  antlrcpp::Any visitUnwind(MemgraphCypher::UnwindContext *ctx) override;

  /**
   * Never call this. Ast generation for these expressions should be done by
   * explicitly visiting the members of @c FilterExpressionContext.
   */
  antlrcpp::Any visitFilterExpression(MemgraphCypher::FilterExpressionContext *) override;

  /**
   * @return Foreach*
   */
  antlrcpp::Any visitForeach(MemgraphCypher::ForeachContext *ctx) override;

  /**
   * @return ShowConfigQuery*
   */
  antlrcpp::Any visitShowConfigQuery(MemgraphCypher::ShowConfigQueryContext *ctx) override;

  /**
   * @return ShowQueryCallableMappingsQuery*
   */
  antlrcpp::Any visitShowQueryCallableMappingsQuery(
      MemgraphCypher::ShowQueryCallableMappingsQueryContext *ctx) override;

  /**
   * @return ParameterQuery*
   */
  antlrcpp::Any visitParameterQuery(MemgraphCypher::ParameterQueryContext *ctx) override;

  /**
   * @return ParameterQuery*
   */
  antlrcpp::Any visitSetParameter(MemgraphCypher::SetParameterContext *ctx) override;

  /**
   * @return ParameterQuery*
   */
  /**
   * @return ParameterQuery*
   */
  antlrcpp::Any visitUnsetParameter(MemgraphCypher::UnsetParameterContext *ctx) override;

  /**
   * @return ParameterQuery*
   */
  antlrcpp::Any visitShowParameters(MemgraphCypher::ShowParametersContext *ctx) override;

  /**
   * @return ParameterQuery*
   */
  antlrcpp::Any visitDeleteAllParameters(MemgraphCypher::DeleteAllParametersContext *ctx) override;

  /**
   * @return CallSubquery*
   */
  antlrcpp::Any visitCallSubquery(MemgraphCypher::CallSubqueryContext *ctx) override;

  /// What a WHEN body yields. All branches of one conditional must agree.
  enum class ConditionalKind : uint8_t { kReturns, kUpdates, kStandaloneCall };

  struct ConditionalQuery {
    CypherQuery *query;
    ConditionalKind kind;
  };

  /// `WHEN ... THEN ... ELSE ...` as a query holding one ConditionalBranches clause.
  ConditionalQuery VisitConditionalQuery(MemgraphCypher::ConditionalQueryContext *ctx);
  ConditionalQuery VisitConditionalBody(MemgraphCypher::ConditionalBodyContext *ctx);

  /**
   * @return MultiDatabaseQuery*
   */
  antlrcpp::Any visitCreateDatabase(MemgraphCypher::CreateDatabaseContext *ctx) override;

  /**
   * @return MultiDatabaseQuery*
   */
  antlrcpp::Any visitDropDatabase(MemgraphCypher::DropDatabaseContext *ctx) override;

  /**
   * @return RenameDatabaseQuery*
   */
  antlrcpp::Any visitRenameDatabase(MemgraphCypher::RenameDatabaseContext *ctx) override;

  /**
   * @return MultiDatabaseQuery* (action=SUSPEND)
   */
  antlrcpp::Any visitSuspendDatabase(MemgraphCypher::SuspendDatabaseContext *ctx) override;

  /**
   * @return MultiDatabaseQuery* (action=RESUME)
   */
  antlrcpp::Any visitResumeDatabase(MemgraphCypher::ResumeDatabaseContext *ctx) override;

  /**
   * @return Expression* -- PrimitiveLiteral, or ParameterLookup for a StringLiteral on a cached AST
   */
  antlrcpp::Any visitBranchName(MemgraphCypher::BranchNameContext *ctx) override;

  /**
   * @return VersioningQuery* (action=CREATE_BRANCH)
   */
  antlrcpp::Any visitCreateBranch(MemgraphCypher::CreateBranchContext *ctx) override;

  /**
   * @return VersioningQuery* (action=DROP_BRANCH)
   */
  antlrcpp::Any visitDropBranch(MemgraphCypher::DropBranchContext *ctx) override;

  /**
   * @return VersioningQuery* (action=USE_BRANCH)
   */
  antlrcpp::Any visitUseBranch(MemgraphCypher::UseBranchContext *ctx) override;

  /**
   * @return VersioningQuery* (action=SHOW_BRANCH)
   */
  antlrcpp::Any visitShowBranch(MemgraphCypher::ShowBranchContext *ctx) override;

  /**
   * @return VersioningQuery* (action=SHOW_BRANCHES)
   */
  antlrcpp::Any visitShowBranches(MemgraphCypher::ShowBranchesContext *ctx) override;

  /**
   * @return UseDatabaseQuery*
   */
  antlrcpp::Any visitUseDatabase(MemgraphCypher::UseDatabaseContext *ctx) override;

  /**
   * @return ShowDatabaseQuery*
   */
  antlrcpp::Any visitShowDatabase(MemgraphCypher::ShowDatabaseContext *ctx) override;

  /**
   * @return ShowDatabasesQuery*
   */
  antlrcpp::Any visitShowDatabases(MemgraphCypher::ShowDatabasesContext *ctx) override;

  antlrcpp::Any visitShowMemoryInfo(MemgraphCypher::ShowMemoryInfoContext *ctx) override;

  /**
   * @return CreateEnumQuery*
   */
  antlrcpp::Any visitCreateEnumQuery(MemgraphCypher::CreateEnumQueryContext *ctx) override;

  /**
   * @return ShowEnumsQuery*
   */
  antlrcpp::Any visitShowEnumsQuery(MemgraphCypher::ShowEnumsQueryContext *ctx) override;

  /**
   * @return AlterEnumAddValueQuery*
   */
  antlrcpp::Any visitAlterEnumAddValueQuery(MemgraphCypher::AlterEnumAddValueQueryContext *ctx) override;

  /**
   * @return AlterEnumUpdateValueQuery*
   */
  antlrcpp::Any visitAlterEnumUpdateValueQuery(MemgraphCypher::AlterEnumUpdateValueQueryContext *ctx) override;

  /**
   * @return AlterEnumRemoveValueQuery*
   */
  antlrcpp::Any visitAlterEnumRemoveValueQuery(MemgraphCypher::AlterEnumRemoveValueQueryContext *ctx) override;

  /**
   * @return DropEnumQuery*
   */
  antlrcpp::Any visitDropEnumQuery(MemgraphCypher::DropEnumQueryContext *ctx) override;

  /**
   * @return ShowSchemaInfoQuery*
   */
  antlrcpp::Any visitShowSchemaInfoQuery(MemgraphCypher::ShowSchemaInfoQueryContext *ctx) override;

  /**
   * @return ReloadSSLQuery*
   */
  antlrcpp::Any visitReloadSSLQuery(MemgraphCypher::ReloadSSLQueryContext *ctx) override;

  /**
   * @return TtlQuery*
   */
  antlrcpp::Any visitTtlQuery(MemgraphCypher::TtlQueryContext *ctx) override;

  /**
   * @return SetSessionTraceQuery*
   */
  antlrcpp::Any visitSetSessionTraceQuery(MemgraphCypher::SetSessionTraceQueryContext *ctx) override;

  /**
   * @return SessionSettingQuery*
   */
  antlrcpp::Any visitSessionSettingQuery(MemgraphCypher::SessionSettingQueryContext *ctx) override;

  /**
   * @return SessionSettingQuery*
   */
  antlrcpp::Any visitSetSessionSetting(MemgraphCypher::SetSessionSettingContext *ctx) override;

  /**
   * @return SessionSettingQuery*
   */
  antlrcpp::Any visitResetSessionSetting(MemgraphCypher::ResetSessionSettingContext *ctx) override;

  /**
   * @return std::pair<std::string, UserProfileQuery::LimitValueResult>
   */
  antlrcpp::Any visitLimitKV(MemgraphCypher::LimitKVContext *ctx) override;

  /**
   * @return std::vector<std::pair<std::string, UserProfileQuery::LimitValueResult>>
   */
  antlrcpp::Any visitListOfLimits(MemgraphCypher::ListOfLimitsContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitCreateUserProfile(MemgraphCypher::CreateUserProfileContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitDropUserProfile(MemgraphCypher::DropUserProfileContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitShowUserProfiles(MemgraphCypher::ShowUserProfilesContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitShowUserProfile(MemgraphCypher::ShowUserProfileContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitShowUserProfileForUser(MemgraphCypher::ShowUserProfileForUserContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitShowUserProfileForProfile(MemgraphCypher::ShowUserProfileForProfileContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitSetUserProfile(MemgraphCypher::SetUserProfileContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitClearUserProfile(MemgraphCypher::ClearUserProfileContext *ctx) override;

  /**
   * @return UserProfileQuery*
   */
  antlrcpp::Any visitShowResourceConsumption(MemgraphCypher::ShowResourceConsumptionContext *ctx) override;

  antlrcpp::Any visitDescriptionQuery(MemgraphCypher::DescriptionQueryContext *ctx) override;
  antlrcpp::Any visitSetDescription(MemgraphCypher::SetDescriptionContext *ctx) override;
  antlrcpp::Any visitDeleteDescription(MemgraphCypher::DeleteDescriptionContext *ctx) override;
  antlrcpp::Any visitShowDescriptions(MemgraphCypher::ShowDescriptionsContext *ctx) override;
  void FillDescriptionTarget(MemgraphCypher::DescriptionTargetContext *ctx, DescriptionQuery *description_query);

 public:
  Query *query() { return query_; }

  const static std::string kAnonPrefix;

  struct QueryInfo {
    bool is_cacheable{true};
    bool has_load_csv{false};
    bool has_load_parquet{false};
    bool has_load_jsonl{false};
    bool has_schema_assert{false};
  };

  const auto &GetQueryInfo() const { return query_info_; }

 private:
  LabelIx AddLabel(const std::string &name);
  PropertyIx AddProperty(const std::string &name);
  EdgeTypeIx AddEdgeType(const std::string &name);

  /// The labels one `labelName` leaf stands for. A `$param` bound to a list stands for several, read as a
  /// conjunction, which is what the colon form has always done with such a parameter.
  std::vector<QueryLabelType> LabelsFromLabelName(MemgraphCypher::LabelNameContext *ctx);
  LabelTerm LabelTermFrom(MemgraphCypher::LabelLeafContext *ctx);
  std::vector<LabelIx> LabelsFromParameter(MemgraphCypher::ParameterContext *ctx);

  /// A `variable.prop` label, which only CREATE accepts.
  Expression *PropertyLookupLabel(MemgraphCypher::VariableContext *variable_ctx,
                                  const std::vector<MemgraphCypher::PropertyLookupContext *> &lookups);
  Expression *PropertyLookupLabelFrom(MemgraphCypher::PropertyLookupLabelContext *ctx);
  SubscriptOperator *DynamicPropertyTarget(MemgraphCypher::Expression2bContext *ctx);
  /// The `$(x)`, `$all(x)` or `$any(x)` leaf; `PropertyLookupLabelFrom` reads the property-lookup `m.k` one.
  LabelTerm RuntimeLabelFrom(MemgraphCypher::DynamicLabelLeafContext *ctx);

  /// Build the label term one parsed operator expression stands for, flattening nested `&`/`|` and
  /// dropping parentheses. Nothing else is simplified: `!!A` and `A&!A` survive as written.
  LabelTerm LabelTermFrom(MemgraphCypher::LabelTermContext *ctx);
  LabelTerm LabelTermFrom(MemgraphCypher::LabelTermAndContext *ctx);
  LabelTerm LabelTermFrom(MemgraphCypher::LabelTermNotContext *ctx);
  LabelTerm LabelTermFrom(MemgraphCypher::LabelTermAtomContext *ctx);
  LabelTerm LabelTermFrom(MemgraphCypher::ParenLabelTermContext *ctx);
  LabelTerm LabelTermFrom(MemgraphCypher::PatternLabelTermContext *ctx);
  LabelTerm LabelTermFrom(MemgraphCypher::PatternLabelAndContext *ctx);
  LabelTerm LabelTermFrom(MemgraphCypher::PatternLabelConjunctContext *ctx);

  ParsingContext context_;
  AstStorage *storage_;

  std::unordered_map<uint8_t, std::variant<Expression *, std::string, std::vector<std::string>,
                                           std::unordered_map<Expression *, Expression *>>>
      memory_;
  // Set of identifiers from queries.
  std::unordered_set<std::string> users_identifiers;
  // Identifiers that user didn't name.
  std::vector<Identifier **> anonymous_identifiers;
  Query *query_ = nullptr;
  // How deep the expression tree is down the path being built right now, counting the levels that
  // the chain loops add without recursing. Raised before an operand is visited and lowered after, so
  // a chain written inside another adds to it.
  std::size_t expression_depth_ = 0;
  // All return items which are not variables must be aliased in with.
  // We use this variable in visitReturnItem to check if we are in with or
  // return.
  bool in_with_ = false;
  // Flag to indicate if we are parsing an EXISTS subquery
  bool parsing_subquery_body_ = false;
  Parameters *parameters_;
  // Token positions of `$name` parameters, mapped to their unescaped names. Stripped literals are not in here.
  std::unordered_map<int32_t, std::string> parameter_names_;

  QueryInfo query_info_;
};
}  // namespace memgraph::query::frontend
