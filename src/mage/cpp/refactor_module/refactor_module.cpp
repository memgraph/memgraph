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

#include <mgp.hpp>

#include "algorithm/refactor.hpp"

extern "C" int mgp_init_module(struct mgp_module *module, struct mgp_memory *memory) {
  try {
    const mgp::MemoryDispatcherGuard guard{memory};

    // mgp::AddProcedure cannot declare a nullable result, so procedures that need one use the C API.
    {
      auto *proc = mgp::module_add_write_procedure(module, Refactor::kProcedureFrom, Refactor::From);
      const auto default_config = mgp::Value(mgp::Map{});
      mgp::proc_add_arg(proc, Refactor::kFromArg1, mgp::type_relationship());
      mgp::proc_add_arg(proc, Refactor::kFromArg2, mgp::type_node());
      mgp::proc_add_opt_arg(proc, Refactor::kFromArg3, mgp::type_map(), default_config.ptr());
      mgp::proc_add_result(proc, Refactor::kFromResult, mgp::type_nullable(mgp::type_relationship()));
      mgp::proc_add_result(proc, Refactor::kFromResultInput, mgp::type_int());
      mgp::proc_add_result(proc, Refactor::kFromResultOutput, mgp::type_nullable(mgp::type_relationship()));
      mgp::proc_add_result(proc, Refactor::kFromResultError, mgp::type_nullable(mgp::type_string()));
    }
    {
      auto *proc = mgp::module_add_write_procedure(module, Refactor::kProcedureTo, Refactor::To);
      const auto default_config = mgp::Value(mgp::Map{});
      mgp::proc_add_arg(proc, Refactor::kToArg1, mgp::type_relationship());
      mgp::proc_add_arg(proc, Refactor::kToArg2, mgp::type_node());
      mgp::proc_add_opt_arg(proc, Refactor::kToArg3, mgp::type_map(), default_config.ptr());
      mgp::proc_add_result(proc, Refactor::kToResult, mgp::type_nullable(mgp::type_relationship()));
      mgp::proc_add_result(proc, Refactor::kToResultInput, mgp::type_int());
      mgp::proc_add_result(proc, Refactor::kToResultOutput, mgp::type_nullable(mgp::type_relationship()));
      mgp::proc_add_result(proc, Refactor::kToResultError, mgp::type_nullable(mgp::type_string()));
    }

    AddProcedure(
        Refactor::Categorize,
        Refactor::kProcedureCategorize,
        mgp::ProcedureType::Write,
        {
            mgp::Parameter(Refactor::kArgumentsCatSourceKey, mgp::Type::String),
            mgp::Parameter(Refactor::kArgumentsCatRelType, mgp::Type::String),
            mgp::Parameter(Refactor::kArgumentsCatRelOutgoing, mgp::Type::Bool),
            mgp::Parameter(Refactor::kArgumentsCatLabelName, mgp::Type::String),
            mgp::Parameter(Refactor::kArgumentsCatPropKey, mgp::Type::String),
            mgp::Parameter(
                Refactor::kArgumentsCopyPropKeys, {mgp::Type::List, mgp::Type::String}, mgp::Value(mgp::List{})),
        },
        {mgp::Return(Refactor::kReturnCategorize, mgp::Type::String)},
        module,
        memory);

    {
      auto *proc = mgp::module_add_write_procedure(module, Refactor::kProcedureCloneNodes, Refactor::CloneNodes);
      const auto default_clone_rels = mgp::Value(false);
      const auto default_skip_props = mgp::Value(mgp::List{});
      mgp::proc_add_arg(proc, Refactor::kArgumentsNodesToClone, mgp::type_list(mgp::type_node()));
      mgp::proc_add_opt_arg(proc, Refactor::kArgumentsCloneRels, mgp::type_bool(), default_clone_rels.ptr());
      mgp::proc_add_opt_arg(
          proc, Refactor::kArgumentsSkipPropClone, mgp::type_list(mgp::type_string()), default_skip_props.ptr());
      mgp::proc_add_result(proc, Refactor::kResultClonedNodeId, mgp::type_int());
      mgp::proc_add_result(proc, Refactor::kResultNewNode, mgp::type_node());
      mgp::proc_add_result(proc, Refactor::kResultCloneNodeError, mgp::type_nullable(mgp::type_string()));
    }
    {
      auto *proc = mgp::module_add_write_procedure(module, Refactor::kProcedureCSFP, Refactor::CloneSubgraphFromPaths);
      const auto default_config = mgp::Value(mgp::Map{});
      mgp::proc_add_arg(proc, Refactor::kArgumentsPath, mgp::type_list(mgp::type_path()));
      mgp::proc_add_opt_arg(proc, Refactor::kArgumentsConfigMap, mgp::type_map(), default_config.ptr());
      mgp::proc_add_result(proc, Refactor::kResultClonedNodeId, mgp::type_int());
      mgp::proc_add_result(proc, Refactor::kResultNewNode, mgp::type_node());
      mgp::proc_add_result(proc, Refactor::kResultCloneNodeError, mgp::type_nullable(mgp::type_string()));
    }
    {
      auto *proc = mgp::module_add_write_procedure(module, Refactor::kProcedureCloneSubgraph, Refactor::CloneSubgraph);
      const auto default_rels = mgp::Value(mgp::List{});
      const auto default_config = mgp::Value(mgp::Map{});
      mgp::proc_add_arg(proc, Refactor::kArgumentsNodes, mgp::type_list(mgp::type_node()));
      mgp::proc_add_opt_arg(
          proc, Refactor::kArgumentsRels, mgp::type_list(mgp::type_relationship()), default_rels.ptr());
      mgp::proc_add_opt_arg(proc, Refactor::kArgumentsConfigMap, mgp::type_map(), default_config.ptr());
      mgp::proc_add_result(proc, Refactor::kResultClonedNodeId, mgp::type_int());
      mgp::proc_add_result(proc, Refactor::kResultNewNode, mgp::type_node());
      mgp::proc_add_result(proc, Refactor::kResultCloneNodeError, mgp::type_nullable(mgp::type_string()));
    }

    AddProcedure(Refactor::RenameLabel,
                 Refactor::kProcedureRenameLabel,
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(Refactor::kRenameLabelArg1, mgp::Type::String),
                  mgp::Parameter(Refactor::kRenameLabelArg2, mgp::Type::String),
                  mgp::Parameter(Refactor::kRenameLabelArg3, {mgp::Type::List, mgp::Type::Node})},
                 {mgp::Return(Refactor::kRenameLabelResult, mgp::Type::Int)},
                 module,
                 memory);

    AddProcedure(Refactor::RenameNodeProperty,
                 Refactor::kProcedureRenameNodeProperty,
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(Refactor::kRenameNodePropertyArg1, mgp::Type::String),
                  mgp::Parameter(Refactor::kRenameNodePropertyArg2, mgp::Type::String),
                  mgp::Parameter(Refactor::kRenameNodePropertyArg3, {mgp::Type::List, mgp::Type::Node})},
                 {mgp::Return(Refactor::kRenameNodePropertyResult, mgp::Type::Int)},
                 module,
                 memory);

    AddProcedure(Refactor::Invert,
                 std::string(Refactor::kProcedureInvert),
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(std::string(Refactor::kArgumentRelationship), mgp::Type::Any)},
                 {mgp::Return(std::string(Refactor::kResultIdInvert), mgp::Type::Int),
                  mgp::Return(std::string(Refactor::kResultRelationshipInvert), mgp::Type::Relationship),
                  mgp::Return(std::string(Refactor::kResultErrorInvert), mgp::Type::String)},
                 module,
                 memory);

    AddProcedure(Refactor::CollapseNode,
                 std::string(Refactor::kProcedureCollapseNode),
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(std::string(Refactor::kArgumentNodesCollapseNode), mgp::Type::Any),
                  mgp::Parameter(std::string(Refactor::kArgumentTypeCollapseNode), mgp::Type::String)},
                 {mgp::Return(std::string(Refactor::kReturnIdCollapseNode), mgp::Type::Int),
                  mgp::Return(std::string(Refactor::kReturnRelationshipCollapseNode), mgp::Type::Relationship)},
                 module,
                 memory);

    AddProcedure(Refactor::DeleteAndReconnect,
                 Refactor::kProcedureDeleteAndReconnect,
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(Refactor::kDeleteAndReconnectArg1, mgp::Type::Path),
                  mgp::Parameter(Refactor::kDeleteAndReconnectArg2, {mgp::Type::List, mgp::Type::Node}),
                  mgp::Parameter(Refactor::kDeleteAndReconnectArg3, mgp::Type::Map, mgp::Value(mgp::Map()))},
                 {mgp::Return(Refactor::kReturnDeleteAndReconnect1, {mgp::Type::List, mgp::Type::Node}),
                  mgp::Return(Refactor::kReturnDeleteAndReconnect2, {mgp::Type::List, mgp::Type::Relationship})},
                 module,
                 memory);

    AddProcedure(Refactor::ExtractNode,
                 Refactor::kProcedureExtractNode,
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(Refactor::kExtractNodeArg1, mgp::Type::Any),
                  mgp::Parameter(Refactor::kExtractNodeArg2, {mgp::Type::List, mgp::Type::String}),
                  mgp::Parameter(Refactor::kExtractNodeArg3, mgp::Type::String),
                  mgp::Parameter(Refactor::kExtractNodeArg4, mgp::Type::String)},
                 {mgp::Return(Refactor::kResultExtractNode1, mgp::Type::Int),
                  mgp::Return(Refactor::kResultExtractNode2, mgp::Type::Node),
                  mgp::Return(Refactor::kResultExtractNode3, mgp::Type::String)},
                 module,
                 memory);

    AddProcedure(Refactor::NormalizeAsBoolean,
                 Refactor::kProcedureNormalizeAsBoolean,
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(Refactor::kNormalizeAsBooleanArg1, mgp::Type::Any),
                  mgp::Parameter(Refactor::kNormalizeAsBooleanArg2, mgp::Type::String),
                  mgp::Parameter(Refactor::kNormalizeAsBooleanArg3, {mgp::Type::List, mgp::Type::Any}),
                  mgp::Parameter(Refactor::kNormalizeAsBooleanArg4, {mgp::Type::List, mgp::Type::Any})},
                 {},
                 module,
                 memory);

    AddProcedure(Refactor::RenameType,
                 Refactor::kProcedureRenameType,
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(Refactor::kRenameTypeArg1, mgp::Type::String),
                  mgp::Parameter(Refactor::kRenameTypeArg2, mgp::Type::String),
                  mgp::Parameter(Refactor::kRenameTypeArg3, {mgp::Type::List, mgp::Type::Relationship})},
                 {mgp::Return(Refactor::kResultRenameType, mgp::Type::Int)},
                 module,
                 memory);

    AddProcedure(
        Refactor::RenameTypeProperty,
        std::string(Refactor::kProcedureRenameTypeProperty),
        mgp::ProcedureType::Write,
        {mgp::Parameter(std::string(Refactor::kRenameTypePropertyArg1), mgp::Type::String),
         mgp::Parameter(std::string(Refactor::kRenameTypePropertyArg2), mgp::Type::String),
         mgp::Parameter(std::string(Refactor::kRenameTypePropertyArg3), {mgp::Type::List, mgp::Type::Relationship})},
        {mgp::Return(std::string(Refactor::kRenameTypePropertyResult), mgp::Type::Int)},
        module,
        memory);

    AddProcedure(Refactor::MergeNodes,
                 Refactor::kProcedureMergeNodes,
                 mgp::ProcedureType::Write,
                 {mgp::Parameter(Refactor::kMergeNodesArgNodes, {mgp::Type::List, mgp::Type::Node}),
                  mgp::Parameter(Refactor::kMergeNodesArgConfig, mgp::Type::Map, mgp::Value(mgp::Map{}))},
                 {mgp::Return(Refactor::kMergeNodesResult, mgp::Type::Node)},
                 module,
                 memory);

  } catch (const std::exception &e) {
    return 1;
  }

  return 0;
}

extern "C" int mgp_shutdown_module() { return 0; }
