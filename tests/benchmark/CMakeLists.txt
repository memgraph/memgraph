set(test_prefix ${test_bench_prefix})

find_package(gflags REQUIRED)
find_package(antlr4-runtime REQUIRED)
find_package(range-v3 REQUIRED)
find_package(absl REQUIRED)
find_package(Boost REQUIRED)

include_directories(${antlr4-runtime_INCLUDE_DIR})



# Build a benchmark executable and attach it to the memgraph__benchmark target
# without registering a ctest. CI selects the benchmarks it runs by ctest name, so
# one added this way is still built, and so cannot bit-rot, but no CI job runs it.
# Use it for benchmarks meant to be run by hand.
function(add_local_benchmark test_cpp)
  # get exec name (remove extension from the abs path)
  get_filename_component(exec_name ${test_cpp} NAME_WE)
  set(target_name ${test_prefix}${exec_name})
  add_executable(${target_name} ${test_cpp} ${ARGN})
  # OUTPUT_NAME sets the real name of a target when it is built and can be
  # used to help create two targets of the same name even though CMake
  # requires unique logical target names
  set_target_properties(${target_name} PROPERTIES OUTPUT_NAME ${exec_name})
  target_link_libraries(${target_name} benchmark::benchmark gflags mg-memory)
  add_dependencies(memgraph__benchmark ${target_name})
endfunction(add_local_benchmark)

# Build a benchmark and register it as a ctest labeled "benchmark", which is what
# makes a CI job run it.
function(add_benchmark test_cpp)
  add_local_benchmark(${test_cpp} ${ARGN})
  get_filename_component(exec_name ${test_cpp} NAME_WE)
  set(target_name ${test_prefix}${exec_name})
  # register test - use modern add_test with COMMAND to get absolute path
  add_test(NAME ${target_name} COMMAND $<TARGET_FILE:${target_name}>)
  set_tests_properties(${target_name} PROPERTIES LABELS "benchmark")
endfunction(add_benchmark)

add_benchmark(data_structures/ring_buffer.cpp)
target_link_libraries(${test_prefix}ring_buffer mg-utils)

add_benchmark(data_structures/flat_hash_set.cpp)
target_link_libraries(${test_prefix}flat_hash_set absl::flat_hash_set Boost::headers)

add_benchmark(data_structures/flat_hash_map.cpp)
target_link_libraries(${test_prefix}flat_hash_map absl::flat_hash_map Boost::headers)

add_benchmark(query/eval.cpp)
target_link_libraries(${test_prefix}eval mg-query)

add_benchmark(query/reduce_string.cpp)
target_link_libraries(${test_prefix}reduce_string mg-query)

add_benchmark(query/label_wildcard.cpp)
target_link_libraries(${test_prefix}label_wildcard mg-query)

add_benchmark(query/execution.cpp ${CMAKE_SOURCE_DIR}/src/glue/communication.cpp)
target_link_libraries(${test_prefix}execution mg-query mg-communication)

add_benchmark(query/aggregation.cpp)
target_link_libraries(${test_prefix}aggregation mg-query)

add_benchmark(query/typed_value_ops.cpp)
target_link_libraries(${test_prefix}typed_value_ops mg-query)

add_benchmark(query/typed_value_set.cpp)
target_link_libraries(${test_prefix}typed_value_set mg-query absl::flat_hash_set Boost::headers)

add_benchmark(query/expression_lowering.cpp)
target_link_libraries(${test_prefix}expression_lowering mg-query)

if(MG_ENTERPRISE)
    add_benchmark(query/property_permission.cpp)
    target_link_libraries(${test_prefix}property_permission mg-query mg-glue mg-auth)

    # Run by hand: compares branch write paths across changes; nothing tracks a baseline for it.
    add_local_benchmark(versioning_branch_writes.cpp)
    target_link_libraries(${test_prefix}versioning_branch_writes mg::versioning mg::storage mg-memory-utils)
    target_include_directories(${test_prefix}versioning_branch_writes PRIVATE ${CMAKE_SOURCE_DIR}/tests/unit)

    # Run by hand: GidTable lookups against the sharded map they replaced.
    add_local_benchmark(versioning_overlay_lookup.cpp)
    target_link_libraries(${test_prefix}versioning_overlay_lookup mg::versioning mg::storage mg-memory-utils)

    # Run by hand: ns per edge of expanding a 1M-edge hub on a branch (overlay edge gate) against main.
    add_local_benchmark(versioning_branch_reads.cpp)
    target_link_libraries(${test_prefix}versioning_branch_reads mg::versioning mg::storage mg-memory-utils)
    target_include_directories(${test_prefix}versioning_branch_reads PRIVATE ${CMAKE_SOURCE_DIR}/tests/unit)
endif()

add_benchmark(query/planner.cpp)
target_link_libraries(${test_prefix}planner mg-query)

add_benchmark(query/plan_v2_extract.cpp)
target_link_libraries(${test_prefix}plan_v2_extract mg-query)

add_local_benchmark(query/plan_v2_rewrite_saturation.cpp)
target_link_libraries(${test_prefix}plan_v2_rewrite_saturation mg-query)

add_benchmark(query/profile.cpp)
target_link_libraries(${test_prefix}profile mg-query)

add_benchmark(query/accessor_free_dispatch.cpp ${CMAKE_SOURCE_DIR}/src/glue/communication.cpp)
target_link_libraries(${test_prefix}accessor_free_dispatch mg-query mg-communication mg-glue mg-dbms mg-license)
target_include_directories(${test_prefix}accessor_free_dispatch PRIVATE ${CMAKE_SOURCE_DIR}/tests/unit)
# Built everywhere so it cannot rot unnoticed, since no other target compiles it, but not run by ctest:
# it drives a whole interpreter against live storage to compare two execution paths, and nothing tracks a
# baseline for what it reports. Run it directly when working on that path.
set_tests_properties(${test_prefix}accessor_free_dispatch PROPERTIES DISABLED TRUE)

add_benchmark(query/stripped.cpp)
target_link_libraries(${test_prefix}stripped mg-query)

add_benchmark(query/parsing.cpp)
target_link_libraries(${test_prefix}parsing mg-query)

if (MG_ENTERPRISE)
add_benchmark(rpc.cpp)
target_link_libraries(${test_prefix}rpc mg-rpc)
endif()

add_benchmark(skip_list_random.cpp)
target_link_libraries(${test_prefix}skip_list_random mg-utils)

add_benchmark(skip_list_real_world.cpp)
target_link_libraries(${test_prefix}skip_list_real_world mg-utils)

add_benchmark(skip_list_same_item.cpp)
target_link_libraries(${test_prefix}skip_list_same_item mg-utils)

add_benchmark(skip_list_vs_stl.cpp)
target_link_libraries(${test_prefix}skip_list_vs_stl mg-utils)

add_benchmark(expansion.cpp ${CMAKE_SOURCE_DIR}/src/glue/communication.cpp)
target_link_libraries(${test_prefix}expansion mg-query mg-communication mg-license)

add_benchmark(storage_v2_gc.cpp)
target_link_libraries(${test_prefix}storage_v2_gc mg::storage)

add_benchmark(storage_v2_gc2.cpp)
target_link_libraries(${test_prefix}storage_v2_gc2 mg::storage)

add_benchmark(storage_v2_property_store.cpp)
target_link_libraries(${test_prefix}storage_v2_property_store mg::storage)

add_benchmark(storage_v2_property_compare.cpp)
target_link_libraries(${test_prefix}storage_v2_property_compare mg::storage)

add_benchmark(storage_v2_enum_store_bench.cpp)
target_link_libraries(${test_prefix}storage_v2_enum_store_bench mg::storage)

add_benchmark(storage_v2_edge_index_scan.cpp)
target_link_libraries(${test_prefix}storage_v2_edge_index_scan mg::storage)

add_local_benchmark(storage_v2_delete_edges.cpp)
target_link_libraries(${test_prefix}storage_v2_delete_edges mg::storage)

add_benchmark(storage_v2_label_property_index_predicate.cpp)
target_link_libraries(${test_prefix}storage_v2_label_property_index_predicate mg::storage)

add_benchmark(thread_safe_memory.cpp)
target_link_libraries(${test_prefix}thread_safe_memory mg-utils)

add_benchmark(stack_erase_if.cpp)
target_link_libraries(${test_prefix}stack_erase_if mg-utils)

# USearch index_dense benchmark: same source, two configs (builtin vs simsimd) to compare metric path.
# Uncomment to build and run locally.
#[[
set(usearch_bench_src usearch_index_add.cpp)
add_executable(${test_prefix}usearch_index_add_builtin ${usearch_bench_src})
set_target_properties(${test_prefix}usearch_index_add_builtin PROPERTIES OUTPUT_NAME usearch_index_add_builtin)
target_link_libraries(${test_prefix}usearch_index_add_builtin benchmark::benchmark gflags mg-memory usearch)
add_test(NAME ${test_prefix}usearch_index_add_builtin COMMAND $<TARGET_FILE:${test_prefix}usearch_index_add_builtin>)
set_tests_properties(${test_prefix}usearch_index_add_builtin PROPERTIES LABELS "benchmark")
add_dependencies(memgraph__benchmark ${test_prefix}usearch_index_add_builtin)

add_executable(${test_prefix}usearch_index_add_simsimd ${usearch_bench_src})
set_target_properties(${test_prefix}usearch_index_add_simsimd PROPERTIES OUTPUT_NAME usearch_index_add_simsimd)
target_link_libraries(${test_prefix}usearch_index_add_simsimd benchmark::benchmark gflags mg-memory usearch_simsimd)
add_test(NAME ${test_prefix}usearch_index_add_simsimd COMMAND $<TARGET_FILE:${test_prefix}usearch_index_add_simsimd>)
set_tests_properties(${test_prefix}usearch_index_add_simsimd PROPERTIES LABELS "benchmark")
add_dependencies(memgraph__benchmark ${test_prefix}usearch_index_add_simsimd)
]]

add_benchmark(memory_new_delete.cpp)
target_link_libraries(${test_prefix}memory_new_delete mg-utils)
