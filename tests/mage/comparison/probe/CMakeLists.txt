# Builds the attribution probe as a standalone query module, against the
# in-tree query module headers. It links nothing: the mgp_* entry points are
# resolved from the Memgraph process that loads it, so the module can be dropped
# into any 3.x instance, including the published Docker image.
#
#   cmake -B build -S . -DCMAKE_BUILD_TYPE=Release
#   cmake --build build

cmake_minimum_required(VERSION 3.16)
project(mage_probe_module CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT MEMGRAPH_INCLUDE_DIR)
    get_filename_component(MEMGRAPH_INCLUDE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../../../../include" ABSOLUTE)
endif()

add_library(probe SHARED probe_module.cpp)
target_include_directories(probe PRIVATE "${MEMGRAPH_INCLUDE_DIR}")
target_compile_options(probe PRIVATE -O2 -fno-omit-frame-pointer -Wall)
set_target_properties(probe PROPERTIES PREFIX "" SUFFIX ".so")

# Undefined mgp_* symbols are expected: the host process provides them.
target_link_options(probe PRIVATE -Wl,--unresolved-symbols=ignore-all)
