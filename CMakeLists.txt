cmake_minimum_required(VERSION 3.31)

# Enable the built-in `codegen` target for add_custom_command(CODEGEN).
cmake_policy(SET CMP0171 NEW)

# Opt in to transitive LINK_LIBRARIES evaluation (CMake 4.1+).
# Our CXX_MODULES targets are already structured to avoid cycles.
if(POLICY CMP0189)
  cmake_policy(SET CMP0189 NEW)
endif()

# !! IMPORTANT !! run ./project_root/init.sh before cmake command
# to download dependencies
project(memgraph LANGUAGES C CXX)

# Default component for any install(...) that doesn't specify COMPONENT.
# With component-aware CPack (CPACK_DEB_COMPONENT_INSTALL=ON), only files in
# components listed in CPACK_COMPONENTS_ALL (memgraph, debuginfo) are packaged.
# An install rule without a COMPONENT would otherwise land in the implicit
# "Unspecified" bucket and disappear. Subdirectories override this locally.
set(CMAKE_INSTALL_DEFAULT_COMPONENT_NAME "memgraph")

# Enable ccache
find_program(CCACHE_PROGRAM ccache)

if(CCACHE_PROGRAM)
    message(STATUS "Using ccache: ${CCACHE_PROGRAM}")
    # Lets checkouts at different paths share entries. base_dir must be this checkout's root:
    # a wider one rewrites the dependency paths they share. nohashdir needs -ffile-prefix-map.
    find_program(ENV_PROGRAM env REQUIRED)
    set(MG_CCACHE_LAUNCHER
        ${ENV_PROGRAM}
        CCACHE_BASEDIR=${PROJECT_SOURCE_DIR}
        CCACHE_NOHASHDIR=true
        ${CCACHE_PROGRAM})
    set(CMAKE_C_COMPILER_LAUNCHER   ${MG_CCACHE_LAUNCHER} CACHE STRING "" FORCE)
    set(CMAKE_CXX_COMPILER_LAUNCHER ${MG_CCACHE_LAUNCHER} CACHE STRING "" FORCE)

    # A compiled module interface records the path of its source and of every
    # file it read, and -ffile-prefix-map does not reach those. Sharing an entry
    # between checkouts then hands one checkout an interface naming another's
    # files, which a compile that has to quote the module's source reports as a
    # missing file, or renders from the wrong checkout where that one still
    # exists. Recording the paths relative to the working directory makes the
    # interface mean the same thing in whichever checkout reads it. It takes
    # effect because base_dir has already rewritten the source path given to the
    # compiler, and so belongs with the sharing it protects.
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        add_compile_options(
            "$<$<COMPILE_LANGUAGE:CXX>:SHELL:-Xclang -fmodule-file-home-is-cwd>")
    endif()
endif()

# Set `make clean` to ignore outputs of add_custom_command. If generated files
# need to be cleaned, set ADDITIONAL_MAKE_CLEAN_FILES property.
set_directory_properties(PROPERTIES CLEAN_NO_CUSTOM TRUE)

if(NOT UNIX)
    message(FATAL_ERROR "Unsupported operating system.")
endif()

# setup CMake module path, defines path for include() and find_package()
# https://cmake.org/cmake/help/latest/variable/CMAKE_MODULE_PATH.html
list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")

include(MgToolchain)

# this reduces issues in build folders from inside containers
# which are different locations than the host
set(CMAKE_BUILD_RPATH_USE_ORIGIN ON)
set(CMAKE_BUILD_RPATH "${MG_TOOLCHAIN_RUNTIME_DIR}")
set(CMAKE_FIND_ROOT_PATH "${CMAKE_CURRENT_BINARY_DIR}/generators")
message(STATUS "CMAKE_FIND_ROOT_PATH: ${CMAKE_FIND_ROOT_PATH}")
# Install licenses.
install(DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/licenses/
        DESTINATION share/doc/memgraph)

# For more information about how to release a new version of Memgraph, see
# `release/README.md`.

# Option that is used to specify which version of Memgraph should be built. The
# default is `ON` which causes the build system to build Memgraph Enterprise.
# Memgraph Community is built if explicitly set to `OFF`.
option(MG_ENTERPRISE "Build Memgraph Enterprise Edition" ON)

# Set the current version here to override the automatic version detection. The
# version must be specified as `X.Y.Z`. Primarily used when building new patch
# versions.
set(MEMGRAPH_OVERRIDE_VERSION "")

# Custom suffix that this version should have. The suffix can be any arbitrary
# string. Primarily used when building a version for a specific customer.
set(MEMGRAPH_OVERRIDE_VERSION_SUFFIX "")

# Variables used to generate the versions.
if (MG_ENTERPRISE)
  set(get_version_offering "")
else()
  set(get_version_offering "--open-source")
endif()
set(get_version_script "${CMAKE_CURRENT_SOURCE_DIR}/release/get_version.py")

# Get version that should be used in the binary.
execute_process(
    OUTPUT_VARIABLE MEMGRAPH_VERSION
    RESULT_VARIABLE MEMGRAPH_VERSION_RESULT
    COMMAND "${get_version_script}" ${get_version_offering}
                "${MEMGRAPH_OVERRIDE_VERSION}"
                "${MEMGRAPH_OVERRIDE_VERSION_SUFFIX}"
                "--memgraph-root-dir"
                "${CMAKE_CURRENT_SOURCE_DIR}"
)
if(MEMGRAPH_VERSION_RESULT AND NOT MEMGRAPH_VERSION_RESULT EQUAL 0)
    message(FATAL_ERROR "Unable to get Memgraph version.")
else()
    MESSAGE(STATUS "Memgraph version: ${MEMGRAPH_VERSION}")
endif()

# Get version that should be used in the DEB package.
execute_process(
    OUTPUT_VARIABLE MEMGRAPH_VERSION_DEB
    RESULT_VARIABLE MEMGRAPH_VERSION_DEB_RESULT
    COMMAND "${get_version_script}" ${get_version_offering}
                --variant deb
                "${MEMGRAPH_OVERRIDE_VERSION}"
                "${MEMGRAPH_OVERRIDE_VERSION_SUFFIX}"
                "--memgraph-root-dir"
                "${CMAKE_CURRENT_SOURCE_DIR}"
)
if(MEMGRAPH_VERSION_DEB_RESULT AND NOT MEMGRAPH_VERSION_DEB_RESULT EQUAL 0)
    message(FATAL_ERROR "Unable to get Memgraph DEB version.")
else()
    MESSAGE(STATUS "Memgraph DEB version: ${MEMGRAPH_VERSION_DEB}")
endif()

# Get version that should be used in the RPM package.
execute_process(
    OUTPUT_VARIABLE MEMGRAPH_VERSION_RPM
    RESULT_VARIABLE MEMGRAPH_VERSION_RPM_RESULT
    COMMAND "${get_version_script}" ${get_version_offering}
                --variant rpm
                "${MEMGRAPH_OVERRIDE_VERSION}"
                "${MEMGRAPH_OVERRIDE_VERSION_SUFFIX}"
                "--memgraph-root-dir"
                "${CMAKE_CURRENT_SOURCE_DIR}"
)
if(MEMGRAPH_VERSION_RPM_RESULT AND NOT MEMGRAPH_VERSION_RPM_RESULT EQUAL 0)
    message(FATAL_ERROR "Unable to get Memgraph RPM version.")
else()
    MESSAGE(STATUS "Memgraph RPM version: ${MEMGRAPH_VERSION_RPM}")
endif()

# We want the above variables to be updated each time something is committed to
# the repository. That is why we include a dependency on the current git HEAD
# to trigger a new CMake run when the git repository state changes. This is a
# hack, as CMake doesn't have a mechanism to regenerate variables when
# something changes (only files can be regenerated).
# https://cmake.org/pipermail/cmake/2018-October/068389.html
#
# The hack in the above link is nearly correct but it has a fatal flaw. The
# `CMAKE_CONFIGURE_DEPENDS` isn't a `GLOBAL` property, it is instead a
# `DIRECTORY` property and as such must be set in the `DIRECTORY` scope.
# https://cmake.org/cmake/help/v3.14/manual/cmake-properties.7.html
#
# Unlike the above mentioned hack, we don't use the `.git/index` file. That
# file changes on every `git add` (even on `git status`) so it triggers
# unnecessary recalculations of the release version. The release version only
# changes on every `git commit` or `git checkout`. That is why we watch the
# following files for changes:
#   - `.git/HEAD` -> changes each time a `git checkout` is issued
#   - `.git/refs/heads/...` -> the value in `.git/HEAD` is a branch name (when
#     you are on a branch) and you have to monitor the file of the specific
#     branch to detect when a `git commit` was issued
# More details about the contents of the `.git` directory and the specific
# files used can be seen here:
# https://git-scm.com/book/en/v2/Git-Internals-Git-References
set(git_directory "${CMAKE_SOURCE_DIR}/.git")
# Check for directory because if the repo is cloned as a git submodule, .git is
# a file and below code doesn't work.
if (IS_DIRECTORY "${git_directory}")
  set_property(DIRECTORY APPEND PROPERTY
      CMAKE_CONFIGURE_DEPENDS "${git_directory}/HEAD")
  file(STRINGS "${git_directory}/HEAD" git_head_data)
  if (git_head_data MATCHES "^ref: ")
    string(SUBSTRING "${git_head_data}" 5 -1 git_head_ref)
    set_property(DIRECTORY APPEND PROPERTY
        CMAKE_CONFIGURE_DEPENDS "${git_directory}/${git_head_ref}")
  endif()
endif()

# custom function definitions
include(functions)

include(BuildParallelism)

# Build the Memgraph database itself. Turn OFF (together with
# -DMG_BUILD_MAGE=ON) for a MAGE-only build — the Conan side of that mode is
# the `mage_only` option in conanfile.py, which trims the dependency graph
# to match and sets both CMake options via the toolchain (see
# `./build.sh --mage only`).
option(MG_BUILD_MEMGRAPH "Build the Memgraph database" ON)
option(MG_BUILD_MAGE "Build all MAGE query modules (C++, Python, Rust)" OFF)

if(NOT MG_BUILD_MEMGRAPH AND NOT MG_BUILD_MAGE)
  message(FATAL_ERROR
      "Nothing to build: MG_BUILD_MEMGRAPH=OFF requires MG_BUILD_MAGE=ON "
      "(MAGE-only build).")
endif()

# Load conan dependencies in the correct order using explicit find_package calls
# Load dependencies that don't depend on others first.
# These are needed by every build mode (MAGE links fmt/Boost/GTest/nlohmann_json).
find_package(GTest REQUIRED)
find_package(fmt REQUIRED)
find_package(Boost REQUIRED)
find_package(nlohmann_json REQUIRED)
find_package(libuuid REQUIRED)

if(MG_BUILD_MEMGRAPH)
    find_package(ApprovalTests REQUIRED)
    find_package(benchmark REQUIRED)
    find_package(rapidcheck REQUIRED)
    find_package(spdlog REQUIRED)
    find_package(gflags REQUIRED)
    find_package(strong_type REQUIRED)
    find_package(BZip2 REQUIRED)
    find_package(antlr4-runtime REQUIRED)
    find_package(cppitertools REQUIRED)
    find_package(ctre REQUIRED)
    find_package(absl REQUIRED)
    find_package(croncpp REQUIRED)
    find_package(range-v3 REQUIRED)
    find_package(asio REQUIRED)
    find_package(RocksDB REQUIRED CONFIG)
    find_package(usearch CONFIG REQUIRED)
    find_package(ZLIB REQUIRED)
    find_package(RdKafka REQUIRED)
    find_package(jemalloc REQUIRED)
    find_package(libbcrypt REQUIRED)
    find_package(librdtsc REQUIRED)
    find_package(nuraft REQUIRED CONFIG)
    find_package(pulsar-client-cpp REQUIRED CONFIG)
    find_package(protobuf REQUIRED CONFIG)
    find_package(Snappy REQUIRED)
    find_package(Arrow REQUIRED)
    find_package(AWSSDK REQUIRED CONFIG COMPONENTS s3)

    # Now load mgclient which depends on OpenSSL
    find_package(OpenSSL REQUIRED)
    find_package(mgclient REQUIRED)
    find_package(prometheus-cpp REQUIRED)
endif()

# Strip OpenSSL APIs deprecated in 3.0 or earlier from the headers so any use
# fails to compile instead of warning (deprecation warnings are not errors here).
add_compile_definitions(OPENSSL_API_COMPAT=0x30000000L OPENSSL_NO_DEPRECATED)

# -----------------------------------------------------------------------------

# We want out of source builds, so that cmake generated files don't get mixed
# with source files. This allows for easier clean up.
disallow_in_source_build()
add_custom_target(clean_all
                  COMMAND ${CMAKE_COMMAND} -P ${PROJECT_SOURCE_DIR}/cmake/clean_all.cmake
                  COMMENT "Removing all files in ${CMAKE_BINARY_DIR}")
# -----------------------------------------------------------------------------

# build flags -----------------------------------------------------------------

# Export the compile commands so that we can use clang-tidy. Additional benefit
# is easier debugging of compilation and linker flags.
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Enable C++23 module scanning for all targets
# This allows any target to import C++23 modules from dependencies
set(CMAKE_CXX_SCAN_FOR_MODULES ON)

add_compile_definitions(BOOST_ASIO_USE_TS_EXECUTOR_AS_DEFAULT)

# c99-designator is disabled because of required mixture of designated and
# non-designated initializers in Python Query Module code (`py_module.cpp`).
add_compile_options(
        -Wall
        -Werror=non-virtual-dtor
        -Werror=unused-private-field
        -Werror=switch
        -Werror=switch-bool
        -Werror=return-type
        -Werror=return-stack-address
        -Werror=dangling
        -Werror=non-power-of-two-alignment
        -Wno-missing-field-initializers # C++20 designated init, unspecified fields are zero-initialized
        -Wno-c99-designator
        -Werror=implicit-fallthrough
        -Werror=deprecated
        -Wno-error=deprecated-declarations
        $<$<CXX_COMPILER_ID:Clang>:-Werror=reorder-init-list>
        # A member whose constructor starts a thread reading other members is initialized in
        # declaration order, not the order the initializer list is written in.
        $<$<CXX_COMPILER_ID:Clang>:-Werror=reorder-ctor>
        $<$<CXX_COMPILER_ID:GNU>:-Werror=reorder>
        # A format string that is a runtime value lets whoever supplies it read the
        # varargs. Diagnosed, not merely warned about, so one cannot be introduced.
        -Wformat
        -Werror=format-security
)

# The relocation table stays writable for as long as a lazily-bound symbol might still
# need resolving, which leaves it as a target for anything that can write memory.
# Resolving every symbol at load time lets it be mapped read-only instead. The cost is
# at startup, not in steady state.
add_link_options(LINKER:-z,relro LINKER:-z,now)

# Tree-relative source paths, so no object names the directory that built it. nvcc rejects it.
add_compile_options($<$<COMPILE_LANGUAGE:C,CXX>:-ffile-prefix-map=${PROJECT_SOURCE_DIR}=.>)

# Use lld linker to speedup build and use less memory.
add_link_options(-fuse-ld=lld)
add_link_options(LINKER:--build-id)
# lld otherwise folds .text.unlikely into .text, undoing every cold marking.
add_link_options(LINKER:-z,keep-text-section-prefix)
if (MG_TOOLCHAIN_LINK_DIR)
    link_directories("${MG_TOOLCHAIN_LINK_DIR}")
endif ()

message(STATUS "CMAKE_CXX_COMPILER_CLANG_SCAN_DEPS: ${CMAKE_CXX_COMPILER_CLANG_SCAN_DEPS}")

# Link-time optimization, for the builds that are packaged and shipped.
#
# Off by default because it is paid on every link rather than once: clang emits
# bitcode and each link then runs the LTO backend over it, which lengthens a
# full build several times over and, worse for anyone iterating, makes a
# one-file edit expensive to relink. Both configs that get packaged can use it,
# so the packaging scripts pass this rather than it being inferred from the
# build type -- RelWithDebInfo is also what CI and local development use.
option(MG_ENABLE_LTO "Optimize across translation units; for packaged builds" OFF)
if (MG_ENABLE_LTO)
    include(CheckIPOSupported)
    check_ipo_supported(RESULT ipo_supported OUTPUT output)
    if (NOT ipo_supported)
        message(SEND_ERROR "MG_ENABLE_LTO is on, but this toolchain cannot do IPO")
        message(FATAL_ERROR "${output}")
    endif()
    # The config suffix on a per-config variable is upper case. Spelled any
    # other way the variable is never read, and the build silently gets no LTO.
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELEASE TRUE)
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELWITHDEBINFO TRUE)
endif()
message(STATUS "MG_ENABLE_LTO: ${MG_ENABLE_LTO}")

# release flags
set(CMAKE_CXX_FLAGS_RELEASE "-O2 -DNDEBUG")

include(SplitDebug)
include(CompressDebug)

#debug flags
set(PREFERRED_DEBUGGER "gdb" CACHE STRING
    "Tunes the debug output for your preferred debugger (gdb or lldb).")
if ("${PREFERRED_DEBUGGER}" STREQUAL "gdb" AND
    "${CMAKE_CXX_COMPILER_ID}" MATCHES "Clang|GNU")
    set(CMAKE_CXX_FLAGS_DEBUG "-ggdb")
elseif ("${PREFERRED_DEBUGGER}" STREQUAL "lldb" AND
        "${CMAKE_CXX_COMPILER_ID}" STREQUAL "Clang")
    set(CMAKE_CXX_FLAGS_DEBUG "-glldb")
else()
    message(WARNING "Unable to tune for PREFERRED_DEBUGGER: "
            "'${PREFERRED_DEBUGGER}' with compiler: '${CMAKE_CXX_COMPILER_ID}'")
    set(CMAKE_CXX_FLAGS_DEBUG "-g")
endif()

# -----------------------------------------------------------------------------
# default build type is debug
if (NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE "Debug")
endif()
message(STATUS "CMake build type: ${CMAKE_BUILD_TYPE}")
# -----------------------------------------------------------------------------

add_compile_definitions(
    CMAKE_BUILD_TYPE_NAME="${CMAKE_BUILD_TYPE}"
    # In Debug also check we have correct usage of libstdc++
    $<$<CONFIG:Debug>:_GLIBCXX_ASSERTIONS>
)


if (NOT MG_ARCH)
    set(MG_ARCH_DESCR "Host architecture to build Memgraph on. Supported values are x86_64, ARM64.")
    if (${CMAKE_HOST_SYSTEM_PROCESSOR} MATCHES "aarch64")
        set(MG_ARCH "ARM64" CACHE STRING ${MG_ARCH_DESCR})
    else()
        set(MG_ARCH "x86_64" CACHE STRING ${MG_ARCH_DESCR})
    endif()
endif()
message(STATUS "MG_ARCH: ${MG_ARCH}")

# setup external dependencies -------------------------------------------------

# threading
find_package(Threads REQUIRED)
# optional readline
option(USE_READLINE "Use GNU Readline library if available (default ON). \
Set this to OFF to prevent linking with Readline even if it is available." ON)
if (USE_READLINE)
  find_package(Readline)
  if (READLINE_FOUND)
    add_definitions(-DHAS_READLINE)
  endif()
endif()


option(TEST_COVERAGE "Generate coverage reports from running memgraph" OFF)
option(QUERY_MODULES "Build query modules containing custom procedures" ON)
option(ASAN "Build with Address Sanitizer. To get a reasonable performance option should be used only in Release or RelWithDebInfo build " OFF)
option(TSAN "Build with Thread Sanitizer. To get a reasonable performance option should be used only in Release or RelWithDebInfo build " OFF)
option(UBSAN "Build with Undefined Behaviour Sanitizer" OFF)

# Build feature flags

if (TEST_COVERAGE)
  string(TOLOWER ${CMAKE_BUILD_TYPE} lower_build_type)
  if (NOT lower_build_type STREQUAL "debug")
    message(FATAL_ERROR "Generating test coverage unsupported in non Debug builds. Current build type is '${CMAKE_BUILD_TYPE}'")
  endif()
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fprofile-instr-generate -fcoverage-mapping")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fprofile-instr-generate -fcoverage-mapping")
endif()

# -Og is the optimisation level meant to be debugged: it leaves assertions, and the code paths they
# guard, exactly as they are, while costing a fraction of what unoptimised code does to run. A
# coverage build is exempt because it compiles without a compilation cache, so it pays the optimiser
# on every file on every build, which is more than its faster tests give back.
if (NOT TEST_COVERAGE)
    string(APPEND CMAKE_CXX_FLAGS_DEBUG " -Og")
endif()

if (MG_ENTERPRISE)
  add_definitions(-DMG_ENTERPRISE)
endif()

# Embedded Python interpreter (Python query modules). OFF builds a memgraph
# with no libpython dependency; only .so query modules can be loaded.
option(MG_PYTHON_SUPPORT "Embed the Python interpreter (enables Python query modules)" ON)
if (MG_PYTHON_SUPPORT)
  add_definitions(-DMG_PYTHON_SUPPORT)
endif()
message(STATUS "MG_PYTHON_SUPPORT: ${MG_PYTHON_SUPPORT}")

option(MG_FIPS "Omit components whose crypto cannot come from the validated OpenSSL" OFF)
message(STATUS "MG_FIPS: ${MG_FIPS}")

option(ENABLE_JEMALLOC "Use jemalloc" ON)

option(MG_MEMORY_PROFILE "If build should be setup for memory profiling" OFF)
if (MG_MEMORY_PROFILE AND ENABLE_JEMALLOC)
    message(STATUS "Jemalloc has been disabled because MG_MEMORY_PROFILE is enabled")
    set(ENABLE_JEMALLOC OFF)
endif ()
if (MG_MEMORY_PROFILE AND ASAN)
    message(STATUS "ASAN has been disabled because MG_MEMORY_PROFILE is enabled")
    set(ASAN OFF)
endif ()
if (MG_MEMORY_PROFILE)
    add_compile_definitions(MG_MEMORY_PROFILE)
endif ()

# Profiling build: keep frame pointers so `perf` can walk the stack without
# unwind metadata, plus -fno-optimize-sibling-calls so tail calls stay as real
# frames. Reserving a register costs throughput, so keep OFF for shipped builds.
option(MG_PROFILE "Retain frame pointers for perf profiling" OFF)
if (MG_PROFILE)
    message(STATUS "MG_PROFILE=ON: retaining frame pointers for profiling")
    add_compile_options(-fno-omit-frame-pointer -fno-optimize-sibling-calls)
endif ()

if (ASAN)
  message(WARNING "Disabling jemalloc as it doesn't work well with ASAN")
  set(ENABLE_JEMALLOC OFF)
  # Enable Address sanitizer and get nicer stack traces in error messages.
  # NOTE: AddressSanitizer uses llvm-symbolizer binary from the Clang
  # distribution to symbolize the stack traces (note that ideally the
  # llvm-symbolizer version must match the version of ASan runtime library).
  # Just make sure llvm-symbolizer is in PATH before running the binary or
  # provide it in separate ASAN_SYMBOLIZER_PATH environment variable.
  add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address)
  # To detect Stack-use-after-return bugs set run-time flag:
  #   ASAN_OPTIONS=detect_stack_use_after_return=1
  # To check initialization order bugs set run-time flag:
  #   ASAN_OPTIONS=check_initialization_order=true
  #     This mode reports an error if initializer for a global variable accesses
  #     dynamically initialized global from another translation unit, which is
  #     not yet initialized
  #   ASAN_OPTIONS=strict_init_order=true
  #     This mode reports an error if initializer for a global variable accesses
  #     any dynamically initialized global from another translation unit.
endif()

if (TSAN)
  message(WARNING "Disabling jemalloc as it doesn't work well with TSAN")
  set(ENABLE_JEMALLOC OFF)
  # ThreadSanitizer generally requires all code to be compiled with -fsanitize=thread.
  # If some code (e.g. dynamic libraries) is not compiled with the flag, it can
  # lead to false positive race reports, false negative race reports and/or
  # missed stack frames in reports depending on the nature of non-instrumented
  # code. To not produce false positive reports ThreadSanitizer has to see all
  # synchronization in the program, some synchronization operations (namely,
  # atomic operations and thread-safe static initialization) are intercepted
  # during compilation (and can only be intercepted during compilation).
  # ThreadSanitizer stack trace collection also relies on compiler instrumentation
  # (unwinding stack on each memory access is too expensive).
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fsanitize=thread")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=thread")
  # By default ThreadSanitizer uses addr2line utility to symbolize reports.
  # llvm-symbolizer is faster, consumes less memory and produces much better
  # reports. To use it set runtime flag:
  # TSAN_OPTIONS="extern-symbolizer-path=~/llvm-symbolizer"
  # For more runtime flags see: https://github.com/google/sanitizers/wiki/ThreadSanitizerFlags
endif()

if (UBSAN)
  # Compile with UBSAN but disable vptr check. This is disabled because it
  # requires linking with clang++ to make sure C++ specific parts of the
  # runtime library and c++ standard libraries are present.
  # -fno-sanitize=function is needed because of https://github.com/openssl/openssl/issues/26210
  add_compile_options(-fsanitize=undefined -fno-omit-frame-pointer -fno-sanitize=vptr,function -fsanitize-ignorelist=${CMAKE_SOURCE_DIR}/tools/ubsan.ignore)
  add_link_options(-fsanitize=undefined -fno-sanitize=vptr,function)
  # Run program with environment variable UBSAN_OPTIONS=print_stacktrace=1.
  # Make sure llvm-symbolizer binary is in path.
  # To make the program abort on undefined behavior, use UBSAN_OPTIONS=halt_on_error=1.
endif()

if(MG_BUILD_MEMGRAPH)
  # absl library is sensitive to sanitisers, 3rd party libs need building with sanitizer options
  add_library(rocksdb INTERFACE IMPORTED GLOBAL)
  set_property(TARGET rocksdb PROPERTY INTERFACE_LINK_LIBRARIES RocksDB::rocksdb)

  add_library(usearch INTERFACE IMPORTED GLOBAL)
  set_property(TARGET usearch PROPERTY INTERFACE_LINK_LIBRARIES usearch::usearch)
  # Suppress the guarded #warning in usearch/index_plugins.hpp.
  target_compile_options(usearch INTERFACE [[-Wno-#warnings]])

  add_library(nuraft INTERFACE IMPORTED GLOBAL)
  set_property(TARGET nuraft PROPERTY INTERFACE_LINK_LIBRARIES nuraft::nuraft)

  add_library(protobuf INTERFACE IMPORTED GLOBAL)
  set_property(TARGET protobuf PROPERTY INTERFACE_LINK_LIBRARIES protobuf::libprotobuf)

  add_library(pulsar INTERFACE IMPORTED GLOBAL)
  set_property(TARGET pulsar PROPERTY INTERFACE_LINK_LIBRARIES pulsar-client-cpp::pulsar-client-cpp)

  # Build mgconsole in isolation using the install script to avoid target
  # conflicts with Memgraph's dependencies (e.g., gflags). Keep these placeholder
  # targets available during the normal build graph.
  if(NOT DEFINED MGCONSOLE_GIT_TAG)
    # Default used by release/install_mgconsole.cmake.
    set(MGCONSOLE_GIT_TAG "v1.6.0")
  endif()
  add_custom_target(mgconsole-proj)
  add_custom_target(mgconsole)

  set(SPDLOG_FMT_EXTERNAL ON)
  set(ABSL_PROPAGATE_CXX_STD ON)

  # Include mgcxx text search bridge as part of the main build.
  set(ENABLE_TESTS OFF CACHE BOOL "Enable tests" FORCE)
  add_subdirectory(${CMAKE_SOURCE_DIR}/mgcxx ${CMAKE_BINARY_DIR}/mgcxx EXCLUDE_FROM_ALL)
  target_link_libraries(mgcxx_text_search ${CMAKE_DL_LIBS})
  add_library(tantivy_text_search ALIAS mgcxx_text_search)
endif()

message(STATUS "MG_TOOLCHAIN_VERSION: ${MG_TOOLCHAIN_VERSION}")

set(MG_PYTHON_VERSION "" CACHE STRING "Specify the exact Python version used by the query modules")
set(MG_PYTHON_PATH "" CACHE STRING "Specify the exact Python path used by the query modules")

option(MG_ENABLE_TESTING "Set this to OFF to disable building test binaries" ON)
message(STATUS "MG_ENABLE_TESTING: ${MG_ENABLE_TESTING}")

# Common. enable_testing() stays unconditional so MAGE's unit tests register
# with CTest in MAGE-only builds too; unit_tests.cmake only defines memgraph
# test helpers.
if (MG_ENABLE_TESTING)
  enable_testing()
  if (MG_BUILD_MEMGRAPH)
    include(cmake/unit_tests.cmake)
  endif()
endif ()

if (MG_BUILD_MEMGRAPH)
  # Add subprojects
  include_directories(src)
  add_subdirectory(src)

  if (MG_ENABLE_TESTING)
    add_subdirectory(tests)
  endif()

  if(QUERY_MODULES)
    add_subdirectory(query_modules)
  endif()
endif()

if(MG_BUILD_MAGE)
  add_subdirectory(src/mage)
endif()

# Release/packaging configuration (CPack). Always included — the component
# set it packages follows MG_BUILD_MEMGRAPH / MG_BUILD_MAGE, so MAGE-only
# builds can still produce the memgraph-mage packages.
add_subdirectory(release)

if (MG_BUILD_MEMGRAPH)
  # Legacy target: prefer `ninja codegen` (CMake 3.31+ built-in, uses CODEGEN flag).
  # Kept for backwards compatibility with CI scripts.
  add_custom_target(generated_code DEPENDS
    generate_opencypher_parser
    mgcxx_text_search
  )

  # Build mgconsole during install stage (before installing the file)
  install(SCRIPT "${CMAKE_SOURCE_DIR}/release/install_mgconsole.cmake")

  install(FILES ${CMAKE_BINARY_DIR}/bin/mgconsole
    PERMISSIONS OWNER_EXECUTE OWNER_READ OWNER_WRITE GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE
    TYPE BIN)
endif()
