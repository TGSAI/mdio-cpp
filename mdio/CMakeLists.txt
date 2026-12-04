# Copyright 2026 TGS

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    http://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

cmake_minimum_required(VERSION 3.24)
project(mdio VERSION 1.0.0 LANGUAGES CXX)

include(FetchContent)

# Find Tensorstore using the custom find module
find_package(EXT_TENSORSTORE REQUIRED)
get_target_property(TENSORSTORE_INCLUDE_DIRS tensorstore::tensorstore INTERFACE_INCLUDE_DIRECTORIES)

# Ensure the nlohmann_json target is available
if (TARGET nlohmann_json)
  set(NLOHMANN_JSON_TARGET nlohmann_json)
elseif (TARGET nlohmann_json::nlohmann_json)
  set(NLOHMANN_JSON_TARGET nlohmann_json::nlohmann_json)
else()
  message(FATAL_ERROR "nlohmann_json target not found. Ensure Tensorstore provides it.")
endif()

# Include the custom find module for the JSON Schema Validator
include(${CMAKE_CURRENT_SOURCE_DIR}/../cmake/Findnlohmann_json_schema_validator.cmake)

# ============ Installable library ============

# Create mdio target as an interface library
add_library(mdio INTERFACE)

# Propagate the MAX_NUM_SLICES definition to any consumers of mdio
target_compile_definitions(mdio INTERFACE MAX_NUM_SLICES=${MAX_NUM_SLICES})

# Include directories for the mdio target
target_include_directories(mdio INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/..>
  $<INSTALL_INTERFACE:include>
  ${TENSORSTORE_INCLUDE_DIRS}
)

# Link dependencies
# NOTE: Abseil libraries (e.g. absl::log used by dataset.h) are provided
# transitively through EXT_TENSORSTORE::tensorstore, matching the existing
# convention for absl/strings usage in dataset_factory.h. The INTERFACE
# target declares no explicit absl::log link: the exported mdioTargets set
# cannot reference absl targets (they are not in any export set), and
# installed consumers already receive Abseil through their tensorstore
# dependency. Targets that compile mdio headers and link its symbols must
# add absl::log themselves if they use it (see dataset_test below; the
# tests use absl::scoped_mock_log).
target_link_libraries(mdio INTERFACE
  EXT_TENSORSTORE::tensorstore
  nlohmann_json_schema_validator::nlohmann_json_schema_validator
)

# Install the mdio target
install(TARGETS mdio EXPORT mdioTargets)

# Install include directories (headers only -- skip test .cc, .py, CMake files)
install(DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/ DESTINATION include/mdio
  FILES_MATCHING
    PATTERN "*.h"
    PATTERN "*.hpp"
)

# Ensure the original nlohmann_json target is part of the export set
if (TARGET nlohmann_json)
  install(TARGETS nlohmann_json EXPORT mdioTargets)
endif()
# Ensure the original nlohmann_json target is part of the export set
if (TARGET nlohmann_json_json)
  install(TARGETS nlohmann_json_json EXPORT mdioTargets)
endif()
# Tensorstore's bazel_to_cmake (post-bzlmod rename) exposes nlohmann_json as
# `nlohmann_json_nlohmann_json` plus a companion `.alwayslink` static lib that
# the INTERFACE target links against. Both must be in the export set.
if (TARGET nlohmann_json_nlohmann_json)
  install(TARGETS nlohmann_json_nlohmann_json EXPORT mdioTargets)
endif()
if (TARGET nlohmann_json_nlohmann_json.alwayslink)
  install(TARGETS nlohmann_json_nlohmann_json.alwayslink EXPORT mdioTargets)
endif()

# Export the targets to be used with FetchContent
export(EXPORT mdioTargets FILE "${CMAKE_CURRENT_BINARY_DIR}/mdioTargets.cmake" NAMESPACE mdio::)

# Create a package configuration file for find_package
include(CMakePackageConfigHelpers)

write_basic_package_version_file(
  "${CMAKE_CURRENT_BINARY_DIR}/mdioConfigVersion.cmake"
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY AnyNewerVersion
)

configure_package_config_file(
  "${CMAKE_CURRENT_SOURCE_DIR}/../cmake/mdioConfig.cmake.in"
  "${CMAKE_CURRENT_BINARY_DIR}/mdioConfig.cmake"
  INSTALL_DESTINATION lib/cmake/mdio
)

install(FILES
  "${CMAKE_CURRENT_BINARY_DIR}/mdioConfig.cmake"
  "${CMAKE_CURRENT_BINARY_DIR}/mdioConfigVersion.cmake"
  DESTINATION lib/cmake/mdio
)

install(EXPORT mdioTargets
  FILE mdioTargets.cmake
  NAMESPACE mdio::
  DESTINATION lib/cmake/mdio
)

# ============ End installable library ============

# ============ Optional monolithic shared library ============
#
# By default mdio is consumed as a header-only INTERFACE target and each
# consumer statically links its own copy of tensorstore + Abseil. That is fine
# for a single executable, but a process that dynamically loads more than one
# such consumer (e.g. several plugins via dlopen) ends up with multiple copies
# of Abseil's global state and aborts at runtime ("ODR violation in Cord").
#
# When MDIO_BUILD_MONOLITHIC_SHARED is enabled we additionally emit a single
# shared object that bundles tensorstore (and its vendored Abseil) once.
# Consumers that need ODR-safe co-loading link `mdio::monolith` instead of
# `mdio` + the tensorstore::* internal deps, so the dynamic linker maps
# tensorstore/Abseil exactly once per process.
#
# Implementation lives in cmake/MdioMonolithicShared.cmake and requires
# CMake 3.27+ ($<COMPILE_ONLY:...> link propagation).
option(MDIO_BUILD_MONOLITHIC_SHARED
  "Also build libmdio_monolith.so bundling tensorstore+Abseil for ODR-safe co-loading of multiple mdio-linked plugins in one process (requires CMake 3.27+)"
  OFF)

if(MDIO_BUILD_MONOLITHIC_SHARED)
  if(CMAKE_VERSION VERSION_LESS "3.27")
    message(FATAL_ERROR
      "MDIO_BUILD_MONOLITHIC_SHARED requires CMake 3.27 or later "
      "(uses $<COMPILE_ONLY:...> link feature).")
  endif()
  include(${CMAKE_CURRENT_SOURCE_DIR}/../cmake/MdioMonolithicShared.cmake)
endif()

# ============ End optional monolithic shared library ============


mdio_cc_test(
  NAME
    gcs_test
  SRCS
    gcs_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::stack
    tensorstore::tensorstore
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    nlohmann_json_schema_validator
    tensorstore::kvstore_gcs
    absl::log_initialize
    absl::log_globals
)

mdio_cc_test(
  NAME
    s3_test
  SRCS
    s3_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::stack
    tensorstore::tensorstore
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    nlohmann_json_schema_validator
    tensorstore::kvstore_s3
    absl::log_initialize
    absl::log_globals
)

mdio_cc_test(
  NAME
    variable_collection_test
  SRCS
    variable_collection_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::stack
    tensorstore::tensorstore
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
)

mdio_cc_test(
  NAME
    dataset_validator_test
  SRCS
    dataset_validator_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::tensorstore
    nlohmann_json_schema_validator
)

mdio_cc_test(
  NAME
    dataset_factory_test
  SRCS
    dataset_factory_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
  GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::stack
    tensorstore::tensorstore
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    nlohmann_json_schema_validator
)

mdio_cc_test(
  NAME
    acceptance_test
  SRCS
    acceptance_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::stack
    tensorstore::tensorstore
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    nlohmann_json_schema_validator
)

mdio_cc_test(
  NAME
    dataset_test
  SRCS
    dataset_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS}
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::tensorstore
    tensorstore::stack
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    nlohmann_json_schema_validator
    absl::log
    absl::log_initialize
    absl::log_sink
    absl::log_internal_log_sink_set
    absl::scoped_mock_log
)

mdio_cc_test(
  NAME
    variable_test
  SRCS
    variable_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::stack
    tensorstore::tensorstore
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
)

mdio_cc_test(
  NAME
    utils_trim_test
  SRCS
    utils/trim_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::stack
    tensorstore::tensorstore
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    tensorstore::kvstore_gcs
    nlohmann_json_schema_validator
)

mdio_cc_test(
  NAME
    utils_delete_test
  SRCS
    utils/delete_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::stack
    tensorstore::tensorstore
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    tensorstore::kvstore_gcs
    nlohmann_json_schema_validator
)

mdio_cc_test(
  NAME
    stats_test
  SRCS
    stats_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_json
    tensorstore::tensorstore
    nlohmann_json_schema_validator
)

mdio_cc_test(
  NAME
    coordinate_selector_test
  SRCS
    coordinate_selector_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::tensorstore
    tensorstore::stack
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    nlohmann_json_schema_validator
)

mdio_cc_test(
  NAME
    header_variable_test
  SRCS
    header_variable_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS}
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::tensorstore
    tensorstore::stack
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    nlohmann_json_schema_validator
)

mdio_cc_test(
  NAME
    zarr_test
  SRCS
    zarr/zarr_test.cc
  COPTS
    ${mdio_DEFAULT_COPTS} 
  LINKOPTS
    ${mdio_DEFAULT_LINKOPTS}
  DEPS
    GTest::gmock_main
    tensorstore::driver_array
    tensorstore::driver_zarr
    tensorstore::driver_zarr3
    tensorstore::driver_json
    tensorstore::kvstore_file
    tensorstore::tensorstore
    tensorstore::stack
    tensorstore::index_space_dim_expression
    tensorstore::index_space_index_transform
    tensorstore::util_status_testutil
    nlohmann_json_schema_validator
)

