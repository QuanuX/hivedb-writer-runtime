# Copyright (c) 2026 QuanuX
# SPDX-License-Identifier: AGPL-3.0-only
cmake_minimum_required(VERSION 3.31)
project(HiveDBWriterRuntime VERSION 0.2.0 LANGUAGES C CXX)
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
if(MSVC)
    set(CMAKE_CXX_STANDARD 20)
else()
    set(CMAKE_CXX_STANDARD 26)
endif()
set(CMAKE_CXX_STANDARD_REQUIRED YES)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)
if(NOT UNIX)
    message(FATAL_ERROR "HiveDBWriterRuntime requires POSIX")
endif()
find_package(HiveDBRuntime 0.2.0 EXACT CONFIG REQUIRED)
find_package(Threads REQUIRED)

get_target_property(defs HiveDB::hivedb INTERFACE_COMPILE_DEFINITIONS)
set(reader_only OFF)
if("HIVEDB_READER_ONLY=1" IN_LIST defs)
    set(reader_only ON)
endif()
if(DEFINED HIVEDB_READER_ONLY AND ((HIVEDB_READER_ONLY AND NOT reader_only)
                                  OR (reader_only AND NOT HIVEDB_READER_ONLY)))
    message(FATAL_ERROR "Selected HiveDB core mode conflicts with HIVEDB_READER_ONLY")
endif()
if(reader_only)
    message(FATAL_ERROR "Full HiveDB writer required")
endif()

add_library(hivedb_writer_runtime STATIC plugins/writer_runtime.cpp plugins/compact_journal.cpp)
set_target_properties(hivedb_writer_runtime PROPERTIES EXPORT_NAME writer_runtime POSITION_INDEPENDENT_CODE ON)
target_link_libraries(hivedb_writer_runtime PUBLIC HiveDB::runtime PRIVATE Threads::Threads ${CMAKE_DL_LIBS})
install(TARGETS hivedb_writer_runtime EXPORT HiveDBWriterRuntimeTargets ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}")
target_include_directories(hivedb_writer_runtime PRIVATE third_party/blake3)
add_library(HiveDB::writer_runtime ALIAS hivedb_writer_runtime)
install(FILES plugins/include/hivedb/adaptive_group.hpp plugins/include/hivedb/packed_journal.hpp plugins/include/hivedb/journal_delta.hpp plugins/include/hivedb/writer_runtime.hpp DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/hivedb")
target_include_directories(hivedb_writer_runtime PUBLIC
    "$<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/plugins/include>"
    "$<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>")

set(package_dir "${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}")
install(EXPORT ${PROJECT_NAME}Targets NAMESPACE HiveDB:: DESTINATION "${package_dir}")
configure_package_config_file(Config.cmake.in
    "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake" INSTALL_DESTINATION "${package_dir}")
write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}ConfigVersion.cmake"
    COMPATIBILITY ExactVersion)
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake"
              "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}ConfigVersion.cmake" DESTINATION "${package_dir}")
install(FILES LICENSE NOTICE DESTINATION "${CMAKE_INSTALL_DATADIR}/licenses/${PROJECT_NAME}")
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/blake3/LICENSE_A2")
    install(DIRECTORY third_party/blake3 DESTINATION "${CMAKE_INSTALL_DATADIR}/licenses/${PROJECT_NAME}"
        FILES_MATCHING PATTERN "LICENSE*")
endif()
