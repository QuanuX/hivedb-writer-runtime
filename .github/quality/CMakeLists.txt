# Copyright (c) 2026 QuanuX
# SPDX-License-Identifier: AGPL-3.0-only
cmake_minimum_required(VERSION 3.31)
project(HiveDBInstalledConsumer LANGUAGES C CXX)
set(CMAKE_CXX_STANDARD 26)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_CXX_SCAN_FOR_MODULES OFF)
find_package(HiveDBWriterRuntime 0.2.0 EXACT CONFIG REQUIRED)
add_executable(consume consumer.cpp)
target_link_libraries(consume PRIVATE HiveDB::writer_runtime)
enable_testing()
add_test(NAME installed_consumer COMMAND consume)
