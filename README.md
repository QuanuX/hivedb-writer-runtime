# HiveDBWriterRuntime 0.2.0

Private HiveDB host release candidate. Install this component explicitly. Installing a module leaves runtime selection to its host. QuanuX does not accept outside contributions.

Use CMake 3.31 or newer. Native C++ builds use C++26 on POSIX. This component requires HiveDBRuntime 0.2.0 EXACT CONFIG, Threads, POSIX, full writer. Provide installed prerequisite prefixes as a semicolon-separated CMake list.

```sh
cmake -S . -B build -DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_PREFIX_PATH="$prerequisites"
cmake --build build --parallel
cmake --install build
```

An installed consumer can import the target with

```cmake
find_package(HiveDBWriterRuntime 0.2.0 EXACT CONFIG REQUIRED)
# HiveDB::writer_runtime
```

Load module targets by explicit file path. Link library targets with `target_link_libraries`. Keep this installation separate from earlier combined HiveDBPlugins installations. Use a consistent core mode and compatible C++ toolchain across linked packages.

Copyright (c) 2026 QuanuX. AGPL-3.0-only.
