<div align="center">
  <a href="https://quanux.org/HiveDB"><img src="assets/hivedb-hero-terminal.svg" width="100%" alt="QuanuX HiveDB · Writer runtime · Separate batch policy from durable publication."></a>
  <img src="assets/hivedb-pillars-matrix.svg" width="100%" alt="Intent · Requests 41, 42 · Keep both inputs in order → Publication · One group · A receipt for each request → Checkpoint · Final receipt · Advance the confirmed head">
  <img src="assets/hivedb-formal-specs.svg" width="100%" alt="HiveDBWriterRuntime · HiveDB::writer_runtime · CMake 3.31+   /   POSIX">
</div>

<div align="center">

# QuanuX HiveDB · Writer runtime

**What must survive a lost group reply?**

[Worked example](#worked-example) · [Install](#rolling-install) · [Build from source](#build-from-source) · [HiveDB core](https://github.com/QuanuX/HiveDB) · [Downloads](https://quanux.org/HiveDB#install)

</div>

A writer can publish multiple requests together and still return an individual receipt for each one. Keeping the full ordered group lets an operator reconcile a lost reply even when the final request alone cannot explain the change in the file.

## Worked example

Start at a known head and prepare requests 41 and 42. Retain both exact inputs outside the writer. Call `append_group` with the parent digest and both requests. On success, save both receipts and advance the independent head to the final receipt. If the reply is lost, stop the writer and supply the original head and entire group to `recover_group`.

[Writer lifecycle](plugins/include/hivedb/writer_runtime.hpp) · [Adaptive groups](plugins/include/hivedb/adaptive_group.hpp) · D02

Keep one owner thread and exclusive assignment across startup, writes and recovery. Switch admission and dispatch providers between batches using the expected generation. The optional compact journal requires its own independently retained pin. Restore it to an unused durable path before recovery.

## Rolling install

This selection builds **HiveDBWriterRuntime 0.2.0** in the HiveDB rolling distribution. The RC4 bundle pairs the 0.2.0 extensions with the 0.1.0 native SDK. On Linux or macOS, provide CMake 3.31+, a C++26 toolchain and the [prerequisites below](#build-from-source).

```sh
conda create -n hivedb --override-channels -c QuanuX/label/rolling hivedb
conda activate hivedb
hive-plugins install --plugin writer_runtime
```

The installer includes HiveDB dependencies. Supply external development libraries separately. Use the paths printed by the installer if your prefix or release changes. To select this frozen beta in a fresh environment, use `-c QuanuX/label/beta hivedb=0.2.0rc4` in place of the rolling channel and package above.

## Build from source

This component requires HiveDBRuntime 0.2.0 EXACT CONFIG, Threads, POSIX, full writer. Use `prerequisites` for the installed prefixes separated by semicolons and `prefix` for a new installation directory.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_PREFIX_PATH="$prerequisites"
cmake --build build --parallel
cmake --install build
```

Import the installed target in a project with an existing `review` executable.

```cmake
find_package(HiveDBWriterRuntime 0.2.0 EXACT CONFIG REQUIRED)
target_link_libraries(review PRIVATE HiveDB::writer_runtime)
```

Keep this prefix separate from earlier combined HiveDBPlugins installations. Use a consistent core mode and compatible toolchain across linked packages.

## Ownership and license

**Copyright © 2026 QuanuX.** QuanuX develops and maintains HiveDB and does not accept outside contributions.

QuanuX licenses this component under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`). See [NOTICE](NOTICE) for attribution.
