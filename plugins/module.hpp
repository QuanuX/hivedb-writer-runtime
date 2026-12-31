// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <filesystem>
#include <hivedb/reader.hpp>
#include <string_view>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <dlfcn.h>
#endif

namespace hivedb::plugins::runtime_detail {
std::string_view label(const char (&name)[64]);

// No directory scanning or basename lookup. Only the application may select
// trusted code. Loading executes native initializers before ABI inspection.
class Module {
#ifdef _WIN32
  HMODULE handle_;
#else
  void *handle_;
#endif

public:
  explicit Module(const std::filesystem::path &path) {
    namespace fs = std::filesystem;
    if (!path.is_absolute() || path != path.lexically_normal() ||
        path.native().find(fs::path::value_type{}) != fs::path::string_type::npos)
      throw Error(Errc::invalid_input, "expected a normalized absolute plugin path");
    std::error_code ec;
    if (!fs::is_regular_file(fs::symlink_status(path, ec)) || ec)
      throw Error(Errc::io, "expected a regular plugin file");
#ifdef _WIN32
    handle_ = ::LoadLibraryExW(path.c_str(), nullptr,
                               LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32);
#else
    handle_ = ::dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL);
#endif
    if (!handle_)
      throw Error(Errc::io, "cannot load plugin or a dependency");
  }
  Module(const Module &) = delete;
  Module &operator=(const Module &) = delete;
  ~Module() {
#ifdef _WIN32
    ::FreeLibrary(handle_);
#else
    ::dlclose(handle_);
#endif
  }

  template <class Entry> Entry symbol(const std::filesystem::path &path, const char *name) const {
#ifdef _WIN32
    (void)path;
    auto address = ::GetProcAddress(handle_, name);
#else
    auto address = ::dlsym(handle_, name);
    // dlsym can return a symbol from a dependency. Only the chosen module
    // is allowed to advertise its entry point.
    Dl_info owner{};
    std::error_code ec;
    if (!address || !::dladdr(address, &owner) || !owner.dli_fname ||
        !std::filesystem::equivalent(path, owner.dli_fname, ec) || ec)
      throw Error(Errc::unsupported_feature, "plugin does not export the v1 entry point");
#endif
    if (!address)
      throw Error(Errc::unsupported_feature, "missing plugin entry point");
    return reinterpret_cast<Entry>(address);
  }
};
} // namespace hivedb::plugins::runtime_detail
