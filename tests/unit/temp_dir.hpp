#pragma once

#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <system_error>

struct TempDir {
    std::filesystem::path path;

    TempDir() {
        auto pattern = (std::filesystem::temp_directory_path() / "broker-XXXXXX").string();
        if (!::mkdtemp(pattern.data())) {
            throw std::system_error(errno, std::generic_category(), "mkdtemp");
        }
        path = pattern;
    }

    ~TempDir() {
        std::error_code ignored;
        std::filesystem::remove_all(path, ignored);
    }
};
