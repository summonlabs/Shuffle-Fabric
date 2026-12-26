// One child process of a contract case. Its output goes to a file.
//
// Copyright 2026 Summon Software Labs. SPDX-License-Identifier: Apache-2.0

#pragma once

#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <string>
#include <vector>

#include "test_support.hpp"

#if defined(_WIN32)
#include <windows.h>
#else
#include <csignal>
#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace shuffle::contract {

class ChildProcess {
 public:
  ChildProcess(const std::string& program, const std::vector<std::string>& arguments, std::filesystem::path log)
      : log_(std::move(log)) {
#if defined(_WIN32)
    std::wstring command = L"\"" + std::filesystem::path{program}.wstring() + L"\"";
    for (const std::string& argument : arguments) {
      command += L" \"" + std::filesystem::path{argument}.wstring() + L"\"";
    }
    SECURITY_ATTRIBUTES inherited{sizeof(SECURITY_ATTRIBUTES), nullptr, TRUE};
    const HANDLE output = ::CreateFileW(log_.c_str(), GENERIC_WRITE, FILE_SHARE_READ, &inherited, CREATE_ALWAYS,
                                        FILE_ATTRIBUTE_NORMAL, nullptr);
    REQUIRE(output != INVALID_HANDLE_VALUE);
    STARTUPINFOW startup{};
    startup.cb = sizeof(startup);
    startup.dwFlags = STARTF_USESTDHANDLES;
    startup.hStdInput = INVALID_HANDLE_VALUE;
    startup.hStdOutput = output;
    startup.hStdError = output;
    PROCESS_INFORMATION started{};
    const BOOL created = ::CreateProcessW(nullptr, command.data(), nullptr, nullptr, TRUE, CREATE_NO_WINDOW, nullptr,
                                          nullptr, &startup, &started);
    ::CloseHandle(output);
    REQUIRE(created != FALSE);
    ::CloseHandle(started.hThread);
    process_ = started.hProcess;
#else
    std::vector<std::string> words{program};
    words.insert(words.end(), arguments.begin(), arguments.end());
    std::vector<char*> pointers;
    for (std::string& word : words) {
      pointers.push_back(word.data());
    }
    pointers.push_back(nullptr);
    child_ = ::fork();
    REQUIRE(child_ >= 0);
    if (child_ == 0) {
      const int output = ::open(log_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
      ::dup2(output, STDOUT_FILENO);
      ::dup2(output, STDERR_FILENO);
      ::execv(program.c_str(), pointers.data());
      ::_exit(127);
    }
#endif
  }
  ~ChildProcess() { stop(); }
  ChildProcess(const ChildProcess&) = delete;
  ChildProcess& operator=(const ChildProcess&) = delete;

  // The exit code once the process has ended, waiting at most `wait_ms`.
  [[nodiscard]] std::optional<int> ended(unsigned wait_ms) {
    if (exit_code_.has_value()) {
      return exit_code_;
    }
#if defined(_WIN32)
    if (::WaitForSingleObject(process_, wait_ms) == WAIT_OBJECT_0) {
      DWORD code = 0;
      ::GetExitCodeProcess(process_, &code);
      exit_code_ = static_cast<int>(code);
    }
#else
    for (unsigned waited = 0;; waited += 5) {
      int status = 0;
      if (::waitpid(child_, &status, WNOHANG) == child_) {
        exit_code_ = WIFEXITED(status) ? WEXITSTATUS(status) : 128;
        break;
      }
      if (waited >= wait_ms) {
        break;
      }
      ::usleep(5000);
    }
#endif
    return exit_code_;
  }

  void stop() {
#if defined(_WIN32)
    if (process_ != nullptr) {
      if (!ended(0).has_value()) {
        ::TerminateProcess(process_, 9);
        ::WaitForSingleObject(process_, INFINITE);
        exit_code_ = 9;
      }
      ::CloseHandle(process_);
      process_ = nullptr;
    }
#else
    if (!ended(0).has_value()) {
      ::kill(child_, SIGKILL);
      int status = 0;
      ::waitpid(child_, &status, 0);
      exit_code_ = 9;
    }
#endif
  }

  [[nodiscard]] std::string output() const {
    std::ifstream file(log_, std::ios::binary);
    return std::string{std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
  }

 private:
  std::filesystem::path log_;
  std::optional<int> exit_code_{};
#if defined(_WIN32)
  HANDLE process_{nullptr};
#else
  pid_t child_{-1};
#endif
};

}  // namespace shuffle::contract
