# CMake packaging for the batchwatch C++ client.
#
# This is additive: the Makefile still works exactly as before, and a plain
# `g++ -std=c++17 -pthread -Iinclude src/*.cpp ...` still works. CMake is here
# so a modern C++ project can adopt the client the standard ways -
# FetchContent, add_subdirectory (via a git submodule), or a vendored copy -
# with one namespaced target, `batchwatch::batchwatch`.
#
# The library is a small STATIC library built from the sources under `src/`,
# with the public headers in `include/` exported to consumers. It targets
# C++17 and links Threads::Threads, because the transport is hand-rolled over
# POSIX sockets and every network call runs on a detached std::thread - the
# same `-pthread` the Makefile and the README call for.

cmake_minimum_required(VERSION 3.14)

project(batchwatch
  VERSION 0.2.2
  DESCRIPTION "Crowdsourced measurement of LLM batch-API queue time - C++ client"
  HOMEPAGE_URL "https://batchwatch.dev"
  LANGUAGES CXX)

# PROJECT_IS_TOP_LEVEL is a built-in from CMake 3.21. Define it by hand on
# older CMake so `BATCHWATCH_BUILD_TESTS` can default correctly (ON when this
# is the top-level project, OFF when we are pulled in via add_subdirectory /
# FetchContent) all the way back to the 3.14 minimum.
if(NOT DEFINED PROJECT_IS_TOP_LEVEL)
  if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(PROJECT_IS_TOP_LEVEL ON)
  else()
    set(PROJECT_IS_TOP_LEVEL OFF)
  endif()
endif()

option(BATCHWATCH_BUILD_TESTS
  "Build the batchwatch C++ client test suite"
  ${PROJECT_IS_TOP_LEVEL})

# ---------------------------------------------------------------- library
# The transport uses POSIX sockets and detached std::threads, so pthreads is a
# real dependency, exported PUBLIC so it flows to consumers who link us.
set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# One .cpp per public header: client, fields, http, json, spool. Listed
# explicitly rather than globbed so CMake reconfigures when the set changes.
add_library(batchwatch STATIC
  src/client.cpp
  src/fields.cpp
  src/http.cpp
  src/job.cpp
  src/json.cpp
  src/spool.cpp)

# The namespaced alias is what consumers link against, whether we are the top
# project or a subdirectory - so `target_link_libraries(app PRIVATE
# batchwatch::batchwatch)` reads the same in every consumption mode.
add_library(batchwatch::batchwatch ALIAS batchwatch)

target_include_directories(batchwatch
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>)

target_compile_features(batchwatch PUBLIC cxx_std_17)

target_link_libraries(batchwatch PUBLIC Threads::Threads)

# ---------------------------------------------------------------- tests
# Optional, and off by default when consumed as a subdirectory so a parent
# build never pays for our tests. When on, this builds the exact same binary
# the Makefile does - the library sources plus every tests/*.cpp compiled into
# one runner - and registers it with CTest so `ctest` drives it.
if(BATCHWATCH_BUILD_TESTS)
  enable_testing()

  add_executable(batchwatch_tests
    tests/harness.cpp
    tests/run.cpp
    tests/test_deadline_guard.cpp
    tests/test_fail_open.cpp
    tests/test_idempotency.cpp
    tests/test_no_content.cpp
    tests/test_partial_completion.cpp
    tests/test_poll_loop.cpp
    tests/test_read_own.cpp
    tests/test_spool.cpp
    tests/test_subscriptions.cpp
    tests/test_verdict_accuracy.cpp)

  # The test harness includes tests/harness.hpp by a bare name, exactly as the
  # Makefile's single g++ invocation does (it compiles src + tests together in
  # one command, so tests/ is on the quote-include path). Add it explicitly.
  target_include_directories(batchwatch_tests PRIVATE tests)

  target_link_libraries(batchwatch_tests PRIVATE batchwatch::batchwatch)

  add_test(NAME batchwatch_tests COMMAND batchwatch_tests)
endif()
