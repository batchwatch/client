# Convenience Makefile for the batchwatch C++ client.
#
# It is ONLY a convenience: the client compiles and tests just as fine with a
# single, plain g++ command (no CMake/Make dependency is required):
#
#   g++ -std=c++17 -pthread -Iinclude src/*.cpp tests/*.cpp -o build/run && ./build/run
#
# The standard library + POSIX sockets, zero external libs.

CXX      ?= g++
CXXFLAGS ?= -std=c++17 -pthread -Wall -Wextra -O2
INCLUDES := -Iinclude

SRC      := $(wildcard src/*.cpp)
TEST_SRC := $(wildcard tests/*.cpp)
BUILD    := build

.PHONY: all test clean

all: test

# Build and run the tests.
test: $(BUILD)/run
	./$(BUILD)/run

$(BUILD)/run: $(SRC) $(TEST_SRC) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $(SRC) $(TEST_SRC) -o $@

$(BUILD):
	mkdir -p $(BUILD)

clean:
	rm -rf $(BUILD)
