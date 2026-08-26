# Bekvemheds-Makefile for batchwatch C++-klienten.
#
# Den er KUN en bekvemmelighed: klienten kompilerer og tester lige saa fint med
# en enkelt, ren g++-kommando (ingen CMake/Make-afhaengighed er paakraevet):
#
#   g++ -std=c++17 -pthread -Iinclude src/*.cpp tests/*.cpp -o build/run && ./build/run
#
# Standardbiblioteket + POSIX-sockets, nul eksterne libs.

CXX      ?= g++
CXXFLAGS ?= -std=c++17 -pthread -Wall -Wextra -O2
INCLUDES := -Iinclude

SRC      := $(wildcard src/*.cpp)
TEST_SRC := $(wildcard tests/*.cpp)
BUILD    := build

.PHONY: all test clean

all: test

# Byg og koer testene.
test: $(BUILD)/run
	./$(BUILD)/run

$(BUILD)/run: $(SRC) $(TEST_SRC) | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) $(SRC) $(TEST_SRC) -o $@

$(BUILD):
	mkdir -p $(BUILD)

clean:
	rm -rf $(BUILD)
