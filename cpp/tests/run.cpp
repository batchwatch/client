// The test runner. Runs each registered BW_TEST, counts pass/fail and exits
// non-zero if anything failed. No gtest - just the small harness.
#include <exception>
#include <iostream>
#include <string>

#include "harness.hpp"

int main() {
    int passed = 0;
    int failed = 0;

    std::cout << "batchwatch C++ client - test run\n";
    std::cout << "-----------------------------------\n";

    for (const auto& tc : bwtest::registry()) {
        try {
            tc.fn();
            std::cout << "  PASS  " << tc.name << "\n";
            ++passed;
        } catch (const bwtest::AssertionError& e) {
            std::cout << "  FAIL  " << tc.name << "\n         " << e.message
                      << "\n";
            ++failed;
        } catch (const std::exception& e) {
            std::cout << "  FAIL  " << tc.name
                      << "\n         unexpected exception: " << e.what() << "\n";
            ++failed;
        } catch (...) {
            std::cout << "  FAIL  " << tc.name
                      << "\n         unexpected unknown exception\n";
            ++failed;
        }
    }

    std::cout << "-----------------------------------\n";
    std::cout << passed << " passed, " << failed << " failed, "
              << (passed + failed) << " total\n";
    return failed == 0 ? 0 : 1;
}
