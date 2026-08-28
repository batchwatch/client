# frozen_string_literal: true

# Runs the whole suite in one go: ruby -Ilib -Itest test/all.rb
require_relative "test_fail_open"
require_relative "test_no_content"
require_relative "test_spool"
