# frozen_string_literal: true

# Runs the whole suite in one go: ruby -Ilib -Itest test/all.rb
require_relative "test_fail_open"
require_relative "test_no_content"
require_relative "test_read_own"
require_relative "test_spool"
require_relative "test_subscriptions"
require_relative "test_deadline_guard"
require_relative "test_poll_loop"
require_relative "test_partial_completion"
