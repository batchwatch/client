# frozen_string_literal: true

# batchwatch - Ruby client for batchwatch.dev.
#
# Crowdsourced measurement of queue time on LLM batch APIs. Batch endpoints
# cost 50% of the synchronous ones, but "completes within 24 hours" is
# impossible to plan around. batchwatch measures what the queue actually does
# and answers one question: *should I use batch for this job?*
#
# Standard library only. No dependencies, and none planned.
#
#     require "batchwatch"
#
#     bw = Batchwatch::Client.new(token: "bw_...")
#     if bw.should_batch("gpt-5.6-sol", max_wait: "15m")
#       # ... send batch ...
#     end
#     bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
#       t.done(output_tokens: 4519)
#     end
require_relative "batchwatch/spool"
require_relative "batchwatch/client"
require_relative "batchwatch/job"
