# frozen_string_literal: true

# batchwatch - Ruby-klient for batchwatch.dev.
#
# Crowdsourcet maaling af koetid paa LLM batch-API'er. Batch-endpoints koster
# 50 % af de synkrone, men "faerdig inden for 24 timer" er umuligt at planlaegge
# efter. batchwatch maaler hvad koeen faktisk goer og svarer paa eet spoergsmaal:
# *skal jeg bruge batch til dette job?*
#
# Kun standardbiblioteket. Ingen afhaengigheder, og ingen planlagt.
#
#     require "batchwatch"
#
#     bw = Batchwatch::Client.new(token: "tk_...")
#     if bw.should_batch("gpt-5.6-sol", max_wait: "15m")
#       # ... send batch ...
#     end
#     bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
#       t.done(output_tokens: 4519)
#     end
require_relative "batchwatch/spool"
require_relative "batchwatch/client"
