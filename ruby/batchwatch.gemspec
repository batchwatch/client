# frozen_string_literal: true

require_relative "lib/batchwatch"

Gem::Specification.new do |spec|
  spec.name = "batchwatch"
  spec.version = Batchwatch::VERSION
  spec.authors = ["Andreas Graae"]

  spec.summary = "Client for batchwatch.dev - measure queue time on LLM batch " \
                 "APIs without ever blocking your job"
  spec.description = "Crowdsourced measurement of queue time on LLM batch APIs. " \
                     "Fails open (a batchwatch outage never touches your job) and " \
                     "never sends content - only a fixed allowlist of provider, " \
                     "model, mode, endpoint, request count, token counts and " \
                     "timestamps. Standard library only, no dependencies."
  spec.homepage = "https://batchwatch.dev"
  spec.license = "MIT"

  # Ruby 3.1 is what has been verified. The syntax holds on 3.0+, but we do not
  # claim more than we have run.
  spec.required_ruby_version = ">= 3.0"

  spec.metadata = {
    "homepage_uri" => spec.homepage,
    "source_code_uri" => "https://github.com/batchwatch/client",
    "rubygems_mfa_required" => "true"
  }

  spec.files = Dir[
    "lib/**/*.rb",
    "README.md",
    "LICENSE"
  ]
  spec.require_paths = ["lib"]

  # Deliberately no runtime dependencies. The standard library can do all of
  # it, and a client you have to install dependencies to try does not get
  # tried.
  spec.add_development_dependency "minitest", "~> 5.15"
  spec.add_development_dependency "rake", "~> 13.0"
end
