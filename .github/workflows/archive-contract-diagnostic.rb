require "yaml"
require "shellwords"

gateway = "cargo test --locked --lib gateway_body"
isolated = %w[
  gateway_body::carrier::tests::derived_cross_segment_range_releases_both_alias_owners
  gateway_body::carrier::tests::derived_plan_replay_releases_its_own_ram_before_reading_ancestor
  gateway_body::carrier::tests::sealed_cross_segment_range_releases_its_own_full_budget
  gateway_body::metered_tests::metered_text_full_byte_budget_distinguishes_capture_and_materialization
].freeze

source = YAML.load_file(".github/workflows/conversation-objects.yml")
original = source.fetch("jobs").fetch("archive-contract").fetch("steps")
start = original.index { |step| step["run"] == "cargo test --locked --lib api::proxy::request_source" }
finish = original.index { |step| step["name"] == "RustFS fixture diagnostics" }
abort "Expected archive boundaries" unless start && finish && start < finish

steps = original[start...finish]
abort "Expected exactly one original parallel gateway_body step" unless steps.count { |step| step["run"] == gateway } == 1
abort "Unexpected archive step shape" unless steps.all? { |step| step.key?("run") && (step.keys - %w[name run env]).empty? }

# Use the original commands, shell behavior, ordering and fixture environment.
# Keep running after failures; the final exit marks any failed or timed out test.
results = []
run = lambda do |label, script, env, limit|
  puts "::group::#{label}"
  started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  system(env, "timeout", "--kill-after=15s", limit, "bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script)
  status = $?.exitstatus || 128 + $?.termsig
  elapsed = (Process.clock_gettime(Process::CLOCK_MONOTONIC) - started).round(1)
  results << [label, status, elapsed]
  puts "Exit #{status} in #{elapsed}s"
  puts "::endgroup::"
end

steps.each do |step|
  command = step.fetch("run")
  if command == gateway
    isolated.each do |name|
      run.call(name, <<~SH, {}, "2m")
        log=$(mktemp)
        trap 'rm -f "$log"' EXIT
        cargo test --locked --lib #{Shellwords.escape(name)} -- --exact 2>&1 | tee "$log"
        grep -F '1 passed; 0 failed' "$log"
      SH
    end
  end
  # Restore validation includes up to two minutes of waiting for RustFS restart.
  limit = step["name"] == "Verify RustFS multipart CAS and restart restoration" ? "6m" : "3m"
  run.call(step["name"] || command, command, step.fetch("env", {}), limit)
end

File.open(ENV.fetch("GITHUB_STEP_SUMMARY"), "a") do |summary|
  summary.puts "| Test step | Exit | Seconds |\n| --- | ---: | ---: |"
  results.each { |label, exit_status, elapsed| summary.puts "| #{label} | #{exit_status} | #{elapsed} |" }
end
exit(results.all? { |_, exit_status, _| exit_status.zero? } ? 0 : 1)
