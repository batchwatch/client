# frozen_string_literal: true

# On-disk spool for measurements that could not be delivered.
#
# A measurement is worth the most exactly when the network is misbehaving, so
# that is the worst possible moment to lose one. Undeliverable *completed*
# measurements are therefore written to a JSONL file and replayed later through
# POST /v1/calls/complete.
#
# The file format is one JSON object per line, in exactly the form
# /v1/calls/complete accepts. It is the same format in the Python, Go,
# TypeScript and .NET clients, so a spool file written by one can be drained
# by another.
#
# Replay requires an API key: /v1/calls/complete takes the caller's own
# timestamps and is closed to anonymous callers for that reason. A client
# without a token therefore does not spool at all - a file no one can send is
# just a disk leak.
#
# Threads are handled with a mutex; separate processes sharing one spool file
# are not. Appending from multiple processes almost always goes fine, but two
# processes draining the same file at the same time may send the same
# measurement twice. Give each process its own BATCHWATCH_SPOOL if it matters.
require "json"

module Batchwatch
  # The server's cap on one POST /v1/calls/complete.
  MAX_BATCH = 500

  # Cap on the spool file. If batchwatch is down for a week, a busy pipeline
  # must not fill the user's disk. When the cap is reached, the measurement is
  # dropped - and that is the right choice: his machine is not our storage.
  MAX_BYTES = 5 * 1024 * 1024

  # Append-only JSONL file of completed measurements waiting to be sent.
  class Spool
    attr_reader :path, :pending, :max_bytes

    def initialize(path, max_bytes: MAX_BYTES, logger: nil)
      @path = path
      @pending = "#{path}.pending"
      @max_bytes = max_bytes
      @logger = logger
      # The measurements come from background threads, one per completed call.
      # Without the lock, two concurrent completions lose one of themselves:
      # "find the end, write" is not atomic. Seen in a test with three at once:
      # two lines made it.
      @lock = Mutex.new
    end

    # ------------------------------------------------------------------ write

    # Store one completed measurement. Returns true if it was stored.
    #
    # Never raises: failing a spool must not be worse than the network error
    # that triggered the spool.
    def append(record)
      @lock.synchronize { write_one(record) }
    rescue StandardError => e
      debug("batchwatch: could not spool: #{e}")
      false
    end

    # ------------------------------------------------------------------- read

    # Move everything spooled into the pending file and return it.
    #
    # Returns a list of records. An empty list means there is nothing to send -
    # also when the spool simply could not be read.
    def take
      @lock.synchronize { take_all }
    rescue StandardError => e
      debug("batchwatch: could not read spool: #{e}")
      []
    end

    # Put records back after a partial or failed drain.
    def keep(remaining)
      @lock.synchronize do
        if remaining && !remaining.empty?
          write_all(@pending, remaining)
        elsif File.exist?(@pending)
          File.delete(@pending)
        end
      end
    rescue StandardError => e
      debug("batchwatch: could not write spool back: #{e}")
    end

    # Number of records waiting on disk. Best effort, never raises.
    def size
      @lock.synchronize { read_all(@pending).length + read_all(@path).length }
    rescue StandardError => e
      debug("batchwatch: could not count spool: #{e}")
      0
    end

    private

    def write_one(record)
      if File.exist?(@path) && File.size(@path) >= @max_bytes
        debug("batchwatch: spool is full (#{@path}) - the measurement is dropped")
        return false
      end
      dir = File.dirname(@path)
      mkdir_p(dir) if dir && !dir.empty? && dir != "."

      line = JSON.generate(record)
      # "r+b"/"a+b"-like behaviour: we need to be able to READ the last byte,
      # and a pure append mode is write-only. If the file ends mid-line after a
      # crash, the next measurement must not be glued onto it - otherwise we
      # lose not just the half line, but the whole one too.
      File.open(@path, File::WRONLY | File::CREAT, 0o644) do |f|
        f.seek(0, IO::SEEK_END)
        size = f.pos
        prefix = ""
        if size > 0
          # Read the last byte through a separate handle - WRONLY cannot read.
          # If the trailing newline is missing, we push one in front.
          last = File.open(@path, "rb") { |r| r.seek(-1, IO::SEEK_END); r.read(1) }
          prefix = "\n" if last != "\n"
        end
        # ONE write. If it is split, another writer can slip its line in
        # between the two halves.
        f.write("#{prefix}#{line}\n")
      end
      debug("batchwatch: measurement spooled to #{@path}")
      true
    end

    def take_all
      records = read_all(@pending) + read_all(@path)
      return [] if records.empty?

      # The order is deliberate: write pending BEFORE the source is removed. A
      # crash in between must produce duplicates, not loss - a duplicate can be
      # seen and filtered out, a lost measurement does not exist.
      write_all(@pending, records)
      File.delete(@path) if File.exist?(@path)
      records
    end

    def read_all(path)
      return [] unless File.exist?(path)

      out = []
      File.foreach(path) do |line|
        line = line.strip
        next if line.empty?

        begin
          out << JSON.parse(line)
        rescue JSON::ParserError
          # A half-written line after a crash. Skip it instead of losing the
          # rest of the file.
          debug("batchwatch: unusable line in spool skipped")
        end
      end
      out
    end

    def write_all(path, records)
      File.open(path, "w") do |f|
        records.each { |p| f.write("#{JSON.generate(p)}\n") }
      end
    end

    # We avoid a dependency on 'fileutils' in the library by rolling a small
    # recursive mkdir ourselves - the standard library can do all of it.
    def mkdir_p(dir)
      return if File.directory?(dir)

      parent = File.dirname(dir)
      mkdir_p(parent) if parent != dir && !File.directory?(parent)
      begin
        Dir.mkdir(dir)
      rescue Errno::EEXIST
        # Another thread got to make it. Fine.
      end
    end

    def debug(msg)
      @logger&.debug(msg)
    end
  end
end
