# -*- coding: utf-8 -*-
"""On-disk spool for measurements that could not be delivered.

A measurement is worth the most precisely when the network is misbehaving,
so that is the worst possible moment to drop one. Undeliverable *completed*
measurements are therefore appended to a JSONL file and replayed later
through ``POST /v1/calls/complete``.

The file format is one JSON object per line, in exactly the shape that
``/v1/calls/complete`` accepts. It is the same format in the Python,
TypeScript and .NET clients, so a spool file written by one can be flushed
by another.

Replay requires an API key: ``/v1/calls/complete`` takes the caller's own
timestamps and is closed to anonymous callers for that reason. A client
without a token therefore does not spool at all - a file nobody can ever
send is just a disk leak.

Threads are handled; separate processes sharing one spool file are not.
Appending from several processes is nearly always fine, but two processes
flushing the same file at the same time can send the same measurement
twice. Give each process its own ``BATCHWATCH_SPOOL`` if that matters.
"""
from __future__ import annotations

import json
import logging
import os
import threading

log = logging.getLogger("batchwatch")

# The server's cap on one POST /v1/calls/complete.
MAX_BATCH = 500

# Cap on the spool file. If batchwatch is down for a week, a busy pipeline
# must not fill up the user's disk. When the cap is reached, the measurement
# is dropped - and that is the right choice: his machine is not our storage.
MAX_BYTES = 5 * 1024 * 1024


class Spool:
    """Append-only JSONL file of completed measurements awaiting delivery."""

    def __init__(self, path, max_bytes=MAX_BYTES):
        self.path = path
        self.pending = path + ".pending"
        self.max_bytes = max_bytes
        # The measurements come from background threads, one per completed
        # call. Without the lock, two concurrent completions lose one of
        # themselves: "find the end, write" is not atomic, and on Windows
        # O_APPEND is not either. Seen in a test with three at once: two lines
        # made it through.
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ write

    def append(self, record):
        """Store one completed measurement. Returns True if it was stored.

        Never raises: failing to spool must not be worse than the network
        failure that caused the spooling.
        """
        try:
            with self._lock:
                return self._write_one(record)
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: could not spool: %s", e)
            return False

    def _write_one(self, record):
        if (os.path.exists(self.path)
                and os.path.getsize(self.path) >= self.max_bytes):
            log.debug("batchwatch: spool is full (%s) - measurement dropped",
                      self.path)
            return False
        folder = os.path.dirname(self.path)
        if folder:
            os.makedirs(folder, exist_ok=True)
        # "a+b" and not "ab": we need to be able to READ the last byte, and
        # "ab" is write-only. If the file ends mid-line after a crash, the
        # next measurement must not be glued onto it - otherwise we lose not
        # just the half line, but the whole one too.
        with open(self.path, "a+b") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            prefix = b""
            if size > 0:
                f.seek(size - 1)
                if f.read(1) != b"\n":
                    prefix = b"\n"
            # ONE write. If it is split, another writer can slip its line in
            # between the two halves.
            f.write(prefix + (json.dumps(record) + "\n").encode("utf-8"))
        log.debug("batchwatch: measurement spooled to %s", self.path)
        return True

    # ------------------------------------------------------------------- read

    def take(self):
        """Move everything spooled into the pending file and return it.

        Returns a list of records. An empty list means there is nothing to
        send - including when the spool could not be read at all.
        """
        try:
            with self._lock:
                return self._take()
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: could not read spool: %s", e)
            return []

    def _take(self):
        records = self._read(self.pending) + self._read(self.path)
        if not records:
            return []
        # The order is deliberate: write pending BEFORE removing the source.
        # A crash in between must produce duplicates, not loss - a duplicate
        # can be seen and filtered out, a lost measurement does not exist.
        self._write(self.pending, records)
        if os.path.exists(self.path):
            os.remove(self.path)
        return records

    def keep(self, remaining):
        """Put records back after a partial or failed flush."""
        try:
            with self._lock:
                if remaining:
                    self._write(self.pending, remaining)
                elif os.path.exists(self.pending):
                    os.remove(self.pending)
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: could not write spool back: %s", e)

    def size(self):
        """Number of records waiting on disk. Best effort, never raises."""
        try:
            with self._lock:
                return len(self._read(self.pending)) + len(self._read(self.path))
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: could not count spool: %s", e)
            return 0

    # ---------------------------------------------------------------- private

    @staticmethod
    def _read(path):
        if not os.path.exists(path):
            return []
        out = []
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except ValueError:
                    # A half-written line after a crash. Skip it rather than
                    # lose the rest of the file.
                    log.debug("batchwatch: unusable line in spool skipped")
        return out

    @staticmethod
    def _write(path, records):
        with open(path, "w", encoding="utf-8") as f:
            for p in records:
                f.write(json.dumps(p) + "\n")
