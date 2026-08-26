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

# Serverens loft paa een POST /v1/calls/complete.
MAX_BATCH = 500

# Loft paa spoolfilen. Er batchwatch nede i en uge, skal en travl pipeline
# ikke fylde brugerens disk op. Naar loftet er naaet, tabes maalingen - og
# det er det rigtige valg: hans maskine er ikke vores lager.
MAX_BYTES = 5 * 1024 * 1024


class Spool:
    """Append-only JSONL file of completed measurements awaiting delivery."""

    def __init__(self, path, max_bytes=MAX_BYTES):
        self.path = path
        self.pending = path + ".pending"
        self.max_bytes = max_bytes
        # Maalingerne kommer fra baggrundstraade, een pr. afsluttet kald.
        # Uden laasen taber to samtidige afslutninger den ene af sig selv:
        # "find enden, skriv" er ikke atomart, og paa Windows er O_APPEND
        # det heller ikke. Set i en test med tre paa een gang: to linjer
        # naaede frem.
        self._laas = threading.Lock()

    # ------------------------------------------------------------------ skriv

    def append(self, record):
        """Store one completed measurement. Returns True if it was stored.

        Never raises: failing to spool must not be worse than the network
        failure that caused the spooling.
        """
        try:
            with self._laas:
                return self._skriv_en(record)
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: kunne ikke spoole: %s", e)
            return False

    def _skriv_en(self, record):
        if (os.path.exists(self.path)
                and os.path.getsize(self.path) >= self.max_bytes):
            log.debug("batchwatch: spool er fuld (%s) - maalingen tabes",
                      self.path)
            return False
        mappe = os.path.dirname(self.path)
        if mappe:
            os.makedirs(mappe, exist_ok=True)
        # "a+b" og ikke "ab": vi skal kunne LAESE den sidste byte, og "ab"
        # er skrivebeskyttet. Slutter filen midt i en linje efter et
        # nedbrud, skal den naeste maaling ikke limes fast paa den - saa
        # taber vi ikke bare den halve linje, men ogsaa den hele.
        with open(self.path, "a+b") as f:
            f.seek(0, os.SEEK_END)
            stoerrelse = f.tell()
            foran = b""
            if stoerrelse > 0:
                f.seek(stoerrelse - 1)
                if f.read(1) != b"\n":
                    foran = b"\n"
            # EEN skrivning. Deles den op, kan en anden skriver naa at
            # skyde sin linje ind imellem de to halvdele.
            f.write(foran + (json.dumps(record) + "\n").encode("utf-8"))
        log.debug("batchwatch: maaling spoolet til %s", self.path)
        return True

    # ------------------------------------------------------------------- laes

    def take(self):
        """Move everything spooled into the pending file and return it.

        Returns a list of records. An empty list means there is nothing to
        send - including when the spool could not be read at all.
        """
        try:
            with self._laas:
                return self._tag()
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: kunne ikke laese spool: %s", e)
            return []

    def _tag(self):
        poster = self._laes(self.pending) + self._laes(self.path)
        if not poster:
            return []
        # Raekkefoelgen er med vilje: skriv pending FOER kilden fjernes.
        # Et nedbrud midt imellem skal give dubletter, ikke tab - en dublet
        # kan ses og filtreres fra, en tabt maaling findes ikke.
        self._skriv(self.pending, poster)
        if os.path.exists(self.path):
            os.remove(self.path)
        return poster

    def keep(self, remaining):
        """Put records back after a partial or failed flush."""
        try:
            with self._laas:
                if remaining:
                    self._skriv(self.pending, remaining)
                elif os.path.exists(self.pending):
                    os.remove(self.pending)
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: kunne ikke skrive spool tilbage: %s", e)

    def size(self):
        """Number of records waiting on disk. Best effort, never raises."""
        try:
            with self._laas:
                return len(self._laes(self.pending)) + len(self._laes(self.path))
        except Exception as e:                                    # noqa: BLE001
            log.debug("batchwatch: kunne ikke taelle spool: %s", e)
            return 0

    # ----------------------------------------------------------------- privat

    @staticmethod
    def _laes(sti):
        if not os.path.exists(sti):
            return []
        ud = []
        with open(sti, encoding="utf-8") as f:
            for linje in f:
                linje = linje.strip()
                if not linje:
                    continue
                try:
                    ud.append(json.loads(linje))
                except ValueError:
                    # En halvskreven linje efter et nedbrud. Spring den over
                    # i stedet for at tabe resten af filen.
                    log.debug("batchwatch: ubrugelig linje i spool sprunget over")
        return ud

    @staticmethod
    def _skriv(sti, poster):
        with open(sti, "w", encoding="utf-8") as f:
            for p in poster:
                f.write(json.dumps(p) + "\n")
