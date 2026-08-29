# -*- coding: utf-8 -*-
"""batchwatch - crowdsourced measurement of queue time on LLM batch APIs.

See https://batchwatch.dev. The client never blocks and never fails upwards:
if batchwatch is unreachable, your job runs exactly as it would have.
"""
from .client import VERSION, Batchwatch, BatchwatchAuthError, track
from .job import BatchJob, BatchJobError, BatchResult, PollState
from .spool import Spool

__all__ = ["Batchwatch", "BatchwatchAuthError", "track", "Spool",
           "BatchJob", "BatchJobError", "BatchResult", "PollState",
           "__version__"]
__version__ = VERSION
