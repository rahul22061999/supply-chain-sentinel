
"""Errors raised by the Impact Tracer Flink job, and its dead-letter output.

How failures are handled:

* Startup problems (missing or invalid settings, a source or sink that can't be
  created) raise ConfigurationError or PipelineSetupError. The job doesn't start,
  and the JobManager log says what to fix.
* One CDC event that can't be processed (malformed JSON, a missing or null column)
  raises InvalidEventError inside the job. It is caught for that event only, logged,
  and sent to the dead-letter output (Kafka topic "dead-letters"), so one bad row
  can't put the job into a restart loop.
* Outages (Postgres or Kafka unreachable) are deliberately not caught: Flink retries,
  then restarts the job from its last checkpoint, so nothing is lost.
"""

from __future__ import annotations

import time

from pyflink.common import Types
from pyflink.datastream import OutputTag


class ImpactTracerError(Exception):
    """Base class for errors raised by this job."""


class ConfigurationError(ImpactTracerError):
    """Settings are missing or invalid, so the job can't start."""


class PipelineSetupError(ImpactTracerError):
    """A source or sink couldn't be created while building the job."""


class InvalidEventError(ImpactTracerError):
    """A CDC event can't be processed; it is sent to the dead-letter output."""


# Side output for events that failed; main.py sends it to Kafka
DEAD_LETTERS = OutputTag("dead-letters", Types.PICKLED_BYTE_ARRAY())
DEAD_LETTER_TOPIC = "dead-letters"


def dead_letter(stage: str, error: Exception, record) -> dict:
    """A failed event, with where and why it failed, for the dead-letter output."""
    return {
        "event": "DEAD_LETTER",
        "stage": stage,                      # parse | sla-processor | sla-timer
        "error_type": type(error).__name__,
        "error": str(error),
        "record": record,                    # the event (or raw CDC JSON) that failed
        "failed_at": int(time.time() * 1000),
    }
