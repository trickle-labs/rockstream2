"""Local-only reservation and launch diagnostic; not a cloud campaign launcher."""

import datetime as dt
import math
import os

from azure_preflight import Inconclusive, require, timestamp
from journal_supervisor import supervise
from watchdog_schedule import read_registration
from worker_allotments import mark_launch_intent, reserve_worker


def launch(registration_directory, allocation_directory, journal_directory,
           run_id, worker_id, anchor, argv, timeout):
    """Launch once with a durable intent and allotment, using the Silo backend."""
    require(isinstance(argv, list) and argv and all(isinstance(v, str) and v for v in argv)
            and type(timeout) in (float, int) and math.isfinite(timeout) and 0 < timeout <= 120,
            "invalid local worker invocation")
    registration = read_registration(registration_directory, run_id)
    require(timestamp(registration["deadline"]) > dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=timeout),
            "registration deadline too close")
    require(len({os.path.realpath(registration_directory), os.path.realpath(allocation_directory),
                 os.path.realpath(journal_directory)}) == 3, "run directories must be separate")
    mark_launch_intent(allocation_directory, run_id, worker_id, anchor)
    worker = reserve_worker(allocation_directory, run_id, worker_id, anchor)
    # Registration does not prove that an independent watchdog is scheduled.
    require(read_registration(registration_directory, run_id) == registration, "registration changed")
    require(timestamp(registration["deadline"]) > dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=timeout),
            "registration deadline too close")
    worker_limits = {key: value for key, value in worker.items() if key != "id"}
    result = supervise(journal_directory, run_id, argv, timeout, worker_limits)
    result["watchdog_schedule"] = "unverified"
    return result
