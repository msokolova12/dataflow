# -*- coding: utf-8 -*-
"""Simple event bus for pipeline lifecycle.

2014: synchronous, in-process. A listener that raises
does not fail the pipeline (it is logged).
"""
import logging
import threading

log = logging.getLogger("dataflow.events")


class EventBus(object):
    def __init__(self):
        self._subs = {}
        self._lock = threading.Lock()

    def subscribe(self, event, fn):
        with self._lock:
            self._subs.setdefault(event, []).append(fn)

    def emit(self, event, **ctx):
        with self._lock:
            fns = list(self._subs.get(event, ()))
        for fn in fns:
            try:
                fn(**ctx)
            except Exception:
                log.exception(
                    "listener for %r failed", event)


# The default bus the Pipeline uses.
bus = EventBus()

PIPELINE_STARTED = "pipeline.started"
NODE_DONE = "node.done"
PIPELINE_FINISHED = "pipeline.finished"
