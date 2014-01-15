# -*- coding: utf-8 -*-
"""HTTP sources, split out of nodes.py (2014).

Two shapes we kept hitting:
* plain JSON: {"rows": [...]}
* event list: {"events": [{"payload": {...}}, ...]}
"""
import json
import urllib2

from dataflow.nodes import Source
from dataflow.retry import retry


class HttpSource(Source):
    def __init__(self, url, page_size=1000, timeout=10):
        self.url = url
        self.page_size = page_size
        self.timeout = timeout
        self.name = "http:" + url

    @retry(attempts=3, delay=0.5, exceptions=(IOError,))
    def _fetch(self, u):
        resp = urllib2.urlopen(u, timeout=self.timeout)
        return json.loads(resp.read())

    def process(self, rows_in):
        offset = 0
        while True:
            u = "%s?offset=%d&limit=%d" % (
                self.url, offset, self.page_size)
            payload = self._fetch(u)
            rows = payload.get("rows") or []
            for r in rows:
                yield r
            if len(rows) < self.page_size:
                return
            offset += self.page_size


class EventsSource(Source):
    """Unwraps {"events": [{"payload": {...}}]} into rows."""

    def __init__(self, url, page_size=1000, timeout=10):
        self.url = url
        self.page_size = page_size
        self.timeout = timeout
        self.name = "events:" + url

    @retry(attempts=3, delay=0.5, exceptions=(IOError,))
    def _fetch(self, u):
        resp = urllib2.urlopen(u, timeout=self.timeout)
        return json.loads(resp.read())

    def process(self, rows_in):
        offset = 0
        while True:
            u = "%s?offset=%d&limit=%d" % (
                self.url, offset, self.page_size)
            payload = self._fetch(u)
            events = payload.get("events") or []
            for e in events:
                yield e.get("payload") or {}
            if len(events) < self.page_size:
                return
            offset += self.page_size
