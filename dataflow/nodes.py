# -*- coding: utf-8 -*-
"""Node types: Source, Transform, Sink + common ones."""
import csv
import json

from dataflow.retry import retry


class Node(object):
# A node takes rows in and yields rows out.
    def process(self, rows_in):
        raise NotImplementedError


class Source(Node):
    # Sources ignore rows_in and yield their data.
    def process(self, rows_in):
        raise NotImplementedError


class Sink(Node):
    # Sinks consume all rows and yield nothing.
    def process(self, rows_in):
        for r in rows_in:
            self.write(r)
        return []

    def write(self, row):
        raise NotImplementedError


class CsvSource(Source):
    def __init__(self, path, delimiter=","):
        self.path = path
        self.delimiter = delimiter
        self.name = "csv:" + path

    def process(self, rows_in):
        with open(self.path, "rb") as f:
            for row in csv.DictReader(f,
                                       delimiter=self.delimiter):
                yield row


class CsvSink(Sink):
    def __init__(self, path, fieldnames, delimiter=","):
        self.path = path
        self.fieldnames = fieldnames
        self.delimiter = delimiter
        self.name = "csvout:" + path
        self._f = None
        self._w = None

    def write(self, row):
        if self._f is None:
            self._f = open(self.path, "wb")
            self._w = csv.DictWriter(
                self._f, fieldnames=self.fieldnames,
                delimiter=self.delimiter)
            self._w.writeheader()
        self._w.writerow(row)


class JsonSink(Sink):
    def __init__(self, path):
        self.path = path
        self.name = "jsonout:" + path
        self._rows = []

    def write(self, row):
        self._rows.append(row)

    def process(self, rows_in):
        for r in rows_in:
            self.write(r)
        with open(self.path, "wb") as f:
            f.write(json.dumps(self._rows, indent=2,
                                ensure_ascii=False))
        return []


class Filter(Node):
    def __init__(self, predicate, name=None):
        self.pred = predicate
        self.name = name or "filter"

    def process(self, rows_in):
        for r in rows_in:
            if self.pred(r):
                yield r


class Map(Node):
    def __init__(self, fn, name=None):
        self.fn = fn
        self.name = name or "map"

    def process(self, rows_in):
        for r in rows_in:
            yield self.fn(r)


class HttpSource(Source):
# Pulls rows from a JSON endpoint: {"rows": [...]}
    import urllib2

    def __init__(self, url, page_size=1000):
        self.url = url
        self.page_size = page_size
        self.name = "http:" + url

    def process(self, rows_in):
        offset = 0
        while True:
            u = "%s?offset=%d&limit=%d" % (
                self.url, offset, self.page_size)
            resp = self.urllib2.urlopen(u)
            payload = json.loads(resp.read())
            rows = payload.get("rows") or []
            for r in rows:
                yield r
            if len(rows) < self.page_size:
                return
            offset += self.page_size
