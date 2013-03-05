# -*- coding: utf-8 -*-
"""Pipeline: an explicit DAG of nodes, run topologically."""
import collections
import time
import traceback


class PipelineError(Exception):
    pass


class Pipeline(object):
    def __init__(self, name):
        self.name = name
        self._nodes = {}          # name -> node
        self._edges = collections.defaultdict(list)
        self._indeg = {}
        self.stats = {}

    def add(self, *nodes):
        """Add nodes; a trailing node consumes the previous
        ones' output (multiple upstreams merge rows)."""
        if not nodes:
            return self
        for i, n in enumerate(nodes):
            name = getattr(n, "name", None) or \
                "%s#%d" % (type(n).__name__, i)
            if name in self._nodes:
                raise PipelineError("duplicate node name: " + name)
            self._nodes[name] = n
            self._indeg[name] = 0
            if i > 0:
                prev = nodes[i - 1]
                prev_name = getattr(prev, "name", None) or \
                    "%s#%d" % (type(prev).__name__, i - 1)
                self._edges[prev_name].append(name)
                self._indeg[name] += 1
        return self

    def dag(self):
        """[(upstream, downstream)] for inspection."""
        out = []
        for u in sorted(self._edges):
            for v in self._edges[u]:
                out.append((u, v))
        return out

    def run(self):
        """Topological run; each node gets upstream rows."""
        pending = {k for k, d in self._indeg.items() if d == 0}
        done = 0
        produced = collections.defaultdict(list)
        t0 = time.time()
        while pending:
            name = sorted(pending)[0]
            pending.discard(name)
            node = self._nodes[name]
            inputs = []
            for u in self._upstream(name):
                inputs.extend(produced[u])
            started = time.time()
            try:
                produced[name] = list(node.process(inputs))
            except Exception:
                self.stats[name] = {
                    "state": "error",
                    "rows_in": len(inputs),
                    "error": traceback.format_exc(),
                }
                raise PipelineError(
                    "node %s failed" % name)
            self.stats[name] = {
                "state": "ok",
                "rows_in": len(inputs),
                "rows_out": len(produced[name]),
                "seconds": round(time.time() - started, 3),
            }
            done += 1
            for v in self._edges[name]:
                self._indeg[v] -= 1
                if self._indeg[v] == 0:
                    pending.add(v)
        self.stats["_pipeline"] = {
            "nodes": done,
            "seconds": round(time.time() - t0, 3),
        }
        return self.stats

    def _upstream(self, name):
        out = []
        for u in self._edges:
            if name in self._edges[u]:
                out.append(u)
        return out
