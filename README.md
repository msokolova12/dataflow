dataflow
========

Explicit DAG pipelines for Python, 2013. No scheduler
service, no web UI: a `Pipeline` is a Python object you
build and `.run()`.

A pipeline is a directed acyclic graph of nodes:

    Source -> Transform -> Sink

* **Source** yields rows (dicts)
* **Transform** maps rows in, rows out
* **Sink** collects rows

Everything is plain Python; you can inspect `p.dag()`
and `p.stats()` after a run.

Layout
------
    dataflow/__init__.py   exports Pipeline
    dataflow/pipeline.py   Pipeline (topological run)
    dataflow/nodes.py      Source, Transform, Sink
    dataflow/retry.py      @retry decorator
Use
---

    from dataflow import Pipeline
    from dataflow.nodes import CsvSource, JsonSink
    from dataflow.nodes import Filter

    p = Pipeline("export")
    p.add(CsvSource("in.csv"), Filter(lambda r: int(r["n"]) > 0),
          JsonSink("out.json"))
    p.run()
