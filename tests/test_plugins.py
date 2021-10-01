import pytest
from dataflow import plugins
from dataflow.nodes import Node


class FakePlugin(Node):
    def __init__(self, k="v"):
        self.k = k

    def process(self, rows_in):
        for r in rows_in:
            r["k"] = self.k
            yield r


def test_make_with_options():
    p = plugins.make("fake", k="x")
    assert p.k == "x"


def test_unknown_plugin_raises():
    with pytest.raises(plugins.PluginError):
        plugins.make("nope")
