"""Plugin API (v2).

A plugin is a Node subclass registered by name so that
pipeline YAML can reference it:

    from: postgres
    to: s3
    plugin: parquet
    options:
        compression: snappy

Plugins load from installed entry points
(group "dataflow.plugins"), so third-party packages can
ship nodes without forking the core.
"""
import importlib.metadata as importlib_metadata
import logging

from dataflow.nodes import Node

log = logging.getLogger("dataflow.plugins")

GROUP = "dataflow.plugins"

_cache = {}


class PluginError(Exception):
    pass


def load(name):
    """Resolve plugin name -> Node subclass."""
    if name in _cache:
        return _cache[name]
    for ep in importlib_metadata.entry_points(group=GROUP):
        if ep.name == name:
            cls = ep.load()
            if not (isinstance(cls, type)
                    and issubclass(cls, Node)):
                raise PluginError(
                    "%s is not a Node subclass" % name)
            _cache[name] = cls
            return cls
    raise PluginError("no such plugin: %r" % name)


def list_plugins():
    out = []
    for ep in importlib_metadata.entry_points(group=GROUP):
        out.append(ep.name)
    return sorted(out)


def make(name, **options):
    """Build a plugin node instance with options as kwargs."""
    try:
        return load(name)(**options)
    except TypeError as e:
        raise PluginError(
            "bad options for %r: %s" % (name, e))
