# -*- coding: utf-8 -*-
"""@retry: small decorator with backoff.

2013: no tenacity, no tenacity-era keyword args —
just attempts, delay, factor.
"""
import time


class RetriesExhausted(Exception):
    pass


def retry(attempts=3, delay=0.5, factor=2.0,
          exceptions=(Exception,)):
    def deco(fn):
        def wrapper(*a, **kw):
            d = delay
            last = None
            for i in range(attempts):
                try:
                    return fn(*a, **kw)
                except exceptions as e:
                    last = e
                    if i < attempts - 1:
                        time.sleep(d)
                        d *= factor
            raise RetriesExhausted(
                "%s failed after %d attempts" %
                (fn.__name__, attempts))
        wrapper.__name__ = fn.__name__
        wrapper.__doc__ = fn.__doc__
        return wrapper
    return deco
