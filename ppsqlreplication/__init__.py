__version__ = "0.0.8"

__all__ = ["LogicStreamReader", "AsyncLogicStreamReader"]


def __getattr__(name):
    # Import lazily so the psycopg2-free modules (pgwire, aio) can be used
    # without psycopg2 installed, e.g. when compiled natively by pcc.
    if name == "LogicStreamReader":
        from .logic_stream import LogicStreamReader
        return LogicStreamReader
    if name == "AsyncLogicStreamReader":
        from .aio import AsyncLogicStreamReader
        return AsyncLogicStreamReader
    raise AttributeError("module %r has no attribute %r" % (__name__, name))
