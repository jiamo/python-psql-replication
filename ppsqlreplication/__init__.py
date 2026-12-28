__version__ = "0.0.8"

__all__ = ["LogicStreamReader", "AsyncLogicStreamReader"]


def __getattr__(name):
    # Import lazily so a program loads only the reader it uses.
    if name == "LogicStreamReader":
        from .logic_stream import LogicStreamReader
        return LogicStreamReader
    if name == "AsyncLogicStreamReader":
        from .aio import AsyncLogicStreamReader
        return AsyncLogicStreamReader
    raise AttributeError("module %r has no attribute %r" % (__name__, name))
