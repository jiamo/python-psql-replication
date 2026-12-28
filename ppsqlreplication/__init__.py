__version__ = "0.1.0"

__all__ = ["AsyncLogicStreamReader"]


def __getattr__(name):
    # Import lazily so that importing a submodule does not load the reader.
    if name == "AsyncLogicStreamReader":
        from .aio import AsyncLogicStreamReader
        return AsyncLogicStreamReader
    raise AttributeError("module %r has no attribute %r" % (__name__, name))
