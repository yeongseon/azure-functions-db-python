from __future__ import annotations

import inspect
import json
import threading
import weakref

from sqlalchemy.engine import Engine, create_engine
from sqlalchemy.pool import Pool

from .config import DbConfig
from .errors import ConfigurationError


def engine_options(config: DbConfig) -> dict[str, object]:
    """Resolve engine options identically for isolated and provider-owned engines."""
    if "connect_args" in config.engine_kwargs:
        msg = (
            "Do not pass 'connect_args' inside engine_kwargs; "
            "use DbConfig.connect_args instead. Mixing the two would "
            "silently let engine_kwargs override DbConfig.connect_args."
        )
        raise ConfigurationError(msg)
    kwargs: dict[str, object] = {
        "pool_recycle": config.pool_recycle,
        "echo": config.echo,
    }
    if EngineProvider._pool_size_supported(config.engine_kwargs.get("poolclass")):
        kwargs["pool_size"] = config.pool_size
    if config.connect_args is not None:
        kwargs["connect_args"] = dict(config.connect_args)
    kwargs.update(config.engine_kwargs)
    return kwargs


def _dispose_engines(lock: threading.Lock, engines: dict[str, Engine]) -> None:
    with lock:
        owned = list(engines.values())
        engines.clear()

    for engine in owned:
        engine.dispose()


class EngineProvider:
    def __init__(self) -> None:
        self._lock: threading.Lock = threading.Lock()
        self._engines: dict[str, Engine] = {}
        # Best-effort pool cleanup on interpreter shutdown.  Azure Functions
        # workers stay alive between invocations; without this, connection-pool
        # resources are leaked when the process exits.  A finalizer (which also
        # runs at exit) holds no reference to ``self``, so a short-lived
        # provider can be garbage collected and releases its pools then.
        weakref.finalize(self, _dispose_engines, self._lock, self._engines)

    def get_engine(self, config: DbConfig) -> Engine:
        cache_key = self._cache_key(config)
        with self._lock:
            engine = self._engines.get(cache_key)
            if engine is None:
                engine = self.create_isolated_engine(config)
                self._engines[cache_key] = engine
            return engine

    def create_isolated_engine(self, config: DbConfig) -> Engine:
        # config.connection_url is already fully resolved -- every DbConfig
        # reaching this provider was constructed through resolve_db_config(),
        # which resolves %VAR% tokens exactly once. Re-resolving here (#438)
        # would reinterpret the ALREADY-EXPANDED connection string (which may
        # itself legitimately contain %-looking substrings, e.g. a
        # percent-encoded password) as if it still needed expansion.
        return create_engine(config.connection_url, **engine_options(config))

    @staticmethod
    def _pool_size_supported(poolclass: type[Pool] | None) -> bool:
        """Return whether *poolclass* accepts a ``pool_size`` constructor
        argument. ``pool_size`` is a ``QueuePool``-specific sizing option;
        SQLAlchemy's ``create_engine()`` rejects it outright for pool
        classes that don't accept it (``StaticPool``, ``NullPool``,
        ``AssertionPool``), so it must only be forwarded when the effective
        poolclass actually supports it (#437). When no override is given,
        SQLAlchemy's own default poolclass selection is assumed to support
        it, preserving today's default behavior.
        """
        if poolclass is None:
            return True
        return "pool_size" in inspect.signature(poolclass).parameters

    def dispose_all(self) -> None:
        _dispose_engines(self._lock, self._engines)

    @staticmethod
    def _cache_key(config: DbConfig) -> str:
        # config.connection_url is already resolved -- see the matching note
        # in create_isolated_engine (#438).
        normalized = {
            "connection_url": config.connection_url,
            "pool_size": config.pool_size,
            "pool_recycle": config.pool_recycle,
            "echo": config.echo,
            "connect_args": config.connect_args,
            "engine_kwargs": config.engine_kwargs,
        }

        def _encode(obj: object) -> str:
            # A type name plus str()/repr() is not enough: two different
            # instances of the SAME class can legitimately produce the same
            # str() (e.g. a custom SQLAlchemy `creator` callable that embeds
            # per-instance state without overriding __str__), and such
            # instances can resolve to entirely different physical
            # databases (#156). Fall back to object identity instead. This
            # stays safe here specifically because the cache only maps a key
            # to a *live* Engine, and SQLAlchemy's connection pool retains
            # its own reference to a `creator` for as long as the Engine it
            # belongs to exists -- so the id() of a cached non-JSON value
            # cannot be reused by an unrelated object while its cache entry
            # is still present.
            qualified = f"{type(obj).__module__}.{type(obj).__qualname__}"
            return f"<{qualified}:{id(obj)}>"

        return json.dumps(normalized, sort_keys=True, default=_encode)
