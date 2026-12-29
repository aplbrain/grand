"""Opt-in, context-local graph profiling. No graph values or SQL text are retained."""

from collections import Counter
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import wraps
from operator import attrgetter
from time import perf_counter
from typing import ContextManager, Protocol, runtime_checkable


@dataclass
class Operation:
    """Cumulative work for one kind of graph operation."""

    name: str
    calls: int = 0
    failures: int = 0
    elapsed_ms: float = 0
    sql_statements: int = 0
    cache_lookups: int = 0
    cache_misses: int = 0
    rows_examined: int = 0

    @property
    def cache_hits(self):
        return self.cache_lookups - self.cache_misses


@dataclass
class SQLStats:
    statements: int = 0
    failures: int = 0
    cursor_ms: float = 0
    batches: int = 0
    parameter_sets: int = 0
    largest_batch: int = 0
    shapes: dict[str, int] = field(default_factory=dict)
    ungrouped: int = 0


@dataclass
class CacheStats:
    lookups: int = 0
    misses: int = 0
    bypasses: int = 0
    invalidations: int = 0
    copies: int = 0
    copy_ms: float = 0

    @property
    def hits(self):
        return self.lookups - self.misses


@dataclass
class DataFrameStats:
    filter_passes: int = 0
    filter_rows: int = 0
    edge_rows: int = 0
    index_builds: int = 0
    index_reuses: int = 0

    @property
    def rows_examined(self):
        return self.filter_rows + self.edge_rows


@runtime_checkable
class SupportsProfiling(Protocol):
    """Optional hook for backends that need to attach listeners during a profile."""

    def profile_hooks(self, profile: "Profile") -> ContextManager[None]: ...


_active = ContextVar("grand_profiles", default=())
_current = ContextVar("grand_operations", default={})


class Profile:
    """A bounded aggregate of the work done inside a graph.profile() scope."""

    def __init__(self, max_shapes: int = 64):
        if not isinstance(max_shapes, int) or max_shapes < 0:
            raise ValueError("max_shapes must be a non-negative integer")
        self._max_shapes = max_shapes
        self._has_sql = False
        self._backends = ()
        self._started = None
        self._elapsed_ms = 0.0
        self.operations: dict[str, Operation] = {}
        # Custom backends can record their own fixed set of named counters.
        self.counters: Counter[str] = Counter()
        self.sql = SQLStats()
        self.cache = CacheStats()
        self.dataframe = DataFrameStats()

    @property
    def elapsed_ms(self) -> float:
        """Wall time, including time spent in the caller."""
        if self._started is not None:
            return (perf_counter() - self._started) * 1000
        return self._elapsed_ms

    @property
    def active(self) -> bool:
        """Whether this scope is collecting in the caller's execution context."""
        return bool(self._backends) and self in _active.get()

    def slowest(self, n: int = 10) -> list[Operation]:
        """Return operation groups ranked by cumulative elapsed time."""
        return sorted(
            self.operations.values(), key=attrgetter("elapsed_ms"), reverse=True
        )[:n]

    def summary(self) -> str:
        """Format the most expensive operations and the physical work observed."""
        lines = [f"{self.elapsed_ms:.2f} ms elapsed"]
        sql, cache, df = self.sql, self.cache, self.dataframe
        if self._has_sql:
            lines.append(
                f"SQL  {sql.statements} statements, {sql.cursor_ms:.2f} ms in cursor, "
                f"{sql.failures} failed"
            )
            if sql.batches:
                lines.append(
                    f"  {sql.batches} batches, {sql.parameter_sets} parameter sets, "
                    f"largest batch {sql.largest_batch}"
                )
            for shape, count in sorted(sql.shapes.items(), key=lambda pair: -pair[1])[
                :5
            ]:
                if count > 1:
                    lines.append(f"  {count} × {shape}")
            if sql.ungrouped:
                lines.append(f"  {sql.ungrouped} outside the shape limit")
        if cache.hits or cache.misses or cache.bypasses or cache.invalidations:
            lines.append(
                f"Cache  {cache.hits} hits, {cache.misses} misses, "
                f"{cache.bypasses} bypasses, {cache.invalidations} invalidations, "
                f"{cache.copy_ms:.2f} ms copying"
            )
        if df.filter_passes or df.edge_rows or df.index_builds or df.index_reuses:
            lines.append(
                f"DataFrame  {df.filter_passes} filters over {df.filter_rows:,} rows, "
                f"{df.edge_rows:,} rows iterated, "
                f"{df.index_builds} index builds, {df.index_reuses} index reuses"
            )
        for name, value in self.counters.most_common(10):
            lines.append(f"{name}  {value:,}")
        if self.operations:
            lines.append(
                "Operation                      Calls    Total ms     SQL  Failed"
            )
            for op in self.slowest():
                lines.append(
                    f"{op.name:<30} {op.calls:5} {op.elapsed_ms:11.2f} "
                    f"{op.sql_statements:7} {op.failures:7}"
                )
        return "\n".join(lines)

    def _statement(self, shape, elapsed_ms, batch_size, failed):
        stats = self.sql
        stats.statements += 1
        stats.cursor_ms += elapsed_ms
        stats.failures += failed
        if batch_size is not None:
            stats.batches += 1
            stats.parameter_sets += batch_size
            stats.largest_batch = max(stats.largest_batch, batch_size)
        if shape is not None and (
            shape in stats.shapes or len(stats.shapes) < self._max_shapes
        ):
            stats.shapes[shape] = stats.shapes.get(shape, 0) + 1
        else:
            stats.ungrouped += 1
        op = _current.get().get(self)
        if op is not None:
            op.sql_statements += 1

    def _filter(self, rows):
        self.dataframe.filter_passes += 1
        self.dataframe.filter_rows += rows
        op = _current.get().get(self)
        if op is not None:
            op.rows_examined += rows

    def _edge_row(self):
        self.dataframe.edge_rows += 1
        op = _current.get().get(self)
        if op is not None:
            op.rows_examined += 1

    def _cache_lookup(self):
        op = _current.get().get(self)
        self.cache.lookups += 1
        if op is not None:
            op.cache_lookups += 1

    def _cache_miss(self):
        op = _current.get().get(self)
        self.cache.misses += 1
        if op is not None:
            op.cache_misses += 1


def profiles_for(backend):
    """Yield active profiles for this exact backend, including nested scopes."""
    for profile in _active.get():
        if any(backend is b for b in profile._backends):
            yield profile


@contextmanager
def _profile(backend, *, max_shapes):
    from .backends import InMemoryCachedBackend

    profile = Profile(max_shapes)
    layers = [backend]
    while isinstance(backend, InMemoryCachedBackend):
        backend = backend.backend
        layers.append(backend)

    hooks = (
        backend.profile_hooks(profile)
        if isinstance(backend, SupportsProfiling)
        else nullcontext()
    )
    with hooks:
        profile._backends = tuple(layers)
        token = _active.set((*_active.get(), profile))
        profile._started = perf_counter()
        try:
            yield profile
        finally:
            profile._elapsed_ms = profile.elapsed_ms
            profile._started = None
            _active.reset(token)
            # A copied context can outlive the block. Release graph references
            # and stop collecting there too.
            profile._backends = ()


class _Measurement:
    """One call, possibly split across many next() calls on a lazy view."""

    def __init__(self, backend, name, previous=None):
        self.scopes = _active.get()
        self.parent = _current.get()
        self.current = self.parent.copy()
        self.operations = []
        for profile in profiles_for(backend):
            # Nested dialect calls are part of the outer operation.
            if profile in self.parent:
                continue
            if name not in profile.operations:
                profile.operations[name] = Operation(name)
            op = profile.operations[name]
            if previous is None or profile not in previous.current:
                op.calls += 1
            self.current[profile] = op
            self.operations.append(op)

    def __enter__(self):
        self.token = _current.set(self.current)
        self.start = perf_counter()

    def __exit__(self, exc_type, exc, tb):
        elapsed = (perf_counter() - self.start) * 1000
        _current.reset(self.token)
        del self.token
        for op in self.operations:
            op.elapsed_ms += elapsed
            if exc_type is not None:
                op.failures += 1


def _operation(name, backend="parent.backend"):
    """Time a synchronous dialect entry point without replacing the backend."""
    get_backend = attrgetter(backend)

    def decorate(method):
        @wraps(method)
        def call(self, *args, **kwargs):
            if not _active.get():
                return method(self, *args, **kwargs)
            label = name(self) if callable(name) else name
            with _Measurement(get_backend(self), label):
                return method(self, *args, **kwargs)

        return call

    return decorate


def _iteration(name, backend):
    """Instrument a view without changing which iterator the dialect selects."""
    get_backend = attrgetter(backend)

    def decorate(method):
        @wraps(method)
        def iterate(self):
            label = name(self) if callable(name) else name
            return _iterate(get_backend(self), label + ".iter", method(self))

        return iterate

    return decorate


def _iterate(backend, name, iterator):
    """Measure only time spent advancing a lazy view, even on an early break."""
    if not _active.get():
        yield from iterator
        return

    # Reuse the attribution across rows but restore the caller's context
    # before each yield. Caller work and pauses don't belong to this view.
    measurement = _Measurement(backend, name)
    end = object()
    while True:
        with measurement:
            item = next(iterator, end)
        if item is end:
            return
        yield item
        if not _active.get():
            yield from iterator
            return
        if (
            _active.get() is not measurement.scopes
            or _current.get() is not measurement.parent
        ):
            measurement = _Measurement(backend, name, measurement)
