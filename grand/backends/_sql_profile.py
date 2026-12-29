"""Temporary SQLAlchemy listeners for a single Grand connection."""

from contextlib import contextmanager, ExitStack
from hashlib import blake2b
from time import perf_counter

from sqlalchemy import event

from ..profiling import profiles_for


def _shape(context, statement):
    # Compiled SQL has placeholders even for expanding IN lists. Keep only
    # a known verb and a fingerprint, including for literal driver SQL.
    compiled = context.compiled
    template = compiled.string if compiled is not None else statement
    verb = template[:16].strip().partition(" ")[0].upper()
    if verb not in {"SELECT", "INSERT", "UPDATE", "DELETE", "WITH"}:
        verb = "SQL"
    return f"{verb} {blake2b(template.encode(), digest_size=8).hexdigest()}"


@contextmanager
def sql_profile(backend, profile):
    # Share one timer across nested or concurrent scopes. SQLAlchemy prohibits
    # changing the listener collection during dispatch, so use the same lock
    # as execute() for registration and removal.
    profile._has_sql = True
    with backend._lock:
        if not backend._profile_depth:
            backend._profile_listeners = _listen(backend)
        backend._profile_depth += 1
    try:
        yield
    finally:
        with backend._lock:
            backend._profile_depth -= 1
            if not backend._profile_depth:
                backend._profile_listeners.close()
                del backend._profile_listeners


def _listen(backend):
    engine = backend._engine
    connection = backend._connection._connection

    def before(conn, cursor, statement, parameters, context, executemany):
        if conn is connection:
            context._grand_started = perf_counter()

    def record(context, statement, parameters, executemany, failed):
        started = getattr(context, "_grand_started", None)
        if started is None:
            return
        elapsed = (perf_counter() - started) * 1000
        # A fetch error after a successful execution isn't a second statement.
        del context._grand_started
        size = len(parameters) if executemany and parameters is not None else None
        shape = None
        for profile in profiles_for(backend):
            if profile._max_shapes and shape is None:
                shape = _shape(context, statement)
            profile._statement(shape, elapsed, size, failed)

    def after(conn, cursor, statement, parameters, context, executemany):
        if conn is connection:
            record(context, statement, parameters, executemany, False)

    def error(exc):
        if exc.connection is connection and exc.execution_context is not None:
            context = exc.execution_context
            record(context, exc.statement, exc.parameters, context.executemany, True)

    with ExitStack() as listeners:
        for name, callback in (
            ("before_cursor_execute", before),
            ("after_cursor_execute", after),
            ("handle_error", error),
        ):
            event.listen(engine, name, callback)
            listeners.callback(event.remove, engine, name, callback)
        return listeners.pop_all()
