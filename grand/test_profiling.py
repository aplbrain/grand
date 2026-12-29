from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import copy_context

import pandas as pd
import pytest

from . import DiGraph, Graph, Profile
from .backends import DataFrameBackend, InMemoryCachedBackend, NetworkXBackend
from .profiling import profiles_for


@pytest.fixture
def sql():
    cls = pytest.importorskip("grand.backends._sqlbackend").SQLBackend
    with cls(directed=True, db_url="sqlite:///:memory:") as backend:
        yield backend


def test_common_operations_without_backend_hooks():
    graph = Graph()
    other = Graph()
    with graph.profile() as profile:
        assert isinstance(profile, Profile)
        graph.nx.add_edge("a", "b")
        other.nx.add_edge("c", "d")
        assert graph.igraph.es == [("a", "b", {})]
        assert graph.networkit.edges() == [("a", "b")]
        with pytest.raises(KeyError):
            graph.nx.nodes["missing"]
    assert set(profile.operations) == {
        "nx.add_edge",
        "igraph.es",
        "networkit.edges",
        "nx.node",
    }
    assert profile.operations["nx.add_edge"].calls == 1
    assert profile.operations["nx.node"].failures == 1
    assert profile.sql.statements == 0
    times = [op.elapsed_ms for op in profile.slowest(2)]
    assert len(times) == 2 and profile.elapsed_ms >= times[0] >= times[1] >= 0
    assert "nx.add_edge" in profile.summary()


def test_single_writes_follow_the_profile_at_call_time():
    graph = Graph()
    add_node = graph.nx.add_node
    add_edge = graph.nx.add_edge
    add_node("a", color="red")
    with graph.profile() as profile:
        add_node("b", color="blue")
        add_edge("a", "b", weight=2)
        with pytest.raises(TypeError):
            add_node([])
    add_edge("b", "c", weight=3)

    assert profile.operations["nx.add_node"].calls == 2
    assert profile.operations["nx.add_node"].failures == 1
    assert profile.operations["nx.add_edge"].calls == 1
    assert graph.nx.nodes["a"]["color"] == "red"
    assert graph.nx.nodes["b"]["color"] == "blue"
    assert graph.nx["a"]["b"]["weight"] == 2
    assert graph.nx["b"]["c"]["weight"] == 3


def test_optional_hooks_and_copied_context_cleanup():
    events = []

    class CustomBackend(NetworkXBackend):
        def get_node_count(self):
            for scope in profiles_for(self):
                scope.counters["store.reads"] += 1
            return super().get_node_count()

        @contextmanager
        def profile_hooks(self, profile):
            events.append("enter")
            try:
                yield
            finally:
                events.append("leave")

    graph = Graph(InMemoryCachedBackend(CustomBackend()))
    with pytest.raises(RuntimeError, match="stop"):
        with graph.profile() as profile:
            assert profile.active
            context = copy_context()
            graph.nx.number_of_nodes()
            raise RuntimeError("stop")
    assert events == ["enter", "leave"]
    assert not context.run(lambda: profile.active)
    context.run(graph.nx.number_of_nodes)
    assert profile.operations["nx.number_of_nodes"].calls == 1
    assert profile.cache.lookups == 1
    assert profile.counters == {"store.reads": 1}
    assert "store.reads" in profile.summary()


def test_sql_preserves_bulk_paths_and_captures_length_hint(sql):
    sql.add_edges_from(("hub", str(i), {"w": i}) for i in range(500))
    graph = DiGraph(sql)
    view = graph.nx.edges(data=True)
    with graph.profile() as profile:
        assert graph.backend is sql
        assert len(list(view)) == 500
    assert profile.sql.statements == 3
    assert profile.operations["nx.edges.len"].sql_statements == 1
    assert profile.operations["nx.edges.iter"].sql_statements == 2
    assert profile.operations["nx.edges.iter"].calls == 1
    with graph.profile() as streaming:
        assert sum(1 for _ in view) == 500
    assert streaming.sql.statements == 2


def test_direction_and_lookup_are_distinct(sql):
    sql.add_edges_from([("a", "b"), ("c", "b")])
    graph = DiGraph(sql)
    with graph.profile() as profile:
        assert graph.nx.degree("b") == 2
        assert graph.nx.in_degree["b"] == 2
        assert dict(graph.nx.out_degree())["b"] == 0
    assert set(profile.operations) == {
        "nx.degree",
        "nx.in_degree",
        "nx.out_degree.iter",
    }
    assert (
        sum(op.sql_statements for op in profile.operations.values())
        == profile.sql.statements
    )


def test_lazy_work_stays_with_consumer_and_excludes_caller(sql, monkeypatch):
    sql.add_edges_from([("x", "a"), ("x", "b")])
    graph = DiGraph(sql)
    with graph.profile() as created:
        degrees = iter(graph.nx.degree())
        edges = iter(graph.nx.edges(data=True))
    assert created.sql.statements == 0 and not created.operations

    now = 0
    monkeypatch.setattr("grand.profiling.perf_counter", lambda: now)
    with graph.profile() as read:
        next(edges)
        now += 1
        assert graph.nx.number_of_nodes() == 3
        next(edges)
        assert dict(degrees) == {"x": 2, "a": 1, "b": 1}
    assert read.elapsed_ms == 1000
    assert read.operations["nx.edges.iter"].elapsed_ms == 0
    assert read.operations["nx.edges.iter"].sql_statements == 2
    assert read.operations["nx.number_of_nodes"].sql_statements == 1
    assert read.operations["nx.degree.iter"].sql_statements == 3
    assert read.sql.statements == 6
    # Leaving a view partially consumed cannot keep the scope active.
    assert list(edges) == []
    assert read.operations["nx.edges.iter"].calls == 1


def test_nested_profiles_and_unrelated_connections(sql):
    graph = DiGraph(sql)
    other = type(sql)(db_url="sqlite:///:memory:")
    with other, graph.profile() as outer:
        graph.nx.number_of_nodes()
        with graph.profile() as inner:
            graph.nx.number_of_nodes()
            Graph(other).nx.number_of_nodes()
            with sql._engine.connect() as conn:
                conn.exec_driver_sql("SELECT 1")
        graph.nx.number_of_nodes()
    assert outer.sql.statements == outer.operations["nx.number_of_nodes"].calls == 3
    assert inner.sql.statements == inner.operations["nx.number_of_nodes"].calls == 1
    assert len(outer.sql.shapes) == 1
    assert list(outer.sql.shapes.values()) == [3]
    assert "3 × SELECT" in outer.summary()


def test_nested_profiles_share_one_cursor_timer_but_independent_limits(sql):
    graph = DiGraph(sql)
    with graph.profile() as outer, graph.profile(max_shapes=0) as inner:
        graph.nx.number_of_nodes()
        graph.nx.number_of_edges()
    assert inner.sql.cursor_ms == outer.sql.cursor_ms
    assert inner.sql.statements == outer.sql.statements == 2
    assert len(outer.sql.shapes) == 2
    assert not inner.sql.shapes and inner.sql.ungrouped == 2


def test_thread_context_isolation(tmp_path):
    cls = pytest.importorskip("grand.backends._sqlbackend").SQLBackend
    with cls(
        db_url=f"sqlite:///{tmp_path / 'profile.db'}",
        sqlalchemy_kwargs={"connect_args": {"check_same_thread": False}},
    ) as store:
        graph = Graph(store)

        def worker():
            graph.nx.number_of_nodes()
            with graph.profile() as local:
                graph.nx.number_of_edges()
            return local

        with ThreadPoolExecutor(max_workers=1) as pool, graph.profile() as profile:
            local = pool.submit(worker).result(timeout=10)
            graph.nx.number_of_nodes()
        assert profile.sql.statements == local.sql.statements == 1
        assert list(profile.operations) == ["nx.number_of_nodes"]
        assert list(local.operations) == ["nx.number_of_edges"]


def test_sql_failures_propagate_and_detach(sql):
    from sqlalchemy.exc import IntegrityError

    graph = DiGraph(sql)
    graph.nx.add_node("duplicate")
    with pytest.raises(IntegrityError):
        with graph.profile() as failed:
            graph.nx.add_nodes_from([("duplicate", {})])
    assert failed.sql.failures == failed.sql.statements == 1
    assert failed.operations["nx.add_nodes_from"].failures == 1
    assert not sql._engine.dispatch.before_cursor_execute
    assert not sql._engine.dispatch.after_cursor_execute
    assert not sql._engine.dialect.dispatch.handle_error
    with graph.profile() as recovered:
        assert graph.nx.number_of_nodes() == 1
    assert recovered.sql.statements == 1 and recovered.sql.failures == 0
    assert failed.sql.statements == 1


def test_sql_batches_redaction_and_shape_limit(sql):
    from sqlalchemy import text

    graph = DiGraph(sql)
    with graph.profile(max_shapes=2) as profile:
        graph.nx.add_nodes_from(
            (f"private-{i}", {"note": "sensitive"}) for i in range(8)
        )
        for i in range(8):
            assert graph.nx.nodes[f"private-{i}"]["note"] == "sensitive"
        sql._connection.execute(text("SELECT 'sensitive'")).scalar()
    stats = profile.sql
    assert stats.statements == 10 and stats.batches == 1
    assert stats.parameter_sets == stats.largest_batch == 8
    assert sorted(stats.shapes.values()) == [1, 8] and stats.ungrouped == 1
    assert profile.elapsed_ms >= stats.cursor_ms >= 0
    for secret in ("private-", "sensitive", "note", "grand_Nodes"):
        assert secret not in repr(vars(profile)) + profile.summary()
    with graph.profile(max_shapes=0) as totals:
        graph.nx.number_of_nodes()
    assert totals.sql.statements == totals.sql.ungrouped == 1
    assert not totals.sql.shapes
    with pytest.raises(ValueError):
        with graph.profile(max_shapes=-1):
            pass


def test_cache_tracks_actual_lookups_bypasses_and_copies(sql):
    graph = DiGraph(InMemoryCachedBackend(sql, uncacheable_methods=["get_edge_count"]))
    with graph.profile() as profile:
        assert graph.nx.number_of_nodes() == 0
        assert graph.nx.number_of_nodes() == 0
        graph.nx.add_node("x")
        assert graph.nx.number_of_nodes() == 1
        with sql.transaction():
            assert graph.nx.number_of_nodes() == 1
        assert graph.nx.number_of_edges() == 0
    cache = profile.cache
    assert (cache.hits, cache.misses, cache.bypasses) == (1, 2, 2)
    assert cache.invalidations == 1
    assert cache.copies == 6 and cache.copy_ms >= 0
    op = profile.operations["nx.number_of_nodes"]
    assert (op.calls, op.sql_statements, op.cache_hits, op.cache_misses) == (4, 3, 1, 2)


def test_cached_sql_views_keep_hits_and_write_through(sql):
    graph = DiGraph(InMemoryCachedBackend(sql))
    graph.nx.add_edge("a", "b", weight=1)
    with graph.profile() as cold:
        list(graph.nx.edges(data=True))
    with graph.profile() as warm:
        [(_, _, data)] = list(graph.nx.edges(data=True))
    assert cold.sql.statements == 3 and cold.cache.misses >= 3
    assert warm.sql.statements == warm.cache.misses == 0
    assert warm.cache.hits == warm.cache.copies >= 3
    with graph.profile() as updated:
        data["weight"] = 2
    assert updated.cache.invalidations == 1
    assert updated.operations["nx.attributes.update"].sql_statements > 0
    assert graph.nx.edges["a", "b"]["weight"] == 2


def test_dataframe_counts_mask_inputs_and_index_reuse():
    edges = pd.DataFrame({"Source": [1, 1, 2], "Target": [2, 3, 3]})
    graph = DiGraph(DataFrameBackend(directed=True, edge_df=edges))
    with graph.profile() as profile:
        assert len(graph.nx) == len(graph.nx) == 3
        assert list(graph.nx.neighbors(1)) == [2, 3]
        assert list(graph.nx.predecessors(3)) == [1, 2]
    df = profile.dataframe
    assert (df.filter_passes, df.rows_examined) == (2, 6)
    assert (df.index_builds, df.index_reuses) == (1, 1)
    assert profile.operations["nx.neighbors"].rows_examined == 3
    with graph.profile() as bulk:
        assert dict(graph.nx.degree()) == {1: 2, 2: 2, 3: 2}
    assert bulk.dataframe.index_reuses == 1
    assert bulk.dataframe.filter_passes == 0
    assert bulk.dataframe.rows_examined == bulk.dataframe.edge_rows == 3
    assert bulk.operations["nx.degree.iter"].rows_examined == 3
    rows = graph.backend.all_edges_as_iterable(include_metadata=True)
    with graph.profile() as partial:
        next(rows)
    assert len(list(rows)) == 2
    assert partial.dataframe.edge_rows == 1
