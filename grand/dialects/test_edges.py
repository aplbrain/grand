import networkx as nx
import pytest
from networkx.classes import reportviews

from .. import Graph
from ..backends import DataFrameBackend, InMemoryCachedBackend, NetworkXBackend


@pytest.fixture
def sql(directed):
    cls = pytest.importorskip("grand.backends._sqlbackend").SQLBackend
    with cls(directed=directed, db_url="sqlite:///:memory:") as backend:
        yield backend


def test_sql_subclasses_keep_the_original_bulk_method_signature():
    sql_backend = pytest.importorskip("grand.backends._sqlbackend").SQLBackend

    class CustomSQL(sql_backend):
        def all_edges_as_iterable(self, include_metadata=False):
            return super().all_edges_as_iterable(include_metadata)

    with CustomSQL(directed=True) as backend:
        graph = Graph(backend).nx
        graph.add_edge("a", "b", weight=1)
        assert list(graph.edges(data=True)) == [("a", "b", {"weight": 1})]


@pytest.mark.parametrize("directed", [False, True])
@pytest.mark.parametrize("cached", [False, True])
def test_sql_edge_query_budget(sql, directed, cached):
    from sqlalchemy import event

    sql.add_edges_from(("hub", str(i), {"weight": 1}) for i in range(500))
    store = InMemoryCachedBackend(sql) if cached else sql
    graph = Graph(store).nx
    queries = []

    @event.listens_for(sql._engine, "before_cursor_execute")
    def record(conn, cursor, statement, *args):
        queries.append(statement)

    def reset():
        if cached:
            store.clear_cache()
        queries.clear()

    for view in (graph.edges, graph.in_edges, graph.out_edges):
        for edges in (view, view(data=True), view.data("weight")):
            reset()
            assert len(edges) == 500
            assert len(queries) == 1 and "count(" in queries[0].lower()
            reset()
            assert len(list(edges)) == 500
            # A length hint, the node order, and one ordered edge read.
            assert len(queries) <= 3
            if cached:
                queries.clear()
                assert len(list(edges)) == 500
                assert not queries

    reset()
    assert dict(graph.degree(weight="weight"))["hub"] == 500
    assert len(queries) <= 2


@pytest.mark.parametrize("directed", [False, True])
@pytest.mark.parametrize("cached", [False, True])
def test_sql_views_match_adjacency_iteration(sql, directed, cached):
    # Insert edges in a different order from the node and SQL neighbor orders.
    sql.add_node("alone", {})
    sql.add_edges_from(
        [
            ("z", "a", {"w": 1}),
            ("z", "c", {"w": None}),
            ("a", "a", {"w": 0}),
            ("b", "c", {}),
            ("a", "z", {"w": 4}),
            ("a", "b", {"w": 7}),
        ]
    )
    graph = Graph(InMemoryCachedBackend(sql) if cached else sql).nx
    views = [(graph.edges, reportviews.EdgeView(graph))]
    if directed:
        views = [
            (graph.edges, reportviews.OutEdgeView(graph)),
            (graph.out_edges, reportviews.OutEdgeView(graph)),
            (graph.in_edges, reportviews.InEdgeView(graph)),
        ]
    for view, reference in views:
        assert list(view) == list(reference)
        assert list(view(data=True)) == list(reference(data=True))
        assert list(view.data("w", default=-1)) == list(reference.data("w", -1))
        assert len(view) == len(reference)
        assert ("z", "a") in view
        assert view["z", "a"] == reference["z", "a"]
        assert ("a", "a", 0) in view(data="w")


@pytest.mark.parametrize("directed", [False, True])
def test_sql_restricted_views_do_not_read_the_whole_graph(sql, directed, monkeypatch):
    sql.add_edges_from([("a", "b"), ("c", "a"), ("a", "a"), ("b", "c")])
    graph = Graph(sql).nx
    native = nx.DiGraph() if directed else nx.Graph()
    native.add_edges_from([("a", "b"), ("c", "a"), ("a", "a"), ("b", "c")])

    def no_scan(*args, **kwargs):
        pytest.fail("a restricted edge view scanned the graph")

    monkeypatch.setattr(sql, "all_edges_as_iterable", no_scan)
    monkeypatch.setattr(sql, "all_nodes_as_iterable", no_scan)
    for name in ["edges", "out_edges", "in_edges"]:
        view = getattr(graph, name)
        expected = getattr(native, name if directed else "edges")
        for nodes in ("a", ["a", "missing", "c", "a"], []):
            assert sorted(view(nodes)) == sorted(expected(nodes))
        restricted = view(iter(["c", "a", "c"]), data="w", default=5)
        assert sorted(restricted) == sorted(expected(["c", "a"], data="w", default=5))
        assert len(restricted) == len(expected(["c", "a"]))


@pytest.mark.parametrize("directed", [False, True])
@pytest.mark.parametrize("cached", [False, True])
def test_sql_edge_data_stays_live_and_writes_through(sql, directed, cached):
    graph = Graph(InMemoryCachedBackend(sql) if cached else sql).nx
    view = graph.in_edges if directed else graph.edges
    records = view(data=True)
    weights = view.data("w", default=1)
    assert list(records) == []
    graph.add_edge("z", "a", keep=True)
    [(u, v, attrs)] = records
    assert list(weights) == [(u, v, 1)]
    attrs["w"] = 7
    assert sql.get_edge_by_id("z", "a") == {"keep": True, "w": 7}
    assert list(weights) == [(u, v, 7)]
    assert graph.degree("a", weight="w") == 7
    graph.remove_node("z")
    assert list(records) == []
    assert len(view) == 0


@pytest.mark.parametrize("directed", [False, True])
@pytest.mark.parametrize("backend", [NetworkXBackend, DataFrameBackend])
def test_edge_views_keep_native_attributes_and_selections(backend, directed):
    graph = Graph(backend(directed=directed)).nx
    native = nx.DiGraph() if directed else nx.Graph()
    for g in (graph, native):
        g.add_edge("a", "b", w=1)
        g.add_edge("b", "b", w=2)
        g.add_edge("c", "a", w=3)
    for name in ["edges", "in_edges", "out_edges"]:
        edges = getattr(graph, name)
        expected = getattr(native, name if directed else "edges")
        assert sorted(edges(data=True)) == sorted(expected(data=True))
        assert sorted(edges(["b", "missing"])) == sorted(expected(["b"]))
