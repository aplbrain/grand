import networkx as nx
import pytest

from .. import Graph
from ..backends import DataFrameBackend, InMemoryCachedBackend, NetworkXBackend


@pytest.mark.parametrize("directed", [False, True])
@pytest.mark.parametrize("edge", [("aa", "bb"), (0, 1), ((0, 8), (1, 14))])
def test_networkx_algorithms(directed, edge):
    native = nx.DiGraph() if directed else nx.Graph()
    graph = Graph(directed=directed).nx
    for g in (native, graph):
        g.add_edge(*edge, cost=3)
    iso = nx.algorithms.isomorphism
    matcher = iso.DiGraphMatcher if directed else iso.GraphMatcher
    assert matcher(native, graph).is_isomorphic()
    assert matcher(graph, native).is_isomorphic()
    assert graph.size() == native.size() == 1
    assert graph.size(weight="cost") == native.size(weight="cost")
    assert nx.degree_centrality(graph) == nx.degree_centrality(native)
    if directed:
        assert nx.in_degree_centrality(graph) == nx.in_degree_centrality(native)
        assert nx.out_degree_centrality(graph) == nx.out_degree_centrality(native)
        assert list(nx.topological_sort(graph)) == list(nx.topological_sort(native))


@pytest.mark.parametrize("directed", [False, True])
@pytest.mark.parametrize("attr", ["degree", "in_degree", "out_degree"])
@pytest.mark.parametrize("weight", [None, "cost"])
def test_degree_view(directed, attr, weight):
    native = nx.DiGraph() if directed else nx.Graph()
    graph = Graph(directed=directed).nx
    view = getattr(graph, attr)
    expected = getattr(native, attr if directed else "degree")
    assert view() is view
    assert list(view) == []
    assert len(view) == 0

    pair = (1, 2)
    for g in (native, graph):
        g.add_edge(pair, 1, cost=2)
        g.add_edge(2, 1)
        g.add_edge(pair, pair, cost=4)
        g.add_node("isolated")
    assert list(view) == list(expected)
    assert view[pair] == expected[pair]
    assert view(pair, weight=weight) == expected(pair, weight=weight)

    all_nodes = view(weight=weight)
    selected = [pair, 1, "missing", pair]
    subset = view(iter(selected), weight=weight)
    for g in (native, graph):
        g.add_edge(1, pair, cost=0)
        g.add_edge(1, "new", cost=3.5)
    assert list(all_nodes) == list(expected(weight=weight))
    assert len(all_nodes) == len(native)
    assert list(subset) == list(expected(selected, weight=weight))
    assert len(subset) == 3
    assert subset["new"] == expected("new", weight=weight)
    assert list(view([])) == []
    with pytest.raises(KeyError):
        view["missing"]
    with pytest.raises(nx.NetworkXError):
        view(999)
    with pytest.raises(nx.NetworkXError):
        view([[]])


def test_nbunch_with_iterable_node_ids():
    graph = Graph().nx
    native = nx.Graph()
    for g in (native, graph):
        g.add_edge("a", "b")
        g.add_edge("ab", (0, 1))
        g.add_edge(0, 1)
    for node in ["ab", (0, 1)]:
        assert graph.degree(node) == native.degree(node)
    for nodes in ["ba", (1, 0), ["a", "a", 42]]:
        assert list(graph.degree(nodes)) == list(native.degree(nodes))


def test_nbunch_that_cannot_be_serialized_as_a_node(monkeypatch):
    graph = Graph()
    graph.nx.add_edge(0, 1)

    def unsupported(node):
        raise TypeError("Cannot serialize a generator as a node ID")

    monkeypatch.setattr(graph.backend, "has_node", unsupported)
    assert list(graph.nx.degree(iter([0, 1]))) == [(0, 1), (1, 1)]


@pytest.mark.parametrize("directed", [False, True])
def test_degree_follows_replacement_backend(directed):
    graph = Graph()
    graph.nx.add_edge("old", "edge")
    view = graph.nx.degree
    incoming = graph.nx.in_degree
    assert view["old"] == incoming["old"] == 1
    graph.backend = InMemoryCachedBackend(NetworkXBackend(directed=directed))
    graph.nx.add_edge("x", "y")
    assert list(view) == [("x", 1), ("y", 1)]
    assert view["y"] == 1
    assert list(incoming) == [("x", 0 if directed else 1), ("y", 1)]
    assert incoming["x"] == (0 if directed else 1)


def test_cached_degree_preserves_requested_label_type():
    graph = Graph(InMemoryCachedBackend(NetworkXBackend())).nx
    graph.add_edge(1, 2)
    assert list(graph.degree([1])) == [(1, 1)]
    [(label, count)] = graph.degree([1.0])
    assert isinstance(label, float)
    assert count == 1


def test_cached_sql_degree_uses_distinct_stored_ids():
    pytest.importorskip("sqlalchemy")
    from ..backends import SQLBackend

    with SQLBackend(db_url="sqlite:///:memory:") as backend:
        backend.add_edge("1", "a", {})
        backend.add_edge("1.0", "b", {})
        backend.add_edge("1.0", "c", {})
        graph = Graph(InMemoryCachedBackend(backend)).nx
        assert list(graph.degree([1])) == [(1, 1)]
        assert list(graph.degree([1.0])) == [(1.0, 2)]


def test_text_and_integer_ids_remain_distinct():
    graph = Graph().nx
    graph.add_edge(2, 2, weight=3)
    graph.add_node("2")
    assert graph.degree(2, weight="weight") == 6
    assert graph.degree("2", weight="weight") == 0
    assert list(graph.degree(["2", 2], weight="weight")) == [("2", 0), (2, 6)]


def test_integer_lookup_of_sql_self_loop():
    pytest.importorskip("sqlalchemy")
    from ..backends import SQLBackend

    with SQLBackend(db_url="sqlite:///:memory:") as backend:
        backend.add_edge("2", "2", {"weight": 3})
        graph = Graph(backend).nx
        with pytest.warns(UserWarning, match="stores node IDs as strings"):
            assert graph.degree(2, weight="weight") == 6
        assert graph.degree("2", weight="weight") == 6
        assert list(graph.degree([2, "2"], weight="weight")) == [(2, 6), ("2", 6)]


def test_degree_dictionary_helpers():
    graph = Graph().nx
    graph.add_edge("a", "b")
    degrees = graph.degree()
    assert list(degrees.items()) == [("a", 1), ("b", 1)]
    assert list(degrees.values()) == [1, 1]
    assert degrees.get("a") == 1
    assert degrees.get("missing", 0) == 0
    assert graph.degree(["a"]).get("b") is None
    assert degrees.copy() == dict(degrees) == {"a": 1, "b": 1}


@pytest.mark.parametrize("directed", [False, True])
def test_cached_view_stays_live(directed):
    backend = InMemoryCachedBackend(NetworkXBackend(directed=directed))
    graph = Graph(backend).nx
    graph.add_edge(0, 1, cost=2)
    selected = graph.degree([1, 0, 2], weight="cost")
    assert list(selected) == [(1, 2), (0, 2)]
    graph.add_edge(1, 2, cost=3)
    assert list(selected) == [(1, 5), (0, 2)]
    assert selected[2] == 3
    assert list(selected(2)) == [(2, 1)]


@pytest.mark.parametrize("directed", [False, True])
@pytest.mark.parametrize("weight", [None, "cost", "Source", "Target"])
def test_bulk_degree_uses_one_pass_over_edges(directed, weight, monkeypatch):
    backend = DataFrameBackend(directed=directed)
    graph = Graph(backend).nx
    native = nx.DiGraph() if directed else nx.Graph()
    for g in (graph, native):
        g.add_edge("a", "a", cost=2)
        g.add_edge("b", "a", cost=3)
        g.add_node("c")

    def no_single_reads(*args, **kwargs):
        pytest.fail("bulk degree performed a single-node query")

    monkeypatch.setattr(backend, "get_node_neighbors", no_single_reads)
    monkeypatch.setattr(backend, "get_node_predecessors", no_single_reads)
    monkeypatch.setattr(backend, "get_edge_by_id", no_single_reads)
    for attr in ("degree", "in_degree", "out_degree"):
        expected = getattr(native, attr if directed else "degree")
        assert dict(getattr(graph, attr)(weight=weight)) == dict(
            expected(weight=weight)
        )


@pytest.mark.parametrize("directed", [False, True])
@pytest.mark.parametrize("weight", [None, "cost"])
def test_sql_bulk_degrees(directed, weight, monkeypatch):
    pytest.importorskip("sqlalchemy")
    from ..backends import SQLBackend

    with SQLBackend(db_url="sqlite:///:memory:", directed=directed) as backend:
        graph = Graph(backend).nx
        native = nx.DiGraph() if directed else nx.Graph()
        native.add_edge(0, 0, cost=2)
        for n in range(1, 20):
            native.add_edge(0, n, cost=3)
        native.add_node(20)
        backend.add_edges_from(native.edges(data=True))
        backend.add_node(20, {})
        with pytest.warns(UserWarning, match="stores node IDs as strings"):
            assert graph.degree(0, weight=weight) == native.degree(0, weight=weight)
        calls = []
        execute = backend._connection.execute

        def count_queries(statement, *args, **kwargs):
            calls.append(statement)
            return execute(statement, *args, **kwargs)

        monkeypatch.setattr(backend._connection, "execute", count_queries)
        nodes = [*range(22), 0]
        for attr in ("degree", "in_degree", "out_degree"):
            calls.clear()
            expected = getattr(native, attr if directed else "degree")
            assert list(getattr(graph, attr)(nodes, weight)) == list(
                expected(nodes, weight)
            )
            # One query to filter the selection, up to two grouped counts,
            # and at most one check for isolated or deleted nodes.
            assert len(calls) <= 4
            if weight:
                assert all(query.whereclause is not None for query in calls)


@pytest.mark.parametrize("directed", [False, True])
def test_sql_selection_across_batches(directed, monkeypatch):
    pytest.importorskip("sqlalchemy")
    from ..backends import _sqlbackend

    monkeypatch.setattr(_sqlbackend, "_DEGREE_BATCH", 2)
    with _sqlbackend.SQLBackend(
        db_url="sqlite:///:memory:", directed=directed
    ) as backend:
        graph = Graph(backend).nx
        native = nx.DiGraph() if directed else nx.Graph()
        for g in (graph, native):
            g.add_edge("a", "b", cost=2)
            g.add_edge("a", "a", cost=3)
            g.add_node("c")
        nodes = ["a", "c", "b", "missing", "a"]
        for weight in (None, "cost"):
            assert list(graph.degree(nodes, weight)) == list(
                native.degree(nodes, weight)
            )


def test_restricted_view_after_removal():
    pytest.importorskip("sqlalchemy")
    from ..backends import SQLBackend

    with SQLBackend(db_url="sqlite:///:memory:") as backend:
        graph = Graph(backend).nx
        graph.add_edge("a", "b")
        selected = graph.degree(["a", "b"])
        graph.remove_node("b")
        assert list(graph.degree) == [("a", 0)]
        assert selected["a"] == 0
        with pytest.raises(KeyError):
            list(selected)
