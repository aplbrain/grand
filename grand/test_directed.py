import importlib
from unittest.mock import Mock

import networkx as nx
import pytest

from . import DiGraph, Graph
from .backends import DataFrameBackend, InMemoryCachedBackend, NetworkXBackend


def _backend(module, name, kwargs, requires):
    if requires:
        pytest.importorskip(requires)
    cls = getattr(importlib.import_module(f"grand.backends.{module}"), name)
    return cls, kwargs


@pytest.fixture(
    params=[
        ("_networkx", "NetworkXBackend", {}, None),
        ("_dataframe", "DataFrameBackend", {}, None),
        ("_sqlbackend", "SQLBackend", {"db_url": "sqlite:///:memory:"}, "sqlalchemy"),
        ("_igraph", "IGraphBackend", {}, "igraph"),
        ("_networkit", "NetworkitBackend", {}, "networkit"),
    ],
    ids=lambda param: param[1],
)
def backend(request):
    return _backend(*request.param)


def _assert_direction(G, directed):
    assert G.backend.is_directed() == directed
    assert G.nx.is_directed() == directed
    assert G.igraph.is_directed() == directed
    assert G.networkit.isDirected() == directed

    G.nx.add_edge("A", "B", weight=1)
    G.nx.add_edge("B", "A", weight=2)
    assert G.nx.number_of_edges() == (2 if directed else 1)
    assert G.nx["A"]["B"]["weight"] == (1 if directed else 2)
    assert G.nx["B"]["A"]["weight"] == 2


def test_digraph_keeps_reciprocal_edges_with_either_construction(backend):
    cls, kwargs = backend
    _assert_direction(DiGraph(cls, **kwargs), True)
    _assert_direction(DiGraph(cls(directed=True, **kwargs)), True)
    _assert_direction(
        DiGraph(InMemoryCachedBackend(cls(directed=True, **kwargs))), True
    )


@pytest.mark.parametrize("directed", [True, False])
def test_graph_honors_directed_with_either_construction(backend, directed):
    cls, kwargs = backend
    _assert_direction(Graph(cls, directed=directed, **kwargs), directed)
    _assert_direction(
        Graph(cls(directed=directed, **kwargs), directed=directed), directed
    )


@pytest.mark.parametrize("directed", [True, False])
@pytest.mark.parametrize("cached", [True, False])
def test_graph_uses_the_direction_of_an_existing_backend(backend, directed, cached):
    cls, kwargs = backend
    instance = cls(directed=directed, **kwargs)
    if cached:
        instance = InMemoryCachedBackend(instance)
    _assert_direction(Graph(instance), directed)


@pytest.mark.parametrize("directed", [True, False])
@pytest.mark.parametrize("cached", [True, False])
def test_conflicting_direction_leaves_the_backend_unchanged(backend, directed, cached):
    cls, kwargs = backend
    instance = cls(directed=directed, **kwargs)
    instance.add_node("A", {"color": "blue"})
    instance.add_edge("A", "B", {"weight": 1})
    given = InMemoryCachedBackend(instance) if cached else instance

    with pytest.raises(ValueError, match="was requested"):
        Graph(given, directed=not directed)
    if not directed:
        with pytest.raises(ValueError, match="was requested"):
            DiGraph(given)

    G = Graph(given)
    assert G.nx.is_directed() == directed
    assert G.nx.nodes["A"] == {"color": "blue"}
    assert list(G.nx.edges(data=True)) == [("A", "B", {"weight": 1})]


def test_default_directions():
    _assert_direction(Graph(), False)
    _assert_direction(DiGraph(), True)
    _assert_direction(Graph(NetworkXBackend), False)
    _assert_direction(DiGraph(directed=True), True)


def test_directed_none_requests_no_direction():
    _assert_direction(Graph(NetworkXBackend(directed=True), directed=None), True)
    _assert_direction(DiGraph(directed=None), True)


def test_other_arguments_are_still_ignored_for_an_existing_backend():
    backend = DataFrameBackend(edge_df_source_column="source")
    G = Graph(backend, edge_df_source_column="u")
    assert G.backend is backend
    G.nx.add_edge("A", "B")
    assert "source" in backend._edge_df.columns
    assert "u" not in backend._edge_df.columns


def test_empty_backend_with_a_length_is_not_replaced():
    class Sized(NetworkXBackend):
        def __len__(self):
            return self.get_node_count()

    directed = Sized(directed=True)
    for G in (Graph(directed), DiGraph(directed)):
        assert G.backend is directed
        assert G.nx.is_directed()
    with pytest.raises(ValueError, match="was requested"):
        DiGraph(Sized(directed=False))


def test_digraph_rejects_directed_false_before_creating_a_backend():
    class Recorder(NetworkXBackend):
        created = Mock()

        def __init__(self, directed=False):
            self.created()
            super().__init__(directed=directed)

    with pytest.raises(ValueError, match="directed=False"):
        DiGraph(Recorder, directed=False)
    Recorder.created.assert_not_called()


def test_backend_class_that_ignores_direction_is_rejected():
    class Undirected(NetworkXBackend):
        def __init__(self, directed=False):
            super().__init__(directed=False)

    with pytest.raises(ValueError, match="Undirected has directed=False"):
        DiGraph(Undirected)


def test_networkx_algorithms_follow_edge_direction():
    G = DiGraph(NetworkXBackend(directed=True))
    G.nx.add_edge("A", "B")
    assert nx.has_path(G.nx, "A", "B")
    assert not nx.has_path(G.nx, "B", "A")


@pytest.mark.parametrize("graph_id", [None, "experiment"])
def test_gremlin_rejects_undirected_before_using_the_source(graph_id):
    pytest.importorskip("gremlin_python")
    from .backends._gremlin import GremlinBackend

    source = Mock()
    with pytest.raises(ValueError, match="does not support undirected"):
        GremlinBackend(source, directed=False, graph_id=graph_id)
    with pytest.raises(ValueError, match="does not support undirected"):
        Graph(GremlinBackend, graph=source, directed=False, graph_id=graph_id)
    with pytest.raises(ValueError, match="was requested"):
        Graph(GremlinBackend(source), directed=False)
    assert source.mock_calls == []


def test_gremlin_is_directed_with_either_construction():
    pytest.importorskip("gremlin_python")
    from .backends._gremlin import GremlinBackend

    source = Mock()
    for G in (
        Graph(GremlinBackend, graph=source),
        Graph(GremlinBackend(source)),
        Graph(GremlinBackend(source, directed=True)),
        DiGraph(GremlinBackend, graph=source),
        DiGraph(GremlinBackend(source)),
        DiGraph(InMemoryCachedBackend(GremlinBackend(source))),
    ):
        assert G.nx.is_directed() is True
        assert G.igraph.is_directed() is True
        assert G.networkit.isDirected() is True
    assert source.mock_calls == []
