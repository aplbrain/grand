from copy import copy, deepcopy
import pickle
import warnings

import networkx as nx
import numpy as np
import pandas as pd
import pytest

from .. import Graph
from . import DataFrameBackend, NetworkXBackend
from .backend import InMemoryCachedBackend

SQLBackend = pytest.importorskip("grand.backends._sqlbackend").SQLBackend

MESSAGE = "This backend stores node IDs as strings"


@pytest.fixture(params=["plain", "cached"])
def graph(request):
    """A graph populated through its backend, so nothing has warned yet."""
    with SQLBackend(directed=True, db_url="sqlite:///:memory:") as backend:
        backend.add_edge(12, 13, {"weight": 2})
        yield Graph(
            backend=InMemoryCachedBackend(backend)
            if request.param == "cached"
            else backend
        )


@pytest.fixture
def caught():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield caught


def assert_warned_here(caught):
    assert [warning.category for warning in caught] == [UserWarning]
    assert str(caught[0].message).startswith(MESSAGE)
    assert caught[0].filename == __file__


INTEGER_USES = {
    "add_node": lambda G: G.add_node(5),
    "add_edge source": lambda G: G.add_edge(5, "6"),
    "add_edge target": lambda G: G.add_edge("5", 6),
    "remove_node": lambda G: G.remove_node(12),
    "in": lambda G: 12 in G,
    "has_node": lambda G: G.has_node(12),
    "node data": lambda G: G.nodes[12],
    "has_edge source": lambda G: G.has_edge(12, "13"),
    "has_edge target": lambda G: G.has_edge("12", 13),
    "has_edge missing": lambda G: G.has_edge("12", 99),
    "get_edge_data": lambda G: G.get_edge_data("12", 13),
    "number_of_edges": lambda G: G.number_of_edges("12", 13),
    "edge in": lambda G: ("12", 13) in G.edges,
    "edge data": lambda G: G.edges["12", 13],
    "edges nbunch": lambda G: list(G.edges(12)),
    "adjacency source": lambda G: G[12],
    "adjacency target": lambda G: G["12"][13],
    "adjacency get": lambda G: G["12"].get(13),
    "pred": lambda G: G.pred["13"][12],
    "neighbors": lambda G: G.neighbors(12),
    "successors": lambda G: G.successors(12),
    "predecessors": lambda G: G.predecessors(13),
    "degree": lambda G: G.degree(12),
    "degree index": lambda G: G.degree[12],
    "in degree index": lambda G: G.in_degree[13],
    "out degree index": lambda G: G.out_degree[12],
    "in_degree": lambda G: G.in_degree(13),
    "out_degree": lambda G: G.out_degree(12),
    "weighted degree": lambda G: G.degree(12, weight="weight"),
    "path source": lambda G: nx.has_path(G, 12, "13"),
    "path target": lambda G: nx.has_path(G, "12", 13),
    "generator": lambda G: list(nx.bfs_edges(G, 12)),
}


@pytest.mark.parametrize("use", INTEGER_USES.values(), ids=INTEGER_USES)
def test_integer_ids_warn_once_at_the_calling_line(graph, caught, use):
    use(graph.nx)
    graph.backend.add_edge(12, 13, {})  # In case the call removed node 12.
    graph.nx.has_edge(12, 13)
    graph.nx.add_edge(20, 21)
    nx.has_path(graph.nx, 12, 13)

    assert_warned_here(caught)
    assert caught[0].lineno == use.__code__.co_firstlineno


@pytest.mark.parametrize("node", [np.int64(12), np.uint8(12)])
def test_numpy_integers_warn(graph, caught, node):
    assert graph.nx.has_node(node)
    assert_warned_here(caught)


def test_each_graph_warns_separately(caught):
    with SQLBackend(db_url="sqlite:///:memory:") as backend:
        for graph in (Graph(backend=backend), Graph(backend=backend)):
            graph.nx.has_node(1)
            graph.nx.has_node(1)
    assert len(caught) == 2


def test_warnings_as_errors_stop_retried_writes(graph):
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        for _ in range(2):
            with pytest.raises(UserWarning, match=MESSAGE):
                graph.nx.add_edge(20, 21)
    assert not graph.backend.has_node(20)


def test_warnings_as_errors_stop_retried_degree_lookups(graph):
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        with pytest.raises(UserWarning, match=MESSAGE):
            graph.nx.degree(12)
        with pytest.raises(UserWarning, match=MESSAGE):
            graph.nx.degree[12]


def test_other_ids_and_iteration_are_quiet(graph, caught):
    G = graph.nx
    for node in ("12", "text", True, np.bool_(True), 1.5, None, ("a", 1)):
        G.has_node(node)
        G.has_edge("12", node)
    G.add_edge("12", "14", weight=1)
    list(G.nodes(data=True)), list(G.edges(data=True)), list(G.adjacency())
    G.degree(), G.in_degree(["12"]), G.degree(weight="weight")
    assert nx.has_path(G, "12", "13")
    assert G.number_of_edges() == 2

    assert caught == []


def test_bulk_writes_and_direct_backend_calls_are_quiet(graph, caught):
    graph.nx.add_nodes_from([(1, {}), (np.int64(2), {})])
    graph.nx.add_edges_from([(1, 2), (2, 3)])
    edges = pd.DataFrame({"source": [4, 5], "target": [5, 6]})
    backend = graph.backend
    backend.ingest_from_edgelist_dataframe(edges, "source", "target")
    backend.add_edge(7, 8, {})
    assert backend.has_node(7) and backend.has_edge(7, 8)
    assert backend.get_node_neighbors(7, include_metadata=True)[8] == {}
    assert backend.degree(7) == 1

    assert caught == []


@pytest.mark.parametrize("backend", [NetworkXBackend, DataFrameBackend])
@pytest.mark.parametrize("cached", [False, True])
def test_backends_that_keep_id_types_are_quiet(caught, backend, cached):
    backend = backend(directed=True)
    graph = Graph(backend=InMemoryCachedBackend(backend) if cached else backend)
    graph.nx.add_edge(12, 13)
    assert graph.nx.has_edge(12, 13) and nx.has_path(graph.nx, 12, 13)

    assert [w for w in caught if MESSAGE in str(w.message)] == []


def test_neighbors_can_be_copied_and_pickled(graph, caught):
    neighbors = graph.nx["12"]
    for copied in (
        copy(neighbors),
        deepcopy(neighbors),
        neighbors.copy(),
        pickle.loads(pickle.dumps(neighbors)),
    ):
        assert copied == neighbors
        assert copied[13] == {"weight": 2}
    assert caught == []


def test_graphs_pickled_without_the_flag_still_load(caught):
    graph = Graph()
    graph.nx.add_node(1)
    assert "_warned_on_integer_id" not in vars(graph)

    assert pickle.loads(pickle.dumps(graph)).nx.has_node(1)
    assert caught == []
