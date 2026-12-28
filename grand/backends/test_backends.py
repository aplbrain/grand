from ast import literal_eval
from contextlib import nullcontext
from numbers import Integral
from pathlib import Path
import subprocess
import sys

import pytest
import os
import pickle
import pandas as pd

import networkx as nx

from . import NetworkXBackend, DataFrameBackend
from .metadatastore import DictMetadataStore

try:
    from ._dynamodb import DynamoDBBackend

    _CAN_IMPORT_DYNAMODB = True
except ImportError:
    _CAN_IMPORT_DYNAMODB = False

try:
    from ._igraph import IGraphBackend

    _CAN_IMPORT_IGRAPH = True
except ImportError:
    _CAN_IMPORT_IGRAPH = False

try:
    from ._networkit import NetworkitBackend

    _CAN_IMPORT_NETWORKIT = True
except ImportError:
    _CAN_IMPORT_NETWORKIT = False

try:
    from ._sqlbackend import SQLBackend

    _CAN_IMPORT_SQL = True
except ImportError:
    _CAN_IMPORT_SQL = False

from .. import Graph

backend_test_params = [
    pytest.param(
        (NetworkXBackend, {}),
        marks=pytest.mark.skipif(
            os.environ.get("TEST_NETWORKXBACKEND", default="1") != "1",
            reason="NetworkX Backend skipped because $TEST_NETWORKXBACKEND != 1.",
        ),
        id="NetworkXBackend",
    ),
    pytest.param(
        (DataFrameBackend, {}),
        marks=pytest.mark.skipif(
            os.environ.get("TEST_DATAFRAMEBACKEND", default="1") != "1",
            reason="DataFrameBackend skipped because $TEST_DATAFRAMEBACKEND != 1.",
        ),
        id="DataFrameBackend",
    ),
]

if _CAN_IMPORT_DYNAMODB:
    backend_test_params.append(
        pytest.param(
            (DynamoDBBackend, {}),
            marks=pytest.mark.skipif(
                os.environ.get("TEST_DYNAMODB", default="0") != "1",
                reason="DynamoDB Backend requires an explicitly configured local or mocked service.",
            ),
            id="DynamoDBBackend",
        ),
    )

if _CAN_IMPORT_SQL:
    backend_test_params.append(
        pytest.param(
            (SQLBackend, {"db_url": "sqlite:///:memory:"}),
            marks=pytest.mark.skipif(
                os.environ.get("TEST_SQLBACKEND", default="1") != "1",
                reason="SQL Backend skipped because $TEST_SQLBACKEND != 1 or sqlalchemy is not installed.",
            ),
            id="SQLBackend",
        ),
    )
if _CAN_IMPORT_IGRAPH:
    backend_test_params.append(
        pytest.param(
            (IGraphBackend, {}),
            marks=pytest.mark.skipif(
                os.environ.get("TEST_IGRAPHBACKEND", default="1") != "1",
                reason="IGraph Backend skipped because $TEST_IGRAPHBACKEND != 1 or igraph is not installed.",
            ),
            id="IGraphBackend",
        ),
    )
if _CAN_IMPORT_NETWORKIT:
    backend_test_params.append(
        pytest.param(
            (NetworkitBackend, {}),
            marks=pytest.mark.skipif(
                os.environ.get("TEST_NETWORKIT", default="1") != "1",
                reason="Networkit Backend skipped because $TEST_NETWORKIT != 1 or networkit is not installed.",
            ),
            id="NetworkitBackend",
        ),
    )

# @pytest.mark.parametrize("backend", backend_test_params)
class TestBackendPersistence:
    def test_sqlite_persistence(self):
        if not _CAN_IMPORT_SQL:
            return

        dbpath = "grand_peristence_test_temp.db"
        url = "sqlite:///" + dbpath

        # arrange
        backend = SQLBackend(db_url=url, directed=True)
        node0 = backend.add_node("A", {"foo": "bar"})
        backend.commit()
        backend.close()
        # act
        backend = SQLBackend(db_url=url, directed=True)
        nodes = list(backend.all_nodes_as_iterable())
        # assert
        assert node0 in nodes

        # test remove_node
        backend = SQLBackend(db_url=url, directed=True)
        node1, node2 = backend.add_node("A", {}), backend.add_node("B", {})
        backend.add_edge(node1, node2, {})
        assert backend.has_node(node1)
        assert backend.has_edge(node1, node2)
        backend.remove_node(node1)
        assert not backend.has_node(node1)
        assert not backend.has_edge(node1, node2)
        with pytest.raises(KeyError):
            assert not backend.get_node_by_id(node1)

        # cleanup
        os.remove(dbpath)


@pytest.mark.parametrize("backend", backend_test_params)
class TestBackend:
    def test_can_create(self, backend):
        backend, kwargs = backend
        backend(**kwargs)

    def test_can_create_directed_and_undirected_backends(self, backend):
        backend, kwargs = backend
        b = backend(directed=True, **kwargs)
        assert b.is_directed() == True

        b = backend(directed=False, **kwargs)
        assert b.is_directed() == False

    def test_can_add_node(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        nxG = nx.Graph()
        G.nx.add_node("A", k="v")
        nxG.add_node("A", k="v")
        assert len(G.nx.nodes()) == len(nxG.nodes())
        G.nx.add_node("B", k="v")
        nxG.add_node("B", k="v")
        assert len(G.nx.nodes()) == len(nxG.nodes())

    def test_can_update_node(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        G.nx.add_node("A", k="v", z=3)
        G.nx.add_node("A", k="v2", x=4)
        assert G.nx.nodes["A"]["k"] == "v2"
        assert G.nx.nodes["A"]["x"] == 4
        assert G.nx.nodes["A"]["z"] == 3

    def test_missing_node_raises(self, backend):
        backend, kwargs = backend
        b = backend(**kwargs)

        assert not b.has_node("missing")
        with pytest.raises((KeyError, IndexError)):
            b.get_node_by_id("missing")

    def test_can_add_edge(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        nxG = nx.Graph()
        G.nx.add_edge("A", "B")
        nxG.add_edge("A", "B")
        assert len(G.nx.edges()) == len(nxG.edges())
        G.nx.add_edge("A", "B")
        nxG.add_edge("A", "B")
        assert len(G.nx.edges()) == len(nxG.edges())

    def test_can_update_edge(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        G.nx.add_edge("A", "B", k="v", z=3)
        G.nx.add_edge("A", "B", k="v2", x=4)
        assert G.nx.get_edge_data("A", "B")["k"] == "v2"
        assert G.nx.get_edge_data("A", "B")["x"] == 4
        assert G.nx.get_edge_data("A", "B")["z"] == 3
        assert len(G.nx.nodes()) == 2

    @pytest.mark.parametrize("directed", [False, True])
    def test_missing_edge_raises(self, backend, directed):
        backend, kwargs = backend
        b = backend(directed=directed, **kwargs)

        def assert_missing(u, v):
            assert not b.has_edge(u, v)
            with pytest.raises((KeyError, IndexError)):
                b.get_edge_by_id(u, v)

        assert_missing("missing", "edge")
        b.add_edge("A", "B", {})
        b.add_node("C", {})
        assert_missing("A", "missing")
        assert_missing("missing", "B")
        assert_missing("A", "C")
        assert b.has_edge("A", "B")
        assert b.has_edge("B", "A") == (not directed)

    def test_can_get_node(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        nxG = nx.Graph()
        md = dict(k="B")
        G.nx.add_node("A", **md)
        nxG.add_node("A", **md)
        assert G.nx.nodes["A"] == nxG.nodes["A"]

    def test_can_get_edge(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        nxG = nx.Graph()
        md = {"k": "B"}
        G.nx.add_edge("A", "B", **md)
        nxG.add_edge("A", "B", **md)
        assert G.nx.get_edge_data("A", "B") == nxG.get_edge_data("A", "B")

    def test_can_get_neighbors(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        nxG = nx.Graph()
        G.nx.add_edge("A", "B")
        nxG.add_edge("A", "B")
        assert sorted([i for i in G.nx.neighbors("A")]) == sorted(
            [i for i in nxG.neighbors("A")]
        )
        assert sorted([i for i in G.nx.neighbors("B")]) == sorted(
            [i for i in nxG.neighbors("B")]
        )
        G.nx.add_edge("A", "C")
        nxG.add_edge("A", "C")
        assert sorted([i for i in G.nx.neighbors("A")]) == sorted(
            [i for i in nxG.neighbors("A")]
        )
        assert sorted([i for i in G.nx.neighbors("B")]) == sorted(
            [i for i in nxG.neighbors("B")]
        )
        assert sorted([i for i in G.nx.neighbors("C")]) == sorted(
            [i for i in nxG.neighbors("C")]
        )

    def test_undirected_adj(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        nxG = nx.Graph()
        assert G.nx._adj == nxG._adj
        G.nx.add_edge("A", "B")
        nxG.add_edge("A", "B")
        assert G.nx._adj == nxG._adj

    def test_directed_adj(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=True, **kwargs))
        nxG = nx.DiGraph()
        assert G.nx._adj == nxG._adj
        G.nx.add_edge("A", "B")
        nxG.add_edge("A", "B")
        assert G.nx._adj == nxG._adj

    def test_can_traverse_undirected_graph(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        nxG = nx.Graph()
        md = dict(k="B")
        G.nx.add_edge("A", "B", **md)
        nxG.add_edge("A", "B", **md)
        assert dict(nx.bfs_successors(G.nx, "A")) == dict(nx.bfs_successors(nxG, "A"))
        G.nx.add_edge("B", "C", **md)
        nxG.add_edge("B", "C", **md)
        assert dict(nx.bfs_successors(G.nx, "A")) == dict(nx.bfs_successors(nxG, "A"))
        G.nx.add_edge("B", "D", **md)
        nxG.add_edge("B", "D", **md)
        assert dict(nx.bfs_successors(G.nx, "A")) == dict(nx.bfs_successors(nxG, "A"))
        assert dict(nx.bfs_successors(G.nx, "C")) == dict(nx.bfs_successors(nxG, "C"))

    def test_can_traverse_directed_graph(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=True, **kwargs))
        nxG = nx.DiGraph()
        md = dict(k="B")
        G.nx.add_edge("A", "B", **md)
        nxG.add_edge("A", "B", **md)
        assert dict(nx.bfs_successors(G.nx, "A")) == dict(nx.bfs_successors(nxG, "A"))
        G.nx.add_edge("B", "C", **md)
        nxG.add_edge("B", "C", **md)
        assert dict(nx.bfs_successors(G.nx, "A")) == dict(nx.bfs_successors(nxG, "A"))
        G.nx.add_edge("B", "D", **md)
        nxG.add_edge("B", "D", **md)
        assert dict(nx.bfs_successors(G.nx, "A")) == dict(nx.bfs_successors(nxG, "A"))
        assert dict(nx.bfs_successors(G.nx, "C")) == dict(nx.bfs_successors(nxG, "C"))

    def test_directed_predecessors_and_successors(self, backend):
        backend, kwargs = backend
        b = backend(directed=True, **kwargs)
        b.add_edge("A", "B", {"weight": 1})
        b.add_edge("C", "B", {"weight": 2})

        assert set(b.get_node_predecessors("B")) == {"A", "C"}
        assert set(b.get_node_successors("A")) == {"B"}

    def test_undirected_predecessors_match_neighbors(self, backend):
        backend, kwargs = backend
        b = backend(directed=False, **kwargs)
        b.add_edge("A", "B", {"weight": 1})

        assert set(b.get_node_predecessors("A")) == {"B"}
        assert set(b.get_node_predecessors("B")) == {"A"}
        assert b.get_node_predecessors("A", include_metadata=True)["B"]["weight"] == 1
        assert b.get_node_predecessors("B", include_metadata=True)["A"]["weight"] == 1
        assert set(b.get_node_neighbors("A")) == {"B"}

    def test_subgraph_isomorphism_undirected(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=False, **kwargs))
        nxG = nx.Graph()

        G.nx.add_edge("A", "B")
        nxG.add_edge("A", "B")
        G.nx.add_edge("B", "C")
        nxG.add_edge("B", "C")
        G.nx.add_edge("C", "A")
        nxG.add_edge("C", "A")

        from networkx.algorithms.isomorphism import GraphMatcher

        assert len(
            [i for i in GraphMatcher(G.nx, G.nx).subgraph_monomorphisms_iter()]
        ) == len([i for i in GraphMatcher(nxG, nxG).subgraph_monomorphisms_iter()])

    def test_subgraph_isomorphism_directed(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=True, **kwargs))
        nxG = nx.DiGraph()

        G.nx.add_edge("A", "B")
        nxG.add_edge("A", "B")
        G.nx.add_edge("B", "C")
        nxG.add_edge("B", "C")
        G.nx.add_edge("C", "A")
        nxG.add_edge("C", "A")

        from networkx.algorithms.isomorphism import DiGraphMatcher

        assert len(
            [i for i in DiGraphMatcher(G.nx, G.nx).subgraph_monomorphisms_iter()]
        ) == len([i for i in DiGraphMatcher(nxG, nxG).subgraph_monomorphisms_iter()])

    def test_can_get_edge_metadata(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        G.nx.add_edge("foo", "bar", baz=True)
        assert list(G.nx.edges(data=True)) == [("foo", "bar", {"baz": True})]

    def test_can_get_edges(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        G.nx.add_edge("foo", "bar", baz=True)
        assert list(G.backend.all_edges_as_iterable()) == [("foo", "bar")]

    def test_edge_dne_raises(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        G.nx.add_edge("foo", "bar", baz=True)

        assert G.nx.has_edge("foo", "crab") == False
        assert G.nx.has_edge("foo", "bar") == True
        # assert G.nx.edges[("foo", "bar")] != None
        # with pytest.raises(Exception):
        #     G.nx.edges[("foo", "crab")]

    def test_reverse_edges_in_undirected(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=False, **kwargs))
        G.nx.add_edge("foo", "bar", baz=True)

        assert G.nx.has_edge("foo", "bar") == True
        assert G.nx.has_edge("bar", "foo") == True

    def test_undirected_degree(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=False, **kwargs))
        G.nx.add_edge("foo", "bar", baz=True)
        assert G.nx.degree("foo") == 1
        assert G.nx.degree("bar") == 1

    def test_directed_degree(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=True, **kwargs))
        G.nx.add_edge("foo", "bar", baz=True)
        assert G.nx.degree("foo") == 1
        assert G.nx.degree("bar") == 1
        assert G.nx.in_degree("bar") == 1
        assert G.nx.out_degree("bar") == 0
        assert G.nx.in_degree("foo") == 0
        assert G.nx.out_degree("foo") == 1

    def test_undirected_degree_multiple(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=False, **kwargs))
        G.nx.add_edge("foo", "bar", baz=True)
        G.nx.add_edge("foo", "baz", baz=True)
        assert G.nx.degree("foo") == 2
        assert G.nx.degree("bar") == 1
        assert G.nx.degree("baz") == 1

    def test_directed_degree_multiple(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(directed=True, **kwargs))
        G.nx.add_edge("foo", "bar", baz=True)
        G.nx.add_edge("foo", "baz", baz=True)
        assert G.nx.degree("foo") == 2
        assert G.nx.degree("bar") == 1
        assert G.nx.degree("baz") == 1
        assert G.nx.out_degree("foo") == 2
        assert G.nx.out_degree("bar") == 0
        assert G.nx.out_degree("baz") == 0
        assert G.nx.in_degree("foo") == 0
        assert G.nx.in_degree("bar") == 1
        assert G.nx.in_degree("baz") == 1

    def test_node_count(self, backend):
        backend, kwargs = backend
        G = Graph(backend=backend(**kwargs))
        G.nx.add_node("foo", bar=True)
        G.nx.add_node("bar", foo=True)
        assert len(G.nx) == 2


@pytest.mark.benchmark
@pytest.mark.parametrize("backend", backend_test_params)
def test_node_addition_performance(backend):
    backend, kwargs = backend
    G = Graph(backend=backend(directed=True, **kwargs))
    for i in range(1000):
        G.nx.add_node(i)
    assert len(G.nx) == 1000


@pytest.mark.benchmark
@pytest.mark.parametrize("backend", backend_test_params)
def test_get_density_performance(backend):
    backend, kwargs = backend
    G = Graph(backend=backend(directed=True, **kwargs))
    transaction = getattr(G.backend, "transaction", None)
    with transaction() if transaction else nullcontext():
        for i in range(1000):
            G.nx.add_node(i)
        for i in range(1000 - 1):
            G.nx.add_edge(i, i + 1)
    assert nx.density(G.nx) <= 0.005


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_duplicate_node_updates_without_orphans():
    backend = NetworkitBackend()

    first_id = backend.add_node("A", {"first": True})
    second_id = backend.add_node("A", {"second": True})

    assert second_id == first_id
    assert backend.get_node_count() == 1
    assert backend._nk_graph.numberOfNodes() == 1
    assert backend.all_nodes_as_iterable(include_metadata=True) == [
        ("A", {"first": True, "second": True})
    ]


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_node_metadata_failure_rolls_back_physical_node():
    class FailingMetadataStore(DictMetadataStore):
        def add_node(self, node_name, metadata):
            raise RuntimeError("metadata failed")

    backend = NetworkitBackend(metadata_store=FailingMetadataStore())

    with pytest.raises(RuntimeError, match="metadata failed"):
        backend.add_node("A", {})

    assert backend.get_node_count() == 0
    assert not backend.has_node("A")


class _CustomMetadataStore(DictMetadataStore):
    """A store with its own methods, at module level so that it can be pickled."""

    def add_edge(self, u, v, metadata):
        super().add_edge(u, v, metadata)


# Every way to read the metadata of the only edge in an undirected graph.
_NETWORKIT_EDGE_READS = {
    "listing": lambda b, u, v: b.all_edges_as_iterable(include_metadata=True)[0][2],
    "nx edges": lambda b, u, v: list(Graph(backend=b).nx.edges(data=True))[0][2],
    "edge": lambda b, u, v: b.get_edge_by_id(u, v),
    "reverse edge": lambda b, u, v: b.get_edge_by_id(v, u),
    "neighbors": lambda b, u, v: b.get_node_neighbors(u, True)[v],
    "reverse neighbors": lambda b, u, v: b.get_node_neighbors(v, True)[u],
    "predecessors": lambda b, u, v: b.get_node_predecessors(u, True)[v],
    "reverse predecessors": lambda b, u, v: b.get_node_predecessors(v, True)[u],
    "nx": lambda b, u, v: Graph(backend=b).nx[u][v],
    "reverse nx": lambda b, u, v: Graph(backend=b).nx[v][u],
}


def _networkit_edge_views(backend, u, v):
    assert len(backend.all_edges_as_iterable()) == 1
    return [read(backend, u, v) for read in _NETWORKIT_EDGE_READS.values()]


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("bulk", [False, True])
@pytest.mark.parametrize("nodes", [("A", "B"), ("B", "A"), (1, "A"), (("x", 1), None)])
@pytest.mark.parametrize("register_reversed", [False, True])
def test_networkit_undirected_edge_has_one_set_of_metadata(nodes, register_reversed, bulk):
    u, v = nodes
    backend = NetworkitBackend()
    for node in reversed(nodes) if register_reversed else nodes:
        backend.add_node(node, {})

    backend.add_edge(u, v, {"weight": 3, "color": "red"})
    assert _networkit_edge_views(backend, u, v) == [{"weight": 3, "color": "red"}] * 10

    if bulk:
        backend.add_edges_from([(v, u, {"weight": 5}), (v, u, {"weight": 7})])
    else:
        backend.add_edge(v, u, {"weight": 7})
    assert _networkit_edge_views(backend, u, v) == [{"weight": 7, "color": "red"}] * 10
    assert len(backend._meta.edata) == backend.get_edge_count() == 1
    assert dict(Graph(backend=backend).nx.degree(weight="weight")) == {u: 7, v: 7}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_directed_reciprocal_edges_keep_separate_metadata():
    backend = NetworkitBackend(directed=True)
    backend.add_edge("A", "B", {"weight": 3, "color": "red"})
    backend.add_edge("B", "A", {"weight": 7})
    backend.add_edge("B", "A", {"size": 1})

    assert backend.get_edge_by_id("A", "B") == {"weight": 3, "color": "red"}
    assert backend.get_edge_by_id("B", "A") == {"weight": 7, "size": 1}
    assert backend.get_edge_count() == 2


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("directed", [False, True])
def test_networkit_self_loop_updates_metadata(directed):
    backend = NetworkitBackend(directed=directed)
    backend.add_edge("A", "A", {"weight": 3, "color": "red"})
    backend.add_edge("A", "A", {"weight": 7})

    expected = {"weight": 7, "color": "red"}
    assert backend.get_edge_by_id("A", "A") == expected
    assert backend.all_edges_as_iterable(include_metadata=True) == [("A", "A", expected)]
    assert backend.get_node_neighbors("A", include_metadata=True) == {"A": expected}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("register", [("A", "B"), ("B", "A")])
@pytest.mark.parametrize("stored", [("A", "B"), ("B", "A")])
def test_networkit_reuses_existing_edge_metadata_in_either_orientation(register, stored):
    store = DictMetadataStore()
    store.add_edge(*stored, {"weight": 3, "color": "red"})
    backend = NetworkitBackend(metadata_store=store)
    for node in register:
        backend.add_node(node, {})

    backend.add_edge("A", "B", {"weight": 7})

    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 7, "color": "red"}] * 10
    assert len(store.edata) == 1


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("register", [("A", "B"), ("B", "A")])
@pytest.mark.parametrize("custom", [False, True])
def test_networkit_combines_edge_metadata_stored_in_both_orientations(register, custom):
    store = _CustomMetadataStore() if custom else DictMetadataStore()
    store.add_edge("A", "B", {"weight": 3, "color": "red"})
    store.add_edge("B", "A", {"weight": 5, "size": 1})
    backend = NetworkitBackend(metadata_store=store)
    for node in register:
        backend.add_node(node, {})

    backend.add_edge("B", "A", {"weight": 7})

    expected = {"weight": 7, "color": "red", "size": 1}
    assert _networkit_edge_views(backend, "A", "B") == [expected] * 10

    # Neither record may bring back an old value when the store is used again.
    reopened = NetworkitBackend(metadata_store=store)
    for node in reversed(register):
        reopened.add_node(node, {})
    reopened.add_edge("A", "B", {})
    assert _networkit_edge_views(reopened, "A", "B") == [expected] * 10

    # The first graph still finds its edge in the shared store.
    backend.add_edge("A", "B", {})
    assert _networkit_edge_views(backend, "A", "B") == [expected] * 10

    if not custom:
        del backend.get_edge_by_id("A", "B")["color"]
        backend.add_edge("A", "B", {"size": 2})
        assert backend.get_edge_by_id("A", "B") == {"weight": 7, "size": 2}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("missing", [KeyError, IndexError, None])
def test_networkit_custom_store_can_ignore_edge_orientation(missing):
    class UnorderedMetadataStore(DictMetadataStore):
        def add_edge(self, u, v, metadata):
            self.edata.setdefault(frozenset([u, v]), {}).update(metadata or {})

        def get_edge(self, u, v):
            if frozenset([u, v]) in self.edata:
                return dict(self.edata[frozenset([u, v])])
            if missing is not None:
                raise missing((u, v))

    backend = NetworkitBackend(metadata_store=UnorderedMetadataStore())
    backend.add_edge("A", "B", {"weight": 3, "color": "red"})
    backend.add_edge("B", "A", {"weight": 7})

    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 7, "color": "red"}] * 10
    assert len(backend._meta.edata) == 1


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("stored", [None, ("A", "B"), ("B", "A")])
def test_networkit_keeps_omitted_attributes_when_a_custom_store_replaces_records(stored):
    class ReplacingMetadataStore(DictMetadataStore):
        def add_edge(self, u, v, metadata):
            self.edata[(u, v)] = dict(metadata or {})

    store = ReplacingMetadataStore()
    if stored:
        store.add_edge(*stored, {"size": 1})
    backend = NetworkitBackend(metadata_store=store)
    backend.add_edge("A", "B", {"weight": 3, "color": "red"})
    backend.add_edge("B", "A", {"weight": 7})
    backend.add_edge("A", "A", {"weight": 1, "color": "blue"})
    backend.add_edge("A", "A", {"weight": 2})

    expected = {"weight": 7, "color": "red", **({"size": 1} if stored else {})}
    assert backend.get_edge_by_id("A", "B") == expected
    assert backend.get_edge_by_id("B", "A") == expected
    assert backend.get_edge_by_id("A", "A") == {"weight": 2, "color": "blue"}
    assert len(store.edata) == 2


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("missing", [KeyError, IndexError, None])
@pytest.mark.parametrize("register", [("A", "B"), ("B", "A")])
def test_networkit_custom_store_can_hold_either_orientation(register, missing):
    class CustomMetadataStore(DictMetadataStore):
        def get_edge(self, u, v):
            if (u, v) in self.edata or missing is None:
                return self.edata.get((u, v))
            raise missing((u, v))

    store = CustomMetadataStore()
    store.add_edge("B", "A", {"weight": 3, "color": "red"})
    backend = NetworkitBackend(metadata_store=store)
    for node in register:
        backend.add_node(node, {})
    backend.add_edge("A", "B", {"weight": 7})

    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 7, "color": "red"}] * 10
    assert list(store.edata) == [("B", "A")]


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("store_class", [DictMetadataStore, _CustomMetadataStore])
@pytest.mark.parametrize("nodes", [("A", "B"), ("B", "A")])
def test_networkit_attribute_writes_persist_after_two_records_are_combined(nodes, store_class):
    backend = NetworkitBackend(metadata_store=store_class())
    backend.add_edge(*nodes, {})
    backend._meta = store_class()
    backend._meta.edata = {
        nodes: {"weight": 3},
        tuple(reversed(nodes)): {"weight": 7, "size": 1},
    }
    graph = Graph(backend=backend)

    nx.set_edge_attributes(graph.nx, {("A", "B"): 42}, "weight")
    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 42, "size": 1}] * 10
    metadata = graph.nx["B"]["A"]
    backend.add_edge("B", "A", {"weight": 9})
    assert metadata == {"weight": 9, "size": 1}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_reading_an_old_graph_removes_its_second_record():
    backend = NetworkitBackend()
    backend.add_edge("A", "B", {})
    backend._meta = DictMetadataStore()
    backend._meta.edata = {("A", "B"): {"weight": 3}, ("B", "A"): {"weight": 7}}
    backend.get_edge_by_id("B", "A")["weight"] = 42

    reopened = NetworkitBackend(metadata_store=backend._meta)
    reopened.add_edge("B", "A", {})
    assert _networkit_edge_views(reopened, "A", "B") == [{"weight": 42}] * 10

    # A second record can also be written directly to the store of a live graph.
    backend._meta.add_edge("B", "A", {"size": 1})
    backend.add_edge("B", "A", {})
    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 42, "size": 1}] * 10


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("nodes", [("A", "B"), ("B", "A")])
@pytest.mark.parametrize("store_class", [DictMetadataStore, _CustomMetadataStore])
def test_networkit_reusing_the_store_of_an_old_graph_keeps_its_values(nodes, store_class):
    backend = NetworkitBackend(metadata_store=store_class())
    backend.add_edge(*nodes, {})
    backend._meta = store_class()
    backend._meta.edata = {("A", "B"): {"weight": 3}, ("B", "A"): {"weight": 7}}
    expected = dict(backend.get_edge_by_id("A", "B"))

    reopened = NetworkitBackend(metadata_store=backend._meta)
    reopened.add_edge(*reversed(nodes), {})
    for graph in (backend, reopened):
        assert _networkit_edge_views(graph, "A", "B") == [expected] * 10


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("nodes", [("A", "B"), ("B", "A")])
@pytest.mark.parametrize("read_first", [False, True])
@pytest.mark.parametrize("weights", [(9,), (8, 9)])
def test_networkit_updates_both_records_of_a_store_that_keeps_the_given_dict(
    nodes, read_first, weights
):
    class KeepingMetadataStore(DictMetadataStore):
        def add_edge(self, u, v, metadata):
            self.edata[(u, v)] = metadata

    backend = NetworkitBackend(metadata_store=KeepingMetadataStore())
    backend.add_edge(*nodes, {})
    backend._meta = KeepingMetadataStore()
    backend._meta.edata = {("A", "B"): {"weight": 3}, ("B", "A"): {"weight": 7}}
    if read_first:
        backend.get_edge_by_id("A", "B")
    for weight in weights:
        backend.add_edge("B", "A", {"weight": weight})

    reopened = NetworkitBackend(metadata_store=backend._meta)
    reopened.add_edge(*reversed(nodes), {})
    for graph in (backend, reopened):
        assert _networkit_edge_views(graph, "A", "B") == [{"weight": 9}] * 10


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("write", [False, True])
def test_networkit_removes_a_second_key_for_the_same_dict(write):
    shared = {"weight": 3}
    store = DictMetadataStore()
    store.edata = {("A", "B"): shared, ("B", "A"): shared}
    backend = NetworkitBackend(metadata_store=None if not write else store)
    backend.add_edge("A", "B", {})
    backend._meta = store

    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 3}] * 10
    assert len(store.edata) == 1


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_updates_do_not_copy_existing_metadata():
    class NoCopy(dict):
        # Python only calls keys() to copy a dict subclass that defines __iter__.
        def __iter__(self):
            raise AssertionError("copied the existing metadata")

        keys = __iter__

    backend = NetworkitBackend()
    backend.add_edge("A", "B", {})
    backend._meta.edata[("A", "B")] = NoCopy(weight=3)
    backend.add_edge("B", "A", {"weight": 7})
    assert backend.get_edge_by_id("A", "B")["weight"] == 7


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_leaves_unusual_dict_store_records_alone():
    class TextMetadataStore(DictMetadataStore):
        def __init__(self):
            self.ndata, self.edges = {}, {}

        def add_edge(self, u, v, metadata):
            self.edges[(u, v)] = repr(metadata)

        def get_edge(self, u, v):
            return literal_eval(self.edges[(u, v)])

    backend = NetworkitBackend(metadata_store=TextMetadataStore())
    backend.add_edge("A", "B", {"weight": 3, "color": "red"})
    backend.add_edge("B", "A", {"weight": 7})
    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 7, "color": "red"}] * 10


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("store_class", [DictMetadataStore, _CustomMetadataStore])
@pytest.mark.parametrize("supplied", [False, True])
def test_networkit_deleted_attributes_do_not_come_back(store_class, supplied):
    store = store_class()
    store.edata = {("A", "B"): {"weight": 3}, ("B", "A"): {"color": "red"}}
    backend = NetworkitBackend(metadata_store=store if supplied else store_class())
    backend.add_edge("A", "B", {})
    backend._meta = store
    graph = Graph(backend=backend)

    del graph.nx["A"]["B"]["color"]
    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 3}] * 10
    backend.add_edge("B", "A", {"size": 1})
    assert _networkit_edge_views(backend, "A", "B") == [{"weight": 3, "size": 1}] * 10


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("register", [("A", "B"), ("B", "A")])
def test_networkit_returned_edge_metadata_stays_live_when_the_store_is_reused(register):
    first = NetworkitBackend(metadata_store=DictMetadataStore())
    first.add_edge("A", "B", {"weight": 3})
    metadata = first.get_edge_by_id("A", "B")
    second = NetworkitBackend(metadata_store=first._meta)
    for node in register:
        second.add_node(node, {})

    second.add_edge("A", "B", {"weight": 7})
    assert metadata == {"weight": 7}
    first.add_edge("B", "A", {"weight": 9})
    metadata["size"] = 1
    for backend in (first, second):
        assert _networkit_edge_views(backend, "A", "B") == [{"weight": 9, "size": 1}] * 10


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("store_class", [DictMetadataStore, _CustomMetadataStore])
def test_networkit_separates_edges_that_share_a_dict_in_a_restored_graph(store_class):
    backend = NetworkitBackend(metadata_store=store_class())
    backend.add_edge("A", "B", {})
    backend.add_edge("A", "C", {})
    shared = {"weight": 3}
    backend._meta = store_class()
    backend._meta.edata = {("A", "B"): shared, ("A", "C"): shared}

    backend.add_edge("B", "A", {"weight": 7})

    assert backend.get_edge_by_id("A", "B") == {"weight": 7}
    assert backend.get_edge_by_id("A", "C") == {"weight": 3}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("stored", [("A", "B"), ("B", "A")])
@pytest.mark.parametrize("written", [("A", "B"), ("B", "A")])
@pytest.mark.parametrize("store_class", [DictMetadataStore, _CustomMetadataStore])
def test_networkit_separates_edges_that_share_a_dict_in_an_existing_store(
    stored, written, store_class
):
    shared = {"weight": 3}
    store = store_class()
    store.add_edge(*stored, shared)
    store.add_edge("A", "C", shared)
    backend = NetworkitBackend(metadata_store=store)
    backend.add_edge("A", "C", {})

    backend.add_edge(*written, {"weight": 7})

    assert backend.get_edge_by_id("A", "B") == {"weight": 7}
    assert backend.get_edge_by_id("A", "C") == {"weight": 3}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("first_read", _NETWORKIT_EDGE_READS)
@pytest.mark.parametrize("nodes", [("A", "B"), ("B", "A")])
@pytest.mark.parametrize("store_class", [DictMetadataStore, _CustomMetadataStore])
@pytest.mark.parametrize("two_records", [False, True])
def test_networkit_reads_edges_of_a_graph_pickled_by_an_older_version(
    first_read, nodes, store_class, two_records
):
    old = NetworkitBackend(metadata_store=store_class())
    old.add_edge(*nodes, {})
    # Older versions keyed each record by the order of the write.
    old._meta.edata = {tuple(reversed(nodes)): {"weight": 7, "size": 1}}
    expected = {"weight": 7, "size": 1}
    if two_records:
        old._meta.edata[nodes] = {"weight": 3, "color": "red"}
        expected = {"weight": 3, "size": 1, "color": "red"}
    vars(old).pop("_checked_source", None)
    vars(old).pop("_checked_graph", None)
    backend = pickle.loads(pickle.dumps(old))

    assert _NETWORKIT_EDGE_READS[first_read](backend, "A", "B") == expected
    assert _networkit_edge_views(backend, "A", "B") == [expected] * 10
    assert dict(Graph(backend=backend).nx.degree(weight="size")) == {"A": 1, "B": 1}

    backend = pickle.loads(pickle.dumps(old))
    backend.add_edge(*reversed(nodes), {"weight": 9})
    assert _networkit_edge_views(backend, "A", "B") == [{**expected, "weight": 9}] * 10


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_returned_edge_metadata_stays_live():
    backend = NetworkitBackend()
    backend.add_edge("A", "B", {"weight": 3})
    metadata = backend.get_edge_by_id("B", "A")

    backend.add_edge("B", "A", {"weight": 7})
    assert metadata == {"weight": 7}
    metadata["weight"] = 9
    assert backend.get_edge_by_id("A", "B") == {"weight": 9}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_undirected_edges_do_not_share_the_callers_metadata():
    backend = NetworkitBackend()
    metadata = {"weight": 3}
    backend.add_edge("A", "B", metadata)
    backend.add_edge("A", "C", metadata)
    backend.add_edge("B", "A", {"weight": 7})

    assert backend.get_edge_by_id("A", "B") == {"weight": 7}
    assert backend.get_edge_by_id("A", "C") == {"weight": 3}
    assert metadata == {"weight": 3}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
def test_networkit_edge_metadata_does_not_compare_node_names():
    # Comparing pd.NA, even for equality, raises TypeError when used as a bool.
    backend = NetworkitBackend()
    backend.add_edge(pd.NA, "A", {"weight": 3})
    backend.add_edge("A", pd.NA, {"weight": 7})
    backend.add_edge(pd.NA, pd.NA, {"weight": 1})

    assert backend.get_edge_by_id(pd.NA, "A") == {"weight": 7}
    assert backend.get_edge_by_id("A", pd.NA) == {"weight": 7}
    assert backend.get_edge_by_id(pd.NA, pd.NA) == {"weight": 1}


@pytest.mark.skipif(not _CAN_IMPORT_NETWORKIT, reason="networkit is not installed")
@pytest.mark.parametrize("include_metadata", [False, True])
@pytest.mark.parametrize("directed", [False, True])
def test_networkit_predecessors_in_subprocess(directed, include_metadata):
    # A native crash would take down pytest, so run each case in its own process.
    script = f"""
from grand.backends import NetworkitBackend

backend = NetworkitBackend(directed={directed})
backend.add_edge("a", "b", {{"weight": 1}})
backend.add_edge("c", "a", {{"weight": 2}})
predecessors = backend.get_node_predecessors("a", include_metadata={include_metadata})
expected = {{"c": {{"weight": 2}}}}
if not {directed}:
    expected["b"] = {{"weight": 1}}
if {include_metadata}:
    assert predecessors == expected, predecessors
else:
    predecessors = list(predecessors)
    assert sorted(predecessors) == sorted(expected), predecessors
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[2],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, (result.returncode, result.stderr)


@pytest.mark.benchmark
def test_networkx_ingest_performance():
    backend = NetworkXBackend(directed=True)
    edgelist = pd.DataFrame(
        {
            "source": range(1000),
            "target": range(1, 1001),
            "weight": range(1000),
            "kind": ["edge"] * 1000,
        }
    )

    result = backend.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    assert result["node_count"] == 1001
    assert result["edge_count"] == 1000
    assert backend.get_node_count() == 1001
    assert backend.get_edge_count() == 1000


@pytest.mark.benchmark
def test_sql_ingest_performance():
    if not _CAN_IMPORT_SQL:
        pytest.skip("sqlalchemy is not installed.")

    backend = SQLBackend(directed=True, db_url="sqlite:///:memory:")
    edgelist = pd.DataFrame(
        {
            "source": range(1000),
            "target": range(1, 1001),
            "weight": range(1000),
            "kind": ["edge"] * 1000,
        }
    )

    result = backend.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    assert result["node_count"] == 1001
    assert result["edge_count"] == 1000
    assert backend.get_node_count() == 1001
    assert backend.get_edge_count() == 1000


class TestDataFrameBackend:
    @pytest.mark.parametrize("nodes_first", [False, True])
    def test_explicit_nodes_and_edge_endpoints(self, nodes_first):
        edges = pd.DataFrame({"Source": ["A", "B"], "Target": ["B", "C"]})
        backend = DataFrameBackend(
            directed=True, edge_df=None if nodes_first else edges
        )
        graph = Graph(backend=backend).nx

        if nodes_first:
            graph.add_node("D")
            assert list(graph) == ["D"]
            backend.ingest_from_edgelist_dataframe(edges, "Source", "Target")
        else:
            assert set(graph) == {"A", "B", "C"}
            assert "D" not in graph
            graph.add_node("D")

        assert set(graph) == {"A", "B", "C", "D"}
        assert len(graph) == 4
        assert set(graph.edges) == {("A", "B"), ("B", "C")}
        assert graph.nodes["D"] == {}
        assert graph.nodes["B"] == {}
        assert "missing" not in graph
        with pytest.raises(KeyError):
            graph.nodes["missing"]

        graph.add_node("D", kind="isolated")
        graph.add_node("B", kind="middle")
        graph.add_edge("C", "E")
        assert dict(backend.all_nodes_as_iterable(include_metadata=True)) == {
            "A": {},
            "B": {"kind": "middle"},
            "C": {},
            "D": {"kind": "isolated"},
            "E": {},
        }
        assert len(graph) == 5
        assert set(graph.edges) == {("A", "B"), ("B", "C"), ("C", "E")}

    def test_replace_edges_keeps_only_explicit_nodes_and_new_endpoints(self):
        backend = DataFrameBackend()
        graph = Graph(backend=backend).nx
        graph.add_edge("A", "B")
        graph.add_node("B", kind="retained")
        graph.add_node("C", kind="isolated")
        edges = pd.DataFrame({"u": ["D"], "v": ["E"]})
        backend.ingest_from_edgelist_dataframe(edges, "u", "v")

        assert "A" not in graph
        assert set(graph) == {"B", "C", "D", "E"}
        assert graph.nodes["B"] == {"kind": "retained"}
        assert graph.has_edge("D", "E")
        backend.ingest_from_edgelist_dataframe(edges.iloc[:0], "u", "v")
        assert set(graph) == {"B", "C"}
        assert len(graph) == 2
        assert "E" not in graph

    @pytest.mark.parametrize("indexed", [False, True])
    def test_partial_node_table(self, indexed):
        edges = pd.DataFrame({"Source": ["A"], "Target": ["B"]})
        nodes = pd.DataFrame({"key": ["B", "C"], "color": ["red", "blue"]})
        if indexed:
            nodes = nodes.set_index("key")
        backend = DataFrameBackend(
            edge_df=edges, node_df=nodes, node_df_id_column="key"
        )
        graph = Graph(backend=backend).nx

        assert len(graph) == 3
        assert dict(graph.nodes(data=True)) == {
            "A": {},
            "B": {"color": "red"},
            "C": {"color": "blue"},
        }
        assert 0 not in graph
        assert backend.has_node("A")
        assert backend.has_node("C")
        graph.add_node("B", color="green")
        assert graph.nodes["B"] == {"color": "green"}
        assert len(graph) == 3

    def test_duplicate_node_ids(self):
        with pytest.raises(ValueError, match="Node IDs must be unique"):
            DataFrameBackend(node_df=pd.DataFrame({"id": ["A", "A"]}))

    def test_id_metadata_does_not_override_an_existing_index(self):
        nodes = pd.DataFrame({"id": [10, 20]}, index=["A", "B"])
        backend = DataFrameBackend(node_df=nodes)
        assert backend.all_nodes_as_iterable(True) == [
            ("A", {"id": 10}),
            ("B", {"id": 20}),
        ]
        by_id = DataFrameBackend(node_df=nodes, node_df_id_column="id")
        assert by_id.all_nodes_as_iterable() == [10, 20]

    def test_node_index_tracks_backend_writes_only(self):
        edges = pd.DataFrame({"Source": ["A"], "Target": ["B"]})
        nodes = pd.DataFrame({"id": ["C"]})
        backend = DataFrameBackend(edge_df=edges, node_df=nodes)
        assert backend.get_node_count() == 3
        edges.loc[0, "Source"] = "other"
        nodes.loc[0, "id"] = "other"
        assert set(backend.all_nodes_as_iterable()) == {"A", "B", "C"}
        assert list(backend.all_edges_as_iterable()) == [("A", "B")]

        backend.ingest_from_edgelist_dataframe(edges, "Source", "Target")
        assert not backend.has_node("A")
        edges.loc[0, "Target"] = "changed"
        assert list(backend.all_edges_as_iterable()) == [("other", "B")]
        assert set(backend.all_nodes_as_iterable()) == {"other", "B", "C"}

    def test_integer_node_metadata_with_float_column(self):
        nodes = pd.DataFrame({"id": ["A"], "n": [2**60 + 1], "weight": [1.5]})
        backend = DataFrameBackend(node_df=nodes)
        assert isinstance(backend.get_node_by_id("A")["n"], Integral)
        assert backend.get_node_by_id("A") == {"n": 2**60 + 1, "weight": 1.5}

    def test_tuple_membership_checks_the_whole_id(self):
        edges = pd.DataFrame({"Source": [1, 2], "Target": [2, 3]})
        backend = DataFrameBackend(edge_df=edges)
        graph = Graph(backend=backend).nx
        assert (1, 2) not in graph
        pairs = pd.DataFrame({"u": [(1, 2)], "v": [(3, 4)]})
        backend.ingest_from_edgelist_dataframe(pairs, "u", "v")
        assert (1, 2) in graph
        assert graph.nodes[(3, 4)] == {}

    @pytest.mark.parametrize("directed", [True, False])
    @pytest.mark.parametrize(
        "dtype, start", [("int64", 2**54), ("uint64", 2**63 + 1)]
    )
    def test_large_node_ids_with_float_weights(self, directed, dtype, start):
        u, v, w = start, start + 1, start + 2
        edges = pd.DataFrame(
            {
                "to": pd.Series([v, w], dtype=dtype),
                "weight": [0.25, 0.5],
                "from": pd.Series([u, v], dtype=dtype),
            }
        )
        backend = DataFrameBackend(directed=directed)
        backend.ingest_from_edgelist_dataframe(edges, "from", "to")
        graph = Graph(backend=backend)

        # A rounded NumPy float can still compare equal to the original int.
        for include_metadata in (False, True):
            rows = list(backend.all_edges_as_iterable(include_metadata))
            assert all(isinstance(n, Integral) for row in rows for n in row[:2])
            assert [row[:2] for row in rows] == [(u, v), (v, w)]
            if include_metadata:
                assert [data["weight"] for _, _, data in rows] == [0.25, 0.5]

        assert backend.get_edge_by_id(u, v) == {"weight": 0.25}
        incoming = {u: {"weight": 0.25}}
        outgoing = {w: {"weight": 0.5}}
        if not directed:
            incoming = outgoing = {**incoming, **outgoing}

        assert set(backend.get_node_neighbors(v)) == set(outgoing)
        assert set(backend.get_node_predecessors(v)) == set(incoming)
        assert backend.get_node_neighbors(v, include_metadata=True) == outgoing
        assert backend.get_node_predecessors(v, include_metadata=True) == incoming
        assert graph.nx.has_edge(u, v)
        assert not graph.nx.has_edge(u, u)
        assert nx.shortest_path(graph.nx, u, w) == [u, v, w]

    def test_large_node_ids_with_mixed_integer_columns(self):
        u, v = 2**54, 2**54 + 1
        edges = pd.DataFrame(
            {
                "Source": pd.Series([u], dtype="int64"),
                "Target": pd.Series([v], dtype="uint64"),
            }
        )
        backend = DataFrameBackend(edge_df=edges)

        assert backend.get_node_count() == 2
        assert backend.all_nodes_as_iterable() == [u, v]

        w = 2**63 + 1
        backend.add_node(w, {})
        backend.add_node(u, {})
        nodes = backend.all_nodes_as_iterable()
        assert all(isinstance(n, Integral) for n in nodes)
        assert set(nodes) == {u, v, w}
        assert backend.get_node_count() == 3
        assert not backend.has_node(w + 1)

        backend.add_edge(w, -1, {})
        assert set(backend.all_edges_as_iterable()) == {(u, v), (w, -1)}
        assert set(backend.all_nodes_as_iterable()) == {u, v, w, -1}

    def test_can_create_empty(self):
        b = DataFrameBackend()
        assert b.get_edge_count() == 0
        assert b.get_node_count() == 0

        b.add_edge("A", "B", {})
        assert b.get_edge_count() == 1
        assert b.get_node_count() == 2

    def test_can_create_from_int_dataframes(self):
        # Create an edges DataFrame
        edges = pd.DataFrame(
            {
                "source": [0, 1, 2, 3, 4],
                "target": [1, 2, 3, 4, 0],
                "weight": [1, 2, 3, 4, 5],
            }
        )

        nodes = pd.DataFrame(
            {
                "name": [0, 1, 2, 3, 4],
                "value": [1, 2, 3, 4, 5],
            }
        )

        b = DataFrameBackend(
            edge_df=edges,
            node_df=nodes,
            edge_df_source_column="source",
            edge_df_target_column="target",
        )
        assert b.get_edge_count() == 5
        assert b.get_node_count() == 5

    def test_edge_only_nodes_are_unique_members_and_counted_from_union(self):
        edges = pd.DataFrame(
            {
                "source": ["A", "B", "A"],
                "target": ["B", "C", "B"],
            }
        )
        backend = DataFrameBackend(
            edge_df=edges,
            edge_df_source_column="source",
            edge_df_target_column="target",
        )

        assert backend.all_nodes_as_iterable() == ["A", "B", "C"]
        assert backend.all_nodes_as_iterable(include_metadata=True) == [
            ("A", {}),
            ("B", {}),
            ("C", {}),
        ]
        assert backend.has_node("A")
        assert backend.has_node("C")
        assert not backend.has_node("missing")
        assert backend.get_node_count() == 3

    def test_undirected_predecessors_return_opposite_endpoint_with_metadata(self):
        backend = DataFrameBackend(directed=False)
        backend.add_edge("A", "B", {"weight": 1})
        backend.add_edge("C", "A", {"weight": 2})

        assert set(backend.get_node_predecessors("A")) == {"B", "C"}
        assert backend.get_node_predecessors("A", include_metadata=True) == {
            "B": {"weight": 1},
            "C": {"weight": 2},
        }


def test_networkx_can_ingest_edgelist_dataframe():
    backend = NetworkXBackend(directed=True)
    edgelist = pd.DataFrame(
        {
            "source": ["A", "B"],
            "target": ["B", "C"],
            "weight": [1, 2],
        }
    )

    result = backend.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    assert result["node_count"] == 3
    assert result["edge_count"] == 2
    assert backend.get_node_count() == 3
    assert backend.get_edge_count() == 2
    assert backend.get_edge_by_id("A", "B")["weight"] == 1
    assert backend.get_edge_by_id("B", "C")["weight"] == 2


def test_sql_can_ingest_edgelist_dataframe():
    if not _CAN_IMPORT_SQL:
        pytest.skip("sqlalchemy is not installed.")

    backend = SQLBackend(directed=True, db_url="sqlite:///:memory:")
    edgelist = pd.DataFrame(
        {
            "source": ["A", "B"],
            "target": ["B", "C"],
            "weight": [1, 2],
        }
    )

    result = backend.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    assert result["node_count"] == 3
    assert result["edge_count"] == 2
    assert backend.get_node_count() == 3
    assert backend.get_edge_count() == 2
    assert backend.get_edge_by_id("A", "B")["weight"] == 1
    assert backend.get_edge_by_id("B", "C")["weight"] == 2


def test_networkx_ingest_accepts_empty_pandas_2_dataframe():
    b = NetworkXBackend(directed=True)
    edgelist = pd.DataFrame(columns=["source", "target"])

    result = b.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    assert result["node_count"] == 0
    assert result["edge_count"] == 0


def test_sql_ingest_accepts_empty_pandas_2_dataframe():
    if not _CAN_IMPORT_SQL:
        pytest.skip("sqlalchemy is not installed.")
    backend = SQLBackend(directed=True, db_url="sqlite:///:memory:")
    edgelist = pd.DataFrame(columns=["source", "target"])

    result = backend.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    assert result["node_count"] == 0
    assert result["edge_count"] == 0
