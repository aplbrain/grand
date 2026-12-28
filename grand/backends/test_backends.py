from contextlib import nullcontext
from numbers import Integral
from pathlib import Path
import subprocess
import sys

import pytest
import os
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


def xfail_backend(backend, backend_type, reason):
    if backend is backend_type:
        pytest.xfail(reason)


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

    def test_missing_edge_raises(self, backend):
        backend, kwargs = backend
        xfail_backend(backend, DataFrameBackend, "APL #76: missing edges do not raise")
        if _CAN_IMPORT_NETWORKIT:
            xfail_backend(
                backend,
                NetworkitBackend,
                "Networkit has_edge raises when endpoints are missing",
            )
        b = backend(**kwargs)

        assert not b.has_edge("missing", "edge")
        with pytest.raises((KeyError, IndexError)):
            b.get_edge_by_id("missing", "edge")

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
        xfail_backend(
            backend,
            NetworkXBackend,
            "NetworkX undirected predecessor support is not implemented",
        )
        b = backend(directed=False, **kwargs)
        b.add_edge("A", "B", {"weight": 1})

        assert set(b.get_node_predecessors("A")) == {"B"}
        assert set(b.get_node_predecessors("B")) == {"A"}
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
