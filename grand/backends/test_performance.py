from contextlib import nullcontext

import pandas as pd
import pytest

from grand import Graph

from ._dataframe import DataFrameBackend
from ._networkx import NetworkXBackend
from .backend import InMemoryCachedBackend

try:
    from ._sqlbackend import SQLBackend
except ImportError:
    SQLBackend = None


pytestmark = pytest.mark.benchmark


@pytest.mark.parametrize(
    "backend",
    [
        pytest.param(NetworkXBackend, id="networkx"),
        pytest.param(DataFrameBackend, id="dataframe"),
        pytest.param(
            SQLBackend,
            marks=pytest.mark.skipif(SQLBackend is None, reason="SQL unavailable"),
            id="sql",
        ),
    ],
)
def test_high_degree_neighbor_traversal(backend):
    kwargs = {"db_url": "sqlite:///:memory:"} if backend is SQLBackend else {}
    graph = backend(directed=True, **kwargs)
    transaction = getattr(graph, "transaction", None)
    with transaction() if transaction else nullcontext():
        for target in range(500):
            graph.add_edge("hub", target, {})

    assert len(list(graph.get_node_neighbors("hub"))) == 500
    if backend is SQLBackend:
        graph.close()


@pytest.mark.skipif(SQLBackend is None, reason="SQL unavailable")
def test_sql_grouped_transaction_node_insertion():
    backend = SQLBackend(db_url="sqlite:///:memory:")

    with backend.transaction():
        for node in range(500):
            backend.add_node(node, {})

    assert backend.get_node_count() == 500
    backend.close()


@pytest.mark.skipif(SQLBackend is None, reason="SQL unavailable")
def test_sql_bulk_edge_insertion():
    backend = SQLBackend(db_url="sqlite:///:memory:", directed=True)

    backend.add_edges_from((node, node + 1) for node in range(500))

    assert backend.get_node_count() == 501
    assert backend.get_edge_count() == 500
    backend.close()


@pytest.fixture
def sql_star():
    if SQLBackend is None:
        pytest.skip("SQL unavailable")
    with SQLBackend(db_url="sqlite:///:memory:") as backend:
        backend.add_edges_from(("hub", str(i), {"weight": 1}) for i in range(500))
        yield Graph(backend=backend).nx


def test_sql_networkx_edges_with_metadata(sql_star):
    edges = list(sql_star.edges(data=True))
    assert len(edges) == 500
    assert sum(data["weight"] for _, _, data in edges) == 500


@pytest.fixture
def warm_sql_edges(sql_star):
    cache = InMemoryCachedBackend(sql_star.parent.backend, cache_type="LRUCache")
    edges = Graph(cache).nx.edges(data=True)
    list(edges)
    return edges


def test_cached_sql_networkx_edges_with_metadata(warm_sql_edges):
    edges = list(warm_sql_edges)
    assert len(edges) == 500
    assert sum(data["weight"] for _, _, data in edges) == 500


def test_dataframe_incremental_edge_insertion():
    backend = DataFrameBackend(directed=True)

    for node in range(250):
        backend.add_edge(node, node + 1, {})

    assert backend.get_edge_count() == 250


def test_dataframe_nodes_with_partial_metadata():
    edges = pd.DataFrame({"Source": range(5000), "Target": range(1, 5001)})
    nodes = pd.DataFrame({"id": range(0, 5000, 10), "kind": "labeled"})
    backend = DataFrameBackend(edge_df=edges, node_df=nodes)
    backend.add_node(-1, {"kind": "isolated"})

    for i in range(500):
        assert backend.get_node_count() == 5002
        assert backend.has_node(i)
        assert not backend.has_node(5001 + i)
    records = dict(backend.all_nodes_as_iterable(include_metadata=True))
    assert records[-1] == {"kind": "isolated"}
    assert records[5000] == {}


@pytest.mark.parametrize(
    "backend",
    [
        pytest.param(NetworkXBackend, id="networkx"),
        pytest.param(DataFrameBackend, id="dataframe"),
        pytest.param(
            SQLBackend,
            marks=pytest.mark.skipif(SQLBackend is None, reason="SQL unavailable"),
            id="sql",
        ),
    ],
)
def test_dataframe_ingestion_with_metadata(backend):
    kwargs = {"db_url": "sqlite:///:memory:"} if backend is SQLBackend else {}
    graph = backend(directed=True, **kwargs)
    edgelist = pd.DataFrame(
        {
            "source": range(500),
            "target": range(1, 501),
            "weight": range(500),
            "kind": ["edge"] * 500,
        }
    )

    graph.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    assert graph.get_edge_count() == 500
    if backend is SQLBackend:
        graph.close()
