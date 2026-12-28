import networkx as nx
import numpy as np
import pandas as pd
import pytest

pytest.importorskip("sqlalchemy")

from .. import Graph  # noqa: E402
from ._edge_identity import edge_identity  # noqa: E402
from ._node_id import TextKeyDict  # noqa: E402
from ._sqlbackend import SQLBackend  # noqa: E402
from .backend import InMemoryCachedBackend  # noqa: E402


@pytest.fixture(params=[True, False], ids=["directed", "undirected"])
def backend(request):
    with SQLBackend(directed=request.param, db_url="sqlite:///:memory:") as backend:
        yield backend


@pytest.fixture(params=[False, True], ids=["plain", "cached"])
def graph(request, backend):
    return Graph(backend=InMemoryCachedBackend(backend) if request.param else backend)


def assert_edges_resolve(backend):
    nodes = set(backend.all_nodes_as_iterable())
    for edge in backend.all_edges_as_iterable():
        assert set(edge) <= nodes
        assert backend.has_edge(*edge)


@pytest.mark.parametrize("u", [12, np.int64(12), "12"])
@pytest.mark.parametrize("v", [13, np.int64(13), "13"])
def test_edge_lookups_accept_integers_and_text(graph, u, v):
    graph.nx.add_edge(12, 13, weight=2)

    assert graph.nx.has_edge(u, v)
    assert not graph.nx.has_edge(u, 14)
    assert graph.nx.get_edge_data(u, v) == {"weight": 2}
    assert graph.nx.get_edge_data(u, 14) is None
    assert graph.nx[u][v] == graph.nx.edges[u, v] == {"weight": 2}
    assert graph.nx[u].copy()[v] == {"weight": 2}
    assert graph.nx.pred[v][u] == {"weight": 2}


def test_listings_and_neighbors_are_text(graph):
    graph.nx.add_edge(12, 13)

    assert set(graph.nx.nodes()) == {"12", "13"}
    assert {frozenset(edge) for edge in graph.nx.edges()} == {frozenset({"12", "13"})}
    for node in (12, "12"):
        assert list(graph.nx.neighbors(node)) == ["13"]
        assert list(graph.nx[node]) == ["13"]
        assert list(graph.backend.get_node_neighbors(node, True)) == ["13"]
    for node in (13, "13"):
        assert list(graph.nx.predecessors(node)) == ["12"]


def test_paths_through_mixed_names(graph):
    graph.nx.add_edge(12, "bridge")
    graph.nx.add_edge("bridge", 13)
    assert nx.has_path(graph.nx, 12, "13")
    assert nx.has_path(graph.nx, "12", "13")
    assert nx.shortest_path(graph.nx, "12", "13") == ["12", "bridge", "13"]

    # Branching at the source lets bidirectional search meet at "bridge".
    graph.nx.add_edge(12, 14)
    assert nx.has_path(graph.nx, 12, 13)
    assert nx.has_path(graph.nx, 12, "14")


def test_equal_floats_and_integers_stay_separate(graph):
    graph.nx.add_edges_from([(1, 2), (3, 2.0)])

    assert set(graph.nx.nodes()) == {"1", "2", "3", "2.0"}
    assert graph.nx.has_edge(1, 2)
    assert not graph.nx.has_edge(1, 2.0)
    assert graph.nx.has_edge(3, 2.0)


@pytest.mark.parametrize("node", [np.int64(42), np.float64(1.5), True, 1e16, 2**70])
def test_nodes_and_edges_are_stored_as_text(backend, node):
    backend.add_node(node, {"a": 1})
    backend.add_edge(node, "x", {})
    with backend.transaction():
        backend.add_edge("y", node, {})
    backend.add_edges_from([(node, "z")])

    assert backend.has_node(node)
    assert backend.get_node_by_id(node) == {"a": 1}
    assert set(backend.all_nodes_as_iterable()) == {str(node), "x", "y", "z"}
    assert_edges_resolve(backend)


def test_bulk_nodes_are_stored_as_text(backend):
    backend.add_nodes_from([(np.int64(42), {}), (7, {})])

    assert backend.has_node(42) and backend.has_node(np.int64(7))
    assert set(backend.all_nodes_as_iterable()) == {"42", "7"}


def test_degree_requests_accept_integers(backend):
    backend.add_edge(0, 1, {})
    backend.add_edge(2, 1, {})

    assert backend.in_degrees(1) == backend.in_degrees("1") == 2
    assert backend.out_degrees(0) == backend.out_degrees("0") == 1
    assert backend.in_degrees([1])[1] == 2
    assert backend.out_degrees([0, 2])[0] == 1


@pytest.mark.parametrize("first", [12, np.int64(12), "12"])
def test_repeated_numeric_edges_update_the_stored_edge(backend, first):
    backend.add_edge(first, 13, {"a": 1})
    backend.add_edge("12", np.int64(13), {"b": 2})
    backend.add_edges_from([(12, "13", {"c": 3}), (np.int64(12), 13, {"d": 4})])
    expected = {"a": 1, "b": 2, "c": 3, "d": 4}
    if not backend.is_directed():
        backend.add_edge(13, 12, {"e": 5})
        backend.add_edges_from([(np.int64(13), "12", {"f": 6})])
        expected.update(e=5, f=6)

    assert backend.all_edges_as_iterable() == [("12", "13")]
    assert backend.get_edge_by_id(12, 13) == expected
    assert set(backend.all_nodes_as_iterable()) == {"12", "13"}


@pytest.mark.parametrize("stored", [13, np.int64(13).tobytes()], ids=["int", "bytes"])
def test_older_non_text_ids_can_still_be_looked_up(stored):
    # An older table can have integer columns or np.int64 IDs stored as bytes.
    with SQLBackend(directed=True, db_url="sqlite:///:memory:") as backend:
        connection = backend._connection
        connection.exec_driver_sql("DROP TABLE grand_Edges")
        connection.exec_driver_sql(
            "CREATE TABLE grand_Edges "
            "(ID VARCHAR PRIMARY KEY, _metadata JSON, Source BLOB, Target BLOB)"
        )
        connection.exec_driver_sql(
            "INSERT INTO grand_Edges VALUES (?, ?, ?, ?)",
            (edge_identity(12, 13), '{"weight": 2}', "12", stored),
        )
        graph = Graph(backend=backend)

        assert list(graph.nx[12]) == [stored]
        assert stored in graph.nx[12]
        assert graph.nx[12][stored] == graph.nx[12].get(stored) == {"weight": 2}


def test_directed_degree_lists_are_keyed_by_text():
    with SQLBackend(directed=True, db_url="sqlite:///:memory:") as backend:
        backend.add_edges_from([(1, 2), (1.0, 3), (1.0, 4)])

        degrees = backend.out_degrees([1, 1.0])

        assert degrees == {"1": 1, "1.0": 2}
        assert degrees[1] == 1
        assert degrees[1.0] == 2


@pytest.mark.parametrize(
    "source, target",
    [
        (pd.Series([1, 3]), pd.Series([2.0, 4.5])),
        (pd.Series([2**53 + 1, 1]), pd.Series([0.5, 1.5])),
        (pd.Series([2**64 - 1], dtype="uint64"), pd.Series([-1])),
        (pd.Series([1.2], dtype="float32"), pd.Series([7])),
        (pd.Series([None, 1.2], dtype="Float32"), pd.Series([2, 3])),
    ],
    ids=["float", "large", "unsigned", "float32", "missing"],
)
def test_import_creates_the_endpoints_of_every_edge(backend, source, target):
    edges = pd.DataFrame({"source": source, "target": target})

    result = backend.ingest_from_edgelist_dataframe(edges, "source", "target")

    expected = {str(x) for x in [*source.tolist(), *target.tolist()]}
    assert set(backend.all_nodes_as_iterable()) == expected
    assert result["node_count"] == len(expected)
    assert_edges_resolve(backend)


@pytest.mark.parametrize("directed", [True, False])
def test_reimporting_old_float32_edges_updates_them(tmp_path, directed):
    kwargs = {"directed": directed, "db_url": f"sqlite:///{tmp_path / 'graph.db'}"}
    source, target = "1.2000000476837158", "2.200000047683716"
    # Earlier versions stored nodes as "1.2" but widened the edge endpoints.
    with SQLBackend(**kwargs) as backend:
        backend._connection.execute(
            backend._node_table.insert(),
            [{"ID": "1.2", "_metadata": {"kept": 1}}, {"ID": "2.2", "_metadata": {}}],
        )
        backend._connection.execute(
            backend._edge_table.insert(),
            {
                "ID": edge_identity(source, target),
                "Source": source,
                "Target": target,
                "_metadata": {"old": 1},
            },
        )
        backend.commit()
    edges = pd.DataFrame(
        {
            "source": pd.Series([1.2], dtype="float32"),
            "target": pd.Series([2.2], dtype="float32"),
            "weight": [3],
        }
    )

    for _ in range(2):
        with SQLBackend(**kwargs) as backend:
            backend.ingest_from_edgelist_dataframe(edges, "source", "target")

    with SQLBackend(**kwargs) as backend:
        assert backend.get_edge_count() == 1
        assert backend.get_edge_by_id(source, target) == {"old": 1, "weight": 3}
        assert set(backend.all_nodes_as_iterable()) == {"1.2", "2.2", source, target}
        assert backend.get_node_by_id("1.2") == {"kept": 1}
        assert_edges_resolve(backend)


def test_text_key_dict_prefers_the_exact_key():
    degrees = TextKeyDict({"1": 1, 1: 2, "2": 3})

    assert degrees[1] == degrees.get(1) == 2
    assert degrees["1"] == 1
    assert degrees[2] == degrees.copy()[2] == 3
    assert 3 not in degrees and degrees.get(3, 0) == 0
    with pytest.raises(KeyError):
        degrees[3]
