from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import Mock

import pandas as pd
import pytest

from grand import Graph
from grand.backends import DataFrameBackend, InMemoryCachedBackend, NetworkXBackend


@pytest.mark.parametrize("backend", ["networkx", "dataframe", "igraph", "networkit"])
def test_anonymous_nodes_skip_existing_ids_across_dialects(backend):
    if backend == "igraph":
        store = pytest.importorskip("grand.backends._igraph").IGraphBackend()
    elif backend == "networkit":
        store = pytest.importorskip("grand.backends._networkit").NetworkitBackend()
    else:
        store = NetworkXBackend() if backend == "networkx" else DataFrameBackend()
    graph = Graph(store)
    store.add_node(1, {"keep": "original"})

    assert graph.networkit.addNode() == 0
    store.add_node(3, {"keep": "also"})
    assert graph.igraph.add_vertices(2) is None
    assert graph.networkit.addNodes(2) == 6
    assert graph.networkit.addNode() == 7
    assert set(graph.networkit.nodes()) == set(range(8))
    assert store.get_node_by_id(1)["keep"] == "original"
    assert store.get_node_by_id(3)["keep"] == "also"


def test_igraph_first_and_deletion_gap():
    graph = Graph()
    graph.nx.add_node(1, keep=True)
    assert graph.igraph.add_vertices(1) is None
    assert set(graph.nx) == {0, 1}
    graph.nx.remove_node(0)
    assert graph.networkit.addNodes(2) == 3
    assert graph.nx.nodes[1] == {"keep": True}
    assert graph.networkit.addNodes(0) is None
    assert graph.igraph.add_vertices(0) is None
    assert set(graph.nx) == {1, 2, 3}
    graph.nx.clear()
    assert graph.networkit.addNode() == 0


@pytest.mark.filterwarnings("error::FutureWarning")
def test_dataframe_reserves_endpoints_and_preserves_existing_integers(monkeypatch):
    store = DataFrameBackend(
        node_df=pd.DataFrame(
            {
                "id": [2**64 - 1],
                "keep": [2**53 + 1],
                "nullable": pd.array([2**53 + 1], dtype="Int64"),
                "value": [1.25],
            }
        ),
        edge_df=pd.DataFrame({"Source": [0], "Target": [2]}),
    )
    build_index = Mock(wraps=store._build_node_index)
    monkeypatch.setattr(store, "_build_node_index", build_index)
    graph = Graph(store)

    assert graph.networkit.addNodes(100) == 101
    build_index.assert_called_once()
    assert set(graph.networkit.nodes()) == {*range(102), 2**64 - 1}
    data = store.get_node_by_id(2**64 - 1)
    assert int(data["keep"]) == int(data["nullable"]) == 2**53 + 1
    assert data["value"] == 1.25


def test_dataframe_boolean_index_does_not_gain_duplicate_ids():
    graph = Graph(DataFrameBackend, node_df=pd.DataFrame({"id": [False, True]}))
    assert graph.networkit.addNode() == 2
    assert set(graph.networkit.nodes()) == {False, True, 2}


def test_dense_ids_need_no_count_or_enumeration(monkeypatch):
    store = NetworkXBackend()
    store.add_nodes_from((i, {}) for i in range(10000))
    monkeypatch.setattr(store, "get_node_count", Mock(side_effect=AssertionError))
    monkeypatch.setattr(store, "all_nodes_as_iterable", Mock(side_effect=AssertionError))
    has_node = Mock(wraps=store.has_node)
    monkeypatch.setattr(store, "has_node", has_node)
    graph = Graph(store)
    assert graph.networkit.addNode() == 10000
    assert has_node.call_count < 32
    assert graph.networkit.addNodes(10) == 10010


def test_permanent_collisions_stop(monkeypatch):
    store = NetworkXBackend()
    monkeypatch.setattr(store, "has_node", Mock(return_value=True))
    with pytest.raises(RuntimeError, match="free node ID"):
        Graph(store).networkit.addNode()
    assert store.has_node.call_count <= 64


@pytest.mark.parametrize("dirty", [False, True])
def test_cached_allocation_bypasses_stale_reads_and_repeated_calls(dirty):
    store = NetworkXBackend()
    cached = InMemoryCachedBackend(
        store,
        dirty_cache_on_write=dirty,
        uncacheable_methods=["add_edge"],
        write_methods=["add_edge"],
    )
    graph = Graph(cached)
    assert not cached.has_node(0)
    assert cached.get_node_count() == 0
    store.add_node(0, {"keep": True})
    assert graph.networkit.addNode() == 1
    assert graph.networkit.addNode() == 2
    assert cached.get_node_count() == (3 if dirty else 0)
    assert store.get_node_by_id(0) == {"keep": True}


def test_partial_failure_invalidates_cached_reads(monkeypatch):
    store = NetworkXBackend()
    graph = Graph(InMemoryCachedBackend(store))
    assert graph.networkit.nodes() == []
    insert = store.add_node

    def fail_second(node, metadata):
        if node == 1:
            raise RuntimeError("write failed")
        return insert(node, metadata)

    monkeypatch.setattr(store, "add_node", fail_second)
    with pytest.raises(RuntimeError, match="write failed"):
        graph.igraph.add_vertices(2)
    assert graph.networkit.nodes() == [0]


def test_sql_competing_writers_and_text_aliases(tmp_path, monkeypatch):
    sql = pytest.importorskip("grand.backends._sqlbackend")
    url = f"sqlite:///{tmp_path / 'graph.db'}"
    barrier = Barrier(2, timeout=5)

    def allocate(store):
        insert = store._try_create_node

        def race(node):
            if node == 0:
                barrier.wait()
            return insert(node)

        monkeypatch.setattr(store, "_try_create_node", race)
        return Graph(store).networkit.addNode()

    with sql.SQLBackend(db_url=url) as a, sql.SQLBackend(db_url=url) as b:
        a.add_node("1", {"keep": "original"})
        with ThreadPoolExecutor(2) as pool:
            assert set(pool.map(allocate, [a, b])) == {0, 2}
        assert a.get_node_by_id(1) == {"keep": "original"}
        assert set(a.all_nodes_as_iterable()) == {"0", "1", "2"}


def test_sql_rollback_preserves_existing_nodes():
    sql = pytest.importorskip("grand.backends._sqlbackend")
    with sql.SQLBackend(primary_key="key") as store:
        store.add_node("0", {"keep": True})
        with pytest.raises(RuntimeError, match="rollback"):
            with store.transaction():
                Graph(store).igraph.add_vertices(2)
                assert store.get_node_count() == 3
                raise RuntimeError("rollback")
        assert list(store.all_nodes_as_iterable()) == ["0"]
        assert store.get_node_by_id(0) == {"keep": True}
        assert Graph(store).networkit.addNode() == 1


def test_sql_failed_bulk_insert_rolls_back_rows_and_numbering():
    sql = pytest.importorskip("grand.backends._sqlbackend")
    with sql.SQLBackend() as store:
        store._connection.exec_driver_sql(
            "CREATE TRIGGER reject_second BEFORE INSERT ON grand_Nodes "
            "WHEN NEW.ID = '1' BEGIN SELECT RAISE(ABORT, 'refused'); END"
        )
        graph = Graph(store)
        with pytest.raises(sql.sqlalchemy.exc.IntegrityError, match="refused"):
            graph.networkit.addNodes(3)
        assert graph.networkit.nodes() == []
        assert graph.networkit.addNode() == 0


def test_sql_legacy_replace_policy_cannot_overwrite_an_existing_node():
    sql = pytest.importorskip("grand.backends._sqlbackend")
    with sql.SQLBackend() as store:
        store._connection.exec_driver_sql("DROP TABLE grand_Nodes")
        store._connection.exec_driver_sql(
            "CREATE TABLE grand_Nodes "
            "(ID VARCHAR PRIMARY KEY ON CONFLICT REPLACE, _metadata JSON)"
        )
        store.add_node("0", {"keep": True})
        assert Graph(store).networkit.addNode() == 1
        assert store.get_node_by_id(0) == {"keep": True}
