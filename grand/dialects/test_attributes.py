from copy import copy, deepcopy
import pickle

import networkx as nx
import pandas as pd
import pytest

from .. import Graph
from ..backends import Backend, DataFrameBackend, InMemoryCachedBackend, NetworkXBackend


def backend_for(kind, directed):
    if kind == "sql":
        cls = pytest.importorskip("grand.backends._sqlbackend").SQLBackend
        return cls(directed=directed, db_url="sqlite:///:memory:")
    if kind == "igraph":
        return pytest.importorskip("grand.backends._igraph").IGraphBackend(
            directed=directed
        )
    if kind == "networkit":
        return pytest.importorskip("grand.backends._networkit").NetworkitBackend(
            directed=directed
        )
    return (NetworkXBackend if kind == "networkx" else DataFrameBackend)(
        directed=directed
    )


@pytest.fixture(params=["networkx", "dataframe", "igraph", "sql", "networkit"])
def backend(request, directed):
    db = backend_for(request.param, directed)
    yield db
    if request.param == "sql":
        db.close()


@pytest.mark.parametrize("directed", [True, False])
@pytest.mark.parametrize("cached", [True, False])
def test_networkx_writes_reach_existing_records(backend, directed, cached):
    backend.add_node("A", {"keep": 1})
    backend.add_edge("A", "B", {"weight": 2, "keep": 3})
    if directed:
        backend.add_edge("B", "A", {"weight": 7, "keep": 8})
    store = InMemoryCachedBackend(backend) if cached else backend
    graph = Graph(store)
    G = graph.nx
    # Warm both point and adjacency caches and hold old snapshots.
    node, edge = G.nodes["A"], G["A"]["B"]
    assert store.get_edge_by_id("A", "B")["weight"] == 2

    nx.set_node_attributes(G, {"A": {"color": "red"}, "missing": {"x": 1}})
    nx.set_edge_attributes(G, {("A", "B"): 25, ("missing", "B"): 0}, "weight")
    assert G.degree("A", weight="weight") == (32 if directed else 25)
    node["size"] = 5
    edge.update({"kind": "tree"})
    nx.set_node_attributes(G, {"B": "blue"}, name="color")
    nx.set_edge_attributes(G, {("A", "B"): {"label": "ab"}, ("A", "missing"): {}})
    nx.set_node_attributes(G, 11, name="rank")
    nx.set_edge_attributes(G, 12, name="length")
    if directed:
        G.pred["B"]["A"]["weight"] = 26
        assert store.get_edge_by_id("B", "A")["weight"] == 7
    else:
        G.edges["B", "A"]["weight"] = 26

    assert not backend.has_node("missing")
    assert backend.get_edge_count() == (2 if directed else 1)
    for db in (backend, store):
        assert db.get_node_by_id("A") == {
            "keep": 1,
            "color": "red",
            "size": 5,
            "rank": 11,
        }
        assert db.get_node_by_id("B")["color"] == "blue"
        assert db.get_edge_by_id("A", "B") == {
            "weight": 26,
            "keep": 3,
            "kind": "tree",
            "label": "ab",
            "length": 12,
        }
    assert Graph(backend).nx["A"]["B"]["weight"] == 26
    assert dict(graph.igraph.vs)["A"]["color"] == "red"
    assert G.get_edge_data("A", "B")["kind"] == "tree"


@pytest.mark.parametrize("cached", [False, True])
def test_sql_reopen_transaction_and_stale_snapshots(tmp_path, cached):
    sql = pytest.importorskip("grand.backends._sqlbackend").SQLBackend
    url = f"sqlite:///{tmp_path / 'g.db'}"
    with sql(db_url=url) as backend:
        backend.add_nodes_from([("1", {"keep": 1}), ("2", {})])
        backend._connection.execute(
            backend._edge_table.insert(),
            {"ID": "__1__2", "Source": "1", "Target": "2", "_metadata": {"keep": 3}},
        )
        backend.commit()
        store = InMemoryCachedBackend(backend) if cached else backend
        G = Graph(store).nx
        with backend.transaction():
            with pytest.warns(UserWarning, match="integer|Integer"):
                G[2][1]["weight"] = 25
            G.nodes[1].update(size=2)
        assert store.get_edge_by_id("1", "2") == {"keep": 3, "weight": 25}

    with sql(db_url=url) as backend:
        store = InMemoryCachedBackend(backend) if cached else backend
        G = Graph(store).nx
        row = backend._connection.execute(backend._edge_table.select()).one()
        assert row.ID == "__1__2"
        edge, node = G["1"]["2"], G.nodes["1"]
        assert edge == {"keep": 3, "weight": 25}
        assert node == {"keep": 1, "size": 2}
        with pytest.raises(RuntimeError, match="abort"):
            with backend.transaction():
                edge.update(weight=0)
                assert G["1"]["2"]["weight"] == 0
                raise RuntimeError("abort")
        assert G["1"]["2"]["weight"] == 25
        assert backend.get_edge_by_id("1", "2")["weight"] == 25
        backend.remove_node("1")
        for data in (node, edge):
            with pytest.raises(RuntimeError, match="update attributes"):
                data["new"] = 1
            assert "new" not in data
        assert not backend.has_node("1")
        assert not backend.has_edge("1", "2")


def test_dataframe_updates_one_row_and_protects_endpoints():
    big = 2**60 + 17
    backend = DataFrameBackend(
        directed=True,
        edge_df=pd.DataFrame(
            {"s": ["A", "B"], "t": ["B", "A"], "w": [1, big]}, index=[0, 0]
        ),
        node_df=pd.DataFrame({"id": ["A"], "count": [big]}),
        edge_df_source_column="s",
        edge_df_target_column="t",
    )
    G = Graph(backend).nx
    G.nodes["B"]["tags"] = ["inferred"]
    G["A"]["B"]["w"] = 2.5
    assert backend.get_node_by_id("A")["count"] == big
    assert backend.get_node_by_id("B")["tags"] == ["inferred"]
    assert backend.get_edge_by_id("B", "A")["w"] == big
    with pytest.raises(ValueError, match="node ID"):
        G.nodes["A"]["id"] = "changed"
    with pytest.raises(ValueError, match="endpoint"):
        nx.set_edge_attributes(G, {("A", "B"): {"w": 9, "s": "changed"}})
    assert backend.get_edge_by_id("A", "B") == {"w": 2.5}
    assert not backend.has_node("changed")


def test_igraph_name_is_reserved():
    backend = backend_for("igraph", False)
    backend.add_node("A", {"color": "red"})
    with pytest.raises(ValueError, match="name"):
        nx.set_node_attributes(Graph(backend).nx, {"A": {"color": "blue", "name": "B"}})
    with pytest.raises(TypeError, match="strings"):
        Graph(backend).nx.nodes["A"].update({"color": "blue", 1: "invalid"})
    assert list(backend.all_nodes_as_iterable(True)) == [("A", {"color": "red"})]


def test_detached_copies_and_lazy_adjacency(monkeypatch):
    db = backend_for("sql", True)
    with db:
        db.add_edges_from(("hub", str(i), {"weight": i}) for i in range(100))
        G = Graph(db).nx
        neighbors = G["hub"]
        assert len(list(neighbors)) == 100
        from ._attributes import AttributeDict

        assert not any(isinstance(d, AttributeDict) for d in neighbors._atlas.values())

        def unexpected(*args, **kwargs):
            raise AssertionError("adjacency already includes edge attributes")

        monkeypatch.setattr(db, "get_edge_by_id", unexpected)
        data = neighbors["1"]
        assert data["weight"] == 1
        for clone in (
            copy,
            deepcopy,
            lambda x: x.copy(),
            lambda x: pickle.loads(pickle.dumps(x)),
        ):
            clone(data)["weight"] = 5
            clone(neighbors)["1"]["weight"] = 6
        assert G["hub"]["1"]["weight"] == 1
        with pytest.raises(NotImplementedError, match="deleting"):
            data.clear()


def test_unsupported_write_is_not_swallowed_or_retried_as_scalar():
    class ReadOnly(Backend):
        def get_node_by_id(self, u):
            return {}

        def get_node_neighbors(self, u, include_metadata=False):
            return {"B": {}}

    G = Graph(ReadOnly()).nx
    with pytest.raises(NotImplementedError, match="ReadOnly"):
        nx.set_node_attributes(G, {"A": 1}, "value")
    with pytest.raises(NotImplementedError, match="ReadOnly"):
        nx.set_edge_attributes(G, {("A", "B"): {"x": True}})


def test_graph_attributes_have_a_stable_owner():
    native = NetworkXBackend()
    for db in (native, InMemoryCachedBackend(native)):
        graph = Graph(db)
        graph.nx.graph["color"] = "red"
        assert graph.nx.graph is native._nx_graph.graph
        assert graph.nx.graph["color"] == "red"
    backend = DataFrameBackend()
    graph = Graph(backend)
    graph.nx.name = "one"
    assert graph.nx.name == "one"
    assert Graph(backend).nx.graph == {}


def test_sql_binary_neighbor_cannot_redirect_a_write_to_a_text_id():
    sql = pytest.importorskip("grand.backends._sqlbackend").SQLBackend
    from ..backends._edge_identity import edge_identity

    raw = (2).to_bytes(8, "little")
    with sql(db_url="sqlite:///:memory:", directed=True) as backend:
        backend.add_edge("A", str(raw), {"kind": "text"})
        backend._connection.exec_driver_sql(
            "INSERT INTO grand_Edges VALUES (?, ?, ?, ?)",
            (edge_identity("A", 2), '{"kind":"binary"}', "A", raw),
        )
        backend.commit()
        G = Graph(backend).nx
        assert G["A"][raw]["kind"] == "binary"
        with pytest.raises(ValueError, match="non-text"):
            G["A"][raw]["color"] = "red"
        assert G["A"][str(raw)] == {"kind": "text"}
        assert G["A"][raw] == {"kind": "binary"}


def test_existing_sql_records_with_null_metadata_are_writable():
    with backend_for("sql", True) as db:
        db.add_node("A", None)
        db.add_node("B", {})
        db._connection.execute(
            db._edge_table.insert(),
            {"ID": "__A__B", "Source": "A", "Target": "B", "_metadata": None},
        )
        db.commit()
        G = Graph(db).nx
        assert dict(G.nodes(data=True)) == {"A": {}, "B": {}}
        assert list(G.edges(data=True)) == [("A", "B", {})]
        nx.set_node_attributes(G, {"A": "blue"}, "color")
        nx.set_edge_attributes(G, {("A", "B"): {"weight": 5}})
        assert db.get_node_by_id("A") == {"color": "blue"}
        assert db.get_edge_by_id("A", "B") == {"weight": 5}
        db._connection.execute(
            db._edge_table.insert(),
            {"ID": "__B__A", "Source": "B", "Target": "A", "_metadata": None},
        )
        G.add_edge("B", "A", weight=6)
        assert db.get_edge_by_id("B", "A") == {"weight": 6}


def test_networkit_does_not_store_another_backends_write_hooks():
    target = backend_for("networkit", True)
    with backend_for("sql", True) as source:
        source.add_node("A", {"x": 1})
        source.add_edge("A", "B", {"weight": 2})
        G = Graph(source).nx
        target.add_node("A", G.nodes["A"])
        target.add_edge("A", "B", G["A"]["B"])
        target.add_node("A", {"x": 3})
        target.add_edge("A", "B", {"weight": 4})
        assert target.get_node_by_id("A") == {"x": 3}
        assert target.get_edge_by_id("A", "B") == {"weight": 4}
        assert source.get_node_by_id("A") == {"x": 1}
        assert source.get_edge_by_id("A", "B") == {"weight": 2}

    # These edits must still work when the source connection is closed.
    destination = Graph(target).nx
    destination.nodes["A"]["x"] = 5
    destination["A"]["B"]["weight"] = 6
    assert target.get_node_by_id("A") == {"x": 5}
    assert target.get_edge_by_id("A", "B") == {"weight": 6}


def test_attribute_dict_used_as_a_value_is_detached():
    G = Graph(DataFrameBackend()).nx
    G.add_edge("A", "B")
    G.nodes["B"]["x"] = 1
    G.nodes["A"]["other"] = G.nodes["B"]
    G.nodes["A"]["other"]["x"] = 2
    assert G.nodes["B"]["x"] == 1


def test_networkit_preserves_live_stores_and_rejects_copied_records():
    networkit = pytest.importorskip("grand.backends._networkit").NetworkitBackend
    from ..backends.metadatastore import DictMetadataStore

    class LiveStore(DictMetadataStore):
        def add_edge(self, u, v, metadata):
            super().add_edge(u, v, dict(metadata))

    class CopyStore(LiveStore):
        def get_edge(self, u, v):
            return super().get_edge(u, v).copy()

    live = Graph(networkit(metadata_store=LiveStore())).nx
    live.add_edge("A", "B", weight=2)
    nx.set_edge_attributes(live, {("A", "B"): 4}, "weight")
    assert live["A"]["B"]["weight"] == 4
    del live["A"]["B"]["weight"]
    assert live["A"]["B"] == {}

    copied = Graph(networkit(metadata_store=CopyStore())).nx
    copied.add_edge("A", "B", weight=2)
    with pytest.raises(NotImplementedError, match="NetworkitBackend"):
        nx.set_edge_attributes(copied, {("A", "B"): 4}, "weight")
    assert copied["A"]["B"]["weight"] == 2
