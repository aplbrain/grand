import networkx as nx
import pytest

from .. import Graph
from ..backends import InMemoryCachedBackend


@pytest.fixture(params=[False, True], ids=["sql", "cached"])
def graph(request):
    cls = pytest.importorskip("grand.backends._sqlbackend").SQLBackend
    with cls(db_url="sqlite:///:memory:") as sql:
        backend = InMemoryCachedBackend(sql) if request.param else sql
        yield sql, Graph(backend).nx


def test_sql_node_metadata_query_budget(graph):
    from sqlalchemy import event

    sql, G = graph
    G.add_nodes_from((str(n), {"w": n}) for n in range(501))
    queries = []

    @event.listens_for(sql._engine, "before_cursor_execute")
    def record(conn, cursor, statement, *args):
        queries.append(statement)

    for view in (
        G.nodes(data=True),
        G.nodes.data("w"),
        G.nodes.items(),
        G.nodes.values(),
    ):
        if hasattr(G.parent.backend, "clear_cache"):
            G.parent.backend.clear_cache()
        queries.clear()
        assert len(list(view)) == 501
        # A length hint, the ID order and one read of all the attributes.
        assert len(queries) <= 3
        if hasattr(G.parent.backend, "clear_cache"):
            queries.clear()
            assert len(list(view)) == 501
            assert not queries

    queries.clear()
    assert G.nodes["4"] == {"w": 4}
    assert len(queries) == 1
    assert "WHERE" in queries[0]


def test_node_views_keep_order_defaults_and_live_writes(graph, monkeypatch):
    sql, G = graph
    original = sql.all_nodes_as_iterable

    def reorder(include_metadata=False):
        rows = original(include_metadata)
        return list(reversed(rows)) if include_metadata else rows

    monkeypatch.setattr(sql, "all_nodes_as_iterable", reorder)
    view = G.nodes(data=True)
    colors = G.nodes.data("color", default="grey")
    assert list(view) == []
    G.add_node("z", color=None)
    G.add_node("a", color="red")
    G.add_edge("z", "b")
    expected = [(node, dict(G.nodes[node])) for node in G]
    assert list(view) == list(G.nodes.items()) == expected
    assert list(G.nodes.values()) == [d for _, d in expected]
    assert list(colors) == [(n, d.get("color", "grey")) for n, d in expected]
    assert ("b", {}) in view
    assert G.nodes["b"] == {}
    assert colors["b"] == "grey"
    attrs = dict(view)["z"]
    attrs["label"] = "hub"
    assert sql.get_node_by_id("z") == {"color": None, "label": "hub"}
    assert nx.get_node_attributes(G, "label") == {"z": "hub"}
    G.remove_node("z")
    assert "z" not in dict(view)
    with pytest.raises(RuntimeError):
        attrs["label"] = "gone"


def test_sql_node_subclass_keeps_point_lookup_behavior():
    cls = pytest.importorskip("grand.backends._sqlbackend").SQLBackend

    class CustomSQL(cls):
        def get_node_by_id(self, node):
            return {**super().get_node_by_id(node), "computed": True}

    with CustomSQL(db_url="sqlite:///:memory:") as sql:
        G = Graph(sql).nx
        G.add_node("a")
        assert list(G.nodes(data=True)) == [("a", {"computed": True})]
