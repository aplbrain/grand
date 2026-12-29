from copy import copy
from pickle import dumps, loads

import pandas as pd
import pytest
from networkx.classes import reportviews

from .. import Graph
from . import DataFrameBackend, InMemoryCachedBackend
from ._dataframe import _EndpointIndex


@pytest.mark.parametrize("directed", [False, True])
def test_indexed_neighbors_match_masks_and_reuse_positions(monkeypatch, directed):
    edges = pd.DataFrame(
        {"s": ["a", "x", "b", "a", "a"], "t": ["b", "a", "a", "b", "a"], "w": range(5)},
        index=[7, 7, 1, 2, 3],
    )
    db = DataFrameBackend(
        directed, edges, edge_df_source_column="s", edge_df_target_column="t"
    )
    builds = []
    original = _EndpointIndex.__init__

    def build(self, column):
        builds.append(column.name)
        original(self, column)

    monkeypatch.setattr(_EndpointIndex, "__init__", build)
    assert list(db.get_node_neighbors("a")) == (
        ["b", "b", "a"] if directed else ["b", "x", "b", "b", "a"]
    )
    assert builds == []
    for incoming in [False, True]:
        lookup = db.get_node_predecessors if incoming else db.get_node_neighbors
        for node in ("a", "x", "b", "missing"):
            expected = db._adjacent_nodes(node, False, incoming=incoming)
            assert list(lookup(node)) == list(expected)
            assert lookup(node, True) == db._adjacent_nodes(
                node, True, incoming=incoming
            )
    assert builds == ["s", "t"]

    def no_scan(*args, **kwargs):
        pytest.fail("Repeated adjacency lookups scanned the whole edge table")

    monkeypatch.setattr(db, "_adjacent_nodes", no_scan)
    for _ in range(3):
        for node in db.all_nodes_as_iterable():
            list(db.get_node_neighbors(node))
            db.get_node_predecessors(node, True)
    assert builds == ["s", "t"]


@pytest.mark.parametrize("directed", [True, False])
@pytest.mark.parametrize("cached", [True, False])
def test_bulk_edges_match_native_views_without_adjacency_reads(
    monkeypatch, directed, cached
):
    edges = pd.DataFrame(
        {
            "from": ["b", "a", "a", "b", "b", "c"],
            "to": ["a", "b", "a", "a", "d", "b"],
            "weight": [1, 2, 3, 4, 5, 6],
        }
    )
    db = DataFrameBackend(
        directed, edges, edge_df_source_column="from", edge_df_target_column="to"
    )
    db.add_node("isolated", {})
    db.add_edge("d", "e", {"kind": None})
    G = Graph(InMemoryCachedBackend(db) if cached else db).nx
    pairs = [(G.edges, reportviews.EdgeView(G))]
    if directed:
        pairs = [
            (G.out_edges, reportviews.OutEdgeView(G)),
            (G.in_edges, reportviews.InEdgeView(G)),
        ]
    views = []
    for view, native in pairs:
        for options in (
            {},
            {"data": True},
            {"data": "weight", "default": -1},
            {"data": "from", "default": 9},
        ):
            views.append((view(**options), list(native(**options))))
    if cached:
        G.parent.backend.clear_cache()

    def no_adjacency(*args, **kwargs):
        pytest.fail("Whole graph edge views should not look up individual nodes")

    monkeypatch.setattr(db, "_neighbors", no_adjacency)
    for view, expected in views:
        assert len(view) == len(expected)
        assert list(view) == expected
    assert db.get_edge_count() == 7
    assert len(G.edges) == (6 if directed else 5)


@pytest.mark.parametrize("directed", [True, False])
def test_index_survives_metadata_edits_and_rebuilds_on_topology_changes(directed):
    db = DataFrameBackend(directed)
    G = Graph(db).nx
    G.add_edge("a", "b", w=2)
    view = G.edges(data=True)
    for _ in range(2):
        assert list(G.neighbors("a")) == ["b"]
        assert list(G.predecessors("b")) == ["a"]
    assert len(view) == 1
    [(u, v, attrs)] = list(view)
    attrs["w"] = 7
    assert db.get_node_neighbors("a", True) == {"b": {"w": 7}}
    assert db.get_node_predecessors("b", True) == {"a": {"w": 7}}
    for other in (copy(db), loads(dumps(db))):
        other.add_edge("a", "x", {})
        assert list(other.get_node_neighbors("a")) == ["b", "x"]
        assert list(G.neighbors("a")) == ["b"]
    G.add_edge("a", "c")
    assert len(view) == 2
    assert list(G.neighbors("a")) == ["b", "c"]
    assert list(G.neighbors("a")) == ["b", "c"]
    db.ingest_from_edgelist_dataframe(pd.DataFrame({"u": ["z"], "v": ["y"]}), "u", "v")
    assert len(view) == 1
    assert list(view) == [("z", "y", {})]
    assert list(G.neighbors("a")) == []
    assert list(G.neighbors("z")) == ["y"]


def test_index_preserves_mixed_ids_and_order():
    ids = [(1, 2), 2**63 + 1, "1", 2**63 + 2]
    db = DataFrameBackend(True, pd.DataFrame({"Source": ids, "Target": ids[::-1]}))
    for _ in range(2):
        for u, v in zip(ids, ids[::-1]):
            assert list(db.get_node_neighbors(u)) == [v]
            assert list(db.get_node_predecessors(u)) == [v]
    assert len(Graph(db).nx.edges) == 4
