import copy
import pickle

import networkx as nx
import numpy as np
import pandas as pd
import pytest

from .. import Graph
from . import DataFrameBackend, InMemoryCachedBackend

NAN = float("nan")


def igraph_backend(directed):
    return pytest.importorskip("grand.backends._igraph").IGraphBackend(directed)


def dataframe_backend(directed):
    return DataFrameBackend(directed=directed)


@pytest.fixture(params=[dataframe_backend, igraph_backend], ids=["dataframe", "igraph"])
def make_backend(request):
    return request.param


@pytest.fixture(params=[False, True], ids=["undirected", "directed"])
def directed(request):
    return request.param


@pytest.fixture(params=[False, True], ids=["plain", "cached"])
def graphs(request, make_backend, directed):
    backend = make_backend(directed)
    if request.param:
        backend = InMemoryCachedBackend(backend)
    return Graph(backend=backend).nx, nx.DiGraph() if directed else nx.Graph()


def described(data):
    # NaN is not equal to itself, nulls differ, and 1 == True. A float column can
    # return an equal float for an integer.
    def describe(value):
        if isinstance(value, bool) or (pd.api.types.is_scalar(value) and pd.isna(value)):
            return type(value), repr(value)
        return value

    return {key: describe(value) for key, value in data.items()}


def assert_same_edges(G, native):
    backend = G.parent.backend
    for u in native:
        adjacent = {v: described(data) for v, data in native.adj[u].items()}
        assert {v: described(data) for v, data in G.adj[u].items()} == adjacent
        neighbors = backend.get_node_neighbors(u, include_metadata=True)
        assert {v: described(data) for v, data in neighbors.items()} == adjacent
        before = native.pred[u] if native.is_directed() else native.adj[u]
        predecessors = backend.get_node_predecessors(u, include_metadata=True)
        assert {v: described(data) for v, data in predecessors.items()} == {
            v: described(data) for v, data in before.items()
        }
    for u, v, data in native.edges(data=True):
        assert described(G.edges[u, v]) == described(data)
        assert described(backend.get_edge_by_id(u, v)) == described(data)
    rows = list(backend.all_edges_as_iterable(include_metadata=True))
    assert len(rows) == native.number_of_edges()
    for u, v, data in rows:
        data = {k: x for k, x in data.items() if k not in ("Source", "Target")}
        assert described(data) == described(native.edges[u, v])


@pytest.mark.parametrize("weighted_first", [True, False])
def test_absent_weights_use_the_networkx_default(graphs, weighted_first):
    edges = [("A", "B", {"weight": 3}), ("A", "C", {})]
    for u, v, data in edges if weighted_first else reversed(edges):
        for G in graphs:
            G.add_edge(u, v, **data)

    G, native = graphs
    assert_same_edges(G, native)
    assert dict(G.degree(weight="weight")) == {"A": 4, "B": 3, "C": 1}
    assert G.degree("A", weight="weight") == 4
    for name in ("in_degree", "out_degree") if native.is_directed() else ():
        assert dict(getattr(G, name)(weight="weight")) == dict(
            getattr(native, name)(weight="weight")
        )
    assert nx.dijkstra_path_length(G, "A", "C") == 1
    assert nx.dijkstra_path_length(G, "A", "B") == 3


VALUES = [None, NAN, pd.NA, pd.NaT, 0, 0.5, False, "", [], [1, 2], {"a": None}, 2**70]


@pytest.mark.parametrize("neighbor", [3, 0.5, "text", None, NAN], ids=repr)
@pytest.mark.parametrize("update", [False, True], ids=["insert", "update"])
def test_supplied_values_are_kept_beside_absent_ones(
    make_backend, directed, neighbor, update
):
    for value in VALUES:
        G = Graph(backend=make_backend(directed)).nx
        native = nx.DiGraph() if directed else nx.Graph()
        for graph in (G, native):
            graph.add_edge("A", "B", weight=neighbor)
            if update:
                graph.add_edge("A", "C")
            graph.add_edge("A", "C", weight=value)
            graph.add_edge("A", "D")
            graph.add_edge("D", "E", kind=value)
        assert_same_edges(G, native)


def test_updates_change_only_the_supplied_keys(graphs):
    big = 2**60 + 1
    writes = [
        ("A", "B", {"weight": big, "color": "red"}),
        ("A", "C", {"kind": 1}),
        ("B", "A", {"kind": None}),
        ("C", "A", {"weight": 2}),
        ("A", "C", {}),
        ("A", "B", {"color": None}),
        ("A", "C", {"weight": NAN}),
        ("A", "B", {"weight": 0.5}),
        ("A", "B", {"color": "blue"}),
        ("C", "C", {"weight": big}),
        ("A", "C", {"weight": None}),
    ]
    G, native = graphs
    for u, v, data in writes:
        G.add_edge(u, v, **data)
        native.add_edge(u, v, **data)
        assert_same_edges(G, native)


def test_attribute_edits_change_only_the_supplied_keys(graphs):
    for G in graphs:
        G.add_edge("A", "B", weight=2**60 + 1)
        G.add_edge("A", "C")
        G.add_edge("A", "D")
    for value in (None, 5, NAN, 0.5, None):
        for G in graphs:
            nx.set_edge_attributes(G, {("A", "C"): {"weight": value}})
            G["A"]["B"]["color"] = value
            G.edges["A", "D"].update(tags=["x"], kind=value)
        assert_same_edges(*graphs)


@pytest.mark.parametrize("last", [{}, {"w": 2.5}], ids=["sparse", "dense"])
@pytest.mark.parametrize("start", [{}, {"w": None}, {"w": 1.5}], ids=repr)
@pytest.mark.parametrize("value", [5.5, None], ids=repr)
def test_lazy_edges_show_updates(make_backend, start, value, last):
    backend = make_backend(True)
    backend.add_edge("A", "B", {"w": 0.5})
    backend.add_edge("A", "C", start)
    backend.add_edge("A", "D", last)
    edges = backend.all_edges_as_iterable(include_metadata=True)
    next(edges)
    backend.add_edge("A", "C", {"w": value})
    updated, final = next(edges)[2], next(edges)[2]
    assert updated.get("w", "absent") == value
    assert final.get("w") == last.get("w")
    assert ("w" in final) == ("w" in last)


def test_lazy_dataframe_edges_survive_a_new_import():
    backend = DataFrameBackend(directed=True)
    backend.add_edge("A", "B", {})
    backend.add_edge("A", "C", {"w": None})
    edges = backend.all_edges_as_iterable(include_metadata=True)
    assert "w" not in next(edges)[2]
    new = pd.DataFrame({"Source": ["X", "X"], "Target": ["Y", "Z"], "w": [1, 2]})
    backend.ingest_from_edgelist_dataframe(new, "Source", "Target")
    assert next(edges)[2]["w"] is None


@pytest.mark.parametrize("copier", [copy.copy, copy.deepcopy])
def test_dataframe_copies_track_their_own_edges(copier):
    backend = DataFrameBackend(directed=True)
    backend.add_edge("A", "B", {})
    copied = copier(backend)
    copied.add_edge("A", "C", {"w": None})
    copied.add_edge("A", "B", {"w": 3})
    backend.add_edge("A", "D", {"w": 1})
    backend.add_edge("A", "E", {"w": None})
    assert dict(backend.get_node_neighbors("A", True)) == {
        "B": {},
        "D": {"w": 1},
        "E": {"w": None},
    }
    assert dict(copied.get_node_neighbors("A", True)) == {
        "B": {"w": 3},
        "C": {"w": None},
    }


def test_pickled_backends_keep_the_distinction(make_backend, directed):
    backend = make_backend(directed)
    native = nx.DiGraph() if directed else nx.Graph()
    for G in (Graph(backend=backend).nx, native):
        G.add_edge("A", "B", weight=3)
        G.add_edge("A", "C")
        G.add_edge("A", "D", weight=None)
    assert_same_edges(Graph(backend=pickle.loads(pickle.dumps(backend))).nx, native)


@pytest.mark.parametrize(
    "make_backend, attribute, value",
    [
        (dataframe_backend, "_explicit_nulls", {"weight": NAN}),
        (igraph_backend, "_explicit_nones", {}),
    ],
    ids=["dataframe", "igraph"],
)
def test_backends_pickled_by_older_versions_still_load(make_backend, attribute, value):
    backend = make_backend(True)
    backend.add_edge("A", "B", {"weight": 3.0})
    backend.add_edge("A", "C", {})
    state = dict(vars(backend))
    del state[attribute]
    loaded = object.__new__(type(backend))
    loaded.__setstate__(state)
    assert described(loaded.get_edge_by_id("A", "C")) == described(value)
    loaded.add_edge("A", "D", {})
    assert loaded.get_edge_by_id("A", "D") == {}


@pytest.mark.parametrize("ingest", [False, True], ids=["constructor", "ingest"])
@pytest.mark.parametrize("null", [None, NAN], ids=repr)
def test_imported_nulls_are_kept_but_new_gaps_are_absent(directed, null, ingest):
    edges = pd.DataFrame(
        {
            "Source": ["A", "A"],
            "Target": ["B", "C"],
            "weight": pd.Series([3, null], dtype=object),
        }
    )
    edges.index = [7, 7]
    backend = DataFrameBackend(directed=directed, edge_df=None if ingest else edges)
    if ingest:
        backend.add_edge("old", "edge", {"weight": None})
        backend.ingest_from_edgelist_dataframe(edges, "Source", "Target")
    assert described(backend.get_edge_by_id("A", "C")) == described({"weight": null})

    backend.add_edge("A", "D", {})
    backend.add_edge("A", "E", {"kind": "new"})
    assert backend.get_edge_by_id("A", "B") == {"weight": 3}
    assert described(backend.get_edge_by_id("A", "C")) == described({"weight": null})
    assert backend.get_edge_by_id("A", "D") == {}
    assert backend.get_edge_by_id("A", "E") == {"kind": "new"}

    backend.add_edge("A", "C", {"weight": 5})
    assert backend.get_edge_by_id("A", "C") == {"weight": 5}
    # The caller's table is never changed.
    assert list(edges.columns) == ["Source", "Target", "weight"]


@pytest.mark.parametrize(
    "column",
    [
        pd.Series([2**60 + 1], dtype="int64"),
        pd.Series([2**63 + 1], dtype="uint64"),
        pd.Series([2**60 + 1], dtype="Int64"),
        pd.Series([True]),
        pd.Series([pd.Timestamp("2020-01-01")]),
        pd.Series(["x"], dtype="category"),
        pd.Series(["x"], dtype="string"),
    ],
    ids=lambda column: str(column.dtype),
)
@pytest.mark.parametrize("written", [{}, {"n": 0.5}, {"n": None}, {"n": -1}], ids=repr)
def test_sparse_writes_do_not_change_imported_values(column, written):
    edges = pd.DataFrame({"Source": ["A"], "Target": ["B"], "n": column})
    backend = DataFrameBackend(directed=True, edge_df=edges)
    backend.add_edge("A", "C", written)
    backend.add_edge("A", "D", {})
    backend.add_edge("A", "D", written)
    assert backend.get_edge_by_id("A", "B") == {"n": column[0]}
    assert backend.get_edge_by_id("A", "C") == written
    assert backend.get_edge_by_id("A", "D") == written


def test_dense_tables_need_no_tracking():
    edges = pd.DataFrame({"Source": range(5), "Target": range(1, 6), "weight": 0.5})
    backend = DataFrameBackend(directed=True, edge_df=edges)
    backend.add_edge(5, 6, {"weight": 1})
    assert backend._sparse_columns == set()
    assert backend._explicit_nulls == {}
    assert backend._edge_df["weight"].dtype == np.float64
