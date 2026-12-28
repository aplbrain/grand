import warnings

import networkx as nx
import pytest

from .. import Graph
from ..backends import Backend, DataFrameBackend, InMemoryCachedBackend, NetworkXBackend

EDGES = [
    ("a", "b", {"weight": 1}),
    ("b", "a", {"weight": 2}),
    ("b", "c", {}),
    ("c", "c", {}),
    ("c", "d", {}),
]

REMOVALS = {
    "node": lambda G: G.remove_node("b"),
    "node with loop": lambda G: G.remove_node("c"),
    "isolated node": lambda G: G.remove_node("alone"),
    "missing node": lambda G: G.remove_node("zz"),
    "nodes": lambda G: G.remove_nodes_from(["a", "zz", "a", "alone"]),
    "no nodes": lambda G: G.remove_nodes_from([]),
    "all nodes": lambda G: G.remove_nodes_from(list(G)),
    "edge": lambda G: G.remove_edge("a", "b"),
    "reversed edge": lambda G: G.remove_edge("c", "b"),
    "loop": lambda G: G.remove_edge("c", "c"),
    "missing edge": lambda G: G.remove_edge("a", "d"),
    "edge of missing node": lambda G: G.remove_edge("zz", "a"),
    "edges": lambda G: G.remove_edges_from([("a", "b"), ("c", "c")]),
    "missing edges": lambda G: G.remove_edges_from([("a", "d"), ("zz", "a")]),
    "repeated edges": lambda G: G.remove_edges_from([("a", "b"), ("a", "b")]),
    "edges with data": lambda G: G.remove_edges_from([("b", "c", {"weight": 9})]),
    "edge generator": lambda G: G.remove_edges_from(e for e in [("c", "d")]),
    "all edges": lambda G: G.remove_edges_from(list(G.edges)),
    "malformed edges": lambda G: G.remove_edges_from([("a", "b"), ("c",)]),
    "unhashable node": lambda G: G.remove_nodes_from(["a", ["b"]]),
    "clear edges": lambda G: G.clear_edges(),
    "clear": lambda G: G.clear(),
}


def contents(G):
    directed = G.is_directed()
    return {
        "nodes": dict(G.nodes(data=True)),
        "adjacency": {node: dict(G.adj[node]) for node in G},
        "predecessors": {node: dict(G.pred[node]) for node in G} if directed else None,
        "edges": list(G.edges(data=True)),
        "counts": (G.number_of_nodes(), G.number_of_edges(), len(G)),
        "membership": [G.has_edge(*pair) for pair in ("ab", "ba", "bc", "cc", "cd")],
    }


def outcome(operation, G):
    try:
        return operation(G)
    except Exception as exc:
        return type(exc), str(exc)


@pytest.mark.parametrize("directed", [True, False], ids=["directed", "undirected"])
@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
@pytest.mark.parametrize("operation", REMOVALS.values(), ids=REMOVALS)
def test_removals_match_networkx(operation, cached, directed):
    native = nx.DiGraph() if directed else nx.Graph()
    storage = NetworkXBackend(directed=directed)
    graph = Graph(backend=InMemoryCachedBackend(storage) if cached else storage)
    for G in (native, graph.nx):
        G.add_node("alone", kind="x")
        for u, v, metadata in EDGES:
            G.add_edge(u, v, **metadata)
    assert contents(graph.nx) == contents(native)  # Also warms the cache.
    dict(graph.nx.degree())

    assert outcome(operation, graph.nx) == outcome(operation, native)

    assert contents(graph.nx) == contents(native)
    assert contents(Graph(backend=graph.backend).nx) == contents(native)
    uncached = Graph(backend=storage).nx
    assert contents(uncached) == contents(native)
    assert dict(graph.nx.degree()) == dict(uncached.degree())
    assert graph.backend.get_edge_count() == native.number_of_edges()
    assert set(graph.backend.all_nodes_as_iterable()) == set(native)


def test_interrupted_removals_do_not_leave_stale_cached_reads():
    def interrupted(items):
        yield from items
        raise KeyboardInterrupt

    graph = Graph(backend=InMemoryCachedBackend(NetworkXBackend()))
    graph.nx.add_edge("a", "b")
    graph.nx.add_edge("b", "c")

    assert graph.nx.has_edge("a", "b")
    with pytest.raises(KeyboardInterrupt):
        graph.nx.remove_edges_from(interrupted([("a", "b")]))
    assert not graph.nx.has_edge("a", "b")
    assert graph.nx.number_of_edges() == 1

    with pytest.raises(KeyboardInterrupt):
        graph.nx.remove_nodes_from(interrupted(["c"]))
    assert set(graph.nx) == {"a", "b"}
    assert graph.nx.number_of_edges() == 0


def as_generator(read):
    return read()


def as_list_subclass(read):
    class Batch(list):
        def __iter__(self):
            return read()

    return Batch()


def as_sequence(read):
    class Sequence:
        def __init__(self):
            self.items = read()

        def __getitem__(self, index):
            try:
                return next(self.items)
            except StopIteration:
                raise IndexError(index) from None

    return Sequence()


@pytest.mark.parametrize("keyword", [False, True], ids=["positional", "keyword"])
@pytest.mark.parametrize("lazy", [as_generator, as_list_subclass, as_sequence])
@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
def test_lazy_inputs_see_earlier_removals(cached, lazy, keyword):
    def graph():
        storage = NetworkXBackend(directed=True)
        G = Graph(backend=InMemoryCachedBackend(storage) if cached else storage).nx
        for edge in ("ab", "bc"):
            G.add_edge(*edge)
        assert G.has_edge("a", "b") and G.has_node("a")
        return G

    def edges(G):
        yield "a", "b"
        if not G.has_edge("a", "b"):
            yield "b", "c"

    def nodes(G):
        yield "a"
        if not G.has_node("a"):
            yield "b"

    G = graph()
    batch = lazy(lambda: edges(G))
    if keyword:
        G.parent.backend.remove_edges_from(ebunch=batch)
    else:
        G.remove_edges_from(batch)
    assert list(G.edges) == []
    G = graph()
    batch = lazy(lambda: nodes(G))
    if keyword:
        G.parent.backend.remove_nodes_from(nodes=batch)
    else:
        G.remove_nodes_from(batch)
    assert list(G) == ["c"]


@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
@pytest.mark.parametrize("directed", [True, False], ids=["directed", "undirected"])
def test_live_views_of_the_same_graph_are_removed_completely(directed, cached):
    # NetworkX raises RuntimeError partway through. Grand's views read snapshots.
    storage = NetworkXBackend(directed=directed)
    G = Graph(backend=InMemoryCachedBackend(storage) if cached else storage).nx
    for edge in ("ab", "ac", "bc", "cc"):
        G.add_edge(*edge)

    G.remove_edges_from(G.edges)
    assert list(G.edges) == [] and storage.get_edge_count() == 0
    assert set(G) == {"a", "b", "c"}
    G.remove_nodes_from(G.nodes)
    assert list(G) == [] and storage.get_node_count() == 0


@pytest.mark.parametrize(
    "lists",
    [{"uncacheable_methods": ["get_node_count"]}, {"write_methods": ["add_node"]}],
    ids=["uncacheable", "write"],
)
def test_custom_cache_lists_cannot_cache_removals(lists):
    storage = NetworkXBackend()
    graph = Graph(backend=InMemoryCachedBackend(storage, **lists))
    for _ in range(2):
        storage.add_edge("a", "b", {})
        graph.backend.clear_cache()
        assert graph.nx.has_edge("a", "b")
        graph.nx.remove_edge("a", "b")
        assert not graph.nx.has_edge("a", "b")
        assert not storage.has_edge("a", "b")


UNSUPPORTED = {
    "remove_node": ("a",),
    "remove_nodes_from": (["a"],),
    "remove_edge": ("a", "b"),
    "remove_edges_from": ([("a", "b")],),
    "clear_edges": (),
    "clear": (),
}


@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
@pytest.mark.parametrize("name", UNSUPPORTED)
def test_unsupported_removals_fail_before_using_the_backend(name, cached):
    class ReadOnlyBackend(Backend):
        """A third-party backend that defines none of the optional methods."""

        calls = []

        def __getattribute__(self, attribute):
            if attribute in ("teardown", "get_node_neighbors", "all_nodes_as_iterable"):
                ReadOnlyBackend.calls.append(attribute)
            return super().__getattribute__(attribute)

        def teardown(self, yes_i_am_sure=False):
            raise AssertionError("teardown must not run")

    backend = ReadOnlyBackend()
    graph = Graph(backend=InMemoryCachedBackend(backend) if cached else backend)
    ReadOnlyBackend.calls.clear()

    with pytest.raises(NotImplementedError, match=f"does not support {name}$"):
        getattr(graph.nx, name)(*UNSUPPORTED[name])

    assert ReadOnlyBackend.calls == []


@pytest.mark.parametrize("name", ["remove_nodes_from", "remove_edges_from"])
def test_unsupported_bulk_removals_do_not_consume_their_input(name):
    items = iter([("a", "b")])
    with pytest.raises(NotImplementedError):
        getattr(Graph(backend=DataFrameBackend()).nx, name)(items)
    assert list(items) == [("a", "b")]


def test_removing_nodes_falls_back_to_the_single_node_method():
    class OnlyRemoveNode(DataFrameBackend):
        removed = []

        def remove_node(self, node):
            if node == "missing":
                raise KeyError(node)
            self.removed.append(node)

    graph = Graph(backend=OnlyRemoveNode())
    graph.nx.remove_nodes_from(iter(["a", "missing", "b"]))
    assert graph.backend.removed == ["a", "b"]


@pytest.mark.parametrize("cached", [False, True], ids=["plain", "cached"])
def test_sql_removes_nodes_but_not_edges(cached):
    SQLBackend = pytest.importorskip("grand.backends._sqlbackend").SQLBackend
    with SQLBackend(directed=True, db_url="sqlite:///:memory:") as storage:
        graph = Graph(backend=InMemoryCachedBackend(storage) if cached else storage)
        for u, v, metadata in EDGES:
            graph.nx.add_edge(u, v, **metadata)
        before = contents(graph.nx)

        for name in ("remove_edge", "remove_edges_from", "clear_edges", "clear"):
            with pytest.raises(NotImplementedError):
                getattr(graph.nx, name)(*UNSUPPORTED[name])
        assert contents(graph.nx) == contents(Graph(backend=storage).nx) == before

        graph.nx.remove_nodes_from(["a", "missing", "a", "d"])
        assert set(graph.nx) == set(storage.all_nodes_as_iterable()) == {"b", "c"}
        assert set(graph.nx.edges) == {("b", "c"), ("c", "c")}


def test_only_supported_single_removals_warn_about_integer_ids():
    SQLBackend = pytest.importorskip("grand.backends._sqlbackend").SQLBackend

    class WithRemoveEdge(SQLBackend):
        def remove_edge(self, u, v):
            pass

    def warnings_from(backend, operation):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            try:
                operation(Graph(backend=backend).nx)
            except NotImplementedError:
                pass
        return [warning.category for warning in caught]

    with WithRemoveEdge() as supported, SQLBackend() as unsupported:
        assert warnings_from(supported, lambda G: G.remove_edge(1, 2)) == [UserWarning]
        assert warnings_from(unsupported, lambda G: G.remove_edge(1, 2)) == []
        assert warnings_from(unsupported, lambda G: G.remove_nodes_from([1])) == []
