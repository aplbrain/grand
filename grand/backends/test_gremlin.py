from unittest.mock import Mock

import pytest

pytest.importorskip("gremlin_python")
from gremlin_python.driver.remote_connection import RemoteTraversal  # noqa: E402
from gremlin_python.process.anonymous_traversal import traversal  # noqa: E402
from gremlin_python.process.graph_traversal import __  # noqa: E402
from gremlin_python.process.strategies import PartitionStrategy, SubgraphStrategy  # noqa: E402
from gremlin_python.process.traversal import Traverser  # noqa: E402

from ._gremlin import GRAPH_ID, GremlinBackend  # noqa: E402
from .. import Graph  # noqa: E402


class RecordingTraversal:
    def __init__(self, result, calls=None):
        self.result = result
        self.calls = calls if calls is not None else []

    def __getattr__(self, name):
        def step(*args):
            self.calls.append((name, args))
            return self

        return step

    def toList(self):
        self.calls.append(("toList", ()))
        return self.result


def test_predecessors_start_from_requested_node():
    traversal = RecordingTraversal(["parent"])
    backend = GremlinBackend(traversal)

    assert backend.get_node_predecessors("child") == ["parent"]
    assert [(name, args) for name, args in traversal.calls] == [
        ("V", ()),
        ("has_not", (GRAPH_ID,)),
        ("has", ("__id", "child")),
        ("inE", ()),
        ("has_not", (GRAPH_ID,)),
        ("where", (__.other_v().has_not(GRAPH_ID),)),
        ("otherV", ()),
        ("values", ("__id",)),
        ("toList", ()),
    ]


def test_predecessors_with_metadata_return_edge_metadata():
    traversal = RecordingTraversal(
        [{"source": "parent", "target": "child", "properties": {"weight": 2}}]
    )
    backend = GremlinBackend(traversal)

    assert backend.get_node_predecessors("child", include_metadata=True) == {
        "parent": {"weight": 2}
    }


@pytest.mark.parametrize("metadata", [{}, {"weight": 2}])
def test_get_edge_returns_metadata_dictionary(metadata):
    traversal = RecordingTraversal([metadata])
    backend = GremlinBackend(traversal)

    assert backend.get_edge_by_id("source", "target") == metadata
    assert ("valueMap", ()) in traversal.calls


def test_missing_edge_raises_key_error():
    backend = GremlinBackend(RecordingTraversal([]))

    with pytest.raises(KeyError):
        backend.get_edge_by_id("source", "target")


def test_add_edge_updates_existing_edge():
    traversal = RecordingTraversal([{}])
    backend = GremlinBackend(traversal)

    backend.add_edge("source", "target", {"weight": 2})

    assert ("addE", ("__edge",)) not in traversal.calls
    assert ("property", ("weight", 2)) in traversal.calls


def test_add_edge_creates_missing_edge(monkeypatch):
    traversal = RecordingTraversal([])
    backend = GremlinBackend(traversal)
    monkeypatch.setattr(backend, "get_edge_by_id", lambda *args: (_ for _ in ()).throw(KeyError()))
    monkeypatch.setattr(backend, "has_node", lambda node: True)

    backend.add_edge("source", "target", {})

    assert ("addE", ("__edge",)) in traversal.calls


@pytest.fixture
def gremlin():
    # Let gremlin-python build the actual traversal, but never send it to a server.
    remote = Mock()
    remote.submit.side_effect = lambda bytecode: RemoteTraversal(iter(()))
    return traversal().with_remote(remote), remote


def test_anonymous_allocation_requires_unique_ids(gremlin):
    source, remote = gremlin
    graph = Graph(GremlinBackend(source))
    with pytest.raises(NotImplementedError, match="explicit ID"):
        graph.networkit.addNodes(2)
    with pytest.raises(NotImplementedError, match="explicit ID"):
        graph.igraph.add_vertices(1)
    remote.submit.assert_not_called()


def test_teardown_requires_confirmation_and_graph_id(gremlin):
    graph, remote = gremlin
    unscoped = GremlinBackend(graph)
    unscoped.teardown()
    with pytest.raises(ValueError, match="graph_id"):
        unscoped.teardown(yes_i_am_sure=True)

    scoped = GremlinBackend(graph, graph_id="a")
    scoped.teardown()
    scoped.teardown(yes_i_am_sure=False)
    scoped.teardown(yes_i_am_sure="false")
    scoped.teardown(yes_i_am_sure=1)
    remote.submit.assert_not_called()


@pytest.mark.parametrize("graph_id", ["", "  ", 1])
def test_invalid_graph_id(gremlin, graph_id):
    graph, _ = gremlin
    with pytest.raises(ValueError, match="graph_id"):
        GremlinBackend(graph, graph_id=graph_id)


@pytest.mark.parametrize("strategy", [PartitionStrategy(), SubgraphStrategy()])
def test_scoped_backend_rejects_sources_that_can_hide_incident_edges(gremlin, strategy):
    graph, _ = gremlin
    with pytest.raises(ValueError, match="unfiltered"):
        GremlinBackend(graph.with_strategies(strategy), graph_id="a")


def test_graph_id_partitions_both_reads_and_writes(gremlin):
    graph, remote = gremlin
    backend = GremlinBackend(graph, graph_id="a")
    remote.submit.side_effect = [
        RemoteTraversal(iter(())),
        RemoteTraversal(iter([Traverser("u")])),
        RemoteTraversal(iter([Traverser({GRAPH_ID: ["a"], "type": ["cell"]})])),
    ]
    backend.add_node("u", {"type": "cell"})
    assert backend.get_node_by_id("u") == {"type": ["cell"]}
    for call in remote.submit.call_args_list:
        [(step, strategy)] = call.args[0].source_instructions
        assert step == "withStrategies"
        assert isinstance(strategy, PartitionStrategy)
        assert strategy.configuration == {
            "partitionKey": GRAPH_ID,
            "readPartitions": ["a"],
            "writePartition": "a",
        }
    assert ["addV", "__node"] in remote.submit.call_args_list[1].args[0].step_instructions
    assert not graph.bytecode.source_instructions


def test_metadata_cannot_claim_another_graph(gremlin):
    graph, remote = gremlin
    backend = GremlinBackend(graph, graph_id="a")
    with pytest.raises(KeyError, match=GRAPH_ID):
        backend.add_node("u", {GRAPH_ID: "b"})
    with pytest.raises(KeyError, match=GRAPH_ID):
        backend.add_edge("u", "v", {GRAPH_ID: "b"})
    remote.submit.assert_not_called()


def test_teardown_refuses_shared_vertices_before_any_drop(gremlin):
    graph, remote = gremlin
    backend = GremlinBackend(graph, graph_id="a")
    remote.submit.side_effect = [RemoteTraversal(iter([Traverser("shared")]))]
    with pytest.raises(ValueError, match="shared"):
        backend.teardown(yes_i_am_sure=True)
    remote.submit.assert_called_once()
    check = remote.submit.call_args.args[0]
    assert not check.source_instructions
    assert ["drop"] not in check.step_instructions


def test_teardown_only_drops_vertices_owned_exclusively_by_this_graph(gremlin):
    graph, remote = gremlin
    GremlinBackend(graph, graph_id="a").teardown(yes_i_am_sure=True)
    check, drop = [call.args[0] for call in remote.submit.call_args_list]
    # Use the original source so that the partition cannot hide outside edges.
    assert not check.source_instructions and not drop.source_instructions
    shared = check.step_instructions[-2][1]
    assert drop.step_instructions == [
        ["V"],
        ["hasLabel", "__node"],
        ["has", GRAPH_ID, "a"],
        ["has", "__id"],
        ["not", shared],
        ["drop"],
    ]
    _, other_owner, outside = shared.step_instructions[0]
    assert other_owner.step_instructions[0] == ["values", GRAPH_ID]
    assert outside.step_instructions[0] == ["bothE"]
    owned = outside.step_instructions[1][1]
    assert owned.step_instructions == [
        ["hasLabel", "__edge"],
        ["has", GRAPH_ID, "a"],
        ["otherV"],
        ["hasLabel", "__node"],
        ["has", GRAPH_ID, "a"],
        ["has", "__id"],
    ]


def test_unscoped_backend_excludes_scoped_graphs(gremlin):
    graph, remote = gremlin
    backend = GremlinBackend(graph)
    remote.submit.side_effect = lambda bytecode: RemoteTraversal(
        iter([Traverser(0)] if bytecode.step_instructions[-1] == ["count"] else ())
    )
    backend.get_node_count()
    backend.get_edge_count()
    backend.has_node("u")
    list(backend.all_nodes_as_iterable())
    list(backend.all_edges_as_iterable())
    backend.get_node_neighbors("u")
    for call in remote.submit.call_args_list:
        assert call.args[0].step_instructions[1] == ["hasNot", GRAPH_ID]

    remote.reset_mock()
    with pytest.raises(KeyError):
        backend.get_edge_by_id("u", "v")
    assert remote.submit.call_args.args[0].step_instructions[:7] == [
        ["V"],
        ["hasNot", GRAPH_ID],
        ["has", "__id", "u"],
        ["outE"],
        ["hasNot", GRAPH_ID],
        ["as", "e"],
        ["inV"],
    ]


def test_unscoped_remove_node_refuses_to_drop_edges_of_scoped_graphs(gremlin):
    graph, remote = gremlin
    remote.submit.side_effect = [RemoteTraversal(iter([Traverser("shared")]))]
    with pytest.raises(ValueError, match="shared"):
        GremlinBackend(graph).remove_node("u")
    remote.submit.assert_called_once()

    remote.reset_mock()
    remote.submit.side_effect = lambda bytecode: RemoteTraversal(iter(()))
    GremlinBackend(graph).remove_node("u")
    check, drop = [call.args[0].step_instructions for call in remote.submit.call_args_list]
    own = [["V"], ["has", "__id", "u"], ["hasNot", GRAPH_ID]]
    shared = __.both_e().or_(__.has(GRAPH_ID), __.other_v().has(GRAPH_ID)).bytecode
    assert check[:4] == [*own, ["where", shared]]
    assert drop == [*own, ["not", shared], ["drop"]]


@pytest.mark.parametrize(
    "graph_id, own", [(None, ["hasNot", GRAPH_ID]), ("a", ["hasLabel", "__node"])]
)
def test_node_reads_only_match_own_vertices(gremlin, graph_id, own):
    graph, remote = gremlin
    backend = GremlinBackend(graph, graph_id=graph_id)
    list(backend.all_nodes_as_iterable())
    list(backend.all_nodes_as_iterable(include_metadata=True))
    backend.has_node("u")
    remote.submit.side_effect = [RemoteTraversal(iter([Traverser(0)]))]
    backend.get_node_count()
    assert remote.submit.call_count == 4
    for call in remote.submit.call_args_list:
        assert call.args[0].step_instructions[:2] == [["V"], own]


@pytest.mark.parametrize("graph_id", [None, "a"])
def test_edge_reads_check_the_edge_and_its_other_end(gremlin, graph_id):
    graph, remote = gremlin
    backend = GremlinBackend(graph, graph_id=graph_id)
    for include_metadata in (False, True):
        backend.get_node_neighbors("u", include_metadata)
        backend.get_node_predecessors("u", include_metadata)
        list(backend.all_edges_as_iterable(include_metadata))
    remote.submit.side_effect = [RemoteTraversal(iter([Traverser(0)]))]
    backend.get_edge_count()
    if graph_id is None:
        own_node, own_edge = ["hasNot", GRAPH_ID], ["hasNot", GRAPH_ID]
        other_end = __.other_v().has_not(GRAPH_ID)
    else:
        own_node, own_edge = ["hasLabel", "__node"], ["hasLabel", "__edge"]
        other_end = __.other_v().has_label("__node")
    assert remote.submit.call_count == 7
    for call in remote.submit.call_args_list:
        steps = call.args[0].step_instructions
        edge = next(i for i, step in enumerate(steps) if step[0] in ("outE", "inE"))
        assert steps[1] == own_node
        assert steps[edge + 1 : edge + 3] == [own_edge, ["where", other_end.bytecode]]


def test_scoped_writes_only_match_vertices_and_edges_with_grand_labels(gremlin):
    graph, remote = gremlin
    backend = GremlinBackend(graph, graph_id="a")
    own_v = [["V"], ["hasLabel", "__node"], ["has", "__id", "v"]]

    remote.submit.side_effect = lambda bytecode: RemoteTraversal(iter([Traverser({})]))
    backend.add_node("v", {"k": 1})
    assert remote.submit.call_args.args[0].step_instructions == [*own_v, ["property", "k", 1]]
    backend.add_edge("v", "v", {"k": 1})
    assert remote.submit.call_args.args[0].step_instructions == [
        *own_v,
        ["outE"],
        ["hasLabel", "__edge"],
        ["as", "e"],
        ["inV"],
        *own_v[1:],
        ["select", "e"],
        ["property", "k", 1],
    ]

    # Lookups find nothing, so both the vertex and the edge are created.
    remote.submit.side_effect = lambda bytecode: RemoteTraversal(
        iter(() if bytecode.step_instructions[-1][0] == "valueMap" else [Traverser({})])
    )
    backend.add_edge("v", "v", {})
    steps = remote.submit.call_args.args[0].step_instructions
    assert steps[:4] == [*own_v, ["addE", "__edge"]]
    assert steps[5][1].step_instructions == own_v
