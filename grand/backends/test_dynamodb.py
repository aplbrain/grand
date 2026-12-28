import importlib
import sys
import warnings
from threading import Barrier, Lock
from types import ModuleType
from unittest.mock import Mock

import pandas as pd
import pytest

from grand import Graph


if importlib.util.find_spec("boto3") is None:
    boto3 = ModuleType("boto3")
    boto3.client = Mock()
    boto3.resource = Mock()
    conditions = ModuleType("boto3.dynamodb.conditions")
    conditions.Key = Mock()
    sys.modules["boto3"] = boto3
    sys.modules["boto3.dynamodb"] = ModuleType("boto3.dynamodb")
    sys.modules["boto3.dynamodb.conditions"] = conditions
    types = ModuleType("boto3.dynamodb.types")
    types.TypeSerializer = Mock()
    types.TypeDeserializer = Mock()
    sys.modules["boto3.dynamodb.types"] = types

from ._dynamodb import (  # noqa: E402
    _EDGE_SOURCE_INDEX,
    _EDGE_TARGET_INDEX,
    DynamoDBBackend,
    _create_dynamo_table,
    _independent_batches,
)
from .. import Graph  # noqa: E402
from ._edge_identity import edge_identity  # noqa: E402
from .backend import InMemoryCachedBackend  # noqa: E402


@pytest.fixture
def backend():
    backend = DynamoDBBackend.__new__(DynamoDBBackend)
    backend._primary_key = "ID"
    backend._edge_source_key = "Source"
    backend._edge_target_key = "Target"
    backend._directed = True
    backend._node_table = Mock()
    backend._edge_table = Mock()
    return backend


def test_has_node_returns_true_when_item_exists(backend):
    backend._node_table.get_item.return_value = {"Item": {"ID": "42"}}

    assert backend.has_node(42)
    backend._node_table.get_item.assert_called_once_with(Key={"ID": "42"})


def test_has_node_returns_false_when_item_is_missing(backend):
    backend._node_table.get_item.return_value = {
        "ResponseMetadata": {"HTTPStatusCode": 200}
    }

    assert not backend.has_node("missing")
    backend._node_table.get_item.assert_called_once_with(Key={"ID": "missing"})


def test_has_node_propagates_table_errors(backend):
    error = RuntimeError("DynamoDB unavailable")
    backend._node_table.get_item.side_effect = error

    with pytest.raises(RuntimeError, match="DynamoDB unavailable"):
        backend.has_node("node")


def test_get_node_by_id_uses_the_stored_text_id(backend):
    backend._node_table.get_item.return_value = {"Item": {"ID": "17", "kind": "x"}}

    assert backend.get_node_by_id(17) == {"kind": "x"}
    backend._node_table.get_item.assert_called_once_with(Key={"ID": "17"})


@pytest.mark.parametrize("node", [12, "12"])
def test_neighbor_metadata_is_keyed_by_text_but_accepts_integers(backend, node):
    backend._edge_table.query.return_value = {
        "Items": [{"ID": "e", "Source": "12", "Target": "13", "weight": 2}]
    }

    neighbors = backend.get_node_neighbors(node, include_metadata=True)

    assert list(neighbors) == ["13"]
    assert neighbors[13] == neighbors["13"] == {"weight": 2}


def test_integer_ids_warn_through_networkx_only(backend):
    backend._node_table.get_item.side_effect = lambda **_: {"Item": {"ID": "17"}}
    graph = Graph(backend=backend)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert backend.has_node(17)
        assert graph.nx.has_node("17")
        assert caught == []
        assert graph.nx.has_node(17) and graph.nx.has_node(17)

    assert [warning.category for warning in caught] == [UserWarning]


def test_edge_table_creation_adds_adjacency_indexes():
    resource = Mock()

    _create_dynamo_table(
        "edges",
        "ID",
        resource,
        index_keys=("Source", "Target"),
    )

    kwargs = resource.create_table.call_args.kwargs
    assert kwargs["AttributeDefinitions"] == [
        {"AttributeName": "ID", "AttributeType": "S"},
        {"AttributeName": "Source", "AttributeType": "S"},
        {"AttributeName": "Target", "AttributeType": "S"},
    ]
    assert kwargs["GlobalSecondaryIndexes"] == [
        {
            "IndexName": _EDGE_SOURCE_INDEX,
            "KeySchema": [{"AttributeName": "Source", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        },
        {
            "IndexName": _EDGE_TARGET_INDEX,
            "KeySchema": [{"AttributeName": "Target", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        },
    ]


def test_directed_neighbors_query_source_index_with_pagination(backend):
    backend._edge_table.query.side_effect = [
        {
            "Items": [{"ID": "ab", "Source": "A", "Target": "B"}],
            "LastEvaluatedKey": {"ID": "ab"},
        },
        {"Items": [{"ID": "ac", "Source": "A", "Target": "C"}]},
    ]

    assert set(backend.get_node_neighbors("A")) == {"B", "C"}
    first_query, second_query = backend._edge_table.query.call_args_list
    assert first_query.kwargs["IndexName"] == _EDGE_SOURCE_INDEX
    assert "FilterExpression" not in first_query.kwargs
    assert second_query.kwargs["ExclusiveStartKey"] == {"ID": "ab"}


def test_directed_predecessors_query_target_index(backend):
    backend._edge_table.query.return_value = {
        "Items": [{"ID": "ab", "Source": "A", "Target": "B"}]
    }

    assert list(backend.get_node_predecessors("B")) == ["A"]
    assert backend._edge_table.query.call_args.kwargs["IndexName"] == (
        _EDGE_TARGET_INDEX
    )


def test_undirected_neighbors_query_both_indexes_and_deduplicate(backend):
    backend._directed = False
    edge = {"ID": "aa", "Source": "A", "Target": "A"}
    backend._edge_table.query.side_effect = [
        {"Items": [edge, {"ID": "ab", "Source": "A", "Target": "B"}]},
        {"Items": [edge, {"ID": "ca", "Source": "C", "Target": "A"}]},
    ]

    assert list(backend.get_node_neighbors("A")) == ["A", "B", "C"]
    assert [item.kwargs["IndexName"] for item in backend._edge_table.query.call_args_list] == [
        _EDGE_SOURCE_INDEX,
        _EDGE_TARGET_INDEX,
    ]
    assert backend._edge_table.scan.call_args_list == []


def test_directed_bulk_degrees_scan_edges_once(backend):
    backend._edge_table.scan.side_effect = [
        {
            "Items": [
                {"ID": "ab", "Source": "A", "Target": "B"},
                {"ID": "ac", "Source": "A", "Target": "C"},
            ],
            "LastEvaluatedKey": {"ID": "ac"},
        },
        {"Items": [{"ID": "ca", "Source": "C", "Target": "A"}]},
    ]

    assert backend.degrees(["A", "B", "C", "D"]) == {
        "A": 3,
        "B": 1,
        "C": 2,
        "D": 0,
    }
    first_scan, second_scan = backend._edge_table.scan.call_args_list
    assert first_scan.kwargs == {}
    assert second_scan.kwargs == {"ExclusiveStartKey": {"ID": "ac"}}
    backend._edge_table.query.assert_not_called()


def test_directed_bulk_in_and_out_degrees_scan_once(backend):
    edges = [
        {"ID": "12", "Source": "1", "Target": "2"},
        {"ID": "13", "Source": "1", "Target": "3"},
    ]
    backend._edge_table.scan.return_value = {"Items": edges}

    assert backend.out_degrees([1, 2, 3]) == {1: 2, 2: 0, 3: 0}
    backend._edge_table.scan.assert_called_once_with()
    backend._edge_table.reset_mock()
    backend._edge_table.scan.return_value = {"Items": edges}
    assert backend.in_degrees([1, 2, 3]) == {1: 0, 2: 1, 3: 1}
    backend._edge_table.scan.assert_called_once_with()
    backend._edge_table.query.assert_not_called()


def test_degree_uses_only_edge_attributes_as_weights(backend):
    backend._directed = False
    edge = {"ID": "loop", "Source": "2", "Target": "2", "weight": 3}
    backend._node_table.get_item.return_value = {"Item": {"ID": "2"}}
    backend._node_table.scan.return_value = {"Items": [{"ID": "2"}]}
    backend._edge_table.query.side_effect = lambda **kw: {"Items": [edge.copy()]}
    backend._edge_table.scan.return_value = {"Items": [edge]}
    graph = Graph(backend).nx
    with pytest.warns(UserWarning, match="stores node IDs as strings"):
        assert graph.degree(2, weight="weight") == 6
    for attr, expected in [("weight", 6), ("ID", 2), ("Source", 2), ("Target", 2)]:
        assert graph.degree(2, weight=attr) == expected
        assert graph.degree("2", weight=attr) == expected
        assert dict(graph.degree(weight=attr)) == {"2": expected}


def test_directed_all_degrees_scan_once(backend):
    backend._edge_table.scan.return_value = {
        "Items": [{"ID": "ab", "Source": "A", "Target": "B"}]
    }

    assert backend.degrees() == {"A": 1, "B": 1}
    backend._edge_table.scan.assert_called_once_with()


def test_directed_degrees_preserve_pre_index_endpoint_types(backend):
    backend._edge_table.scan.return_value = {
        "Items": [{"ID": "__1__2", "Source": 1, "Target": 2}]
    }
    assert backend.degrees() == {1: 1, 2: 1}
    assert backend.in_degrees() == {2: 1}
    assert backend.out_degrees() == {1: 1}


def test_undirected_bulk_degrees_scan_edges_once_and_deduplicate(backend):
    backend._directed = False
    backend._edge_table.scan.return_value = {
        "Items": [
            {"ID": "ab", "Source": "A", "Target": "B"},
            {"ID": "aa", "Source": "A", "Target": "A"},
        ]
    }

    assert backend.degrees(["A", "B", "C"]) == {"A": 2, "B": 1, "C": 0}
    backend._edge_table.scan.assert_called_once_with()
    backend._edge_table.query.assert_not_called()


def test_add_edge_uses_collision_safe_bounded_identity(backend):
    backend._node_table.get_item.return_value = {"Item": {"ID": "exists"}}
    backend._edge_table.get_item.return_value = {}

    backend.add_edge("a__b", "c", {"edge": 1})
    first = backend._edge_table.update_item.call_args.kwargs["Key"]
    backend.add_edge("a", "b__c", {"edge": 2})
    second = backend._edge_table.update_item.call_args.kwargs["Key"]

    assert first["ID"] != second["ID"]
    assert len(first["ID"]) == len(second["ID"]) == 67
    backend._edge_table.query.assert_not_called()
    backend._edge_table.scan.assert_not_called()


def test_add_edge_uses_primary_key_lookup_without_index_query(backend):
    backend._node_table.get_item.return_value = {"Item": {"ID": "exists"}}
    backend._edge_table.get_item.return_value = {
        "Item": {
            "ID": edge_identity("A", "B"),
            "Source": "A",
            "Target": "B",
            "old": True,
        }
    }

    backend.add_edge("A", "B", {"new": True})

    backend._edge_table.get_item.assert_called_once_with(
        Key={"ID": edge_identity("A", "B")}, ConsistentRead=True
    )
    backend._edge_table.query.assert_not_called()


@pytest.mark.parametrize("extra", ["", "x"])
def test_directed_miss_only_checks_possible_legacy_keys(backend, extra):
    # The limit is measured in UTF-8 bytes, including both separators.
    u, v = "é" * 1021, "ab" + extra
    backend._edge_table.get_item.return_value = {}
    with pytest.raises(KeyError):
        backend.get_edge_by_id(u, v)
    expected = [edge_identity(u, v)]
    if not extra:
        expected.append(f"__{u}__{v}")
    reads = backend._edge_table.get_item.call_args_list
    assert [call.kwargs["Key"]["ID"] for call in reads] == expected
    assert all(call.kwargs["ConsistentRead"] for call in reads)
    backend._edge_table.query.assert_not_called()
    backend._edge_table.scan.assert_not_called()


@pytest.fixture
def dynamodb(monkeypatch):
    moto = pytest.importorskip("moto")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with moto.mock_aws():
        yield DynamoDBBackend(dynamodb_url=None, primary_key="key")


def test_anonymous_inserts_survive_a_race_and_stale_reads(dynamodb, monkeypatch):
    graph = Graph(InMemoryCachedBackend(dynamodb))
    dynamodb.add_node("1", {"keep": "old"})
    monkeypatch.setattr(dynamodb._node_table, "scan", Mock(side_effect=AssertionError))
    monkeypatch.setattr(
        dynamodb._client, "describe_table", Mock(side_effect=AssertionError)
    )
    monkeypatch.setattr(dynamodb, "has_node", Mock(return_value=False))
    put = dynamodb._node_table.put_item

    def race(**kwargs):
        if kwargs["Item"]["key"] == "0":
            dynamodb.add_node("0", {"keep": "racing"})
        return put(**kwargs)

    writes = Mock(side_effect=race)
    monkeypatch.setattr(dynamodb._node_table, "put_item", writes)
    assert graph.networkit.addNode() == 2
    assert graph.igraph.add_vertices(2) is None
    assert graph.networkit.addNodes(3) == 7
    assert writes.call_count == 8
    assert dynamodb.get_node_by_id(0) == {"keep": "racing"}
    assert dynamodb.get_node_by_id(1) == {"keep": "old"}
    for node in range(2, 8):
        assert dynamodb.get_node_by_id(node) == {}


def test_anonymous_insert_can_overtake_a_concurrent_writer(dynamodb, monkeypatch):
    # A writer making one put per ID can win every race against another
    # writer that reads the next gap before each put.
    put = dynamodb._node_table.put_item
    racing = []

    def race(**kwargs):
        node = len(racing)
        dynamodb.add_node(node, {"keep": "racing"})
        racing.append(node)
        return put(**kwargs)

    monkeypatch.setattr(dynamodb._node_table, "put_item", race)
    node = Graph(dynamodb).networkit.addNode()
    assert node not in racing
    assert dynamodb.get_node_by_id(node) == {}
    for other in racing:
        assert dynamodb.get_node_by_id(other) == {"keep": "racing"}


def test_anonymous_inserts_propagate_service_failure(dynamodb, monkeypatch):
    error = RuntimeError("write failed")
    put = Mock(side_effect=error)
    monkeypatch.setattr(dynamodb._node_table, "put_item", put)
    with pytest.raises(RuntimeError, match="write failed"):
        Graph(dynamodb).networkit.addNode()
    put.assert_called_once()


def test_default_estimate_and_explicit_paginated_node_count(backend):
    backend._node_table_name = "nodes"
    backend._client = Mock()
    backend._client.describe_table.return_value = {"Table": {"ItemCount": 0}}
    backend._node_table.scan.side_effect = [
        {"Count": 3, "LastEvaluatedKey": {"ID": "x"}},
        {"Count": 1},
        {"Count": 5},
    ]
    cached = InMemoryCachedBackend(backend)
    assert Graph(cached).networkit.numberOfNodes() == 0
    backend._node_table.scan.assert_not_called()
    assert cached.get_node_count(exact=True) == 4
    assert cached.get_node_count(exact=True) == 5
    first, second, third = backend._node_table.scan.call_args_list
    assert first.kwargs == third.kwargs == {"Select": "COUNT", "ConsistentRead": True}
    assert second.kwargs == {**first.kwargs, "ExclusiveStartKey": {"ID": "x"}}


def test_directed_hub_writes_use_bounded_point_reads(dynamodb, monkeypatch):
    dynamodb._directed = True
    table = dynamodb._edge_table
    read = Mock(wraps=table.get_item)
    monkeypatch.setattr(table, "get_item", read)
    monkeypatch.setattr(table, "query", Mock(side_effect=AssertionError))
    monkeypatch.setattr(table, "scan", Mock(side_effect=AssertionError))

    for i in range(50):
        dynamodb.add_edge("hub", i, {"weight": i})
    assert read.call_count == 100

    read.reset_mock()
    for i in range(50):
        dynamodb.add_edge("hub", i, {"keep": True})
    assert read.call_count == 50
    assert dynamodb.get_edge_by_id("hub", "49") == {"weight": 49, "keep": True}
    assert not dynamodb.has_edge("49", "hub")


@pytest.mark.parametrize("directed", [False, True])
def test_add_edge_updates_legacy_dynamodb_item_in_place(dynamodb, directed):
    dynamodb._directed = directed
    old = {"key": "__A__B", "Source": "A", "Target": "B", "old": True}
    dynamodb._edge_table.put_item(Item=old)
    assert dynamodb.get_edge_by_id("A", "B") == {"old": True}
    dynamodb.add_edge("A", "B", {"new": True})
    assert dynamodb._edge_table.scan()["Items"] == [{**old, "new": True}]


def test_directed_legacy_collision_does_not_reassign_the_edge(dynamodb):
    dynamodb._directed = True
    old = {"key": "__a__b__c", "Source": "a__b", "Target": "c", "weight": 2}
    dynamodb._edge_table.put_item(Item=old)
    assert not dynamodb.has_edge("a", "b__c")
    dynamodb.add_edge("a", "b__c", {"weight": 7})
    dynamodb.add_edge("a__b", "c", {"keep": True})
    assert dynamodb.get_edge_by_id("a", "b__c") == {"weight": 7}
    assert dynamodb.get_edge_by_id("a__b", "c") == {"weight": 2, "keep": True}
    assert len(dynamodb.all_edges_as_iterable()) == 2


def test_directed_legacy_update_checks_ownership_at_write_time(dynamodb, monkeypatch):
    dynamodb._directed = True
    table = dynamodb._edge_table
    old = {"key": "__a__b__c", "Source": "a__b", "Target": "c"}
    other = {**old, "Source": "a", "Target": "b__c", "weight": 7}
    table.put_item(Item=old)
    update = table.update_item

    def change_owner(**kwargs):
        table.put_item(Item=other)
        return update(**kwargs)

    monkeypatch.setattr(table, "update_item", change_owner)
    with pytest.raises(dynamodb._client.exceptions.ConditionalCheckFailedException):
        dynamodb.add_edge("a__b", "c", {"weight": 2})
    assert table.scan()["Items"] == [other]


def test_directed_current_key_takes_precedence_and_checks_endpoints(dynamodb):
    dynamodb._directed = True
    old = {"key": "__A__B", "Source": "A", "Target": "B", "weight": 2}
    current = {**old, "key": edge_identity("A", "B"), "weight": 3}
    table = dynamodb._edge_table
    table.put_item(Item=old)
    table.put_item(Item=current)
    dynamodb.add_edge("A", "B", {"keep": True})
    assert dynamodb.get_edge_by_id("A", "B") == {"weight": 3, "keep": True}
    assert table.get_item(Key={"key": old["key"]})["Item"] == old

    unrelated = {**current, "Target": "X"}
    table.put_item(Item=unrelated)
    with pytest.raises(ValueError, match="conflicting endpoints"):
        dynamodb.add_edge("A", "B", {"weight": 7})
    assert table.get_item(Key={"key": current["key"]})["Item"] == unrelated


def test_add_node_updates_only_supplied_attributes(dynamodb):
    attrs = {"type": "cell", "label": "a"}
    dynamodb.add_node("u", attrs)
    dynamodb.add_node("u", {"label": "b", "a.b": 1})
    dynamodb.add_node("u", {})

    assert attrs == {"type": "cell", "label": "a"}
    assert dynamodb.get_node_by_id("u") == {"type": "cell", "label": "b", "a.b": 1}


def test_ingest_preserves_node_and_edge_metadata(dynamodb):
    dynamodb.add_node("u", {"type": "cell"})
    dynamodb.add_node("v", {"label": "v"})
    dynamodb.add_edge("u", "v", {"weight": 2, "kind": "old"})
    edges = pd.DataFrame(
        {"src": ["u", "v"], "dst": ["v", "w"], "kind": ["new", "other"]}
    )

    result = dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    dynamodb.ingest_from_edgelist_dataframe(edges[["src", "dst"]], "src", "dst")

    assert result["node_count"] == 3
    assert result["edge_count"] == 2
    assert dict(dynamodb.all_nodes_as_iterable(True)) == {
        "u": {"type": "cell"},
        "v": {"label": "v"},
        "w": {},
    }
    assert dynamodb.get_edge_by_id("u", "v") == {"weight": 2, "kind": "new"}
    assert dynamodb.get_edge_by_id("v", "w") == {"kind": "other"}


def test_ingest_repeated_edges_and_self_loops(dynamodb):
    edges = pd.DataFrame(
        {"src": [1, 1, 2], "dst": [2, 2, 2], "weight": pd.array([1, 2, 3], "Int64")}
    )
    result = dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")

    assert result["node_count"] == 2
    assert result["edge_count"] == 3
    assert set(dynamodb.all_edges_as_iterable()) == {("1", "2"), ("2", "2")}
    assert dynamodb.get_edge_by_id("1", "2") == {"weight": 2}
    assert dynamodb.get_edge_by_id("2", "2") == {"weight": 3}


@pytest.mark.parametrize("column", ["key", "Source", "Target"])
def test_ingest_rejects_reserved_columns(dynamodb, column):
    edges = pd.DataFrame({"src": ["u"], "dst": ["v"], column: ["other"]})
    with pytest.raises(KeyError, match=column):
        dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert not dynamodb.all_nodes_as_iterable()
    assert not dynamodb.all_edges_as_iterable()


def test_ingest_checks_endpoints_before_updating_a_legacy_id(dynamodb):
    old = {"key": "__a__b__c", "Source": "a__b", "Target": "c", "weight": 2}
    dynamodb._edge_table.put_item(Item=old)
    edges = pd.DataFrame(
        {"src": ["a__b", "a"], "dst": ["c", "b__c"], "kind": ["first", "second"]}
    )
    dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert len(dynamodb.all_edges_as_iterable()) == 2
    assert dynamodb.get_edge_by_id("a__b", "c") == {"weight": 2, "kind": "first"}
    assert dynamodb.get_edge_by_id("a", "b__c") == {"kind": "second"}


@pytest.mark.parametrize("key", ["__1__2", edge_identity("1", "2")])
@pytest.mark.parametrize("u,v", [(1, 2), (2, 1)])
def test_ingest_numeric_endpoints_on_a_pre_index_table(dynamodb, key, u, v):
    # v0.7 stored the original endpoint types on a table without indexes.
    table = _create_dynamo_table("legacy_edges", "key", dynamodb._resource)
    table.put_item(Item={"key": key, "Source": 1, "Target": 2, "keep": True})
    options = dict(dynamodb_url=None, primary_key="key", edge_table_name=table.name)
    with pytest.warns(RuntimeWarning, match="legacy_edges.*upgrade_edge_indexes"):
        graph = DynamoDBBackend(**options)
    with pytest.raises(ValueError, match=f"Source.*{key}"):
        graph.upgrade_edge_indexes()
    assert not graph._client.describe_table(TableName=table.name)["Table"].get(
        "GlobalSecondaryIndexes"
    )

    edges = pd.DataFrame({"src": [u], "dst": [v], "weight": [3]})
    graph.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert table.scan()["Items"] == [
        {"key": key, "Source": "1", "Target": "2", "keep": True, "weight": 3}
    ]
    assert set(graph.all_nodes_as_iterable()) == {"1", "2"}

    graph.upgrade_edge_indexes()
    reopened = DynamoDBBackend(**options)
    assert list(reopened.get_node_neighbors("1")) == ["2"]
    assert reopened.get_edge_by_id("1", "2") == {"keep": True, "weight": 3}


def test_ingest_cannot_reassign_a_legacy_edge_after_reading_it(dynamodb, monkeypatch):
    old = {"key": "__a__b__c", "Source": "a__b", "Target": "c"}
    other = {**old, "Source": "a", "Target": "b__c", "weight": 3}
    dynamodb._edge_table.put_item(Item=old)
    client = dynamodb._client
    write = client.transact_write_items

    def replace_edge(**kwargs):
        dynamodb._edge_table.put_item(Item=other)
        return write(**kwargs)

    monkeypatch.setattr(client, "transact_write_items", replace_edge)
    edges = pd.DataFrame({"src": ["a__b"], "dst": ["c"], "kind": ["new"]})
    with pytest.raises(client.exceptions.TransactionCanceledException):
        dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert dynamodb._edge_table.scan()["Items"] == [other]
    assert not dynamodb.all_nodes_as_iterable()


def test_ingest_prefers_current_id_when_both_formats_exist(dynamodb):
    dynamodb.add_edge("u", "v", {"weight": 1})
    old = {"key": "__u__v", "Source": "u", "Target": "v", "weight": 2}
    dynamodb._edge_table.put_item(Item=old)
    edges = pd.DataFrame({"src": ["u"], "dst": ["v"], "kind": ["new"]})
    dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")

    assert dynamodb.get_edge_by_id("u", "v") == {"weight": 1, "kind": "new"}
    assert dynamodb.all_edges_as_iterable() == [("u", "v")]
    assert dynamodb.degrees() == {"u": 1, "v": 1}
    assert dynamodb.get_node_neighbors("v", True) == {"u": {"weight": 1, "kind": "new"}}
    assert dynamodb._edge_table.get_item(Key={"key": "__u__v"})["Item"] == old


@pytest.mark.parametrize("directed", [True, False])
def test_ingest_batches_by_distinct_keys(dynamodb, monkeypatch, directed):
    dynamodb._directed = directed
    read = Mock(wraps=dynamodb._client.batch_get_item)
    monkeypatch.setattr(dynamodb._client, "batch_get_item", read)
    client = dynamodb._client
    write = Mock(wraps=client.transact_write_items)
    monkeypatch.setattr(client, "transact_write_items", write)

    # 50 nodes and 50 edges fit in one transaction. Repeat an edge at
    # capacity and again after crossing the boundary.
    targets = [*range(50), 0, 50, 0]
    edges = pd.DataFrame({"src": 0, "dst": targets, "weight": range(len(targets))})
    result = dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")

    assert result["node_count"] == 51
    assert result["edge_count"] == len(targets)
    assert [len(c.kwargs["TransactItems"]) for c in write.call_args_list] == [100, 3]
    reads = [
        sum(len(r["Keys"]) for r in c.kwargs["RequestItems"].values())
        for c in read.call_args_list
    ]
    if directed:
        assert reads == [100, 3]
    else:
        # A loop needs two keys, each non-loop needs four. The first
        # transaction reads 50 nodes plus 198 candidate edge keys.
        assert reads == [100, 100, 48, 7]
    assert dynamodb.get_edge_by_id("0", "0") == {"weight": len(targets) - 1}


def test_batches_keep_repeated_edges_in_order_even_for_known_endpoints():
    first = (set(), {("a", "b"): {"weight": 1}})
    independent = (set(), {("a", "c"): {"weight": 2}})
    last = (set(), {("a", "b"): {"weight": 3}})
    assert list(_independent_batches([first, independent, last])) == [
        [first, independent],
        [last],
    ]


def test_independent_batches_reach_the_write_step_together(dynamodb, monkeypatch):
    edges = pd.DataFrame({"src": ["a", "c", "e"], "dst": ["b", "d", "f"]})
    client = dynamodb._client
    read, write = client.batch_get_item, client.transact_write_items
    ready = Barrier(3, timeout=5)
    # Moto's in-memory tables aren't thread-safe. Serialize only the mock I/O.
    lock = Lock()

    def read_keys(**kwargs):
        with lock:
            return read(**kwargs)

    def write_edges(**kwargs):
        ready.wait()
        with lock:
            return write(**kwargs)

    monkeypatch.setattr("grand.backends._dynamodb._ITEM_LIMIT", 3)
    monkeypatch.setattr(client, "batch_get_item", read_keys)
    monkeypatch.setattr(client, "transact_write_items", write_edges)
    result = dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert result["node_count"] == 6
    assert set(dynamodb.all_nodes_as_iterable()) == set("abcdef")
    assert set(dynamodb.all_edges_as_iterable()) == {("a", "b"), ("c", "d"), ("e", "f")}


def test_failed_batch_stops_dependent_edges_and_waits_for_peers(dynamodb, monkeypatch):
    edges = pd.DataFrame({"src": ["c", "a", "c"], "dst": ["d", "b", "e"]})
    ingest = dynamodb._ingest_batch
    ready = Barrier(2, timeout=5)

    def fail_one(nodes, batch):
        ready.wait()
        if "c" in nodes:
            raise RuntimeError("interrupted")
        ingest(nodes, batch)

    with monkeypatch.context() as patch:
        patch.setattr("grand.backends._dynamodb._ITEM_LIMIT", 3)
        patch.setattr(dynamodb, "_ingest_batch", fail_one)
        with pytest.raises(RuntimeError, match="interrupted"):
            dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")

    assert set(dynamodb.all_nodes_as_iterable()) == {"a", "b"}
    assert set(dynamodb.all_edges_as_iterable()) == {("a", "b")}
    dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert set(dynamodb.all_edges_as_iterable()) == {("a", "b"), ("c", "d"), ("c", "e")}


def test_ingest_splits_oversized_transactions(dynamodb, monkeypatch):
    client = dynamodb._client
    write = client.transact_write_items

    def reject_large_batch(TransactItems):
        if len(TransactItems) > 3:
            raise client.exceptions.ClientError(
                {
                    "Error": {
                        "Code": "ValidationException",
                        "Message": "Transaction payload size cannot exceed 4MB.",
                    }
                },
                "TransactWriteItems",
            )
        return write(TransactItems=TransactItems)

    monkeypatch.setattr(client, "transact_write_items", reject_large_batch)
    edges = pd.DataFrame({"src": ["a", "a", "b"], "dst": ["b", "c", "d"]})
    dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert set(dynamodb.all_nodes_as_iterable()) == {"a", "b", "c", "d"}
    assert set(dynamodb.all_edges_as_iterable()) == {("a", "b"), ("a", "c"), ("b", "d")}


def test_ingest_retries_unprocessed_keys(dynamodb, monkeypatch):
    dynamodb.add_node("u", {"type": "cell"})
    read = dynamodb._client.batch_get_item

    def partial_read(RequestItems):
        if len(RequestItems) == 1:
            return read(RequestItems=RequestItems)
        nodes, edges = dynamodb._node_table_name, dynamodb._edge_table_name
        result = read(RequestItems={edges: RequestItems[edges]})
        result["UnprocessedKeys"] = {nodes: RequestItems[nodes]}
        return result

    monkeypatch.setattr(dynamodb._client, "batch_get_item", partial_read)
    edges = pd.DataFrame({"src": ["u"], "dst": ["v"]})
    dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert dynamodb.get_node_by_id("u") == {"type": "cell"}
    assert dynamodb.has_node("v")


def test_ingest_does_not_write_after_incomplete_reads(dynamodb, monkeypatch):
    client = dynamodb._client
    monkeypatch.setattr("grand.backends._dynamodb.time.sleep", lambda _: None)
    monkeypatch.setattr(
        client,
        "batch_get_item",
        lambda RequestItems: {"Responses": {}, "UnprocessedKeys": RequestItems},
    )
    write = Mock()
    monkeypatch.setattr(client, "transact_write_items", write)
    with pytest.raises(RuntimeError, match="all requested graph keys"):
        dynamodb.ingest_from_edgelist_dataframe(
            pd.DataFrame({"src": ["u"], "dst": ["v"]}), "src", "dst"
        )
    write.assert_not_called()


def test_ingest_does_not_overwrite_a_concurrently_created_node(dynamodb, monkeypatch):
    client = dynamodb._client
    write = client.transact_write_items

    def concurrent_insert(**kwargs):
        dynamodb.add_node("u", {"type": "cell"})
        return write(**kwargs)

    monkeypatch.setattr(client, "transact_write_items", concurrent_insert)
    edges = pd.DataFrame({"src": ["u"], "dst": ["v"]})
    with pytest.raises(client.exceptions.TransactionCanceledException):
        dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert dynamodb.get_node_by_id("u") == {"type": "cell"}
    assert not dynamodb.has_node("v")
    assert not dynamodb.all_edges_as_iterable()


def test_ingest_can_resume_after_an_interrupted_batch(dynamodb, monkeypatch):
    edges = pd.DataFrame({"src": range(100), "dst": range(1, 101)})
    cached = InMemoryCachedBackend(dynamodb, maxsize=10, ttl=60)
    assert not cached.all_edges_as_iterable()
    client = dynamodb._client
    write = client.transact_write_items
    calls = 0

    def interrupt(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("interrupted")
        return write(**kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(client, "transact_write_items", interrupt)
        with pytest.raises(RuntimeError, match="interrupted"):
            cached.ingest_from_edgelist_dataframe(edges, "src", "dst")

    stored = dynamodb.all_edges_as_iterable()
    assert 1 < len(stored) < len(edges)
    assert set(cached.all_edges_as_iterable()) == set(stored)
    assert set(dynamodb.all_nodes_as_iterable()) == {n for pair in stored for n in pair}

    dynamodb.add_node("0", {"type": "cell"})
    dynamodb.add_edge("0", "1", {"weight": 2})
    dynamodb.ingest_from_edgelist_dataframe(edges, "src", "dst")
    assert len(dynamodb.all_edges_as_iterable()) == 100
    assert dynamodb.get_node_by_id("0") == {"type": "cell"}
    assert dynamodb.get_edge_by_id("0", "1") == {"weight": 2}


def test_ingest_empty_dataframe(backend):
    edgelist = pd.DataFrame(columns=["source", "target"])
    result = backend.ingest_from_edgelist_dataframe(edgelist, "source", "target")
    assert result["node_count"] == 0
    assert result["edge_count"] == 0


@pytest.mark.parametrize("u,v", [("A", "B"), ("B", "A")])
@pytest.mark.parametrize("batch", [False, True])
def test_undirected_edge_keeps_first_orientation_after_reopen(dynamodb, u, v, batch):
    dynamodb.add_edge(u, v, {"weight": 3, "keep": True})
    graph = DynamoDBBackend(dynamodb_url=None, primary_key="key")
    if batch:
        edges = pd.DataFrame({"s": [v], "t": [u], "weight": [7]})
        graph.ingest_from_edgelist_dataframe(edges, "s", "t")
    else:
        graph.add_edge(v, u, {"weight": 7})

    attrs = {"weight": 7, "keep": True}
    assert graph.all_edges_as_iterable() == [(u, v)]
    assert graph._edge_table.scan()["Items"] == [
        {"key": edge_identity("A", "B"), "Source": u, "Target": v, **attrs}
    ]
    for a, b in ((u, v), (v, u)):
        assert graph.get_edge_by_id(a, b) == attrs
        assert graph.get_node_neighbors(a, True) == {b: attrs}
        assert list(graph.get_node_predecessors(a)) == [b]
        assert graph.degree(a) == 1
    assert graph.degrees() == {u: 1, v: 1}
    assert dict(Graph(backend=graph).nx.degree(weight="weight")) == {u: 7, v: 7}


def test_reverse_rows_fold_in_one_batch_and_across_batches(dynamodb):
    rows = [("foo", "bar"), ("bar", "foo")]
    rows.extend(("foo", str(i)) for i in range(50))
    rows.append(("bar", "foo"))
    edges = pd.DataFrame(rows, columns=["s", "t"])
    edges["weight"] = range(len(rows))
    result = dynamodb.ingest_from_edgelist_dataframe(edges, "s", "t")
    assert result["edge_count"] == len(rows)
    assert result["node_count"] == 52
    assert len(dynamodb.all_edges_as_iterable()) == 51
    assert ("foo", "bar") in dynamodb.all_edges_as_iterable()
    assert dynamodb.get_edge_by_id("bar", "foo") == {"weight": len(rows) - 1}


def test_undirected_pairs_use_text_ids_and_deduplicate_loops(dynamodb):
    dynamodb.add_edge(2, "10", {"keep": True})
    edges = pd.DataFrame({"s": [10, 2, "2"], "t": ["2", "2", 2], "n": [3, 4, 5]})
    dynamodb.ingest_from_edgelist_dataframe(edges, "s", "t")
    assert set(dynamodb.all_edges_as_iterable()) == {("2", "10"), ("2", "2")}
    assert dynamodb.get_edge_by_id("10", 2) == {"keep": True, "n": 3}
    assert dynamodb.get_edge_by_id(2, 2) == {"n": 5}
    assert sorted(dynamodb.get_node_neighbors(2)) == ["10", "2"]
    assert dynamodb.degrees([2, "2", 10]) == {2: 2, "2": 2, 10: 1}
    assert dynamodb.degree(2) == 2


def test_directed_reciprocals_stay_separate(dynamodb):
    dynamodb._directed = True
    dynamodb.add_edge("B", "A", {"keep": True, "weight": 3})
    edges = pd.DataFrame({"s": ["A", "B"], "t": ["B", "A"], "weight": [7, 9]})
    dynamodb.ingest_from_edgelist_dataframe(edges, "s", "t")
    assert set(dynamodb.all_edges_as_iterable()) == {("A", "B"), ("B", "A")}
    assert dynamodb.get_edge_by_id("A", "B") == {"weight": 7}
    assert dynamodb.get_edge_by_id("B", "A") == {"weight": 9, "keep": True}
    assert dynamodb.degrees() == {"A": 2, "B": 2}


@pytest.mark.parametrize("key", [edge_identity("B", "A"), "__B__A"])
def test_undirected_updates_preserve_an_older_reverse_id(dynamodb, key):
    old = {"key": key, "Source": "B", "Target": "A", "keep": True}
    dynamodb._edge_table.put_item(Item=old)
    assert dynamodb.get_edge_by_id("A", "B") == {"keep": True}
    dynamodb.add_edge("A", "B", {"weight": 3})
    edges = pd.DataFrame({"s": ["A"], "t": ["B"], "kind": ["new"]})
    dynamodb.ingest_from_edgelist_dataframe(edges, "s", "t")
    assert dynamodb._edge_table.scan()["Items"] == [{**old, "weight": 3, "kind": "new"}]


@pytest.mark.parametrize("reverse_id", [edge_identity("B", "A"), "__B__A"])
def test_opposite_records_require_reconciliation(dynamodb, reverse_id):
    dynamodb.add_edge("A", "B", {"weight": 3})
    dynamodb._edge_table.put_item(
        Item={"key": reverse_id, "Source": "B", "Target": "A", "weight": 7}
    )
    before = dynamodb._edge_table.scan()["Items"]
    for read in (
        lambda: dynamodb.get_edge_by_id("B", "A"),
        lambda: dynamodb.get_node_neighbors("A", True),
        lambda: dynamodb.get_node_predecessors("B"),
        dynamodb.all_edges_as_iterable,
        dynamodb.degrees,
    ):
        with pytest.raises(ValueError, match="Multiple edges.*A.*B.*Reconcile") as exc:
            read()
        assert reverse_id in str(exc.value)
        assert edge_identity("A", "B") in str(exc.value)
    with pytest.raises(ValueError, match="Reconcile"):
        dynamodb.add_edge("A", "B", {"weight": 11})
    with pytest.raises(ValueError, match="Reconcile"):
        dynamodb.ingest_from_edgelist_dataframe(
            pd.DataFrame({"s": ["C", "B"], "t": ["D", "A"]}), "s", "t"
        )
    assert not dynamodb.has_node("C")
    assert dynamodb._edge_table.scan()["Items"] == before


def test_concurrent_reverse_first_write_keeps_the_winning_order(dynamodb, monkeypatch):
    update = dynamodb._edge_table.update_item

    def another_writer(**kwargs):
        edges = pd.DataFrame({"s": ["B"], "t": ["A"], "keep": [True]})
        dynamodb.ingest_from_edgelist_dataframe(edges, "s", "t")
        return update(**kwargs)

    monkeypatch.setattr(dynamodb._edge_table, "update_item", another_writer)
    dynamodb.add_edge("A", "B", {"weight": 7})
    assert dynamodb.all_edges_as_iterable() == [("B", "A")]
    assert dynamodb.get_edge_by_id("A", "B") == {"weight": 7, "keep": True}
