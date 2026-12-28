from unittest.mock import Mock

import pytest

moto = pytest.importorskip("moto")
import boto3  # noqa: E402

from ._dynamodb import DynamoDBBackend  # noqa: E402


@pytest.fixture
def legacy(monkeypatch):
    # v0.7.0 had only a string partition key, even on the edge table.
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with moto.mock_aws():
        resource = boto3.resource("dynamodb")
        for name in ("grand_Nodes", "grand_Edges"):
            resource.create_table(
                TableName=name,
                KeySchema=[{"AttributeName": "ID", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "ID", "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )
        nodes = resource.Table("grand_Nodes")
        nodes.put_item(Item={"ID": "A", "name": "Alice"})
        nodes.put_item(Item={"ID": "B"})
        edges = resource.Table("grand_Edges")
        edges.put_item(Item={"ID": "__A__B", "Source": "A", "Target": "B", "weight": 4})
        yield edges


def open_graph():
    return DynamoDBBackend(dynamodb_url=None, directed=True)


def test_upgrade_and_reopen(legacy):
    calls = []
    boto3.DEFAULT_SESSION.events.register(
        "before-call.dynamodb", lambda model, **kw: calls.append(model.name)
    )
    with pytest.warns(RuntimeWarning, match="grand_Edges.*grand_Source.*grand_Target"):
        graph = open_graph()
    assert calls == ["DescribeTable", "DescribeTable"]
    with pytest.raises(RuntimeError, match="upgrade_edge_indexes"):
        graph.get_node_neighbors("A")
    with pytest.raises(RuntimeError, match="grand_Source"):
        graph.add_edge("A", "C", {})
    assert not graph.has_node("C")
    assert "Query" not in calls
    assert "Scan" not in calls

    graph.upgrade_edge_indexes()
    assert calls.count("UpdateTable") == 2
    assert calls.count("Scan") == 1
    # The schema is checked only on open.
    with pytest.raises(RuntimeError, match="reopen"):
        graph.get_node_predecessors("B")

    graph = open_graph()
    calls.clear()
    assert graph.get_node_neighbors("A", include_metadata=True) == {"B": {"weight": 4}}
    assert list(graph.get_node_predecessors("B")) == ["A"]
    assert calls == ["Query", "Query"]
    graph.add_edge("A", "B", {"kind": "old"})
    assert legacy.scan()["Items"] == [
        {"ID": "__A__B", "Source": "A", "Target": "B", "weight": 4, "kind": "old"}
    ]
    graph.add_edge("A", "C", {"kind": "new"})
    graph.upgrade_edge_indexes()
    assert "UpdateTable" not in calls
    reopened = open_graph()
    assert reopened.get_node_by_id("A") == {"name": "Alice"}
    assert reopened.get_edge_by_id("A", "B") == {"weight": 4, "kind": "old"}
    assert set(reopened.get_node_neighbors("A")) == {"B", "C"}


def test_resume_after_one_index(legacy, monkeypatch):
    with pytest.warns(RuntimeWarning):
        graph = open_graph()
    update = graph._client.update_table

    def interrupt(**kwargs):
        update(**kwargs)
        raise TimeoutError("lost response")

    monkeypatch.setattr(graph._client, "update_table", interrupt)
    with pytest.raises(TimeoutError, match="lost response"):
        graph.upgrade_edge_indexes()
    with pytest.warns(RuntimeWarning, match="grand_Target is MISSING"):
        graph = open_graph()
    assert list(graph.get_node_neighbors("A")) == ["B"]
    with pytest.raises(RuntimeError, match="grand_Target"):
        graph.get_node_predecessors("B")
    graph.upgrade_edge_indexes()
    assert list(open_graph().get_node_predecessors("B")) == ["A"]


@pytest.mark.parametrize("value", [None, {"S": ""}, {"N": "3"}, {"S": "é" * 1025}])
def test_preflight_checks_later_pages_before_creating_either_index(
    legacy, value, monkeypatch
):
    with pytest.warns(RuntimeWarning):
        graph = open_graph()
    item = {"ID": {"S": "__A__C"}, "Source": {"S": "A"}}
    if value is not None:
        item["Target"] = value
    scan = Mock(
        side_effect=[
            {"Items": [], "LastEvaluatedKey": {"ID": {"S": "__A__B"}}},
            {"Items": [item]},
        ]
    )
    monkeypatch.setattr(graph._client, "scan", scan)
    with pytest.raises(ValueError, match="Target.*__A__C"):
        graph.upgrade_edge_indexes()
    assert scan.call_args.kwargs["ExclusiveStartKey"] == {"ID": {"S": "__A__B"}}
    assert not legacy.global_secondary_indexes


def test_wait_for_backfill_after_a_long_scan_and_stale_descriptions(
    legacy, monkeypatch
):
    with pytest.warns(RuntimeWarning):
        graph = open_graph()
    client = graph._client
    describe = client.describe_table
    original = describe(TableName=legacy.name)
    states = iter(["stale", "CREATING", "UPDATING", "ACTIVE"])

    def describe_during_build(**kwargs):
        result = describe(**kwargs)
        table = result["Table"]
        indexes = table.get("GlobalSecondaryIndexes", [])
        if len(indexes) == 1:
            state = next(states)
            if state == "stale":
                return original
            indexes[0]["IndexStatus"] = state
        return result

    clock = Mock()
    clock.monotonic.return_value = 0
    scan = client.scan

    def slow_scan(**kwargs):
        clock.monotonic.return_value = 1000
        return scan(**kwargs)

    monkeypatch.setattr(client, "scan", slow_scan)
    monkeypatch.setattr(client, "describe_table", describe_during_build)
    monkeypatch.setattr("grand.backends._dynamodb_indexes.time", clock)
    graph.upgrade_edge_indexes(timeout=900)
    assert clock.sleep.call_count == 3
    assert list(open_graph().get_node_predecessors("B")) == ["A"]


@pytest.mark.parametrize("problem", ["wrong key", "projection", "type", "CREATING"])
def test_unusable_index_is_never_queried_or_replaced(legacy, monkeypatch, problem):
    client = boto3.client("dynamodb")
    table = client.describe_table(TableName=legacy.name)["Table"]
    table["AttributeDefinitions"].append(
        {"AttributeName": "Target", "AttributeType": "N" if problem == "type" else "S"}
    )
    index = {
        "IndexName": "grand_Target",
        "KeySchema": [
            {
                "AttributeName": "ID" if problem == "wrong key" else "Target",
                "KeyType": "HASH",
            }
        ],
        "Projection": {
            "ProjectionType": "KEYS_ONLY" if problem == "projection" else "ALL"
        },
        "IndexStatus": "CREATING" if problem == "CREATING" else "ACTIVE",
    }
    table["GlobalSecondaryIndexes"] = [index]
    monkeypatch.setattr(client, "describe_table", Mock(return_value={"Table": table}))
    monkeypatch.setattr(boto3, "client", lambda *args, **kwargs: client)
    update = Mock()
    monkeypatch.setattr(client, "update_table", update)
    with pytest.warns(RuntimeWarning, match="grand_Target"):
        graph = open_graph()
    with pytest.raises(RuntimeError, match="grand_Target"):
        graph.get_node_predecessors("B")
    error = TimeoutError if problem == "CREATING" else ValueError
    with pytest.raises(error, match="grand_Target"):
        graph.upgrade_edge_indexes(timeout=0)
    update.assert_not_called()


def test_preserve_other_indexes_and_shared_key_definitions(legacy):
    legacy.meta.client.update_table(
        TableName=legacy.name,
        AttributeDefinitions=[
            {"AttributeName": "ID", "AttributeType": "S"},
            {"AttributeName": "Source", "AttributeType": "S"},
        ],
        GlobalSecondaryIndexUpdates=[
            {
                "Create": {
                    "IndexName": "custom_source",
                    "KeySchema": [{"AttributeName": "Source", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                }
            }
        ],
    )
    with pytest.warns(RuntimeWarning):
        graph = open_graph()
    graph.upgrade_edge_indexes()
    legacy.reload()
    assert {i["IndexName"] for i in legacy.global_secondary_indexes} == {
        "custom_source",
        "grand_Source",
        "grand_Target",
    }
    assert sorted(a["AttributeName"] for a in legacy.attribute_definitions) == [
        "ID",
        "Source",
        "Target",
    ]


def test_do_not_guess_keys_or_capacity(legacy, monkeypatch):
    with pytest.raises(ValueError, match="primary_key"):
        DynamoDBBackend(dynamodb_url=None, primary_key="other_key")
    with pytest.warns(RuntimeWarning):
        graph = open_graph()
    client = graph._client
    table = client.describe_table(TableName=legacy.name)["Table"]
    table.pop("BillingModeSummary")
    monkeypatch.setattr(client, "describe_table", Mock(return_value={"Table": table}))
    with pytest.raises(ValueError, match="capacity"):
        graph.upgrade_edge_indexes()
    assert not legacy.global_secondary_indexes
