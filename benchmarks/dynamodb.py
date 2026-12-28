"""Run with DynamoDB Local on port 8000 and pytest-codspeed installed.

DYNAMODB_LOCAL_PORT=8000 python -m pytest benchmarks/dynamodb.py --codspeed
"""

import os
from uuid import uuid4

import pandas as pd
import pytest

from grand.backends import DynamoDBBackend


@pytest.fixture
def new_graph(monkeypatch, request):
    port = int(os.environ["DYNAMODB_LOCAL_PORT"])
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    def create(*, directed=True):
        prefix = f"grand_bench_{uuid4().hex}"
        graph = DynamoDBBackend(
            directed=directed,
            dynamodb_url=f"http://127.0.0.1:{port}",
            aws_access_key_id="local",
            aws_secret_access_key="local",
            node_table_name=f"{prefix}_nodes",
            edge_table_name=f"{prefix}_edges",
        )
        request.addfinalizer(lambda: graph.teardown(yes_i_am_sure=True))
        return graph

    return create


@pytest.fixture
def edgelist():
    return pd.DataFrame(
        {
            "source": "hub",
            "target": [str(i) for i in range(500)],
            "weight": range(500),
        }
    )


@pytest.mark.parametrize("existing", [False, True], ids=["fresh", "reimport"])
def test_dynamodb_ingest(benchmark, new_graph, edgelist, existing):
    # Start each round from the same state, including the warmup rounds.
    def setup():
        graph = new_graph()
        if existing:
            graph.ingest_from_edgelist_dataframe(
                edgelist.assign(weight=-1), "source", "target"
            )
        return (graph,), {}

    def ingest(graph):
        graph.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    def check(graph):
        assert graph.get_edge_count() == len(edgelist)
        last = edgelist.iloc[-1]
        edge = graph.get_edge_by_id(last.source, last.target)
        assert edge["weight"] == int(last.weight)

    benchmark.pedantic(ingest, setup=setup, teardown=check, warmup_rounds=2, rounds=10)


def test_dynamodb_high_degree_neighbors(benchmark, new_graph, edgelist):
    graph = new_graph()
    graph.ingest_from_edgelist_dataframe(edgelist, "source", "target")
    neighbors = benchmark.pedantic(
        lambda: list(graph.get_node_neighbors("hub")), warmup_rounds=10, rounds=100
    )
    assert sorted(neighbors) == sorted(edgelist["target"])


def test_dynamodb_add_edges_from_hub(benchmark, new_graph):
    def setup():
        return (new_graph(),), {}

    def insert(graph):
        for i in range(50):
            graph.add_edge("hub", str(i), {"weight": i})

    def check(graph):
        assert graph.get_edge_count() == 50
        assert graph.get_edge_by_id("hub", "49")["weight"] == 49

    benchmark.pedantic(insert, setup=setup, teardown=check, warmup_rounds=2, rounds=10)


@pytest.mark.parametrize("reverse", [False, True], ids=["fresh", "reverse"])
def test_dynamodb_undirected_ingest(benchmark, new_graph, edgelist, reverse):
    def setup():
        graph = new_graph(directed=False)
        if reverse:
            graph.ingest_from_edgelist_dataframe(
                edgelist.assign(weight=-1, keep=True), "target", "source"
            )
        return (graph,), {}

    def ingest(graph):
        graph.ingest_from_edgelist_dataframe(edgelist, "source", "target")

    def check(graph):
        assert graph.get_edge_count() == len(edgelist)
        last = edgelist.iloc[-1]
        edge = graph.get_edge_by_id(last.target, last.source)
        assert edge["weight"] == int(last.weight)
        if reverse:
            assert edge["keep"] is True

    benchmark.pedantic(ingest, setup=setup, teardown=check, warmup_rounds=2, rounds=10)
