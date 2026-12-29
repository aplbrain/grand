"""Run from the checkout with python -m examples.profiling (requires grand-graph[sql])."""

from statistics import median
from time import perf_counter

import pandas as pd

from grand import DiGraph
from grand.backends import DataFrameBackend, InMemoryCachedBackend, SQLBackend


def compare_degrees(graph):
    nodes = tuple(graph.nx)
    with graph.profile() as points:
        by_node = {node: graph.nx.degree(node) for node in nodes}
    with graph.profile() as bulk:
        together = dict(graph.nx.degree())
    assert by_node == together
    print(f"\n{type(graph.backend).__name__}, {len(nodes)} nodes")
    print(points.summary())
    print(bulk.summary())


def read_edges(graph):
    return list(graph.nx.edges(data=True))


def compare_node_reads(graph):
    with graph.profile() as nx:
        nodes = list(graph.nx.nodes(data=True))
    with graph.profile() as igraph:
        records = graph.igraph.vs
    assert dict(nodes) == dict(records)
    print(f"\nReading attributes for {len(nodes)} nodes")
    print(nx.summary())
    print(igraph.summary())


def compare_cache(sql):
    direct = DiGraph(sql)
    cached = DiGraph(InMemoryCachedBackend(sql, cache_type="LRUCache"))
    with cached.profile() as cold:
        expected = read_edges(cached)
    with cached.profile() as warm:
        repeated = read_edges(cached)
    assert repeated == expected
    print(f"\nCold cache, {len(expected)} edges")
    print(cold.summary())
    print("\nWarm cache")
    print(warm.summary())

    # Check timings independently, with profiling off. Alternate which goes first.
    assert read_edges(direct) == expected
    samples = {"direct": [], "cached": []}
    paths = [("direct", direct), ("cached", cached)]
    for _ in range(11):
        paths.reverse()
        for name, graph in paths:
            start = perf_counter()
            result = read_edges(graph)
            samples[name].append((perf_counter() - start) * 1000)
            assert result == expected
            del result
    for name, values in samples.items():
        print(f"{name} median without profiling  {median(values):.2f} ms")


def main():
    edges = pd.DataFrame(
        {"Source": "hub", "Target": [str(i) for i in range(500)], "weight": range(500)}
    )
    compare_degrees(DiGraph(DataFrameBackend(directed=True, edge_df=edges)))
    with SQLBackend(directed=True, db_url="sqlite:///:memory:") as sql:
        sql.ingest_from_edgelist_dataframe(edges, "Source", "Target")
        graph = DiGraph(sql)
        compare_degrees(graph)
        compare_node_reads(graph)
        sql.add_edges_from(("hub", str(i), {"weight": i}) for i in range(500, 5000))
        compare_cache(sql)


if __name__ == "__main__":
    main()
