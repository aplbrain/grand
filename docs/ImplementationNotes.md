# Implementation Notes

<!-- A series of collapsible markdown accordions, using <details> and <summary> -->

<h2>Adding nodes is an upsert operation.</h2>

When you call the `add_node` operation on a grand `backend` object, it will check to see if the node already exists in the database. If it does, it will update the node with the new data. If it does not, it will insert the node into the database. Note that there is no difference visible to the user between these two operations.

If you (as the end-user of this library) want to know whether a node is already present in the graph, you can use the `has_node` operation.

Alternatively, you can call the `add_node` operation with the `upsert` flag set to False.

## Editing attributes through NetworkX

Use item assignment or `update` to change attributes on existing nodes and
edges. NetworkX's `set_node_attributes` and `set_edge_attributes` use the
same path and ignore missing nodes and edges.

```python
G.nx.nodes["A"]["color"] = "blue"
G.nx["A"]["B"].update(weight=25)
```

These edits work with NetworkX, SQL, DataFrame, igraph and NetworKit,
including through `InMemoryCachedBackend`. NetworKit requires a store with
the original `DictMetadataStore` node and edge getters. The normal cache
invalidation setting applies. [Reconcile non-text SQL edge
endpoints](SQL-upgrades.md) before editing their attributes. DynamoDB,
Gremlin and backends without attribute update support raise
`NotImplementedError` on writes.

When a backend returns copies, the attribute dictionary is a snapshot.
Top-level edits write just the supplied fields. Fetch the dictionary again
to see changes made elsewhere. To change a nested value, assign the updated
value back to the top-level key. Deleting attributes from snapshots is
unsupported. Use `data.copy()` for a detached, shallow copy.

`G.nx.graph` holds graph attributes. With the NetworkX backend this is the
underlying graph's dictionary, even through a cache. Other backends keep
these attributes on this Grand graph only. Reopening a database starts
with a new graph dictionary.

## Node IDs in SQL and DynamoDB

`SQLBackend` and `DynamoDBBackend` store node IDs as text, using `str(node)`. This means `1` and `"1"` name the same node, while `2` and `2.0` name different nodes. You can use integers or their string equivalents for node and edge lookups. Node lists, edge lists and neighbors return IDs as text in new tables. [Older SQL tables](SQL-upgrades.md) can still return integers or bytes.

**Use text IDs at both ends of a NetworkX path.** NetworkX compares the IDs you pass with the text IDs it gets back. On a directed graph with just one edge added by `G.nx.add_edge(12, 13)`, `nx.has_path(G.nx, "12", "13")` returns `True` but `nx.has_path(G.nx, 12, 13)` returns `False`.

Grand shows a `UserWarning` the first time you use an integer ID through `G.nx`, once per graph. Bulk writes (`add_nodes_from`, `add_edges_from` and DataFrame imports) and direct backend calls don't warn. If an older SQL table returns integers, iterating over edges can also trigger the warning. Use the IDs that `G.nx.nodes` returns for that graph.

**SQL imports of `float32` IDs** convert the values to Python floats first, so `1.2` is stored as `"1.2000000476837158"`. Look it up with `float(np.float32(1.2))`, or convert the column to text before your first import. Older versions could store the node as `"1.2"` and its edge endpoint as `"1.2000000476837158"`. Reimporting updates those edges and adds the missing nodes. It leaves the old nodes and their metadata in place.

## Removing nodes and edges

On the default `NetworkXBackend`, `G.nx` supports `remove_node`, `remove_nodes_from`, `remove_edge`, `remove_edges_from`, `clear_edges` and `clear`, with or without a cache. `SQLBackend` and `GremlinBackend` support only `remove_node` and `remove_nodes_from`. Anything else raises `NotImplementedError` and leaves the graph as it was.

Backends can add support by defining a method with the same name.

## Missing edge attributes

Edges don't need to have the same attributes. If you add `A–B` with `weight=3` and `A–C` without a weight, `A–C` has no `weight` key, and NetworkX uses its default weight of 1. If you write `None` or `NaN` yourself, Grand keeps it.

**Nulls in a DataFrame you import are kept as values.** A table can't show whether an empty cell means "no weight" or a null weight, so Grand leaves it alone, as `nx.from_pandas_edgelist` does. An empty weight can make weighted results `NaN`. To count those edges as 1, use `edges["weight"] = edges["weight"].fillna(1)` before importing.
