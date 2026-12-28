# Implementation Notes

<!-- A series of collapsible markdown accordions, using <details> and <summary> -->

<h2>Adding nodes is an upsert operation.</h2>

When you call the `add_node` operation on a grand `backend` object, it will check to see if the node already exists in the database. If it does, it will update the node with the new data. If it does not, it will insert the node into the database. Note that there is no difference visible to the user between these two operations.

If you (as the end-user of this library) want to know whether a node is already present in the graph, you can use the `has_node` operation.

Alternatively, you can call the `add_node` operation with the `upsert` flag set to False.

## Node IDs in SQL and DynamoDB

`SQLBackend` and `DynamoDBBackend` store node IDs as text, using `str(node)`. This means `1` and `"1"` name the same node, while `2` and `2.0` name different nodes. You can use integers or their string equivalents for node and edge lookups. Node lists, edge lists and neighbors return IDs as text in new tables. [Older SQL tables](SQL-upgrades.md) can still return integers or bytes.

**Use text IDs at both ends of a NetworkX path.** NetworkX compares the IDs you pass with the text IDs it gets back. On a directed graph with just one edge added by `G.nx.add_edge(12, 13)`, `nx.has_path(G.nx, "12", "13")` returns `True` but `nx.has_path(G.nx, 12, 13)` returns `False`.

Grand shows a `UserWarning` the first time you use an integer ID through `G.nx`, once per graph. Bulk writes (`add_nodes_from`, `add_edges_from` and DataFrame imports) and direct backend calls don't warn. If an older SQL table returns integers, iterating over edges can also trigger the warning. Use the IDs that `G.nx.nodes` returns for that graph.

**SQL imports of `float32` IDs** convert the values to Python floats first, so `1.2` is stored as `"1.2000000476837158"`. Look it up with `float(np.float32(1.2))`, or convert the column to text before your first import. Older versions could store the node as `"1.2"` and its edge endpoint as `"1.2000000476837158"`. Reimporting updates those edges and adds the missing nodes. It leaves the old nodes and their metadata in place.

## Removing nodes and edges

On the default `NetworkXBackend`, `G.nx` supports `remove_node`, `remove_nodes_from`, `remove_edge`, `remove_edges_from`, `clear_edges` and `clear`, with or without a cache. `SQLBackend` and `GremlinBackend` support only `remove_node` and `remove_nodes_from`. Anything else raises `NotImplementedError` and leaves the graph as it was.

Backends can add support by defining a method with the same name.
