# Implementation Notes

<!-- A series of collapsible markdown accordions, using <details> and <summary> -->

<h2>Adding nodes is an upsert operation.</h2>

When you call the `add_node` operation on a grand `backend` object, it will check to see if the node already exists in the database. If it does, it will update the node with the new data. If it does not, it will insert the node into the database. Note that there is no difference visible to the user between these two operations.

If you (as the end-user of this library) want to know whether a node is already present in the graph, you can use the `has_node` operation.

Alternatively, you can call the `add_node` operation with the `upsert` flag set to False.

## Node IDs in SQL and DynamoDB

`SQLBackend` and `DynamoDBBackend` store node IDs as text, using `str(node)`. This means `1` and `"1"` are the same node, while `2` and `2.0` are different nodes. You can pass either form when you look up a node, an edge or a degree. Node lists, edge lists and neighbors always come back as text.

-   **Paths:** NetworkX compares the IDs you pass with the text IDs it gets back, so use text for both ends of a path. After `add_edge(12, 13)` on a directed graph, `nx.has_path(G.nx, "12", "13")` is `True` but `nx.has_path(G.nx, 12, 13)` is `False`.
-   **`float32` columns:** SQL DataFrame imports convert these to Python floats first, so `1.2` is stored as `"1.2000000476837158"`. Look it up with `float(np.float32(1.2))`, or convert the column to text before you import it. Older versions stored the nodes, but not the edges, as `"1.2"`. Importing the same data again updates those edges and adds the missing nodes, but leaves the old nodes in place.
