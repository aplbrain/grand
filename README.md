<div align=center><img src="docs/grand.png" width=400 /></div>

<div align=center><a href="https://pypi.org/project/grand-graph/"><img src="https://img.shields.io/pypi/v/grand-graph?style=for-the-badge" /></a> <a href="https://app.codecov.io/gh/aplbrain/grand"><img alt="Codecov" src="https://img.shields.io/codecov/c/github/aplbrain/grand?style=for-the-badge"></a></div>

<!--  <a href="https://github.com/aplbrain/grand/actions/workflows/python-package.yml"><img alt="GitHub Workflow Status (with branch)" src="https://img.shields.io/github/actions/workflow/status/aplbrain/grand/python-package.yml?style=for-the-badge"></a> -->

<br />

<p align=center>Graph toolkit interoperability and scalability for Python</p>

## Installation

```shell
pip install grand-graph
```

If you have a SQL graph from 0.7 or 0.8, [check its keys and look for duplicate edges before upgrading](docs/SQL-upgrades.md).

If you have a DynamoDB graph from 0.7, [check and build its edge indexes before resuming writes](docs/DynamoDB-upgrades.md).

## Example use-cases

-   Write NetworkX commands to analyze true-serverless graph databases using DynamoDB\*
-   Query a host graph in SQL for subgraph isomorphisms with DotMotif
-   Write iGraph code to construct a graph, and then play with it in Networkit
-   Attach node and edge attributes to Networkit or IGraph graphs

> \* [Neptune is not true-serverless.](docs/What-About-Neptune.md)

## Why it's a big deal

_Grand_ is a Rosetta Stone of graph technologies. A _Grand_ graph has a "Backend," which handles the implementation-details of talking to data on disk (or in the cloud), and an "Dialect", which is your preferred way of talking to a graph.

For example, here's how you make a graph that is persisted in DynamoDB (the "Backend") but that you can talk to as though it's a `networkx.DiGraph` (the "Dialect"):

```python
import grand

G = grand.Graph(backend=grand.DynamoDBBackend())

G.nx.add_node("Jordan", type="Person")
G.nx.add_node("DotMotif", type="Project")

G.nx.add_edge("Jordan", "DotMotif", type="Created")

assert len(G.nx.edges()) == 1
assert len(G.nx.nodes()) == 2
```

It doesn't stop there. If you like the way IGraph handles anonymous node insertion (ugh) but you want to handle the graph using regular NetworkX syntax, use a `IGraphDialect` and then switch to a `NetworkXDialect` halfway through:

```python
import grand

G = grand.Graph()

# Start in igraph:
G.igraph.add_vertices(5)

# A little bit of networkit:
G.networkit.addNode()

# And switch to networkx:
assert len(G.nx.nodes()) == 6

# And back to igraph!
assert len(G.igraph.vs) == 6
```

`G.igraph.add_vertices(n)`, `G.networkit.addNode()` and `G.networkit.addNodes(n)` share an integer ID allocator. On a new graph IDs start at 0. Existing IDs are skipped, so after deletions or named inserts you shouldn't assume the new IDs are consecutive. `addNode()` returns the new ID, `addNodes(n)` returns the last one, and `add_vertices(n)` returns `None`.

SQL and DynamoDB reserve each ID when they insert it. Both store IDs as text, so an existing `"1"` rules out `1`. Serialize writes to in-memory graphs. With Gremlin, use explicit IDs. Grand can't enforce uniqueness on the `__id` property across Gremlin stores, so anonymous insertion raises `NotImplementedError` before writing.

You should be able to use the "dialect" objects the same way you'd use a real graph from the constituent libraries. For example, here is a NetworkX algorithm running on NetworkX graphs alongside Grand graphs:

```python
import grand
import networkx as nx

networkxGraph = nx.Graph()
grandGraph = grand.Graph()
for graph in (networkxGraph, grandGraph.nx):
    graph.add_edge("aa", "bb")
matcher = nx.algorithms.isomorphism.GraphMatcher(networkxGraph, grandGraph.nx)
assert matcher.is_isomorphic()
```

As in NetworkX, `G.nx.degree`, `G.nx.in_degree` and `G.nx.out_degree` are
live views. Use `G.nx.degree[node]` or `G.nx.degree(node)` for one node.
Iterating over `G.nx.degree()` now yields `(node, degree)` pairs. For a
dictionary snapshot, including `.keys()` or key membership, use
`dict(G.nx.degree())`.

Here is an example of using Networkit, a highly performant graph library, and attaching node/edge attributes, which are not supported by the library by default:

```python
import grand
from grand.backends.networkit import NetworkitBackend

G = grand.Graph(backend=NetworkitBackend())

G.nx.add_node("Jordan", type="Person")
G.nx.add_node("Grand", type="Software")
G.nx.add_edge("Jordan", "Grand", weight=1)

print(G.nx.edges(data=True)) # contains attributes, even though graph is stored in networkit
```

### Profiling

Use `graph.profile()` to see which graph operations take time and how much
work reaches the backend. Consume lazy views inside the block.

```python
with graph.profile() as profile:
    degrees = dict(graph.nx.degree())

print(profile.summary())
print(profile.sql.statements, profile.cache.hits)
```

See [profiling examples](docs/Profiling.md) for SQL query budgets, cache
copying costs and DataFrame scans.

### Directed graphs

Use `grand.DiGraph`, or pass `directed=True` to `grand.Graph`, to create a directed graph. An existing backend keeps the direction it was created with, so create it with `directed=True` before passing it to `DiGraph`:

```python
import grand
from grand.backends import NetworkXBackend

G = grand.DiGraph(backend=NetworkXBackend(directed=True))
```

Grand raises a `ValueError` if you ask for a direction that the backend doesn't have. Without a `directed` argument, `grand.Graph(backend=backend)` accepts either kind. Gremlin graphs are always directed, so `GremlinBackend` rejects `directed=False`.

### Undirected edges in DynamoDB

In an undirected graph, adding B–A after A–B updates the same edge. Grand keeps the original endpoint order and any attributes you leave out. It checks both orders of the current and legacy keys, so an undirected import can read up to four keys per edge.

Use the same `directed` setting for everyone sharing a pair of tables and upgrade all writers together. Older writers can still create a second edge in reverse. If you already have both orientations, Grand reports the two record IDs. Back up both rows and reconcile their attributes before keeping one. If a current and a legacy ID have the same endpoint order, Grand uses the current row and leaves the legacy copy alone.

### DynamoDB counts

`get_node_count()` and `get_edge_count()` return DynamoDB's table estimates, which can lag writes. This also applies to the counts exposed through the dialects. Grand never uses these estimates to allocate IDs.

`backend.get_node_count(exact=True)` scans the entire node table with strongly consistent reads. Pause writers if you need a stable count. The pages don't form an atomic snapshot. The edge estimate includes any legacy copies. To count the edges Grand sees, `len(backend.all_edges_as_iterable())` scans the edge table.

### Gremlin teardown

If you share a Gremlin datastore, pass a unique `graph_id` when you create the backend. Grand uses TinkerPop's `PartitionStrategy` to tag new vertices and edges. Reuse the same ID to reopen the graph. Existing untagged data stays outside it.

Grand labels vertices in a scoped graph `__node`. It ignores tagged vertices with other labels, including vertices created by development versions that set `graph_id` without setting the label. A graph created with those versions may appear empty when reopened. Reserve the combination of the `__node` label and the `__grand_graph_id` property for Grand, since Grand treats those vertices as its own.

```python
from grand.backends._gremlin import GremlinBackend

backend = GremlinBackend(g, graph_id="experiment-42")
backend.teardown(yes_i_am_sure=True)
```

Use a traversal source `g` that can see **all** incident edges. Dropping a vertex also removes its edges, so Grand refuses teardown if it finds a connection outside the graph. It cannot detect edges that `g` hides. Calling `teardown()` without confirmation does nothing. A backend created without a `graph_id` ignores data tagged by scoped graphs and cannot tear down a graph.

## Current Support

<table><tr>
<th>✅ = Fully Implemented</th>
<th>🤔 = In Progress</th>
<th>🔴 = Unsupported</th>
</tr></table>

| Dialect            | Description & Notes      | Status |
| ------------------ | ------------------------ | ------ |
| `IGraphDialect`    | Python-IGraph interface  | ✅     |
| `NetworkXDialect`  | NetworkX-like interface  | ✅     |
| `NetworkitDialect` | Networkit-like interface | ✅     |

| Backend            | Description & Notes          | Status |
| ------------------ | ---------------------------- | ------ |
| `DataFrameBackend` | Stored in pandas-like tables | ✅     |
| `DynamoDBBackend`  | Edge/node tables in DynamoDB | ✅     |
| `GremlinBackend`   | For Gremlin datastores       | ✅     |
| `IGraphBackend`    | An IGraph graph, in memory   | ✅     |
| `NetworkitBackend` | A Networkit graph, in memory | ✅     |
| `NetworkXBackend`  | A NetworkX graph, in memory  | ✅     |
| `SQLBackend`       | Two SQL-queryable tables     | ✅     |

You can read more about usage and learn about backends and dialects in [the wiki](https://github.com/aplbrain/grand/wiki).

## Citing

If this tool is helpful to your research, please consider citing it with:

```bibtex
# https://doi.org/10.1038/s41598-021-91025-5
@article{Matelsky_Motifs_2021,
    title={{DotMotif: an open-source tool for connectome subgraph isomorphism search and graph queries}},
    volume={11},
    ISSN={2045-2322},
    url={http://dx.doi.org/10.1038/s41598-021-91025-5},
    DOI={10.1038/s41598-021-91025-5},
    number={1},
    journal={Scientific Reports},
    publisher={Springer Science and Business Media LLC},
    author={Matelsky, Jordan K. and Reilly, Elizabeth P. and Johnson, Erik C. and Stiso, Jennifer and Bassett, Danielle S. and Wester, Brock A. and Gray-Roncal, William},
    year={2021},
    month={Jun}
}
```

---

<p align=center><b>Made with 💙 at <a href="https://jhuapl.edu"><img alt="JHU APL" src="https://user-images.githubusercontent.com/693511/116814564-9b268800-ab27-11eb-98bb-dfddb2e405a1.png" height="23px" /></a></b></p>
