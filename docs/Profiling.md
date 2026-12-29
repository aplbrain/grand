# Profiling graph operations

Use `with graph.profile() as p` on a Grand graph. Keep using the same dialect
and backend inside the block. Profiling leaves the backend object in place,
including any caches and optimizations selected by backend type.

## Find repeated queries

```python
import grand
from grand.backends import SQLBackend

with SQLBackend(directed=True, db_url="sqlite:///:memory:") as store:
    graph = grand.DiGraph(store)
    G = graph.nx
    G.add_edges_from(("hub", str(i), {"weight": i}) for i in range(500))
    nodes = tuple(G)

    with graph.profile() as points:
        degrees = {n: G.degree(n) for n in nodes}
    with graph.profile() as bulk:
        together = dict(G.degree())

    assert degrees == together
    print(points.summary())
    print(bulk.summary())
    assert bulk.sql.statements <= 3
```

The directed SQLite example makes three queries per point lookup, one for
membership and one for each direction. The bulk view reads the node IDs and
two grouped counts in three queries total.

Consume lazy views inside the block. The edge and degree iterators only charge
time while advancing. Python may also ask for a length hint. On a full SQL
edge view, `list(G.edges(data=True))` records one query under `nx.edges.len`
and two under `nx.edges.iter`.

## Separate cold and warm reads

```python
from grand.backends import InMemoryCachedBackend

with SQLBackend(db_url="sqlite:///:memory:") as store:
    store.add_edge("a", "b", {"weight": 7})
    graph = grand.Graph(InMemoryCachedBackend(store))
    with graph.profile() as cold:
        first = list(graph.nx.edges(data=True))
    with graph.profile() as warm:
        second = list(graph.nx.edges(data=True))

    assert first == second
    assert warm.sql.statements == 0
    print(warm.cache.hits, warm.cache.copy_ms)
```

A cached result still has to be copied for the caller. The cache counts
lookups, hits, misses, bypasses, explicit clears and copies. A write that
clears the cache counts as one invalidation regardless of the number of
entries. Profiling never clears the cache.

## Count DataFrame scans

```python
import pandas as pd
from grand.backends import DataFrameBackend

edges = pd.DataFrame({"Source": [1, 1, 2], "Target": [2, 3, 3]})
graph = grand.DiGraph(DataFrameBackend(directed=True, edge_df=edges))
with graph.profile() as p:
    neighbors = list(graph.nx.neighbors(1))
    predecessors = list(graph.nx.predecessors(3))

assert p.dataframe.filter_passes == 2
assert p.dataframe.rows_examined == 6
print(p.slowest(2))
```

`filter_rows` counts the input rows of each endpoint mask. A separate
reverse lookup counts again. `edge_rows` counts rows consumed from the bulk
edge iterator. Their sum, `rows_examined`, describes edge traversal work.
Node index builds and reuse have separate counters. These counts exclude the
internals of pandas, including temporary memory allocations.

## Reading a profile

- `p.elapsed_ms` measures the whole block, including caller work and profiler
  overhead. Compare wall times separately with profiling off.
- `p.operations` maps Grand dialect operations to accumulated counts, failures,
  time and backend work. Nested calls count toward the outer operation.
  `p.slowest(n)` ranks groups by total time. An algorithm implemented in
  NetworkX can show up as many calls to Grand primitives. Direct backend
  calls contribute to physical totals without a dialect operation.
- `p.sql.statements` counts cursor executions on the backend's connection,
  including failed attempts. `cursor_ms` covers cursor execution. Fetching
  and converting rows can take considerably longer. `batches`,
  `parameter_sets` and `largest_batch` cover executemany calls.
- `p.sql.shapes` groups SQL by verb and a fingerprint of the compiled
  template. Grand stores no SQL text, bound values, IDs or metadata in the
  report. By default the first 64 distinct shapes get counters. Subsequent
  executions of other shapes contribute to `ungrouped` and the totals.
  Use `graph.profile(max_shapes=0)` to skip fingerprinting.
- Profiles follow the backend instance in the current execution context.
  Nested blocks each see work within their scope. Two graphs sharing a
  backend share its physical activity. Separate threads can profile
  independently.

## Custom backends

Grand records dialect operations even when a backend has no hooks. A backend
can contribute counters at the point where it does work.

```python
from grand.profiling import profiles_for

def record_page(backend, rows):
    for profile in profiles_for(backend):
        profile.counters["store.pages"] += 1
        profile.counters["store.rows"] += len(rows)
```

Use a fixed set of labels without user data. For event-based clients, implement
`grand.profiling.SupportsProfiling` with a `profile_hooks(self, profile)` context
manager. Attach listeners on entry and remove them in a `finally` block. Check
`profile.active` inside callbacks to isolate concurrent scopes.

Run `python -m examples.profiling` from a checkout with the SQL extra installed
for a [local comparison](../examples/profiling.py) using synthetic data.
