# Backend Caches

When a graph changes little or not at all, it may be desirable to cache the results of backend method calls to be reused on subsequent calls. This is especially useful when the backend is a remote service, such as a database or a REST API, where the cost of each method call may be substantial.

To address this, we recommend the use of a class that inherits from `CachedBackend`. `InMemoryCachedBackend` keeps a snapshot of each graph read. Writes and lifecycle calls such as `transaction()`, `commit()` and `close()` go directly to the backend.

By default the cache clears after a write, even if it raised an exception. A batch can fail after earlier rows have been inserted.

Only standard graph reads are cached. Add any reads you want to bypass to `uncacheable_methods`. If a custom backend adds its own mutations, include those names in `write_methods`. Both lists extend the defaults.

SQL reads bypass the cache inside a transaction. A commit on the same `SQLBackend` instance also invalidates earlier reads, even when you wrote directly through that instance. If another connection or process changes the graph, call `clear_cache()` before reading it again. Setting `dirty_cache_on_write=False` leaves invalidation up to you.

## Example Usage

```python
from grand.backends import SQLBackend, InMemoryCachedBackend
from grand import Graph

G = Graph(backend=InMemoryCachedBackend(SQLBackend(...)))

G.nx.degree(42) # May be slow if the graph is very large
G.nx.degree(42) # Will be very fast, since the result is cached
G.backend.clear_cache() # Clear the cache explicitly
```
