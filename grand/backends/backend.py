import cachetools.func
from collections.abc import Iterator
from copy import deepcopy
from typing import Callable, Hashable, Collection
import abc

import pandas as pd


class Backend(abc.ABC):
    """
    Abstract base class for the management of persisted graph structure.

    Do not use this class directly.

    Backends can also define any of `remove_node`, `remove_nodes_from`,
    `remove_edge`, `remove_edges_from`, `clear_edges` and `clear`. The NetworkX
    dialect raises NotImplementedError for operations a backend does not define,
    except that it can build `remove_nodes_from` from `remove_node`.

    """

    # Whether node IDs are stored as str(node), whatever type they are given as.
    _stores_ids_as_text = False

    # Only backends whose metadata dictionaries already write through opt in.
    _live_attributes = False

    def _update_attributes(self, ids, changes):
        """Merge changes into an existing node (u,) or edge (u, v)."""
        if not self._live_attributes:
            raise NotImplementedError(
                f"{type(self).__name__} does not support NetworkX attribute updates"
            )
        # A cache returns a copy even when its backend has live dictionaries.
        if len(ids) == 1:
            data = self.get_node_by_id(ids[0])
        else:
            data = self.get_node_neighbors(ids[0], include_metadata=True)[ids[1]]
        data.update(changes)

    def __init__(self, directed: bool = False):
        """
        Create a new Backend instance.

        Arguments:
            directed (bool: False): Whether to make the backend graph directed

        Returns:
            None

        """
        ...

    def ingest_from_edgelist_dataframe(
        self, edgelist: pd.DataFrame, source_column: str, target_column: str
    ) -> None:
        """
        Ingest an edgelist from a Pandas DataFrame.

        """
        ...

    def is_directed(self) -> bool:
        """
        Return True if the backend graph is directed.

        Arguments:
            None

        Returns:
            bool: True if the backend graph is directed.

        """
        ...

    def add_node(self, node_name: Hashable, metadata: dict):
        """
        Add a new node to the graph.

        Arguments:
            node_name (Hashable): The ID of the node
            metadata (dict: None): An optional dictionary of metadata
            upsert (bool: True): Update the node if it already exists. If this
                is set to False and the node already exists, a backend may
                choose to throw an error or proceed gracefully.

        Returns:
            Hashable: The ID of this node, as inserted

        """
        ...

    def add_nodes_from(self, nodes_for_adding, **attr):
        """
        Add nodes to the graph.

        Arguments:
            nodes_for_adding: nodes to add
            attr: additional attributes
        """
        for node, metadata in nodes_for_adding:
            self.add_node(node, {**attr, **metadata})

    # Only local stores where the caller serializes mutations can opt into
    # check-then-add. Shared stores must implement their own conditional insert.
    _local_nodes = False

    def _try_create_node(self, node: int) -> bool:
        """Create an empty node. Return False only if the ID is already taken."""
        if not self._local_nodes:
            raise NotImplementedError(
                f"{type(self).__name__} cannot reserve anonymous node IDs. "
                "Use an explicit ID with add_node instead."
            )
        if self.has_node(node):
            return False
        self.add_node(node, {})
        return True

    # A hint shared by both dialects, including on graphs from older pickles.
    _next_anonymous_id = 0

    def _add_anonymous_nodes(self, count: int) -> int | None:
        """Return the last new ID. Only a successful insert claims an ID."""
        return self._allocate_node_ids(count, self._try_create_node)

    def _allocate_node_ids(self, count, reserve):
        last = None
        for _ in range(count):
            candidate = self._next_anonymous_id
            for attempt in range(16):
                if reserve(candidate):
                    last = candidate
                    self._next_anonymous_id = candidate + 1
                    break
                if attempt == 0:
                    candidate = self._free_id_after(candidate)
                else:
                    # Another writer can claim each gap between our read and
                    # write. Jump ahead without another round trip to probe.
                    candidate += 1 << (attempt - 1)
            else:
                raise RuntimeError("Could not reserve a free node ID after 16 attempts")
        return last

    def _free_id_after(self, taken: int) -> int:
        # On reopening a dense graph, find the end in logarithmically many
        # point lookups. For sparse IDs any gap is fine. A concurrent writer
        # can take the result, so the caller still has to try the insert.
        for power in range(63):
            free = taken + (1 << power)
            if not self.has_node(free):
                break
            taken = free
        else:
            raise RuntimeError("Could not find a free node ID")
        while free - taken > 1:
            middle = (taken + free) // 2
            if self.has_node(middle):
                taken = middle
            else:
                free = middle
        return free

    def get_node_by_id(self, node_name: Hashable):
        """
        Return the data associated with a node.

        Arguments:
            node_name (Hashable): The node ID to look up

        Returns:
            dict: The metadata associated with this node

        """
        ...

    def all_nodes_as_iterable(self, include_metadata: bool = False) -> Collection:
        """
        Get a generator of all of the nodes in this graph.

        Arguments:
            include_metadata (bool: False): Whether to include node metadata in
                the response

        Returns:
            Generator: A generator of all nodes (arbitrary sort)

        """
        ...

    def has_node(self, u: Hashable) -> bool:
        """
        Return true if the node exists in the graph.

        Arguments:
            u (Hashable): The ID of the node to check

        Returns:
            bool: True if the node exists
        """
        try:
            return self.get_node_by_id(u) is not None
        except KeyError:
            return False

    def has_edge(self, u: Hashable, v: Hashable) -> bool:
        """
        Return true if the edge exists in the graph.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID

        Returns:
            bool: True if the edge exists
        """
        try:
            return self.get_edge_by_id(u, v) is not None
        except KeyError:
            return False

    def add_edge(self, u: Hashable, v: Hashable, metadata: dict):
        """
        Add a new edge to the graph between two nodes.

        If the graph is directed, this edge will start (source) at the `u` node
        and end (target) at the `v` node.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID
            metadata (dict): Optional metadata to associate with the edge

        Returns:
            Hashable: The edge ID, as inserted.

        """
        ...

    def add_edges_from(self, ebunch_to_add, **attr):
        """
        Add new edges to the graph.

        Arguments:
            ebunch_to_add: list of (source, target, metadata)
            attr: additional common attributes
        """
        for u, v, metadata in ebunch_to_add:
            self.add_edge(u, v, {**attr, **metadata})

    def all_edges_as_iterable(self, include_metadata: bool = False) -> Collection:
        """
        Get a list of all edges in this graph, arbitrary sort.

        Arguments:
            include_metadata (bool: False): Whether to include edge metadata

        Returns:
            Generator: A generator of all edges (arbitrary sort)

        """
        ...

    def get_edge_by_id(self, u: Hashable, v: Hashable):
        """
        Get an edge by its source and target IDs.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID

        Returns:
            dict: Metadata associated with this edge

        """
        ...

    def get_node_successors(
        self, u: Hashable, include_metadata: bool = False
    ) -> Collection:
        return self.get_node_neighbors(u, include_metadata)

    def get_node_neighbors(
        self, u: Hashable, include_metadata: bool = False
    ) -> Collection:
        """
        Get a generator of all downstream nodes from this node.

        Arguments:
            u (Hashable): The source node ID

        Returns:
            Generator

        """
        ...

    def get_node_predecessors(
        self, u: Hashable, include_metadata: bool = False
    ) -> Collection:
        """
        Get a generator of all upstream nodes from this node.

        Arguments:
            u (Hashable): The source node ID

        Returns:
            Generator

        """
        ...

    def get_node_count(self) -> int:
        """
        Get an integer count of the number of nodes in this graph.

        Arguments:
            None

        Returns:
            int: The count of nodes

        """
        return len([i for i in self.all_nodes_as_iterable()])

    def get_edge_count(self) -> int:
        """
        Get an integer count of the number of edges in this graph.

        Arguments:
            None

        Returns:
            int: The count of edges

        """
        return len([i for i in self.all_edges_as_iterable()])

    def _node_key(self, node: Hashable) -> Hashable:
        """Return the ID used for this node in bulk results."""
        return str(node) if self._stores_ids_as_text else node

    def existing_node_keys(self, keys):
        """Return the subset of stored IDs that exist in this graph."""
        return set(keys).intersection(self.all_nodes_as_iterable())

    def degree_counts(self, nodes=None, direction=None, weight=None):
        """Count incident edge ends in one pass, including both ends of loops.

        Use stored node IDs. None selects all nodes. Results may omit zeroes.
        """
        edges = self.all_edges_as_iterable(include_metadata=weight is not None)
        return self._count_degrees(edges, nodes, direction, weight)

    @staticmethod
    def _count_degrees(edges, nodes, direction, weight):
        counts = {} if nodes is None else dict.fromkeys(nodes, 0)
        for edge in edges:
            u, v = edge[:2]
            value = 1 if weight is None else edge[2].get(weight, 1)
            if direction != "in" and (nodes is None or u in counts):
                counts[u] = counts.get(u, 0) + value
            if direction != "out" and (nodes is None or v in counts):
                counts[v] = counts.get(v, 0) + value
        return counts

    def degree(self, u: Hashable) -> int:
        """
        Get the degree of a node.

        Arguments:
            u (Hashable): The node ID

        Returns:
            int: The degree of the node

        """
        if self.is_directed():
            # For directed graphs, degree = in_degree + out_degree
            return self.in_degree(u) + self.out_degree(u)
        else:
            # For undirected graphs, count all neighbors
            return len([i for i in self.get_node_neighbors(u)])

    def degrees(self, nbunch=None) -> Collection:
        return {
            node: self.degree(node) for node in (nbunch or self.all_nodes_as_iterable())
        }

    def in_degree(self, u: Hashable) -> int:
        """
        Get the in-degree of a node.

        Arguments:
            u (Hashable): The node ID

        Returns:
            int: The in-degree of the node

        """
        return len(list(self.get_node_predecessors(u)))

    def in_degrees(self, nbunch=None) -> Collection:
        nbunch = nbunch or self.all_nodes_as_iterable()
        if isinstance(nbunch, (list, tuple)):
            return {node: self.in_degree(node) for node in nbunch}
        else:
            return self.in_degree(nbunch)

    def out_degree(self, u: Hashable) -> int:
        """
        Get the out-degree of a node.

        Arguments:
            u (Hashable): The node ID

        Returns:
            int: The out-degree of the node

        """
        return len(list(self.get_node_successors(u)))

    def out_degrees(self, nbunch=None) -> Collection:
        nbunch = nbunch or self.all_nodes_as_iterable()
        if isinstance(nbunch, (list, tuple)):
            return {node: self.out_degree(node) for node in nbunch}
        else:
            return self.out_degree(nbunch)


class CachedBackend(Backend):
    """
    A proxy Backend that serves as a cache for any other grand.Backend.

    """

    def __init__(self, backend: Backend): ...


class InMemoryCachedBackend(CachedBackend):
    """
    A proxy Backend that serves as a cache for any other grand.Backend.

    Wraps each call to the Backend with an LRU cache.

    Cache operations are synchronized by cachetools, but calls across methods
    are not atomic and the wrapped backend defines mutation thread safety.

    """

    _cache_types = {
        "LRUCache": cachetools.func.lru_cache,
        "TTLCache": cachetools.func.ttl_cache,
        "LFUCache": cachetools.func.lfu_cache,
    }

    _default_uncacheable_methods = [
        "add_node",
        "add_nodes_from",
        "add_edge",
        "add_edges_from",
        "ingest_from_edgelist_dataframe",
    ]

    # These always reach the backend, even if a caller replaces the lists above
    # and below. A cached removal would silently do nothing.
    _removal_methods = [
        "remove_node",
        "remove_nodes_from",
        "remove_edge",
        "remove_edges_from",
        "clear_edges",
        "clear",
    ]

    _default_write_methods = [
        "add_node",
        "add_nodes_from",
        "add_edge",
        "add_edges_from",
        "ingest_from_edgelist_dataframe",
    ]

    def __init__(
        self,
        backend: Backend,
        dirty_cache_on_write: bool = True,
        cache_type: str = "TTLCache",
        uncacheable_methods: list = None,
        write_methods: list = None,
        **cache_kwargs,
    ):
        """
        Initialize a new in-memory cache, using the cachetools library.

        Arguments:
            backend (grand.Backend): The backend to cache
            dirty_cache_on_write (bool): Whether to clear the cache on writes
            cache_type (str: "TTLCache"): The cache type to use. One of
                ["LRUCache", "TTLCache"]
            **cache_kwargs: Additional arguments to pass to the cache


        """
        self.backend = backend
        self._stores_ids_as_text = getattr(backend, "_stores_ids_as_text", False)
        self._dirty_cache_on_write = dirty_cache_on_write
        self._uncacheable_methods = [
            *(uncacheable_methods or self._default_uncacheable_methods),
            *self._removal_methods,
        ]
        self._write_methods = [
            *(write_methods or self._default_write_methods),
            *self._removal_methods,
        ]
        if cache_type not in self._cache_types:
            raise ValueError(
                f"Unknown cache type: {cache_type}. "
                f"Valid types are: {self._cache_types.keys()}"
            )
        self._cache_factory = lambda: self._cache_types[cache_type](**cache_kwargs)

        self._method_lookup = {}

        def _dirty_cache_decorator(name: str):
            method_ = getattr(self.backend, name)

            def dirty_cache_dec_wrapper(*args, **kwargs):
                if name in ("remove_nodes_from", "remove_edges_from"):
                    args = tuple(map(self._clear_cache_between, args))
                    kwargs = {
                        key: self._clear_cache_between(value)
                        for key, value in kwargs.items()
                    }
                try:
                    result = method_(*args, **kwargs)
                except BaseException:
                    # Part of the write may have gone through before it failed.
                    if (
                        name == "ingest_from_edgelist_dataframe"
                        or name in self._removal_methods
                    ):
                        self.clear_cache()
                    raise
                self.clear_cache()
                return result

            return dirty_cache_dec_wrapper

        method_list = [
            attribute
            for attribute in dir(self.backend)
            if callable(getattr(self.backend, attribute))
            and not attribute.startswith("_")
        ]
        for method in method_list:
            if method in self._uncacheable_methods:
                setattr(self, method, getattr(self.backend, method))
            else:
                wrapped = self._wrapped(method)
                self._method_lookup[method] = wrapped
                setattr(self, method, wrapped)

            if self._dirty_cache_on_write and method in self._write_methods:
                setattr(self, method, _dirty_cache_decorator(method))

    def _clear_cache_between(self, items):
        """
        Let a lazy input that reads this graph see the removals made so far.
        """
        # Subclasses of these can still read the graph while they are iterated.
        if type(items) in (list, tuple, set, frozenset, dict, str):
            return items
        try:
            iterator = iter(items)
        except TypeError:
            return items

        def lazy_items():
            for item in iterator:
                yield item
                self.clear_cache()

        return lazy_items()

    def _wrapped(self, method: str) -> Callable:
        def snapshot(*args, **kwargs):
            result = getattr(self.backend, method)(*args, **kwargs)
            return tuple(result) if isinstance(result, Iterator) else deepcopy(result)

        cached = self._cache_factory()(snapshot)

        def wrapped(*args, **kwargs):
            if method == "get_node_count" and kwargs.get("exact"):
                return snapshot(*args, **kwargs)
            # A transaction may roll back. Keep uncommitted values out of the cache.
            if not getattr(self.backend, "_cache_reads", True):
                return snapshot(*args, **kwargs)
            return deepcopy(cached(*args, **kwargs))

        wrapped.cache_clear = cached.cache_clear
        wrapped.cache_info = cached.cache_info
        return wrapped

    @property
    def _graph_attributes(self):
        return getattr(self.backend, "_graph_attributes", None)

    def _update_attributes(self, ids, changes):
        try:
            self.backend._update_attributes(ids, changes)
        finally:
            if self._dirty_cache_on_write:
                self.clear_cache()

    def _add_anonymous_nodes(self, count):
        try:
            return self.backend._add_anonymous_nodes(count)
        finally:
            # A bulk call can fail after some inserts have succeeded.
            if self._dirty_cache_on_write:
                self.clear_cache()

    def clear_cache(self):
        """
        Clear the cache.

        """
        for _, method in self._method_lookup.items():
            method.cache_clear()

    def cache_info(self):
        return {
            method_name: method.cache_info()
            for method_name, method in self._method_lookup.items()
        }
