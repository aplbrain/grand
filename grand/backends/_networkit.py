from typing import Hashable, Generator

import networkit
import pandas as pd

from .backend import Backend
from .metadatastore import MetadataStore, DictMetadataStore, NodeNameManager


def _separate_shared_records(records) -> None:
    """Give each edge its own dict. Both orientations of an edge may share one."""
    if not isinstance(records, dict):
        return
    owners, copies = {}, {}
    for key, record in records.items():
        if not isinstance(record, dict):
            continue
        owner = owners.setdefault(id(record), key)
        if owner is key:
            continue
        # Node names may not be comparable, but they are hashable.
        edge = frozenset(key) if isinstance(key, tuple) else key
        if edge != (frozenset(owner) if isinstance(owner, tuple) else owner):
            records[key] = copies.setdefault((id(record), edge), dict(record))


class NetworkitBackend(Backend):
    """
    Networkit doesn't support metadata or named nodes, so all node names and
    metadata must currently be stored in a parallel data structure.

    To solve this problem, a NodeNameManager and MetadataStore, from
    `grand.backends.metadatastore.NodeNameManager` and
    `grand.backends.metadatastore.MetadataStore` respectively, are included at
    the top level of this class. In order to preserve this metadata structure
    statefully, you must serialize both the graph as well as the data stores.

    This is currently UNOPTIMIZED CODE.

    Recommendations for future work include improved indexing and caching of
    node names and metadata.

    Networkit.graph.Graph documentation:
    https://networkit.github.io/dev-docs/python_api/graph.html

    """

    # What _check_store() last checked. Older pickles do not have these.
    _checked_source = None
    _checked_graph = None

    def __init__(self, directed: bool = False, metadata_store: MetadataStore = None):
        """
        Create a new NetworkitBackend instance, using a Networkit.graph.Graph
        object to store and manage network structure.

        Arguments:
            directed (bool: False): Whether to make the backend graph directed
            metadata_store (MetadataStore): Optionally, a MetadataStore to use
                to handle node and edge attributes. If not provided, defaults
                to a DictMetadataStore.

        Returns:
            None

        """
        self._directed = directed
        self._meta = metadata_store or DictMetadataStore()
        self._nk_graph = networkit.graph.Graph(directed=directed)
        self._names = NodeNameManager()

    def ingest_from_edgelist_dataframe(
        self, edgelist: pd.DataFrame, source_column: str, target_column: str
    ) -> None:
        """
        Ingest an edgelist from a Pandas DataFrame.

        """
        raise NotImplementedError()

    @property
    def _live_attributes(self):
        store = type(self._meta)
        return (
            isinstance(self._meta, DictMetadataStore)
            and store.get_node is DictMetadataStore.get_node
            and store.get_edge is DictMetadataStore.get_edge
        )

    def is_directed(self) -> bool:
        """
        Return True if the backend graph is directed.

        Arguments:
            None

        Returns:
            bool: True if the backend graph is directed.

        """
        return self._directed

    _local_nodes = True

    def add_node(self, node_name: Hashable, metadata: dict):
        """
        Add a new node to the graph.

        Arguments:
            node_name (Hashable): The ID of the node
            metadata (dict: None): An optional dictionary of metadata

        Returns:
            Hashable: The ID of this node, as inserted

        """
        if self.has_node(node_name):
            self._meta.add_node(node_name, metadata or {})
            return self._names.get_id(node_name)

        nk_id = self._nk_graph.addNode()
        try:
            self._meta.add_node(node_name, metadata or {})
            self._names.add_node(node_name, nk_id)
        except Exception:
            self._nk_graph.removeNode(nk_id)
            raise
        return nk_id

    def get_node_by_id(self, node_name: Hashable):
        """
        Return the data associated with a node.

        Arguments:
            node_name (Hashable): The node ID to look up

        Returns:
            dict: The metadata associated with this node

        """
        return self._meta.get_node(node_name)

    def all_nodes_as_iterable(self, include_metadata: bool = False) -> Generator:
        """
        Get a generator of all of the nodes in this graph.

        Arguments:
            include_metadata (bool: False): Whether to include node metadata in
                the response

        Returns:
            Generator: A generator of all nodes (arbitrary sort)

        """
        if include_metadata:
            return [
                (self._names.get_name(i), self._meta.get_node(self._names.get_name(i)))
                for i in self._nk_graph.iterNodes()
            ]
        return [self._names.get_name(i) for i in self._nk_graph.iterNodes()]

    def has_node(self, u: Hashable) -> bool:
        """
        Return true if the node exists in the graph.

        Arguments:
            u (Hashable): The ID of the node to check

        Returns:
            bool: True if the node exists
        """
        return u in self._names

    # New metadata records of undirected edges are keyed in Networkit ID order,
    # because node names may not be comparable. Older versions used the order of
    # each write, so a record may be the other way around, or an edge may have
    # one for each orientation. _check_store() combines those once. After that,
    # the record in ID order is the only one read, if there is one.

    def _check_store(self):
        """
        Prepare the edge records of a new, supplied or restored store. Return
        them if they can be used directly, or None for a store that has its own
        edge methods.
        """
        store = self._meta
        records = None
        if (
            isinstance(store, DictMetadataStore)
            and type(store).get_edge is DictMetadataStore.get_edge
            and type(store).add_edge is DictMetadataStore.add_edge
        ):
            records = store.edata
        source = store if records is None else records
        if (
            source is not self._checked_source
            or self._nk_graph is not self._checked_graph
        ):
            if isinstance(store, DictMetadataStore):
                _separate_shared_records(getattr(store, "edata", None))
            for x, y in self._nk_graph.iterEdges():
                u, v = self._names.get_name(min(x, y)), self._names.get_name(max(x, y))
                current, reverse = self._stored_edge(u, v), self._stored_edge(v, u)
                if current is not None and reverse is not None and x != y:
                    combined = {**reverse, **current}
                    store.add_edge(u, v, combined)
                    if records is not None:
                        del records[(v, u)]
                    elif reverse is not current:
                        # Custom stores cannot remove a record, so update both.
                        # Copy, since a store may keep the dict that it is given.
                        store.add_edge(v, u, dict(combined))
            self._checked_source, self._checked_graph = source, self._nk_graph
        return records

    def _stored_edge(self, u: Hashable, v: Hashable):
        try:
            return self._meta.get_edge(u, v)
        except (KeyError, IndexError):
            return None

    def _get_edge_metadata(
        self, u: Hashable, v: Hashable, x: int, y: int, records: dict | None
    ) -> dict:
        """
        Get the metadata of the edge between nodes u and v, with Networkit IDs
        x and y. `records` is the result of _check_store().
        """
        if self._directed:
            return self._meta.get_edge(u, v)
        if x > y:
            u, v = v, u
        current = self._stored_edge(u, v) if records is None else records.get((u, v))
        return self._meta.get_edge(v, u) if current is None else current

    def _add_edge_metadata(
        self, u: Hashable, v: Hashable, x: int, y: int, metadata: dict, exists: bool
    ):
        if self._directed:
            self._meta.add_edge(u, v, metadata)
            return
        if x > y:
            u, v = v, u
        records = self._check_store()
        if records is not None:
            current = records.get((u, v))
            reverse = None if x == y else records.get((v, u))
            if current is None and reverse is None:
                # Copy, so that edges added with the same dict do not share it.
                records[(u, v)] = dict(metadata or {})
            elif current is None:
                reverse.update(metadata or {})
            else:
                if reverse is not None:
                    current.update({**reverse, **current})
                    del records[(v, u)]
                current.update(metadata or {})
            return

        current = self._stored_edge(u, v)
        reverse = None if x == y else self._stored_edge(v, u)
        # The reverse record can be out of date once the edge exists. Pass every
        # attribute, since a custom store may replace the record.
        older = None if exists and current is not None else reverse
        metadata = {**(older or {}), **(current or {}), **(metadata or {})}
        if current is not None or reverse is None:
            self._meta.add_edge(u, v, metadata)
        if reverse is not None and reverse is not current:
            self._meta.add_edge(v, u, dict(metadata))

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
        # If u doesn't exist:
        if self.has_node(u):
            x = self._names.get_id(u)
        else:
            x = self.add_node(u, None)

        if self.has_node(v):
            y = self._names.get_id(v)
        else:
            y = self.add_node(v, None)

        # Insert metadata for this edge, or update the existing metadata:
        exists = self._nk_graph.hasEdge(x, y)
        self._add_edge_metadata(u, v, x, y, metadata, exists)

        # TODO: Support multigraphs, and allow duplicate edges.
        if exists:
            return
        return self._nk_graph.addEdge(x, y)

    def all_edges_as_iterable(self, include_metadata: bool = False) -> Generator:
        """
        Get a list of all edges in this graph, arbitrary sort.

        Arguments:
            include_metadata (bool: False): Whether to include edge metadata

        Returns:
            Generator: A generator of all edges (arbitrary sort)

        """
        if include_metadata:
            records = None if self._directed else self._check_store()
            return [
                (
                    self._names.get_name(u),
                    self._names.get_name(v),
                    self._get_edge_metadata(
                        self._names.get_name(u), self._names.get_name(v), u, v, records
                    ),
                )
                for u, v in self._nk_graph.iterEdges()
            ]
        return [
            (self._names.get_name(u), self._names.get_name(v))
            for u, v in self._nk_graph.iterEdges()
        ]

    def has_edge(self, u, v) -> bool:
        try:
            x, y = self._names.get_id(u), self._names.get_id(v)
        except KeyError:
            return False
        return self._nk_graph.hasEdge(x, y)

    def get_edge_by_id(self, u: Hashable, v: Hashable):
        """
        Get an edge by its source and target IDs.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID

        Returns:
            dict: Metadata associated with this edge

        """
        x, y = self._names.get_id(u), self._names.get_id(v)
        if self._nk_graph.hasEdge(x, y):
            return self._get_edge_metadata(u, v, x, y, None if self._directed else self._check_store())
        raise IndexError(f"The edge ({u}, {v}) is not in the graph.")

    def get_node_successors(
        self, u: Hashable, include_metadata: bool = False
    ) -> Generator:
        return self.get_node_neighbors(u, include_metadata)

    def get_node_neighbors(
        self, u: Hashable, include_metadata: bool = False
    ) -> Generator:
        """
        Get a generator of all downstream nodes from this node.

        Arguments:
            u (Hashable): The source node ID

        Returns:
            Generator

        """
        my_id = self._names.get_id(u)
        if include_metadata:
            val = {}
            records = None if self._directed else self._check_store()
            for vid in self._nk_graph.iterNeighbors(my_id):
                v = self._names.get_name(vid)
                val[v] = self._get_edge_metadata(u, v, my_id, vid, records)
            return val

        return iter(
            [self._names.get_name(i) for i in self._nk_graph.iterNeighbors(my_id)]
        )

    def get_node_predecessors(
        self, u: Hashable, include_metadata: bool = False
    ) -> Generator:
        """
        Get a generator of all upstream nodes from this node.

        Arguments:
            u (Hashable): The source node ID

        Returns:
            Generator

        """
        # iterInNeighbors can crash in native code on undirected graphs.
        if not self.is_directed():
            return self.get_node_neighbors(u, include_metadata)

        my_id = self._names.get_id(u)
        if include_metadata:
            val = {}
            for vid in self._nk_graph.iterInNeighbors(my_id):
                v = self._names.get_name(vid)
                val[v] = self._meta.get_edge(v, u)
            return val

        return iter(
            [self._names.get_name(i) for i in self._nk_graph.iterInNeighbors(my_id)]
        )

    def get_node_count(self) -> int:
        """
        Get an integer count of the number of nodes in this graph.

        Arguments:
            None

        Returns:
            int: The count of nodes

        """
        return self._nk_graph.numberOfNodes()

    def get_edge_count(self) -> int:
        """
        Get an integer count of the number of edges in this graph.

        Arguments:
            None

        Returns:
            int: The count of edges

        """
        return self._nk_graph.numberOfEdges()
