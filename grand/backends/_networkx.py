from typing import Hashable, Collection
import time

import pandas as pd
import networkx as nx

from .backend import Backend


class NetworkXBackend(Backend):
    _live_attributes = True
    _local_nodes = True

    @property
    def _graph_attributes(self):
        return self._nx_graph.graph

    def __init__(self, directed: bool = False):
        """
        Create a new Backend instance.

        Arguments:
            directed (bool: False): Whether to make the backend graph directed

        Returns:
            None

        """
        self._nx_graph = nx.DiGraph() if directed else nx.Graph()
        self._directed = directed

    def is_directed(self) -> bool:
        """
        Return True if the backend graph is directed.

        Arguments:
            None

        Returns:
            bool: True if the backend graph is directed.

        """
        return self._directed

    def add_node(self, node_name: Hashable, metadata: dict):
        """
        Add a new node to the graph.

        Arguments:
            node_name (Hashable): The ID of the node
            metadata (dict: None): An optional dictionary of metadata

        Returns:
            Hashable: The ID of this node, as inserted

        """
        self._nx_graph.add_node(node_name, **metadata)

    def get_node_by_id(self, node_name: Hashable):
        """
        Return the data associated with a node.

        Arguments:
            node_name (Hashable): The node ID to look up

        Returns:
            dict: The metadata associated with this node

        """
        return self._nx_graph.nodes[node_name]

    def all_nodes_as_iterable(self, include_metadata: bool = False) -> Collection:
        """
        Get a generator of all of the nodes in this graph.

        Arguments:
            include_metadata (bool: False): Whether to include node metadata in
                the response

        Returns:
            Generator: A generator of all nodes (arbitrary sort)

        """
        return list(self._nx_graph.nodes(data=include_metadata))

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
        self._nx_graph.add_edge(u, v, **metadata)

    def remove_node(self, node_name: Hashable) -> None:
        """
        Remove a node and its edges. Raises NetworkXError if it is missing.
        """
        self._nx_graph.remove_node(node_name)

    def remove_nodes_from(self, nodes) -> None:
        """
        Remove several nodes and their edges, ignoring missing nodes.
        """
        self._nx_graph.remove_nodes_from(nodes)

    def remove_edge(self, u: Hashable, v: Hashable) -> None:
        """
        Remove an edge. Raises NetworkXError if it is missing.
        """
        self._nx_graph.remove_edge(u, v)

    def remove_edges_from(self, ebunch) -> None:
        """
        Remove several edges, ignoring missing edges.
        """
        self._nx_graph.remove_edges_from(ebunch)

    def clear_edges(self) -> None:
        """
        Remove every edge and keep the nodes.
        """
        self._nx_graph.clear_edges()

    def clear(self) -> None:
        """
        Remove every node and edge.
        """
        self._nx_graph.clear()
        self._next_anonymous_id = 0

    def all_edges_as_iterable(self, include_metadata: bool = False) -> Collection:
        """
        Get a list of all edges in this graph, arbitrary sort.

        Arguments:
            include_metadata (bool: False): Whether to include edge metadata

        Returns:
            Generator: A generator of all edges (arbitrary sort)

        """
        return self._nx_graph.edges(data=include_metadata)

    def get_edge_by_id(self, u: Hashable, v: Hashable):
        """
        Get an edge by its source and target IDs.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID

        Returns:
            dict: Metadata associated with this edge

        """
        return self._nx_graph.edges[u, v]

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
        if include_metadata:
            return self._nx_graph[u]
        return self._nx_graph.neighbors(u)

    def get_node_predecessors(
        self, u: Hashable, include_metadata: bool = False
    ) -> Collection:
        """Return incoming neighbors, or all neighbors for an undirected graph."""
        if not self.is_directed():
            return self.get_node_neighbors(u, include_metadata=include_metadata)
        if include_metadata:
            return self._nx_graph.pred[u]
        return self._nx_graph.predecessors(u)

    def existing_node_keys(self, keys):
        return {key for key in keys if key in self._nx_graph}

    def degree_counts(self, nodes=None, direction=None, weight=None):
        graph = self._nx_graph
        view = graph.degree
        if direction == "in":
            view = graph.in_degree
        elif direction == "out":
            view = graph.out_degree
        # A tuple of IDs could itself be a node.
        return dict(view(None if nodes is None else list(nodes), weight=weight))

    def get_node_count(self) -> int:
        """
        Get an integer count of the number of nodes in this graph.

        Arguments:
            None

        Returns:
            int: The count of nodes

        """
        return len(self._nx_graph)

    def get_edge_count(self) -> int:
        """
        Get an integer count of the number of edges in this graph.

        Arguments:
            None

        Returns:
            int: The count of edges

        """
        return len(self._nx_graph.edges)

    def ingest_from_edgelist_dataframe(
        self, edgelist: pd.DataFrame, source_column: str, target_column: str
    ) -> dict:
        """
        Ingest an edgelist from a Pandas DataFrame.

        """

        tic = time.time()
        edge_columns = [
            c for c in edgelist.columns if c not in [source_column, target_column]
        ]
        sources = edgelist[source_column].tolist()
        targets = edgelist[target_column].tolist()

        if edge_columns:
            self._nx_graph.add_edges_from(
                zip(sources, targets, edgelist[edge_columns].to_dict("records"))
            )
        else:
            self._nx_graph.add_edges_from(zip(sources, targets))

        nodes = pd.unique(
            pd.concat(
                [edgelist[source_column], edgelist[target_column]],
                ignore_index=True,
            )
        )

        return {
            "node_count": len(nodes),
            "node_duration": 0,
            "edge_count": len(edgelist),
            "edge_duration": time.time() - tic,
        }
