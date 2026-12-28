from typing import Hashable, Generator
import time

import pandas as pd

from .backend import Backend


class DataFrameBackend(Backend):
    def __init__(
        self,
        directed: bool = False,
        edge_df: pd.DataFrame = None,
        node_df: pd.DataFrame = None,
        edge_df_source_column: str = "Source",
        edge_df_target_column: str = "Target",
        node_df_id_column: str | None = None,
    ):
        """
        Create a new DataFrame backend.

        Nodes are the union of the edge endpoints and the explicit nodes
        supplied in `node_df` or added with `add_node`. Input frames are
        copied so later edits cannot invalidate the backend's node index.

        Arguments:
            edge_df (pd.DataFrame): An edgelist dataframe with one edge per row
            directed (bool: False): Whether the graph is directed
            node_df (pd.DataFrame): A node metadata lookup with one row per ID
            edge_df_source_column (str): The name of the column in `edge_df` to
                use as the source of edges
            edge_df_target_column (str): The name of the column in `edge_df` to
                use as the target of edges
            node_df_id_column (str): Column to use as the node ID. By default,
                use the existing index, or the `id` column if the frame has
                the default row index. Already indexed frames are accepted.
        """
        self._directed = directed
        self._edge_df = (
            edge_df.copy()
            if edge_df is not None
            else pd.DataFrame(
                {edge_df_source_column: [], edge_df_target_column: []}, dtype=object
            )
        )
        if node_df is not None:
            if (
                node_df_id_column is None
                and node_df.index.name is None
                and isinstance(node_df.index, pd.RangeIndex)
                and node_df.index.equals(pd.RangeIndex(len(node_df)))
            ):
                node_df_id_column = "id"
            if node_df_id_column is not None and node_df_id_column in node_df.columns:
                node_df = node_df.set_index(node_df_id_column)
            else:
                node_df = node_df.copy()
            if not node_df.index.is_unique:
                raise ValueError("Node IDs must be unique")
        self._node_df = node_df
        self._edge_df_source_column = edge_df_source_column
        self._edge_df_target_column = edge_df_target_column
        self._node_df_id_column = (
            node_df_id_column if node_df_id_column is not None else "id"
        )
        self._node_index = None

    def _node_row_dataframe(self, node_name: Hashable, metadata: dict) -> pd.DataFrame:
        index = pd.Index([node_name], name=self._node_df_id_column, tupleize_cols=False)
        # Keep mixed signed and unsigned IDs exact when appending a row.
        if self._node_df is not None and index.dtype != self._node_df.index.dtype:
            index = index.astype(object)
        return pd.DataFrame([metadata or {}], index=index)

    def _edge_row_dataframe(
        self, u: Hashable, v: Hashable, metadata: dict
    ) -> pd.DataFrame:
        metadata = metadata or {}
        row = pd.DataFrame(
            [
                {
                    self._edge_df_source_column: u,
                    self._edge_df_target_column: v,
                    **metadata,
                }
            ]
        )
        # A new endpoint can also mix signed and unsigned IDs within a column.
        for column in (self._edge_df_source_column, self._edge_df_target_column):
            dtype = self._edge_df[column].dtype
            if dtype != object and dtype != row[column].dtype:
                row[column] = row[column].astype(object)
        return row

    def is_directed(self) -> bool:
        """
        Return True if the backend graph is directed.

        Arguments:
            None

        Returns:
            bool: True if the backend graph is directed.

        """
        return self._directed

    def teardown(self, yes_i_am_sure: bool = False):
        """
        Tear down this graph, deleting all evidence it once was here.

        """
        return

    def add_node(self, node_name: Hashable, metadata: dict) -> Hashable:
        """
        Add a new node to the graph.

        Insert a new document into the nodes table.

        Arguments:
            node_name (Hashable): The ID of the node
            metadata (dict: None): An optional dictionary of metadata

        Returns:
            Hashable: The ID of this node, as inserted

        """

        if self._node_df is None:
            self._node_df = self._node_row_dataframe(node_name, metadata)
        elif node_name in self._node_df.index:
            for k, v in (metadata or {}).items():
                if k not in self._node_df:
                    self._node_df[k] = None
                self._node_df.at[node_name, k] = v
        else:
            self._node_df = pd.concat(
                [self._node_df, self._node_row_dataframe(node_name, metadata)],
                sort=False,
            )

        self._node_index = None
        return node_name

    def all_nodes_as_iterable(self, include_metadata: bool = False):
        """
        Get a generator of all of the nodes in this graph.

        Arguments:
            include_metadata (bool: False): Whether to include node metadata in
                the response

        Returns:
            Generator: A generator of all nodes (arbitrary sort)

        """
        nodes = self._node_ids()
        if not include_metadata:
            return nodes.tolist()
        metadata = self._node_df.to_dict("index") if self._node_df is not None else {}
        return [(node_id, metadata.get(node_id, {})) for node_id in nodes]

    def _node_ids(self) -> pd.Index:
        if self._node_index is None:
            self._node_index = self._build_node_index()
        return self._node_index

    def _build_node_index(self) -> pd.Index:
        if self._edge_df.empty and self._node_df is not None:
            return self._node_df.index
        columns = [
            self._edge_df[self._edge_df_source_column],
            self._edge_df[self._edge_df_target_column],
        ]
        if self._node_df is not None:
            columns.append(self._node_df.index.to_series())
        # Concatenating int64 and uint64 columns can round both to float64.
        if any(column.dtype != columns[0].dtype for column in columns[1:]):
            columns = [column.astype(object) for column in columns]
        ids = pd.concat(columns, ignore_index=True)
        return pd.Index(ids.unique(), dtype=ids.dtype)

    def has_node(self, u: Hashable) -> bool:
        """
        Return true if the node exists in the graph.

        Arguments:
            u (Hashable): The ID of the node to check

        Returns:
            bool: True if the node exists
        """
        return u in self._node_ids()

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

        if self._has_edge(u, v):
            # Update the existing edge:
            for k, m in metadata.items():
                if self._directed:
                    self._edge_df.loc[
                        (self._edge_df[self._edge_df_source_column] == u)
                        & (self._edge_df[self._edge_df_target_column] == v),
                        k,
                    ] = m
                else:
                    # Check for the edge in both directions:
                    self._edge_df.loc[
                        (self._edge_df[self._edge_df_source_column] == u)
                        & (self._edge_df[self._edge_df_target_column] == v),
                        k,
                    ] = m
                    self._edge_df.loc[
                        (self._edge_df[self._edge_df_source_column] == v)
                        & (self._edge_df[self._edge_df_target_column] == u),
                        k,
                    ] = m
        else:
            self._edge_df = pd.concat(
                [self._edge_df, self._edge_row_dataframe(u, v, metadata)],
                ignore_index=True,
                sort=False,
            )
        self._node_index = None
        return (u, v)

    def _has_edge(self, u: Hashable, v: Hashable) -> bool:
        """
        Return true if the edge exists in the graph.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID

        Returns:
            bool: True if the edge exists
        """
        if self._directed:
            return (
                (self._edge_df[self._edge_df_source_column] == u)
                & (self._edge_df[self._edge_df_target_column] == v)
            ).any()
        else:
            return (
                (self._edge_df[self._edge_df_source_column] == u)
                & (self._edge_df[self._edge_df_target_column] == v)
            ).any() or (
                (self._edge_df[self._edge_df_source_column] == v)
                & (self._edge_df[self._edge_df_target_column] == u)
            ).any()

    def all_edges_as_iterable(self, include_metadata: bool = False) -> Generator:
        """
        Get a list of all edges in this graph, arbitrary sort.

        Arguments:
            include_metadata (bool: False): Whether to include edge metadata

        Returns:
            Generator: A generator of all edges (arbitrary sort)

        """
        source = self._edge_df_source_column
        target = self._edge_df_target_column
        if include_metadata:
            for row in self._edge_records(self._edge_df, include_endpoints=True):
                yield row[source], row[target], row
        else:
            yield from zip(self._edge_df[source], self._edge_df[target])

    def _edge_records(self, edges: pd.DataFrame, *, include_endpoints=False):
        # iterrows() can cast integer node IDs to floats when an edge has a
        # floating-point weight. Tuples preserve each column's own values.
        columns = list(edges.columns)
        for values in edges.itertuples(index=False, name=None):
            record = dict(zip(columns, values))
            if not include_endpoints:
                record.pop(self._edge_df_source_column)
                record.pop(self._edge_df_target_column)
            yield record

    def _update_attributes(self, ids, changes):
        if len(ids) == 1:
            node = ids[0]
            if not self.has_node(node):
                raise KeyError(node)
            frame = self._node_df
            id_column = self._node_df_id_column if frame is None else frame.index.name
            if id_column is not None and id_column in changes and (
                frame is None or id_column not in frame
            ):
                raise ValueError("Cannot edit the DataFrame node ID as an attribute")
            if frame is None or node not in frame.index:
                # An edge endpoint can exist without a node metadata row.
                # Include empty cells to avoid casting other rows' IDs or
                # large integer attributes to floats during concatenation.
                fields = {} if frame is None else dict.fromkeys(frame.columns)
                row = self._node_row_dataframe(node, {**fields, **changes})
                self._node_df = pd.concat([frame, row.astype(object)], sort=False)
                return
            pos = frame.index.get_loc(node)
        else:
            u, v = ids
            frame = self._edge_df
            source, target = self._edge_df_source_column, self._edge_df_target_column
            if source in changes or target in changes:
                raise ValueError("Cannot edit DataFrame endpoint columns as attributes")
            mask = (frame[source] == u) & (frame[target] == v)
            if not self._directed:
                mask |= (frame[source] == v) & (frame[target] == u)
            matches = mask.to_numpy(dtype=bool, na_value=False).nonzero()[0]
            if len(matches) == 0:
                raise KeyError(ids)
            if len(matches) > 1:
                raise ValueError(f"Multiple edge rows for {ids!r}")
            pos = matches[0]

        # Scalar assignment also handles lists and duplicate row labels.
        for key, value in changes.items():
            if key not in frame:
                frame[key] = None
            elif frame[key].dtype != object:
                frame[key] = frame[key].astype(object)
            frame.iat[pos, frame.columns.get_loc(key)] = value

    def get_node_by_id(self, node_name: Hashable):
        """
        Return the data associated with a node.

        Arguments:
            node_name (Hashable): The node ID to look up

        Returns:
            dict: The metadata associated with this node

        """
        if self._node_df is not None and node_name in self._node_df.index:
            # Reading a whole row can cast large integers to floats.
            return {key: self._node_df.at[node_name, key] for key in self._node_df}
        if self.has_node(node_name):
            return {}
        raise KeyError(node_name)

    def get_edge_by_id(self, u: Hashable, v: Hashable):
        """
        Get an edge by its source and target IDs.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID

        Returns:
            dict: Metadata associated with this edge

        """
        sources = self._edge_df[self._edge_df_source_column]
        targets = self._edge_df[self._edge_df_target_column]
        matches = self._edge_df[(sources == u) & (targets == v)]
        if matches.empty and not self._directed:
            matches = self._edge_df[(sources == v) & (targets == u)]
        if matches.empty:
            return None
        return next(self._edge_records(matches))

    def get_node_neighbors(self, u: Hashable, include_metadata: bool = False):
        """Return downstream neighbors, optionally mapped to edge metadata."""
        return self._adjacent_nodes(u, include_metadata, incoming=False)

    def get_node_predecessors(self, u: Hashable, include_metadata: bool = False):
        """Return upstream neighbors, optionally mapped to edge metadata."""
        return self._adjacent_nodes(u, include_metadata, incoming=True)

    def _adjacent_nodes(self, u, include_metadata, *, incoming):
        source = self._edge_df_source_column
        target = self._edge_df_target_column
        if incoming:
            source, target = target, source

        mask = self._edge_df[source] == u
        if not self._directed:
            mask |= self._edge_df[target] == u
        elif not include_metadata:
            return iter(self._edge_df.loc[mask, target])

        edges = self._edge_df[mask]
        if self._directed:
            neighbors = iter(edges[target])
        else:
            neighbors = (
                b if a == u else a for a, b in zip(edges[source], edges[target])
            )

        if include_metadata:
            return dict(zip(neighbors, self._edge_records(edges)))
        return neighbors

    def degree_counts(self, nodes=None, direction=None, weight=None):
        # Edgelist rows include endpoint columns that are absent from adjacency.
        if weight in (self._edge_df_source_column, self._edge_df_target_column):
            weight = None
        return super().degree_counts(nodes, direction, weight)

    def get_node_count(self) -> int:
        """
        Get an integer count of the number of nodes in this graph.

        Arguments:
            None

        Returns:
            int: The count of nodes

        """
        return len(self._node_ids())

    def get_edge_count(self) -> int:
        """
        Get an integer count of the number of edges in this graph.

        Arguments:
            None

        Returns:
            int: The count of edges

        """
        return len(self._edge_df)

    def ingest_from_edgelist_dataframe(
        self, edgelist: pd.DataFrame, source_column: str, target_column: str
    ) -> dict:
        """
        Replace the edges and their inferred endpoints with a copy of the
        supplied edgelist, keeping explicit nodes.

        """
        edge_tic = time.time()
        self._edge_df = edgelist.copy()
        self._node_index = None
        self._edge_df_source_column = source_column
        self._edge_df_target_column = target_column

        return {
            "edge_duration": time.time() - edge_tic,
        }
