from typing import Hashable, Generator
import time

import numpy as np
import pandas as pd

from .backend import Backend
from ..profiling import _active, profiles_for


def _is_null(value) -> bool:
    return value is None or pd.api.types.is_scalar(value) and bool(pd.isna(value))


def _fits(dtype, value) -> bool:
    """Whether a column can hold this value without changing it or other values."""
    if dtype == object:
        return True
    if dtype == np.float64:
        if _is_null(value):
            return True
        if pd.api.types.is_integer(value):
            try:
                return int(float(value)) == value
            except OverflowError:
                return False
    return not _is_null(value) and pd.Series([value]).dtype == dtype


def _true_positions(mask: pd.Series):
    return mask.to_numpy(dtype=bool, na_value=False).nonzero()[0].tolist()


def _take_values(series, positions):
    # Select the neighbors without constructing a DataFrame for every node.
    # Preserve pandas scalar types for extension arrays and timestamps.
    if isinstance(series.dtype, np.dtype) and series.dtype.kind in "biufcO":
        return series.to_numpy(copy=False)[positions].tolist()
    return series.iloc[positions]


class _EndpointIndex:
    """Positions grouped by one endpoint, in original row order within each group."""

    def __init__(self, column):
        codes, labels = pd.factorize(column, sort=False)
        self.labels = pd.Index(labels, tupleize_cols=False)
        self.positions = np.argsort(codes, kind="stable")
        # The first offset skips missing values (code -1), just like a mask.
        self.offsets = np.bincount(codes + 1, minlength=len(labels) + 1).cumsum()

    def rows(self, node):
        try:
            group = self.labels.get_loc(node)
        except KeyError:
            return self.positions[:0]
        return self.positions[self.offsets[group] : self.offsets[group + 1]]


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
        self._reset_edge_presence()

    def _node_row_dataframe(self, node_name: Hashable, metadata: dict) -> pd.DataFrame:
        index = pd.Index([node_name], name=self._node_df_id_column, tupleize_cols=False)
        # Keep mixed signed and unsigned IDs exact when appending a row.
        if self._node_df is not None and index.dtype != self._node_df.index.dtype:
            index = index.astype(object)
        return pd.DataFrame([metadata or {}], index=index)

    def _edge_row_dataframe(
        self, u: Hashable, v: Hashable, metadata: dict
    ) -> pd.DataFrame:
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

    def _add_anonymous_nodes(self, count):
        # Reserve strictly increasing IDs against the same index, then append
        # the whole batch without rebuilding the endpoint index for each row.
        if count <= 0:
            return None
        occupied = self._node_ids()
        # A Boolean index rejects 0 and 1, but the mixed index produced by
        # appending integers would treat them as duplicates of False and True.
        if pd.api.types.is_bool_dtype(occupied.dtype):
            occupied = occupied.astype(object)
        ids = []

        def reserve(node):
            if node in occupied:
                return False
            ids.append(node)
            return True

        last = self._allocate_node_ids(count, reserve)
        frame = self._node_df
        # Keep mixed signed and unsigned IDs exact. Only NumPy integer
        # columns need explicit empty cells to avoid rounding to floats.
        name = self._node_df_id_column if frame is None else frame.index.name
        index = pd.Index(ids, name=name, dtype=object)
        columns = []
        if frame is not None:
            columns = [
                key
                for key, dtype in frame.dtypes.items()
                if dtype.kind in "iu"
                and not isinstance(dtype, pd.api.extensions.ExtensionDtype)
            ]
        rows = pd.DataFrame(index=index, columns=columns, dtype=object)
        self._node_df = pd.concat([frame, rows], sort=False)
        self._node_index = None
        return last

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
        if _active.get():
            for profile in profiles_for(self):
                if self._node_index is None:
                    profile.dataframe.index_builds += 1
                else:
                    profile.dataframe.index_reuses += 1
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

        metadata = metadata or {}
        positions = self._edge_positions(u, v)
        if positions:
            if (
                self._edge_df_source_column in metadata
                or self._edge_df_target_column in metadata
            ):
                self._reset_adjacency()
            self._set_edge_attributes(positions, metadata)
        else:
            self._append_edge(u, v, metadata)
        self._node_index = None
        return (u, v)

    def _record_filter(self):
        for profile in profiles_for(self):
            profile._filter(len(self._edge_df))

    def _edge_positions(self, u: Hashable, v: Hashable):
        """Return the rows holding this edge, in either order if undirected."""
        if _active.get():
            self._record_filter()
        sources = self._edge_df[self._edge_df_source_column]
        targets = self._edge_df[self._edge_df_target_column]
        mask = (sources == u) & (targets == v)
        if not self._directed:
            mask |= (sources == v) & (targets == u)
        return _true_positions(mask)

    def _append_edge(self, u: Hashable, v: Hashable, metadata: dict):
        row = self._edge_row_dataframe(u, v, metadata)
        frame = self._edge_df
        endpoints = (self._edge_df_source_column, self._edge_df_target_column)
        # Give both sides one dtype so that joining them cannot change a value.
        for key in dict.fromkeys([*frame, *metadata]):
            known = key in frame and key in metadata
            if key in endpoints or (known and frame[key].dtype == row[key].dtype):
                continue
            if key not in frame:
                if frame.empty:
                    frame[key] = row[key].iloc[:0]
                else:
                    self._sparse_columns.add(key)
                    is_float = row[key].dtype == np.float64
                    frame[key] = np.nan if is_float else None
            value = metadata.get(key)
            if key not in metadata:
                self._sparse_columns.add(key)
                # These have no null value and would be cast to fit one.
                if frame[key].dtype.kind in "iub":
                    frame[key] = frame[key].astype(object)
            elif not _fits(frame[key].dtype, value):
                frame[key] = frame[key].astype(object)
            dtype = frame[key].dtype
            if dtype != object and _is_null(value):
                value = None
            row[key] = pd.Series([value], index=row.index, dtype=dtype)
        position = len(frame)
        self._edge_df = pd.concat([frame, row], ignore_index=True, sort=False)
        self._reset_adjacency()
        for key, value in metadata.items():
            self._record_null([position], key, value)

    def _set_edge_attributes(self, positions, metadata: dict):
        """Write only the supplied attributes to the edge rows at these positions."""
        frame = self._edge_df
        for key, value in metadata.items():
            if key not in frame:
                frame[key] = None
                self._sparse_columns.add(key)
            elif not _fits(frame[key].dtype, value):
                frame[key] = frame[key].astype(object)
            column = frame.columns.get_loc(key)
            is_float = frame[key].dtype == np.float64
            cell = np.nan if is_float and _is_null(value) else value
            for position in positions:
                frame.iat[position, column] = cell
            self._record_null(positions, key, value)

    def _record_null(self, positions, key: Hashable, value):
        """Remember a null the caller wrote, since absent fields are null cells too."""
        if _is_null(value):
            written = self._explicit_nulls.setdefault(key, {})
            written.update(dict.fromkeys(positions, value))

    def _reset_adjacency(self):
        self._endpoint_indexes = {}
        self._view_count = None

    def _edge_view_count(self):
        """NetworkX collapses duplicate rows and undirected reverse pairs."""
        if self._view_count is None:
            nodes = self._node_ids()
            u = nodes.get_indexer(self._edge_df[self._edge_df_source_column])
            v = nodes.get_indexer(self._edge_df[self._edge_df_target_column])
            if not self._directed:
                u, v = np.minimum(u, v), np.maximum(u, v)
            duplicates = pd.DataFrame({"u": u, "v": v}).duplicated()
            self._view_count = len(duplicates) - int(duplicates.sum())
        return self._view_count

    def _reset_edge_presence(self):
        """
        Treat every cell of the current edge table as supplied by the caller.

        A table cannot say whether a null was written or left out, so its nulls
        are kept. Only nulls that Grand adds to fill a gap count as absent.
        """
        self._reset_adjacency()
        self._imported_rows = len(self._edge_df)
        self._imported_columns = set(self._edge_df.columns)
        # Columns that may hold absent fields. Others need no scans on reads.
        self._sparse_columns = set()
        # {column: {row position: the null as written}}
        self._explicit_nulls = {}

    def __copy__(self):
        # The record of absent fields only describes this object's edge table.
        copied = object.__new__(type(self))
        copied.__dict__.update(self.__dict__)
        copied._edge_df = self._edge_df.copy()
        copied._reset_adjacency()
        copied._sparse_columns = set(self._sparse_columns)
        copied._explicit_nulls = {
            key: dict(written) for key, written in self._explicit_nulls.items()
        }
        return copied

    def __getstate__(self):
        # Derived indexes can be larger than the endpoint columns themselves.
        state = self.__dict__.copy()
        state.pop("_endpoint_indexes", None)
        state.pop("_view_count", None)
        return state

    def __setstate__(self, state):
        self.__dict__.update(state)
        self._reset_adjacency()
        if "_explicit_nulls" not in state:
            # Pickled by an older version, which did not record absent fields.
            self._reset_edge_presence()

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
            edges = self._edge_df
            positions = range(len(edges))
            records = self._edge_records(edges, positions, include_endpoints=True)
            rows = ((r[source], r[target], r) for r in records)
        else:
            rows = zip(self._edge_df[source], self._edge_df[target])
        if not _active.get():
            yield from rows
            return
        # Count only the rows actually pulled, including partial scans.
        for row in rows:
            for profile in profiles_for(self):
                profile._edge_row()
            yield row

    def _edge_records(self, edges, positions, *, include_endpoints=False):
        # iterrows() can cast integer node IDs to floats when an edge has a
        # floating-point weight. Tuples preserve each column's own values.
        columns = list(edges.columns)
        explicit = self._explicit_nulls
        gaps = []
        for key in self._sparse_columns:
            nulls = edges[key].isna()
            if nulls.any():
                imported = self._imported_rows if key in self._imported_columns else 0
                gaps.append((key, nulls.tolist(), imported))

        rows = edges.itertuples(index=False, name=None)
        for i, (position, values) in enumerate(zip(positions, rows)):
            record = dict(zip(columns, values))
            if not include_endpoints:
                record.pop(self._edge_df_source_column)
                record.pop(self._edge_df_target_column)
            # Recheck cells here, as an edge can be updated during iteration.
            for key, nulls, imported in gaps:
                if nulls[i] and position >= imported and _is_null(record[key]):
                    if position not in explicit.get(key, ()):
                        del record[key]
            for key, written in explicit.items():
                if position in written and _is_null(record.get(key, 0)):
                    record[key] = written[position]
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
            source, target = self._edge_df_source_column, self._edge_df_target_column
            if source in changes or target in changes:
                raise ValueError("Cannot edit DataFrame endpoint columns as attributes")
            matches = self._edge_positions(u, v)
            if not matches:
                raise KeyError(ids)
            if len(matches) > 1:
                raise ValueError(f"Multiple edge rows for {ids!r}")
            self._set_edge_attributes(matches, changes)
            return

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

        Raises:
            KeyError: If the edge does not exist.

        """
        sources = self._edge_df[self._edge_df_source_column]
        targets = self._edge_df[self._edge_df_target_column]
        if _active.get():
            self._record_filter()
        matches = _true_positions((sources == u) & (targets == v))
        if not matches and not self._directed:
            if _active.get():
                self._record_filter()
            matches = _true_positions((sources == v) & (targets == u))
        if not matches:
            raise KeyError((u, v))
        matches = matches[:1]
        return next(self._edge_records(self._edge_df.iloc[matches], matches))

    def get_node_neighbors(self, u: Hashable, include_metadata: bool = False):
        """Return downstream neighbors, optionally mapped to edge metadata."""
        return self._neighbors(u, include_metadata, incoming=False)

    def get_node_predecessors(self, u: Hashable, include_metadata: bool = False):
        """Return upstream neighbors, optionally mapped to edge metadata."""
        return self._neighbors(u, include_metadata, incoming=True)

    def _indexed_positions(self, column, u):
        index = self._endpoint_indexes.get(column)
        if index is None:
            index = _EndpointIndex(self._edge_df[column])
            self._endpoint_indexes[column] = index
        return index.rows(u)

    def _neighbors(self, u, include_metadata, *, incoming):
        source, target = self._edge_df_source_column, self._edge_df_target_column
        if incoming and self._directed:
            source, target = target, source

        # Keep a one-off lookup cheap. A second request for this direction
        # builds the index. Undirected lookups share both endpoint indexes.
        if source not in self._endpoint_indexes:
            self._endpoint_indexes[source] = None
            return self._adjacent_nodes(u, include_metadata, incoming=incoming)

        positions = self._indexed_positions(source, u)
        if not self._directed:
            other = self._indexed_positions(target, u)
            if not len(positions):
                positions = other
            elif len(other):
                # Merge in row order, counting each self-loop once.
                positions = np.union1d(positions, other)
        return self._neighbors_at(u, include_metadata, source, target, positions)

    def _adjacent_nodes(self, u, include_metadata, *, incoming):
        if _active.get():
            self._record_filter()
        source = self._edge_df_source_column
        target = self._edge_df_target_column
        if incoming:
            source, target = target, source

        mask = self._edge_df[source] == u
        if not self._directed:
            mask |= self._edge_df[target] == u
        elif not include_metadata:
            return iter(self._edge_df.loc[mask, target])

        positions = _true_positions(mask)
        return self._neighbors_at(u, include_metadata, source, target, positions)

    def _neighbors_at(self, u, include_metadata, source, target, positions):
        if not len(positions):
            return {} if include_metadata else iter(())
        targets = _take_values(self._edge_df[target], positions)
        if self._directed:
            neighbors = iter(targets)
        else:
            sources = _take_values(self._edge_df[source], positions)
            neighbors = (b if a == u else a for a, b in zip(sources, targets))
        if not include_metadata:
            return neighbors

        if self._sparse_columns or self._explicit_nulls:
            edges = self._edge_df.iloc[positions]
            return dict(zip(neighbors, self._edge_records(edges, positions)))

        # Avoid constructing a frame per node for dense imported tables.
        keys = [k for k in self._edge_df if k not in (source, target)]
        if not keys:
            return {v: {} for v in neighbors}
        columns = [_take_values(self._edge_df[k], positions) for k in keys]
        return {v: dict(zip(keys, row)) for v, row in zip(neighbors, zip(*columns))}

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
        self._reset_edge_presence()

        return {
            "edge_duration": time.time() - edge_tic,
        }
