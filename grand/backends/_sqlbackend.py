from contextlib import contextmanager, nullcontext
from copy import deepcopy
from functools import cached_property
from threading import RLock
from typing import Hashable, Generator
import sys
import time
import warnings

import pandas as pd
import sqlalchemy
from sqlalchemy.sql import delete, select
from sqlalchemy import or_, func, Index

from .backend import Backend
from ._edge_identity import edge_identity
from ._node_id import TextKeyDict

_DEFAULT_SQL_URL = "sqlite:///"
_DEFAULT_SQL_STR_LEN = 64
_EDGE_ID_STR_LEN = 67
_EDGE_LOOKUP_BATCH = 150  # Up to six parameters per undirected edge
_DEGREE_BATCH = 450  # A weighted lookup can bind each ID once per endpoint.
_JSON_SCALARS = (str, int, float, bool, type(None))


def _copy_json(value):
    # JSON is a tree with string keys. Only containers need fresh storage.
    if type(value) is dict:
        return {key: _copy_json(item) for key, item in value.items()}
    if type(value) is list:
        return [_copy_json(item) for item in value]
    if type(value) in _JSON_SCALARS:
        return value
    return deepcopy(value)


def _copy_sql_rows(rows):
    # ID-only node reads are lists of scalars. Edge endpoints are immutable
    # too, so an edge query without attributes can reuse the rows themselves.
    if not rows or type(rows[0]) in (str, bytes, int, float):
        return rows.copy()
    result_tuple = getattr(sqlalchemy.engine.result, "result_tuple", None)
    if result_tuple is None or type(rows[0]) is not sqlalchemy.engine.Row:
        return deepcopy(rows)
    fields = rows[0]._fields
    if fields[-1] != "_metadata":
        return rows.copy()

    # Rebuild the shared column layout once, preserving named row access.
    make_row = result_tuple(fields)
    return [make_row((*row[:-1], _copy_json(row[-1]))) for row in rows]


def _degree_batches(nodes):
    if nodes is None:
        yield None
    else:
        for start in range(0, len(nodes), _DEGREE_BATCH):
            yield nodes[start : start + _DEGREE_BATCH]


def _matches_sqlite_endpoint(stored, expected):
    # SQLite bound NumPy integers as native-endian buffers in older graphs.
    # Only compare against the exact, ordered v1 ID that selected this row.
    if str(stored) == expected:
        return True
    if not isinstance(stored, bytes) or len(stored) not in (1, 2, 4, 8):
        return False
    number = int.from_bytes(stored, sys.byteorder, signed=expected.startswith("-"))
    return str(number) == expected


class _LockedConnection:
    def __init__(self, connection, lock):
        self._connection = connection
        self._lock = lock

    def execute(self, *args, **kwargs):
        with self._lock:
            return self._connection.execute(*args, **kwargs)

    def begin_nested(self):
        conn = self._connection
        if conn.dialect.name == "sqlite":
            # Let SQLAlchemy start the transaction first. sqlite3 can still
            # defer BEGIN until the first write, in which case releasing the
            # first savepoint would commit the changes.
            if not conn.in_transaction():
                conn.begin()
            if not conn.connection.driver_connection.in_transaction:
                conn.exec_driver_sql("BEGIN")
        return conn.begin_nested()

    def __getattr__(self, name):
        return getattr(self._connection, name)


class SQLBackend(Backend):
    """
    A graph datastore that uses a SQL-like store for persistance and queries.

    Operations on one backend instance are serialized because SQLAlchemy
    connections cannot be used concurrently. Use separate backend instances
    when parallel database operations are required.

    """

    _stores_ids_as_text = True

    def __init__(
        self,
        directed: bool = False,
        node_table_name: str = None,
        edge_table_name: str = None,
        db_url: str = _DEFAULT_SQL_URL,
        primary_key: str = "ID",
        sqlalchemy_kwargs: dict = None,
        edge_table_source_column: str = None,
        edge_table_target_column: str = None,
    ) -> None:
        """
        Create a new SQL-backed graph store.

        Arguments:
            node_table_name (str: "grand_Nodes"): The name to use for the node
                table in SQL.
            edge_table_name (str: "grand_Edges"): The name to use for the edge
                table in SQL.
            db_url (str: _DEFAULT_SQL_URL): The URL to use for the SQL db.
            primary_key (str: "ID"): The default primary key to use for the
                tables. Note that this key cannot exist in your metadata dicts.
            edge_table_source_column (str: None): The name of the column to use
                for the source node in the edge table.
            edge_table_target_column (str: None): The name of the column to use
                for the target node in the edge table.

        """
        self._directed = directed
        self._node_table_name = node_table_name or "grand_Nodes"
        self._edge_table_name = edge_table_name or "grand_Edges"

        self._primary_key = primary_key
        self._edge_source_key = edge_table_source_column or "Source"
        self._edge_target_key = edge_table_target_column or "Target"

        sqlalchemy_kwargs = sqlalchemy_kwargs or {}
        # Subclasses and custom decoders can return arbitrary Python objects.
        if (
            type(self) is SQLBackend
            and sqlalchemy_kwargs.get("json_deserializer") is None
        ):
            self._cache_copiers = {
                "all_nodes_as_iterable": _copy_sql_rows,
                "all_edges_as_iterable": _copy_sql_rows,
            }
        self._engine = sqlalchemy.create_engine(db_url, **sqlalchemy_kwargs)
        self._lock = RLock()
        self._closed = False
        self._transaction_depth = 0
        self._profile_depth = 0
        self._cache_revision = 0
        self._metadata = sqlalchemy.MetaData()

        # Create nodes table
        self._node_table = sqlalchemy.Table(
            self._node_table_name,
            self._metadata,
            sqlalchemy.Column(
                self._primary_key,
                sqlalchemy.String(_DEFAULT_SQL_STR_LEN),
                primary_key=True,
            ),
            sqlalchemy.Column("_metadata", sqlalchemy.JSON),
        )

        source_column = sqlalchemy.Column(
            self._edge_source_key, sqlalchemy.String(_DEFAULT_SQL_STR_LEN)
        )

        target_column = sqlalchemy.Column(
            self._edge_target_key, sqlalchemy.String(_DEFAULT_SQL_STR_LEN)
        )

        # Create edges table
        self._edge_table = sqlalchemy.Table(
            self._edge_table_name,
            self._metadata,
            sqlalchemy.Column(
                self._primary_key,
                sqlalchemy.String(_EDGE_ID_STR_LEN),
                primary_key=True,
            ),
            sqlalchemy.Column("_metadata", sqlalchemy.JSON),
            source_column,
            target_column,
        )
        # Cover endpoint lookups on new tables without rebuilding old indexes.
        Index("edge_source", source_column, target_column)
        Index("edge_target", target_column)

        try:
            with self._engine.begin() as connection:
                self._check_schema(sqlalchemy.inspect(connection))
                self._metadata.create_all(connection)
            self._connection = _LockedConnection(self._engine.connect(), self._lock)
        except BaseException:
            self._engine.dispose()
            raise

    def profile_hooks(self, profile):
        """Attach cursor events only for the lifetime of a profile."""
        from ._sql_profile import sql_profile

        return sql_profile(self, profile)

    def _check_schema(self, inspector):
        """Check existing tables before creating anything. Never alter user data."""
        for table in (self._edge_table, self._node_table):
            if not inspector.has_table(table.name):
                continue
            keys = inspector.get_pk_constraint(table.name)["constrained_columns"]
            if keys != [self._primary_key]:
                raise ValueError(
                    f"Restore {table.name}.{self._primary_key} as the sole primary "
                    "key before opening this graph. Check for duplicate IDs first. "
                    "See docs/SQL-upgrades.md."
                )
            if table is self._node_table:
                continue
            if self._engine.dialect.name != "sqlite":
                columns = inspector.get_columns(table.name)
                key = next(c for c in columns if c["name"] == self._primary_key)
                width = getattr(key["type"], "length", None)
                if width is not None and width < _EDGE_ID_STR_LEN:
                    raise ValueError(
                        f"{table.name}.{self._primary_key} holds {width} characters. "
                        f"Widen it to at least VARCHAR({_EDGE_ID_STR_LEN}) before "
                        "opening this graph. See docs/SQL-upgrades.md."
                    )
            indexed = {
                index["column_names"][0]
                for index in inspector.get_indexes(table.name)
                if index["column_names"]
            }
            if not {self._edge_source_key, self._edge_target_key} <= indexed:
                warnings.warn(
                    f"{table.name} lacks an endpoint index. Edge lookups may "
                    "scan the table. See docs/SQL-upgrades.md.",
                    RuntimeWarning,
                    stacklevel=3,
                )

    @contextmanager
    def _mutation(self):
        with self._lock:
            self._ensure_open()
            if self._transaction_depth:
                yield
                return
            next_id = self._next_anonymous_id
            try:
                yield
                self._commit()
            except BaseException:
                self._next_anonymous_id = next_id
                self._connection.rollback()
                raise

    @contextmanager
    def transaction(self):
        """Group multiple mutations into one atomic commit."""
        with self._lock:
            self._ensure_open()
            outermost = self._transaction_depth == 0
            next_id = self._next_anonymous_id
            self._transaction_depth += 1
            try:
                yield self
                if outermost:
                    self._commit()
            except BaseException:
                if outermost:
                    self._next_anonymous_id = next_id
                    self._connection.rollback()
                raise
            finally:
                self._transaction_depth -= 1

    @property
    def _cache_reads(self):
        return not self._closed and self._transaction_depth == 0

    def _ensure_open(self):
        if self._closed:
            raise RuntimeError("SQLBackend is closed")

    def __enter__(self):
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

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
        if yes_i_am_sure:
            self._node_table.drop(self._engine)
            self._edge_table.drop(self._engine)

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
        with self._mutation():
            if self.has_node(node_name):
                existing_metadata = self.get_node_by_id(node_name)
                existing_metadata.update(metadata)
                self._connection.execute(
                    self._node_table.update().where(
                        self._node_table.c[self._primary_key] == str(node_name)
                    ),
                    parameters={"_metadata": existing_metadata},
                )
            else:
                self._connection.execute(
                    self._node_table.insert(),
                    parameters={
                        self._primary_key: str(node_name),
                        "_metadata": metadata,
                    },
                )
        return node_name

    def _add_anonymous_nodes(self, count):
        if count > 0:
            with self._mutation():
                return super()._add_anonymous_nodes(count)

    def _try_create_node(self, node: int) -> bool:
        # Let the primary key decide, even if a competing insert arrives
        # between probes. Keep a collision from aborting the caller's transaction.
        statement = self._node_table.insert()
        if self._engine.dialect.name == "sqlite":
            # ABORT rolls back just this statement, even on a legacy table
            # declared with ON CONFLICT REPLACE. No per-node savepoint needed.
            statement = statement.prefix_with("OR ABORT")
            savepoint = nullcontext()
        else:
            savepoint = self._connection.begin_nested()
        try:
            with savepoint:
                result = self._connection.execute(
                    statement, {self._primary_key: str(node), "_metadata": {}}
                )
                if result.rowcount != 1:
                    raise RuntimeError("Could not confirm insertion of a new node")
        except sqlalchemy.exc.IntegrityError:
            if self.has_node(node):
                return False
            raise
        return True

    @cached_property
    def _insert_or_ignore_node(self):
        if self._engine.dialect.name == "sqlite":
            return self._node_table.insert().prefix_with("OR IGNORE")
        if self._engine.dialect.name in {"mysql", "mariadb"}:
            return self._node_table.insert().prefix_with("IGNORE")
        return None

    def _insert_missing_endpoints(self, nodes):
        statement = self._insert_or_ignore_node
        if statement is not None:
            rows = [{self._primary_key: str(node), "_metadata": {}} for node in nodes]
            if rows:
                self._connection.execute(statement, rows)
            return

        for node in nodes:
            node = str(node)
            if not self.has_node(node):
                self._connection.execute(
                    self._node_table.insert(),
                    parameters={self._primary_key: node, "_metadata": {}},
                )

    def add_nodes_from(self, nodes_for_adding, **attr):
        nodes = [
            {
                self._primary_key: str(node),
                "_metadata": {**attr, **metadata},
            }
            for node, metadata in nodes_for_adding
        ]

        with self._mutation():
            self._connection.execute(self._node_table.insert(), nodes)

    def _upsert_node(self, node_name: Hashable, metadata: dict) -> Hashable:
        """
        Add a new node to the graph, or update an existing one.

        Arguments:
            node_name (Hashable): The ID of the node
            metadata (dict: None): An optional dictionary of metadata

        Returns:
            Hashable: The ID of this node, as inserted

        """
        node_exists = self.has_node(node_name)
        if node_exists:
            self._connection.execute(
                self._node_table.update().where(
                    self._node_table.c[self._primary_key] == str(node_name)
                ),
                parameters={"_metadata": metadata},
            )
        else:
            self._connection.execute(
                self._node_table.insert(),
                parameters={
                    self._primary_key: str(node_name),
                    "_metadata": metadata,
                },
            )

    def remove_node(self, u: Hashable) -> None:
        """
        Removes nodes and related edges for name.

        Args:
            u (Hashable): id of the node
        """

        with self._mutation():
            statement = delete(self._node_table).where(
                self._node_table.c[self._primary_key] == str(u)
            )
            self._connection.execute(statement)

            statement = delete(self._edge_table).where(
                or_(
                    self._edge_table.c[self._edge_source_key] == str(u),
                    self._edge_table.c[self._edge_target_key] == str(u),
                )
            )
            self._connection.execute(statement)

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
            sql = self._node_table.select()
        else:
            sql = self._node_table.select().with_only_columns(
                self._node_table.c[self._primary_key]
            )

        results = []
        for x in self._connection.execute(sql):
            results.append(x if include_metadata else x[0])

        return results

    @cached_property
    def _node_lookup(self):
        pk = self._node_table.c[self._primary_key]
        return select(pk).where(pk == sqlalchemy.bindparam("node_id"))

    def has_node(self, u: Hashable) -> bool:
        """
        Return true if the node exists in the graph.

        Arguments:
            u (Hashable): The ID of the node to check

        Returns:
            bool: True if the node exists
        """
        # Keep the shared connection locked until the cursor is consumed.
        with self._lock:
            result = self._connection.execute(self._node_lookup, {"node_id": str(u)})
            return result.first() is not None

    def _edge_pair(self, u, v):
        u, v = str(u), str(v)
        return (u, v) if self._directed or u <= v else (v, u)

    @cached_property
    def _single_edge_lookup(self):
        # Reuse the statement, but always check both ID and endpoints. Another
        # writer can add legacy rows even after we open an empty graph.
        table = self._edge_table
        pk = table.c[self._primary_key]
        source = table.c[self._edge_source_key]
        target = table.c[self._edge_target_key]
        u, v = sqlalchemy.bindparam("u"), sqlalchemy.bindparam("v")
        predicate = (pk == sqlalchemy.bindparam("forward_id")) | (
            (source == u) & (target == v)
        )
        if not self._directed:
            predicate |= (pk == sqlalchemy.bindparam("reverse_id")) | (
                (source == v) & (target == u)
            )
        return table.select().where(predicate)

    def _existing_edges(self, pairs):
        # Legacy IDs cannot be parsed unambiguously, and old DataFrame imports
        # could format an ID differently from the stored endpoints.
        table = self._edge_table
        source = table.c[self._edge_source_key]
        target = table.c[self._edge_target_key]
        pk = table.c[self._primary_key]
        if len(pairs) == 1:
            u, v = next(iter(pairs))
            keys = {"forward_id": edge_identity(u, v)}
            by_id = {keys["forward_id"]: (u, v)}
            if not self._directed:
                keys["reverse_id"] = edge_identity(v, u)
                by_id[keys["reverse_id"]] = (v, u)
            rows = self._connection.execute(
                self._single_edge_lookup, {"u": u, "v": v, **keys}
            )
        else:
            orientations = set(pairs)
            if not self._directed:
                orientations.update((v, u) for u, v in pairs)
            by_id = {edge_identity(u, v): (u, v) for u, v in orientations}
            if self._engine.dialect.name in {
                "sqlite",
                "mysql",
                "mariadb",
                "postgresql",
            }:
                endpoints = sqlalchemy.tuple_(source, target).in_(orientations)
            else:
                endpoints = or_(
                    *[(source == u) & (target == v) for u, v in orientations]
                )
            rows = self._connection.execute(
                table.select().where(or_(pk.in_(by_id.keys()), endpoints))
            )
        existing = {}
        for row in rows.mappings():
            pair = self._edge_pair(row[source], row[target])
            # A case-insensitive collation can return additional endpoint pairs.
            if pair not in pairs and row[pk] not in by_id:
                continue
            if pair not in pairs or (
                row[pk].startswith("v1_")
                and row[pk] != edge_identity(row[source], row[target])
            ):
                expected = by_id.get(row[pk])
                if (
                    expected is None
                    or self._engine.dialect.name != "sqlite"
                    or not _matches_sqlite_endpoint(row[source], expected[0])
                    or not _matches_sqlite_endpoint(row[target], expected[1])
                ):
                    raise ValueError(f"Edge ID {row[pk]!r} has conflicting endpoints")
                pair = self._edge_pair(*expected)
            if pair in existing:
                raise ValueError(
                    f"Multiple edges for {pair!r} in {table.name}. Reconcile IDs "
                    f"{existing[pair][pk]!r} and {row[pk]!r} "
                    "before using this edge. See docs/SQL-upgrades.md."
                )
            existing[pair] = row
        return existing

    @cached_property
    def _edge_insert(self):
        return self._edge_table.insert()

    def _write_edges(self, edges, *, insert_only=False):
        # Fold repeated inputs in order but keep the first stored orientation.
        batch = {}
        for u, v, metadata in edges:
            pair = self._edge_pair(u, v)
            if pair not in batch:
                batch[pair] = {
                    self._primary_key: edge_identity(u, v),
                    self._edge_source_key: str(u),
                    self._edge_target_key: str(v),
                    "_metadata": {},
                }
            batch[pair]["_metadata"].update(metadata)

        if not batch:
            return batch
        if insert_only:
            self._apply_edges(batch, insert_only=True)
        else:
            # Keep bulk writes atomic and retry a competing insert against
            # the winning row after rolling back the savepoint.
            try:
                with self._connection.begin_nested():
                    self._apply_edges(batch)
            except sqlalchemy.exc.IntegrityError:
                with self._connection.begin_nested():
                    self._apply_edges(batch)
        return batch

    def _apply_edges(self, batch, *, insert_only=False):
        table = self._edge_table
        pk = table.c[self._primary_key]
        # Empty tables need no per-edge lookup during an initial import.
        if (
            len(batch) > 1
            and self._connection.execute(select(pk).limit(1)).first() is None
        ):
            self._connection.execute(self._edge_insert, list(batch.values()))
            return

        # SQLAlchemy reserves column names for the SET clause.
        id_param = "_existing_id"
        while id_param in table.c:
            id_param = "_" + id_param
        pairs = list(batch)
        for start in range(0, len(pairs), _EDGE_LOOKUP_BATCH):
            chunk = pairs[start : start + _EDGE_LOOKUP_BATCH]
            existing = self._existing_edges(set(chunk))
            inserts = []
            updates = []
            for pair in chunk:
                row = batch[pair]
                stored = existing.get(pair)
                if stored is not None:
                    row[self._primary_key] = stored[pk]
                if stored is None or insert_only:
                    inserts.append(row)
                else:
                    updates.append(
                        {
                            id_param: stored[pk],
                            "_metadata": {
                                **self._attributes(stored["_metadata"]),
                                **row["_metadata"],
                            },
                        }
                    )
            if inserts:
                self._connection.execute(self._edge_insert, inserts)
            if updates:
                self._connection.execute(
                    table.update().where(pk == sqlalchemy.bindparam(id_param)),
                    updates,
                )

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
        with self._mutation():
            self._insert_missing_endpoints((u, v))
            # Explicit transactions deliberately reject duplicate single inserts.
            batch = self._write_edges(
                [(u, v, metadata)], insert_only=bool(self._transaction_depth)
            )
            return batch[self._edge_pair(u, v)][self._primary_key]

    def add_edges_from(self, ebunch_to_add, **attr):
        edges = []
        endpoints = set()
        for edge in ebunch_to_add:
            if len(edge) == 2:
                u, v = edge
                metadata = {}
            else:
                u, v, metadata = edge
            endpoints.update((str(u), str(v)))
            edges.append((u, v, {**attr, **metadata}))

        with self.transaction():
            self._insert_missing_endpoints(endpoints)
            self._write_edges(edges)

    def all_edges_as_iterable(
        self, include_metadata: bool = False, *, order_by_id: bool = False
    ) -> Generator:
        """
        Get a list of all edges in this graph, arbitrary sort.

        Arguments:
            include_metadata (bool: False): Whether to include edge metadata
            order_by_id: Match the neighbor order used by adjacency queries.

        Returns:
            Generator: A generator of all edges (arbitrary sort)
        """

        columns = [
            self._edge_table.c[self._edge_source_key],
            self._edge_table.c[self._edge_target_key],
        ]

        if include_metadata:
            columns.append(self._edge_table.c["_metadata"])

        sql = self._edge_table.select().with_only_columns(*columns)
        if order_by_id:
            sql = sql.order_by(self._edge_table.c[self._primary_key])
        return self._connection.execute(sql).fetchall()

    @staticmethod
    def _attributes(data):
        # Existing rows can have null metadata, including from add_node(u, None).
        return {} if data is None else data

    def _update_attributes(self, ids, changes):
        if not all(isinstance(key, str) for key in changes):
            raise TypeError("SQL attribute names must be strings")
        with self._mutation():
            if len(ids) == 1:
                table = self._node_table
                key = str(ids[0])
                data = self.get_node_by_id(key)
            else:
                # Stringifying a binary neighbor can target a different edge.
                if not all(isinstance(node, str) for node in ids):
                    raise ValueError(
                        "Reconcile non-text endpoints before editing SQL edge "
                        "attributes. See docs/SQL-upgrades.md."
                    )
                # Keep the original key and reject ambiguous legacy edges.
                table = self._edge_table
                pair = self._edge_pair(*ids)
                row = self._existing_edges({pair})[pair]
                key, data = row[self._primary_key], self._attributes(row["_metadata"])
            result = self._connection.execute(
                table.update().where(table.c[self._primary_key] == key),
                parameters={"_metadata": {**data, **changes}},
            )
            if result.rowcount == 0:
                raise KeyError(ids)

    def get_node_by_id(self, node_name: Hashable):
        """
        Return the data associated with a node.

        Arguments:
            node_name (Hashable): The node ID to look up

        Returns:
            dict: The metadata associated with this node

        """

        res = self._connection.execute(
            self._node_table.select().where(
                self._node_table.c[self._primary_key] == str(node_name)
            )
        ).fetchone()

        if res:
            return self._attributes(res._metadata)

        raise KeyError(f"Node {node_name} not found")

    def get_edge_by_id(self, u: Hashable, v: Hashable):
        """
        Get an edge by its source and target IDs.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID

        Returns:
            dict: Metadata associated with this edge

        """
        pair = self._edge_pair(u, v)
        with self._lock:
            result = self._existing_edges({pair}).get(pair)
        if result:
            return self._attributes(result["_metadata"])
        raise KeyError(f"Edge {u}-{v} not found.")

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

        if self._directed:
            res = self._connection.execute(
                self._edge_table.select()
                .where(self._edge_table.c[self._edge_source_key] == str(u))
                .order_by(self._edge_table.c[self._primary_key])
            ).fetchall()
        else:
            res = self._connection.execute(
                self._edge_table.select()
                .where(
                    or_(
                        (self._edge_table.c[self._edge_source_key] == str(u)),
                        (self._edge_table.c[self._edge_target_key] == str(u)),
                    )
                )
                .order_by(self._edge_table.c[self._primary_key])
            ).fetchall()

        res = [x._asdict() for x in res]

        if include_metadata:
            return TextKeyDict(
                (
                    r[self._edge_source_key]
                    if r[self._edge_source_key] != str(u)
                    else r[self._edge_target_key],
                    self._attributes(r["_metadata"]),
                )
                for r in res
            )

        return iter(
            [
                (
                    r[self._edge_source_key]
                    if r[self._edge_source_key] != str(u)
                    else r[self._edge_target_key]
                )
                for r in res
            ]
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
        if self._directed:
            res = self._connection.execute(
                self._edge_table.select()
                .where(self._edge_table.c[self._edge_target_key] == str(u))
                .order_by(self._edge_table.c[self._primary_key])
            ).fetchall()
        else:
            res = self._connection.execute(
                self._edge_table.select()
                .where(
                    or_(
                        (self._edge_table.c[self._edge_target_key] == str(u)),
                        (self._edge_table.c[self._edge_source_key] == str(u)),
                    )
                )
                .order_by(self._edge_table.c[self._primary_key])
            ).fetchall()

        res = [x._asdict() for x in res]

        if include_metadata:
            return TextKeyDict(
                (
                    r[self._edge_source_key]
                    if r[self._edge_source_key] != str(u)
                    else r[self._edge_target_key],
                    self._attributes(r["_metadata"]),
                )
                for r in res
            )

        return iter(
            [
                (
                    r[self._edge_source_key]
                    if r[self._edge_source_key] != str(u)
                    else r[self._edge_target_key]
                )
                for r in res
            ]
        )

    def get_node_count(self) -> int:
        """
        Get an integer count of the number of nodes in this graph.

        Arguments:
            None

        Returns:
            int: The count of nodes

        """
        return self._connection.execute(
            select(func.count()).select_from(self._node_table)
        ).scalar()

    def get_edge_count(self) -> int:
        """
        Get an integer count of the number of edges in this graph.

        Arguments:
            None

        Returns:
            int: The count of edges

        """
        return self._connection.execute(
            select(func.count()).select_from(self._edge_table)
        ).scalar()

    def existing_node_keys(self, keys):
        pk = self._node_table.c[self._primary_key]
        known = set()
        for batch in _degree_batches(keys):
            query = select(pk).where(pk.in_(batch))
            known.update(self._connection.execute(query).scalars())
        return known

    def degree_counts(self, nodes=None, direction=None, weight=None):
        counts = {}
        for batch in _degree_batches(nodes):
            counts.update(self._degree_counts(batch, direction, weight))
        return counts

    def _degree_counts(self, nodes, direction, weight):
        if weight is not None:
            source = self._edge_table.c[self._edge_source_key]
            target = self._edge_table.c[self._edge_target_key]
            query = select(source, target, self._edge_table.c["_metadata"])
            if nodes is not None:
                if direction == "in":
                    query = query.where(target.in_(nodes))
                elif direction == "out":
                    query = query.where(source.in_(nodes))
                else:
                    query = query.where(or_(source.in_(nodes), target.in_(nodes)))
            with self._lock:
                edges = self._connection.execute(query)
                return self._count_degrees(edges, nodes, direction, weight)
        if not self._directed:
            return self._undirected_degrees(nodes)
        if direction == "out":
            return self.out_degrees(nodes)
        counts = self.in_degrees(nodes)
        if direction != "in":
            for node, value in self.out_degrees(nodes).items():
                counts[node] = counts.get(node, 0) + value
        return counts

    def out_degrees(self, nbunch=None):
        """
        Return the in-degree of each node in the graph.

        Arguments:
            nbunch (Iterable): The nodes to get the in-degree of

        Returns:
            dict: A dictionary of node: in-degree pairs

        """

        if not self._directed:
            return self._undirected_degrees(nbunch)

        if nbunch is None:
            where_clause = None
        elif isinstance(nbunch, (list, tuple)):
            where_clause = self._edge_table.c[self._edge_source_key].in_(
                [str(x) for x in nbunch]
            )
        else:
            # single node:
            where_clause = self._edge_table.c[self._edge_source_key] == str(nbunch)

        query = (
            select(self._edge_table.c[self._edge_source_key], func.count())
            .select_from(self._edge_table)
            .group_by(self._edge_table.c[self._edge_source_key])
        )

        if where_clause is not None:
            query = query.where(where_clause)

        results = TextKeyDict((r[0], r[1]) for r in self._connection.execute(query))

        if nbunch is not None and not isinstance(nbunch, (list, tuple)):
            return results.get(nbunch, 0)
        return results

    def in_degrees(self, nbunch=None):
        """
        Return the in-degree of each node in the graph.

        Arguments:
            nbunch (Iterable): The nodes to get the in-degree of

        Returns:
            dict: A dictionary of node: in-degree pairs

        """

        if not self._directed:
            return self._undirected_degrees(nbunch)

        if nbunch is None:
            where_clause = None
        elif isinstance(nbunch, (list, tuple)):
            where_clause = self._edge_table.c[self._edge_target_key].in_(
                [str(x) for x in nbunch]
            )
        else:
            # single node:
            where_clause = self._edge_table.c[self._edge_target_key] == str(nbunch)

        query = (
            select(self._edge_table.c[self._edge_target_key], func.count())
            .select_from(self._edge_table)
            .group_by(self._edge_table.c[self._edge_target_key])
        )

        if where_clause is not None:
            query = query.where(where_clause)

        results = TextKeyDict((r[0], r[1]) for r in self._connection.execute(query))

        if nbunch is not None and not isinstance(nbunch, (list, tuple)):
            return results.get(nbunch, 0)
        return results

    def _undirected_degrees(self, nbunch=None):
        endpoints = select(
            self._edge_table.c[self._edge_source_key].label("node")
        ).union_all(
            select(self._edge_table.c[self._edge_target_key].label("node"))
        ).subquery()
        query = select(endpoints.c.node, func.count()).group_by(endpoints.c.node)

        requested = None
        if isinstance(nbunch, (list, tuple)):
            requested = list(nbunch)
            query = query.where(
                endpoints.c.node.in_([str(node) for node in requested])
            )
        elif nbunch is not None:
            query = query.where(endpoints.c.node == str(nbunch))

        results = {row[0]: row[1] for row in self._connection.execute(query)}
        if requested is not None:
            return {node: results.get(str(node), 0) for node in requested}
        if nbunch is not None:
            return results.get(str(nbunch), 0)
        return results

    def ingest_from_edgelist_dataframe(
        self, edgelist: pd.DataFrame, source_column: str, target_column: str
    ) -> dict:
        """
        Ingest an edgelist from a Pandas DataFrame.

        """
        # Produce edge list:

        edge_tic = time.time()
        edge_columns = [
            c for c in edgelist.columns if c not in [source_column, target_column]
        ]
        sources = [str(value) for value in edgelist[source_column].tolist()]
        targets = [str(value) for value in edgelist[target_column].tolist()]
        edge_metadata = (
            edgelist[edge_columns].to_dict("records")
            if edge_columns
            else [{} for _ in range(len(edgelist))]
        )

        with self.transaction():
            self._write_edges(zip(sources, targets, edge_metadata))
            edge_toc = time.time() - edge_tic
            node_tic = time.time()
            # Use the exact text stored on the edges. Concatenating the original
            # columns could convert integer IDs to floats.
            nodes = dict.fromkeys(sources + targets)
            node_rows = [{self._primary_key: node, "_metadata": {}} for node in nodes]
            if node_rows:
                insert = self._insert_or_ignore_node
                if insert is None:
                    insert = self._node_table.insert()
                    existing_nodes = set(
                        self._connection.execute(
                            select(self._node_table.c[self._primary_key]).where(
                                self._node_table.c[self._primary_key].in_(
                                    [row[self._primary_key] for row in node_rows]
                                )
                            )
                        ).scalars()
                    )
                    node_rows = [
                        row
                        for row in node_rows
                        if row[self._primary_key] not in existing_nodes
                    ]
                if node_rows:
                    self._connection.execute(insert, node_rows)

        return {
            "node_count": len(nodes),
            "node_duration": time.time() - node_tic,
            "edge_count": len(edgelist),
            "edge_duration": edge_toc,
        }

    def _commit(self):
        self._connection.commit()
        # Also invalidate caches when callers write via the SQL backend itself
        # (including the object yielded by transaction()).
        self._cache_revision += 1

    def commit(self):
        with self._lock:
            self._ensure_open()
            if self._connection.in_transaction():
                self._commit()

    def close(self):
        with self._lock:
            if self._closed:
                return
            if self._connection.in_transaction():
                self._connection.rollback()
            self._connection.close()
            self._engine.dispose()
            self._closed = True
