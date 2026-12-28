from concurrent.futures import ThreadPoolExecutor
from typing import Collection, Hashable, Optional
import time
import warnings

import pandas as pd
import boto3
from boto3.dynamodb.conditions import Key
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer

from .backend import Backend
from ._dynamodb_indexes import (
    GUIDE,
    SOURCE_INDEX as _EDGE_SOURCE_INDEX,
    TARGET_INDEX as _EDGE_TARGET_INDEX,
    index_definition,
    index_statuses,
    upgrade_indexes,
)
from ._edge_identity import edge_identity
from ._node_id import TextKeyDict


_DEFAULT_DYNAMODB_URL = "http://localhost:4566"
# Both BatchGetItem and TransactWriteItems accept up to 100 items.
_ITEM_LIMIT = 100
_MAX_KEY_BYTES = 2048
_MAX_WORKERS = 8


def _undirected_pair(u, v):
    u, v = str(u), str(v)
    return (u, v) if u <= v else (v, u)


def _ingest_batches(edgelist, source, target, directed):
    """Budget one key per distinct edge and one per previously unseen endpoint."""
    seen = set()
    nodes = set()
    edges = {}
    fields = [c for c in edgelist.columns if c not in (source, target)]
    for start in range(0, len(edgelist), _ITEM_LIMIT):
        batch = edgelist.iloc[start : start + _ITEM_LIMIT]
        for row in batch.to_dict("records"):
            u, v = str(row[source]), str(row[target])
            pair = (u, v) if directed else _undirected_pair(u, v)
            new_nodes = set(pair) - seen
            size = len(edges) + len(nodes) + len(new_nodes) + int(pair not in edges)
            if size > _ITEM_LIMIT:
                yield nodes, edges
                nodes = set()
                edges = {}
            seen.update(new_nodes)
            nodes.update(new_nodes)
            # Keep the first orientation, but take attributes from the last row.
            if pair in edges:
                u, v, _ = edges[pair]
            edges[pair] = u, v, {key: row[key] for key in fields}
    if edges:
        yield nodes, edges


def _independent_batches(batches):
    """Wait for new endpoints and repeated edges before starting dependent writes."""
    group = []
    pending_nodes = set()
    pending_edges = set()
    for nodes, edges in batches:
        if (
            len(group) == _MAX_WORKERS
            or not pending_edges.isdisjoint(edges)
            or any(node in pending_nodes for pair in edges for node in pair)
        ):
            yield group
            group = []
            pending_nodes.clear()
            pending_edges.clear()
        group.append((nodes, edges))
        pending_nodes.update(nodes)
        pending_edges.update(edges)
    if group:
        yield group


def _set_attributes(attributes: dict, *, keep=()) -> dict:
    """Alias every field so reserved words and dots are literal attribute names."""
    assignments = []
    names = {}
    values = {}
    for i, (name, value) in enumerate(attributes.items()):
        value_ref = f"if_not_exists(#k{i}, :v{i})" if name in keep else f":v{i}"
        assignments.append(f"#k{i} = {value_ref}")
        names[f"#k{i}"] = name
        values[f":v{i}"] = value
    return {
        "UpdateExpression": "SET " + ", ".join(assignments),
        "ExpressionAttributeNames": names,
        "ExpressionAttributeValues": values,
    }


def _describe_table(table_name, client):
    try:
        return client.describe_table(TableName=table_name)["Table"]
    except client.exceptions.ResourceNotFoundException:
        return None


def _create_dynamo_table(
    table_name: str,
    primary_key: str,
    client,
    read_write_units: Optional[int] = None,
    index_keys: tuple[str, ...] = (),
):
    if read_write_units is not None:
        raise NotImplementedError("Non-on-demand billing is not currently supported.")

    table_kwargs = {
        "TableName": table_name,
        "KeySchema": [
            {"AttributeName": primary_key, "KeyType": "HASH"},
        ],
        "AttributeDefinitions": [
            {"AttributeName": primary_key, "AttributeType": "S"},
            *[
                {"AttributeName": index_key, "AttributeType": "S"}
                for index_key in index_keys
            ],
        ],
        "BillingMode": "PAY_PER_REQUEST",
    }
    if index_keys:
        table_kwargs["GlobalSecondaryIndexes"] = [
            index_definition(name, key)
            for name, key in zip((_EDGE_SOURCE_INDEX, _EDGE_TARGET_INDEX), index_keys)
        ]

    return client.create_table(
        **table_kwargs,
    )


class DynamoDBBackend(Backend):
    """
    A graph datastore that uses DynamoDB for persistence and queries.

    Use a consistent directed setting for each pair of tables, and upgrade all
    writers together. Older writers can still create a reversed duplicate.
    Undirected edges retain their first stored orientation. If both orientations
    already exist, reconcile the two records before using that edge.

    """

    _stores_ids_as_text = True
    _source_index_error = None

    def __init__(
        self,
        directed: bool = False,
        node_table_name: str = None,
        edge_table_name: str = None,
        dynamodb_url: str = _DEFAULT_DYNAMODB_URL,
        aws_access_key_id: str = "",
        aws_secret_access_key: str = "",
        primary_key: str = "ID",
    ) -> None:
        """
        Create a new dynamodb-backed graph store.

        Arguments:
            node_table_name (str: "grand_Nodes"): The name to use for the node
                table in DynamoDB.
            edge_table_name (str: "grand_Edges"): The name to use for the edge
                table in DynamoDB.
            dynamodb_url (str: _DEFAULT_DYNAMODB_URL): The URL to use for the
                DynamoDB resource. Defaults to AWS us-east-1.
            primary_key (str: "ID"): The default primary key to use for the
                tables. Note that this key cannot exist in your metadata dicts.

        """
        self._directed = directed
        self._node_table_name = node_table_name or "grand_Nodes"
        self._edge_table_name = edge_table_name or "grand_Edges"

        self._primary_key = primary_key
        self._edge_source_key = "Source"
        self._edge_target_key = "Target"

        self._resource = boto3.resource(
            "dynamodb",
            endpoint_url=dynamodb_url,
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
        )
        self._client = boto3.client(
            "dynamodb",
            endpoint_url=dynamodb_url,
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
        )

        edge_schema = _describe_table(self._edge_table_name, self._client)
        if edge_schema is not None:
            self._check_edge_indexes(edge_schema)

        if _describe_table(self._node_table_name, self._client) is None:
            node_creation_response = _create_dynamo_table(
                self._node_table_name, self._primary_key, self._resource
            )
            # Await table creation:
            if node_creation_response:
                node_creation_response.meta.client.get_waiter("table_exists").wait(
                    TableName=self._node_table_name
                )

        if edge_schema is None:
            edge_creation_response = _create_dynamo_table(
                self._edge_table_name,
                self._primary_key,
                self._resource,
                index_keys=(self._edge_source_key, self._edge_target_key),
            )
            # Await table creation:
            if edge_creation_response:
                edge_creation_response.meta.client.get_waiter("table_exists").wait(
                    TableName=self._edge_table_name
                )

        self._node_table = self._resource.Table(self._node_table_name)
        self._edge_table = self._resource.Table(self._edge_table_name)

    def _check_edge_indexes(self, table):
        statuses = index_statuses(table, self._primary_key)
        unavailable = {k: v for k, v in statuses.items() if v != "ACTIVE"}
        if not unavailable:
            return

        details = ", ".join(f"{name} is {state}" for name, state in unavailable.items())
        message = (
            f"{self._edge_table_name}: {details}. Pause writers, run "
            f"upgrade_edge_indexes() and reopen the graph. See {GUIDE}."
        )
        warnings.warn(message, RuntimeWarning, stacklevel=3)
        if _EDGE_SOURCE_INDEX in unavailable:
            self._source_index_error = message

        # Keep independent operations (including repairs by primary key)
        # available. Healthy graphs need no per-query schema checks.
        query = self._query_edges

        def checked_query(index_name, key, value):
            if index_name in unavailable:
                raise RuntimeError(message)
            return query(index_name, key, value)

        self._query_edges = checked_query

    def upgrade_edge_indexes(self, *, timeout: float = 900) -> None:
        """Scan all edge keys and build missing indexes on an on-demand table.

        Pause writers first. This explicit operation incurs read and index
        costs. Wait up to `timeout` seconds for builds and reopen the graph
        after success. A timeout does not cancel a build. It is safe to rerun.
        See docs/DynamoDB-upgrades.md.
        """
        upgrade_indexes(self._client, self._edge_table_name, self._primary_key, timeout)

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
            self._node_table.delete()
            self._edge_table.delete()

    def _new_node(self, key) -> dict:
        return {
            "Item": {self._primary_key: key},
            "ConditionExpression": "attribute_not_exists(#pk)",
            "ExpressionAttributeNames": {"#pk": self._primary_key},
        }

    def add_node(self, node_name: Hashable, metadata: dict):
        """Create a node or update just the supplied attributes."""
        if self._primary_key in metadata:
            raise KeyError(f"'{self._primary_key}' is reserved for the node ID")
        if metadata:
            return self._node_table.update_item(
                Key={self._primary_key: str(node_name)}, **_set_attributes(metadata)
            )

        try:
            return self._node_table.put_item(**self._new_node(str(node_name)))
        except self._client.exceptions.ConditionalCheckFailedException:
            # The node is already present and there is nothing to update.
            pass

    def _try_create_node(self, node: int) -> bool:
        try:
            self._node_table.put_item(**self._new_node(str(node)))
        except self._client.exceptions.ConditionalCheckFailedException:
            return False
        return True

    def _scan_table(self, table, scan_kwargs: dict = None):
        done = False
        start_key = None
        results = []
        scan_kwargs = scan_kwargs or {}
        while not done:
            if start_key:
                scan_kwargs["ExclusiveStartKey"] = start_key
            response = table.scan(**scan_kwargs)
            results += response.get("Items", [])
            start_key = response.get("LastEvaluatedKey", None)
            done = start_key is None
        return results

    def _query_edges(self, index_name: str, key: str, value: Hashable):
        results = []
        query_kwargs = {
            "IndexName": index_name,
            "KeyConditionExpression": Key(key).eq(str(value)),
        }
        while True:
            response = self._edge_table.query(**query_kwargs)
            results.extend(response.get("Items", []))
            start_key = response.get("LastEvaluatedKey")
            if start_key is None:
                return results
            query_kwargs["ExclusiveStartKey"] = start_key

    def _incident_edges(self, u: Hashable):
        outgoing = self._query_edges(_EDGE_SOURCE_INDEX, self._edge_source_key, u)
        incoming = self._query_edges(_EDGE_TARGET_INDEX, self._edge_target_key, u)
        return self._undirected_edges([*outgoing, *incoming]).values()

    def _undirected_edges(self, items):
        """Use one record per pair for point reads, writes, scans and indexes."""
        pk = self._primary_key
        source, target = self._edge_source_key, self._edge_target_key
        edges = {}
        for item in items:
            u, v = str(item[source]), str(item[target])
            pair = _undirected_pair(u, v)
            previous = edges.get(pair)
            if previous is None or previous[pk] == item[pk]:
                edges[pair] = item  # A loop appears in both indexes.
                continue
            # An earlier import may have left a legacy copy alongside
            # the current ID for exactly the same ordered endpoints.
            legacy = f"__{u}__{v}"
            if (
                (str(previous[source]), str(previous[target])) == (u, v)
                and legacy in (previous[pk], item[pk])
            ):
                current = item if previous[pk] == legacy else previous
                if current[pk] in (edge_identity(u, v), edge_identity(*pair)):
                    edges[pair] = current
                    continue
            raise ValueError(
                f"Multiple edges for {pair!r} in {self._edge_table_name}. "
                f"Reconcile records {previous[pk]!r} and {item[pk]!r} "
                "before using this undirected edge."
            )
        return edges

    def _all_edge_items(self):
        items = self._scan_table(self._edge_table)
        return items if self._directed else self._undirected_edges(items).values()

    def all_nodes_as_iterable(self, include_metadata: bool = False) -> Collection:
        """
        Get a generator of all of the nodes in this graph.

        Arguments:
            include_metadata (bool: False): Whether to include node metadata in
                the response

        Returns:
            Generator: A generator of all nodes (arbitrary sort)

        """
        return [
            (
                (
                    node[self._primary_key],
                    {k: v for k, v in node.items() if k not in [self._primary_key]},
                )
                if include_metadata
                else node[self._primary_key]
            )
            for node in self._scan_table(self._node_table)
        ]

    def has_node(self, u: Hashable) -> bool:
        """
        Return true if the node exists in the graph.

        Arguments:
            u (Hashable): The ID of the node to check

        Returns:
            bool: True if the node exists
        """
        response = self._node_table.get_item(
            Key={self._primary_key: str(u)},
        )
        return "Item" in response

    def _edge_item(self, u: Hashable, v: Hashable):
        if not self._directed:
            pair = _undirected_pair(u, v)
            _, items = self._undirected_keys((), [pair], include_metadata=True)
            return items.get(pair)

        u, v = str(u), str(v)
        current = edge_identity(u, v)
        # A stale miss could update a shadowed legacy row or create a duplicate.
        item = self._edge_table.get_item(
            Key={self._primary_key: current}, ConsistentRead=True
        ).get("Item")
        if item is None:
            # Keep the upgrade guard on directed misses before creating nodes.
            if self._source_index_error:
                raise RuntimeError(self._source_index_error)
            legacy = f"__{u}__{v}"
            if len(legacy.encode()) > _MAX_KEY_BYTES:
                return None
            item = self._edge_table.get_item(
                Key={self._primary_key: legacy}, ConsistentRead=True
            ).get("Item")
            if item is None:
                return None

        pair = str(item[self._edge_source_key]), str(item[self._edge_target_key])
        if pair == (u, v):
            return item
        if item[self._primary_key] == current:
            raise ValueError(f"Edge ID {current!r} has conflicting endpoints")
        return None  # A__B -> C and A -> B__C share a legacy key.

    def _edge_update(self, u, v, metadata, existing):
        for key in (self._primary_key, self._edge_source_key, self._edge_target_key):
            if key in metadata:
                raise KeyError(f"'{key}' is reserved for the edge ID or endpoints")
        if existing is not None and not self._directed:
            # Preserve older records' order, converting numeric endpoints to text.
            u, v = existing[self._edge_source_key], existing[self._edge_target_key]
        attributes = {
            self._edge_source_key: str(u),
            self._edge_target_key: str(v),
            **metadata,
        }
        keep = ()
        if existing is not None:
            edge_id = existing[self._primary_key]
        elif self._directed:
            edge_id = edge_identity(u, v)
        else:
            # Concurrent first writers use the same key. The first to commit
            # supplies the orientation, even when the other saw no record.
            edge_id = edge_identity(*_undirected_pair(u, v))
            keep = (self._edge_source_key, self._edge_target_key)
        update = {
            "Key": {self._primary_key: edge_id},
            **_set_attributes(attributes, keep=keep),
        }
        if edge_id.startswith("__"):
            # The first two assignments are Source and Target. A colliding
            # legacy key may have changed owners since we read it. Compare
            # the stored types, as older tables allowed numeric endpoints.
            update["ConditionExpression"] = "#k0 = :src AND #k1 = :dst"
            values = update["ExpressionAttributeValues"]
            values[":src"] = existing[self._edge_source_key]
            values[":dst"] = existing[self._edge_target_key]
        return update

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
        if self._directed:
            update = self._edge_update(u, v, metadata, self._edge_item(u, v))
            missing = (node for node in (u, v) if not self.has_node(node))
        else:
            pair = _undirected_pair(u, v)
            missing, items = self._undirected_keys(set(pair), [pair])
            update = self._edge_update(u, v, metadata, items.get(pair))
        for node in missing:
            self.add_node(node, {})

        return self._edge_table.update_item(**update)

    def all_edges_as_iterable(self, include_metadata: bool = False) -> Collection:
        """
        Get a list of all edges in this graph, arbitrary sort.

        Arguments:
            include_metadata (bool: False): Whether to include edge metadata

        Returns:
            Generator: A generator of all edges (arbitrary sort)

        """
        return [
            (
                (edge[self._edge_source_key], edge[self._edge_target_key], edge)
                if include_metadata
                else (edge[self._edge_source_key], edge[self._edge_target_key])
            )
            for edge in self._all_edge_items()
        ]

    def get_node_by_id(self, node_name: Hashable):
        """
        Return the data associated with a node.

        Arguments:
            node_name (Hashable): The node ID to look up

        Returns:
            dict: The metadata associated with this node

        """
        response = self._node_table.get_item(Key={self._primary_key: str(node_name)})

        item = response["Item"]
        item.pop(self._primary_key)
        return item

    def get_edge_by_id(self, u: Hashable, v: Hashable):
        """
        Get an edge by its source and target IDs.

        Arguments:
            u (Hashable): The source node ID
            v (Hashable): The target node ID

        Returns:
            dict: Metadata associated with this edge

        """
        item = self._edge_item(u, v)
        if item is None:
            raise KeyError(f"Edge {u}-{v} not found.")
        item.pop(self._primary_key)
        item.pop(self._edge_source_key)
        item.pop(self._edge_target_key)
        return item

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
        u = str(u)
        if self._directed:
            res = self._query_edges(
                _EDGE_SOURCE_INDEX,
                self._edge_source_key,
                u,
            )

        else:
            res = self._incident_edges(u)

        if include_metadata:
            results = TextKeyDict()
            for item in res:
                key = (
                    item[self._edge_source_key]
                    if item[self._edge_source_key] != u
                    else item[self._edge_target_key]
                )
                item.pop(self._primary_key)
                item.pop(self._edge_source_key)
                item.pop(self._edge_target_key)
                results[key] = item
            return results
        return iter(
            [
                (
                    edge[self._edge_source_key]
                    if edge[self._edge_source_key] != u
                    else edge[self._edge_target_key]
                )
                for edge in res
            ]
        )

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
        u = str(u)
        if self._directed:
            res = self._query_edges(
                _EDGE_TARGET_INDEX,
                self._edge_target_key,
                u,
            )

        else:
            res = self._incident_edges(u)

        if include_metadata:
            results = TextKeyDict()
            for item in res:
                key = (
                    item[self._edge_source_key]
                    if item[self._edge_source_key] != u
                    else item[self._edge_target_key]
                )
                item.pop(self._primary_key)
                item.pop(self._edge_source_key)
                item.pop(self._edge_target_key)
                results[key] = item
            return results
        return iter(
            [
                (
                    edge[self._edge_source_key]
                    if edge[self._edge_source_key] != u
                    else edge[self._edge_target_key]
                )
                for edge in res
            ]
        )

    def get_node_count(self, *, exact: bool = False) -> int:
        """Return DynamoDB's approximate item count, which can lag writes.

        With exact=True, count the rows using a strongly consistent table scan.
        Pause writers for a stable count across pages.
        """
        if exact:
            options = {"Select": "COUNT", "ConsistentRead": True}
            count = 0
            while True:
                page = self._node_table.scan(**options)
                count += page["Count"]
                if not page.get("LastEvaluatedKey"):
                    return count
                options["ExclusiveStartKey"] = page["LastEvaluatedKey"]
        return self._client.describe_table(TableName=self._node_table_name)["Table"][
            "ItemCount"
        ]

    def get_edge_count(self) -> int:
        """Return DynamoDB's approximate physical item count.

        This can lag writes and includes shadowed legacy rows. Use
        `len(all_edges_as_iterable())` to count logical edges from a scan.
        """
        return self._client.describe_table(TableName=self._edge_table_name)["Table"][
            "ItemCount"
        ]

    def degree_counts(self, nodes=None, direction=None, weight=None):
        # The table scan includes keys that are absent from edge attributes.
        if weight in (self._primary_key, self._edge_source_key, self._edge_target_key):
            weight = None
        if weight is not None or not self._directed:
            return super().degree_counts(nodes, direction, weight)
        if direction == "in":
            return self.in_degrees(nodes)
        if direction == "out":
            return self.out_degrees(nodes)
        return self.degrees(nodes)

    def degrees(self, nbunch=None) -> Collection:
        if nbunch is not None and not isinstance(nbunch, (list, tuple)):
            return self.degree(nbunch)

        requested = None if nbunch is None else list(nbunch)
        degrees = {} if requested is None else {str(node): 0 for node in requested}
        for edge in self._all_edge_items():
            source = edge[self._edge_source_key]
            target = edge[self._edge_target_key]
            if not self._directed:
                source, target = str(source), str(target)
            if requested is None or source in degrees:
                degrees[source] = degrees.get(source, 0) + 1
            if (self._directed or target != source) and (
                requested is None or target in degrees
            ):
                degrees[target] = degrees.get(target, 0) + 1
        return degrees if requested is None else {n: degrees[str(n)] for n in requested}

    def in_degrees(self, nbunch=None) -> Collection:
        if not self._directed:
            return self.degrees(nbunch)
        return self._directed_bulk_degrees(nbunch, self._edge_target_key)

    def out_degrees(self, nbunch=None) -> Collection:
        if not self._directed:
            return self.degrees(nbunch)
        return self._directed_bulk_degrees(nbunch, self._edge_source_key)

    def _directed_bulk_degrees(self, nbunch, endpoint_key):
        if nbunch is not None and not isinstance(nbunch, (list, tuple)):
            if endpoint_key == self._edge_target_key:
                return super().in_degree(nbunch)
            return super().out_degree(nbunch)

        requested = None if nbunch is None else list(nbunch)
        degrees = {} if requested is None else {node: 0 for node in requested}
        requested_by_id = (
            None if requested is None else {str(node): node for node in requested}
        )
        for edge in self._scan_table(self._edge_table):
            endpoint = edge[endpoint_key]
            if requested_by_id is None:
                degrees[endpoint] = degrees.get(endpoint, 0) + 1
            elif endpoint in requested_by_id:
                degrees[requested_by_id[endpoint]] += 1
        return degrees

    # Ingesting

    def _batch_get_items(self, requests):
        """A partial response must not be mistaken for missing nodes or edges."""
        if not requests:
            return
        for attempt in range(6):
            if attempt:
                time.sleep(0.05 * 2 ** (attempt - 1))
            result = self._client.batch_get_item(RequestItems=requests)
            yield result["Responses"]
            requests = result.get("UnprocessedKeys")
            if not requests:
                return
        raise RuntimeError("DynamoDB did not return all requested graph keys")

    def _key_request(self, keys, *fields, include_metadata=False):
        """Project only keys and endpoint fields unless fetching metadata."""
        pk = self._primary_key
        request = {
            "Keys": [{pk: {"S": key}} for key in keys],
            "ConsistentRead": True,
        }
        if not include_metadata:
            names = {f"#k{i}": field for i, field in enumerate((pk, *fields))}
            request["ProjectionExpression"] = ", ".join(names)
            request["ExpressionAttributeNames"] = names
        return request

    def _undirected_keys(self, nodes, pairs, *, include_metadata=False):
        """Find both orders of current and legacy IDs without relying on indexes."""
        pk = self._primary_key
        source, target = self._edge_source_key, self._edge_target_key
        ordered = set(pairs)
        ordered.update((v, u) for u, v in pairs)
        current = {edge_identity(u, v): _undirected_pair(u, v) for u, v in ordered}
        legacy = {f"__{u}__{v}" for u, v in ordered}
        keys = list(current) + [
            key for key in legacy if len(key.encode()) <= _MAX_KEY_BYTES
        ]
        missing = set(nodes)
        items = []
        deserialize = TypeDeserializer().deserialize
        # A single write batch can require several reads of up to 100 keys.
        while keys:
            requests = {}
            limit = _ITEM_LIMIT - len(nodes)
            if nodes:
                requests[self._node_table_name] = self._key_request(nodes)
                nodes = ()
            requests[self._edge_table_name] = self._key_request(
                keys[:limit], source, target, include_metadata=include_metadata
            )
            keys = keys[limit:]
            for result in self._batch_get_items(requests):
                for node in result.get(self._node_table_name, []):
                    missing.discard(node[pk]["S"])
                for raw in result.get(self._edge_table_name, []):
                    item = deserialize({"M": raw})
                    u, v = str(item[source]), str(item[target])
                    if item[pk] in current:
                        if current[item[pk]] != _undirected_pair(u, v):
                            raise ValueError(
                                f"Edge ID {item[pk]!r} has conflicting endpoints"
                            )
                    elif (u, v) not in ordered or item[pk] != f"__{u}__{v}":
                        continue  # Unrelated edge with a colliding legacy ID.
                    items.append(item)
        return missing, self._undirected_edges(items)

    def _batch_keys(self, nodes, edges):
        """Find missing nodes and resolve legacy edge IDs without reading metadata."""
        if not self._directed:
            return self._undirected_keys(nodes, edges)
        pk = self._primary_key
        source, target = self._edge_source_key, self._edge_target_key
        # A transaction can update or create an edge without reading it.
        # Only a matching legacy ID could change which key to write.
        legacy = {(u, v): f"__{u}__{v}" for u, v in edges}
        # A legacy key longer than DynamoDB's partition key limit cannot exist.
        keys = {key for key in legacy.values() if len(key.encode()) <= _MAX_KEY_BYTES}
        requests = {}
        if keys:
            requests[self._edge_table_name] = self._key_request(keys, source, target)
        if nodes:
            requests[self._node_table_name] = self._key_request(nodes)

        missing = set(nodes)
        matches = {}
        deserialize = TypeDeserializer().deserialize
        for items in self._batch_get_items(requests):
            for item in items.get(self._node_table_name, []):
                missing.discard(item[pk]["S"])
            for raw in items.get(self._edge_table_name, []):
                # A__B -> C and A -> B__C have the same legacy ID.
                item = deserialize({"M": raw})
                pair = str(item[source]), str(item[target])
                if legacy.get(pair) == item[pk]:
                    matches[edge_identity(*pair)] = pair, item

        # Prefer the current ID if both formats exist, as in _edge_item.
        if matches:
            requests = {self._edge_table_name: self._key_request(matches)}
            for items in self._batch_get_items(requests):
                for item in items.get(self._edge_table_name, []):
                    del matches[item[pk]["S"]]
        return missing, dict(matches.values())

    def _write_batch(self, missing, edges, existing):
        # Guard against a concurrent node creation between the read and write.
        writes = [
            {"Put": {"TableName": self._node_table_name, **self._new_node({"S": node})}}
            for node in missing
        ]
        # Use the low-level client for concurrent requests. Boto3 resources
        # aren't safe to share between threads.
        serialize = TypeSerializer().serialize
        for pair, (u, v, attrs) in edges.items():
            update = self._edge_update(u, v, attrs, existing.get(pair))
            for field in ("Key", "ExpressionAttributeValues"):
                update[field] = {
                    key: serialize(value) for key, value in update[field].items()
                }
            writes.append({"Update": {"TableName": self._edge_table_name, **update}})
        client = self._client
        try:
            client.transact_write_items(TransactItems=writes)
        except client.exceptions.ClientError as exc:
            # The 4 MB transaction limit includes existing attributes, whose
            # sizes we don't know. Split only a rejected, oversized transaction.
            error = exc.response["Error"]
            if (
                len(edges) < 2
                or error["Code"] != "ValidationException"
                or "transaction payload size" not in error.get("Message", "").lower()
            ):
                raise
            pairs = list(edges.items())
            mid = len(pairs) // 2
            left = dict(pairs[:mid])
            endpoints = {node for pair in left for node in pair}
            self._write_batch(missing & endpoints, left, existing)
            self._write_batch(missing - endpoints, dict(pairs[mid:]), existing)

    def _ingest_batch(self, nodes, edges):
        missing, existing = self._batch_keys(nodes, edges)
        self._write_batch(missing, edges, existing)

    def ingest_from_edgelist_dataframe(
        self, edgelist: pd.DataFrame, source_column: str, target_column: str
    ) -> dict:
        """Merge supplied edge attributes, preserving existing node metadata.

        Each batch commits with its missing endpoints. Independent batches can
        commit in any order. On failure, committed batches remain and the import
        can be rerun. The last row wins for repeated edges. `edge_count` counts
        all input rows.
        """
        tic = time.time()
        node_count = 0
        batches = _ingest_batches(edgelist, source_column, target_column, self._directed)
        with ThreadPoolExecutor(max_workers=_MAX_WORKERS) as workers:
            for group in _independent_batches(batches):
                if len(group) == 1:
                    self._ingest_batch(*group[0])
                else:
                    pending = [workers.submit(self._ingest_batch, *b) for b in group]
                    for job in pending:
                        job.result()
                node_count += sum(len(nodes) for nodes, _ in group)

        return {
            "node_count": node_count,
            "node_duration": 0,  # Included in the edge transactions.
            "edge_count": len(edgelist),
            "edge_duration": time.time() - tic,
        }
