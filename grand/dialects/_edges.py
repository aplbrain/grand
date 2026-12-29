"""NetworkX edge views with bulk iteration for SQL and DataFrame graphs."""

from networkx.classes import reportviews

from .. import backends
from ..profiling import _iteration, _operation
from ._attributes import AttributeDict
from ._id_warning import warn_on_integer_id


def _ordered_edges(graph, incoming, data, default, store):
    backend = graph.backend
    # NetworkX visits nodes in graph order. For undirected edges, the first
    # endpoint visited determines the orientation, regardless of storage order.
    order = {node: i for i, node in enumerate(backend.all_nodes_as_iterable())}
    groups = {}
    directed = backend.is_directed()
    dataframe = type(store) is backends.DataFrameBackend
    options = {} if dataframe else {"order_by_id": True}
    for row in backend.all_edges_as_iterable(data is not False, **options):
        u, v = row[:2]
        attrs = row[2] if data is not False else None
        if dataframe and attrs is not None:
            # The DataFrame edgelist includes its endpoints in each record.
            # NetworkX only exposes the other columns as attributes.
            attrs.pop(store._edge_df_source_column)
            attrs.pop(store._edge_df_target_column)
        if incoming or (
            not directed and order.get(v, len(order)) < order.get(u, len(order))
        ):
            u, v = v, u
        groups.setdefault(u, {})[v] = attrs

    for node in order:
        warn_on_integer_id(graph, node)
        for neighbor, attrs in groups.get(node, {}).items():
            u, v = (neighbor, node) if incoming else (node, neighbor)
            if data is False:
                yield u, v
            elif data is True:
                yield u, v, AttributeDict(attrs or {}, backend, (u, v))
            else:
                yield u, v, (attrs or {}).get(data, default)


class _BulkEdges:
    """Keep native membership, indexing, and restricted adjacency reads."""

    def _bulk_store(self):
        if getattr(self, "_nbunch", None) is not None:
            return None
        backend = self._adjdict._parent.backend
        while isinstance(backend, backends.InMemoryCachedBackend):
            backend = backend.backend
        # Subclasses may filter adjacency or override all_edges_as_iterable
        # without SQL's order_by_id option. Keep their normal iteration path.
        if type(backend) is getattr(backends, "SQLBackend", None):
            return backend
        if (
            type(backend) is backends.DataFrameBackend
            and not backend._node_ids().hasnans
        ):
            return backend
        return None

    @_operation("nx.edges.len", "_adjdict._parent.backend")
    def __len__(self):
        store = self._bulk_store()
        if type(store) is backends.DataFrameBackend:
            return store._edge_view_count()
        if store is not None:
            return self._adjdict._parent.backend.get_edge_count()
        return super().__len__()

    @_iteration("nx.edges", "_adjdict._parent.backend")
    def __iter__(self):
        store = self._bulk_store()
        if store is None:
            return super().__iter__()
        return _ordered_edges(
            self._adjdict._parent,
            self._adjdict._pred_or_succ == "pred",
            getattr(self, "_data", False),
            getattr(self, "_default", None),
            store,
        )


class EdgeDataView(_BulkEdges, reportviews.EdgeDataView):
    pass


class InEdgeDataView(_BulkEdges, reportviews.InEdgeDataView):
    pass


class OutEdgeDataView(_BulkEdges, reportviews.OutEdgeDataView):
    pass


class EdgeView(_BulkEdges, reportviews.EdgeView):
    dataview = EdgeDataView


class InEdgeView(_BulkEdges, reportviews.InEdgeView):
    dataview = InEdgeDataView


class OutEdgeView(_BulkEdges, reportviews.OutEdgeView):
    dataview = OutEdgeDataView
