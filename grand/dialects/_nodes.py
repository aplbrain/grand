"""NetworkX node views with bulk attribute reads for SQL graphs."""

from collections.abc import ItemsView, ValuesView

from networkx.classes import reportviews

from .. import backends
from ._attributes import AttributeDict


class _SQLNodeItems(ItemsView):
    def __iter__(self):
        nodes = self._mapping
        backend = nodes.parent.backend
        # A query that selects only IDs can use a different index and row
        # order than SELECT *. Preserve the order of iteration over G.
        order = iter(nodes)
        attributes = dict(backend.all_nodes_as_iterable(include_metadata=True))
        for node in order:
            if not isinstance(node, str):
                # Keep the existing lookup and warning behavior for legacy IDs.
                yield node, nodes[node]
            else:
                yield node, AttributeDict(attributes[node] or {}, backend, (node,))


def node_items(nodes):
    backend = nodes.parent.backend
    while isinstance(backend, backends.InMemoryCachedBackend):
        backend = backend.backend
    # A subclass can implement filtered or computed point reads.
    if type(backend) is getattr(backends, "SQLBackend", None):
        return _SQLNodeItems(nodes)
    return ItemsView(nodes)


class _NodeValues(ValuesView):
    def __iter__(self):
        for _, data in self._mapping.items():
            yield data


class NodeView(reportviews.NodeView):
    # NodeDataView uses the atlas's items() directly. Mapping.items() and
    # values() would otherwise go back to a separate __getitem__ per node.
    def items(self):
        return self._nodes.items()

    def values(self):
        return _NodeValues(self)
