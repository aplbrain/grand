"""NetworkX degree views backed by Grand's bulk reads."""

from networkx import NetworkXError
from networkx.classes.reportviews import (
    DegreeView,
    DiDegreeView,
    InDegreeView,
    OutDegreeView,
)

from ._id_warning import warn_on_integer_id
from ..profiling import _iterate, _operation


def _degree_name(view):
    if view._direction == "in":
        return "nx.in_degree"
    if view._direction == "out":
        return "nx.out_degree"
    return "nx.degree"


class GrandDegreeView:
    """Iterate over (node, degree) pairs, or look up one node by ID."""

    def __init__(self, graph, direction=None, nodes=None, weight=None):
        self._graph = graph
        self._direction = direction
        self._nodes = nodes
        self._weight = weight
        self._native = None

    @property
    def _lookup(self):
        # Native indexing handles missing weights and counts a loop at both ends.
        if not self._graph.is_directed():
            lookup = DegreeView
        elif self._direction == "in":
            lookup = InDegreeView
        elif self._direction == "out":
            lookup = OutDegreeView
        else:
            lookup = DiDegreeView
        if type(self._native) is not lookup:
            self._native = lookup(self._graph, weight=self._weight)
        return self._native

    @property
    def _backend(self):
        return self._graph.parent.backend

    def __len__(self):
        return len(self._graph) if self._nodes is None else len(self._nodes)

    @_operation(_degree_name, "_backend")
    def __getitem__(self, node):
        warn_on_integer_id(self._graph.parent, node)
        key = self._backend._node_key(node)
        if not self._backend.has_node(key):
            raise KeyError(node)
        return self._lookup[key]

    def __call__(self, nbunch=None, weight=None):
        warn_on_integer_id(self._graph.parent, nbunch)
        if nbunch is None:
            if weight == self._weight:
                return self
            return type(self)(self._graph, self._direction, weight=weight)
        return self._select(nbunch, weight)

    @_operation(_degree_name, "_backend")
    def _select(self, nbunch, weight):
        try:
            hash(nbunch)
            key = self._backend._node_key(nbunch)
            selected = self._nodes is not None and nbunch in self._nodes
            single = selected or self._backend.has_node(key)
        except TypeError:
            # A backend may not be able to serialize a hashable iterable.
            single = False
        if single:
            if selected:
                return self(weight=weight)[nbunch]
            if self._nodes is not None:
                return type(self)(self._graph, self._direction, (nbunch,), weight)
            view = self if weight == self._weight else self(weight=weight)
            return view._lookup[key]

        # Freeze only the selection. Re-read the degrees on every iteration.
        try:
            requested = tuple(nbunch)
        except TypeError as exc:
            raise NetworkXError(f"Node {nbunch} is not in the graph.") from exc
        for node in requested:
            try:
                hash(node)
            except TypeError as exc:
                raise NetworkXError(f"Invalid node in nbunch: {node}") from exc
        # Cache membership by stored ID, but emit the caller's labels in order.
        keys = tuple(map(self._backend._node_key, requested))
        known = self._backend.existing_node_keys(keys) if keys else set()
        nodes = tuple(n for n, key in zip(requested, keys) if key in known)
        return type(self)(self._graph, self._direction, nodes, weight)

    def __iter__(self):
        return _iterate(self._backend, _degree_name(self) + ".iter", self._degrees())

    def _degrees(self):
        backend = self._backend
        if self._nodes is None:
            nodes = keys = tuple(backend.all_nodes_as_iterable())
            selection = None
        else:
            nodes = self._nodes
            selection = keys = tuple(map(backend._node_key, nodes))
        if not nodes:
            return
        direction = self._direction if backend.is_directed() else None
        counts = backend.degree_counts(selection, direction, self._weight)
        # A stored selection can outlive a node. Missing degrees may also
        # represent an isolate, so resolve them together before reporting zero.
        missing = set()
        if selection is not None:
            zeroes = tuple(key for key in keys if not counts.get(key))
            if zeroes:
                missing = set(zeroes).difference(backend.existing_node_keys(zeroes))
        for node, key in zip(nodes, keys):
            if key in missing:
                raise KeyError(node)
            yield node, counts.get(key, 0)

    def __str__(self):
        return str(list(self))

    def __repr__(self):
        return f"{type(self._lookup).__name__}({dict(self)})"

    # Keep common read-only uses of the old dictionary results. Defining keys()
    # would make dict(view) call __getitem__ separately for every node.
    def copy(self):
        return dict(self)

    def items(self):
        return dict(self).items()

    def values(self):
        return dict(self).values()

    def get(self, node, default=None):
        if self._nodes is not None and node not in self._nodes:
            return default
        try:
            return self[node]
        except KeyError:
            return default
