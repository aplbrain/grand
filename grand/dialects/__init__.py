from functools import cached_property, partial
from typing import Hashable, Generator, List, Tuple, Union
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .. import Graph

import networkx as nx
from networkx.classes.coreviews import AdjacencyView, AtlasView

from ._attributes import AttributeDict
from ..backends._node_id import TextKeyDict
from ..profiling import _active, _operation
from ._degree import GrandDegreeView
from ._edges import EdgeView, InEdgeView, OutEdgeView
from ._id_warning import warn_on_integer_id
from ._nodes import NodeView, node_items


class _NeighborView(AtlasView):
    """Wrap individual edge records only when their attributes are requested."""

    def __init__(self, neighbors, backend, node, incoming):
        super().__init__(neighbors)
        self._backend = backend
        # SQL and DynamoDB use the text form of the query node, but the
        # returned neighbor key can itself be a legacy non-text value.
        self._node = str(node) if isinstance(neighbors, TextKeyDict) else node
        self._incoming = incoming

    def __contains__(self, key):
        return key in self._atlas

    def __getitem__(self, key):
        data = self._atlas[key]
        if not isinstance(data, AttributeDict):
            # TextKeyDict can also find an integer ID by its stored string.
            if not dict.__contains__(self._atlas, key):
                key = str(key)
            edge = (key, self._node) if self._incoming else (self._node, key)
            data = self._atlas[key] = AttributeDict(data, self._backend, edge)
        return data

    def copy(self):
        return type(self._atlas)((n, dict(d)) for n, d in self._atlas.items())

    def __reduce__(self):
        return type(self._atlas), (self.copy(),)


class _GrandAdjacencyView(AdjacencyView):
    __slots__ = ("_parent", "_pred_or_succ")  # Still uses AtlasView slots names _atlas

    def __init__(self, parent_nx_dialect: "NetworkXDialect", pred_or_succ: str):
        self._parent = parent_nx_dialect.parent
        self._pred_or_succ = pred_or_succ

    @_operation("nx.has_node", "_parent.backend")
    def __contains__(self, name):
        # NetworkX checks membership here when normalizing an edge nbunch.
        # An empty neighbor map does not distinguish a missing node from an isolate.
        hash(name)
        warn_on_integer_id(self._parent, name)
        return self._parent.backend.has_node(name)

    @_operation("nx.adjacency", "_parent.backend")
    def __getitem__(self, name):
        warn_on_integer_id(self._parent, name)
        if self._pred_or_succ == "pred":
            neighbors = self._parent.backend.get_node_predecessors(
                name, include_metadata=True
            )
        elif self._pred_or_succ == "succ":
            neighbors = self._parent.backend.get_node_successors(
                name, include_metadata=True
            )
        # Copying to a plain dict would lose the lookup by equivalent IDs.
        if isinstance(neighbors, TextKeyDict):
            if not self._parent._warned_on_integer_id:
                neighbors._on_inexact_lookup = partial(warn_on_integer_id, self._parent)
        else:
            neighbors = dict(neighbors.items())
        if getattr(self._parent.backend, "_live_attributes", False):
            return neighbors
        return _NeighborView(
            neighbors, self._parent.backend, name, self._pred_or_succ == "pred"
        )

    @_operation("nx.number_of_nodes", "_parent.backend")
    def __len__(self):
        return self._parent.backend.get_node_count()

    @_operation("nx.nodes", "_parent.backend")
    def __iter__(self):
        return iter(self._parent.backend.all_nodes_as_iterable(include_metadata=False))

    def copy(self):
        raise NotImplementedError()

    def __str__(self):
        return "_GrandAdjacencyView"

    def __repr__(self):
        return "_GrandAdjacencyView"


class _GrandNodeAtlasView(AtlasView):
    def __init__(self, parent):
        self.parent = parent.parent

    @_operation("nx.node")
    def __getitem__(self, key):
        warn_on_integer_id(self.parent, key)
        backend = self.parent.backend
        data = backend.get_node_by_id(key)
        if data is None:
            raise KeyError(key)
        if getattr(backend, "_live_attributes", False):
            return data
        return AttributeDict(data, backend, (key,))

    @_operation("nx.number_of_nodes")
    def __len__(self):
        return self.parent.backend.get_node_count()

    @_operation("nx.nodes")
    def __iter__(self):
        return iter(self.parent.backend.all_nodes_as_iterable(include_metadata=False))

    @_operation("nx.nodes.copy")
    def copy(self):
        return {
            n: metadata
            for n, metadata in self.parent.backend.all_nodes_as_iterable(
                include_metadata=True
            )
        }

    def items(self):
        return node_items(self)

    def __str__(self):
        return "_GrandNodeAtlasView"

    def __repr__(self):
        return "_GrandNodeAtlasView"


class NetworkXDialect(nx.Graph):
    """
    A NetworkXDialect provides a networkx-like interface for graph manipulation

    """

    def __init__(self, parent: "Graph"):
        """
        Create a new dialect to query a backend with NetworkX syntax.

        Arguments:
            parent (Graph): The parent Graph object

        Returns:
            None

        """
        self.parent = parent

    def add_node(self, name: Hashable, **kwargs):
        # Don't repack every single write through a *args, **kwargs decorator.
        # Keep ID warnings inside the measurement if they raise an exception.
        backend = self.parent.backend
        if _active.get() or getattr(backend, "_stores_ids_as_text", False):
            return self._add_node(name, kwargs)
        return backend.add_node(name, kwargs)

    @_operation("nx.add_node")
    def _add_node(self, name, metadata):
        warn_on_integer_id(self.parent, name)
        return self.parent.backend.add_node(name, metadata)

    @_operation("nx.add_nodes_from")
    def add_nodes_from(self, nodes_for_adding, **attr):
        return self.parent.backend.add_nodes_from(nodes_for_adding, **attr)

    def add_edge(self, u: Hashable, v: Hashable, **kwargs):
        backend = self.parent.backend
        if _active.get() or getattr(backend, "_stores_ids_as_text", False):
            return self._add_edge(u, v, kwargs)
        return backend.add_edge(u, v, kwargs)

    @_operation("nx.add_edge")
    def _add_edge(self, u, v, metadata):
        warn_on_integer_id(self.parent, u, v)
        return self.parent.backend.add_edge(u, v, metadata)

    @_operation("nx.add_edges_from")
    def add_edges_from(self, ebunch_to_add, **attr):
        return self.parent.backend.add_edges_from(ebunch_to_add, **attr)

    def _removal_method(self, name: str):
        # The inherited methods edit temporary copies of the adjacency, so a
        # backend without its own method must fail before anything is read.
        method = getattr(self.parent.backend, name, None)
        if method is None:
            raise NotImplementedError(f"This backend does not support {name}")
        return method

    @_operation("nx.remove_node")
    def remove_node(self, name: Hashable):
        remove = self._removal_method("remove_node")
        warn_on_integer_id(self.parent, name)
        return remove(name)

    @_operation("nx.remove_nodes_from")
    def remove_nodes_from(self, nodes):
        backend = self.parent.backend
        if hasattr(backend, "remove_nodes_from") or not hasattr(backend, "remove_node"):
            return self._removal_method("remove_nodes_from")(nodes)
        for node in nodes:
            try:
                backend.remove_node(node)
            except KeyError:
                pass  # NetworkX ignores missing nodes here.

    @_operation("nx.remove_edge")
    def remove_edge(self, u: Hashable, v: Hashable):
        remove = self._removal_method("remove_edge")
        warn_on_integer_id(self.parent, u, v)
        return remove(u, v)

    @_operation("nx.remove_edges_from")
    def remove_edges_from(self, ebunch):
        return self._removal_method("remove_edges_from")(ebunch)

    @_operation("nx.clear_edges")
    def clear_edges(self):
        return self._removal_method("clear_edges")()

    @_operation("nx.clear")
    def clear(self):
        return self._removal_method("clear")()

    @_operation("nx.neighbors")
    def neighbors(self, u: Hashable) -> Generator:
        warn_on_integer_id(self.parent, u)
        return self.parent.backend.get_node_neighbors(u)

    @_operation("nx.predecessors")
    def predecessors(self, u: Hashable) -> Generator:
        warn_on_integer_id(self.parent, u)
        return self.parent.backend.get_node_predecessors(u)

    @_operation("nx.successors")
    def successors(self, u: Hashable) -> Generator:
        warn_on_integer_id(self.parent, u)
        return self.parent.backend.get_node_neighbors(u)

    @cached_property
    def nodes(self):
        return NodeView(self)

    @property
    def _node(self):
        return _GrandNodeAtlasView(self)

    @property
    def adj(self):
        """
        https://github.com/networkx/networkx/blob/master/networkx/classes/digraph.py#L323
        """
        return _GrandAdjacencyView(self, "succ")

    @property
    def _adj(self):
        """
        https://github.com/networkx/networkx/blob/master/networkx/classes/digraph.py#L323
        """
        return _GrandAdjacencyView(self, "succ")

    @property
    def succ(self):
        return _GrandAdjacencyView(self, "succ")

    @property
    def _succ(self):
        return _GrandAdjacencyView(self, "succ")

    @property
    def pred(self):
        """
        https://github.com/networkx/networkx/blob/master/networkx/classes/digraph.py#L323
        """
        return _GrandAdjacencyView(self, "pred")

    @property
    def _pred(self):
        """
        https://github.com/networkx/networkx/blob/master/networkx/classes/digraph.py#L323
        """
        return _GrandAdjacencyView(self, "pred")

    @property
    def graph(self):
        attributes = getattr(self.parent.backend, "_graph_attributes", None)
        if attributes is not None:
            return attributes
        return self.parent.__dict__.setdefault("_nx_graph_attributes", {})

    @cached_property
    def degree(self):
        return GrandDegreeView(self)

    @cached_property
    def in_degree(self):
        return GrandDegreeView(self, "in")

    @cached_property
    def out_degree(self):
        return GrandDegreeView(self, "out")

    def is_directed(self):
        return self.parent.backend.is_directed()

    @property
    def edges(self):
        view = OutEdgeView if self.is_directed() else EdgeView
        return view(self)

    @property
    def out_edges(self):
        return self.edges

    @property
    def in_edges(self):
        return InEdgeView(self) if self.is_directed() else self.edges

    @_operation("nx.number_of_nodes")
    def __len__(self):
        return self.parent.backend.get_node_count()

    @_operation("nx.number_of_nodes")
    def number_of_nodes(self):
        return self.parent.backend.get_node_count()

    @_operation("nx.number_of_edges")
    def number_of_edges(self, u=None, v=None):
        if u is None and v is None:
            return self.parent.backend.get_edge_count()
        warn_on_integer_id(self.parent, u, v)
        # Get the number of edges between u and v. because we don't support
        # multigraphs, this is 1 if there is an edge, 0 otherwise.
        return 1 if self.parent.backend.has_edge(u, v) else 0


class IGraphDialect(nx.Graph):
    """
    An IGraphDialect provides a python-igraph-like interface

    """

    def __init__(self, parent: "Graph"):
        """
        Create a new dialect to query a backend with Python-IGraph syntax.

        Arguments:
            parent (Graph): The parent Graph object

        Returns:
            None

        """
        self.parent = parent

    @_operation("igraph.add_vertices")
    def add_vertices(self, num_verts: int):
        self.parent.backend._add_anonymous_nodes(num_verts)

    @property
    @_operation("igraph.vs")
    def vs(self):
        return [
            i for i in self.parent.backend.all_nodes_as_iterable(include_metadata=True)
        ]

    @property
    @_operation("igraph.es")
    def es(self):
        return [
            i for i in self.parent.backend.all_edges_as_iterable(include_metadata=True)
        ]

    @_operation("igraph.add_edges")
    def add_edges(self, edgelist: List[Tuple[Hashable, Hashable]]):
        for u, v in edgelist:
            self.parent.backend.add_edge(u, v, {})

    @_operation("igraph.get_edgelist")
    def get_edgelist(self):
        return self.parent.backend.all_edges_as_iterable(include_metadata=False)

    def is_directed(self) -> bool:
        return self.parent.backend.is_directed()


class NetworkitDialect:
    """
    A Networkit-like API for interacting with a Grand graph.

    For more details on the original API, see here:
    https://networkit.github.io/dev-docs/python_api/graph.html

    """

    def __init__(self, parent: "Graph") -> None:
        self.parent = parent

    @_operation("networkit.addNode")
    def addNode(self) -> int:
        return self.parent.backend._add_anonymous_nodes(1)

    @_operation("networkit.addEdge")
    def addEdge(self, u: Hashable, v: Hashable) -> None:
        self.parent.backend.add_edge(u, v, {})

    @_operation("networkit.nodes")
    def nodes(self):
        return [i for i in self.iterNodes()]

    @_operation("networkit.iterNodes")
    def iterNodes(self):
        return self.parent.backend.all_nodes_as_iterable()

    @_operation("networkit.edges")
    def edges(self):
        return [i for i in self.iterEdges()]

    @_operation("networkit.iterEdges")
    def iterEdges(self):
        return self.parent.backend.all_edges_as_iterable()

    @_operation("networkit.hasEdge")
    def hasEdge(self, u, v) -> bool:
        return self.parent.backend.has_edge(u, v)

    @_operation("networkit.addNodes")
    def addNodes(self, numberOfNewNodes: int) -> int | None:
        """Return the last ID allocated, or None if no nodes were requested."""
        return self.parent.backend._add_anonymous_nodes(numberOfNewNodes)

    @_operation("networkit.hasNode")
    def hasNode(self, u) -> bool:
        return self.parent.backend.has_node(u)

    @_operation("networkit.degree")
    def degree(self, v):
        return self.parent.backend.degree(v)

    @_operation("networkit.degreeIn")
    def degreeIn(self, v):
        return self.parent.backend.in_degree(v)

    @_operation("networkit.degreeOut")
    def degreeOut(self, v):
        return self.parent.backend.out_degree(v)

    def isDirected(self) -> bool:
        return self.parent.backend.is_directed()

    @_operation("networkit.density")
    def density(self):
        # TODO: implement backend#degree?
        E = self.parent.backend.get_edge_count()
        V = self.parent.backend.get_node_count()
        if V < 2:
            return 0

        if self.parent.backend.is_directed():
            return E / (V * (V - 1))
        else:
            return 2 * E / (V * (V - 1))

    @_operation("networkit.numberOfNodes")
    def numberOfNodes(self) -> int:
        return self.parent.backend.get_node_count()

    @_operation("networkit.numberOfEdges")
    def numberOfEdges(self) -> int:
        return self.parent.backend.get_edge_count()

    def removeEdge(self, u, v) -> None:
        raise NotImplementedError
        return self.parent.backend.remove_edge(u, v)

    @_operation("networkit.removeNode")
    def removeNode(self, u: Hashable) -> None:
        if hasattr(self.parent.backend, "remove_node"):
            return self.parent.backend.remove_node(u)
        raise NotImplementedError

    def append(self, G):
        raise NotImplementedError

    def copyNodes(self):
        raise NotImplementedError

    def BFSEdgesFrom(self, start: Union[int, List[int]]):
        raise NotImplementedError
