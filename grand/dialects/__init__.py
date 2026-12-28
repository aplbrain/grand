from functools import partial
from typing import Hashable, Generator, List, Tuple, Union
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .. import Graph

import networkx as nx
from networkx.classes.reportviews import EdgeView, OutEdgeView
from networkx.classes.coreviews import AdjacencyView, AtlasView

from ._attributes import AttributeDict
from ..backends._node_id import TextKeyDict
from ._id_warning import warn_on_integer_id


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

    def __len__(self):
        return self._parent.backend.get_node_count()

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

    def __getitem__(self, key):
        warn_on_integer_id(self.parent, key)
        backend = self.parent.backend
        data = backend.get_node_by_id(key)
        if data is None:
            raise KeyError(key)
        if getattr(backend, "_live_attributes", False):
            return data
        return AttributeDict(data, backend, (key,))

    def __len__(self):
        return self.parent.backend.get_node_count()

    def __iter__(self):
        return iter(self.parent.backend.all_nodes_as_iterable(include_metadata=False))

    def copy(self):
        return {
            n: metadata
            for n, metadata in self.parent.backend.all_nodes_as_iterable(
                include_metadata=True
            )
        }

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
        warn_on_integer_id(self.parent, name)
        return self.parent.backend.add_node(name, kwargs)

    def add_nodes_from(self, nodes_for_adding, **attr):
        return self.parent.backend.add_nodes_from(nodes_for_adding, **attr)

    def add_edge(self, u: Hashable, v: Hashable, **kwargs):
        warn_on_integer_id(self.parent, u, v)
        return self.parent.backend.add_edge(u, v, kwargs)

    def add_edges_from(self, ebunch_to_add, **attr):
        return self.parent.backend.add_edges_from(ebunch_to_add, **attr)

    def _removal_method(self, name: str):
        # The inherited methods edit temporary copies of the adjacency, so a
        # backend without its own method must fail before anything is read.
        method = getattr(self.parent.backend, name, None)
        if method is None:
            raise NotImplementedError(f"This backend does not support {name}")
        return method

    def remove_node(self, name: Hashable):
        remove = self._removal_method("remove_node")
        warn_on_integer_id(self.parent, name)
        return remove(name)

    def remove_nodes_from(self, nodes):
        backend = self.parent.backend
        if hasattr(backend, "remove_nodes_from") or not hasattr(backend, "remove_node"):
            return self._removal_method("remove_nodes_from")(nodes)
        for node in nodes:
            try:
                backend.remove_node(node)
            except KeyError:
                pass  # NetworkX ignores missing nodes here.

    def remove_edge(self, u: Hashable, v: Hashable):
        remove = self._removal_method("remove_edge")
        warn_on_integer_id(self.parent, u, v)
        return remove(u, v)

    def remove_edges_from(self, ebunch):
        return self._removal_method("remove_edges_from")(ebunch)

    def clear_edges(self):
        return self._removal_method("clear_edges")()

    def clear(self):
        return self._removal_method("clear")()

    def neighbors(self, u: Hashable) -> Generator:
        warn_on_integer_id(self.parent, u)
        return self.parent.backend.get_node_neighbors(u)

    def predecessors(self, u: Hashable) -> Generator:
        warn_on_integer_id(self.parent, u)
        return self.parent.backend.get_node_predecessors(u)

    def successors(self, u: Hashable) -> Generator:
        warn_on_integer_id(self.parent, u)
        return self.parent.backend.get_node_neighbors(u)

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

    @staticmethod
    def _is_single_node(nbunch) -> bool:
        return nbunch is not None and (
            isinstance(nbunch, str) or not hasattr(nbunch, "__iter__")
        )

    def _nbunch_nodes(self, nbunch) -> tuple:
        """Normalize ``nbunch`` to a tuple of nodes.

        Tuples (unlike lists) are hashable, so they can key the cached
        backend's LRU cache; a list nbunch raised ``TypeError: unhashable
        type: 'list'`` through InMemoryCachedBackend.
        """
        if nbunch is None:
            return tuple(self.parent.backend.all_nodes_as_iterable())
        return tuple(nbunch)

    def _edge_weight(self, u: Hashable, v: Hashable, weight: str):
        """The ``weight`` attribute of edge (u, v), defaulting to 1.

        Matches NetworkX: an edge without the attribute counts as 1.
        """
        backend = self.parent.backend
        metadata = None
        for source, target in ((u, v), (v, u)):
            if backend.has_edge(source, target):
                try:
                    metadata = backend.get_edge_by_id(source, target)
                except KeyError:
                    metadata = None
                break
        if isinstance(metadata, dict):
            return metadata.get(weight, 1)
        return 1

    def _weighted_degree(self, node: Hashable, weight: str, direction: str):
        backend = self.parent.backend
        if direction == "in":
            neighbors = backend.get_node_predecessors(node)
            edges = [(neighbor, node) for neighbor in neighbors]
        elif direction == "out":
            neighbors = backend.get_node_successors(node)
            edges = [(node, neighbor) for neighbor in neighbors]
        else:
            neighbors = backend.get_node_neighbors(node)
            edges = [(node, neighbor) for neighbor in neighbors]
        total = 0
        for u, v in edges:
            w = self._edge_weight(u, v, weight)
            # NetworkX counts an undirected self-loop twice in degree().
            total += 2 * w if direction == "all" and u == v else w
        return total

    def in_degree(self, nbunch=None, weight=None):
        warn_on_integer_id(self.parent, nbunch)
        if weight is None:
            if self._is_single_node(nbunch):
                return self.parent.backend.in_degree(nbunch)
            return self.parent.backend.in_degrees(self._nbunch_nodes(nbunch))
        # NetworkX defines in_degree == degree for undirected graphs.
        direction = "in" if self.parent.backend.is_directed() else "all"
        if self._is_single_node(nbunch):
            return self._weighted_degree(nbunch, weight, direction)
        return {
            node: self._weighted_degree(node, weight, direction)
            for node in self._nbunch_nodes(nbunch)
        }

    def out_degree(self, nbunch=None, weight=None):
        warn_on_integer_id(self.parent, nbunch)
        if weight is None:
            if self._is_single_node(nbunch):
                return self.parent.backend.out_degree(nbunch)
            return self.parent.backend.out_degrees(self._nbunch_nodes(nbunch))
        direction = "out" if self.parent.backend.is_directed() else "all"
        if self._is_single_node(nbunch):
            return self._weighted_degree(nbunch, weight, direction)
        return {
            node: self._weighted_degree(node, weight, direction)
            for node in self._nbunch_nodes(nbunch)
        }

    def degree(self, nbunch=None, weight=None):
        warn_on_integer_id(self.parent, nbunch)
        if weight is not None:
            if self._is_single_node(nbunch):
                if self.parent.backend.is_directed():
                    return self._weighted_degree(
                        nbunch, weight, "in"
                    ) + self._weighted_degree(nbunch, weight, "out")
                return self._weighted_degree(nbunch, weight, "all")
            nodes = self._nbunch_nodes(nbunch)
            if self.parent.backend.is_directed():
                return {
                    node: self._weighted_degree(node, weight, "in")
                    + self._weighted_degree(node, weight, "out")
                    for node in nodes
                }
            return {node: self._weighted_degree(node, weight, "all") for node in nodes}

        if nbunch is None:
            nodes = tuple(self.parent.backend.all_nodes_as_iterable())
        elif self._is_single_node(nbunch):
            if self.parent.backend.is_directed():
                in_deg = self.parent.backend.in_degree(nbunch)
                out_deg = self.parent.backend.out_degree(nbunch)
                return in_deg + out_deg
            return self.parent.backend.degree(nbunch)
        else:
            nodes = tuple(nbunch)

        if not nodes:
            return {}

        if self.parent.backend.is_directed():
            in_degrees = self.parent.backend.in_degrees(nodes)
            out_degrees = self.parent.backend.out_degrees(nodes)

            def _lookup_degree(degrees: dict, node: Hashable) -> int:
                return degrees.get(node, degrees.get(str(node), 0))

            return {
                node: _lookup_degree(in_degrees, node)
                + _lookup_degree(out_degrees, node)
                for node in nodes
            }

        return self.parent.backend.degrees(nodes)

    def is_directed(self):
        return self.parent.backend.is_directed()

    @property
    def edges(self):
        view = OutEdgeView if self.is_directed() else EdgeView
        return view(self)

    def __len__(self):
        return self.parent.backend.get_node_count()

    def number_of_nodes(self):
        return self.parent.backend.get_node_count()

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

    def add_vertices(self, num_verts: int):
        old_max = len(self.vs)
        for new_v_index in range(num_verts):
            self.parent.backend.add_node(new_v_index + old_max, {})

    @property
    def vs(self):
        return [
            i for i in self.parent.backend.all_nodes_as_iterable(include_metadata=True)
        ]

    @property
    def es(self):
        return [
            i for i in self.parent.backend.all_edges_as_iterable(include_metadata=True)
        ]

    def add_edges(self, edgelist: List[Tuple[Hashable, Hashable]]):
        for u, v in edgelist:
            self.parent.backend.add_edge(u, v, {})

    def get_edgelist(self):
        return self.parent.backend.all_edges_as_iterable(include_metadata=False)


class NetworkitDialect:
    """
    A Networkit-like API for interacting with a Grand graph.

    For more details on the original API, see here:
    https://networkit.github.io/dev-docs/python_api/graph.html

    """

    def __init__(self, parent: "Graph") -> None:
        self.parent = parent

    def addNode(self):
        new_id = self.parent.backend.get_node_count()
        self.parent.backend.add_node(new_id, {})
        return new_id

    def addEdge(self, u: Hashable, v: Hashable) -> None:
        self.parent.backend.add_edge(u, v, {})

    def nodes(self):
        return [i for i in self.iterNodes()]

    def iterNodes(self):
        return self.parent.backend.all_nodes_as_iterable()

    def edges(self):
        return [i for i in self.iterEdges()]

    def iterEdges(self):
        return self.parent.backend.all_edges_as_iterable()

    def hasEdge(self, u, v) -> bool:
        return self.parent.backend.has_edge(u, v)

    def addNodes(self, numberOfNewNodes: int) -> int:
        for _ in range(numberOfNewNodes):
            r = self.addNode()
        return r

    def hasNode(self, u) -> bool:
        return self.parent.backend.has_node(u)

    def degree(self, v):
        return self.parent.backend.degree(v)

    def degreeIn(self, v):
        return self.parent.backend.in_degree(v)

    def degreeOut(self, v):
        return self.parent.backend.out_degree(v)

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

    def numberOfNodes(self) -> int:
        return self.parent.backend.get_node_count()

    def numberOfEdges(self) -> int:
        return self.parent.backend.get_edge_count()

    def removeEdge(self, u, v) -> None:
        raise NotImplementedError
        return self.parent.backend.remove_edge(u, v)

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
