import io
import unittest

from .. import Graph
from ..backends import NetworkXBackend
import networkx as nx


class TestIGraphDialect(unittest.TestCase):
    def test_igraph_verts(self):
        G = Graph()
        self.assertEqual(G.igraph.vs, [])
        G.nx.add_node("1")
        self.assertEqual(G.igraph.vs, [("1", {})])

    def test_add_verts(self):
        G = Graph()
        G.igraph.add_vertices(1)
        self.assertEqual(G.igraph.vs, [(0, {})])
        G.igraph.add_vertices(1)
        self.assertEqual(G.igraph.vs, [(0, {}), (1, {})])
        G.igraph.add_vertices(10)
        self.assertEqual(len(G.igraph.vs), 12)

    def test_igraph_edges(self):
        G = Graph()
        G.igraph.add_vertices(2)
        G.igraph.add_edges([(0, 1)])
        self.assertEqual(G.igraph.es, [(0, 1, {})])


class TestNetworkXHelpers(unittest.TestCase):
    def test_nx_adj_length(self):
        G = Graph()
        assert len(G.nx.adj) == 0
        G.nx.add_node("1")
        G.nx.add_edge("1", "2")
        assert len(G.nx.adj["1"]) == 1


class TestNetworkXDialect(unittest.TestCase):
    def test_nx_pred(self):
        G = Graph(directed=True)
        G.nx.add_edge("1", "2")
        G.nx.add_edge("1", "3")
        H = nx.DiGraph()
        H.add_edge("1", "2")
        H.add_edge("1", "3")
        self.assertEqual(G.nx.pred, H.pred)

    def test_nx_directed(self):
        G = Graph(directed=True)
        self.assertTrue(G.nx.is_directed())

        G = Graph(directed=False)
        self.assertFalse(G.nx.is_directed())

    def test_in_degree(self):
        G = Graph(directed=True)
        G.nx.add_edge("1", "2")
        G.nx.add_edge("1", "3")
        H = nx.DiGraph()
        H.add_edge("1", "2")
        H.add_edge("1", "3")
        self.assertEqual(dict(G.nx.in_degree()), dict(H.in_degree()))

    def test_out_degree(self):
        G = Graph(directed=True)
        G.nx.add_edge("1", "2")
        G.nx.add_edge("1", "3")
        H = nx.DiGraph()
        H.add_edge("1", "2")
        H.add_edge("1", "3")
        self.assertEqual(dict(G.nx.out_degree()), dict(H.out_degree()))

    def test_nx_edges(self):
        G = Graph(directed=True).nx
        H = nx.DiGraph()
        G.add_edge("1", "2", direction="forward")
        G.add_edge("2", "1", direction="reverse")
        G.add_edge("1", "3")
        H.add_edge("1", "2", direction="forward")
        H.add_edge("2", "1", direction="reverse")
        H.add_edge("1", "3")
        self.assertEqual(dict(G.edges), dict(H.edges))
        self.assertEqual(dict(G.edges()), dict(H.edges()))
        self.assertEqual(G.edges["1", "2"], H.edges["1", "2"])
        self.assertEqual(G.edges["2", "1"], H.edges["2", "1"])

    def test_degree_undirected(self):
        G1 = Graph(backend=NetworkXBackend(directed=False))
        G2 = nx.Graph()

        G1.nx.add_node(0)
        G1.nx.add_node(1)
        G1.nx.add_edge(0, 1)

        G2.add_node(0)
        G2.add_node(1)
        G2.add_edge(0, 1)

        assert G1.nx.degree(0) == G2.degree(0), f"{G1.nx.degree(0)} != {G2.degree(0)}"
        assert G1.nx.degree(1) == G2.degree(1), f"{G1.nx.degree(1)} != {G2.degree(1)}"

    def test_degree_directed(self):
        G1 = Graph(backend=NetworkXBackend(directed=True))
        G2 = nx.DiGraph()

        G1.nx.add_node(0)
        G1.nx.add_node(1)
        G1.nx.add_edge(0, 1)

        G2.add_node(0)
        G2.add_node(1)
        G2.add_edge(0, 1)

        assert G1.nx.degree(0) == G2.degree(0), f"{G1.nx.degree(0)} != {G2.degree(0)}"
        assert G1.nx.degree(1) == G2.degree(1), f"{G1.nx.degree(1)} != {G2.degree(1)}"

    def test_degree_directed_iterable(self):
        G1 = Graph(backend=NetworkXBackend(directed=True))
        G2 = nx.DiGraph()

        G1.nx.add_edge(0, 1)
        G1.nx.add_edge(0, 2)
        G2.add_edge(0, 1)
        G2.add_edge(0, 2)

        self.assertEqual(dict(G1.nx.degree()), dict(G2.degree()))
        self.assertEqual(dict(G1.nx.degree([0, 2])), dict(G2.degree([0, 2])))

    def test_weighted_degree_undirected(self):
        G1 = Graph(backend=NetworkXBackend(directed=False))
        G2 = nx.Graph()

        for G in (G1.nx, G2):
            G.add_edge(0, 1, weight=2.5)
            G.add_edge(1, 2, weight=3)
            G.add_edge(2, 3)
            G.add_edge(3, 3, weight=4)

        self.assertEqual(
            G1.nx.degree(1, weight="weight"), G2.degree(1, weight="weight")
        )
        self.assertEqual(
            dict(G1.nx.degree(weight="weight")), dict(G2.degree(weight="weight"))
        )
        self.assertEqual(
            dict(G1.nx.degree([0, 2], weight="weight")),
            dict(G2.degree([0, 2], weight="weight")),
        )

    def test_weighted_degree_directed(self):
        G1 = Graph(backend=NetworkXBackend(directed=True))
        G2 = nx.DiGraph()

        for G in (G1.nx, G2):
            G.add_edge(0, 1, weight=2)
            G.add_edge(2, 1, weight=5)
            G.add_edge(1, 2)
            G.add_edge(1, 1, weight=7)

        self.assertEqual(
            G1.nx.in_degree(1, weight="weight"), G2.in_degree(1, weight="weight")
        )
        self.assertEqual(
            G1.nx.out_degree(1, weight="weight"), G2.out_degree(1, weight="weight")
        )
        self.assertEqual(
            G1.nx.degree(1, weight="weight"), G2.degree(1, weight="weight")
        )
        self.assertEqual(
            dict(G1.nx.in_degree(weight="weight")), dict(G2.in_degree(weight="weight"))
        )
        self.assertEqual(
            dict(G1.nx.out_degree([0, 1], weight="weight")),
            dict(G2.out_degree([0, 1], weight="weight")),
        )
        self.assertEqual(
            dict(G1.nx.degree(weight="weight")), dict(G2.degree(weight="weight"))
        )

    def test_weight_none_matches_unweighted(self):
        G1 = Graph(backend=NetworkXBackend(directed=True))
        G1.nx.add_edge(0, 1, weight=9)
        G1.nx.add_edge(0, 2, weight=9)

        self.assertEqual(G1.nx.degree(0, weight=None), G1.nx.degree(0))
        self.assertEqual(dict(G1.nx.degree(weight=None)), dict(G1.nx.degree()))
        self.assertEqual(G1.nx.in_degree(1, weight=None), G1.nx.in_degree(1))
        self.assertEqual(G1.nx.out_degree(0, weight=None), G1.nx.out_degree(0))

    def test_nbunch_list_with_cached_backend(self):
        from ..backends import InMemoryCachedBackend

        G1 = Graph(backend=InMemoryCachedBackend(NetworkXBackend(directed=True)))
        G2 = nx.DiGraph()

        for G in (G1.nx, G2):
            G.add_edge(0, 1, weight=2)
            G.add_edge(0, 2, weight=3)

        self.assertEqual(dict(G1.nx.degree([0, 2])), dict(G2.degree([0, 2])))
        self.assertEqual(dict(G1.nx.in_degree([0, 2])), dict(G2.in_degree([0, 2])))
        self.assertEqual(dict(G1.nx.out_degree([0, 2])), dict(G2.out_degree([0, 2])))
        self.assertEqual(
            dict(G1.nx.degree([0, 2], weight="weight")),
            dict(G2.degree([0, 2], weight="weight")),
        )

    def test_nx_export(self):
        gg = Graph()
        f = io.BytesIO()
        nx.write_graphml(gg.nx, f)


class TestNetworkitDialect(unittest.TestCase):
    def test_add_verts(self):
        G = Graph()
        u = G.networkit.addNode()
        assert G.networkit.hasNode(u)
        assert not G.networkit.hasNode("X")

    def test_add_edges(self):
        G = Graph()
        u = G.networkit.addNode()
        v = G.networkit.addNode()
        assert len(G.networkit.edges()) == 0
        assert G.networkit.numberOfEdges() == 0
        G.networkit.addEdge(u, v)
        assert G.networkit.hasEdge(u, v)
        assert len(G.networkit.edges()) == 1
        assert G.networkit.numberOfEdges() == 1
        assert G.networkit.numberOfNodes() == 2

    def test_has_edge_missing(self):
        G = Graph()
        u = G.networkit.addNode()
        v = G.networkit.addNode()
        w = G.networkit.addNode()
        G.networkit.addEdge(u, v)
        assert G.networkit.hasEdge(u, v)
        assert not G.networkit.hasEdge(u, w)
        assert not G.networkit.hasEdge(w, w)

    def test_has_edge_directed(self):
        G = Graph(backend=NetworkXBackend(directed=True))
        u = G.networkit.addNode()
        v = G.networkit.addNode()
        G.networkit.addEdge(u, v)
        assert G.networkit.hasEdge(u, v)
        assert not G.networkit.hasEdge(v, u)

    def test_nodes(self):
        G = Graph()
        G.networkit.addNode()
        G.networkit.addNode()
        self.assertEqual(len(G.networkit.nodes()), 2)
        assert G.networkit.numberOfNodes() == 2

    def test_undirected_degree(self):
        G = Graph(directed=False)
        assert G.networkit.numberOfNodes() == 0
        assert G.networkit.numberOfEdges() == 0
        u = G.networkit.addNode()
        v = G.networkit.addNode()
        assert G.networkit.numberOfNodes() == 2
        assert G.networkit.numberOfEdges() == 0
        assert G.networkit.degree(u) == 0
        assert G.networkit.degree(v) == 0
        G.networkit.addEdge(u, v)
        assert G.networkit.degree(u) == 1
        assert G.networkit.degree(v) == 1
        assert G.networkit.numberOfEdges() == 1

    def test_directed_degree(self):
        G = Graph(directed=True)
        assert G.networkit.numberOfNodes() == 0
        assert G.networkit.numberOfEdges() == 0
        u = G.networkit.addNode()
        v = G.networkit.addNode()
        assert G.networkit.numberOfNodes() == 2
        assert G.networkit.numberOfEdges() == 0
        assert G.networkit.degreeIn(u) == 0
        assert G.networkit.degreeOut(u) == 0
        assert G.networkit.degreeIn(v) == 0
        assert G.networkit.degreeOut(v) == 0
        G.networkit.addEdge(u, v)
        assert G.networkit.degreeIn(u) == 0
        assert G.networkit.degreeOut(u) == 1
        assert G.networkit.degreeIn(v) == 1
        assert G.networkit.degreeOut(v) == 0
        # Test total degree for directed graphs
        assert G.networkit.degree(u) == 1  # in_degree + out_degree = 0 + 1 = 1
        assert G.networkit.degree(v) == 1  # in_degree + out_degree = 1 + 0 = 1
        assert G.networkit.numberOfEdges() == 1

    def test_undirected_density(self):
        G = Graph(directed=False)
        u = G.networkit.addNode()
        v = G.networkit.addNode()
        G.networkit.addEdge(u, v)
        assert G.networkit.density() == 1

    def test_directed_density(self):
        G = Graph(directed=True)
        u = G.networkit.addNode()
        v = G.networkit.addNode()
        G.networkit.addEdge(u, v)
        assert G.networkit.density() == 0.5
        G.networkit.addEdge(v, u)
        assert G.networkit.density() == 1

    def test_density_is_zero_for_empty_and_singleton_graphs(self):
        for directed in (False, True):
            G = Graph(directed=directed)
            assert G.networkit.density() == 0

            G.networkit.addNode()
            assert G.networkit.density() == 0
