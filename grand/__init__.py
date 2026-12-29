"""
Grand graphs package.

"""

from typing import ContextManager, Optional
from .backends import Backend, NetworkXBackend
from .dialects import NetworkXDialect, IGraphDialect, NetworkitDialect
from .profiling import Profile, _profile


_DEFAULT_BACKEND = NetworkXBackend

__version__ = "0.9.0"


class Graph:
    """
    A grand.Graph enables you to manipulate a graph using multiple dialects.

    """

    nx: NetworkXDialect
    networkit: NetworkitDialect
    igraph: IGraphDialect

    # A class default, so graphs pickled by older versions still have it.
    _warned_on_integer_id = False

    def __init__(self, backend: Optional[Backend] = None, **backend_kwargs: dict):
        """
        Create a new grand.Graph.

        The only positional argument is the backend to use. All other arguments
        are passed to the backend's constructor, if a type is provided.
        Otherwise, kwargs other than `directed` are ignored.

        Arguments:
            backend (Backend): The backend to use. If none is provided, will
                default to _DEFAULT_BACKEND.
            directed (bool): The direction the backend must have. If omitted,
                an existing backend keeps its own direction and a new one uses
                its default.

        Raises:
            ValueError: If the backend does not have the requested direction.

        """
        self.backend = _DEFAULT_BACKEND if backend is None else backend

        # If you passed a class instead of an instance, instantiate it with
        # kwargs from the constructor:
        if isinstance(self.backend, type):
            self.backend = self.backend(**backend_kwargs)

        directed = backend_kwargs.get("directed")
        if directed is not None:
            actual = bool(self.backend.is_directed())
            if actual != bool(directed):
                raise ValueError(
                    f"directed={bool(directed)} was requested, but the "
                    f"{type(self.backend).__name__} has directed={actual}"
                )

        # Attach dialects:
        self.attach_dialect("nx", NetworkXDialect)
        self.attach_dialect("igraph", IGraphDialect)
        self.attach_dialect("networkit", NetworkitDialect)

    def profile(self, *, max_shapes: int = 64) -> ContextManager[Profile]:
        """Measure graph operations and backend work within a with block.

        The scope follows this backend in the current context. Consume lazy
        views inside it. Set max_shapes=0 to keep SQL totals only.
        """
        return _profile(self.backend, max_shapes=max_shapes)

    def attach_dialect(self, name: str, dialect: type):
        """
        Attach a dialect to the graph.

        Arguments:
            name (str): The name of the dialect.
            dialect (type): The dialect class to attach.

        """
        setattr(self, name, dialect(self))


class DiGraph(Graph):
    """
    A grand.DiGraph enables you to manipulate a directed graph. This is a
    convenience class that inherits from grand.Graph.

    """

    def __init__(self, backend: Optional[Backend] = None, **backend_kwargs: dict):
        """
        Create a new grand.DiGraph.

        The only positional argument is the backend to use. All other arguments
        are passed to the backend's constructor, if a type is provided.
        Otherwise, kwargs other than `directed` are ignored.

        Arguments:
            backend (Backend): The backend to use. If none is provided, will
                default to _DEFAULT_BACKEND. An existing backend must already
                be directed.

        Raises:
            ValueError: If the backend is undirected or `directed` is False.

        """
        directed = backend_kwargs.get("directed")
        if directed is not None and not directed:
            raise ValueError("A DiGraph cannot be created with directed=False")
        super().__init__(backend, **{**backend_kwargs, "directed": True})
