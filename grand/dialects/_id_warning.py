from numbers import Integral
import sys
import warnings

_MESSAGE = (
    "This backend stores node IDs as strings by default. Integer IDs work for "
    "direct lookups but may produce incorrect results in NetworkX algorithms. "
    "Use the IDs returned by G.nodes, usually strings."
)
_INTERNAL_MODULES = {
    __name__,
    "grand.dialects",
    "grand.dialects._nodes",
    "grand.dialects._degree",
    "grand.dialects._edges",
    "grand.profiling",
    "grand.backends._node_id",
    "_collections_abc",
    "collections.abc",
}


def warn_on_integer_id(graph, *nodes):
    """
    Warn once per grand.Graph if an integer names a node stored as text.
    """
    if graph._warned_on_integer_id or not getattr(
        graph.backend, "_stores_ids_as_text", False
    ):
        return
    for node in nodes:
        if isinstance(node, Integral) and not isinstance(node, bool):
            warnings.warn(_MESSAGE, UserWarning, stacklevel=_caller_stacklevel())
            graph._warned_on_integer_id = True
            return


def _caller_stacklevel():
    """
    Find the stacklevel of the code that called into Grand or NetworkX.
    """
    # Start at warn_on_integer_id, which warnings.warn counts as level 1.
    frame = sys._getframe(1)
    level = 1
    while frame.f_back is not None and _is_internal(frame):
        frame = frame.f_back
        level += 1
    return level


def _is_internal(frame):
    module = frame.f_globals.get("__name__", "")
    return (
        module in _INTERNAL_MODULES
        or module.partition(".")[0] == "networkx"
        # NetworkX compiles its argument decorators without a module name.
        or frame.f_code.co_filename.startswith("<class 'networkx.")
    )
