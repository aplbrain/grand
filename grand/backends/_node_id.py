class TextKeyDict(dict):
    """
    Results keyed by stored node ID, for backends that store IDs as text.

    Iteration yields the stored IDs. Lookups try the ID as given, then its text,
    so `13` finds `"13"`. Exact matches come first because older SQL tables can
    hold integer or byte IDs. Writes do not convert, so build it from stored IDs
    and treat it as read-only.
    """

    # Optional callback for lookups that do not match a stored ID exactly.
    _on_inexact_lookup = None

    def __missing__(self, node):
        if self._on_inexact_lookup is not None:
            self._on_inexact_lookup(node)
        text = str(node)
        if super().__contains__(text):
            return super().__getitem__(text)
        raise KeyError(node)

    def __contains__(self, node):
        if super().__contains__(node):
            return True
        if self._on_inexact_lookup is not None:
            self._on_inexact_lookup(node)
        return super().__contains__(str(node))

    def get(self, node, default=None):
        try:
            return self[node]
        except KeyError:
            return default

    def copy(self):
        return TextKeyDict(self)

    def __reduce__(self):
        # Copies and pickles must not carry the callback, which holds the graph.
        return TextKeyDict, (dict(self),)
