class TextKeyDict(dict):
    """
    Results keyed by stored node ID, for backends that store IDs as text.

    Iteration yields the stored IDs. Lookups try the ID as given, then its text,
    so `13` finds `"13"`. Exact matches come first because older SQL tables can
    hold integer or byte IDs. Writes do not convert, so build it from stored IDs
    and treat it as read-only.
    """

    def __missing__(self, node):
        text = str(node)
        if super().__contains__(text):
            return super().__getitem__(text)
        raise KeyError(node)

    def __contains__(self, node):
        return super().__contains__(node) or super().__contains__(str(node))

    def get(self, node, default=None):
        try:
            return self[node]
        except KeyError:
            return default

    def copy(self):
        return TextKeyDict(self)
