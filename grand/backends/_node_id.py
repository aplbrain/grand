class TextKeyDict(dict):
    """
    Results keyed by stored node ID, for backends that store IDs as text.

    Iteration yields the stored text. Lookups convert the requested ID the same
    way the backend does, so `13` finds `"13"`. Writes do not convert, so build it
    from stored IDs and treat it as read-only.
    """

    def __contains__(self, node):
        return super().__contains__(str(node))

    def __getitem__(self, node):
        return super().__getitem__(str(node))

    def get(self, node, default=None):
        return super().get(str(node), default)

    def copy(self):
        return TextKeyDict(self)
