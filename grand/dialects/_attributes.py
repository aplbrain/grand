"""Write top-level changes to the record that supplied a metadata snapshot."""

from ..profiling import _operation


class AttributeDict(dict):
    __slots__ = ("_backend", "_ids")

    def __init__(self, data, backend, ids):
        super().__init__(data)
        self._backend = backend
        self._ids = ids

    @_operation("nx.attributes.update", "_backend")
    def update(self, *args, **kwargs):
        changes = dict(*args, **kwargs)
        if not changes:
            return
        # Never store another record's write hook as an attribute value.
        for key, value in changes.items():
            if isinstance(value, AttributeDict):
                changes[key] = dict(value)
        try:
            self._backend._update_attributes(self._ids, changes)
        except (KeyError, AttributeError) as exc:
            # NetworkX ignores missing keys and interprets AttributeError as a
            # scalar assignment. Neither is appropriate after a successful read.
            raise RuntimeError(
                f"Could not update attributes for {self._ids!r}"
            ) from exc
        super().update(changes)

    def __setitem__(self, key, value):
        self.update({key: value})

    def setdefault(self, key, default=None):
        if key not in self:
            self[key] = default
        return self[key]

    def __ior__(self, other):
        self.update(other)
        return self

    def _cannot_delete(self, *args, **kwargs):
        raise NotImplementedError("This backend does not support deleting attributes")

    __delitem__ = pop = popitem = clear = _cannot_delete

    def __reduce__(self):
        # copy, deepcopy and pickle should all detach from the backend.
        return dict, (dict(self),)
