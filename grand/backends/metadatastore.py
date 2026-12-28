from typing import Hashable


class MetadataStore:
    def add_node(self, node_name: Hashable, metadata: dict) -> Hashable:
        raise NotImplementedError()

    def add_edge(self, u: Hashable, v: Hashable, metadata: dict) -> Hashable:
        raise NotImplementedError()

    def get_node(self, node_name: Hashable) -> dict:
        raise NotImplementedError()

    def get_edge(self, u: Hashable, v: Hashable) -> dict:
        raise NotImplementedError()


class DictMetadataStore(MetadataStore):
    def __init__(self):
        self.ndata = {}
        self.edata = {}

    def add_node(self, node_name: Hashable, metadata: dict) -> Hashable:
        if metadata is None:
            metadata = {}
        # Add or update metadata
        if node_name in self.ndata:
            self.ndata[node_name].update(metadata)
        else:
            # Own the record even if the caller passed a write-through view.
            self.ndata[node_name] = dict(metadata)

    def add_edge(self, u: Hashable, v: Hashable, metadata: dict) -> Hashable:
        if metadata is None:
            metadata = {}
        # Add or update metadata
        if (u, v) in self.edata:
            self.edata[(u, v)].update(metadata)
        else:
            self.edata[(u, v)] = dict(metadata)

    def get_node(self, node_name: Hashable) -> dict:
        return self.ndata[node_name]

    def get_edge(self, u: Hashable, v: Hashable) -> dict:
        return self.edata[(u, v)]


class NodeNameManager:
    def __init__(self):
        self.node_names_by_id = {}
        self.node_ids_by_name = {}

    def add_node(self, name: Hashable, _id: Hashable):
        self.node_names_by_id[_id] = name
        self.node_ids_by_name[name] = _id

    def get_name(self, _id: Hashable) -> Hashable:
        return self.node_names_by_id[_id]

    def get_id(self, name: Hashable) -> Hashable:
        return self.node_ids_by_name[name]

    def __contains__(self, name: Hashable) -> bool:
        return name in self.node_ids_by_name
