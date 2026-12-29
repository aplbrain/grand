import json
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
from .backend import InMemoryCachedBackend
from ._networkx import NetworkXBackend
from ._sqlbackend import SQLBackend


def test_can_create_cached_backend():
    InMemoryCachedBackend(NetworkXBackend(), maxsize=1024, ttl=20)


def test_can_add_node():
    vanilla = NetworkXBackend()
    cached = InMemoryCachedBackend(vanilla, maxsize=1024, ttl=20)
    assert vanilla.get_node_count() == 0
    assert cached.get_node_count() == 0
    cached.add_node("a", {})
    assert vanilla.get_node_count() == 1
    assert cached.get_node_count() == 1


def test_added_node_ignored_when_no_dirty_on_write():
    vanilla = NetworkXBackend()
    cached = InMemoryCachedBackend(
        vanilla, dirty_cache_on_write=False, maxsize=1024, ttl=20
    )
    assert vanilla.get_node_count() == 0
    assert cached.get_node_count() == 0
    cached.add_node("a", {})
    assert vanilla.get_node_count() == 1
    assert cached.get_node_count() == 0


def test_can_add_nodes():
    cached = InMemoryCachedBackend(NetworkXBackend(), maxsize=1024, ttl=20)
    assert cached.get_node_count() == 0
    cached.add_node("a", {})
    assert cached.get_node_count() == 1
    cached.add_node("a", {})
    assert cached.get_node_count() == 1
    cached.add_node("b", {})
    assert cached.get_node_count() == 2


def test_cache_is_faster_than_no_cache():
    cached = InMemoryCachedBackend(SQLBackend(), maxsize=1024, ttl=20)
    for i in range(1000):
        cached.add_node(i, {})

    tic = time.time()
    node_count = cached.get_node_count()
    toc = time.time()

    tic2 = time.time()
    node_count2 = cached.get_node_count()
    toc2 = time.time()

    # Dirty the cache:
    cached.add_node(1000, {})

    tic3 = time.time()
    node_count3 = cached.get_node_count()
    toc3 = time.time()

    assert node_count == node_count2 == (node_count3 - 1)
    assert (toc - tic) > (toc2 - tic2)
    assert (toc3 - tic3) > (toc2 - tic2)


def test_cache_info():
    cached = InMemoryCachedBackend(SQLBackend(), maxsize=1024, ttl=20)
    cached.add_node("foo", {})
    assert cached.cache_info()["get_node_count"].misses == 0
    assert cached.cache_info()["get_node_count"].hits == 0

    cached.get_node_count()

    assert cached.cache_info()["get_node_count"].misses == 1
    assert cached.cache_info()["get_node_count"].hits == 0

    cached.get_node_count()

    assert cached.cache_info()["get_node_count"].misses == 1
    assert cached.cache_info()["get_node_count"].hits == 1


def test_cached_iterators_can_be_consumed_repeatedly():
    vanilla = NetworkXBackend()
    vanilla.add_edge("A", "B", {})
    cached = InMemoryCachedBackend(vanilla, maxsize=1024, ttl=20)

    assert list(cached.get_node_neighbors("A")) == ["B"]
    assert list(cached.get_node_neighbors("A")) == ["B"]


def test_cached_mutable_values_are_isolated_from_callers():
    vanilla = NetworkXBackend()
    vanilla.add_edge("A", "B", {"weight": {"value": 1}})
    cached = InMemoryCachedBackend(vanilla, maxsize=1024, ttl=20)

    metadata = cached.get_edge_by_id("A", "B")
    metadata["weight"]["value"] = 99

    assert cached.get_edge_by_id("A", "B") == {"weight": {"value": 1}}


@pytest.mark.parametrize("attrs", [{"w": 1, "label": None}, {"tags": [{"n": 1}]}])
def test_cached_sql_rows_keep_named_columns_and_isolate_attributes(attrs):
    with SQLBackend(
        directed=True,
        primary_key="pk",
        edge_table_source_column="src",
        edge_table_target_column="dst",
    ) as sql:
        sql.add_node("a", attrs)
        sql.add_edge("a", "b", attrs)
        cached = InMemoryCachedBackend(sql)
        # Mutate the first result and a cache hit, then read both again.
        for _ in range(3):
            nodes = cached.all_nodes_as_iterable(True)
            node = next(row for row in nodes if row.pk == "a")
            edges = cached.all_edges_as_iterable(True, order_by_id=True)
            [edge] = edges
            assert (edge.src, edge.dst) == ("a", "b")
            for row in (node, edge):
                data = row._mapping["_metadata"]
                assert data == attrs
                if "tags" in data:
                    data["tags"][0]["n"] += 1
                data.clear()
            nodes.clear()
            edges.clear()
        assert cached.cache_info()["all_edges_as_iterable"].hits == 2
        assert cached.cache_info()["all_nodes_as_iterable"].hits == 2


def test_sql_id_only_results_have_independent_lists():
    with SQLBackend(directed=True) as sql:
        sql.add_edge("a", "b", {})
        cached = InMemoryCachedBackend(sql)
        cached.all_nodes_as_iterable().clear()
        cached.all_edges_as_iterable().clear()
        assert set(cached.all_nodes_as_iterable()) == {"a", "b"}
        assert cached.all_edges_as_iterable() == [("a", "b")]


def test_sql_subclass_can_return_custom_bulk_records():
    class CustomSQL(SQLBackend):
        def all_edges_as_iterable(self, include_metadata=False):
            return iter([{"endpoints": ["a", "b"]}])

    with CustomSQL() as sql:
        cached = InMemoryCachedBackend(sql)
        cached.all_edges_as_iterable()[0]["endpoints"].clear()
        assert cached.all_edges_as_iterable()[0]["endpoints"] == ["a", "b"]


def test_sql_custom_decoder_preserves_shared_references_within_a_read():
    def decode(raw):
        data = json.loads(raw)
        if data and "tags" in data:
            data["alias"] = data["tags"]
        return data

    with SQLBackend(sqlalchemy_kwargs={"json_deserializer": decode}) as sql:
        sql.add_edge("a", "b", {"tags": ["red"]})
        cached = InMemoryCachedBackend(sql)
        for _ in range(2):
            [(_, _, attrs)] = cached.all_edges_as_iterable(True)
            assert attrs["alias"] is attrs["tags"]
            assert attrs["tags"] == ["red"]
            attrs["tags"].clear()


@pytest.mark.parametrize("insert_first", [False, True])
def test_a_failed_write_may_have_changed_the_graph(insert_first):
    class FailingBackend(NetworkXBackend):
        def add_node(self, *args, **kwargs):
            if insert_first:
                super().add_node(*args, **kwargs)
            raise RuntimeError("write failed")

    vanilla = FailingBackend()
    cached = InMemoryCachedBackend(vanilla, maxsize=1024, ttl=20)
    cached.get_node_count()

    with pytest.raises(RuntimeError, match="write failed"):
        cached.add_node("A", {})

    assert cached.get_node_count() == int(insert_first)
    assert cached.cache_info()["get_node_count"].misses == 1


def test_failed_bulk_write_invalidates_counts_and_membership():
    cached = InMemoryCachedBackend(NetworkXBackend())
    assert cached.get_node_count() == cached.get_edge_count() == 0
    assert not cached.has_edge("a", "b")
    with pytest.raises(ValueError):
        cached.add_edges_from([("a", "b", {}), ("b", "c")])
    assert cached.has_edge("a", "b")
    assert cached.get_node_count() == 2
    assert cached.get_edge_count() == 1


def test_lazy_additions_see_earlier_writes():
    cached = InMemoryCachedBackend(NetworkXBackend())

    def nodes():
        for _ in range(3):
            yield cached.get_node_count(), {}

    cached.add_nodes_from(nodes())
    assert list(cached.all_nodes_as_iterable()) == [0, 1, 2]


def test_a_read_started_before_a_write_cannot_repopulate_the_cache():
    started, resume = Event(), Event()

    class SlowRead(NetworkXBackend):
        def get_node_count(self):
            count = super().get_node_count()
            started.set()
            assert resume.wait(5)
            return count

    cached = InMemoryCachedBackend(SlowRead())
    with ThreadPoolExecutor(max_workers=1) as pool:
        previous = pool.submit(cached.get_node_count)
        assert started.wait(5)
        cached.add_node("a", {})
        resume.set()
        assert previous.result() == 0
    assert cached.get_node_count() == 1


@pytest.mark.parametrize("use_proxy", [True, False])
def test_transaction_commit_and_rollback(use_proxy):
    with SQLBackend() as sql:
        cached = InMemoryCachedBackend(sql)
        target = cached if use_proxy else sql
        assert cached.get_node_count() == 0
        assert not cached.has_node("b")
        with target.transaction() as tx:
            tx.add_node("a", {})
            assert cached.get_node_count() == 1
            with cached.transaction():
                cached.add_node("b", {})
                assert cached.get_node_count() == 2
                assert cached.has_node("b")
        assert cached.get_node_count() == 2
        assert cached.has_node("b")

        with pytest.raises(RuntimeError, match="abort"):
            with target.transaction() as tx:
                tx.add_node("c", {})
                assert cached.get_node_count() == 3
                assert cached.has_node("c")
                raise RuntimeError("abort")
        assert cached.get_node_count() == 2
        assert not cached.has_node("c")


def test_direct_sql_writes_invalidate_all_caches_on_that_instance():
    with SQLBackend() as sql:
        first = InMemoryCachedBackend(sql)
        second = InMemoryCachedBackend(sql)
        assert not second.has_node("a")
        first.add_node("a", {"version": 1})
        assert second.has_node("a")
        assert second.get_node_by_id("a") == {"version": 1}
        with sql.transaction() as tx:
            tx.add_node("a", {"version": 2})
        assert second.get_node_by_id("a") == {"version": 2}


def test_lifecycle_methods_always_reach_the_backend():
    from sqlalchemy.exc import ResourceClosedError

    sql = SQLBackend()
    cached = InMemoryCachedBackend(sql)
    assert cached.get_node_count() == 0
    cached.commit()
    assert cached.get_node_count() == 0
    cached.commit()
    assert not sql._connection.in_transaction()
    assert cached.get_node_count() == 0
    sql.close()
    with pytest.raises(ResourceClosedError):
        cached.get_node_count()
    with pytest.raises(RuntimeError, match="closed"):
        cached.commit()


@pytest.mark.parametrize("cache_type", ["TTLCache", "LFUCache", "LRUCache"])
def test_python_equal_ids_can_have_different_text_keys(cache_type):
    with SQLBackend(directed=True) as sql:
        cached = InMemoryCachedBackend(sql, cache_type=cache_type)
        cached.add_node(1, {"type": "integer"})
        cached.add_node(1.0, {"type": "float"})
        cached.add_edge(1, 1.0, {"weight": 2})
        cached.add_edge(1.0, 1, {"weight": 5})
        cached.add_node(0.0, {})
        assert cached.has_node(0.0)
        assert not cached.has_node(-0.0)
        assert cached.get_node_by_id(1) == {"type": "integer"}
        assert cached.get_node_by_id(1.0) == {"type": "float"}
        assert cached.get_edge_by_id(u=1, v=1.0) == {"weight": 2}
        assert cached.get_edge_by_id(v=1, u=1.0) == {"weight": 5}
        assert cached.in_degrees([1]) == sql.in_degrees([1])


def test_only_known_reads_are_cached():
    class AdditionalMethods(NetworkXBackend):
        calls = 0

        def advance(self):
            self.calls += 1
            return self.calls

        def insert(self):
            self.add_node("b", {})

    cached = InMemoryCachedBackend(AdditionalMethods(), write_methods=["insert"])
    assert cached.advance() == 1
    assert cached.advance() == 2
    assert cached.get_node_count() == 0
    cached.add_node("a", {})
    assert cached.get_node_count() == 1
    cached.insert()
    assert cached.get_node_count() == 2
