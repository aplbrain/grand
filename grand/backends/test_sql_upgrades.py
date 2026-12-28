import sqlite3
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import pytest

sqlalchemy = pytest.importorskip("sqlalchemy")

from ._edge_identity import edge_identity  # noqa: E402
from ._sqlbackend import SQLBackend  # noqa: E402


@pytest.fixture
def legacy_graph(tmp_path):
    # Build the 0.7 tables independently of the current backend.
    path = tmp_path / "legacy.db"
    with sqlite3.connect(path) as db:
        db.executescript(
            """
            CREATE TABLE grand_Nodes (ID VARCHAR(64) PRIMARY KEY, _metadata JSON);
            CREATE TABLE grand_Edges (
                ID VARCHAR(64) PRIMARY KEY, _metadata JSON,
                Source VARCHAR(64), Target VARCHAR(64)
            );
            CREATE INDEX edge_source ON grand_Edges (Source);
            CREATE INDEX edge_target ON grand_Edges (Target);
            INSERT INTO grand_Nodes VALUES ('A', '{"kind":"cell"}'), ('B', '{}');
            INSERT INTO grand_Edges VALUES
                ('__A__B', '{"kind":"synapse","weight":1}', 'A', 'B');
            """
        )
    db.close()
    return path


@pytest.mark.parametrize("method", ["single", "batch", "dataframe"])
@pytest.mark.parametrize("directed", [True, False])
def test_update_legacy_edge_and_reopen(legacy_graph, method, directed):
    url = f"sqlite:///{legacy_graph}"
    u, v = ("A", "B") if directed else ("B", "A")
    with SQLBackend(db_url=url, directed=directed) as graph:
        assert graph.get_edge_by_id(u, v) == {"kind": "synapse", "weight": 1}
        if method == "single":
            assert graph.add_edge(u, v, {"weight": 2}) == "__A__B"
        elif method == "batch":
            graph.add_edges_from([(u, v, {"weight": 2})])
        else:
            graph.ingest_from_edgelist_dataframe(
                pd.DataFrame({"u": [u], "v": [v], "weight": [2]}), "u", "v"
            )
        assert len(graph.add_edge("B", "C", {"new": True})) == 67

    with SQLBackend(db_url=url, directed=directed) as graph:
        assert graph.get_node_count() == 3
        assert graph.get_node_by_id("A") == {"kind": "cell"}
        assert graph.get_edge_count() == 2
        assert graph.get_edge_by_id("A", "B") == {"kind": "synapse", "weight": 2}
        assert graph.get_edge_by_id("B", "C") == {"new": True}
        assert graph.add_edge("A", "B", {}) == "__A__B"
        if directed:
            graph.add_edge("B", "A", {})
            assert graph.get_edge_by_id("B", "A") == {}


@pytest.mark.parametrize(
    "reverse, current_ids", [(False, False), (True, False), (True, True)]
)
def test_ambiguous_edge_aborts_batch(legacy_graph, reverse, current_ids):
    u, v = ("B", "A") if reverse else ("A", "B")
    with sqlite3.connect(legacy_graph) as db:
        if current_ids:
            db.execute("UPDATE grand_Edges SET ID = ?", (edge_identity("A", "B"),))
        db.execute(
            "INSERT INTO grand_Edges VALUES (?, ?, ?, ?)",
            (edge_identity(u, v), '{"new":true}', u, v),
        )
        original = db.execute("SELECT * FROM grand_Edges ORDER BY ID").fetchall()

    url = f"sqlite:///{legacy_graph}"
    conflict = r"Multiple edges.*v1_.*SQL-upgrades"
    with SQLBackend(db_url=url, directed=not reverse) as graph:
        with pytest.raises(ValueError, match=conflict) as exc:
            graph.get_edge_by_id("A", "B")
        assert all(row[0] in str(exc.value) for row in original)
        with pytest.raises(ValueError, match=conflict):
            graph.add_edge("A", "B", {"weight": 7})
        with pytest.raises(ValueError, match=conflict):
            graph.add_edges_from([("C", "D"), ("A", "B")])
        with pytest.raises(ValueError, match=conflict):
            # Exercise rollback after an earlier chunk has already been written.
            rows = [(str(i), "C") for i in range(200)] + [("A", "B")]
            graph.ingest_from_edgelist_dataframe(
                pd.DataFrame(rows, columns=["u", "v"]), "u", "v"
            )

    assert db.execute("SELECT * FROM grand_Edges ORDER BY ID").fetchall() == original
    assert db.execute("SELECT count(*) FROM grand_Nodes").fetchone() == (2,)
    db.close()


def test_legacy_key_collision_does_not_select_unrelated_edge(legacy_graph):
    with sqlite3.connect(legacy_graph) as db:
        db.execute(
            """INSERT INTO grand_Edges VALUES ('__A__B__C', '{"old":true}', 'A__B', 'C')"""
        )
    db.close()
    with SQLBackend(db_url=f"sqlite:///{legacy_graph}", directed=True) as graph:
        graph.add_edges_from([("A", "B__C"), ("A__B", "C", {"weight": 2})])
        assert graph.get_edge_by_id("A", "B__C") == {}
        assert graph.get_edge_by_id("A__B", "C") == {"old": True, "weight": 2}


@pytest.mark.parametrize("u, v", [("A", "B"), ("B", "A")])
def test_explicit_transaction_rejects_legacy_duplicate(legacy_graph, u, v):
    with SQLBackend(db_url=f"sqlite:///{legacy_graph}") as graph:
        with pytest.raises(sqlalchemy.exc.IntegrityError), graph.transaction():
            graph.add_edge("C", "D", {})
            graph.add_edge(u, v, {})
        assert graph.get_edge_count() == 1
        assert graph.get_node_count() == 2


def test_reject_narrow_edge_key_before_ddl(legacy_graph, monkeypatch):
    url = f"sqlite:///{legacy_graph}"
    engine = sqlalchemy.create_engine(url)
    with engine.begin() as connection:
        connection.exec_driver_sql("ALTER TABLE grand_Edges RENAME TO links")
        connection.exec_driver_sql("ALTER TABLE links RENAME COLUMN ID TO link_key")
    # Exercise the width guard with real reflected columns and no external DB.
    monkeypatch.setattr(engine.dialect, "name", "postgresql")
    monkeypatch.setattr(sqlalchemy, "create_engine", lambda *a, **kw: engine)
    with pytest.raises(ValueError, match=r"links.link_key.*VARCHAR\(67\)"):
        SQLBackend(
            db_url=url,
            edge_table_name="links",
            primary_key="link_key",
            node_table_name="vertices",
        )
    inspector = sqlalchemy.inspect(engine)
    assert not inspector.has_table("vertices")
    assert inspector.get_columns("links")[0]["type"].length == 64
    engine.dispose()


def test_repeated_batch_updates_preserve_custom_legacy_row(legacy_graph):
    with sqlite3.connect(legacy_graph) as db:
        db.executescript(
            """
            ALTER TABLE grand_Nodes RENAME COLUMN ID TO _existing_id;
            ALTER TABLE grand_Edges RENAME COLUMN ID TO _existing_id;
            ALTER TABLE grand_Edges RENAME COLUMN Source TO src;
            ALTER TABLE grand_Edges RENAME COLUMN Target TO dst;
            """
        )
    db.close()
    options = {
        "db_url": f"sqlite:///{legacy_graph}",
        "primary_key": "_existing_id",
        "edge_table_source_column": "src",
        "edge_table_target_column": "dst",
    }
    with SQLBackend(**options) as graph:
        graph.add_edges_from(
            [("A", "B", {"weight": 3}), ("B", "A", {"extra": 4}), ("C", "C")]
        )
    with SQLBackend(**options) as graph:
        assert graph.get_edge_count() == 2
        assert graph.get_edge_by_id("C", "C") == {}
        assert graph.get_edge_by_id("A", "B") == {
            "kind": "synapse",
            "weight": 3,
            "extra": 4,
        }


def test_recover_node_table_replaced_by_legacy_import(legacy_graph):
    url = f"sqlite:///{legacy_graph}"
    with sqlite3.connect(legacy_graph) as db:
        db.executescript(
            """
            ALTER TABLE grand_Nodes RENAME TO old_nodes;
            CREATE TABLE grand_Nodes (ID BIGINT, _metadata JSON);
            INSERT INTO grand_Nodes VALUES (1, '{"old":true}'), (2, '{}');
            UPDATE grand_Edges SET ID='__1.0__2.0', Source='1', Target='2';
            """
        )
    with pytest.raises(ValueError, match=r"grand_Nodes.ID.*primary key"):
        SQLBackend(db_url=url)
    db.executescript(
        """
        BEGIN;
        CREATE TABLE grand_Nodes_repaired (ID VARCHAR(64) NOT NULL PRIMARY KEY, _metadata JSON);
        INSERT INTO grand_Nodes_repaired SELECT CAST(ID AS TEXT), _metadata FROM grand_Nodes;
        COMMIT;
        """
    )
    db.close()
    with SQLBackend(db_url=url, node_table_name="grand_Nodes_repaired") as graph:
        assert graph.add_edge(1, 2, {"new": True}) == "__1.0__2.0"
    with SQLBackend(db_url=url, node_table_name="grand_Nodes_repaired") as graph:
        assert graph.get_node_count() == 2
        assert graph.get_node_by_id("1") == {"old": True}
        assert graph.get_edge_count() == 1
        assert graph.get_edge_by_id("1", "2")["kind"] == "synapse"


def test_open_preserves_legacy_indexes(legacy_graph):
    with SQLBackend(db_url=f"sqlite:///{legacy_graph}") as graph:
        indexes = sqlalchemy.inspect(graph._engine).get_indexes("grand_Edges")
        assert {i["name"]: i["column_names"] for i in indexes} == {
            "edge_source": ["Source"],
            "edge_target": ["Target"],
        }

    with SQLBackend() as graph:
        indexes = sqlalchemy.inspect(graph._engine).get_indexes("grand_Edges")
        assert any(i["column_names"] == ["Source", "Target"] for i in indexes)


def test_case_insensitive_collation_keeps_distinct_endpoints(tmp_path):
    path = tmp_path / "nocase.db"
    with sqlite3.connect(path) as db:
        db.executescript(
            """
            CREATE TABLE grand_Edges (
                ID VARCHAR(67) PRIMARY KEY, _metadata JSON,
                Source VARCHAR(64) COLLATE NOCASE, Target VARCHAR(64) COLLATE NOCASE
            );
            """
        )
    db.close()
    with pytest.warns(RuntimeWarning, match="lacks an endpoint index"):
        graph = SQLBackend(db_url=f"sqlite:///{path}", directed=True)
    with graph:
        graph.add_edge("a", "b", {"old": True})
        with pytest.raises(KeyError):
            graph.get_edge_by_id("A", "B")
        graph.add_edges_from([("A", "B", {"new": True}), ("C", "D")])
        assert graph.get_edge_by_id("a", "b") == {"old": True}
        assert graph.get_edge_by_id("A", "B") == {"new": True}
        assert sqlalchemy.inspect(graph._engine).get_indexes("grand_Edges") == []


@pytest.mark.parametrize("directed", [True, False])
def test_transaction_sees_legacy_edge_added_after_open(tmp_path, directed):
    path = tmp_path / "graph.db"
    u, v = ("A", "B") if directed else ("B", "A")
    with SQLBackend(db_url=f"sqlite:///{path}", directed=directed) as graph:
        with graph.transaction():
            graph.add_edge("A", "B", {"weight": 1})
            assert not graph.has_node("C")

        # Another writer introduces a legacy duplicate after the first lookup.
        with sqlite3.connect(path) as db:
            db.execute("INSERT INTO grand_Nodes VALUES ('C', '{}')")
            db.execute(
                """INSERT INTO grand_Edges VALUES ('__A__B', '{"old":true}', 'A', 'B')"""
            )
        db.close()

        with pytest.raises(ValueError, match="Multiple edges"), graph.transaction():
            assert graph.has_node("C")
            graph.add_edge("C", "D", {})
            graph.add_edge(u, v, {"weight": 2})
        assert not graph.has_node("D")
        assert graph.get_edge_count() == 2


def test_shared_sql_connection_consumes_each_lookup_before_reuse(legacy_graph):
    with SQLBackend(
        db_url=f"sqlite:///{legacy_graph}",
        sqlalchemy_kwargs={"connect_args": {"check_same_thread": False}},
    ) as graph:
        graph.add_edge("A", "C", {"weight": 2})

        def read_weight(target):
            assert graph.has_node(target)
            return graph.get_edge_by_id("A", target)["weight"]

        with ThreadPoolExecutor(max_workers=4) as pool:
            assert list(pool.map(read_weight, ["B", "C"] * 100)) == [1, 2] * 100


@pytest.fixture
def numpy_graph(legacy_graph):
    # Grand 0.8 computed the v1 ID from strings but bound the original scalars.
    with sqlite3.connect(legacy_graph) as db:
        db.execute(
            """INSERT INTO grand_Nodes VALUES ('1', '{"old":true}'), ('2', '{}')"""
        )
        db.execute(
            """INSERT INTO grand_Edges VALUES (?, '{"weight":4}', ?, ?)""",
            (edge_identity(1, 2), np.int64(1), np.int64(2)),
        )
        assert db.execute(
            "SELECT typeof(Source), typeof(Target) FROM grand_Edges WHERE ID = ?",
            (edge_identity(1, 2),),
        ).fetchone() == ("blob", "blob")
    db.close()
    return legacy_graph


@pytest.mark.parametrize("directed", [True, False])
def test_reopen_sqlite_numpy_edge(numpy_graph, directed):
    url = f"sqlite:///{numpy_graph}"
    u, v = (1, 2) if directed else (2, 1)
    with SQLBackend(db_url=url, directed=directed) as graph:
        assert graph.has_edge(1, 2)
        assert graph.has_edge(2, 1) is (not directed)
        assert graph.get_edge_by_id(u, v) == {"weight": 4}
        assert graph.add_edge(u, v, {"single": True}) == edge_identity(1, 2)
        graph.add_edges_from([(u, v, {"batch": True}), ("A", "B")])
        graph.ingest_from_edgelist_dataframe(
            pd.DataFrame({"u": [u, 3], "v": [v, 4], "kind": ["old", "new"]}), "u", "v"
        )

    with SQLBackend(db_url=url, directed=directed) as graph:
        assert graph.get_edge_count() == 3
        assert graph.get_node_by_id(1) == {"old": True}
        assert graph.get_edge_by_id("1", "2") == {
            "weight": 4,
            "single": True,
            "batch": True,
            "kind": "old",
        }
        assert graph.get_edge_by_id(3, 4) == {"kind": "new"}


@pytest.mark.parametrize(
    "source, target",
    [
        (np.int8(-1), np.uint64(2**64 - 1)),
        (np.int16(-42), "B"),
        (np.int32(9), np.int32(9)),
    ],
)
def test_sqlite_numpy_edge_matches_ordered_key(legacy_graph, source, target):
    with sqlite3.connect(legacy_graph) as db:
        db.execute(
            "INSERT INTO grand_Edges VALUES (?, '{}', ?, ?)",
            (edge_identity(source, target), source, target),
        )
    db.close()
    with SQLBackend(db_url=f"sqlite:///{legacy_graph}") as graph:
        assert graph.has_edge(str(target), str(source))


@pytest.mark.parametrize("reverse", [False, True])
def test_ambiguous_sqlite_numpy_edge(numpy_graph, reverse):
    with sqlite3.connect(numpy_graph) as db:
        if reverse:
            db.execute(
                "INSERT INTO grand_Edges VALUES (?, '{}', ?, ?)",
                (edge_identity(2, 1), np.int64(2), np.int64(1)),
            )
        else:
            db.execute("INSERT INTO grand_Edges VALUES ('__1__2', '{}', '1', '2')")
        before = db.execute("SELECT * FROM grand_Edges ORDER BY ID").fetchall()
    with SQLBackend(db_url=f"sqlite:///{numpy_graph}", directed=not reverse) as graph:
        with pytest.raises(ValueError, match="Multiple edges"):
            graph.get_edge_by_id(1, 2)
        with pytest.raises(ValueError, match="Multiple edges"):
            graph.add_edges_from([(3, 4), (1, 2, {"weight": 7})])
        assert not graph.has_node(3)
    assert db.execute("SELECT * FROM grand_Edges ORDER BY ID").fetchall() == before
    db.close()


@pytest.mark.parametrize(
    "source, target",
    [(np.int64(2), np.int64(1)), (np.int64(1), "3"), (b"1", "2"), (b"\x01\0\0", "2")],
)
def test_sqlite_exact_key_still_requires_matching_endpoints(
    numpy_graph, source, target
):
    with sqlite3.connect(numpy_graph) as db:
        db.execute(
            "UPDATE grand_Edges SET Source=?, Target=? WHERE ID=?",
            (source, target, edge_identity(1, 2)),
        )
    with SQLBackend(db_url=f"sqlite:///{numpy_graph}") as graph:
        with pytest.raises(ValueError, match="conflicting endpoints"):
            graph.add_edge(2, 1, {"weight": 7})
    assert db.execute(
        "SELECT _metadata FROM grand_Edges WHERE ID=?", (edge_identity(1, 2),)
    ).fetchone() == ('{"weight":4}',)
    db.close()
