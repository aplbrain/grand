# Reopening a SQL graph from Grand 0.7 or 0.8

Stop writers and back up both tables before changing the schema. Use the
original column names and `directed` setting when you reopen the graph. Grand
checks the keys before creating any missing tables. It leaves existing tables
and indexes in place.

## Check SQLite for binary IDs before reopening

With the default table and column names, run

```sql
SELECT hex("ID") FROM "grand_Nodes" WHERE typeof("ID") = 'blob';
SELECT "ID", hex("Source"), hex("Target") FROM "grand_Edges"
WHERE typeof("Source") = 'blob' OR typeof("Target") = 'blob';
```

Grand 0.7 and 0.8 could store NumPy integers as BLOBs in either table.
If node IDs or the endpoints of `__A__B` edges are binary, reads can miss
them and writes can create duplicates. Reconcile these rows on a copy before
using Grand or copying the node table below. Use the original data to map
both node IDs and endpoints to text. Check for collisions and preserve
metadata. Neither a delimited edge ID nor `CAST(... AS TEXT)` reliably
recovers the decimal IDs.

Grand 0.8 could store binary endpoints even when the node IDs were text.
Point reads and updates recognize NumPy integers when the ordered `v1_` key
matches and each endpoint agrees with the requested ID. Integer buffers must
match the decimal ID in native byte order at a width of 1, 2, 4 or 8 bytes.
Reconcile other binary encodings, including floats and booleans, manually.

Updates leave the stored endpoints untouched. Neighbor and degree queries
and the SQL audits below can miss matches between BLOBs and text.
`remove_node` can leave edges behind. Verify and convert the endpoints to
text before using these operations.

## Check the edge ID width

New edge IDs take 67 characters. SQLite accepts them in a `VARCHAR(64)` column
without a schema change. On databases that enforce the declared width, widen
only the edge ID if it is shorter than 67 characters. For example, on PostgreSQL
with the default 0.7 names and a `VARCHAR(64)` edge ID, run

```sql
ALTER TABLE "grand_Edges" ALTER COLUMN "ID" TYPE VARCHAR(67);
```

Skip this step for an already wide enough or unbounded column. On MySQL or
MariaDB, inspect `SHOW CREATE TABLE grand_Edges` and use `MODIFY COLUMN` with the
original column definition, changing only the width. Schedule the change for
a maintenance window since it can lock or rebuild the table.

## Recover a node table without a primary key

Both tables need their ID column as the sole primary key. Some 0.7 DataFrame
imports replaced the node table and dropped its key. If that happened, copy
the IDs as strings and preserve the JSON metadata. Check for null IDs,
collisions after conversion and IDs longer than the destination column allows.
Reconcile any conflicts before copying. On PostgreSQL or MySQL use a string
primary key such as `VARCHAR(64)` for nodes that fit, even if pandas stored
integers in the original table.

For the default SQLite schema, run this once with an unused destination name.
Roll back on any error. The source stays intact.

```sql
BEGIN;
CREATE TABLE "grand_Nodes_repaired" (
    "ID" VARCHAR(64) NOT NULL PRIMARY KEY, "_metadata" JSON
);
INSERT INTO "grand_Nodes_repaired" ("ID", "_metadata")
SELECT CAST("ID" AS TEXT), "_metadata" FROM "grand_Nodes";
COMMIT;
```

Verify the copied IDs and metadata against the original table and check that
the edge endpoints match. On every subsequent open, pass
`node_table_name="grand_Nodes_repaired"` to `SQLBackend` with the original
edge table. Reuse this copy instead of repeating the import.

## Check for duplicate edges

Grand keeps old edge IDs such as `__A__B` and uses the stored endpoints to
identify each edge. Single writes, batches and DataFrame imports update that
row in place, preserving omitted attributes. In an undirected graph this also
applies to a reversed pair. Inside an explicit `transaction()`, a duplicate
single `add_edge` raises an integrity error, including a reversed undirected
edge. Use `add_edges_from` to merge updates in a transaction.

Check undirected graphs from 0.8 even if every edge ID starts with `v1_`.
Earlier releases could store both orientations of an undirected edge or
write a second ID for an existing pair. Point reads and updates now reject
ambiguous pairs and list the conflicting IDs. Opening a graph does not scan
for duplicates.

To audit a directed graph offline in SQLite or PostgreSQL, run

```sql
SELECT "Source", "Target", COUNT(*)
FROM "grand_Edges"
GROUP BY "Source", "Target"
HAVING COUNT(*) > 1;
```

For an undirected graph, group both orientations together instead.

```sql
SELECT CASE WHEN "Source" <= "Target" THEN "Source" ELSE "Target" END AS u,
       CASE WHEN "Source" <= "Target" THEN "Target" ELSE "Source" END AS v,
       COUNT(*)
FROM "grand_Edges"
GROUP BY 1, 2
HAVING COUNT(*) > 1;
```

Inspect all matching rows before choosing the attributes and ID to keep.
Resolve conflicts in your migration and verify the graph after reopening.
Grand cannot infer which value is authoritative from the ID format.

## Check endpoint indexes

New tables index `(Source, Target)` together and `Target` separately. A graph
with only single-column indexes can be slow to query at high-degree nodes.
If an index is missing, queries may scan the table. Inspect your indexes and
add only the missing ones during maintenance. For the default SQLite or
PostgreSQL schema, the following statements leave the old indexes in place.

```sql
CREATE INDEX IF NOT EXISTS grand_edge_endpoints ON "grand_Edges" ("Source", "Target");
CREATE INDEX IF NOT EXISTS edge_target ON "grand_Edges" ("Target");
```
