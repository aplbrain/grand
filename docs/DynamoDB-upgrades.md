# Reopening a DynamoDB graph from Grand 0.7

Grand 0.7 created edge tables without the two global secondary indexes used
for traversal. On open, Grand uses `DescribeTable` and warns if either index
is missing, incompatible or still building. Operations that need an unavailable
index raise an error. You can still inspect the table and repair items using
their primary keys.

## Before you start

Pause writers, finish any other index builds and back up both tables.
Check the account, region, endpoint, table names, primary key and `directed`
setting. Grand creates missing tables for new graphs, so verify that both
tables already exist. The default endpoint
is `http://localhost:4566`.

For a directed edge from `A` to `B`, Grand looks up the current key first.
On a miss, Grand requires a working source index before it checks the legacy
key `__A__B`. Both key reads are strongly consistent.

If you supplied your own edge IDs or imported a column that overwrote the
primary key, reconcile those records before writing. An edge with a custom ID
can appear in a neighbor list even when a direct lookup misses it. Calling
`add_edge` for that pair can create a second row. The index upgrade leaves
existing IDs unchanged.

Plan for a full, strongly consistent scan of the edge table on **each explicit
upgrade**, even when both indexes exist. The scan reads the ID, `Source` and
`Target` from every page. It needs `dynamodb:Scan` and the usual
`dynamodb:DescribeTable` access. Creating an index also requires
`dynamodb:UpdateTable` and adds storage and write costs. Review
[AWS's backfill guidance](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.OnlineOps.html)
before scheduling the work.

## Upgrade and reopen

Use your original connection settings. For example, on a local directed graph
with the default names, run

```python
from grand.backends import DynamoDBBackend

options = dict(directed=True, node_table_name="grand_Nodes", edge_table_name="grand_Edges")
graph = DynamoDBBackend(**options)
graph.upgrade_edge_indexes()
graph = DynamoDBBackend(**options)
```

On an on-demand table the upgrade creates only missing indexes, one at a time.
Each must have a single string partition key, no sort key and an `ALL`
projection so reads include metadata.

| Index | Partition key |
| --- | --- |
| `grand_Source` | `Source` |
| `grand_Target` | `Target` |

The upgrade never rewrites items, replaces indexes or changes the billing
mode. If a name is already used for a different definition, check the table
and resolve the conflict before retrying. For provisioned tables, have the
table owner set capacity and create the missing indexes manually after
checking the endpoint values.

A table can be `ACTIVE` while an index is still building. The upgrade waits
for both indexes to be `ACTIVE`. The default 900-second wait excludes the
scan. On timeout or interruption, check progress with `DescribeTable` and
rerun the same call. A timeout leaves any submitted build running. Use
`timeout=3600` to allow a longer wait.

Reopen every graph instance after the upgrade. Before resuming writes, check
known edges in their stored direction with `get_edge_by_id`,
`get_node_neighbors` and `get_node_predecessors`. Allow for eventual
consistency on index reads. Use `add_edge` with the original endpoint order
to update an old edge in place, retaining its ID and omitted attributes.

## If the scan finds an invalid endpoint

Both endpoints must be nonempty strings of at most 2,048 UTF-8 bytes each.
[DynamoDB can omit invalid keys during backfill](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.OnlineOps.ViolationDetection.html).
The scan stops at the first invalid edge before submitting a build.

Use the reported ID to check the record against the original data. Some 0.7
DataFrame imports stored numeric endpoints. For a single edge from `1` to
`2`, first confirm that the intended node IDs are `"1"` and `"2"`, the edge
ID is exactly `__1__2` and no second edge exists for this pair. You can then
reimport just the two endpoint columns with `ingest_from_edgelist_dataframe`.
Verify the original ID, endpoints and attributes before retrying. Resolve
conflicting IDs or duplicate pairs on a copy first. The upgrade does not
choose between duplicates or infer endpoints by splitting an old ID.
