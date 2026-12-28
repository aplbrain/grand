"""Schema checks and explicit upgrades for DynamoDB edge tables."""

import time


SOURCE_INDEX = "grand_Source"
TARGET_INDEX = "grand_Target"
EDGE_INDEXES = {SOURCE_INDEX: "Source", TARGET_INDEX: "Target"}
GUIDE = "https://github.com/aplbrain/grand/blob/master/docs/DynamoDB-upgrades.md"


def index_definition(name, key):
    return {
        "IndexName": name,
        "KeySchema": [{"AttributeName": key, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
    }


def index_statuses(table, primary_key):
    types = {
        attr["AttributeName"]: attr["AttributeType"]
        for attr in table["AttributeDefinitions"]
    }
    if (
        table["KeySchema"] != [{"AttributeName": primary_key, "KeyType": "HASH"}]
        or types.get(primary_key) != "S"
        or primary_key in EDGE_INDEXES.values()
    ):
        raise ValueError(
            f"Check the edge table name and primary_key. {table['TableName']} "
            f"needs {primary_key!r} as its sole string key, distinct from the "
            f"endpoints. See {GUIDE}."
        )

    indexes = {i["IndexName"]: i for i in table.get("GlobalSecondaryIndexes", [])}
    statuses = {}
    for name, key in EDGE_INDEXES.items():
        index = indexes.get(name)
        if index is None:
            statuses[name] = "MISSING" if types.get(key, "S") == "S" else "INCOMPATIBLE"
        elif (
            types.get(key) != "S"
            or index["KeySchema"] != index_definition(name, key)["KeySchema"]
            or index["Projection"]["ProjectionType"] != "ALL"
        ):
            # Partial projections would silently drop metadata from query results.
            statuses[name] = "INCOMPATIBLE"
        else:
            statuses[name] = index["IndexStatus"]
    return statuses


def _check_endpoints(client, table_name, primary_key):
    # Backfill can silently omit rows with missing or invalid index keys.
    pages = client.get_paginator("scan").paginate(
        TableName=table_name,
        ConsistentRead=True,
        ProjectionExpression="#id, #src, #dst",
        ExpressionAttributeNames={
            "#id": primary_key,
            "#src": "Source",
            "#dst": "Target",
        },
    )
    for page in pages:
        for item in page["Items"]:
            for key in EDGE_INDEXES.values():
                value = item.get(key, {}).get("S")
                if not value or len(value.encode()) > 2048:
                    raise ValueError(
                        f"Repair {key} on {table_name} edge {item[primary_key]['S']!r}. "
                        f"Expected a nonempty string of at most 2048 UTF-8 bytes. "
                        f"See {GUIDE}."
                    )


def _wait_for_indexes(client, table_name, primary_key, submitted, deadline):
    while True:
        table = client.describe_table(TableName=table_name)["Table"]
        statuses = index_statuses(table, primary_key)
        if table["TableStatus"] not in {"ACTIVE", "CREATING", "UPDATING"}:
            raise ValueError(
                f"Cannot upgrade {table_name} while {table['TableStatus']}."
            )
        for name, status in statuses.items():
            if status not in {"ACTIVE", "CREATING", "UPDATING", "MISSING"}:
                raise ValueError(
                    f"{table_name}.{name} is {status}. Check the string partition "
                    f"key {EDGE_INDEXES[name]} and ALL projection. See {GUIDE}."
                )

        # TableStatus can be ACTIVE during backfill. A newly submitted index
        # may also be absent from the first DescribeTable responses.
        missing = [name for name, status in statuses.items() if status == "MISSING"]
        if (
            table["TableStatus"] == "ACTIVE"
            and all(s in {"ACTIVE", "MISSING"} for s in statuses.values())
            and not submitted.intersection(missing)
        ):
            mode = table.get("BillingModeSummary", {}).get("BillingMode")
            if missing and mode != "PAY_PER_REQUEST":
                raise ValueError(
                    f"Set index capacity manually for {table_name}. Automatic creation "
                    f"requires on-demand billing. See {GUIDE}."
                )
            return table, missing

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(
                f"{table_name} is {table['TableStatus']}, indexes {statuses}. "
                f"Check build progress and rerun upgrade_edge_indexes. See {GUIDE}."
            )
        time.sleep(min(5, remaining))


def upgrade_indexes(client, table_name, primary_key, timeout):
    submitted = set()
    deadline = time.monotonic() + timeout
    _wait_for_indexes(client, table_name, primary_key, submitted, deadline)
    # Only waiting for builds counts against the timeout.
    scan_start = time.monotonic()
    _check_endpoints(client, table_name, primary_key)
    deadline += time.monotonic() - scan_start

    # Recheck after the scan and after each asynchronous UpdateTable.
    while True:
        table, missing = _wait_for_indexes(
            client, table_name, primary_key, submitted, deadline
        )
        if not missing:
            return
        name = missing[0]
        key = EDGE_INDEXES[name]
        definitions = list(table["AttributeDefinitions"])
        if not any(attr["AttributeName"] == key for attr in definitions):
            definitions.append({"AttributeName": key, "AttributeType": "S"})
        client.update_table(
            TableName=table_name,
            AttributeDefinitions=definitions,
            GlobalSecondaryIndexUpdates=[{"Create": index_definition(name, key)}],
        )
        submitted.add(name)
