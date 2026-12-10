import pytest
from ydb import PrimitiveType, QuerySessionPool, QueryStatsMode, TypedValue


CLUSTER_CONFIG = {
    "nodes": 1,
    "use_in_memory_pdisks": True,
    "extra_feature_flags": ["enable_compile_cache_v2", "enable_compile_cache_view"],
    "table_service_config": {
        "enable_new_rbo": True,
        "enable_new_rbo_pre_cbo_snapshot": True,
        "enable_fallback_on_row_tables": False,
        "enable_fallback_on_dml": False,
        "enable_fallback_to_yql_optimizer": False,
        "enable_temp_tables_for_user": True,
    },
}


@pytest.fixture
def pool(ydb_root, ydb_client):
    driver = ydb_client(ydb_root)
    driver.wait(timeout=5)
    with QuerySessionPool(driver) as sessions:
        yield sessions


def cached_query(pool, database, query):
    result, = pool.execute_with_retries(
        f"SELECT Query, QueryId, CompiledAt, AccessCount FROM `{database}/.sys/compile_cache_queries`"
    )
    return max((row for row in result.rows if row.Query == query), key=lambda row: row.CompiledAt)


def publication(row):
    return row.QueryId, row.CompiledAt


def read(session, query, parameters=None):
    tx = session.transaction()
    with tx.execute(query, parameters=parameters, commit_tx=True, stats_mode=QueryStatsMode.BASIC) as results:
        rows = [{col.name: row[col.name] for col in result.columns} for result in results for row in result.rows]
    stats = tx.last_query_stats
    assert stats is not None and stats.HasField("compilation")
    assert not stats.compilation.from_cache, "received a cached physical plan"
    return rows


def test_pre_cbo_reuse_and_schema_change(pool, ydb_root):
    execute = pool.execute_with_retries
    execute("CREATE TABLE items (id Int64 NOT NULL, value Int64, PRIMARY KEY (id))")
    execute("UPSERT INTO items (id, value) VALUES (1, 10), (2, 20)")
    query = "DECLARE $id AS Int64; SELECT * FROM items WHERE id = $id"

    with pool.checkout() as session:
        def item(key):
            row, = read(session, query, {"$id": TypedValue(key, PrimitiveType.Int64)})
            return row

        assert item(1) == {"id": 1, "value": 10}
        cold = cached_query(pool, ydb_root, query)
        assert item(2) == {"id": 2, "value": 20}
        execute("UPSERT INTO items (id, value) VALUES (1, 30)")
        assert item(1) == {"id": 1, "value": 30}
        warm = cached_query(pool, ydb_root, query)
        assert publication(warm) == publication(cold)
        assert warm.AccessCount == cold.AccessCount + 2

        execute("ALTER TABLE items ADD COLUMN extra Uint64")
        execute("UPSERT INTO items (id, extra) VALUES (1, 42)")
        assert item(1) == {"id": 1, "value": 30, "extra": 42}


def test_pre_cbo_recreated_table(pool, ydb_root):
    execute = pool.execute_with_retries
    create = "CREATE TABLE recreated (id Int64 NOT NULL, value Int64, PRIMARY KEY (id))"
    query = "SELECT value FROM recreated WHERE id = 1"
    execute(create)
    execute("UPSERT INTO recreated (id, value) VALUES (1, 10)")

    with pool.checkout() as reader:
        assert read(reader, query) == [{"value": 10}]
        original = cached_query(pool, ydb_root, query)
        # Keep the reader idle until the new table exists at the same path.
        execute("DROP TABLE recreated")
        execute(create)
        execute("UPSERT INTO recreated (id, value) VALUES (1, 20)")

        assert read(reader, query) == [{"value": 20}]
        replaced = cached_query(pool, ydb_root, query)
        assert publication(replaced) != publication(original)
        assert read(reader, query) == [{"value": 20}]
        warm = cached_query(pool, ydb_root, query)
        assert publication(warm) == publication(replaced)
        assert warm.AccessCount == replaced.AccessCount + 1


def test_pre_cbo_temp_table_isolation(pool, ydb_root):
    schema = "(id Int64 NOT NULL, value Int64, PRIMARY KEY (id))"
    query = "SELECT value FROM shadowed WHERE id = 1"
    pool.execute_with_retries(f"CREATE TABLE shadowed {schema}")
    pool.execute_with_retries("UPSERT INTO shadowed (id, value) VALUES (1, 10)")

    with pool.checkout() as shared, pool.checkout() as private:
        assert read(shared, query) == [{"value": 10}]
        original = cached_query(pool, ydb_root, query)
        list(private.execute(f"CREATE TEMP TABLE shadowed {schema}"))
        list(private.execute("UPSERT INTO shadowed (id, value) VALUES (1, 99)"))
        assert read(private, query) == [{"value": 99}]
        assert read(shared, query) == [{"value": 10}]
        assert publication(cached_query(pool, ydb_root, query)) == publication(original)
