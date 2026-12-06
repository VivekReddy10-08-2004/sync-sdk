import pytest
from sqlalchemy import insert, inspect, select, update
from sqlalchemy.ext.asyncio import create_async_engine

from sync_sdk import SchemaCompatibility, SchemaCompatibilityError
from sync_sdk.adapters.sqlalchemy import (
    changes,
    clock,
    initialize_sync_metadata,
    processed,
    schema_compatibility,
    validate_sql_schema,
    versions,
)
from sync_sdk.compatibility import validate_schema_compatibility


def test_semantic_gateway_versions_and_modes_are_enforced():
    compatible = SchemaCompatibility(1, "0.2.10", "ready", "single")
    validate_schema_compatibility(
        compatible, partitioned=False, gateway_version="0.10.0"
    )
    with pytest.raises(SchemaCompatibilityError, match="older"):
        validate_schema_compatibility(
            compatible, partitioned=False, gateway_version="0.2.9"
        )
    with pytest.raises(SchemaCompatibilityError, match="not initialized"):
        validate_schema_compatibility(compatible, partitioned=True)


async def test_fresh_sql_metadata_is_marked_and_not_overwritten(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'fresh.db'}")
    await initialize_sync_metadata(engine)
    marker = await validate_sql_schema(engine)
    assert marker.schema_version == 1
    assert marker.migration_state == "ready"

    async with engine.begin() as connection:
        await connection.execute(
            update(schema_compatibility)
            .where(schema_compatibility.c.id == 1)
            .values(minimum_gateway_version="99.0.0")
        )
    with pytest.raises(SchemaCompatibilityError, match="older"):
        await initialize_sync_metadata(engine)
    async with engine.connect() as connection:
        assert (
            await connection.scalar(
                select(schema_compatibility.c.minimum_gateway_version)
            )
            == "99.0.0"
        )
    await engine.dispose()


async def test_recognized_legacy_sql_metadata_gets_marker(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'legacy.db'}")
    async with engine.begin() as connection:
        for table in (clock, versions, processed, changes):
            await connection.run_sync(table.create)
        await connection.execute(insert(clock).values(id=1, sequence=7, epoch="a" * 32))
    await initialize_sync_metadata(engine)
    assert (await validate_sql_schema(engine)).deployment_mode == "single"
    async with engine.connect() as connection:
        assert await connection.scalar(select(clock.c.sequence)) == 7
    await engine.dispose()


async def test_incomplete_legacy_sql_metadata_is_rejected(tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'partial.db'}")
    async with engine.begin() as connection:
        await connection.run_sync(clock.create)
    with pytest.raises(SchemaCompatibilityError, match="incomplete"):
        await initialize_sync_metadata(engine)
    async with engine.connect() as connection:
        tables = await connection.run_sync(
            lambda value: inspect(value).get_table_names()
        )
        assert schema_compatibility.name not in tables
    await engine.dispose()
