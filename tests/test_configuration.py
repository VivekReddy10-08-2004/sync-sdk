import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table

from sync_sdk import ForeignKey, SQLiteStore
from sync_sdk.configuration import (
    ConfigurationError,
    SQLBinding,
    build_client,
    build_gateway,
    load_config,
    loads_config,
    validate_config,
)

MINIMAL = """version: 1
client:
  sqlite_path: device.db
entities:
  - name: customer
    client: {}
  - name: order
    client:
      foreign_keys:
        - fields: [customer_id]
          entity: customer
          target_fields: [id]
"""


def test_load_config_is_strict_and_resolves_relative_path(tmp_path):
    path = tmp_path / "sync.yaml"
    path.write_text(MINIMAL)
    config = load_config(path)
    assert config.client is not None
    assert config.client.sqlite_path == (tmp_path / "device.db").resolve()
    assert config.entities[1].client.foreign_keys[0].entity == "customer"
    assert not (tmp_path / "device.db").exists()


@pytest.mark.parametrize(
    ("text", "code"),
    [
        (MINIMAL + "unknown: true\n", "invalid_config"),
        ("version: 1\nversion: 1\n", "duplicate_key"),
        ("version: 1\na: &x 1\nb: *x\n", "yaml_alias"),
        ("version: 1\nvalue: !unsafe x\n", "yaml_tag"),
        (
            "version: 1\nbase: {enabled: true}\nvalue: {<<: {enabled: true}}\n",
            "merge_key",
        ),
        ("version: 1\n---\nversion: 1\n", "document_count"),
        ("? 1\n: value\nversion: 1\n", "non_string_key"),
    ],
)
def test_loader_rejects_unsafe_or_ambiguous_documents(text, code):
    with pytest.raises(ConfigurationError) as caught:
        loads_config(text)
    assert caught.value.code == code


def test_yaml_12_boolean_words_do_not_become_booleans():
    with pytest.raises(ConfigurationError) as caught:
        loads_config("version: 1\ndiagnostics:\n  enabled: yes\n")
    assert caught.value.code == "invalid_config"
    assert caught.value.path == "diagnostics.enabled"


def test_configuration_limits_input_size():
    with pytest.raises(ConfigurationError, match="1 MiB"):
        loads_config("#" * (1024 * 1024 + 1))


class Transport:
    pass


def test_client_builder_registers_relations_atomically(tmp_path):
    config = loads_config(MINIMAL, base_dir=tmp_path)
    client = build_client(config, client_id="device", transport=Transport())
    try:
        rows = client.store.db.execute(
            "SELECT name, version FROM entity_schemas ORDER BY name"
        ).fetchall()
        assert [tuple(row) for row in rows] == [("customer", 1), ("order", 1)]
    finally:
        client.store.close()


def test_register_entities_rolls_back_every_schema_on_conflict(tmp_path):
    path = tmp_path / "local.db"
    with SQLiteStore(path, client_id="device") as store:
        store.register_entity(name="existing", foreign_keys={}, version=2)
        with pytest.raises(ValueError, match="higher version"):
            store.register_entities(
                [
                    ("new", (), 1),
                    ("existing", (ForeignKey(("parent_id",), "parent"),), 1),
                ]
            )
        names = {row[0] for row in store.db.execute("SELECT name FROM entity_schemas")}
        assert names == {"existing"}
        assert "new" not in store._foreign_keys


def test_gateway_builder_uses_allowlisted_sql_fields_only():
    table = Table(
        "orders",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("total", Integer),
        Column("secret", String),
    )
    config = loads_config(
        """version: 1
gateway:
  adapter: sqlalchemy
entities:
  - name: order
    gateway:
      binding: orders
      fields: [total]
"""
    )
    binding = SQLBinding(table, {"total": "total", "secret": "secret"})
    validate_config(config, role="gateway", bindings={"orders": binding})
    gateway = build_gateway(
        config, bindings={"orders": binding}, session_factory=lambda: None
    )
    native = gateway.store.bindings["order"]
    assert native.fields == {"total": "total"}


def test_gateway_validation_rejects_field_not_allowed_by_host():
    table = Table("orders", MetaData(), Column("id", Integer, primary_key=True))
    config = loads_config(
        """version: 1
gateway:
  adapter: sqlalchemy
entities:
  - name: order
    gateway:
      binding: orders
      fields: [secret]
"""
    )
    with pytest.raises(ConfigurationError) as caught:
        validate_config(
            config,
            role="gateway",
            bindings={"orders": SQLBinding(table, {"total": "total"})},
        )
    assert caught.value.code == "unknown_field"


@pytest.mark.parametrize(
    ("source", "code"),
    [
        ("[" * 500 + "]" * 500, "max_depth"),
        ("[" + "0," * 10_000 + "0]", "max_nodes"),
        ("version: !!int 1", "yaml_tag"),
        ("version: true\nclient: {sqlite_path: local.db}", "invalid_config"),
        ("version: 1.0\nclient: {sqlite_path: local.db}", "invalid_config"),
        ("version: 01\nclient: {sqlite_path: local.db}", "invalid_config"),
        ("version: '1'\nclient: {sqlite_path: local.db}", "invalid_config"),
        ("version: 2\nclient: {sqlite_path: local.db}", "invalid_config"),
        ("version: 1\nclient: {sqlite_path: '', batch_size: 1}", "invalid_config"),
        (
            "version: 1\nclient: {sqlite_path: local.db, batch_size: '1'}",
            "invalid_config",
        ),
        (
            "version: 1\nclient: {sqlite_path: local.db, backoff_base: 61}",
            "invalid_config",
        ),
        (
            "version: 1\nclient: {sqlite_path: local.db, max_retry_after: 1e999}",
            "invalid_config",
        ),
        (MINIMAL + "diagnostics: {investigation: {misspelled: 2}}", "invalid_config"),
        (MINIMAL.replace("customer_id", "''"), "invalid_config"),
    ],
)
def test_config_validation_boundaries(source, code):
    with pytest.raises(ConfigurationError) as caught:
        loads_config(source)
    assert caught.value.code == code


def test_bad_configuration_does_not_print_secrets():
    from traceback import format_exception

    secret = "postgresql://user:sensitive-password@private-host"
    for source in (
        f"version: 1\ngateway: {{adapter: {secret}}}",
        f"version: 1\n'{secret}': data",
        f"version: 1\nclient: {{sqlite_path: {secret}, batch_size: invalid}}",
        MINIMAL
        + "diagnostics: {model: {base_url: 'https://sensitive-password＠private-host', model: test}}",
    ):
        with pytest.raises(ConfigurationError) as caught:
            loads_config(source)
        assert "sensitive-password" not in "".join(format_exception(caught.value))


def test_config_file_size_checked_before_utf8_decode(tmp_path):
    path = tmp_path / "big.yaml"
    path.write_bytes(b"\xff" * (1024 * 1024 + 1))
    with pytest.raises(ConfigurationError) as caught:
        load_config(path)
    assert caught.value.code == "max_size"


def test_failed_client_build_releases_store_without_registration(tmp_path):
    path = tmp_path / "device.db"
    with SQLiteStore(path, client_id="device") as store:
        store.register_entity(name="order", foreign_keys={}, version=2)
    with pytest.raises(ValueError, match="higher version"):
        build_client(
            loads_config(MINIMAL, base_dir=tmp_path),
            client_id="device",
            transport=Transport(),
        )
    with SQLiteStore(path, client_id="device") as store:
        assert store._schema_versions == {"order": 2}


def test_diagnostics_resolve_secrets_only_at_explicit_enabled_build(monkeypatch):
    from sync_sdk.configuration import build_investigator

    reference = "SYNC_SDK_CONFIG_TEST_TOKEN"
    monkeypatch.delenv(reference, raising=False)
    source = (
        MINIMAL
        + f"""diagnostics:
  enabled: false
  model:
    base_url: https://example.org/v1
    model: sample
    api_key_env: {reference}
"""
    )
    assert build_investigator(loads_config(source)) is None
    enabled = loads_config(source.replace("enabled: false", "enabled: true"))
    with pytest.raises(ConfigurationError) as caught:
        build_investigator(enabled)
    assert caught.value.code == "missing_secret"
    monkeypatch.setenv(reference, "private-value")
    assert build_investigator(enabled) is not None
    assert "private-value" not in enabled.model_dump_json()
    with pytest.raises(ConfigurationError):
        loads_config(source.replace("https://example.org", "http://example.org"))


async def test_configured_client_and_gateway_match_native_execution():
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from sync_sdk import SyncClient
    from sync_sdk.adapters.direct import DirectTransport
    from sync_sdk.adapters.sqlalchemy_config import SQLAlchemyConfig

    tasks = Table(
        "tasks",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("title", String, nullable=False),
    )
    raw = """version: 1
client:
  sqlite_path: ':memory:'
  batch_size: 1
gateway:
  adapter: sqlalchemy
entities:
  - name: task
    client: {}
    gateway:
      binding: tasks
      fields: [title]
"""
    config = loads_config(raw)
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    native_options = SQLAlchemyConfig()
    native_options.register_table("task", tasks, fields={"title": "title"})
    try:
        await native_options.create_tables(engine)
        configured = build_gateway(
            config,
            session_factory=sessions,
            bindings={"tasks": SQLBinding(tasks, {"title": "title"})},
        )
        client = build_client(
            config, client_id="configured", transport=DirectTransport(configured)
        )
        with client.store, SQLiteStore(":memory:", client_id="native") as native_store:
            native = SyncClient(
                native_store,
                transport=DirectTransport(native_options.build(sessions)),
                batch_size=1,
            )
            client.enqueue(
                entity="task",
                entity_id="1",
                operation="create",
                payload={"title": "same feed"},
            )
            assert (await client.sync_once()).pushed == 1
            assert (await native.sync_once()).pulled == 1
            assert native_store.get_record("task", "1") == client.store.get_record(
                "task", "1"
            )
    finally:
        await engine.dispose()


async def test_mongo_binding_uses_host_tenant_field_and_does_not_connect():
    from sync_sdk.configuration import MongoBinding

    mongo_driver = pytest.importorskip("pymongo")
    config = loads_config("""version: 1
gateway:
  adapter: mongodb
  max_tenant_concurrency: 2
entities:
  - name: order
    gateway:
      binding: orders
      fields: [total]
""")
    bindings = {
        "orders": MongoBinding(
            "physical_orders",
            {"total": "amount", "private": "internal"},
            tenant_field="account",
        )
    }
    with pytest.raises(ConfigurationError, match="partitioning"):
        validate_config(config, role="gateway", bindings=bindings)
    validate_config(config, role="gateway", bindings=bindings, partitioned=True)
    async with mongo_driver.AsyncMongoClient(
        "mongodb://127.0.0.1:1", connect=False
    ) as mongo:
        gateway = build_gateway(
            config, bindings=bindings, database=mongo["test"], partitioned=True
        )
        native = gateway.store.bindings["order"]
        assert gateway.partitioned
        assert native.collection_name == "physical_orders"
        assert native.tenant_field == "account"
        assert native.fields == {"total": "amount"}


def test_examples_and_published_schema_match_the_models():
    import json
    from pathlib import Path

    from sync_sdk.configuration import config_schema

    root = Path(__file__).resolve().parents[1]
    schema = root / "docs" / "sync-config-v1.schema.json"
    assert config_schema() == json.loads(schema.read_text(encoding="utf-8"))
    for role in ("client", "gateway"):
        config = load_config(root / "examples" / "configuration" / f"{role}.yaml")
        assert getattr(config, role) is not None
