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
  adapter: sqlite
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
  adapter: sqlite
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
