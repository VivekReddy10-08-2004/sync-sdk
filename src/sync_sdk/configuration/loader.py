import re
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from .errors import ConfigurationError
from .models import SyncConfig

_MAX_BYTES = 1024 * 1024
_MAX_DEPTH = 32
_MAX_NODES = 10_000


def _parse(text: str) -> Any:
    try:
        import yaml
    except ImportError:
        raise ConfigurationError(
            "missing_extra", "YAML support requires offline-sync-sdk[config]"
        ) from None

    class StrictLoader(yaml.SafeLoader):
        def construct_mapping(self, node, deep=False):
            result = {}
            for key_node, value_node in node.value:
                key = self.construct_object(key_node, deep=deep)
                if not isinstance(key, str):
                    raise ConfigurationError(
                        "non_string_key", "Mapping keys must be strings"
                    )
                if key == "<<":
                    raise ConfigurationError(
                        "merge_key", "YAML merge keys are not allowed"
                    )
                if key in result:
                    raise ConfigurationError("duplicate_key", "Duplicate mapping key")
                result[key] = self.construct_object(value_node, deep=deep)
            return result

    # Only JSON-style scalars are implicit. Other plain scalars are strings.
    StrictLoader.yaml_implicit_resolvers = {}
    scalars = (
        ("null", r"^(?:null)?$", ["n", ""]),
        ("bool", r"^(?:true|false)$", ["t", "f"]),
        ("int", r"^-?(?:0|[1-9][0-9]*)$", list("-0123456789")),
        (
            "float",
            r"^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+(?:[eE][+-]?[0-9]+)?|[eE][+-]?[0-9]+)$",
            list("-0123456789"),
        ),
    )
    for kind, pattern, initial in scalars:
        StrictLoader.add_implicit_resolver(
            f"tag:yaml.org,2002:{kind}", re.compile(pattern), initial
        )

    documents = depth = nodes = 0
    try:
        for event in yaml.parse(text):
            if isinstance(event, yaml.events.DocumentStartEvent):
                documents += 1
                if documents > 1:
                    break
            if isinstance(event, yaml.events.AliasEvent) or getattr(
                event, "anchor", None
            ):
                raise ConfigurationError(
                    "yaml_alias", "YAML aliases and anchors are not allowed"
                )
            if getattr(event, "tag", None) is not None:
                raise ConfigurationError(
                    "yaml_tag", "Explicit YAML tags are not allowed"
                )
            if isinstance(
                event, (yaml.events.ScalarEvent, yaml.events.CollectionStartEvent)
            ):
                nodes += 1
                if depth >= _MAX_DEPTH:
                    raise ConfigurationError(
                        "max_depth", "Configuration nesting exceeds 32 levels"
                    )
                if nodes > _MAX_NODES:
                    raise ConfigurationError(
                        "max_nodes", "Configuration exceeds 10000 nodes"
                    )
            if isinstance(event, yaml.events.CollectionStartEvent):
                depth += 1
            elif isinstance(event, yaml.events.CollectionEndEvent):
                depth -= 1
        if documents != 1:
            raise ConfigurationError(
                "document_count", "Exactly one YAML document is required"
            )
        return yaml.load(text, Loader=StrictLoader)
    except ConfigurationError:
        raise
    except (yaml.YAMLError, ValueError):
        raise ConfigurationError("invalid_yaml", "Invalid YAML document") from None


def loads_config(text: str, *, base_dir: str | Path | None = None) -> SyncConfig:
    try:
        too_large = len(text) > _MAX_BYTES or len(text.encode("utf-8")) > _MAX_BYTES
    except UnicodeEncodeError:
        raise ConfigurationError(
            "invalid_yaml", "Configuration must be valid UTF-8"
        ) from None
    if too_large:
        raise ConfigurationError("max_size", "Configuration exceeds 1 MiB")
    raw = _parse(text)
    if not isinstance(raw, dict):
        raise ConfigurationError("invalid_root", "Configuration root must be a mapping")
    try:
        config = SyncConfig.model_validate(raw)
    except ValidationError as error:
        first = error.errors(include_url=False, include_input=False)[0]
        location = first["loc"]
        if first["type"] == "extra_forbidden":
            location = location[:-1]
        path = ".".join(str(part) for part in location)
        if first["type"] == "union_tag_invalid":
            message = "Expected a supported gateway adapter"
        elif first["type"] == "value_error" and location[:2] == (
            "diagnostics",
            "model",
        ):
            message = "The diagnostics endpoint violates the model URL policy"
        else:
            message = first["msg"]
        raise ConfigurationError("invalid_config", message, path=path) from None
    if base_dir is not None and config.client is not None:
        sqlite_path = config.client.sqlite_path
        if sqlite_path != Path(":memory:") and not sqlite_path.is_absolute():
            config.client.sqlite_path = Path(base_dir).absolute() / sqlite_path
    return config


def load_config(path: str | Path) -> SyncConfig:
    config_path = Path(path)
    try:
        with config_path.open("rb") as source:
            encoded = source.read(_MAX_BYTES + 1)
        if len(encoded) > _MAX_BYTES:
            raise ConfigurationError("max_size", "Configuration exceeds 1 MiB")
        text = encoded.decode("utf-8")
    except (OSError, UnicodeError):
        raise ConfigurationError(
            "read_error", "Configuration could not be read"
        ) from None
    return loads_config(text, base_dir=config_path.absolute().parent)


def config_schema() -> dict[str, Any]:
    return SyncConfig.model_json_schema()
