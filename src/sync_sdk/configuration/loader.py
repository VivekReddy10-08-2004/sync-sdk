import re
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from .errors import ConfigurationError
from .models import SyncConfig

_MAX_BYTES = 1024 * 1024
_MAX_DEPTH = 32
_MAX_NODES = 10_000


def _yaml_module():
    try:
        import yaml
    except ImportError as error:
        raise ConfigurationError(
            "missing_extra", "YAML support requires offline-sync-sdk[config]"
        ) from error
    return yaml


def _loader_type(yaml):
    class StrictLoader(yaml.SafeLoader):
        pass

    # YAML 1.2 boolean behavior: yes/no/on/off stay strings.
    StrictLoader.yaml_implicit_resolvers = {
        key: list(value) for key, value in StrictLoader.yaml_implicit_resolvers.items()
    }
    for key, resolvers in list(StrictLoader.yaml_implicit_resolvers.items()):
        StrictLoader.yaml_implicit_resolvers[key] = [
            item for item in resolvers if item[0] != "tag:yaml.org,2002:bool"
        ]
    StrictLoader.add_implicit_resolver(
        "tag:yaml.org,2002:bool",
        re.compile(r"^(?:true|false)$", re.IGNORECASE),
        list("tTfF"),
    )

    def mapping(loader, node, deep=False):
        result = {}
        for key_node, value_node in node.value:
            key = loader.construct_object(key_node, deep=deep)
            if not isinstance(key, str):
                raise ConfigurationError(
                    "non_string_key", "configuration mapping keys must be strings"
                )
            if key == "<<":
                raise ConfigurationError("merge_key", "YAML merge keys are not allowed")
            if key in result:
                raise ConfigurationError(
                    "duplicate_key", f"duplicate configuration key: {key}"
                )
            result[key] = loader.construct_object(value_node, deep=deep)
        return result

    StrictLoader.add_constructor(
        yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, mapping
    )
    return StrictLoader


def _check_events(text: str, yaml) -> None:
    documents = 0
    try:
        for token in yaml.scan(text):
            if isinstance(token, yaml.tokens.ScalarToken) and token.value == "<<":
                raise ConfigurationError("merge_key", "YAML merge keys are not allowed")
        for event in yaml.parse(text):
            if isinstance(event, yaml.events.DocumentStartEvent):
                documents += 1
            if isinstance(event, yaml.events.AliasEvent) or getattr(
                event, "anchor", None
            ):
                raise ConfigurationError(
                    "yaml_alias", "YAML aliases and anchors are not allowed"
                )
            tag = getattr(event, "tag", None)
            if tag == "tag:yaml.org,2002:merge":
                raise ConfigurationError("merge_key", "YAML merge keys are not allowed")
            if tag and not tag.startswith("tag:yaml.org,2002:"):
                raise ConfigurationError("yaml_tag", "custom YAML tags are not allowed")
    except ConfigurationError:
        raise
    except yaml.YAMLError as error:
        raise ConfigurationError("invalid_yaml", "invalid YAML document") from error
    if documents != 1:
        raise ConfigurationError(
            "document_count", "exactly one YAML document is required"
        )


def _check_tree(value: Any, *, depth: int = 0) -> int:
    if depth > _MAX_DEPTH:
        raise ConfigurationError("max_depth", "configuration nesting exceeds 32 levels")
    nodes = 1
    children = (
        value.values()
        if isinstance(value, dict)
        else value
        if isinstance(value, list)
        else ()
    )
    for child in children:
        nodes += _check_tree(child, depth=depth + 1)
        if nodes > _MAX_NODES:
            raise ConfigurationError("max_nodes", "configuration exceeds 10000 nodes")
    return nodes


def loads_config(text: str, *, base_dir: str | Path | None = None) -> SyncConfig:
    encoded = text.encode("utf-8")
    if len(encoded) > _MAX_BYTES:
        raise ConfigurationError("max_size", "configuration exceeds 1 MiB")
    yaml = _yaml_module()
    _check_events(text, yaml)
    try:
        raw = yaml.load(text, Loader=_loader_type(yaml))
    except ConfigurationError:
        raise
    except yaml.YAMLError as error:
        raise ConfigurationError("invalid_yaml", "invalid YAML document") from error
    if not isinstance(raw, dict):
        raise ConfigurationError("invalid_root", "configuration root must be a mapping")
    _check_tree(raw)
    if base_dir is not None and isinstance(raw.get("client"), dict):
        path = raw["client"].get("sqlite_path")
        if isinstance(path, str) and not Path(path).is_absolute():
            raw["client"]["sqlite_path"] = str((Path(base_dir) / path).resolve())
    try:
        return SyncConfig.model_validate(raw)
    except ValidationError as error:
        first = error.errors(include_url=False)[0]
        path = ".".join(str(part) for part in first["loc"])
        raise ConfigurationError("invalid_config", first["msg"], path=path) from error


def load_config(path: str | Path) -> SyncConfig:
    config_path = Path(path)
    try:
        text = config_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as error:
        raise ConfigurationError(
            "read_error", "configuration could not be read"
        ) from error
    return loads_config(text, base_dir=config_path.resolve().parent)


def config_schema() -> dict[str, Any]:
    return SyncConfig.model_json_schema()
