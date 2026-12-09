"""Configuration schema and JSON persistence for the Mobile JKN service."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, fields
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from typing import Any, TypeVar


def default_config_path() -> Path:
    """Return ``MJKN_CONFIG_PATH`` if set, else ``config.json`` next to executable or project root."""
    env_path = os.environ.get("MJKN_CONFIG_PATH", "").strip()
    if env_path:
        return Path(env_path)
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent / "config.json"
    return Path(__file__).resolve().parents[2] / "config.json"


class ConfigError(Exception):
    """Raised when configuration cannot be loaded or fails validation."""


@dataclass
class DatabaseConfig:
    """MySQL/MariaDB database connection settings."""

    host: str = "localhost"
    port: int = 3306
    database: str = "sik"
    user: str = "root"
    password: str = ""
    connect_timeout: int = 10


@dataclass
class BpjsConfig:
    """BPJS Antrean RS API credentials and HTTP settings."""

    base_url: str = "https://apijkn-dev.bpjs-kesehatan.go.id/antreanrs_dev"
    cons_id: str = ""
    secret_key: str = ""
    user_key: str = ""
    timeout_seconds: int = 15
    verify_ssl: bool = False


@dataclass
class SyncConfig:
    """Background scheduler and daily reset timing settings."""

    interval_minutes: int = 5
    trigger_second: int = 1
    daily_reset_time: str = "01:01:01"


@dataclass
class UiConfig:
    """Desktop UI display settings."""

    max_log_lines: int = 2000


@dataclass
class AppConfig:
    """Top-level application configuration."""

    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    bpjs: BpjsConfig = field(default_factory=BpjsConfig)
    sync: SyncConfig = field(default_factory=SyncConfig)
    ui: UiConfig = field(default_factory=UiConfig)


_T = TypeVar("_T")


def _validate_value(value: Any, expected_type: type[Any], field_path: str) -> Any:
    """Validate that a parsed JSON value matches the expected scalar type."""
    if expected_type is bool:
        if not isinstance(value, bool):
            raise ConfigError(
                f"Invalid type for '{field_path}': expected bool, got {type(value).__name__}"
            )
        return value

    if expected_type is int:
        # Reject bool because bool is a subclass of int in Python.
        if isinstance(value, bool) or not isinstance(value, int):
            raise ConfigError(
                f"Invalid type for '{field_path}': expected int, got {type(value).__name__}"
            )
        return value

    if expected_type is str:
        if not isinstance(value, str):
            raise ConfigError(
                f"Invalid type for '{field_path}': expected str, got {type(value).__name__}"
            )
        return value

    raise ConfigError(f"Unsupported config field type for '{field_path}': {expected_type}")


def _build_section(cls: type[_T], raw_root: dict[str, Any], section_name: str) -> _T:
    """Merge a raw JSON object section over dataclass defaults with type checks."""
    defaults = cls()
    if section_name not in raw_root:
        return defaults

    raw_section = raw_root[section_name]
    if not isinstance(raw_section, dict):
        raise ConfigError(
            f"Invalid type for section '{section_name}': expected object, got {type(raw_section).__name__}"
        )

    kwargs: dict[str, Any] = {}
    for dc_field in fields(defaults):
        default_value = getattr(defaults, dc_field.name)
        if dc_field.name in raw_section:
            kwargs[dc_field.name] = _validate_value(
                raw_section[dc_field.name],
                type(default_value),
                f"{section_name}.{dc_field.name}",
            )
        else:
            kwargs[dc_field.name] = default_value

    return cls(**kwargs)


def validate_config(config: AppConfig) -> AppConfig:
    """Validate semantic bounds on configuration values, raising ``ConfigError`` on invalid input."""
    if not (1 <= config.database.port <= 65535):
        raise ConfigError(
            f"Invalid value for 'database.port': must be between 1 and 65535, got {config.database.port}"
        )
    if config.database.connect_timeout < 1:
        raise ConfigError(
            f"Invalid value for 'database.connect_timeout': must be >= 1, got {config.database.connect_timeout}"
        )
    if config.bpjs.timeout_seconds < 1:
        raise ConfigError(
            f"Invalid value for 'bpjs.timeout_seconds': must be >= 1, got {config.bpjs.timeout_seconds}"
        )
    if config.sync.interval_minutes < 1:
        raise ConfigError(
            f"Invalid value for 'sync.interval_minutes': must be >= 1, got {config.sync.interval_minutes}"
        )
    if not (0 <= config.sync.trigger_second <= 59):
        raise ConfigError(
            f"Invalid value for 'sync.trigger_second': must be between 0 and 59, got {config.sync.trigger_second}"
        )
    try:
        datetime.strptime(config.sync.daily_reset_time, "%H:%M:%S")
    except ValueError as exc:
        raise ConfigError(
            f"Invalid value for 'sync.daily_reset_time': expected HH:MM:SS, got '{config.sync.daily_reset_time}'"
        ) from exc
    if config.ui.max_log_lines < 1:
        raise ConfigError(
            f"Invalid value for 'ui.max_log_lines': must be >= 1, got {config.ui.max_log_lines}"
        )
    return config


def load_config(path: Path) -> AppConfig:
    """Load application configuration from JSON, merging partial data over defaults.

    Returns default ``AppConfig`` when ``path`` does not exist.
    Raises ``ConfigError`` on unreadable files, invalid JSON, or invalid field types/bounds.
    """
    config_path = Path(path)
    if not config_path.exists():
        return AppConfig()

    try:
        raw_text = config_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ConfigError(f"Failed to read config file '{config_path}': {exc}") from exc

    try:
        raw_data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Invalid JSON in config file '{config_path}': {exc}") from exc

    if not isinstance(raw_data, dict):
        raise ConfigError(
            f"Invalid config root in '{config_path}': expected JSON object, got {type(raw_data).__name__}"
        )

    config = AppConfig(
        database=_build_section(DatabaseConfig, raw_data, "database"),
        bpjs=_build_section(BpjsConfig, raw_data, "bpjs"),
        sync=_build_section(SyncConfig, raw_data, "sync"),
        ui=_build_section(UiConfig, raw_data, "ui"),
    )
    return validate_config(config)


_BOOL_VALUES = {"1": True, "true": True, "yes": True, "on": True, "0": False, "false": False, "no": False, "off": False}


def apply_env_overrides(config: AppConfig) -> AppConfig:
    """Apply ``MJKN_*`` environment variable overrides over a loaded ``AppConfig``."""
    db = DatabaseConfig(**asdict(config.database))
    bpjs = BpjsConfig(**asdict(config.bpjs))
    sync = SyncConfig(**asdict(config.sync))
    ui = UiConfig(**asdict(config.ui))

    env_map = (
        ("MJKN_DB_HOST", db, "host", str),
        ("MJKN_DB_PORT", db, "port", int),
        ("MJKN_DB_NAME", db, "database", str),
        ("MJKN_DB_USER", db, "user", str),
        ("MJKN_DB_PASSWORD", db, "password", str),
        ("MJKN_DB_CONNECT_TIMEOUT", db, "connect_timeout", int),
        ("MJKN_BPJS_BASE_URL", bpjs, "base_url", str),
        ("MJKN_BPJS_CONS_ID", bpjs, "cons_id", str),
        ("MJKN_BPJS_SECRET_KEY", bpjs, "secret_key", str),
        ("MJKN_BPJS_USER_KEY", bpjs, "user_key", str),
        ("MJKN_BPJS_TIMEOUT_SECONDS", bpjs, "timeout_seconds", int),
        ("MJKN_BPJS_VERIFY_SSL", bpjs, "verify_ssl", bool),
        ("MJKN_SYNC_INTERVAL_MINUTES", sync, "interval_minutes", int),
        ("MJKN_SYNC_TRIGGER_SECOND", sync, "trigger_second", int),
        ("MJKN_SYNC_DAILY_RESET_TIME", sync, "daily_reset_time", str),
        ("MJKN_UI_MAX_LOG_LINES", ui, "max_log_lines", int),
    )

    for env_name, target_obj, attr_name, expected_type in env_map:
        raw_val = os.environ.get(env_name)
        if raw_val is None:
            continue
        try:
            if expected_type is bool:
                parsed: Any = _BOOL_VALUES[raw_val.strip().lower()]
            elif expected_type is int:
                parsed = int(raw_val.strip())
            else:
                parsed = raw_val
        except (KeyError, ValueError) as exc:
            raise ConfigError(f"Invalid value for env '{env_name}': {raw_val!r}") from exc
        setattr(target_obj, attr_name, parsed)

    return validate_config(AppConfig(database=db, bpjs=bpjs, sync=sync, ui=ui))


def load_runtime_config(path: Path | None = None) -> AppConfig:
    """Load config from JSON file (if present) and overlay ``MJKN_*`` env overrides."""
    target = Path(path) if path is not None else default_config_path()
    base = load_config(target)
    return apply_env_overrides(base)


def sanitize_config_for_display(config: AppConfig) -> dict[str, Any]:
    """Return a non-sensitive dictionary view of configuration for Web UI read-only display."""
    return {
        "database": {
            "host": config.database.host,
            "port": config.database.port,
            "database": config.database.database,
            "user": config.database.user,
            "has_password": bool(config.database.password),
            "connect_timeout": config.database.connect_timeout,
        },
        "bpjs": {
            "base_url": config.bpjs.base_url,
            "environment": "DEV" if "dev" in config.bpjs.base_url.lower() else "PROD",
            "has_cons_id": bool(config.bpjs.cons_id),
            "has_secret_key": bool(config.bpjs.secret_key),
            "has_user_key": bool(config.bpjs.user_key),
            "timeout_seconds": config.bpjs.timeout_seconds,
            "verify_ssl": config.bpjs.verify_ssl,
        },
        "sync": asdict(config.sync),
        "ui": asdict(config.ui),
    }
