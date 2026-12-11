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


_VALID_APLICARES_AVAILABILITY_MODES = frozenset({"khanza_service", "mixed"})


@dataclass
class AplicaresConfig:
    """BPJS Aplicares (bed availability) credentials and sync settings."""

    enabled: bool = False
    base_url: str = "https://new-api.bpjs-kesehatan.go.id/aplicaresws"
    kode_ppk: str = ""
    cons_id: str = ""
    secret_key: str = ""
    user_key: str = ""
    timeout_seconds: int = 15
    verify_ssl: bool = False
    sync_interval_minutes: int = 60
    update_local_table: bool = True
    availability_mode: str = "khanza_service"


@dataclass
class SatuSehatConfig:
    """Kemenkes Satu Sehat (FHIR R4) credentials and isolated sync settings."""

    enabled: bool = True
    auth_url: str = "https://api-satusehat-stg.dto.kemkes.go.id/oauth2/v1"
    fhir_url: str = "https://api-satusehat-stg.dto.kemkes.go.id/fhir-r4/v1"
    organization_id: str = ""
    client_id: str = ""
    client_secret: str = ""
    timeout_seconds: int = 15
    verify_ssl: bool = True
    fast_interval_minutes: int = 4
    batch_interval_minutes: int = 240
    run_on_startup: bool = True
    sync_medication_master: bool = False
    require_paid_for_encounter: bool = False
    state_db_path: str = ""
    allergy_mapping_path: str = ""
    max_workers: int = 2
    max_requests_per_second: int = 4


@dataclass
class OrthancConfig:
    """Orthanc PACS REST credentials and DICOM Router forwarding settings."""

    enabled: bool = False
    url: str = ""
    port: int = 8042
    username: str = ""
    password: str = ""
    modality: str = "DICOMROUTER"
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
    aplicares: AplicaresConfig = field(default_factory=AplicaresConfig)
    satusehat: SatuSehatConfig = field(default_factory=SatuSehatConfig)
    orthanc: OrthancConfig = field(default_factory=OrthancConfig)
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
    if config.aplicares.timeout_seconds < 1:
        raise ConfigError(
            f"Invalid value for 'aplicares.timeout_seconds': must be >= 1, got {config.aplicares.timeout_seconds}"
        )
    if config.aplicares.sync_interval_minutes < 1:
        raise ConfigError(
            f"Invalid value for 'aplicares.sync_interval_minutes': must be >= 1, got {config.aplicares.sync_interval_minutes}"
        )
    if config.aplicares.availability_mode not in _VALID_APLICARES_AVAILABILITY_MODES:
        raise ConfigError(
            "Invalid value for 'aplicares.availability_mode': expected 'khanza_service' or 'mixed', "
            f"got '{config.aplicares.availability_mode}'"
        )
    if config.satusehat.timeout_seconds < 1:
        raise ConfigError(
            f"Invalid value for 'satusehat.timeout_seconds': must be >= 1, got {config.satusehat.timeout_seconds}"
        )
    if config.satusehat.fast_interval_minutes < 1:
        raise ConfigError(
            f"Invalid value for 'satusehat.fast_interval_minutes': must be >= 1, got {config.satusehat.fast_interval_minutes}"
        )
    if config.satusehat.batch_interval_minutes < 1:
        raise ConfigError(
            f"Invalid value for 'satusehat.batch_interval_minutes': must be >= 1, got {config.satusehat.batch_interval_minutes}"
        )
    if not (1 <= config.satusehat.max_workers <= 16):
        raise ConfigError(
            f"Invalid value for 'satusehat.max_workers': must be between 1 and 16, got {config.satusehat.max_workers}"
        )
    if not (0 <= config.satusehat.max_requests_per_second <= 100):
        raise ConfigError(
            "Invalid value for 'satusehat.max_requests_per_second': must be between 0 and 100, "
            f"got {config.satusehat.max_requests_per_second}"
        )
    if not (1 <= config.orthanc.port <= 65535):
        raise ConfigError(
            f"Invalid value for 'orthanc.port': must be between 1 and 65535, got {config.orthanc.port}"
        )
    if config.orthanc.timeout_seconds < 1:
        raise ConfigError(
            f"Invalid value for 'orthanc.timeout_seconds': must be >= 1, got {config.orthanc.timeout_seconds}"
        )
    if not config.orthanc.modality.strip():
        raise ConfigError("Invalid value for 'orthanc.modality': must not be empty")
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
        aplicares=_build_section(AplicaresConfig, raw_data, "aplicares"),
        satusehat=_build_section(SatuSehatConfig, raw_data, "satusehat"),
        orthanc=_build_section(OrthancConfig, raw_data, "orthanc"),
        sync=_build_section(SyncConfig, raw_data, "sync"),
        ui=_build_section(UiConfig, raw_data, "ui"),
    )
    return validate_config(config)


_BOOL_VALUES = {"1": True, "true": True, "yes": True, "on": True, "0": False, "false": False, "no": False, "off": False}


def apply_env_overrides(config: AppConfig) -> AppConfig:
    """Apply ``MJKN_*`` environment variable overrides over a loaded ``AppConfig``."""
    db = DatabaseConfig(**asdict(config.database))
    bpjs = BpjsConfig(**asdict(config.bpjs))
    aplicares = AplicaresConfig(**asdict(config.aplicares))
    satusehat = SatuSehatConfig(**asdict(config.satusehat))
    orthanc = OrthancConfig(**asdict(config.orthanc))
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
        ("MJKN_APLICARES_ENABLED", aplicares, "enabled", bool),
        ("MJKN_APLICARES_BASE_URL", aplicares, "base_url", str),
        ("MJKN_APLICARES_KODE_PPK", aplicares, "kode_ppk", str),
        ("MJKN_APLICARES_CONS_ID", aplicares, "cons_id", str),
        ("MJKN_APLICARES_SECRET_KEY", aplicares, "secret_key", str),
        ("MJKN_APLICARES_USER_KEY", aplicares, "user_key", str),
        ("MJKN_APLICARES_TIMEOUT_SECONDS", aplicares, "timeout_seconds", int),
        ("MJKN_APLICARES_VERIFY_SSL", aplicares, "verify_ssl", bool),
        ("MJKN_APLICARES_SYNC_INTERVAL_MINUTES", aplicares, "sync_interval_minutes", int),
        ("MJKN_APLICARES_UPDATE_LOCAL_TABLE", aplicares, "update_local_table", bool),
        ("MJKN_APLICARES_AVAILABILITY_MODE", aplicares, "availability_mode", str),
        ("MJKN_SATUSEHAT_ENABLED", satusehat, "enabled", bool),
        ("MJKN_SATUSEHAT_AUTH_URL", satusehat, "auth_url", str),
        ("MJKN_SATUSEHAT_FHIR_URL", satusehat, "fhir_url", str),
        ("MJKN_SATUSEHAT_ORGANIZATION_ID", satusehat, "organization_id", str),
        ("MJKN_SATUSEHAT_CLIENT_ID", satusehat, "client_id", str),
        ("MJKN_SATUSEHAT_CLIENT_SECRET", satusehat, "client_secret", str),
        ("MJKN_SATUSEHAT_TIMEOUT_SECONDS", satusehat, "timeout_seconds", int),
        ("MJKN_SATUSEHAT_VERIFY_SSL", satusehat, "verify_ssl", bool),
        ("MJKN_SATUSEHAT_FAST_INTERVAL_MINUTES", satusehat, "fast_interval_minutes", int),
        ("MJKN_SATUSEHAT_BATCH_INTERVAL_MINUTES", satusehat, "batch_interval_minutes", int),
        ("MJKN_SATUSEHAT_RUN_ON_STARTUP", satusehat, "run_on_startup", bool),
        ("MJKN_SATUSEHAT_SYNC_MEDICATION_MASTER", satusehat, "sync_medication_master", bool),
        ("MJKN_SATUSEHAT_REQUIRE_PAID_FOR_ENCOUNTER", satusehat, "require_paid_for_encounter", bool),
        ("MJKN_SATUSEHAT_STATE_DB_PATH", satusehat, "state_db_path", str),
        ("MJKN_SATUSEHAT_ALLERGY_MAPPING_PATH", satusehat, "allergy_mapping_path", str),
        ("MJKN_SATUSEHAT_MAX_WORKERS", satusehat, "max_workers", int),
        ("MJKN_SATUSEHAT_MAX_REQUESTS_PER_SECOND", satusehat, "max_requests_per_second", int),
        ("MJKN_ORTHANC_ENABLED", orthanc, "enabled", bool),
        ("MJKN_ORTHANC_URL", orthanc, "url", str),
        ("MJKN_ORTHANC_PORT", orthanc, "port", int),
        ("MJKN_ORTHANC_USERNAME", orthanc, "username", str),
        ("MJKN_ORTHANC_PASSWORD", orthanc, "password", str),
        ("MJKN_ORTHANC_MODALITY", orthanc, "modality", str),
        ("MJKN_ORTHANC_TIMEOUT_SECONDS", orthanc, "timeout_seconds", int),
        ("MJKN_ORTHANC_VERIFY_SSL", orthanc, "verify_ssl", bool),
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

    return validate_config(
        AppConfig(
            database=db,
            bpjs=bpjs,
            aplicares=aplicares,
            satusehat=satusehat,
            orthanc=orthanc,
            sync=sync,
            ui=ui,
        )
    )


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
        "aplicares": {
            "enabled": config.aplicares.enabled,
            "base_url": config.aplicares.base_url,
            "environment": (
                "DEV"
                if any(tok in config.aplicares.base_url.lower() for tok in ("dev", "dvlp"))
                else "PROD"
            ),
            "kode_ppk": config.aplicares.kode_ppk,
            "has_cons_id": bool(config.aplicares.cons_id),
            "has_secret_key": bool(config.aplicares.secret_key),
            "has_user_key": bool(config.aplicares.user_key),
            "timeout_seconds": config.aplicares.timeout_seconds,
            "verify_ssl": config.aplicares.verify_ssl,
            "sync_interval_minutes": config.aplicares.sync_interval_minutes,
            "update_local_table": config.aplicares.update_local_table,
            "availability_mode": config.aplicares.availability_mode,
        },
        "satusehat": {
            "enabled": config.satusehat.enabled,
            "auth_url": config.satusehat.auth_url,
            "fhir_url": config.satusehat.fhir_url,
            "environment": (
                "STAGING"
                if any(tok in config.satusehat.fhir_url.lower() for tok in ("stg", "staging", "dev"))
                else "PROD"
            ),
            "has_organization_id": bool(config.satusehat.organization_id),
            "has_client_id": bool(config.satusehat.client_id),
            "has_client_secret": bool(config.satusehat.client_secret),
            "timeout_seconds": config.satusehat.timeout_seconds,
            "verify_ssl": config.satusehat.verify_ssl,
            "fast_interval_minutes": config.satusehat.fast_interval_minutes,
            "batch_interval_minutes": config.satusehat.batch_interval_minutes,
            "run_on_startup": config.satusehat.run_on_startup,
            "sync_medication_master": config.satusehat.sync_medication_master,
            "require_paid_for_encounter": config.satusehat.require_paid_for_encounter,
            "state_db_path": config.satusehat.state_db_path,
            "allergy_mapping_path": config.satusehat.allergy_mapping_path,
            "max_workers": config.satusehat.max_workers,
            "max_requests_per_second": config.satusehat.max_requests_per_second,
        },
        "orthanc": {
            "enabled": config.orthanc.enabled,
            "url": config.orthanc.url,
            "port": config.orthanc.port,
            "has_username": bool(config.orthanc.username),
            "has_password": bool(config.orthanc.password),
            "modality": config.orthanc.modality,
            "timeout_seconds": config.orthanc.timeout_seconds,
            "verify_ssl": config.orthanc.verify_ssl,
        },
        "sync": asdict(config.sync),
        "ui": asdict(config.ui),
    }
