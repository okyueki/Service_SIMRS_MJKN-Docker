"""PyMySQL connection lifecycle management for Khanza HMS database."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import pymysql
import pymysql.cursors

from mobilejkn.config import DatabaseConfig


class DatabaseManager:
    """Manages a PyMySQL connection with reconnect and health-check support."""

    def __init__(self, config: DatabaseConfig) -> None:
        self.config = config
        self._conn: Any | None = None
        self._lock = threading.RLock()

    def _connect(self) -> Any:
        """Open a new PyMySQL connection using the configured settings."""
        return pymysql.connect(
            host=self.config.host,
            port=self.config.port,
            user=self.config.user,
            password=self.config.password,
            database=self.config.database,
            charset="utf8mb4",
            cursorclass=pymysql.cursors.DictCursor,
            autocommit=True,
            connect_timeout=self.config.connect_timeout,
        )

    def ensure_connected(self) -> Any:
        """Return an active connection, connecting or reconnecting as needed."""
        with self._lock:
            if self._conn is not None and getattr(self._conn, "open", True):
                try:
                    self._conn.ping(reconnect=True)
                    return self._conn
                except (pymysql.Error, OSError):
                    try:
                        self._conn.close()
                    except Exception:
                        pass
                    self._conn = None

            self._conn = self._connect()
            return self._conn

    def get_connection(self) -> Any:
        """Return an active PyMySQL connection."""
        return self.ensure_connected()

    @contextmanager
    def session_cursor(self) -> Iterator[Any]:
        """Yield a cursor on the shared connection while holding the reentrant lock."""
        with self._lock:
            conn = self.ensure_connected()
            with conn.cursor() as cursor:
                yield cursor

    def test_connection(self) -> tuple[bool, str]:
        """Verify database connectivity with a short-lived ``SELECT 1`` query."""
        conn: Any | None = None
        try:
            conn = self._connect()
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1")
            return (
                True,
                f"Koneksi berhasil ke {self.config.host}:{self.config.port}/{self.config.database}",
            )
        except Exception as exc:
            return (False, str(exc))
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def close(self) -> None:
        """Close the active database connection if one is open."""
        with self._lock:
            if self._conn is not None:
                try:
                    self._conn.close()
                except Exception:
                    pass
                finally:
                    self._conn = None
