# File: src/wirtschaft_analyzer/snapshot_utils.py
# Version: 0.3.19 | Release Date: 2026-12-03
# Author: Oleh Riabtsev (MasterUaKi)
# Repository: https://github.com/MasterUaKi/wirtschaft-analyzer
# EN: Fast sqlite3.Connection.backup() snapshot/restore helpers for :memory: pipeline pause and resume.
# DE: Schnelle sqlite3.Connection.backup()-Snapshot-Helfer fuer Pause und Fortsetzung im :memory:-Modus.

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, Optional


def find_sqlite_connection(store: Any) -> Optional[sqlite3.Connection]:
    """
    EN: Locates an underlying sqlite3.Connection attribute on any storage wrapper object.
    DE: Findet eine zugrunde liegende sqlite3.Connection-Instanz in einem Speicher-Wrapper.
    """
    if store is None:
        return None
    if isinstance(store, sqlite3.Connection):
        return store
    try:
        for val in vars(store).values():
            if isinstance(val, sqlite3.Connection):
                return val
    except TypeError:
        return None
    return None


def backup_sqlite_store_to_file(store: Any, target_file: Path) -> bool:
    conn = find_sqlite_connection(store)
    if conn is None:
        return False
    target_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_file = target_file.with_suffix(target_file.suffix + ".tmp")
    if tmp_file.exists():
        tmp_file.unlink()
    dst = sqlite3.connect(str(tmp_file))
    try:
        conn.backup(dst)
        dst.commit()
    finally:
        dst.close()
    tmp_file.replace(target_file)
    return True


def restore_sqlite_store_from_file(store: Any, source_file: Path) -> bool:
    if not source_file.exists():
        return False
    conn = find_sqlite_connection(store)
    if conn is None:
        return False
    src = sqlite3.connect(str(source_file))
    try:
        src.backup(conn)
        conn.commit()
    finally:
        src.close()
    return True


def save_replay_checkpoint_files(
    *,
    snapshot_dir: Path,
    stores: Dict[str, Any],
    meta: Dict[str, Any],
) -> None:
    """
    EN: Atomically dumps all :memory: SQLite databases and replay state metadata to `snapshot_dir`.
    DE: Speichert alle :memory:-SQLite-Datenbanken und Replay-Metadaten atomar in `snapshot_dir`.
    """
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    for name, store in stores.items():
        backup_sqlite_store_to_file(store, snapshot_dir / f"{name}.db")
    meta_file = snapshot_dir / "replay_meta.json"
    tmp_meta = snapshot_dir / "replay_meta.json.tmp"
    tmp_meta.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp_meta.replace(meta_file)


def load_replay_checkpoint_files(
    *,
    snapshot_dir: Path,
    stores: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """
    EN: Restores :memory: SQLite databases from `snapshot_dir` and returns saved replay metadata if valid.
    DE: Stellt :memory:-SQLite-Datenbanken aus `snapshot_dir` wieder her und liefert gespeicherte Metadaten.
    """
    meta_file = snapshot_dir / "replay_meta.json"
    if not meta_file.exists():
        return None
    try:
        meta = json.loads(meta_file.read_text(encoding="utf-8"))
        if not isinstance(meta, dict):
            return None
    except Exception:
        return None

    for name, store in stores.items():
        restore_sqlite_store_from_file(store, snapshot_dir / f"{name}.db")
    return meta
