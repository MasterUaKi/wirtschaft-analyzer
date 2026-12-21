# File: scripts/apply_v062_config.py
# Version: 0.6.2 | Release Date: 2026-12-21
# Author: Oleh Riabtsev (MasterUaKi)
# EN: Safe config updater for v0.6.2 (preserves +/-0.50% thresholds, hl=10,
#     allow_short=false, 35% cap, and live System 1 skill settings).
# DE: Sicherer Konfig-Updater fuer v0.6.2 (behaelt +/-0.50%, hl=10,
#     allow_short=false, 35%-Limit und Live-System-1-Einstellungen bei).

from __future__ import annotations

import argparse
import copy
import json
from pathlib import Path
import shutil
from typing import Any, Dict, List

VERSION = "0.6.2"
RELEASE_DATE = "2026-12-21"

V062_CAPITAL_ADDITIONS: Dict[str, Any] = {
    "stop_loss_pct": 4.0,
    "max_hold_days": 10,
    "use_trading_days": False,
    "fee_per_order_eur": 0.0,
    "spread_bps_per_side": 0.0,
    "min_buy_order_eur": 0.0,
    "block_same_day_reentry": True,
}

V062_BLOCKS: Dict[str, Dict[str, Any]] = {
    "news_freshness": {
        "half_life_hours": 24.0,
        "max_age_hours": 48.0,
        "min_fresh_items_before_fallback": 3,
        "fallback_max_age_hours": 96.0,
        "min_weight": 0.0,
    },
    "journal_policy": {
        "deduplicate_same_day": True,
        "overwrite_pending_same_day": True,
        "protect_verified_rows": True,
        "enforce_day_ticker_unique_index": False,
    },
    "graph_indexing": {
        "enable_ticker_news_index": True,
        "keep_list_nodes_fallback": True,
    },
}


def patch_config_dict(raw: Dict[str, Any]) -> TupleListChanges:
    updated = copy.deepcopy(raw)
    changes: List[str] = []

    cap = updated.setdefault("capital_plan", {})
    for k, v in V062_CAPITAL_ADDITIONS.items():
        if k not in cap:
            cap[k] = v
            changes.append(f"capital_plan.{k} = {v}")

    for block_name, defaults in V062_BLOCKS.items():
        blk = updated.setdefault(block_name, {})
        for k, v in defaults.items():
            if k not in blk:
                blk[k] = v
                changes.append(f"{block_name}.{k} = {v}")

    return updated, changes


TupleListChanges = tuple[Dict[str, Any], List[str]]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Add v0.6.2 configuration blocks without changing existing +/-0.50% thresholds."
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write updated configs after creating .bak_pre_v062 backups.",
    )
    parser.add_argument(
        "--root",
        default=".",
        help="Repository root directory (default: current directory).",
    )
    args = parser.parse_args()

    root = Path(args.root).resolve()
    targets = [
        root / "config" / "strategy_and_retrospective.json",
        root / "config" / "strategy_30_topk.json",
    ]

    mode_label = "APPLY" if args.apply else "DRY-RUN"
    print(f"EN: === v{VERSION} CONFIG PATCH ({mode_label}) ===")
    print(f"DE: === v{VERSION} KONFIG-PATCH ({mode_label}) ===")

    for cfg_path in targets:
        if not cfg_path.exists():
            print(f"EN: Skipped missing file -> {cfg_path.name} | DE: Fehlt -> {cfg_path.name}")
            continue
        raw = json.loads(cfg_path.read_text(encoding="utf-8"))
        pol = raw.get("signal_policy") or {}
        updated, changes = patch_config_dict(raw)

        print(
            f"\n[{cfg_path.name}] signal_policy kept: "
            f"p>={pol.get('min_calibrated_probability')}, "
            f"buy>={pol.get('min_buy_delta_pct')}%, "
            f"sell<={pol.get('max_sell_delta_pct')}%, "
            f"hl>={pol.get('min_matched_headlines')}"
        )
        if not changes:
            print("EN: Already up to date | DE: Bereits aktuell")
            continue
        for c in changes:
            print(f"  + {c}")

        if args.apply:
            bak = cfg_path.with_suffix(".json.bak_pre_v062")
            if not bak.exists():
                shutil.copy2(cfg_path, bak)
            cfg_path.write_text(
                json.dumps(updated, indent=2, ensure_ascii=False) + "\n",
                encoding="utf-8",
            )
            print(f"EN: Written (backup={bak.name}) | DE: Geschrieben (Backup={bak.name})")

    if not args.apply:
        print("\nEN: Dry-run only. Re-run with --apply to save changes.")
        print("DE: Nur Vorschau. Zum Speichern mit --apply erneut ausfuehren.")


if __name__ == "__main__":
    main()
