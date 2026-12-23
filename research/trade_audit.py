"""Offline trade-level audit for NSE-MEX signal outcomes.

Input is a CSV of completed underlying-price trades. This module never
connects to the live feed, database, Telegram, or order APIs. It calculates
net R after user-supplied costs/slippage and segments results so strategy
changes are based on evidence rather than guessed indicator thresholds.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Iterable


REQUIRED = {
    "engine_name", "signal_type", "entry_timestamp", "exit_timestamp",
    "entry_price", "stop_loss", "exit_price", "exit_reason",
}


def _number(row: dict, key: str, default: float | None = None) -> float | None:
    value = row.get(key)
    if value is None or str(value).strip() == "":
        return default
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{key} must be finite")
    return result


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamps must include an explicit UTC offset")
    return parsed


def normalize_trade(row: dict) -> dict:
    missing = REQUIRED - set(row)
    if missing:
        raise ValueError("missing columns: " + ", ".join(sorted(missing)))
    side = str(row["signal_type"]).strip().upper()
    if side not in {"CALL", "PUT"}:
        raise ValueError("signal_type must be CALL or PUT")
    entry = _number(row, "entry_price")
    stop = _number(row, "stop_loss")
    exit_price = _number(row, "exit_price")
    risk = abs(entry - stop)
    if risk <= 0:
        raise ValueError("entry-to-stop risk must be positive")
    opened, closed = _timestamp(row["entry_timestamp"]), _timestamp(row["exit_timestamp"])
    if closed < opened:
        raise ValueError("exit_timestamp cannot precede entry_timestamp")
    direction = 1.0 if side == "CALL" else -1.0
    gross_points = (exit_price - entry) * direction
    costs = (_number(row, "costs_points", 0.0) or 0.0)
    slippage = (_number(row, "slippage_points", 0.0) or 0.0)
    if costs < 0 or slippage < 0:
        raise ValueError("costs_points and slippage_points cannot be negative")
    mfe = _number(row, "mfe_points", 0.0) or 0.0
    mae = _number(row, "mae_points", 0.0) or 0.0
    return {
        "engine": str(row["engine_name"]).strip().upper(),
        "direction": side,
        "regime": str(row.get("regime") or "UNCLASSIFIED").strip().upper(),
        "exit_reason": str(row["exit_reason"]).strip().upper(),
        "score": _number(row, "score"),
        "opened": opened,
        "closed": closed,
        "hold_minutes": (closed - opened).total_seconds() / 60.0,
        "gross_r": gross_points / risk,
        "net_r": (gross_points - costs - slippage) / risk,
        "mfe_r": max(0.0, mfe) / risk,
        "mae_r": max(0.0, mae) / risk,
        "risk_points": risk,
    }


def _metrics(trades: list[dict]) -> dict:
    if not trades:
        return {"trades": 0}
    ordered = sorted(trades, key=lambda t: t["closed"])
    values = [t["net_r"] for t in ordered]
    wins = [v for v in values if v > 0]
    losses = [v for v in values if v < 0]
    gross_win, gross_loss = sum(wins), -sum(losses)
    equity = peak = max_drawdown = 0.0
    losing_streak = streak = 0
    for value in values:
        equity += value
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, peak - equity)
        streak = streak + 1 if value < 0 else 0
        losing_streak = max(losing_streak, streak)
    count = len(values)
    return {
        "trades": count,
        "wins": len(wins),
        "losses": len(losses),
        "breakeven": count - len(wins) - len(losses),
        "win_rate_pct": round(len(wins) / count * 100, 2),
        "gross_r": round(sum(t["gross_r"] for t in ordered), 4),
        "net_r": round(sum(values), 4),
        "expectancy_net_r": round(sum(values) / count, 4),
        "profit_factor": round(gross_win / gross_loss, 4) if gross_loss else (None if not gross_win else "INF"),
        "max_drawdown_r": round(max_drawdown, 4),
        "max_consecutive_losses": losing_streak,
        "average_holding_minutes": round(sum(t["hold_minutes"] for t in ordered) / count, 2),
        "average_mfe_r": round(sum(t["mfe_r"] for t in ordered) / count, 4),
        "average_mae_r": round(sum(t["mae_r"] for t in ordered) / count, 4),
        "costs_included": True,
    }


def audit_trades(rows: Iterable[dict]) -> dict:
    accepted, rejected = [], []
    for index, row in enumerate(rows, start=2):
        try:
            accepted.append(normalize_trade(row))
        except (TypeError, ValueError, KeyError) as exc:
            rejected.append({"row": index, "reason": str(exc)})
    dimensions = {
        "by_engine": lambda t: t["engine"],
        "by_direction": lambda t: t["direction"],
        "by_regime": lambda t: t["regime"],
        "by_exit_reason": lambda t: t["exit_reason"],
        "engine_direction": lambda t: f'{t["engine"]}|{t["direction"]}',
        "engine_regime": lambda t: f'{t["engine"]}|{t["regime"]}',
    }
    segments = {}
    for name, key_fn in dimensions.items():
        buckets = defaultdict(list)
        for trade in accepted:
            buckets[key_fn(trade)].append(trade)
        segments[name] = {key: _metrics(bucket) for key, bucket in sorted(buckets.items())}
    return {
        "method": "completed underlying-price trades; net R subtracts costs_points and slippage_points",
        "accepted_trades": len(accepted),
        "rejected_rows": rejected,
        "overall": _metrics(accepted),
        "segments": segments,
        "limitations": [
            "This audits supplied completed trades; it does not generate historical signals.",
            "Regime labels must be supplied by the dataset; missing labels are UNCLASSIFIED.",
            "Underlying-price R is not option-premium P&L.",
            "Costs and slippage are only as accurate as the supplied CSV values.",
            "Do not tune filters on the same sample used for final evaluation; use chronological train/validation/test splits.",
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_csv", type=Path)
    parser.add_argument("--output", type=Path, default=Path("strategy-audit.json"))
    args = parser.parse_args()
    with args.input_csv.open(newline="", encoding="utf-8-sig") as handle:
        report = audit_trades(csv.DictReader(handle))
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(json.dumps({"accepted_trades": report["accepted_trades"],
                      "rejected_rows": len(report["rejected_rows"]),
                      "overall": report["overall"],
                      "output": str(args.output)}, indent=2))


if __name__ == "__main__":
    main()
