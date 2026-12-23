# Offline strategy audit


## Offline strategy performance audit

The repository includes a research-only trade audit. It does not change live
engine thresholds or touch the WebSocket, database, Telegram, or order path.
Export completed underlying-price outcomes to CSV with these required columns:

`engine_name,signal_type,entry_timestamp,exit_timestamp,entry_price,stop_loss,exit_price,exit_reason`

Optional columns: `regime,score,mfe_points,mae_points,costs_points,slippage_points`.
Timestamps must be ISO-8601 with an explicit UTC offset. Costs and slippage
are in underlying price points per trade (round-trip total). Example:

```bash
python -m research.trade_audit outcomes.csv --output strategy-audit.json
```

The JSON report segments net expectancy, win rate, profit factor, drawdown,
losing streak, holding time, MFE/MAE by engine, direction, regime, exit reason,
engine+direction, and engine+regime. Rows with invalid timestamps or risk are
reported separately rather than silently included. Use chronological
train/validation/test partitions and keep the final test untouched. This
analyzer evaluates supplied completed trades; it is not a substitute for
historical candle replay, and underlying R must not be represented as option
premium returns.
