# Pump exhaustion swing short track

This is a separate forward-paper research track within Short Edge AI. It uses the shared public market feed, candle store, scanner worker, and research ledger; it does not add a Railway replica or submit exchange orders.

## Candidate universe

The scanner evaluates stored, completed 1-hour candles for rolling 24-hour, 3-day, and 7-day windows. A market becomes a pump candidate when its latest observed price is at least 100% above the rolling window low. It records the low, the highest high after that low, the current price, gain, and percentage retracement from that high.

The candidate watchlist includes every qualifying pump. Strategy routing uses only candidates with a confirmed hourly reversal: volume-confirmed break below recent hourly lows, bearish engulfing, or a strong upper-wick rejection. This is a research filter, not a claim that the exact top is known. Stale or incomplete candle coverage is omitted and the dashboard reports warming/stale status.

## Strategy generation and paper execution

Use the Pump exhaustion swing shorts panel in the AI laboratory, or POST `{"count":20}` to `/research/pump-swing/generate`. The AI can generate short-only swing hypotheses and choose between fixed targets and the measured midpoint of the pump's low-to-high range. A half-retrace strategy sets its take-profit to that midpoint when the midpoint remains below the simulated entry. If the move already reached the midpoint, the entry is rejected.

The server enforces 5x simulated leverage, short direction, the pump-only market filter, 1% account risk, three new trades per UTC day, three open positions, one entry per symbol per day, and a one-hour symbol cooldown. Stop distances and fixed targets are strategy variables. All entries, fees, stops, targets, and closes use the normal forward-paper ledger and closed forward outcomes only.

## Operations and limits

- Candidate snapshot API: `GET /research/pump-swing/candidates` (dashboard token required).
- The market feed refreshes candidates every 30 seconds from the candle database and publishes the eligible reversal symbols/levels to Redis for the shared execution worker.
- The track needs at least 80% of the requested hourly window, with a 12-bar minimum; newly covered markets will warm up before qualification.
- The scanner covers the same live subscribed, Bitunix-eligible USDT perpetual universe as the existing public feed.
- Live execution remains off. Paper 5x is a simplified margin model; exchange liquidation, funding, slippage variation, and gaps can differ. The 100% threshold and reversal patterns are hypotheses to evaluate, not evidence of an edge.
