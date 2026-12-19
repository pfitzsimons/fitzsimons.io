# Accuracy review analysis (2026-09-25)

Offline scripts behind the September 2026 accuracy review. They are not part of
the pipeline. Run them from anywhere. `build_rows.py`, `head_to_head.py` and
`prices.py` are stdlib-only; the others need `pip install numpy scipy`.

| Script | Question |
|---|---|
| `build_rows.py` | Rebuilds the walk-forward runner dataset (`rows.json`, gitignored). **Run this first.** |
| `head_to_head.py` | Does the model's top pick beat backing the favourite? |
| `clogit.py` | Does the model add information on top of the market price? |
| `prices.py` | Is `current_odds` a bettable price? (forecast vs best bookmaker vs SP) |
| `robust.py` | Rolling monthly value-bet test, settled at forecast / SP / bookmaker prices |
| `book_value.py` | The "lead": value betting against the best bookmaker price (**refuted**, see 5) |
| `holdout.py` | December review: the Top Pick out of sample, morning vs at the off (stdlib only) |

> **Caveat on the whole dataset.** `build_rows.py` keeps only horses that
> actually ran, so each race's field silently drops late non-runners — known
> only after the fact. Anything that normalises prices across the field
> (`clogit.py`, `robust.py`, `book_value.py`) uses that hindsight. It's what
> produced the false lead in finding 5. Rebuild the field from the
> start-of-day archive (void bets on non-runners) before trusting a new result.

## Findings

Walk-forward rescore of the current model, burn-in 15 days: 129 days, 4,985
races, 45,740 runners.

1. **The accuracy panel only shows a short window.** `fetch_results.py` keeps
   the last 30 days in `accuracy.json`, and the panel hides days with no pick.
   Most of `horses/history/` never appears.

2. **The model doesn't beat backing the favourite.**

   | | win % | ROI @forecast | ROI @SP |
   |---|---|---|---|
   | Model top pick | 27.1 | −13.3% | −15.6% |
   | Favourite | 30.3 | −12.6% | −11.2% |
   | Strong Win Bet (n=57) | 40.4 | −11.8% | −18.2% |

   When the two disagree (35% of races), the favourite wins 27.0% and the
   model's pick 17.9%. Log-loss: market 1.864, best model softmax 1.992,
   uniform 2.134.

3. **The overall score adds nothing once the price is known**
   (`clogit.py`, split 2026-07-22). jockey, trainer and consistency add a
   small, significant amount: log-loss gain 0.0076, 95% day-bootstrap CI
   [0.0055, 0.0095]. distance, freshness, class and timeform add nothing.

4. **`odds_dec` (Sporting Life `betting.current_odds`) is the overnight
   forecast, not a bettable price.** It never moves intraday and equals SP
   only 8.9% of the time. For winners it's 25% above the morning best bookmaker
   price and 29% above SP; for losers only 3–4%. Anything settled at it (the
   live accuracy panel, `calibrate.py`, `backtest_*.py`) looks better than it
   really is. For example, the market+components value strategy shows +11% to
   +31% at the forecast price, and that disappears at SP (`robust.py`).

5. **Refuted: the best-bookmaker value lead was hindsight.** `book_value.py`
   (a logit on the log best-book implied probability, coefficient ≈1.12,
   backing EV > 5% at odds ≤ 10) showed +30.1% on 305 bets forward and +9.8%
   on 188 reversed. But those bets came from races where a horse (often the
   morning favourite) was a **late non-runner**: dropping it after the fact
   pushes the rest of the book below 100% (192 races summed < 1.0), so
   nearly every remaining runner looks like value, and Rule 4 deductions
   would take that back in real betting. Using the morning field, which is
   what was actually knowable, the same rule fires **twice since 2026-07-17**.
   With a ~17.5% overround across effectively two bookmakers, sharpening the
   market price can't find positive EV. Nothing to paper-trade.

## Possible next steps

1. Settle accuracy/ROI at `best_odds_dec` (or SP) instead of the forecast, and
   relabel that price on the site.
2. Show the full history in the accuracy panel, or label it "last 30 days",
   and add a "vs backing the favourite" baseline.
3. ~~Paper-trade the market-anchored model~~ — dropped, see finding 5.

Steps 1 and 2 shipped: `fetch_results.py`, `calibrate.py` and every
`backtest_*.py` now settle at the best bookmaker price (SP before
2026-07-17); the accuracy log keeps the full history and a favourite
baseline. Walk-forward Strong Win Bet moves from −11.8% to −17.9% (n=57). Regrading the full archive (`--rebuild`): 3,356 bets
over 99 graded days, ROI −12.6%, against −10.0% for backing the morning
favourite in the same races (−10.5% at the old forecast price).

# Holdout review (2026-12-19)

The market-anchored Top Pick (PR #37) was fitted on 2026-05-17..10-17, so
2026-10-19..12-18 is a clean holdout: 1,893 races, 19,220 runners
(`holdout.py`).

1. **The anchor holds out of sample.** On book-priced races (1,843 of 1,893)
   the best sharpening exponent is 1.10–1.14 (log-loss 1.8542 at the shipped
   1.1427 vs 1.8576 for the raw price). The Top Pick is the book favourite
   there, so it inherits its record: 32.9% won, −13.7% ROI at the morning
   book price. It still can't be bet profitably.

2. **The morning favourite baseline was the weaker favourite.** It backed the
   shortest *forecast* price: 28.6% won, −20.6% ROI, against 33.0% / −13.7%
   for the book favourite. **Shipped:** the baseline now backs the book
   favourite when the whole field has a book price, else the forecast one.
   (Little moves in the headline figure, because most graded bets predate
   October.)

3. **The Top Pick shown at the off is better than the one graded.** The live
   page re-prices every 20 minutes and freezes each race at the off, so the
   day's last `races.json` commit holds each race at its last pre-off update.
   Ranked on that, the Top Pick wins **35.2%** (−11.3% ROI at that update's
   price), +2.8pp over the morning pick (95% CI +1.3 to +4.4), in every month.
   Prices at the off are much sharper: log-loss 1.7475 vs 1.8040 morning
   (SP 1.7364). **Shipped:** the scraper writes a slim `history/close_<date>.json`
   every run; `fetch_results.py` grades `top_pick_close` from it, backfilled
   from git history to 2026-10-18; the accuracy tab shows it as "At the off".
   The start-of-day line stays the leak-free record.

4. **Morning steam adds a sliver, not enough to ship.** In a conditional
   logit fitted 07-17..10-18 and tested on the holdout, the forecast-vs-book
   gap (log forecast prob − log book prob, coefficient −0.12: horses the
   books have shortened since the forecast win more) improves log-loss by
   0.0022 (95% CI 0.0002–0.0042). It rarely changes the Top Pick, and it's
   a 25th of what waiting for the off gains. Score components (jockey,
   trainer, form, timeform, class, distance, freshness) still add nothing
   (CIs span zero), and the overall score's coefficient is negative given
   the price.

5. **The book price is one firm's price.** Every captured price comes from
   Betfair Sportsbook, Paddy Power and Sky Bet (all one group), so "best
   price" is close to a single book. Its overround has widened: median
   field sum 1.19–1.20 in Jul–Sep, 1.27 in November, 1.29 in December. Any
   edge has to clear that; nothing here does.
