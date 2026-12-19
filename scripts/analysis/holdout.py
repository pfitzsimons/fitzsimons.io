#!/usr/bin/env python3
"""
Out-of-sample check of the market-anchored Top Pick (2026-12-19 review).

The anchor model was fitted on 2026-05-17..10-17, so every day from
fetch_results.TOP_PICK_SINCE on is a holdout. For each race with a result it
compares, at bettable prices (late non-runners void):

  - the Top Pick from the start-of-day archive (history/races_<date>.json)
  - the Top Pick at the off (history/close_<date>.json)
  - the morning book favourite and the overnight-forecast favourite
  - the top overall score

and the log-loss of the morning book price, the price at the off, and SP.
Stdlib only.

    python3 scripts/analysis/holdout.py [--since YYYY-MM-DD]
"""
import argparse, glob, json, math, os, random, sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(ROOT, 'scripts'))
import fetch_results as fr

HIST = os.path.join(ROOT, 'horses', 'history')


def load(since):
    rows = []
    for p in sorted(glob.glob(os.path.join(HIST, 'races_*.json'))):
        d = os.path.basename(p)[6:16]
        rf = os.path.join(HIST, f'results_full_{d}.json')
        cf = os.path.join(HIST, f'close_{d}.json')
        if d < since or not os.path.exists(rf):
            continue
        preds = json.load(open(p))['races']
        res = json.load(open(rf))['races']
        close = fr.close_races_by_key(json.load(open(cf)) if os.path.exists(cf) else None)
        for pr in preds:
            rr = fr.match_race(pr, res)
            if not rr or not any(x.get('position') == 1 for x in rr['runners']):
                continue
            cr = close.get(pr.get('id')) or close.get((fr.normalise_name(pr['course']), pr['time']))
            rows.append((d, pr, cr, rr))
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--since', default=fr.TOP_PICK_SINCE)
    args = ap.parse_args()
    rows = load(args.since)
    print(f'{len(rows)} races since {args.since}')

    def active(race):
        return [r for r in race['runners'] if not r.get('non_runner')]

    def shortest(key):
        def pick(pr, cr):
            f = [r for r in active(pr) if (r.get(key) or 0) > 1]
            return min(f, key=lambda r: r[key]) if f else None
        return pick

    def by_prob(pr, cr):
        f = [r for r in active(pr) if (r.get('value') or {}).get('model_prob') is not None]
        return max(f, key=lambda r: r['value']['model_prob']) if f else None

    def close_pick(pr, cr):
        return by_prob(cr, None) if cr else None

    def top_score(pr, cr):
        f = active(pr)
        return max(f, key=lambda r: r.get('score') or 0) if f else None

    picks = [('Top Pick (morning)', by_prob), ('Top Pick (at the off)', close_pick),
             ('Book favourite', shortest('best_odds_dec')),
             ('Forecast favourite', shortest('odds_dec')), ('Top score', top_score)]
    paired = {}
    for name, pick in picks:
        n = w = 0
        stake = ret = 0.0
        for i, (d, pr, cr, rr) in enumerate(rows):
            x = pick(pr, cr)
            g = fr.grade_to_win(x, rr) if x else None
            if g is None:
                continue
            n += 1
            w += g[0]
            paired.setdefault(name, {})[i] = g[0]
            if g[1]:
                stake += g[1][0]
                ret += g[1][1]
        print(f'  {name:22s} n={n:5d}  win {100 * w / n:5.1f}%  '
              f'ROI {100 * (ret - stake) / stake:+6.1f}%')

    a, b = paired['Top Pick (morning)'], paired['Top Pick (at the off)']
    diffs = [b[i] - a[i] for i in a if i in b]
    if diffs:
        random.seed(0)
        boots = sorted(sum(random.choices(diffs, k=len(diffs))) / len(diffs) for _ in range(2000))
        print(f'  at the off − morning: {100 * sum(diffs) / len(diffs):+.1f}pp '
              f'(95% CI {100 * boots[50]:+.1f} to {100 * boots[1949]:+.1f}, {len(diffs)} races)')

    # Log-loss of each price, on races where every runner has all three.
    def ll(price):
        tot = 0.0
        n = 0
        for d, pr, cr, rr in rows:
            if not cr:
                continue
            cidx = {fr.normalise_name(r['horse']): r for r in active(cr)}
            field = []
            for r in active(pr):
                m = fr.match_runner(r['horse'], rr)
                c = cidx.get(fr.normalise_name(r['horse']))
                if not m or m.get('status') == 'non_runner' or not c:
                    continue
                field.append((r, c, m))
            ps = [price(*t) for t in field]
            if len(field) < 2 or not all(p and p > 1 for p in ps) or \
               sum(m.get('position') == 1 for _, _, m in field) != 1:
                continue
            q = [1 / p for p in ps]
            w = [m.get('position') == 1 for _, _, m in field].index(True)
            tot -= math.log(q[w] / sum(q))
            n += 1
        return tot / n, n

    for name, price in [('morning book', lambda r, c, m: r.get('best_odds_dec')),
                        ('book at the off', lambda r, c, m: c.get('best_odds_dec')),
                        ('SP', lambda r, c, m: fr.parse_sp(m.get('odds')))]:
        v, n = ll(price)
        print(f'  log-loss {name:16s} {v:.4f}  ({n} races)')


if __name__ == '__main__':
    main()
