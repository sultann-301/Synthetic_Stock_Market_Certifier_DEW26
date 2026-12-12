# Bonus 2: certify a generator

[`generator.py`](generator.py) builds a small synthetic market from one run's parameters in
`M1/data/raw/sim_runs.json` (RUN-2025A by default), builds a deliberately broken one, and scores both with our own M2
certification rules: S5 in [`M2/marketsim_m2/spark/analyses_sql.py`](../../M2/marketsim_m2/spark/analyses_sql.py), through the pandas versions in
[`streamlit/market.py`](../streamlit/market.py), which `streamlit/tests/test_market.py` checks against M2's stored values.

```
cd M3
.venv/Scripts/python generator/generator.py                     # Windows; .venv/bin/python elsewhere
.venv/Scripts/python -m unittest discover -s generator/tests -v  # 8 tests
```

It needs only the local venv, no Docker, and takes about 15 seconds. It writes [`results/`](results/).

## The two generators

| | `generate()`: the real one | `broken()` |
| --- | --- | --- |
| Climate | Markov chain over calm, normal and stressed with the run's transition matrix; the first day drawn from its long-run distribution | none |
| Daily shock | Student-t with the run's `df` (4), scaled to unit variance, then to `sigma_annual / sqrt(252)` times the square root of the climate's variance multiplier (0.5, 1.0, 2.8) | Gaussian at the same daily volatility |
| Jumps | Poisson count per day at `rate_per_day` (0.02); each jump normal with a standard deviation of 4 daily volatilities (our assumption: the pack gives the rate, not the size) | none |
| Randomness | `np.random.default_rng(seed)`; the seed defaults to the run's own (8522640) | the same |

Both make 2,520 trading days (ten years) of daily index log returns.

## Scorecard (RUN-2025A, seed 8522640, 2,520 days): [`results/scorecards.csv`](results/scorecards.csv)

| Stylized fact (M2 rule) | Real: value / threshold | Verdict | Broken: value / threshold | Verdict |
| --- | --- | --- | --- | --- |
| Volatility clustering: lag-1 autocorrelation of \|r\|, passes above Z / sqrt(n) | 0.0370 / 0.0328 | **pass** | -0.0335 / 0.0328 | **fail** |
| Fat tails: excess kurtosis, passes above Z * sqrt(24 / n) | 37.1 / 0.161 | **pass** | -0.083 / 0.161 | **fail** |
| Leverage effect: corr(r_t, \|r_t+1\|), passes below -Z / sqrt(n) | 0.0122 / -0.0328 | fail | 0.0180 / -0.0328 | fail |

Intraday shape and crisis correlation are not scored: they need minute bars and many stocks, and both generators make one
daily index series.

**Why each verdict:**

- **Clustering, real passes.** The climate stays put for weeks (the diagonal of the transition matrix is 0.96 to 0.97),
  so a stressed day, with 2.8 times the normal variance, tends to follow a stressed day: today's size of move predicts
  tomorrow's.
- **Clustering, broken fails.** Its days are independent draws with one variance, so |r| has no memory. Its value is
  noise around 0.
- **Fat tails, real passes.** Three things add tails: a Student-t with 4 degrees of freedom (its kurtosis is infinite in
  theory, so any sample's is large), a mixture of three variances, and the jumps. Any one of them would clear 0.16.
- **Fat tails, broken fails.** A normal distribution has excess kurtosis 0. The broken generator's -0.08 is within the
  noise band.
- **Leverage, both fail, correctly.** Neither generator makes volatility depend on the sign of yesterday's return:
  climate and jumps are symmetric. A generator that produced leverage would need a news-memory term (the run's
  `news_memory`, whose exact form the pack does not give), so we report this fact as not modelled, not as a defect of
  the rules.

## One seed is one draw: [`results/robustness.csv`](results/robustness.csv)

Pass rates over 200 seeds (8522640 to 8522839):

| | Fat tails | Leverage | Clustering |
| --- | --- | --- | --- |
| Real | 100 % | 11.5 % | 96 % |
| Broken | 4.5 % | 2.5 % | 4.5 % |

The broken generator passes about 5 % of the time. That is the one-sided 5 % false-alarm rate M2's bands are built for, so
the rules behave as designed.

**Why ten years, not one.** M2's clustering band is Z / sqrt(n): 0.10 at 252 days. The climate's lag-1 autocorrelation of
|r| is only about 0.04 to 0.07, so at one year the real generator passed on about a quarter of seeds, too little data
to see it. At 2,520 days the band is 0.033 and it passes on 96 %. The rules and thresholds are M2's, unchanged; only the
sample is longer.

## Same seed, same market: [`results/reproducibility.json`](results/reproducibility.json)

The script generates the series twice from the same seed and once from seed + 1, and compares SHA-256 hashes of the
returns' exact float64 bytes:

- seed 8522640, twice: `b763d66e…e535` both times, and the two frames are equal;
- seed 8522641: `c40d3104…3d4c`, different.

The tests in [`tests/test_generator.py`](tests/test_generator.py) check the same, plus the stationary distribution, the broken
generator's volatility, and the expected verdicts.
