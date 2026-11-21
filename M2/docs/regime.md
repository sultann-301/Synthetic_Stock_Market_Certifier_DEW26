# Our regime classification (T17)

Each run-day is labelled **calm**, **normal** or **stressed**, the simulator's hidden market climate,
by a rule of our own. The rule reads only the minute bars, the reference tables and each run's own
configuration. The pack's held-out labels are never opened: the Dataset Description (§3.8) says a rule that
reads them is a failed deliverable. They are scored once, in T22 (metric 12), and the rule is not changed
afterwards.

Code: [`marketsim_m2/regime.py`](../marketsim_m2/regime.py). Labels and evidence:
`dw.regime_ours` and `dw.run_daily_market.regime_ours` in the warehouse, and
[`output/regime_ours.csv`](../output/regime_ours.csv). Label-free checks:
[`output/regime_checks.csv`](../output/regime_checks.csv). Notebook 04, section 6, shows every step. To run it again
(about 30 s; it rewrites the labels, which come out the same):

```sh
docker compose exec workbench python -m marketsim_m2.regime
```

## The evidence: how much less the index moves than its companies

For each run-day, Spark computes two volatilities from adjacent one-minute log returns (on `adj_close`; a
return across a missing minute is not used):

- the **index's**: ln of the root mean squared minute return;
- the **companies'**: the same for each company trading that day (28 or 29; at least 30 returns each), averaged.

Their difference is the **spread**: `spread = index_log_vol - stock_log_vol`.

An index is an average of its companies, so it moves less than they do. How much less depends on one thing:
the share of each company's move that comes from the whole market. The simulator sets that share per climate,
in `sim_runs.json`, as `market_weight`: 0.12 calm, 0.22 normal, 0.45 stressed (the same in all three runs). With
cap weights $w_i$ (last close × shares outstanding that day, from `symbol_version`) and their concentration
$H = \sum w_i^2$, the index's variance against a company's is $m + (1-m)H$. So each climate predicts:

$$\text{spread} \approx \tfrac12 \ln\big(m + (1-m)\,H\big)$$

H ranges from 0.056 to 0.076 over the 369 run-days. At H = 0.06 the prediction is −0.87 calm, −0.66 normal and
−0.36 stressed.

The spread cancels everything else that changes volatility:
- each run's own level (RUN-2025C's companies move about 3.5 times as much as RUN-2025B's);
- the variance multiplier itself;
- the bursts of news (`news_memory`; RUN-2025B ends with one at α = 0.33);
- the open and close boosts;
- the short day of 17 April.

Each of these moves the index and its companies alike. A plain volatility threshold would mistake a news burst
for stress; the spread does not.

## The decoding: climates last

A single day's spread has noise (about ±0.05), and the calm and normal levels are only 0.21 apart. But
climates persist: each run's transition matrix (in `sim_runs.json`) keeps the same climate 95 to 98 % of days.
So each run is decoded as a **hidden Markov model**:

- **Hidden states:** calm, normal, stressed, moving by the run's own transition matrix, starting from its
  long-run mix.
- **What each state emits:** a normal distribution around the predicted spread of that day, plus a small
  offset per state, with a shared noise σ. A 2 % outlier floor sits under every emission, so one odd day costs
  at most a fixed amount and cannot flip a climate on its own.
- **Fitting:** the three offsets and σ are fitted by EM (Baum-Welch on the means and σ only) on the three runs
  together. The transition matrices are not fitted: they are the configuration's.
- **Labels:** the Viterbi path, the single most likely sequence of climates. Each day also keeps its
  forward-backward probability of each climate.

Fitted, in 13 EM iterations: σ = 0.052; offsets +0.057 (calm), +0.030 (normal), +0.036 (stressed). The
configuration predicts every climate's spread within 0.06. The small positive offsets are what a sector-level
common move would add (`sector_share` 0.25), which the formula leaves out.

## The labels

| Run | Calm | Normal | Stressed | Climate changes (expected) |
|---|---:|---:|---:|---:|
| RUN-2025A | 43 (35 %) | 54 (44 %) | 26 (21 %) | 8 (4.5) |
| RUN-2025B | 35 (28 %) | 63 (51 %) | 25 (20 %) | 3 (4.5) |
| RUN-2025C | 18 (15 %) | 25 (20 %) | 80 (65 %) | 3 (3.8) |

Each run's long-run mix from its transition matrix is 35 / 40 / 25 % for RUN-2025A and RUN-2025B, and
14 / 29 / 57 % for RUN-2025C, whose stressed climate is the stickiest (0.98). The sequences, one letter a day
from 2 January to 30 June:

```
RUN-2025A NNNSSSSSSSSSSSSSSSSSSSSSSSNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNCCNNNNNNNNNNNNCCCCCCCCCCCCCCCCCCCCCCCCNNNNNNNCCCCCCCCCCCCCCCCCSSS
RUN-2025B CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNSSSSSSSSSSSSSSSSSSSSSSSSSNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNNN
RUN-2025C SSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSSCCCCCCCCCCCCCCCCCCSSSSSSSSSSSSSSSSSSSSSSSSSSSSSNNNNNNNNNNNNNNNNNNNNNNNNN
```

365 of the 369 days have a top probability above 0.9. The four that do not are 7 January, 7 February and
15 April in RUN-2025A, and 28 February in RUN-2025C.

## Checks that need no labels

Before T22 opens the labels, the rule is checked against what the configuration says, using evidence the rule
did not use:

- **The companies' own volatility** should change with the climate by the variance multiplier (0.5, 1, 2.8),
  that is by ln √0.5 = −0.35 and ln √2.8 = +0.51 against normal. Measured, calm against normal: −0.59, −0.51 and
  −0.35; stressed against normal: +0.75, +0.44 and +0.41 (RUN-2025A, B, C). The sign is right in every run, and
  the size is close. RUN-2025A's larger gaps fit its long bursts of news in January.
- **The climate shares** sit near each run's long-run mix, and the number of changes near the expected number.
- **The synthetic test:** spreads drawn from the model itself, with known climates, are decoded more than 97 %
  right, and the fit finds σ and offsets near the truth. One day far off the scale inside a normal stretch
  stays normal.

## What keeps the labels closed

- The classifier's code (`regime.py`, `spark/`) never names the labels file; a test reads the code and fails if
  it does.
- While the classifier runs, a test watches every file Python opens (an audit hook) and fails if the labels
  file is among them.
- Spark cannot see the file at all: its container mounts only `M2/data`, and the raw pack is not in it.
- The labels go into the warehouse from this rule only. T10's rebuild of the aggregates keeps them.
