# Certification scorecard: each run against each stylized fact (T19, S5)

The project's question (overview, §2): which runs pass certification on each stylized fact, and which fail and
why. Spark answers it in S5 ([`marketsim_m2/spark/analyses_sql.py`](../marketsim_m2/spark/analyses_sql.py)) and
writes it to `analytics.certification_scorecard` and `dw.run_certification`, which M3's dashboard reads.
Notebook 04, section 21, shows it. To compute it again (with the other nine analyses, about a minute):

```sh
docker compose exec workbench python -m marketsim_m2.spark.run
```

## The rule

Each fact is measured with Appendix A's definition. A run **passes** only when the value lies **beyond the
one-sided 5 % noise band** (z = 1.645) around what a market *without* the fact would show, for that run's number of
observations. The question is one-sided: is the fact there? A value on the right side but inside the band is
too weak to tell from chance: the run fails, and the note says so (decision M2-T19-7).

| Fact (overview §1) | Measure | Without the fact | Threshold |
|---|---|---|---|
| 1. Calm and turbulent periods come in long spells | lag-1 autocorrelation of absolute daily index log returns (A5) | 0 | above 1.645 / √n |
| 2. Extreme days are far more common than a bell curve allows | excess kurtosis of daily index log returns (Spark `kurtosis`, a population moment) | 0 | above 1.645 · √(24 / n) |
| 3. Bad news raises future volatility more than good news lowers it | correlation of today's index return with tomorrow's absolute return | 0 | **below** −1.645 / √n |
| 4. The open and the close are busier and more volatile than midday | mean absolute index minute return in the first and last 30 minutes / the same over 12:00–13:30 (metric 10; early close left out) | 1 | above 1 + 1.645 · sd(daily ratio) / √days |
| 5. In a crisis, stocks start falling together | mean over pairs of (correlation on stressed days − on calm days), from S3 (metric 11) | 0 | above 1.645 · sd(pair rises) / √pairs |

1/√n and √(24/n) are the standard errors of an autocorrelation, a correlation and an excess kurtosis under the "no
fact" model. For facts 4 and 5 there is no textbook formula, so the noise is measured: the day-to-day spread of
each day's ratio, and the pair-to-pair spread of the rises. That second band treats the pairs as independent, but
they share days, so it is narrower than the truth. Fact 5 passes by a wide margin all the same (values about 3 to 15
times their threshold).

## The verdicts

| Run | Clustering | Fat tails | Leverage | Intraday shape | Crisis correlation | Passed |
|---|---|---|---|---|---|---:|
| RUN-2025A | ✅ 0.496 > 0.150 | ✅ 5.65 > 0.73 | ❌ −0.104, not < −0.150 | ✅ 1.210 > 1.031 | ✅ 0.098 > 0.024 | 4 of 5 |
| RUN-2025B | ✅ 0.357 > 0.150 | ✅ 4.65 > 0.73 | ❌ −0.042, not < −0.150 | ❌ 0.996, not > 1.023 | ✅ 0.307 > 0.021 | 3 of 5 |
| RUN-2025C | ✅ 0.162 > 0.150 | ✅ 0.84 > 0.73 | ❌ +0.020, not < −0.150 | ✅ 1.246 > 1.041 | ✅ 0.058 > 0.021 | 4 of 5 |

Why each failure, and the narrow passes:

- **Leverage, every run.** Over 121 pairs of days, a correlation must be below −0.150 to stand out from chance.
  RUN-2025A's −0.104 and RUN-2025B's −0.042 point the right way but stay inside the noise; RUN-2025C's +0.020
  points the wrong way. A six-month run is too short to show this fact in the index's daily returns. RUN-2025B's
  configuration has `news_memory_gamma` 0 (no leverage term); RUN-2025A's and RUN-2025C's have 0.6.
- **Intraday shape, RUN-2025B.** Its trading day is flat: the first and last 30 minutes move 0.996 times as much as
  midday. Its configuration has `intraday_open_boost` and `intraday_close_boost` both 0, against 1.2 and 0.6 in the
  other two runs.
- **RUN-2025C's clustering and fat tails pass narrowly** (0.162 against 0.150; 0.84 against 0.73). It spends 65 % of
  its days in one long stressed climate (T17), so its volatility varies less than the other runs' and its daily
  returns mix fewer calm and stressed days.
- **Crisis correlation passes everywhere.** The mean pair correlation rises from calm to stressed days by +0.10
  (RUN-2025A), +0.31 (B) and +0.06 (C). Companies of one sector are more correlated than companies of different
  sectors in every run and climate (S3).

## The other four SQL analyses, in one line each

- **S1, the most volatile companies:** companies with at least 60 daily returns; DOVV, listed on 12 May with 33,
  is the one left out in each run. The top ones change from run to run: UMBT, ORBX and KELT lead.
- **S2, the largest index drops:** five per run. In 12 of 15 cases the next day moves more than the run's median
  day, up to 14.6 times: RUN-2025A's drop on 15 January was followed by its largest drop, on 16 January (both
  stressed).
- **S3, correlation by sector and regime:** within a sector 0.20 to 0.57, across sectors 0.08 to 0.42. The
  stressed average is above calm in every run.
- **S4, completeness and rejects:** completeness 0.999001, 0.998962 and 0.998962, and 0.998975 over all runs (M1's
  metric 1 exactly). 35,720 rejected bars: 17,836 in RUN-2025A (most outside the session), 260 of the unknown run
  RUN-TEST, and 390 with a ticker that names no company.
