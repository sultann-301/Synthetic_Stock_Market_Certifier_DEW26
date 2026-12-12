"""Bonus 2 (T9): a small synthetic market generator, a deliberately broken one, and a certification of both.

    cd M3 && .venv/Scripts/python generator/generator.py              (Windows; .venv/bin/python elsewhere)
    cd M3 && .venv/Scripts/python generator/generator.py --run RUN-2025C --seed 123

Both generators make ten trading years (2,520 days) of daily index log returns from one run's parameters in
M1/data/raw/sim_runs.json, with a seeded numpy Generator (np.random.default_rng):

- generate(): the climate is a Markov chain over calm, normal and stressed, with the run's transition matrix; each
  day's shock is Student-t with the run's df, scaled to unit variance, then to the run's daily volatility
  (sigma_annual / sqrt(252)) times the square root of the climate's variance multiplier; jumps arrive as a Poisson
  count per day at the run's rate_per_day.
- broken(): Gaussian shocks at the same daily volatility; no climate and no jumps.

certify() scores a series with our M2 certification rules (S5 in M2/marketsim_m2/spark/analyses_sql.py), through
M3/streamlit/market.py, whose functions are tested to reproduce M2's stored values within 1e-9. The script writes
results/: both scorecards, the reproducibility proof and the generated returns.

Why ten years: S5's clustering band is Z / sqrt(n), 0.10 for one year. The climate's lag-1 autocorrelation of |r| is
about 0.04 to 0.07, so one year passes only about a quarter of seeds (low power, not a broken generator). At 2,520
days the band is 0.033 and the real generator passes on about 93 % of seeds, the broken one on about 3 %, which is
the test's 5 % false-alarm rate. The rules and thresholds are M2's, unchanged; only the sample is longer.
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
M3_DIR = HERE.parent
sys.path.insert(0, str(M3_DIR / "streamlit"))
import market  # noqa: E402  M2's measures in pandas (volatility memory, excess kurtosis, correlation, thresholds)

SIM_RUNS = M3_DIR.parent / "M1" / "data" / "raw" / "sim_runs.json"
RESULTS = HERE / "results"
TRADING_YEAR = 252  # M2's annualisation
DAYS = 10 * TRADING_YEAR  # the certification sample (see the module docstring)
# sim_runs.json gives the jump rate but not the jump size. Our assumption: a jump's log return is normal with mean 0
# and a standard deviation of JUMP_SD_DAYS normal-climate daily volatilities.
JUMP_SD_DAYS = 4.0


def load_run(run_id: str, path: Path = SIM_RUNS) -> dict:
    runs = {run["run_id"]: run for run in json.loads(path.read_text(encoding="utf-8"))}
    if run_id not in runs:
        raise SystemExit(f"{run_id} is not in {path.name}; it holds {', '.join(runs)}")
    return runs[run_id]


def daily_sigma(run: dict) -> float:
    return run["parameters"]["volatility"]["sigma_annual"] / np.sqrt(TRADING_YEAR)


def stationary(matrix: np.ndarray) -> np.ndarray:
    """The chain's long-run share of days in each climate: the left eigenvector of the matrix for eigenvalue 1."""
    values, vectors = np.linalg.eig(matrix.T)
    vector = np.real(vectors[:, np.argmin(np.abs(values - 1))])
    return vector / vector.sum()


def generate(run: dict, seed: int, days: int = DAYS) -> pd.DataFrame:
    """Daily index log returns with climate, Student-t shocks and Poisson jumps."""
    p = run["parameters"]
    states = p["climate"]["states"]
    matrix = np.asarray(p["climate"]["transition_matrix"], dtype=float)
    if not np.allclose(matrix.sum(axis=1), 1):
        raise ValueError("each row of the transition matrix must sum to 1")
    multiplier = np.asarray(p["climate"]["variance_multiplier"], dtype=float)
    df = float(p["shocks"]["df"])
    rate = float(p["jumps"]["rate_per_day"])
    sigma = daily_sigma(run)
    rng = np.random.default_rng(seed)

    # The climate: the first day from the chain's long-run distribution, then one transition per day.
    climate = np.empty(days, dtype=int)
    climate[0] = rng.choice(len(states), p=stationary(matrix))
    for t in range(1, days):
        climate[t] = rng.choice(len(states), p=matrix[climate[t - 1]])
    # The shock: Student-t, divided by its standard deviation sqrt(df / (df - 2)) to have unit variance.
    shocks = rng.standard_t(df, size=days) * np.sqrt((df - 2) / df)
    shocks *= sigma * np.sqrt(multiplier[climate])
    # The jumps: a Poisson count per day, each jump normal (see JUMP_SD_DAYS).
    jumps_per_day = rng.poisson(rate, size=days)
    jump_sizes = np.array([rng.normal(0.0, JUMP_SD_DAYS * sigma, size=n).sum() for n in jumps_per_day])
    return pd.DataFrame({"day": np.arange(1, days + 1), "climate": np.asarray(states)[climate],
                         "jumps": jumps_per_day, "log_return": shocks + jump_sizes})


def broken(run: dict, seed: int, days: int = DAYS) -> pd.DataFrame:
    """The broken generator: Gaussian shocks at the same daily volatility, no climate and no jumps."""
    rng = np.random.default_rng(seed)
    return pd.DataFrame({"day": np.arange(1, days + 1), "climate": "none", "jumps": 0,
                         "log_return": rng.normal(0.0, daily_sigma(run), size=days)})


def certify(returns: pd.DataFrame, label: str) -> pd.DataFrame:
    """Our M2 scorecard (S5) for the facts a daily index series can show, with M2's measures and thresholds."""
    r = returns["log_return"].astype(float).reset_index(drop=True)
    # Volatility clustering: A5's lag-1 autocorrelation of |r|, in market.volatility_memory's input shape.
    daily = pd.DataFrame({"run_id": label, "security_id": "INDEX", "trading_day_number": returns["day"],
                          "abs_log_return": r.abs()})
    memory = market.volatility_memory(daily)
    lag1 = memory[memory["lag"] == 1].iloc[0]
    # Leverage: today's return against tomorrow's absolute return.
    today, tomorrow = r.iloc[:-1].reset_index(drop=True), r.abs().iloc[1:].reset_index(drop=True)
    n = len(r)
    rows = [
        {"stylized_fact": "volatility_clustering", "measure": "lag-1 autocorrelation of |daily log return|",
         "value": float(lag1["autocorrelation"]), "threshold": market.Z / np.sqrt(lag1["pairs"]),
         "rule": "passes above", "observations": int(lag1["pairs"])},
        {"stylized_fact": "fat_tails", "measure": "excess kurtosis of daily log returns",
         "value": market.excess_kurtosis(r), "threshold": market.kurtosis_threshold(n),
         "rule": "passes above", "observations": n},
        {"stylized_fact": "leverage_effect", "measure": "corr(today's return, tomorrow's |return|)",
         "value": market.correlation(today, tomorrow), "threshold": market.leverage_threshold(n - 1),
         "rule": "passes below", "observations": n - 1},
    ]
    card = pd.DataFrame(rows)
    above = card["rule"] == "passes above"
    card["passed"] = np.where(above, card["value"] > card["threshold"], card["value"] < card["threshold"])
    card.insert(0, "generator", label)
    return card


def fingerprint(returns: pd.DataFrame) -> str:
    """SHA-256 of the returns' exact float64 bytes."""
    return hashlib.sha256(returns["log_return"].to_numpy(dtype="<f8").tobytes()).hexdigest()


def reproducibility(run: dict, seed: int) -> dict:
    """Same seed, same returns (equal hashes, bit for bit); a different seed gives other returns."""
    first, again, other = generate(run, seed), generate(run, seed), generate(run, seed + 1)
    return {"seed": seed, "sha256_first": fingerprint(first), "sha256_again": fingerprint(again),
            "sha256_seed_plus_1": fingerprint(other),
            "same_seed_identical": bool(fingerprint(first) == fingerprint(again)
                                        and first.equals(again)),
            "different_seed_differs": fingerprint(first) != fingerprint(other),
            "broken_same_seed_identical": fingerprint(broken(run, seed)) == fingerprint(broken(run, seed))}


def robustness(run: dict, seeds: range) -> pd.DataFrame:
    """How often each generator passes each fact over many seeds: one seed is one draw, not a guarantee."""
    cards = [certify(make(run, s), name).assign(seed=s)
             for s in seeds for name, make in (("generator", generate), ("broken", broken))]
    every = pd.concat(cards, ignore_index=True)
    return (every.groupby(["generator", "stylized_fact"])["passed"].mean().unstack("stylized_fact")
            .reindex(["generator", "broken"]))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--run", default="RUN-2025A", help="the run in sim_runs.json whose parameters to use")
    parser.add_argument("--seed", type=int, help="default: the run's own seed from sim_runs.json")
    parser.add_argument("--seeds", type=int, default=200, help="seeds for the robustness check")
    args = parser.parse_args(argv)
    run = load_run(args.run)
    seed = run["seed"] if args.seed is None else args.seed

    good, bad = generate(run, seed), broken(run, seed)
    card = pd.concat([certify(good, "generator"), certify(bad, "broken")], ignore_index=True)
    proof = reproducibility(run, seed)
    rates = robustness(run, range(seed, seed + args.seeds))

    RESULTS.mkdir(exist_ok=True)
    good.to_csv(RESULTS / "returns_generator.csv", index=False, float_format="%.17g", lineterminator="\n")
    bad.to_csv(RESULTS / "returns_broken.csv", index=False, float_format="%.17g", lineterminator="\n")
    card.to_csv(RESULTS / "scorecards.csv", index=False, float_format="%.6g", lineterminator="\n")
    rates.to_csv(RESULTS / "robustness.csv", float_format="%.3f", lineterminator="\n")
    (RESULTS / "reproducibility.json").write_text(json.dumps(proof, indent=2) + "\n", encoding="utf-8")

    pd.set_option("display.width", 160)
    print(f"{args.run}, seed {seed}, {DAYS} days; climate days: "
          f"{good['climate'].value_counts().reindex(run['parameters']['climate']['states'], fill_value=0).to_dict()}"
          f"; jumps: {int(good['jumps'].sum())}")
    print(card[["generator", "stylized_fact", "value", "threshold", "rule", "passed"]].to_string(index=False))
    print(f"\npass rate over {args.seeds} seeds:\n{rates.to_string()}")
    print(f"\nreproducibility: {json.dumps(proof, indent=2)}")
    ok = (card.set_index(["generator", "stylized_fact"])["passed"]
          .loc[[("generator", "volatility_clustering"), ("generator", "fat_tails")]].all()
          and not card.set_index(["generator", "stylized_fact"])["passed"]
          .loc[[("broken", "volatility_clustering"), ("broken", "fat_tails")]].any()
          and proof["same_seed_identical"] and proof["different_seed_differs"])
    print("\nexpected verdicts:", "yes" if ok else "NO")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
