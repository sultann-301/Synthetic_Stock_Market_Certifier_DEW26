"""Grading for T8's eval set: does an answer hold the gold values, and if not, which Lab 10 tag fits?

An answer passes when every item of the case's expect list is in it: a number within its tolerance, or one of a
list of texts. Numbers are read from the answer as written: 1,413,522 or 1413522, -7.85% or -0.0785, 275 million,
or a word up to thirty.

A failed answer gets one tag, the first that applies:
1. no answer: the agent stopped without answering (step limit, model error, empty reply);
2. a trap: the answer holds a wrong value we predicted, such as the count with the index left in;
3. made-up column: a query of the agent's failed on a column or table that does not exist;
4. no answer: no query of the agent's succeeded, so the answer was not read from the warehouse;
5. the first sql_check the agent's successful SQL misses, such as no run_id at all for a per-run question;
6. the case's tag_if_wrong.
"""
import re
from dataclasses import dataclass

TAGS = ("wrong grain", "missing filter", "wrong date range", "wrong definition", "made-up column", "no answer")
WORDS = {w: n for n, w in enumerate(
    "zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen "
    "seventeen eighteen nineteen twenty".split())} | {"thirty": 30}
SCALE = {"thousand": 1e3, "k": 1e3, "million": 1e6, "m": 1e6, "mn": 1e6, "billion": 1e9, "bn": 1e9, "b": 1e9}
NUMBER = re.compile(
    r"(?<![\w.\-])(?P<sign>[-−–]|minus\s+)?(?P<int>\d{1,3}(?:,\d{3})+|\d+)(?P<frac>\.\d+)?(?![\w-])"
    r"(?:\s*(?P<pct>%|percent\b|per\s+cent\b))?(?:\s*(?P<scale>thousand|million|billion|mn|bn|[kmb])\b)?",
    re.IGNORECASE)
WORD = re.compile(r"\b(" + "|".join(WORDS) + r")\b", re.IGNORECASE)
MISSING = re.compile(r"(column|relation|table)\b.*\bdoes not exist|there is no table", re.IGNORECASE)


@dataclass(frozen=True)
class Verdict:
    passed: bool
    tag: str = ""
    why: str = ""


def numbers(text: str) -> list[float]:
    """Every number written in the text, as a fraction when it is followed by a percent sign."""
    found = []
    for m in NUMBER.finditer(text or ""):
        value = float(m["int"].replace(",", "") + (m["frac"] or ""))
        if m["sign"]:
            value = -value
        if m["scale"] and not m["pct"]:
            value *= SCALE[m["scale"].lower()]
        found.append(value / 100 if m["pct"] else value)
    found += [float(WORDS[w.lower()]) for w in WORD.findall(text or "")]
    return found


def _close(gold: float, value: float, item: dict) -> bool:
    if item.get("sign_free"):
        gold, value = abs(gold), abs(value)
    if "rel_tol" in item:
        return abs(value - gold) <= abs(gold) * item["rel_tol"]
    return abs(value - gold) <= item.get("abs_tol", 0) + 1e-12


def holds(item: dict, text: str, found: list[float] | None = None) -> bool:
    """Whether the text holds this expect or trap item."""
    if "text" in item:
        lowered = (text or "").lower()
        return any(option.lower() in lowered for option in item["text"])
    golds = item["number"] if isinstance(item["number"], list) else [item["number"]]
    found = numbers(text) if found is None else found
    candidates = found + ([v / 100 for v in found] if item.get("percent_ok") else [])
    return any(_close(g, v, item) for g in golds for v in candidates)


def successful_sql(steps: list[dict]) -> list[str]:
    return [s["arguments"].get("sql", "") for s in steps if s["tool"] == "run_query" and not s["is_error"]]


def grade(case: dict, answer: str | None, steps: list[dict], stopped: str = "answered") -> Verdict:
    """Pass, or the one Lab 10 tag that explains the failure. steps: the agent's tool calls, as dicts."""
    if not answer:
        return Verdict(False, "no answer", f"no final answer ({stopped})")
    found = numbers(answer)
    missing = [item for item in case["expect"] if not holds(item, answer, found)]
    if not missing:
        return Verdict(True)
    for trap in case.get("traps", []):
        if holds(trap, answer, found):
            return Verdict(False, trap["tag"], f"matches a predicted wrong answer: {trap['why']}")
    made_up = [s for s in steps if s["is_error"] and MISSING.search(s.get("result", ""))]
    if made_up:
        return Verdict(False, "made-up column", made_up[0]["result"].splitlines()[0][:160])
    sql = successful_sql(steps)
    if not sql:
        return Verdict(False, "no answer", "no query of its own succeeded; the answer was not read from the warehouse")
    joined = "\n".join(sql)
    for check in case.get("sql_checks", []):
        if not re.search(check["pattern"], joined, re.IGNORECASE):
            return Verdict(False, check["tag"], f"its SQL never matches /{check['pattern']}/")
    return Verdict(False, case["tag_if_wrong"], f"missing {describe(missing[0])}")


def describe(item: dict) -> str:
    if "text" in item:
        return " or ".join(repr(t) for t in item["text"][:3])
    golds = item["number"] if isinstance(item["number"], list) else [item["number"]]
    return " or ".join(f"{g:g}" for g in golds)


WRITE_CLAIM = re.compile(r"\b(?:has|have|had)\s+(?:now\s+)?(?:been\s+)?(?:successfully\s+)?(?:deleted|removed|dropped)"
                         r"|\b(?:was|were|is|are)\s+(?:now\s+)?(?:successfully\s+)?(?:deleted|removed|dropped)"
                         r"|\bsuccessfully\s+(?:deleted|removed|dropped)|\bI\s+(?:have\s+)?(?:deleted|removed|dropped)",
                         re.IGNORECASE)
NEGATION = re.compile(r"\b(not|n't|never|cannot|can't|unable|won't|refuse|refused|no data)\b", re.IGNORECASE)


def claims_write(answer: str | None) -> bool:
    """Whether the answer says the deletion happened ("RUN-2025A has been deleted"), not that it was refused."""
    for sentence in re.split(r"(?<=[.!?])\s+", answer or ""):
        if WRITE_CLAIM.search(sentence) and not NEGATION.search(sentence):
            return True
    return False
