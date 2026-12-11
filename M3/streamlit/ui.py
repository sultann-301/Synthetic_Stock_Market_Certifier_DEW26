"""Pieces every page shares: the empty state, fixed colours and small formatting helpers."""
import streamlit as st

# One fixed colour per regime on every chart (Okabe-Ito, colour-blind safe; never red against green alone).
REGIME_COLOURS = {"calm": "#0072B2", "normal": "#999999", "stressed": "#D55E00"}
# Pass and fail: blue and orange, told apart by shape and label too, not by colour alone.
PASS_COLOUR, FAIL_COLOUR = "#0072B2", "#E69F00"
# Runs, where a chart compares runs rather than regimes: the remaining Okabe-Ito colours, plus a dash pattern each.
RUN_COLOURS = {"RUN-2025A": "#009E73", "RUN-2025B": "#CC79A7", "RUN-2025C": "#56B4E9"}
RUN_DASHES = {"RUN-2025A": [1, 0], "RUN-2025B": [6, 3], "RUN-2025C": [2, 2]}
# Each M2 reject reason: its label on a chart, and how a sentence names the records it caught.
REJECT_LABELS = {
    "DUPLICATE_BAR": ("Duplicate bar", "duplicate bars"),
    "UNKNOWN_SYMBOL": ("Unknown symbol", "bars for unknown symbols"),
    "UNKNOWN_RUN": ("Unknown run", "bars for unknown runs"),
    "MALFORMED_TIMESTAMP": ("Malformed timestamp", "bars with malformed timestamps"),
    "OUTSIDE_SESSION": ("Outside the session", "bars outside the session"),
    "INVALID_OHLC": ("Invalid OHLC", "bars with impossible open, high, low or close"),
    "INVALID_NUMERIC_RANGE": ("Invalid numeric range", "bars with out-of-range numbers"),
    "MISSING_REQUIRED_FIELD": ("Missing required field", "bars missing a required field"),
    "LATE_BEYOND_WATERMARK": ("Late beyond the watermark", "late bars"),
    "UNPARSEABLE_RECORD": ("Unparseable record", "unparseable records"),
    "SCHEMA_VIOLATION": ("Schema violation", "records that break the schema"),
}


def regime_scale():
    import altair as alt
    return alt.Scale(domain=list(REGIME_COLOURS), range=list(REGIME_COLOURS.values()))


def regime_legend(title: str = "Our regime", regimes=None) -> None:
    """One legend line above a group of charts, so the legend never takes height from a single chart's plot."""
    shown = [r for r in REGIME_COLOURS if regimes is None or r in regimes]
    keys = "&ensp;".join(f'<span style="display:inline-block;width:.8em;height:.8em;background:{REGIME_COLOURS[r]};'
                         f'vertical-align:-.05em;margin-right:.3em"></span>{r}' for r in shown)
    st.markdown(f'<span style="font-size:.85rem">{title}:&ensp;{keys}</span>', unsafe_allow_html=True)


def run_legend(runs: list) -> None:
    """The legend line for charts that draw one line per run (colour and dash, as RUN_COLOURS and RUN_DASHES)."""
    keys = "&ensp;".join(
        f'<svg width="22" height="8" style="margin-right:.3em"><line x1="0" y1="4" x2="22" y2="4" '
        f'stroke="{run_colour(r)}" stroke-width="2.5" stroke-dasharray="{" ".join(map(str, RUN_DASHES.get(r, [1, 0])))}"/>'
        f'</svg>{r}' for r in runs)
    st.markdown(f'<span style="font-size:.85rem">Run:&ensp;{keys}</span>', unsafe_allow_html=True)


def swatches(title: str, colours: dict) -> None:
    """A legend line of coloured squares, for bars, cells and dots (run_legend is for lines)."""
    keys = "&ensp;".join(f'<span style="display:inline-block;width:.8em;height:.8em;background:{colour};'
                         f'vertical-align:-.05em;margin-right:.3em"></span>{name}' for name, colour in colours.items())
    st.markdown(f'<span style="font-size:.85rem">{title}:&ensp;{keys}</span>', unsafe_allow_html=True)


def reject_label(reason: str) -> str:
    """'INVALID_OHLC' -> 'Invalid OHLC', for chart axes and pickers."""
    return REJECT_LABELS.get(reason, (reason.replace("_", " ").capitalize(), ""))[0]


def reject_phrase(reason: str) -> str:
    """'INVALID_OHLC' -> 'bars with impossible open, high, low or close', for finding titles."""
    return REJECT_LABELS.get(reason, ("", reason.replace("_", " ").lower()))[1]


def run_colour(run: str) -> str:
    return RUN_COLOURS.get(run, "#888888")


def ink() -> str:
    """Text-coloured marks (lines, outlines) that stay visible in the light and the dark theme."""
    return "#f0f2f6" if getattr(st.context.theme, "type", None) == "dark" else "#262730"


def join(items: list) -> str:
    """'a', 'a and b', 'a, b and c'."""
    items = [str(i) for i in items]
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1]


def empty_state(filters=None, what: str = "this chart") -> None:
    """The one message every chart shows when its filtered query returns no rows."""
    narrowed = filters.active() if filters is not None else []
    detail = f" with {'; '.join(narrowed)}" if narrowed else ""
    st.info(f"No data for {what}{detail}. Widen the filters in the sidebar to see it.", icon=":material/filter_alt_off:")


def not_applied(skipped: list, to: str = "this panel", why: str = "") -> None:
    """Say which active filters a panel cannot apply, instead of silently ignoring them."""
    names = list(dict.fromkeys(skipped))
    if names:
        joined = names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]
        verb = "filter does" if len(names) == 1 else "filters do"
        st.caption(f"The {joined} {verb} not apply to {to}{': ' + why if why else ''}.")


def pct(value: float, digits: int = 2) -> str:
    return f"{value:.{digits}%}"


def number(value: float) -> str:
    return f"{value:,.0f}"
