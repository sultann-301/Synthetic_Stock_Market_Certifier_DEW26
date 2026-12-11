"""Pieces every page shares: the empty state, fixed colours and small formatting helpers."""
import streamlit as st

# One fixed colour per regime on every chart (Okabe-Ito, colour-blind safe; never red against green alone).
REGIME_COLOURS = {"calm": "#0072B2", "normal": "#999999", "stressed": "#D55E00"}
# Pass and fail: blue and orange, told apart by shape and label too, not by colour alone.
PASS_COLOUR, FAIL_COLOUR = "#0072B2", "#E69F00"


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
