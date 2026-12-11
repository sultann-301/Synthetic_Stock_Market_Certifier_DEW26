"""Market behaviour: built in T5. Read the shared filters from st.session_state.filters, query through
db.query() with filters.where(), and call ui.empty_state() when a filtered query returns no rows."""
import streamlit as st

f = st.session_state.filters

st.title("Market behaviour")
st.info("This page will show the five market-behaviour charts: volatility over time with our regimes shaded behind it, fat tails against a normal curve, the leverage effect and volatility memory, the intraday shape, and correlation in calm against stressed periods (T5).", icon=":material/construction:")
