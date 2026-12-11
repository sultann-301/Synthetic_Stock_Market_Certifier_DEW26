"""Drill-down: built in T6. Read the shared filters from st.session_state.filters, query through
db.query() with filters.where(), and call ui.empty_state() when a filtered query returns no rows."""
import streamlit as st

f = st.session_state.filters

st.title("Drill-down")
st.info("This page will show one run, symbol and day as minute bars, with halts and corporate events on the same time axis (T6).", icon=":material/construction:")
