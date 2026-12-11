"""Data quality: built in T6. Read the shared filters from st.session_state.filters, query through
db.query() with filters.where(), and call ui.empty_state() when a filtered query returns no rows."""
import streamlit as st

f = st.session_state.filters

st.title("Data quality")
st.info("This page will show completeness by run and symbol, rejects by reason, and reconciliation with the vendor file (T6).", icon=":material/construction:")
