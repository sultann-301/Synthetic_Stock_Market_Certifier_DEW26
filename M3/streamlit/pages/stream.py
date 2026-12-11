"""Stream: built in T6. Read the shared filters from st.session_state.filters, query through
db.query() with filters.where(), and call ui.empty_state() when a filtered query returns no rows."""
import streamlit as st

f = st.session_state.filters

st.title("Stream")
st.info("This page will show the monitor for the last replay: accepted, rejected and late records (T6).", icon=":material/construction:")
