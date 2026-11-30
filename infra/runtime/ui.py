import streamlit as st
from db import connect

st.set_page_config(page_title="Crypto & DeFi · Serving")
st.title("Crypto & DeFi")
with connect("reader") as db:
    tables = db.execute("SELECT table_name FROM information_schema.tables "
                        "WHERE table_schema = 'serving' ORDER BY table_name").fetchall()
st.caption("PostgreSQL · crypto_quant_dev / serving")
if tables:
    st.table([{"Bảng Serving": row[0]} for row in tables])
else:
    st.info("Chưa có bảng Gold được công bố.")
