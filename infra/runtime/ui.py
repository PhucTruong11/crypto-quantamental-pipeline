"""Streamlit entrypoint. Local previews require explicit opt-in."""
import sys
from pathlib import Path

import psycopg
import streamlit as st
import dashboard.data as source
from db import connect

st.set_page_config(page_title="Quantamental · Crypto & DeFi", layout="wide")
assets = Path(source.__file__).parent
preview = "--preview" in sys.argv


@st.cache_data(ttl=60, max_entries=2, show_spinner=False)
def load(release):
    if release:
        return source.read_preview(release)
    with connect("reader") as db:
        return source.read_serving(db)


try:
    folder = None
    if preview:
        root = assets.parent / ".local/dashboard-preview"
        version = (root / "current").read_text(encoding="utf-8")
        folder = (root / version).resolve()
        if folder.parent != root.resolve():
            raise ValueError("Invalid preview")
    data = load(folder)
    ready = source.validate(data)
except (KeyError, ValueError, TypeError, IndexError, RuntimeError, OSError, psycopg.Error):
    st.error("Không đọc được bản xem thử. Kiểm tra lại Parquet và ngày dữ liệu." if preview else
             "Không đọc được Serving. Kiểm tra kết nối reader, schema và ngày công bố.")
    st.stop()

if not ready:
    st.info("Chưa có dữ liệu thị trường được công bố.")
    st.stop()

st.html("""<style>
  .stMainBlockContainer {max-width:1480px;padding:3.4rem clamp(12px,3vw,48px) 2rem}
  [data-testid="stHeader"] {height:2.8rem}
</style>""")
market = st.components.v2.component(
    "quantamental_market",
    html='<main id="market" lang="vi"></main>',
    css=(assets / "market.css").read_text(encoding="utf-8"),
    js=(assets / "market.js").read_text(encoding="utf-8"),
)
market(data={**data, "preview": preview}, key="market")
