
import sys

from pathlib import Path

import streamlit as st


# Project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:

    sys.path.insert(
        0,
        str(PROJECT_ROOT),
    )


from dashboard.components.layout import (
    render_sidebar,
    render_footer,
)

from dashboard.config.settings import APP_NAME


# Application configuration
st.set_page_config(
    page_title=APP_NAME,
    page_icon="🚲",
    layout="wide",
    initial_sidebar_state="expanded",
)


# ==========================================
# ANALYTICS PAGES
# ==========================================

overview_page = st.Page(
    "views/overview.py",
    title="Vue d'ensemble",
    icon=":material/dashboard:",
    default=True,
)

batch_page = st.Page(
    "views/batch_analytics.py",
    title="Batch Analytics",
    icon=":material/bar_chart:",
    url_path="batch",
)

streaming_page = st.Page(
    "views/streaming_analytics.py",
    title="Streaming Analytics",
    icon=":material/monitoring:",
    url_path="streaming",
)

stations_page = st.Page(
    "views/stations.py",
    title="Stations et carte",
    icon=":material/location_on:",
    url_path="stations",
)

graph_page = st.Page(
    "views/graph_analytics.py",
    title="Graph Analytics",
    icon=":material/hub:",
    url_path="graphs",
)

rebalancing_page = st.Page(
    "views/rebalancing.py",
    title="Rééquilibrage",
    icon=":material/local_shipping:",
    url_path="rebalancing",
)


# ==========================================
# TECHNICAL PAGES
# ==========================================

benchmarks_page = st.Page(
    "views/benchmarks.py",
    title="Benchmarks",
    icon=":material/speed:",
    url_path="benchmarks",
)

quality_page = st.Page(
    "views/data_quality.py",
    title="Data Quality",
    icon=":material/verified:",
    url_path="data-quality",
)


# ==========================================
# NAVIGATION
# ==========================================

navigation = st.navigation(
    {
        "Analytics": [
            overview_page,
            batch_page,
            streaming_page,
            stations_page,
            graph_page,
            rebalancing_page,
        ],
        "Technique": [
            benchmarks_page,
            quality_page,
        ],
    },
    position="sidebar",
)


# ==========================================
# COMMON LAYOUT
# ==========================================

render_sidebar()

navigation.run()

render_footer()
