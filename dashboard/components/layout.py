
import streamlit as st

from dashboard.services.minio_service import (
    test_minio_connection,
)


APP_VERSION = "1.0.0"


@st.cache_data(ttl=30, show_spinner=False)
def check_minio_status():

    try:
        return test_minio_connection()

    except Exception:
        return False


def render_sidebar():

    with st.sidebar:

        st.divider()

        st.markdown("### 🚲 PEDALI")

        st.caption("Mobility Analytics Platform")

        st.divider()

        st.markdown("**État du Data Lake**")

        if check_minio_status():

            st.success("MinIO connecté")

        else:

            st.error("MinIO indisponible")

        if st.button(
                "Actualiser la connexion",
                use_container_width=True,
                key="refresh_connection",
        ):

            check_minio_status.clear()

            st.rerun()

        st.caption("Mode : Lecture seule")

        st.divider()

        st.caption(
            f"Pedali Analytics v{APP_VERSION}"
        )

        st.caption(
            "Projet Big Data — EMSI"
        )


def render_page_header(title, description):

    st.title(title)

    st.caption(description)

    st.divider()


def render_footer():

    st.divider()

    st.caption(
        "PEDALI Mobility Analytics | "
        "Big Data • Spark • Kafka • MinIO"
    )


def render_placeholder(
        title,
        description,
        features,
):

    render_page_header(
        title,
        description,
    )

    st.info(
        "Cette page sera complétée "
        "dans la prochaine étape de développement."
    )

    st.subheader("Fonctionnalités prévues")

    for feature in features:

        st.markdown(f"- {feature}")
