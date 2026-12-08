import os

import requests
import streamlit as st

st.set_page_config(page_title="Tanger Med | AIS", layout="wide")
st.title("Trafic maritime AIS")
api_url = os.getenv("API_URL", "http://localhost:8080/api").rstrip("/")

try:
    response = requests.get(f"{api_url}/stats", timeout=10)
    response.raise_for_status()
    stats = response.json()
    if "message" in stats:
        st.info(stats["message"])
    else:
        a, b, c = st.columns(3)
        a.metric("Temps à quai", f"{stats['total_quay_hours']} h")
        b.metric("Temps en mouvement", f"{stats['total_moving_hours']} h")
        c.metric("Données valides", f"{stats['valid_data_percentage']} %")
        st.subheader("Top 5 distances parcourues")
        st.dataframe(stats["top_5_distance_km"], use_container_width=True)
        st.subheader("Points par navire")
        st.dataframe(stats["points_per_vessel"], use_container_width=True)
except requests.RequestException as exc:
    st.error(f"API indisponible : {exc}")
