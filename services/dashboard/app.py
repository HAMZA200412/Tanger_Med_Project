import logging
import os
from datetime import date

import requests
import streamlit as st

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s service=dashboard %(name)s %(message)s",
)
log = logging.getLogger("ais_dashboard")
log.setLevel(logging.INFO)

st.set_page_config(page_title="Tanger Med | AIS", layout="wide")
api_url = os.getenv("API_URL", "http://localhost:8080/api").rstrip("/")
st.markdown(
    """
    <style>
      :root { --tm-navy: #062b45; --tm-blue: #087eaa; --tm-cyan: #20c4d8; --tm-gold: #f2a900; }
      .stApp { background: linear-gradient(180deg, #edf7fa 0%, #f7fafb 250px, #f7fafb 100%); }
      [data-testid="stHeader"] { background: rgba(237,247,250,.88); }
      .tm-hero { padding: 1.5rem 1.8rem; border-radius: 18px; color: white;
        background: linear-gradient(115deg, #062b45 0%, #075a7a 68%, #087eaa 100%);
        box-shadow: 0 12px 28px rgba(6,43,69,.16); margin: .5rem 0 1.2rem; }
      .tm-kicker { color: #75e4eb; font-size: .76rem; font-weight: 800; letter-spacing: .16em; }
      .tm-hero h1 { margin: .35rem 0 .2rem; color: white; font-size: 2rem; }
      .tm-hero p { margin: 0; color: #d7edf3; }
      div[data-testid="stMetric"] { background: white; border: 1px solid #dce9ee;
        border-radius: 14px; padding: 1rem 1.1rem; box-shadow: 0 4px 14px rgba(6,43,69,.05); }
      div[data-testid="stMetricLabel"] p { color: #527083; font-weight: 650; }
      div[data-testid="stMetricValue"] { color: #062b45; }
      h2, h3 { color: #062b45; }
      section[data-testid="stSidebar"] { background: #f0f7f9; border-right: 1px solid #dce9ee; }
      .tm-period { color: #527083; font-size: .9rem; margin: -.5rem 0 1rem; }
    </style>
    <div class="tm-hero">
      <div class="tm-kicker">TANGER MED · DATA INTELLIGENCE</div>
      <h1>Observatoire du trafic maritime</h1>
      <p>Indicateurs AIS et activité des navires selon la période sélectionnée</p>
    </div>
    """,
    unsafe_allow_html=True,
)
log.info("[DASHBOARD][STARTED] page rendering api_url=%s", api_url)

try:
    availability_response = requests.get(f"{api_url}/stats/availability", timeout=10)
    availability_response.raise_for_status()
    availability = availability_response.json()
    available_start = availability.get("start_date")
    available_end = availability.get("end_date")

    if not available_start or not available_end:
        st.info("Aucune donnée Gold n’est encore disponible. Lancez le pipeline AIS pour alimenter le tableau de bord.")
    else:
        min_date = date.fromisoformat(available_start)
        max_date = date.fromisoformat(available_end)
        with st.sidebar:
            st.markdown("### Période d’analyse")
            st.caption(f"Données disponibles du {min_date:%d/%m/%Y} au {max_date:%d/%m/%Y}")
            selected_period = st.date_input(
                "Dates de début et de fin",
                value=(min_date, max_date),
                min_value=min_date,
                max_value=max_date,
                format="DD/MM/YYYY",
            )

        if isinstance(selected_period, tuple) and len(selected_period) == 2:
            start_date, end_date = selected_period
        elif isinstance(selected_period, date):
            start_date = end_date = selected_period
        else:
            st.info("Sélectionnez une date de début et une date de fin.")
            st.stop()

        if start_date > end_date:
            st.warning("La date de début doit précéder la date de fin.")
            st.stop()

        log.info("[DASHBOARD_API][STARTED] stats range=%s..%s", start_date, end_date)
        response = requests.get(
            f"{api_url}/stats/range",
            params={"start_date": start_date.isoformat(), "end_date": end_date.isoformat()},
            timeout=30,
        )
        response.raise_for_status()
        stats = response.json()
    log.info(
        "[DASHBOARD_API][SUCCESS] points_per_vessel=%s",
        len(stats.get("points_per_vessel", [])) if available_start and available_end else 0,
    )
    if available_start and available_end:
        st.markdown(
            f'<div class="tm-period">Période affichée : <b>{start_date:%d/%m/%Y}</b> → '
            f'<b>{end_date:%d/%m/%Y}</b></div>',
            unsafe_allow_html=True,
        )
        a, b, c = st.columns(3)
        a.metric("⭐ Temps à quai", f"{stats['total_quay_hours']} h")
        b.metric("⭐ Temps en mouvement", f"{stats['total_moving_hours']} h")
        valid_pct = stats["valid_data_percentage"]
        c.metric("⭐ Données valides", f"{valid_pct} %" if valid_pct is not None else "N/D")
        if not stats["data_quality_available"]:
            st.caption("La qualité par date sera disponible après une nouvelle exécution du pipeline pour cette période.")
        busiest_day = stats["most_active_day"]
        if busiest_day:
            busiest_date = date.fromisoformat(busiest_day["date"])
            st.metric(
                "Jour le plus actif",
                f"{busiest_date:%d/%m/%Y}",
                delta=f"{busiest_day['points']:,} positions AIS",
            )
        st.subheader("⭐ Top 5 des distances parcourues")
        st.dataframe(stats["top_5_distance_km"], use_container_width=True)
        st.subheader("Top 5 des navires ayant passé le plus de temps à quai")
        st.dataframe(stats["top_5_quay_hours"], use_container_width=True)
        st.subheader("⭐ Points par navire")
        st.dataframe(stats["points_per_vessel"], use_container_width=True)
except requests.RequestException as exc:
    log.exception("[DASHBOARD_API][FAILED] reason=%s", exc)
    st.error(f"API indisponible : {exc}")
