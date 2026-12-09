import logging
from datetime import date

from fastapi import FastAPI, HTTPException, Query

from app.db import connect

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s service=api %(name)s %(message)s",
)
log = logging.getLogger("ais_api")
log.setLevel(logging.INFO)
app = FastAPI(title="Tanger Med AIS API", version="1.0.0", root_path="/api")


@app.on_event("startup")
def log_startup():
    log.info("[API][STARTED] FastAPI est démarrée")


@app.get("/health")
def health():
    log.info("[API_HEALTH][SUCCESS] requête health traitée")
    return {"status": "ok"}


@app.get("/vessels")
def vessels(limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT mmsi,vessel_name,imo FROM dim_vessel ORDER BY mmsi LIMIT %s OFFSET %s", (limit, offset))
        return cur.fetchall()


@app.get("/vessels/{mmsi}/positions")
def positions(mmsi: int, limit: int = Query(1000, ge=1, le=10000)):
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT base_date_time,longitude,latitude,sog,cog,status FROM fact_position WHERE mmsi=%s ORDER BY base_date_time DESC LIMIT %s", (mmsi, limit))
        rows = cur.fetchall()
    if not rows:
        raise HTTPException(status_code=404, detail="Navire ou positions introuvables")
    return rows


@app.get("/stats")
def stats():
    log.info("[API_STATS][STARTED] lecture des KPI Gold")
    try:
        with connect() as db, db.cursor() as cur:
            cur.execute("SELECT summary FROM pipeline_runs WHERE status='success' ORDER BY started_at DESC LIMIT 1")
            row = cur.fetchone()
    except Exception:
        log.exception("[API_STATS][FAILED] lecture des KPI Gold")
        raise
    log.info("[API_STATS][SUCCESS] summary_found=%s", row is not None)
    return row["summary"] if row else {"message": "Aucun calcul disponible. Lancez ais-pipeline ingest."}


@app.get("/stats/availability")
def stats_availability():
    """Return the date range currently available in the Gold daily aggregates."""
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT min(event_date) start_date, max(event_date) end_date FROM vessel_daily_stats")
        row = cur.fetchone()
    return row or {"start_date": None, "end_date": None}


@app.get("/stats/range")
def stats_for_range(start_date: date, end_date: date):
    """Compute dashboard KPIs from Gold aggregates for the selected event dates."""
    if start_date > end_date:
        raise HTTPException(status_code=400, detail="start_date doit être antérieure ou égale à end_date")

    log.info("[API_STATS_RANGE][STARTED] start_date=%s end_date=%s", start_date, end_date)
    with connect() as db, db.cursor() as cur:
        cur.execute(
            """SELECT s.mmsi, v.vessel_name, sum(s.point_count) point_count,
                      sum(s.distance_km) distance_km,
                      sum(s.quay_seconds) quay_seconds,
                      sum(s.moving_seconds) moving_seconds
               FROM vessel_daily_stats s JOIN dim_vessel v USING (mmsi)
               WHERE s.event_date BETWEEN %s AND %s
               GROUP BY s.mmsi, v.vessel_name
               ORDER BY point_count DESC""",
            (start_date, end_date),
        )
        vessels = cur.fetchall()
        cur.execute(
            """SELECT coalesce(sum(rows_read), 0) rows_read,
                      coalesce(sum(valid_rows), 0) valid_rows
               FROM data_quality_report
               WHERE report_date BETWEEN %s AND %s""",
            (start_date, end_date),
        )
        quality = cur.fetchone()
        cur.execute(
            """SELECT s.mmsi, v.vessel_name, sum(s.quay_seconds) quay_seconds
               FROM vessel_daily_stats s JOIN dim_vessel v USING (mmsi)
               WHERE s.event_date BETWEEN %s AND %s
               GROUP BY s.mmsi, v.vessel_name
               HAVING sum(s.quay_seconds) > 0
               ORDER BY quay_seconds DESC
               LIMIT 5""",
            (start_date, end_date),
        )
        top_quay = cur.fetchall()
        cur.execute(
            """SELECT event_date, sum(point_count) point_count
               FROM vessel_daily_stats
               WHERE event_date BETWEEN %s AND %s
               GROUP BY event_date
               ORDER BY point_count DESC, event_date ASC
               LIMIT 1""",
            (start_date, end_date),
        )
        busiest_day = cur.fetchone()

    rows_read = int(quality["rows_read"] or 0)
    valid_rows = int(quality["valid_rows"] or 0)
    result = {
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "total_quay_hours": round(sum(v["quay_seconds"] for v in vessels) / 3600, 2),
        "total_moving_hours": round(sum(v["moving_seconds"] for v in vessels) / 3600, 2),
        "valid_data_percentage": round(100 * valid_rows / rows_read, 2) if rows_read else None,
        "data_quality_available": rows_read > 0,
        "data_quality": {"rows_read": rows_read, "valid_rows": valid_rows},
        "top_5_distance_km": [
            {"mmsi": v["mmsi"], "vessel_name": v["vessel_name"], "distance_km": round(float(v["distance_km"]), 2)}
            for v in sorted(vessels, key=lambda v: v["distance_km"], reverse=True)[:5]
        ],
        "top_5_quay_hours": [
            {
                "mmsi": v["mmsi"],
                "vessel_name": v["vessel_name"],
                "quay_hours": round(v["quay_seconds"] / 3600, 2),
            }
            for v in top_quay
        ],
        "most_active_day": (
            {
                "date": busiest_day["event_date"].isoformat(),
                "points": busiest_day["point_count"],
            }
            if busiest_day
            else None
        ),
        "points_per_vessel": [
            {"mmsi": v["mmsi"], "vessel_name": v["vessel_name"], "points": v["point_count"]}
            for v in vessels
        ],
    }
    log.info(
        "[API_STATS_RANGE][SUCCESS] vessels=%s rows_read=%s valid_rows=%s",
        len(vessels), rows_read, valid_rows,
    )
    return result


@app.get("/stats/vessels")
def vessel_stats(limit: int = Query(100, ge=1, le=1000)):
    with connect() as db, db.cursor() as cur:
        cur.execute("""SELECT v.mmsi,v.vessel_name,sum(s.point_count) point_count,
          sum(s.distance_km) distance_km,sum(s.quay_seconds) quay_seconds,sum(s.moving_seconds) moving_seconds
          FROM dim_vessel v JOIN vessel_daily_stats s USING(mmsi) GROUP BY v.mmsi,v.vessel_name
          ORDER BY distance_km DESC LIMIT %s""", (limit,))
        return cur.fetchall()
