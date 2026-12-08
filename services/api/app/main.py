from fastapi import FastAPI, HTTPException, Query

from app.db import connect

app = FastAPI(title="Tanger Med AIS API", version="1.0.0", root_path="/api")


@app.get("/health")
def health():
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
    with connect() as db, db.cursor() as cur:
        cur.execute("SELECT summary FROM pipeline_runs WHERE status='success' ORDER BY started_at DESC LIMIT 1")
        row = cur.fetchone()
    return row["summary"] if row else {"message": "Aucun calcul disponible. Lancez ais-pipeline ingest."}


@app.get("/stats/vessels")
def vessel_stats(limit: int = Query(100, ge=1, le=1000)):
    with connect() as db, db.cursor() as cur:
        cur.execute("""SELECT v.mmsi,v.vessel_name,sum(s.point_count) point_count,
          sum(s.distance_km) distance_km,sum(s.quay_seconds) quay_seconds,sum(s.moving_seconds) moving_seconds
          FROM dim_vessel v JOIN vessel_daily_stats s USING(mmsi) GROUP BY v.mmsi,v.vessel_name
          ORDER BY distance_km DESC LIMIT %s""", (limit,))
        return cur.fetchall()
