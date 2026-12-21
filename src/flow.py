"""Pipeline d'imagerie satellite agricole (Groupe 20).

STAC -> Dask -> NDVI par parcelle -> DuckDB + PostGIS -> alertes -> carte Leafmap, orchestré par Prefect.
Lancer une fois :        python src/flow.py
Planifier chaque jour :  python src/flow.py --serve
"""
import glob, json, os, sys

import dask
import numpy as np
import pandas as pd
import xarray as xr
import geopandas as gpd
import duckdb
import psycopg2
import folium
import branca.colormap as bcm
import leafmap.foliumap as leafmap
from affine import Affine
from rasterio.features import geometry_mask
from pystac_client import Client
from odc.stac import load, configure_rio
from prefect import flow, task

RACINE = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DATA = os.path.join(RACINE, "data")
CACHE = os.path.join(DATA, "cache")
BBOX = [-6.18, 37.05, -6.12, 37.10]
CRS = "EPSG:32629"
PG = dict(host=os.getenv("PG_HOST", "localhost"), port=int(os.getenv("PG_PORT", 5432)),
          user=os.getenv("PG_USER", "postgres"), password=os.getenv("PG_PASSWORD", "postgres"),
          dbname=os.getenv("PG_DB", "postgres"))


# ---------------------------------------------------------------- 1. Collecte
@task(retries=3, retry_delay_seconds=30)
def collecter(bbox, periode):
    cat = Client.open("https://earth-search.aws.element84.com/v1")
    items = cat.search(collections=["sentinel-2-l2a"], bbox=bbox, datetime=periode,
                       query={"eo:cloud_cover": {"lt": 10}}).item_collection()
    items = [i for i in items if "_29SQB_" in i.id]      # une seule tuile : pas de doublons
    print(f"{len(items)} images trouvées sur la tuile 29SQB")
    return items


# ---------------------------------------------- 2. Téléchargement incrémental
@task(retries=2, retry_delay_seconds=60)
def telecharger(items, bbox):
    """Ne télécharge que les dates absentes du cache (une date = un fichier)."""
    os.makedirs(CACHE, exist_ok=True)
    deja = {os.path.basename(f)[:10] for f in glob.glob(f"{CACHE}/*.nc")}
    manquants = [i for i in items if i.datetime.strftime("%Y-%m-%d") not in deja]
    print(f"{len(deja)} dates en cache, {len(manquants)} à télécharger")
    if manquants:
        configure_rio(cloud_defaults=True, GDAL_HTTP_MAX_RETRY="5", GDAL_HTTP_RETRY_DELAY="3")
        ds = load(manquants, bands=["red", "nir", "scl"], bbox=bbox, crs=CRS, resolution=10,
                  groupby="solar_day", chunks={"x": 512, "y": 512}, fail_on_error=False)
        ds = ds.compute().drop_vars("spatial_ref", errors="ignore")   # Dask télécharge en parallèle
        ds["time"] = ds.time.dt.floor("s")
        ds.time.encoding = {}
        for t in ds.time.values:
            jour = pd.Timestamp(t).strftime("%Y-%m-%d")
            ds.sel(time=[t]).to_netcdf(f"{CACHE}/{jour}.nc",
                                       encoding={"time": {"units": "seconds since 2026-01-01"}})
    return sorted(glob.glob(f"{CACHE}/*.nc"))


# ------------------------------------------------- 3. NDVI par parcelle (Dask)
@task
def ndvi_par_parcelle(fichiers):
    ds = xr.open_mfdataset(fichiers, combine="nested", concat_dim="time",
                           chunks={"time": 1})                       # tableaux Dask paresseux
    parc = gpd.read_file(f"{DATA}/parcelles.geojson").to_crs(CRS)
    parc["geometry"] = parc.geometry.buffer(-10)                     # on retire 10 m de bord

    valid = ds.scl.isin([4, 5, 6, 7]) & (ds.red > 0) & (ds.nir > 0)  # masque nuages / no data
    red, nir = ds.red * 0.0001, ds.nir * 0.0001                      # offset déjà appliqué par Earth Search
    ndvi = ((nir - red) / (nir + red)).where(valid & ((nir + red) > 0.01)).clip(-1, 1)

    res = float(ds.x[1] - ds.x[0])
    tr = Affine(res, 0, float(ds.x[0]) - res / 2, 0, -res, float(ds.y[0]) + res / 2)

    calculs = []
    for _, p in parc.iterrows():
        m = xr.DataArray(geometry_mask([p.geometry], out_shape=(ds.sizes["y"], ds.sizes["x"]),
                                       transform=tr, invert=True), dims=("y", "x"))
        v = ndvi.where(m)
        calculs.append((p["parcelle_id"], v.mean(["x", "y"]), v.std(["x", "y"]),
                        v.notnull().sum(["x", "y"]) / int(m.sum())))

    # Dask calcule toutes les parcelles et toutes les dates en parallèle
    resultats = dask.compute(*[(moy, std, part) for _, moy, std, part in calculs])

    lignes = []
    for (pid, *_), (moy, std, part) in zip(calculs, resultats):
        for i, t in enumerate(ds.time.values):
            lignes.append({"parcelle_id": pid, "date": pd.Timestamp(t).normalize(),
                           "ndvi_moyen": float(moy[i]), "ndvi_std": float(std[i]),
                           "part_valide": float(part[i])})
    df = pd.DataFrame(lignes)
    df = df[df.part_valide >= 0.6].reset_index(drop=True)            # dates trop nuageuses écartées
    df.to_parquet(f"{DATA}/ndvi_parcelle.parquet", index=False)
    print(f"{len(df)} mesures NDVI ({df.parcelle_id.nunique()} parcelles, {df.date.nunique()} dates)")
    return df


# ----------------------------------------------------- 4. Contrôle qualité
@task
def controle_qualite(df):
    erreurs = []
    if df.empty:
        erreurs.append("aucune mesure NDVI")
    if not df.ndvi_moyen.between(-1, 1).all():
        erreurs.append("NDVI hors de [-1, 1]")
    if df.ndvi_moyen.isna().any():
        erreurs.append("NDVI manquant")
    attendues = set(gpd.read_file(f"{DATA}/parcelles.geojson").parcelle_id)
    absentes = attendues - set(df.parcelle_id)
    if absentes:
        erreurs.append(f"parcelles sans mesure : {sorted(absentes)}")
    if erreurs:
        raise ValueError("Contrôle qualité échoué : " + " ; ".join(erreurs))
    print("Contrôle qualité OK")


# --------------------------------------------------------- 5. DuckDB spatial
@task
def stocker_duckdb():
    with duckdb.connect(f"{DATA}/pipeline.duckdb") as con:
        con.execute("INSTALL spatial; LOAD spatial;")
        con.execute(f"""CREATE OR REPLACE TABLE parcelles AS
            SELECT parcelle_id, geom,
                   ST_Area(ST_Transform(geom, 'EPSG:4326', '{CRS}', always_xy := true)) / 10000 AS surface_ha
            FROM ST_Read('{DATA}/parcelles.geojson')""")
        con.execute("""CREATE TABLE IF NOT EXISTS ndvi_parcelle (
            parcelle_id VARCHAR, date DATE, ndvi_moyen DOUBLE, ndvi_std DOUBLE, part_valide DOUBLE,
            PRIMARY KEY (parcelle_id, date))""")
        con.execute(f"INSERT OR REPLACE INTO ndvi_parcelle SELECT * FROM '{DATA}/ndvi_parcelle.parquet'")
        n = con.execute("SELECT COUNT(*) FROM ndvi_parcelle").fetchone()[0]
    print(f"DuckDB : {n} lignes NDVI")


# ------------------------------------------------------------------ 6. PostGIS
@task(retries=3, retry_delay_seconds=10)
def stocker_postgis(items):
    conn = psycopg2.connect(**PG)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("""
        CREATE EXTENSION IF NOT EXISTS postgis;
        CREATE TABLE IF NOT EXISTS parcelles (
            parcelle_id TEXT PRIMARY KEY, surface_ha DOUBLE PRECISION,
            geom geometry(Polygon, 4326));
        CREATE INDEX IF NOT EXISTS parcelles_geom_idx ON parcelles USING GIST (geom);
        CREATE TABLE IF NOT EXISTS stac_items (
            id TEXT PRIMARY KEY, datetime TIMESTAMPTZ, tuile TEXT,
            properties JSONB, footprint geometry(Geometry, 4326));
        CREATE INDEX IF NOT EXISTS stac_props_idx ON stac_items USING GIN (properties);
    """)
    for _, p in gpd.read_file(f"{DATA}/parcelles.geojson").to_crs(4326).iterrows():
        cur.execute("""INSERT INTO parcelles VALUES
                         (%s, ST_Area(ST_GeomFromText(%s, 4326)::geography) / 10000, ST_GeomFromText(%s, 4326))
                       ON CONFLICT (parcelle_id) DO UPDATE
                         SET geom = EXCLUDED.geom, surface_ha = EXCLUDED.surface_ha""",
                    (p.parcelle_id, p.geometry.wkt, p.geometry.wkt))
    for it in items:
        cur.execute("""INSERT INTO stac_items VALUES (%s, %s, %s, %s, ST_GeomFromGeoJSON(%s))
                       ON CONFLICT (id) DO NOTHING""",
                    (it.id, it.datetime, it.properties.get("s2:mgrs_tile", "29SQB"),
                     json.dumps(it.properties, default=str), json.dumps(it.geometry)))
    conn.close()
    print(f"PostGIS : parcelles + {len(items)} items STAC")


# ------------------------------------------------------- 6 bis. Alertes
@task
def detecter_alertes(df):
    """Compare chaque parcelle aux autres : retard de croissance ou vigueur plus faible."""
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"])
    stats = df.groupby("parcelle_id").agg(ndvi_max=("ndvi_moyen", "max"))
    # date de « montée » : premier jour où le NDVI dépasse 0,5 (le riz couvre le sol)
    stats["date_montee"] = df[df.ndvi_moyen >= 0.5].groupby("parcelle_id").date.min()
    stats = stats.reset_index()

    retard = (stats.date_montee - stats.date_montee.median()).dt.days
    ecart = stats.ndvi_max - stats.ndvi_max.median()
    stats["retard_jours"] = retard
    stats["ecart_ndvi"] = ecart.round(3)

    motifs = []
    for r, e in zip(retard, ecart):
        m = []
        if pd.notna(r) and r >= 14:
            m.append(f"croissance en retard de {int(r)} jours")
        if e <= -0.1:
            m.append(f"NDVI max inférieur de {-e:.2f} à la médiane")
        motifs.append(" ; ".join(m))
    stats["motif"] = motifs
    alertes = stats[stats.motif != ""].reset_index(drop=True)

    with duckdb.connect(f"{DATA}/pipeline.duckdb") as con:
        con.register("alertes_df", alertes)
        con.execute("CREATE OR REPLACE TABLE alertes AS SELECT *, current_date AS date_detection FROM alertes_df")
    for _, a in alertes.iterrows():
        print(f"⚠️ ALERTE {a.parcelle_id} : {a.motif}")
    if alertes.empty:
        print("Aucune alerte")
    return alertes


# ------------------------------------------------------------ 7. Carte Leafmap
def courbe(d, pid):
    """Graphique Vega-Lite de la courbe NDVI d'une parcelle (affiché dans la popup)."""
    valeurs = [{"date": t.strftime("%Y-%m-%d"), "ndvi": round(float(v), 3)}
               for t, v in zip(d.date, d.ndvi_moyen)]
    spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": f"Parcelle {pid} : NDVI avril-octobre 2026",
        "width": 320, "height": 160,
        "data": {"values": valeurs},
        "mark": {"type": "line", "point": True, "color": "#1a9641"},
        "encoding": {
            "x": {"field": "date", "type": "temporal", "title": None},
            "y": {"field": "ndvi", "type": "quantitative", "title": "NDVI",
                  "scale": {"domain": [-0.2, 1]}},
        },
    }
    popup = folium.Popup(max_width=420)
    folium.VegaLite(spec, width=380, height=230).add_to(popup)
    return popup


@task
def carte(df, alertes):
    en_alerte = set(alertes.parcelle_id)
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"])
    parc = gpd.read_file(f"{DATA}/parcelles.geojson").to_crs(4326)
    df["mois"] = df.date.dt.to_period("M")
    dates = (df.groupby(["mois", "date"]).size().reset_index(name="n")
               .sort_values("n").groupby("mois").tail(1).sort_values("date").date)
    series = {pid: d.sort_values("date") for pid, d in df.groupby("parcelle_id")}

    cmap = bcm.LinearColormap(["#a50026", "#fdae61", "#ffffbf", "#a6d96a", "#006837"],
                              vmin=0, vmax=1, caption="NDVI moyen par parcelle")
    m = leafmap.Map(center=[(BBOX[1] + BBOX[3]) / 2, (BBOX[0] + BBOX[2]) / 2], zoom=14)
    m.add_basemap("SATELLITE")

    for i, d in enumerate(dates):
        sub = parc.merge(df[df.date == d][["parcelle_id", "ndvi_moyen"]], on="parcelle_id")
        sub["ndvi_moyen"] = sub.ndvi_moyen.round(3)
        fg = folium.FeatureGroup(name=f"NDVI {d:%d %b %Y}", show=(i == len(dates) // 2))
        for j in range(len(sub)):                    # une forme par parcelle, avec sa courbe
            pid = sub.parcelle_id.iloc[j]
            folium.GeoJson(
                sub.iloc[[j]].to_json(),
                style_function=lambda f: {
                    "fillColor": cmap(max(0, f["properties"]["ndvi_moyen"])),
                    "color": "red" if f["properties"]["parcelle_id"] in en_alerte else "white",
                    "weight": 4 if f["properties"]["parcelle_id"] in en_alerte else 2,
                    "fillOpacity": 0.8},
                tooltip=folium.GeoJsonTooltip(["parcelle_id", "ndvi_moyen"],
                                              aliases=["Parcelle", "NDVI"]),
                popup=courbe(series[pid], pid),
            ).add_to(fg)
        fg.add_to(m)

    cmap.add_to(m)
    folium.LayerControl(collapsed=False).add_to(m)
    sortie = os.path.join(RACINE, "carte_finale.html")
    m.to_html(sortie)
    print(f"Carte exportée : {sortie}")


# -------------------------------------------------------------------- Flow
@flow(name="pipeline-satellite-riz", log_prints=True)
def pipeline(bbox=BBOX, periode="2026-04-01/2026-10-31"):
    items = collecter(bbox, periode)
    fichiers = telecharger(items, bbox)
    df = ndvi_par_parcelle(fichiers)
    controle_qualite(df)
    stocker_duckdb()
    stocker_postgis(items)
    alertes = detecter_alertes(df)
    carte(df, alertes)


if __name__ == "__main__":
    if "--serve" in sys.argv:
        pipeline.serve(name="quotidien", cron="0 6 * * *")   # tous les jours à 6 h
    else:
        pipeline()
