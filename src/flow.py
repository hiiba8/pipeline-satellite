import json, os
import numpy as np, pandas as pd, xarray as xr, geopandas as gpd
import duckdb, psycopg2
from affine import Affine
from rasterio.features import geometry_mask
from pystac_client import Client
from odc.stac import load, configure_rio
from prefect import flow, task

BASE = os.path.join(os.path.dirname(__file__), "..", "data")
BBOX = [-6.18, 37.05, -6.12, 37.10]


@task(retries=3, retry_delay_seconds=30)
def collecter(bbox, periode):
    cat = Client.open("https://earth-search.aws.element84.com/v1")
    items = cat.search(collections=["sentinel-2-l2a"], bbox=bbox, datetime=periode,
                       query={"eo:cloud_cover": {"lt": 10}}).item_collection()
    items = [i for i in items if "_29SQB_" in i.id]
    print(f"{len(items)} images trouvées")
    return items


@task(retries=2, retry_delay_seconds=60)
def telecharger(items, bbox):
    fichier = f"{BASE}/sentinel2_zone.nc"
    if os.path.exists(fichier):
        print("Données déjà en cache")
        return fichier
    configure_rio(cloud_defaults=True, GDAL_HTTP_MAX_RETRY="5", GDAL_HTTP_RETRY_DELAY="3")
    ds = load(items, bands=["red", "nir", "scl"], bbox=bbox, crs="EPSG:32629",
              resolution=10, groupby="solar_day", chunks={"x": 512, "y": 512},
              fail_on_error=False).compute()
    ds = ds.drop_vars("spatial_ref", errors="ignore")
    ds["time"] = ds.time.dt.floor("s"); ds.time.encoding = {}
    ds.to_netcdf(fichier, encoding={"time": {"units": "seconds since 2026-01-01"}})
    return fichier


@task
def ndvi_par_parcelle(fichier_nc):
    ds = xr.open_dataset(fichier_nc)
    parc = gpd.read_file(f"{BASE}/parcelles.geojson").to_crs("EPSG:32629")
    parc["geometry"] = parc.geometry.buffer(-10)
    valid = ds.scl.isin([4, 5, 6, 7]) & (ds.red > 0) & (ds.nir > 0)
    red, nir = ds.red * 0.0001, ds.nir * 0.0001
    ndvi = ((nir - red) / (nir + red)).where(valid & ((nir + red) > 0.01)).clip(-1, 1)
    res = float(ds.x[1] - ds.x[0])
    tr = Affine(res, 0, float(ds.x[0]) - res/2, 0, -res, float(ds.y[0]) + res/2)
    lignes = []
    for _, p in parc.iterrows():
        m = geometry_mask([p.geometry], out_shape=(ds.sizes["y"], ds.sizes["x"]),
                          transform=tr, invert=True)
        for t in ds.time.values:
            v = ndvi.sel(time=t).values[m]; ok = np.isfinite(v)
            lignes.append({"parcelle_id": p["parcelle_id"], "date": pd.Timestamp(t).normalize(),
                           "ndvi_moyen": float(np.nanmean(v)) if ok.any() else np.nan,
                           "ndvi_std": float(np.nanstd(v)) if ok.any() else np.nan,
                           "part_valide": float(ok.mean())})
    df = pd.DataFrame(lignes)
    df = df[df.part_valide >= 0.6]
    df.to_parquet(f"{BASE}/ndvi_parcelle.parquet", index=False)
    print(f"{len(df)} mesures NDVI")
    return f"{BASE}/ndvi_parcelle.parquet"


@task
def stocker_duckdb(parquet):
    con = duckdb.connect(f"{BASE}/pipeline.duckdb")
    con.sql("INSTALL spatial; LOAD spatial;")
    con.sql("""CREATE TABLE IF NOT EXISTS ndvi_parcelle (parcelle_id VARCHAR, date DATE,
               ndvi_moyen DOUBLE, ndvi_std DOUBLE, part_valide DOUBLE,
               PRIMARY KEY (parcelle_id, date))""")
    con.sql(f"INSERT OR REPLACE INTO ndvi_parcelle SELECT * FROM '{parquet}'")
    n = con.execute("SELECT COUNT(*) FROM ndvi_parcelle").fetchone()[0]
    con.close()
    print(f"DuckDB : {n} lignes")


@task(retries=3, retry_delay_seconds=10)
def stocker_postgis(items):
    conn = psycopg2.connect(host="localhost", user="postgres", password="postgres", dbname="postgres")
    conn.autocommit = True; cur = conn.cursor()
    cur.execute("CREATE EXTENSION IF NOT EXISTS postgis;")
    cur.execute("""CREATE TABLE IF NOT EXISTS stac_items (id TEXT PRIMARY KEY, datetime TIMESTAMPTZ,
                   tuile TEXT, properties JSONB, footprint geometry(Geometry, 4326))""")
    for it in items:
        cur.execute("""INSERT INTO stac_items VALUES (%s,%s,%s,%s,ST_GeomFromGeoJSON(%s))
                       ON CONFLICT (id) DO NOTHING""",
                    (it.id, it.datetime, "29SQB", json.dumps(it.properties, default=str),
                     json.dumps(it.geometry)))
    conn.close()
    print(f"PostGIS : {len(items)} items STAC")


@flow(name="pipeline-satellite-riz", log_prints=True)
def pipeline(bbox=BBOX, periode="2026-04-01/2026-10-31"):
    items = collecter(bbox, periode)
    fichier = telecharger(items, bbox)
    parquet = ndvi_par_parcelle(fichier)
    stocker_duckdb(parquet)
    stocker_postgis(items)


if __name__ == "__main__":
    pipeline()