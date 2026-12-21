# Pipeline d'imagerie satellite agricole (Groupe 20)

Suivi de la croissance du riz par NDVI (Sentinel-2) sur 7 parcelles d'Isla Mayor (Séville), d'avril à octobre 2026.

## Architecture
STAC (Earth Search) → téléchargement incrémental → NDVI par parcelle avec Dask → contrôle qualité
→ DuckDB spatial (analytique) + PostGIS (parcelles + métadonnées STAC en JSONB)
→ alertes automatiques → carte interactive Leafmap. Le tout est orchestré par Prefect.

## Lancer le projet
    conda create -n satellite python=3.11 && conda activate satellite
    pip install -r requirements.txt
    docker run -d --name postgis -e POSTGRES_PASSWORD=postgres -p 5432:5432 imresamu/postgis:16-3.4
    python src/flow.py            # une exécution
    python src/flow.py --serve    # planification quotidienne à 6 h

## Résultats
- 33 images Sentinel-2 (< 10 % de nuages), 226 mesures NDVI
- Cycle du riz visible : inondation (mai-juin), croissance, pic en août, récolte (septembre-octobre)
- Alerte sur P3 : croissance en retard de 17 jours et NDVI max plus faible (semis tardif)
- Carte `carte_finale.html` : NDVI par mois, courbe par parcelle au clic, parcelles en alerte entourées en rouge

## Structure
- `src/flow.py` : pipeline Prefect (8 tâches)
- `notebooks/exploration.ipynb` : exploration, visualisations, calcul distribué avec Dask
- `data/parcelles.geojson` : contours des parcelles (les autres données sont regénérées par le pipeline)