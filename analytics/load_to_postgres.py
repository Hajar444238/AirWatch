
from pathlib import Path
import pandas as pd
from sqlalchemy import create_engine, text

# Chemin des fichiers Parquet
BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "outputs" / "prepared_data"

# Connexion à PostgreSQL
DATABASE_URL = "postgresql+psycopg2://airwatch:airwatch@localhost:5432/airwatch"
engine = create_engine(DATABASE_URL)

# Vérifier la connexion
with engine.connect() as connection:
    print("Connexion PostgreSQL réussie !")
    print(connection.execute(text("SELECT current_database()")).scalar())

# Fichiers à importer
files = {
    "observations_clean": DATA_DIR / "observations_clean.parquet",
    "pm25_features": DATA_DIR / "pm25_features.parquet"
}

# Importer chaque fichier dans sa table
for table_name, file_path in files.items():
    print(f"\nLecture de {file_path.name}...")
    df = pd.read_parquet(file_path)

    print(f"Nombre de lignes : {len(df)}")
    print(f"Importation dans la table {table_name}...")

    df.to_sql(
        name=table_name,
        con=engine,
        if_exists="replace",
        index=False,
        chunksize=2000
    )

    print(f"Importation terminée : {table_name}")

print("\nToutes les données ont été importées avec succès !")
