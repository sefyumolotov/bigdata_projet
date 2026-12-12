"""Etape 2 - BRONZE : le CSV brut du S3 est charge tel quel (tout en texte) dans une table Iceberg."""
from pyspark.sql import functions as F

from common import RAW_PATH, banner, get_spark, timed

COLS = [
    "periode", "service", "gare_depart", "gare_arrivee", "duree_moyenne_min",
    "nb_circulations_prevues", "nb_trains_annules", "commentaire_annulations",
    "nb_retard_depart", "retard_moyen_retardes_depart", "retard_moyen_tous_depart",
    "commentaire_retards_depart", "nb_retard_arrivee", "retard_moyen_retardes_arrivee",
    "retard_moyen_tous_arrivee", "commentaire_retards_arrivee", "nb_retard_15min",
    "retard_moyen_15min", "nb_retard_30min", "nb_retard_60min", "pct_cause_externe",
    "pct_cause_infrastructure", "pct_cause_gestion_trafic", "pct_cause_materiel_roulant",
    "pct_cause_gestion_gare", "pct_cause_voyageurs",
]

banner("02 BRONZE : CSV raw (S3) -> lake.bronze.tgv_regularite (Iceberg)")
spark = get_spark("02_bronze")

with timed("lecture CSV + ecriture bronze"):
    raw = (spark.read.option("header", True).option("sep", ";")
           .option("multiLine", True).option("quote", '"').option("escape", '"')
           .csv(RAW_PATH))
    assert len(raw.columns) == len(COLS), f"schema inattendu : {len(raw.columns)} colonnes"
    bronze = (raw.toDF(*COLS)
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source", F.lit(RAW_PATH)))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
    bronze.writeTo("lake.bronze.tgv_regularite").createOrReplace()

n = spark.table("lake.bronze.tgv_regularite").count()
print(f"lignes bronze : {n}")
spark.sql("SELECT periode, service, gare_depart, gare_arrivee, nb_circulations_prevues, "
          "nb_retard_arrivee FROM lake.bronze.tgv_regularite LIMIT 5").show(truncate=False)
spark.sql("SELECT snapshot_id, committed_at, operation FROM lake.bronze.tgv_regularite.snapshots"
          ).show(truncate=False)
spark.stop()
