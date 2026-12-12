"""Etape 3 - SILVER : typage, normalisation et regles de qualite. Chaque regle est comptee."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import banner, get_spark, timed

INT_COLS = ["duree_moyenne_min", "nb_circulations_prevues", "nb_trains_annules", "nb_retard_depart",
            "nb_retard_arrivee", "nb_retard_15min", "nb_retard_30min", "nb_retard_60min"]
DBL_COLS = ["retard_moyen_retardes_depart", "retard_moyen_tous_depart",
            "retard_moyen_retardes_arrivee", "retard_moyen_tous_arrivee", "retard_moyen_15min",
            "pct_cause_externe", "pct_cause_infrastructure", "pct_cause_gestion_trafic",
            "pct_cause_materiel_roulant", "pct_cause_gestion_gare", "pct_cause_voyageurs"]
PCT_COLS = [c for c in DBL_COLS if c.startswith("pct_")]
KEY = ["periode", "service", "gare_depart", "gare_arrivee"]

banner("03 SILVER : lake.bronze.tgv_regularite -> lake.silver.tgv_liaisons")
spark = get_spark("03_silver")

with timed("nettoyage + ecriture silver"):
    df = spark.table("lake.bronze.tgv_regularite")
    for c in INT_COLS:
        df = df.withColumn(c, F.col(c).cast("double").cast("int"))
    for c in DBL_COLS:
        df = df.withColumn(c, F.col(c).cast("double"))
    df = (df.withColumn("gare_depart", F.upper(F.trim("gare_depart")))
            .withColumn("gare_arrivee", F.upper(F.trim("gare_arrivee")))
            .withColumn("service", F.trim("service")))

    gare_ko = lambda c: F.col(c).isNull() | ~F.col(c).rlike("[A-Z]")
    somme_pct = sum(F.coalesce(F.col(c), F.lit(0.0)) for c in PCT_COLS)
    causes_vides = F.lit(True)
    for c in PCT_COLS:
        causes_vides = causes_vides & F.col(c).isNull()
    rang_doublon = F.row_number().over(
        Window.partitionBy(*KEY).orderBy(F.col("nb_circulations_prevues").desc_nulls_last(),
                                         F.col("nb_retard_arrivee").desc_nulls_last()))

    df = (df
          .withColumn("q_periode_invalide", ~F.coalesce(F.col("periode").rlike(r"^\d{4}-\d{2}$"), F.lit(False)))
          .withColumn("q_gare_invalide", gare_ko("gare_depart") | gare_ko("gare_arrivee"))
          .withColumn("q_circulations_nulles",
                      F.col("nb_circulations_prevues").isNull() | (F.col("nb_circulations_prevues") <= 0))
          .withColumn("q_annules_sup_prevus",
                      F.coalesce(F.col("nb_trains_annules") > F.col("nb_circulations_prevues"), F.lit(False)))
          .withColumn("q_retards_sup_circules",
                      F.coalesce(F.col("nb_retard_arrivee") >
                                 F.col("nb_circulations_prevues") - F.coalesce(F.col("nb_trains_annules"), F.lit(0)),
                                 F.lit(False)))
          .withColumn("q_doublon", rang_doublon > 1)
          .withColumn("q_causes_absentes", causes_vides)
          .withColumn("q_causes_somme_ko", ~causes_vides & ((somme_pct < 99) | (somme_pct > 101)))
          .withColumn("q_retard_moyen_negatif", F.coalesce(F.col("retard_moyen_tous_arrivee") < 0, F.lit(False)))
          ).cache()

    REJETS = ["q_periode_invalide", "q_gare_invalide", "q_circulations_nulles",
              "q_annules_sup_prevus", "q_retards_sup_circules", "q_doublon"]
    SIGNALES = ["q_causes_absentes", "q_causes_somme_ko", "q_retard_moyen_negatif"]
    DESC = {
        "q_periode_invalide": "periode absente ou pas au format AAAA-MM",
        "q_gare_invalide": "gare de depart/arrivee vide ou sans lettre (ex. '0')",
        "q_circulations_nulles": "nombre de circulations prevues nul ou absent",
        "q_annules_sup_prevus": "plus de trains annules que de trains prevus",
        "q_retards_sup_circules": "plus de retards a l'arrivee que de trains ayant circule",
        "q_doublon": "doublon sur (periode, service, depart, arrivee)",
        "q_causes_absentes": "aucune cause de retard renseignee",
        "q_causes_somme_ko": "somme des 6 causes hors de [99 ; 101] %",
        "q_retard_moyen_negatif": "retard moyen a l'arrivee negatif (trains en avance)",
    }
    total = df.count()
    counts = df.agg(*[F.sum(F.col(c).cast("int")).alias(c) for c in REJETS + SIGNALES]).first().asDict()
    rejet = F.lit(False)
    for c in REJETS:
        rejet = rejet | F.col(c)

    silver = (df.filter(~rejet)
              .withColumn("annee", F.substring("periode", 1, 4).cast("int"))
              .withColumn("mois", F.substring("periode", 6, 2).cast("int"))
              .withColumn("nb_trains_annules", F.coalesce(F.col("nb_trains_annules"), F.lit(0)))
              .withColumn("nb_retard_arrivee", F.coalesce(F.col("nb_retard_arrivee"), F.lit(0)))
              .withColumn("nb_circules", F.col("nb_circulations_prevues") - F.col("nb_trains_annules"))
              .withColumn("liaison", F.concat_ws(" -> ", "gare_depart", "gare_arrivee"))
              .withColumn("causes_renseignees", ~F.col("q_causes_absentes") & ~F.col("q_causes_somme_ko"))
              .drop(*REJETS, "q_causes_absentes", "q_causes_somme_ko", "q_retard_moyen_negatif",
                    "commentaire_annulations", "commentaire_retards_depart",
                    "commentaire_retards_arrivee", "_source"))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    silver.sortWithinPartitions("annee", "periode").writeTo("lake.silver.tgv_liaisons") \
        .partitionedBy("annee").createOrReplace()

    rows = [(c, DESC[c], "rejet" if c in REJETS else "signalement", int(counts[c] or 0))
            for c in REJETS + SIGNALES]
    n_silver = spark.table("lake.silver.tgv_liaisons").count()
    rows += [("total_bronze", "lignes lues", "-", total),
             ("total_silver", "lignes conservees", "-", n_silver)]
    spark.createDataFrame(rows, "regle string, description string, action string, nb_lignes long") \
        .writeTo("lake.silver.rapport_qualite").createOrReplace()

print("--- rapport qualite (lake.silver.rapport_qualite) ---")
spark.table("lake.silver.rapport_qualite").select("regle", "action", "nb_lignes").show(truncate=False)
print("--- exemples reels de lignes rejetees ---")
(df.filter(rejet).select("periode", "gare_depart", "gare_arrivee",
                         F.col("nb_circulations_prevues").alias("prevus"),
                         F.col("nb_trains_annules").alias("annules"),
                         F.col("nb_retard_arrivee").alias("retard_arr"))
   .orderBy("periode", "gare_depart").show(6, truncate=False))
print("--- repartition des rejets par periode ---")
df.filter(rejet).groupBy("periode").count().orderBy(F.desc("count")).show(5)
print("--- partitions silver ---")
spark.sql("SELECT partition.annee, record_count, file_count FROM lake.silver.tgv_liaisons.partitions "
          "ORDER BY 1").show(20)
spark.stop()
