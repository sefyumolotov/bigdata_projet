"""Etape 4 - GOLD : tables analytiques produites en Spark SQL a partir de silver."""
from pathlib import Path

from common import banner, get_spark, timed

banner("04 GOLD : lake.silver.tgv_liaisons -> lake.gold.*")
spark = get_spark("04_gold")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
q_liaisons = (Path(__file__).parent / "gold_liaisons.sql").read_text()

with timed("gold.ponctualite_liaisons (Spark SQL)"):
    spark.sql(f"""
        CREATE OR REPLACE TABLE lake.gold.ponctualite_liaisons USING iceberg AS
        SELECT *, rank() OVER (ORDER BY taux_retard_arrivee_pct DESC, trains_circules DESC) AS rang
        FROM ({q_liaisons}) t
    """)

with timed("gold.ponctualite_annuelle (Spark SQL)"):
    spark.sql("""
        CREATE OR REPLACE TABLE lake.gold.ponctualite_annuelle USING iceberg AS
        SELECT annee, service,
               sum(nb_circules) AS trains_circules,
               sum(nb_retard_arrivee) AS trains_retard_arrivee,
               round(100.0 * sum(nb_retard_arrivee) / sum(nb_circules), 2) AS taux_retard_arrivee_pct,
               round(100.0 * sum(nb_trains_annules) / sum(nb_circulations_prevues), 2) AS taux_annulation_pct
        FROM lake.silver.tgv_liaisons
        GROUP BY annee, service
    """)

with timed("gold.causes_annuelles (Spark SQL)"):
    # parts des causes ponderees par le nombre de trains en retard a l'arrivee
    spark.sql("""
        CREATE OR REPLACE TABLE lake.gold.causes_annuelles USING iceberg AS
        SELECT annee,
               sum(nb_retard_arrivee) AS trains_retard_arrivee,
               round(sum(pct_cause_externe * nb_retard_arrivee) / sum(nb_retard_arrivee), 1) AS externe_pct,
               round(sum(pct_cause_infrastructure * nb_retard_arrivee) / sum(nb_retard_arrivee), 1) AS infrastructure_pct,
               round(sum(pct_cause_gestion_trafic * nb_retard_arrivee) / sum(nb_retard_arrivee), 1) AS gestion_trafic_pct,
               round(sum(pct_cause_materiel_roulant * nb_retard_arrivee) / sum(nb_retard_arrivee), 1) AS materiel_roulant_pct,
               round(sum(pct_cause_gestion_gare * nb_retard_arrivee) / sum(nb_retard_arrivee), 1) AS gestion_gare_pct,
               round(sum(pct_cause_voyageurs * nb_retard_arrivee) / sum(nb_retard_arrivee), 1) AS voyageurs_pct
        FROM lake.silver.tgv_liaisons
        WHERE causes_renseignees AND nb_retard_arrivee > 0
        GROUP BY annee
    """)

print("--- TOP 10 des liaisons les moins ponctuelles a l'arrivee ---")
spark.sql("""SELECT rang, gare_depart, gare_arrivee, trains_circules AS circules,
                    taux_retard_arrivee_pct AS retard_pct, retard_moyen_arrivee_min AS retard_min
             FROM lake.gold.ponctualite_liaisons ORDER BY rang LIMIT 10""").show(truncate=False)
print("--- ponctualite annuelle ---")
spark.sql("""SELECT annee, service, trains_circules AS circules, taux_retard_arrivee_pct AS retard_pct,
                    taux_annulation_pct AS annul_pct
             FROM lake.gold.ponctualite_annuelle ORDER BY annee, service""").show(40, truncate=False)
print("--- causes de retard par annee (%) ---")
spark.sql("""SELECT annee, externe_pct AS externe, infrastructure_pct AS infra, gestion_trafic_pct AS trafic,
                    materiel_roulant_pct AS materiel, gestion_gare_pct AS gare, voyageurs_pct AS voyageurs
             FROM lake.gold.causes_annuelles ORDER BY annee""").show(truncate=False)
print("lignes gold.ponctualite_liaisons :", spark.table("lake.gold.ponctualite_liaisons").count())
spark.stop()
