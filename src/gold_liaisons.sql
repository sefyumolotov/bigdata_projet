-- Requete metier principale (SQL standard : executee a l'identique par Spark SQL et par Trino).
-- Ponctualite a l'arrivee par liaison sur toute la periode ; classement des liaisons suivies >= 12 mois.
SELECT
  service,
  gare_depart,
  gare_arrivee,
  count(*) AS nb_mois,
  sum(nb_circulations_prevues) AS trains_prevus,
  sum(nb_trains_annules) AS trains_annules,
  sum(nb_circules) AS trains_circules,
  sum(nb_retard_arrivee) AS trains_retard_arrivee,
  round(100.0 * sum(nb_retard_arrivee) / sum(nb_circules), 2) AS taux_retard_arrivee_pct,
  round(100.0 * sum(nb_trains_annules) / sum(nb_circulations_prevues), 2) AS taux_annulation_pct,
  round(sum(retard_moyen_tous_arrivee * nb_circules) / sum(nb_circules), 2) AS retard_moyen_arrivee_min
FROM lake.silver.tgv_liaisons
GROUP BY service, gare_depart, gare_arrivee
HAVING count(*) >= 12 AND sum(nb_circules) > 0
