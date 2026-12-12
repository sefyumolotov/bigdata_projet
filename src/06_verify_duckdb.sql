-- Etape 6 - verification independante n.2 : DuckDB repart du CSV BRUT sur S3 (aucune table du
-- pipeline, aucun code Spark) et recalcule le top 10 avec les memes regles metier.
INSTALL httpfs; LOAD httpfs;
CREATE OR REPLACE SECRET s3_onyxia (
  TYPE s3, KEY_ID getenv('AWS_ACCESS_KEY_ID'), SECRET getenv('AWS_SECRET_ACCESS_KEY'),
  SESSION_TOKEN getenv('AWS_SESSION_TOKEN'), ENDPOINT getenv('AWS_S3_ENDPOINT'),
  URL_STYLE 'path', REGION 'us-east-1');

CREATE OR REPLACE TEMP TABLE brut AS
SELECT column00 AS periode, trim(column01) AS service,
       upper(trim(column02)) AS gare_depart, upper(trim(column03)) AS gare_arrivee,
       CAST(TRY_CAST(column05 AS DOUBLE) AS INT) AS prevus,
       coalesce(CAST(TRY_CAST(column06 AS DOUBLE) AS INT), 0) AS annules,
       coalesce(CAST(TRY_CAST(column12 AS DOUBLE) AS INT), 0) AS retard_arrivee
FROM read_csv('s3://' || getenv('BUCKET') || '/' || getenv('RAW_KEY'),
              delim=';', header=false, skip=1, all_varchar=true, quote='"', escape='"');

CREATE OR REPLACE TEMP TABLE propre AS
SELECT * FROM brut
WHERE regexp_matches(periode, '^\d{4}-\d{2}$')
  AND regexp_matches(gare_depart, '[A-Z]') AND regexp_matches(gare_arrivee, '[A-Z]')
  AND prevus > 0 AND annules <= prevus AND retard_arrivee <= prevus - annules
QUALIFY row_number() OVER (PARTITION BY periode, service, gare_depart, gare_arrivee
                           ORDER BY prevus DESC, retard_arrivee DESC) = 1;

SELECT (SELECT count(*) FROM brut) AS lignes_brutes, (SELECT count(*) FROM propre) AS lignes_conservees;

COPY (
  SELECT gare_depart, gare_arrivee, sum(prevus - annules) AS trains_circules,
         sum(retard_arrivee) AS trains_retard_arrivee,
         round(100.0 * sum(retard_arrivee) / sum(prevus - annules), 2) AS taux_retard_arrivee_pct
  FROM propre
  GROUP BY service, gare_depart, gare_arrivee
  HAVING count(*) >= 12 AND sum(prevus - annules) > 0
  ORDER BY taux_retard_arrivee_pct DESC, trains_circules DESC LIMIT 10
) TO 'out/top10_duckdb.csv' (HEADER, DELIMITER ',');
SELECT gare_depart, gare_arrivee, trains_circules AS circules, taux_retard_arrivee_pct AS retard_pct FROM read_csv('out/top10_duckdb.csv');
