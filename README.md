# bigdata_project - Ponctualité des liaisons TGV (Ecosystème Big Data II)

**Auteurs** : EL YACOUBI Youness, MRABET Youssef (Gr01)

**Prérequis** : un service `vscode-pyspark` sur Onyxia (onyxia.adm.adaltas.cloud) avec le rôle Kubernetes
`admin` sur son namespace ; outils déjà présents dans l'image : Spark 4.1.1, `kubectl`, `mc`, `duckdb`.
Identifiants S3 valides (STS, 12 h) : ceux d'un service fraîchement lancé, ou exportés dans `~/.s3env`
(`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`, `MC_HOST_s3`)
depuis *Mon compte > Connexion au stockage*. Quota libre : 1,75 CPU et 1,8 Gi de limites, 1 Gi de stockage.

**Dataset** : Régularité mensuelle TGV par liaisons (AQST), SNCF Voyageurs -
<https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/> - licence ODbL -
téléchargé le 12/12/2026 - 2 909 439 octets (2,9 Mo), 12 907 lignes, 26 colonnes.

**Problématique** : quelles liaisons TGV sont les moins ponctuelles à l'arrivée depuis 2018, et quelles
causes de retard dominent selon les années ? Le résultat est un classement vérifiable, recalculé par deux
moteurs indépendants de Spark (Trino sur les tables Iceberg, DuckDB sur le CSV brut).

**Chemins S3** (bucket `user-y-mrabet-ece`)
- brut : `s3://user-y-mrabet-ece/bigdata_project/raw/regularite-mensuelle-tgv-aqst.csv`
- traité (tables Iceberg) : `s3://user-y-mrabet-ece/bigdata_project/warehouse/{bronze,silver,gold}/`
  - final : `gold/ponctualite_liaisons`, `gold/ponctualite_annuelle`, `gold/causes_annuelles`

**Reproduction** (dans le terminal du service, namespace du service)
```bash
git clone https://github.com/sefyumolotov/bigdata_projet.git bigdata_project && cd bigdata_project
bash src/deploy_k8s.sh        # Postgres (catalogue Iceberg JDBC) + Trino, manifests k8s/
source src/00_env.sh          # variables : bucket, chemins, mot de passe du catalogue
bash src/01_ingest.sh         # télécharge le CSV et le dépose dans raw/
python src/02_bronze.py       # CSV -> lake.bronze.tgv_regularite
python src/03_silver.py       # typage + 9 règles de qualité -> lake.silver.tgv_liaisons
python src/04_gold.py         # Spark SQL -> lake.gold.*
bash src/05_verify_trino.sh   # Trino recalcule le classement : écart attendu 0 / 0
bash src/06_verify_duckdb.sh  # DuckDB depuis le CSV brut : "IDENTIQUE" attendu
bash src/07_storage.sh        # contenu et volume du bucket
```
`bash src/run_all.sh` enchaîne les étapes 01 à 07. Tout est idempotent (tables recréées à chaque passage).

**Relance** : identifiants S3 expirés (erreur 403) : rafraîchir `~/.s3env` puis `bash src/deploy_k8s.sh`
(recrée le secret et redémarre Trino). Trino bloqué : `kubectl rollout restart deploy/trino`.
Repartir de zéro : `kubectl delete -f k8s/ && kubectl delete pvc data-iceberg-pg-0 &&
mc rm -r --force s3/user-y-mrabet-ece/bigdata_project/`, puis reprendre au début.

**Arborescence** : `src/` code (bash, PySpark, SQL) - `k8s/` manifests - `evidence/` captures numérotées.
