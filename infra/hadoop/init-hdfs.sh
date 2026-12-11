#!/usr/bin/env bash
# Prépare l'arborescence HDFS du projet et y charge le CSV PaySim s'il est présent dans ./data.
# Lancé une seule fois par le service "hdfs-init" de docker-compose ; il peut être relancé sans risque.
set -euo pipefail

echo "[hdfs-init] Attente de la sortie du safe mode..."
hdfs dfsadmin -safemode wait

for dir in raw parquet archive checkpoints models; do
  hdfs dfs -mkdir -p "/fraudguard/${dir}"
done
hdfs dfs -chmod -R 777 /fraudguard

shopt -s nullglob
csv_files=(/data/*.csv)
if [ ${#csv_files[@]} -eq 0 ]; then
  echo "[hdfs-init] Aucun CSV dans ./data : téléchargez PaySim (kaggle.com/datasets/ealaxi/paysim1)"
  echo "[hdfs-init] puis relancez : docker compose up hdfs-init"
  exit 0
fi

for csv in "${csv_files[@]}"; do
  name=$(basename "${csv}")
  if hdfs dfs -test -e "/fraudguard/raw/${name}"; then
    echo "[hdfs-init] ${name} est déjà dans HDFS, rien à faire."
  else
    echo "[hdfs-init] Copie de ${name} vers /fraudguard/raw/ ..."
    hdfs dfs -put "${csv}" "/fraudguard/raw/${name}"
  fi
done

hdfs dfs -ls -h /fraudguard/raw
echo "[hdfs-init] Terminé."
