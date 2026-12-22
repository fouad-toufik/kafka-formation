#!/usr/bin/env bash
# =============================================================================
# BCloud Consulting — Formation Apache Kafka
# check-cluster.sh — À EXÉCUTER DANS UN CONTENEUR KAFKA :
#   docker exec -it kafka-1 bash /lab/scripts/check-cluster.sh
# Affiche : état du quorum KRaft, réplication des métadonnées, topics,
# partitions sous-répliquées.
# =============================================================================
set -euo pipefail
BIN=/opt/kafka/bin
BS="kafka-1:19092,kafka-2:19092,kafka-3:19092"

echo "== Quorum KRaft (describe --status)"
"$BIN/kafka-metadata-quorum.sh" --bootstrap-server "$BS" describe --status
echo
echo "== Réplication des métadonnées (describe --replication)"
"$BIN/kafka-metadata-quorum.sh" --bootstrap-server "$BS" describe --replication
echo
echo "== Topics"
"$BIN/kafka-topics.sh" --bootstrap-server "$BS" --list
echo
under="$("$BIN/kafka-topics.sh" --bootstrap-server "$BS" --describe --under-replicated-partitions)"
if [[ -z "$under" ]]; then
  echo "== OK : aucune partition sous-répliquée"
else
  echo "== ATTENTION : partitions sous-répliquées"
  echo "$under"
fi
