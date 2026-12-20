#!/usr/bin/env bash
# Construit web/site/ à partir du contenu du dépôt (jour-N/, handbook/).
# Usage : ./web/build.sh   (depuis n'importe où)
set -euo pipefail

WEB="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$WEB/.." && pwd)"
SITE="$WEB/site"
J1="$REPO/jour-1"
KIT_NAME="BCloud-Apache-Kafka-J1-Participant"

rm -rf "$SITE/kit" "$SITE/handbook" "$SITE/downloads"
mkdir -p "$SITE/kit/slides" "$SITE/kit/support-de-cours" "$SITE/kit/tp" \
         "$SITE/handbook" "$SITE/downloads"

# 1) PDF consultables en ligne
cp "$J1/slides.pdf"                                  "$SITE/kit/slides/J1-slides.pdf"
cp "$J1/support-de-cours.pdf"                        "$SITE/kit/support-de-cours/J1-support-de-cours.pdf"
cp "$J1/tp1-installer-cluster-publier-consommer.pdf" "$SITE/kit/tp/TP1-installer-cluster-publier-consommer.pdf"

# 2) Infrastructure du lab
rsync -a --exclude '.DS_Store' --exclude '._*' "$J1/infrastructure/" "$SITE/kit/infrastructure/"

# 3) Handbook
cp "$REPO/handbook/index.html" "$SITE/handbook/index.html"

# 4) Zip du kit, avec l'arborescence d'origine attendue par les participants
STAGE="$(mktemp -d)"; trap 'rm -rf "$STAGE"' EXIT
K="$STAGE/$KIT_NAME"
mkdir -p "$K/slides" "$K/support-de-cours" "$K/tp"
cp "$J1/slides.pdf" "$K/slides/Apache Kafka — Jour 1 Architecture et concepts fondamentaux.pdf"
cp "$J1/support-de-cours.pdf" "$K/support-de-cours/J1-support-de-cours.pdf"
cp "$J1/tp1-installer-cluster-publier-consommer.pdf" "$K/tp/TP1-installer-cluster-publier-consommer.pdf"
rsync -a --exclude '.DS_Store' --exclude '._*' "$J1/infrastructure/" "$K/infrastructure/"
( cd "$STAGE" && COPYFILE_DISABLE=1 zip -rqX "$SITE/downloads/$KIT_NAME.zip" "$KIT_NAME" )

echo "Site prêt dans $SITE"
du -sh "$SITE"/* | sed 's|'"$SITE"'/||'
