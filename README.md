# Formation Apache Kafka — Kit participant

**Architectures distribuées et orientées événements** · BCloud Consulting
Formateur : Fouad TOUFIK · Apache Kafka 4.4.0 en mode KRaft

Ce dépôt contient tous les supports de la formation : slides, support de cours, travaux pratiques,
laboratoire Docker et handbook de référence. Il est complété au fil des jours.

## Récupérer le kit

```bash
git clone https://github.com/fouad-toufik/kafka-formation.git
cd kafka-formation
```

Le lendemain, pour récupérer les supports du jour suivant :

```bash
git pull
```

Sans Git : bouton **Code → Download ZIP** en haut de cette page.

## Jour 1 — Architecture et concepts fondamentaux

| Support | Fichier |
|---|---|
| Slides | [jour-1/slides.pdf](jour-1/slides.pdf) |
| Support de cours | [jour-1/support-de-cours.pdf](jour-1/support-de-cours.pdf) |
| TP 1 — Installer un cluster, publier, consommer | [jour-1/tp1-installer-cluster-publier-consommer.pdf](jour-1/tp1-installer-cluster-publier-consommer.pdf) |
| README du laboratoire | [jour-1/infrastructure/README.pdf](jour-1/infrastructure/README.pdf) |

## Démarrer le laboratoire

Prérequis : Docker Desktop (Windows, macOS) ou Docker Engine + Compose (Linux).

```bash
cd jour-1/infrastructure
docker compose up -d --wait                                  # 3 nœuds Kafka KRaft
docker exec -it kafka-1 bash /lab/scripts/check-cluster.sh   # vérifier le cluster
docker exec -it kafka-1 bash                                 # terminal pour le TP
docker compose stop                                          # fin de journée (données conservées)
```

Les commandes sont identiques sous Windows (PowerShell), macOS et Linux.
Le fichier `.env` est facultatif : copiez `.env.example` en `.env` uniquement pour changer un port déjà occupé.

## Handbook

Référence Apache Kafka 4.x (commandes CLI, configuration, KRaft, offsets, consumer groups,
performance, dépannage) : ouvrir [`handbook/index.html`](handbook/index.html) dans un navigateur
après le clonage, ou en ligne sur **https://kafka.zolvensys.com/handbook/**.

## Organisation du dépôt

```
jour-1/            supports et laboratoire du Jour 1
handbook/          handbook Kafka (une seule page HTML)
web/               site de l'espace participant (nginx + Traefik) — usage formateur
```

## Licence

Supports © BCloud Consulting — Fouad TOUFIK, publiés sous licence
[CC BY-NC-ND 4.0](https://creativecommons.org/licenses/by-nc-nd/4.0/deed.fr) :
partage autorisé avec attribution, sans usage commercial ni modification.
