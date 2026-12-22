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

## Jour 2 — Développement : producteurs, consommateurs et offsets

| Support | Fichier |
|---|---|
| Slides | [jour-2/slides.pdf](jour-2/slides.pdf) |
| Support de cours | [jour-2/support-de-cours.pdf](jour-2/support-de-cours.pdf) |
| TP 2 — Mini-boutique : commande, paiement, notification | [jour-2/tp2-mini-boutique.pdf](jour-2/tp2-mini-boutique.pdf) |
| Projet Java des démos et du TP | [jour-2/kafka-java](jour-2/kafka-java) · [README](jour-2/kafka-java/README.pdf) |
| Commandes des démos | [jour-2/kafka-java/COMMANDES-KAFKA.pdf](jour-2/kafka-java/COMMANDES-KAFKA.pdf) |
| README du laboratoire (avec Schema Registry) | [jour-2/infrastructure/README.pdf](jour-2/infrastructure/README.pdf) |

## Démarrer le laboratoire — Jour 1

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

## Démarrer le laboratoire — Jour 2

Prérequis supplémentaires : JDK 21, Maven et le port 8081 libre (Schema Registry).

```bash
cd jour-2/infrastructure
docker compose up -d --wait      # même cluster (données du Jour 1 conservées) + Schema Registry
cd ../kafka-java
mvn compile                      # télécharge les dépendances au premier lancement
```

La création des topics et le lancement de chaque démo sont décrits dans `COMMANDES-KAFKA.pdf`.

## Handbook

Référence Apache Kafka 4.x (commandes CLI, configuration, KRaft, offsets, consumer groups,
performance, dépannage) : ouvrir [`handbook/index.html`](handbook/index.html) dans un navigateur
après le clonage, ou en ligne sur **https://kafka.zolvensys.com/handbook/**.

## Organisation du dépôt

```
jour-1/            supports et laboratoire du Jour 1
jour-2/            supports, laboratoire et projet Java du Jour 2
handbook/          handbook Kafka (une seule page HTML)
```

## Licence

Supports © BCloud Consulting — Fouad TOUFIK, publiés sous licence
[CC BY-NC-ND 4.0](https://creativecommons.org/licenses/by-nc-nd/4.0/deed.fr) :
partage autorisé avec attribution, sans usage commercial ni modification.
