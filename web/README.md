# Espace participant — site web (usage formateur)

Site statique (nginx:alpine) derrière Traefik, construit à partir de `jour-N/` et `handbook/`.

## Construire

```bash
./web/build.sh      # génère web/site/kit, web/site/handbook, web/site/downloads (ignorés par git)
```

## Déployer sur le VPS

```bash
rsync -av --delete --exclude '.DS_Store' web/ user@VPS:~/apps/kafka-formation/
ssh user@VPS 'cd ~/apps/kafka-formation && docker compose up -d'
```

Prérequis : réseau Docker externe `proxy` (Traefik) et DNS `kafka.zolvensys.com` → VPS.
`site/` est monté en volume : une mise à jour ne demande que `build.sh` + `rsync`.
Après une modification de `docker-compose.yml` ou `nginx/default.conf` :
`docker compose up -d --force-recreate`.

## Protéger l'accès (optionnel)

```bash
htpasswd -nbB participant 'MotDePasse' | sed 's/\$/$$/g'
```

Coller le résultat dans le label `basicauth.users` de `docker-compose.yml` et décommenter les deux lignes.
