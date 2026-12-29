# Contexte Claude — 01_Trader_IA

Chemin canonique : `D:\IA\01_Trader_IA`. Le trading est réel.

Ordre de lecture :
1. `D:\IA\CLAUDE.md`, puis `D:\IA\ACCES_COMMUNS.md` avant tout accès distant.
2. `AGENTS.md` de ce dossier, en entier : état courant, règles durables, garde-fous.
3. `docs/README.md` pour l'index ; `docs/operations/JOURNAL_LIVE.md` pour l'historique daté.
4. `snapshots/pilotage_prive/` (hors Git) pour le plan de transformation et les réceptions des lots.

Consulter `D:\IA\INDEX_PROJETS.md` pour les liens entre projets.

Règles propres à Claude :
- La mémoire interne de Claude ne prévaut jamais sur `AGENTS.md` ni sur l'état lu sur le VPS.
- Dans un sandbox Linux : `bash scripts/bootstrap-ssh-sandbox.sh`, puis `ssh vps-tailscale`.
- Gros fichiers (`AGENTS.md`, `services/dashboard/app.py`) : modifier par script, puis contrôler la taille.
- Après une intervention : mettre à jour `AGENTS.md` (état courant, règle durable) et ajouter un bloc daté
  en tête de `docs/operations/JOURNAL_LIVE.md`.
