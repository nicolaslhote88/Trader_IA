# AGENTS.md — Trader_IA

Instructions chargées automatiquement par Codex et lues par Claude. Garder ce fichier **court** : il porte
l'état courant, les règles durables et la carte des documents. L'historique daté des mises en production
vit dans `docs/operations/JOURNAL_LIVE.md`, les procédures dans `docs/`.

## Langue & style
Répondre en français. Sortie structurée et opérationnelle : chemins de fichiers, commandes exactes,
distinction explicite **faits validés / hypothèses / décisions prises / actions restantes**. Ne pas
inventer d'info technique : signaler les incertitudes.

## 🧭 Reprise de session (LIRE EN PREMIER)
1. Lire ce fichier en entier, puis `docs/README.md` (index et derniers changements).
2. Pour l'état réel, se connecter au VPS (§ VPS / infra) : broker `/health`, `/orders/approvals/pending`,
   exécutions n8n (72 h d'historique seulement), `run_log` des bases DuckDB en lecture seule.
3. Pour un sujet précis : `docs/operations/JOURNAL_LIVE.md` (historique daté), puis la note liée.
4. Pour la stratégie et les mesures : `snapshots/pilotage_prive/` (hors Git, voir § Plan de transformation).

Une fiche de mémoire interne d'un assistant ne prévaut jamais sur ce fichier ni sur le VPS.
Le dépôt a déjà connu du bruit CRLF : toujours vérifier `git diff --check` et stager des chemins explicites.

## État courant — vérifié sur le VPS le 2026-12-29
- **Actions/ETF en réel** sur IBKR, compte `U25651155`, `dry_run=false`. Gestionnaire unique : **AG1 V4
  consensus 2/3** (`AG1V4CONSENSUS`), **17:10 Paris, L–V**. Modèles : `gpt-6-sol`, `deepseek-v4-pro`,
  `claude-opus-5-5` ; clés de stockage historiques conservées (`chatgpt52`, `grok41_reasoning`,
  `claude_sonnet46`). Base `ag1_v4_consensus.duckdb`.
- **Workflows Trader_IA actifs (21)** : AG1 V4 + `Order Approval Request/Decide`, `AG1-PF-V1`,
  `AG2 — Universe Health Quarantine`, `AG2-V3 — Technical Held+Core`, `AG2-V3 — Technical Universe
  Coverage` (id `AG2V3WATCHNIGHT20260619`), `AG3-V2` Held+Core et Watchlist Nightly, `AG4-V3`,
  `AG4_Spé-V2`, `AG4_Spé-Finnhub-V1`, `AG4_Spé-IBKR-V1`, `AG4_Spé — Health Alert`, AG5 à AG8,
  `Global Context — AG5-AG9 Synthesizer`, `IBKR — Live Session Alert`, `YF-ENRICH-V1`.
  AG9 et tous les workflows Forex : inactifs.
- **🔴 Panne ouverte au 2026-12-29** : les nœuds DeepSeek (`deepseek-v4-flash`) d'AG2, AG4-V3 et des trois
  AG4_Spé répondent « Insufficient Balance ». Plus de news analysées depuis le 16–17/12, décisions AG2
  toutes `SKIP` depuis le 18/12. Constat et suites : `docs/audits/20261229_pipeline_deepseek.md`.
- **IBKR** : compte réel reconnecté et aligné le 2026-12-29 (voir § Connexion IBKR). Dernière décision AG1
  le 18/12, dernier ordre exécuté le 16/12.
- **Univers** : 566 symboles, 124 en quarantaine ; segments HELD 7 / CORE_AUTO 50 / CORE_MANUAL 18 /
  WATCHLIST 290 ; 78 paires `FX:*` volontairement sans segment.
- **Git** : `origin/main` au 2026-10-08. Branches des lots 1 à 12 locales et non poussées ; modifications
  IBKR du 29/12 non commitées. Voir § Plan de transformation.

## Règles durables du système
- **Univers et rotation.** Ajouter un symbole à `ag2_v3.duckdb.universe` ne suffit pas : AG2 et AG3 ne
  traitent que les symboles de **`universe_segments`** (`HELD`, `CORE_AUTO`, `CORE_MANUAL`, `WATCHLIST`).
  AG1 (R8) et `yf-enrichment` lisent tout `universe` hors quarantaine active. Ne jamais classer les
  `FX:*`. La quarantaine (`AG2UHQ20260619`, 20:00 Paris) exclut les entrées et renforts non détenus ;
  les positions détenues restent surveillées.
- **Versions DuckDB en écriture** : `ag2_v3.duckdb` avec `duckdb==1.4.4` ; `ag1_v4_consensus.duckdb` et
  `ag4_spe_v2.duckdb` avec **1.4.3 au plus** (lecteur n8n). Bases souvent verrouillées : réessayer.
- **AG2 → AG1** : `ai_decision=REJECT` exclut une valeur de « Entrer/Renforcer » ; APPROVE/WATCH
  pondèrent ; SKIP est neutre. Les valeurs détenues passent toujours en revue IA. Limite dure de
  fraîcheur H1/D1 : 96 h, âge calculé depuis les bougies.
- **AG3 → AG1** : yfinance seul, aucun LLM. Au-delà de `AG1_ACTIONS_MAX_FUNDA_AGE_HOURS` (168 h) le
  fondamental est neutralisé (`STALE_FUNDA`), sans blocage du trading. IBKR ne fournit pas de fondamentaux.
- **News → AG1** : base `ag4_spe_v2.duckdb`, vue `news_analyzed` ; le gestionnaire lit `opportunity_pack`.
- **Contexte global AG5–AG8** : strictement consultatif pour AG1 ; AG9 sans poids.
- **Comptabilité** : `fills.price` toujours en EUR, avec devise, prix natif et taux à part. Corriger les
  exécutions, jamais `position_lots` (reconstruit à chaque passage). La réconciliation IBKR fait foi.
- **Parité dashboard ↔ AG1** et **horaires** : voir § Docs de référence avant toute modification.
- **Fournisseurs IA** : une clé sans crédit arrête silencieusement l'analyse. Contrôler le solde des
  fournisseurs dès que plusieurs workflows échouent sur leur nœud LLM.

## Connexion IBKR — LIVE 2026-12-29
- Deux identifiants : live = `[masqué]`, paper = `[masqué]`. Login live manuel (tunnel, une seule fenêtre, IB Key). Un seul essai, puis lire le journal.
- La sonde Docker de `ibkr-gateway` vise `/demo/index.html`. **Jamais `/` ni `/sso/*`** : cela remplace la session de login et casse la 2FA.
- Broker : tout ordre est refusé si le compte connecté n'est pas le compte configuré. Alerte Telegram après 5 min de coupure. Contrôle à 07:00 sans login (`ibkr-live-check.timer`) ; `ibkr-daily-auth` est retiré.
- [Audit](docs/audits/20261229_ibkr_connexion_audit.md) · [Déploiement et rollback](docs/operations/20261229_ibkr_live_guard_alert_deployment.md).

## Plan de transformation — 15 lots (novembre 2026)
Audit des performances puis plan mené par GPT/Codex. Référence : `snapshots/pilotage_prive/PLAN_TRANSFORMATION_TRADER_IA.md`
(hors Git), réceptions dans `snapshots/pilotage_prive/lot01/` … `lots13-15/`, points d'exploitation datés au même endroit.
- **Lots 1–6, mesurer** : journal des décisions AG1, rapprochement des relevés Flex IBKR, change et FIFO,
  frais et glissement, coût de l'IA, performance officielle et témoins.
- **Lots 7–12, recherche hors compte réel** : univers daté, simulateur, règle sans IA, sorties, actualités,
  comparaison règle / une IA / consensus.
- **Lot 13** : évaluation prospective en cours depuis le 2026-11-26 (fenêtres jusqu'au 2027-02-25 puis au
  2027-05-25 ; première revue économique le 2027-05-26). **Lot 14** : dispositif de pilote réel déployé,
  **aucun capital attribué sans mandat de Nicolas** nommant version et enveloppe. **Lot 15** : dispositif
  de retrait déployé, aucun retrait effectué.
- **Sur le VPS** : code dans `/opt/trader-ia/{decision-journal,economic-monitor,verified-accounting,research-sim}` ;
  sorties dans `/local-files/duckdb/{economic_reporting,lot03_reporting,research_reporting}` ; minuteurs
  systemd `trader-ag1-journal`, `trader-lot03-report`, `trader-economic-{market,quotes,report}`,
  `trader-research-feed`, `trader-experiments-feed`, `trader-pilotage-feed`. Ces services observent et
  simulent ; ils n'envoient aucun ordre. Les relevés Flex et les pièces de coût s'alimentent à la main.
- **Code source** : branches `codex/lot01-journal-20261120` … `codex/lots13-15-pilotage` et
  `codex/dashboard-refonte-pilotage-20261127`, arbres de travail dans `.codex-tmp/worktrees/` (ignoré par
  Git). Ne pas purger ces arbres tant que les branches ne sont pas poussées.
- **Dashboard** : refonte du 2026-11-27 (Cockpit, cinq espaces) : `docs/operations/20261127_dashboard_refonte_pilotage_deploy.md`.

## 🆕 Approbation des ordres hors-bande (LIVE)
Ordre dont le prix limite s'écarte trop → parqué → Nicolas valide via Telegram (bot **@CYROLAS_BOT**, `chat_id -4887456379`).
Bandes (limit vs quote) : **≤5 %** auto-confirmé · **5–15 %** parqué + notif boutons Approuver/Rejeter (TTL 10 min) · **>15 %** rejeté.
Cas **prix non vérifiable** (`QUOTE_TOO_OLD`/`NO_REFERENCE_PRICE`) aussi parqués. `IBKR_APPROVAL_ENABLED=true`.
- **MAJ 2026-07-02 (F1)** : le prompt IBKR « without market data » (pas de souscription market data US) est désormais **auto-confirmé** si le garde prix yfinance valide l'écart ≤ bande auto 5 % (env `IBKR_AUTO_CONFIRM_NO_MARKET_DATA_PROMPT=true`, rollback = `false`). Écart >5 % ou prix invérifiable → parcage approbation comme avant. **MAJ 2026-07-02 (F5)** : tap Telegram sur approbation expirée (`EXPIRED`) ou perdue au restart (`NOT_FOUND`) → **200 idempotent** (plus d'erreur workflow Decide).
- **FIX 2026-06-18** (`services/ibkr-broker/app.py` `approvals_approve`) : à l'approbation on **re-soumet l'ordre frais** (`place_orders`) + auto-confirm de la NOUVELLE chaîne, sous try/except (plus de **500** dû au rejeu d'un `reply_id` IBKR périmé). Double-tap / déjà décidé → **200 idempotent** (helper `_approval_decision_error`). Cf `docs/operations/order_approval_deploy_notes.md`.
- ⚠️ Hors séance, un ordre limite ne fille pas → l'approbation finit `FAILED` proprement (et non crash). Approuver **en séance** pour un fill réel.
Code : `services/ibkr-broker/approval.py` + endpoints/guard `app.py`. Workflows : `AG1 V4 — Order Approval Request` / `… Decide`.

## VPS / infra — VÉRIFIÉ
- **VPS partagé** avec d'autres projets (ARGOS, Cyrolas, DROMOS, site NEVOR, VEHO, SIGA) : ne toucher qu'aux conteneurs, unités `trader-*`/`ibkr-*` et workflows `AG*`/`YF*`/`IBKR*` de Trader_IA.
- VPS Hostinger `srv961978` (`ssh vps` → `root@82.112.242.251`). Clé `.ssh/codex_vps_tailscale_ed25519` (copie locale physique, gitignorée). Dans un sandbox Linux, exécuter `bash scripts/bootstrap-ssh-sandbox.sh` avant la connexion.
- **Deux stacks compose** : **n8n** projet `root` `/docker/root` (`root-n8n-1`, `root-task-runners-3/4/5`, `root-trading-dashboard-1`, `root-traefik-1`) ;
  **IBKR/yfinance** projet `yfinance` `/docker/yfinance` (`ibkr-broker`, `ibkr-gateway`, `yfinance-api`, `yf-enrichment`, `macro-data-api`). `.env`/approval ici.
- **Broker = image baked** : source host `/opt/trader-ia/services/ibkr-broker/`. Déploy = éditer source → `cd /docker/yfinance && docker compose build ibkr-broker && docker compose up -d ibkr-broker`. ⚠️ `/opt/trader-ia` pas un clone git → **committer dans ce repo**.
- **n8n PARTAGÉE** (Trader_IA + SIGA). Filtrer `AG*`/`YF*`. Exécutions SQLite `/home/node/.n8n/database.sqlite`.
  **Déployer un workflow** : `n8n import:workflow --input=...` (inclure l'`id` pour MAJ in-place) → `n8n publish:workflow --id=...` → `docker restart root-n8n-1 root-task-runners-3 root-task-runners-4 root-task-runners-5`. La version **publiée** (`workflow_history` via `activeVersionId`) est celle exécutée, pas `workflow_entity.nodes`. (n8n 2.3.5 : `update:workflow` est **déprécié** ; activer/désactiver via `publish:workflow` / `unpublish:workflow`.)
  - ⚠️ **`import:workflow` DÉSACTIVE le workflow** (« Remember to activate later ») → **toujours republier après import**, sinon un workflow live (ex. AG1V4CONSENSUS) reste OFF. Vérifier `active=1` en base après restart.
  - ⚠️ **Perms `docker cp`** : un fichier `scp` arrive en `600 root` → l'user `node` ne peut pas le lire (`EACCES` à l'import). Faire `chmod 644` sur l'hôte (ou `docker exec -u root … chmod 644`) avant `import:workflow`.
  - ⚠️ **`n8n execute` CLI inutilisable** quand n8n tourne (port task-broker 5679 occupé) → valider un workflow via son cron, pas en CLI.
  - ⚠️ **Timeout runner** : `N8N_RUNNERS_TASK_TIMEOUT=1200` doit être posé **aussi côté `task-runners`** dans le compose (défaut runner = 60 s ; oubli détecté 2026-07-02 via AG2UHQ).
- **DuckDB** (vérité métier) : hôte `/local-files/duckdb/` (= `/files/duckdb/` côté containers). Lecture via container `yf-enrichment` (duckdb 1.4.4) ou `root-n8n-1` (1.4.3).
- **Telegram** : 1 credential n8n (label « Jarvis », bot **@CYROLAS_BOT**, id cred `pVqYKOVuJrq3njUz`). Ne pas ajouter de 2ᵉ Telegram Trigger (boutons URL + Webhook).

## 🧰 Pièges dev (vérifiés 2026-08-06, complétés 2026-12-29)
- **Sandbox Python n8n (task-runner)** : imports autorisés = `duckdb, json, time, datetime, math, numpy, pandas`. **`hashlib` INTERDIT** ; imports combinés rejetés → **un import par ligne**, jamais hashlib (sinon « Security violations »).
- **DuckDB TIMESTAMPTZ → Python** : `fetchone/fetchall` sur une date avec fuseau réclame `pytz`, absent des trois runners. Retourner `CAST(ts AS VARCHAR)` ou `epoch_ms(ts)` et conserver les comparaisons temporelles dans SQL. Valider dans le sandbox des runners, pas seulement dans le Python de `root-n8n-1`. Incident PF corrigé : `docs/operations/20260914_pf_runner_timezone_fix.md`.
- **Outils d'édition tronquent les gros fichiers** (>~160 lignes OU >~10 Ko : `app.py`, `01_build_symbol_queue.py`, `AGENTS.md`…). Éditer/écrire ces fichiers via **patch python/heredoc shell**, jamais l'éditeur direct ; vérifier `py_compile`/taille après.
- **Vue DuckDB `SELECT *`** cassée par tout `ALTER TABLE ADD COLUMN` → la **recréer** (`CREATE OR REPLACE VIEW`) après migration.
- **Heredoc ssh non quoté** : `${VAR}` et backticks sont interprétés par le shell distant → passer les scripts par `scp` ou neutraliser les `$`.
- **DuckDB `INSERT … LIMIT/OFFSET` sans ORDER BY = NON DÉTERMINISTE** (surtout avec `preserve_insertion_order=false`) : doublons/pertes silencieuses. Toujours copier en un seul `INSERT … SELECT` (le spill est géré par `memory_limit`+`temp_directory`). Bug trouvé/corrigé dans `defrag_duckdb.py` le 2026-07-05.
- **`CHECKPOINT` explicite DuckDB sur grosse base fragmentée** = potentiellement >20 min et plusieurs Go de RAM (vacuum des row groups). Ne jamais le mettre dans un node n8n ; compaction = défrag offline (cron dim. 07:30 UTC).
- **Historique n8n limité à 72 h** (`EXECUTIONS_DATA_MAX_AGE=72`) : pour dater une panne plus ancienne, lire les `run_log` DuckDB. Un run n8n en erreur ne prouve pas l'absence de données, et inversement.
- **Sauvegardes sans rotation** : chaque intervention laisse des copies de `database.sqlite` et des `.bak` DuckDB ; surveiller le disque et purger après validation.

## ⚠️ Bugs / issues ouverts
- ~~Writer DuckDB ne mappe pas 3 champs~~ : **corrigé en pratique** (vérifié 2026-07-02 : `strategy_version`/`prompt_version`/`n8n_execution_id` renseignés sur les runs récents ; 15 anciens runs restent NULL, non backfillés).
- **🔴 Crédit DeepSeek épuisé** (constaté 2026-12-29) : AG2 et les quatre workflows de news en erreur ; voir `docs/audits/20261229_pipeline_deepseek.md`.
- **Aucune alerte** sur refus de paiement d'un fournisseur IA ni sur chaîne d'analyse périmée (seul AG4_Spé a une alerte de santé).
- **Session IBKR peut sauter** (`CPAPI HTTP 401`). Alerte Telegram après 5 min depuis le 2026-12-29 ; relogin manuel selon § Connexion IBKR.
- **Store des approbations = en mémoire** (perdu au restart broker). Audit DuckDB = évolution future. (Atténué 2026-07-02 : tap post-restart → `NOT_FOUND` 200 idempotent.)
- ~~SELL MARKET rejeté silencieusement~~ : **corrigé** via
  `IBKR_AUTO_CONFIRM_MARKET_SELL=true` pour les seuls prompts admissibles ; BUY
  MARKET et prompts marge/short/restricted restent rejetés.
- Couverture scraping AG4_Spé : certains symboles rendent 0 article par run (502/503 transitoires Boursorama atténués par retry). Surveiller via Health Alert.
- ~~Dérive de durée AG2-V3 Held+Core~~ : **traitée** par défragmentation,
  maintenance hebdomadaire et retrait des `CHECKPOINT` des nœuds AG2.

### Docs de référence
- **🗓️ Historique daté des mises en production** : `docs/operations/JOURNAL_LIVE.md` (sections sorties de ce fichier le 2026-12-29).
- **🧾 État courant** : `docs/README.md` ·
  `docs/architecture/etat_des_lieux.md`. Audit historique complet :
  `docs/audits/20260702_audit_complet_projet.md`.
- **🔗 Liens entre systèmes & parité dashboard↔AG1 — SOURCE DE VÉRITÉ** : `docs/operations/SYSTEM_LINKS_AND_PARITY.md`. **Consulter AVANT toute modif du scoring/des gates/des seuils de fraîcheur d'AG1.** Le dashboard `app.py` (matrice « Vue consolidée » + funnel « System Health ») **réimplémente** les formules de `Calcul Matrice`/`R8` (mêmes poids prob 0.36/0.34/0.20/0.10, même `enter_core`, mêmes gates, même `data_age=max(stocké,réel)`). Toute modif d'un côté DOIT être répercutée de l'autre, sinon les vues divergent silencieusement. Distinction clé : le dashboard montre l'**étape décision matrice** (données yfinance/AG2/3/4), PAS le **preflight liquidité IBKR** (étape exécution, verdict IBKR au moment de l'ordre). ⚠️ Le chemin hôte monté sur `/app` peut changer avec la release : le vérifier avec `docker inspect root-trading-dashboard-1` avant tout déploiement. Au 2026-08-10 : `/opt/trader-ia/releases/ag5-ag8-global-context-20260805/services/dashboard`.
- **⏱️ Ordonnancement & charge système (crons + durées) — SOURCE DE VÉRITÉ** : `docs/operations/SCHEDULING_AND_LOAD.md` (+ frise Gantt 24h `docs/operations/system_load_gantt.html`). **Consulter AVANT toute modif de cron** : tous les crons actifs, durées moyennes observées, base DuckDB par workflow, et la stratégie de déconfliction anti-contention (déployée 2026-06-28, complétée 2026-07-02 : MTM à H+15). ⚠️ Les horaires de cron cités ailleurs dans ce fichier peuvent être **antérieurs** aux déconflictages — se fier à ce doc.
- **AG2→AG1 hybride (2026-06-19)** : audit `docs/audits/20260619_ag2_v3_analyse_pertinence_efficience.md` · déploiement/rollback `docs/operations/20260619_ag2_hybrid_deploy_notes.md` · handoff commit `docs/operations/HANDOFF_codex_PR_ag2_hybrid_20260619.md`
- **Universe Quarantine (2026-06-19)** : déploiement/rollback `docs/operations/20260619_universe_quarantine_deploy_notes.md`
- **AG2 split rotation (2026-06-19)** : déploiement/rollback `docs/operations/20260619_ag2_split_rotation_deploy_notes.md`
- **AG3 audit + split + STALE_FUNDA (2026-06-22)** : audit `docs/audits/20260622_ag3_v2_analysis.md` · déploiement/rollback `docs/operations/20260622_ag3_split_stale_funda_deploy_notes.md`
- **Expansion univers +100 + classification segments (2026-06-24)** : `docs/operations/20260624_universe_expansion_100_global_deploy_notes.md`
- Handoff PR (commit) : `docs/operations/HANDOFF_codex_PR_ag4_spe_v3_20260618.md`
- Audit/plan news AG4_Spé : `docs/audits/20260617_ag4_spe_v2_analysis.md` · `…_remediation_plan.md` · déploiement `docs/operations/ag4_spe_sprint1_deploy.md`
- Specs news : `docs/specs/ag4_spe_v3_ibkr_news.md` (V3 IBKR) · `docs/specs/ag1_v4_d2_news_digest.md` (D2)
- Investigation n8n : `docs/operations/runbook_n8n_investigation.md` · Approbation : `docs/operations/order_approval_deploy_notes.md`
- Accès SSH : `docs/operations/vps-access.md` · Déploiement : `docs/operations/deploy.md` · Env : `docs/operations/env_vars.md` · IBKR : `docs/operations/ibkr_execution.md`
- Vérif rapide (lecture seule) : `outils/scripts/verify_vps_n8n.sh`

## Garde-fous
- Ne jamais afficher, committer ou transmettre une clé privée. La copie physique dans `.ssh/` est autorisée uniquement comme pont local gitignoré vers un sandbox Linux ; le bootstrap la copie vers `~/.ssh` avec des permissions strictes.
- Lectures DuckDB **toujours** en `read_only=True` ; ne pas écrire en base directement (sauf script de maintenance dédié).
- **Trading actions en LIVE réel (`U25651155`).** Ne pas modifier les gardes d'exécution (`IBKR_DRY_RUN`, `AG1_ACTIONS_LIVE_ORDERS_ENABLED`, `IBKR_REQUIRE_PAPER_ACCOUNT`, `IBKR_PRICE_GUARD_MAX_DEVIATION_PCT`, `IBKR_APPROVAL_*`, `IBKR_AUTO_CONFIRM_NO_MARKET_DATA_PROMPT`) ni réactiver un workflow FX sans décision explicite de Nicolas.
- Ne jamais placer/confirmer un ordre soi-même : laisser n8n + broker + approbation Telegram faire.
- Toute nouvelle version d'un workflow live : valider en shadow/replay avant publication. Déploiement chirurgical (patch ciblé + diff blast-radius), backups dans `.codex-tmp/`.

## IBKR Desktop local

Installation Windows dans `IBKR/ntws/`, exclue de Git avec ses profils. Lire `IBKR/AGENTS.md` avant toute maintenance. Ce logiciel est distinct du broker et de la Gateway du VPS ; son démarrage ne prouve pas une session distante authentifiée.
