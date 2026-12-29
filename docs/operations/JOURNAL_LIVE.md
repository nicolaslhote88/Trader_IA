# Journal des mises en production — Trader_IA

Ce fichier reçoit, sans réécriture, les sections datées qui se trouvaient dans `AGENTS.md` jusqu'au
2026-12-29. Elles décrivent ce qui a été déployé et vérifié **à leur date**. Pour l'état courant, lire
`AGENTS.md` puis `docs/README.md` ; pour le détail d'un changement, suivre le lien de sa note d'opération.

Règle d'entretien : toute nouvelle mise en production ajoute ici, en tête, un bloc de cinq lignes au plus
(date, effet, limites, lien vers la note). `AGENTS.md` ne garde que la règle durable qui en découle.

---

# Sections reprises d'AGENTS.md le 2026-12-29 (texte d'origine)

Les chemins cités entre accents graves restent relatifs à la racine du dépôt ; seuls les liens cliquables ont été réorientés.

## 🧭 Récupération de session (LIRE EN PREMIER)
Ce fichier est le point d'entrée durable du projet (la mémoire interne peut ne pas être à jour). Pour reprendre
à moindre coût : (1) lire ce fichier en entier ; (2) pour l'état live réel, se connecter au VPS (§ VPS/infra) et
lire broker `/health` + `/orders/approvals/pending` + DuckDB `core.runs`. Détail par sujet dans `docs/`.
État vérifié sur le VPS au **2026-08-06**. Analyse fonctionnelle courante :
`docs/architecture/etat_des_lieux.md`; index : `docs/README.md`. Branche de la migration modèles du 2026-09-25 :
`codex/ag1-models-20260925`.

⚠️ **AG5–AG8 + contexte global validés live** : producteurs et synthèse actifs,
pack AG1 `AG1_GLOBAL_CONTEXT_LLM_V2` strictement consultatif, qualité live
`OK/CAUTION` (couverture `0,908`, confiance `0,685`). AG9 reste en sommeil
(`active=0`, conteneur arrêté, aucun poids) et le Forex reste inactif. Voir
`docs/operations/20260806_ag5_ag8_data_quality_remediation.md`.

⚠️ **Rotation AG2 corrigée live** : `batch_info` est conservé jusqu'à
`Finalize Run`; les lots complets SUCCESS/PARTIAL avancent et vérifient le
curseur, toute anomalie lève `AG2_CURSOR_GUARD_FAILED`. Replay 27/27 et 5/5 ;
run manuel post-correction Held+Core `20812` réussi, curseur `0→18`. Voir
`docs/operations/20260806_ag2_batch_rotation_cursor_fix.md`.

⚠️ **Fraîcheur AG2 corrigée live** : l'ancienne règle globale « H1 >3 h entre
07:00 et 18:00 UTC ⇒ `STALE` » bloquait à tort Euronext et les marchés US avant
leur ouverture. La fenêtre courte ne pilote plus que l'appel LLM
(`SOFT_STALE`) ; l'utilisabilité AG1/dashboard reste gouvernée par la limite
dure H1/D1 ≤96 h. 165 derniers statuts ont été réparés avec backup/rollback ;
le funnel est passé de 19 à 184 techniques prêtes et de ~20 à 163
pré-tradables. Voir `docs/operations/20260806_ag2_h1_soft_stale_fix.md`.

ℹ️ **Modèles live synchronisés** : AG1 V4 = `gpt-6-sol` /
`deepseek-v4-pro` / `claude-opus-5-5` (migration du 2026-09-25); AG2 et les trois AG4_Spé utilisent
`deepseek-v4-flash` avec parseur structuré depuis le 2026-08-10. AG1 conserve
le modèle Pro. Migration et rollback :
`docs/operations/20260810_deepseek_v4_flash_migration.md`.

ℹ️ **PRX coût corrigé le 2026-09-14** : fill/lot 39,355 EUR + frais 3 EUR ; AEB reconnu EUR, devise/prix natif/taux persistés par PF. Voir `docs/operations/20260914_prx_fill_currency_and_chart_fix.md`.

Les correctifs historiques 2026-06/07 sont versionnés et restent détaillés dans
leurs notes d'opération. Le dépôt a déjà connu du bruit CRLF : toujours vérifier
`git diff --check` et stager des chemins explicites.

## Tradabilité — LIVE 2026-10-06
- Couverture AG2 : ancien ID Watchlist `AG2V3WATCHNIGHT20260619`, mode `COVERAGE`, 80 symboles par lot à 02:00/05:00/10:10/18:15/22:20 Paris, tous les jours. Priorité à la dernière tentative la plus ancienne sur tout HELD/CORE/WATCHLIST hors quarantaine. Held+Core inchangé.
- Yahoo : backfill des caches trop courts et alias de données PVL.PA→ALPVL.PA, LHYFE.PA→ALHYF.PA, sans changement d’identité interne/broker. Les bougies invalides restent exclues.
- Secours D1 : API Yahoo 2.2.5 ajoute les seules séances récentes manquantes depuis IBKR, avec identité/devise, OHLCV, clôture et historique commun contrôlés. Cache et provenance distincts ; aucune interpolation. Broker : route historique iserver corrigée, gardes inchangés.
- Dashboard : âge réel H1/D1 calculé depuis les bougies, comme R8 ; `workflow_date` ne rajeunit plus les données. Aucun seuil, score, verdict IA ou garde broker assoupli.
- [Audit](../../docs/audits/20261006_tradability_audit.md) · [Preuves, versions, limites et rollback](../../docs/operations/20261006_tradability_deployment.md).

## AG2 — correction des revues HELD, LIVE 2026-10-05
- HELD lu depuis le dernier snapshot portefeuille (≤96 h), repli segments ; H1 NEUTRAL n'exclut plus les détenus de la revue IA. Cache 4 h et invalidation par bougie, REJECT non réutilisé.
- Fraîcheur H1 relative aux séances régulières/week-ends ; limites dures 96 h inchangées. Jours fériés non exemptés, approche conservatrice. Date D1 US corrigée ; bougie du jour exclue avant clôture +10 min.
- Dernier Held+Core **16:41 Paris** (remplace 16:35), AG1 17:10 inchangé. Dashboard : SKIP = Non analysé, devise native.
- Preuves, périmètre et rollback : `docs/operations/20261005_ag2_held_review_deployment.md`.

## Fiche historique AG1 — LIVE 2026-10-04
- Promotion explicitement demandée par Nicolas malgré un apport de performance non démontré. `AG3_HISTORICAL_EVIDENCE_V1` est transmise après Liquidity Preflight aux trois modèles et au consensus : `AG1.HISTORY — Fetch Dated Accounts` → `… Attach Dated Accounts`.
- Source : `ag3-predictive` POST `/ag1/historical-evidence`, faits datés uniquement, aucun score/gate modifié et aucune probabilité prédictive ajoutée. Timeout 8 s ; service invalide/indisponible = état explicite sans faits, poursuite avec les autres données.
- AG1 actif, version publiée `736b0a41-2f55-4153-aa97-3babbcbcab43`. Replay exact des deux nœuds + trois LLM validé ; ledger et 179 autres workflows inchangés. Premier cron enrichi à observer le 5 octobre 17:10 Paris. [Preuves/rollback](../../docs/operations/20261004_ag1_historical_evidence_live.md).

## Recherche prédictive AG3 — LIVE 2026-10-04
- Service séparé `ag3-predictive`, stockage `/local-files/ag3-predictive` (SQLite + archives). Yahoo existant 2.2.0 enrichi par `/research/history` ; SEC/ESEF/BCE/ALFRED collectés. Cron 04:45 Paris, verrou exclusif, aucun write DuckDB métier.
- Premier modèle US / rendement total à 90 jours contre SPY : expérimental, non validé, aucun effet sur AG1 ou les ordres. Les probabilités ne battent pas la référence 50 % dans le premier test. ESEF sans dates de publication prouvées exclu du modèle ; Japon/Corée encore sans clés et sans validation du backfill.
- États, preuves et rollback : `docs/operations/20261004_ag3_predictive_pipeline_deployment.md`. `/health` ne prouve pas le succès des collectes : lire `/status`. Premier cron à observer.

## Fondamental AG3 — LIVE 2026-10-03
- Calcul `ag3_v2_units_nulls_20261003` : absences préservées, ratios Yahoo convertis sans seuil de 150 %, objectifs analystes sans cibles de repli inventées. Les 527 derniers relevés ont été réparés avec leurs dates conservées.
- Dashboard détaillé et AG1 partagent `AG3_EVIDENCE_V1` ; nœud `20L — Fundamental Evidence` avant Merge7. Source commune : `services/dashboard/fundamental_context.py`, génération : `outils/scripts/build_ag3_fundamental_update.py`.
- Probabilités artificielles retirées. Modèle prédictif non validé : historique comptable daté et prix ajustés encore nécessaires. Aucun poids, gate, cron ni garde broker modifié.
- Preuves, versions et rollback : `docs/operations/20261003_ag3_fundamental_evidence_deployment.md`. Prochains crons AG3/AG1 à observer.

## Modèles AG1 — LIVE 2026-09-25
- Claude Opus 5.5 utilise Messages API via HTTP (thinking adaptive + JSON structuré), car le nœud Anthropic de n8n 2.3.5 est incompatible. GPT-6 Sol utilise le nœud OpenAI ; replay validé avec Responses API/medium explicites. Une sauvegarde ultérieure retire ces deux options : version `447203d7-c110-473e-a5cc-1500107d20e5` reflétée localement, réglages OpenAI à revalider. Clés historiques de stockage conservées.
- Replay isolé validé, publication vérifiée ; prochain cron à observer. Preuves et rollback : `docs/operations/20260925_ag1_opus55_gpt6sol_migration.md`.

## Corrections de performance — LIVE 2026-09-14
- AG1 tourne **une fois par jour à 17:10 Paris** ; AG2 Held+Core à 09:00, 13:00, **16:35**. PF : H+15 de 09 à 16, **17:40 et 23:15**. Les anciennes mentions à deux créneaux AG1 sont historiques.
- Contrat positions natif/EUR et âge issu des fills, confiance AG2 0–100, BUY/SELL distincts, cash confirmé, lots et seuil de perte journalière : corrigés. Benchmark EUR, dates/flux explicites ; VaR et facture IA exhaustive restent inconnues.
- Sept workflows publiés, métadonnées historiques réparées sans changement de NAV/transactions, trois symboles ajoutés en WATCHLIST. Détails, preuves et retour arrière : [note](../../docs/operations/20260914_performance_contract_remediation.md).

## État du projet — VÉRIFIÉ sur le VPS le 2026-08-06
- **Actions/ETF : AG1 V4 consensus** est le Portfolio Manager **actif** (consensus 2/3).
  3 modèles (MAJ 2026-09-25) : **GPT-6 Sol** (`gpt-6-sol`), **DeepSeek V4 Pro** (`deepseek-v4-pro`), **Claude Opus 5.5** (`claude-opus-5-5`).
  `model_keys` persistés : `chatgpt52`, **`grok41_reasoning`** (clé historique conservée après Grok→DeepSeek), **`claude_sonnet46`** (clé historique Claude). Les champs `model_name`/`model_id` portent les modèles réels. Workflow n8n `AG1V4CONSENSUS`.
  Base `ag1_v4_consensus.duckdb` (ledger v4 : `core.runs/orders/consensus_*/model_proposals/fills/*_mtm_*`). Dashboard Streamlit V4-only (8501).
  **⏰ AG1 V4 : 17:10 Paris, L–V (une fois/jour, depuis le 2026-09-14).** Après AG2 16:35, dans la séance commune US/Euronext usuelle. Ne pas confondre `6509=D` (différé) avec un statut de marché fermé. Source des horaires : `docs/operations/SCHEDULING_AND_LOAD.md`.
- Autres workflows actifs : `AG1-PF-V1` (MTM V4, H+15 de 09 à 16, 17:40 et 23:15 Paris), `AG2-V3` (split Held+Core / Watchlist), **AG3 split** (Held+Core / Watchlist, voir ci-dessous), `AG4-V3`, `AG4_Spé-V2`,
  **`AG4_Spé-IBKR-V1`** (news IBKR portfolio), **`AG4_Spé — Health Alert`**, **`AG4_Spé-Finnhub-V1`**, `YF-ENRICH-V1`.
- **AG2-V3 → AG1 V4 : analyse technique utile au PM (hybride, MAJ 2026-06-19).** Suite à l'audit `docs/audits/20260619_ag2_v3_analyse_pertinence_efficience.md` (le LLM AG2 n'apportait rien de consommé par AG1).
  AG2 (`Extract AI + Write`) persiste désormais `ai_rr_theoretical` (était 100 % NULL). AG1 (`R8` + `Calcul Matrice`) lit `ai_decision`/`ai_quality` :
  **REJECT exclu de « Entrer/Renforcer »** (filtre dur, n'affecte pas les sorties) ; **APPROVE/WATCH pondérés** par qualité (WATCH éligible, poids réduit) ; SKIP/inconnu = neutre.
  Univers AG1 nettoyé (whitelist `EQUITY/ETF/CRYPTO` → retire 78 paires FX legacy). Le SELL reste scanné (REJECT alimente le filtre dur). Détails/rollback : `docs/operations/20260619_ag2_hybrid_deploy_notes.md`.
  ℹ️ **Vérifié 2026-07-02** : les 78 paires `FX:*` restent dans `ag2_v3.universe` mais **volontairement sans segment** (jamais en rotation AG2/AG3) — ne PAS les classer en WATCHLIST.
- **Universe Quarantine (live 2026-06-19).** Workflow `AG2 — Universe Health Quarantine` (`AG2UHQ20260619`, cron 20:00 Paris L-V) audite `ag2_v3.duckdb.universe` et maintient `universe_quarantine`.
  AG2/AG4_Spé excluent les symboles actifs de leur rotation non détenue ; AG1 exclut les entrées/renforts non détenus ; les positions détenues restent surveillées. 128 quarantaines actives au 2026-07-02. Notes/rollback : `docs/operations/20260619_universe_quarantine_deploy_notes.md`.
- **🗂️ Classification de l'univers — RÈGLE À CONNAÎTRE.** Ajouter un symbole à `ag2_v3.duckdb.universe` **ne suffit pas** : la rotation AG2/AG3 est pilotée par la table **`universe_segments`** (PK `(symbol, segment)`). Segments : `HELD` (détenu, auto), `CORE_AUTO` (top 50, score **dominé par le volume**, exige données YF `quote_ok`+`volume≥20000`), `CORE_MANUAL` (épinglé `source='manual'`, **préservé** des refresh), `WATCHLIST` (défaut entrée neuve). **Qui voit quoi** : `yf-enrichment` + AG1 (R8) lisent **tout `universe`** (R8 exclut juste la quarantaine active) ; **AG2/AG3 ne traitent QUE les symboles présents dans `universe_segments`** (workflows `…Held+Core` = HELD+CORE, `…Watchlist Nightly` = WATCHLIST). Un symbole sans segment ⇒ aucune rotation ⇒ jamais enrichi technique/fondamental. Le refresh `AG2UHQ` (20:00 Paris L-V) reclasse les nouvelles entrées en `WATCHLIST` au run suivant ; pour les voir immédiatement ou les épingler CORE, **classer manuellement**. ⚠️ **Écrire `ag2_v3.duckdb` avec `duckdb==1.4.4`** (lecteur le plus bas = `yf-enrichment` ; ≥1.5 upgrade le format et casse la lecture). Base souvent lockée (dashboard) → retry sur lock.
- **🌍 Expansion univers +100 (live 2026-06-24).** `universe` 463→**563** (US 30 / Europe hors-FR 25 / Asie dév. 23 / Émergents 14 / Canada 8, ADR/US privilégiés). Classés : **18 `CORE_MANUAL`** (ASML, TSM, Samsung, SAP, AMD, NVS, NVO, AZN, UNH, NESN.SW, UL, TM, SIE.DE, RHM.DE, SHEL, RIO, BHP, BABA) + 82 `WATCHLIST`. Backup `ag2_v3.duckdb.bak_20260624_preseed`. Scripts idempotents `outils/scripts/{seed_universe_100_global,classify_universe_100_segments,pin_core_manual_18}.py`. ⚠️ Permissions IBKR places non-US à activer avant ordre réel. Détails/rollback : `docs/operations/20260624_universe_expansion_100_global_deploy_notes.md`.
- **AG2 split rotation (live 2026-06-19).** AG2 généraliste `lUsgEdJODpYh5vt0dQdb2` conservé en rollback mais désactivé. Actifs : `AG2-V3 — Technical Held+Core` (`AG2V3HELDCORE20260619`, 09:00/13:00/16:35 Paris L-V, held + 18 CORE) et `AG2-V3 — Technical Watchlist Nightly` (`AG2V3WATCHNIGHT20260619`, 22h/02h Paris, 40 watchlist). Segments dans `ag2_v3.duckdb.universe_segments`.
  **Durcissement Held+Core live 2026-06-24** : checkpoints DuckDB retirés des nœuds par symbole et centralisés dans `Finalize Run`, retries de lock renforcés, cache en safe-SKIP si DuckDB reste indisponible. Shadow sur copie 2,7 Go : init 24–62s→9,4s, hydrate 20–33s→0,45s. Notes : `docs/operations/20260624_ag2_held_core_duckdb_hardening.md`.
- **AG3 split + STALE_FUNDA (live 2026-06-22).** Pilier fondamental (source **unique yfinance**, **zéro LLM**, base `ag3_v2.duckdb`). Suite à l'audit `docs/audits/20260622_ag3_v2_analysis.md` (AG3 pèse 0,30-0,34 du scoring AG1 mais fraîcheur 🔴 15,7j moy / 90% WATCH / 40% sans analystes = small caps FR structurel). Ancien `AG3-V2` (`WZToJYQbJKJBWpUmv9wvc`) **désactivé** (rollback). Actifs, pilotés par `universe_segments` (quarantaine exclue de fait) :
  - `AG3-V2 — Fundamental Held+Core` (`AG3V2HELDCORE20260622`, cron **0 1 * * * UTC quotidien**, segments HELD+CORE_AUTO ≈56, batch 80, SLA ≤24h).
  - `AG3-V2 — Fundamental Watchlist Nightly` (`AG3V2WATCHNIGHT20260622`, cron **0 2 * * * UTC quotidien**, segment WATCHLIST ≈196, batch 60 → cycle ~4j, SLA <5j).
  Builder `agents/trading-actions/AG3 - Les fondamentaux/AG3-V2/build_split_workflows.py` (part du live export ; `build_workflow.py` est **périmé**=GoogleSheets). **Gate STALE_FUNDA** dans AG1V4 node `R8 — Data Prep for Matrix` : au-delà de `MAX_FUNDA_AGE_HOURS` (env `AG1_ACTIONS_MAX_FUNDA_AGE_HOURS`, défaut 168h) le fondamental est **neutralisé** (Score/Risk→50, Upside/Target→0, `Funda_Usable=False`) + flag `STALE_FUNDA` ; **PAS** un reject dur du risk manager (un funda périmé ne gèle pas le trading). Détails/rollback : `docs/operations/20260622_ag3_split_stale_funda_deploy_notes.md`. **IBKR ne peut pas alimenter les fondamentaux** (Client Portal API : tags fondamentaux dépréciés + notes analystes indisponibles).
- **AG4-V3 : dual-branch.** Node `20CFG - Analysis Mode` (`analysisMode`, défaut `reduced`) → Switch `20H_MODE`.
  `reduced` = Actions via DeepSeek `deepseek-v4-flash` (27/09/2026) ; `full` = ancien (gpt-5-mini, réactive le Forex). Détails : `docs/audits/20260617_ag4_v3_news_watcher_audit.md`.
- **⚠️ IBKR mode RÉEL (live).** Compte **`U25651155`**, `dry_run=false`, `AG1_ACTIONS_LIVE_ORDERS_ENABLED=true`. Ordres réels.
- **Forex : entièrement désactivé** (workflows FX `active=0`, `fx_orders_enabled=false`).
- **Login IBKR : navigateur manuel + 2FA.** Le `/health` du 2026-08-06 indique
  `assisted_login.enabled=false` et `auto_reauth_enabled=true` : le broker
  maintient/réinitialise la session en journée, mais ne possède pas de flux de
  credentials assisté actif. Fallback : tunnel navigateur vers le Gateway.

## Connexion IBKR — LIVE 2026-12-29
- Deux identifiants : live = `[masqué]`, paper = `[masqué]`. Login live manuel (tunnel, une seule fenêtre, IB Key). Un seul essai, puis lire le journal.
- La sonde Docker de `ibkr-gateway` vise `/demo/index.html`. **Jamais `/` ni `/sso/*`** : cela remplace la session de login et casse la 2FA.
- Broker : tout ordre est refusé si le compte connecté n'est pas le compte configuré. Alerte Telegram après 5 min de coupure. Contrôle à 07:00 sans login (`ibkr-live-check.timer`) ; `ibkr-daily-auth` est retiré.
- [Audit](../../docs/audits/20261229_ibkr_connexion_audit.md) · [Déploiement et rollback](../../docs/operations/20261229_ibkr_live_guard_alert_deployment.md).

## News — remédiation gratuite LIVE 2026-09-27
- Macro AG4-V3 réduit : **DeepSeek `deepseek-v4-flash`**, chaîne structurée ; Grok retiré. Une erreur LLM interrompt le workflow au lieu d’être classée Noise. Provenance RSS corrigée, réanalyse des anciennes sorties et des URL réutilisées.
- Flux officiels gratuits **Dassault Systèmes (DSY.PA)** et **Fast Retailing (9983.T)** → `news_finnhub_staging` avec `source='issuer_rss'` → analyse Finnhub existante → AG1. SEC non activée (HTTP 403 constaté au déploiement).
- Finnhub : HELD+CORE, clé article **par symbole**, quotas gratuits inchangés, 12 tickers locaux non mappés signalés sans appels 403 répétés. Collecte 09:35/12:35/15:35 Paris ; analyse 10/13/16. Macro 06:45/10:45/**14:45**, Boursorama 08:05/11:05/14:05/**15:05**, santé **16:55**.
- Deux flux FXStreet désactivés (403). Aucun nouveau flux payant. Replay isolé validé ; cycle complet du 28 septembre à observer. Détails : `docs/operations/20260927_news_free_flash_remediation.md`. Les horaires historiques ci-dessous sont remplacés par cette note et `SCHEDULING_AND_LOAD.md`.

## 📰 Pipeline NEWS single-stock (AG4_Spé V2/V3 → AG1 V4) — MAJ 2026-08-06
Base **`ag4_spe_v2.duckdb`** (`news_history` + vue **`news_analyzed`** = summary∧is_relevant). Détails : `docs/audits/20260617_ag4_spe_v2_analysis.md`, `…_remediation_plan.md`, `docs/specs/ag4_spe_v3_ibkr_news.md`, `docs/specs/ag1_v4_d2_news_digest.md`.
- **AG4_Spé-V2** (Boursorama, cron 08/11/14/17h05 Paris L-V) : B1 dates corrigées (`07_parse_article.js`), A1 anti-zombies (`02_start_run.py`), C1/C3 univers actions/ETF (FX exclus, ~385) + rotation priorisée portefeuille + retry S04/S14 (`01_build_symbol_queue.py`). Historique nettoyé (19,5k→3,3k).
  **⚠️ MAJ 2026-07-02 (F2)** : régression dates trouvée et corrigée — `parseListingDate` (node `S07`) **mutilait les dates déjà ISO** (« 2026-06-29 » matchée `26/06/29` → 2029-06-26) et `S16` contournait le garde B1 (`publishedAt || j.publishedAt`). Fix live S07 (ISO-first + regex ancrée + clamp) / S16 (bypass supprimé) / S22 (clamp écriture) + **235 lignes réparées** (backup `news_history_date_repair_20260702`). Miroir repo : `nodes/04_normalize_articles.js`, `07_parse_article.js`, `12_write_news_duckdb.py`.
- **AG4_Spé-IBKR-V1** (cron 10/13/16h Paris L-V ; DeepSeek depuis 2026-07-30) : news IBKR **portfolio** (positions détenues) via broker `GET /news/portfolio` → DeepSeek `deepseek-v4-flash` + parseur structuré → `news_history` (`source='ibkr'`, `provider`, `news_article_id`, `ibkr_sentiment`). L'endpoint IBKR **par-contrat** (`/iserver/news?conid=`) n'est PAS servi (503) → held-only. Migration Pro→Flash : `docs/operations/20260810_deepseek_v4_flash_migration.md`.
- **D2 (dans AG1 V4)** : node **`20K — News Digest (Pack+Held)`** (Calcul Matrice → 20K → Merge7[1]) enrichit `opportunity_pack` : `rows[].news[]` (≤3, 14j) + `held_news` + `news_legend`. Le PM lit `opportunity_pack` (PAS `opportunity_brief`). Budget ~+1,4k tokens.
- **AG4_Spé — Health Alert** (cron 16h30 Paris L-V) : alerte Telegram si pipeline stale / zombies / dates KO.
- **AG4_Spé-Finnhub-V1 (news univers global, live 2026-06-24 ; DeepSeek depuis 2026-07-30).** Boursorama (FR) insuffisant pour l'extension +100 ; IBKR per-contrat écarté (503). **Solution = Finnhub** (`company-news`, clé gratuite 60/min) : ~95/100 couverts via mapping `symbole local → ticker ADR/OTC US` (NESN.SW→NSRGY, 0700.HK→TCEHY, 005930.KS→SSNLF…). (1) **Collecteur** persistant `/opt/trader-ia/finnhub/` (script + venv duckdb **1.4.3** + `run_collector.sh` lit `FINNHUB_TOKEN` de `/docker/yfinance/.env`), **crontab `0 9,12,15 * * 1-5`** → table `news_finnhub_staging` (segments CORE_MANUAL,CORE_AUTO — **HELD exclu** car couvert par IBKR-portfolio ; **cap 12 art./symbole** `--max-per-symbol`, 2j). (2) **Workflow n8n `AG4_Spé-Finnhub-V1`** (`id=AG4SPEFINNHUBV1`, active=1, 10/13/16h Paris L-V) : Load staging → IF → DeepSeek `deepseek-v4-flash` + parseur structuré → Merge → Parse → Write `news_history` (`source='finnhub'`) → vue `news_analyzed` → AG1. Source repo : `agents/trading-actions/AG4 - Les news/AG4-SPE-V2/AG4-SPE-FINNHUB-V1-workflow.json`. ⚠️ **Tout write ag4_spe_v2 doit être en duckdb ≤1.4.3** (lecteur n8n) — venv `/opt/trader-ia/finnhub/venv`, JAMAIS le 1.4.4. ⚠️ Volume par méga-cap élevé (NVDA ~222 art./3j) → coût LLM à surveiller. 5 non couverts : ABB, 6861.T, CBA.AX, MQG.AX, O39.SI. Déploiement initial : `docs/operations/20260624_ag4_spe_finnhub_v1_deploy_notes.md` ; migration Pro→Flash : `docs/operations/20260810_deepseek_v4_flash_migration.md`. Scripts probe : `finnhub_news_probe.py`, `finnhub_gap_adr_probe.py`.
