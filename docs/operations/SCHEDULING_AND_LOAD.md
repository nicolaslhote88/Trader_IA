# Ordonnancement & charge système — workflows n8n Trader_IA

**MAJ 2026-10-06.** Vue d'ensemble de tous les workflows actifs : crons, durées moyennes observées, bases DuckDB touchées, et stratégie de déconfliction.
Frise visuelle : [`system_load_gantt.html`](system_load_gantt.html) (à ouvrir dans un navigateur).
Pour les **liens logiques inter-systèmes** (dashboard↔AG1, parité scoring/gates) : voir [`SYSTEM_LINKS_AND_PARITY.md`](SYSTEM_LINKS_AND_PARITY.md).

**Contexte global live depuis le 2026-08-05 :** AG5 07:20, AG6 07:40,
AG7 08:00, AG8 08:20 et synthèse 10:05/13:05/16:05 Paris, L–V. AG9 reste
inactif/en sommeil et son cron 09:35/12:35/15:35 n'est pas enregistré. Les
producteurs macro partagent `macro_data.duckdb`; la synthèse écrit
`global_context_v1.duckdb`. Détail :
[`ag5_ag9_scheduling.md`](ag5_ag9_scheduling.md) et
[`20260805_ag5_ag8_global_context_live_deploy.md`](20260805_ag5_ag8_global_context_live_deploy.md).

## Contexte technique

- **n8n applique les crons en fuseau `Europe/Paris`** (`GENERIC_TIMEZONE`). Les `run_log.started_at` DuckDB sont en **UTC** → toujours convertir (Paris = UTC+2 en été).
- **DuckDB = un seul écrivain par fichier.** Un lecteur ne peut pas s'attacher pendant qu'un écrivain tient le verrou (et inversement) → `IO Error: Could not set lock … Conflicting lock is held`.
- **Timeout par tâche n8n = `N8N_RUNNERS_TASK_TIMEOUT=1200` s (20 min)** → un node ne doit pas dépasser 20 min ; garder les batches modérés.
  ⚠️ **MAJ 2026-07-02 (F3)** : cette variable doit être posée **aussi côté `task-runners`** dans `/docker/root/docker-compose.yml` (le défaut du runner est 60 s ; l'oubli faisait échouer AG2UHQ « timed out after 60 seconds » depuis l'expansion à 563 symboles). Corrigé + runners recréés.
- Base goulot = **`ag2_v3.duckdb`** (univers + signaux techniques) : écrite par AG2, lue par AG3, AG4 et AG1.

## Tableau des workflows actifs

| Workflow | Cron (Paris) | Fréq. | Durée moy. | Max | Base principale (rôle) |
|---|---|---|---|---|---|
| AG2-V3 Technical Universe Coverage | `0 2,5 * * *` + `10 10 * * *` + `15 18 * * *` + `20 22 * * *` | 7j/7, 5 × 80 | 35–60 min estimées ; premiers lots à mesurer | non mesuré | ag2_v3 (écrivain) |
| AG2-V3 Technical Held+Core | `0 9,13 * * 1-5` + `41 16 * * 1-5` | L-V | 10–16 min récemment | 27 historique | ag2_v3 (écrivain) |
| AG2 Universe Health Quarantine | `0 20 * * 1-5` | L-V | ~8 min | 12 | ag2_v3 (écrivain) |
| AG3-V2 Fundamental Held+Core | `0 0 * * *` | 7j/7 | ~18 min | 28 | ag3_v2 (écrit) / ag2_v3 (lit au start) |
| AG3-V2 Fundamental Watchlist | `0 1,4 * * *` | 7j/7 | ~17 min | 20 | ag3_v2 (écrit) / ag2_v3 (lit au start) |
| AG4-V3 News Watcher | `45 6,10,14 * * 1-5` | L-V | ~89 min | 92 | ag4_v3 (écrit) / ag2_v3 (lit brièvement au start) |
| AG4_Spé-V2 News symbole | `0 5 8,11,14,15 * * 1-5` | L-V | ~24 min | 34 | ag4_spe (écrit) / ag2_v3 (lit au start) |
| AG1 V4 Consensus PM | `0 10 17 * * 1-5` | L-V, une fois/jour | ~6 min | 12 historique | ag1_v4 (écrit), ag2/3/4 (lit). Après AG2 16:41, avant clôture Euronext usuelle 17:30. |
| AG1-PF MTM | `0 15 9-16 * * 1-5` + `0 40 17 * * 1-5` + `0 15 23 * * 1-5` | L-V | <1 min | 3 | ag1_v4 ; relevé après PM et relevé de fin de journée, même si NAV stable. |
| AG4_Spé-Finnhub Global News | `0 0 10,13,16 * * 1-5` | L-V | ~20 min | 30 | ag4_spe |
| AG4_Spé-IBKR Portfolio News | `0 0 10,13,16 * * 1-5` | L-V | ~9 min | 13 | ag4_spe |
| AG4_Spé Health Alert | `0 55 16 * * 1-5` | L-V | <1 min | 2 | ag4_spe |
| YF-ENRICH Daily Refresh | `15 6 * * *` | 7j/7 | ~14 min | 14 | yf_enrichment |
| AG5 Macro & Flows V2 | `20 7 * * 1-5` | L-V | <1 min | — | macro_data (writer via API) |
| AG6 FX Relative Valuation V2 | `40 7 * * 1-5` | L-V | <1 min | — | macro_data (writer via API) |
| AG7 Positioning V2 | `0 8 * * 1-5` | L-V | <1 min | — | macro_data (writer via API) |
| AG8 Rates & Liquidity V2 | `20 8 * * 1-5` | L-V | <1 min | — | macro_data (writer via API) |
| Global Context AG5–AG9 Synthesizer | `5 10,13,16 * * 1-5` | L-V | <1 min | — | global_context_v1 ; AG9 exclu en production |

*(Durées = moyenne/max des exécutions `success` sur 8 jours, via `execution_entity`. AG1 V4 : la durée capturée est courte ; le gros du temps LLM est dans des sous-nœuds. AG4-V3 dure ~89 min mais ne tient `ag2_v3` qu'au démarrage.)*

**Correction AG2 du 2026-08-06.** `batch_info` est maintenant conservé jusqu'à
`Finalize Run`; un lot complet `SUCCESS` ou `PARTIAL` avance et relit son
curseur dans la transaction. Toute incohérence devient
`AG2_CURSOR_GUARD_FAILED`. Le run manuel Held+Core `20812` a vérifié `0 → 18`.


## Recherche prédictive AG3 du 4 octobre 2026

- Collecte/évaluation séparée : **04:45 Europe/Paris tous les jours**. Wrapper hôte à `45 * * * *`, filtre de l’heure Paris dans le runner (DST suivi).
- Après AG3 Watchlist 04:00 ; avant YF-ENRICH 06:15. Réutilisation du service Yahoo et de sa temporisation, traitement séquentiel. Chargement initial plus volumineux que les mises à jour incrémentales.
- Base propre `/local-files/ag3-predictive/research.sqlite`, archives propres ; lecture courte de l’univers DuckDB au démarrage, pas de writer supplémentaire dans une base métier.
- Verrou `flock` non bloquant, limite conteneur 1 CPU / 1 200 Mo. Aucun changement des autres crons. Le filtre horaire et le refus des exécutions concurrentes sont testés ; premier vrai cycle programmé encore à observer.
- [Preuves, résultats et rollback](20261004_ag3_predictive_pipeline_deployment.md).

## Ajustement news du 27 septembre 2026

- Collecte Finnhub + RSS officiels DSY/Fast Retailing : **09:35, 12:35, 15:35 Paris** L–V. Le cron hôte `35 * * * 1-5` appelle un wrapper qui contrôle `Europe/Paris`, donc suit le changement d’heure. Verrou `flock`, collecteurs séquentiels, transactions brèves et retry DuckDB.
- Analyse du staging : **10:00, 13:00, 16:00 Paris**, inchangée. Fenêtre de collecte de 25 min, contre l’ancien décalage où la collecte arrivait après l’analyse.
- Dernier Boursorama : **15:05** au lieu de 17:05. Les dernières écritures sont attendues avant 16h selon les durées historiques ; collecteur 15:35 susceptible de retry sur le bref flush final.
- Dernier macro : **14:45** au lieu de 18:45 ; budget 145 min avant AG1 17:10. La durée historique de 89 min vient de l’ancien pipeline ; durée DeepSeek en cycle complet à mesurer.
- Santé de tous les flux : **16:55**. AG1, PF, AG2 et les gardes restent inchangés.

[Validation, versions et rollback](20260927_news_free_flash_remediation.md). Premier cycle automatique après publication : lundi 28 septembre, encore à observer.

## Ajustement du 14 septembre 2026

La version publiée avant intervention avait **un seul passage AG1 à 16:30** ;
les deux passages figurant dans la documentation étaient obsolètes. Il reste
un seul passage, déplacé à 17:10, après le dernier AG2 déplacé de 15:00 à 16:35.
Le budget de 35 minutes conserve huit minutes au-delà du maximum AG2 historique
de 27 minutes. PF quitte 17:15 pour 17:40 ; 23:15 ajoute une observation après
clôtures actions et change quotidien. Le cron de couverture, lecture seule,
est à 23:45 UTC du lundi au vendredi. Aucun autre cron n’a été déplacé.

Voir [preuves et limites](20260914_performance_contract_remediation.md).
Les sections suivantes retracent la déconfliction historique ; leurs anciennes
heures ne remplacent pas le tableau courant ci-dessus.

## Stratégie de déconfliction (déployée 2026-06-28)

### Nuit — accès `ag2_v3` / `ag3_v2` sérialisés
```
22:00  AG2 Watchlist   (écrit ag2_v3, ~41min)
00:00  AG3 Held+Core   (lit ag2_v3, écrit ag3_v2, ~18min)
01:00  AG3 Watchlist   (lit ag2_v3, écrit ag3_v2, ~17min)
02:00  AG2 Watchlist   (écrit ag2_v3, ~41min)
04:00  AG3 Watchlist   (lit ag2_v3, écrit ag3_v2, ~17min)
```
Écarts ≥ 33 min, runs ≤ 59 min → aucun chevauchement. AG2 Watchlist = 2 slots × 40 symboles = 80/j → cycle ~3,5 j (< seuil H1 96 h).

### Jour — écrivains `ag2_v3` à l'écart des lecteurs
- **AG2 Held+Core** : `10 8,12,14` → **`0 9,13,15`** (s'écarte d'AG4-Spé 08:05/14:05 et d'AG1 V4 14:00 ; écrit après les lecteurs).
- **AG2UHQ** : `35 18` → **`0 20`** (après les lecteurs du soir, ex. AG4-V3 18:45).
- **AG1 V4 (14:00) inchangé** : c'est un lecteur ; AG4-Spé 14:05 est aussi un lecteur (lecteurs concurrents = OK). Seul l'écrivain AG2 Held+Core a été éloigné de ce créneau.

## Principes pour toute évolution future
1. Avant d'ajouter/déplacer un cron, vérifier les **écrivains** de la même base et garantir un écart ≥ durée_max + marge.
2. Plusieurs **lecteurs** d'une même base peuvent coexister ; seul un écrivain bloque.
3. Garder chaque node < 20 min (timeout tâche) → préférer +de slots à +gros batch.
4. Tout déplacement d’AG1 V4 doit être autorisé et documenté ; le passage courant est 17:10 Paris.

## Maintenance DuckDB hors n8n

Les crons système du VPS sont exprimés en **UTC** et s'exécutent le dimanche,
hors des fenêtres d'écriture concernées :

| Heure UTC | Maintenance | Bases |
|---|---|---|
| 07:30 | reconstruction via `defrag_duckdb.py --apply` | `ag1_v4_consensus`, `ag2_v3`, `ag3_v2`, `ag4_spe_v2`, `yf_enrichment_v1` |
| 11:00 | rétention AG4 V3 (news 60 j, erreurs 30 j, zombies 6 h) + `--rebuild` | `ag4_v3` |

Le reconstructeur refuse une base avec WAL actif, conserve le fichier précédent
en `.old` et vérifie colonnes, contraintes, index, vues, nombres de lignes et
permissions avant swap. Ne pas remplacer ces reconstructions offline par un
`CHECKPOINT` explicite dans un node n8n.

## Reste à durcir (proposé, non déployé)
**Retry-hardening** : porter le budget de reconnexion DuckDB des `db_con` (tous les nodes) de ~15 s à ~2-3 min (backoff), pour absorber tout chevauchement transitoire résiduel sans faire échouer le run. Robustesse générale, mais touche de nombreux nodes.

## Ajustement AG2 du 5 octobre 2026

Held+Core : dernier départ **16:41 Paris**, après la disponibilité de la première H1 US à 16:40 (fin de bougie + 10 min). AG1 reste 17:10 : budget 29 min, maximum historique 27 min. La revue IA des positions détenues accroît le nombre d’appels ; premier cycle réel `22751` : 27 titres, 12 appels, **11 min 43 s**, sans erreur (5 octobre). Les mentions 16:35 dans l’historique ci-dessus sont remplacées. [Déploiement et limites](20261005_ag2_held_review_deployment.md).

## Couverture de tradabilité du 6 octobre 2026

L’ancien workflow Watchlist conserve l’ID `AG2V3WATCHNIGHT20260619`, sous le nom
**Technical Universe Coverage**. Il traite les 80 symboles les moins récemment
tentés parmi HELD/CORE/WATCHLIST hors quarantaine : **02:00, 05:00, 10:10, 18:15,
22:20 Paris**, tous les jours. Capacité nominale 400/j pour 364 symboles éligibles,
complétée par Held+Core inchangé. L’absence de signal passe en premier ; un échec
de qualité persistant reçoit aussi une date de tentative et ne monopolise pas la
rotation. Le curseur positionnel ne pilote plus ce mode.

Les exécutions récentes de 40 symboles ont duré environ 17 min (22775/22780) ;
35 min par lot de 80 était l’extrapolation avant secours IBKR ; réserver jusqu’à
60 min avec ce secours est une **estimation**, pas une mesure en production.
La maintenance de rattrapage utilise les mêmes calculs mais évite le transport
n8n par symbole : sa durée ne prédit pas celle d’un cron complet. Les appels IA
restent conditionnels, avec cache existant ; la facture quotidienne est à mesurer.

Les nouveaux départs évitent les autres écrivains AG2 (09:00/13:00/16:41),
AG2UHQ 20:00, et le PM 17:10. Marges nominales : 05:00→YF 06:15 = 75 min ;
18:15→UHQ 20:00 = 105 min ; 22:20→AG3 00:00 = 100 min ; 02:00→AG3 04:00 = 120 min.
Le partage de Yahoo avec AG3 Predictive 04:45 reste soumis à la temporisation API.
Des lecteurs peuvent se chevaucher avec les écritures brèves AG2 : retries existants,
pas de promesse d’absence totale de contention. Surveiller les premières durées,
les erreurs de lock et les retards avant d’étendre le périmètre.

[Audit](../audits/20261006_tradability_audit.md) ·
[Publication, preuves et retour arrière](20261006_tradability_deployment.md).

## Minuteurs systemd et crontab hors n8n (relevé du 29 décembre 2026)

Relevé en lecture seule (`systemctl list-timers`, `crontab -l` de root). Les heures systemd sont en UTC sur
le VPS. Le calendrier exact de chaque minuteur se lit dans `/etc/systemd/system/<unité>.timer`.

| Unité | Rôle | Passages observés |
|---|---|---|
| `ibkr-live-check.timer` | Contrôle du compte réel, sans login | 07:00 Paris, quotidien |
| `trader-ag1-journal.timer` | Journal en lecture des décisions AG1 (lot 1) | minutes 04 et 34 |
| `trader-lot03-report.timer` | Exécutions et FIFO (lots 2–3) | minutes 08 et 38 |
| `trader-economic-report.timer` | Rapport économique (lots 4–6) | minutes 13 et 43 |
| `trader-economic-market.timer` | Collecte de marché | 06:36 et 20:36 UTC observés |
| `trader-economic-quotes.timer` | Cotations autour des ordres | 16:08 UTC observé |
| `trader-research-feed.timer` | Photographies de recherche (lots 7–9) | minutes 09 et 39 |
| `trader-experiments-feed.timer` | Expériences sorties, actualités, votes (lots 10–12) | 11:32 et 19:32 UTC observés |
| `trader-pilotage-feed.timer` | Évaluation prospective (lots 13–15) | minute 26 de chaque heure |

Crontab de root :

| Horaire (UTC) | Commande | Base touchée |
|---|---|---|
| `0 11 * * 0` | `ag4_duckdb_maintenance.py --rebuild` | `ag4_v3` |
| `30 7 * * 0` | `defrag_duckdb.py --apply` | `ag1_v4_consensus`, `ag2_v3`, `ag3_v2`, `ag4_spe_v2`, `yf_enrichment_v1` |
| `35 * * * 1-5` | `/opt/trader-ia/finnhub/run_free_news.sh` | `ag4_spe_v2` (staging) |
| `5,35 * * * *` | `fx_normalize_fills.py` | `ag1_v4_consensus` |
| `45 * * * *` | `ag3-predictive/run_scheduled.sh` | stockage `ag3-predictive` |
| `0 20 * * *` | `/opt/trader-ia/fx-costs/run_collector.sh` | `broker_costs` |

Conséquence pour la contention : `fx_normalize_fills.py` (minutes 05 et 35) et les minuteurs des lots lisent ou
écrivent autour de `ag1_v4_consensus.duckdb` ; en tenir compte avant de déplacer AG1 (17:10) ou AG1-PF (H+15).
