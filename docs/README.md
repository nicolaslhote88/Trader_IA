# Documentation Trader_IA

**Mise à jour de l'index : 2026-12-29** (refonte du contexte : `AGENTS.md` raccourci, historique daté déplacé
dans `operations/JOURNAL_LIVE.md`, ajout de novembre et décembre). État du jour : chaîne d'analyse en panne
faute de crédit DeepSeek, voir [constat du 29 décembre](audits/20261229_pipeline_deepseek.md).

Index mis à jour le 2026-10-06 (audit et correction de la couverture de tradabilité). Les documents datés dans `audits/`
et `operations/` conservent volontairement les faits observés à leur date ; les
documents ci-dessous décrivent l'état courant.

## Points d'entrée

| Besoin | Référence |
|---|---|
| État fonctionnel du système | `architecture/etat_des_lieux.md` |
| Instructions et garde-fous (Codex, Claude) | `../AGENTS.md` |
| Historique daté des mises en production | `operations/JOURNAL_LIVE.md` |
| Plan de transformation en 15 lots, réceptions, points d'exploitation | `../snapshots/pilotage_prive/` (hors Git) |
| Dashboard de pilotage (refonte du 27/11) | `operations/20261127_dashboard_refonte_pilotage_deploy.md`, `specs/dashboard_refonte_pilotage_v1/` |
| Connexion IBKR réelle | `audits/20261229_ibkr_connexion_audit.md`, `operations/20261229_ibkr_live_guard_alert_deployment.md` |
| Architecture du contexte global | `architecture/global_context_architecture.md` |
| Contrats AG5–AG9 | `architecture/ag5_ag9_data_contracts.md` |
| Scoring du contexte global | `architecture/global_context_scoring.md` |
| Liens AG1 ↔ dashboard | `operations/SYSTEM_LINKS_AND_PARITY.md` |
| Crons et contention DuckDB | `operations/SCHEDULING_AND_LOAD.md` |
| Déploiement VPS | `operations/deploy.md` |
| Investigation n8n | `operations/runbook_n8n_investigation.md` |
| Accès VPS | `operations/vps-access.md` |
| Variables d'environnement | `operations/env_vars.md` |
| Exécution et approbation IBKR | `operations/ibkr_execution.md`, `operations/order_approval_deploy_notes.md` |

## Derniers changements live

- 🔴 Panne ouverte : nœuds DeepSeek refusés pour solde insuffisant, news et revues techniques IA arrêtées depuis le 16–18 décembre : [constat du 29 décembre](audits/20261229_pipeline_deepseek.md).

- Connexion IBKR : cause des échecs de login réel corrigée (sonde Docker), alerte Telegram, contrôle de 07:00 sans login, refus d'ordre si mauvais compte : [audit](audits/20261229_ibkr_connexion_audit.md) · [déploiement et rollback](operations/20261229_ibkr_live_guard_alert_deployment.md).

- Dashboard de pilotage : Cockpit et cinq espaces : [déploiement du 27 novembre](operations/20261127_dashboard_refonte_pilotage_deploy.md).

- Plan de transformation : lots 1 à 15 déployés entre le 20 et le 26 novembre (mesures, recherche simulée, évaluation prospective). Documents hors Git dans `../snapshots/pilotage_prive/` ; résumé dans `../AGENTS.md` § Plan de transformation.

- Évaluation des actualités : [plan du 2 novembre](audits/20261102_jev_news_evaluation_plan.md).

- Maintenance DuckDB : défragmentations des [9 octobre](operations/20261009_duckdb_fleet_defrag.md) et [22 octobre](operations/20261022_duckdb_fleet_defrag.md).

- Tradabilité : couverture AG2 quotidienne de tout l’univers hors quarantaine, réparation des historiques courts, alias de données vérifiés et fraîcheur dashboard alignée sur R8 : [audit du 6 octobre](audits/20261006_tradability_audit.md) · [déploiement et preuves](operations/20261006_tradability_deployment.md).

- AG2 : revue des positions détenues même H1 neutre, fraîcheur de séance, D1 US corrigée, dernier créneau 16:41 et affichage Non analysé/devise native : [déploiement du 5 octobre](operations/20261005_ag2_held_review_deployment.md).

- Fiche historique datée raccordée aux trois modèles AG1 sur demande explicite : [déploiement réel du 4 octobre](operations/20261004_ag1_historical_evidence_live.md). Version publiée vérifiée ; premier cron enrichi à observer. Les résultats de simulation restent documentés sans revendication de performance.

- Collectes historiques AG3 et modèle en shadow, réutilisant Yahoo : [déploiement du 4 octobre](operations/20261004_ag3_predictive_pipeline_deployment.md). Aucune influence sur les décisions ; limites de couverture et résultats du test explicites.

- Fondamental : unités et absences corrigées, 527 derniers relevés recalculés, dashboard détaillé et fiche factuelle AG1 : [déploiement du 3 octobre](operations/20261003_ag3_fundamental_evidence_deployment.md). À cette date, prédictif non entraîné ; état remplacé par la note du 4 octobre.

- News : Grok remplacé par DeepSeek Flash, RSS officiels DSY/Fast Retailing, horaires et supervision corrigés : [déploiement du 27 septembre](operations/20260927_news_free_flash_remediation.md).

- AG1 V4 : Opus 5.5 via Messages API adaptative et GPT-6 Sol via Responses API,
  replay isolé et publication vérifiés :
  [migration du 25 septembre 2026](operations/20260925_ag1_opus55_gpt6sol_migration.md).

- Contrat de performance, positions, préflight, comparaison EUR et horaires US :
  [corrections du 14 septembre 2026](operations/20260914_performance_contract_remediation.md).

- AG5–AG8, synthèse atomique et pack consultatif AG1 :
  `operations/20260805_ag5_ag8_global_context_live_deploy.md`.
- Remédiation de la qualité des sources AG5–AG8 :
  `operations/20260806_ag5_ag8_data_quality_remediation.md`.
- AG9 dormant sans abonnement payant :
  `operations/20260805_ag9_dormant_free_tier.md`.
- Contrat multi-modèles AG1 V4 :
  `operations/20260730_ag1_v4_deepseek_output_contract_fix.md`.
- Migrations DeepSeek AG2 et AG4_Spé : documents `operations/20260730_*deepseek*`.
- Migration DeepSeek V4 Flash hors AG1 :
  `operations/20260810_deepseek_v4_flash_migration.md`.
- Navigation métier simplifiée du dashboard :
  `operations/20260810_dashboard_navigation_reorganization.md`.
- Vue unique et visuelle du contexte de marché AG5–AG8 :
  `operations/20260810_global_context_single_view_redesign.md`.
- Contrat d'exécution AG1, ticks IBKR et alertes structurées :
  `operations/20260810_ag1_execution_contract_remediation.md`.
- Rotation AG2 et faux succès n8n :
  `operations/20260806_ag2_batch_rotation_cursor_fix.md`.
- Statuts H1 AG2 et restauration du funnel pré-tradable :
  `operations/20260806_ag2_h1_soft_stale_fix.md`.

## Statut synthétique

- Actions/ETF : live réel via AG1 V4, consensus GPT-6 Sol / DeepSeek V4 Pro /
  Claude Opus 5.5.
- AG2 : split Held+Core/Watchlist, rotation transactionnelle active et seuil
  dur H1/D1 aligné à 96 h avec AG1/dashboard.
- AG3 : split Held+Core/Watchlist, yfinance sans LLM.
- AG4_Spé : Boursorama, Finnhub et IBKR analysés avec DeepSeek V4 Flash.
- AG5–AG8 : actifs et consultatifs ; AG9 : dormant.
- Forex trading : désactivé.
- Plan de transformation : lot 13 en observation jusqu'en mai 2027, lot 14 (pilote réel) en attente d'un mandat, lot 15 sans retrait effectué.
- Au 2026-12-29 : compte réel reconnecté ; AG2 (revue IA) et les quatre workflows de news en erreur de paiement DeepSeek.

Les rapports antérieurs restent utiles pour la traçabilité, mais leur section
« reste à faire » ne prévaut jamais sur `AGENTS.md`, le présent index et les
notes d'opération plus récentes.
