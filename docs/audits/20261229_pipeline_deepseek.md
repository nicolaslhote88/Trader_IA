# Constat du 29 décembre 2026 — chaîne d'analyse arrêtée faute de crédit DeepSeek

Relevé en lecture seule sur le VPS le 29/12/2026 vers 11:10 (Paris), pendant la revue du contexte du projet.
Aucune modification n'a été faite sur le VPS.

## Faits validés

| Constat | Source |
|---|---|
| Six workflows échouent sur leur nœud DeepSeek avec « Payment required / Insufficient Balance » : `AG2-V3 — Technical Held+Core`, `AG2-V3 — Technical Universe Coverage`, `AG4-V3 - News Watcher`, `AG4_Spé-V2`, `AG4_Spé-Finnhub-V1`, `AG4_Spé-IBKR-V1` | `execution_data` n8n, exécutions 29980 à 29991 (28–29/12) |
| `AG4_Spé-V2` : dernier run réussi le 16/12 à 10:05 UTC ; 34 runs en erreur ensuite | `ag4_spe_v2.duckdb.run_log` |
| `AG4-V3` : dernier run réussi le 17/12 à 05:45 UTC ; runs suivants `CRASHED` ou restés `RUNNING` | `ag4_v3.duckdb.run_log` |
| AG2 : dernières décisions IA APPROVE/REJECT le 17/12 ; uniquement `SKIP` depuis le 18/12 ; runs `STALE` du 18 au 24/12 | `ag2_v3.duckdb.technical_signals`, `run_log` |
| AG1 : dernière décision le 18/12 à 17:10 ; run du 28/12 bloqué par `AG1_V4_LIVE_PREFLIGHT_BLOCKED` (compte non aligné) ; dernier ordre exécuté le 16/12 | `ag1_v4_consensus.duckdb`, exécution n8n 29962 |
| IBKR réel reconnecté et aligné le 29/12 à 09:46 | broker `/health` |
| AG3, AG5 à AG8, YF-ENRICH, AG1-PF : runs réussis | n8n, `run_log` |
| n8n ne conserve que 72 h d'exécutions | `EXECUTIONS_DATA_MAX_AGE=72` |

## Hypothèses

- Le solde DeepSeek est épuisé depuis le 16–17/12. L'erreur n'est prouvée que du 26 au 29/12 ; les dates
  antérieures sont déduites des `run_log`.
- La voix `deepseek-v4-pro` d'AG1 échouera aussi si elle dépend du même compte. Non vérifié.
- L'alerte de santé AG4_Spé a-t-elle été envoyée et vue ? Non vérifié.

## Conséquences

- Depuis le 16–18/12, AG1 n'aurait disposé ni de news analysées récentes ni de revues techniques IA.
  Du 21 au 28/12, la perte de la session IBKR réelle a empêché tout run AG1.
- Avec IBKR rétabli, le prochain run AG1 (17:10) s'exécute sur des données techniques et de news anciennes.
  Le comportement exact d'AG1 dans ce cas n'a pas été vérifié ; les limites de fraîcheur de 96 h devraient
  bloquer les entrées, pas nécessairement les sorties.
- Deux pannes distinctes se sont superposées pendant douze jours sans alerte.

## Décisions attendues de Nicolas

1. Recharger le compte DeepSeek, ou suspendre AG1 tant que la chaîne n'est pas rétablie.
2. Faire ajouter une alerte sur refus de paiement d'un fournisseur IA et sur chaîne d'analyse périmée.

## Actions restantes après recharge

- Vérifier un run réussi de chacun des six workflows, puis la fraîcheur AG2 des valeurs détenues.
- Vérifier la présence de trois propositions valides au premier run AG1.
- Laisser les runs `RUNNING` orphelins se régulariser par les mécanismes existants ; ne rien écrire en base.
