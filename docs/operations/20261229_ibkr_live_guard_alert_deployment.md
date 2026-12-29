# IBKR live : alerte, contrôle de 07:00 et blocage des ordres — LIVE 29/12/2026

Déployé avec l'accord de Nicolas. Cause et rétablissement du live : `docs/audits/20261229_ibkr_connexion_audit.md`.

## Ce qui change

| Lot | Avant | Maintenant |
|---|---|---|
| Alerte | Webhook vide, rien ne partait | Telegram après 5 min de coupure, rappel toutes les 4 h, message au retour. Sans son de 22 h à 7 h. |
| Tâche de 07:00 | IBeam ouvrait une session paper | `ibkr-live-check.timer` : 3 contrôles espacés de 60 s, puis alerte. **Aucun login.** |
| Ordres | Aucun contrôle du compte dans le broker | Tout ordre est refusé (`ORDER_BLOCKED_ACCOUNT_NOT_ALIGNED`) si le compte connecté n'est pas le compte configuré, ou si le contrôle échoue. |
| `/health` | `manual_login_required` effacé même en paper | Levé seulement quand le bon compte est connecté. Nouveaux champs `live_ok`, `live_last_ok_at`, `live_down_since`, `live_down_reason`. |

Le blocage est posé dans `CPAPIClient.place_orders`, seul point d'envoi : il couvre les actions, le Forex et les ordres approuvés sur Telegram.

## Fichiers

- Broker : `services/ibkr-broker/app.py`, `cpapi_client.py`, `tests/test_live_session_guard.py`
- Workflow n8n `IBKR — Live Session Alert` (`IBKRLIVEALERT001`) : `services/ibkr-broker/n8n/ibkr_live_session_alert.json`. L'adresse secrète y est remplacée par `__SECRET_PATH__` ; la vraie est dans le `.env` du VPS.
- Tâche : `infra/vps_hostinger_config/ibkr_live_check.sh` et `systemd/ibkr-live-check.*`. Journal : `/var/log/ibkr_live_check.log`
- `.env` : `IBKR_ALERT_WEBHOOK_URL` renseigné, `IBKR_ALERT_COOLDOWN_SECONDS=14400`. Délai avant alerte : 300 s par défaut dans le code (`IBKR_ALERT_DOWN_AFTER_SECONDS`, à ajouter au compose pour le modifier).
- Ancienne tâche : `infra/vps_hostinger_config/_retired/`. **Ne pas la remettre.**

## Vérifié

- 17 tests locaux réussis ; tests du nouveau dispositif réussis aussi dans l'image du VPS.
- Sur le vrai gateway, sans envoyer d'ordre : compte live accepté, autre compte refusé.
- Message de test exécuté par n8n vers Telegram. Événement inconnu : rien n'est envoyé.
- Contrôle de 07:00 lancé une fois : `live_ok`.
- Session live conservée pendant tout le déploiement.

## Non vérifié

- Une vraie coupure du live : simulée dans les tests seulement, pour ne pas fermer la session.

## Limites

- L'alerte passe par n8n : si n8n est arrêté, rien ne part. Le broker réessaie à chaque contrôle.
- Live coupé = plus de cours IBKR de secours. Avant, la session paper pouvait en fournir.

## Retour arrière

```bash
B=/root/backup_ibkr_20261229/lot234; S=/opt/trader-ia/services/ibkr-broker
# Broker
cp -p $B/app.py $B/cpapi_client.py $S/ && cd /docker/yfinance && docker compose build ibkr-broker && docker compose up -d --no-deps ibkr-broker
# Alerte seule : vider IBKR_ALERT_WEBHOOK_URL dans .env, puis relancer la derniere commande
# Controle de 07:00
systemctl disable --now ibkr-live-check.timer
```
