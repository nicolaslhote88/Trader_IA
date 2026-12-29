# Audit de la connexion IBKR live — 29/12/2026

Heures de Paris, sauf mention UTC. Les sections 1 à 10 décrivent l'audit, fait en lecture seule.

## 0. Résultat : live rétabli le 29/12 à 09:46

- **Lot 1 appliqué** vers 09:38, avec l'accord de Nicolas : une ligne du compose, `ibkr-gateway` recréé.
- **VPS redémarré** à 09:39 (demande de Nicolas) : noyau 6.8.0-155, mêmes conteneurs et mêmes minuteurs qu'avant.
- **Un seul login, réussi** : IB Key, `sso/validate 200`. L'attente de la 2FA a duré 34 s sans aucun rechargement de la page. Avec l'ancien contrôle (toutes les 30 s), cette attente aurait été interrompue. **H7 est confirmée en pratique.**
- **Contrôles** : compte U25651155, `aligned:true`, `gateway_is_paper:false`, `manual_login_required:false`, `last_tickle_ok:true`. 7 positions lues, aucun ordre ouvert.
- `trader-economic@market` puis `@report` relancés : succès.
- **Sauvegarde** : `/root/backup_ibkr_20261229` (compose, journaux du gateway, état avant redémarrage).
- **Lots 2 à 4 déployés** le 29/12 : `docs/operations/20261229_ibkr_live_guard_alert_deployment.md`.
- **Reste ouvert** : tenue de la session à vérifier le 30/12.

## 1. Conclusion

Le contrôle de santé Docker de `ibkr-gateway` perturbe le login live. Toutes les 30 s, il charge `https://localhost:5000`, qui redirige vers `/sso/Login`. IBKR ouvre alors une nouvelle session de login, et le gateway la substitue à celle du navigateur. Si la 2FA n'est pas terminée avant ce passage, l'approbation arrive sur une session que la page n'interroge plus.

Statut : mécanisme **prouvé** côté gateway. Son rôle dans les échecs live est **très probable**, à confirmer par un seul login après correction.

## 2. Preuves

1. **Code du gateway** (décompilé) : `CookieManager` est unique pour tous les clients ; `HttpProxy.internalProxy` remplace les cookies du navigateur par ceux de ce bocal commun.
2. **Journaux** : chaque `/sso/Login` du contrôle de santé pose un nouveau `JSESSIONID`, y compris pendant l'attente de la 2FA.
3. **28/12, 14:00:07** : login abouti (`Dispatcher 302`, 07.369 s), rechargement par le contrôle de santé (07.561 s), session refusée (`sso/validate 401`, 07.671 s).
4. **Maquette** : vrai gateway face à un faux IBKR, 3 essais par cas.

| Cas | Approbation vue par la page |
|---|---|
| Contrôle actuel (`GET /`) | 0 / 3 |
| Contrôle corrigé (`GET /demo/index.html`) | 3 / 3 |
| Aucun contrôle pendant l'attente | 3 / 3 |

Limite de la maquette : elle suppose qu'IBKR rattache la 2FA au `JSESSIONID`. C'est cohérent avec les journaux, mais IBKR ne le documente pas.

### Essais live relevés dans les journaux

| Essai | 1er rechargement après le début | Résultat |
|---|---|---|
| 15/12 07:11 | aucun avant la fin (13 s) | **Succès**, compte U25651155, IB Key (`SFT 5.2a`) |
| 22/12 11:47 | 19 s | Échec |
| 22/12 11:54 | 15 s | Échec |
| 22/12 12:04 | 7 s | Échec |
| 22/12 12:17 | 19 s | Échec |
| 22/12 18:01 | 14 s | Échec |
| 23/12 10:24 | 5 s | Échec |
| 28/12 13:59 | 13 s, au moment de la validation | Login abouti, puis 401 |
| 28/12 14:06 | 20 s | Échec |
| 28/12 14:12 | 12 s | Échec |
| 29/12 08:45 | 8 s | Échec |
| 29/12 08:49 | 18 s | Échec |

### Ce que cette cause n'explique pas

- L'absence de notification le 29/12.
- Les échecs où le rechargement arrive après 18 à 20 s ne s'expliquent que si l'approbation a été plus lente que les 13 s des deux logins aboutis. L'heure des approbations n'est pas connue.

## 3. Hypothèses du brief

| Hypothèse | Verdict | Motif |
|---|---|---|
| H1 passkey par défaut | Très affaiblie | La page n'interroge toutes les 3 s que si IBKR a choisi IB Key. L'enchaînement sans délai indique une seule méthode proposée. IB Key inactif **sur le téléphone** reste possible pour le 29/12. |
| H2 trop d'essais | Ouverte | Pourrait expliquer l'absence de notification. |
| H3 conflit de sessions | Affaiblie | Échecs aussi sur gateway fraîchement redémarré. |
| H4 gateway dépassé | Écartée | Version installée = dernière version publiée par IBKR (24/04/2023). Même gateway et même configuration le 15/12. |
| H5 adresse IP du VPS | Écartée au 15/12 | Login live réussi depuis cette machine. |
| **H7 contrôle de santé** | **Retenue** | Section 2. |

À noter : IBKR a modifié le script de sa page de login le 15/12 à 16:50, après le dernier succès durable. Effet sur les échecs non établi.

## 4. Corrections apportées au brief

- Dernier login live durable : **15/12**, pas 07/12.
- La coupure vers 07:08 concerne les sessions **paper** (environ 24 h, une fois 48 h). La session live a tenu du 15/12 07:11 au 21/12 00:04, soit près de 5 jours et 17 h.
- `ibkr_daily_auth.sh` **réessaie** (07:00, 07:10, 07:20), mais s'arrête dès qu'une session paper s'ouvre.
- `[masqué]` dans les journaux = identifiant interne d'IBKR pour l'alias `[masqué]`. Ce n'est pas un troisième compte.

## 5. Sécurité des ordres sans session live

- **AG1 est protégé** : le nœud `2B - Init Run Context` arrête l'exécution si le compte n'est pas aligné. Exécution du 28/12 17:10 en erreur au démarrage ; aucun ordre dans le journal du broker depuis le 18/12.
- **Le broker ne l'est pas** : `/orders/equity` et `/orders/approvals/{id}/approve` ne contrôlent pas `aligned`. Ils visent `U25651155`, qu'une session paper devrait refuser (non testé).
- Conséquence : aucune vente possible tant que le live est coupé.

## 6. Pourquoi aucune alerte

1. `IBKR_ALERT_WEBHOOK_URL` est vide : `_send_manual_login_alert` sort sans rien envoyer.
2. `/health` efface `manual_login_required` dès que `authenticated=true`, même sur le compte paper.
3. Le workflow AG1 n'a pas de workflow d'erreur configuré.

## 7. Conformité aux préconisations IBKR

| Point | Préconisation | État |
|---|---|---|
| Méthode pour un particulier | Client Portal Gateway | Conforme |
| Version | Dernière publiée | Conforme |
| Maintien de session | `/tickle` environ chaque minute | Conforme (55 s) |
| Reprise | `/iserver/auth/ssodh/init` | Conforme |
| 2FA | IB Key oui, passkey non | Conforme |
| Navigateur | Sur la même machine que le gateway ; bureau à distance non pris en charge | **Écart** : tunnel SSH depuis le PC |
| Login automatisé | Non pris en charge | **Écart** : IBeam, de plus avec l'identifiant paper |
| Durée de session | 24 h maximum annoncées | Observé plus long ; ne pas compter dessus |

`conf.yaml` n'a pas été comparé octet par octet à celui du zip officiel (non téléchargé).

Sources : [limites du gateway](https://www.interactivebrokers.com/docs/web-api/authentication/cpgw/limitations-of-the-client-portal-gateway), [FAQ gateway](https://www.interactivebrokers.com/docs/web-api/authentication/cpgw/client-portal-gateway-faq), [FAQ sessions](https://www.interactivebrokers.com/docs/web-api/authentication/faq), [passkeys](https://www.interactivebrokers.com/campus/trading-lessons/launching-and-authenticating-the-gateway/), [IB Gateway](https://www.interactivebrokers.com/docs/tws-api/doc/architecture/the-trader-workstation/the-ib-gateway).

## 8. Lot 1 : corriger le contrôle de santé (accord de Nicolas requis)

Une ligne dans `/docker/yfinance/docker-compose.yml`. La page visée est servie localement, sans contact avec IBKR.

```diff
-urlopen(\"https://localhost:5000\", context=ctx, timeout=5)
+urlopen(\"https://localhost:5000/demo/index.html\", context=ctx, timeout=5)
```

Vérifié à blanc : syntaxe valide, seul `ibkr-gateway` serait recréé, nouvelle sonde OK dans le conteneur actuel.

Application :

```bash
umask 077
B=/root/backup_ibkr_20261229; mkdir -p $B
cp -p /docker/yfinance/docker-compose.yml $B/
docker cp ibkr-gateway:/srv/clientportal.gw/logs $B/gw_logs   # perdus sinon a la recreation
sed -i 's#urlopen(\\"https://localhost:5000\\", context#urlopen(\\"https://localhost:5000/demo/index.html\\", context#' /docker/yfinance/docker-compose.yml
diff $B/docker-compose.yml /docker/yfinance/docker-compose.yml   # une seule ligne attendue
cd /docker/yfinance && docker compose up -d --no-deps ibkr-gateway
```

Contrôle avant login : conteneur `healthy`, et aucun `GET /sso/Login` dans le journal pendant 2 min.

Retour arrière : recopier `$B/docker-compose.yml`, puis relancer la dernière commande.

Effet : la session paper actuelle se ferme.

## 9. Test de validation : un seul login

1. Nicolas vérifie dans IBKR Mobile > Authentification à deux facteurs qu'IB Key est actif pour `[masqué]`.
2. Il ferme ses autres sessions IBKR, puis se connecte via le tunnel, sélecteur sur **Live**.

| Résultat | Lecture |
|---|---|
| Notification approuvée, compte U25651155 | H7 confirmée |
| Pas de notification, mais QR code accepté | H7 confirmée ; problème de notification à traiter à part |
| Ni notification ni QR code | Téléphone ou compte : réactiver IB Key, sinon support IBKR |
| Approbation OK mais page bloquée | H7 insuffisante : essayer le gateway officiel sur le PC |

## 10. Suites proposées, après rétablissement

- **Lot 2, alerte** : renseigner un webhook Telegram et corriger l'effacement du drapeau dans `/health`.
- **Lot 3, tâche de 07:00** : tester `aligned` et alerter, sans ouvrir de session paper. À vérifier avant : le secours de cours D1 passe par le broker et profite peut-être de cette session.
- **Lot 4, broker** : refuser tout ordre si `aligned` est faux (garde d'exécution, décision explicite de Nicolas).
- **Solution durable** : garder le Client Portal Gateway corrigé. Avec environ un login par semaine observé, IB Gateway n'apporte pas de gain net et impose une interface graphique et une réécriture partielle du broker. À revoir si la durée observée ne se confirme pas.
