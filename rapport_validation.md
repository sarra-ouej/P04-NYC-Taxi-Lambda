# P04 — Rapport de validation (instantané de session)

> Ce document consolide les résultats précédemment observés. Il ne constitue pas une nouvelle exécution complète du pipeline.

## Résultats
| Élément | Résultat observé |
|---|---:|
| Profils MR2 chargés | 36 429 |
| Observations SQLite | 14 994 |
| Alertes SQLite | 467 |
| NORMAL | 331 |
| HIGH DEMAND | 126 |
| INSUFFICIENT REFERENCE | 10 |
| Observations du dernier run joint | 467 |
| Alertes du dernier run joint | 467 |
| Alertes manquantes dans la jointure | 0 |

## Validations précédemment rapportées
- `PRAGMA integrity_check` SQLite : `ok`
- Test isolé State Store / finalized-count : PASS (count=1, observations=1, active windows=0)
- Tests event-time / watermark : 8/8 PASS (rapportés précédemment)
- Test transport Kafka : PASS, 3 messages sur partition 0, offsets 0/1/2, réception dans l'ordre attendu.

## Observation sur l'ordre Kafka
Le premier test de transport, avec des messages répartis sur plusieurs partitions, a reçu les messages dans un ordre différent. C'est attendu : Kafka garantit l'ordre au sein d'une partition. Le second test, qui a forcé les messages sur la partition 0, a réussi.

## Points de vigilance
- Un run Consumer antérieur a été interrompu. Il ne doit pas être présenté comme une exécution terminée proprement.
- Des nombres élevés d'événements tardifs ont été observés lors de runs antérieurs ; ils sont consignés mais ne sont pas déclarés comme un défaut sans analyse supplémentaire.
- Une différence de capture sur la page Alert Monitoring du dashboard a été observée. La requête et les données SQLite ont été inspectées, mais la cause de la divergence des captures n'a pas été confirmée.
- Ne pas lancer le Consumer principal ou le replay uniquement pour capturer des écrans pendant la finalisation.

## État de finalisation
Le cœur du projet et les éléments de validation sont disponibles. Les dernières tâches concernent la documentation, les captures de preuve et la répétition de la démonstration.
