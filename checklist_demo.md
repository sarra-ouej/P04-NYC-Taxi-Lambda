# P04 — Checklist de démonstration

## Avant la démonstration
- [ ] Ouvrir le dossier projet et vérifier la disponibilité des services nécessaires.
- [ ] Rappeler la séparation TRAIN / TEST : janvier–février 2025 et mars 2025.
- [ ] Confirmer la disponibilité des profils historiques (instantané de validation : 36 429).
- [ ] Ne pas démarrer un replay ou un consumer principal involontairement.
- [ ] Préserver les offsets Kafka, les groupes de consommateurs et la base SQLite.

## Ordre de démonstration
1. [ ] Présenter le dataset NYC Taxi TLC et la séparation TRAIN/TEST.
2. [ ] Montrer le stockage HDFS.
3. [ ] Expliquer l'agrégation MR1.
4. [ ] Présenter les profils historiques MR2.
5. [ ] Montrer la configuration Producer/Replayer Kafka (sans lancer de replay risqué).
6. [ ] Expliquer le Consumer et les fenêtres event-time / watermark.
7. [ ] Présenter les catégories d'alertes et le principe de comparaison aux profils.
8. [ ] Ouvrir le dashboard Streamlit.
9. [ ] Visiter la Vue d'ensemble.
10. [ ] Visiter Demande historique.
11. [ ] Visiter Monitoring Streaming.
12. [ ] Visiter Monitoring alertes.
13. [ ] Visiter Monitoring technique.

## Captures d'écran à prendre
- [ ] HDFS / NameNode ou sortie dataset.
- [ ] Exécution / résultat MR1.
- [ ] Résultat MR2 et nombre de profils.
- [ ] Preuve Kafka/Consumer d'un run déjà validé.
- [ ] Résumé des alertes (NORMAL / HIGH DEMAND / INSUFFICIENT REFERENCE).
- [ ] Dashboard — Vue d'ensemble.
- [ ] Dashboard — Demande historique.
- [ ] Dashboard — Monitoring Streaming.
- [ ] Dashboard — Monitoring alertes.
- [ ] Dashboard — Monitoring technique.

## Conclusion à présenter
Le projet associe un traitement batch pour construire les profils historiques et un traitement streaming basé sur l'event-time pour surveiller les observations. Le moteur d'alertes compare les observations aux profils MR2, enregistre les résultats dans SQLite et les expose dans le dashboard Streamlit.
