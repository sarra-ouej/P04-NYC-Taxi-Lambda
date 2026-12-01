# P04 — Architecture Big Data Lambda

## Présentation du projet
Le projet P04 met en œuvre une architecture Lambda appliquée aux données NYC Taxi TLC. Il combine le traitement batch pour construire des profils historiques de demande et le traitement streaming pour analyser des observations en temps réel ou rejouées et générer des alertes.

## Séparation des données
- **TRAIN / historique :** janvier et février 2025
- **TEST / REPLAY :** mars 2025
- Les données de mars ne doivent pas contaminer la génération des profils historiques.

## Architecture
- **Couche Batch :** HDFS, Hadoop MapReduce MR1 et MR2.
- **Couche Speed / Streaming :** Kafka Producer/Replayer, Kafka Consumer et fenêtres basées sur l'event-time.
- **Couche Alertes :** comparaison des observations streaming avec les profils historiques MR2.
- **Couche Serving :** état runtime conservé dans SQLite et tableau de bord Streamlit.

Le diagramme est disponible dans `architecture_lambda.mmd`.

## Tableau de bord
Les cinq sections examinées :
1. Vue d'ensemble
2. Demande historique
3. Monitoring Streaming
4. Monitoring des alertes
5. Monitoring technique du pipeline

Lancement depuis la racine du projet, environnement et dépendances installés :
```powershell
python -m streamlit run .\dashboard\app.py
```

## Validation du transport Kafka
Un test isolé Producer → Kafka → Consumer indépendant a été exécuté sur un topic de validation. Trois messages ont été envoyés à la partition 0 et reçus dans le même ordre.

Offsets observés :
- validation-1 : 0
- validation-2 : 1
- validation-3 : 2

Résultat : **ORDER TEST : PASS**

Un premier test réparti sur plusieurs partitions a montré un ordre de réception différent. C'est un comportement attendu : Kafka garantit l'ordre à l'intérieur d'une partition, pas entre plusieurs partitions.

## Résultats de validation — instantané de session
- Profils historiques MR2 chargés : **36 429**
- Observations runtime SQLite : **14 994**
- Alertes stockées : **467**
  - NORMAL : 331
  - HIGH DEMAND : 126
  - INSUFFICIENT REFERENCE : 10
- Dernière jointure du run observé : **467 observations / 467 alertes / 0 alerte manquante**
- Vérification d'intégrité SQLite : **ok**
- Test isolé de régression State Store (compteur finalized) : **PASS**
- Tests event-time / watermark précédemment rapportés : **8/8 PASS**
- Test de transport Kafka isolé : **PASS**

Ces résultats correspondent aux sorties observées pendant la session de travail ; ils ne représentent pas une nouvelle exécution complète.

## Commandes principales
Les commandes exactes de lancement Hadoop/HDFS/MR1/MR2 dépendent des scripts et de la configuration du projet. Reprendre les commandes déjà validées dans le projet plutôt que d'en inventer.

Points d'entrée/configurations :
- Producteur/replay : `kafka\producer\producer_config.py`
- Configuration Consumer : `kafka\consumer\consumer_config.py`
- Consumer : `kafka\consumer\consumer.py`
- Dashboard : `python -m streamlit run .\dashboard\app.py`

**Précaution :** Ne pas lancer un replay de mars sur le topic principal ni démarrer le Consumer principal sans intention. Préserver les offsets Kafka, les topics, les groupes de consommateurs et la base SQLite.

## Déroulement de la démonstration
Consulter `checklist_demo.md`.

## État final
Les composants principaux du pipeline et le dashboard sont implémentés. Des preuves de validation issues des exécutions précédentes sont disponibles. Les tâches restantes sont la mise en forme des preuves, la vérification des commandes exactes de lancement et la répétition de la démonstration.
