# Registre des traitements (RGPD art. 30) — SurgeCity
 
| Traitement | Finalité | Base légale | Données | Durée | Destinataires | Mesures |
|---|---|---|---|---|---|---|
| Gestion des réservations (CDC) | Mesurer l'annulation, la demande réelle | Intérêt légitime / contrat | identifiants internes, zones, statut, montant | 180 j (Silver), 30 j (Bronze) | Équipe data | Colonnes d'identité exclues à la source (Debezium), pseudonymisation SHA-256 salé dès Silver |
| Courses TLC (open data) | Prévision de la demande | Données ouvertes (sans identité) | zones, horaires, montants | 365 j | Équipe data | Aucune donnée personnelle |
| Prévisions et surge | Aide à la décision d'exploitation | Intérêt légitime | agrégats par zone | 90 j | Exploitation | Agrégation par zone (pas de profilage individuel) |
 
## Droits des personnes
- **Effacement** : `DELETE` dans PostgreSQL -> événement CDC `op=d` -> suppression Silver `passengers` + dé-liaison des réservations (`passenger_key = NULL`).
- **Minimisation** : noms, emails, téléphones, permis ne quittent jamais la base source.
- **Limitation de conservation** : `governance/retention_purge.py` (selon `data_dictionary.yml`).
- **Traçabilité** : catalogue (`docs/DATA_CATALOG.md`), historique Git, journal Delta (time travel).
