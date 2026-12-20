# Catalogue de données SurgeCity (généré)

| Couche | Table | Propriétaire | PII | Rétention (j) | Colonnes |
|---|---|---|---|---|---|
| bronze | tlc_trips_batch | A | none | 365 | 14 |
| bronze | tlc_trips_stream | A | none | 30 | 7 |
| bronze | cdc_raw | A | restricted | 30 | 7 |
| bronze | zones | A | none | 365 | 6 |
| bronze | weather | A | none | 365 | 6 |
| bronze | calendar | A | none | 365 | 4 |
| silver | trips_batch | A | none | 365 | 16 |
| silver | trips_speed | A | none | 90 | 16 |
| silver | zones | A | none | 365 | 4 |
| silver | weather | A | none | 365 | 4 |
| silver | calendar | A | none | 365 | 2 |
| silver | bookings | A | pseudonymised | 180 | 12 |
| silver | passengers | A | pseudonymised | 180 | 5 |
| silver | drivers | A | pseudonymised | 180 | 6 |
| quarantine | trips_batch | A | none | 30 | 18 |
| quarantine | trips_speed | A | none | 30 | 18 |
| gold | demand_batch | B | none | 365 | 6 |
| gold | demand_speed | B | none | 90 | 7 |
| gold | demand_serving | B | none | 365 | 4 |
| gold | features | B | none | 365 | 19 |
| gold | cube_demand | B | none | 365 | 8 |
| gold | booking_kpis | B | none | 365 | 6 |
| gold | predictions | B | none | 90 | 8 |
