# SMARD-Erweiterung

SMARD ergänzt die monatlichen Ember-Daten um einen täglichen Abruf von Viertelstunden für Deutschland. Der Pilot vom 5.–11. Januar 2026 umfasst sechs Reihen zur realisierten erneuerbaren Erzeugung, sechs zur Erzeugungsprognose, vier zum realisierten Verbrauch, zwei zur Verbrauchsprognose und einen Day-Ahead-Preis für die Gebotszone DE-LU.

## Einbindung in das bestehende Projekt

| Bereich | Vorhandener Baustein | Umsetzung für SMARD |
|---|---|---|
| Abruf | `src/ingestion/ember_client.py` und `run_ingestion.py` für monatliches JSON | Eigener Client und CSV-Prüfung in `src/ingestion/smard_client.py`. Dieses Modul enthält die fünf Exporte, ihre Spalten, Einheiten und Modul-IDs. |
| Speicherung | `s3_writer.py` für Ember-Bronze und `silver_writer.py` für Parquet | Original-CSV unter `bronze/smard/` je Export, Liefertag und Prüfsumme ablegen. Identische Bytes wiederverwenden. Abrufzeit und Quellkennung speichern. Silver getrennt unter `silver/smard/` schreiben. |
| Datenmodell und Qualität | Gold-Snapshots, Glue-Katalog und Athena-Prüfungen | SMARD-eigene Definitionen für Lieferintervall, Gebiet, Technologie und fünf Faktentabellen. Schlüssel, Zeitabdeckung, Einheiten und fachliche Summen prüfen. |
| Auswertung | `src/analytics/publish_marts.py`, `mart_config.py` und SQL | Fünf SMARD-Auswertungen für Erzeugung und Verbrauch, Preise, Marktwert, Prognosefehler und Residuallast ergänzen. |
| Betrieb | Ember-DAG, Slack-Benachrichtigungen und Terraform für S3, Glue, Athena und Monitoring | Separater täglicher SMARD-DAG. Bestehende Benachrichtigung wiederverwenden. Benötigte Rechte und Kosten vor einem Test in AWS anhand der tatsächlichen Laufzeitrolle prüfen. |

## Reihenfolge und Abnahme

1. **CSV-Abruf und Datenvertrag.** Alle fünf Exporte mit Berlin-Liefertagen und exklusivem Enddatum abrufen. Beginn und Ende in UTC, lokale Originalangaben und UTC-Versatz erhalten. Die Reihenfolge gegen das erwartete UTC-Raster prüfen. Beim Herbstwechsel wiederholen sich die lokalen Angaben. Werte als Dezimalzahlen übernehmen. Lücken, falsche Einheiten oder unerwartete Intervalle führen zu einem Fehler.
2. **Versionen und Tabellen.** Korrekturen am Quellinhalt als neue Version ablegen. Silver und Gold für denselben Datenstand reproduzierbar erzeugen. Das Lieferintervall und die gültige Zuordnung DE zu DE-LU verbinden Erzeugung und Preis. Netzlast bleibt je Intervall einmal erhalten. Einzel- und Sammelprognosen bleiben getrennt. Das Feld für den Veröffentlichungszeitpunkt bleibt leer, solange die Quelle ihn nicht liefert.
3. **Auswertungen und täglicher Lauf.** Alle fünf Auswertungen aus einem geprüften Stand erstellen. Den zuletzt veröffentlichten Stand bei Fehlern weiter verfügbar halten. Erst nach erfolgreicher Veröffentlichung den Ladestand aktualisieren. Wiederholung, Korrektur und fehlende Intervalle testen.
4. **AWS-Abnahme und Übergabe.** Repository-Tests und Terraform-Validierung durchführen. In einer vereinbarten AWS-Testumgebung die Zugriffe auf S3, Glue und Athena sowie die Benachrichtigung prüfen. Die Pilotwoche, die Zeitumstellungstage und einen Wiederholungslauf nachvollziehen. Betriebsanleitung für Nachladen, Fehlerbehebung und Rückkehr zum letzten gültigen Stand ergänzen.

| Kontrollwert | Erwartung |
|---|---:|
| 5.–11. Januar 2026 | 672 Intervalle, 19 Reihen, 12.768 Werte |
| Modellzeilen für die Woche | 10.080 in den fünf Faktentabellen |
| Marktwert am 5. Januar, 12:30–12:45 Uhr MEZ | 880.913,47 € |
| Marktwert der Woche zum DE-LU-Preis | 502.794.059,08 € aus ungerundeten Einzelbeträgen |
| Zeitumstellung am 29. März und 25. Oktober 2026 | 92 beziehungsweise 100 Viertelstunden je Reihe |
