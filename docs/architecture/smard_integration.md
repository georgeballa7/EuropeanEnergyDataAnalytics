# SMARD-Erweiterung

SMARD ergänzt die monatlichen Ember-Daten um einen täglichen Abruf von Viertelstunden für Deutschland. Der Pilot vom 5.–11. Januar 2026 umfasst sechs Reihen zur realisierten erneuerbaren Erzeugung, sechs zur Erzeugungsprognose, vier zum realisierten Verbrauch, zwei zur Verbrauchsprognose und einen Day-Ahead-Preis für die Gebotszone DE-LU.

## Einbindung in das bestehende Projekt

| Bereich | Vorhandener Baustein | Umsetzung für SMARD |
|---|---|---|
| Abruf | `src/ingestion/ember_client.py` und `run_ingestion.py` für monatliches JSON | Eigener Client und CSV-Prüfung in `src/ingestion/smard_client.py`. Dieses Modul enthält die fünf Exporte, ihre Spalten, Einheiten und Modul-IDs. |
| Speicherung | `s3_writer.py` für Ember-Bronze und `silver_writer.py` für Parquet | `smard_bronze.py` legt Original-CSV je Export, Liefertag und Prüfsumme ab. `smard_silver.py` liest die ausgewählten Bronze-Versionen und erzeugt fünf typisierte Parquet-Dateien unter `silver/smard/`. |
| Datenmodell und Qualität | Gold-Snapshots, Glue-Katalog und Athena-Prüfungen | `build_smard_gold_model.py` erzeugt das Sternschema, `run_smard_gold.py` schreibt versionierte Parquet-Dateien und `smard_catalog.py` veröffentlicht den geprüften Stand. |
| Auswertung | Athena UNLOAD und Glue-Snapshots für die Ember-Berichte | `publish_smard_marts.py` materialisiert fünf eigene SMARD-Auswertungen aus einem geprüften Gold-Snapshot. |
| Betrieb | Ember-DAG, Slack-Benachrichtigungen und Terraform für S3, Glue, Athena und Monitoring | `smard_market_pipeline` führt täglich Abruf, Transformation, Prüfung und Veröffentlichung aus und verwendet die bestehende Slack-Benachrichtigung. |

## Reihenfolge und Abnahme

Die Bronze-Ablage verwendet `bronze/smard/<export>/delivery_date=<YYYY-MM-DD>/<sha256>.csv`. `ingest_smard_day` prüft die fünf Exporte eines Berliner Liefertags vor dem ersten Schreiben. Scheitert ein S3-Schreibvorgang, können bereits gespeicherte Dateien beim erneuten Lauf wiederverwendet werden. Die Funktion gibt erst nach erfolgreicher Ablage aller fünf Exporte deren Adressen zurück. S3 akzeptiert die Erstellung nur, wenn der jeweilige Objektschlüssel frei ist.

### Silver-Parquet

`transform_smard_day` übernimmt einen Liefertag und die fünf von der Bronze-Ingestion zurückgegebenen S3-Adressen. Es prüft die Prüfsumme jedes CSV-Objekts, liest die Abrufzeit aus den Bronze-Metadaten und erzeugt alle fünf Parquet-Dateien vor dem ersten Schreibzugriff.

Der Pfad `silver/smard/<export>/schema_version=1/delivery_date=<YYYY-MM-DD>/<bronze-sha256>.parquet` hält Parquet-Versionen getrennt. Bei identischer Quelle und Schemaversion wird die vorhandene Datei wiederverwendet. Eine Quellkorrektur erhält einen neuen Pfad. Nachgelagerte Jobs verwenden jeweils die fünf Adressen eines erfolgreichen Laufs, damit ältere Versionen bei der Auswertung nicht mitgezählt werden.

Erzeugung und Erzeugungsprognose enthalten je Intervall sechs Zeilen. Verbrauch, Verbrauchsprognose und Preis enthalten je eine Zeile. Messwerte bleiben in MWh oder €/MWh als `decimal(20,6)` ohne Rundung erhalten. Parquet enthält den Berliner Liefertag, UTC-Zeitstempel in Millisekunden, den ursprünglichen Zeittext, den UTC-Versatz und die Quellprüfsumme. Sammelprognosen sind markiert. Der fehlende Veröffentlichungszeitpunkt bleibt leer.

### Gold-Sternschema

| Tabelle | Primärschlüssel |
|---|---|
| `smard_dim_market_interval` | `interval_key` aus dem UTC-Beginn der Viertelstunde |
| `smard_dim_market_area` | `area_key` für Deutschland oder die Gebotszone DE-LU |
| `smard_dim_market_technology` | `technology_key` für sechs Technologien und drei Sammelreihen |
| `smard_fact_generation_actual` | Intervall, Gebiet, Technologie |
| `smard_fact_generation_forecast` | Intervall, Gebiet, Prognosereihe über den Technologieschlüssel |
| `smard_fact_consumption_actual` | Intervall, Gebiet |
| `smard_fact_consumption_forecast` | Intervall, Gebiet |
| `smard_fact_day_ahead_price` | Intervall, Preiszone |

Für den Preisbezug verweist der Eintrag für Deutschland in der Gebietsdimension mit `price_area_key` ab dem 1. Oktober 2018 auf die Gebotszone DE-LU. Verbrauch bleibt einmal pro Intervall und Gebiet erhalten. Die Technologiedimension kennzeichnet Einzel- und Sammelreihen. Fakten behalten die unveränderten Dezimalwerte und die Herkunft aus Silver. Das Modell prüft vor der Ablage je Export das Schema, die erwarteten UTC-Viertelstunden, das Gebiet, die zulässigen Technologien und eindeutige Schlüssel.

`transform_smard_gold` erhält pro Liefertag die fünf ausgewählten Silver-Adressen. Es validiert alle Tage vor dem ersten Schreiben und gibt nach Abschluss die acht Gold-Adressen zurück. Alle acht Tabellen liegen unter `gold_snapshots/<tabelle>/<snapshot-id>/<tabelle>.parquet`. Dieselben ausgewählten Silver-Versionen und dieselbe Gold-Schemaversion ergeben dieselbe Snapshot-ID. Quellkorrekturen erzeugen einen separaten Snapshot. Die Rückgabe der Adressen ersetzt keine Veröffentlichung im Katalog.

### Glue und Athena

`publish_smard_gold` übernimmt diese acht Adressen und die ausgewählten Liefertage. Jede Glue-Tabelle zeigt auf genau einen Snapshot-Ordner. Die Spaltentypen stammen aus dem Parquet-Schema. Die SMARD-Tabellen haben eigene Namen und werden separat von Ember gepflegt.

Athena prüft die erwarteten Zeilenzahlen, Pflichtfelder, eindeutige Schlüssel und Dimensionsbezüge. Die UTC-Grenzen des Berliner Liefertags bestimmen die erwarteten 92, 96 oder 100 Viertelstunden. Pro Intervall werden sechs Reihen je Erzeugungstabelle und eine Zeile je Verbrauchs- und Preistabelle erwartet. Die Prüfung kontrolliert den Preisbezug DE → DE-LU und vergleicht veröffentlichte Residuallast und Netzlast inklusive Pumpstrom mit den Kontrollrechnungen. Der Grenzwert von 0,02 MWh je Intervall entspricht der größten Rundungsdifferenz im Piloten.

Scheitert die Glue-Aktualisierung oder die Athena-Prüfung, versucht der Aufruf, die vorherigen Glue-Definitionen wiederherzustellen. Die S3-Snapshots bleiben verfügbar. Glue ändert die Tabellen einzeln. Der aufrufende Workflow muss parallele Veröffentlichungen verhindern. Die Abnahme mit den tatsächlichen AWS-Berechtigungen folgt beim Test in AWS.

### SMARD-Analytics-Marts

| Glue-Tabelle | Eine Zeile je … | Kennzahlen |
|---|---|---|
| `analytics_smard_generation_demand` | Viertelstunde und Land | Erneuerbare Erzeugung, Netzlast und Deckungsanteil |
| `analytics_smard_market_prices` | Viertelstunde und Gebotszone | Day-Ahead-Preis und Kennzeichen für negative Preise |
| `analytics_smard_market_value` | Viertelstunde, Land und Technologie | Erzeugung in MWh × DE-LU-Preis in €/MWh |
| `analytics_smard_forecast_accuracy` | Viertelstunde, Land und vergleichbare Reihe | Ist minus Prognose, absoluter und quadrierter Fehler |
| `analytics_smard_residual_load` | Viertelstunde und Land | Residuallast in MWh, mittlere Leistung in MW, Rampe in MW und DE-LU-Preis |

Der Deckungsanteil eines Zeitraums ist die Summe der Erzeugung geteilt durch die Summe der Netzlast. Capture Price ist die Summe der Marktwerte geteilt durch die Summe der erzeugten MWh. Die Capture Rate teilt diesen Wert durch den Durchschnittspreis derselben Viertelstunden aus dem Preis-Mart. WAPE nutzt die Summe der absoluten Fehler und die Summe der absoluten Ist-Werte, damit auch negative Residuallast einbezogen werden kann. Quotienten mit Nenner null bleiben leer. Bei einem Marktmittel von null oder darunter eignet sich der Preisabstand in €/MWh. Prognosefehler sind für Wind an Land, Wind auf See, Photovoltaik, Netzlast und Residuallast verfügbar. Die abrufbare Prognoseversion enthält keinen nachweisbaren Veröffentlichungszeitpunkt.

Für eine Rampe muss das vorherige Intervall in UTC genau 15 Minuten früher beginnen. Nach einer Datenlücke und am Beginn des Snapshots bleibt die Rampe leer. Der Aufruf `publish_smard_marts` prüft die Gold-Adressen in Glue, schreibt die fünf Auswertungen per Athena UNLOAD als Parquet und validiert die gespeicherten Zeilen auf Pflichtwerte, eindeutige Schlüssel und erwartete Mengen pro Tag. Erst danach wird der Analytics-Katalog umgestellt. Identische Eingaben und SQL-Abfragen verwenden ihre vorhandenen Ausgaben. Bei einem Katalogfehler wird die vorherige Definition wiederhergestellt, soweit Glue dies zulässt. Gold- und Analytics-Veröffentlichungen müssen nacheinander laufen.

### Täglicher Airflow-Lauf und Erstimport

Der DAG `smard_market_pipeline` ist für 16:00 Uhr in `Europe/Berlin` geplant. Er verarbeitet abgeschlossene Berliner Liefertage. Beim Erstimport beginnt der Zeitraum am **1. Oktober 2025**. Danach lädt der DAG die **letzten sieben abgeschlossenen Liefertage** erneut. Fehlende Tage nach einem Ausfall werden auch dann nachgeladen, wenn sie außerhalb dieser sieben Tage liegen. Gold und Analytics enthalten weiterhin die vollständige Historie.

`prepare_history` speichert geprüfte Silver-Versionen je Liefertag in S3. Ein Retry setzt den Lauf anhand dieser Adressen fort. Ein neuer Lauf kann bereits vorbereitete Tage außerhalb des Rückblicks bei einem unterbrochenen Erstimport wiederverwenden. Wenn ein Pflichtexport fehlt oder unvollständig ist, werden die übrigen Tage weiterhin vorbereitet. Der Lauf meldet die Quelllücke und gibt den Bestand erst frei, wenn der gesamte Zeitraum vorliegt.

`validate_and_publish` erzeugt den Gold-Snapshot, schaltet Glue um, führt die Athena-Prüfungen aus und veröffentlicht die fünf Marts. Erst danach speichert der DAG die ausgewählten Silver-Versionen und die veröffentlichten Adressen unter `control/smard/published.json`. Airflow erlaubt gleichzeitig einen SMARD-Lauf. Nach einem Fehler versucht Airflow die Aufgabe bis zu dreimal erneut, jeweils nach 15 Minuten. Der bestehende Slack-Callback meldet den endgültigen Fehler, sofern ein Webhook konfiguriert ist.

Für den Betrieb das Airflow-Image mit den aktualisierten Abhängigkeiten bauen und den DAG im bestehenden Airflow-Setup verwenden. Bei einer gemeldeten Quelllücke den genannten Liefertag in SMARD prüfen. Sobald die Daten verfügbar sind, kann die fehlgeschlagene Aufgabe erneut ausgeführt werden. S3 enthält die bereits aufbereiteten Tage. Die AWS-Abnahme umfasst den vollständigen Zeitraum ab dem vereinbarten Startdatum.

### Weitere Umsetzung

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
