"""
Verwalte den persistenten Ladezustand der inkrementellen Ember-Ingestion.

Für jeden Datensatz wird in Amazon S3 unter ``control/ember/`` das zuletzt
erfolgreich geladene Quelldatum gespeichert. Dadurch kann ein späterer Lauf
erkennen, ab welchem Monat neue Daten angefordert werden müssen.

Der Zustand wird erst nach erfolgreichem Schreiben der Bronze-Daten
aktualisiert. Damit wird vermieden, dass die Pipeline Daten als verarbeitet
markiert, obwohl deren Speicherung fehlgeschlagen ist.
"""

import json
import boto3
from botocore.exceptions import ClientError


class IngestionState:
    """Lese und aktualisiere den Ingestion-Zustand eines Datensatzes in S3."""

    def __init__(
        self,
        bucket_name: str,
        region_name: str,
        profile_name: str | None = None,
    ):
        """Initialisiere den S3-Zugriff für die Control-State-Dateien."""
        self.bucket_name = bucket_name

        session = boto3.Session(
            profile_name=profile_name,
            region_name=region_name,
        )

        self.s3 = session.client("s3")

    def _key(self, dataset: str) -> str:
        """Erzeuge den S3-Key der Control-State-Datei eines Datensatzes."""
        return f"control/ember/{dataset}.json"

    def get_state(self, dataset: str) -> dict:
        """
        Lese Bronze-Watermark und Zeitpunkt des letzten historischen Abrufs.

        Alte State-Dateien ohne last_full_refresh_at bleiben lesbar und lösen
        einen vollständigen Abruf aus. Fehlende Dateien liefern ein leeres
        Dictionary; Berechtigungsfehler werden weitergereicht.
        """
        try:
            response = self.s3.get_object(
                Bucket=self.bucket_name,
                Key=self._key(dataset),
            )

            state = json.loads(
                response["Body"].read().decode("utf-8")
            )

            if not isinstance(state, dict):
                raise ValueError(f"Invalid ingestion state: {dataset}")
            return state

        except ClientError as exc:
            if exc.response["Error"]["Code"] == "NoSuchKey":
                return {}
            raise

    def get_last_source_date(self, dataset: str) -> str | None:
        return self.get_state(dataset).get("last_source_date")

    def update(
        self,
        dataset: str,
        last_source_date: str,
        last_full_refresh_at: str | None = None,
    ) -> None:
        """Speichere den Bronze-Empfangsstand nach erfolgreichem Upload.

        last_full_refresh_at bestätigt nur den historischen Quellabruf nach
        Bronze. Silver/Gold besitzen eigene nachgelagerte Prüfungen.
        """
        body = json.dumps(
            {
                "dataset": dataset,
                "last_source_date": last_source_date,
                **({"last_full_refresh_at": last_full_refresh_at}
                   if last_full_refresh_at else {}),
            }
        ).encode("utf-8")

        self.s3.put_object(
            Bucket=self.bucket_name,
            Key=self._key(dataset),
            Body=body,
            ContentType="application/json",
        )