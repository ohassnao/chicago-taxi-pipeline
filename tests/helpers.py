"""Données et doublures de test partagées (aucun appel réseau réel dans la suite de tests)."""

from __future__ import annotations

import csv
import io

from taxi_pipeline.contracts import REQUIRED_SOURCE_COLUMNS

# Colonnes Bronze telles que lues par Spark + colonnes techniques ajoutées par le job
RAW_COLUMNS = [*REQUIRED_SOURCE_COLUMNS, "_source_file", "_ingested_at"]


def trip(**overrides) -> dict[str, str | None]:
    """Un trajet valide au format de l'API SODA (tout en string), surchargeable champ par champ."""
    row = {
        "trip_id": "t1",
        "taxi_id": "taxi_a",
        "trip_start_timestamp": "2023-01-02T08:00:00.000",
        "trip_end_timestamp": "2023-01-02T08:15:00.000",
        "trip_seconds": "900",
        "trip_miles": "3.5",
        "pickup_census_tract": "",
        "dropoff_census_tract": "",
        "pickup_community_area": "8",
        "dropoff_community_area": "32",
        "fare": "12.25",
        "tips": "2.00",
        "tolls": "0",
        "extras": "1",
        "trip_total": "15.25",
        "payment_type": "Credit Card",
        "company": "Flash Cab",
        "pickup_centroid_latitude": "41.89",
        "pickup_centroid_longitude": "-87.63",
        "dropoff_centroid_latitude": "41.88",
        "dropoff_centroid_longitude": "-87.62",
        "_source_file": "s3a://bronze/taxi_trips/trip_date=2023-01-02/part-00000.csv",
        "_ingested_at": None,
    }
    row.update(overrides)
    return row


def raw_row(**overrides) -> tuple:
    row = trip(**overrides)
    return tuple(row[c] for c in RAW_COLUMNS)


def soda_csv(trips: list[dict], columns: list[str] | None = None) -> str:
    """Sérialise des trajets comme le ferait l'API SODA (avec une colonne 'location' contenant des virgules)."""
    cols = columns or [*REQUIRED_SOURCE_COLUMNS, "pickup_centroid_location"]
    buf = io.StringIO()
    writer = csv.writer(buf, quoting=csv.QUOTE_ALL, lineterminator="\n")
    writer.writerow(cols)
    for t in trips:
        values = {**t, "pickup_centroid_location": "POINT (-87.63 41.89)"}
        writer.writerow([values.get(c, "") for c in cols])
    return buf.getvalue()


class FakeResponse:
    def __init__(self, text: str):
        self.text = text

    def raise_for_status(self) -> None:
        pass


class FakeSodaSession:
    """Simule l'API SODA : filtre par jour via $where et pagine via $offset/$limit."""

    def __init__(self, trips: list[dict], columns: list[str] | None = None):
        self.trips = sorted(trips, key=lambda t: t["trip_id"])
        self.columns = columns
        self.calls: list[dict] = []

    def get(self, url, params, timeout):
        self.calls.append(params)
        day = params["$where"].split("'")[1][:10]
        matching = [t for t in self.trips if t["trip_start_timestamp"].startswith(day)]
        offset, limit = params["$offset"], params["$limit"]
        return FakeResponse(soda_csv(matching[offset : offset + limit], self.columns))
