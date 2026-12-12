"""Point d'entrée unique, appelé par les tâches Airflow (et utilisable à la main).

    python -m taxi_pipeline.cli ingest --start 2023-01-01 --end 2023-01-08
    python -m taxi_pipeline.cli ingest-reference
    python -m taxi_pipeline.cli silver  --start 2023-01-01 --end 2023-01-08
    python -m taxi_pipeline.cli quality --start 2023-01-01 --end 2023-01-08
    python -m taxi_pipeline.cli gold
    # DAG quotidien : Silver par MERGE (upsert) et Gold incrémental sur la fenêtre
    python -m taxi_pipeline.cli silver --start 2023-01-02 --end 2023-01-03 --merge
    python -m taxi_pipeline.cli gold   --start 2023-01-02 --end 2023-01-03
"""

from __future__ import annotations

import argparse
import logging
from datetime import date

from taxi_pipeline.config import load_config


def _add_window(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--start", type=date.fromisoformat, help="date de début incluse (YYYY-MM-DD)")
    parser.add_argument("--end", type=date.fromisoformat, help="date de fin exclue (YYYY-MM-DD)")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="taxi_pipeline")
    parser.add_argument("--config", help="chemin du fichier YAML de configuration")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("ingest", "silver", "quality"):
        _add_window(sub.add_parser(name))
    sub.choices["ingest"].add_argument(
        "--resume", action="store_true", help="ne pas re-télécharger les jours déjà commités (manifest présent)"
    )
    sub.choices["silver"].add_argument(
        "--merge", action="store_true", help="MERGE sur trip_id (upsert) au lieu de remplacer la fenêtre"
    )
    sub.add_parser("ingest-reference")
    # Sans fenêtre : recalcul complet ; avec --start/--end : mise à jour incrémentale de daily_revenue
    _add_window(sub.add_parser("gold"))
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    cfg = load_config(args.config)
    start = getattr(args, "start", None) or cfg.source.start_date
    end = getattr(args, "end", None) or cfg.source.end_date
    if start >= end:
        parser.error(f"--start ({start}) doit être strictement avant --end ({end})")

    # Imports paresseux : la commande d'ingestion ne charge pas Spark
    if args.command == "ingest":
        from taxi_pipeline.ingestion.bronze import ingest_trips

        ingest_trips(cfg, start, end, resume=args.resume)
    elif args.command == "ingest-reference":
        from taxi_pipeline.ingestion.bronze import ingest_reference

        ingest_reference(cfg)
    elif args.command == "silver":
        from taxi_pipeline.jobs import bronze_to_silver

        bronze_to_silver.run(cfg, start, end, merge=args.merge)
    elif args.command == "quality":
        from taxi_pipeline.jobs import quality

        quality.run(cfg, start, end)
    elif args.command == "gold":
        from taxi_pipeline.jobs import silver_to_gold

        if args.start or args.end:
            silver_to_gold.run(cfg, start=start, end=end)
        else:
            silver_to_gold.run(cfg)


if __name__ == "__main__":
    main()
