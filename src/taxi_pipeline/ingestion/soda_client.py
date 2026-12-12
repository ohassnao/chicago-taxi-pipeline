"""Client de l'API SODA (Socrata) : pagination $limit/$offset sur une fenêtre de temps."""

from __future__ import annotations

import csv
import io
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from taxi_pipeline.config import SourceConfig
from taxi_pipeline.contracts import check_source_columns

log = logging.getLogger(__name__)

# Garde-fou : au-delà, la pagination boucle probablement (offset ignoré par l'API, etc.)
MAX_PAGES_PER_WINDOW = 1000

# Coupures réseau pendant la lecture du corps : le Retry de urllib3 ne couvre que les codes HTTP
# et l'établissement de la connexion, pas un flux interrompu (IncompleteRead -> ChunkedEncodingError).
TRANSIENT_ERRORS = (
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ConnectionError,
    requests.exceptions.Timeout,
)
PAGE_ATTEMPTS = 4
PAGE_BACKOFF_SECONDS = 5


class PaginationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Page:
    number: int
    body: str
    rows: int


def parse_header(body: str) -> list[str]:
    first = next(csv.reader(io.StringIO(body)), [])
    return [c.strip() for c in first]


def count_csv_rows(body: str) -> int:
    """Nombre de lignes de données (hors en-tête). Gère les champs entre guillemets."""
    if not body.strip():
        return 0
    return max(sum(1 for _ in csv.reader(io.StringIO(body))) - 1, 0)


def build_http_session(app_token: str | None) -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=2,  # 2s, 4s, 8s... : l'API renvoie des 429 sans token
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    if app_token:
        session.headers["X-App-Token"] = app_token
    return session


class SodaClient:
    def __init__(self, cfg: SourceConfig, session: requests.Session | None = None):
        self.cfg = cfg
        self.session = session or build_http_session(cfg.app_token)

    def where_clause(self, start: datetime, end: datetime) -> str:
        col = self.cfg.timestamp_column
        return f"{col} >= '{start:%Y-%m-%dT%H:%M:%S}' AND {col} < '{end:%Y-%m-%dT%H:%M:%S}'"

    def build_params(self, start: datetime, end: datetime, offset: int) -> dict[str, str | int]:
        return {
            "$where": self.where_clause(start, end),
            "$order": self.cfg.order_column,
            "$limit": self.cfg.page_size,
            "$offset": offset,
        }

    def iter_pages(self, start: datetime, end: datetime) -> Iterator[Page]:
        """Itère sur les pages CSV jusqu'à une page incomplète (= fin des données).

        Chaque page non vide est contrôlée contre le contrat de schéma AVANT d'être renvoyée :
        un changement de schéma côté API n'atteint jamais le datalake.
        """
        offset = 0
        for number in range(MAX_PAGES_PER_WINDOW):
            body = self._fetch_page(self.build_params(start, end, offset))
            rows = count_csv_rows(body)
            if rows == 0:
                return
            check_source_columns(parse_header(body), context=f"API SODA, page {number} ({start:%Y-%m-%d})")
            log.info("Page %s : %s lignes (offset=%s)", number, rows, offset)
            yield Page(number=number, body=body, rows=rows)
            if rows < self.cfg.page_size:
                return
            offset += rows
        raise PaginationError(f"Plus de {MAX_PAGES_PER_WINDOW} pages pour {start:%Y-%m-%d} : pagination suspecte")

    def _fetch_page(self, params: dict[str, str | int]) -> str:
        """Télécharge une page ; réessaie la page seule si la connexion casse en cours de lecture."""
        for attempt in range(1, PAGE_ATTEMPTS + 1):
            try:
                response = self.session.get(self.cfg.dataset_url, params=params, timeout=self.cfg.timeout_seconds)
                response.raise_for_status()
                return response.text
            except TRANSIENT_ERRORS as exc:
                if attempt == PAGE_ATTEMPTS:
                    raise
                delay = PAGE_BACKOFF_SECONDS * 2 ** (attempt - 1)
                log.warning("Page offset=%s : %r (essai %s/%s), nouvel essai dans %ss",
                            params["$offset"], exc, attempt, PAGE_ATTEMPTS, delay)
                time.sleep(delay)
        raise AssertionError("unreachable")
