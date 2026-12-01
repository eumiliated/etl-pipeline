"""Extract data from Wikimedia REST API."""
from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any
from urllib.parse import urljoin

import pandas as pd
import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from .config import get_config, WikimediaConfig
from .logging import get_logger

logger = get_logger(__name__)


@dataclass
class RateLimiter:
    """Simple token bucket rate limiter."""
    rate_per_sec: int
    _tokens: float = 0.0
    _last_update: float = 0.0

    def __post_init__(self) -> None:
        self._tokens = float(self.rate_per_sec)
        self._last_update = time.monotonic()

    def acquire(self) -> None:
        """Block until a token is available."""
        while True:
            now = time.monotonic()
            elapsed = now - self._last_update
            self._tokens = min(self.rate_per_sec, self._tokens + elapsed * self.rate_per_sec)
            self._last_update = now

            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return

            time.sleep(0.01)


class WikimediaExtractor:
    """Extract data from Wikimedia REST API endpoints."""

    def __init__(self, config: WikimediaConfig | None = None):
        self.config = config or get_config().wikimedia
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": self.config.user_agent})
        self.rate_limiter = RateLimiter(self.config.rate_limit_per_sec)

    def _build_url(self, endpoint: str) -> str:
        """Build full API URL."""
        return urljoin(self.config.base_url.rstrip("/") + "/", endpoint.lstrip("/"))

    @retry(
        wait=wait_exponential(multiplier=1, min=1, max=30),
        stop=stop_after_attempt(3),
        retry=retry_if_exception_type((requests.RequestException, requests.Timeout)),
        reraise=True,
    )
    def _request(self, endpoint: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Make a rate-limited API request with retries."""
        self.rate_limiter.acquire()

        url = self._build_url(endpoint)
        logger.debug("requesting", url=url, params=params)

        response = self.session.get(
            url,
            params=params,
            timeout=self.config.timeout_sec,
        )
        response.raise_for_status()
        return response.json()

    def _date_range(self, lookback_days: int) -> tuple[date, date]:
        """Calculate date range for extraction (yesterday - lookback)."""
        end_date = date.today() - timedelta(days=1)  # Yesterday (data not complete for today)
        start_date = end_date - timedelta(days=lookback_days - 1)
        return start_date, end_date

    def extract_pageviews(
        self,
        project: str,
        start_date: date,
        end_date: date,
    ) -> list[dict[str, Any]]:
        """Extract top pages pageviews for a project over a date range.

        Endpoint: /metrics/pageviews/top/{project}/{access}/{agent}/{year}/{month}/{day}
        """
        all_records: list[dict[str, Any]] = []

        current = start_date
        while current <= end_date:
            # Wikimedia provides top 1000 per day per project/access/agent
            for access in ("all-access", "desktop", "mobile-web", "mobile-app"):
                for agent in ("user", "spider", "bot"):
                    endpoint = (
                        f"metrics/pageviews/top/{project}/{access}/{agent}/"
                        f"{current.year}/{current.month:02d}/{current.day:02d}"
                    )

                    try:
                        data = self._request(endpoint)
                        items = data.get("items", [])
                        if not items:
                            continue

                        for item in items[0].get("articles", []):
                            all_records.append({
                                "date": current.isoformat(),
                                "project": project,
                                "article": item["article"],
                                "access_method": access,
                                "agent_type": agent,
                                "views": item["views"],
                                "rank": item.get("rank"),
                            })
                    except requests.HTTPError as e:
                        if e.response.status_code == 404:
                            logger.debug("no data for combination", project=project, date=current.isoformat(),
                                       access=access, agent=agent)
                        else:
                            logger.warning("http error", error=str(e), endpoint=endpoint)
                    except Exception as e:
                        logger.error("extraction failed", error=str(e), endpoint=endpoint)

            current += timedelta(days=1)

        logger.info("extracted pageviews", project=project, records=len(all_records),
                   start=start_date.isoformat(), end=end_date.isoformat())
        return all_records

    def extract_pageviews_per_article(
        self,
        project: str,
        article: str,
        start_date: date,
        end_date: date,
    ) -> list[dict[str, Any]]:
        """Extract pageviews for a specific article over a date range.

        Endpoint: /metrics/pageviews/per-article/{project}/{access}/{agent}/{article}/{start}/{end}
        """
        all_records: list[dict[str, Any]] = []

        for access in ("all-access", "desktop", "mobile-web", "mobile-app"):
            for agent in ("user", "spider", "bot"):
                endpoint = (
                    f"metrics/pageviews/per-article/{project}/{access}/{agent}/"
                    f"{requests.utils.quote(article)}/daily/"
                    f"{start_date.isoformat()}/{end_date.isoformat()}"
                )

                try:
                    data = self._request(endpoint)
                    items = data.get("items", [])

                    for item in items:
                        all_records.append({
                            "date": item["timestamp"][:10],  # YYYY-MM-DD
                            "project": project,
                            "article": article,
                            "access_method": access,
                            "agent_type": agent,
                            "views": item["views"],
                        })
                except requests.HTTPError as e:
                    if e.response.status_code == 404:
                        logger.debug("no data for article", project=project, article=article,
                                   access=access, agent=agent)
                    else:
                        logger.warning("http error", error=str(e), endpoint=endpoint)
                except Exception as e:
                    logger.error("extraction failed", error=str(e), endpoint=endpoint)

        logger.info("extracted article pageviews", project=project, article=article,
                   records=len(all_records))
        return all_records

    def extract_all_pageviews(self) -> pd.DataFrame:
        """Extract pageviews for all configured projects and date ranges."""
        endpoint_config = self.config.endpoints.get("pageviews")
        if not endpoint_config or not endpoint_config.enabled:
            logger.info("pageviews endpoint disabled, skipping")
            return pd.DataFrame()

        start_date, end_date = self._date_range(endpoint_config.lookback_days)
        all_records: list[dict[str, Any]] = []

        for project in endpoint_config.projects:
            records = self.extract_pageviews(project, start_date, end_date)
            all_records.extend(records)

        if not all_records:
            return pd.DataFrame()

        df = pd.DataFrame(all_records)
        df["date"] = pd.to_datetime(df["date"]).dt.date
        df["extracted_at"] = pd.Timestamp.utcnow()
        return df

    def extract_all_pageviews_per_article(self) -> pd.DataFrame:
        """Extract pageviews for specific articles."""
        endpoint_config = self.config.endpoints.get("pageviews_per_article")
        if not endpoint_config or not endpoint_config.enabled:
            logger.info("pageviews_per_article endpoint disabled, skipping")
            return pd.DataFrame()

        start_date, end_date = self._date_range(endpoint_config.lookback_days)
        all_records: list[dict[str, Any]] = []

        for project in endpoint_config.projects:
            for article in endpoint_config.articles:
                records = self.extract_pageviews_per_article(project, article, start_date, end_date)
                all_records.extend(records)

        if not all_records:
            return pd.DataFrame()

        df = pd.DataFrame(all_records)
        df["date"] = pd.to_datetime(df["date"]).dt.date
        df["extracted_at"] = pd.Timestamp.utcnow()
        return df

    def close(self) -> None:
        """Close the HTTP session."""
        self.session.close()

    def __enter__(self) -> WikimediaExtractor:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()