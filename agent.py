"""
SeniorDataEngineerAgent — pulls live odds from the OpticOdds v3 API and stores
them in a local DuckDB warehouse.

Required env vars:
    OPTICODDS_API_KEY   your OpticOdds license key

Install:
    pip install duckdb pandas loguru aiohttp
"""

import asyncio
import os
from datetime import datetime
from typing import Optional, List, Dict, Any

import aiohttp
import duckdb
import pandas as pd
from loguru import logger
from google.colab import userdata # Import userdata to access Colab secrets


OPTICODDS_BASE_URL = "https://api.opticodds.com/api/v3"

# Your friendly names -> OpticOdds league IDs.
# Add or correct mappings here as you confirm them in the OpticOdds /leagues endpoint.
LEAGUE_ID_MAP = {
    "NFL":       "nfl",
    "NBA":       "nba",
    "WNBA":      "wnba",
    "MLB":       "mlb",
    "NHL":       "nhl",
    "NCAAF":     "ncaaf",
    "NCAAMb":    "ncaab",          # NCAA Men's Basketball
    "NCAAMbase": "ncaa_baseball",  # NCAA Men's Baseball -- verify in /leagues
}

# Sportsbook names -- these go through as-is to OpticOdds.
# OpticOdds expects the display name (e.g. "DraftKings", not "draftkings").
SPORTSBOOK_NAME_MAP = {
    "theScore Bet": "theScoreBet",  # OpticOdds drops the space
}


class SeniorDataEngineerAgent:
    def __init__(
        self,
        db_path: str = "sports_warehouse.db",
        api_key: Optional[str] = None,
        max_concurrent_requests: int = 5,
    ):
        self.con = duckdb.connect(db_path)
        # Modified to use google.colab.userdata.get for secrets
        self.api_key = api_key or userdata.get("OPTICODDS_API_KEY")
        if not self.api_key:
            raise RuntimeError(
                "No OpticOdds API key. Pass api_key= or set OPTICODDS_API_KEY env var or Colab secret."
            )

        self.target_books = [
            "bet365", "BetMGM", "Caesars", "DraftKings",
            "FanDuel", "Fanatics", "theScore Bet" # Removed "Underdog" due to 403 error
        ]
        self.target_leagues = [
            "NBA", "WNBA", "MLB", "NCAAF", "NFL",
            "NCAAMb", "NHL", "NCAAMbase",
        ]

        # OpticOdds caps sportsbooks at 5 per request, so we batch.
        self._book_batch_size = 5
        self._semaphore = asyncio.Semaphore(max_concurrent_requests)
        self._setup_schema()

    def _setup_schema(self):
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS warehouse (
                scrape_time   TIMESTAMP,
                sportsbook    VARCHAR,
                league        VARCHAR,
                event_id      VARCHAR,
                market_group  VARCHAR,
                selection     VARCHAR,
                line          DOUBLE,
                odds          INTEGER,
                is_alt        BOOLEAN
            );
        """
        )

    # ----- public commands ------------------------------------------------

    async def trigger_full_scrape(self) -> int:
        """Sweep every configured league across every configured book."""
        logger.info(
            f"COMMAND RECEIVED: Full sweep across {len(self.target_leagues)} leagues."
        )

        async with aiohttp.ClientSession(
            headers={"X-Api-Key": self.api_key},
            timeout=aiohttp.ClientTimeout(total=60),
        ) as session:
            tasks = [
                self._run_provider_query(session, league)
                for league in self.target_leagues
            ]
            await asyncio.gather(*tasks, return_exceptions=False)

        total = self.con.execute("SELECT count(*) FROM warehouse").fetchone()[0]
        logger.success(f"FULL SCRAPE COMPLETE: warehouse has {total} rows.")
        return total

    def get_latest_lines(self, league: Optional[str] = None) -> pd.DataFrame:
        """View the warehouse, optionally filtered by league."""
        if league:
            return self.con.execute(
                "SELECT * FROM warehouse WHERE league = ? ORDER BY scrape_time DESC",
                [league],
            ).df()
        return self.con.execute(
            "SELECT * FROM warehouse ORDER BY scrape_time DESC"
        ).df()

    # ----- private: API plumbing ------------------------------------------

    async def _run_provider_query(self, session: aiohttp.ClientSession, league: str):
        """Pull active fixtures for one league, then odds for each fixture."""
        league_id = LEAGUE_ID_MAP.get(league)
        if not league_id:
            logger.warning(f"Skipping {league} -- no OpticOdds mapping.")
            return

        logger.info(f"Scraping {league} ({league_id})...")

        fixtures = await self._fetch_active_fixtures(session, league_id)
        if not fixtures:
            logger.info(f"  {league}: no active fixtures.")
            return

        # Fan out: one task per fixture, throttled by the semaphore.
        tasks = [
            self._fetch_and_store_odds(session, league, fx)
            for fx in fixtures
        ]
        await asyncio.gather(*tasks, return_exceptions=False)

    async def _fetch_active_fixtures(
        self,
        session: aiohttp.ClientSession,
        league_id: str,
    ) -> List[Dict[str, Any]]:
        """GET /fixtures/active?league=... -- paginated."""
        all_fixtures: List[Dict[str, Any]] = []
        page = 1
        while True:
            payload = await self._get(
                session,
                "/fixtures/active",
                params={"league": league_id, "page": page},
            )
            data = payload.get("data", []) or []
            all_fixtures.extend(data)
            total_pages = payload.get("total_pages") or 1
            if page >= total_pages:
                break
            page += 1
        return all_fixtures

    async def _fetch_and_store_odds(
        self,
        session: aiohttp.ClientSession,
        league_label: str,
        fixture: Dict[str, Any],
    ):
        """GET /fixtures/odds for one fixture, batched by 5 books at a time."""
        fixture_id = fixture.get("id")
        if not fixture_id:
            return

        translated_books = [
            SPORTSBOOK_NAME_MAP.get(b, b) for b in self.target_books
        ]
        batches = [
            translated_books[i:i + self._book_batch_size]
            for i in range(0, len(translated_books), self._book_batch_size)
        ]

        rows: List[tuple] = []
        scrape_time = datetime.now()

        for batch in batches:
            params = [("fixture_id", fixture_id)] + [("sportsbook", b) for b in batch]
            payload = await self._get(session, "/fixtures/odds", params=params)
            for fx_row in payload.get("data", []) or []:
                event_id = fx_row.get("id") or fixture_id
                for odd in fx_row.get("odds", []) or []:
                    rows.append(self._odds_to_row(scrape_time, league_label, event_id, odd))

        if rows:
            self.con.executemany(
                "INSERT INTO warehouse VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )

    @staticmethod
    def _odds_to_row(
        scrape_time: datetime,
        league_label: str,
        event_id: str,
        odd: Dict[str, Any],
    ) -> tuple:
        """Map an OpticOdds odd object to a warehouse row."""
        market = (odd.get("market") or "").lower()
        is_main = bool(odd.get("is_main"))
        is_alt = not is_main

        if "player" in market or odd.get("player_id"):
            market_group = "Player Props" if is_main else "Alt Props"
        else:
            market_group = "Main" if is_main else "Alt Spreads"

        line = odd.get("points")
        try:
            line = float(line) if line is not None else None
        except (TypeError, ValueError):
            line = None

        price = odd.get("price")
        try:
            price = int(price) if price is not None else None
        except (TypeError, ValueError):
            price = None

        return (
            scrape_time,
            odd.get("sportsbook"),
            league_label,
            event_id,
            market_group,
            odd.get("name"),
            line,
            price,
            is_alt,
        )

    async def _get(
        self,
        session: aiohttp.ClientSession,
        path: str,
        params=None,
    ) -> Dict[str, Any]:
        """GET wrapper with concurrency throttle and 429/5xx retry."""
        url = f"{OPTICODDS_BASE_URL}{path}"
        async with self._semaphore:
            for attempt in range(4):
                try:
                    async with session.get(url, params=params) as resp:
                        if resp.status == 429:
                            wait = 15 * (attempt + 1)
                            logger.warning(f"  429 on {path}, sleeping {wait}s")
                            await asyncio.sleep(wait)
                            continue
                        if 500 <= resp.status < 600:
                            await asyncio.sleep(2 ** attempt)
                            continue
                        if resp.status >= 400:
                            text = await resp.text()
                            logger.error(f"  {resp.status} on {path}: {text[:200]}")
                            return {"data": []}
                        return await resp.json()
                except aiohttp.ClientError as e:
                    logger.warning(f"  network error on {path}: {e}")
                    await asyncio.sleep(2 ** attempt)
            return {"data": []}


# Quick manual test:
#   import asyncio
#   agent = SeniorDataEngineerAgent()
#   asyncio.run(agent.trigger_full_scrape())
#   print(agent.get_latest_lines("NFL").head())
