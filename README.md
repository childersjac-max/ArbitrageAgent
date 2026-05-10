# ArbitrageAgent

Pulls live odds from the OpticOdds v3 API into a local DuckDB warehouse.
Eventually identifies arbitrage opportunities across sportsbooks and leagues.

## Features
- **Live ingestion** -- async fan-out over leagues, fixtures, and sportsbook batches.
- **Warehousing** -- DuckDB table with a fixed schema, suitable for SQL analysis.
- **Resilience** -- retries on 429 and 5xx, throttled by a concurrency semaphore.
- **Arbitrage detection** -- *(planned)* `find_arbitrage` method to come.

## Setup

    pip install duckdb pandas loguru aiohttp
    export OPTICODDS_API_KEY=your_key_here

## Usage

    import asyncio
    from agent import SeniorDataEngineerAgent

    agent = SeniorDataEngineerAgent()
    asyncio.run(agent.trigger_full_scrape())
    print(agent.get_latest_lines("NFL").head())

## Files
- `agent.py` -- `SeniorDataEngineerAgent` class.
- `README.md` -- this file.

## Notes
- Sportsbook list is capped at 5 per OpticOdds request; the agent batches automatically.
- League names in `target_leagues` go through `LEAGUE_ID_MAP` to translate to OpticOdds IDs.
  If a league has no mapping it is skipped with a warning.
  Add new ones to the dict if they exist in OpticOdds `/leagues`.
- Removed 'Underdog' from `target_books` due to API key permission issues (403 Forbidden).
- Verify `NCAAMbase` mapping against the live `/leagues?sport=baseball` response --
  OpticOdds may use a different ID than `ncaa_baseball`.
