# Azzurro Hotels – Guest Review Intelligence

Collects public Booking.com guest reviews for four properties, stores them in SQLite, and gives
operations staff a Streamlit dashboard showing weekly ratings, trends and recurring problem topics.

> **Status / honesty note.** The scraper's parsing, pagination, de-duplication, incremental logic and
> error handling are unit-tested against fixture HTML. It was **not** run against live Booking.com while
> building (no network in the build environment), so **run `python scrape.py` once and check the output**
> before relying on it. Booking changes its markup and bot-protection often (see *Limitations*).
> `data/sample_reviews_DEMO.csv` is **synthetic**, not collected reviews. Replace it with your real export
> (`python scrape.py --export-csv data/sample_reviews.csv`) before submitting.

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python scrape.py --mode full          # first run: backfill all reviews (a few minutes; polite delays)
python scrape.py                      # later: incremental update of new reviews only
streamlit run dashboard/app.py        # opens http://localhost:8501

# No network / want to explore first?
python scripts/generate_demo_data.py  # synthetic rows tagged source='demo'; dashboard shows a warning banner
python -m unittest discover -s tests  # run tests
```
Options: `--property paddington|potts_point|central_sydney|darling_harbour`, `--max-pages N`,
`--browser` (headless Chromium via Playwright, `pip install playwright && playwright install chromium`),
`--import-csv file.csv --property KEY`, `--export-csv path`, `-v`. Exit code 2 = every property failed (usable in cron alerts).
Schedule daily, e.g. `0 6 * * * cd /path/azzurro-reviews && .venv/bin/python scrape.py`.
Set `AZZURRO_DB` to point the dashboard at a different database file.

## Architecture

```
scrape.py ──► azzurro/scraper.py ──► azzurro/quality.py ──► SQLite (data/reviews.db)
 (CLI)        fetch · parse · paginate   validate · clean · id        reviews · scrape_runs · property_snapshots
                                                                              │
dashboard/app.py (Streamlit) ◄── azzurro/metrics.py ◄── azzurro/topics.py ◄───┘
```
| Module | Responsibility |
|---|---|
| `config.py` | The 4 properties, sentiment thresholds, minimum sample size |
| `scraper.py` | HTTP fetch with retry/back-off, block detection, layered HTML parsing, per-property orchestration |
| `quality.py` | Rejects bad rows (no date, future date, rating outside 1–10, empty), strips placeholder text, builds the review id |
| `db.py` | SQLite schema, idempotent insert, run log, coverage snapshots |
| `topics.py` | Keyword topic classifier (issue vs praise) |
| `metrics.py` | Weekly KPIs, property breakdown, trends, topic tables, plain-English insights (no UI code, so testable) |
| `dashboard/app.py` | Thin UI layer |

## How reviews are collected (no API)

1. **Source:** Booking's public, paginated guest-review list (newest first, 25 per page) for each property's slug,
   plus the property page's JSON-LD `aggregateRating` as a coverage reference.
2. **Fetch:** `requests` with a browser-like User-Agent, 2–5 s randomised delay between requests, and exponential
   back-off on timeouts, 5xx, 429 and bot challenges (HTTP 202/403 or CAPTCHA markers → `BlockedError`).
3. **Parse:** layered CSS selectors (current `data-testid` layout, then the legacy `c-review-block` layout) in one
   `SELECTORS` table, the only place to edit if markup changes.
4. **Fields:** property, reviewer name/country, rating (1–10), title, liked text, disliked text, review date,
   stay date, room type, traveller type, nights.
5. **De-duplication:** Booking exposes no public review id, so `review_id = sha1(property | reviewer | date | title | liked | disliked)`
   is the primary key and inserts use `INSERT OR IGNORE`. Re-running never creates duplicates.
6. **Updating:** incremental mode walks newest→oldest and stops after 2 consecutive pages with nothing new.
   `--mode full` walks everything.
7. **Failure handling:**
   - A failing property is logged to `scrape_runs` and the others continue.
   - Pages already saved survive a mid-run failure (commit per page).
   - Zero recognised cards on page 1, or >50 % of cards failing validation, raises `LayoutChangedError` and saves the raw HTML to `data/debug/` for diagnosis.
   - The dashboard's *Data health* panel shows the last run status per property and a reviews-held vs. reviews-reported check.
8. **Fallbacks:** `--browser` for JS/bot-challenged pages; `--import-csv` to ingest an exported file (e.g. from the
   Booking extranet) through the same validation and de-dup path.

## Review insights methodology

- **Sentiment** from Booking's own score: negative ≤ 6.0, neutral 6.1–7.9, positive ≥ 8.0 (editable in `config.py`).
- **Topics:** eight operational topics (Cleanliness, Check-in experience, Staff & reception, Noise, Facilities, Location,
  Room condition, Value for money), each a list of keyword patterns in `topics.py`.
- **Issue vs praise:** Booking splits every review into *liked* and *disliked* boxes. A topic found in the disliked box is an
  **issue**, in the liked box **praise**. This avoids needing NLP to handle "not clean" vs "very clean". Text without that split (CSV imports) is
  classified sentence by sentence using positive/negative cue words, falling back to the star rating.
- **Insights** such as *"40% of negative reviews this week (4 of 10) mentioned cleanliness issues"* are generated for the selected
  week, plus week-on-week topic shifts (≥15 pts) and per-property rating moves (≥0.5 pts). Small samples are flagged and
  suppressed below thresholds (`MIN_SAMPLE`).

**Limits of the method:** keywords miss unusual wording, other languages and sarcasm; ambiguous words
("small", "old", "central") can mis-tag; a disliked-box line like "Nothing" is ignored but long free-text mixing praise
and complaints in one box is not separated. Treat topic percentages as a *triage signal* and use the feed to read the
underlying reviews. Next step if volume justifies it: an LLM classifier for ambiguous cases, validated against a hand-labelled sample.

## Dashboard (for non-technical staff)

- Headline cards: average rating this week, previous week, review count, % negative, each with change.
- "What stands out": plain-English findings with 🔴/🟢 markers.
- Property breakdown table; weekly rating trend; positive vs negative reviews per week; per-property trend.
- Topic tables (problems vs praise) and a property × topic hot-spot grid.
- Review feed with sentiment, topic, free-text search, sorting and "show more".
- Filters: properties and date range. **Week selector** defaults to *Last 7 days*, because a calendar week is nearly empty
  early in the week and would make the comparison misleading. *Last full week* and *This week so far* are available.

## Known limitations & assumptions

- **Terms of Service / legality.** Booking.com's terms restrict automated access. This project is a take-home exercise using
  public pages at low volume. For production, prefer an official route (Booking.com Connectivity/partner review API,
  extranet export via `--import-csv`, or a licensed review-aggregation provider) and get legal sign-off.
- **Fragility.** Selectors and endpoints are unofficial and can change or be blocked (AWS WAF / CAPTCHA). The code fails loudly rather
  than silently storing nothing, but a maintainer will occasionally need to update `SELECTORS`.
- **Coverage.** Booking may cap how deep the public list paginates and only shows reviews it chooses to display; the coverage check will show gaps.
- **Dates.** The review date is the publish date, not the stay date. New reviews can appear days after a stay, so the latest week can still grow.
- **Edited reviews** change their content hash and could be stored twice. Rare, and not de-duplicated.
- **Language.** Topic keywords are English-only; reviews are requested with `lang=en-gb`, so Booking may show machine-translated text.
- **Single-user local app:** SQLite and Streamlit, no authentication. For a team deployment put it behind SSO and move to Postgres.
- No credentials, cookies or API keys are used or stored.

## Ideas not built
Slack/email alert when a property's weekly average drops; response-rate tracking; per-room-type analysis; an LLM
summary of the week; auto-scheduled scraping with failure notifications.
