#!/usr/bin/env python3
"""
Azzurro Hotels - Guest Review Intelligence   (single file, Python standard library only)

HOW TO RUN (IDLE):  open this file in IDLE and press F5.  Your browser opens the dashboard.
                    In the page: "Load demo data" to explore, or "Update reviews now" to collect from Booking.com.
                    Press "Stop app" in the page (or Ctrl+C in the IDLE shell) to finish.
HOW TO RUN (terminal, optional):
    python azzurro_reviews.py                 start dashboard
    python azzurro_reviews.py scrape [full]   collect reviews (incremental by default)
    python azzurro_reviews.py demo            load synthetic demo reviews
    python azzurro_reviews.py export          write reviews to azzurro_reviews_export.csv
    python azzurro_reviews.py selftest        run built-in tests

COLLECTION METHOD (no API): Booking.com's public paginated review list is fetched over HTTPS (urllib),
parsed with html.parser, validated, and stored in SQLite with a content-hash id so reruns never duplicate.
Retries with back-off, bot-challenge detection, per-property failure isolation, CSV import fallback.
NOTE: parsing was tested on fixture HTML only; Booking changes markup often and may block automated access.
Their terms restrict scraping - for production use an official partner/extranet route.
"""
from __future__ import annotations

import calendar, csv, gzip, hashlib, html, json, logging, math, random, re, sqlite3, sys, threading
import time, urllib.error, urllib.parse, urllib.request, webbrowser
from datetime import date, datetime, timedelta, timezone
from html.parser import HTMLParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

try:
    BASE_DIR = Path(__file__).resolve().parent
except NameError:                      # some consoles don't define __file__
    BASE_DIR = Path.cwd()
DB_PATH = BASE_DIR / "azzurro_reviews.db"
DEBUG_DIR = BASE_DIR / "debug_html"
PORT = 8765

# ============================================================== CONFIG
PROPERTIES = [  # key, display name, public URL, booking slug
    ("paddington", "Olympic Hotel Paddington", "https://www.booking.com/hotel/au/olympic-paddington.html", "olympic-paddington"),
    ("potts_point", "Potts Point", "https://www.booking.com/hotel/au/venus-potts-point-sydney.html", "venus-potts-point-sydney"),
    ("central_sydney", "Central Sydney", "https://www.booking.com/hotel/au/venus-surry-hills.html", "venus-surry-hills"),
    ("darling_harbour", "Darling Harbour", "https://www.booking.com/hotel/au/chateau-de-venus.html", "chateau-de-venus"),
]
PROP_NAME = {k: n for k, n, _, _ in PROPERTIES}
NEGATIVE_MAX, POSITIVE_MIN, MIN_SAMPLE = 6.0, 8.0, 5      # Booking scores are 1-10
PAGE_SIZE = 25
REVIEW_LIST = ("https://www.booking.com/reviewlist.html?pagename={slug}&cc1=au&type=total"
               "&sort=f_recent_desc&rows={rows}&offset={offset}&lang=en-gb")
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/124.0 Safari/537.36")
log = logging.getLogger("azzurro")

# ============================================================== DATABASE
SCHEMA = """
CREATE TABLE IF NOT EXISTS reviews (
  review_id TEXT PRIMARY KEY, property_key TEXT NOT NULL, property_name TEXT NOT NULL,
  reviewer_name TEXT, reviewer_country TEXT, rating REAL, title TEXT, positive_text TEXT,
  negative_text TEXT, body TEXT, review_date TEXT NOT NULL, stay_date TEXT, room_type TEXT,
  traveler_type TEXT, nights INTEGER, source TEXT NOT NULL DEFAULT 'booking', scraped_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_prop_date ON reviews(property_key, review_date);
CREATE TABLE IF NOT EXISTS scrape_runs (id INTEGER PRIMARY KEY AUTOINCREMENT, started_at TEXT, finished_at TEXT,
  property_key TEXT, status TEXT, pages INTEGER, found INTEGER, inserted INTEGER, rejected INTEGER, error TEXT);
CREATE TABLE IF NOT EXISTS property_snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, captured_at TEXT,
  property_key TEXT, rating REAL, review_count INTEGER);
"""
COLS = ["review_id", "property_key", "property_name", "reviewer_name", "reviewer_country", "rating", "title",
        "positive_text", "negative_text", "body", "review_date", "stay_date", "room_type", "traveler_type",
        "nights", "source", "scraped_at"]


def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect(path=DB_PATH):
    conn = sqlite3.connect(str(path), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


def _norm(s):
    return re.sub(r"\W+", " ", (s or "").lower()).strip()


def make_review_id(pkey, reviewer, d, title, pos, neg, body=""):
    """Booking has no public review id: fingerprint the content (same review -> same id)."""
    raw = "|".join([pkey, _norm(reviewer), d, _norm(title), _norm(pos), _norm(neg), _norm(body)])
    return hashlib.sha1(raw.encode()).hexdigest()[:20]


def insert_reviews(conn, rows):
    before = conn.total_changes
    conn.executemany("INSERT OR IGNORE INTO reviews (%s) VALUES (%s)" % (",".join(COLS), ",".join(":" + c for c in COLS)),
                     [{c: r.get(c) for c in COLS} for r in rows])
    conn.commit()
    return conn.total_changes - before


def existing_ids(conn, pkey):
    return {r[0] for r in conn.execute("SELECT review_id FROM reviews WHERE property_key=?", (pkey,))}


def log_run(conn, pkey, started, status, pages, found, inserted, rejected, error=None):
    conn.execute("INSERT INTO scrape_runs (started_at,finished_at,property_key,status,pages,found,inserted,rejected,error)"
                 " VALUES (?,?,?,?,?,?,?,?,?)", (started, utcnow(), pkey, status, pages, found, inserted, rejected, error))
    conn.commit()

# ============================================================== DATA QUALITY
_PLACEHOLDER = re.compile(r"there are no comments available for this review", re.I)
_PREFIX = re.compile(r"^(liked|disliked)\s*[·:\-–]?\s*", re.I)


def clean_text(s):
    s = _PREFIX.sub("", re.sub(r"\s+", " ", s or "").strip())
    return "" if _PLACEHOLDER.search(s) else s


def validate_and_build(raw, pkey, source="booking"):
    """-> (row, None) if usable else (None, reason)."""
    d = raw.get("review_date")
    if not d:
        return None, "missing review date"
    try:
        parsed = datetime.strptime(d, "%Y-%m-%d").date()
    except ValueError:
        return None, "bad date %r" % d
    if parsed > date.today():
        return None, "date in the future"
    rating = raw.get("rating")
    try:
        rating = float(rating) if rating not in (None, "") else None
    except ValueError:
        return None, "unreadable rating"
    if rating is not None and not 1.0 <= rating <= 10.0:
        return None, "rating out of range (%s)" % rating
    pos, neg = clean_text(raw.get("positive_text")), clean_text(raw.get("negative_text"))
    body, title = clean_text(raw.get("body")), clean_text(raw.get("title"))
    if rating is None and not (pos or neg or body or title):
        return None, "no rating and no text"
    nights = raw.get("nights")
    row = {"property_key": pkey, "property_name": PROP_NAME[pkey],
           "reviewer_name": (raw.get("reviewer_name") or "").strip() or None,
           "reviewer_country": (raw.get("reviewer_country") or "").strip() or None,
           "rating": rating, "title": title, "positive_text": pos, "negative_text": neg, "body": body,
           "review_date": d, "stay_date": raw.get("stay_date") or None, "room_type": raw.get("room_type") or None,
           "traveler_type": raw.get("traveler_type") or None,
           "nights": int(nights) if str(nights or "").isdigit() else None, "source": source, "scraped_at": utcnow()}
    row["review_id"] = make_review_id(pkey, row["reviewer_name"], d, title, pos, neg, body)
    return row, None

# ============================================================== MINI HTML PARSER (replaces BeautifulSoup)
VOID = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}


class Node:
    __slots__ = ("tag", "attrs", "kids", "parent")

    def __init__(self, tag, attrs=None, parent=None):
        self.tag, self.attrs, self.kids, self.parent = tag, attrs or {}, [], parent


class _Builder(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = self.cur = Node("root")

    def handle_starttag(self, tag, attrs):
        n = Node(tag, {k: (v or "") for k, v in attrs}, self.cur)
        self.cur.kids.append(n)
        if tag not in VOID:
            self.cur = n

    def handle_startendtag(self, tag, attrs):
        self.cur.kids.append(Node(tag, {k: (v or "") for k, v in attrs}, self.cur))

    def handle_endtag(self, tag):
        n = self.cur
        while n is not None and n.tag != tag:
            n = n.parent
        if n is not None and n.parent is not None:
            self.cur = n.parent

    def handle_data(self, data):
        self.cur.kids.append(data)


def parse_html(text):
    b = _Builder()
    try:
        b.feed(text)
        b.close()
    except Exception as e:            # malformed HTML should degrade, not crash
        log.warning("HTML parse problem: %s", e)
    return b.root


def walk(node):
    for k in node.kids:
        if isinstance(k, Node):
            yield k
            yield from walk(k)


_SIMPLE = re.compile(r'^([a-zA-Z0-9]*)((?:\.[\w-]+)*)(?:\[([\w-]+)="([^"]*)"\])?$')


def _match(node, sel):
    tag, classes, attr, val = _SIMPLE.match(sel).groups()
    if tag and node.tag != tag:
        return False
    have = (node.attrs.get("class") or "").split()
    if any(c not in have for c in classes.split(".") if c):
        return False
    return not attr or node.attrs.get(attr) == val


def select(node, selector):
    """Tiny CSS subset: tag.class[attr="val"] with descendant chains ('a b')."""
    current = [node]
    for part in selector.split():
        found, seen = [], set()
        for base in current:
            for n in walk(base):
                if id(n) not in seen and _match(n, part):
                    seen.add(id(n))
                    found.append(n)
        current = found
    return current


def text_of(node):
    out = []

    def rec(n):
        for k in n.kids:
            out.append(k) if isinstance(k, str) else rec(k)
    rec(node)
    return re.sub(r"\s+", " ", " ".join(out)).strip()


def has_class_part(node, part):
    return any(part in (n.attrs.get("class") or "") for n in [node] + list(walk(node)))

# ============================================================== BOOKING PARSING
SELECTORS = {   # the ONLY place to edit if Booking changes its markup
    "card": ['[data-testid="review-card"]', "li.review_list_new_item_block", "div.c-review-block"],
    "reviewer": ['[data-testid="review-avatar"] .a3332d346a', ".bui-avatar-block__title"],
    "country": ['[data-testid="review-avatar"] .f4bd0794db', ".bui-avatar-block__subtitle"],
    "score": ['[data-testid="review-score"]', ".bui-review-score__badge", ".review-score-badge"],
    "title": ['[data-testid="review-title"]', ".c-review-block__title", ".bui-review-score__title"],
    "positive": ['[data-testid="review-positive-text"]'],
    "negative": ['[data-testid="review-negative-text"]'],
    "date": ['[data-testid="review-date"]', ".c-review-block__date"],
    "stay": ['[data-testid="review-stay-date"]', ".c-review-block__stay-date"],
    "room": ['[data-testid="review-room-name"]', ".c-review-block__room-link"],
    "traveler": ['[data-testid="review-traveler-type"]', ".review-panel-wide__traveller_type"],
}
_MONTHS = {m.lower(): i for i, m in enumerate(calendar.month_name) if m}
_MONTHS.update({m.lower(): i for i, m in enumerate(calendar.month_abbr) if m})
_DMY = re.compile(r"(\d{1,2})(?:st|nd|rd|th)?\s+([A-Za-z]{3,9})\.?,?\s+(\d{4})")
_MDY = re.compile(r"([A-Za-z]{3,9})\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(\d{4})")
_ISO = re.compile(r"(\d{4})-(\d{2})-(\d{2})")


def parse_date(text):
    """'Reviewed: 3 March 2025' | 'March 3, 2025' | '2025-03-03' -> ISO string or None."""
    if not text:
        return None
    try:
        m = _ISO.search(text)
        if m:
            return date(int(m[1]), int(m[2]), int(m[3])).isoformat()
        m = _DMY.search(text)
        if m and m[2].lower() in _MONTHS:
            return date(int(m[3]), _MONTHS[m[2].lower()], int(m[1])).isoformat()
        m = _MDY.search(text)
        if m and m[1].lower() in _MONTHS:
            return date(int(m[3]), _MONTHS[m[1].lower()], int(m[2])).isoformat()
    except ValueError:
        pass
    return None


def parse_rating(text):
    for tok in re.findall(r"\d{1,2}(?:[.,]\d)?", text or ""):
        v = float(tok.replace(",", "."))
        if 1.0 <= v <= 10.0:
            return v
    return None


def _first(card, key):
    for sel in SELECTORS[key]:
        for el in select(card, sel):
            t = text_of(el)
            if t:
                return t
    return ""


def _parse_card(card):
    pos, neg = _first(card, "positive"), _first(card, "negative")
    if not (pos or neg):                              # legacy layout: rows flagged by icon class
        for row in select(card, ".c-review__row"):
            body = select(row, ".c-review__body")
            if not body:
                continue
            if has_class_part(row, "review_great"):
                pos = text_of(body[0])
            elif has_class_part(row, "review_poor"):
                neg = text_of(body[0])
    nights = re.search(r"(\d+)\s+nights?", text_of(card), re.I)
    return {"reviewer_name": _first(card, "reviewer"), "reviewer_country": _first(card, "country"),
            "rating": parse_rating(_first(card, "score")), "title": _first(card, "title"),
            "positive_text": pos, "negative_text": neg, "review_date": parse_date(_first(card, "date")),
            "stay_date": _first(card, "stay"), "room_type": _first(card, "room"),
            "traveler_type": _first(card, "traveler"), "nights": nights[1] if nights else None}


def parse_reviews_html(html_text):
    root = parse_html(html_text)
    for sel in SELECTORS["card"]:
        cards = select(root, sel)
        if cards:
            return [_parse_card(c) for c in cards]
    return []


def parse_snapshot(html_text):
    """Overall rating + review count from JSON-LD, used to sanity-check coverage."""
    for s in select(parse_html(html_text), "script"):
        if "ld+json" not in s.attrs.get("type", ""):
            continue
        try:
            data = json.loads("".join(k for k in s.kids if isinstance(k, str)))
        except ValueError:
            continue
        for item in data if isinstance(data, list) else [data]:
            agg = item.get("aggregateRating") if isinstance(item, dict) else None
            if agg:
                try:
                    return float(agg["ratingValue"]), int(agg["reviewCount"])
                except (KeyError, TypeError, ValueError):
                    pass
    return None, None

# ============================================================== FETCHING (urllib)
class ScrapeError(Exception): pass
class BlockedError(ScrapeError): pass          # bot challenge / 403 / 429
class FetchError(ScrapeError): pass            # network / 5xx after retries
class LayoutChangedError(ScrapeError): pass    # page loaded, no review cards recognised


def looks_blocked(status, body):
    if status in (202, 403, 429):
        return True
    head = body[:6000].lower()
    return any(m in head for m in ("awswaf", "px-captcha", "captcha", "verify you are human", "are you a robot"))


def http_get(url, retries=4, timeout=30, delay=(2.0, 5.0)):
    """GET with exponential back-off; polite delay after success."""
    last = FetchError("unknown")
    for attempt in range(1, retries + 1):
        status, body = None, ""
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Language": "en-AU,en;q=0.9",
                                                       "Accept": "text/html,application/xhtml+xml", "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                status, raw = r.status, r.read()
                if "gzip" in (r.headers.get("Content-Encoding") or ""):
                    raw = gzip.decompress(raw)
            body = raw.decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            status = e.code
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last = FetchError("%s: %s" % (type(e).__name__, e))
        if status == 200 and not looks_blocked(status, body):
            time.sleep(random.uniform(*delay))
            return body
        if status is not None:
            if looks_blocked(status, body):
                last = BlockedError("blocked or challenged (HTTP %s)" % status)
            elif status == 404:
                raise FetchError("HTTP 404 (page not found) for %s" % url)
            else:
                last = FetchError("HTTP %s" % status)
        wait = min(60, 2 ** attempt * 3) + random.uniform(0, 2)
        log.warning("attempt %d/%d failed (%s); retrying in %.0fs", attempt, retries, last, wait)
        time.sleep(wait)
    raise last

# ============================================================== SCRAPE ORCHESTRATION
def scrape_property(conn, prop, mode="incremental", max_pages=60, stale_stop=2, get=http_get, say=print):
    pkey, _, url, slug = prop
    stats = {"pages": 0, "found": 0, "inserted": 0, "rejected": 0}
    known, stale = existing_ids(conn, pkey), 0
    try:                                           # coverage reference, never fatal
        rating, count = parse_snapshot(get(url))
        if count:
            conn.execute("INSERT INTO property_snapshots (captured_at,property_key,rating,review_count) VALUES (?,?,?,?)",
                         (utcnow(), pkey, rating, count))
            conn.commit()
    except ScrapeError as e:
        say("  (property page skipped: %s)" % e)
    for page in range(max_pages):
        body = get(REVIEW_LIST.format(slug=slug, rows=PAGE_SIZE, offset=page * PAGE_SIZE))
        raw = parse_reviews_html(body)
        if not raw:
            if page == 0:
                DEBUG_DIR.mkdir(exist_ok=True)
                path = DEBUG_DIR / ("%s_%s.html" % (pkey, datetime.now().strftime("%Y%m%d_%H%M%S")))
                path.write_text(body, encoding="utf-8")
                raise LayoutChangedError("no review cards recognised (page saved to %s)" % path)
            break
        stats["pages"] += 1
        good, seen = [], set()
        for r in raw:
            row, reason = validate_and_build(r, pkey)
            if row is None:
                stats["rejected"] += 1
            elif row["review_id"] not in seen:
                seen.add(row["review_id"])
                good.append(row)
        stats["found"] += len(good)
        new = [r for r in good if r["review_id"] not in known]
        stats["inserted"] += insert_reviews(conn, new)
        known.update(r["review_id"] for r in new)
        say("  page %d: %d reviews, %d new" % (page + 1, len(good), len(new)))
        if stats["rejected"] > 0.5 * stats["found"] + 10:
            raise LayoutChangedError("over half of parsed cards failed validation; markup likely changed")
        stale = stale + 1 if (mode == "incremental" and not new) else 0
        if stale >= stale_stop:
            break
    return stats


def run_scrape(conn, keys=None, mode="incremental", max_pages=60, get=http_get, say=print):
    """One property failing never stops the others."""
    out = {}
    for prop in PROPERTIES:
        if keys and prop[0] not in keys:
            continue
        say("%s ..." % prop[1])
        started = utcnow()
        try:
            s = scrape_property(conn, prop, mode, max_pages, get=get, say=say)
            log_run(conn, prop[0], started, "ok", s["pages"], s["found"], s["inserted"], s["rejected"])
            out[prop[0]] = dict(s, status="ok")
            say("  done: %d new" % s["inserted"])
        except Exception as e:
            log_run(conn, prop[0], started, "failed", 0, 0, 0, 0, "%s: %s" % (type(e).__name__, e))
            out[prop[0]] = {"status": "failed", "error": str(e)}
            say("  FAILED: %s" % e)
    return out


def import_csv(conn, path, pkey):
    """Fallback: CSV with review_date, rating and review_text (or positive_text / negative_text)."""
    good, bad = [], 0
    with open(path, newline="", encoding="utf-8-sig") as f:
        for rec in csv.DictReader(f):
            rec["body"] = rec.get("review_text") or rec.get("body") or ""
            rec["review_date"] = parse_date(rec.get("review_date")) or ""
            row, _ = validate_and_build(rec, pkey, source="csv")
            good.append(row) if row else None
            bad += row is None
    return insert_reviews(conn, good), bad

# ============================================================== TOPICS (keyword classifier)
TOPICS = {
    "Cleanliness": [r"clean\w*", r"dirt\w*", r"filth\w*", r"stain\w*", r"dust\w*", r"mou?ld\w*", r"hairs?\b", r"smell\w*",
                    r"odou?r", r"stink\w*", r"bed ?bugs?", r"cockroach\w*", r"roach\w*", r"pests?\b", r"rubbish", r"grim\w*",
                    r"sticky", r"hygien\w*", r"housekeep\w*", r"spotless"],
    "Check-in experience": [r"check[- ]?in", r"check[- ]?out", r"arriv\w*", r"keys?\b", r"key ?card", r"luggage", r"baggage",
                            r"waited", r"waiting", r"queue", r"self[- ]check", r"lockbox", r"key ?box", r"access code"],
    "Staff & reception": [r"staff", r"reception\w*", r"front desk", r"\bhost\b", r"manager", r"\brude\b", r"friendl\w*",
                          r"helpful", r"unhelpful", r"service", r"concierge", r"attentive", r"welcom\w*", r"hospitalit\w*",
                          r"unprofessional", r"customer"],
    "Noise": [r"nois\w*", r"\bloud\w*", r"\bquiet\w*", r"thin walls?", r"paper[- ]thin", r"traffic", r"music", r"part(y|ies)",
              r"sirens?", r"construction", r"drilling", r"nightclub", r"couldn'?t sleep", r"light sleeper", r"earplugs?",
              r"disturb\w*"],
    "Facilities": [r"wi-?fi", r"internet", r"\blifts?\b", r"elevators?", r"air[- ]?con\w*", r"\ba/c\b", r"heating", r"heater",
                   r"shower\w*", r"water pressure", r"hot water", r"\btv\b", r"television", r"kitchen\w*", r"laundry", r"pool",
                   r"gym", r"parking", r"breakfast", r"towels?", r"fridge", r"kettle", r"hair ?dryer", r"facilit\w*",
                   r"amenit\w*", r"lobby", r"stairs"],
    "Location": [r"location", r"located", r"close to", r"walk\w*", r"station", r"train", r"metro", r"\bbus\b", r"\bcbd\b",
                 r"central", r"convenient", r"nearby", r"\bnear\b", r"transport", r"restaurants?", r"cafes?", r"shops?",
                 r"harbou?r", r"airport", r"neighbou?rhood", r"unsafe", r"sketchy"],
    "Room condition": [r"mattress\w*", r"\bbeds?\b", r"pillows?", r"tiny", r"small", r"cramped", r"dated", r"worn", r"tired",
                       r"renovat\w*", r"maintenance", r"broken", r"leak\w*", r"damp", r"bathroom", r"carpet", r"\bold\b",
                       r"window\w*", r"peeling", r"furniture", r"comfort\w*", r"cosy", r"spacious", r"\broom\b", r"bedding",
                       r"curtains?", r"balcony"],
    "Value for money": [r"value", r"price\w*", r"cheap\w*", r"expensive", r"overpriced", r"worth", r"money", r"\bcost\w*",
                        r"afford\w*", r"\bpaid\b", r"\bpay\b", r"bargain", r"rip[- ]?off", r"fees?\b"],
}
_RX = {t: re.compile(r"\b(?:" + "|".join(p) + ")", re.I) for t, p in TOPICS.items()}
_NEG = re.compile(r"\b(not|no|never|didn'?t|wasn'?t|weren'?t|isn'?t|doesn'?t|don'?t|couldn'?t|poor|bad|worst|terrible|awful|"
                  r"horrible|dirty|rude|noisy|loud|broken|disappoint\w*|unhelpful|uncomfortable|tiny|small|cramped|dated|old|"
                  r"overpriced|expensive|smell\w*|stain\w*|mou?ld\w*|cockroach\w*|bugs?|issues?|problems?|complain\w*|lack\w*|"
                  r"unprofessional|slow|waited|cold|leak\w*|worn|tired|unsafe)\b", re.I)
_POS = re.compile(r"\b(great|good|excellent|amazing|lovely|friendly|helpful|clean|spotless|comfortable|perfect|loved?|nice|"
                  r"awesome|fantastic|wonderful|convenient|quiet|recommend\w*|spacious|cosy|brilliant|best|happy|easy|smooth)\b", re.I)
_NOTHING = re.compile(r"^(nothing|none|n/?a|no complaints?|all good|nil|-+)\.?$", re.I)


def topics_in(text):
    return {t for t, rx in _RX.items() if rx.search(text)} if text else set()


def classify(pos, neg, body, title, rating):
    """Issue/praise topics. Booking's liked/disliked boxes decide polarity; else sentence cues; else the star rating."""
    pos, neg = pos or "", ("" if _NOTHING.match((neg or "").strip()) else neg or "")
    if pos or neg:
        return topics_in(neg), topics_in(pos)
    issues, praises = set(), set()
    for s in re.split(r"(?<=[.!?])\s+|\s*;\s*|\s+but\s+", " ".join(x for x in (title, body) if x)):
        found = topics_in(s)
        if not found:
            continue
        n, p = bool(_NEG.search(s)), bool(_POS.search(s))
        if n and not p:
            issues |= found
        elif p and not n:
            praises |= found
        elif rating is not None:
            (issues if rating <= NEGATIVE_MAX else praises if rating >= POSITIVE_MIN else set()).update(found)
    return issues, praises

# ============================================================== METRICS (plain Python)
def sentiment_of(r):
    return "unrated" if r is None else "negative" if r <= NEGATIVE_MAX else "positive" if r >= POSITIVE_MIN else "neutral"


def load_rows(conn):
    rows = []
    for r in conn.execute("SELECT * FROM reviews"):
        d = dict(r)
        d["date"] = date.fromisoformat(d["review_date"])
        d["sent"] = sentiment_of(d["rating"])
        d["issues"], d["praises"] = classify(d["positive_text"], d["negative_text"], d["body"], d["title"], d["rating"])
        rows.append(d)
    return rows


def monday(d):
    return d - timedelta(days=d.weekday())


def between(rows, a, b):
    return [r for r in rows if a <= r["date"] <= b]


def week_rows(rows, start):
    return between(rows, start, start + timedelta(days=6))


def avg(rows):
    v = [r["rating"] for r in rows if r["rating"] is not None]
    return sum(v) / len(v) if v else None


def pct_neg(rows):
    return 100.0 * sum(r["sent"] == "negative" for r in rows) / len(rows) if rows else None


def diff(a, b):
    return None if a is None or b is None else a - b


def kpis(rows, start):
    cur, prev = week_rows(rows, start), week_rows(rows, start - timedelta(days=7))
    return {"avg": avg(cur), "prev_avg": avg(prev), "delta": diff(avg(cur), avg(prev)), "n": len(cur), "prev_n": len(prev),
            "neg": pct_neg(cur), "prev_neg": pct_neg(prev)}


def breakdown(rows, start):
    cur, prev = week_rows(rows, start), week_rows(rows, start - timedelta(days=7))
    out = []
    for key, name, _, _ in PROPERTIES:
        c = [r for r in cur if r["property_key"] == key]
        p = [r for r in prev if r["property_key"] == key]
        allp = [r for r in rows if r["property_key"] == key]
        out.append({"name": name, "cur": avg(c), "prev": avg(p), "delta": diff(avg(c), avg(p)), "n": len(c),
                    "neg": pct_neg(c), "all": avg(allp), "all_n": len(allp)})
    return out


def weekly_trend(rows):
    """[(monday, avg, pos, neu, neg)] with empty weeks kept."""
    if not rows:
        return []
    by = {}
    for r in rows:
        by.setdefault(monday(r["date"]), []).append(r)
    w, last, out = min(by), max(by), []
    while w <= last:
        g = by.get(w, [])
        out.append((w, avg(g), *(sum(r["sent"] == s for r in g) for s in ("positive", "neutral", "negative"))))
        w += timedelta(days=7)
    return out


def topic_counts(rows, kind="issues"):
    n = len(rows)
    res = [(t, sum(t in r[kind] for r in rows), 0.0) for t in TOPICS]
    res = [(t, c, 100.0 * c / n if n else 0.0) for t, c, _ in res]
    return sorted(res, key=lambda x: -x[1])


def insights(rows, start):
    cur, prev = week_rows(rows, start), week_rows(rows, start - timedelta(days=7))
    if not cur:
        return [("info", "No reviews were published in this week for the selected properties.")]
    out, neg = [], [r for r in cur if r["sent"] == "negative"]
    if neg:
        small = " (small sample: only %d negative review%s)" % (len(neg), "" if len(neg) == 1 else "s") if len(neg) < MIN_SAMPLE else ""
        for t, c, p in topic_counts(neg)[:3]:
            if c:
                out.append(("warn", "%.0f%% of negative reviews this week (%d of %d) mentioned %s issues%s." % (p, c, len(neg), t.lower(), small)))
    else:
        out.append(("good", "No negative reviews (%.1f or below) this week." % NEGATIVE_MAX))
    if len(cur) >= MIN_SAMPLE and len(prev) >= MIN_SAMPLE:
        a, b = {t: (c, p) for t, c, p in topic_counts(cur)}, {t: (c, p) for t, c, p in topic_counts(prev)}
        for t in TOPICS:
            d = a[t][1] - b[t][1]
            if abs(d) >= 15 and max(a[t][0], b[t][0]) >= 3:
                out.append(("warn" if d > 0 else "good", "%s complaints are %s week-on-week: %.0f%% to %.0f%% of reviews." %
                            (t, "up" if d > 0 else "down", b[t][1], a[t][1])))
    for key, name, _, _ in PROPERTIES:
        c = [r for r in cur if r["property_key"] == key]
        p = [r for r in prev if r["property_key"] == key]
        if len(c) >= 3 and len(p) >= 3:
            d = avg(c) - avg(p)
            if abs(d) >= 0.5:
                out.append(("warn" if d < 0 else "good", "%s: average rating %s %.1f points to %.1f (%d reviews)." %
                            (name, "fell" if d < 0 else "rose", abs(d), avg(c), len(c))))
    top = topic_counts(cur, "praises")[0]
    if top[1]:
        out.append(("good", "Most-praised area this week: %s (%d of %d reviews)." % (top[0].lower(), top[1], len(cur))))
    return out

# ============================================================== DEMO DATA (synthetic)
_POS_T = {"Location": ["Great location, walking distance to the train station and plenty of cafes.", "Super central, everything is close by."],
          "Staff & reception": ["The reception staff were friendly and very helpful.", "Lovely host, went out of his way to help us."],
          "Cleanliness": ["The room was spotless and the bed linen fresh.", "Very clean throughout."],
          "Value for money": ["Great value for money for Sydney.", "Cheap for the area and worth every dollar."],
          "Room condition": ["Comfortable bed and a quiet, cosy room.", "Room was spacious with a lovely view."],
          "Facilities": ["Good wifi and the air conditioning worked well.", "Hot shower with great water pressure."]}
_NEG_T = {"Cleanliness": ["The bathroom was dirty and there were hairs on the sheets.", "Room smelled musty and the carpet was stained."],
          "Check-in experience": ["Check-in took ages and we waited 40 minutes for a key.", "Nobody at reception when we arrived, couldn't get our key card."],
          "Staff & reception": ["The receptionist was rude and unhelpful.", "Staff seemed disinterested and the service was slow."],
          "Noise": ["Very noisy at night, thin walls and loud street traffic.", "Couldn't sleep because of the music from the bar next door."],
          "Facilities": ["The lift was broken and the wifi kept dropping.", "Air conditioning was loud and barely worked, no hot water in the morning."],
          "Room condition": ["Room was tiny and dated, the mattress was worn out.", "Bathroom had a leak and peeling paint."],
          "Value for money": ["Overpriced for what you get.", "Not worth the money."],
          "Location": ["Felt a bit sketchy walking back at night."]}
_BIAS = {"paddington": {"Noise": 3, "Room condition": 2}, "potts_point": {"Cleanliness": 3, "Check-in experience": 2},
         "central_sydney": {"Facilities": 3, "Noise": 2}, "darling_harbour": {"Staff & reception": 2, "Value for money": 3}}
_BASE = {"paddington": 8.1, "potts_point": 7.6, "central_sydney": 7.9, "darling_harbour": 8.4}


def load_demo(conn, days=240):
    rng, today, total = random.Random(42), date.today(), 0
    for key, name, _, _ in PROPERTIES:
        rows = []
        for i in range(days):
            d = today - timedelta(days=i)
            for _ in range(rng.choices([0, 1, 2], weights=[45, 40, 15])[0]):
                rating = max(2.5, min(10.0, round(rng.gauss(_BASE[key], 1.5) * 2) / 2))
                k = 0 if rating >= 9 else 1 if rating >= 7 else 2 if rating >= 5 else 3
                w = {t: 1 + _BIAS[key].get(t, 0) for t in _NEG_T}
                nt = rng.choices(list(w), weights=list(w.values()), k=k)
                raw = {"reviewer_name": rng.choice(["Alex", "Sam", "Priya", "Chen", "Maria", "John", "Aisha", "Tom", "Lena"]),
                       "reviewer_country": rng.choice(["Australia", "United Kingdom", "United States", "New Zealand", "Germany", "India"]),
                       "rating": rating, "title": "Exceptional" if rating >= 9 else "Good" if rating >= 7 else "Disappointing",
                       "positive_text": " ".join(rng.choice(_POS_T[t]) for t in rng.sample(list(_POS_T), rng.randint(1, 2))) if rating >= 5 else "",
                       "negative_text": " ".join(rng.choice(_NEG_T[t]) for t in dict.fromkeys(nt)),
                       "review_date": d.isoformat(), "stay_date": d.strftime("%B %Y"),
                       "room_type": rng.choice(["Double Room", "Queen Room", "Twin Room", "Studio"]),
                       "traveler_type": rng.choice(["Couple", "Solo traveller", "Group", "Family"]), "nights": rng.randint(1, 5)}
                row, _ = validate_and_build(raw, key, source="demo")
                rows.append(row) if row else None
        total += insert_reviews(conn, rows)
    return total

# ============================================================== SVG CHARTS
PALETTE = ["#2563eb", "#16a34a", "#d97706", "#9333ea"]
E = html.escape


def line_chart(series, labels, w=560, h=220):
    vals = [v for s in series.values() for v in s if v is not None]
    if not vals:
        return '<p class="muted">No data in this range.</p>'
    lo, hi = max(1, math.floor(min(vals) - 0.5)), min(10, math.ceil(max(vals) + 0.3))
    if hi - lo < 2:
        hi = lo + 2
    pl, pr, pt, pb = 34, 12, 10, 28
    n = len(labels)
    X = lambda i: pl + (w - pl - pr) * (i / (n - 1) if n > 1 else 0.5)
    Y = lambda v: pt + (h - pt - pb) * (1 - (v - lo) / (hi - lo))
    g = ['<svg viewBox="0 0 %d %d" class="chart" role="img">' % (w, h)]
    for v in range(lo, hi + 1):
        g.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" class="grid"/><text x="%d" y="%.1f" class="ax" text-anchor="end">%d</text>'
                 % (pl, w - pr, Y(v), Y(v), pl - 5, Y(v) + 4, v))
    for i in sorted({0, n // 2, n - 1}):
        g.append('<text x="%.1f" y="%d" class="ax" text-anchor="middle">%s</text>' % (X(i), h - 8, labels[i].strftime("%d %b")))
    for si, (name, vs) in enumerate(series.items()):
        col, seg = PALETTE[si % len(PALETTE)], []
        for i, v in enumerate(vs + [None]):
            if v is None:
                if len(seg) > 1:
                    g.append('<polyline fill="none" stroke="%s" stroke-width="2" points="%s"/>' % (col, " ".join(seg)))
                seg = []
            else:
                seg.append("%.1f,%.1f" % (X(i), Y(v)))
        for i, v in enumerate(vs):
            if v is not None:
                g.append('<circle cx="%.1f" cy="%.1f" r="3" fill="%s"><title>%s, week of %s: %.2f</title></circle>'
                         % (X(i), Y(v), col, E(name), labels[i].strftime("%d %b"), v))
    g.append("</svg>")
    if len(series) > 1:
        g.append('<div class="legend">%s</div>' % "".join('<span><i style="background:%s"></i>%s</span>' % (PALETTE[i % 4], E(n)) for i, n in enumerate(series)))
    return "".join(g)


def stacked_bars(trend, w=560, h=220):
    if not trend:
        return '<p class="muted">No data in this range.</p>'
    mx = max((p + u + n) for _, _, p, u, n in trend) or 1
    pl, pb, pt = 30, 28, 10
    n = len(trend)
    bw = (w - pl - 10) / n
    g = ['<svg viewBox="0 0 %d %d" class="chart" role="img">' % (w, h)]
    for t in (0, mx):
        y = pt + (h - pt - pb) * (1 - t / mx)
        g.append('<line x1="%d" x2="%d" y1="%.1f" y2="%.1f" class="grid"/><text x="%d" y="%.1f" class="ax" text-anchor="end">%d</text>' % (pl, w - 10, y, y, pl - 5, y + 4, t))
    for i, (wk, _, p, u, ng) in enumerate(trend):
        y0 = h - pb
        for val, col, lab in ((p, "#16a34a", "positive"), (u, "#cbd5e1", "neutral"), (ng, "#dc2626", "negative")):
            bh = (h - pt - pb) * val / mx
            y0 -= bh
            if val:
                g.append('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="%s"><title>week of %s: %d %s</title></rect>'
                         % (pl + i * bw + bw * .12, y0, bw * .76, bh, col, wk.strftime("%d %b"), val, lab))
    for i in sorted({0, n // 2, n - 1}):
        g.append('<text x="%.1f" y="%d" class="ax" text-anchor="middle">%s</text>' % (pl + i * bw + bw / 2, h - 8, trend[i][0].strftime("%d %b")))
    g.append('</svg><div class="legend"><span><i style="background:#16a34a"></i>Positive (8+)</span>'
             '<span><i style="background:#cbd5e1"></i>Neutral</span><span><i style="background:#dc2626"></i>Negative (6 or below)</span></div>')
    return "".join(g)

# ============================================================== WEB DASHBOARD
STATE = {"running": False, "log": [], "finished": ""}
LOCK = threading.Lock()
CSS = """
:root{--bg:#f6f7fb;--card:#fff;--tx:#1e293b;--mut:#64748b;--bd:#e2e8f0;--ac:#2563eb}
@media(prefers-color-scheme:dark){:root{--bg:#0f172a;--card:#1e293b;--tx:#e2e8f0;--mut:#94a3b8;--bd:#334155}}
*{box-sizing:border-box}body{margin:0;font:15px/1.45 system-ui,Segoe UI,Arial,sans-serif;background:var(--bg);color:var(--tx)}
main{max-width:1150px;margin:auto;padding:16px}h1{margin:.2em 0}h2{margin:1.4em 0 .4em;font-size:1.15em}
.card{background:var(--card);border:1px solid var(--bd);border-radius:10px;padding:14px;margin-bottom:12px}
.grid4{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px}.two{display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:12px}
.big{font-size:2em;font-weight:700}.muted{color:var(--mut);font-size:.9em}.up{color:#16a34a}.down{color:#dc2626}
table{width:100%;border-collapse:collapse}th,td{padding:6px 8px;border-bottom:1px solid var(--bd);text-align:left;font-size:.92em}th{color:var(--mut);font-weight:600}
.bar{background:var(--bd);border-radius:4px;height:10px;min-width:80px}.bar>div{background:var(--ac);height:10px;border-radius:4px}
.chart{width:100%;height:auto}.grid{stroke:var(--bd)}.ax{fill:var(--mut);font-size:11px}.legend{display:flex;gap:14px;flex-wrap:wrap;font-size:.85em;color:var(--mut)}
.legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:4px}
button,.btn,input,select{font:inherit;padding:6px 10px;border-radius:6px;border:1px solid var(--bd);background:var(--card);color:var(--tx)}
button.p{background:var(--ac);color:#fff;border-color:var(--ac);cursor:pointer}button{cursor:pointer}
.filters{display:flex;gap:12px;flex-wrap:wrap;align-items:end}.filters label{display:flex;flex-direction:column;font-size:.8em;color:var(--mut);gap:2px}
.chk{flex-direction:row!important;align-items:center;gap:4px!important;color:var(--tx)!important;font-size:.95em!important}
.rev{border-left:5px solid #cbd5e1}.rev.positive{border-left-color:#16a34a}.rev.negative{border-left-color:#dc2626}.rev.neutral{border-left-color:#d97706}
.badge{display:inline-block;font-weight:700;padding:2px 8px;border-radius:6px;background:var(--bd)}
.ban{padding:10px 14px;border-radius:8px;margin-bottom:12px}.warn{background:#fef3c7;color:#78350f}.info{background:#dbeafe;color:#1e3a8a}
.ins li{margin:.25em 0}.row{display:flex;justify-content:space-between;gap:10px;flex-wrap:wrap}pre{white-space:pre-wrap;margin:0;font-size:.85em}
"""


def fmt(v, d=1, suf=""):
    return "–" if v is None else "%.*f%s" % (d, v, suf)


def delta_html(v, d=2, inverse=False, unit=""):
    if v is None:
        return '<span class="muted">no comparison</span>'
    good = (v < 0) if inverse else (v > 0)
    cls = "muted" if abs(v) < 1e-9 else ("up" if good else "down")
    return '<span class="%s">%s%.*f%s vs previous week</span>' % (cls, "▲ " if v > 0 else "▼ " if v < 0 else "", d, abs(v), unit)


def bar_cell(pct, scale=60):
    return '<div class="bar"><div style="width:%d%%"></div></div>' % min(100, round(100 * pct / scale))


def render_dashboard(conn, q):
    g = lambda k, d="": (q.get(k) or [d])[0]
    all_rows = load_rows(conn)
    with LOCK:
        running, logs, finished = STATE["running"], list(STATE["log"][-12:]), STATE["finished"]
    head = ['<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
            '<title>Azzurro Guest Reviews</title><style>%s</style>%s</head><body><main>' %
            (CSS, '<meta http-equiv="refresh" content="3">' if running else "")]
    head.append('<div class="row"><h1>🏨 Azzurro Hotels – Guest Reviews</h1><div class="filters">'
                '<form method="post" action="/scrape"><button class="p" %s>⟳ Update reviews now</button></form>'
                '<form method="post" action="/demo"><button>Load demo data</button></form></div></div>' % ("disabled" if running else ""))
    if running or logs:
        head.append('<div class="ban info"><b>%s</b><pre>%s</pre></div>' % ("Updating reviews… this page refreshes automatically." if running else "Last update:", E("\n".join(logs))))
    if not all_rows:
        head.append('<div class="card"><h2>No reviews yet</h2><p>Click <b>Update reviews now</b> to collect from Booking.com (first run can take several minutes), '
                    'or <b>Load demo data</b> to explore the dashboard with made-up reviews.</p></div></main></body></html>')
        return "".join(head)
    if any(r["source"] == "demo" for r in all_rows):
        head.append('<div class="ban warn">⚠️ Showing <b>synthetic demo data</b> (not real guest reviews). '
                    '<form method="post" action="/cleardemo" style="display:inline"><button>Remove demo data</button></form></div>')

    # ---- filters
    today = date.today()
    sel = [k for k in q.get("p", []) if k in PROP_NAME] or [p[0] for p in PROPERTIES]
    latest = max(r["date"] for r in all_rows)
    def pdate(k, dflt):
        try:
            return date.fromisoformat(g(k))
        except ValueError:
            return dflt
    d_to, d_from = pdate("to", latest), pdate("from", latest - timedelta(days=90))
    win = g("win", "7d")
    start = {"7d": today - timedelta(days=6), "lastweek": monday(today) - timedelta(days=7), "thisweek": monday(today)}.get(win, today - timedelta(days=6))
    rows = [r for r in all_rows if r["property_key"] in sel]
    in_rng = between(rows, d_from, d_to)

    chk = "".join('<label class="chk"><input type="checkbox" form="f" name="p" value="%s" %s>%s</label>' % (k, "checked" if k in sel else "", E(n)) for k, n, _, _ in PROPERTIES)
    opts = lambda name, items, cur: "".join('<option value="%s" %s>%s</option>' % (E(v), "selected" if v == cur else "", E(l)) for v, l in items)
    head.append('<form id="f" method="get" class="card filters"><div class="filters">%s</div>'
                '<label>From<input type="date" name="from" value="%s"></label><label>To<input type="date" name="to" value="%s"></label>'
                '<label>Week to analyse<select name="win">%s</select></label><button class="p">Apply filters</button></form>' %
                (chk, d_from, d_to, opts("win", [("7d", "Last 7 days"), ("lastweek", "Last full week (Mon–Sun)"), ("thisweek", "This week so far")], win)))
    if not rows:
        return "".join(head) + "</main></body></html>"

    # ---- headline
    k = kpis(rows, start)
    end = min(start + timedelta(days=6), today)
    head.append('<h2>Week of %s – %s</h2><div class="grid4">' % (start.strftime("%d %b"), end.strftime("%d %b %Y")))
    head.append('<div class="card"><div class="muted">Average rating</div><div class="big">%s</div>%s</div>' % (fmt(k["avg"], 2), delta_html(k["delta"])))
    head.append('<div class="card"><div class="muted">Previous week</div><div class="big">%s</div><span class="muted">%d reviews</span></div>' % (fmt(k["prev_avg"], 2), k["prev_n"]))
    head.append('<div class="card"><div class="muted">Reviews this week</div><div class="big">%d</div>%s</div>' % (k["n"], delta_html(k["n"] - k["prev_n"] if k["prev_n"] else None, 0)))
    head.append('<div class="card"><div class="muted">%% negative (6 or below)</div><div class="big">%s</div>%s</div></div>' %
                (fmt(k["neg"], 0, "%"), delta_html(diff(k["neg"], k["prev_neg"]), 0, True, " pts")))
    if 0 < k["n"] < MIN_SAMPLE:
        head.append('<p class="muted">ℹ️ Only %d review(s) this week, so treat averages with caution.</p>' % k["n"])
    icon = {"warn": "🔴", "good": "🟢", "info": "ℹ️"}
    head.append('<h2>💡 What stands out</h2><div class="card"><ul class="ins" style="margin:0;padding-left:1.2em;list-style:none">%s</ul></div>' %
                "".join("<li>%s %s</li>" % (icon[l], E(t)) for l, t in insights(rows, start)))

    # ---- property breakdown
    head.append('<h2>Property breakdown</h2><div class="card" style="overflow-x:auto"><table><tr><th>Property</th><th>This week</th><th>Last week</th><th>Change</th>'
                '<th>Reviews</th><th>% negative</th><th>All-time avg</th></tr>')
    for b in breakdown(rows, start):
        if b["all_n"] == 0:
            continue
        ch = "–" if b["delta"] is None else '<span class="%s">%+.2f</span>' % ("up" if b["delta"] > 0 else "down" if b["delta"] < 0 else "muted", b["delta"])
        head.append("<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%d</td><td>%s</td><td>%s (%d)</td></tr>" %
                    (E(b["name"]), fmt(b["cur"], 2), fmt(b["prev"], 2), ch, b["n"], fmt(b["neg"], 0, "%"), fmt(b["all"], 2), b["all_n"]))
    head.append('</table><p class="muted">"–" means no reviews were published in that week.</p></div>')

    # ---- trends
    tr = weekly_trend(in_rng)
    labels = [t[0] for t in tr]
    head.append('<h2>Trends</h2><div class="two"><div class="card"><b>Average rating per week</b>%s</div>'
                '<div class="card"><b>Positive vs negative reviews per week</b>%s</div></div>' %
                (line_chart({"All selected": [t[1] for t in tr]}, labels) if tr else "<p class='muted'>No data.</p>", stacked_bars(tr)))
    if len(sel) > 1 and tr:
        series = {}
        for key in sel:
            pr = {t[0]: t[1] for t in weekly_trend([r for r in in_rng if r["property_key"] == key])}
            if pr:
                series[PROP_NAME[key]] = [pr.get(w) for w in labels]
        head.append('<div class="card"><b>Average rating per week by property</b>%s</div>' % line_chart(series, labels))

    # ---- topics
    head.append('<h2>What guests talk about</h2><p class="muted">Based on %d reviews in the date range. A review can mention several topics.</p><div class="two">' % len(in_rng))
    for title, kind in (("Problems mentioned", "issues"), ("Praised", "praises")):
        trs = "".join("<tr><td>%s</td><td>%d</td><td>%.0f%%</td><td>%s</td></tr>" % (E(t), c, p, bar_cell(p)) for t, c, p in topic_counts(in_rng, kind))
        head.append('<div class="card"><b>%s</b><table><tr><th>Topic</th><th>Reviews</th><th>Share</th><th></th></tr>%s</table></div>' % (title, trs))
    head.append("</div>")
    if len(sel) > 1:
        head.append('<div class="card" style="overflow-x:auto"><b>Problem hot-spots</b> <span class="muted">(%% of each property\'s reviews raising the issue)</span><table><tr><th>Topic</th>%s</tr>' %
                    "".join("<th>%s</th>" % E(PROP_NAME[k2]) for k2 in sel))
        for t in TOPICS:
            cells = ""
            for k2 in sel:
                pr = [r for r in in_rng if r["property_key"] == k2]
                p = 100.0 * sum(t in r["issues"] for r in pr) / len(pr) if pr else 0
                cells += '<td style="background:rgba(220,38,38,%.2f)">%.0f%%</td>' % (min(.6, p / 60 * .6), p)
            head.append("<tr><td>%s</td>%s</tr>" % (E(t), cells))
        head.append("</table></div>")

    # ---- feed
    fs, ft, fo, fq = g("sent", "all"), g("topic", "any"), g("sort", "new"), g("q").strip()
    try:
        limit = max(15, min(2000, int(g("limit", "15"))))
    except ValueError:
        limit = 15
    feed = list(in_rng)
    if fs != "all":
        feed = [r for r in feed if r["sent"] == fs]
    if ft in TOPICS:
        feed = [r for r in feed if ft in r["issues"]]
    if fq:
        feed = [r for r in feed if fq.lower() in " ".join((r["title"], r["positive_text"], r["negative_text"], r["body"])).lower()]
    keyf, rev = {"new": (lambda r: r["date"], True), "old": (lambda r: r["date"], False),
                 "low": (lambda r: r["rating"] if r["rating"] is not None else 99, False), "high": (lambda r: r["rating"] or 0, True)}.get(fo, (lambda r: r["date"], True))
    feed.sort(key=keyf, reverse=rev)
    head.append('<h2 id="feed">Review feed</h2><div class="card filters">'
                '<label>Sentiment<select form="f" name="sent">%s</select></label><label>Problem topic<select form="f" name="topic">%s</select></label>'
                '<label>Sort<select form="f" name="sort">%s</select></label><label>Search text<input form="f" name="q" value="%s" placeholder="e.g. lift, breakfast, rude"></label>'
                '<button class="p" form="f">Apply</button></div><p class="muted">%d reviews match</p>' %
                (opts("s", [("all", "All"), ("negative", "Negative"), ("neutral", "Neutral"), ("positive", "Positive")], fs),
                 opts("t", [("any", "Any")] + [(t, t) for t in TOPICS], ft),
                 opts("o", [("new", "Newest"), ("old", "Oldest"), ("low", "Lowest rating"), ("high", "Highest rating")], fo), E(fq), len(feed)))
    for r in feed[:limit]:
        who = " · ".join(x for x in [r["reviewer_name"], r["reviewer_country"]] if x)
        meta = " · ".join(x for x in [r["room_type"], r["traveler_type"], ("%d nights" % r["nights"]) if r["nights"] else None] if x)
        head.append('<div class="card rev %s"><div class="row"><div><span class="badge">%s</span> <b>%s</b><br><span class="muted">%s · %s%s</span></div><span class="muted">%s</span></div>%s%s%s%s</div>' %
                    (r["sent"], fmt(r["rating"]), E(r["title"] or ""), E(r["property_name"]), r["date"].strftime("%d %b %Y"), E(" · " + who if who else ""), E(meta),
                     "<p>👍 %s</p>" % E(r["positive_text"]) if r["positive_text"] else "", "<p>👎 %s</p>" % E(r["negative_text"]) if r["negative_text"] else "",
                     "<p>%s</p>" % E(r["body"]) if r["body"] else "",
                     '<span class="muted">Problems: %s</span>' % E(", ".join(sorted(r["issues"]))) if r["issues"] else ""))
    if limit < len(feed):
        qq = {kk: v for kk, v in ((kk, (q.get(kk) or [None])[0]) for kk in ("from", "to", "win", "sent", "topic", "sort", "q")) if v}
        qs = urllib.parse.urlencode(list(qq.items()) + [("p", x) for x in sel] + [("limit", limit + 15)])
        head.append('<p><a class="btn" href="/?%s#feed">Show more reviews</a></p>' % E(qs))

    # ---- data health
    head.append('<h2>🔧 Data health &amp; method</h2><div class="card"><p>Latest review in data: <b>%s</b> · Total reviews: <b>%d</b></p>' % (latest.strftime("%d %b %Y"), len(all_rows)))
    runs = conn.execute("SELECT * FROM scrape_runs WHERE id IN (SELECT MAX(id) FROM scrape_runs GROUP BY property_key)").fetchall()
    if runs:
        head.append("<table><tr><th>Property</th><th>Last update (UTC)</th><th>Status</th><th>New</th><th>Problem</th></tr>%s</table>" %
                    "".join("<tr><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>" % (E(PROP_NAME.get(r["property_key"], "")), E(r["finished_at"] or ""),
                            "✅ ok" if r["status"] == "ok" else "❌ failed", r["inserted"], E(r["error"] or "")) for r in runs))
        if any(r["status"] == "failed" for r in runs):
            head.append('<div class="ban warn">The last update failed for at least one property, so figures may be out of date.</div>')
    snaps = conn.execute("SELECT * FROM property_snapshots WHERE id IN (SELECT MAX(id) FROM property_snapshots GROUP BY property_key)").fetchall()
    if snaps:
        held = {k2: sum(r["property_key"] == k2 and r["source"] == "booking" for r in all_rows) for k2 in PROP_NAME}
        head.append("<p><b>Coverage check</b> (reviews we hold vs. count Booking reports)</p><table>%s</table>" %
                    "".join("<tr><td>%s</td><td>Booking reports %s</td><td>we hold %d</td></tr>" % (E(PROP_NAME.get(s["property_key"], "")), s["review_count"], held.get(s["property_key"], 0)) for s in snaps))
    head.append('<p class="muted">Sentiment uses Booking\'s 1–10 score: negative ≤ %.1f, positive ≥ %.1f. Topics are matched by keyword: text in a guest\'s <i>disliked</i> box counts '
                'as a problem, <i>liked</i> box as praise. Keywords can miss unusual wording or sarcasm, so use the feed to read the real reviews. '
                'Reviews can appear days after a stay, so the latest week may fill in later.</p>'
                '<form method="post" action="/quit"><button>Stop app</button></form></div>' % (NEGATIVE_MAX, POSITIVE_MIN))
    head.append("</main></body></html>")
    return "".join(head)


def _bg_scrape(mode="incremental"):
    def say(m):
        with LOCK:
            STATE["log"].append(m)
    conn = connect()
    try:
        res = run_scrape(conn, mode=mode, say=say)
        ok = sum(r["status"] == "ok" for r in res.values())
        say("Finished: %d of %d properties updated, %d new reviews." % (ok, len(res), sum(r.get("inserted", 0) for r in res.values())))
    except Exception as e:
        say("Unexpected error: %s" % e)
    finally:
        conn.close()
        with LOCK:
            STATE["running"] = False


class Handler(BaseHTTPRequestHandler):
    server_version = "Azzurro/1.0"

    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="text/html; charset=utf-8"):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        if u.path != "/":
            return self._send(404, "Not found", "text/plain")
        conn = connect()
        try:
            self._send(200, render_dashboard(conn, urllib.parse.parse_qs(u.query)))
        except Exception as e:                     # never show a blank page to staff
            log.exception("render failed")
            self._send(500, "<h1>Something went wrong</h1><pre>%s</pre><p><a href='/'>Back</a></p>" % E(repr(e)))
        finally:
            conn.close()

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if path == "/scrape":
            with LOCK:
                start = not STATE["running"]
                if start:
                    STATE.update(running=True, log=["Starting update…"])
            if start:
                threading.Thread(target=_bg_scrape, daemon=True).start()
        elif path == "/demo":
            c = connect()
            n = load_demo(c)
            c.close()
            with LOCK:
                STATE["log"] = ["Loaded %d synthetic demo reviews." % n]
        elif path == "/cleardemo":
            c = connect()
            c.execute("DELETE FROM reviews WHERE source='demo'")
            c.commit()
            c.close()
        elif path == "/quit":
            self._send(200, "<h2>Stopped. You can close this tab.</h2>")
            threading.Thread(target=self.server.shutdown, daemon=True).start()
            return
        self.send_response(303)
        self.send_header("Location", "/")
        self.end_headers()


def serve(open_browser=True):
    for port in range(PORT, PORT + 20):
        try:
            srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
            break
        except OSError:
            continue
    else:
        sys.exit("No free port found.")
    url = "http://127.0.0.1:%d/" % port
    print("Dashboard running at %s   (Ctrl+C or the 'Stop app' button to stop)" % url)
    if open_browser:
        threading.Timer(0.8, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
        print("Stopped.")

# ============================================================== SELF-TEST
def selftest():
    import tempfile, os
    new = ('<div data-testid="review-card"><div data-testid="review-avatar"><div class="a3332d346a">Priya</div><div class="f4bd0794db">India</div></div>'
           '<div data-testid="review-score">Scored 8.0</div><h4 data-testid="review-title">Very good</h4><span data-testid="review-date">Reviewed: 3 March 2025</span>'
           '<span data-testid="review-room-name">Queen Room</span><span>2 nights</span><div data-testid="review-positive-text">Liked Great location</div>'
           '<div data-testid="review-negative-text">Disliked Room was tiny</div></div>'
           '<div data-testid="review-card"><div data-testid="review-score">4,5</div><span data-testid="review-date">12 Feb 2025</span>'
           '<div data-testid="review-negative-text">There are no comments available for this review</div></div>')
    old = ('<li class="review_list_new_item_block"><div class="bui-avatar-block__title">Tom</div><div class="bui-review-score__badge">9.0</div>'
           '<span class="c-review-block__date">Reviewed: January 5, 2025</span><div class="c-review__row"><i class="bk-icon -iconset-review_great"></i>'
           '<span class="c-review__body">Spotless</span></div><div class="c-review__row"><i class="bk-icon -iconset-review_poor"></i>'
           '<span class="c-review__body">Noisy street</span></div></li>')
    assert parse_date("Reviewed: 3 March 2025") == "2025-03-03" and parse_date("January 5, 2025") == "2025-01-05" and parse_date("31 Feb 2025") is None
    assert parse_rating("Scored 8.0") == 8.0 and parse_rating("4,5") == 4.5
    r = parse_reviews_html(new)
    assert len(r) == 2 and (r[0]["reviewer_name"], r[0]["rating"], r[0]["review_date"], r[0]["nights"]) == ("Priya", 8.0, "2025-03-03", "2")
    o = parse_reviews_html(old)[0]
    assert (o["positive_text"], o["negative_text"], o["rating"]) == ("Spotless", "Noisy street", 9.0)
    assert parse_reviews_html("<html><p>redesigned</p></html>") == []
    assert parse_snapshot('<script type="application/ld+json">{"aggregateRating":{"ratingValue":"8.4","reviewCount":"1203"}}</script>') == (8.4, 1203)
    assert validate_and_build({"review_date": None, "rating": 8}, "paddington")[1] == "missing review date"
    assert "range" in validate_and_build({"review_date": "2025-01-01", "rating": 11}, "paddington")[1]
    assert validate_and_build({"review_date": "2025-01-01", "rating": 3, "negative_text": "There are no comments available for this review"}, "paddington")[0]["negative_text"] == ""
    iss, pra = classify("Great location", "Very noisy and dirty bathroom", "", "", 6)
    assert pra == {"Location"} and iss == {"Noise", "Cleanliness", "Room condition"}
    assert classify("Lovely", "Nothing", "", "", 10)[0] == set()

    def card(n, day):
        return ('<div data-testid="review-card"><div data-testid="review-avatar"><div class="a3332d346a">G%d</div></div><div data-testid="review-score">8.0</div>'
                '<span data-testid="review-date">%s</span><div data-testid="review-positive-text">Nice %d</div></div>' % (n, day, n))
    pages = {0: "".join(card(i, "5 March 2025") for i in range(25)), 1: "".join(card(i, "1 March 2025") for i in range(25, 50)),
             2: "".join(card(i, "1 Feb 2025") for i in range(50, 75))}
    fake = lambda url: pages.get(int(url.split("offset=")[1].split("&")[0]) // 25, "<html></html>") if "offset=" in url else "<html></html>"
    tmp = tempfile.mktemp(suffix=".db")
    conn = connect(tmp)
    quiet = lambda m: None
    s1 = scrape_property(conn, PROPERTIES[0], "full", get=fake, say=quiet)
    assert (s1["pages"], s1["inserted"]) == (3, 75), s1
    s2 = scrape_property(conn, PROPERTIES[0], "incremental", get=fake, say=quiet)
    assert (s2["inserted"], s2["pages"]) == (0, 2), s2
    pages[0] = card(999, "6 March 2025") + "".join(card(i, "5 March 2025") for i in range(24))
    assert scrape_property(conn, PROPERTIES[0], "incremental", get=fake, say=quiet)["inserted"] == 1
    assert conn.execute("SELECT COUNT(*) FROM reviews").fetchone()[0] == 76
    try:
        scrape_property(conn, PROPERTIES[1], get=lambda u: "<html>redesign</html>", say=quiet)
        raise AssertionError("expected LayoutChangedError")
    except LayoutChangedError:
        pass
    conn.execute("DELETE FROM reviews")
    mon = monday(date.today()) - timedelta(days=7)
    rows = []
    for i in range(6):
        rows.append({"property_key": "paddington", "date": mon + timedelta(days=i % 5), "rating": 4.0, "sent": "negative",
                     "issues": {"Cleanliness"} if i < 3 else {"Noise"}, "praises": set()})
    for i in range(4):
        rows.append({"property_key": "paddington", "date": mon + timedelta(days=i), "rating": 9.0, "sent": "positive", "issues": set(), "praises": set()})
    k = kpis(rows, mon)
    assert k["n"] == 10 and abs(k["avg"] - 6.0) < 1e-9 and k["prev_avg"] is None
    assert any("50% of negative reviews this week (3 of 6) mentioned cleanliness" in t for _, t in insights(rows, mon))
    n = load_demo(conn, 60)
    assert n > 50
    page = render_dashboard(conn, {})
    assert "Average rating" in page and "synthetic demo data" in page and "<svg" in page
    conn.close()
    os.remove(tmp)
    print("All self-tests passed.")


def main(argv):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cmd = argv[1] if len(argv) > 1 else "serve"
    if cmd == "serve":
        serve()
    elif cmd == "scrape":
        res = run_scrape(connect(), mode="full" if "full" in argv else "incremental")
        sys.exit(2 if res and all(r["status"] == "failed" for r in res.values()) else 0)
    elif cmd == "demo":
        print("Loaded %d demo reviews" % load_demo(connect()))
    elif cmd == "export":
        conn = connect()
        out = BASE_DIR / "azzurro_reviews_export.csv"
        with open(out, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(COLS)
            w.writerows([[r[c] for c in COLS] for r in conn.execute("SELECT * FROM reviews ORDER BY review_date DESC")])
        print("Wrote", out)
    elif cmd == "import":
        print("Imported %d new, %d rejected" % import_csv(connect(), argv[2], argv[3]))
    elif cmd == "selftest":
        selftest()
    else:
        print(__doc__)


if __name__ == "__main__":
    main(sys.argv)
