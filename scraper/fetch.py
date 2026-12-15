"""
Bexar County Motivated Seller Lead Scraper v28.34
HYBRID SCRAPER:
  Primary:   bexar.tx.publicsearch.us  (Selenium, runs 2x daily)
  Secondary: ArcGIS GIS layer (urllib, runs weekly on Sunday)
  Owner enrichment: 5-strategy ArcGIS parcel lookup

  v28.32 changes:
    - fetch_deed_and_arv(): fix BCAD accordion click using JS targeting
      tr[onclick]/td[onclick] — the actual trueautomation.com mechanism
    - Backfill eligibility: changed from is_new-only to any record with
      prop_id and no deed_date (backfills all existing leads with prop_id)
    - 3-strategy fallback: JS click -> Selenium element click -> table scan
    - Explicit 10s wait for date pattern after accordion click

  v28.31 changes:
    - Store PropID from ArcGIS parcel layer on every enriched record
    - fetch_deed_and_arv(): Selenium scrape of bexar.trueautomation.com for new leads only
      * Deed History row 1 -> deed_date, tenure_years, tenure_score_bonus
      * Values section -> last_sale_amt (ARV comp / equity signal)
    - Capped at 30 leads/run, skips leads that already have deed_date
    - Preserve prop_id, deed_date, last_sale_amt, tenure_years in merge step

  v28.30 changes:
    - Tenure scoring: pull SaleDate from ArcGIS parcel layer (no field found — superseded by v28.31)
    - Store sale_date_arcgis (last owner purchase date), tenure_years, tenure_score_bonus
    - score_record() adds tenure bonus: 15+yr=+25, 10-14yr=+15, 5-9yr=+5

  v28.29 fixes:
    - Removed fetch_code_enforcement step — bulk CE API returns 403 Forbidden
      from GitHub Actions IPs; per-address CE lookup in vbp_scraper works fine
    - CE Only leads will age out naturally via 90-day filter
    - Merge step preserves VBP CE violation fields from prev_records
    - Early exit: 2 consecutive pages with 0 new leads stops chunk immediately
"""

import json
import logging
import os
import re
import time
import urllib.request
import urllib.parse
from datetime import datetime, timezone, timedelta
from lp_scraper import scrape_lis_pendens

from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

# ── URLS ──────────────────────────────────────────────────────────────────────
PUBLICSEARCH_BASE  = "https://bexar.tx.publicsearch.us"
FORECLOSURE_BASE   = "https://maps.bexar.org/arcgis/rest/services/CC/ForeclosuresProd/MapServer"
PARCELS_URL        = "https://maps.bexar.org/arcgis/rest/services/Parcels/MapServer/0"
PAGES_RECORDS      = "https://e4property.github.io/bexar-leads/records.json"
CODE_ENFORCE_URL   = (
    "https://services.arcgis.com/g1fRTDLeMgspWrYp/arcgis/rest"
    "/services/311_All_Service_Calls/FeatureServer/0"
)

BCAD_DETAIL_URL    = "https://bexar.trueautomation.com/clientdb/Property.aspx?cid=110&prop_id={prop_id}"
DEED_FETCH_LIMIT   = 30   # max leads to hit BCAD detail page per run
ARV_FETCH_LIMIT    = 30   # max leads to look up via HomeHarvest/Realtor.com per run
LIEN_ABSENTEE_CHECK_LIMIT = 40  # max non-stacked lien leads to run through lookup_owner() per run
ON_MARKET_STATUSES     = {"FOR_SALE", "PENDING"}
ON_MARKET_REFRESH_DAYS = 7    # re-check a lead's market status at most this often
# 2026-08-21: a single run doing ARV(30) then refresh(30) back-to-back hit a
# hard Realtor.com AuthenticationError wall after ~27 consecutive requests
# that never recovered for the rest of the run (all 30 refresh calls failed).
# Keeping this pass small so the combined per-run total stays under that.
ON_MARKET_REFRESH_LIMIT = 15  # max already-checked leads to re-check per run

LAYERS = [
    {"index": 0, "type": "NOF", "label": "Mortgage Foreclosure"},
    {"index": 1, "type": "TAX", "label": "Tax Foreclosure"},
]

# ── CODE ENFORCEMENT TARGET CATEGORIES ───────────────────────────────────────
CE_CATEGORIES = {
    "AP1": "Absentee Property Assessment",
    "M03": "Minimum Housing: Premises",
    "M04": "Minimum Housing: Interior",
    "M05": "Minimum Housing: Exterior",
    "Z89": "Dangerous Premises: Cut & Clean",
    "Z90": "Dangerous Premises: Secure Only",
    "Z91": "Emergency: Main Structure",
    "Z92": "Emergency: Accessory Structure",
    "Z97": "Emergency: Main & Accessory",
    "Z98": "Dangerous Premises: Clean & Secure",
    "Z99": "BSB Ordered: All",
    "Z82": "Vacant Structure Unsecured",
    "VCB": "Vacant Structure Inventory",
    "H90": "Historic Bldg: No Permits/COA",
}

CE_DANGEROUS = {"Z89", "Z90", "Z91", "Z92", "Z97", "Z98", "Z99"}
CE_VACANT    = {"Z82", "VCB", "H90"}
CE_ABSENTEE  = {"AP1"}
CE_MIN_HOUS  = {"M03", "M04", "M05"}

RUN_TIMESTAMP = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
TODAY         = datetime.now(timezone.utc)
TODAY_NAIVE   = datetime.now()
IS_SUNDAY     = TODAY.weekday() == 6
KEEP_DAYS     = 90
# 2026-10-01: dropped from 7 to 2. Root-caused via git history (not another
# guessed environmental fix) that page 2+ of a date-range chunk has been
# reliably broken on the site's own advancedSearch mechanism since
# sometime after 2026-09-07 (confirmed pagination worked fine as of that
# date -- the bug back then was the OPPOSITE: too many real full pages
# causing 1.5hr+ hangs, which is why MAX_PAGES got added). No code in the
# pagination path changed between then and now, pointing at a site-side
# change, not ours -- and tested three different environmental theories
# (IP/location via self-hosted runner, headless detection, automation-
# fingerprint masking) without success, all while page 1 of every single
# chunk succeeded 100% of the time, every test, all day. Rather than keep
# fighting a broken page-2+ mechanism, sidestep it: with Bexar averaging
# ~100+ NOF filings/week recently, a 2-day chunk should almost always
# stay under the 50-row single-page limit, so no chunk should ever need
# page 2 at all.
CHUNK_DAYS    = 2
PAGE_TIMEOUT  = 180
CUTOFF_DATE   = TODAY_NAIVE - timedelta(days=KEEP_DAYS)
# Set when the clerk site serves its bot-block page. We respect the block: no
# retries, no login, no doc lookups -- the run carries on with the county's own
# open-data layers instead of waiting out timeouts.
PS_BLOCKED    = False


def block_page(driver, waited=0):
    """True if the clerk site is showing its block page instead of results."""
    try:
        title = (driver.title or "").lower()
    except Exception:
        return False
    # "Just a moment" can clear on its own, so only call it a block after 60s.
    return "attention required" in title or ("just a moment" in title and waited > 60)


DOC_FETCH_LIMIT = 8   # max leads to OCR for loan/lender detail per run -- was 20, but each lead can
                        # need a page load + screenshot + tesseract OCR + a second page hop, and a run
                        # hit the 90-min workflow timeout and got killed (2026-08-19, 106 min elapsed,
                        # nothing deployed) with this cap at 20. Trading backlog speed for runs that
                        # actually finish.


# ── HELPERS ───────────────────────────────────────────────────────────────────
def fetch_json(url, retries=3, timeout=25):
    for attempt in range(retries):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": "BexarScraper/28.32", "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", errors="replace"))
        except Exception as e:
            if attempt < retries - 1:
                time.sleep(2)
            else:
                log.debug(f"fetch failed: {e}")
                return {}


def arcgis_query(layer_url, where, fields="*", limit=200):
    all_features = []
    offset = 0
    while True:
        try:
            params = urllib.parse.urlencode({
                "where":             where,
                "outFields":         fields,
                "returnGeometry":    "false",
                "resultOffset":      offset,
                "resultRecordCount": limit,
                "f":                 "json",
            })
            data = fetch_json(f"{layer_url}/query?{params}")
            if not data or "error" in data:
                break
            batch = data.get("features", [])
            all_features.extend(batch)
            if not data.get("exceededTransferLimit", False) or len(batch) < limit:
                break
            offset += len(batch)
        except Exception as e:
            log.debug(f"arcgis_query error: {e}")
            break
    return all_features


def pick(attrs, *candidates, default=""):
    for c in candidates:
        v = attrs.get(c)
        if v is not None and str(v).strip() not in ("", "None", "null", "<Null>", "NULL"):
            return str(v).strip()
    return default


def normalize(s):
    return " ".join(str(s).upper().split())


def load_known_docs():
    local_path = Path("dashboard/records.json")
    if local_path.exists():
        try:
            prev = json.loads(local_path.read_text())
            docs = {str(rec.get("doc_number", "")) for rec in prev if rec.get("doc_number")}
            log.info(f"Loaded {len(docs)} known doc numbers from local records.json")
            return docs, prev
        except Exception as e:
            log.warning(f"Local records.json load failed: {e}")

    url = PAGES_RECORDS + "?nocache=" + str(int(time.time()))
    try:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "BexarScraper/28.32",
                     "Accept": "application/json",
                     "Cache-Control": "no-cache"})
        with urllib.request.urlopen(req, timeout=20) as r:
            prev = json.loads(r.read().decode("utf-8", errors="replace"))
        docs = {str(rec.get("doc_number", "")) for rec in prev if rec.get("doc_number")}
        log.info(f"Loaded {len(docs)} known doc numbers from GitHub Pages")
        return docs, prev
    except Exception as e:
        log.info(f"No previous records found (first run?): {e}")
        return set(), []


def parse_recorded_date(date_str):
    try:
        return datetime.strptime(date_str.strip(), "%m/%d/%Y")
    except Exception:
        return None


def ms_to_date_str(ms):
    if not ms:
        return ""
    try:
        return datetime.utcfromtimestamp(int(ms) / 1000).strftime("%m/%d/%Y")
    except Exception:
        return ""


# ── TENURE HELPERS ────────────────────────────────────────────────────────────
def parse_arcgis_sale_date(raw_val):
    if not raw_val:
        return "", None
    if isinstance(raw_val, (int, float)) and raw_val > 1_000_000:
        try:
            dt = datetime.utcfromtimestamp(int(raw_val) / 1000)
            years = (TODAY_NAIVE - dt).days // 365
            return dt.strftime("%m/%d/%Y"), max(years, 0)
        except Exception:
            return "", None
    raw_str = str(raw_val).strip()
    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%Y%m%d"):
        try:
            dt = datetime.strptime(raw_str, fmt)
            years = (TODAY_NAIVE - dt).days // 365
            return dt.strftime("%m/%d/%Y"), max(years, 0)
        except Exception:
            continue
    return "", None


def tenure_bonus(tenure_years):
    if tenure_years is None:
        return 0
    if tenure_years >= 15:
        return 25
    if tenure_years >= 10:
        return 15
    if tenure_years >= 5:
        return 5
    return 0


# ── RECORD FILTER ─────────────────────────────────────────────────────────────
STRUCK_OFF_DOC_RE = re.compile(r"^\d{4}TA\d+$")

def should_keep(rec):
    # Found 2026-08-26: 42 records with a doc_number like "2019TA100098" turned
    # out to be a mis-scraped Land Records DEED where COUNTY OF BEXAR is both
    # grantor and grantee -- the county formally taking ownership of a
    # property struck off at a PAST tax sale (nobody bid). The doc_number
    # field here was never actually a document number; it's the old tax-suit
    # cause number sitting in the Legal Description column, misread as the
    # doc number by whatever path produced these. There's no homeowner left
    # to work -- the county already owns it. 10 of the 42 had already been
    # pushed to Jarvis with a phone on file before this was caught. Reject
    # unconditionally regardless of what else looks populated on the record.
    # 2026-11-08: records from the county's live tax-sale GIS layer
    # (source == "arcgis_tax") carry the same ####TA###### cause numbers but are
    # UPCOMING sales of properties still held by a private owner (HGO owner check
    # on all 19 Dec-2026 listings returned private parties). They are exempt from
    # this rule; government-owned ones are dropped after owner enrichment instead.
    if rec.get("source") != "arcgis_tax" and STRUCK_OFF_DOC_RE.match(rec.get("doc_number", "") or ""):
        return False
    addr = rec.get("address", "").strip().upper()
    if not addr and not rec.get("owner") and not rec.get("sale_date"):
        return False
    if addr in ("N/A", "NA") and not rec.get("owner") and not rec.get("sale_date"):
        return False
    # 2026-10-01: removed the date_filed/CUTOFF_DATE age check that used to
    # live here. This function runs on EVERY scrape (not just the dedicated
    # purge_past_auctions.py step), and unlike that script, had no
    # has_ghl_activity exemption at all -- a worked, pushed-to-Jarvis APPT
    # lead sitting past 90 days with no sale_date yet could get silently
    # dropped from records.json by an ordinary scrape run, not a purge.
    # purge_past_auctions.py already owns all age/staleness-based removal
    # (180-day threshold for no-sale-date NOF/TAX, GHL-activity-aware,
    # explicit APPT/VBP/CE exemptions) and runs as its own step right after
    # this script in scrape.yml -- this function should only ever reject
    # genuine garbage data (struck-off docs, completely empty records),
    # never decide a real lead is "too old" to keep around.
    sale_date_str = rec.get("sale_date", "")
    if sale_date_str:
        try:
            if datetime.strptime(sale_date_str.strip(), "%m/%d/%Y") >= TODAY_NAIVE:
                return True
        except Exception:
            pass
    return True


# ── SELENIUM SETUP ────────────────────────────────────────────────────────────
def get_driver():
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options

    opts = Options()
    # 2026-10-01: testing headed mode -- moving to a self-hosted runner
    # didn't fix SUSPICIOUS STOP (still fired from this exact machine's own
    # connection), which rules out IP/location as the cause. An existing
    # comment on goto_doc_by_docnumber() already suspected "a bot-challenge
    # interstitial headless Chrome hits that an interactive session
    # doesn't" (same suspicion documented on Nueces's analogous function)
    # -- every one of this session's successful manual tests used a real,
    # non-headless browser. A self-hosted runner can actually run a real
    # visible Chrome window (a cloud VM can't without a virtual display),
    # so this is now testable for the first time. Controlled by an env var
    # rather than deleting the flag outright, since a cloud/ubuntu-latest
    # runner has no display server and MUST stay headless.
    if os.environ.get("SELENIUM_HEADLESS", "true").lower() != "false":
        opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--disable-gpu")
    opts.add_argument("--window-size=1920,1080")
    # 2026-10-01: testing whether these automation-masking flags are
    # themselves the tell -- headed mode alone (SELENIUM_HEADLESS=false)
    # did NOT fix SUSPICIOUS STOP either, ruling out plain headless
    # detection too. A real, unmodified browser (every manual test this
    # session) never has a spoofed UA or these specific flags; some sites
    # fingerprint the inconsistencies THEY introduce as more suspicious
    # than an honest automated session. Gated the same way as
    # SELENIUM_HEADLESS so a reverted/cloud run keeps the original
    # masking behavior.
    if os.environ.get("SELENIUM_PLAIN", "false").lower() != "true":
        opts.add_argument("--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36")
        opts.add_argument("--disable-blink-features=AutomationControlled")
        opts.add_experimental_option("excludeSwitches", ["enable-automation"])
        opts.add_experimental_option("useAutomationExtension", False)
    opts.add_argument("--disable-web-security")
    opts.add_argument("--allow-running-insecure-content")

    try:
        from selenium.webdriver.chrome.service import Service as ChromeService
        from webdriver_manager.chrome import ChromeDriverManager
        service = ChromeService(ChromeDriverManager().install())
        driver = webdriver.Chrome(service=service, options=opts)
    except Exception:
        driver = webdriver.Chrome(options=opts)

    driver.execute_cdp_cmd("Page.addScriptToEvaluateOnNewDocument", {
        "source": """
            Object.defineProperty(navigator, 'webdriver', {get: () => undefined});
            Object.defineProperty(navigator, 'plugins', {get: () => [1,2,3]});
            Object.defineProperty(navigator, 'languages', {get: () => ['en-US','en']});
            window.chrome = {runtime: {}};
        """
    })
    return driver


# ── SINGLE CHUNK SCRAPER ──────────────────────────────────────────────────────
def scrape_chunk(driver, known_docs, start_dt, end_dt):
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait

    start_str = start_dt.strftime("%Y%m%d")
    end_str   = end_dt.strftime("%Y%m%d")

    # 2026-10-01 v4: the real root-cause fix. recordedDateRange+advancedSearch
    # (the 8/28 "fix" below) has been silently returning ZERO results for a
    # full week -- confirmed live with Xavi tonight: NEITHER recordedDateRange
    # NOR instrumentDateRange works via advancedSearch OR quickSearch for any
    # NARROWED window on this site, no matter how the window is chosen (fresh
    # tab, future end date, etc. all tested and ruled out) -- that's a dead
    # end, not a bug to chase further. What DOES work, confirmed live and
    # reproducible: department=FC + searchType=quickSearch + instrumentDateRange
    # spanning the SITE'S OWN FULL INDEX (the exact start value 20000404
    # already hardcoded elsewhere in this file for the analogous doc-number
    # lookup -- not a coincidence, this is the tenant's real index boundary)
    # -- sorted desc by recorded date, so real current leads are always on
    # page 1-2 regardless of the window being "wide". This function's own
    # row-parsing already skips anything older than CUTOFF_DATE client-side
    # (see page_old below) and already early-stops on 2 consecutive
    # all-known/all-old pages -- it never needed the SITE to narrow the
    # window for us; start_dt/end_dt below are now only used for logging.
    far_future = (TODAY_NAIVE + timedelta(days=180)).strftime("%Y%m%d")
    search_url = (
        f"{PUBLICSEARCH_BASE}/results"
        f"?department=FC"
        f"&instrumentDateRange=20000404%2C{far_future}"
        f"&keywordSearch=false"
        f"&limit=50"
        f"&offset=0"
        f"&sort=desc"
        f"&sortBy=recordedDate"
        f"&searchType=quickSearch"
    )

    records    = []
    page       = 0
    offset     = 0
    zero_new_streak = 0
    prev_page_was_full = False  # 2026-08-28: safeguard, see "No rows" break below

    # 2026-09-07: this loop had no absolute page cap, unlike scrape_lis_pendens()
    # and scrape_bexar_liens() which both got MAX_PAGES after a prior hang. A
    # 7-day chunk should only ever need 1-3 pages in real use (13 chunks total
    # over the 90-day KEEP_DAYS window) -- a run stuck here for 1.5+ hours means
    # something is forcing many consecutive full-page results (possibly the
    # same class of date-filter bug that broke instrumentDateRange before, now
    # maybe affecting recordedDateRange). Same fix, same pattern as the other
    # two scrapers: cap it so a bad chunk can't hang the whole run.
    MAX_PAGES = 15

    while True:
        page_num = page + 1
        if page_num > MAX_PAGES:
            log.warning(f"    [{start_str}-{end_str}] hit MAX_PAGES={MAX_PAGES} — "
                        f"stopping chunk, rest deferred to next run")
            break
        log.info(f"    [{start_str}-{end_str}] Page {page+1} (offset={offset})")

        loaded = False
        if page == 0:
            # Page 1 only: a direct hard navigation, proven 100% reliable in
            # every test tonight (offset=0 always works).
            url = search_url.replace("offset=0", f"offset={offset}")
            for attempt in range(2):
                try:
                    driver.set_page_load_timeout(PAGE_TIMEOUT)
                    try:
                        driver.get("about:blank")
                    except Exception:
                        pass
                    driver.get(url)
                    started = time.time()
                    state = WebDriverWait(driver, PAGE_TIMEOUT).until(
                        lambda d: (
                            d.find_elements(By.CSS_SELECTOR, "table tbody tr") or
                            d.find_elements(By.CSS_SELECTOR, "td.col-3") or
                            d.find_elements(By.XPATH, "//h1[contains(text(),'No Results')]") or
                            ("blocked" if block_page(d, time.time() - started) else False)
                        )
                    )
                    if state == "blocked":
                        global PS_BLOCKED
                        PS_BLOCKED = True
                        log.warning(f"    BLOCKED by clerk site ('{driver.title}') — not retrying")
                        print("::warning::Clerk site blocked the scraper; this run used county open data only", flush=True)
                        break
                    time.sleep(1.5)
                    loaded = True
                    break
                except Exception as e:
                    log.info(f"    Page load error attempt {attempt+1} (title='{driver.title}'): {e}")
                    if attempt == 0:
                        time.sleep(5)
        else:
            # 2026-10-01: the REAL root cause, found and verified live --
            # direct driver.get() to a non-zero-offset URL gets served a
            # well-formed, genuine "No Results Found" decoy page (confirmed
            # with the strict both-markers check, not a rendering race) --
            # but clicking the actual pagination "next page" button on the
            # already-loaded results page works every single time, verified
            # through page 1->2->3 live in a real browser. The site isn't
            # blocking automation, it's rejecting a hard navigation landing
            # directly on a non-zero offset -- something no real user does
            # by typing/bookmarking a URL, only a scraper. about:blank+retry
            # (the previous fix) never addressed this because it was still
            # doing a hard navigation either way.
            try:
                next_btn = driver.find_element(By.CSS_SELECTOR, "button[aria-label='next page']")
                driver.execute_script("arguments[0].scrollIntoView({block:'center'});", next_btn)
                next_btn.click()
                WebDriverWait(driver, PAGE_TIMEOUT).until(
                    lambda d: (
                        d.find_elements(By.CSS_SELECTOR, "table tbody tr") or
                        d.find_elements(By.XPATH, "//h1[contains(text(),'No Results')]")
                    )
                )
                time.sleep(1.5)
                loaded = True
            except Exception as e:
                log.info(f"    Next-page click failed/absent: {e} — treating as end of results")

        if not loaded:
            log.info(f"    Timeout page {page+1} — stopping chunk")
            break

        rows = driver.find_elements(By.CSS_SELECTOR, "table tbody tr")
        if not rows:
            rows = driver.find_elements(By.CSS_SELECTOR, "tr.a11y-table__row")
        if not rows:
            col3s = driver.find_elements(By.CSS_SELECTOR, "td.col-3")
            rows  = []
            for cell in col3s:
                try:
                    rows.append(cell.find_element(By.XPATH, ".."))
                except Exception:
                    pass

        # 2026-08-28 v2: the wait condition above can resolve true on a
        # still-rendering page (an early skeleton/placeholder satisfies one
        # of the OR branches) before the real <tr> rows have finished
        # painting -- confirmed live, this let a genuine-looking "no rows"
        # false-stop still slip through intermittently even after the
        # substring-match fix, converging only after several re-runs rather
        # than failing outright. Only trust "no rows" immediately when a
        # real No-Results heading is actually present; otherwise give the
        # page one more real chance to finish rendering before concluding
        # the chunk is exhausted.
        if not rows:
            # 2026-10-01: require BOTH markers (matches nueces-leads' proven
            # fix) -- a bare "No Results" h1 check alone can't tell a genuine
            # empty page apart from a transient SPA-transition render that
            # happens to show similar text before real rows load.
            body_text_check = ""
            try:
                body_text_check = driver.find_element(By.TAG_NAME, "body").text
            except Exception:
                pass
            confirmed_empty = "No Results Found" in body_text_check and "Suggestions:" in body_text_check
            if not confirmed_empty:
                time.sleep(3)
                rows = driver.find_elements(By.CSS_SELECTOR, "table tbody tr")
                if not rows:
                    col3s = driver.find_elements(By.CSS_SELECTOR, "td.col-3")
                    rows  = []
                    for cell in col3s:
                        try:
                            rows.append(cell.find_element(By.XPATH, ".."))
                        except Exception:
                            pass

        # 2026-09-29: the in-place DOM re-check above (sleep 3s + re-query)
        # still wasn't enough -- confirmed live the exact SUSPICIOUS STOP
        # pattern fired on this run's very first chunk (page 1 full, page 2
        # empty), then manually re-loading the identical page 2 URL in a
        # fresh browser session immediately afterward returned 56 real
        # results, no retry needed. The DOM re-check can't recover from a
        # request that never actually got real data back (vs. one that's
        # just still rendering) -- only a genuine full page reload does. One
        # more full reload-and-wait cycle, only when prev_page_was_full
        # makes an empty page suspicious in the first place, before trusting
        # it and potentially dropping real leads the way 8/27 did.
        if not rows and prev_page_was_full:
            log.info(f"    Page {page+1} still empty after DOM re-check but page {page} was full -- "
                     f"retrying before trusting it")
            time.sleep(3)
            try:
                if page == 0:
                    try:
                        driver.get("about:blank")
                    except Exception:
                        pass
                    driver.get(url)
                else:
                    # Match the primary mechanism for this page -- re-click
                    # next page rather than a hard navigation, which is the
                    # thing proven NOT to work for a non-zero offset.
                    next_btn = driver.find_element(By.CSS_SELECTOR, "button[aria-label='next page']")
                    next_btn.click()
                WebDriverWait(driver, PAGE_TIMEOUT).until(
                    lambda d: (
                        d.find_elements(By.CSS_SELECTOR, "table tbody tr") or
                        d.find_elements(By.CSS_SELECTOR, "td.col-3") or
                        d.find_elements(By.XPATH, "//h1[contains(text(),'No Results')]")
                    )
                )
                time.sleep(2)
                rows = driver.find_elements(By.CSS_SELECTOR, "table tbody tr")
                if not rows:
                    col3s = driver.find_elements(By.CSS_SELECTOR, "td.col-3")
                    rows  = []
                    for cell in col3s:
                        try:
                            rows.append(cell.find_element(By.XPATH, ".."))
                        except Exception:
                            pass
                if rows:
                    log.info(f"    Reload recovered {len(rows)} rows -- the DOM re-check alone would have missed these")
            except Exception as e:
                log.info(f"    Reload attempt failed: {e}")

        if not rows:
            if prev_page_was_full:
                # 2026-08-28: this exact signature -- a full 50-row page
                # immediately followed by "no rows" on the very next page --
                # is what silently dropped 34 real leads in one week before
                # anyone noticed. A full page strongly implies more data
                # exists; stopping right after it is suspicious, not a
                # normal end-of-results case (which trails off gradually).
                # Surface this loudly instead of a routine one-line log so
                # it can't hide in normal output again.
                warn_msg = (
                    f"SUSPICIOUS STOP: page {page} was a full 50-row page, "
                    f"but page {page+1} for [{start_str}-{end_str}] found "
                    f"nothing. This is the exact pattern that silently "
                    f"dropped real leads on 2026-08-27 -- verify manually "
                    f"against the live site before trusting this run."
                )
                log.warning(f"    {warn_msg}")
                try:
                    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
                    if summary_path:
                        with open(summary_path, "a", encoding="utf-8") as f:
                            f.write(f"\n⚠️ **{warn_msg}**\n")
                except Exception:
                    pass
            log.info("    No rows — stopping chunk")
            break
        prev_page_was_full = len(rows) >= 48

        page_new   = 0
        page_old   = 0
        page_known = 0

        for row in rows:
            try:
                # v29: read every column for this row in ONE atomic
                # execute_script call instead of 5 separate Python round-trips
                # (find_element + execute_script per column). If this table
                # virtualizes rows (recycles a DOM node's content as new data
                # scrolls/paginates in -- common in SPA data grids), the old
                # per-column reads left a window where doc_number could be
                # read from the row as it was, and address_raw read moments
                # later from the SAME DOM node after it got recycled to a
                # different logical row -- a Frankenstein row pairing a real
                # doc number with a different row's address. Confirmed live:
                # doc 20261000205 (addr "11311 YUBA TRAIL") does not exist
                # anywhere in the county's own search, at any date range --
                # a fabricated row, not a real filing. Reading all columns
                # from the same node in one synchronous JS pass makes this
                # atomic and closes that window.
                try:
                    cols = driver.execute_script(
                        """
                        const row = arguments[0];
                        const classes = arguments[1];
                        const out = {};
                        for (const c of classes) {
                            const el = row.querySelector('td.' + c);
                            out[c] = el ? el.innerText : '';
                        }
                        const tds = row.querySelectorAll('td');
                        out['_tds'] = Array.from(tds).map(td => td.innerText);
                        return out;
                        """,
                        row, ["col-3", "col-4", "col-5", "col-6", "col-8"]
                    ) or {}
                except Exception:
                    cols = {}

                doc_type_text = (cols.get("col-3") or "").strip()
                recorded_date = (cols.get("col-4") or "").strip()
                sale_date     = (cols.get("col-5") or "").strip()
                doc_number    = (cols.get("col-6") or "").strip()
                address_raw   = (cols.get("col-8") or "").strip()

                if not doc_number:
                    tds = cols.get("_tds") or []
                    if len(tds) >= 6:
                        doc_type_text = doc_type_text or tds[2].strip()
                        recorded_date = recorded_date or tds[3].strip()
                        sale_date     = sale_date or tds[4].strip()
                        doc_number    = doc_number or tds[5].strip()
                        if len(tds) >= 9:
                            address_raw = address_raw or tds[8].strip()

                doc_number = doc_number.strip()
                sale_date  = sale_date.strip() if sale_date.strip() not in ("N/A", "") else ""

                if not doc_number:
                    continue

                rec_date = parse_recorded_date(recorded_date)
                if rec_date and rec_date < CUTOFF_DATE:
                    page_old += 1
                    continue

                if doc_number in known_docs:
                    page_known += 1
                    continue

                rec_type       = "TAX" if "TAX" in doc_type_text.upper() else "NOF"
                address        = clean_address(address_raw)
                city, zip_code = parse_city_zip(address_raw)
                month, year    = parse_month_year(recorded_date)

                import re as _re
                ps_doc_id = ""
                try:
                    link = row.find_element(By.CSS_SELECTOR, "a[href*='/doc/']")
                    href = link.get_attribute("href") or ""
                    m = _re.search(r"/doc/(\d+)", href)
                    if m:
                        ps_doc_id = m.group(1)
                except Exception:
                    pass
                if not ps_doc_id:
                    try:
                        for el in row.find_elements(By.CSS_SELECTOR, "a,button,[onclick]"):
                            for attr in ["href", "onclick", "data-id", "data-href"]:
                                try:
                                    val = el.get_attribute(attr) or ""
                                    m = _re.search(r"/doc/(\d+)", val)
                                    if m:
                                        ps_doc_id = m.group(1)
                                        break
                                except Exception:
                                    pass
                            if ps_doc_id:
                                break
                    except Exception:
                        pass

                rec = {
                    "type":                rec_type,
                    "address":             address,
                    "owner":               "",
                    "mail_addr":           "",
                    "absentee":            False,
                    "duplicate":           False,
                    "is_new":              True,
                    "doc_number":          doc_number,
                    "ps_doc_id":           ps_doc_id,
                    "_source_url":         url,
                    "year":                year,
                    "month":               month,
                    "city":                city,
                    "zip":                 zip_code,
                    "school_dist":         "",
                    "date_filed":          f"{month}/{year}".strip("/"),
                    "date_recorded":       recorded_date.strip() if recorded_date else "",
                    "sale_date":           sale_date,
                    "run_ts":              RUN_TIMESTAMP,
                    "flags":               [],
                    "source":              "publicsearch",
                    "lender":              "",
                    "loan_amount":         "",
                    "loan_date":           "",
                    "trustee":             "",
                    "sale_date_arcgis":    "",
                    "tenure_years":        None,
                    "tenure_score_bonus":  0,
                    "prop_id":             "",
                    "deed_date":           "",
                    "last_sale_amt":       "",
                    "appr_history":        [],
                    "appr_trend":          "",
                }
                records.append(rec)
                known_docs.add(doc_number)
                page_new += 1

            except Exception as e:
                log.debug(f"    Row parse error: {e}")

        log.info(f"    Page {page+1}: {page_new} new | {page_known} known | {page_old} old")

        if page_new == 0 and page_known == 0 and page > 0:
            log.info("    No new or known records — stopping chunk")
            break

        if page_new == 0:
            zero_new_streak += 1
        else:
            zero_new_streak = 0

        if zero_new_streak >= 2 and page > 1:
            log.info(f"    2 consecutive pages with 0 new leads — stopping chunk early")
            zero_new_streak = 0
            break

        if page_old > 0 and page_old >= len(rows) * 0.8:
            log.info("    Mostly old rows — stopping chunk")
            break

        if len(rows) < 48:
            break

        offset += 50
        page   += 1
        time.sleep(2)

    return records


# ── PUBLICSEARCH SCRAPER ───────────────────────────────────────────────────────
def scrape_publicsearch(known_docs):
    cutoff    = TODAY_NAIVE - timedelta(days=KEEP_DAYS)

    # 2026-10-01: chunking (CHUNK_DAYS-sized date windows) is gone. It existed
    # to keep each query's result count small, but narrowing the site's own
    # date-range params turned out to be fundamentally unreliable here (see
    # scrape_chunk's v4 note) -- the real site-side fix is one wide-range
    # query, sorted desc, relying on this function's own client-side
    # CUTOFF_DATE filtering + early-stop-on-known/old (already built into
    # scrape_chunk) to bound the work instead of a narrowed URL. start_dt/
    # end_dt are passed through unchanged for logging only.
    log.info(f"PublicSearch: single wide-range pass (site-side date narrowing doesn't work here) | "
             f"timeout={PAGE_TIMEOUT}s | cutoff={CUTOFF_DATE.strftime('%Y-%m-%d')}")

    all_records = []
    driver      = None

    try:
        driver = get_driver()
        all_records = scrape_chunk(driver, known_docs, cutoff, TODAY_NAIVE + timedelta(days=1))
        log.info(f"PublicSearch pass done: {len(all_records)} new")

    except Exception as e:
        log.error(f"PublicSearch scrape error: {e}")
    finally:
        if driver:
            try:
                driver.quit()
            except Exception:
                pass

    log.info(f"PublicSearch: {len(all_records)} total new records")
    return all_records


def load_manual_clerk_imports(known_docs):
    """Foreclosure rows read by hand from the clerk site (data/clerk_import/*.tsv).

    The clerk site blocks the robot, so rows a person (or an assistant working in
    their own browser) read off the site are dropped here as doc;recorded;sale;address
    and flow through the normal pipeline (owner lookup, values, scoring) like any
    other new publicsearch record. Already-known doc numbers are skipped, so
    leaving old files in place is harmless.
    """
    import glob
    out = []
    for path in sorted(glob.glob(os.path.join("data", "clerk_import", "*.tsv"))):
        added = 0
        try:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    parts = [p.strip() for p in line.rstrip("\n").split(";", 3)]
                    if len(parts) != 4 or not parts[0] or parts[0] in known_docs:
                        continue
                    doc, recorded, sale, address_raw = parts
                    rec_date = parse_recorded_date(recorded)
                    if rec_date and rec_date < CUTOFF_DATE:
                        continue
                    city, zip_code = parse_city_zip(address_raw)
                    month, year = parse_month_year(recorded)
                    out.append({
                        "type": "NOF", "address": clean_address(address_raw), "owner": "",
                        "mail_addr": "", "absentee": False, "duplicate": False, "is_new": True,
                        "doc_number": doc, "ps_doc_id": "", "year": year, "month": month,
                        "city": city, "zip": zip_code, "school_dist": "",
                        "date_filed": f"{month}/{year}".strip("/"), "date_recorded": recorded,
                        "sale_date": "" if sale in ("N/A", "") else sale,
                        "run_ts": RUN_TIMESTAMP, "flags": [], "source": "publicsearch",
                        "lender": "", "loan_amount": "", "loan_date": "", "trustee": "",
                        "sale_date_arcgis": "", "tenure_years": None, "tenure_score_bonus": 0,
                        "prop_id": "", "deed_date": "", "last_sale_amt": "",
                        "appr_history": [], "appr_trend": "",
                    })
                    known_docs.add(doc)
                    added += 1
        except Exception as e:
            log.warning(f"Manual clerk import {path}: {e}")
        log.info(f"Manual clerk import {os.path.basename(path)}: {added} new records")
    return out


LIEN_RECORD_DEFAULTS = {
    "year": "", "month": "", "school_dist": "", "date_filed": "",
    "date_recorded": "", "sale_date_arcgis": "", "tenure_years": None,
    "tenure_score_bonus": 0, "prop_id": "", "deed_date": "",
    "last_sale_amt": "", "appr_history": [], "appr_trend": "",
    "appraised_value": "", "annual_taxes": "", "land_value": "",
    "loan_amount": "", "loan_date": "", "trustee": "", "ps_doc_id": "",
    "stacked": False,
}

def normalize_lien_record(rec):
    """lp_scraper.py's records (built independently, years ago per its own
    file) are missing several keys every other Bexar record has (deed_date,
    appr_history, tenure_years, etc.) -- fill in defaults so downstream
    code (build_dashboard, score_record, enrich_owners) that expects the
    full schema doesn't KeyError on a lien/LP record specifically."""
    for k, v in LIEN_RECORD_DEFAULTS.items():
        rec.setdefault(k, v)
    return rec


def filter_lien_leads(lien_records, existing_records):
    """
    2026-09-05: the first live pull returned 388 mechanics liens alone in a
    3-month window -- user's own reaction, correctly, was "too many, most of
    these won't work for us." A raw lien filing is a weak signal on its own
    (routine contractor billing disputes, builder-vs-sub paperwork on new
    construction, etc.) -- it only means something as a MOTIVATED SELLER
    lead when it lines up with an independent reason to think the owner is
    actually distressed. Rather than invent a new signal, this runs each
    lien against two things we already have:

      1. STACKING -- cross-check owner name + address against every
         existing lead already in the system (NOF/TAX/APPT/other liens).
         A lien on a property we already have a foreclosure-type signal
         for is a real, compounding distress indicator -- keep these
         unconditionally and mark stacked=True (same concept the
         Nueces/Travis dashboards already use for VBP+CE stacking).
      2. STILL-CURRENT-OWNER CHECK, via the same Harris Govern
         lookup_owner() the main NOF pipeline already calls -- confirms
         BCAD's current owner-of-record still matches the lien's named
         grantor. A mismatch means the property already changed hands
         since the lien was filed (e.g. a builder's construction lien on
         a project since transferred to the finished apartment complex's
         holding entity) -- stale, not a real homeowner lead. A match
         also picks up appraised_value and absentee/mail_addr when BCAD
         has them, though that field isn't reliably populated by this
         particular endpoint. Capped at LIEN_ABSENTEE_CHECK_LIMIT per run
         (matches the existing DEED_FETCH_LIMIT/ARV_FETCH_LIMIT pattern)
         -- leads is_new so uncapped ones are simply reconsidered next run.

    Anything that's neither stacked nor a confirmed current-owner match is
    dropped from this run's output entirely (not written to known_docs),
    so it's naturally reconsidered if it stacks with a later-filed NOF.
    """
    def norm_key(owner, address):
        o = re.sub(r"[^A-Z ]", "", (owner or "").upper()).split()
        o_key = " ".join(o[:2])  # first two tokens -- tolerates middle names/suffixes
        a_key = normalize(address) if address else ""
        return o_key, a_key

    known_owner_keys = set()
    known_addr_keys = set()
    existing_lien_pairs = set()
    for r in existing_records:
        ok, ak = norm_key(r.get("owner", ""), r.get("address", ""))
        if ok:
            known_owner_keys.add(ok)
        if ak:
            known_addr_keys.add(ak)
        # 2026-09-06: "Morello Nicole" (1036 Garraty Rd) showed up twice in
        # the live dashboard -- once per scrape run, each run's own dedup
        # only checked its own fresh batch against itself, never against
        # what a PRIOR run had already persisted (a second lien/amendment
        # filed under a new doc_number for the same property). Track
        # existing lien-type owner+address pairs separately so a repeat
        # can be dropped outright instead of just not double-counted
        # within one run.
        if r.get("type") in ("MECHLN", "LP") and ok and ak:
            existing_lien_pairs.add((ok, ak))

    stacked, needs_absentee_check, dropped_no_addr, dropped_dup = [], [], 0, 0
    for rec in lien_records:
        # lp_scraper.py sets address to the literal string "N/A" (not
        # blank) when it can't find one -- treat both as "no address".
        if not rec.get("address") or rec["address"].strip().upper() == "N/A":
            dropped_no_addr += 1
            continue
        ok, ak = norm_key(rec.get("owner", ""), rec.get("address", ""))
        if ok and ak and (ok, ak) in existing_lien_pairs:
            dropped_dup += 1
            continue
        if (ok and ok in known_owner_keys) or (ak and ak in known_addr_keys):
            rec["stacked"] = True
            rec["flags"] = list(set(rec.get("flags", []) + ["STACKED_LIEN"]))
            stacked.append(rec)
        else:
            needs_absentee_check.append(rec)

    # 2026-09-05 v2: originally required the OWNER to come back absentee via
    # lookup_owner() before keeping a non-stacked lien. Live-tested against
    # real addresses and found this can NEVER fire -- the HGO basic-search
    # endpoint lookup_owner() calls doesn't return a mailing address field
    # at all (confirmed: every real call came back mail_addr=''), so
    # `absentee = bool(mail_addr) and ...` is always False by construction,
    # not because these owners genuinely aren't absentee. 40/40 checked
    # returning 0 was this bug, not a real finding.
    #
    # Swapped for something the data can actually support: does BCAD's
    # CURRENT owner-of-record still reasonably match the lien's own named
    # grantor? A spot-check turned up real cases where it doesn't -- e.g.
    # a mechanics lien grantor "Foreview Ventures" against a property BCAD
    # now shows owned by "Costa Mirada Apartments LP" (the lien was against
    # a builder on new construction, the finished complex has since been
    # transferred to its holding entity -- stale/irrelevant to any
    # individual homeowner). A name match confirms the lien is live and
    # the named person still actually owns the property today, regardless
    # of whether they live there -- an owner-occupant who can't pay a
    # contractor is a real distress signal too, not just an absentee
    # landlord, so this isn't narrowed to absentee-only anymore.
    # 2026-09-08: this loop had a count cap (LIEN_ABSENTEE_CHECK_LIMIT) but
    # no time cap and zero progress logging -- confirmed live, a batch of
    # just 23 addresses took ~57 minutes with NOTHING in the log the whole
    # time, looking exactly like a silent hang. Root cause: lookup_owner()
    # falls through core query -> up to 8 directional-prefix retries ->
    # unquoted fallback, each its own 15-35s network call, so a single
    # no-match address can genuinely cost ~5.5 minutes worst case. A count
    # cap alone doesn't bound wall-clock time if enough checks land on that
    # slow path back-to-back. Add a time budget alongside the count cap --
    # same "cap it, defer the rest to next run" pattern as everywhere else,
    # since these leads stay is_new and get reconsidered next time anyway.
    LIEN_ABSENTEE_TIME_BUDGET = 180  # seconds
    kept_confirmed = []
    checked = 0
    _check_start = time.time()
    for rec in needs_absentee_check:
        if checked >= LIEN_ABSENTEE_CHECK_LIMIT:
            break
        if time.time() - _check_start > LIEN_ABSENTEE_TIME_BUDGET:
            log.warning(f"  Lien owner-match check hit {LIEN_ABSENTEE_TIME_BUDGET}s "
                        f"time budget after {checked}/{len(needs_absentee_check)} — "
                        f"stopping, rest deferred to next run")
            break
        checked += 1
        log.info(f"  Lien owner-match [{checked}/{min(len(needs_absentee_check), LIEN_ABSENTEE_CHECK_LIMIT)}] "
                 f"checking {rec.get('address','—')}...")
        try:
            result = lookup_owner(rec["address"], rec.get("zip", ""))
        except Exception as e:
            log.debug(f"  Lien owner-match check error [{rec.get('doc_number')}]: {e}")
            continue
        if not result or not result.get("owner"):
            continue
        lien_owner_key, _ = norm_key(rec.get("owner", ""), "")
        bcad_owner_key, _ = norm_key(result["owner"], "")
        if lien_owner_key and bcad_owner_key and (
            lien_owner_key in bcad_owner_key or bcad_owner_key in lien_owner_key
        ):
            rec["appraised_value"] = result.get("appraised_value", "")
            if result.get("absentee"):
                rec["absentee"] = True
                rec["mail_addr"] = result.get("mail_addr", "")
            kept_confirmed.append(rec)
        time.sleep(0.5)

    # Dedup by owner+address -- a real live run turned up the same person
    # ("Morello Nicole", 1036 Garraty Rd) twice, once per separate
    # doc_number (a lien and its amendment/correction, or a duplicate
    # filing -- both real county records, but one lead for the operator).
    seen_pairs = set()
    deduped = []
    for rec in stacked + kept_confirmed:
        ok, ak = norm_key(rec.get("owner", ""), rec.get("address", ""))
        pair = (ok, ak)
        if pair in seen_pairs:
            continue
        seen_pairs.add(pair)
        deduped.append(rec)
    kept = deduped
    log.info(
        f"Lien filter: {len(lien_records)} scraped -> {dropped_no_addr} dropped (no address), "
        f"{dropped_dup} dropped (already a persisted lien lead), "
        f"{len(stacked)} kept (stacked with existing lead), "
        f"{checked}/{len(needs_absentee_check)} checked against BCAD current owner "
        f"({len(kept_confirmed)} kept, owner still matches), "
        f"{len(kept)} total kept"
    )
    return kept


# ── ADDRESS PARSING ───────────────────────────────────────────────────────────
def clean_address(raw):
    if not raw:
        return ""
    raw = raw.strip()
    if "," in raw:
        parts = [p.strip() for p in raw.split(",")]
        return parts[0].strip().upper()
    upper = raw.upper()
    upper = re.sub(r'\s+\d{5}(-\d{4})?\s*$', '', upper).strip()
    upper = re.sub(r'\s+[A-Z]{2,}\s*$', '', upper).strip()
    parts = re.split(r'\s{2,}', upper)
    return parts[0].strip() if parts else upper


def parse_city_zip(raw):
    if not raw:
        return "", ""
    raw = raw.strip()
    if "," in raw:
        parts = [p.strip() for p in raw.split(",")]
        city     = ""
        zip_code = ""
        if len(parts) >= 4:
            city = parts[1].strip().upper()
            m    = re.search(r'\b(\d{5})\b', parts[3])
            zip_code = m.group(1) if m else parts[3].strip()
        elif len(parts) == 3:
            city = parts[1].strip().upper()
            m    = re.search(r'\b(\d{5})\b', parts[2])
            zip_code = m.group(1) if m else ""
        return city, zip_code
    upper    = raw.upper()
    zip_m    = re.search(r'\b(\d{5})\b', upper)
    zip_code = zip_m.group(1) if zip_m else ""
    parts    = re.split(r'\s{2,}', upper)
    city     = parts[1].strip() if len(parts) >= 2 else ""
    return city, zip_code


def parse_month_year(date_str):
    try:
        parts = date_str.strip().split("/")
        if len(parts) >= 3:
            return parts[0], parts[2]
        if len(parts) == 2:
            return parts[0], parts[1]
    except Exception:
        pass
    return "", ""


# ── CODE ENFORCEMENT SCRAPER ──────────────────────────────────────────────────
def fetch_code_enforcement(known_docs):
    CE_API = (
        "https://services.arcgis.com/g1fRTDLeMgspWrYp/arcgis/rest/services"
        "/311_All_Service_Calls/FeatureServer/0/query"
    )
    FIELDS = "CASEID,Category,ReasonName,TypeName,CaseStatus,OpenedDateTime,ObjectDescription,CouncilDistrict"
    PAGE   = 2000
    cutoff_ms = int(CUTOFF_DATE.timestamp() * 1000)

    MOTIVATED_KEYWORDS = [
        "dangerous premise", "property structure", "vacant", "structure maintenance",
        "minimum housing", "substandard", "unsecured", "condemned",
    ]

    log.info(f"Code Enforcement: ArcGIS urllib JSON | Category=Property Maintenance | cutoff={CUTOFF_DATE.strftime('%Y-%m-%d')}")
    new_leads = []
    skipped   = 0

    where  = f"Category = 'Property Maintenance' AND OpenedDateTime >= {cutoff_ms}"
    offset = 0

    while True:
        params = urllib.parse.urlencode({
            "where":             where,
            "outFields":         FIELDS,
            "orderByFields":     "OpenedDateTime DESC",
            "returnGeometry":    "false",
            "resultOffset":      offset,
            "resultRecordCount": PAGE,
            "f":                 "json",
        })
        url = f"{CE_API}?{params}"

        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": "Mozilla/5.0 (compatible; BexarLeads/1.0)",
                "Accept":     "application/json",
            })
            with urllib.request.urlopen(req, timeout=30) as r:
                data = json.loads(r.read().decode("utf-8", errors="replace"))
        except Exception as e:
            log.warning(f"CE API fetch error: {e}")
            break

        if "error" in data:
            log.warning(f"CE API error: {data['error']}")
            break

        features = data.get("features", [])

        for feat in features:
            a = feat.get("attributes", {})
            case_id  = a.get("CASEID") or a.get("CaseID")
            if not case_id:
                skipped += 1
                continue

            ce_key = f"CE-{case_id}"
            if ce_key in known_docs:
                skipped += 1
                continue

            typename = (a.get("TypeName") or "").strip()
            status   = (a.get("CaseStatus") or "").strip()
            reason   = (a.get("ReasonName") or "").strip()
            addr_raw = (a.get("ObjectDescription") or "").strip()
            district = str(a.get("CouncilDistrict") or "")
            opened_ms_val = a.get("OpenedDateTime")

            tl = typename.lower()
            if not any(kw in tl for kw in MOTIVATED_KEYWORDS):
                skipped += 1
                continue

            addr_clean = addr_raw.strip().lstrip()
            parts  = [p.strip() for p in addr_clean.split(",")]
            street  = parts[0].upper() if parts else ""
            city    = parts[1].strip().upper() if len(parts) >= 2 else "SAN ANTONIO"
            zipcode = ""
            if len(parts) >= 3:
                zm = re.search(r"\b(\d{5})\b", parts[2])
                zipcode = zm.group(1) if zm else parts[2].strip()

            if not street or not re.match(r"^\d+\s", street):
                skipped += 1
                continue

            opened_str = ms_to_date_str(opened_ms_val) if opened_ms_val else ""
            month, year = parse_month_year(opened_str) if opened_str else ("", "")

            flags = ["CODE ENFORCE"]
            if "dangerous" in tl:            flags.append("DANGEROUS PREMISES")
            if status.lower() == "open":     flags.append("OPEN VIOLATION")
            if "vacant" in tl:               flags.append("VACANT STRUCT")

            score = 3
            if "DANGEROUS PREMISES" in flags: score += 3
            if "OPEN VIOLATION"     in flags: score += 2
            if "VACANT STRUCT"      in flags: score += 2

            lead = {
                "doc_number":         ce_key,
                "type":               "CE",
                "source":             "code_enforcement",
                "address":            street,
                "city":               city,
                "zip":                zipcode,
                "date_filed":         f"{month}/{year}".strip("/"),
                "date_recorded":      opened_str,
                "sale_date":          "",
                "owner":              "",
                "mail_addr":          "",
                "absentee":           False,
                "duplicate":          False,
                "is_new":             True,
                "run_ts":             RUN_TIMESTAMP,
                "flags":              flags,
                "score":              score,
                "ce_case_id":         str(case_id),
                "ce_category":        "Property Maintenance",
                "ce_cat_label":       typename,
                "ce_status":          status,
                "ce_reason":          reason,
                "ce_district":        district,
                "opened_date":        opened_str,
                "loan_amount":        "",
                "loan_date":          "",
                "lender":             "",
                "trustee":            "",
                "appraised_value":    "",
                "annual_taxes":       "",
                "ps_doc_id":          "",
                "sale_date_arcgis":   "",
                "tenure_years":       None,
                "tenure_score_bonus": 0,
            }
            new_leads.append(lead)
            known_docs.add(ce_key)

        if len(features) < PAGE:
            break
        offset += PAGE

    log.info(f"Code Enforcement: {len(new_leads)} new leads fetched ({skipped} skipped)")
    dangerous = sum(1 for l in new_leads if "DANGEROUS PREMISES" in l.get("flags", []))
    open_viol = sum(1 for l in new_leads if "OPEN VIOLATION" in l.get("flags", []))
    log.info(f"CE breakdown: {open_viol} open violations | {dangerous} dangerous premises")
    return new_leads


def _ce_addr_key(address, zipcode):
    """House number + first street word + ZIP, so 'DR' vs 'DRIVE' suffix differences still match."""
    toks = re.sub(r"[^A-Z0-9 ]", " ", (address or "").upper()).split()
    if len(toks) < 2 or not toks[0].isdigit():
        return ""
    return f"{toks[0]}|{toks[1]}|{(zipcode or '')[:5]}"


def load_ce_leads(prev_records):
    """Read data/ce_leads.json (built on the user's PC by ce_local.py, because the City's 311 data
    service blocks GitHub's servers). New addresses become CE leads. Addresses that are already
    foreclosure/tax/appointment/vacant leads get the violations attached instead of a duplicate.
    Existing CE records are updated in place so their owner lookups are kept.
    Returns the list of NEW CE records to add."""
    path = Path("data/ce_leads.json")
    if not path.exists():
        log.info("CE leads: data/ce_leads.json not present, skipping")
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:
        log.warning(f"CE leads: could not read data/ce_leads.json ({e})")
        return []
    leads = data.get("leads", [])
    # drop the two junk rows an old scraper wrote ("HOUSE #", "HOLD CTRL KEY FOR")
    junk = [r for r in prev_records if str(r.get("doc_number", "")).startswith("CE-Step")]
    for r in junk:
        prev_records.remove(r)
    by_doc = {r.get("doc_number"): r for r in prev_records}
    by_addr = {}
    for r in prev_records:
        if r.get("type") == "CE":
            continue
        k = _ce_addr_key(r.get("address"), r.get("zip"))
        if k:
            by_addr.setdefault(k, []).append(r)
    ce_fields = ("ce_case_id", "ce_category", "ce_cat_label", "ce_status", "ce_reason", "ce_count",
                 "ce_open_count", "ce_viol_types", "ce_district", "opened_date")
    new_recs, updated, stacked = [], 0, 0
    for lead in leads:
        k = _ce_addr_key(lead.get("address"), lead.get("zip"))
        if lead["doc_number"] in by_doc:
            tgt = by_doc[lead["doc_number"]]
            for f in ce_fields + ("flags", "score", "date_recorded"):
                tgt[f] = lead[f]
            updated += 1
            continue
        if k and k in by_addr:
            for tgt in by_addr[k]:
                if tgt.get("type") == "VBP":
                    continue   # VBP leads already carry their own per-address violation data
                for f in ce_fields:
                    tgt[f] = lead[f]
                fl = tgt.setdefault("flags", [])
                for extra in ("CODE VIOLATIONS", "DANGEROUS PREMISES") if "DANGEROUS PREMISES" in lead["flags"] else ("CODE VIOLATIONS",):
                    if extra not in fl:
                        fl.append(extra)
                stacked += 1
            continue
        rec = dict(lead)
        rec["is_new"] = True
        rec["run_ts"] = RUN_TIMESTAMP
        new_recs.append(rec)
    log.info(f"CE leads: {len(new_recs)} new, {updated} refreshed, {stacked} attached to existing leads")
    return new_recs


# ── ARCGIS BACKFILL (weekly) ──────────────────────────────────────────────────
def fetch_arcgis_backfill(known_docs):
    log.info("ArcGIS weekly backfill starting...")
    raw = []

    for layer in LAYERS:
        idx       = layer["index"]
        layer_url = f"{FORECLOSURE_BASE}/{idx}"
        log.info(f"  Layer {idx} ({layer['label']})...")
        features, offset = [], 0

        while True:
            try:
                params = urllib.parse.urlencode({
                    "where": "1=1", "outFields": "*",
                    "returnGeometry": "false",
                    "resultOffset": offset,
                    "resultRecordCount": 1000,
                    "f": "json",
                })
                data  = fetch_json(f"{layer_url}/query?{params}")
                batch = data.get("features", [])
                features.extend(batch)
                log.info(f"    offset={offset}: {len(batch)} (total={len(features)})")
                if len(batch) < 1000:
                    break
                offset += len(batch)
            except Exception as e:
                log.error(f"Layer {idx} error: {e}")
                break

        for feat in features:
            a     = feat["attributes"]
            month = pick(a, "MONTH", "MO", default="")
            year  = pick(a, "YEAR",  "YR", default="")
            doc   = pick(a, "DOC_NUMBER", "DOCNUM", "DOC_NUM")
            if doc in known_docs:
                continue
            raw.append({
                "type":               layer["type"],
                "address":            pick(a, "ADDRESS", "SITUS_ADD", "ADDR"),
                "owner":              "",
                "mail_addr":          "",
                "absentee":           False,
                "duplicate":          False,
                "is_new":             True,
                "doc_number":         doc,
                "year":               year,
                "month":              month,
                "city":               pick(a, "CITY", "MAIL_CITY", default=""),
                "zip":                pick(a, "ZIP", "ZIPCODE", "ZIP_CODE", default=""),
                "school_dist":        pick(a, "SCHOOL_DIST", default=""),
                "date_filed":         f"{month}/{year}".strip("/"),
                "sale_date":          "",
                "run_ts":             RUN_TIMESTAMP,
                "flags":              [],
                "source":             "arcgis",
                "sale_date_arcgis":   "",
                "tenure_years":       None,
                "tenure_score_bonus": 0,
                "prop_id":            "",
                "deed_date":          "",
                "last_sale_amt":      "",
            })
            known_docs.add(doc)

    log.info(f"ArcGIS backfill: {len(raw)} new records")
    return raw


# ── TAX SALE LAYER (every run) ────────────────────────────────────────────────
# 2026-11-08: the county's ForeclosuresProd layer 1 ("Tax") lists the properties
# going to the first-Tuesday tax sale. The weekly backfill pulled them but
# should_keep() rejected every ####TA###### cause number (the 8/26 struck-off
# rule). They are real, owner-held leads, so they get their own every-run step.
GOV_OWNER_RE = re.compile(
    r"(COUNTY OF|BEXAR COUNTY|CITY OF|STATE OF TEXAS|UNITED STATES|\bISD\b|"
    r"INDEPENDENT SCHOOL|SCHOOL DIST|HOUSING AUTH|RIVER AUTHORITY|UNIVERSITY HEALTH|"
    r"ALAMO COMMUNITY|ALAMO COLLEGE|SAN ANTONIO WATER|\bCPS ENERGY\b)")

def _first_tuesday(year, month):
    d = datetime(int(year), int(month), 1)
    while d.weekday() != 1:
        d += timedelta(days=1)
    return d.strftime("%m/%d/%Y")

LGBS_URL = "https://taxsales.lgbs.com/api/property_sales/?county=BEXAR+COUNTY&limit=200"
TAX_CANCELLED_KEYS = set()   # (cause_no, street number) of sales Linebarger shows as cancelled

def _tax_key(cause, address):
    num = ((address or "").strip().split() or [""])[0]
    return (str(cause or "").strip().upper(), num)

def fetch_lgbs_tax_rows():
    """Linebarger Goggan Blair & Sampson runs the county's tax sales. Their public
    API lists the upcoming sale (SALE rows = owner-held judgment sales; RESALE /
    STRUCK OFF rows are county-held and are ignored), with appraised value, the
    opening bid once published, and cancellations."""
    rows, url = [], LGBS_URL
    try:
        while url:
            d = fetch_json(url.replace("http://", "https://"))
            rows += d.get("results", [])
            url = d.get("next")
    except Exception as e:
        log.warning(f"Linebarger live fetch failed: {e}")
    sale = [r for r in rows if r.get("sale_type") == "SALE"]
    if not sale:
        # 2026-11-09: LGBS answers GitHub-hosted runners with an empty list. A
        # copy refreshed daily from Xavi's PC (_lgbs_refresh.py) is committed at
        # data/lgbs_tax_rows.json and used when the live call comes back empty.
        try:
            fp = Path(__file__).resolve().parent.parent / "data" / "lgbs_tax_rows.json"
            sale = [r for r in json.loads(fp.read_text(encoding="utf-8")) if r.get("sale_type") == "SALE"]
            log.info(f"Linebarger: live empty, using {fp.name} ({len(sale)} SALE rows)")
        except Exception as e:
            log.warning(f"Linebarger fallback file unavailable: {e}")
    return sale


def fetch_tax_sales(known_docs):
    log.info("Tax-sale layer fetch starting...")
    layer_url = f"{FORECLOSURE_BASE}/1"
    params = urllib.parse.urlencode({
        "where": "1=1", "outFields": "*", "returnGeometry": "false",
        "resultRecordCount": 2000, "f": "json",
    })
    data = fetch_json(f"{layer_url}/query?{params}")
    out, seen_local = [], set()
    for feat in data.get("features", []):
        a     = feat["attributes"]
        month = pick(a, "MONTH", "MO", default="")
        year  = pick(a, "YEAR", "YR", default="")
        cause = pick(a, "DOC_NUMBER", "DOCNUM", "DOC_NUM")
        if not cause:
            continue
        doc, k = cause, 2
        # two properties can share one cause number (e.g. 2017TA101463): keep both
        while doc in seen_local:
            doc = f"{cause}-{k}"; k += 1
        seen_local.add(doc)
        if doc in known_docs:
            continue
        try:
            sale = _first_tuesday(year, month)
        except Exception:
            sale = ""
        out.append({
            "type": "TAX", "address": pick(a, "ADDRESS", "SITUS_ADD", "ADDR"),
            "owner": "", "mail_addr": "", "absentee": False, "duplicate": False,
            "is_new": True, "doc_number": doc, "tax_cause_no": cause,
            "year": year, "month": month,
            "city": pick(a, "CITY", "MAIL_CITY", default=""),
            "zip": pick(a, "ZIP", "ZIPCODE", "ZIP_CODE", default=""),
            "school_dist": pick(a, "SCHOOL_DIST", default=""),
            "date_filed": f"{month}/{year}".strip("/"), "sale_date": sale,
            "run_ts": RUN_TIMESTAMP, "flags": [], "source": "arcgis_tax",
            "sale_date_arcgis": "", "tenure_years": None, "tenure_score_bonus": 0,
            "prop_id": "", "deed_date": "", "last_sale_amt": "",
        })
        known_docs.add(doc)
    # ── Linebarger enrichment / extra parcels / cancellations (non-fatal) ──
    try:
        lg = fetch_lgbs_tax_rows()
        by_key = {_tax_key(r.get("tax_cause_no"), r.get("address")): r for r in out}
        added = 0
        for row in lg:
            key = _tax_key(row.get("cause_nbr"), row.get("prop_address_one"))
            status = (row.get("status") or "").lower()
            if "cancel" in status:
                TAX_CANCELLED_KEYS.add(key)
                continue
            if "scheduled" not in status:
                continue
            rec = by_key.get(key)
            if rec is None:
                cause = row.get("cause_nbr") or ""
                doc = cause
                k = 2
                while doc in seen_local or doc in known_docs:
                    doc = f"{cause}-{k}"; k += 1
                sale = (row.get("sale_date_only") or "")
                try:
                    sale = datetime.strptime(sale, "%Y-%m-%d").strftime("%m/%d/%Y")
                except Exception:
                    sale = ""
                rec = {
                    "type": "TAX", "address": (row.get("prop_address_one") or "").strip(),
                    "owner": "", "mail_addr": "", "absentee": False, "duplicate": False,
                    "is_new": True, "doc_number": doc, "tax_cause_no": cause,
                    "year": sale[-4:], "month": sale[:2],
                    "city": row.get("prop_city") or "", "zip": (row.get("prop_zipcode") or "")[:5],
                    "school_dist": "", "date_filed": f"{sale[:2]}/{sale[-4:]}" if sale else "",
                    "sale_date": sale, "run_ts": RUN_TIMESTAMP, "flags": [],
                    "source": "arcgis_tax", "sale_date_arcgis": "", "tenure_years": None,
                    "tenure_score_bonus": 0, "prop_id": "", "deed_date": "", "last_sale_amt": "",
                }
                seen_local.add(doc); known_docs.add(doc); out.append(rec); by_key[key] = rec; added += 1
            if row.get("value") and not rec.get("appraised_value"):
                rec["appraised_value"] = str(row["value"]).split(".")[0]
            if row.get("minimum_bid"):
                rec["tax_opening_bid"] = str(row["minimum_bid"])
        log.info(f"Linebarger: {len(lg)} SALE rows, {added} extra parcels added, "
                 f"{len(TAX_CANCELLED_KEYS)} cancelled")
    except Exception as e:
        log.warning(f"Linebarger tax-sale fetch failed (non-fatal): {e}")
    log.info(f"Tax-sale layer: {len(out)} new records")
    return out


def login_publicsearch(driver):
    from selenium.webdriver.common.by import By

    email    = os.environ.get("CLERK_EMAIL", "")
    password = os.environ.get("CLERK_PASSWORD", "")
    if not email or not password:
        log.warning("No CLERK_EMAIL/CLERK_PASSWORD — skipping login")
        return False
    try:
        driver.set_page_load_timeout(20)
        driver.get(f"{PUBLICSEARCH_BASE}/signin")
        time.sleep(4)
        log.info(f"Login page title: {driver.title} | url: {driver.current_url}")

        email_el = None
        for sel in ["input[type='email']", "input[name='email']",
                    "input[name='username']", "input[placeholder*='mail']",
                    "input[placeholder*='ser']"]:
            try:
                els = driver.find_elements(By.CSS_SELECTOR, sel)
                if els:
                    email_el = els[0]
                    break
            except Exception:
                pass

        if not email_el:
            return False

        email_el.clear()
        email_el.send_keys(email)

        pass_el = None
        for sel in ["input[type='password']", "input[name='password']"]:
            try:
                els = driver.find_elements(By.CSS_SELECTOR, sel)
                if els:
                    pass_el = els[0]
                    break
            except Exception:
                pass

        if not pass_el:
            return False

        pass_el.clear()
        pass_el.send_keys(password)

        submitted = False
        for sel in ["button[type='submit']", "input[type='submit']", "button"]:
            try:
                btns = driver.find_elements(By.CSS_SELECTOR, sel)
                for btn in btns:
                    txt = (btn.text or "").lower()
                    if any(x in txt for x in ["sign in", "login", "log in", "submit", ""]):
                        btn.click()
                        submitted = True
                        break
            except Exception:
                pass
            if submitted:
                break

        if not submitted:
            pass_el.submit()

        time.sleep(4)
        if "login" not in driver.current_url.lower():
            log.info("PublicSearch login OK")
            return True
        return False
    except Exception as e:
        log.warning(f"PublicSearch login error: {e}")
        return False


QUICK_SEARCH_URL_TMPL = (
    "https://bexar.tx.publicsearch.us/results?department=RP&keywordSearch=false"
    "&recordedDateRange=18000101%2C{today}&searchOcrText=false"
    "&searchType=quickSearch&searchValue={doc_number}"
)


def ocr_current_doc_page(driver):
    """
    The PublicSearch doc viewer renders the recorded instrument as an
    <svg role="img" aria-label="Document preview image">, not selectable
    DOM text and NOT a <canvas> — confirmed via live DevTools inspection
    2026-08-11 (the previous two fix attempts both assumed canvas, which
    doesn't exist anywhere on this page, hence the wait always timing
    out and silently falling back to a full-page screenshot that OCR'd
    navbar chrome instead of the document). The neighboring "Summary" tab
    is generic accessibility boilerplate and never contains the
    instrument's actual text, which is why loan_amount extraction never
    worked reading it. This screenshots the SVG and OCRs it instead. No
    purchase/"Add to Cart" step needed — the viewer already renders the
    page for free.
    """
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC
    import pytesseract
    from PIL import Image
    import io

    try:
        img_el = WebDriverWait(driver, 10).until(
            EC.presence_of_element_located(
                (By.CSS_SELECTOR, 'svg[aria-label="Document preview image"], svg[role="img"]')
            )
        )
        time.sleep(1)  # let the page-render paint finish inside the svg
        png = img_el.screenshot_as_png
    except Exception as e:
        log.warning(f"  ocr_current_doc_page: document preview svg never appeared ({e}) — falling back to full-page screenshot")
        try:
            png = driver.get_screenshot_as_png()
        except Exception as e2:
            log.warning(f"  ocr_current_doc_page: screenshot failed: {e2}")
            return ""

    try:
        return pytesseract.image_to_string(Image.open(io.BytesIO(png)))
    except Exception as e:
        log.warning(f"  ocr_current_doc_page: tesseract failed: {e}")
        return ""


def search_and_ocr_referenced_doc(driver, doc_number, timeout=20):
    """
    Looks up a doc number (e.g. the original Deed of Trust referenced inside
    a Notice of [Substitute] Trustee's Sale) via the quickSearch URL pattern
    confirmed live 2026-08-10, clicks the single result row, and OCRs that
    page. Returns "" if the search comes up empty or the click-through fails
    — this is a best-effort second hop, not guaranteed to resolve.
    """
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC

    # v28.40: end date capped 3 days behind real today -- confirmed live
    # 2026-08-23 (same root cause found on the Nueces scraper) that
    # recordedDateRange's end date can't exceed PublicSearch's own
    # "Certified through" date (runs ~1-2 days behind real today) or the
    # search returns "No Results Found" even for a document well inside
    # the range. This alone was silently zeroing out every loan_backfill
    # run even after login was fixed. Costs nothing here since every doc
    # being looked up was already recorded in the past.
    today_str = (TODAY_NAIVE - timedelta(days=3)).strftime("%Y%m%d")
    url = QUICK_SEARCH_URL_TMPL.format(today=today_str, doc_number=doc_number)

    try:
        driver.set_page_load_timeout(timeout)
        driver.get(url)
        # v28.42: same fix as goto_doc_by_docnumber -- a genuine "No Results"
        # page renders its own <h1> with a hashed CSS-in-JS class, never a
        # stable one, so a plain "table tr td" wait spins the full timeout
        # on every zero-match lookup. XPath text match catches it either way.
        WebDriverWait(driver, timeout).until(
            EC.presence_of_element_located(
                (By.XPATH, "//table//tr/td | //h1[contains(text(),'No Results')]")
            )
        )
        if driver.find_elements(By.XPATH, "//h1[contains(text(),'No Results')]"):
            log.info(f"  search_and_ocr_referenced_doc: no results for {doc_number}")
            return ""
        time.sleep(1)

        row = driver.find_element(By.CSS_SELECTOR, "table tbody tr")
        row.click()
        WebDriverWait(driver, timeout).until(EC.url_contains("/doc/"))
        time.sleep(1.5)
        return ocr_current_doc_page(driver)
    except Exception as e:
        log.warning(f"  search_and_ocr_referenced_doc: lookup failed for {doc_number}: {e}")
        return ""


def goto_doc_by_docnumber(driver, doc_number, timeout=20):
    """
    v28.38: replaces goto_doc_by_click + _source_url for fetch_doc_details.
    _source_url only survives in memory for leads discovered brand-new in
    the SAME run (it's stripped before every save — "only needed during
    this run's doc-page click-through"), so the old candidate filter
    (type in NOF/TAX, missing loan_amount, has _source_url) was
    structurally empty on every "0 new" day, which is most days —
    confirmed live 2026-08-19: OCR fixes were all correct but never got a
    single candidate to run on. This uses the same quickSearch URL hop
    already proven for the Deed-of-Trust lookup, which works for ANY doc
    number regardless of when it was originally scraped — unlocks OCR for
    the full backlog, not just today's rare new leads. Returns True/False
    to match goto_doc_by_click's contract.
    """
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC

    # v28.43: this doesn't share QUICK_SEARCH_URL_TMPL (department=RP,
    # recordedDateRange) with search_and_ocr_referenced_doc anymore -- that
    # was the actual root cause of the 0/100 backfill, found live 2026-08-23
    # via the site's own Advanced Search UI: NOF/TAX foreclosure notices are
    # filed under the "Foreclosures" department (code FC), not "Land
    # Records" (RP) -- confirmed with a real doc (20260900427), which only
    # ever matched under department=FC. RP+recordedDateRange (the v28.40/
    # 28.41 fixes) was correct for the Deed-of-Trust hop, which does live
    # under RP -- just wrong for locating the original Notice itself.
    #
    # instrumentDateRange's bounds are oddly brittle -- live-verified
    # 2026-08-23 that ONLY the exact pair the site's own Advanced Search UI
    # auto-filled for the Foreclosures department (20000404, 20261201)
    # returns results for a real, confirmed-existing doc; every other
    # logically-wider-or-equivalent range tried (1990/2020 starts, a
    # dynamically-computed today+30d end) returned "No Results Found" for
    # the SAME document, including ranges that fully contain it. Not a real
    # date-boundary rule as far as could be determined -- reads as a site
    # quirk/bug tied to these specific values. Hardcoded rather than
    # computed for now since it reliably works and every current backlog
    # doc falls well inside it; the end bound will need revisiting before
    # 2026-12-01 (re-derive fresh values from the site's own Advanced
    # Search UI with department=Foreclosures selected, doc number blank).
    doc_json = urllib.parse.quote(f'["{doc_number}"]')
    # 2026-12-04: the end bound was hard-coded to 20261201 and went stale on
    # 12/1 -- any notice with an instrument date after it returned "No
    # Results" (loan/lender OCR silently skipped for every December filing).
    # Live-verified 12/3-12/4 that the site's own auto-fill is now 20270301
    # (first of month, 3 months ahead). Same brittleness applies, so the
    # end bound is computed that way (+3 months, then +4 months, then the
    # verified literal) and the next candidate is only tried on a genuine
    # "No Results" page -- never on a timeout/other error.
    _t = datetime.now()
    def _first_of_month_plus(n):
        m = _t.month - 1 + n
        return f"{_t.year + m // 12}{m % 12 + 1:02d}01"
    _ends = []
    for _e in (_first_of_month_plus(3), _first_of_month_plus(4), "20270301"):
        if _e not in _ends:
            _ends.append(_e)

    try:
        driver.set_page_load_timeout(timeout)
        for _i, _end in enumerate(_ends):
            url = (
                f"{PUBLICSEARCH_BASE}/results?department=FC"
                f"&documentNumberRange={doc_json}"
                f"&instrumentDateRange=20000404%2C{_end}"
                f"&searchType=advancedSearch"
            )
            driver.get(url)
            WebDriverWait(driver, timeout).until(
                EC.presence_of_element_located(
                    (By.XPATH, "//table//tr/td | //h1[contains(text(),'No Results')]")
                )
            )
            if driver.find_elements(By.XPATH, "//h1[contains(text(),'No Results')]"):
                if _i < len(_ends) - 1:
                    continue
                log.info(f"  goto_doc_by_docnumber: no results for {doc_number}")
                return False
            break
        time.sleep(1)

        row = driver.find_element(By.CSS_SELECTOR, "table tbody tr")
        row.click()
        WebDriverWait(driver, timeout).until(EC.url_contains("/doc/"))
        time.sleep(1.5)
        return True
    except Exception as e:
        # v28.41: dump what's actually on the page -- the date-range fix
        # (v28.40) didn't move this off 0/100, same blank "Message: " as
        # before with no way to tell whether it's a real timeout, a "No
        # Results" state, or a bot-challenge interstitial headless Chrome
        # hits that an interactive session doesn't (already documented
        # behavior on the Nueces scraper's analogous function).
        try:
            src = driver.page_source
            log.warning(f"  goto_doc_by_docnumber: lookup failed for {doc_number} "
                        f"(url={driver.current_url!r}, title={driver.title!r}): {e} | "
                        f"page_source len={len(src)} snippet={src[:600]!r}")
        except Exception as e2:
            log.warning(f"  goto_doc_by_docnumber: lookup failed for {doc_number}: {e} "
                        f"| could not read page_source: {e2}")
        return False


def extract_loan_details(driver):
    """
    Assumes the driver is already sitting on a PublicSearch /doc/<id> page
    for a Notice of [Substitute] Trustee's Sale (e.g. after
    goto_doc_by_click). OCRs that page for the lender name and the doc
    number of the original Deed of Trust it references, then — if found —
    hops to that referenced document and OCRs it too for the actual
    principal loan amount, which foreclosure notices don't state directly.
    Returns a dict with all four keys, blank string where nothing matched.
    """
    import re as _re

    loan_amount = ""
    loan_date   = ""
    lender      = ""
    trustee     = ""

    notice_text = ocr_current_doc_page(driver)

    if notice_text:
        m = _re.search(
            r"(?:duly\s+)?recorded[^.]*?Document\s+Number\s+(\d{6,})\s+on\s+"
            r"([A-Za-z]+ \d{1,2},\s*\d{4})",
            notice_text, _re.IGNORECASE)
        referenced_doc, dot_date = (m.group(1), m.group(2)) if m else (None, None)
        if dot_date:
            loan_date = dot_date.strip()

        m = _re.search(
            r"([A-Z][A-Za-z0-9,.&\s]{2,60}?)\s+is\s+the\s*[\"'“]?Lender",
            notice_text)
        if m:
            lender = m.group(1).strip().rstrip(",")

        m = _re.search(
            r"Substitute\s+Trustee[s]?[:\s,]+([A-Z][^\n,]{4,80})",
            notice_text, _re.IGNORECASE)
        if m:
            trustee = m.group(1).strip()

        if referenced_doc:
            log.info(f"  Notice references Deed of Trust {referenced_doc} ({dot_date}) — hopping to it")
            dot_text = search_and_ocr_referenced_doc(driver, referenced_doc)
            if dot_text:
                for pattern in [
                    r"principal\s+amount\s+of\s*\$?([\d,]+(?:\.\d{2})?)",
                    r"principal\s+sum\s+of\s*\$?([\d,]+(?:\.\d{2})?)",
                    r"in\s+the\s+(?:original\s+)?amount\s+of\s*\$?([\d,]+(?:\.\d{2})?)",
                ]:
                    m = _re.search(pattern, dot_text, _re.IGNORECASE)
                    if m:
                        loan_amount = "$" + m.group(1)
                        break
                if not loan_amount:
                    log.warning(f"  Deed of Trust {referenced_doc} OCR'd but no amount pattern matched — "
                                f"first 300 chars: {dot_text[:300]!r}")
            else:
                log.warning(f"  Deed of Trust {referenced_doc}: OCR/lookup returned nothing")
        else:
            log.warning("  Notice OCR'd but no lender/referenced-doc pattern matched — "
                         f"first 400 chars: {notice_text[:400]!r}")
    else:
        log.warning("  extract_loan_details: OCR of the Notice page returned no text")

    if not loan_amount:
        log.warning("  extract_loan_details: loan_amount still blank after OCR + referenced-doc hop")

    return {"loan_amount": loan_amount, "loan_date": loan_date,
            "lender": lender, "trustee": trustee}


def fetch_doc_details(records, driver):
    # v28.36: dropped the date_filed-based recency window — date_filed only
    # has month/year granularity (e.g. "8/2026"), which the old code turned
    # into "the 1st of the month" and compared against a DOC_FETCH_DAYS-ago
    # cutoff. Past the 6th of any month that comparison always fails, so
    # every candidate was silently excluded for most of every month —
    # confirmed live 2026-08-11: 8 candidates found, 0 survived the window.
    # Backfill-eligible like BCAD/ARV instead: no date filter, just capped.
    #
    # v28.38: also dropped the _source_url requirement. That field only
    # survives in memory for leads discovered brand-new in THIS run (it's
    # stripped before every save), so on any "0 new" day -- most days --
    # this candidate list was structurally empty regardless of the above
    # fix. goto_doc_by_docnumber() looks up any doc number directly via
    # quickSearch instead, so it no longer matters when a lead was found.
    candidates = [
        r for r in records
        if r.get("type") in ("NOF", "TAX")
        and not r.get("loan_amount")
        and r.get("source", "publicsearch") == "publicsearch"
        and r.get("doc_number")
    ]
    log.info(f"Doc fetch: {len(candidates)} candidates missing loan data")

    # v28.40: candidates were sliced in whatever order they landed in the
    # records list -- no relation to urgency. With ~800 NOF candidates and
    # only DOC_FETCH_LIMIT processed per run, a high-score/auction-soon lead
    # (e.g. score 10, sale in 14 days) could sit behind hundreds of low-
    # priority ones indefinitely and never get its loan/lender data filled
    # in. score/days_until_sale carry over from the prior run's save (Step 8
    # runs after this), so most candidates already have real values here.
    # Sort urgent + high-score leads to the front of the capped batch.
    def _priority(r):
        d = r.get("days_until_sale")
        return (d if isinstance(d, int) else 9999, -(r.get("score") or 0))

    candidates.sort(key=_priority)

    recent = candidates[:DOC_FETCH_LIMIT]
    log.info(f"Doc fetch: {len(recent)} selected (capped at {DOC_FETCH_LIMIT})")

    if not recent:
        log.info("Doc fetch: no leads missing loan data — skipping")
        return records

    log.info(f"Doc fetch: enriching {len(recent)} leads with mortgage intel...")
    fetched = 0

    for rec in recent:
        doc_num = rec["doc_number"]
        log.info(f"  Doc [{doc_num}] locating via quickSearch")

        if not goto_doc_by_docnumber(driver, doc_num):
            log.info(f"  Doc [{doc_num}] lookup failed — skipping")
            continue

        details = extract_loan_details(driver)
        rec["loan_amount"] = details["loan_amount"]
        rec["loan_date"]   = details["loan_date"]
        rec["lender"]      = details["lender"]
        rec["trustee"]     = details["trustee"]
        fetched += 1

        log.info(f"  → amt={details['loan_amount'] or '—'} | "
                 f"lender={details['lender'][:35] if details['lender'] else '—'} | "
                 f"date={details['loan_date'] or '—'}")
        time.sleep(1)

    log.info(f"Doc fetch: {fetched}/{len(recent)} enriched")
    return records


# ── OWNER ENRICHMENT ──────────────────────────────────────────────────────────
# BCAD's Situs field sometimes carries a directional prefix (N/S/E/W) that
# the county's own foreclosure-notice text doesn't -- e.g. our address
# "836 SAN EDUARDO" vs BCAD's "836 S SAN EDUARDO AVE". Tried as an optional
# prefix during owner matching rather than silently causing a false no-match.
# ordered (not a set) -- cardinal directions are overwhelmingly more common
# than diagonals in real addresses, and each untried entry costs a full
# slow-query timeout on the HGO lookup path, so trying the likely ones
# first meaningfully cuts expected latency on the retry loop.
DIRECTIONALS = ["N", "S", "E", "W", "NE", "NW", "SE", "SW"]

# v29.1: maps every abbreviated/full-word variant of a street-type suffix
# to ONE canonical short code, e.g. ST/STREET -> "ST", DR/DRIVE -> "DR".
# Matching used to strip the suffix off entirely and ignore it -- fine for
# "St" vs "Street" (same street, different spelling), but that also meant
# "946 MEADOW ST" and "946 MEADOW DR" -- two genuinely different real
# streets that happen to share a house number and a core name -- couldn't
# be told apart, since the suffix carrying that distinction was discarded
# before matching. Canonicalizing lets the comparison tolerate spelling
# variants while still catching a real street-TYPE mismatch.
SUFFIX_CANON = {}
for _group in [
    ("ST","STREET"), ("DR","DRIVE"), ("AVE","AVENUE"), ("RD","ROAD"),
    ("LN","LANE"), ("CT","COURT"), ("CIR","CIRCLE"), ("BLVD","BOULEVARD"),
    ("WAY",), ("PL","PLACE"), ("TRL","TRAIL"), ("PKWY","PARKWAY"),
    ("HWY","HIGHWAY"), ("LOOP",), ("PASS",), ("CV","COVE"), ("PT","POINT"),
    ("HLS","HILLS"), ("GROVE",), ("RIDGE",), ("CREEK",), ("LAKE",),
    ("PARK",), ("GLEN",), ("RUN",), ("XING","CROSSING"), ("TRACE",),
    ("TER","TERRACE"), ("WALK",), ("BEND",), ("LNDG","LANDING"),
    ("VW","VIEW"), ("BLUFF",), ("MDWS","MEADOWS"), ("HOLW","HOLLOW"),
    ("SPGS","SPRINGS"), ("VLY","VALLEY"), ("VIS","VISTA"), ("GATE",),
    ("MNR","MANOR"), ("SQ","SQUARE"), ("FLS","FALLS"), ("MDW","MEADOW"),
    ("BRK","BROOK"), ("TOP",),
]:
    canon = _group[0]
    for variant in _group:
        SUFFIX_CANON[variant] = canon
SUFFIXES = set(SUFFIX_CANON.keys())


def parse_address_parts(address):
    if not address:
        return None
    parts = address.strip().upper().split()
    if not parts or not parts[0].isdigit():
        return None
    num  = parts[0]
    rest = parts[1:]
    words  = rest[:]
    suffix = ""
    if words and words[-1] in SUFFIXES:
        suffix = words.pop()
    return {"num": num, "street": " ".join(rest), "words": words,
            "suffix": suffix, "suffix_canon": SUFFIX_CANON.get(suffix, ""),
            "full": address.strip().upper()}


def match_features(feats, num, required_word=None, full_prefix=None, expected_suffix_canon=None):
    OWNER_FIELDS    = ["Owner","OWNER","owner","OwnerName","OWNER_NAME"]
    SITUS_FIELDS    = ["Situs","SITUS","situs","SitusAddress","SITUS_ADDRESS","Address","ADDRESS"]
    ADDR1_FIELDS    = ["AddrLn1","ADDR_LN1","MailAddr1","MAIL_ADDR1","MailAddress","MAIL_ADDRESS"]
    CITY_FIELDS     = ["AddrCity","ADDR_CITY","MailCity","MAIL_CITY","City","CITY"]
    ZIP_FIELDS      = ["Zip","ZIP","ZipCode","ZIPCODE","ZIP_CODE","MailZip","MAIL_ZIP"]
    APPR_FIELDS     = ["TotVal","TOT_VAL","TotalVal","TOTAL_VAL","AppraisedVal","APPRAISED_VAL","AppraisedValue","APPRAISED_VALUE","MarketValue","MARKET_VALUE"]
    TAX_FIELDS      = ["TaxAmt","TAX_AMT","TaxAmount","TAX_AMOUNT","TotalTax","TOTAL_TAX","AnnualTax","ANNUAL_TAX"]
    LAND_FIELDS     = ["LandVal","LAND_VAL","LandValue","LAND_VALUE"]
    IMPR_FIELDS     = ["ImprovVal","IMPROV_VAL","ImprovValue","IMPROV_VALUE","ImpVal","IMP_VAL"]
    SALE_DATE_FIELDS = ["SaleDate","SALE_DATE","saleDate","LastSaleDate","LAST_SALE_DATE","SaleDt","SALE_DT"]
    PROPID_FIELDS   = ["PropID","PROP_ID","PropId","prop_id","PropertyID","PROPERTY_ID","ParcelID","PARCEL_ID"]

    def get_field(a, candidates):
        for c in candidates:
            v = a.get(c)
            if v is not None and str(v).strip() not in ("","None","null","<Null>","NULL","0"):
                return str(v).strip()
        return ""

    def get_raw(a, candidates):
        for c in candidates:
            v = a.get(c)
            if v is not None and str(v).strip() not in ("","None","null","<Null>","NULL"):
                return v
        return None

    for feat in feats:
        a       = feat.get("attributes", {})
        owner   = get_field(a, OWNER_FIELDS)
        situs   = get_field(a, SITUS_FIELDS)
        addr1   = get_field(a, ADDR1_FIELDS)
        city    = get_field(a, CITY_FIELDS)
        zipcode = get_field(a, ZIP_FIELDS)

        if not owner:
            continue
        situs_norm = normalize(situs)
        if not situs_norm.startswith(num + " "):
            continue
        # v29: full_prefix requires the ENTIRE parsed street name to match,
        # in order, right after the house number -- e.g. "6018 SUNRISE BEND"
        # not just "6018 ... SUNRISE ...". A single required_word let two
        # unrelated streets sharing a house number + one word (e.g. "6018
        # HIDDEN SUNRISE DR" vs "6018 SUNRISE BEND DR") cross-match and
        # attach the wrong owner. See: BORG RYNN E incorrectly matched to
        # 6018 SUNRISE BEND DR (real owner: HUERTA RICHARD), 2026-08-31.
        if full_prefix:
            if not situs_norm.startswith(full_prefix):
                continue
            # v29.1: full_prefix matches the core street NAME but says
            # nothing about street TYPE -- "946 MEADOW ST" and "946 MEADOW
            # DR" both satisfy startswith("946 MEADOW") since the suffix
            # was stripped before building full_prefix. If our address
            # parsed a recognizable suffix, require the candidate's own
            # next token (whatever immediately follows the matched name)
            # to canonicalize to the same street type when IT also has a
            # recognizable one -- tolerates "St" vs "Street" spelling
            # differences while still rejecting a genuine street-type
            # mismatch. Leniently skipped when either side has no
            # recognizable suffix at all (rather than reject), since not
            # every situs value includes one.
            if expected_suffix_canon:
                remainder = situs_norm[len(full_prefix):].split()
                candidate_suffix = remainder[0] if remainder else ""
                candidate_canon = SUFFIX_CANON.get(candidate_suffix, "")
                if candidate_canon and candidate_canon != expected_suffix_canon:
                    continue
        elif required_word and required_word not in situs_norm:
            continue

        mail_addr = ""
        if addr1:
            mail_addr = f"{addr1} {city} {zipcode}".strip()
        absentee = bool(mail_addr) and not normalize(mail_addr).startswith(num + " ")

        raw_sale_date = get_raw(a, SALE_DATE_FIELDS)
        sale_date_arcgis, tenure_years = parse_arcgis_sale_date(raw_sale_date)

        return {
            "owner":              owner.upper(),
            "mail_addr":          mail_addr,
            "absentee":           absentee,
            "appraised_value":    get_field(a, APPR_FIELDS),
            "land_value":         get_field(a, LAND_FIELDS),
            "improvement_value":  get_field(a, IMPR_FIELDS),
            "annual_taxes":       get_field(a, TAX_FIELDS),
            "sale_date_arcgis":   sale_date_arcgis,
            "tenure_years":       tenure_years,
            "tenure_score_bonus": tenure_bonus(tenure_years),
            "prop_id":            get_field(a, PROPID_FIELDS),
        }
    return None


HGO_SEARCH_URL = "https://hgo.harrisgovern.com/bexar/api/property/property-search/property-basic-search-results"

# Incorporated cities/towns within Bexar County, longest name first so a
# multi-word city (e.g. "UNIVERSAL CITY") is checked before any shorter
# name that could otherwise false-match a substring of it. Used only to
# strip a known city off the end of HGO's SitusAddress, which joins
# street and city with no delimiter between them.
BEXAR_AREA_CITIES = sorted([
    "HILL COUNTRY VILLAGE", "BALCONES HEIGHTS", "UNIVERSAL CITY",
    "SAN ANTONIO", "ALAMO HEIGHTS", "HOLLYWOOD PARK", "TERRELL HILLS",
    "CASTLE HILLS", "SHAVANO PARK", "CHINA GROVE", "LEON VALLEY",
    "OLMOS PARK", "WINDCREST", "CONVERSE", "ELMENDORF", "SOMERSET",
    "CASTROVILLE", "CIBOLO", "SCHERTZ", "LIVE OAK", "SELMA", "LYTLE", "KIRBY",
], key=len, reverse=True)


def lookup_owner(address, zipcode=""):
    """
    v30: BCAD's old ArcGIS parcel service (maps.bexar.org, used by every
    prior version of this function) went down entirely 2026-09-01 --
    confirmed live: every query, including a trivial "1=1", returned a
    400 "Failed to execute query" error. BCAD has migrated to the Harris
    Govern platform (hgo.harrisgovern.com/bexar); this calls their public
    property-search API directly. No login, no browser -- plain JSON.

    Quoted phrase search ("6018 Sunrise Bend") does its own reliable
    street-name disambiguation server-side -- confirmed live against
    every collision case the old ArcGIS matcher got wrong (6018 Sunrise
    Bend vs 6018 Hidden Sunrise, 836 San Eduardo vs San Augustine, 6223
    Ridge Glade vs Ridge Oak, 1511 Villa Flores vs Villa Del Luna), all
    resolved correctly. Suffix (St/Dr/etc) deliberately left OUT of the
    query -- the site's own phrase match already disambiguates by street
    name, and including a suffix that's abbreviated differently between
    our source and BCAD's (e.g. our "Cove" vs their "Cv") just causes
    false negatives.

    Per standing rule: no owner shown is better than a wrong owner shown
    -- if nothing comes back, return {} and leave it blank (flagged
    "NO OWNER" downstream) rather than guess.
    """
    parsed = parse_address_parts(address)
    if not parsed:
        return {}
    num   = parsed["num"]
    words = parsed["words"]
    if not words:
        return {}

    full_prefix = normalize(f"{num} {' '.join(words)}")

    def pick(results, require_full_prefix=None):
        for res in results or []:
            # 2026-09-16: confirmed live -- HGO can return a personal-property
            # account (a vehicle, PropertyTypeCodeOnly "P") at the exact same
            # SitusAddress as the real house ("R"), e.g. 9007 Ozalid St had
            # both a $148,240 house under Nora Martinez Machado and an
            # unrelated $5,000 vehicle account under Chavarria Arturo. Real
            # impact: wrong owner name + garbage value got texted to the
            # wrong person. Only real-property accounts are ever a lead.
            if res.get("PropertyTypeCodeOnly") != "R":
                continue
            situs = normalize((res.get("SitusAddress") or "").replace("\r", " ").replace("\n", " "))
            if require_full_prefix:
                if not situs.startswith(require_full_prefix):
                    continue
            elif not situs.startswith(num + " "):
                continue
            owner = (res.get("OwnerFullName") or "").strip()
            if owner:
                return res, owner
        return None, None

    def build_result(res, owner, method):
        appraised = res.get("AppraisedValue")
        return {
            "owner":              owner.upper(),
            "mail_addr":          "",
            "absentee":           False,
            "appraised_value":    str(appraised) if appraised is not None else "",
            "land_value":         "",
            "improvement_value":  "",
            "annual_taxes":       "",
            "sale_date_arcgis":   "",
            "tenure_years":       None,
            "tenure_score_bonus": 0,
            "prop_id":            str(res.get("PropertyId", "")),
            "method":             method,
        }

    core_query = f"{num} {' '.join(words)}"

    # v30.2: quoted-phrase search is the ACCURATE path -- confirmed live
    # it always eventually returns the right property, verified against
    # every known case including "836 San Eduardo" and "206 N San
    # Joaquin". Latency just varies a lot: under 1s for most addresses,
    # up to ~25s for phrases containing a very common word ("SAN" is in
    # every row's "SAN ANTONIO" city text). An 8s cutoff was cutting off
    # real, correct, still-in-flight matches -- confirmed live: "206 N
    # San Joaquin" needs ~25s and got missed entirely at 8s, then the
    # (unquoted, relevance-ranked) fallback ALSO failed to surface the
    # real match even at take=100. Give the accurate path room to finish
    # rather than leaning on a fallback proven less reliable.
    params = urllib.parse.urlencode({"searchText": f'"{core_query}"', "skip": 0, "take": 5})
    results = fetch_json(f"{HGO_SEARCH_URL}?{params}", retries=1, timeout=35)
    if results and isinstance(results, list):
        res, owner = pick(results)
        if res:
            return build_result(res, owner, "hgo_phrase")

    # retry allowing a directional prefix BCAD carries but our address
    # text doesn't (e.g. "836 SAN EDUARDO" -> BCAD's "836 S SAN EDUARDO")
    # -- only reached when the core query came back with no match, so
    # this doesn't multiply latency for the common (no-directional-needed)
    # case.
    for d in DIRECTIONALS:
        alt_query = f"{num} {d} {' '.join(words)}"
        params = urllib.parse.urlencode({"searchText": f'"{alt_query}"', "skip": 0, "take": 5})
        results = fetch_json(f"{HGO_SEARCH_URL}?{params}", retries=1, timeout=35)
        if results and isinstance(results, list):
            res, owner = pick(results)
            if res:
                return build_result(res, owner, "hgo_phrase_directional")

    # last-resort fallback: unquoted + wide take + strict client-side
    # prefix check. Proven less reliable than the quoted path (relevance
    # ranking can bury the real match past take=100) but costs nothing
    # extra to try if everything above found nothing.
    params = urllib.parse.urlencode({"searchText": core_query, "skip": 0, "take": 100})
    results = fetch_json(f"{HGO_SEARCH_URL}?{params}", retries=1, timeout=15)
    res, owner = pick(results, require_full_prefix=full_prefix)
    if res:
        return build_result(res, owner, "hgo_unquoted_strict")
    for d in DIRECTIONALS:
        alt_prefix = normalize(f"{num} {d} {' '.join(words)}")
        res, owner = pick(results, require_full_prefix=alt_prefix)
        if res:
            return build_result(res, owner, "hgo_unquoted_strict_directional")

    # 12/4 LAST-RESORT stage (only reached when every stage above found nothing, so it cannot change
    # any lead that already resolves): the county abbreviates street names ("BENWOOD CRST",
    # "WILDERNESS HL", "LYNX MTN", "BRAES COR", "FOREST BRG"), which the phrase searches above
    # miss. Search house number + first street word, then accept a candidate ONLY when every later
    # street word matches or is a county-style abbreviation of ours, and exactly one property fits.
    def _abbr_ok(ours, theirs):
        if ours == theirs:
            return True
        short, long_ = (theirs, ours) if len(theirs) < len(ours) else (ours, theirs)
        # either side may be the abbreviation (county "CRST" for our "CREST", or our "TRL" for county "TRAIL")
        return len(short) >= 2 and short[0] == long_[0] and _subseq(short, long_)

    def _subseq(small, big):
        it = iter(big)
        return all(ch in it for ch in small)

    first_words = [words[0]]
    if words[0] in ("SOUTH", "NORTH", "EAST", "WEST") and len(words) > 1:
        first_words = [words[0][0] + " " + words[1], words[0]]
    try:
      for fw in first_words:
        params = urllib.parse.urlencode({"searchText": f'"{num} {fw}"', "skip": 0, "take": 25})
        results = fetch_json(f"{HGO_SEARCH_URL}?{params}", retries=1, timeout=20)
        want = words[1:] if fw == words[0] else words[2:]
        fits = []
        for res in results or []:
            if res.get("PropertyTypeCodeOnly") != "R" or not (res.get("OwnerFullName") or "").strip():
                continue
            st = normalize((res.get("SitusAddress") or "").replace("\r", " ").replace("\n", " ")).split()
            if not st or st[0] != num:
                continue
            core = st[1:]
            fwtok = fw.split()
            if core[:len(fwtok)] != fwtok:
                continue
            rest = core[len(fwtok):]
            # drop the county's own city words / zip / suffix tail by only comparing as many tokens as we have
            if want and len(rest) >= len(want) and all(_abbr_ok(o, t) for o, t in zip(want, rest[:len(want)])):
                fits.append(res)
            elif not want and len(rest) >= 0:
                fits.append(res)
        if len(fits) == 1:
            return build_result(fits[0], fits[0]["OwnerFullName"].strip(), "hgo_abbrev")
    except Exception as e:   # never let this extra stage break a lookup that would otherwise just return blank
        log.debug(f"hgo_abbrev stage error for {address}: {e}")

    return {}


# 2026-09-10: appointment_scraper.py's own ENTITY_KEYWORDS has "FINANCIAL"
# but not "FINANCE", and no bare "LP"/"FSB" suffix -- confirmed live,
# "Selene Finance Lp" and "Wilmington Savings Fund Society Fsb" both got
# through as if they were real homeowners and matched to random unrelated
# properties by name search (the whole point of this being conservative
# is defeated if an obvious lender name slips past the filter first).
# Independent, redundant check here rather than trusting
# owner_unverified alone -- that flag depends on appointment_scraper.py's
# own is_entity_name() having actually run on this exact value, which
# isn't reliable across every code path that can set owner.
_ENTITY_OWNER_KEYWORDS = [
    "LLC", "LLP", " LP", "L.L.C", "L.P.", "INC", "CORP", "FSB", "N.A.",
    " NA ", "TRUST", "TRUSTEE", "BANK", "MORTGAGE", "FINANCE", "FINANCIAL",
    "SERVICING", "SERVICES", "SAVINGS", "FUND", "SOCIETY", "HOLDINGS",
    "CAPITAL", "FUNDING", "PARTNERS", "GROUP", "COMPANY", "ASSOCIATION",
    "FEDERAL", "SYSTEMS", "SUBSTITUTE TRUSTEE", "ATTORNEY", "LAW FIRM",
]


def _looks_like_entity_owner(name):
    upper = (name or "").upper()
    return any(kw in upper for kw in _ENTITY_OWNER_KEYWORDS)


def lookup_property_by_owner_name(owner_name):
    """
    Reverse lookup for APPT leads whose source filing has no machine-
    readable property address at all (confirmed live: the underlying
    legal notice sometimes genuinely doesn't carry one, same root cause
    already documented for some Guadalupe county notices) -- the owner
    name is the only thing on record, so search HGO's basic-search
    endpoint by name instead of address. Confirmed live this endpoint
    supports name search identically to address search.

    Deliberately conservative per the standing "no owner shown is
    better than a wrong owner shown" rule: common names return several
    different real people at different addresses (confirmed live,
    "Salazar Michelle" alone returns 7 distinct owners) -- this only
    accepts a match when exactly one candidate's OwnerFullName equals
    the input name (normalized), never a best-guess pick from several.
    Also returns {} outright on a single-word name (e.g. an entity
    fallback that slipped through) -- nothing useful to search on.
    """
    name = normalize(owner_name)
    if not name or len(name.split()) < 2:
        return {}
    params = urllib.parse.urlencode({"searchText": f'"{name}"', "skip": 0, "take": 15})
    results = fetch_json(f"{HGO_SEARCH_URL}?{params}", retries=1, timeout=35)
    if not results or not isinstance(results, list):
        return {}

    def name_key(s):
        return normalize(re.sub(r"[^A-Za-z ]", "", s or ""))

    target = name_key(name)
    exact = [r for r in results if name_key(r.get("OwnerFullName", "")) == target]
    if len(exact) != 1:
        return {}

    res = exact[0]
    situs = (res.get("SitusAddress") or "").replace("\r", " ").replace("\n", " ").strip()
    situs = re.sub(r"\s+", " ", situs)
    if not situs:
        return {}
    address, city, zip_code = situs, "", ""
    if "," in situs:
        # e.g. "4506 SHERWOOD WAY SAN ANTONIO, TX 78217" -- HGO joins
        # street and city with no delimiter between them (only the
        # trailing ", TX ZIP" is comma-separated), so the comma alone
        # can't split street from city. Strip a known Bexar-area city
        # name off the end of the pre-comma text instead -- covers the
        # overwhelming majority of cases since this is a single-county
        # search. Falls back to leaving the city name in the address
        # rather than guessing wrong if it's an incorporated town not
        # in this list.
        before_comma, after_comma = situs.rsplit(",", 1)
        before_comma = before_comma.strip()
        # 2026-09-10: this searched the whole `situs` string, which
        # starts with the house number -- confirmed live, "11303 VANCE
        # JACKSON RD SAN ANTONIO, TX 78248" came back with zip="11303"
        # because \d{5} matched the house number first, never reaching
        # the real zip after the comma. Search only the part after the
        # comma (the "TX ZIP" segment), never the address itself.
        zip_m = re.search(r"\b(\d{5})\b", after_comma)
        if zip_m:
            zip_code = zip_m.group(1)
        for known_city in BEXAR_AREA_CITIES:
            if before_comma.upper().endswith(known_city):
                address = before_comma[: -len(known_city)].strip()
                city = known_city
                break
        else:
            address = before_comma
    return {
        "address":         address,
        "city":            city,
        "zip":             zip_code,
        "appraised_value": str(res.get("AppraisedValue")) if res.get("AppraisedValue") is not None else "",
        "prop_id":         str(res.get("PropertyId", "")),
    }


def enrich_appt_by_owner_name(records):
    """
    Runs lookup_property_by_owner_name() for APPT leads that have a
    real owner name but no address at all. Skips owner_unverified
    records -- those have a lender/servicer name in the owner field
    (the appointment_scraper.py fallback path when no personal grantor
    name was found), not an actual homeowner, so a name search there
    would never usefully match a property. Also runs its own
    _looks_like_entity_owner() check regardless of that flag -- confirmed
    live it isn't reliable enough alone ("Selene Finance Lp" and
    "Wilmington Savings Fund Society Fsb" both had owner_unverified=False
    and got matched to random unrelated properties before this was added).
    """
    candidates = [
        r for r in records
        if r.get("type") == "APPT"
        and not r.get("owner_unverified")
        and not _looks_like_entity_owner(r.get("owner"))
        and (r.get("address", "") or "").strip() in ("", "N/A")
        and r.get("owner")
    ]
    if not candidates:
        log.info("APPT owner-name lookup: no eligible leads — skipping")
        return records

    log.info(f"APPT owner-name lookup: {len(candidates)} leads with no address, trying by name")
    found = 0
    for rec in candidates:
        try:
            result = lookup_property_by_owner_name(rec["owner"])
        except Exception as e:
            log.debug(f"  APPT owner-name lookup error [{rec.get('doc_number')}]: {e}")
            continue
        if not result or not result.get("address"):
            continue
        rec["address"] = result["address"]
        if result.get("city"):
            rec["city"] = result["city"]
        if result.get("zip"):
            rec["zip"] = result["zip"]
        if result.get("appraised_value"):
            rec["appraised_value"] = result["appraised_value"]
        if result.get("prop_id"):
            rec["prop_id"] = result["prop_id"]
        found += 1
        log.info(f"  APPT [{rec.get('doc_number')}] {rec['owner']} -> {rec['address']}")
        time.sleep(0.3)
    log.info(f"APPT owner-name lookup: {found}/{len(candidates)} resolved")
    return records


def enrich_owners(records):
    missing = [r for r in records
               if not r.get("owner")
               and r.get("address", "").strip().upper() not in ("", "N/A", "NA")]
    # Foreclosure / tax / appointment leads ALWAYS go first, newest first; code-enforcement leads
    # (hundreds of rows, many slow misses) only use whatever budget is left. 12/3's version put CE
    # first and starved the real foreclosure leads of owner/appraisal data (fixed 12/4).
    # Auctions already past go to the very back: purge_past_auctions removes them right after this
    # step, so spending lookups on them starves the live leads (found 12/4).
    def _sale_passed(r):
        try:
            return datetime.strptime((r.get("sale_date") or "").strip(), "%m/%d/%Y").date() < datetime.now().date()
        except Exception:
            return False
    missing.sort(key=lambda r: (1 if r.get("type") == "CE" else 0,
                                1 if _sale_passed(r) else 0,
                                -(int(re.sub(r"\D", "", r.get("run_ts") or "") or 0))))
    log.info(f"Owner enrichment: {len(missing)} records need lookup")
    found = 0

    # 2026-09-08: same lookup_owner() worst-case-per-call exposure as
    # filter_lien_leads() (see comment there) -- up to ~5.5min per address
    # if it falls through every fallback stage with no match. This loop can
    # run hundreds of candidates in one call, so it needs the same time
    # budget, not just letting it run to completion no matter how long that
    # takes. Records without an owner filled in just get retried next run.
    ENRICH_OWNERS_TIME_BUDGET = 600  # seconds
    _enrich_start = time.time()
    for i, rec in enumerate(missing):
        if time.time() - _enrich_start > ENRICH_OWNERS_TIME_BUDGET:
            log.warning(f"Owner enrichment hit {ENRICH_OWNERS_TIME_BUDGET}s time "
                        f"budget after {i}/{len(missing)} — stopping, rest deferred to next run")
            break
        addr = rec.get("address", "")
        zip_ = rec.get("zip", "")
        result = lookup_owner(addr, zip_)
        if result and result.get("owner"):
            rec["owner"]              = result["owner"]
            rec["mail_addr"]          = result.get("mail_addr", "")
            rec["absentee"]           = result.get("absentee", False)
            rec["appraised_value"]    = result.get("appraised_value", "")
            rec["annual_taxes"]       = result.get("annual_taxes", "")
            rec["land_value"]         = result.get("land_value", "")
            rec["sale_date_arcgis"]   = result.get("sale_date_arcgis", "")
            rec["tenure_years"]       = result.get("tenure_years", None)
            rec["tenure_score_bonus"] = result.get("tenure_score_bonus", 0)
            if result.get("prop_id"):
                rec["prop_id"] = result["prop_id"]
            found += 1
            tenure_info = ""
            if rec["tenure_years"] is not None:
                tenure_info = f" tenure={rec['tenure_years']}yr(+{rec['tenure_score_bonus']})"
            log.info(f"  [{i+1}/{len(missing)}] OK: {addr} -> {result['owner']} "
                     f"[{result.get('method','')}] appr={result.get('appraised_value','—')}{tenure_info}")
        else:
            log.info(f"  [{i+1}/{len(missing)}] MISS: '{addr}' zip={zip_}")
        time.sleep(0.2)
    log.info(f"Owner enrichment: {found}/{len(missing)} filled")
    return records


# ── BCAD DEED HISTORY + ARV ───────────────────────────────────────────────────
def fetch_deed_and_arv(records, driver):
    """
    v28.33: Fix for trueautomation.com structure.
    KEY FINDING: accordion sections use div.titleBar / div.details pattern.
    Deed history is ALREADY EXPANDED on page load (opened="true").
    No clicking needed — read #deedHistoryDetails table directly.
    Also reads #valuesDetails for last sale amount.
    """
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    import re as _re

    candidates = [
        r for r in records
        if r.get("prop_id")
        and not r.get("deed_date")
        and r.get("type") in ("NOF", "TAX", "LP", "APPT", "VBP")
    ]
    candidates = candidates[:DEED_FETCH_LIMIT]

    if not candidates:
        log.info("BCAD deed+ARV: no eligible leads with prop_id — skipping")
        return records

    log.info(f"BCAD deed+ARV: {len(candidates)} leads to enrich (v28.33 — direct read)")
    fetched = 0
    errors  = 0

    for rec in candidates:
        prop_id = rec["prop_id"]
        addr    = rec.get("address", "")
        url     = BCAD_DETAIL_URL.format(prop_id=int(float(prop_id)))
        log.info(f"  BCAD [{prop_id}] {addr}")

        try:
            driver.set_page_load_timeout(30)
            driver.get(url)
            time.sleep(3)
        except Exception as e:
            log.warning(f"  BCAD [{prop_id}] load timeout: {e}")
            errors += 1
            continue

        deed_date     = ""
        tenure_yrs    = None
        last_sale_amt = ""

        try:
            # ── Ensure deed history section is visible ────────────────────────
            # div#deedHistory is the titleBar; div#deedHistoryDetails is content.
            # Page loads with it expanded (opened="true") but click it just in case.
            try:
                hdr = driver.find_element(By.CSS_SELECTOR, "div#deedHistory")
                opened = (hdr.get_attribute("opened") or "").lower()
                if opened != "true":
                    driver.execute_script("arguments[0].click();", hdr)
                    time.sleep(2)
                    log.info(f"  BCAD [{prop_id}] clicked deedHistory titleBar")
                else:
                    log.info(f"  BCAD [{prop_id}] deedHistory already open")
            except Exception:
                # Try by class if id not found
                try:
                    hdrs = driver.find_elements(By.CSS_SELECTOR, "div.titleBar")
                    for hdr in hdrs:
                        if "deed" in (hdr.text or "").lower():
                            driver.execute_script("arguments[0].click();", hdr)
                            time.sleep(2)
                            log.info(f"  BCAD [{prop_id}] clicked deed titleBar by class")
                            break
                except Exception:
                    pass

            # ── Also open Values section for last_sale_amt ────────────────────
            try:
                val_hdrs = driver.find_elements(By.CSS_SELECTOR, "div.titleBar")
                for hdr in val_hdrs:
                    txt = (hdr.text or "").lower()
                    if "value" in txt and "deed" not in txt:
                        opened = (hdr.get_attribute("opened") or "").lower()
                        if opened != "true":
                            driver.execute_script("arguments[0].click();", hdr)
                            time.sleep(1)
                        break
            except Exception:
                pass

            # Wait for deed history details to be visible
            try:
                WebDriverWait(driver, 8).until(
                    lambda d: d.find_element(
                        By.CSS_SELECTOR, "div#deedHistoryDetails"
                    ).is_displayed()
                )
            except Exception:
                pass

            # ── Read deed history table ───────────────────────────────────────
            # Structure: div#deedHistoryDetails > table > tbody > tr
            # First data row columns: #, Deed Date, Type, Description, Grantor, Grantee...
            try:
                deed_section = driver.find_element(
                    By.CSS_SELECTOR, "div#deedHistoryDetails"
                )
                rows = deed_section.find_elements(By.CSS_SELECTOR, "table tbody tr")
                for row in rows:
                    cells = row.find_elements(By.TAG_NAME, "td")
                    if len(cells) < 2:
                        continue
                    for cell in cells:
                        ctxt = (cell.text or "").strip()
                        m = _re.match(r"^(\d{1,2}/\d{1,2}/\d{4})$", ctxt)
                        if m:
                            deed_date = m.group(1)
                            log.info(f"  BCAD [{prop_id}] deed date from #deedHistoryDetails: {deed_date}")
                            break
                    if deed_date:
                        break
            except Exception as de:
                log.debug(f"  BCAD [{prop_id}] deedHistoryDetails read error: {de}")

            # Fallback: scan all tables if #deedHistoryDetails not found
            if not deed_date:
                try:
                    body_text = driver.find_element(By.TAG_NAME, "body").text
                    lines = [l.strip() for l in body_text.split("\n") if l.strip()]
                    in_deed = False
                    for line in lines:
                        if "deed history" in line.lower():
                            in_deed = True
                            continue
                        if in_deed:
                            m = _re.match(r"^(\d{1,2}/\d{1,2}/\d{4})$", line)
                            if m:
                                deed_date = m.group(1)
                                log.info(f"  BCAD [{prop_id}] deed date from body text: {deed_date}")
                                break
                            if line.isupper() and len(line) > 15:
                                break
                except Exception:
                    pass

            # ── Read Roll Value History for appraisal trend ───────────────────
            # div#rollHistoryDetails table: Year | Improvements | Land Market |
            #   Ag Valuation | Appraised | HS Cap | Assessed
            # We want the Appraised column (index 4) for last 3 years.
            appr_history  = []   # list of {"year": "2026", "appraised": 291750}
            appr_trend    = ""   # "up", "down", "flat"
            try:
                # Click Roll Value History open if collapsed
                try:
                    roll_hdr = driver.find_element(By.CSS_SELECTOR, "div#rollHistory")
                    opened = (roll_hdr.get_attribute("opened") or "").lower()
                    if opened != "true":
                        driver.execute_script("arguments[0].click();", roll_hdr)
                        time.sleep(1.5)
                except Exception:
                    # Fallback: find by text
                    try:
                        hdrs = driver.find_elements(By.CSS_SELECTOR, "div.titleBar")
                        for hdr in hdrs:
                            if "roll value" in (hdr.text or "").lower():
                                driver.execute_script("arguments[0].click();", hdr)
                                time.sleep(1.5)
                                break
                    except Exception:
                        pass

                roll_section = driver.find_element(
                    By.CSS_SELECTOR, "div#rollHistoryDetails"
                )
                rows = roll_section.find_elements(By.CSS_SELECTOR, "table tbody tr")
                for row in rows[:4]:  # last 4 years max
                    cells = row.find_elements(By.TAG_NAME, "td")
                    if len(cells) >= 5:
                        yr_txt   = (cells[0].text or "").strip()
                        appr_txt = (cells[4].text or "").strip().replace("$", "").replace(",", "")
                        try:
                            yr   = int(yr_txt)
                            appr = float(appr_txt)
                            if yr > 2000 and appr > 0:
                                appr_history.append({"year": str(yr), "appraised": int(appr)})
                        except Exception:
                            continue
            except Exception as re:
                log.debug(f"  BCAD [{prop_id}] roll history error: {re}")

            # Calculate trend from most recent 2 years
            if len(appr_history) >= 2:
                latest  = appr_history[0]["appraised"]
                prev    = appr_history[1]["appraised"]
                pct_chg = (latest - prev) / prev * 100 if prev else 0
                if pct_chg > 2:
                    appr_trend = "up"
                elif pct_chg < -2:
                    appr_trend = "down"
                else:
                    appr_trend = "flat"
                log.info(f"  BCAD [{prop_id}] roll history: {appr_history[:3]} trend={appr_trend} ({pct_chg:+.1f}%)")
            else:
                log.info(f"  BCAD [{prop_id}] roll history: no data found")

        except Exception as e:
            log.warning(f"  BCAD [{prop_id}] parse error: {e}")
            errors += 1
            continue

        # ── Read Owner section's Mailing Address ───────────────────────────
        # 2026-09-09: this page has always had a real "Mailing Address" field
        # right next to the deed history this function already reads --
        # never extracted before. This is the actual owner mailing address
        # (not a guess built from a different property's situs), and it's
        # what makes a genuine postcard mailing to VBP/absentee owners
        # possible instead of just mailing the vacant property itself.
        # No accordion click needed -- confirmed live, Owner sits in the
        # always-visible top table, unlike deed/roll history.
        mail_addr = ""
        try:
            mail_cell = driver.find_element(
                By.XPATH, "//td[contains(., 'Mailing Address')]/following-sibling::td[1]"
            )
            mail_addr = _re.sub(r"\s+", " ", (mail_cell.text or "")).strip()
        except Exception as me:
            log.debug(f"  BCAD [{prop_id}] mailing address read error: {me}")
        situs_norm = _re.sub(r"\s+", " ", (rec.get("address","") or "")).strip().upper()
        absentee = bool(mail_addr) and not mail_addr.upper().startswith(situs_norm.split(",")[0] if situs_norm else "\x00")
        if mail_addr:
            rec["mail_addr"] = mail_addr
            rec["absentee"]  = absentee
            log.info(f"  BCAD [{prop_id}] mailing address: {mail_addr} (absentee={absentee})")

        # ── Calculate tenure from deed_date ───────────────────────────────────
        if deed_date:
            try:
                deed_dt    = datetime.strptime(deed_date.strip(), "%m/%d/%Y")
                tenure_yrs = max((TODAY_NAIVE - deed_dt).days // 365, 0)
            except Exception:
                tenure_yrs = None

        rec["deed_date"]          = deed_date
        rec["last_sale_amt"]      = last_sale_amt
        rec["tenure_years"]       = tenure_yrs
        rec["tenure_score_bonus"] = tenure_bonus(tenure_yrs)
        rec["appr_history"]       = appr_history   # v28.35: roll value history
        rec["appr_trend"]         = appr_trend     # v28.35: "up"/"down"/"flat"
        # 2026-08-31: appraised_value comes from a SEPARATE lookup
        # (enrich_owners' ArcGIS TotVal, often the last-certified year) and
        # was never reconciled with appr_history (this BCAD roll scrape,
        # which correctly orders by year including the current not-yet-
        # certified figure) -- confirmed live on 549 of 684 enriched
        # records the dashboard's headline "APPRAISED" stat disagreed with
        # its own year-by-year table below it. appr_history is the more
        # current source when both exist -- always defer to it here.
        if appr_history:
            rec["appraised_value"] = str(appr_history[0]["appraised"])
        fetched += 1

        log.info(f"  → deed={deed_date or '—'} tenure={tenure_yrs}yr "
                 f"trend={appr_trend or '—'} bonus=+{tenure_bonus(tenure_yrs)}")
        time.sleep(2)

    log.info(f"BCAD deed+ARV: {fetched} enriched, {errors} errors out of {len(candidates)} candidates")
    return records


STREET_SUFFIX_WORDS = {
    "ST", "STREET", "DR", "DRIVE", "RD", "ROAD", "AVE", "AVENUE", "LN", "LANE",
    "CT", "COURT", "BLVD", "BOULEVARD", "WAY", "CIR", "CIRCLE", "TRL", "TRAIL",
    "PL", "PLACE", "PKWY", "PARKWAY", "LOOP", "RUN", "PASS", "XING", "CROSSING",
    "COVE", "BND", "BEND", "VW", "VIEW", "HOLW", "HOLLOW", "RDG", "RIDGE",
    "MDW", "MDWS", "MEADOW", "MEADOWS", "GLN", "GLEN", "HL", "HILL", "HLS",
    "HILLS", "PT", "POINT", "SQ", "SQUARE", "TER", "TERRACE", "WALK", "GRV",
    "GROVE", "VLY", "VALLEY", "N", "S", "E", "W", "NE", "NW", "SE", "SW",
}


def _street_core_tokens(street):
    """Uppercase, strip punctuation, drop directional/suffix words -- leaves
    just the house number + distinctive name word(s) so a county record's
    abbreviated form ('4711 APPALOOSA RUN') compares cleanly against
    Realtor.com's own formatting ('4711 Appaloosa Run').

    `street` may be a pandas NA sentinel (from a DataFrame row), not just
    None -- `pd.NA or ""` raises 'boolean value of NA is ambiguous' (the
    same failure mode fetch_arv_homeharvest's own clean() helper already
    guards against elsewhere). str() first sidesteps it without needing a
    pandas import here."""
    street = str(street) if street is not None else ""
    if street in ("nan", "<NA>", "None"):
        street = ""
    s = re.sub(r"[^A-Z0-9 ]", " ", street.upper())
    return [t for t in s.split() if t not in STREET_SUFFIX_WORDS]


def address_matches(searched_addr, searched_zip, row_street, row_zip):
    """
    Verify a HomeHarvest/Realtor.com search result actually corresponds to
    the property we searched for, before trusting its on-market status or
    estimated value.

    2026-09-22: scrape_property(location=...) silently returns its best
    guess even when nothing real matches the address -- confirmed live
    against two real Bexar leads. Searching "214 MUNIZ, SAN ANTONIO, TX
    78223" returned an unrelated FOR_RENT listing on Dollarhide Ave, several
    miles away, same zip only. Searching "22965 N ADDISON, SAN ANTONIO, TX"
    matched a property in Quinque, VIRGINIA -- the search parser apparently
    read the house number "22965" as a zip code. Both writes would have
    silently corrupted on_market status (the whole point of the "no
    on-market leads" rule depends on this being right) and arv_estimate.
    Require the house number to match exactly, at least one distinctive
    street-name word to overlap, and zip to match when both sides have one.
    """
    searched_tokens = _street_core_tokens(searched_addr)
    row_tokens = _street_core_tokens(row_street)
    if not searched_tokens or not row_tokens:
        return False
    searched_num = searched_tokens[0] if searched_tokens[0].isdigit() else None
    row_num = row_tokens[0] if row_tokens[0].isdigit() else None
    if not searched_num or searched_num != row_num:
        return False
    if not (set(searched_tokens[1:]) & set(row_tokens[1:])):
        return False
    sz = str(searched_zip) if searched_zip is not None else ""
    rz = str(row_zip) if row_zip is not None else ""
    sz = "" if sz in ("nan", "<NA>", "None") else sz.strip()[:5]
    rz = "" if rz in ("nan", "<NA>", "None") else rz.strip()[:5]
    if sz and rz and sz != rz:
        return False
    return True


def _first_matching_row(df, searched_addr, searched_zip):
    """Scan every row HomeHarvest returned (not just the first) for one that
    actually verifies against the searched address. Returns None if none do
    -- callers must treat that exactly like 'no results', not fall back to
    an unverified guess."""
    for _, row in df.iterrows():
        if address_matches(searched_addr, searched_zip, row.get("street"), row.get("zip_code")):
            return row
    return None


def fetch_arv_homeharvest(records):
    """
    Free ARV estimate via homeharvest (pip, MIT license) scraping Realtor.com's
    public page data — no API key, no cost. Realtor.com blends CoreLogic,
    Collateral Analytics, and Quantarium AVMs into an estimated_value field
    that's present even for off-market/distressed properties (confirmed live
    2026-08-10 against real Bexar addresses, sold and pending alike).

    Chosen over Zillow/Redfin scraping: both run aggressive bot detection
    (PerimeterX/Cloudflare) that blocks datacenter IPs — including GitHub
    Actions runners — within minutes. Realtor.com is comparatively tractable
    right now, but its ToS still prohibits automated access, so this is kept
    as a soft dependency: any failure (network, no match, library error)
    just leaves arv_estimate blank rather than breaking the run, and the
    lead still has BCAD's appraised_value as a fallback value signal.

    No Selenium driver needed — homeharvest does its own HTTP requests.
    """
    import pandas as pd
    from homeharvest import scrape_property

    def clean(val):
        """pandas NA/NaN don't survive `in (None, "", ...)` checks — they
        raise 'boolean value of NA is ambiguous' instead of comparing
        False, which is exactly what crashed record #12 out of 30 here on
        2026-08-10 and silently killed every candidate after it."""
        if val is None or pd.isna(val):
            return None
        s = str(val).strip()
        return None if s in ("", "nan", "<NA>", "None") else val

    # 2026-09-10: was gated on `not arv_estimate`, not whether the lead had
    # ever actually been checked. A lead that comes back SOLD, OFF_MARKET,
    # or "matched but no estimated_value" never gets arv_estimate set, so
    # it stayed "eligible" and got re-processed on every single run --
    # burning slots that should go to leads that have genuinely never been
    # touched at all. Confirmed live: 79 of 231 unpushed NOF leads were
    # already correctly checked (SOLD/OFF_MARKET/CONTINGENT) but still
    # eligible to be re-picked, while 102 others had literally never been
    # checked once. Gate on on_market_checked_at instead -- "has this
    # lead ever been looked at," not "did it get a number back."
    all_eligible = [
        r for r in records
        if r.get("address") and not r.get("on_market_checked_at")
    ]
    # 2026-08-27: VBP leads were starving forever behind the NOF/TAX
    # backlog -- confirmed live, 0 of 394 VBP leads had ever been checked
    # despite this function covering them with no type filter, since
    # candidates were taken in plain list order out of 1300+ records.
    # But NOF/TAX have their own real backlog too (449 unchecked, some
    # auction-driven) -- fully displacing them to clear VBP would just
    # trade one starved queue for another. Split the existing budget
    # instead: up to half reserved for VBP (newest first, so a fresh
    # weekly drop gets checked promptly), the rest fills from everyone
    # else in original order. Realtor.com hard-blocks after ~27
    # consecutive requests per run (see ON_MARKET_REFRESH_LIMIT note
    # below) -- this doesn't raise the total request count, just
    # reallocates the same capped budget.
    #
    # 2026-08-31: APPT had the exact same starvation problem -- confirmed
    # live, only 15/166 pre-foreclosure leads had ever gotten an ARV
    # check despite the "no type filter" comment above, because APPT was
    # lumped into other_pool and simply never survived the NOF/TAX queue
    # in plain list order. Give APPT its own reserved share too, same
    # reasoning as VBP: pre-fore is a live sales focus, it can't be stuck
    # behind an 850+ record NOF/TAX backlog indefinitely.
    vbp_pool = [r for r in all_eligible if r.get("type") == "VBP"]
    vbp_pool.sort(key=lambda r: r.get("date_filed", ""), reverse=True)
    appt_pool = [r for r in all_eligible if r.get("type") == "APPT"]
    # 2026-09-09: appt_pool never got the newest-first sort vbp_pool has had
    # since 2026-08-27, and other_pool (NOF/TAX -- the majority type) never
    # got any sort at all, just plain list order. Confirmed live: a NOF
    # lead added same-day (Jones Destinee, 5425 Cloves Cove) sat completely
    # unchecked while this run spent its 30-slot budget on leads already
    # sitting in the backlog for weeks. Sorted newest-first at the time to
    # fix that.
    #
    # 2026-09-10: that newest-first sort became the NEW bug once
    # all_eligible switched to gating on on_market_checked_at instead of
    # arv_estimate (see that fix's own comment above) -- with already-
    # checked leads now correctly excluded from contention entirely, the
    # remaining pool is 100% never-checked, and newest-first means any
    # lead from a LATER run always outranks one from an earlier run,
    # forever. Confirmed live across two consecutive runs: the exact same
    # 102-lead batch from 2026-09-08 never moved at all, because every
    # run's fresh leads kept winning the slot ahead of them -- a
    # permanently-shifting frontier, not a shrinking backlog. Oldest-first
    # (FIFO) is the correct order now that this pool is only ever
    # genuinely-never-checked leads: it guarantees the whole backlog
    # actually clears over successive runs instead of never reaching
    # whatever's been waiting longest.
    appt_pool.sort(key=lambda r: r.get("run_ts", ""))
    other_pool = [r for r in all_eligible if r.get("type") not in ("VBP", "APPT")]
    other_pool.sort(key=lambda r: r.get("run_ts", ""))
    vbp_share = min(len(vbp_pool), ARV_FETCH_LIMIT // 3)
    appt_share = min(len(appt_pool), ARV_FETCH_LIMIT // 3)
    other_share = ARV_FETCH_LIMIT - vbp_share - appt_share
    candidates = vbp_pool[:vbp_share] + appt_pool[:appt_share] + other_pool[:other_share]
    candidates = candidates[:ARV_FETCH_LIMIT]

    if not candidates:
        log.info("ARV (HomeHarvest): no eligible leads — skipping")
        return records

    log.info(f"ARV (HomeHarvest): {len(candidates)} leads to look up (cap={ARV_FETCH_LIMIT})")
    fetched = 0
    errors  = 0

    for rec in candidates:
        full_addr = f"{rec['address']}, {rec.get('city', '')}, TX {rec.get('zip', '')}".strip(", ")
        try:
            df = scrape_property(location=full_addr, listing_type=["for_sale", "pending"])
            now_iso = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

            if df is None or len(df) == 0:
                log.info(f"  ARV [{rec.get('doc_number')}] {full_addr}: no match on Realtor.com")
                rec["on_market_checked_at"] = now_iso
                continue

            row = _first_matching_row(df, rec["address"], rec.get("zip"))
            if row is None:
                # 2026-09-22: used to trust df.iloc[0] unconditionally --
                # confirmed live this returns unrelated properties (wrong
                # side of town, even wrong state) when nothing real matches.
                # A verified non-match is the same as no results: mark
                # checked, write nothing else.
                log.info(f"  ARV [{rec.get('doc_number')}] {full_addr}: "
                         f"{len(df)} result(s) returned but none verified against this address -- treating as no match")
                rec["on_market_checked_at"] = now_iso
                continue
            status = clean(row.get("status")) or ""
            rec["on_market"]            = status in ON_MARKET_STATUSES
            rec["on_market_status"]     = status
            rec["on_market_checked_at"] = now_iso

            est = clean(row.get("estimated_value"))
            if est is not None:
                rec["arv_estimate"]   = int(est)
                rec["arv_status"]     = status
                sqft_val = clean(row.get("sqft"))
                rec["arv_sqft"]       = int(sqft_val) if sqft_val is not None else None
                rec["arv_fetched_at"] = now_iso
                fetched += 1
                log.info(f"  ARV [{rec.get('doc_number')}] {full_addr}: ${int(est):,} (status={status})")
            else:
                log.info(f"  ARV [{rec.get('doc_number')}] {full_addr}: matched but no estimated_value (status={status})")
        except Exception as e:
            # Per-record guard — one bad row (pandas NA quirks, unexpected
            # schema, network blip) must never take the rest of the batch
            # down with it, which is exactly what happened here before.
            log.warning(f"  ARV [{rec.get('doc_number')}] {full_addr}: error: {e}")
            errors += 1
            # v28.44: fall back to BCAD's own appraised_value rather than
            # leaving arv_estimate permanently blank when Realtor.com blocks
            # the request (see refresh_on_market_status's v28.44 note --
            # this function needs extra_property_data=True for
            # estimated_value, which is exactly what's being blocked, so
            # there's no equivalent unblocking fix available here). County
            # appraised value is a real, if more conservative, value signal
            # -- BCAD deed+ARV already runs before this and populates it.
            # arv_status "APPRAISED_FALLBACK" marks it as lower-confidence
            # than a true Realtor.com estimate so downstream code/dashboard
            # can tell the two apart.
            bcad_value = rec.get("appraised_value")
            if bcad_value and not rec.get("arv_estimate"):
                try:
                    rec["arv_estimate"]   = int(float(bcad_value))
                    rec["arv_status"]     = "APPRAISED_FALLBACK"
                    rec["arv_fetched_at"] = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
                except (TypeError, ValueError):
                    pass
        finally:
            time.sleep(1)

    log.info(f"ARV (HomeHarvest): {fetched} enriched, {errors} errors out of {len(candidates)} candidates")
    return records


def refresh_on_market_status(records):
    """
    Re-checks on-market status for leads that already went through the ARV
    pass above (so they were excluded from those candidates) but haven't
    had a fresh on-market check in ON_MARKET_REFRESH_DAYS — a lead can get
    listed by someone else weeks after we first looked it up, and the ARV
    step only ever looks at a lead once (gated on `not arv_estimate`).
    Same soft-dependency handling as fetch_arv_homeharvest: any failure
    just skips that lead, never breaks the run.

    v28.44: extra_property_data=False. Found live 2026-08-26 (100% of both
    this and the ARV pass started failing with AuthenticationError that
    morning, up from occasional failures the night before) that HomeHarvest's
    own GitHub issue #149 documents this exact failure mode: Realtor.com
    (AWS WAF/PerimeterX) specifically blocks the *deeper* per-property calls
    that extra_property_data=True triggers -- the base search still works.
    This function only ever reads `status`, which survives without it;
    estimated_value (needed by fetch_arv_homeharvest, not this function)
    does not, so that function still needs extra_property_data=True and
    still eats the block. Confirmed via the library's own default
    (extra_property_data: bool = True) that we were opted into the blocked
    path by default without ever setting it explicitly.
    """
    import pandas as pd
    from homeharvest import scrape_property

    def clean(val):
        if val is None or pd.isna(val):
            return None
        s = str(val).strip()
        return None if s in ("", "nan", "<NA>", "None") else val

    cutoff = datetime.utcnow() - timedelta(days=ON_MARKET_REFRESH_DAYS)

    def needs_refresh(r):
        if not r.get("address") or not r.get("arv_estimate"):
            return False  # never-checked leads are handled by the ARV pass
        checked_at = r.get("on_market_checked_at")
        if not checked_at:
            return True
        try:
            return datetime.strptime(checked_at, "%Y-%m-%dT%H:%M:%SZ") < cutoff
        except Exception:
            return True

    candidates = [r for r in records if needs_refresh(r)]
    candidates = candidates[:ON_MARKET_REFRESH_LIMIT]

    if not candidates:
        log.info("On-market refresh: no eligible leads — skipping")
        return records

    log.info(f"On-market refresh: {len(candidates)} leads to re-check (cap={ON_MARKET_REFRESH_LIMIT})")
    changed = 0
    errors  = 0

    for rec in candidates:
        full_addr = f"{rec['address']}, {rec.get('city', '')}, TX {rec.get('zip', '')}".strip(", ")
        try:
            df = scrape_property(location=full_addr, extra_property_data=False, listing_type=["for_sale", "pending"])
            now_iso = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
            was_on_market = bool(rec.get("on_market"))

            if df is None or len(df) == 0:
                rec["on_market_checked_at"] = now_iso
                continue

            row = _first_matching_row(df, rec["address"], rec.get("zip"))
            if row is None:
                log.info(f"  On-market [{rec.get('doc_number')}] {full_addr}: "
                         f"{len(df)} result(s) returned but none verified against this address -- treating as no match")
                rec["on_market_checked_at"] = now_iso
                continue

            status = clean(row.get("status")) or ""
            rec["on_market"]            = status in ON_MARKET_STATUSES
            rec["on_market_status"]     = status
            rec["on_market_checked_at"] = now_iso

            if rec["on_market"] != was_on_market:
                changed += 1
                log.info(f"  On-market [{rec.get('doc_number')}] {full_addr}: "
                         f"{was_on_market} -> {rec['on_market']} (status={status})")
        except Exception as e:
            log.warning(f"  On-market [{rec.get('doc_number')}] {full_addr}: error: {e}")
            errors += 1
        finally:
            time.sleep(1)

    log.info(f"On-market refresh: {changed} status changes, {errors} errors out of {len(candidates)} candidates")
    return records


def _month_year_age_days(date_filed):
    """date_filed is stored as 'MM/YYYY' (day-level precision isn't
    available from the source) — approximate age from the 1st of that
    month. Good enough for a coarse staleness threshold, not exact."""
    try:
        parts = date_filed.strip().split("/")
        if len(parts) != 2:
            return None
        dt = datetime(int(parts[1]), int(parts[0]), 1)
        return (TODAY_NAIVE - dt).days
    except Exception:
        return None


def link_appt_to_nof(records):
    """
    Cross-reference APPT (Appointment of Substitute Trustee / pre-fore)
    leads against NOF/TAX leads for the same owner+address.

    If a matching NOF/TAX shows up, the pre-fore signal was real —
    mark the APPT record converted (useful lineage, distinct from a lead
    that just never went anywhere).

    If an APPT has no matching NOF/TAX after ~60 days (NOF typically
    follows an APPT by 2-4 weeks per CLAUDE.md), it likely resolved —
    cured, refinanced, or withdrawn. Flag it stale so it can be
    deprioritized/parked instead of treated as an indefinite live lead.
    """
    def key_for(r):
        owner = (r.get("owner") or "").upper().strip()
        addr  = (r.get("address") or "").upper().strip()
        return (owner, addr) if owner and addr else None

    nof_by_key = {}
    for r in records:
        if r.get("type") in ("NOF", "TAX"):
            k = key_for(r)
            if k:
                nof_by_key.setdefault(k, []).append(r)

    converted = 0
    stale = 0
    for r in records:
        if r.get("type") != "APPT":
            continue
        r["appt_converted"] = False
        r["appt_stale"] = False

        k = key_for(r)
        if k and k in nof_by_key:
            r["appt_converted"] = True
            r["converted_doc_number"] = nof_by_key[k][0].get("doc_number", "")
            converted += 1
            continue

        age = _month_year_age_days(r.get("date_filed", ""))
        if age is not None and age > 60:
            r["appt_stale"] = True
            stale += 1

    log.info(f"APPT cross-ref: {converted} converted to NOF/TAX | {stale} stale (60d+, no NOF yet)")
    return records


def detect_duplicates(records):
    from collections import Counter
    counts = Counter(
        r["owner"].upper().strip()
        for r in records
        if r.get("owner") and r["owner"].upper().strip() not in ("", "NULL")
    )
    dupes = 0
    for r in records:
        key = (r.get("owner") or "").upper().strip()
        if key and counts[key] > 1:
            r["duplicate"] = True
            dupes += 1
    log.info(f"Duplicate owners flagged: {dupes}")
    return records


# ── SCORING ───────────────────────────────────────────────────────────────────
def score_record(rec):
    s = 0
    if rec.get("address"):                   s += 3
    if rec.get("owner"):                     s += 3
    if rec.get("type") == "TAX":             s += 2
    if rec.get("absentee"):                  s += 2
    if rec.get("stacked"):                   s += 3
    if rec.get("sale_date"):                 s = min(s + 1, 10)
    if rec.get("source") == "code_enforcement":
        s += 1
        cat = rec.get("ce_category", "")
        if cat in CE_DANGEROUS:              s += 2
        if cat in CE_ABSENTEE:              s += 2
        if rec.get("ce_status", "").upper() == "OPEN":
            s += 1
    # v28.34: tenure bonus capped so total never exceeds 10
    # prevents old leads from being resurfaced with inflated scores
    s += rec.get("tenure_score_bonus", 0)
    # APPT leads that already converted to a real NOF/TAX are redundant —
    # work the NOF instead, which has more info (sale date). Ones that
    # went 60d+ with no NOF likely resolved on their own. Either way,
    # deprioritize the APPT record itself rather than keep surfacing it.
    if rec.get("type") == "APPT" and (rec.get("appt_converted") or rec.get("appt_stale")):
        s = max(s - 4, 0)
    return min(s, 10)


def days_until_sale(sale_date_str):
    try:
        delta = (datetime.strptime(sale_date_str.strip(), "%m/%d/%Y") - datetime.now()).days
        return max(delta, 0)
    except Exception:
        return None


# 2026-09-01: doc 20261000205 ("11311 TUBA TRAIL", address confirmed
# nonexistent in the county's own search at any date range) has now
# reappeared with IDENTICAL doc_number+address on two separate fresh
# scrape runs after being manually removed each time -- too precise a
# match to be independent corruption, more likely a deterministic bug
# (pagination off-by-one, stale/template row) that hasn't been found
# yet. Blocklisting as an immediate stopgap so it stops reaching the
# live dashboard while the real root cause is still open.
# 2026-12-04: 3 stale Aug arcgis leads (no sale date, not on county list) removed by user.
KNOWN_BAD_DOC_NUMBERS = {"20261000205", "20260800251", "20260800346", "20260800355"}


# ── DASHBOARD ─────────────────────────────────────────────────────────────────
def build_dashboard(records):
    os.makedirs("dashboard", exist_ok=True)
    records = [r for r in records if r.get("doc_number") not in KNOWN_BAD_DOC_NUMBERS]
    clean    = [{k: v for k, v in r.items() if not k.startswith("_")} for r in records]
    json_str = json.dumps(clean, separators=(",", ":"), ensure_ascii=True)
    with open("dashboard/records.json", "w", encoding="utf-8") as f:
        f.write(json_str)
    with open("dashboard/index.html", "w", encoding="utf-8") as f:
        f.write('<!DOCTYPE html><html><head><meta charset="UTF-8"/>'
                '<meta http-equiv="refresh" content="0;url=leads.html"/>'
                '<title>Redirecting...</title></head>'
                '<body><script>window.location.href="leads.html";</script></body></html>')
    log.info(f"Dashboard: {len(clean)} records, "
             f"{os.path.getsize('dashboard/records.json'):,} bytes")


# ── MAIN ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    os.makedirs("data",      exist_ok=True)
    os.makedirs("dashboard", exist_ok=True)

    log.info("=" * 60)
    log.info("Bexar County Lead Scraper v28.39 (Hybrid)")
    log.info(f"Primary:   PublicSearch.us ({KEEP_DAYS}d window, single wide-range pass, {PAGE_TIMEOUT}s timeout)")
    log.info("Secondary: county ArcGIS foreclosure layer (every run)")
    log.info(f"Tertiary:  Code Enforcement 311 ({len(CE_CATEGORIES)} categories, {KEEP_DAYS}d window)")
    log.info(f"Doc fetch: OCR loan/lender detail (backfill-eligible, cap={DOC_FETCH_LIMIT})")
    log.info(f"Tenure:    scoring active — 15+yr=+25pts, 10-14yr=+15pts, 5-9yr=+5pts")
    log.info(f"BCAD:      deed history + ARV via trueautomation.com (backfill-eligible, cap={DEED_FETCH_LIMIT})")
    log.info(f"ARV:       HomeHarvest/Realtor.com (backfill-eligible, cap={ARV_FETCH_LIMIT})")
    log.info(f"Filter:    {KEEP_DAYS}-day cutoff ({CUTOFF_DATE.strftime('%Y-%m-%d')}) | live auctions always kept")
    log.info("=" * 60)

    known_docs, prev_records = load_known_docs()

    # ── Step 1: PublicSearch chunked scrape ───────────────────────────────────
    new_records = scrape_publicsearch(known_docs)
    new_records += load_manual_clerk_imports(known_docs)

    # 2026-09-16: Mechanics Lien scraping removed per user decision -- live
    # results after a week of real leads showed mechanics liens skew toward
    # nice, well-kept houses (a contractor dispute, not financial distress)
    # and several had already sold by the time they were worked. Not worth
    # the maintenance cost; scrape_bexar_liens() itself deleted, not just
    # disabled (see git history if ever wanted again).

    # 2026-09-09: LP (Lis Pendens) scraping disabled per user decision --
    # paused, not deleted, same pattern as the mechanics lien pause above.
    # LP is a general "pending lawsuit" filing, only sometimes foreclosure-
    # related, layered on the same fragile OCR'd legal-notice parsing that's
    # needed three separate real fixes today alone (a 1.5hr hang from a
    # missing page cap, a date-safety bug letting through fake 2018/2023
    # records, then a datetime-comparison crash in that same fix). Bexar
    # already has a clean, dedicated, working pre-foreclosure signal in the
    # separate APPT pipeline (run_appointment.py / appointment.yml, tagged
    # bexar_prefore) -- LP wasn't pulling its weight against the ongoing
    # maintenance cost. Uncomment to re-enable if LP is ever wanted again.
    # try:
    #     lp_records = scrape_lis_pendens(known_docs, get_driver, RUN_TIMESTAMP)
    #     lp_records = [normalize_lien_record(r) for r in lp_records]
    #     lp_records = filter_lien_leads(lp_records, prev_records + new_records)
    #     new_records.extend(lp_records)
    # except Exception as e:
    #     log.error(f"Lis Pendens scrape/filter error: {e}")
    lp_records = []

    # ── Step 1b: Doc detail fetch ─────────────────────────────────────────────
    doc_driver = None
    try:
        if PS_BLOCKED:
            raise RuntimeError("skipped, clerk site is blocking the scraper")
        doc_driver = get_driver()
        # v28.39: login_publicsearch() existed but was never actually called
        # anywhere in this file -- confirmed live 2026-08-20: every single
        # goto_doc_by_docnumber() lookup failed identically (~20s timeout
        # waiting for "table tr td" on the quickSearch results page, 8/8
        # candidates, 0 exceptions). The chunked /results browse in
        # scrape_publicsearch() works fine anonymously, but quickSearch
        # (single-doc-number lookup, used for every doc-detail/OCR hop)
        # appears to require an authenticated session -- exactly what
        # CLERK_EMAIL/CLERK_PASSWORD were already wired up for.
        if not login_publicsearch(doc_driver):
            log.warning("Doc fetch: PublicSearch login failed or was skipped — quickSearch lookups will likely fail")
        all_for_doc_fetch = new_records + prev_records
        all_for_doc_fetch = fetch_doc_details(all_for_doc_fetch, doc_driver)
        new_records = [r for r in all_for_doc_fetch if r.get("is_new")]
    except Exception as e:
        log.warning(f"Doc fetch driver error: {e}")
    finally:
        if doc_driver:
            try:
                doc_driver.quit()
            except Exception:
                pass

    # ── Step 2: county's official foreclosure layer (every run) ──────────────
    # Was Sundays only; it is the source that still works when the clerk site
    # blocks us, so new county postings should land the same day.
    arcgis_records = fetch_arcgis_backfill(known_docs)
    log.info(f"ArcGIS backfill added {len(arcgis_records)} records")

    # ── Step 2b: county tax-sale layer (every run; ~20 records) ──────────────
    tax_records = []
    try:
        tax_records = fetch_tax_sales(known_docs)
    except Exception as e:
        log.warning(f"Tax-sale layer error (non-fatal): {e}")

    # ── Step 3: Code Enforcement — the City's 311 data blocks GH Actions, so the user's PC
    # builds data/ce_leads.json (scraper/ce_local.py) and this step just reads it.
    ce_records = []
    try:
        ce_records = load_ce_leads(prev_records)
    except Exception as e:
        log.warning(f"CE leads step error (non-fatal): {e}")

    # ── Step 4: Merge ─────────────────────────────────────────────────────────
    for r in prev_records:
        r["is_new"] = False

    prev_by_doc = {r["doc_number"]: r for r in prev_records if r.get("doc_number")}

    VBP_CE_FIELDS = [
        "stacked", "ce_violations", "ce_viol_types", "ce_count",
        "ce_cat_label", "ce_status", "opened_date", "ce_case_id",
    ]

    TENURE_FIELDS = ["sale_date_arcgis", "tenure_years", "tenure_score_bonus",
                     "prop_id", "deed_date", "last_sale_amt",
                     "appr_history", "appr_trend"]  # v28.35

    seen = {}
    for r in new_records + arcgis_records + tax_records + lp_records + ce_records + prev_records:
        doc = r.get("doc_number", "")
        if not doc:
            continue
        if doc not in seen:
            seen[doc] = r

    vbp_ce_preserved = 0
    tenure_preserved = 0
    for doc, r in seen.items():
        if doc in prev_by_doc:
            prev = prev_by_doc[doc]
            if r.get("type") == "VBP":
                for field in VBP_CE_FIELDS:
                    if prev.get(field) and not r.get(field):
                        r[field] = prev[field]
                        vbp_ce_preserved += 1
            for field in TENURE_FIELDS:
                if prev.get(field) is not None and prev.get(field) != "" and not r.get(field):
                    r[field] = prev[field]
                    tenure_preserved += 1

    if vbp_ce_preserved:
        log.info(f"Preserved {vbp_ce_preserved} VBP CE field values from prev_records")
    if tenure_preserved:
        log.info(f"Preserved {tenure_preserved} tenure field values from prev_records")

    records = list(seen.values())
    log.info(f"After dedup: {len(records)} total records")

    # ── Step 5: 90-day filter ─────────────────────────────────────────────────
    before  = len(records)
    records = [r for r in records if should_keep(r)]
    log.info(f"After filter: {len(records)} kept, {before - len(records)} dropped")

    # ── Step 6: Owner enrichment ──────────────────────────────────────────────
    records = enrich_owners(records)

    # Code-enforcement leads whose owner of record is a government body are not seller leads.
    _before_ce = len(records)
    records = [r for r in records
               if not (r.get("type") == "CE" and GOV_OWNER_RE.search((r.get("owner") or "").upper()))]
    if len(records) != _before_ce:
        log.info(f"Dropped {_before_ce - len(records)} CE leads owned by government entities")

    # 2026-11-08: tax-sale records whose owner of record is a government/taxing
    # entity (property already struck off) are not seller leads -- drop them.
    _seen_tax, _dedup = {}, []
    for r in records:
        if r.get("source") == "arcgis_tax":
            k = (str(r.get("tax_cause_no") or r.get("doc_number")).upper(),
                 (r.get("address") or "").strip().upper())
            if k in _seen_tax:
                prev = _seen_tax[k]
                if prev.get("is_new") and not r.get("is_new"):
                    _dedup[_dedup.index(prev)] = r
                    _seen_tax[k] = r
                continue
            _seen_tax[k] = r
        _dedup.append(r)
    if len(_dedup) != len(records):
        log.info(f"Removed {len(records) - len(_dedup)} duplicate tax-sale parcels")
    records = _dedup
    _before_tax = len(records)
    records = [r for r in records if not (r.get("source") == "arcgis_tax"
               and (GOV_OWNER_RE.search((r.get("owner") or "").upper())
                    or _tax_key(r.get("tax_cause_no") or r.get("doc_number"), r.get("address")) in TAX_CANCELLED_KEYS))]
    if _before_tax != len(records):
        log.info(f"Dropped {_before_tax - len(records)} government-owned tax-sale records")

    # ── Step 6a: APPT owner-name reverse lookup (no address on the filing at all)
    records = enrich_appt_by_owner_name(records)

    # ── Step 6b: BCAD deed history + ARV (backfill-eligible: prop_id, no deed_date)
    bcad_driver = None
    try:
        # v28.32: removed is_new check — backfills ALL leads with prop_id and no deed_date
        needs_deed = [r for r in records if r.get("prop_id") and not r.get("deed_date")]
        if needs_deed:
            bcad_driver = get_driver()
            records = fetch_deed_and_arv(records, bcad_driver)
        else:
            log.info("BCAD deed+ARV: no leads with prop_id missing deed_date — skipping")
    except Exception as e:
        log.warning(f"BCAD deed+ARV driver error: {e}")
    finally:
        if bcad_driver:
            try:
                bcad_driver.quit()
            except Exception:
                pass

    # ── Step 6c: ARV via HomeHarvest (free, Realtor.com, no Selenium needed) ──
    try:
        records = fetch_arv_homeharvest(records)
    except Exception as e:
        log.warning(f"ARV (HomeHarvest) error: {e}")

    # ── Step 6d: on-market status refresh for leads already checked once ──
    try:
        records = refresh_on_market_status(records)
    except Exception as e:
        log.warning(f"On-market refresh error: {e}")

    # ── Step 7: Duplicate detection ───────────────────────────────────────────
    records = detect_duplicates(records)
    records = link_appt_to_nof(records)

    # ── Step 8: Flag + score ──────────────────────────────────────────────────
    for r in records:
        existing_stacked = r.get("stacked", False)
        r["flags"] = []
        if r["type"] == "TAX":                    r["flags"].append("TAX FORE")
        if r["type"] == "CE":                     r["flags"].append("CODE ENFORCE")
        if r["type"] == "VBP" and existing_stacked: r["flags"].append("STACKED")
        if r.get("absentee"):                     r["flags"].append("ABSENTEE")
        if r.get("duplicate"):                    r["flags"].append("DUPLICATE")
        if r.get("is_new"):                       r["flags"].append("NEW")
        if not r.get("owner"):                    r["flags"].append("NO OWNER")
        if r.get("sale_date"):                    r["flags"].append("HAS SALE DATE")
        d = days_until_sale(r.get("sale_date", ""))
        if d is not None and d <= 30:             r["flags"].append("AUCTION SOON")
        if d is not None and d <= 14:             r["flags"].append("URGENT")
        if r.get("source") == "code_enforcement":
            cat = r.get("ce_category", "")
            if r.get("ce_status", "").upper() == "OPEN":
                r["flags"].append("OPEN VIOLATION")
            if cat in CE_DANGEROUS:               r["flags"].append("DANGEROUS PREMISES")
            if cat in CE_ABSENTEE:               r["flags"].append("ABSENTEE PROP")
            if cat in CE_VACANT:                  r["flags"].append("VACANT STRUCT")
            if cat in CE_MIN_HOUS:                r["flags"].append("MIN HOUSING")
        if (r.get("tenure_years") or 0) >= 10:   r["flags"].append("LONG HELD")
        if r.get("appt_converted"):              r["flags"].append("CONVERTED TO NOF")
        if r.get("appt_stale"):                  r["flags"].append("LIKELY RESOLVED")
        r["stacked"]           = existing_stacked
        r["score"]             = score_record(r)
        r["days_until_sale"]   = d

    def sort_key(r):
        d = r.get("days_until_sale")
        u = 0 if (d is not None and d <= 14) else (1 if (d is not None and d <= 30) else 2)
        return (u, -r["score"], d if d is not None else 9999)

    records.sort(key=sort_key)

    # ── Step 9: Summary ───────────────────────────────────────────────────────
    named       = sum(1 for r in records if r.get("owner"))
    absentee    = sum(1 for r in records if r.get("absentee"))
    new_ct      = sum(1 for r in records if r.get("is_new"))
    urgent      = sum(1 for r in records if "URGENT"       in r.get("flags", []))
    soon        = sum(1 for r in records if "AUCTION SOON" in r.get("flags", []))
    has_date    = sum(1 for r in records if r.get("sale_date"))
    enriched    = sum(1 for r in records if r.get("loan_amount"))
    stacked     = sum(1 for r in records if r.get("stacked"))
    long_held   = sum(1 for r in records if "LONG HELD"    in r.get("flags", []))
    with_tenure = sum(1 for r in records if r.get("tenure_years") is not None)
    with_deed   = sum(1 for r in records if r.get("deed_date"))
    with_arv    = sum(1 for r in records if r.get("last_sale_amt"))
    with_trend  = sum(1 for r in records if r.get("appr_trend"))
    with_propid = sum(1 for r in records if r.get("prop_id"))

    log.info(f"Final: {len(records)} total | {named} named | {absentee} absentee")
    log.info(f"       {new_ct} new | {has_date} with sale date | "
             f"{soon} auction <=30d | {urgent} URGENT <=14d")
    log.info(f"       VBP stacked: {stacked} confirmed VBP+CE leads")
    log.info(f"       Mortgage intel: {enriched} leads with loan_amount populated")
    log.info(f"       Tenure: {with_tenure} with tenure | {long_held} LONG HELD (10+ yr) | {with_deed} deed dates")
    log.info(f"       BCAD: {with_propid} with prop_id | {with_trend} with appr trend | {with_deed} deed dates")

    # ── Step 10: Save ─────────────────────────────────────────────────────────
    # _source_url is only needed during this run's doc-page click-through —
    # strip it so it doesn't bloat records.json or leak into the dashboard.
    for r in records:
        r.pop("_source_url", None)
    records = [r for r in records if r.get("doc_number") not in KNOWN_BAD_DOC_NUMBERS]

    with open("data/records.json", "w", encoding="utf-8") as f:
        json.dump(records, f, indent=2)
    build_dashboard(records)
    log.info("Done.")
