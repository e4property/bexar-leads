"""
Bexar County Appointment of Substitute Trustee Scraper
Scrapes 'APPOINTMENT' doc type from bexar.tx.publicsearch.us RP department.

Appointment of Substitute Trustee filings occur 2-4 weeks BEFORE the
Notice of Foreclosure (NOF) hits the FC department — giving early access
to distressed homeowners before competitors see them.

Records are treated identically to NOF leads:
- Same GHL tags (bexar_lead, bexar-contacted)
- Same Initial Outreach SMS workflow
- Same owner enrichment via ArcGIS
- Type: APPT

v1.1 fix:
  - Filter out lender/servicer/trustee entities from name extraction.

v1.2 (Phase 1 ArcGIS enrichment):
  - After PublicSearch scrape, run ArcGIS 5-strategy owner/address lookup
    on every APPT record that is missing address OR owner.
  - Pulls: owner, address (Situs), zip, absentee flag, appraised_value,
    annual_taxes, prop_id, tenure_years, tenure_score_bonus.
  - Uses owner name from PublicSearch as the search key when address missing.
  - Self-contained — does NOT touch main fetch.py.
"""

import logging
import re
import time
import urllib.parse
import urllib.request
import json
from datetime import datetime, timezone, timedelta

log = logging.getLogger(__name__)

PUBLICSEARCH_BASE = "https://bexar.tx.publicsearch.us"
PARCELS_URL       = "https://maps.bexar.org/arcgis/rest/services/Parcels/MapServer/0"

# ── Entity filter ─────────────────────────────────────────────────────────────
ENTITY_KEYWORDS = [
    "LLC", "LLP", "L.L.C", "L.L.P", "LP", "FSB", "INC", "CORP", "CORPORATION",
    "LOAN SERVICING", "LOAN SERV", "MORTGAGE", "BANK", "N.A.", "NA",
    "TRUST", "TRUSTEE", "SERVICES", "SERVICING", "FINANCIAL", "FINANCE",
    "AUCTION.COM", "AUCTION COM", "BARRETT DAFFIN", "FRAPPIER",
    "TURNER", "ENGEL", "ASSOCIATION", "FEDERAL", "SAVINGS", "SOCIETY",
    "HOLDINGS", "CAPITAL", "FUNDING", "FUND", "PARTNERS", "GROUP",
    "COMPANY", "CO", "ATTORNEY", "LAW FIRM", "LAW OFFICE", "INSTITUTE",
    "CREDIT UNION",
    "SUBSTITUTE TRUSTEE", "DEPARTMENT", "AGENCY", "SYSTEMS",
    "FREDDIE MAC", "FANNIE MAE", "HUD", "VA LOAN", "USDA",
]

def is_entity_name(name):
    # 2026-09-11: switched from plain substring (kw in upper) to \b-bounded
    # regex -- the old version needed manual space-padding (" NA ", " CO ")
    # to avoid matching inside real words, which is exactly what let short
    # additions like bare "LP"/"NA"/"CO" get left unpadded and risky. Word
    # boundaries make that padding unnecessary and safe for all keywords.
    if not name:
        return True
    upper = name.upper()
    return any(re.search(r"\b" + re.escape(kw) + r"\b", upper) for kw in ENTITY_KEYWORDS)


def _looks_like_personal_name(name):
    # 2026-09-13: is_entity_name() alone isn't enough -- confirmed live,
    # the Parties-table owner-correction block below pulled clear garbage
    # for filings with no real personal co-grantor: "Public" (a truncated
    # fragment of "PUBLIC STORAGE INC" that doesn't contain any of its own
    # keywords), a full street address ("1227 Tweed Willow, San Antonio,
    # Texas, 78258"), and a legal-description snippet ("Subdivision - Name:
    # Las Brisas Office Lot: 231 Reference - 9501/214") all got accepted as
    # if they were homeowner names. A real name in this dataset is always
    # 2+ words, has no digits, and has no comma/colon (addresses and legal
    # descriptions always do) -- reject anything that doesn't look like one
    # rather than accept a best-effort guess.
    if not name:
        return False
    if any(ch.isdigit() for ch in name):
        return False
    if "," in name or ":" in name:
        return False
    words = name.split()
    if len(words) < 2 or len(name) > 45:
        return False
    return True


# ── Address sanity check ────────────────────────────────────────────────────
# 2026-08-07 fix: the old address_raw regex only checked "starts with digits
# then a letter" -- page footer/copyright text like "2026 Bexar County...
# Texas. All Rights Reserved." trivially matches that (the year reads as a
# street number) and was slipping through as a real address. Require an
# actual street-suffix word and reject known non-address boilerplate.
STREET_SUFFIXES = {
    "ST","AVE","DR","RD","LN","CT","CIR","BLVD","WAY","PL","TRL","PKWY",
    "HWY","LOOP","PASS","CV","PT","HLS","TRAIL","GROVE","RIDGE","CREEK",
    "LAKE","PARK","GLEN","RUN","XING","STREET","AVENUE","DRIVE","ROAD",
    "LANE","COURT","CIRCLE","BOULEVARD","PLACE","TERRACE","TER","WALK",
    "ROW","BND","BEND","VW","VIEW","CV","COVE","MNR","MANOR","SQ","SQUARE",
}
GARBAGE_ADDRESS_KEYWORDS = [
    "RIGHTS RESERVE", "COPYRIGHT", "ALL RIGHTS", "BEXAR COUNTY,",
    "CLERK OF", "GOVOS", "ACCESSIBILITY",
]

def _looks_like_address(s):
    if not s:
        return False
    upper = s.upper()
    if any(kw in upper for kw in GARBAGE_ADDRESS_KEYWORDS):
        return False
    words = re.split(r"[\s,]+", upper)
    return any(w.rstrip(".") in STREET_SUFFIXES for w in words)


# ── ArcGIS helpers (self-contained, no dependency on fetch.py) ────────────────

def _fetch_json(url, timeout=20):
    try:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": "BexarApptScraper/1.2", "Accept": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", errors="replace"))
    except Exception as e:
        log.debug(f"_fetch_json error: {e}")
        return {}

def _arcgis_query(where, fields="*", limit=200):
    """Query the Bexar County parcels ArcGIS layer."""
    all_features = []
    offset = 0
    while True:
        params = urllib.parse.urlencode({
            "where":             where,
            "outFields":         fields,
            "returnGeometry":    "false",
            "resultOffset":      offset,
            "resultRecordCount": limit,
            "f":                 "json",
        })
        data = _fetch_json(f"{PARCELS_URL}/query?{params}")
        if not data or "error" in data:
            break
        batch = data.get("features", [])
        all_features.extend(batch)
        if not data.get("exceededTransferLimit", False) or len(batch) < limit:
            break
        offset += len(batch)
    return all_features

def _get_attr(attrs, *keys, default=""):
    for k in keys:
        v = attrs.get(k)
        if v is not None and str(v).strip() not in ("", "None", "null", "<Null>", "NULL"):
            return str(v).strip()
    return default

# Known ArcGIS field aliases
OWNER_FIELDS  = ["Owner", "OWNER", "OwnerName", "owner_name"]
SITUS_FIELDS  = ["Situs", "SITUS", "SitusAddress", "situs_address"]
ADDR_FIELDS   = ["AddrLn1", "ADDRLN1", "MailAddr1", "mail_addr1"]
CITY_FIELDS   = ["AddrCity", "ADDRCITY", "MailCity", "mail_city"]
ZIP_FIELDS    = ["Zip", "ZIP", "ZipCode", "zip_code", "PostalCode"]
APPR_FIELDS   = ["TotVal", "TOTVAL", "AppraisedValue", "appraised_value", "Tot_Val"]
TAX_FIELDS    = ["TaxAmt", "TAXAMT", "AnnualTax", "tax_amt"]
PROPID_FIELDS = ["PropID", "PROPID", "prop_id", "PropertyID"]
LAND_FIELDS   = ["LandVal", "LANDVAL", "land_val"]
IMPR_FIELDS   = ["ImprVal", "IMPRVAL", "impr_val"]

def _normalize(s):
    return " ".join(str(s).upper().split())

def _parse_address_num(address):
    """Extract street number from address string."""
    m = re.match(r"^(\d+)\s+", address.strip())
    return m.group(1) if m else ""

def _parse_address_words(address):
    """Extract street name words (no number, no suffix)."""
    clean = re.sub(r"^\d+\s*", "", address.strip().upper())
    words = [w for w in re.split(r"\s+", clean) if w and len(w) >= 2]
    return words

def _match_features(features, num, required_word=None):
    """
    Find the best ArcGIS parcel match from a feature list.
    Tries to match the street number and optionally a required word in the situs.
    """
    for feat in features:
        a = feat.get("attributes", {})
        situs = _get_attr(a, *SITUS_FIELDS)
        owner = _get_attr(a, *OWNER_FIELDS)
        if not situs or not owner:
            continue
        situs_norm = _normalize(situs)
        if not situs_norm.startswith(num + " "):
            continue
        if required_word and required_word not in situs_norm:
            continue
        addr1   = _get_attr(a, *ADDR_FIELDS)
        city    = _get_attr(a, *CITY_FIELDS)
        zipcode = _get_attr(a, *ZIP_FIELDS)
        mail_addr = f"{addr1} {city} {zipcode}".strip() if addr1 else ""
        absentee = bool(mail_addr) and not _normalize(mail_addr).startswith(num + " ")
        return {
            "owner":              owner.upper(),
            "address":            situs.upper(),
            "mail_addr":          mail_addr,
            "absentee":           absentee,
            "appraised_value":    _get_attr(a, *APPR_FIELDS),
            "annual_taxes":       _get_attr(a, *TAX_FIELDS),
            "land_value":         _get_attr(a, *LAND_FIELDS),
            "improvement_value":  _get_attr(a, *IMPR_FIELDS),
            "prop_id":            _get_attr(a, *PROPID_FIELDS),
            "zip":                zipcode,
        }
    return None

def _lookup_by_address(address, zipcode=""):
    """
    5-strategy ArcGIS address lookup — same as main scraper.
    Returns enrichment dict or None.
    """
    if not address:
        return None
    num   = _parse_address_num(address)
    words = _parse_address_words(address)
    first = words[0] if words else ""
    if not num:
        return None

    # Strategy 1: two street words
    if len(words) >= 2:
        r = _match_features(
            _arcgis_query(f"Situs LIKE '{num} {words[0]} {words[1]}%'", limit=50),
            num, first)
        if r: r["method"] = "s1_two_word"; return r

    # Strategy 2: first word
    if first and len(first) >= 3:
        r = _match_features(
            _arcgis_query(f"Situs LIKE '{num} {first}%'", limit=100),
            num, first)
        if r: r["method"] = "s2_first_word"; return r

    # Strategy 3: number only
    r = _match_features(
        _arcgis_query(f"Situs LIKE '{num} %'", limit=200),
        num, None)
    if r: r["method"] = "s3_num_only"; return r

    # Strategy 4: zip scan
    if zipcode and len(zipcode) >= 5:
        r = _match_features(
            _arcgis_query(f"Zip = '{zipcode[:5]}'", limit=1000),
            num, None)
        if r: r["method"] = "s4_zip_scan"; return r

    # Strategy 5: alternate words
    for word in words[1:]:
        if len(word) < 4:
            continue
        r = _match_features(
            _arcgis_query(f"Situs LIKE '{num} %{word}%'", limit=100),
            num, word)
        if r: r["method"] = "s5_alt_word"; return r

    return None

def _lookup_by_owner_name(owner_name):
    """
    Owner name lookup — used when we have a name from PublicSearch
    but no address yet. Searches ArcGIS Owner field.
    Returns enrichment dict or None.
    """
    if not owner_name or is_entity_name(owner_name):
        return None
    # Use last name (first word usually) for a LIKE query
    parts = owner_name.strip().upper().split()
    if not parts:
        return None
    last = parts[0]  # PublicSearch name format is usually LASTNAME FIRSTNAME
    if len(last) < 3:
        return None
    features = _arcgis_query(f"Owner LIKE '{last}%'", limit=100)
    # Find feature where full name matches reasonably
    name_norm = _normalize(owner_name)
    for feat in features:
        a = feat.get("attributes", {})
        arc_owner = _normalize(_get_attr(a, *OWNER_FIELDS))
        if not arc_owner:
            continue
        # Check if the last name matches and at least one other word
        arc_parts = arc_owner.split()
        matches = sum(1 for p in parts if p in arc_parts)
        if matches >= min(2, len(parts)):
            situs   = _get_attr(a, *SITUS_FIELDS)
            addr1   = _get_attr(a, *ADDR_FIELDS)
            city    = _get_attr(a, *CITY_FIELDS)
            zipcode = _get_attr(a, *ZIP_FIELDS)
            mail_addr = f"{addr1} {city} {zipcode}".strip() if addr1 else ""
            # Parse address from situs
            situs_clean = situs.upper() if situs else ""
            num = _parse_address_num(situs_clean)
            absentee = bool(mail_addr) and bool(num) and not _normalize(mail_addr).startswith(num + " ")
            return {
                "owner":             arc_owner,
                "address":           situs_clean,
                "mail_addr":         mail_addr,
                "absentee":          absentee,
                "appraised_value":   _get_attr(a, *APPR_FIELDS),
                "annual_taxes":      _get_attr(a, *TAX_FIELDS),
                "land_value":        _get_attr(a, *LAND_FIELDS),
                "improvement_value": _get_attr(a, *IMPR_FIELDS),
                "prop_id":           _get_attr(a, *PROPID_FIELDS),
                "zip":               zipcode,
                "method":            "owner_name_lookup",
            }
    return None

def _tenure_bonus(yrs):
    if yrs is None: return 0
    if yrs >= 15:   return 15
    if yrs >= 10:   return 10
    if yrs >= 5:    return 5
    return 0

def score_appt_record(rec):
    """
    Was a flat 7 (8 if absentee) regardless of data quality — no signal
    beyond "this is an APPT lead". Now factors in the same kind of
    multi-signal weighting fetch.py uses for NOF/TAX: confirmed
    address/owner (enrichment actually landed, not just a scraped row),
    absentee, and appraised value tier as a rough equity/property-value
    proxy (no tenure/deed_date source available for APPT — see CLAUDE.md).
    """
    s = 5  # base: filed = real pre-foreclosure signal
    if rec.get("address"):
        s += 2
    if rec.get("owner") and not is_entity_name(rec.get("owner", "")):
        s += 2
    if rec.get("absentee"):
        s += 1
    try:
        appr = float(str(rec.get("appraised_value", "")).replace(",", "").replace("$", "") or 0)
    except ValueError:
        appr = 0
    if appr >= 300000:
        s += 1
    return min(s, 10)

def arcgis_enrich_appt_records(records):
    """
    Phase 1 ArcGIS enrichment for APPT records.
    Runs on any record missing address OR missing owner.
    Two-pass:
      Pass 1: address-based lookup (most reliable, ~80% hit rate)
      Pass 2: owner-name-based lookup for records still missing address
    """
    needs_enrich = [
        r for r in records
        if r.get("type") == "APPT"
        and (not r.get("address") or not r.get("owner") or not r.get("appraised_value"))
    ]

    if not needs_enrich:
        log.info("APPT ArcGIS enrich: all records already have address+owner — skipping")
        return records

    log.info(f"APPT ArcGIS enrich: {len(needs_enrich)} records to enrich")
    filled_addr = 0
    filled_owner = 0
    filled_appr = 0

    for i, rec in enumerate(needs_enrich):
        address = rec.get("address", "").strip()
        owner   = rec.get("owner", "").strip()
        zipcode = rec.get("zip", "").strip()
        result  = None

        # Pass 1: address lookup
        if address and len(address) > 5:
            result = _lookup_by_address(address, zipcode)
            if result:
                log.info(f"  [{i+1}/{len(needs_enrich)}] addr hit [{result.get('method','')}]: "
                         f"{address} → {result.get('owner','—')} appr={result.get('appraised_value','—')}")

        # Pass 2: owner name lookup (if no address or address lookup failed)
        if not result and owner and not is_entity_name(owner):
            result = _lookup_by_owner_name(owner)
            if result:
                log.info(f"  [{i+1}/{len(needs_enrich)}] owner hit [{result.get('method','')}]: "
                         f"{owner} → addr={result.get('address','—')} appr={result.get('appraised_value','—')}")

        if not result:
            log.info(f"  [{i+1}/{len(needs_enrich)}] MISS: addr='{address}' owner='{owner}'")
            time.sleep(0.15)
            continue

        # Apply enrichment — only fill missing/empty fields
        if not rec.get("address") and result.get("address"):
            rec["address"] = result["address"]
            filled_addr += 1

        if not rec.get("owner") and result.get("owner"):
            rec["owner"] = result["owner"].title()
            filled_owner += 1

        if not rec.get("zip") and result.get("zip"):
            rec["zip"] = result["zip"]

        if not rec.get("mail_addr"):
            rec["mail_addr"] = result.get("mail_addr", "")

        if not rec.get("absentee"):
            rec["absentee"] = result.get("absentee", False)

        if not rec.get("appraised_value") and result.get("appraised_value"):
            rec["appraised_value"] = result["appraised_value"]
            filled_appr += 1

        if not rec.get("annual_taxes"):
            rec["annual_taxes"] = result.get("annual_taxes", "")

        if not rec.get("prop_id") and result.get("prop_id"):
            rec["prop_id"] = result["prop_id"]

        rec["score"] = score_appt_record(rec)

        time.sleep(0.2)

    log.info(f"APPT ArcGIS enrich complete: "
             f"{filled_addr} addresses filled | "
             f"{filled_owner} owners filled | "
             f"{filled_appr} appraised values filled")
    return records


def _goto_doc_by_click(driver, source_url, doc_number, timeout=20):
    """
    PublicSearch's results table is a pure React SPA with no href/data-id
    in the row HTML — the internal doc ID only exists in JS state and
    appears in the URL after a client-side route change from a row click.
    Same fix as fetch.py's goto_doc_by_click (v1.3 — ps_doc_id href
    scraping never worked here either). Reload the results page the row
    came from, find the row by its visible doc number, click it, wait for
    the route to land on /doc/<id>. Leaves the driver on the doc page on
    success. Self-contained per this module's design (no import from
    fetch.py).
    """
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC

    if not source_url or not doc_number:
        return False
    try:
        driver.set_page_load_timeout(timeout)
        driver.get(source_url)
        WebDriverWait(driver, timeout).until(
            EC.presence_of_element_located((By.CSS_SELECTOR, "table tr td"))
        )
        time.sleep(1)

        row_xpath = f"//tr[.//*[normalize-space(text())='{doc_number}']]"
        row = WebDriverWait(driver, timeout).until(
            EC.presence_of_element_located((By.XPATH, row_xpath))
        )
        clickable = row.find_element(By.CSS_SELECTOR, "td.col-3")
        driver.execute_script("arguments[0].scrollIntoView({block:'center'});", clickable)
        clickable.click()

        WebDriverWait(driver, timeout).until(EC.url_contains("/doc/"))
        time.sleep(1.5)
        return True
    except Exception as e:
        log.debug(f"  click-fallback failed for doc {doc_number}: {e}")
        return False


# ── Main scraper (v1.3 — click-through detail fetch replaces broken href) ─────

def scrape_appointments(known_docs, get_driver_fn, run_timestamp, days_back=30,
                         stop_on_partial_page=True, page_timeout=30,
                         retry_sleep=5, max_page_retries=3, post_burst_cooldown=0,
                         date_start=None, date_end=None):
    """
    Scrape Appointment of Substitute Trustee filings from PublicSearch RP dept.
    v1.2: adds ArcGIS enrichment pass after PublicSearch scrape.

    days_back: how far back the recordedDateRange window reaches (default
    30, matching the daily run's own rolling window). Widened by
    backfill_appt_owners.py to re-reach older doc numbers that are
    already in known_docs for every OTHER purpose but need to be
    re-processed for one specific fix -- pass a known_docs set that
    excludes just the target doc numbers to make scrape_appointments()
    treat them as new again within the wider window, without touching
    every other still-correctly-known record it also walks past in the
    same widened date range.

    stop_on_partial_page: the "fewer than 50 NEW records on this page
    means we've reached the end of results" heuristic below only holds
    when nearly every row on a page is normally new, which is true for
    the daily 30-day window this function was written for but false for
    a backfill's widened window -- there, most rows on every page are
    already-known (non-target) records, so a page with (say) 23 targets
    out of a full 50 raw rows falsely reads as "the last page" and the
    whole crawl stops after page one. Confirmed live 2026-09-12: exactly
    this happened, 23/63 backfill targets resolved (all on page one)
    before the crawl silently quit. Default True preserves the daily
    job's existing behavior unchanged; the backfill passes False so it
    only stops on a genuinely empty page or two, not a partially-new one.

    date_start/date_end: explicit YYYYMMDD strings overriding days_back's
    computed window entirely, when either is given. offset=50 on this
    search consistently times out no matter how generous the timeout/
    retry/cooldown settings get -- confirmed live 2026-09-12/13 across
    three separate runs (45s timeout, 25s backoff, 6 retries included),
    always exactly at offset=50, reading as a genuine backend limit on
    this specific broad-window query rather than transient flakiness.
    The backfill instead runs several narrow date windows in sequence,
    each with few enough total results to never need to page past
    offset=0 at all -- the same page size the daily job almost always
    stays within, which is presumably why this was never caught before.
    """
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC

    new_records = []
    driver = None
    if date_start or date_end:
        cutoff = date_start or "18000101"
        today_str = date_end or datetime.now(timezone.utc).strftime("%Y%m%d")
    else:
        today = datetime.now(timezone.utc)
        cutoff = (today - timedelta(days=days_back)).strftime("%Y%m%d")
        today_str = today.strftime("%Y%m%d")

    try:
        driver = get_driver_fn()
        offset = 0
        consecutive_empty = 0

        while True:
            log.info(f"Appointment offset={offset}")

            # 2026-10-01: same root cause and fix confirmed live on
            # bexar-leads' own FC scraper (and 5 other county scrapers)
            # tonight -- a second-or-later hard navigation (driver.get) in
            # one session gets served a genuine "No Results Found" decoy
            # page on this PublicSearch platform. Page 1 (offset=0) keeps
            # direct navigation; page 2+ clicks the pagination button on
            # the already-loaded page instead.
            if offset == 0:
                url = (
                    f"{PUBLICSEARCH_BASE}/results"
                    f"?department=RP"
                    f"&keywordSearch=false"
                    f"&limit=50"
                    f"&offset={offset}"
                    f"&recordedDateRange={cutoff}%2C{today_str}"
                    f"&searchOcrText=false"
                    f"&searchType=quickSearch"
                    f"&searchValue=appointment"
                    f"&sort=desc"
                    f"&sortBy=recordedDate"
                )
            try:
                if offset == 0:
                    driver.get(url)
                else:
                    try:
                        next_btn = driver.find_element(By.CSS_SELECTOR, "button[aria-label='next page']")
                        driver.execute_script("arguments[0].scrollIntoView({block:'center'});", next_btn)
                        next_btn.click()
                    except Exception as click_e:
                        log.info(f"  Next-page click failed/absent: {click_e} — treating as end of results")
                        break
                WebDriverWait(driver, page_timeout).until(
                    EC.presence_of_element_located(
                        (By.CSS_SELECTOR, "table tr td, .no-results, [class*='no-result']")
                    )
                )
                time.sleep(2)
            except Exception as e:
                # 2026-09-12: backfill_appt_owners.py hit this exact block 3x
                # in a row on offset=50, on TWO separate live runs, always
                # right after a long burst of ~16-23 rapid detail-page visits
                # on the prior page -- reads as a rate-limit window, not
                # random flakiness, and the default 5s retry_sleep never
                # gave it room to clear. page_timeout/retry_sleep/
                # max_page_retries default to the daily job's original
                # values (30/5/3) so its normal, much-less-bursty usage is
                # unaffected; the backfill passes larger values instead.
                log.warning(f"Appointment timeout offset={offset}: {e}")
                title = (driver.title or "").lower()
                if "attention required" in title or "just a moment" in title:
                    log.warning(f"BLOCKED by clerk site ('{driver.title}') — stopping, not retrying")
                    print("::warning::Clerk site blocked the appointment scraper", flush=True)
                    break
                consecutive_empty += 1
                if consecutive_empty >= max_page_retries:
                    log.info(f"{max_page_retries} consecutive timeouts — stopping appointment scrape")
                    break
                time.sleep(retry_sleep)
                continue

            src = driver.page_source

            m = re.search(r"(\d[\d,]*)\s*of\s*(\d[\d,]*)\s*results?", src, re.IGNORECASE)
            if m:
                log.info(f"Appointment results: {m.group(0)}")

            # 2026-08-28: `"no results" in src.lower()` is a substring match
            # against the ENTIRE raw page source, not a scoped element check
            # -- confirmed the identical bug live in fetch.py's own FC-dept
            # scraper, silently dropping real leads while reporting success.
            # Only trust "no results" if there's truly no data row AND a
            # genuine No-Results heading is present.
            rows_check = re.findall(r"<tr[^>]*>(.*?)</tr>", src, re.DOTALL | re.IGNORECASE)
            data_rows_present = any(
                not re.search(r"<th|thead|DOC.TYPE|RECORDED|GRANTOR|GRANTEE|LEGAL.DESC", row, re.IGNORECASE)
                for row in rows_check
            )
            if not data_rows_present:
                if driver.find_elements(By.XPATH, "//h1[contains(text(),'No Results')]"):
                    log.info(f"Appointment offset={offset} | no results — stopping")
                    break
                time.sleep(3)
                src = driver.page_source

            page_records = []

            rows = re.findall(r"<tr[^>]*>(.*?)</tr>", src, re.DOTALL | re.IGNORECASE)
            for row in rows:
                if re.search(r"<th|thead|DOC.TYPE|RECORDED|GRANTOR|GRANTEE|LEGAL.DESC", row, re.IGNORECASE):
                    continue

                cells = re.findall(r"<td[^>]*>(.*?)</td>", row, re.DOTALL)
                cells = [re.sub(r"<[^>]+>", "", c).strip() for c in cells if c.strip()]

                if len(cells) < 3:
                    continue

                doc_num = next(
                    (c for c in cells if re.match(r"^\d{9,12}$", c.strip())), "")
                if not doc_num or doc_num in known_docs:
                    continue

                # NOTE: ps_doc_id via href scraping doesn't work — PublicSearch's
                # results table is a React SPA with no href in row HTML (same
                # issue found/fixed for NOF loan_amount in fetch.py). Kept here
                # at "" for schema compat; _source_url below is what the
                # click-through detail fetch actually uses.
                ps_doc_id = ""

                dates = [c for c in cells if re.match(r"^\d{1,2}/\d{1,2}/\d{4}$", c.strip())]
                recorded_date = dates[0] if dates else ""

                name_candidates = [
                    c for c in cells
                    if len(c) > 4
                    and c not in dates
                    and not re.match(r"^\d{9,12}$", c)
                    and not re.match(r"^\d{1,2}/\d{1,2}/\d{4}$", c)
                    and re.search(r"[A-Za-z]{2,}", c)
                    and "N/A" not in c.upper()
                    and "APPOINTMENT" not in c.upper()
                ]

                grantor = ""
                for cand in name_candidates:
                    if not is_entity_name(cand) and _looks_like_personal_name(cand):
                        grantor = cand
                        break
                used_fallback_entity = False
                if not grantor and name_candidates:
                    grantor = name_candidates[0]
                    used_fallback_entity = True

                address_raw = next(
                    (c for c in cells
                     if re.match(r"^\d+\s+[A-Z]", c.upper())
                     and len(c) > 8
                     and "N/A" not in c.upper()
                     and _looks_like_address(c)), "")

                month, year = "", ""
                if recorded_date:
                    parts = recorded_date.split("/")
                    if len(parts) == 3:
                        month, year = parts[0], parts[2]

                address = ""
                city    = ""
                zip_code = ""
                if address_raw:
                    if "," in address_raw:
                        addr_parts = [p.strip() for p in address_raw.split(",")]
                        address = addr_parts[0].upper()
                        if len(addr_parts) >= 2:
                            city_state = addr_parts[1].strip().upper()
                            zip_m = re.search(r"\b(\d{5})\b", city_state)
                            if zip_m:
                                zip_code = zip_m.group(1)
                            city_clean = re.sub(r"\b(TX|TEXAS)\b", "", city_state).strip()
                            city_clean = re.sub(r"\d{5}", "", city_clean).strip().rstrip(",").strip()
                            city = city_clean
                    else:
                        address = address_raw.upper()

                rec = {
                    "doc_number":      doc_num,
                    "ps_doc_id":       ps_doc_id,
                    "_source_url":     url,
                    "type":            "APPT",
                    "source":          "publicsearch",
                    "county":          "bexar",
                    "owner":           grantor.title() if grantor else "",
                    "owner_unverified": used_fallback_entity,
                    "address":         address,
                    "city":            city or "SAN ANTONIO",
                    "zip":             zip_code,
                    "date_filed":      f"{month}/{year}".strip("/"),
                    "month":           month,
                    "year":            year,
                    "sale_date":       "",
                    "is_new":          True,
                    "run_ts":          run_timestamp,
                    "score":           0,  # overwritten by score_appt_record() below
                    "flags":           ["APPT", "PRE-FORE"],
                    "absentee":        False,
                    "duplicate":       False,
                    "days_until_sale": None,
                    "loan_amount":     "",
                    "loan_date":       "",
                    "lender":          "",
                    "trustee":         "",
                    "appraised_value": "",
                    "annual_taxes":    "",
                    "mail_addr":       "",
                    "prop_id":         "",
                    "land_value":      "",
                    "improvement_value": "",
                    "stacked":         False,
                    "ce_violations":   False,
                }
                rec["score"] = score_appt_record(rec)
                page_records.append(rec)

            log.info(f"Appointment offset={offset} | {len(page_records)} on page")

            # Summary detail fetch for missing address/owner/lender — click-
            # through via _source_url (ps_doc_id is never populated, see note
            # above).
            # 2026-10-01: was gated on address/owner only, so the lender
            # extraction a few lines below (which ONLY ever runs as a side
            # effect of this same detail-page visit) never fired for the
            # ~80% of records that already had a good address+owner from the
            # listing page alone -- confirmed live, 0/160 current pre-fore
            # leads have a lender filled in. Added `not r.get("lender")` so
            # every record gets a detail visit for this reason alone if
            # nothing else already triggered one.
            need_summary = [
                r for r in page_records
                if (not r["address"] or r.get("owner_unverified") or not r.get("lender"))
                and r.get("_source_url")
            ]
            if need_summary:
                log.info(f"Fetching Summary detail for {len(need_summary)} records...")
                for rec in need_summary:
                    if not _goto_doc_by_click(driver, rec["_source_url"], rec["doc_number"]):
                        log.info(f"  Doc [{rec['doc_number']}] click-through failed — skipping")
                        continue
                    try:
                        try:
                            tabs = driver.find_elements(By.CSS_SELECTOR, ".tab-item, [role='tab'], button, a")
                            for tab in tabs:
                                txt = (tab.text or "").strip().lower()
                                if txt == "summary" or txt.startswith("summar"):
                                    tab.click()
                                    time.sleep(1.5)
                                    break
                        except Exception:
                            pass
                        page_src = driver.page_source

                        if not rec["address"]:
                            addr_match = re.search(
                                r"Property Address.*?(\d+\s+[A-Z0-9][^\n<]{5,60}(?:SAN ANTONIO|TEXAS|TX)[^\n<]{0,20})",
                                page_src, re.IGNORECASE | re.DOTALL)
                            if addr_match:
                                raw = re.sub(r"<[^>]+>", "", addr_match.group(1)).strip()
                                # 2026-08-20 fix: this path assigned rec["address"]
                                # straight from the regex match with no validation --
                                # unlike the main candidate-selection path earlier in
                                # this file, it never called _looks_like_address().
                                # When a doc's real Property Address is empty (a real,
                                # common case -- confirmed the same document type has
                                # no address field on the source page at all), the
                                # non-greedy .*? skips ahead to the next digit+TEXAS
                                # pattern on the page, which is the copyright footer
                                # ("© 2026 Bexar County, Texas. All Rights Reserved.")
                                # -- confirmed live 2026-08-20 on doc 20260156666
                                # (Sedacey Michael M), address recorded as literally
                                # "2026 Bexar County" / city "Texas. All Rights Reserve".
                                if not _looks_like_address(raw):
                                    log.info(f"  Rejected non-address match for {rec['doc_number']}: {raw!r}")
                                elif "," in raw:
                                    parts = [p.strip() for p in raw.split(",")]
                                    rec["address"] = parts[0].upper()
                                    if len(parts) >= 2:
                                        zip_m = re.search(r"\b(\d{5})\b", parts[1])
                                        if zip_m:
                                            rec["zip"] = zip_m.group(1)
                                        city_c = re.sub(r"\b(TX|TEXAS)\b", "", parts[1]).strip()
                                        city_c = re.sub(r"\d{5}", "", city_c).strip()
                                        if city_c:
                                            rec["city"] = city_c.upper()
                                else:
                                    rec["address"] = raw.upper()
                                if rec["address"]:
                                    log.info(f"  Got address for {rec['doc_number']}: {rec['address']}")

                        # 2026-09-11: previously only ran when owner_unverified was
                        # already True -- but the row-level is_entity_name() check
                        # that sets that flag isn't reliable on every cell format
                        # (confirmed live: "Lakeview Loan Servicing, LLC by
                        # LoanCare, LLC as Attorney in Fact..." on doc 20260128148
                        # slipped through as owner_unverified=False, so the wrong
                        # owner survived this whole pipeline untouched even though
                        # we were already on this exact doc page fetching the
                        # address). Now also re-checks the CURRENT owner with
                        # is_entity_name() directly, independent of the flag, so a
                        # bad owner gets a second chance here even when the earlier
                        # check missed it. Also switched from free-text regex
                        # against raw page HTML (unreliable — sometimes matched
                        # copyright-footer text) to parsing the doc page's actual
                        # structured Parties list: data-testid="docPreviewParty"
                        # holds a run of <a>NAME</a><span class="doc-preview-
                        # group__summary-group-label">ROLE</span> pairs — the
                        # county's own party/role table, confirmed live via DOM
                        # inspection on this exact page (bexar.tx.publicsearch.us
                        # /doc/321217118: Lakeview/LoanCare tagged GRANTOR
                        # alongside the real homeowners De Garcia and Garcia, also
                        # tagged GRANTOR — the filing lists the servicer AND the
                        # original grantors under the same role).
                        # 2026-09-30: was gated on owner_unverified/is_entity_name
                        # -- confirmed live on doc 20260188224 (Sharples Rebecca
                        # & Gabriel) that this misses a whole failure class: the
                        # row-summary candidate-picker (earlier in this file)
                        # doesn't track which COLUMN a name came from, so on an
                        # Appointment of Substitute Trustee filing it can just as
                        # easily grab a newly-appointed trustee's name off the
                        # GRANTEE side (e.g. "Schwartz Kirk" -- one of six
                        # individual trustees appointed alongside Auction.com
                        # LLC) as the real homeowner off the GRANTOR side. A
                        # trustee's name is a normal personal name too, so it
                        # passed is_entity_name() clean and owner_unverified
                        # never got set -- "looks like a real name" cannot tell
                        # a distressed homeowner apart from a trustee individual
                        # on this doc type. We're already on the doc detail page
                        # for the address lookup regardless, so there's no extra
                        # cost to always cross-check the owner here against the
                        # page's own role-labeled Parties list rather than only
                        # when an earlier heuristic already looked suspicious.
                        party_pairs = re.findall(
                            r'<a[^>]*>([^<]+)</a>\s*<span class="doc-preview-group__summary-group-label">([^<]+)</span>',
                            page_src)
                        grantors = [n.strip() for n, role in party_pairs if role.strip().upper() == "GRANTOR"]
                        grantees = [n.strip() for n, role in party_pairs if role.strip().upper() == "GRANTEE"]
                        current_owner_is_grantee = any(
                            rec["owner"] and rec["owner"].strip().upper() == g.strip().upper()
                            for g in grantees
                        )
                        if rec.get("owner_unverified") or not rec["owner"] or is_entity_name(rec["owner"]) \
                                or current_owner_is_grantee:
                            found_personal = next(
                                (g for g in grantors if g and not is_entity_name(g) and _looks_like_personal_name(g)),
                                "")
                            if found_personal and found_personal.title() != rec["owner"]:
                                old_owner = rec["owner"]
                                rec["owner"] = found_personal.title()
                                rec["owner_unverified"] = False
                                reason = "was a grantee (trustee), not the homeowner" if current_owner_is_grantee else "was unverified/entity"
                                log.info(f"  Corrected owner for {rec['doc_number']}: {old_owner!r} -> {rec['owner']} ({reason})")

                        # Lender name — we're already on the doc page for
                        # address/owner, so pull this too while here. Useful
                        # context on negotiation posture (some servicers move
                        # to NOF faster / are less flexible than others).
                        if not rec.get("lender"):
                            page_text_plain = re.sub(r"<[^>]+>", " ", page_src)
                            m = re.search(
                                r"nominee for\s+([A-Z][^\n,]{4,60}?)(?:\s*,|\s+AN\s|\s+ITS\s|\s+A\s)",
                                page_text_plain, re.IGNORECASE)
                            if not m:
                                m = re.search(
                                    r"(?:original beneficiary|beneficiary|mortgagee)[:\s]+([A-Z][^\n,]{4,60})",
                                    page_text_plain, re.IGNORECASE)
                            if m:
                                rec["lender"] = m.group(1).strip()
                                log.info(f"  Got lender for {rec['doc_number']}: {rec['lender']}")

                        rec["score"] = score_appt_record(rec)

                        time.sleep(1)
                    except Exception as e:
                        log.debug(f"Summary fetch error for {rec.get('doc_number')}: {e}")

            for rec in page_records:
                rec.pop("owner_unverified", None)
                rec.pop("_source_url", None)
                if rec["doc_number"] not in known_docs:
                    known_docs.add(rec["doc_number"])
                    new_records.append(rec)

            if len(page_records) == 0:
                consecutive_empty += 1
            else:
                consecutive_empty = 0

            if consecutive_empty >= 2:
                log.info(f"Appointment done — {len(new_records)} new records")
                break

            if stop_on_partial_page and 0 < len(page_records) < 50:
                log.info(f"Appointment done — {len(new_records)} new records (partial page)")
                break

            # A page with detail-fetch activity (need_summary was non-empty)
            # is exactly when the offset=50 timeouts above were reproduced
            # live, twice — a real cooldown window here, before the NEXT
            # listing page load, gives a suspected rate-limit room to clear.
            # 0 by default (daily job unaffected); the backfill passes a
            # real value since its usage is far burstier than daily's.
            if need_summary and post_burst_cooldown:
                time.sleep(post_burst_cooldown)

            offset += 50
            time.sleep(1.5)

    except Exception as e:
        log.error(f"Appointment scraper error: {e}", exc_info=True)
    finally:
        if driver:
            try:
                driver.quit()
            except Exception:
                pass

    # ── Phase 1: ArcGIS enrichment ────────────────────────────────────────────
    # Run AFTER PublicSearch scrape + Summary fetch.
    # Fills missing address, owner, appraised_value, prop_id, absentee.
    if new_records:
        log.info("APPT ArcGIS enrichment starting (v1.2)...")
        new_records = arcgis_enrich_appt_records(new_records)

        # Log summary
        with_addr  = sum(1 for r in new_records if r.get("address"))
        with_owner = sum(1 for r in new_records if r.get("owner"))
        with_appr  = sum(1 for r in new_records if r.get("appraised_value"))
        with_prop  = sum(1 for r in new_records if r.get("prop_id"))
        log.info(
            f"APPT final: {len(new_records)} records | "
            f"{with_addr} with address | {with_owner} with owner | "
            f"{with_appr} with appraisal | {with_prop} with prop_id"
        )

    log.info(f"Appointment scrape: {len(new_records)} new pre-foreclosure records")
    return new_records
