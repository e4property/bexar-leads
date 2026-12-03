"""
Bexar code-enforcement lead builder (runs on this PC, not GitHub).

The City of San Antonio 311 data service (ArcGIS) refuses GitHub's servers (403) but
answers from a normal PC.  This script pulls the last 12 months of the case types that
signal a house that is actually in trouble (not weeds, signs or parking), rolls them up
per address, scores the addresses, and writes data/ce_leads.json.  fetch.py (the GitHub
scrape) reads that file, adds the leads, attaches the violations to addresses that are
already foreclosure leads, and fills in owners.

Usage:  python scraper/ce_local.py            (run from the bexar-leads folder)
"""
import hashlib
import json
import logging
import re
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("ce_local")

CE_API = ("https://services.arcgis.com/g1fRTDLeMgspWrYp/arcgis/rest/services"
          "/311_All_Service_Calls/FeatureServer/0/query")
OUT_PATH = Path("data/ce_leads.json")
LOOKBACK_DAYS = 365
MAX_LEADS = 250          # keep the dashboard workable; best-scored addresses only
PAGE = 2000

# Case types that mean a real problem with the house itself.
DANGEROUS = {"Dangerous Premise BSB Processed", "DP Emergency Demolition", "DP Warrant Assessment"}
STRUCTURE = {"Property Structure Concerns(Structure Exterior)",
             "Property Structure Concerns(Structure Interior)",
             "Property Structure Concerns(Water/Sewer Leak)"}
VACANT = {"Vacant/Overgrown Property", "Vacant/Overgrown Property (Overgrown Yard/Trash)"}
NO_WATER = {"Water Concerns(Occupied Property No Water Service)"}
TYPES = sorted(DANGEROUS | STRUCTURE | VACANT | NO_WATER)

# Anything that looks like an apartment, unit or commercial suite is skipped (no multi-unit leads).
UNIT_RE = re.compile(r"(\bAPT\b|\bUNIT\b|\bSTE\b|\bSUITE\b|\bBLDG\b|\bBUILDING\b|#|\bSPC\b|\bLOT\b\s*\d)", re.I)


def api(where, **kw):
    params = {"where": where, "returnGeometry": "false", "f": "json"}
    params.update(kw)
    req = urllib.request.Request(CE_API + "?" + urllib.parse.urlencode(params),
                                 headers={"User-Agent": "Mozilla/5.0 (compatible; BexarLeads/1.0)"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                data = json.loads(r.read().decode("utf-8", errors="replace"))
            if "error" in data:
                raise RuntimeError(str(data["error"]))
            return data
        except Exception as e:
            log.warning(f"API retry {attempt + 1}: {e}")
            time.sleep(3 * (attempt + 1))
    return {}


def fetch_cases():
    since = (datetime.now(timezone.utc) - timedelta(days=LOOKBACK_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
    in_list = ",".join("'" + t.replace("'", "''") + "'" for t in TYPES)
    where = (f"Category='Property Maintenance' AND TypeName IN ({in_list}) "
             f"AND OpenedDateTime >= TIMESTAMP '{since}'")
    rows, offset = [], 0
    while True:
        data = api(where, outFields="CaseID,TypeName,CaseStatus,OpenedDateTime,ObjectDescription,CouncilDistrict",
                   resultRecordCount=PAGE, resultOffset=offset, orderByFields="OpenedDateTime DESC")
        feats = data.get("features", [])
        rows += [f["attributes"] for f in feats]
        if len(feats) < PAGE:
            break
        offset += PAGE
        time.sleep(0.5)
    log.info(f"{len(rows)} qualifying cases in the last {LOOKBACK_DAYS} days")
    return rows


def ms_date(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%m/%d/%Y") if ms else ""


def split_address(raw):
    parts = [p.strip() for p in (raw or "").split(",")]
    street = parts[0].upper() if parts else ""
    city = parts[1].upper() if len(parts) > 1 else "SAN ANTONIO"
    zm = re.search(r"\b(\d{5})\b", parts[2]) if len(parts) > 2 else None
    return street, city, (zm.group(1) if zm else "")


def build_leads(cases):
    by = defaultdict(list)
    for c in cases:
        raw = (c.get("ObjectDescription") or "").strip().upper()
        if raw:
            by[raw].append(c)
    now_ms = time.time() * 1000
    scored = []
    for raw, items in by.items():
        street, city, zipc = split_address(raw)
        if not re.match(r"^\d+\s", street) or UNIT_RE.search(street):
            continue
        items.sort(key=lambda c: c.get("OpenedDateTime") or 0, reverse=True)
        n = len(items)
        open_n = sum(1 for c in items if (c.get("CaseStatus") or "").upper() == "OPEN")
        types = [c.get("TypeName") for c in items]
        dang = any(t in DANGEROUS for t in types)
        demo = any(t == "DP Emergency Demolition" for t in types)
        vacant = any(t in VACANT for t in types)
        struct = any(t in STRUCTURE for t in types)
        nowater = any(t in NO_WATER for t in types)
        # A lead needs a real signal: a dangerous-premises case, or an open case that has repeated.
        if not (dang or (open_n and n >= 2)):
            continue
        recent = (now_ms - (items[0].get("OpenedDateTime") or 0)) < 90 * 86400 * 1000
        score = 0
        score += 5 if dang else 0
        score += 3 if demo else 0
        score += min(open_n, 3) * 3
        score += min(n, 5)
        score += 2 if vacant else 0
        score += 1 if struct else 0
        score += 1 if nowater else 0
        score += 2 if recent else 0
        flags = ["CODE ENFORCE"]
        if dang:
            flags.append("DANGEROUS PREMISES")
        if open_n:
            flags.append("OPEN VIOLATION")
        if vacant:
            flags.append("VACANT STRUCT")
        if n >= 3:
            flags.append("REPEAT VIOLATIONS")
        label_counts = defaultdict(int)
        for t in types:
            group = ("Dangerous Premises" if t in DANGEROUS else "Vacant/Overgrown" if t in VACANT
                     else "Structure Concerns" if t in STRUCTURE else "No Water Service")
            label_counts[group] += 1
        label = " | ".join(f"{k} x{v}" if v > 1 else k for k, v in sorted(label_counts.items(), key=lambda kv: -kv[1]))
        newest, oldest = items[0], items[-1]
        key = "CE-" + hashlib.sha1(raw.encode()).hexdigest()[:10].upper()
        scored.append(dict(
            doc_number=key, type="CE", source="code_enforcement",
            address=street, city=city, zip=zipc,
            date_filed=(ms_date(oldest.get("OpenedDateTime")) or "")[:2] + "/" + (ms_date(oldest.get("OpenedDateTime")) or "")[-4:],
            date_recorded=ms_date(newest.get("OpenedDateTime")),
            opened_date=ms_date(oldest.get("OpenedDateTime")),
            sale_date="", owner="", mail_addr="", absentee=False, duplicate=False,
            flags=flags, score=score,
            ce_case_id=str(newest.get("CaseID")), ce_category="Property Maintenance",
            ce_cat_label=label, ce_status="OPEN" if open_n else "CLOSED",
            ce_reason=label, ce_count=n, ce_open_count=open_n,
            ce_viol_types=sorted(set(types)), ce_district=str(newest.get("CouncilDistrict") or ""),
            loan_amount="", loan_date="", lender="", trustee="",
            appraised_value="", annual_taxes="", ps_doc_id="", sale_date_arcgis="",
            tenure_years=None, tenure_score_bonus=0,
        ))
    scored.sort(key=lambda r: (-r["score"], r["address"]))
    log.info(f"{len(scored)} addresses qualify; keeping the top {min(len(scored), MAX_LEADS)}")
    return scored


def main():
    cases = fetch_cases()
    if not cases:
        log.error("No cases returned; leaving the existing file alone")
        return
    leads = build_leads(cases)
    all_qualifying = len(leads)
    out = {"_meta": {"generated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                     "cases": len(cases), "qualifying_addresses": all_qualifying, "kept": min(all_qualifying, MAX_LEADS)},
           "leads": leads[:MAX_LEADS], "all_keys": [r["doc_number"] for r in leads]}
    OUT_PATH.parent.mkdir(exist_ok=True)
    OUT_PATH.write_text(json.dumps(out, separators=(",", ":")), encoding="utf-8")
    log.info(f"wrote {OUT_PATH} ({len(out['leads'])} leads)")


if __name__ == "__main__":
    main()
