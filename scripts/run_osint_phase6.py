#!/usr/bin/env python3
"""Phase 6: MustafaQasim profile investigation, Geofabrik PBF, Heliopolis control, data.gov.eg retry, UNHCR factsheets."""

import csv, json, time, urllib.request, urllib.parse, re
from pathlib import Path
from collections import defaultdict

REPO = Path(__file__).resolve().parent.parent
ART = REPO / "artifacts" / "v0_1"
OVERPASS = "https://overpass-api.de/api/interpreter"
OSM_API = "https://api.openstreetmap.org/api/0.6"
WIKIDATA = "https://query.wikidata.org/sparql"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"
TAGS = [("shop","bakery"),("shop","convenience"),("shop","supermarket"),("amenity","cafe"),("shop","confectionery")]

def overpass_post(query, retries=2):
    data = urllib.parse.urlencode({"data": query}).encode()
    for a in range(retries):
        try:
            req = urllib.request.Request(OVERPASS, data=data, headers={"User-Agent": UA}, method="POST")
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as exc:
            if a == retries-1: raise
            time.sleep(10*(a+1))

def fetch_osm_changeset(cs_id):
    url = f"{OSM_API}/changeset/{cs_id}.json"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            data = json.loads(r.read().decode())
            cs = data.get("changeset", {})
            return {
                "id": cs.get("id"),
                "uid": cs.get("uid"),
                "user": cs.get("user"),
                "created_at": cs.get("created_at"),
                "closed_at": cs.get("closed_at"),
                "tags": cs.get("tags", {}),
                "min_lat": cs.get("min_lat"),
                "max_lat": cs.get("max_lat"),
                "min_lon": cs.get("min_lon"),
                "max_lon": cs.get("max_lon"),
            }
    except Exception as exc:
        return {"id": cs_id, "error": str(exc)}

def fetch_user_changesets(uid, limit=100):
    """Fetch recent changesets for a user from OSM API."""
    url = f"{OSM_API}/changesets.json?user={uid}&limit={limit}"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            data = json.loads(r.read().decode())
            return data.get("changesets", [])
    except Exception as exc:
        print(f"  Failed to fetch user changesets: {exc}")
        return []

def collect_food_pois_with_meta(south, west, north, east):
    all_elems = []
    for tk, tv in TAGS:
        q = f'[out:json][timeout:60];node["{tk}"="{tv}"]({south},{west},{north},{east});out meta;'
        try:
            resp = overpass_post(q)
            elems = resp.get("elements", [])
            all_elems.extend(elems)
            print(f"    {tk}={tv}: {len(elems)}")
        except Exception as exc:
            print(f"    {tk}={tv}: FAILED: {exc}")
        time.sleep(3)
    return all_elems

def analyze_changesets(all_elems, label):
    by_year = defaultdict(lambda: defaultdict(int))
    by_changeset = defaultdict(list)
    for el in all_elems:
        ts = el.get("timestamp", "")
        cs = el.get("changeset", "")
        year = ts[:4] if ts else "unknown"
        by_year[year][cs] += 1
        if cs:
            by_changeset[cs].append(year)

    results = {"label": label, "by_year": {y: sum(c.values()) for y, c in by_year.items()}}

    for year in ["2024", "2020", "2023", "2025"]:
        cs_year = by_year.get(year, {})
        if not cs_year:
            continue
        top_cs = sorted(cs_year.items(), key=lambda x: -x[1])[:10]
        print(f"\n  {label} {year}: {sum(cs_year.values())} POIs across {len(cs_year)} changesets")

        changeset_details = []
        for cs_id, count in top_cs:
            print(f"    changeset {cs_id}: {count} POIs ... ", end="", flush=True)
            meta = fetch_osm_changeset(cs_id)
            username = meta.get("user", "unknown")
            uid = meta.get("uid", "")
            print(f"user={username} (uid={uid})")
            changeset_details.append({"changeset_id": cs_id, "count": count, "user": username, "uid": uid})
            time.sleep(1)

        results[f"changesets_{year}"] = changeset_details

    # Unique contributors per year
    contributors_by_year = {}
    for year in ["2020", "2023", "2024", "2025"]:
        cs_year = by_year.get(year, {})
        if not cs_year:
            continue
        users = set()
        for cs_id in cs_year:
            meta = fetch_osm_changeset(cs_id)
            if meta.get("user"):
                users.add(meta["user"])
        contributors_by_year[year] = list(users)
        print(f"\n  {label} {year}: {len(users)} unique contributors")
        time.sleep(0.5)

    results["contributors_by_year"] = contributors_by_year

    users_2020 = set(contributors_by_year.get("2020", []))
    users_2024 = set(contributors_by_year.get("2024", []))
    overlap = users_2020 & users_2024
    new_2024 = users_2024 - users_2020
    results["contributor_overlap_2020_2024"] = {
        "shared": list(overlap),
        "new_in_2024": list(new_2024),
        "shared_count": len(overlap),
        "new_count": len(new_2024),
    }
    print(f"\n  {label} contributor overlap 2020->2024: {len(overlap)} shared, {len(new_2024)} new")

    return results


# === Step 1: MustafaQasim profile investigation ===
def step1_mustafaqasim_profile():
    print("=== Step 1: MustafaQasim (uid=9535554) profile investigation ===")
    uid = 9535554

    # Fetch user's changesets
    changesets = fetch_user_changesets(uid, limit=100)
    print(f"  Fetched {len(changesets)} changesets for MustafaQasim")

    # Analyze temporal distribution
    by_year = defaultdict(int)
    by_month = defaultdict(int)
    bbox_ranges = []
    total_changes = 0

    for cs in changesets:
        created = cs.get("created_at", "")
        year = created[:4] if created else "unknown"
        month = created[:7] if created else "unknown"
        by_year[year] += 1
        by_month[month] += 1

        # Get bbox
        min_lat = cs.get("min_lat")
        max_lat = cs.get("max_lat")
        min_lon = cs.get("min_lon")
        max_lon = cs.get("max_lon")
        if min_lat and max_lat:
            bbox_ranges.append({
                "changeset_id": cs.get("id"),
                "created_at": created,
                "bbox": f"({min_lat},{min_lon},{max_lat},{max_lon})",
                "tags_count": len(cs.get("tags", {})),
                "comment": cs.get("tags", {}).get("comment", ""),
                "created_by": cs.get("tags", {}).get("created_by", ""),
                "source": cs.get("tags", {}).get("source", ""),
            })

    print(f"\n  Changesets by year:")
    for y in sorted(by_year.keys()):
        print(f"    {y}: {by_year[y]}")

    print(f"\n  Changesets by month (2020):")
    for m in sorted([m for m in by_month if m.startswith("2020")]):
        print(f"    {m}: {by_month[m]}")

    # Check if changesets span multiple districts (bulk import indicator)
    if bbox_ranges:
        # Group by approximate area
        cairo_count = sum(1 for b in bbox_ranges if 29.0 < float(b["bbox"].split(",")[0].strip("(")) < 31.0)
        print(f"\n  Changesets in Cairo/Giza area: {cairo_count}/{len(bbox_ranges)}")

    # Check comments for campaign indicators
    comments = [b["comment"] for b in bbox_ranges if b["comment"]]
    sources = [b["source"] for b in bbox_ranges if b["source"]]
    print(f"\n  Comments (first 10):")
    for c in comments[:10]:
        print(f"    {c}")
    print(f"\n  Sources (first 5):")
    for s in sources[:5]:
        print(f"    {s}")

    result = {
        "uid": uid,
        "username": "MustafaQasim",
        "total_changesets_fetched": len(changesets),
        "by_year": dict(by_year),
        "by_month": dict(by_month),
        "bbox_ranges": bbox_ranges[:20],
        "comments": comments[:20],
        "sources": sources[:10],
    }
    (ART / "mustafaqasim-profile.json").write_text(json.dumps(result, indent=2))
    print(f"\n  Saved: {ART / 'mustafaqasim-profile.json'}")
    return result


# === Step 2: Geofabrik Egypt PBF ===
def step2_geofabrik_pbf():
    print("\n=== Step 2: Geofabrik Egypt PBF ===")
    # Try the correct URL format
    urls_to_try = [
        "https://download.geofabrik.de/africa/egypt.html",
        "https://download.geofabrik.de/africa/egypt-latest.osm.pbf",
    ]

    result = {}
    for url in urls_to_try:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA}, method="HEAD")
            with urllib.request.urlopen(req, timeout=15) as r:
                size = r.headers.get("Content-Length", "unknown")
                content_type = r.headers.get("Content-Type", "unknown")
                print(f"  {url}")
                print(f"    Status: {r.status}, Size: {size}, Type: {content_type}")
                result[url] = {"status": r.status, "size": size, "content_type": content_type}
        except Exception as exc:
            print(f"  {url}: FAILED: {exc}")
            result[url] = {"error": str(exc)}

    # Also check the kml/shp
    try:
        req = urllib.request.Request("https://download.geofabrik.de/africa/egypt.kml", headers={"User-Agent": UA}, method="HEAD")
        with urllib.request.urlopen(req, timeout=15) as r:
            print(f"  KML: Status={r.status}, Size={r.headers.get('Content-Length','?')}")
            result["kml"] = {"status": r.status, "size": r.headers.get("Content-Length")}
    except Exception as exc:
        print(f"  KML: FAILED: {exc}")
        result["kml"] = {"error": str(exc)}

    (ART / "geofabrik-pbf-metadata.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'geofabrik-pbf-metadata.json'}")
    return result


# === Step 3: Heliopolis changeset analysis ===
def step3_heliopolis_control():
    print("\n=== Step 3: Heliopolis changeset analysis (additional control) ===")
    # Heliopolis bbox: approximately 30.07-30.12, 31.30-31.37
    elems = collect_food_pois_with_meta(30.07, 31.30, 30.12, 31.37)
    print(f"  Total: {len(elems)} POIs")
    result = analyze_changesets(elems, "Heliopolis")
    (ART / "heliopolis-changeset-usernames.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'heliopolis-changeset-usernames.json'}")
    return result


# === Step 4: data.gov.eg retry ===
def step4_data_gov_retry():
    print("\n=== Step 4: data.gov.eg retry ===")
    urls_to_try = [
        "https://data.gov.eg",
        "http://data.gov.eg",
        "https://www.data.gov.eg",
        "https://www.capmas.gov.eg",
        "https://www.eipr.org",
    ]
    result = {}
    for url in urls_to_try:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=15) as r:
                html = r.read(5000).decode("utf-8", errors="ignore")
                title = re.search(r'<title>(.*?)</title>', html, re.I)
                title_text = title.group(1) if title else "no title"
                print(f"  {url}: Status={r.status}, Title={title_text}")
                result[url] = {"status": r.status, "title": title_text}
        except Exception as exc:
            print(f"  {url}: FAILED: {exc}")
            result[url] = {"error": str(exc)}

    (ART / "data-gov-retry.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'data-gov-retry.json'}")
    return result


# === Step 5: UNHCR factsheet check ===
def step5_unhcr_factsheets():
    print("\n=== Step 5: UNHCR factsheet check ===")
    # Try to fetch UNHCR Egypt factsheet PDFs
    urls_to_try = [
        "https://www.unhcr.org/eg/sites/eg/files/2025-04/unhcr-egypt-fact-sheet-march2025.pdf",
        "https://reliefweb.int/attachments/f0fa735d-16f4-50c5-b32b-663aefcf7a21/20250507%20UNHCR%20Egypt%20-%20External%20Update%20%236.pdf",
        "https://reliefweb.int/attachments/1ba03917-4178-4090-89f7-604833d48ed0/20250129%20UNHCR%20Egypt%20-%20Sudan%20Emergency%20Update%20%2346.pdf",
    ]
    result = {}
    for url in urls_to_try:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA}, method="HEAD")
            with urllib.request.urlopen(req, timeout=15) as r:
                size = r.headers.get("Content-Length", "unknown")
                ct = r.headers.get("Content-Type", "unknown")
                print(f"  {url.split('/')[-1]}: Status={r.status}, Size={size}, Type={ct}")
                result[url] = {"status": r.status, "size": size, "content_type": ct}
        except Exception as exc:
            print(f"  {url.split('/')[-1]}: FAILED: {exc}")
            result[url] = {"error": str(exc)}

    # Also search for district-level data
    print("\n  Searching for district-level Sudanese population data...")
    search_url = "https://data.unhcr.org/en/documents/?country=egy&search=population+breakdown"
    try:
        req = urllib.request.Request(search_url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=15) as r:
            html = r.read(10000).decode("utf-8", errors="ignore")
            # Look for document links
            doc_links = re.findall(r'href="(/en/documents/details/\d+)"', html)
            print(f"  Found {len(doc_links)} document links")
            for link in doc_links[:5]:
                print(f"    https://data.unhcr.org{link}")
            result["document_links"] = doc_links[:10]
    except Exception as exc:
        print(f"  Search failed: {exc}")
        result["search_error"] = str(exc)

    (ART / "unhcr-factsheet-check.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'unhcr-factsheet-check.json'}")
    return result


def main():
    print("Phase 6 collection...\n")
    s1 = step1_mustafaqasim_profile()
    s2 = step2_geofabrik_pbf()
    s3 = step3_heliopolis_control()
    s4 = step4_data_gov_retry()
    s5 = step5_unhcr_factsheets()

    summary = {
        "mustafaqasim_profile": s1,
        "geofabrik_pbf": s2,
        "heliopolis_control": s3,
        "data_gov_retry": s4,
        "unhcr_factsheets": s5,
    }
    (ART / "phase6-collection-summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"\nSaved: {ART / 'phase6-collection-summary.json'}")

if __name__ == "__main__":
    main()
