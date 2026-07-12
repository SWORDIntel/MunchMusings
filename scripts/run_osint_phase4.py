#!/usr/bin/env python3
"""Phase 4: Geofabrik check, changeset contributors, UNHCR cross-ref, Mapillary, data.gov.eg."""

import csv, json, time, urllib.request, urllib.parse
from pathlib import Path
from collections import defaultdict

REPO = Path(__file__).resolve().parent.parent
ART = REPO / "artifacts" / "v0_1"
OVERPASS = "https://overpass-api.de/api/interpreter"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"

def overpass_post(query, retries=2):
    data = urllib.parse.urlencode({"data": query}).encode()
    for a in range(retries):
        try:
            req = urllib.request.Request(OVERPASS, data=data, headers={"User-Agent": UA}, method="POST")
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as e:
            if a == retries-1: raise
            time.sleep(10*(a+1))

def fetch_url(url, timeout=15):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", errors="ignore")

# === Step 1: Geofabrik Egypt extract metadata ===
def step1_geofabrik():
    print("=== Step 1: Geofabrik Egypt extract ===")
    try:
        html = fetch_url("https://download.geofabrik.de/africa/egypt.html", timeout=15)
        has_pbf = ".osm.pbf" in html
        has_shp = ".shp.zip" in html
        has_kml = ".kml" in html
        # Check for sub-regions
        has_cairo = "cairo" in html.lower()
        size = ""
        if has_pbf:
            import re
            m = re.search(r'(\d+\.?\d*\s*[MG]B)', html)
            if m: size = m.group(1)
        print(f"  PBF={has_pbf} SHP={has_shp} KML={has_kml} Cairo_sub={has_cairo} Size={size}")
        return {"pbf": has_pbf, "shp": has_shp, "kml": has_kml, "cairo_sub": has_cairo, "size": size}
    except Exception as e:
        print(f"  FAILED: {e}")
        return None

# === Step 2: OSM changeset contributor analysis for Imbaba ===
def step2_changeset_contributors():
    print("\n=== Step 2: Imbaba changeset contributors ===")
    # Query food POIs with meta to get changeset IDs
    south, west, north, east = 30.04, 31.20, 30.08, 31.24
    tags = [("shop","bakery"),("shop","convenience"),("shop","supermarket"),("amenity","cafe"),("shop","confectionery")]
    
    all_elems = []
    for tk, tv in tags:
        q = f'[out:json][timeout:60];node["{tk}"="{tv}"]({south},{west},{north},{east});out meta;'
        try:
            resp = overpass_post(q)
            elems = resp.get("elements", [])
            all_elems.extend(elems)
            print(f"  {tk}={tv}: {len(elems)}")
        except Exception as exc:
            print(f"  {tk}={tv}: FAILED: {exc}")
        time.sleep(3)
    
    # Group by year and changeset
    by_year = defaultdict(lambda: defaultdict(int))
    by_changeset = defaultdict(list)
    for el in all_elems:
        ts = el.get("timestamp", "")
        cs = el.get("changeset", "")
        year = ts[:4] if ts else "unknown"
        by_year[year][cs] += 1
        if cs:
            by_changeset[cs].append({"id": el.get("id"), "year": year, "tag": el.get("tags",{}).get("shop","") or el.get("tags",{}).get("amenity","")})
    
    # Find 2024 changesets
    cs_2024 = by_year.get("2024", {})
    print(f"\n  2024: {sum(cs_2024.values())} POIs across {len(cs_2024)} changesets")
    for cs_id, count in sorted(cs_2024.items(), key=lambda x: -x[1])[:10]:
        print(f"    changeset {cs_id}: {count} POIs")
    
    # Find 2020 changesets (COVID spike)
    cs_2020 = by_year.get("2020", {})
    print(f"\n  2020: {sum(cs_2020.values())} POIs across {len(cs_2020)} changesets")
    for cs_id, count in sorted(cs_2020.items(), key=lambda x: -x[1])[:5]:
        print(f"    changeset {cs_id}: {count} POIs")
    
    # Determine if 2024 spike is from single mapper (campaign) or distributed
    top_2024_cs = sorted(cs_2024.items(), key=lambda x: -x[1])
    if top_2024_cs:
        max_single = top_2024_cs[0][1]
        total_2024 = sum(cs_2024.values())
        concentration = max_single / total_2024 if total_2024 > 0 else 0
        print(f"\n  2024 concentration: top changeset has {max_single}/{total_2024} ({concentration:.1%})")
        if concentration > 0.5:
            print("  → LIKELY mapping campaign (single changeset > 50%)")
        else:
            print("  → LIKELY organic growth (distributed across changesets)")
    
    # Save
    result = {
        "total_pois": len(all_elems),
        "by_year": {y: sum(c.values()) for y, c in by_year.items()},
        "changesets_2024": dict(sorted(cs_2024.items(), key=lambda x: -x[1])[:10]),
        "changesets_2020": dict(sorted(cs_2020.items(), key=lambda x: -x[1])[:5]),
        "num_unique_changesets": len(by_changeset),
    }
    (ART / "imbaba-changeset-contributors.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'imbaba-changeset-contributors.json'}")
    return result

# === Step 3: UNHCR Sudanese population cross-reference ===
def step3_unhcr_crossref():
    print("\n=== Step 3: UNHCR Sudanese population cross-ref ===")
    # Check UNHCR Egypt page for district-level data
    urls = [
        "https://data.unhcr.org/en/country/egy",
        "https://reporting.unhcr.org/egypt",
    ]
    for url in urls:
        print(f"  Checking {url} ... ", end="", flush=True)
        try:
            html = fetch_url(url, timeout=15)
            has_imbaba = "imbaba" in html.lower()
            has_nasr = "nasr" in html.lower()
            has_giza = "giza" in html.lower()
            has_district = any(k in html.lower() for k in ["district", "neighborhood", "location", "area"])
            print(f"OK (imbaba={has_imbaba}, nasr={has_nasr}, giza={has_giza}, district_data={has_district})")
        except Exception as e:
            print(f"FAILED: {e}")
    return True

# === Step 4: Mapillary image density ===
def step4_mapillary():
    print("\n=== Step 4: Mapillary image density ===")
    # Check Mapillary API for Imbaba area (no auth required for basic stats)
    # Use the tile API to check coverage
    bbox = "30.04,31.20,30.08,31.24"  # Imbaba
    urls = [
        f"https://tiles.mapillary.com/maps/vtp/mly1_public/2/14/{bbox}",
        "https://www.mapillary.com/app/?focus=30.06,31.22&z=14",
    ]
    # Check Mapillary website for Imbaba coverage
    try:
        html = fetch_url("https://www.mapillary.com/app/?focus=30.06,31.22&z=14", timeout=15)
        has_images = "image" in html.lower()
        print(f"  Mapillary app page: OK (has_images={has_images})")
    except Exception as e:
        print(f"  Mapillary app: FAILED: {e}")
    
    # Check KartaView
    try:
        html = fetch_url("https://kartaview.org/map/@30.06,31.22,14z", timeout=15)
        has_images = "image" in html.lower() or "photo" in html.lower()
        print(f"  KartaView: OK (has_images={has_images})")
    except Exception as e:
        print(f"  KartaView: FAILED: {e}")
    
    # Use OSM Overpass to check for mapillary tags in Imbaba
    q = f'[out:json][timeout:30];node["mapillary"](30.04,31.20,30.08,31.24);out count;'
    try:
        resp = overpass_post(q)
        for el in resp.get("elements", []):
            if el.get("type") == "count":
                count = int(el.get("tags", {}).get("tags", 0))
                print(f"  OSM nodes with mapillary tag in Imbaba: {count}")
    except Exception as e:
        print(f"  Overpass mapillary check: FAILED: {e}")
    
    return True

# === Step 5: Retry data.gov.eg ===
def step5_data_gov():
    print("\n=== Step 5: Egyptian open data portal retry ===")
    urls = [
        ("data.gov.eg", "https://data.gov.eg/"),
        ("data.gov.eg (www)", "https://www.data.gov.eg/"),
        ("Egypt open data (http)", "http://data.gov.eg/"),
    ]
    for name, url in urls:
        print(f"  {name}: ", end="", flush=True)
        try:
            html = fetch_url(url, timeout=15)
            has_business = any(k in html.lower() for k in ["business", "retail", "food", "commercial"])
            has_gis = any(k in html.lower() for k in ["gis", "spatial", "map", "district"])
            has_datasets = "dataset" in html.lower()
            print(f"OK (business={has_business}, gis={has_gis}, datasets={has_datasets})")
            return True
        except Exception as e:
            print(f"FAILED: {e}")
    
    # Try World Bank data for Egypt
    print("  Trying World Bank Egypt ...", end="", flush=True)
    try:
        html = fetch_url("https://data.worldbank.org/country/egypt", timeout=15)
        has_business = any(k in html.lower() for k in ["business", "retail", "food", "enterprise"])
        print(f"OK (business={has_business})")
    except Exception as e:
        print(f"FAILED: {e}")
    
    return False

def main():
    print("Phase 4 collection...\n")
    s1 = step1_geofabrik()
    s2 = step2_changeset_contributors()
    s3 = step3_unhcr_crossref()
    s4 = step4_mapillary()
    s5 = step5_data_gov()
    
    # Save summary
    summary = {
        "geofabrik": s1,
        "imbaba_changesets": s2,
        "unhcr_crossref": s3,
        "mapillary": s4,
        "data_gov": s5,
    }
    (ART / "phase4-collection-summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"\nSaved: {ART / 'phase4-collection-summary.json'}")

if __name__ == "__main__":
    main()
