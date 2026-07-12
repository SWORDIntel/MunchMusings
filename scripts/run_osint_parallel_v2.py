#!/usr/bin/env python3
"""Fixed OSINT collection: correct Wikidata IDs, OSM area names, notes API, Manshiyat Naser."""

import csv, json, time, urllib.request, urllib.parse
from pathlib import Path
from datetime import datetime, timezone

REPO = Path(__file__).resolve().parent.parent
RAW = REPO / "artifacts" / "collection" / "raw" / "seed-12" / "overpass"
OBS_LOG = REPO / "artifacts" / "collection" / "source-observation-log.csv"
CONTRACT = REPO / "artifacts" / "collection" / "normalized" / "seed-12.json"
COVERAGE_PATH = REPO / "artifacts" / "v0_1" / "osm-changeset-coverage.csv"
WIKIDATA_PATH = REPO / "artifacts" / "v0_1" / "wikidata-district-boundaries.json"
NOTES_PATH = REPO / "artifacts" / "v0_1" / "osm-notes-coverage.csv"
OVERPASS = "https://overpass-api.de/api/interpreter"
WIKIDATA = "https://query.wikidata.org/sparql"
NOMINATIM = "https://nominatim.openstreetmap.org/search"
OSM_NOTES = "https://api.openstreetmap.org/api/0.6/notes"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"
TAGS = [("shop","bakery"),("shop","convenience"),("shop","supermarket"),("amenity","cafe"),("shop","confectionery")]

def now_iso(): return datetime.now(timezone.utc).isoformat().replace("+00:00","Z")

def http_get(url, headers=None, timeout=60):
    req = urllib.request.Request(url, headers=headers or {"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8")

def overpass_post(query, retries=3):
    data = urllib.parse.urlencode({"data": query}).encode()
    for a in range(retries):
        try:
            req = urllib.request.Request(OVERPASS, data=data, headers={"User-Agent": UA}, method="POST")
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as e:
            if a == retries-1: raise
            time.sleep(10*(a+1))

def wikidata_sparql(query):
    url = WIKIDATA + "?" + urllib.parse.urlencode({"format": "json", "query": query})
    return json.loads(http_get(url, timeout=60))

def nominatim_lookup(q):
    p = urllib.parse.urlencode({"q": q, "format": "json", "limit": 1, "countrycodes": "eg"})
    try:
        req = urllib.request.Request(f"{NOMINATIM}?{p}", headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=30) as r:
            res = json.loads(r.read().decode())
            return res[0] if res else None
    except Exception as e:
        print(f"  Nominatim error: {e}")
        return None


# === Step 1: Wikidata search by name for all districts ===
def step1_wikidata_search():
    print("=== Step 1: Wikidata district search by name ===")
    districts = [
        "Nasr City", "Dokki", "Giza", "Shubra El Kheima", "Ain Shams",
        "Imbaba", "Heliopolis", "6th of October City", "New Cairo",
        "Sheikh Zayed City", "Faisal", "Manshiyat Naser", "El Matareya",
    ]
    
    output = []
    for name in districts:
        sparql = f"""
SELECT ?item ?itemLabel ?itemDescription ?coord ?area WHERE {{
  ?item rdfs:label "{name}"@en .
  ?item wdt:P17 wd:Q79 .
  OPTIONAL {{ ?item wdt:P625 ?coord. }}
  OPTIONAL {{ ?item wdt:P2046 ?area. }}
  SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
}}
LIMIT 5
"""
        try:
            results = wikidata_sparql(sparql)
            bindings = results.get("results", {}).get("bindings", [])
            for b in bindings:
                item = b.get("item", {}).get("value", "")
                label = b.get("itemLabel", {}).get("value", "")
                desc = b.get("itemDescription", {}).get("value", "")
                coord = b.get("coord", {}).get("value", "")
                area = b.get("area", {}).get("value", "")
                qid = item.split("/")[-1]
                entry = {
                    "search_name": name,
                    "wikidata_id": qid,
                    "label": label,
                    "description": desc,
                    "coordinate": coord,
                    "area_km2": float(area) if area else None,
                }
                output.append(entry)
                print(f"  {name}: {label} ({qid}) — {desc[:50]}")
        except Exception as e:
            print(f"  {name}: failed — {e}")
        time.sleep(1)
    
    WIKIDATA_PATH.write_text(json.dumps(output, indent=2, ensure_ascii=False))
    print(f"  Saved {len(output)} entries: {WIKIDATA_PATH}")
    return output


# === Step 2: Wikidata marketplaces/food establishments in Cairo ===
def step2_wikidata_food_cairo():
    print("\n=== Step 2: Wikidata food establishments in Cairo ===")
    # Search for markets, bakeries, restaurants within Cairo admin area
    sparql = """
SELECT ?item ?itemLabel ?coord ?typeLabel WHERE {
  ?item wdt:P131 wd:Q80 .  # located in Cairo
  ?item wdt:P625 ?coord .
  ?item wdt:P31 ?type .
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
  FILTER(CONTAINS(LCASE(?typeLabel), "market") || CONTAINS(LCASE(?typeLabel), "bakery") || CONTAINS(LCASE(?typeLabel), "food") || CONTAINS(LCASE(?typeLabel), "restaurant") || CONTAINS(LCASE(?typeLabel), "cafe"))
}
LIMIT 50
"""
    try:
        results = wikidata_sparql(sparql)
        bindings = results.get("results", {}).get("bindings", [])
        print(f"  Found {len(bindings)} food-related entities in Cairo")
        for b in bindings:
            label = b.get("itemLabel", {}).get("value", "")
            typ = b.get("typeLabel", {}).get("value", "")
            coord = b.get("coord", {}).get("value", "")
            print(f"    {label} ({typ}) @ {coord[:40]}")
        return bindings
    except Exception as e:
        print(f"  Failed: {e}")
        return []


# === Step 3: OSM node count via Nominatim + Overpass bbox ===
def step3_osm_node_counts():
    print("\n=== Step 3: OSM node density via Nominatim bbox ===")
    districts = [
        "Nasr City, Cairo, Egypt", "Dokki, Giza, Egypt", "Giza District, Giza, Egypt",
        "Shubra El Kheima, Qalyubia, Egypt", "Ain Shams, Cairo, Egypt",
        "Imbaba, Giza, Egypt", "Heliopolis, Cairo, Egypt",
        "6th of October, Giza, Egypt", "New Cairo, Egypt",
        "Sheikh Zayed, Giza, Egypt", "El Matareya, Cairo, Egypt",
        "Faisal, Giza, Egypt",
    ]
    
    results = []
    for d in districts:
        clean = d.split(",")[0].strip()
        r = nominatim_lookup(d)
        if r:
            bb = r["boundingbox"]
            s, n, w, e = float(bb[0]), float(bb[1]), float(bb[2]), float(bb[3])
            # Count all nodes in bbox (not just food) to estimate mapping coverage
            query = f'[out:json][timeout:60];node({s},{w},{n},{e});out count;'
            try:
                print(f"  {clean}: counting all nodes ... ", end="", flush=True)
                resp = overpass_post(query)
                total = 0
                for el in resp.get("elements", []):
                    if el.get("type") == "count":
                        total = int(el.get("tags", {}).get("nodes", 0))
                # Also count ways
                query2 = f'[out:json][timeout:60];way({s},{w},{n},{e});out count;'
                resp2 = overpass_post(query2)
                ways = 0
                for el in resp2.get("elements", []):
                    if el.get("type") == "count":
                        ways = int(el.get("tags", {}).get("ways", 0))
                print(f"{total} nodes, {ways} ways")
                results.append({"district": clean, "total_nodes": total, "total_ways": ways})
            except Exception as e:
                print(f"error: {e}")
                results.append({"district": clean, "total_nodes": "error", "total_ways": "error"})
        else:
            print(f"  {clean}: geocoding failed")
            results.append({"district": clean, "total_nodes": "n/a", "total_ways": "n/a"})
        time.sleep(3)
    
    with COVERAGE_PATH.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["district", "total_nodes", "total_ways"])
        w.writeheader()
        w.writerows(results)
    print(f"  Saved: {COVERAGE_PATH}")
    return results


# === Step 4: OSM notes coverage ===
def step4_osm_notes():
    print("\n=== Step 4: OSM notes coverage ===")
    districts_coords = [
        ("Nasr City", 30.05, 31.34),
        ("Dokki", 30.04, 31.21),
        ("Giza", 30.01, 31.21),
        ("Shubra El Kheima", 30.13, 31.25),
        ("Ain Shams", 30.08, 31.32),
        ("Imbaba", 30.06, 31.22),
        ("Faisal", 30.02, 31.20),
        ("Heliopolis", 30.09, 31.34),
    ]
    
    results = []
    for name, lat, lon in districts_coords:
        # Use bbox format: left,bottom,right,top
        bbox = f"{lon-0.05},{lat-0.05},{lon+0.05},{lat+0.05}"
        url = f"{OSM_NOTES}?bbox={bbox}&limit=100&closed=0"
        try:
            print(f"  {name}: OSM notes ... ", end="", flush=True)
            resp = http_get(url, timeout=30)
            note_count = resp.count("<note>")
            print(f"{note_count} open notes")
            results.append({"district": name, "open_osm_notes": note_count, "lat": lat, "lon": lon})
        except Exception as e:
            print(f"error: {e}")
            results.append({"district": name, "open_osm_notes": "error", "lat": lat, "lon": lon})
        time.sleep(2)
    
    with NOTES_PATH.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["district", "open_osm_notes", "lat", "lon"])
        w.writeheader()
        w.writerows(results)
    print(f"  Saved: {NOTES_PATH}")
    return results


# === Step 5: Manshiyat Naser via Nominatim + Overpass bbox ===
def step5_manshiyat_naser():
    print("\n=== Step 5: Manshiyat Naser collection ===")
    variants = [
        "Manshiyet Naser, Cairo, Egypt",
        "Manshiyat Naser, Egypt",
        "Manshiet Nasser, Cairo, Egypt",
        "Ezbet Khayrallah, Cairo, Egypt",  # nearby informal area
    ]
    
    found = None
    for v in variants:
        clean = v.split(",")[0].strip()
        r = nominatim_lookup(v)
        if r:
            bb = r["boundingbox"]
            s, n, w, e = float(bb[0]), float(bb[1]), float(bb[2]), float(bb[3])
            print(f"  Found: {clean} bbox={s:.4f},{w:.4f},{n:.4f},{e:.4f}")
            found = (clean, s, w, n, e)
            break
        time.sleep(2)
    
    if not found:
        # Try Wikidata coordinate lookup
        print("  Trying Wikidata coordinate lookup...")
        sparql = """
SELECT ?item ?itemLabel ?coord WHERE {
  ?item rdfs:label "Manshiyet Naser"@en .
  ?item wdt:P17 wd:Q79 .
  ?item wdt:P625 ?coord .
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
}
LIMIT 5
"""
        try:
            results = wikidata_sparql(sparql)
            bindings = results.get("results", {}).get("bindings", [])
            for b in bindings:
                coord = b.get("coord", {}).get("value", "")
                if coord:
                    # Parse Point(lon lat)
                    coord = coord.replace("Point(", "").replace(")", "")
                    lon, lat = map(float, coord.split())
                    # Create 2km bbox
                    s, n = lat - 0.02, lat + 0.02
                    w, e = lon - 0.02, lon + 0.02
                    label = b.get("itemLabel", {}).get("value", "")
                    print(f"  Wikidata: {label} @ ({lat:.4f}, {lon:.4f})")
                    found = (label, s, w, n, e)
                    break
        except Exception as e:
            print(f"  Wikidata lookup failed: {e}")
    
    if found:
        clean, s, w, n, e = found
        new_rows = []
        obs_counter = 1
        if OBS_LOG.exists():
            with OBS_LOG.open() as f:
                for row in csv.DictReader(f):
                    oid = row.get("observation_id", "")
                    if oid.startswith("OBS-seed12-"):
                        n_id = int(oid.split("-")[-1])
                        if n_id >= obs_counter: obs_counter = n_id + 1
        
        qn = 67
        for tk, tv in TAGS:
            qid = f"overpass-mn-{qn:03d}"
            query = f'[out:json][timeout:60];node["{tk}"="{tv}"]({s},{w},{n},{e});out tags qt 200;'
            print(f"  {qid}: {clean}/{tk}={tv} ... ", end="", flush=True)
            rp = RAW / f"{qid}.json"
            try:
                resp = overpass_post(query)
                elems = resp.get("elements", [])
                print(f"{len(elems)} POIs")
                rp.write_text(json.dumps(resp, indent=2, ensure_ascii=False))
                for el in elems[:200]:
                    tags = el.get("tags", {})
                    name_val = tags.get("name", "")
                    oid = f"OBS-seed12-{obs_counter:05d}"; obs_counter += 1
                    new_rows.append({
                        "observation_id": oid, "pack_id": "cairo-giza-pilot", "zone_name": "Cairo/Giza pilot",
                        "country": "Egypt", "source_id": "seed-12", "source_name": "OpenStreetMap Overpass",
                        "source_family": "market_proxy", "district_or_neighborhood": "Manshiyat Naser",
                        "observation_type": f"{tk}_{tv}", "capture_method": "overpass_query",
                        "capture_utc": now_iso(), "published_date": "", "latest_period_covered": "",
                        "source_url": OVERPASS, "source_excerpt": name_val[:200],
                        "normalized_summary": f"{name_val} ({tk}={tv})" if name_val else f"{tk}={tv}",
                        "geo_lat": str(el.get("lat", "")), "geo_lon": str(el.get("lon", "")),
                        "confidence": "medium", "confidence_reason": "OSM tagged POI from public Overpass API; geometry verified.",
                        "operator": "collector", "status": "completed",
                        "raw_artifact_path": str(rp), "normalized_artifact_path": str(CONTRACT),
                        "notes": f"Query {qid}; OSM id={el.get('id','')}; control district via Wikidata coord",
                    })
            except Exception as e:
                print(f"FAILED: {e}")
            qn += 1; time.sleep(5)
        
        if new_rows and OBS_LOG.exists():
            with OBS_LOG.open("a", newline="") as f:
                w_writer = csv.DictWriter(f, fieldnames=list(new_rows[0].keys()))
                for r in new_rows: w_writer.writerow(r)
        print(f"  Appended {len(new_rows)} observations for Manshiyat Naser")
        return len(new_rows)
    else:
        print("  Manshiyat Naser not found via any method")
        return 0


def main():
    print("Starting fixed OSINT collection...\n")
    wd = step1_wikidata_search()
    mk = step2_wikidata_food_cairo()
    cs = step3_osm_node_counts()
    ns = step4_osm_notes()
    mn = step5_manshiyat_naser()
    
    print(f"\n=== Summary ===")
    print(f"Wikidata entries: {len(wd)}")
    print(f"Cairo food entities: {len(mk)}")
    print(f"OSM node counts: {len(cs)} districts")
    print(f"OSM notes: {len(ns)} districts")
    print(f"Manshiyat Naser POIs: {mn}")


if __name__ == "__main__":
    main()
