#!/usr/bin/env python3
"""Phase 5: Changeset username analysis, Nasr City comparison, Ain Shams negative control, Wikidata Imbaba boundary."""

import csv, json, time, urllib.request, urllib.parse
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
    """Fetch changeset metadata from OSM API to get username."""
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
            }
    except Exception as exc:
        return {"id": cs_id, "error": str(exc)}

def wikidata_sparql(query):
    url = WIKIDATA + "?" + urllib.parse.urlencode({"format": "json", "query": query})
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode("utf-8"))

def collect_food_pois_with_meta(south, west, north, east):
    """Collect food POIs with meta (timestamps + changeset IDs)."""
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
    """Group by year and changeset, fetch usernames for top changesets."""
    by_year = defaultdict(lambda: defaultdict(int))
    by_changeset = defaultdict(list)
    for el in all_elems:
        ts = el.get("timestamp", "")
        cs = el.get("changeset", "")
        year = ts[:4] if ts else "unknown"
        by_year[year][cs] += 1
        if cs:
            by_changeset[cs].append(year)

    # Fetch usernames for top changesets in 2024 and 2020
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
    
    # Analyze unique contributors per year
    contributors_by_year = {}
    for year in ["2020", "2023", "2024", "2025"]:
        cs_year = by_year.get(year, {})
        if not cs_year:
            continue
        # Fetch all changeset usernames for this year
        users = set()
        for cs_id in cs_year:
            meta = fetch_osm_changeset(cs_id)
            if meta.get("user"):
                users.add(meta["user"])
        contributors_by_year[year] = list(users)
        print(f"\n  {label} {year}: {len(users)} unique contributors")
        time.sleep(0.5)
    
    results["contributors_by_year"] = contributors_by_year
    
    # Check overlap between 2020 and 2024 contributors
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
    print(f"\n  {label} contributor overlap 2020→2024: {len(overlap)} shared, {len(new_2024)} new")
    
    return results


# === Step 1: Imbaba changeset username analysis ===
def step1_imbaba_usernames():
    print("=== Step 1: Imbaba changeset username analysis ===")
    elems = collect_food_pois_with_meta(30.04, 31.20, 30.08, 31.24)
    print(f"  Total: {len(elems)} POIs")
    result = analyze_changesets(elems, "Imbaba")
    (ART / "imbaba-changeset-usernames.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'imbaba-changeset-usernames.json'}")
    return result

# === Step 2: Nasr City changeset contributor analysis ===
def step2_nasr_city_comparison():
    print("\n=== Step 2: Nasr City changeset contributor analysis ===")
    elems = collect_food_pois_with_meta(30.03, 31.32, 30.08, 31.37)
    print(f"  Total: {len(elems)} POIs")
    result = analyze_changesets(elems, "Nasr City")
    (ART / "nasr-city-changeset-usernames.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'nasr-city-changeset-usernames.json'}")
    return result

# === Step 3: Ain Shams negative control ===
def step3_ain_shams_control():
    print("\n=== Step 3: Ain Shams negative control ===")
    elems = collect_food_pois_with_meta(30.06, 31.30, 30.10, 31.34)
    print(f"  Total: {len(elems)} POIs")
    result = analyze_changesets(elems, "Ain Shams")
    (ART / "ain-shams-changeset-usernames.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'ain-shams-changeset-usernames.json'}")
    return result

# === Step 4: Wikidata Imbaba boundary ===
def step4_wikidata_imbaba():
    print("\n=== Step 4: Wikidata Imbaba boundary lookup ===")
    sparql = """
SELECT ?item ?itemLabel ?itemDescription ?osmRel ?coord ?adminLevel WHERE {
  ?item rdfs:label "Imbaba"@en .
  ?item wdt:P17 wd:Q79 .
  OPTIONAL { ?item wdt:P402 ?osmRel. }
  OPTIONAL { ?item wdt:P625 ?coord. }
  OPTIONAL { ?item wdt:P131 ?adminLevel. }
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
}
LIMIT 10
"""
    try:
        results = wikidata_sparql(sparql)
        bindings = results.get("results", {}).get("bindings", [])
        print(f"  Found {len(bindings)} results")
        for b in bindings:
            label = b.get("itemLabel", {}).get("value", "")
            desc = b.get("itemDescription", {}).get("value", "")
            rel = b.get("osmRel", {}).get("value", "")
            qid = b.get("item", {}).get("value", "").split("/")[-1]
            print(f"    {label} ({qid}) — {desc}")
            if rel:
                print(f"    OSM relation: {rel}")
                # Test area-based query
                area_id = 3600000000 + int(rel)
                q = f'[out:json][timeout:30];area({area_id})->.a;node["shop"]["name"](area.a);out tags qt 5;'
                try:
                    resp = overpass_post(q)
                    shops = resp.get("elements", [])
                    print(f"    Sample shops in area: {len(shops)}")
                    for s in shops[:3]:
                        print(f"      {s.get('tags',{}).get('name','')} ({s.get('tags',{}).get('shop','')})")
                except Exception as exc:
                    print(f"    Area query failed: {exc}")
            else:
                print(f"    No OSM relation linked")
        
        # Also search Overpass for Imbaba relation
        print("\n  Searching Overpass for Imbaba relation...")
        q = f'[out:json][timeout:60];relation["name"~"[Ii]mbaba"]["admin_level"](29.9,31.0,30.3,31.5);out tags;'
        try:
            resp = overpass_post(q)
            rels = resp.get("elements", [])
            print(f"  Found {len(rels)} relations")
            for el in rels:
                tags = el.get("tags", {})
                print(f"    ID={el['id']} name={tags.get('name','')} admin_level={tags.get('admin_level','')} type={tags.get('type','')}")
                if tags.get("type") == "boundary":
                    area_id = 3600000000 + el["id"]
                    # Count food POIs in area
                    total = 0
                    for tk, tv in TAGS:
                        q2 = f'[out:json][timeout:30];area({area_id})->.a;node["{tk}"="{tv}"](area.a);out count;'
                        try:
                            resp2 = overpass_post(q2)
                            for e2 in resp2.get("elements", []):
                                if e2.get("type") == "count":
                                    c = int(e2["tags"].get("tags", 0))
                                    total += c
                                    print(f"      {tk}={tv}: {c}")
                        except: pass
                        time.sleep(2)
                    print(f"    AREA-BASED TOTAL: {total} food POIs")
                    print(f"    BBOX-BASED TOTAL: 132 food POIs")
        except Exception as exc:
            print(f"  Overpass relation search failed: {exc}")
        
        return bindings
    except Exception as exc:
        print(f"  Failed: {exc}")
        return None

# === Step 5: Geofabrik PBF metadata ===
def step5_geofabrik():
    print("\n=== Step 5: Geofabrik Egypt PBF metadata ===")
    try:
        req = urllib.request.Request("https://download.geofabrik.de/africa/egyetp.html", headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=15) as r:
            html = r.read().decode("utf-8", errors="ignore")
        import re
        # Find PBF download link and size
        pbf_match = re.search(r'href="([^"]+\.osm\.pbf)"', html)
        size_match = re.search(r'(\d+\.?\d*\s*[MG]B)', html)
        if pbf_match:
            pbf_url = pbf_match.group(1)
            if not pbf_url.startswith("http"):
                pbf_url = "https://download.geofabrik.de" + pbf_url
            print(f"  PBF URL: {pbf_url}")
        if size_match:
            print(f"  Size: {size_match.group(1)}")
        # Check for poly file (boundary)
        poly_match = re.search(r'href="([^"]+\.poly)"', html)
        if poly_match:
            print(f"  Poly file: {poly_match.group(1)}")
        return {"pbf_url": pbf_url if pbf_match else None, "size": size_match.group(1) if size_match else None}
    except Exception as exc:
        print(f"  FAILED: {exc}")
        return None


def main():
    print("Phase 5 collection...\n")
    s1 = step1_imbaba_usernames()
    s2 = step2_nasr_city_comparison()
    s3 = step3_ain_shams_control()
    s4 = step4_wikidata_imbaba()
    s5 = step5_geofabrik()
    
    # Save summary
    summary = {
        "imbaba_usernames": s1,
        "nasr_city_comparison": s2,
        "ain_shams_control": s3,
        "wikidata_imbaba": s4,
        "geofabrik": s5,
    }
    (ART / "phase5-collection-summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"\nSaved: {ART / 'phase5-collection-summary.json'}")

if __name__ == "__main__":
    main()
