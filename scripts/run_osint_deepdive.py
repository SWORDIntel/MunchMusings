#!/usr/bin/env python3
"""Phase 3 deep-dive: Wikidata area-based Overpass, Arabic Manshiyat Naser, changeset temporal, Heliopolis control, Geofabrik."""

import csv, json, time, urllib.request, urllib.parse
from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict

REPO = Path(__file__).resolve().parent.parent
RAW = REPO / "artifacts" / "collection" / "raw" / "seed-12" / "overpass"
OBS_LOG = REPO / "artifacts" / "collection" / "source-observation-log.csv"
CONTRACT = REPO / "artifacts" / "collection" / "normalized" / "seed-12.json"
OVERPASS = "https://overpass-api.de/api/interpreter"
WIKIDATA = "https://query.wikidata.org/sparql"
NOMINATIM = "https://nominatim.openstreetmap.org/search"
GEOFABRIK = "https://download.geofabrik.de/africa/egypt.html"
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
    except: return None


# === Step 1: Overpass area query using Wikidata relation for Nasr City ===
def step1_nasr_city_area_query():
    print("=== Step 1: Nasr City area-based Overpass query ===")
    # First, get the OSM relation ID for Nasr City from Wikidata
    sparql = """
SELECT ?item ?itemLabel ?osmRel WHERE {
  ?item rdfs:label "Nasr City"@en .
  ?item wdt:P17 wd:Q79 .
  OPTIONAL { ?item wdt:P402 ?osmRel. }
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
}
LIMIT 5
"""
    osm_rel_id = None
    try:
        results = wikidata_sparql(sparql)
        for b in results.get("results", {}).get("bindings", []):
            rel = b.get("osmRel", {}).get("value", "")
            if rel:
                osm_rel_id = int(rel)
                print(f"  OSM relation ID: {osm_rel_id}")
                break
    except Exception as e:
        print(f"  Wikidata OSM relation lookup failed: {e}")
    
    if not osm_rel_id:
        # Try Nominatim with area query
        print("  No OSM relation in Wikidata, trying Nominatim area lookup...")
        r = nominatim_lookup("Nasr City, Cairo, Egypt")
        if r:
            # Use the boundingbox for a tighter query
            bb = r["boundingbox"]
            s, n, w, e = float(bb[0]), float(bb[1]), float(bb[2]), float(bb[3])
            print(f"  Nominatim bbox: {s:.4f},{w:.4f},{n:.4f},{e:.4f}")
        else:
            print("  Nominatim failed too")
            return None
    else:
        # Use Overpass area query with relation ID
        area_id = 3600000000 + osm_rel_id
        print(f"  Using Overpass area({area_id}) for Nasr City")
        
        results = {}
        for tk, tv in TAGS:
            query = f'[out:json][timeout:60];area({area_id})->.a;node["{tk}"="{tv}"](area.a);out tags qt 500;'
            print(f"  {tk}={tv} ... ", end="", flush=True)
            try:
                resp = overpass_post(query)
                elems = resp.get("elements", [])
                print(f"{len(elems)} POIs")
                results[f"{tk}_{tv}"] = elems
                # Save raw
                rp = RAW / f"nasr-area-{tk}-{tv}.json"
                rp.write_text(json.dumps(resp, indent=2, ensure_ascii=False))
            except Exception as e:
                print(f"FAILED: {e}")
                results[f"{tk}_{tv}"] = []
            time.sleep(5)
        
        total = sum(len(v) for v in results.values())
        print(f"  Total Nasr City area-based POIs: {total}")
        
        # Compare with bbox-based count (82)
        print(f"  Previous bbox-based count: 82")
        print(f"  Area-based count: {total}")
        if total > 0:
            print(f"  Area query captures {total}/82 = {total/82*100:.1f}% of bbox count")
        
        return {"total": total, "by_tag": {k: len(v) for k, v in results.items()}, "osm_rel": osm_rel_id}
    
    return None


# === Step 2: Wikidata Arabic script search for Manshiyat Naser ===
def step2_manshiyat_naser_arabic():
    print("\n=== Step 2: Manshiyat Naser Arabic script search ===")
    # Try multiple Arabic transliterations
    arabic_names = ["منشأة ناصر", "منشية ناصر", "منشأ ناصر"]
    for name in arabic_names:
        sparql = f"""
SELECT ?item ?itemLabel ?itemDescription ?coord WHERE {{
  ?item rdfs:label "{name}"@ar .
  ?item wdt:P17 wd:Q79 .
  OPTIONAL {{ ?item wdt:P625 ?coord. }}
  SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en,ar". }}
}}
LIMIT 10
"""
        try:
            results = wikidata_sparql(sparql)
            bindings = results.get("results", {}).get("bindings", [])
            print(f"  '{name}': {len(bindings)} results")
            for b in bindings:
                label = b.get("itemLabel", {}).get("value", "")
                desc = b.get("itemDescription", {}).get("value", "")
                coord = b.get("coord", {}).get("value", "")
                qid = b.get("item", {}).get("value", "").split("/")[-1]
                print(f"    {label} ({qid}) — {desc} @ {coord[:40]}")
                if coord:
                    # Parse coordinate and try Overpass
                    coord_str = coord.replace("Point(", "").replace(")", "")
                    lon, lat = map(float, coord_str.split())
                    s, n = lat - 0.015, lat + 0.015
                    w, e = lon - 0.015, lon + 0.015
                    print(f"    Trying Overpass bbox ({s:.4f},{w:.4f},{n:.4f},{e:.4f})...")
                    pois = 0
                    for tk, tv in TAGS:
                        query = f'[out:json][timeout:30];node["{tk}"="{tv}"]({s},{w},{n},{e});out tags qt 100;'
                        try:
                            resp = overpass_post(query)
                            n_pois = len(resp.get("elements", []))
                            pois += n_pois
                            if n_pois > 0:
                                rp = RAW / f"manshiyat-{tk}-{tv}.json"
                                rp.write_text(json.dumps(resp, indent=2, ensure_ascii=False))
                                print(f"      {tk}={tv}: {n_pois} POIs")
                        except: pass
                        time.sleep(3)
                    print(f"    Total Manshiyat Naser POIs: {pois}")
                    return {"qid": qid, "coord": coord, "total_pois": pois}
        except Exception as e:
            print(f"  '{name}' failed: {e}")
    
    # Also try English "Manshiet Nasser" with P17 Egypt
    sparql2 = """
SELECT ?item ?itemLabel ?itemDescription ?coord WHERE {
  ?item rdfs:label "Manshiet Nasser"@en .
  ?item wdt:P17 wd:Q79 .
  OPTIONAL { ?item wdt:P625 ?coord. }
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
}
LIMIT 5
"""
    try:
        results = wikidata_sparql(sparql2)
        bindings = results.get("results", {}).get("bindings", [])
        print(f"  'Manshiet Nasser' (en): {len(bindings)} results")
        for b in bindings:
            label = b.get("itemLabel", {}).get("value", "")
            coord = b.get("coord", {}).get("value", "")
            qid = b.get("item", {}).get("value", "").split("/")[-1]
            print(f"    {label} ({qid}) @ {coord[:40]}")
    except: pass
    
    print("  Manshiyat Naser not found in Wikidata with any spelling")
    return None


# === Step 3: OSM changeset temporal analysis ===
def step3_changeset_temporal():
    print("\n=== Step 3: OSM changeset temporal analysis ===")
    # Use Overpass to get changeset dates for food POIs per district
    # This tells us WHEN food POIs were mapped — recent mapping may indicate new establishments
    districts = [
        ("Nasr City", 30.05, 31.34, 0.05),
        ("Dokki", 30.04, 31.21, 0.03),
        ("Heliopolis", 30.09, 31.34, 0.03),
        ("Imbaba", 30.06, 31.22, 0.03),
        ("Ain Shams", 30.08, 31.32, 0.03),
    ]
    
    results = []
    for name, lat, lon, rad in districts:
        s, n = lat - rad, lat + rad
        w, e = lon - rad, lon + rad
        # Get food POIs with timestamp (when they were last modified)
        query = f'[out:json][timeout:60];(node["shop"="bakery"]({s},{w},{n},{e});node["shop"="convenience"]({s},{w},{n},{e});node["shop"="supermarket"]({s},{w},{n},{e});node["amenity"="cafe"]({s},{w},{n},{e});node["shop"="confectionery"]({s},{w},{n},{e}));out t;'

        print(f"  {name}: querying food POIs with timestamps ... ", end="", flush=True)
        try:
            resp = overpass_post(query)
            elems = resp.get("elements", [])
            print(f"{len(elems)} POIs")
            
            # Extract timestamps
            years = defaultdict(int)
            for el in elems:
                ts = el.get("timestamp", "")
                if ts:
                    year = ts[:4]
                    years[year] += 1
            
            # Count pre-2023 vs post-2023 (Sudan conflict date)
            pre_2023 = sum(v for k, v in years.items() if k < "2023")
            post_2023 = sum(v for k, v in years.items() if k >= "2023")
            
            print(f"    Pre-2023: {pre_2023}, Post-2023: {post_2023}")
            for y in sorted(years.keys()):
                print(f"    {y}: {years[y]}")
            
            results.append({
                "district": name,
                "total_food_pois": len(elems),
                "pre_2023": pre_2023,
                "post_2023": post_2023,
                "year_breakdown": json.dumps(dict(years)),
            })
        except Exception as e:
            print(f"FAILED: {e}")
            results.append({"district": name, "total_food_pois": "error", "pre_2023": "", "post_2023": "", "year_breakdown": ""})
        time.sleep(5)
    
    out_path = REPO / "artifacts" / "v0_1" / "osm-changeset-temporal.csv"
    with out_path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["district", "total_food_pois", "pre_2023", "post_2023", "year_breakdown"])
        w.writeheader()
        w.writerows(results)
    print(f"  Saved: {out_path}")
    return results


# === Step 4: Heliopolis as additional control for Nasr City ===
def step4_heliopolis_control():
    print("\n=== Step 4: Heliopolis control comparison ===")
    # Heliopolis has 2.09 food POIs/1k nodes — highest coverage-adjusted ratio
    # Compare with Nasr City (1.72/1k) as same-tier neighborhood control
    r = nominatim_lookup("Heliopolis, Cairo, Egypt")
    if r:
        bb = r["boundingbox"]
        s, n, w, e = float(bb[0]), float(bb[1]), float(bb[2]), float(bb[3])
        print(f"  Heliopolis bbox: {s:.4f},{w:.4f},{n:.4f},{e:.4f}")
        
        total_pois = 0
        by_tag = {}
        for tk, tv in TAGS:
            query = f'[out:json][timeout:60];node["{tk}"="{tv}"]({s},{w},{n},{e});out tags qt 500;'
            print(f"  {tk}={tv} ... ", end="", flush=True)
            try:
                resp = overpass_post(query)
                elems = resp.get("elements", [])
                count = len(elems)
                print(f"{count}")
                by_tag[f"{tk}_{tv}"] = count
                total_pois += count
            except Exception as e:
                print(f"FAILED: {e}")
                by_tag[f"{tk}_{tv}"] = 0
            time.sleep(5)
        
        print(f"\n  Heliopolis total: {total_pois}")
        print(f"  Nasr City total: 82")
        print(f"  Heliopolis/Nasr ratio: {total_pois/82:.2f}x" if total_pois > 0 else "  N/A")
        
        # Node count comparison
        query_nodes = f'[out:json][timeout:60];node({s},{w},{n},{e});out count;'
        try:
            resp = overpass_post(query_nodes)
            nodes = 0
            for el in resp.get("elements", []):
                if el.get("type") == "count":
                    nodes = int(el.get("tags", {}).get("nodes", 0))
            print(f"  Heliopolis nodes: {nodes}")
            print(f"  Nasr City nodes: 47524")
            if nodes > 0:
                helio_ratio = total_pois / nodes * 1000
                nasr_ratio = 82 / 47524 * 1000
                print(f"  Heliopolis food POIs/1k nodes: {helio_ratio:.2f}")
                print(f"  Nasr City food POIs/1k nodes: {nasr_ratio:.2f}")
                print(f"  Ratio Nasr/Heliopolis: {nasr_ratio/helio_ratio:.2f}x")
        except: pass
        
        return {"total": total_pois, "by_tag": by_tag}
    return None


# === Step 5: Geofabrik Egypt extract check ===
def step5_geofabrik():
    print("\n=== Step 5: Geofabrik Egypt extract check ===")
    try:
        resp = http_get(GEOFABRIK, timeout=30)
        # Look for Egypt extract info
        if "egypt" in resp.lower():
            # Find download links
            import re
            links = re.findall(r'href="([^"]*egypt[^"]*\.osm[^"]*)"', resp, re.I)
            print(f"  Found {len(links)} Egypt extract links")
            for l in links[:5]:
                print(f"    {l}")
            
            # Check for sub-regions
            if "cairo" in resp.lower():
                print("  Cairo sub-region extract may be available")
            else:
                print("  No Cairo-specific sub-region extract")
            
            # Check file sizes
            sizes = re.findall(r'(\d+\.?\d*\s*[MG]B)', resp)
            if sizes:
                print(f"  Extract sizes found: {sizes[:5]}")
        else:
            print("  Egypt page not found or different structure")
        
        # Also check if there's a Cairo-specific extract
        cairo_url = "https://download.geofabrik.de/africa/egypt.html"
        print(f"  Checked: {cairo_url}")
        return True
    except Exception as e:
        print(f"  Geofabrik check failed: {e}")
        return False


def main():
    print("Starting Phase 3 deep-dive collection...\n")
    
    s1 = step1_nasr_city_area_query()
    s2 = step2_manshiyat_naser_arabic()
    s3 = step3_changeset_temporal()
    s4 = step4_heliopolis_control()
    s5 = step5_geofabrik()
    
    print(f"\n=== Summary ===")
    print(f"Nasr City area query: {s1}")
    print(f"Manshiyat Naser: {s2}")
    print(f"Changeset temporal: {len(s3)} districts")
    print(f"Heliopolis control: {s4}")
    print(f"Geofabrik: {s5}")


if __name__ == "__main__":
    main()
