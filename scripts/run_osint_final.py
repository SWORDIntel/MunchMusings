#!/usr/bin/env python3
"""Phase 3 final: changeset temporal, Manshiyat Naser area query, Imbaba deep-dive, Egyptian open data check."""

import csv, json, time, urllib.request, urllib.parse
from pathlib import Path
from collections import defaultdict

REPO = Path(__file__).resolve().parent.parent
RAW = REPO / "artifacts" / "collection" / "raw" / "seed-12" / "overpass"
OVERPASS = "https://overpass-api.de/api/interpreter"
WIKIDATA = "https://query.wikidata.org/sparql"
NOMINATIM = "https://nominatim.openstreetmap.org/search"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"
TAGS = [("shop","bakery"),("shop","convenience"),("shop","supermarket"),("amenity","cafe"),("shop","confectionery")]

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
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode("utf-8"))

def nominatim_lookup(q):
    p = urllib.parse.urlencode({"q": q, "format": "json", "limit": 1, "countrycodes": "eg"})
    try:
        req = urllib.request.Request(f"{NOMINATIM}?{p}", headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=30) as r:
            res = json.loads(r.read().decode())
            return res[0] if res else None
    except: return None


# === Step 1: Changeset temporal analysis (fixed syntax) ===
def step1_changeset_temporal():
    print("=== Step 1: Changeset temporal analysis ===")
    districts = [
        ("Nasr City", 30.05, 31.34, 0.05),
        ("Dokki", 30.04, 31.21, 0.03),
        ("Heliopolis", 30.09, 31.34, 0.03),
        ("Imbaba", 30.06, 31.22, 0.03),
        ("Ain Shams", 30.08, 31.32, 0.03),
        ("Shubra El Kheima", 30.13, 31.25, 0.05),
    ]
    
    results = []
    for name, lat, lon, rad in districts:
        s, n = lat - rad, lat + rad
        w, e = lon - rad, lon + rad
        # Use 'out meta;' to get timestamps
        query = f'[out:json][timeout:90];(node["shop"="bakery"]({s},{w},{n},{e});node["shop"="convenience"]({s},{w},{n},{e});node["shop"="supermarket"]({s},{w},{n},{e});node["amenity"="cafe"]({s},{w},{n},{e});node["shop"="confectionery"]({s},{w},{n},{e}));out meta;'
        
        print(f"  {name}: querying food POIs with meta ... ", end="", flush=True)
        try:
            resp = overpass_post(query)
            elems = resp.get("elements", [])
            print(f"{len(elems)} POIs")
            
            years = defaultdict(int)
            for el in elems:
                ts = el.get("timestamp", "")
                if ts:
                    year = ts[:4]
                    years[year] += 1
            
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
                "year_breakdown": json.dumps(dict(sorted(years.items()))),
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


# === Step 2: Manshiyat Naser OSM relation + area-based Overpass ===
def step2_manshiyat_naser_area():
    print("\n=== Step 2: Manshiyat Naser area-based Overpass ===")
    # Query Wikidata for OSM relation ID
    sparql = """
SELECT ?item ?itemLabel ?osmRel ?coord WHERE {
  ?item rdfs:label "Manshiyat Nasser"@en .
  ?item wdt:P17 wd:Q79 .
  OPTIONAL { ?item wdt:P402 ?osmRel. }
  OPTIONAL { ?item wdt:P625 ?coord. }
  SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
}
LIMIT 5
"""
    osm_rel = None
    try:
        results = wikidata_sparql(sparql)
        for b in results.get("results", {}).get("bindings", []):
            rel = b.get("osmRel", {}).get("value", "")
            qid = b.get("item", {}).get("value", "").split("/")[-1]
            print(f"  Wikidata: {b.get('itemLabel',{}).get('value','')} ({qid})")
            if rel:
                osm_rel = int(rel)
                print(f"  OSM relation ID: {osm_rel}")
                break
    except Exception as e:
        print(f"  Wikidata lookup failed: {e}")
    
    if osm_rel:
        area_id = 3600000000 + osm_rel
        print(f"  Using Overpass area({area_id})")
        
        total = 0
        by_tag = {}
        for tk, tv in TAGS:
            query = f'[out:json][timeout:60];area({area_id})->.a;node["{tk}"="{tv}"](area.a);out tags qt 500;'
            print(f"  {tk}={tv} ... ", end="", flush=True)
            try:
                resp = overpass_post(query)
                elems = resp.get("elements", [])
                count = len(elems)
                print(f"{count}")
                by_tag[f"{tk}_{tv}"] = count
                total += count
                if count > 0:
                    rp = RAW / f"manshiyat-area-{tk}-{tv}.json"
                    rp.write_text(json.dumps(resp, indent=2, ensure_ascii=False))
            except Exception as e:
                print(f"FAILED: {e}")
                by_tag[f"{tk}_{tv}"] = 0
            time.sleep(5)
        
        print(f"\n  Manshiyat Naser area-based total: {total}")
        print(f"  Previous bbox-based: 2")
        return {"total": total, "by_tag": by_tag, "osm_rel": osm_rel}
    else:
        # Fallback: try Nominatim with area
        print("  No OSM relation in Wikidata, trying wider Nominatim bbox...")
        r = nominatim_lookup("Manshiyat Naser, Cairo, Egypt")
        if not r:
            r = nominatim_lookup("Manshiet Nasser, Cairo, Egypt")
        if r:
            bb = r["boundingbox"]
            s, n, w, e = float(bb[0]), float(bb[1]), float(bb[2]), float(bb[3])
            print(f"  Nominatim bbox: {s:.4f},{w:.4f},{n:.4f},{e:.4f}")
            
            total = 0
            for tk, tv in TAGS:
                query = f'[out:json][timeout:60];node["{tk}"="{tv}"]({s},{w},{n},{e});out tags qt 500;'
                print(f"  {tk}={tv} ... ", end="", flush=True)
                try:
                    resp = overpass_post(query)
                    elems = resp.get("elements", [])
                    count = len(elems)
                    print(f"{count}")
                    total += count
                    if count > 0:
                        rp = RAW / f"manshiyat-wide-{tk}-{tv}.json"
                        rp.write_text(json.dumps(resp, indent=2, ensure_ascii=False))
                except Exception as e:
                    print(f"FAILED: {e}")
                time.sleep(5)
            
            print(f"\n  Manshiyat Naser wider bbox total: {total}")
            return {"total": total, "by_tag": {}, "osm_rel": None, "bbox": [s,w,n,e]}
        else:
            print("  Manshiyat Naser not found via Nominatim either")
            return None


# === Step 3: Imbaba detailed collection ===
def step3_imbaba_deepdive():
    print("\n=== Step 3: Imbaba detailed food-POI collection ===")
    r = nominatim_lookup("Imbaba, Giza, Egypt")
    if r:
        bb = r["boundingbox"]
        s, n, w, e = float(bb[0]), float(bb[1]), float(bb[2]), float(bb[3])
        print(f"  Imbaba bbox: {s:.4f},{w:.4f},{n:.4f},{e:.4f}")
        
        total = 0
        by_tag = {}
        for tk, tv in TAGS:
            query = f'[out:json][timeout:60];node["{tk}"="{tv}"]({s},{w},{n},{e});out meta qt 500;'
            print(f"  {tk}={tv} ... ", end="", flush=True)
            try:
                resp = overpass_post(query)
                elems = resp.get("elements", [])
                count = len(elems)
                print(f"{count}")
                by_tag[f"{tk}_{tv}"] = count
                total += count
                
                # Extract year breakdown
                years = defaultdict(int)
                for el in elems:
                    ts = el.get("timestamp", "")
                    if ts:
                        years[ts[:4]] += 1
                if years:
                    print(f"    Year breakdown: {dict(sorted(years.items()))}")
                
                if count > 0:
                    rp = RAW / f"imbaba-detailed-{tk}-{tv}.json"
                    rp.write_text(json.dumps(resp, indent=2, ensure_ascii=False))
            except Exception as e:
                print(f"FAILED: {e}")
                by_tag[f"{tk}_{tv}"] = 0
            time.sleep(5)
        
        # Node count
        query_nodes = f'[out:json][timeout:60];node({s},{w},{n},{e});out count;'
        try:
            resp = overpass_post(query_nodes)
            for el in resp.get("elements", []):
                if el.get("type") == "count":
                    nodes = int(el.get("tags", {}).get("nodes", 0))
                    ratio = total / nodes * 1000 if nodes > 0 else 0
                    print(f"\n  Imbaba: {total} food POIs / {nodes} nodes = {ratio:.2f}/1k")
                    print(f"  Comparison: Dokki 0.73/1k, Nasr City 1.73/1k, Heliopolis 2.09/1k")
        except: pass
        
        return {"total": total, "by_tag": by_tag}
    return None


# === Step 4: Egyptian open data portal check ===
def step4_egypt_open_data():
    print("\n=== Step 4: Egyptian open data portal check ===")
    portals = [
        ("Egypt Open Data", "https://data.gov.eg/"),
        ("CAPMAS Open Data", "https://www.capmas.gov.eg/"),
        ("Egypt Data Portal", "https://egypt.opendataforafrica.org/"),
    ]
    
    for name, url in portals:
        print(f"  Checking {name}: {url} ... ", end="", flush=True)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=15) as r:
                content = r.read().decode("utf-8", errors="ignore")
                # Check for business/food/retail data
                has_business = any(kw in content.lower() for kw in ["business", "retail", "food", "commercial", "register"])
                has_gis = any(kw in content.lower() for kw in ["gis", "spatial", "map", "district", "neighborhood"])
                print(f"OK (business={has_business}, gis={has_gis})")
        except Exception as e:
            print(f"FAILED: {e}")
    
    return True


# === Step 5: Nasr City Wikidata OSM relation check ===
def step5_nasr_city_relation():
    print("\n=== Step 5: Nasr City OSM relation lookup ===")
    # Try multiple Wikidata entries for Nasr City
    sparql = """
SELECT ?item ?itemLabel ?itemDescription ?osmRel ?coord WHERE {
  ?item rdfs:label "Nasr City"@en .
  ?item wdt:P17 wd:Q79 .
  OPTIONAL { ?item wdt:P402 ?osmRel. }
  OPTIONAL { ?item wdt:P625 ?coord. }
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
            coord = b.get("coord", {}).get("value", "")
            qid = b.get("item", {}).get("value", "").split("/")[-1]
            print(f"    {label} ({qid}) — {desc}")
            if rel:
                print(f"    OSM relation: {rel}")
                # Try area-based query
                area_id = 3600000000 + int(rel)
                print(f"    Testing area({area_id})...")
                query = f'[out:json][timeout:60];area({area_id})->.a;node["shop"]["name"](area.a);out tags qt 10;'
                try:
                    resp = overpass_post(query)
                    elems = resp.get("elements", [])
                    print(f"    Sample: {len(elems)} named shops in area")
                    if elems:
                        for el in elems[:3]:
                            print(f"      {el.get('tags',{}).get('name','')} ({el.get('tags',{}).get('shop','')})")
                except Exception as e:
                    print(f"    Area query failed: {e}")
            else:
                print(f"    No OSM relation linked")
    except Exception as e:
        print(f"  Failed: {e}")
    
    # Also try searching Overpass for Nasr City as a relation
    print("\n  Searching Overpass for Nasr City relation...")
    query = f'[out:json][timeout:60];relation["name"="Nasr City"]["admin_level"]["boundary"](29.9,31.2,30.2,31.5);out tags;'
    try:
        resp = overpass_post(query)
        elems = resp.get("elements", [])
        print(f"  Found {len(elems)} relations")
        for el in elems:
            tags = el.get("tags", {})
            print(f"    ID: {el.get('id')}, name: {tags.get('name','')}, admin_level: {tags.get('admin_level','')}, boundary: {tags.get('boundary','')}")
            if tags.get("admin_level") and tags.get("boundary"):
                area_id = 3600000000 + int(el.get("id"))
                print(f"    → Area ID: {area_id}")
                # Quick food POI test
                q2 = f'[out:json][timeout:60];area({area_id})->.a;node["shop"="bakery"](area.a);out tags qt 50;'
                resp2 = overpass_post(q2)
                bakeries = len(resp2.get("elements", []))
                print(f"    → Bakeries in area: {bakeries}")
                q3 = f'[out:json][timeout:60];area({area_id})->.a;node["shop"="supermarket"](area.a);out tags qt 50;'
                resp3 = overpass_post(q3)
                markets = len(resp3.get("elements", []))
                print(f"    → Supermarkets in area: {markets}")
                q4 = f'[out:json][timeout:60];area({area_id})->.a;node["amenity"="cafe"](area.a);out tags qt 50;'
                resp4 = overpass_post(q4)
                cafes = len(resp4.get("elements", []))
                print(f"    → Cafes in area: {cafes}")
                q5 = f'[out:json][timeout:60];area({area_id})->.a;node["shop"="convenience"](area.a);out tags qt 50;'
                resp5 = overpass_post(q5)
                conv = len(resp5.get("elements", []))
                print(f"    → Convenience in area: {conv}")
                q6 = f'[out:json][timeout:60];area({area_id})->.a;node["shop"="confectionery"](area.a);out tags qt 50;'
                resp6 = overpass_post(q6)
                conf = len(resp6.get("elements", []))
                print(f"    → Confectionery in area: {conf}")
                
                area_total = bakeries + markets + cafes + conv + conf
                print(f"\n    AREA-BASED TOTAL: {area_total}")
                print(f"    BBOX-BASED TOTAL: 82")
                print(f"    Ratio: {area_total/82*100:.1f}% of bbox count")
                
                # Save results
                area_result = {
                    "relation_id": el.get("id"),
                    "area_id": area_id,
                    "bakeries": bakeries,
                    "supermarkets": markets,
                    "cafes": cafes,
                    "convenience": conv,
                    "confectionery": conf,
                    "total": area_total,
                }
                rp = RAW / "nasr-city-area-query-result.json"
                rp.write_text(json.dumps(area_result, indent=2))
                print(f"    Saved: {rp}")
                return area_result
    except Exception as e:
        print(f"  Overpass relation search failed: {e}")
    
    return None


def main():
    print("Starting Phase 3 final collection...\n")
    
    s1 = step1_changeset_temporal()
    s2 = step2_manshiyat_naser_area()
    s3 = step3_imbaba_deepdive()
    s4 = step4_egypt_open_data()
    s5 = step5_nasr_city_relation()
    
    print(f"\n=== Summary ===")
    print(f"Changeset temporal: {len(s1)} districts")
    print(f"Manshiyat Naser area: {s2}")
    print(f"Imbaba deep-dive: {s3}")
    print(f"Egypt open data: {s4}")
    print(f"Nasr City relation: {s5}")


if __name__ == "__main__":
    main()
