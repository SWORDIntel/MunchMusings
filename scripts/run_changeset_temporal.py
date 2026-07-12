#!/usr/bin/env python3
"""Fix: OSM changeset temporal analysis using 'out meta;' syntax."""

import csv, json, time, urllib.request, urllib.parse
from pathlib import Path
from collections import defaultdict

REPO = Path(__file__).resolve().parent.parent
OVERPASS = "https://overpass-api.de/api/interpreter"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"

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
    query = f'[out:json][timeout:90];(node["shop"="bakery"]({s},{w},{n},{e});node["shop"="convenience"]({s},{w},{n},{e});node["shop"="supermarket"]({s},{w},{n},{e});node["amenity"="cafe"]({s},{w},{n},{e});node["shop"="confectionery"]({s},{w},{n},{e}));out meta;'
    
    print(f"{name}: querying food POIs with meta ... ", end="", flush=True)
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
        
        print(f"  Pre-2023: {pre_2023}, Post-2023: {post_2023}")
        for y in sorted(years.keys()):
            print(f"  {y}: {years[y]}")
        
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
print(f"\nSaved: {out_path}")
