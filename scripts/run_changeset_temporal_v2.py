#!/usr/bin/env python3
"""Changeset temporal analysis: query each tag separately with 'out meta;' to get timestamps."""

import csv, json, time, urllib.request, urllib.parse
from pathlib import Path
from collections import defaultdict

REPO = Path(__file__).resolve().parent.parent
OVERPASS = "https://overpass-api.de/api/interpreter"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"
TAGS = [("shop","bakery"),("shop","convenience"),("shop","supermarket"),("amenity","cafe"),("shop","confectionery")]

def overpass_post(query, retries=3):
    data = urllib.parse.urlencode({"data": query}).encode()
    for a in range(retries):
        try:
            req = urllib.request.Request(OVERPASS, data=data, headers={"User-Agent": UA}, method="POST")
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as e:
            if a == retries-1: raise
            time.sleep(10*(a+1))

# Use tighter bboxes matching the original collection
districts = [
    ("Nasr City", 30.03, 31.32, 30.08, 31.37),
    ("Dokki", 30.02, 31.19, 30.06, 31.23),
    ("Heliopolis", 30.07, 31.31, 30.11, 31.36),
    ("Imbaba", 30.04, 31.20, 30.08, 31.24),
    ("Ain Shams", 30.06, 31.30, 30.10, 31.34),
    ("Shubra El Kheima", 30.10, 31.22, 30.16, 31.28),
]

results = []
for name, s, w, n, e in districts:
    print(f"\n{name}:")
    all_elems = []
    for tk, tv in TAGS:
        query = f'[out:json][timeout:60];node["{tk}"="{tv}"]({s},{w},{n},{e});out meta;'
        print(f"  {tk}={tv} ... ", end="", flush=True)
        try:
            resp = overpass_post(query)
            elems = resp.get("elements", [])
            print(f"{len(elems)} POIs")
            all_elems.extend(elems)
        except Exception as e:
            print(f"FAILED: {e}")
        time.sleep(3)
    
    years = defaultdict(int)
    for el in all_elems:
        ts = el.get("timestamp", "")
        if ts:
            years[ts[:4]] += 1
    
    pre_2023 = sum(v for k, v in years.items() if k < "2023")
    post_2023 = sum(v for k, v in years.items() if k >= "2023")
    
    print(f"  Total: {len(all_elems)} POIs")
    print(f"  Pre-2023: {pre_2023}, Post-2023: {post_2023}")
    for y in sorted(years.keys()):
        print(f"  {y}: {years[y]}")
    
    results.append({
        "district": name,
        "total_food_pois": len(all_elems),
        "pre_2023": pre_2023,
        "post_2023": post_2023,
        "year_breakdown": json.dumps(dict(sorted(years.items()))),
    })
    time.sleep(5)

out_path = REPO / "artifacts" / "v0_1" / "osm-changeset-temporal.csv"
with out_path.open("w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["district", "total_food_pois", "pre_2023", "post_2023", "year_breakdown"])
    w.writeheader()
    w.writerows(results)
print(f"\nSaved: {out_path}")
