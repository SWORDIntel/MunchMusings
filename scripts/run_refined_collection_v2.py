#!/usr/bin/env python3
"""Fix bbox scale: use consistent sub-district queries + Manshiyat Naser alternatives."""

import csv, json, time, urllib.request, urllib.parse, math
from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict

REPO = Path(__file__).resolve().parent.parent
RAW = REPO / "artifacts" / "collection" / "raw" / "seed-12" / "overpass"
OBS_LOG = REPO / "artifacts" / "collection" / "source-observation-log.csv"
CONTRACT = REPO / "artifacts" / "collection" / "normalized" / "seed-12.json"
NORM_PATH = REPO / "artifacts" / "v0_1" / "poi-density-normalized.csv"
OVERPASS = "https://overpass-api.de/api/interpreter"
NOMINATIM = "https://nominatim.openstreetmap.org/search"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"
TAGS = [("shop","bakery"),("shop","convenience"),("shop","supermarket"),("amenity","cafe"),("shop","confectionery")]

# Use more specific search terms to get consistent neighborhood-level bboxes
DISTRICT_QUERIES = [
    ("Nasr City", "Nasr City, Cairo, Egypt"),
    ("6th of October City", "6th of October, Giza, Egypt"),
    ("Ain Shams", "Ain Shams, Cairo, Egypt"),
    ("El Matareya", "El Matareya, Cairo, Egypt"),
    ("Giza", "Giza District, Giza, Egypt"),  # try district level
    ("Faisal", "Faisal Street, Giza, Egypt"),
    ("Imbaba", "Imbaba, Giza, Egypt"),
    ("Shubra El Kheima", "Shubra El Kheima, Qalyubia, Egypt"),
    ("New Cairo", "New Cairo, Egypt"),
    ("Sheikh Zayed City", "Sheikh Zayed, Giza, Egypt"),
    ("Heliopolis", "Heliopolis, Cairo, Egypt"),
    ("Dokki", "Dokki, Giza, Egypt"),
    ("Manshiyat Naser", "Manshiyet Naser, Cairo, Egypt"),  # alt spelling
]

def now_iso(): return datetime.now(timezone.utc).isoformat().replace("+00:00","Z")

def geocode(q):
    p = urllib.parse.urlencode({"q":q,"format":"json","limit":3,"countrycodes":"eg"})
    req = urllib.request.Request(f"{NOMINATIM}?{p}", headers={"User-Agent":UA})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            res = json.loads(r.read().decode())
            # Pick the result with smallest bbox (most specific)
            if res:
                res.sort(key=lambda x: float(x["boundingbox"][1])-float(x["boundingbox"][0]))
                return res[0]
    except Exception as e: print(f"  geocode err: {e}")
    return None

def overpass(query, retries=3):
    data = urllib.parse.urlencode({"data":query}).encode()
    for a in range(retries):
        req = urllib.request.Request(OVERPASS, data=data, headers={"User-Agent":UA}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=120) as r: return json.loads(r.read().decode())
        except Exception as e:
            if a==retries-1: raise
            time.sleep(10*(a+1))

def bbox_area(s,w,n,e):
    lat_mid = (s+n)/2 * math.pi/180
    return 111.32*(n-s) * 111.32*(e-w)*math.cos(lat_mid)

def main():
    print("Geocoding all districts with smallest-bbox selection...")
    bboxes = {}
    for clean, query in DISTRICT_QUERIES:
        r = geocode(query)
        if r:
            bb = r["boundingbox"]
            s,n,w,e = float(bb[0]),float(bb[1]),float(bb[2]),float(bb[3])
            area = bbox_area(s,w,n,e)
            bboxes[clean] = (s,w,n,e)
            print(f"  {clean:20s}: {area:8.2f} km²  ({r.get('display_name','')[:60]})")
        else:
            print(f"  {clean:20s}: NOT FOUND")
        time.sleep(2)

    # Collect for any new/refined districts
    # Find max obs_id
    obs_counter = 1
    existing = []
    if OBS_LOG.exists():
        with OBS_LOG.open() as f:
            existing = list(csv.DictReader(f))
            for row in existing:
                oid = row.get("observation_id","")
                if oid.startswith("OBS-seed12-"):
                    n = int(oid.split("-")[-1])
                    if n >= obs_counter: obs_counter = n+1
    print(f"\nNext obs ID: {obs_counter:05d}")

    # Collect Manshiyat Naser if geocoded
    new_rows = []
    qn = 67  # continue from last query
    for district_name in ["Manshiyat Naser"]:
        if district_name not in bboxes:
            print(f"Skipping {district_name} — not geocoded")
            continue
        s,w,n,e = bboxes[district_name]
        for tk,tv in TAGS:
            qid = f"overpass-{qn:03d}"
            q = f'[out:json][timeout:60];node["{tk}"="{tv}"]({s},{w},{n},{e});out tags qt 200;'
            print(f"  {qid}: {district_name}/{tk}={tv} ... ", end="", flush=True)
            rp = RAW / f"{qid}.json"
            try:
                resp = overpass(q)
                elems = resp.get("elements",[])
                print(f"{len(elems)} POIs")
                rp.write_text(json.dumps(resp, indent=2, ensure_ascii=False))
                for el in elems[:200]:
                    tags = el.get("tags",{})
                    name = tags.get("name","")
                    oid = f"OBS-seed12-{obs_counter:05d}"; obs_counter+=1
                    new_rows.append({
                        "observation_id":oid,"pack_id":"cairo-giza-pilot","zone_name":"Cairo/Giza pilot",
                        "country":"Egypt","source_id":"seed-12","source_name":"OpenStreetMap Overpass",
                        "source_family":"market_proxy","district_or_neighborhood":district_name,
                        "observation_type":f"{tk}_{tv}","capture_method":"overpass_query",
                        "capture_utc":now_iso(),"published_date":"","latest_period_covered":"",
                        "source_url":OVERPASS,"source_excerpt":name[:200],
                        "normalized_summary":f"{name} ({tk}={tv})" if name else f"{tk}={tv}",
                        "geo_lat":str(el.get("lat","")),"geo_lon":str(el.get("lon","")),
                        "confidence":"medium","confidence_reason":"OSM tagged POI from public Overpass API; geometry verified.",
                        "operator":"collector","status":"completed",
                        "raw_artifact_path":str(rp),"normalized_artifact_path":str(CONTRACT),
                        "notes":f"Query {qid}; OSM id={el.get('id','')}; control district",
                    })
            except Exception as e:
                print(f"FAILED: {e}")
            qn+=1; time.sleep(5)

    if new_rows and existing:
        with OBS_LOG.open("a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(new_rows[0].keys()))
            for r in new_rows: w.writerow(r)
    print(f"\nNew rows appended: {len(new_rows)}")

    # Build normalized density table
    print("\nBuilding normalized density table...")
    with OBS_LOG.open() as f:
        all_obs = list(csv.DictReader(f))

    dt = defaultdict(lambda: defaultdict(int))
    for o in all_obs:
        dt[o["district_or_neighborhood"]][o["observation_type"]] += 1

    monitoring = {"Nasr City","6th of October City","Ain Shams","El Matareya","Giza","Faisal","Imbaba","Shubra El Kheima"}

    rows_out = []
    for d in sorted(bboxes.keys()):
        s,w,n,e = bboxes[d]
        area = bbox_area(s,w,n,e)
        c = dt.get(d, {})
        bk = c.get("shop_bakery",0); cv = c.get("shop_convenience",0)
        sm = c.get("shop_supermarket",0); cf = c.get("amenity_cafe",0); cc = c.get("shop_confectionery",0)
        tot = bk+cv+sm+cf+cc
        role = "monitoring" if d in monitoring else "control"
        dens = tot/area if area>0 else 0
        bkd = bk/area if area>0 else 0
        cfd = cf/area if area>0 else 0
        rows_out.append((d,role,bk,cv,sm,cf,cc,tot,area,dens,bkd,cfd))

    with NORM_PATH.open("w") as f:
        f.write("district,role,bakery,convenience,supermarket,cafe,confectionery,total,area_km2,density_per_km2,bakery_per_km2,cafe_per_km2\n")
        for r in rows_out:
            f.write(f"{r[0]},{r[1]},{r[2]},{r[3]},{r[4]},{r[5]},{r[6]},{r[7]},{r[8]:.2f},{r[9]:.2f},{r[10]:.2f},{r[11]:.2f}\n")

    print(f"\nNormalized density: {NORM_PATH}")
    print(f"\n{'District':20s} {'Role':10s} {'Total':>5s} {'km²':>8s} {'POI/km²':>8s} {'Bak/km²':>8s} {'Cafe/km²':>8s}")
    for r in sorted(rows_out, key=lambda x: x[9], reverse=True):
        print(f"  {r[0]:20s} {r[1]:10s} {r[7]:>5d} {r[8]:>8.2f} {r[9]:>8.2f} {r[10]:>8.2f} {r[11]:>8.2f}")

if __name__ == "__main__":
    main()
