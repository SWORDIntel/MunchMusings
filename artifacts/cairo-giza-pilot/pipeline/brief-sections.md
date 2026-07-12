## Pipeline-Generated Scores

| ID | District | Score | Label | 2024 Spike | Total POIs | Key Gates |
|---|---|---|---|---|---|---|
| EGY-A-005 | Imbaba | 68 | tentative | 23 | 128 | 11 failed |
| EGY-A-003 | Nasr City | 65 | tentative | 7 | 261 | 13 failed |
| - | Ain Shams | 65 | tentative | 3 | 182 | 14 failed |
| EGY-A-002 | Shubra El Kheima | 65 | tentative | 2 | 91 | 9 failed |
| EGY-A-001 | Giza/Faisal | 65 | tentative | 15 | 134 | 17 failed |
| EGY-A-004 | 6th of October | 65 | tentative | 6 | 49 | 14 failed |

### Per-District Quality Gate Details

#### Imbaba (score 68, tentative)

- **bbox_sanity** [info]: PASS — Bbox area 17 km² within limits
- **coverage_floor** [info]: PASS — 118682 total nodes — sufficient coverage
- **campaign_dominance_2014** [warning]: FAIL — Year 2014: moftasa contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2015** [warning]: FAIL — Year 2015: edwardsaid contributed 62.5% of POIs — mapping campaign detected
- **campaign_dominance_2009** [warning]: FAIL — Year 2009: Metehyi contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2013** [warning]: FAIL — Year 2013: ArthurLeggewie contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2023** [info]: PASS — Year 2023: top contributor tg4567 at 33.3% — no campaign
- **campaign_dominance_2024** [info]: PASS — Year 2024: top contributor tanzwiese at 43.5% — no campaign
- **campaign_dominance_2020** [warning]: FAIL — Year 2020: MustafaQasim contributed 60.5% of POIs — mapping campaign detected
- **campaign_dominance_2012** [warning]: FAIL — Year 2012: mikelmaron contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2021** [warning]: FAIL — Year 2021: Yamílo contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2017** [info]: PASS — Year 2017: top contributor andreasrohnerdotnet at 33.3% — no campaign
- **campaign_dominance_2025** [info]: PASS — Year 2025: top contributor moftasa at 44.4% — no campaign
- **campaign_dominance_2019** [info]: PASS — Year 2019: top contributor abdoahmed547 at 42.9% — no campaign
- **campaign_dominance_2016** [info]: PASS — Year 2016: top contributor Jotam at 25.0% — no campaign
- **campaign_dominance_2018** [warning]: FAIL — Year 2018: Erik Kronstein contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2022** [warning]: FAIL — Year 2022: Msalmanq contributed 66.7% of POIs — mapping campaign detected
- **campaign_dominance_2026** [info]: PASS — Year 2026: top contributor Eslam_Elsayed at 20.0% — no campaign
- **keyword_mismatch** [warning]: FAIL — 0 hypothesis keyword matches in 40 post-baseline POI names — causal link to hypothesis is weak
- **control_differential** [warning]: FAIL — 2024 spike 23 is only 1.2x max control (19) — below threshold 2.0x
- **mapper_types** [info]: PASS — Mapper mix: remote, unknown, local, campaign
- **overpass_freshness** [info]: PASS — Overpass freshness check skipped (no live count provided)
- **pbf_overpass_divergence** [info]: PASS — Cross-validation skipped (no Overpass count provided)
- **cross_source_divergence** [info]: PASS — OSM (128) vs Google (157) divergence 22.7% within 50% threshold
- **Penalties**: -17 (campaign_dominance=-4; keyword_mismatch=-5; no_control_differential=-3; single_source=-5)

#### Nasr City (score 65, tentative)

- **bbox_sanity** [info]: PASS — Bbox area 107 km² within limits
- **coverage_floor** [info]: PASS — 244883 total nodes — sufficient coverage
- **campaign_dominance_2022** [info]: PASS — Year 2022: top contributor imamapperguy at 22.2% — no campaign
- **campaign_dominance_2010** [warning]: FAIL — Year 2010: Metehyi contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2009** [info]: PASS — Year 2009: top contributor matata at 42.9% — no campaign
- **campaign_dominance_2019** [info]: PASS — Year 2019: top contributor Mohamed_Gamal at 28.6% — no campaign
- **campaign_dominance_2018** [warning]: FAIL — Year 2018: sedas contributed 61.5% of POIs — mapping campaign detected
- **campaign_dominance_2023** [info]: PASS — Year 2023: top contributor thebiblelover7 at 25.0% — no campaign
- **campaign_dominance_2011** [warning]: FAIL — Year 2011: seacopotan contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2020** [warning]: FAIL — Year 2020: MustafaQasim contributed 94.2% of POIs — mapping campaign detected
- **campaign_dominance_2012** [warning]: FAIL — Year 2012: FidelCastro contributed 66.7% of POIs — mapping campaign detected
- **campaign_dominance_2013** [warning]: FAIL — Year 2013: FidelCastro contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2015** [warning]: FAIL — Year 2015: Herrcule contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2017** [info]: PASS — Year 2017: top contributor Sharif El Komi at 25.0% — no campaign
- **campaign_dominance_2026** [info]: PASS — Year 2026: top contributor mohamedd_ahmed at 28.6% — no campaign
- **campaign_dominance_2016** [warning]: FAIL — Year 2016: Tarek Osama contributed 57.1% of POIs — mapping campaign detected
- **campaign_dominance_2024** [info]: PASS — Year 2024: top contributor Aya Samir at 14.3% — no campaign
- **campaign_dominance_2021** [warning]: FAIL — Year 2021: Msalmanq contributed 57.1% of POIs — mapping campaign detected
- **campaign_dominance_2025** [warning]: FAIL — Year 2025: A good lad contributed 66.7% of POIs — mapping campaign detected
- **keyword_mismatch** [warning]: FAIL — 0 hypothesis keyword matches in 35 post-baseline POI names — causal link to hypothesis is weak
- **control_differential** [warning]: FAIL — 2024 spike 7 is only 0.4x max control (19) — below threshold 2.0x
- **mapper_types** [info]: PASS — Mapper mix: unknown, remote, local, campaign
- **overpass_freshness** [info]: PASS — Overpass freshness check skipped (no live count provided)
- **pbf_overpass_divergence** [info]: PASS — Cross-validation skipped (no Overpass count provided)
- **cross_source_divergence** [warning]: FAIL — OSM (261) vs Google (889) divergence 240.6% exceeds 50% — OSM may be under-mapped
- **Penalties**: -20 (campaign_dominance=-4; keyword_mismatch=-5; no_control_differential=-3; cross_source_divergence=-3; single_source=-5)

#### Ain Shams (score 65, tentative)

- **bbox_sanity** [info]: PASS — Bbox area 38 km² within limits
- **coverage_floor** [info]: PASS — 139109 total nodes — sufficient coverage
- **campaign_dominance_2022** [info]: PASS — Year 2022: top contributor Captain Maper at 27.3% — no campaign
- **campaign_dominance_2010** [warning]: FAIL — Year 2010: Metehyi contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2009** [info]: PASS — Year 2009: top contributor matata at 42.9% — no campaign
- **campaign_dominance_2019** [info]: PASS — Year 2019: top contributor ashs_as at 25.0% — no campaign
- **campaign_dominance_2018** [warning]: FAIL — Year 2018: sedas contributed 58.3% of POIs — mapping campaign detected
- **campaign_dominance_2023** [info]: PASS — Year 2023: top contributor thebiblelover7 at 28.6% — no campaign
- **campaign_dominance_2011** [warning]: FAIL — Year 2011: seacopotan contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2020** [warning]: FAIL — Year 2020: MustafaQasim contributed 89.6% of POIs — mapping campaign detected
- **campaign_dominance_2012** [warning]: FAIL — Year 2012: FidelCastro contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2013** [warning]: FAIL — Year 2013: FidelCastro contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2015** [warning]: FAIL — Year 2015: Aboutera contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2016** [warning]: FAIL — Year 2016: hsabrey contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2017** [warning]: FAIL — Year 2017: Sharif El Komi contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2021** [warning]: FAIL — Year 2021: Msalmanq contributed 66.7% of POIs — mapping campaign detected
- **campaign_dominance_2026** [info]: PASS — Year 2026: top contributor mohamedd_ahmed at 36.4% — no campaign
- **campaign_dominance_2024** [info]: PASS — Year 2024: top contributor u1009 at 33.3% — no campaign
- **campaign_dominance_2025** [warning]: FAIL — Year 2025: A good lad contributed 66.7% of POIs — mapping campaign detected
- **keyword_mismatch** [warning]: FAIL — 0 hypothesis keyword matches in 27 post-baseline POI names — causal link to hypothesis is weak
- **control_differential** [warning]: FAIL — 2024 spike 3 is only 0.2x max control (19) — below threshold 2.0x
- **mapper_types** [info]: PASS — Mapper mix: remote, unknown, local, campaign
- **overpass_freshness** [info]: PASS — Overpass freshness check skipped (no live count provided)
- **pbf_overpass_divergence** [info]: PASS — Cross-validation skipped (no Overpass count provided)
- **cross_source_divergence** [warning]: FAIL — OSM (182) vs Google (359) divergence 97.3% exceeds 50% — OSM may be under-mapped
- **Penalties**: -20 (campaign_dominance=-4; keyword_mismatch=-5; no_control_differential=-3; cross_source_divergence=-3; single_source=-5)

#### Shubra El Kheima (score 65, tentative)

- **bbox_sanity** [info]: PASS — Bbox area 106 km² within limits
- **coverage_floor** [info]: PASS — 329723 total nodes — sufficient coverage
- **campaign_dominance_2020** [warning]: FAIL — Year 2020: MustafaQasim contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2016** [warning]: FAIL — Year 2016: Essa'm Abd-allah II contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2019** [info]: PASS — Year 2019: top contributor little_maper at 33.3% — no campaign
- **campaign_dominance_2017** [info]: PASS — Year 2017: top contributor Hadi Salem at 33.3% — no campaign
- **campaign_dominance_2022** [warning]: FAIL — Year 2022: Ehab Adel contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2023** [warning]: FAIL — Year 2023: أبو ادهم contributed 75.0% of POIs — mapping campaign detected
- **campaign_dominance_2024** [warning]: FAIL — Year 2024: mikimapbuilder contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2026** [warning]: FAIL — Year 2026: asabea contributed 50.0% of POIs — mapping campaign detected
- **keyword_mismatch** [warning]: FAIL — 0 hypothesis keyword matches in 8 post-baseline POI names — causal link to hypothesis is weak
- **control_differential** [warning]: FAIL — 2024 spike 2 is only 0.1x max control (19) — below threshold 2.0x
- **mapper_types** [info]: PASS — Mapper mix: unknown, remote, local, campaign
- **overpass_freshness** [info]: PASS — Overpass freshness check skipped (no live count provided)
- **pbf_overpass_divergence** [info]: PASS — Cross-validation skipped (no Overpass count provided)
- **cross_source_divergence** [warning]: FAIL — OSM (91) vs Google (924) divergence 915.4% exceeds 50% — OSM may be under-mapped
- **Penalties**: -20 (campaign_dominance=-4; keyword_mismatch=-5; no_control_differential=-3; cross_source_divergence=-3; single_source=-5)

#### Giza/Faisal (score 65, tentative)

- **bbox_sanity** [info]: PASS — Bbox area 38 km² within limits
- **coverage_floor** [info]: PASS — 211019 total nodes — sufficient coverage
- **campaign_dominance_2015** [warning]: FAIL — Year 2015: DesertMoh contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2012** [warning]: FAIL — Year 2012: FidelCastro contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2020** [warning]: FAIL — Year 2020: MustafaQasim contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2010** [warning]: FAIL — Year 2010: holgerd contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2025** [info]: PASS — Year 2025: top contributor Neonf at 44.4% — no campaign
- **campaign_dominance_2013** [warning]: FAIL — Year 2013: moftasa contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2022** [warning]: FAIL — Year 2022: said2022 contributed 53.8% of POIs — mapping campaign detected
- **campaign_dominance_2021** [warning]: FAIL — Year 2021: user_10417379 contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2014** [warning]: FAIL — Year 2014: moftasa contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2024** [warning]: FAIL — Year 2024: tanzwiese contributed 53.3% of POIs — mapping campaign detected
- **campaign_dominance_2016** [warning]: FAIL — Year 2016: Ahmed Refaat contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2019** [warning]: FAIL — Year 2019: emo_sami contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2017** [warning]: FAIL — Year 2017: hady roshdy contributed 66.7% of POIs — mapping campaign detected
- **campaign_dominance_2018** [warning]: FAIL — Year 2018: Erik Kronstein contributed 75.0% of POIs — mapping campaign detected
- **campaign_dominance_2023** [warning]: FAIL — Year 2023: Doaaelshishtawy contributed 76.9% of POIs — mapping campaign detected
- **campaign_dominance_2026** [info]: PASS — Year 2026: top contributor schoschi at 18.2% — no campaign
- **keyword_mismatch** [warning]: FAIL — 0 hypothesis keyword matches in 57 post-baseline POI names — causal link to hypothesis is weak
- **control_differential** [warning]: FAIL — 2024 spike 15 is only 0.8x max control (19) — below threshold 2.0x
- **mapper_types** [info]: PASS — Mapper mix: remote, unknown, local, campaign
- **overpass_freshness** [info]: PASS — Overpass freshness check skipped (no live count provided)
- **pbf_overpass_divergence** [info]: PASS — Cross-validation skipped (no Overpass count provided)
- **cross_source_divergence** [warning]: FAIL — OSM (134) vs Google (357) divergence 166.4% exceeds 50% — OSM may be under-mapped
- **Penalties**: -20 (campaign_dominance=-4; keyword_mismatch=-5; no_control_differential=-3; cross_source_divergence=-3; single_source=-5)

#### 6th of October (score 65, tentative)

- **bbox_sanity** [info]: PASS — Bbox area 141 km² within limits
- **coverage_floor** [info]: PASS — 288574 total nodes — sufficient coverage
- **campaign_dominance_2020** [warning]: FAIL — Year 2020: MustafaQasim contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2011** [warning]: FAIL — Year 2011: sika55 contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2010** [warning]: FAIL — Year 2010: thegazy contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2014** [warning]: FAIL — Year 2014: DesertMoh contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2025** [warning]: FAIL — Year 2025: moftasa contributed 60.0% of POIs — mapping campaign detected
- **campaign_dominance_2023** [warning]: FAIL — Year 2023: mego_map contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2015** [warning]: FAIL — Year 2015: wiiwii contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2019** [warning]: FAIL — Year 2019: Eslam_Fasih contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2024** [info]: PASS — Year 2024: top contributor ASamyDes at 33.3% — no campaign
- **campaign_dominance_2016** [warning]: FAIL — Year 2016: Hesham ibrahim contributed 100.0% of POIs — mapping campaign detected
- **campaign_dominance_2018** [warning]: FAIL — Year 2018: Nina Barasi contributed 50.0% of POIs — mapping campaign detected
- **campaign_dominance_2022** [info]: PASS — Year 2022: top contributor Blue98m at 40.0% — no campaign
- **campaign_dominance_2026** [warning]: FAIL — Year 2026: moftasa contributed 66.7% of POIs — mapping campaign detected
- **keyword_mismatch** [warning]: FAIL — 0 hypothesis keyword matches in 26 post-baseline POI names — causal link to hypothesis is weak
- **control_differential** [warning]: FAIL — 2024 spike 6 is only 0.3x max control (19) — below threshold 2.0x
- **mapper_types** [info]: PASS — Mapper mix: unknown, remote, local, campaign
- **overpass_freshness** [info]: PASS — Overpass freshness check skipped (no live count provided)
- **pbf_overpass_divergence** [info]: PASS — Cross-validation skipped (no Overpass count provided)
- **cross_source_divergence** [warning]: FAIL — OSM (49) vs Google (970) divergence 1879.6% exceeds 50% — OSM may be under-mapped
- **Penalties**: -20 (campaign_dominance=-4; keyword_mismatch=-5; no_control_differential=-3; cross_source_divergence=-3; single_source=-5)

### Mapper Profiles

#### Imbaba

- **Erik Kronstein** (uid=5136000): unknown — Zone activity 38%, inconclusive (9.5yr exp, 11/29 zone)
- **Stratokumulus** (uid=7923330): remote — 0 zone changesets, 8yr experienced mapper (8.3yr exp, 0/100 zone)
- **Yamílo** (uid=11332999): remote — 0 zone changesets, uses remote imagery sources (6.1yr exp, 0/100 zone)
- **Marsupium** (uid=753289): remote — 0 zone changesets, uses remote imagery sources (14.0yr exp, 0/100 zone)
- **BartemX** (uid=15967370): unknown — Zone activity 32%, inconclusive (4.1yr exp, 32/100 zone)
- **mosama2037** (uid=10361610): unknown — Zone activity 29%, inconclusive (6.7yr exp, 29/100 zone)
- **DesertMoh** (uid=661132): unknown — Zone activity 20%, inconclusive (14.2yr exp, 20/100 zone)
- **El-mastaba** (uid=16555661): local — Zone-active (100%) (4.0yr exp, 1/1 zone)
- **Eslam_Elsayed** (uid=14014476): unknown — No changesets fetched (4.9yr exp, 0/0 zone)
- **Jotam** (uid=768145): remote — 0 zone changesets, 14yr experienced mapper (13.9yr exp, 0/100 zone)
- **moftasa** (uid=354835): local — Zone-active (74%) with survey source (15.8yr exp, 74/100 zone)
- **Neonf** (uid=21218964): campaign — Low zone activity (0%), likely one-time import (2.3yr exp, 0/100 zone)
- **Allen2342** (uid=8960154): local — Zone-active (100%) (7.7yr exp, 10/10 zone)
- **mostafa elmankabady** (uid=4428060): local — Zone-active (80%) (9.9yr exp, 12/15 zone)
- **AhmadHB** (uid=10182045): remote — 0 zone changesets, uses remote imagery sources (6.9yr exp, 0/100 zone)
- **pigsonthewing** (uid=139424): remote — 0 zone changesets, 17yr experienced mapper (17.0yr exp, 0/100 zone)
- **Dabese** (uid=10082592): local — Zone-active (67%) (7.1yr exp, 4/6 zone)
- **mohamed refaai** (uid=4502177): local — Zone-active (100%) (9.9yr exp, 3/3 zone)
- **g1750** (uid=10536355): campaign — Low zone activity (1%), likely one-time import (6.6yr exp, 1/100 zone)
- **mohamed hesham** (uid=2810028): local — Zone-active (100%) (11.2yr exp, 8/8 zone)
- **Metehyi** (uid=11567): remote — 0 zone changesets, uses remote imagery sources (18.9yr exp, 0/100 zone)
- **tanzwiese** (uid=10107184): remote — 0 zone changesets, uses remote imagery sources (7.0yr exp, 0/100 zone)
- **mradwan** (uid=913853): local — Zone-active (50%) (13.8yr exp, 1/2 zone)
- **andreasrohnerdotnet** (uid=3347774): remote — 0 zone changesets, uses remote imagery sources (10.7yr exp, 0/100 zone)
- **ArthurLeggewie** (uid=1238079): local — Zone-active (74%) with survey source (13.4yr exp, 63/85 zone)
- **mattclld** (uid=6106305): unknown — Zone activity 18%, inconclusive (9.1yr exp, 18/100 zone)
- **MustafaQasim** (uid=9535554): remote — 0 zone changesets, uses remote imagery sources (7.3yr exp, 0/100 zone)
- **nona mostafa** (uid=9515203): remote — 0 zone changesets, uses remote imagery sources (7.3yr exp, 0/100 zone)
- **postsantu** (uid=7563588): unknown — Zone activity 25%, inconclusive (8.4yr exp, 1/4 zone)
- **FaresFaresEG** (uid=23991106): local — Zone-active (50%) (0.3yr exp, 4/8 zone)
- **Mohamed@Refaey** (uid=24022601): local — Zone-active (100%) (0.2yr exp, 2/2 zone)
- **engragy** (uid=3549906): local — Zone-active (89%) (10.5yr exp, 8/9 zone)
- **mego_map** (uid=9516243): unknown — Zone activity 29%, inconclusive (7.3yr exp, 29/100 zone)
- **abdoahmed547** (uid=9310547): local — Zone-active (54%) (7.5yr exp, 54/100 zone)
- **HubMiner** (uid=238419): remote — 0 zone changesets, uses remote imagery sources (16.4yr exp, 0/100 zone)
- **dlr** (uid=1209558): campaign — Low zone activity (9%), likely one-time import (13.4yr exp, 9/100 zone)
- **Msalmanq** (uid=10368595): campaign — Low zone activity (2%), likely one-time import (6.7yr exp, 2/100 zone)
- **Bathyscapher** (uid=8889564): remote — 0 zone changesets, 8yr experienced mapper (7.8yr exp, 0/100 zone)
- **Samo Story** (uid=7258212): local — Zone-active (100%) (8.6yr exp, 1/1 zone)
- **David at Large** (uid=21662822): unknown — Zone activity 12%, inconclusive (2.1yr exp, 4/32 zone)
- **mikelmaron** (uid=999): remote — 0 zone changesets, uses remote imagery sources (20.7yr exp, 0/100 zone)
- **tg4567** (uid=12500589): remote — 0 zone changesets, 5yr experienced mapper (5.5yr exp, 0/100 zone)
- **tars4815** (uid=4862063): remote — 0 zone changesets, uses remote imagery sources (9.6yr exp, 0/100 zone)
- **Mohamed_Taha** (uid=18031098): remote — 0 zone changesets, uses remote imagery sources (3.5yr exp, 0/100 zone)
- **Thalab12** (uid=16642036): campaign — Low zone activity (0%), likely one-time import (3.9yr exp, 0/100 zone)
- **Yassine Ghandi** (uid=9843317): campaign — Low zone activity (9%), likely one-time import (7.2yr exp, 9/100 zone)
- **map_q** (uid=10593654): unknown — Zone activity 21%, inconclusive (6.5yr exp, 9/43 zone)
- **DoubleA** (uid=1198074): remote — 0 zone changesets, 13yr experienced mapper (13.5yr exp, 0/100 zone)
- **i_d_** (uid=461308): campaign — Low zone activity (8%), likely one-time import (15.1yr exp, 8/100 zone)
- **edwardsaid** (uid=2513021): unknown — Zone activity 43%, inconclusive (11.6yr exp, 43/100 zone)

#### Nasr City

- **أحمد صلاح** (uid=4996480): local — Zone-active (80%) (9.5yr exp, 4/5 zone)
- **A good lad** (uid=22820996): local — Zone-active (100%) (1.2yr exp, 9/9 zone)
- **LudovicG** (uid=209796): remote — 0 zone changesets, 17yr experienced mapper (16.6yr exp, 0/100 zone)
- **thebiblelover7** (uid=11334406): campaign — Low zone activity (2%), likely one-time import (6.1yr exp, 2/100 zone)
- **Nadeem Khaled** (uid=14973703): local — Zone-active (100%) (4.4yr exp, 1/1 zone)
- **creativeboy** (uid=194823): unknown — Zone activity 33%, inconclusive (16.7yr exp, 29/89 zone)
- **Blue98m** (uid=17415558): local — Zone-active (86%) (3.7yr exp, 24/28 zone)
- **salma_z** (uid=9945354): unknown — Zone activity 29%, inconclusive (7.2yr exp, 29/100 zone)
- **asabea** (uid=22216075): remote — 0 zone changesets, uses remote imagery sources (1.6yr exp, 0/100 zone)
- **Mido5555000** (uid=22336783): local — Zone-active (100%) (1.5yr exp, 1/1 zone)
- **Ramy Hikal** (uid=2794384): local — Zone-active (100%) (11.3yr exp, 1/1 zone)
- **Hussam El-Madhoun** (uid=3075219): remote — Low zone activity (3%) (11.0yr exp, 1/31 zone)
- **Captain Maper** (uid=17794936): local — Zone-active (94%) (3.6yr exp, 94/100 zone)
- **Aikiriza Justus** (uid=22072851): remote — 0 zone changesets, uses remote imagery sources (1.7yr exp, 0/100 zone)
- **Eltayb** (uid=12638106): local — Zone-active (100%) (5.4yr exp, 34/34 zone)
- **ashs_as** (uid=9516316): unknown — Zone activity 11%, inconclusive (7.3yr exp, 11/100 zone)
- **Amr Samir** (uid=630940): local — Zone-active (100%) (14.3yr exp, 6/6 zone)
- **Kalanzi Charles** (uid=20240030): remote — 0 zone changesets, uses remote imagery sources (2.8yr exp, 0/100 zone)
- **Sharif El Komi** (uid=5371042): remote — Low zone activity (4%) (9.4yr exp, 1/24 zone)
- **FidelCastro** (uid=342822): local — Zone-active (73%) (15.8yr exp, 73/100 zone)
- **Yosef20abed** (uid=5415212): unknown — Zone activity 22%, inconclusive (9.3yr exp, 5/23 zone)
- **Mohamed_Gamal** (uid=9945390): campaign — Low zone activity (2%), likely one-time import (7.2yr exp, 2/100 zone)
- **Metehyi** (uid=11567): remote — 0 zone changesets, uses remote imagery sources (18.9yr exp, 0/100 zone)
- **ahmed nagi** (uid=5008690): local — Zone-active (100%) (9.5yr exp, 2/2 zone)
- **Aya Samir** (uid=15567285): campaign — Low zone activity (6%), likely one-time import (4.2yr exp, 6/100 zone)
- **hsabrey** (uid=4528951): unknown — Zone activity 44%, inconclusive (9.8yr exp, 4/9 zone)
- **أبو ادهم** (uid=16256697): remote — Low zone activity (0%) (4.1yr exp, 0/1 zone)
- **miroslavuzice87** (uid=4611642): remote — 0 zone changesets, 10yr experienced mapper (9.8yr exp, 0/100 zone)
- **rico marsiya** (uid=3791737): local — Zone-active (88%) with survey source (10.2yr exp, 28/32 zone)
- **Zeyad Khalil** (uid=6670781): local — Zone-active (67%) (8.8yr exp, 4/6 zone)
- **Ramy reyad** (uid=12355519): local — Zone-active (100%) (5.5yr exp, 1/1 zone)
- **Herrcule** (uid=578496): remote — 0 zone changesets, uses remote imagery sources (14.5yr exp, 0/100 zone)
- **Tarek Osama** (uid=4364480): local — Zone-active (100%) (9.9yr exp, 1/1 zone)
- **MustafaQasim** (uid=9535554): remote — 0 zone changesets, uses remote imagery sources (7.3yr exp, 0/100 zone)
- **M Gad Hassan** (uid=4979649): local — Zone-active (100%) (9.6yr exp, 6/6 zone)
- **u1009** (uid=19981378): campaign — Low zone activity (0%), likely one-time import (2.9yr exp, 0/100 zone)
- **مصطفى حسن بكرى** (uid=5776965): local — Zone-active (100%) (9.2yr exp, 1/1 zone)
- **Francis Tapon** (uid=1873735): campaign — Low zone activity (3%), likely one-time import (12.5yr exp, 3/100 zone)
- **RoseArrow** (uid=12781260): remote — 0 zone changesets, uses remote imagery sources (5.3yr exp, 0/100 zone)
- **alyaa_hossam** (uid=9945421): unknown — Zone activity 48%, inconclusive (7.2yr exp, 48/100 zone)
- **Mohamed Karmous** (uid=5303117): unknown — Zone activity 14%, inconclusive (9.4yr exp, 3/21 zone)
- **Olesia Ledeneva** (uid=10033616): local — Zone-active (50%) (7.1yr exp, 1/2 zone)
- **imamapperguy** (uid=11583057): remote — 0 zone changesets, 6yr experienced mapper (5.9yr exp, 0/100 zone)
- **mego_map** (uid=9516243): unknown — Zone activity 29%, inconclusive (7.3yr exp, 29/100 zone)
- **Osama alasi** (uid=5238484): unknown — Zone activity 36%, inconclusive (9.4yr exp, 25/70 zone)
- **Msalmanq** (uid=10368595): campaign — Low zone activity (2%), likely one-time import (6.7yr exp, 2/100 zone)
- **Diaa El Zahaby** (uid=5472086): local — Zone-active (100%) (9.3yr exp, 1/1 zone)
- **Mohamedrefaie** (uid=22267611): local — Zone-active (80%) (1.6yr exp, 8/10 zone)
- **Johnwhelan** (uid=186592): remote — 0 zone changesets, uses remote imagery sources (16.7yr exp, 0/100 zone)
- **Amany_Ahmed** (uid=15567201): unknown — Zone activity 25%, inconclusive (4.2yr exp, 25/100 zone)
- **Emad4ald** (uid=10840289): local — Zone-active (100%) (6.4yr exp, 4/4 zone)
- **user_10417379** (uid=10417379): remote — 0 zone changesets, uses remote imagery sources (0.0yr exp, 0/100 zone)
- **eldolly** (uid=104804): local — Zone-active (81%) (17.3yr exp, 81/100 zone)
- **sedas** (uid=402277): unknown — Zone activity 16%, inconclusive (15.4yr exp, 16/100 zone)
- **AguAFuego** (uid=24211944): local — Zone-active (50%) (0.1yr exp, 1/2 zone)
- **matata** (uid=72043): unknown — Zone activity 46%, inconclusive (17.7yr exp, 46/100 zone)
- **Saleh Hashad** (uid=17869420): local — Zone-active (75%) (3.6yr exp, 6/8 zone)
- **Abdallah Soliman** (uid=9114732): local — Zone-active (100%) (7.6yr exp, 1/1 zone)
- **Mohamed Bekhit** (uid=4575724): local — Zone-active (100%) with survey source (9.8yr exp, 24/24 zone)
- **Mateusz Konieczny - bot account** (uid=3199858): remote — 0 zone changesets, 11yr experienced mapper (10.9yr exp, 0/100 zone)
- **Thalab12** (uid=16642036): campaign — Low zone activity (0%), likely one-time import (3.9yr exp, 0/100 zone)
- **Roshni_p6** (uid=7447541): remote — 0 zone changesets, 8yr experienced mapper (8.5yr exp, 0/100 zone)
- **seacopotan** (uid=472952): local — Zone-active (90%) (15.0yr exp, 80/89 zone)
- **ar-map** (uid=3093241): remote — 0 zone changesets, uses remote imagery sources (11.0yr exp, 0/100 zone)
- **marc__marc** (uid=7272314): remote — 0 zone changesets, uses remote imagery sources (8.6yr exp, 0/100 zone)
- **mohamedd_ahmed** (uid=22378363): campaign — Low zone activity (6%), likely one-time import (1.5yr exp, 6/100 zone)
- **estr4ng3d** (uid=31102): local — Zone-active (67%) (18.3yr exp, 67/100 zone)

#### Ain Shams

- **أحمد صلاح** (uid=4996480): local — Zone-active (80%) (9.5yr exp, 4/5 zone)
- **A good lad** (uid=22820996): local — Zone-active (100%) (1.2yr exp, 9/9 zone)
- **thebiblelover7** (uid=11334406): campaign — Low zone activity (2%), likely one-time import (6.1yr exp, 2/100 zone)
- **Nadeem Khaled** (uid=14973703): local — Zone-active (100%) (4.4yr exp, 1/1 zone)
- **creativeboy** (uid=194823): unknown — Zone activity 33%, inconclusive (16.7yr exp, 29/89 zone)
- **Blue98m** (uid=17415558): local — Zone-active (86%) (3.7yr exp, 24/28 zone)
- **asabea** (uid=22216075): remote — 0 zone changesets, uses remote imagery sources (1.6yr exp, 0/100 zone)
- **Hussam El-Madhoun** (uid=3075219): remote — Low zone activity (3%) (11.0yr exp, 1/31 zone)
- **Captain Maper** (uid=17794936): local — Zone-active (94%) (3.6yr exp, 94/100 zone)
- **ashs_as** (uid=9516316): unknown — Zone activity 11%, inconclusive (7.3yr exp, 11/100 zone)
- **Sharif El Komi** (uid=5371042): remote — Low zone activity (4%) (9.4yr exp, 1/24 zone)
- **FidelCastro** (uid=342822): local — Zone-active (73%) (15.8yr exp, 73/100 zone)
- **Yosef20abed** (uid=5415212): unknown — Zone activity 22%, inconclusive (9.3yr exp, 5/23 zone)
- **Mohamed_Gamal** (uid=9945390): campaign — Low zone activity (2%), likely one-time import (7.2yr exp, 2/100 zone)
- **Metehyi** (uid=11567): remote — 0 zone changesets, uses remote imagery sources (18.9yr exp, 0/100 zone)
- **hsabrey** (uid=4528951): unknown — Zone activity 44%, inconclusive (9.8yr exp, 4/9 zone)
- **rico marsiya** (uid=3791737): local — Zone-active (88%) with survey source (10.2yr exp, 28/32 zone)
- **miroslavuzice87** (uid=4611642): remote — 0 zone changesets, 10yr experienced mapper (9.8yr exp, 0/100 zone)
- **MahmoudBasiony** (uid=23892542): local — Zone-active (100%) (0.3yr exp, 2/2 zone)
- **Ramy reyad** (uid=12355519): local — Zone-active (100%) (5.5yr exp, 1/1 zone)
- **Herrcule** (uid=578496): remote — 0 zone changesets, uses remote imagery sources (14.5yr exp, 0/100 zone)
- **M Gad Hassan** (uid=4979649): local — Zone-active (100%) (9.6yr exp, 6/6 zone)
- **MustafaQasim** (uid=9535554): remote — 0 zone changesets, uses remote imagery sources (7.3yr exp, 0/100 zone)
- **u1009** (uid=19981378): campaign — Low zone activity (0%), likely one-time import (2.9yr exp, 0/100 zone)
- **GreenHouse Compact** (uid=11888836): local — Zone-active (100%) (5.8yr exp, 1/1 zone)
- **RoseArrow** (uid=12781260): remote — 0 zone changesets, uses remote imagery sources (5.3yr exp, 0/100 zone)
- **alyaa_hossam** (uid=9945421): unknown — Zone activity 48%, inconclusive (7.2yr exp, 48/100 zone)
- **Mohamed Karmous** (uid=5303117): unknown — Zone activity 14%, inconclusive (9.4yr exp, 3/21 zone)
- **Olesia Ledeneva** (uid=10033616): local — Zone-active (50%) (7.1yr exp, 1/2 zone)
- **imamapperguy** (uid=11583057): remote — 0 zone changesets, 6yr experienced mapper (5.9yr exp, 0/100 zone)
- **mego_map** (uid=9516243): unknown — Zone activity 29%, inconclusive (7.3yr exp, 29/100 zone)
- **Msalmanq** (uid=10368595): campaign — Low zone activity (2%), likely one-time import (6.7yr exp, 2/100 zone)
- **Diaa El Zahaby** (uid=5472086): local — Zone-active (100%) (9.3yr exp, 1/1 zone)
- **Aboutera** (uid=2584537): local — Zone-active (100%) (11.5yr exp, 75/75 zone)
- **Mohamedrefaie** (uid=22267611): local — Zone-active (80%) (1.6yr exp, 8/10 zone)
- **kaemo42** (uid=10127966): unknown — Zone activity 27%, inconclusive (7.0yr exp, 21/79 zone)
- **Johnwhelan** (uid=186592): remote — 0 zone changesets, uses remote imagery sources (16.7yr exp, 0/100 zone)
- **Amany_Ahmed** (uid=15567201): unknown — Zone activity 25%, inconclusive (4.2yr exp, 25/100 zone)
- **user_10417379** (uid=10417379): remote — 0 zone changesets, uses remote imagery sources (0.0yr exp, 0/100 zone)
- **eldolly** (uid=104804): local — Zone-active (81%) (17.3yr exp, 81/100 zone)
- **sedas** (uid=402277): unknown — Zone activity 16%, inconclusive (15.4yr exp, 16/100 zone)
- **AguAFuego** (uid=24211944): local — Zone-active (50%) (0.1yr exp, 1/2 zone)
- **matata** (uid=72043): unknown — Zone activity 46%, inconclusive (17.7yr exp, 46/100 zone)
- **Saleh Hashad** (uid=17869420): local — Zone-active (75%) (3.6yr exp, 6/8 zone)
- **Abdallah Soliman** (uid=9114732): local — Zone-active (100%) (7.6yr exp, 1/1 zone)
- **Mateusz Konieczny - bot account** (uid=3199858): remote — 0 zone changesets, 11yr experienced mapper (10.9yr exp, 0/100 zone)
- **Thalab12** (uid=16642036): campaign — Low zone activity (0%), likely one-time import (3.9yr exp, 0/100 zone)
- **Roshni_p6** (uid=7447541): remote — 0 zone changesets, 8yr experienced mapper (8.5yr exp, 0/100 zone)
- **seacopotan** (uid=472952): local — Zone-active (90%) (15.0yr exp, 80/89 zone)
- **ar-map** (uid=3093241): remote — 0 zone changesets, uses remote imagery sources (11.0yr exp, 0/100 zone)
- **marc__marc** (uid=7272314): remote — 0 zone changesets, uses remote imagery sources (8.6yr exp, 0/100 zone)
- **mohamedd_ahmed** (uid=22378363): campaign — Low zone activity (6%), likely one-time import (1.5yr exp, 6/100 zone)
- **estr4ng3d** (uid=31102): local — Zone-active (67%) (18.3yr exp, 67/100 zone)

#### Shubra El Kheima

- **MustafaQasim** (uid=9535554): remote — 0 zone changesets, uses remote imagery sources (7.3yr exp, 0/100 zone)
- **Ehab Adel** (uid=5804066): local — Zone-active (100%) (9.2yr exp, 3/3 zone)
- **AHMED AWWAD ABBAS** (uid=23984354): local — Zone-active (100%) (0.3yr exp, 1/1 zone)
- **Walidsaber251** (uid=9127494): local — Zone-active (71%) (7.6yr exp, 15/21 zone)
- **Blue98m** (uid=17415558): local — Zone-active (86%) (3.7yr exp, 24/28 zone)
- **Baba Donia** (uid=5476520): local — Zone-active (75%) (9.3yr exp, 3/4 zone)
- **asabea** (uid=22216075): remote — 0 zone changesets, uses remote imagery sources (1.6yr exp, 0/100 zone)
- **RoseArrow** (uid=12781260): remote — 0 zone changesets, uses remote imagery sources (5.3yr exp, 0/100 zone)
- **UseroftheWikis** (uid=15705199): campaign — Low zone activity (0%), likely one-time import (4.2yr exp, 0/100 zone)
- **أبو ادهم** (uid=16256697): remote — Low zone activity (0%) (4.1yr exp, 0/1 zone)
- **little_maper** (uid=9514903): campaign — Low zone activity (3%), likely one-time import (7.3yr exp, 3/100 zone)
- **Essa'm Abd-allah II** (uid=4426297): local — Zone-active (75%) (9.9yr exp, 3/4 zone)
- **Khamry** (uid=6537914): local — Zone-active (100%) (8.9yr exp, 1/1 zone)
- **mikimapbuilder** (uid=20466107): remote — 0 zone changesets, uses remote imagery sources (2.7yr exp, 0/100 zone)
- **Hadi Salem** (uid=5473564): local — Zone-active (50%) (9.3yr exp, 1/2 zone)
- **user_9945342** (uid=9945342): unknown — Zone activity 17%, inconclusive (0.0yr exp, 17/100 zone)

#### Giza/Faisal

- **Erik Kronstein** (uid=5136000): unknown — Zone activity 38%, inconclusive (9.5yr exp, 11/29 zone)
- **Amotawie** (uid=23701889): local — Zone-active (100%) (0.5yr exp, 5/5 zone)
- **said2022** (uid=14769542): local — Zone-active (79%) (4.5yr exp, 79/100 zone)
- **DesertMoh** (uid=661132): unknown — Zone activity 20%, inconclusive (14.2yr exp, 20/100 zone)
- **El-mastaba** (uid=16555661): local — Zone-active (100%) (4.0yr exp, 1/1 zone)
- **Eslam_Elsayed** (uid=14014476): unknown — No changesets fetched (4.9yr exp, 0/0 zone)
- **moftasa** (uid=354835): local — Zone-active (74%) with survey source (15.8yr exp, 74/100 zone)
- **Neonf** (uid=21218964): campaign — Low zone activity (0%), likely one-time import (2.3yr exp, 0/100 zone)
- **Ahmed Refaat** (uid=3799315): local — Zone-active (88%) (10.2yr exp, 14/16 zone)
- **Allen2342** (uid=8960154): local — Zone-active (100%) (7.7yr exp, 10/10 zone)
- **AhmadHB** (uid=10182045): remote — 0 zone changesets, uses remote imagery sources (6.9yr exp, 0/100 zone)
- **mohamed refaai** (uid=4502177): local — Zone-active (100%) (9.9yr exp, 3/3 zone)
- **g1750** (uid=10536355): campaign — Low zone activity (1%), likely one-time import (6.6yr exp, 1/100 zone)
- **FidelCastro** (uid=342822): local — Zone-active (73%) (15.8yr exp, 73/100 zone)
- **Amin_Danial** (uid=3035177): local — Zone-active (100%) (11.0yr exp, 16/16 zone)
- **tanzwiese** (uid=10107184): remote — 0 zone changesets, uses remote imagery sources (7.0yr exp, 0/100 zone)
- **أبو ادهم** (uid=16256697): remote — Low zone activity (0%) (4.1yr exp, 0/1 zone)
- **mradwan** (uid=913853): local — Zone-active (50%) (13.8yr exp, 1/2 zone)
- **andreasrohnerdotnet** (uid=3347774): remote — 0 zone changesets, uses remote imagery sources (10.7yr exp, 0/100 zone)
- **ArthurLeggewie** (uid=1238079): local — Zone-active (74%) with survey source (13.4yr exp, 63/85 zone)
- **Islam Elhady** (uid=5099968): unknown — Zone activity 39%, inconclusive (9.5yr exp, 39/100 zone)
- **mattclld** (uid=6106305): unknown — Zone activity 18%, inconclusive (9.1yr exp, 18/100 zone)
- **MustafaQasim** (uid=9535554): remote — 0 zone changesets, uses remote imagery sources (7.3yr exp, 0/100 zone)
- **nona mostafa** (uid=9515203): remote — 0 zone changesets, uses remote imagery sources (7.3yr exp, 0/100 zone)
- **FaresFaresEG** (uid=23991106): local — Zone-active (50%) (0.3yr exp, 4/8 zone)
- **Slimtah** (uid=246599): local — Zone-active (59%) (16.3yr exp, 41/70 zone)
- **emo_sami** (uid=9945417): unknown — Zone activity 13%, inconclusive (7.2yr exp, 13/100 zone)
- **Mohamed@Refaey** (uid=24022601): local — Zone-active (100%) (0.2yr exp, 2/2 zone)
- **Abo Malek** (uid=14829388): local — Zone-active (100%) (4.5yr exp, 1/1 zone)
- **RoseArrow** (uid=12781260): remote — 0 zone changesets, uses remote imagery sources (5.3yr exp, 0/100 zone)
- **Omar Hassan 995** (uid=22711502): local — Zone-active (58%) (1.3yr exp, 58/100 zone)
- **Eman_Mehrez** (uid=9945423): campaign — Low zone activity (3%), likely one-time import (7.2yr exp, 3/100 zone)
- **Msalmanq** (uid=10368595): campaign — Low zone activity (2%), likely one-time import (6.7yr exp, 2/100 zone)
- **mego_map** (uid=9516243): unknown — Zone activity 29%, inconclusive (7.3yr exp, 29/100 zone)
- **Doaaelshishtawy** (uid=11110613): local — Zone-active (99%) with survey source (6.2yr exp, 99/100 zone)
- **hady roshdy** (uid=5248987): local — Zone-active (100%) (9.4yr exp, 3/3 zone)
- **schoschi** (uid=231006): remote — 0 zone changesets, 16yr experienced mapper (16.4yr exp, 0/100 zone)
- **Kalepom** (uid=392288): remote — 0 zone changesets, 15yr experienced mapper (15.5yr exp, 0/100 zone)
- **Johnwhelan** (uid=186592): remote — 0 zone changesets, uses remote imagery sources (16.7yr exp, 0/100 zone)
- **Yasser Bebars** (uid=5121506): unknown — Zone activity 41%, inconclusive (9.5yr exp, 7/17 zone)
- **user_10417379** (uid=10417379): remote — 0 zone changesets, uses remote imagery sources (0.0yr exp, 0/100 zone)
- **Esperanza36** (uid=83557): remote — 0 zone changesets, 18yr experienced mapper (17.6yr exp, 0/100 zone)
- **mikelmaron** (uid=999): remote — 0 zone changesets, uses remote imagery sources (20.7yr exp, 0/100 zone)
- **holgerd** (uid=77804): remote — 0 zone changesets, 18yr experienced mapper (17.7yr exp, 0/100 zone)
- **ارض اللواء ٢٦٢١٣** (uid=23822829): local — Zone-active (100%) (0.4yr exp, 100/100 zone)
- **Mohamed_Taha** (uid=18031098): remote — 0 zone changesets, uses remote imagery sources (3.5yr exp, 0/100 zone)
- **map_q** (uid=10593654): unknown — Zone activity 21%, inconclusive (6.5yr exp, 9/43 zone)
- **Captain Maper** (uid=17794936): local — Zone-active (94%) (3.6yr exp, 94/100 zone)
- **DoubleA** (uid=1198074): remote — 0 zone changesets, 13yr experienced mapper (13.5yr exp, 0/100 zone)
- **edwardsaid** (uid=2513021): unknown — Zone activity 43%, inconclusive (11.6yr exp, 43/100 zone)

#### 6th of October

- **MustafaQasim** (uid=9535554): remote — 0 zone changesets, uses remote imagery sources (7.3yr exp, 0/100 zone)
- **ASamyDes** (uid=16813124): local — Zone-active (99%) (3.9yr exp, 99/100 zone)
- **Blue98m** (uid=17415558): local — Zone-active (86%) (3.7yr exp, 24/28 zone)
- **Tito's White Cafe & Restaurant** (uid=10346824): local — Zone-active (100%) (6.8yr exp, 1/1 zone)
- **AlbaraaMuhammed** (uid=23945546): local — Zone-active (100%) (0.3yr exp, 1/1 zone)
- **DesertMoh** (uid=661132): unknown — Zone activity 20%, inconclusive (14.2yr exp, 20/100 zone)
- **wiiwii** (uid=3077816): local — Zone-active (100%) (11.0yr exp, 3/3 zone)
- **moftasa** (uid=354835): local — Zone-active (74%) with survey source (15.8yr exp, 74/100 zone)
- **mego_map** (uid=9516243): unknown — Zone activity 29%, inconclusive (7.3yr exp, 29/100 zone)
- **Msalmanq** (uid=10368595): campaign — Low zone activity (2%), likely one-time import (6.7yr exp, 2/100 zone)
- **مصطفي شاهين** (uid=15414172): local — Zone-active (100%) (4.3yr exp, 5/5 zone)
- **gulus** (uid=11921309): local — Zone-active (100%) (5.8yr exp, 8/8 zone)
- **رامز** (uid=1790815): local — Zone-active (67%) (12.7yr exp, 67/100 zone)
- **sedas** (uid=402277): unknown — Zone activity 16%, inconclusive (15.4yr exp, 16/100 zone)
- **thegazy** (uid=341286): local — Zone-active (86%) (15.8yr exp, 86/100 zone)
- **Fahdelarab** (uid=15234341): local — Zone-active (100%) (4.3yr exp, 3/3 zone)
- **Nina Barasi** (uid=8073708): local — Zone-active (100%) (8.3yr exp, 2/2 zone)
- **Hesham ibrahim** (uid=1053039): local — Zone-active (71%) (13.6yr exp, 10/14 zone)
- **tanzwiese** (uid=10107184): remote — 0 zone changesets, uses remote imagery sources (7.0yr exp, 0/100 zone)
- **Eman Ghareeb** (uid=15567153): remote — 0 zone changesets, uses remote imagery sources (4.2yr exp, 0/100 zone)
- **mneko** (uid=158194): remote — 0 zone changesets, uses remote imagery sources (16.9yr exp, 0/100 zone)
- **Eslam_Fasih** (uid=9945336): unknown — Zone activity 21%, inconclusive (7.2yr exp, 21/100 zone)
- **Princess_Aurora** (uid=9515514): unknown — Zone activity 14%, inconclusive (7.3yr exp, 14/100 zone)
- **sika55** (uid=369276): local — Zone-active (52%) (15.7yr exp, 14/27 zone)

### Contributor Overlap Analysis

#### Imbaba

- 2020 contributors: 7 — ['AhmadHB', 'MustafaQasim', 'g1750', 'map_q', 'mattclld', 'mosama2037', 'nona mostafa']
- 2024 contributors: 6 — ['BartemX', 'Marsupium', 'Stratokumulus', 'andreasrohnerdotnet', 'mego_map', 'tanzwiese']
- Overlap: 0 shared, 6 new

#### Nasr City

- 2020 contributors: 4 — ['Mohamed_Gamal', 'MustafaQasim', 'Ramy reyad', 'mego_map']
- 2024 contributors: 7 — ['Aya Samir', 'Blue98m', 'LudovicG', 'Mido5555000', 'Mohamedrefaie', 'salma_z', 'u1009']
- Overlap: 0 shared, 7 new

#### Ain Shams

- 2020 contributors: 5 — ['GreenHouse Compact', 'Mohamed_Gamal', 'MustafaQasim', 'Ramy reyad', 'mego_map']
- 2024 contributors: 3 — ['Blue98m', 'Mohamedrefaie', 'u1009']
- Overlap: 0 shared, 3 new

#### Shubra El Kheima

- 2020 contributors: 1 — ['MustafaQasim']
- 2024 contributors: 2 — ['Blue98m', 'mikimapbuilder']
- Overlap: 0 shared, 2 new

#### Giza/Faisal

- 2020 contributors: 7 — ['AhmadHB', 'Kalepom', 'MustafaQasim', 'g1750', 'map_q', 'mattclld', 'nona mostafa']
- 2024 contributors: 5 — ['Doaaelshishtawy', 'andreasrohnerdotnet', 'mego_map', 'said2022', 'tanzwiese']
- Overlap: 0 shared, 5 new

#### 6th of October

- 2020 contributors: 1 — ['MustafaQasim']
- 2024 contributors: 5 — ['ASamyDes', 'Eman Ghareeb', 'Princess_Aurora', 'tanzwiese', 'مصطفي شاهين']
- Overlap: 0 shared, 5 new
