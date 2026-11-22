# Query results

Results of the last run (2026-11-22, ClickHouse 26.8.43.13, 863,233 rows in gold.fact_company_year).

### Q1. Which industries have the highest median revenue growth (2024 -> 2025)?

`sql/queries/q1_median_revenue_growth_by_industry.sql`, 19 rows, 129 ms

| section_code | section_name | n_companies | median_revenue_growth_pct |
|---|---|---|---|
| F | Construction | 14319 | 3.9 |
| E | Water supply; sewerage, waste management and remediation activities | 291 | 3.9 |
| B | Mining and quarrying | 152 | 3.4 |
| A | Agriculture, forestry and fishing | 5865 | 2.7 |
| R | Human health and social work activities | 2867 | 2.2 |
| C | Manufacturing | 8573 | 2.0 |
| T | Other service activities | 9973 | 1.6 |
| K | Telecommunication, computer programming, consulting, computing infrastructure and other information service activities | 9639 | 1.3 |
| O | Administrative and support service activities | 8170 | 1.1 |
| N | Professional, scientific and technical activities | 25087 | 0.9 |
| Q | Education | 3794 | 0.8 |
| M | Real estate activities | 14298 | 0.7 |
| S | Arts, sports and recreation | 6016 | 0.5 |
| H | Transportation and storage | 6417 | 0.4 |
| I | Accommodation and food service activities | 4318 | -0.5 |

_4 more rows not shown._

### Q2. Which industries have the highest median operating margin (2025)?

`sql/queries/q2_median_operating_margin_by_industry.sql`, 19 rows, 37 ms

| section_code | section_name | n_companies | median_operating_margin_pct |
|---|---|---|---|
| M | Real estate activities | 15717 | 23.7 |
| L | Financial and insurance activities | 1512 | 21.7 |
| N | Professional, scientific and technical activities | 28440 | 13.6 |
| K | Telecommunication, computer programming, consulting, computing infrastructure and other information service activities | 11503 | 13.3 |
| Q | Education | 4392 | 10.6 |
| A | Agriculture, forestry and fishing | 6327 | 10.0 |
| R | Human health and social work activities | 3160 | 9.2 |
| B | Mining and quarrying | 158 | 7.7 |
| O | Administrative and support service activities | 9237 | 7.3 |
| S | Arts, sports and recreation | 6900 | 7.1 |
| J | Publishing, broadcasting, and content production and distribution activities | 2717 | 6.5 |
| D | Electricity, gas, steam and air conditioning supply | 717 | 6.2 |
| F | Construction | 15802 | 4.4 |
| C | Manufacturing | 9197 | 3.4 |
| H | Transportation and storage | 7170 | 3.4 |

_4 more rows not shown._

### Q3. How does revenue per employee differ by employee size band (2025)?

`sql/queries/q3_revenue_per_employee_by_size_band.sql`, 4 rows, 32 ms

| band_label | n_companies | median_revenue_per_employee_eur |
|---|---|---|
| Micro (<10) | 70575 | 43,780.0 |
| Small (10-49) | 5329 | 93,414.0 |
| Medium (50-249) | 822 | 126,206.0 |
| Large (250+) | 114 | 152,329.0 |

### Q4. How does the median operating margin vary by company size (2025)?

`sql/queries/q4_median_operating_margin_by_size_band.sql`, 4 rows, 36 ms

| band_label | n_companies | median_operating_margin_pct |
|---|---|---|
| Micro (<10) | 151119 | 6.4 |
| Small (10-49) | 5324 | 3.2 |
| Medium (50-249) | 821 | 3.2 |
| Large (250+) | 114 | 3.2 |

### Q5. Which companies grew revenue from 2024 to 2025 while their operating margin declined?

`sql/queries/q5_revenue_up_margin_down.sql`, 50 rows, 219 ms

| registry_code | company_name | revenue_growth_pct | operating_margin_2024_pct | operating_margin_2025_pct | n_matching |
|---|---|---|---|---|---|
| 16728985 | Allego Estonia OÜ | 20,017,800.0 | 461,100.0 | 6.1 | 30644 |
| 14804920 | MBRAND OÜ | 3,405,302.0 | 100.0 | 2.8 | 30644 |
| 12671567 | Katlamaja OÜ | 2,252,700.0 | 100.0 | 21.5 | 30644 |
| 16547217 | Trilenxa OÜ | 494,550.0 | 100.0 | 17.3 | 30644 |
| 16772354 | AllDrive OÜ | 434,400.0 | 75.0 | -18.4 | 30644 |
| 16638667 | Fintechagency OÜ | 410,633.1 | 58.2 | 9.4 | 30644 |
| 16895370 | KõrveKodud OÜ | 303,192.1 | 98.2 | 7.4 | 30644 |
| 11487364 | OÜ Estoest | 296,041.0 | -2.6 | -3.6 | 30644 |
| 16961888 | Loodik OÜ | 262,510.0 | 100.0 | 98.9 | 30644 |
| 16471121 | Restate Jüri OÜ | 194,469.4 | 44,245.7 | 3.6 | 30644 |
| 17099404 | FFB Europe OÜ | 191,421.0 | 96.5 | 0.3 | 30644 |
| 16473321 | Karina Iluteenused OÜ | 179,020.0 | 80.0 | -16.6 | 30644 |
| 16780023 | OÜ ViaKinnisvara | 173,939.0 | 39.0 | -3.6 | 30644 |
| 16283000 | LEIpapa OÜ | 173,340.7 | 124.6 | 26.0 | 30644 |
| 12793862 | SmartFarm OÜ | 162,048.9 | 9,924.4 | -8.7 | 30644 |

_35 more rows not shown._

