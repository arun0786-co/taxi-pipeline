# What the pipeline did

6 monthly files, 20,339,659 trips. Quarantined rows by the first rule they fail:

| month | rows | valid | bad_distance | duplicate | impossible_speed | negative_amount | negative_duration | out_of_period | over_six_hours | unknown_pickup_zone | valid rows missing passenger count |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2024-01 | 2,964,624 | 2,913,334 | 31 | 0 | 89 | 37,561 | 56 | 5 | 1,772 | 11,776 | 4.7% |
| 2024-02 | 3,007,526 | 2,954,026 | 43 | 1 | 66 | 40,729 | 7 | 2 | 1,736 | 10,916 | 6.1% |
| 2024-11 | 3,646,369 | 3,560,434 | 97 | 0 | 188 | 71,745 | 1,078 | 3 | 1,851 | 10,973 | 10.2% |
| 2024-12 | 3,668,371 | 3,575,639 | 87 | 0 | 172 | 79,014 | 99 | 8 | 1,902 | 11,450 | 8.8% |
| 2025-01 | 3,475,226 | 3,319,889 | 99 | 0 | 161 | 144,425 | 124 | 0 | 1,203 | 9,325 | 13.7% |
| 2025-02 | 3,577,543 | 3,384,586 | 124 | 0 | 163 | 183,036 | 93 | 0 | 1,133 | 8,408 | 20.0% |

Columns that differ between files, matched by name in bronze:

| month | columns |
|---|---|
| 2024-01 | Airport_fee |
| 2024-02 | Airport_fee |
| 2024-11 | Airport_fee |
| 2024-12 | Airport_fee |
| 2025-01 | Airport_fee, cbd_congestion_fee |
| 2025-02 | Airport_fee, cbd_congestion_fee |

Quality checks that did not pass (files affected):

| check | warnings | errors | detail |
|---|---|---|---|
| missing_passenger_count | 3 | 0 | kept, counted as unknown |
| quarantined:negative_amount | 3 | 0 | 2.15%; 4.16%; 5.12% |

149 valid trips sit in a different month's file than their pickup (trips across midnight at a month's edge); they count towards their own day.

