A US dollar bought 0.90 euros in November 2026; since the euro began in 1999 the monthly average has ranged from 0.63 (2008) to 1.17 (2000). Daily, monthly and annual foreign exchange rates from the Federal Reserve's H.10 release, expressed as local currency units per US dollar. The files cover multiple current and discontinued currencies, with history from 1971; coverage varies by currency.

## What stands out

- **The dollar gained 5% on the euro in the year to November 2026**, 5% on the Indian rupee and 2% on the Japanese yen. It lost 6% against the Chinese yuan.
- **By monthly average, the dollar was at its strongest against the euro in October 2000**, when it bought 1.17 euros, and at its weakest in July 2008, when it bought 0.63.
- **The rupee has slid for half a century.** A dollar bought about 7 rupees in June 1973 and 96 in July 2026, the highest monthly average up to November 2026.
- **The Swiss franc has done the opposite.** A dollar bought 4.31 francs in January 1971 and 0.77 in February 2026, the lowest monthly average up to November 2026.

These are monthly averages, as of November 2026; single days have gone further. The dollar rose again in December: on the 18th it bought 0.94 euros. For the euro against other currencies, see [euro exchange rates](https://datahub.io/core/euro-exchange-rates).

## Data

- `data/daily.csv`: daily rates for 22 currencies.
- `data/monthly.csv`: monthly averages for 34 currencies. Only this file has Sri Lanka and the 11 national currencies the euro replaced.
- `data/annual.csv`: annual averages for 21 currencies. The British pound is not in this file.
- `data/yearly.csv`: an older copy of the annual file, no longer updated. Use `annual.csv`.

The first three files have `Date`, `Country` and `Exchange rate` columns; `yearly.csv` calls the last one `Value`. `Country` is the source label for the currency area, including `Euro`. Blank rates are missing observations, not zero.

All output rates use the same direction: **local currency units per US dollar**. The updater takes reciprocals of the source series for Australia, Euro, Ireland, New Zealand and United Kingdom, rounding these to four decimal places. Other series retain the source direction. For these currencies, monthly and annual values are reciprocals of the source period averages; they are not averages of the inverted daily observations.

The chart shows euros per US dollar from the monthly file. A higher value means one US dollar buys more euros.

**Venezuela's figures change unit.** The country cut five zeros from the bolívar in August 2018 and six more in October 2021. The daily rate drops from about 250,000 to 60 in August 2018 and from about 4.1 million to 4.2 in October 2021, without the currency gaining value. The averages for those two months, and for the whole of 2018 and 2021, are in old bolívares; later ones are in new bolívares. Do not compare across those dates.

Historical national currencies are retained as separate series; they should not be spliced into the euro series without accounting for the currency change.

## Source and licence

Source: [Federal Reserve Board, Foreign Exchange Rates (H.10)](https://www.federalreserve.gov/releases/h10/). Until December 2026 the series were downloaded through [FRED](https://fred.stlouisfed.org/categories/158), which now blocks scripted downloads; the updater now takes the whole H.10 release from the Fed's [Data Download Program](https://www.federalreserve.gov/datadownload/) and computes monthly and annual averages of the daily rates, as FRED does. Each run recomputes the last 31 days, the last three complete months and the last complete year and keeps older rows as published, so new monthly averages can differ from FRED's in the fourth decimal. FRED and H.10 series identifiers are in `scripts/country_codes.py`.

The maintainers dedicate this package under the [Public Domain Dedication and License](https://opendatacommons.org/licenses/pddl/1-0/). Credit the Federal Reserve Board when reusing the data.

## Preparation and upkeep

Updated daily by `.github/workflows/actions.yml`; the source release schedule determines when new observations appear. The shared DataPressr data gate runs before data is committed.

```bash
pip install requests
python scripts/main.py
```
