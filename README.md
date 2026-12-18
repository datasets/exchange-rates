A US dollar bought 0.90 euros in November 2026; since the euro began in 1999 the rate has ranged from 0.63 (2008) to 1.17 (2000). Daily, monthly and annual foreign exchange rates from the Federal Reserve via FRED, expressed as local currency units per US dollar. The files cover multiple current and discontinued currencies, with history from 1971; coverage varies by currency.

## Data

- `data/daily.csv`: daily observations.
- `data/monthly.csv`: monthly observations.
- `data/annual.csv`: annual observations.

Each file has `Date`, `Country` and `Exchange rate` columns. `Country` is the source label for the currency area, including `Euro`. Blank rates are missing observations, not zero.

All output rates use the same direction: **local currency units per US dollar**. The updater takes reciprocals of the FRED series for Australia, Euro, Ireland, New Zealand and United Kingdom, rounding these to four decimal places. Other series retain the source direction. For these five currencies, monthly and annual values are reciprocals of the source period averages; they are not averages of the inverted daily observations.

The chart shows euros per US dollar from the monthly file. A higher value means one US dollar buys more euros. Historical national currencies are retained as separate series; they should not be spliced into the euro series without accounting for the currency change.

## Source and licence

Source: [Federal Reserve Board, Foreign Exchange Rates (H.10)](https://www.federalreserve.gov/releases/h10/), downloaded through [FRED](https://fred.stlouisfed.org/categories/158). The source series identifiers are listed in `scripts/country_codes.py`.

The maintainers dedicate this package under the [Public Domain Dedication and License](https://opendatacommons.org/licenses/pddl/1-0/). Credit the Federal Reserve Board and FRED when reusing the data.

## Preparation and upkeep

Updated daily by `.github/workflows/actions.yml`; the source release schedule determines when new observations appear. The shared DataPressr data gate runs before data is committed.

```bash
pip install requests
python scripts/main.py
```
