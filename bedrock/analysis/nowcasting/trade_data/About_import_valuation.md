# Import valuation in the US snapshot: duty, freight and insurance

The snapshot's import rows (`Aimp_USA @ scaled_q_USA + yimp_USA`) are valued at the
US port. Each goods commodity's row holds `MCIF + MDTY`:

- `MCIF` is c.i.f. value. It is built from Census `GEN_CIF_YR` (cost, insurance and
  freight to the first US port) and conditioned to BEA's published summary Supply
  `MCIF`, which is also c.i.f. (#785, #822).
- `MDTY` is US customs duty.
- `MADJ`, BEA's c.i.f./f.o.b. adjustment, is not in the import rows. It sits only on
  the Use table's `F05000` (#816).

Foreign footprints in ceda are f.o.b. (FIGARO) or at basic prices (OECD ICIO). Two
snapshot objects let ceda take the difference out of the US import rows
(cornerstone-data/ceda#899):

| Object | Content | Issue |
|---|---|---|
| `import_duty_USA` | US customs duty in each commodity's import row | #1356 |
| `import_charges_USA` | Freight and insurance in each goods commodity's import row | #1358 |

Both have the same sector index, dollar year and scaling as `yimp_USA`. Code:
`bedrock/transform/eeio/import_duty.py`, `derive_import_duty_usa` and
`derive_import_charges_usa` in `bedrock/transform/eeio/derived.py`.

## Import duty

Each sector's duty share is `MDTY / (MCIF + MDTY)` from the balanced Supply table
behind the configured MUT, applied to the snapshot's import row, then scaled to the
`4200ID` entry of `y_nab_USA`. The scale was 0.09-0.27% in 2017-2024
(`v1.0.0_c7000c3`). It covers three things:

- the Make table puts slightly more on `4200ID` than the Supply `MDTY` total;
- `yimp_USA` caps each commodity's final-demand import share at 1, so imports above
  final demand drop out, with their duty (cars 336111, used goods S00402);
- scrap (S00401) has duty but no Cornerstone row.

## Freight and insurance

Each goods commodity's charge rate is Census `GEN_CHA_YR` over `GEN_CIF_YR`, both
mapped to BEA detail through the same crosswalk (`import_charge_rate_by_detail` in
`bedrock/transform/trade/madj.py`). Rate times the balanced Supply `MCIF`, as a share
of `MCIF + MDTY`, is applied to the snapshot's import row. Services have no Census
rows and carry no charges. Used goods (S00402) do carry charges.

`v1.0.0_c7000c3`, $bn:

| Year | Charges | Share of goods imports | Census `GEN_CHA_YR` | BEA `MADJ` |
|---|---:|---:|---:|---:|
| 2017 | 61.3 | 2.86% | 66.5 | -23.1 |
| 2018 | 65.6 | 2.82% | 71.5 | -24.9 |
| 2019 | 63.8 | 2.78% | 69.8 | -24.1 |
| 2020 | 64.6 | 3.06% | 70.9 | -22.8 |
| 2021 | 96.0 | 3.65% | 104.1 | -31.2 |
| 2022 | 119.4 | 3.91% | 129.3 | -36.7 |
| 2023 | 80.5 | 2.85% | 88.0 | -31.4 |
| 2024 | 84.4 | 2.83% | 91.8 | -31.8 |

Crude oil (211000) carries the most, $5.5-8.5bn a year. Cement (327310) has the
highest share of its own imports, 15-19%. The snapshot total is below Census because
the Census total includes rows with no Cornerstone sector and because conditioning
moves `MCIF` between commodities.

`import_charges_USA` is not `MADJ`. `madj.py` sets `MADJ` to BEA's published summary
total and spreads it over six rows (481000, 482000, 483000, 484000, 492000, 5241XX)
by fixed 2017 shares. Census charges are 2.8-3.5 times that total in every year.

## Future work: freight and insurance in the footprint

Taking the charges out of the goods import rows removes freight and insurance from
the foreign producer's footprint. It does not yet put them anywhere else, so in the
first ceda version the transport and insurance emissions of bringing imports to the
US drop out. Counting them requires two more splits. We plan both, together with the
domestic margin emissions.

1. **By mode.** Census publishes `AIR_CHA_YR` and `VES_CHA_YR` (and `CNT_CHA_YR`,
   containerized vessel) beside `GEN_CHA_YR`. The extract pulls only `GEN_CHA_YR`
   (`bedrock/extract/census/Census_USATrade.yaml`). In 2017 the totals are air
   $12.8bn, vessel $43.0bn, other $10.7bn. Insurance is inside each mode's charges
   and no Census field separates it. The "other" remainder cannot be split between
   truck, rail and couriers from Census.
2. **By carrier residence.** International freight is US output when a US carrier
   moves it and an import of transport services when a foreign carrier does. Nothing
   in bedrock's data records carrier residence. BEA's IO manual (Horowitz and
   Planting 2009, PDF pp. 122-123) says each transport import row nets ITA
   foreign-carrier freight against the freight inside domestic-port value, and a
   positive net is domestic carriers' freight. `MADJ` by row does not look like a
   US-carrier share: in 2017 it is 30% of Census vessel charges and 7% of air
   charges, while US-flag ships carry little US import freight. BEA's ITA transport
   tables (freight imports by mode) would settle what `MADJ` represents.

The service import rows also matter for the second split. Since #771 each service
import row, air transport (481000) and insurance (5241XX) included, is its published
2017 BEA value moved by ITA growth. BEA's 481000 value leaves out air freight already
counted in the c.i.f. value of goods. So foreign carriers' air freight on imports is
not in row 481000: once `import_charges_USA` takes it out of the goods rows, Phase 2
has to add it back to imported air transport, not assume the row already holds it.
