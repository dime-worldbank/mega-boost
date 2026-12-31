## Data Source

### central: 

#### Budget & Expenditure:

From datos.gov.co, via `download_datos_gov_co.py` (see [Expenditure pipeline](#expenditure-pipeline)).
This replaced the manual download of MinHacienda's December execution tables (Cuadro No. 7).

#### Revenue:

From datos.gov.co, via `download_datos_gov_co.py` (see [Adding a year](#adding-a-year)). The
December revenue tables (Cuadros) are still needed once a year, only for the customs tariff
share:

https://www.minhacienda.gov.co/es/web/pte/ingreso-seguimiento-presupuestal

- Select year
- Select Diciembre (December)
- PGN INCOME EXECUTION TABLES DECEMBER 2024 > Download

The site blocks scripted downloads, so this stays manual.

### subnational: 

https://www.dnp.gov.co/LaEntidad_/subdireccion-general-descentralizacion-desarrollo-territorial/direccion-descentralizacion-fortalecimiento-fiscal/Paginas/informacion-fiscal-y-financiera.aspx

#### Budget & Expenditure:

2023 onward comes from datos.gov.co, via `download_datos_gov_co.py`. The DNP workbooks are only
needed for 2019–2022 (`{year}_FUT_GastosFuncionamiento.xlsx` / `_GastosInversion.xlsx` to 2020,
then `{year}_EJECUCION_DE_GASTOS.xlsx`), and those are already in BOOSTProcessed.

Saved in OneDrive > Colombia public > Data from authorities > subnational > gastos

#### Revenue:

2023 onward comes from datos.gov.co, via `download_datos_gov_co.py`. The DNP workbooks are only
needed for 2019–2022, and those are already in BOOSTProcessed:
- 2019–2020: `{year}_FUTIngresos.xlsx`
- 2021–2022: `{year}_EJECUCION_DE_INGRESOS.xlsx` and `{year}_PROGRAMACION_DE_INGRESOS.xlsx`
  (2022: `2022_Ejecucion_de_Ingresos (1).xlsx` and `2022 approved.xlsx`)

Saved in OneDrive > Colombia public > Data from authorities > subnational > ingresos

## Expenditure pipeline

`transform_load_raw_dlt.py` builds `col_boost_gold` from central and subnational spending.
`download_datos_gov_co.py` also writes the expenditure snapshots, and `extract_expenditure_to_csv.py`
(run with `%run` from `extract_raw_microdata_excel_to_csv`) turns them into the CSVs the DLT reads.

| Level | Years | Source | Extract output |
|---|---|---|---|
| Central | 2019+ | `datos_gov_co/pgn_gastos_{year}.csv`: MinHacienda's *Información de Gastos del PGN* (`5phs-yqfw`), December, current-year execution only | `central_gastos_{year}.csv`, already mapped to BOOST |
| Subnational | 2013–2020 | `subnational/gastos/{year}_FUT_Gastos{Funcionamiento,Inversion}.xlsx` | `subnational_gastos_{year}_FUT_*.csv` |
| Subnational | 2021–2022 | `subnational/gastos/{year}_EJECUCION_DE_GASTOS.xlsx` | `subnational_gastos_cuipo_{year}.csv`, already mapped to BOOST |
| Subnational | 2023+ | `datos_gov_co/cuipo_gastos_ejecucion_{year}.csv`: the Contraloría's CUIPO *Ejecución de Gastos* (`4f7r-epif`), December, departments and municipalities, summed on the server by entity, concept, budget section and vigencia | `subnational_gastos_cuipo_{year}.csv`, already mapped to BOOST |

### Decisions: expenditure

- **Central lines are mapped to BOOST in the extract, from PGN codes.** `central_gastos_{year}.csv`
  has one row per entity and budget line (`concept_code`, e.g. `A-03-03-01-999`: tipo de gasto,
  then detalle and the deeper levels) with `func`, `func_sub`, `econ` and `econ_sub`, and the DLT
  only loads it. The rules, in order:
  - **Left out:** financial assets (`A-06`) and the SGP participations for education and health
    (`A-03-03-05-001`/`002`), which are counted in subnational spending.
  - **func:** Judiciary sectors and the police/public-safety entities (`PUBLIC_SAFETY_ENTITIES`)
    → Public order and safety; then defence, economic, environment and housing sectors; then the
    pension and social-security funds (entity codes `1912`–`1914`) → Social protection; then
    health, recreation and education sectors; anything else → General public services.
  - **econ:** investment (`C`) → Capital expenditures; transfers (`A-03`, `A-04`) of a pension
    entity or a line named *(de pensiones)* → Social benefits / Pensions, and `A-03-03-04-052` →
    Social benefits / Social Assistance; personnel (`A-01`) → Wage bill; goods and services and
    commercialisation (`A-02`, `A-05`) → Goods and services unless pension-related; lines named
    *subsidio* → Subsidies unless pension-related; debt (`B`) → Interest on debt; the rest →
    Other expenses.
  - An unknown detail code fails the extract.

  These rules reproduce the Cuadro No. 7-based mapping exactly: on 2019–2025 every one of the
  24,848 lines gets the same classification and amounts as before.
- **Reservas and cuentas por pagar are left out.** They're earlier years' commitments paid this
  year and already counted in their own year. Without them, totals equal Cuadro No. 7 in every
  year from 2019 to 2025.
- **National debt service is General public services.** The Cuadro No. 7 parser put the
  *Servicio de la Deuda Pública Nacional* block under the entity listed above it (191402 *Fondo
  Pasivo Social de Ferrocarriles – Pensiones*), whose code maps to Social protection. That moved
  44–102 tn COP a year (2019–2025) of debt service into Social protection. The PGN gives the
  debt its own entity (140100). The economic classification (*Interest on debt*) didn't change.
- **The PGN reports entities under their current sector and code.** Entities that moved, e.g.
  Ministerio de Ciencia (410600 → 460200) and INSOR and INCI (Education → the equality sector),
  appear under the new sector in every year, about 0.02 tn COP of Education in 2019–2021.
- **The workbook's expenditure formulas need repointing.** Its Approved/Executed rows re-implement
  the mapping as `SUMIFS` over Cuadro No. 7's text in `Raw data` (`func1`, `admin1`, `econ1`–`econ3`),
  which no longer exists. They should sum `col_central_gold` by `func`/`econ`, as the revenue rows
  do with `econ_rev`.
- **Subnational CUIPO years (2021+) are mapped to BOOST in the extract.** From every concept row
  a source lists, `extract_expenditure_to_csv.py` keeps the line items (rows whose next code in
  the entity's budget section and vigencia isn't a child), current-year budget only (vigencia 1),
  and attaches the names of the 3, 5, 8, 11 and 15-character code prefixes as `econ1`–`econ5`
  (a line without the first three is left out, as before). Then:
  - **func:** budget section 02/21 or a hospital (2021) → Health, 22 → Education, 24 → Social
    protection (`func1` *Pensions*), else General public services. 2021 lists every public
    entity reporting to CUIPO, so only departments, municipalities, hospitals and universities
    are kept that year.
  - **econ, from the concept code:** after `2.1` funcionamiento, `2.3` inversión or `2.4`
    operación comercial, object 1 → Wage bill, 2 → Goods and services, 4 → Capital
    expenditures, 6 (financial assets) → left out, anything else → Other expenses; `2.2` → Interest
    on debt.
  - Missing pagos are filled from obligaciones.

  On 2021–2024 this reproduces the previous DLT path line by line, except that financial assets
  are now left out (0.04–0.11 tn COP a year): the DLT only dropped them when the name carried an
  accent, and CUIPO's names don't. FUT years (2019–2020) keep their DLT mapping.
- **Subnational 2023+ includes the 7 municipalities with non-standard codes**, as the DNP
  workbooks did. `auxiliary/subnational_entity_overrides.csv` now gives them a department.
- **`expected_subnational_by_year.csv` pins the extract's output** for the CUIPO years: 2021
  369,849 rows, 2022 444,404 and 2023 132,940. 2021–2022 lose only the financial-asset lines.
  2023 comes from the snapshot, which sums repeated lines on the server, so it has fewer rows than
  the DNP workbook.

### Adding a year (expenditure)

Run `download_datos_gov_co.py` (see the revenue [Adding a year](#adding-a-year)), then the
Colombia job. If the extract fails on `Unmapped central expense type/detail`, add the code to
`KNOWN_DETAILS` in `extract_expenditure_to_csv.py`, and to the BOOST rules if it needs one.

## Revenue pipeline

Builds `prd_mega.boost_intermediate.col_boost_rev_gold`: Colombia central and subnational
revenue from 2019 onward, one row per revenue line, tagged with the
[BOOST revenue categories](../README.md#revenue-categories) (`econ_rev` / `econ_rev_sub`). The
Colombia BOOST workbook's REV indicators (Approved/Executed rows 299–320) are computed from this
table.

The workbook's `Revenue` sheet also holds pre-2019 rows (central 2006–2018, local 2000–2018)
that this pipeline doesn't produce. Their categories come from workbook formulas that apply the
same [keyword rules](#keyword-rules). Local 2000–2016 is one total row a year and stays
uncategorised.

### How it runs

1. **Download** (`download_datos_gov_co.py`, run outside Databricks). Databricks can't reach
   datos.gov.co: serverless can't resolve the host, and job clusters have the connection reset
   (probed 2026-12-31). So the script runs wherever the site is reachable and writes snapshots to
   BOOSTProcessed `Colombia/datos_gov_co/`, which syncs to the volume:
   - `pgn_ingresos_{year}.csv`: central revenue, December rows of MinHacienda's *Ingresos por
     Vigencia* (`22f3-gynv`), 2019 onward
   - `cuipo_ingresos_ejecucion_{year}.csv` and `cuipo_ingresos_programacion_{year}.csv`:
     subnational revenue, the December period of the Contraloría's CUIPO datasets (`9axr-9gnb`,
     `22ah-ddsj`), 2023 onward, departments and municipalities only
   - the expenditure snapshots listed under [Expenditure pipeline](#expenditure-pipeline)

   It writes only complete years and rewrites all of them on each run, which picks up
   revisions. Once IT allowlists `www.datos.gov.co` for job clusters, the extract can fetch
   directly.
2. **Extract** (`extract_revenue_to_csv.py`, pandas). The existing
   `extract_raw_microdata_excel_to_csv` task calls it with `%run`. It does all the parsing,
   line-item filtering and categorisation, and writes CSVs to
   `Workspace/raw_microdata_csv/Colombia/`:
   - `revenue_central_{year}.csv`
   - `revenue_subnational_{year}.csv`
   - `revenue_subnational_root_{year}.csv`: each entity's root-row totals, used for checks
3. **Transform** (`transform_load_revenue_dlt.py`, DLT, in the Colombia pipeline). It loads the
   CSVs, adds geography for subnational rows, and builds:
   - `col_rev_central_bronze`, `col_rev_subnat_bronze`
   - `col_rev_subnat_silver`: adds department/municipality via
     `indicator_intermediate.col_subnational_adm2_adm1_lookup`, using the same FUT-code →
     DANE rule as expenditure, with `auxiliary/subnational_entity_overrides.csv` for entities
     the rule can't place
   - `col_boost_rev_gold`
   - `col_rev_quality`
4. **Tests** (`tests/test_colombia_revenue_extract.py`) run the extract locally against
   synthetic snapshots and workbooks in each year's layout.

Gold columns: `country_name, year, admin0, admin1, admin2, geo1, econ1–econ4, concept_code,
econ_rev, econ_rev_sub, exclude_from_total, approved, executed`.
- `concept_code` is the PGN budget line (`codigorubro`) for central rows and the FUT/CUIPO
  concept code for subnational rows.
- `admin1`/`admin2` mean who collected the revenue, following the cross-country BOOST schema:
  central rows are `Central Scope`; subnational rows are department, then municipality, with
  `admin2` null for a department government's own revenue.
- `geo1` is the department.
- `econ_rev` uses Income Tax, VAT, Excises, Customs, Royalties, Permits and Fees, Property
  Taxes and Subnational Own Revenues. `econ_rev_sub` uses only the three Excises subcategories:
  the sources don't split income tax or customs, and Impuesto Predial stays in Income Tax (see
  *Decisions: subnational*). Central lines that fit no category, and rows excluded from total
  revenue, have a null `econ_rev`.
- Total revenue = the sum of rows where `exclude_from_total` is false.

### Quality checks

- **Extract (fails the task):**
  - central lines sum to the snapshot's totals;
  - every central current-revenue line (PGN `niveluno` 1) is in the label map;
  - every year has a customs tariff share;
  - subnational line items equal root rows per year, within 0.01%;
  - every CUIPO year has both snapshots, and workbook header layouts are recognised.
- **DLT `col_rev_quality` (`expect_or_fail`):**
  - per year, subnational executed equals the root rows, within 0.01%;
  - every subnational row has a department.

### Sources by year

All raw files live in the BOOSTProcessed SharePoint under
`input/Data from authorities/Colombia/`, which syncs automatically to the Databricks volume.

| Level | Years | File(s) | Approved | Executed |
|---|---|---|---|---|
| Central | 2019+ | `datos_gov_co/pgn_ingresos_{year}.csv` | `aforovigente` | `recaudoefectivoacumuladoneto` |
| Subnational | 2019–2020 | `subnational/ingresos/{year}_FUTIngresos.xlsx` | `Presupuesto Definitivo` | `Total Ingresos` |
| Subnational | 2021–2022 | `subnational/ingresos/`: a file with "ejecucion" in its name (executed) and one with "programacion" or "approved" (approved) | `Presupuesto Definitivo` | `Total Recaudo` |
| Subnational | 2023+ | `datos_gov_co/cuipo_ingresos_ejecucion_{year}.csv` and `cuipo_ingresos_programacion_{year}.csv` | `presupuesto_definitivo` | `total_recaudo` |

Auxiliary files (`auxiliary/`; copies under `tests/fixtures/colombia/` are only for tests):
- `pgn_revenue_lines.csv`: central label → category map
- `customs_tariff_shares.csv`: tariff share of the PGN customs line, per year
- `subnational_entity_overrides.csv`: department and municipality for entities whose FUT code
  doesn't end in their DANE code

### Adding a year

1. Run `download_datos_gov_co.py` where datos.gov.co is reachable, with `RAW_INPUT_DIR` set to
   BOOSTProcessed `input/Data from authorities`. It downloads every complete year.
2. Add the year to `auxiliary/customs_tariff_shares.csv`. Download the December Cuadros (see
   *Data Source*) and take sheet C2's *Impuesto sobre aduanas y recargos* divided by itself plus
   *Impuesto sobre las Ventas (IVA Externo)*: column 3 for approved, column 4 for executed.
3. Run the Colombia job. If the extract fails on `Unmapped central revenue line in {year}: …`,
   add that label to `auxiliary/pgn_revenue_lines.csv` with `niveluno` 1 (label normalized:
   lowercase, no accents or punctuation) and one of the
   [BOOST revenue categories](../README.md#revenue-categories), or leave the category blank (the
   keyword rules still apply).
4. If the workbook needs the new year, add its year column to the REV rows.

### Keyword rules

The workbook author's label rules (`KEYWORD_RULES`) categorise lines that no code rule or label
map does. They're checked against econ3, then econ4, and the first match wins:

| Label contains | Category |
|---|---|
| *impuesto al consumo*, *impuesto nacional al consumo* | Excises, with the subcategory from the product named (cerveza, licores, vinos, aperitivos → Alcohol; cigarrillos, tabaco → Tobacco); none if no product is named |
| *multa*, *tasas y derechos* | Permits and Fees |
| *impuesto al patrimonio*, *impuesto a/sobre la riqueza* | Property Taxes |
| *impuesto sobre aduanas* | Customs |
| *carbono*, *gasolina*, *acpm* | Excises (Fuels) |

- **Precedence:** `exclude_from_total`, then the code rules or label map, then the keyword
  rules, then the default. Excluded transfers like *Participación de la sobretasa al ACPM* stay
  excluded.
- **Matching on econ3 is deliberate.** It covers lines whose own label doesn't name the tax, e.g.
  *Intereses moratorios* under *Multas y Sanciones*.
- **Keep the workbook formulas for pre-2019 rows in step** with this list.

### Decisions: central

- **Central comes from datos.gov.co for every year from 2019.** MinHacienda's *Ingresos por
  Vigencia* replaced both the Cuadros (2024+) and the OCR'd frozen copy of 2019–2022, and fills
  2023, which MinHacienda never published as Cuadros.
  - Totals equal MinHacienda's *TOTAL INGRESOS DEL PGN* (400.91 tn COP in 2024, 482.50 tn in
    2025). For 2019–2022, executed is within 0.2% of the frozen copy.
  - Each row is a leaf budget line (`codigorubro`), summed across funding sources and situación
    de fondos. `econ1` is the PGN block (`niveluno`: current revenue, capital, Establecimientos
    Públicos, parafiscal contributions, special funds), `econ2` and `econ3` are levels 5 and 6,
    and `econ4` is the line; a level that repeats the line or its parent is left blank.
- **Approved is the final budget (aforo vigente) in every year.** The frozen copy held the
  initial budget for 2019–2021, so approved rises for those years (2020: 271.71 → 309.22 tn COP).
- **Central lines are categorised by label** via `auxiliary/pgn_revenue_lines.csv`: first
  (`niveluno`, label), then (`*`, label), then the [keyword rules](#keyword-rules).
  - Every current-revenue line (`niveluno` 1) must be listed. Any unlisted line fails the
    extract with the label named, so a new tax (e.g. 2025's *Impuesto Especial para el
    Catatumbo*) is never silently dropped. Add it to the map and rerun.
  - Establecimientos Públicos now come line by line (31 lines in 2024, against 2 in the
    Cuadros), so their tasas and multas get Permits and Fees (about 5 tn COP in 2024).
- **Customs is split from import VAT by a tariff share.** The PGN books import VAT (IVA externo)
  inside *Impuesto sobre aduanas y recargos* in every year. `auxiliary/customs_tariff_shares.csv`
  gives the tariff part, and the rest becomes a VAT row, `…: IVA EXTERNO (ESTIMADO)`.
  - 2019–2023: DIAN's tariff and VAT declared on import declarations (Form 500, *Estadísticas de
    tributos externos autoliquidados*). DIAN stopped publishing these annual files in April
    2024.
  - 2024+: the Cuadros' *aduanas* against *IVA externo*. The executed share is the same,
    0.141187, in 2024 and 2025, so MinHacienda appears to split the line with a fixed
    coefficient rather than measure it.
  - A year without a share fails the extract.
- **Central borrowing is excluded from total revenue** (workbook author, 2026-10-21) in every
  year: lines under *Recursos de crédito interno/externo*, including Establecimientos
  Públicos'. With the frozen copy this applied from 2024 only.

### Decisions: subnational

- **Departments and municipalities only.** CUIPO lists every public entity that reports to it,
  including Ecopetrol, ADRES, Colpensiones, pension funds and hospitals, which would more than
  quadruple 2021's approved total.
  - Workbook years (2019–2022) keep FUT entity codes starting `11` and `21`.
  - Snapshot years (2023+) keep CUIPO ámbitos A438–A441 (departments, municipalities, Bogotá,
    San Andrés). That also keeps 7 municipalities with non-standard codes: Coveñas, Tuchín,
    Guachené, San José de Uré, Norosí, Barranco Minas and Nuevo Belén de Bajirá, about 0.4 tn
    COP a year. `auxiliary/subnational_entity_overrides.csv` places them, since their codes
    don't end in their DANE code and the lookup predates Nuevo Belén de Bajirá.
  - 2023–2024 match the DNP workbooks line by line apart from these 7 (two 2024 lines differ by
    a rounding-sized 0.0001 tn COP in total).
- **Line items only.** Source files list every level of the concept tree. The extract keeps
  rows whose code has no children for that entity (summing repeats split by financing
  source/CPC), and checks that they add up to the entity's root row (`TI` / `1`). The check is
  per year, within 0.01%; entities that differ are printed.
- **Executed for FUT years is `Total Ingresos`** (`Recaudo` plus *sin situación de fondos*).
  It matches the workbook's earlier local totals; `Recaudo` alone is about 20% lower.
- **Categories come from concept codes** (`SUBNATIONAL_RULES`, longest prefix wins), covering
  CUIPO (2021+) and FUT (2019–2020). Lines no code rule covers go through the
  [keyword rules](#keyword-rules); the rest are `Subnational Own Revenues`.
- **Excluded from total revenue** (`exclude_from_total`): intergovernmental current transfers
  (CUIPO `1.1.02.06`, all of it, including SGP; FUT `TI.A.2.6`), capital transfers and
  cofinancing (`1.2.08`, `TI.B.1`, and FUT `TI.B.3` *Fondo de subsidio de la sobretasa a la
  gasolina*, which CUIPO books under `1.2.08`), borrowing (`1.2.06`, `1.2.07`, `TI.B.4`), prior-year
  balances (`1.2.10`, `TI.B.6`) and FONPET withdrawals (`1.2.12`, `TI.B.10`). Together that's
  about 60% of subnational revenue. The rows are kept and flagged rather than dropped.
- **Impuesto Predial stays in Income Tax** (workbook author, 2026-10-21;
  `PREDIAL_CATEGORY = ('Income Tax', None)`), now for every year. The old workbook formula
  picked it up only in 2021–2022.

### Known breaks and source quirks

- **VAT vs Customs:** the split is an estimate in every year (see *Decisions: central*). Before
  this, 2019–2022 left import VAT inside Customs (24–44 tn COP a year) and 2024+ used the
  Cuadros' split.
- **The 7 municipalities with non-standard codes** count from 2023 only, because the 2019–2022
  workbook years filter on FUT codes.
- **Gambling rights:** *Derechos de explotación de juegos de suerte y azar* sit under *Tasas y
  Derechos* in the 2017–2018 local rows, so the keyword rules make them Permits and Fees. CUIPO
  (2021+) files them as `1.1.02.07.001`, under *Otros ingresos no tributarios*, which stays
  `Subnational Own Revenues` (about 1.1 tn COP in 2024). The workbook author hasn't yet decided
  whether to align them.
- **Small root mismatches:** one 2019 entity's FUT `TI.A.2` approved exceeds its children by
  2.55 bn COP, and one 2022 entity has a rounding-sized executed gap. Both are within tolerance
  and are printed.
