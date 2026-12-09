# Yemen BOOST

Yemen's BOOST data cover central government expenditure from 2023 to 2025, and January to October 2026, from the
Ministry of Finance's yearly expenditure workbooks. From 2025 they also carry the approved budget. The notebooks in
this folder turn the raw files into the country's DLT tables and the cross-country `boost_gold` table.

| | |
|---|---|
| Country code | YEM |
| Years | 2023-2026 (2026: January to October) |
| Government levels | Central (every line is `Central` / `Central Scope`; the spending unit is `admin2`) |
| Amounts | Executed 2023-2026; approved (budget) 2025-2026, in the budget publish table only (not in gold); no revised budget |
| Currency and unit | Yemeni rial, units |
| Raw files on the volume | `Data from authorities/Yemen/` |
| Reference workbook (CCI) | `Yemen BOOST.xlsx` (sheets `Approved`, `Executed`, `BOOST`); to confirm where it is published |
| Publish | `prd_mega.boost.yem_publish_expenditure` and `prd_mega.boost.yem_publish_budget`; link to confirm |

## Script and mapping files

| File | Role | Output |
|---|---|---|
| `YEM_extract_raw_microdata_excel_to_csv.py` | Turns the yearly workbooks (and the budget details) into one CSV per year | `raw_microdata_csv/Yemen/YYYY.csv` |
| `YEM_transform_load_dlt.py` | DLT pipeline; lines with no sector in the source take their spending unit's sector. Read by the cross-country aggregate | `yem_boost_bronze`, `yem_boost_silver`, `yem_boost_gold`, `boost.yem_publish_expenditure`, `boost.yem_publish_budget`, `boost.yem_publish_budget_execution_by_admin2` |

The label translations (sector, title and chapter, English to Arabic) and the sector-to-Func tables are kept in the
extract (`SECTOR_FUNC`, `FUNC_AR`, `CHAPTERS`, `ECON1_AR`, `DETAILS_SECTOR_FUNC`, `UNIT_FUNC`). There is no auxiliary mapping file.

## Data source

* **Provider**: Ministry of Finance, Yemen.
* **WBG contact**: to confirm.
* **Delivery**: on request; one expenditure workbook per year, plus, for 2026, the budget details.
* **Filename convention**: `Data from authorities/Yemen/YYYY.xlsx` for the expenditure workbook of year YYYY, and
  `Data from authorities/Yemen/YYYY_budget_details.xlsx` for the budget details ("Details of the YYYY Budget").
* **Granularity level**:
  * Expenditure workbook: one sector sheet per sector (12; English sheet names), each a matrix of spending units
    (rows, Arabic and English names) by economic chapter (columns, codes 11 to 45 and 99 unclassified). From 2025 a
    first sheet, `ربط الموازنة مع المنفذ`, gives every unit once with its appropriation for the year (one figure, no
    sector, no chapter) and its spending by chapter summed over sectors.
  * Budget details: sheet `قطاعات مع الجهات` lists each sector and under it its units, with the year's estimate by
    title (unclassified, Titles I to V for the central authority, Titles I to IV for the local authority), in
    thousands of rials. Each unit sits under one sector; the central appropriations (`الاعتمادات المركزية`) have one
    line in each of eight sectors.
* **Known changes between deliveries**:
  * The budget-link sheet appears from the 2025 file.
  * The January-October 2026 file carries eleven sector sheets of 2025 (only Public debt is of 2026), so they
    cannot give the 2026 sector of a unit; the budget details do.
  * The latest 2026 delivery has Arabic sheet names, which the extract does not read; use a copy with the English
    sheet names.
  * The 2025 Education sheet omits 0.9bn that the summary and budget-link sheets carry for five institutes; their
    spending is in the data (read from the budget-link sheet) with no sector.
  * In 2025 the Central Organization for Political Security is merged into the National Security Agency (renamed
    `الجهاز المركزي لأمن الدولة`): its row is empty from 2025 and its budget is zero in 2026.

## Adding a year

1. Save the expenditure workbook as `Data from authorities/Yemen/YYYY.xlsx` and, if delivered, the budget details as
   `YYYY_budget_details.xlsx`, both on the volume.
2. Run `YEM_extract_raw_microdata_excel_to_csv.py`. It processes every year it finds. Read its output:
   * the sheets of another year, if any (the units' sectors are then taken from the budget details);
   * the units whose spending differs between the budget-link sheet and the sector sheets;
   * the budget lines written, and what was left out (Title V);
   * the lines left without a sector, and why.
3. Run the DLT pipeline, then the cross-country aggregate.
4. If the CCI workbook was updated, upload it to `Documents/input/Countries/` and rerun the CCI extraction first.

## Data Transformation

The harmonised columns follow the formulas of the workbook's `Executed` sheet; the rule for each is in a comment
beside it in the transform.

* **Spending lines**:
  * 2023 and 2024 (no budget-link sheet): from the sector sheets, one line per year x sector x spending unit x
    economic chapter, as in the workbook's `BOOST` tab. The Electricity sector counts under Economic Affairs. A unit
    appears under a sector only in the years it spends there.
  * From 2025 (the files with the budget-link sheet): from the budget-link sheet, one line per year x spending unit
    x economic chapter, with no sector. A unit is written if it spends in the year or has a budget line, zeros
    included, so every budget line has spending lines for its unit. In 2025, where the budget lines are the
    budget-link sheet's, every unit of the sheet is written, with a budget line even when its appropriation is zero. The sector sheets of the year (2025) are read
    only for the unit names.
* **Dropped**, from spending: Title V, "Assets and liabilities" (lending, acquisition of financial assets, loan
  repayments): outside the workbook's total and every function formula.
* **Unclassified spending** (chapter 99, recorded with no economic chapter) is kept, as a chapter of its own: `Econ1`
  "Unclassified", `econ` Other expenses, rigidity Low, `func` from its sector like any other line. The workbook's
  `BOOST` tab does not have it. It is all of the spending of the judiciary (`هيئات السلطة القضائية`), the Central
  Organization for Control and Accounting, Parliament, the Consultative Council, the anti-corruption authority and
  the elections committee, and part of the National Security Agency's: 45.8bn in 2023, 54.5bn in 2024, 59.5bn in
  2025, 56.3bn in 2026 (January-October).
* **Added**: the budget, on lines of its own in the silver table (Approved set, Executed 0, no economic chapter).
  They are published in `boost.yem_publish_budget` and are not in the gold table: the gold table, the cross-country
  aggregate and the dashboard carry spending only.
* **Budget and spending cover the same titles where the source allows it**:
  * 2026: from the budget details, one line per unit x sector, Titles I to IV and unclassified (75.2bn, the same
    seven units whose spending is unclassified), central and local. Title V (167.5bn, of which 141.9bn debt
    repayment in the Public debt sector) is left out, as it is from spending. The lines carry the sector, so
    `func` comes from the source.
  * 2025: from the budget-link sheet, one figure per unit. It covers every title, and Title V amounts cannot be
    separated by unit: the 2025 appropriation includes about 249.1bn of Title V (the 2025 column of the 2026 budget
    details, sheet `موقف النفقات`). The 2025 budget therefore exceeds the spending's coverage by about 249bn;
    budget execution rates for 2025 are understated, mostly in General public services.
* **Sector of lines with none** (the budget-link sheet's lines: the 2025 budget, the spending from 2025): the
  extract writes `Func_mapped`, the sector the budget details list the unit under, matched on its Arabic name,
  where the unit sits under exactly one; `Func` stays as the source has it.
  * 2026: the 2026 budget details. 2025 has no budget details of its own and takes the 2026 ones too (the nearest
    year that has them), so a unit has the same sector in both years.
  * A unit the budget details do not place under one sector takes the sector the extract's `UNIT_FUNC` table gives
    it (below). No line is left without a sector.
  * An interest line with an amount takes `Debt`, the sector sheet interest is recorded on in 2023-2025 (the
    transform sends interest to General public services whatever the sector).

  | Unit | Sector assigned | Basis | Amounts |
  |---|---|---|---|
  | Central appropriations (`الاعتمادات المركزية`) | General Public Services | Eight sectors in the 2026 budget details, 95% of it under Public Services; on the Public Services sheet in 2023-2025 | 1,024.5bn spent and 1,199.1bn budget in 2025; 332.8bn spent in 2026 |
  | Central Organization for Political Security | Public Safety | Public Order sheet in 2023-2024; merged into the National Security Agency, which the 2026 budget details list under Public Order | 13.3bn budget in 2025 |
  | Local Council (`المجلس المحلي`) | General Public Services | Public Services sheet in 2023-2025; no line in the budget details | 10.0bn spent in 2025, 7.0bn in 2026 |
  | Community colleges of Yarim, Elkhabt, Alluhaya, Saada | Education | As every other community college; under the Ministry of Higher Education on the budget details' revenue sheet | none |
  | Fund for the families of the martyrs and wounded; Jabr Al-Dar fund | Social Protection | As the land compensation fund and the martyrs' families authority in the budget details | none |
  | Supreme Economic Council; Technical Office for Privatization; Yemeni Linguistic Science Society | General Public Services | Under the Council of Ministers on the revenue sheet | none |
  | Ministry of House of Representatives and Shura Council Affairs | General Public Services | As Parliament and the Consultative Council | none |
  | National Authority for Remote Sensing and GIS | Economic Affairs | Listed between the Communications and Transportation ministries | none |
  | National Museum of Science | Culture and arts | As the antiquities and museums authority | none |
  | Office of the General Commissioner | General Public Services | No indication in the files | none |

  The units with no amounts are judgement calls, to confirm with the country expert; they change no figure.
  * The transform uses `Func_mapped` where `Func` is empty; lines with neither get the catch-all func. The publish
    tables keep `Func` as the source has it and show the sector used as `Func_sector`.
* **Publish tables**: spending and budget come at different granularity, so they are published as two
  tables. Expenditure: one line per year x sector x unit x chapter, with `Executed` and the economic columns. Budget:
  one line per unit x sector (2026) or per unit (2025), with `Approved`, the sector and the unit; no economic
  columns. The gold table holds the spending lines only.
* **Budget execution by admin2** (`boost.yem_publish_budget_execution_by_admin2`): one row per year x `admin2` (the
  spending unit), with `approved`, `executed` and `execution_rate` (= executed / approved) side by side, named as in
  the gold table; `func` lists the unit's functions (only the central appropriations have several) and `admin2_ar`
  its Arabic name. It is the only place budget and spending are compared: the budget is not in the gold table, so
  the cross-country budget charts do not show Yemen. Rates are understated in 2025 for the units whose budget
  includes Title V amounts, and in 2026 for every unit (spending to October only).
* **Catch-alls**: `func` General public services, `econ` Other expenses, as in the other countries; interest goes
  to General public services whatever the sector, and takes no sub-function.
* **Sub-functions** (`func_sub`) follow the spending unit, as the workbook's formulas: Energy (Ministries of Electricity
  and of Oil), Transport, Telecom, Roads (Ministry of Public Works), Agriculture (Economic Affairs units named
  "General ..." or the Ministry of Agriculture).
* **Rigidity**: High = Wage bill + Social benefits + Interest on debt; Medium = Subsidies; Low = the rest (the
  workbook's rows 295-297, whose other components are empty for Yemen). Budget lines have none.
* **Labels in another language**: `Func_ar`, `Admin1_ar`, `Econ1_ar`, `econ2_ar` translate the English labels one
  to one, from the tables in the extract; `Admin1_ar` is the unit's name on the year's Public Services sheet. The two
  units named "Yemen Studies and Research Center" in English keep their two Arabic names.
* **Breaks in the series**:
  * The 2026 budget details place four units in another sector than the 2023-2024 sector sheets: Public Works and
    Highways and Tourism under Economic affairs, Water and Environment and the General Authority for Water Resources
    under Housing. Their lines follow the budget details from 2025, so Roads sits under Housing to 2024 and under
    Economic affairs from 2025.
  * From 2025 the central appropriations' sector is assigned (General Public Services); in 2023-2024 they sit on
    the Public Services and Public debt sheets, which gives the same result.
  * 2026 covers January to October only.

## Quality checks - Country Specific

* **Country name**: `Yemen` (the World Bank API name "Yemen, Rep." is overridden in the indicator country table).
* **Excluded country-years**: none.
* **Known failures**: to check after the next run. The workbook's 2025 block of the `BOOST` tab is mis-stacked, so
  the CCI figures for 2025 are not a valid reference.

## Running locally

Exec the extract with `Path`, `glob`, `RAW_INPUT_DIR`, `INPUT_DIR` and `prepare_raw_microdata_csv_dir` defined for
local folders (Python with pandas and openpyxl). Run a transform with a stub `dlt` module on a local Spark session.
