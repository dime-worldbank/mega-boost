<!--
Template for <Country>/README.md. Copy it into the country folder, replace every <placeholder>, and delete the
comments and any section that does not apply. Write for someone who has to add next year's data or explain a
number without the person who built the pipeline: state the rule, the source and the exceptions, not the history of
how they were found.
-->

# <Country> BOOST

<!-- Two or three sentences: what the data are, who produces them, and what this folder turns them into. -->
<Country>'s BOOST data cover <central government / central and subnational> <expenditure / expenditure and revenue>
from <first year> to <last year>, from <source, e.g. the Ministry of Finance's treasury extracts>. The notebooks in
this folder turn the raw files into the country's DLT tables and the cross-country `boost_gold` table.

| | |
|---|---|
| Country code | <ISO3, e.g. YEM> |
| Years | <first>-<last> |
| Government levels | <Central / Central and Regional> |
| Amounts | <executed, approved, revised, revenue: which ones exist and from which year> |
| Currency and unit | <e.g. Yemeni rial, units> |
| Raw files on the volume | `Data from authorities/<Country>/` |
| Reference workbook (CCI) | `<file name>.xlsx`, Link to User Manual, excel boost -Massimo do you want to pusblish it? OKR or DDH |
|Publish | where it is pubblisehd (LINK)


## Script and mapping files

<!-- One row per file in this folder. Say what each produces, not how. -->
| File | Role | Output |
|---|---|---|
| `<CODE>_extract_raw_microdata_excel_to_csv.py` | Turns the raw files into one CSV per year | `raw_microdata_csv/<Country>/YYYY.csv` |
| `<CODE>_transform_load_dlt.py` | DLT pipeline | `<code>_boost_bronze`, `<code>_boost_silver`, `<code>_boost_gold`, `boost.<code>_publish` |
| Auxiliary| auxiliary files | Maps func econ admin .... queried from the scripts for harmonization, sources from the - from counterpart, already revised by BOOST team (needs review for new lables) |

## Data source

<!--
Where the raw data come from and where they go. Enough detail that someone else can fetch next year's files:
URL or contact, which file or sheet, and the name to save it under. Say what changes between deliveries
(sheet names, layouts, a budget sheet that appears from a given year).
-->

* **Provider**: <ministry or agency, contact or URL>
* **WBG contact**: Check with Massimo if he wants this info public 
* **Delivery**: Timeline of delivery or ad-hoc on demand
* **Filename convention**: `Data from authorities/<Country>/<file name pattern, e.g. YYYY.xlsx>` -> it suffice to have year in the file name
* **Granularity level**: entity, line by line, 
* **Known changes between deliveries**: <e.g. budget sheet from 2025; Arabic sheet names in the 2026 file>

## Adding a year

<!-- Numbered steps, from receiving the file to the published tables. Include the checks to read in the output. -->
1. Save the file as `<pattern>` in `Data from authorities/<Country>/`.
2. Put it in the DAB   and just one click for ***
5. If the CCI workbook(formulas) was updated, upload it to `Documents/input/Countries/` 






## Data Transformation

<!--
The harmonised columns follow the CCI workbook's Executed-sheet formulas literally. For each column give the rule
and, where it differs from the workbook, the reason. Name the catch-alls.
-->
#
At a high level, explain special handling and overview of the transformation

* **Dropped**: <e.g. subtotal rows; the unclassified column>
* **Added**: <e.g. one budget line per unit, from 2025>
* **Labels in another language**: <e.g. `*_ar` columns, one to one with the English, from the tables in the extract>                          



## Quality checks - Country Specific 
Label checks by experts etc , min row counts per year, 

<!-- Status of the cross-country checks for this country and any exclusions added to the aggregate. -->
* **Country name**: `<name used in indicator.country and in the gold table>`
* **Excluded country-years**: <none / list with reason, as in `excluded_country_year_conditions`>
* **Known failures**: <none / check and reason>



## Running locally

<!-- Optional. How to run the notebooks outside Databricks, if anyone does. -->
<e.g. exec the extract with `Path`, `RAW_INPUT_DIR` and `prepare_raw_microdata_csv_dir` defined for local folders.>


Link to 