# Databricks notebook source
# MAGIC %run ../utils

# COMMAND ----------

# MAGIC %md
# MAGIC # Yemen BOOST expenditures: yearly Ministry of Finance files to the BOOST microdata
# MAGIC The authorities deliver one workbook per year, `YYYY.xlsx`, with a summary sheet and twelve sector sheets. Every
# MAGIC sector sheet is a matrix of spending units (rows) by economic chapters (columns). This notebook unpivots those
# MAGIC matrices into the layout of the `BOOST` tab of the delivered workbook (`Year, Func, Admin1, Econ1, econ2, Executed`)
# MAGIC and writes one `YYYY.csv` per year to `raw_microdata_csv/Yemen`. Every year whose file sits in
# MAGIC `Data from authorities/Yemen/` is processed; a new year needs no change here unless the layout changes.
# MAGIC
# MAGIC As in the `BOOST` tab: the Electricity sector is counted under *Economic Affairs*; the *Unclassified Expenditures*
# MAGIC column (chapter 99) is not carried over; a unit appears under a sector only in the years it has spending there,
# MAGIC and then with all eighteen chapters, zeros included (the tab also lists seven units with no spending at all;
# MAGIC those zero rows are not reproduced).
# MAGIC
# MAGIC From the 2025 file on, a first sheet links the budget with execution: every unit once, with the year's
# MAGIC appropriation (one figure per unit, no sector and no chapter) and its executed amounts by chapter over all sectors.
# MAGIC The appropriation is written as one extra line per unit with `Approved` set and `Econ1`, `econ2` and `Executed`
# MAGIC empty. Where the unit has exactly one expenditure line in the year (one Func x unit pair) the line carries that
# MAGIC `Func`; where its spending sits under several Funcs the line is kept with `Func` empty and the unit is printed;
# MAGIC a unit with no spending in the year is left out. The notebook also prints the units whose executed amounts
# MAGIC differ between the budget sheet and the sector sheets.

# COMMAND ----------

import pandas as pd
from collections import Counter
from openpyxl import load_workbook

COUNTRY = 'Yemen'
OUT_DIR = Path(prepare_raw_microdata_csv_dir(COUNTRY))
BASE = Path(f"{RAW_INPUT_DIR}/{COUNTRY}")
REFERENCE_SHEET = "BOOST"  # the microdata tab of the delivered workbook (input_excel_filename), for the check cell

YEARS = sorted(int(f.stem) for f in BASE.glob("2???.xlsx"))
print("years:", ", ".join(map(str, YEARS)))

# Sector sheet -> Func, labelled as in the BOOST tab. Sheet names are as Excel truncated them (31 characters);
# the Public Order sheet's name ends in a space. The Electricity sector is counted under Economic Affairs.
SECTOR_FUNC = {
    'Public Services Sector': 'General Public Services',
    'Education sector': 'Education',
    'Public Order and Public Safety ': 'Public Safety',
    'Health sector': 'Health',
    'Entertainment, Culture and Reli': 'Culture and arts',
    'Social Protection Sector': 'Social Protection',
    'Economic Affairs Sector': 'Economic Affairs',
    'Environmental Protection Sector': 'Environment',
    'Defense sector': 'Defense',
    'Population and Community Facili': 'Population and Community Development',
    'Electricity sector': 'Economic Affairs',
    'Public debt': 'Debt',
}
SUMMARY_SHEET = 'القطاعات'  # "Sectors": chapter x sector totals, used by the check cell

# Chapter code (row 8 of every sector sheet) -> (Econ1, econ2), labelled as in the BOOST tab. The units digit of
# the code is the Title (I wages, II goods and services, III transfers, IV non-financial assets, V financial
# assets and liabilities); interest (32) is the one chapter of Title II that the BOOST tab gives its own Econ1.
CHAPTERS = {
    11: ('Wages and salaries', 'Salaries, Wages and Equivalent'),
    21: ('Wages and salaries', 'Social Contributions'),
    12: ('Use of goods and services', 'Goods and services'),
    22: ('Use of goods and services', 'Maintenance'),
    32: ('Interest', 'Interest'),
    42: ('Use of goods and services', 'Depreciation of Fixed Capital'),
    52: ('Use of goods and services', 'Expenditures on Property Other Than Interest'),
    13: ('Grants and transfers', 'Financial Subsidies'),
    23: ('Grants and transfers', 'Grants'),
    33: ('Grants and transfers', 'Social Benefits'),
    43: ('Grants and transfers', 'Other Financial Transfers and Subsidies'),
    14: ('Acquisition on non financial assets', 'Acquisition of Fixed Assets'),
    24: ('Acquisition on non financial assets', 'Acquisition of Inventories'),
    34: ('Acquisition on non financial assets', 'Acquisition of Non‑productive Assets'),
    15: ('Assets and liabilities', 'Local Lending and Acquisition of Domestic Financial Assets'),
    25: ('Assets and liabilities', 'Local Lending and Acquisition of Foreing Financial Assets'),
    35: ('Assets and liabilities', 'Repayment of Domestic Loans and Redemption of Domestic Securities (Excluding Equity)'),
    45: ('Assets and liabilities', 'Repayment of Foreign Loans and Redemption of Foreign Securities (Excluding Equity)'),
}
UNCLASSIFIED = 99  # "Unclassified Expenditures" (column AB): parsed for the summary check, not written

# Sector sheet layout: the year in B3; chapter codes in row 8; spending units from row 11, Arabic name in
# column C and English name in column D, down to the row whose English name is "Total".
YEAR_CELL = (3, 2)
CODE_ROW = 8
FIRST_UNIT_ROW = 11
UNIT_AR_COL, UNIT_EN_COL = 3, 4
TOTAL_LABEL = 'Total'

# Budget sheet ("linking the budget with execution", 2025 on): the units in the order of the sector sheets, Arabic
# name in column E from row 7 down to the row named "Total"; the year's appropriation in the column headed
# 'ربط YYYY' in row 4 (a later file carries the previous year's column too); chapter codes in row 6 over the
# executed amounts summed across sectors. The Arabic spellings of a few units differ between sheets.
BUDGET_SHEET = 'ربط الموازنة مع المنفذ'
BUDGET_HEADER_ROW, BUDGET_CODE_ROW, BUDGET_FIRST_UNIT_ROW = 4, 6, 7
BUDGET_UNIT_COL = 5
BUDGET_TOTAL_LABEL = 'الإجمالي'

OUT_COLS = ['Year', 'Func', 'Admin1', 'Econ1', 'econ2', 'Executed', 'Approved']

# COMMAND ----------

def normalized(name):
    return ' '.join(str(name).split())

def read_sector(ws, year):
    """One sector sheet -> (rows (sheet, unit, chapter code, amount) for every chapter including 99 and every unit,
    the units as (Arabic name, English name) in sheet order)."""
    rows = list(ws.iter_rows(values_only=True))
    sheet_year = rows[YEAR_CELL[0] - 1][YEAR_CELL[1] - 1]
    assert sheet_year == year, f"{year} '{ws.title}': the sheet says year {sheet_year!r}"
    codes = {j: int(v) for j, v in enumerate(rows[CODE_ROW - 1]) if isinstance(v, (int, float))}
    assert set(codes.values()) == set(CHAPTERS) | {UNCLASSIFIED}, f"{year} '{ws.title}': chapter codes {sorted(codes.values())}"
    recs, units = [], []
    for i, r in enumerate(rows[FIRST_UNIT_ROW - 1:], start=FIRST_UNIT_ROW):
        unit = r[UNIT_EN_COL - 1]
        if unit == TOTAL_LABEL:
            break
        assert unit is not None, f"{year} '{ws.title}' row {i}: no unit name"
        units.append((r[UNIT_AR_COL - 1], unit))
        for j, code in codes.items():
            assert r[j] is None or isinstance(r[j], (int, float)), f"{year} '{ws.title}' row {i} col {j + 1}: {r[j]!r}"
            recs.append((ws.title, unit, code, r[j]))
    else:
        raise AssertionError(f"{year} '{ws.title}': no '{TOTAL_LABEL}' row")
    return recs, units

def read_budget(ws, year, units):
    """The budget sheet -> one row per unit (English name, appropriation, executed by chapter code), matched to the
    sector sheets by position; `units` gives, per position, the Arabic spellings seen there and the English name."""
    rows = list(ws.iter_rows(values_only=True))
    label = f'ربط {year}'
    approved_cols = [j for j, v in enumerate(rows[BUDGET_HEADER_ROW - 1]) if v == label]
    assert len(approved_cols) == 1, f"{year} '{ws.title}': {len(approved_cols)} columns headed {label!r}"
    codes = {j: int(v) for j, v in enumerate(rows[BUDGET_CODE_ROW - 1]) if isinstance(v, (int, float))}
    assert set(codes.values()) == set(CHAPTERS) | {UNCLASSIFIED}, f"{year} '{ws.title}': chapter codes {sorted(codes.values())}"
    recs = []
    for i, r in enumerate(rows[BUDGET_FIRST_UNIT_ROW - 1:], start=BUDGET_FIRST_UNIT_ROW):
        name = r[BUDGET_UNIT_COL - 1]
        if name == BUDGET_TOTAL_LABEL:
            break
        assert name is not None, f"{year} '{ws.title}' row {i}: no unit name"
        assert len(recs) < len(units), f"{year} '{ws.title}' row {i}: more units than the sector sheets"
        spellings, unit = units[len(recs)]
        assert normalized(name) in spellings, f"{year} '{ws.title}' row {i}: {name!r} is not unit {len(recs) + 1} of the sector sheets {sorted(spellings)}"
        for j in [approved_cols[0], *codes]:
            assert r[j] is None or isinstance(r[j], (int, float)), f"{year} '{ws.title}' row {i} col {j + 1}: {r[j]!r}"
        recs.append((unit, r[approved_cols[0]] or 0, sum(r[j] or 0 for j in codes)))
    else:
        raise AssertionError(f"{year} '{ws.title}': no '{BUDGET_TOTAL_LABEL}' row")
    assert len(recs) == len(units), f"{year} '{ws.title}': {len(recs)} units, the sector sheets have {len(units)}"
    return pd.DataFrame(recs, columns=['Admin1', 'Approved', 'budget_sheet_executed'])

parsed, written = {}, {}
for YEAR in YEARS:
    wb = load_workbook(BASE / f"{YEAR}.xlsx", read_only=True, data_only=True)
    assert set(SECTOR_FUNC) <= set(wb.sheetnames), f"{YEAR}: sector sheets missing {set(SECTOR_FUNC) - set(wb.sheetnames)}"
    recs, units = [], []  # units: per position, ({Arabic spellings}, English name), the same list on every sheet
    for name in SECTOR_FUNC:
        sector_recs, sector_units = read_sector(wb[name], YEAR)
        recs += sector_recs
        if not units:
            units = [({normalized(ar)}, en) for ar, en in sector_units]
        else:
            assert [en for _, en in sector_units] == [en for _, en in units], f"{YEAR} '{name}': the unit list differs from the first sector sheet's"
            for (ar, _), (spellings, _) in zip(sector_units, units):
                spellings.add(normalized(ar))
    long = pd.DataFrame(recs, columns=['sector', 'Admin1', 'code', 'Executed'])
    budget = read_budget(wb[BUDGET_SHEET], YEAR, units) if BUDGET_SHEET in wb.sheetnames else None
    wb.close()
    parsed[YEAR] = long
    blanks = int(long['Executed'].isna().sum())

    # The BOOST tab layout: one row per (Func, unit, chapter); the Electricity sector adds to the Economic Affairs
    # rows of the same unit; a unit stays under a Func only if it has some spending there in the year.
    long = long[long['code'] != UNCLASSIFIED]
    df = (long.assign(Func=long['sector'].map(SECTOR_FUNC))
              .groupby(['Func', 'Admin1', 'code'], sort=False)['Executed'].sum(min_count=1)
              .reset_index())
    has_spending = df.groupby(['Func', 'Admin1'])['Executed'].transform(lambda s: s.fillna(0).ne(0).any())
    df = df[has_spending].reset_index(drop=True)
    df['Year'] = YEAR
    df['Econ1'] = df['code'].map(lambda c: CHAPTERS[c][0])
    df['econ2'] = df['code'].map(lambda c: CHAPTERS[c][1])
    df['Approved'] = float('nan')
    written[YEAR] = df[OUT_COLS]

    if budget is not None:
        # The appropriation is one figure per unit. It joins the unit's expenditure line (Func x unit pair) where the
        # unit has exactly one in the year, as a line of its own with that Func and no chapter; a unit whose spending
        # sits under several Funcs keeps its appropriation unattached (Func empty) and is printed; a unit with no
        # spending in the year is left out. Units are English names, as the pipeline sees them (two distinct Arabic
        # entities share the name "Yemen Studies and Research Center").
        unit_funcs = df.groupby('Admin1')['Func'].agg(lambda s: sorted(s.unique()))
        budget['funcs'] = budget['Admin1'].map(unit_funcs).apply(lambda f: f if isinstance(f, list) else [])
        budget['lines'] = budget['funcs'].apply(len)
        budgeted = budget[budget['Approved'] != 0]
        print(f"{YEAR}: budget sheet: {budgeted['Admin1'].nunique()} units with an appropriation, approved {budgeted['Approved'].sum():,.2f}; "
              f"units by number of expenditure lines: {dict(sorted(Counter(budgeted.drop_duplicates('Admin1')['lines']).items()))}")
        left_out = budgeted[budgeted['lines'] == 0]
        print(f"{YEAR}: left out, no expenditure line: {left_out['Admin1'].nunique()} units, approved {left_out['Approved'].sum():,.2f}")
        kept = budgeted[budgeted['lines'] > 0]
        for _, u in kept[kept['lines'] > 1].iterrows():
            print(f"    unattached, {u['lines']} expenditure lines {u['funcs']}: {u['Admin1']!r}, approved {u['Approved']:,.2f}")
        approved = pd.DataFrame({'Year': YEAR, 'Func': kept['funcs'].apply(lambda f: f[0] if len(f) == 1 else None),
                                 'Admin1': kept['Admin1'], 'Econ1': None, 'econ2': None, 'Executed': float('nan'),
                                 'Approved': kept['Approved']})
        written[YEAR] = pd.concat([written[YEAR], approved[OUT_COLS]], ignore_index=True)
        # Executed as the budget sheet states it per unit against the sector sheets.
        by_unit = budget.groupby('Admin1', sort=False)[['budget_sheet_executed']].sum()
        by_unit['sector_sheets'] = parsed[YEAR].groupby('Admin1')['Executed'].sum().reindex(by_unit.index).fillna(0)
        gaps = by_unit[(by_unit['budget_sheet_executed'] - by_unit['sector_sheets']).abs() > 0.5]
        print(f"{YEAR}: units whose executed differs between the budget sheet and the sector sheets: {len(gaps)}"
              f" (budget sheet minus sector sheets: {(gaps['budget_sheet_executed'] - gaps['sector_sheets']).sum():,.2f})")
        for unit, u in gaps.iterrows():
            print(f"    {unit!r}: budget sheet {u['budget_sheet_executed']:,.2f}, sector sheets {u['sector_sheets']:,.2f}")

    year_path = OUT_DIR / f"{YEAR}.csv"
    written[YEAR].to_csv(year_path, index=False, float_format="%.17g", lineterminator="\n", encoding="utf-8")
    print(f"{YEAR}: {len(long) // len(CHAPTERS):,} unit x sector rows read ({blanks} blank cells); wrote {year_path}: "
          f"{len(written[YEAR]):,} rows, {df[['Func', 'Admin1']].drop_duplicates().shape[0]} unit x Func pairs, "
          f"{written[YEAR]['Approved'].notna().sum()} budget lines; "
          f"executed {written[YEAR]['Executed'].sum():,.2f} (unclassified, not written: {parsed[YEAR].loc[parsed[YEAR]['code'] == UNCLASSIFIED, 'Executed'].sum():,.2f})")
