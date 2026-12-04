# Databricks notebook source
# MAGIC %run ../utils

# COMMAND ----------

# MAGIC %md
# MAGIC # Yemen BOOST expenditures: yearly Ministry of Finance files to the BOOST microdata
# MAGIC The authorities deliver one workbook per year, `YYYY.xlsx`, with a summary sheet and twelve sector sheets. Every
# MAGIC sector sheet is a matrix of spending units (rows) by economic chapters (columns). This notebook unpivots those
# MAGIC matrices into the layout of the `BOOST` tab of the delivered workbook (`Year, Func, Admin1, Econ1, econ2, Executed`)
# MAGIC plus each label in Arabic (`Func_ar`, `Admin1_ar`, `Econ1_ar`, `econ2_ar`) and writes one `YYYY.csv` per year to
# MAGIC `raw_microdata_csv/Yemen`. Every year whose file sits in
# MAGIC `Data from authorities/Yemen/` is processed; a new year needs no change here unless the layout changes.
# MAGIC
# MAGIC As in the `BOOST` tab: the Electricity sector is counted under *Economic Affairs*; the *Unclassified Expenditures*
# MAGIC column (chapter 99) is not carried over; a unit appears under a sector only in the years it has spending there,
# MAGIC and then with all eighteen chapters, zeros included (the tab also lists seven units with no spending at all;
# MAGIC those zero rows are not reproduced).
# MAGIC
# MAGIC The Arabic labels translate the English ones one to one, from the tables below (`FUNC_AR`, `ECON1_AR`, `CHAPTERS`)
# MAGIC and, for units, from the sheets: `Admin1_ar` is the unit's name on the Public Services sheet of the year, whichever
# MAGIC sheet the row comes from (a few units are spelled differently on other sheets). The two entities that share the
# MAGIC English name "Yemen Studies and Research Center" keep their two Arabic names.
# MAGIC
# MAGIC From the 2025 file on, a first sheet links the budget with execution: every unit once, with the year's
# MAGIC appropriation (one figure per unit, no sector and no chapter) and its executed amounts by chapter over all sectors.
# MAGIC The appropriation is written as one extra line per unit with `Approved` set, `Func`, `Econ1` and `econ2` and their
# MAGIC Arabic labels empty, and `Executed` 0; a unit with no appropriation gets no line. The notebook also prints the
# MAGIC units whose executed amounts differ between the budget sheet and the sector sheets.
# MAGIC
# MAGIC A file whose sector sheets are not all of its year (the January-October 2026 file carries eleven sector sheets of
# MAGIC 2025) is not read by sector: its spending is taken from the budget sheet, one row per (unit, chapter) with `Func`
# MAGIC and `Func_ar` empty, as the budget sheet has no sector. The notebook prints the sheets of another year.

# COMMAND ----------

import pandas as pd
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

# Func -> Arabic: the Arabic name (C3) of the sector sheet the Func is named after.
FUNC_AR = {
    'General Public Services': 'قطاع الخدمات العامة',
    'Education': 'قطاع التعليم',
    'Public Safety': 'قطاع النظام العام وشئون السلامة العامة',
    'Health': 'قطاع الصحة',
    'Culture and arts': 'قطاع الترفيه والثقافة والدين',
    'Social Protection': 'قطاع الحماية الاجتماعية',
    'Economic Affairs': 'قطاع الشئون الاقتصادية',
    'Environment': 'قطاع حماية البيئة',
    'Defense': 'قطاع الدفاع',
    'Population and Community Development': 'قطاع السكان ومرافق المجتمع',
    'Debt': 'الدين العام',
}

# Chapter code (row 8 of every sector sheet) -> (Econ1, econ2, econ2 in Arabic), labelled as in the BOOST tab; the
# Arabic is the chapter's name in row 7 of the sector sheets (without the tatweel of two names). The units digit of
# the code is the Title (I wages, II goods and services, III transfers, IV non-financial assets, V financial
# assets and liabilities); interest (32) is the one chapter of Title II that the BOOST tab gives its own Econ1.
CHAPTERS = {
    11: ('Wages and salaries', 'Salaries, Wages and Equivalent', 'المرتبات والأجور وما في حكمها'),
    21: ('Wages and salaries', 'Social Contributions', 'المساهمات الاجتماعية'),
    12: ('Use of goods and services', 'Goods and services', 'السلع والخدمات'),
    22: ('Use of goods and services', 'Maintenance', 'الصيانة'),
    32: ('Interest', 'Interest', 'مدفوعات الفوائد'),
    42: ('Use of goods and services', 'Depreciation of Fixed Capital', 'استهلاك رأس المال الثابت'),
    52: ('Use of goods and services', 'Expenditures on Property Other Than Interest', 'نفقات على الممتلكات بخلاف الفوائد'),
    13: ('Grants and transfers', 'Financial Subsidies', 'الإعانات المالية'),
    23: ('Grants and transfers', 'Grants', 'المنح'),
    33: ('Grants and transfers', 'Social Benefits', 'المنافع الاجتماعية'),
    43: ('Grants and transfers', 'Other Financial Transfers and Subsidies', 'تحويلات وإعانات مالية أخرى'),
    14: ('Acquisition on non financial assets', 'Acquisition of Fixed Assets', 'اكتساب الأصول الثابتة'),
    24: ('Acquisition on non financial assets', 'Acquisition of Inventories', 'اكتساب المخزونات'),
    34: ('Acquisition on non financial assets', 'Acquisition of Non‑productive Assets', 'اكتساب الأصول غير المنتجة'),
    15: ('Assets and liabilities', 'Local Lending and Acquisition of Domestic Financial Assets', 'الإقراض المحلي واكتساب أصول مالية محلية'),
    25: ('Assets and liabilities', 'Local Lending and Acquisition of Foreing Financial Assets', 'الإقراض الخارجي واكتساب أصول مالية خارجية'),
    35: ('Assets and liabilities', 'Repayment of Domestic Loans and Redemption of Domestic Securities (Excluding Equity)', 'سداد القروض المحلية وإطفاء الأوراق المالية المحلية بخلاف الأسهم'),
    45: ('Assets and liabilities', 'Repayment of Foreign Loans and Redemption of Foreign Securities (Excluding Equity)', 'سداد القروض الخارجية وإطفاء الأوراق المالية الخارجية بخلاف الأسهم'),
}

# Econ1 -> Arabic: the Arabic Title of row 6 of the sector sheets; Interest, a single chapter, takes that chapter's name.
ECON1_AR = {
    'Wages and salaries': 'الباب الأول',
    'Use of goods and services': 'الباب الثاني',
    'Interest': 'مدفوعات الفوائد',
    'Grants and transfers': 'الباب الثالث',
    'Acquisition on non financial assets': 'الباب الرابع',
    'Assets and liabilities': 'الباب الخامس',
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

OUT_COLS = ['Year', 'Func', 'Func_ar', 'Admin1', 'Admin1_ar', 'Econ1', 'Econ1_ar', 'econ2', 'econ2_ar', 'Executed', 'Approved']

# COMMAND ----------

def normalized(name):
    return ' '.join(str(name).split())

def read_sector(ws, year):
    """One sector sheet -> (rows (sheet, unit position, unit, chapter code, amount) for every chapter including 99
    and every unit, the units as (Arabic name, English name) in sheet order, the year the sheet states)."""
    rows = list(ws.iter_rows(values_only=True))
    sheet_year = rows[YEAR_CELL[0] - 1][YEAR_CELL[1] - 1]
    codes = {j: int(v) for j, v in enumerate(rows[CODE_ROW - 1]) if isinstance(v, (int, float))}
    assert set(codes.values()) == set(CHAPTERS) | {UNCLASSIFIED}, f"{year} '{ws.title}': chapter codes {sorted(codes.values())}"
    recs, units = [], []
    for i, r in enumerate(rows[FIRST_UNIT_ROW - 1:], start=FIRST_UNIT_ROW):
        unit = r[UNIT_EN_COL - 1]
        if unit == TOTAL_LABEL:
            break
        assert unit is not None, f"{year} '{ws.title}' row {i}: no unit name"
        for j, code in codes.items():
            assert r[j] is None or isinstance(r[j], (int, float)), f"{year} '{ws.title}' row {i} col {j + 1}: {r[j]!r}"
            recs.append((ws.title, len(units), unit, code, r[j]))
        units.append((r[UNIT_AR_COL - 1], unit))
    else:
        raise AssertionError(f"{year} '{ws.title}': no '{TOTAL_LABEL}' row")
    return recs, units, sheet_year

def read_budget(ws, year, units):
    """The budget sheet -> (one row per unit (English name, Arabic name, appropriation, executed over all chapters),
    one row per unit and chapter code including 99 (position, English name, Arabic name, code, executed)), matched
    to the sector sheets by position; `units` gives, per position, the Arabic spellings seen there, the English
    name and the Arabic name written."""
    rows = list(ws.iter_rows(values_only=True))
    label = f'ربط {year}'
    approved_cols = [j for j, v in enumerate(rows[BUDGET_HEADER_ROW - 1]) if v == label]
    assert len(approved_cols) == 1, f"{year} '{ws.title}': {len(approved_cols)} columns headed {label!r}"
    codes = {j: int(v) for j, v in enumerate(rows[BUDGET_CODE_ROW - 1]) if isinstance(v, (int, float))}
    assert set(codes.values()) == set(CHAPTERS) | {UNCLASSIFIED}, f"{year} '{ws.title}': chapter codes {sorted(codes.values())}"
    recs, chapters = [], []
    for i, r in enumerate(rows[BUDGET_FIRST_UNIT_ROW - 1:], start=BUDGET_FIRST_UNIT_ROW):
        name = r[BUDGET_UNIT_COL - 1]
        if name == BUDGET_TOTAL_LABEL:
            break
        assert name is not None, f"{year} '{ws.title}' row {i}: no unit name"
        assert len(recs) < len(units), f"{year} '{ws.title}' row {i}: more units than the sector sheets"
        spellings, unit, unit_ar = units[len(recs)]
        assert normalized(name) in spellings, f"{year} '{ws.title}' row {i}: {name!r} is not unit {len(recs) + 1} of the sector sheets {sorted(spellings)}"
        for j in [approved_cols[0], *codes]:
            assert r[j] is None or isinstance(r[j], (int, float)), f"{year} '{ws.title}' row {i} col {j + 1}: {r[j]!r}"
        chapters += [(len(recs), unit, unit_ar, code, r[j]) for j, code in codes.items()]
        recs.append((unit, unit_ar, r[approved_cols[0]] or 0, sum(r[j] or 0 for j in codes)))
    else:
        raise AssertionError(f"{year} '{ws.title}': no '{BUDGET_TOTAL_LABEL}' row")
    assert len(recs) == len(units), f"{year} '{ws.title}': {len(recs)} units, the sector sheets have {len(units)}"
    return (pd.DataFrame(recs, columns=['Admin1', 'Admin1_ar', 'Approved', 'budget_sheet_executed']),
            pd.DataFrame(chapters, columns=['position', 'Admin1', 'Admin1_ar', 'code', 'Executed']))

parsed, written = {}, {}
for YEAR in YEARS:
    wb = load_workbook(BASE / f"{YEAR}.xlsx", read_only=True, data_only=True)
    assert set(SECTOR_FUNC) <= set(wb.sheetnames), f"{YEAR}: sector sheets missing {set(SECTOR_FUNC) - set(wb.sheetnames)}"
    # units: per position, ({Arabic spellings}, English name, Arabic name written), the same list on every sheet; the
    # Arabic name written is the first sector sheet's (Public Services)
    recs, units, other_year = [], [], {}
    for name in SECTOR_FUNC:
        sector_recs, sector_units, sheet_year = read_sector(wb[name], YEAR)
        recs += sector_recs
        if sheet_year != YEAR:
            other_year[name] = sheet_year
        if not units:
            units = [({normalized(ar)}, en, normalized(ar)) for ar, en in sector_units]
        else:
            assert [en for _, en in sector_units] == [en for _, en, _ in units], f"{YEAR} '{name}': the unit list differs from the first sector sheet's"
            for (ar, _), (spellings, _, _) in zip(sector_units, units):
                spellings.add(normalized(ar))
    long = pd.DataFrame(recs, columns=['sector', 'position', 'Admin1', 'code', 'Executed'])
    long['Admin1_ar'] = long['position'].map(lambda p: units[p][2])
    budget, budget_chapters = read_budget(wb[BUDGET_SHEET], YEAR, units) if BUDGET_SHEET in wb.sheetnames else (None, None)
    wb.close()

    if not other_year:
        # The BOOST tab layout: one row per (Func, unit, chapter); the Electricity sector adds to the Economic Affairs
        # rows of the same unit; a unit stays under a Func only if it has some spending there in the year. A unit is
        # its English and Arabic name: the two entities named "Yemen Studies and Research Center" keep separate rows.
        parsed[YEAR] = long
        long = long[long['code'] != UNCLASSIFIED]
        df = (long.assign(Func=long['sector'].map(SECTOR_FUNC))
                  .groupby(['Func', 'Admin1', 'Admin1_ar', 'code'], sort=False)['Executed'].sum(min_count=1)
                  .reset_index())
        has_spending = df.groupby(['Func', 'Admin1', 'Admin1_ar'])['Executed'].transform(lambda s: s.fillna(0).ne(0).any())
    else:
        # Sector sheets of another year: the spending is the budget sheet's, one row per (unit, chapter) with no
        # sector; a unit is written only if it has some spending in the year.
        assert budget is not None, f"{YEAR}: sector sheets of another year {other_year} and no budget sheet"
        print(f"{YEAR}: sector sheets of another year, not read: {other_year}; spending taken from the budget sheet, with no sector")
        parsed[YEAR] = long = budget_chapters
        long = long[long['code'] != UNCLASSIFIED]
        df = long.assign(Func=None)[['Func', 'Admin1', 'Admin1_ar', 'code', 'Executed']].reset_index(drop=True)
        has_spending = df.groupby(['Admin1', 'Admin1_ar'])['Executed'].transform(lambda s: s.fillna(0).ne(0).any())
    blanks = int(parsed[YEAR]['Executed'].isna().sum())
    df = df[has_spending].reset_index(drop=True)
    df['Year'] = YEAR
    df['Func_ar'] = df['Func'].map(FUNC_AR)
    df['Econ1'] = df['code'].map(lambda c: CHAPTERS[c][0])
    df['Econ1_ar'] = df['Econ1'].map(ECON1_AR)
    df['econ2'] = df['code'].map(lambda c: CHAPTERS[c][1])
    df['econ2_ar'] = df['code'].map(lambda c: CHAPTERS[c][2])
    df['Approved'] = float('nan')
    written[YEAR] = df[OUT_COLS]

    if budget is not None:
        # The appropriation is one figure per unit, with no sector and no chapter: one line per unit with Func, Econ1
        # and econ2 empty and Executed 0. Units are English names, as the pipeline sees them (two distinct Arabic
        # entities share the name "Yemen Studies and Research Center").
        budgeted = budget[budget['Approved'] != 0]
        approved = pd.DataFrame({'Year': YEAR, 'Func': None, 'Func_ar': None, 'Admin1': budgeted['Admin1'],
                                 'Admin1_ar': budgeted['Admin1_ar'], 'Econ1': None, 'Econ1_ar': None, 'econ2': None,
                                 'econ2_ar': None, 'Executed': 0.0, 'Approved': budgeted['Approved']})
        written[YEAR] = pd.concat([written[YEAR], approved[OUT_COLS]], ignore_index=True)
        no_spending = budgeted[~budgeted['Admin1'].isin(df['Admin1'])]
        print(f"{YEAR}: budget sheet: {len(budgeted)} budget lines ({budgeted['Admin1'].nunique()} units), approved {budgeted['Approved'].sum():,.2f}; "
              f"of which {len(no_spending)} lines of units with no spending in the year, approved {no_spending['Approved'].sum():,.2f}")

    if budget is not None and not other_year:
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
    print(f"{YEAR}: {len(long) // len(CHAPTERS):,} {'units (budget sheet)' if other_year else 'unit x sector rows'} read ({blanks} blank cells); wrote {year_path}: "
          f"{len(written[YEAR]):,} rows, {df[['Func', 'Admin1']].drop_duplicates().shape[0]} unit x Func pairs (Func empty if no sector), "
          f"{written[YEAR]['Approved'].notna().sum()} budget lines; "
          f"executed {written[YEAR]['Executed'].sum():,.2f} (unclassified, not written: {parsed[YEAR].loc[parsed[YEAR]['code'] == UNCLASSIFIED, 'Executed'].sum():,.2f})")
