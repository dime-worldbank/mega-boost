# Databricks notebook source
# MAGIC %pip install xlrd

# COMMAND ----------

# MAGIC %run ../utils

# COMMAND ----------

import re
from glob import glob

import pandas as pd
from openpyxl import load_workbook

COUNTRY = 'Ghana'
RAW_DIR = f'{RAW_INPUT_DIR}/{COUNTRY}'
WORKBOOK = input_excel_filename(COUNTRY)
OUTPUT_DIR = prepare_raw_microdata_csv_dir(COUNTRY)

SEGMENTS = [f'SEGMENT{i}' for i in range(1, 13)]

RAW_COLUMNS = ['YEAR', 'ADMIN1', 'ADMIN2', 'FUnc1', 'Func2', 'ECON1', 'ECON2', 'ECON3',
               'prog1', 'prog2', 'prog3', 'prog4', 'prog5', 'GEO', 'SOURCE_FIN1',
               'approved', 'EXECUTED', 'Foreign']

# Raw sheet column -> (code column, description column) of the raw extracts
LABEL_SOURCES = {
    'ADMIN1': ('SEGMENT1', 'SEG1_DESC'),
    'ADMIN2': ('SEGMENT4', 'SEG4_DESC'),
    'FUnc1': ('FUNC1_CODE', 'COFOG_DESC'),
    'Func2': ('SEGMENT3', 'SEG3_DESC'),
    'ECON3': ('SEGMENT12', 'SEG12_DESC'),
    'prog1': ('SEGMENT5', 'SEG5_DESC'),
    'prog2': ('SEGMENT6', 'SEG6_DESC'),
    'prog3': ('SEGMENT7', 'SEG7_DESC'),
    'prog4': ('SEGMENT8', 'SEG8_DESC'),
    'prog5': ('SEGMENT10', 'SEG10_DESC'),
    'GEO': ('SEGMENT9', 'SEG9_DESC'),
    'SOURCE_FIN1': ('SEGMENT2', 'SEG2_DESC'),
}

DOMESTIC_FUND_PREFIXES = ('08', '09', '11', '120', '121', '122', '123', '124', '125')

# 2023 journal lines copied to the secondary ledger carry its name at the start of the batch name
SECONDARY_LEDGER_BATCH_PREFIX = 'Govt of Gha2027(GHS):'
SOE_ENTITY = '991'

JOURNAL_COLUMNS = ['BATCH_NAME'] + SEGMENTS + ['SEG1_DESC', 'SEG2_DESC', 'SEG12_DESC', 'BALANCE']
# DEC_BALANCES is a comma-separated text export without quoting; the segment codes anchor the fields
JOURNAL_TEXT_LINE = re.compile(
    r'^(?P<journal>.*?),(?P<category>[^,]*),(?P<period>[A-Za-z]{3}-\d{2}),(?P<source>[^,]*),(?P<BATCH_NAME>.*),'
    r'(?P<SEGMENT1>\d{3}),(?P<SEG1_DESC>.*),(?P<SEGMENT2>\d{5}),(?P<SEG2_DESC>.*),(?P<SEGMENT3>\d{5}),'
    r'(?P<SEGMENT4>\d{10}),(?P<SEGMENT5>\d{6}),(?P<SEGMENT6>\d{8}),(?P<SEGMENT7>\d{7}),(?P<SEGMENT8>\d{6}),'
    r'(?P<SEGMENT9>\d{7}),(?P<SEGMENT10>\d{6}),(?P<SEGMENT11>\d{4}),(?P<SEGMENT12>\d{7}),(?P<SEG12_DESC>.*),'
    r'(?P<type>[A-Z]?),(?P<dr>[^,]*),(?P<cr>[^,]*),(?P<BALANCE>[^,]*)$')

# COMMAND ----------

def read_2022():
    # One row per account combination with the year's budget and actual
    frames = []
    for path in sorted(glob(f'{RAW_DIR}/*2022*/*.xls')):
        frames.extend(pd.read_excel(path, sheet_name=None, dtype=str).values())
    df = pd.concat(frames, ignore_index=True)
    df['approved'] = pd.to_numeric(df['YTD_ORIG_BUDGET'])
    df['EXECUTED'] = pd.to_numeric(df['ACTUAL'])
    return df


def read_2023():
    # Posted journal lines by month, actuals only
    frames = []
    for path in sorted(glob(f'{RAW_DIR}/*2023*/*BALANCES*.xls*')):
        frames.extend(pd.read_excel(path, sheet_name=None, dtype=str, usecols=JOURNAL_COLUMNS).values())
    for path in sorted(glob(f'{RAW_DIR}/*2023*/*BALANCES*.txt')):
        with open(path, encoding='latin-1', newline='') as f:
            text = f.read()
        lines = text[text.index('JOURNAL_NAME,'):].split('\r\n')[1:]
        records = [JOURNAL_TEXT_LINE.match(line).groupdict() for line in lines if line]
        frames.append(pd.DataFrame(records)[JOURNAL_COLUMNS])
    df = pd.concat(frames, ignore_index=True)

    df = df[~df['BATCH_NAME'].fillna('').str.startswith(SECONDARY_LEDGER_BATCH_PREFIX)]
    df = df[df['SEGMENT1'] != SOE_ENTITY]
    df['EXECUTED'] = pd.to_numeric(df['BALANCE'])
    df = (df.groupby(SEGMENTS, as_index=False)
          .agg({'SEG1_DESC': 'first', 'SEG2_DESC': 'first', 'SEG12_DESC': 'first', 'EXECUTED': 'sum'}))
    df['EXECUTED'] = df['EXECUTED'].round(2)
    df['approved'] = 0.0
    return df


READERS = {2022: read_2022, 2023: read_2023}


def read_workbook_labels():
    wb = load_workbook(WORKBOOK, read_only=True, data_only=True)
    rows = wb['Raw'].iter_rows(values_only=True)
    header = [str(name).strip() for name in next(rows)[:len(RAW_COLUMNS)]]
    position = {name: header.index(name) for name in RAW_COLUMNS}

    labels = {column: {} for column in LABEL_SOURCES}
    econ1, econ2 = {}, {}
    for row in rows:
        if row[position['YEAR']] is None:
            continue
        for column in LABEL_SOURCES:
            label = str(row[position[column]])
            labels[column][label.split(' ')[0]] = label
        account = str(row[position['ECON3']]).split(' ')[0]
        econ1[account[:2]] = str(row[position['ECON1']])
        label = str(row[position['ECON2']])
        # ECON2 without its 5-digit code, as the executed rows carry it
        econ2[account[:5]] = label[6:] if label[:5] == account[:5] else label
    return labels, econ1, econ2


def to_raw_layout(df, year, labels, econ1, econ2):
    account = df['SEGMENT12']
    is_principal = account.str[:2] == '41'
    df = df[account.str[:1].isin(['2', '3']) | is_principal].copy()
    is_principal = df['SEGMENT12'].str[:2] == '41'

    df['approved'] = df['approved'].where(~is_principal, -df['approved'])
    df['EXECUTED'] = df['EXECUTED'].where(~is_principal, 0.0)
    df = df[(df['approved'] != 0) | (df['EXECUTED'] != 0)].copy()

    df['YEAR'] = year
    df['FUNC1_CODE'] = df['SEGMENT3'].str[:3]
    for column, (code, desc) in LABEL_SOURCES.items():
        description = df[desc].fillna('').str.replace(r'[\r\n]', '', regex=True) if desc in df else ''
        built = (df[code] + ' ' + description).str.rstrip()
        # a code keeps the label it already has in the Raw sheet or in an earlier year
        df[column] = df[code].map(labels[column]).fillna(built)
        for code_value, label in zip(df[code], df[column]):
            if label != code_value:
                labels[column].setdefault(code_value, label)

    df['ECON1'] = df['SEGMENT12'].str[:2].map(econ1).fillna('#N/A')
    df['ECON2'] = df['SEGMENT12'].str[:5].map(econ2).fillna('#N/A')
    df['Foreign'] = df['SEGMENT2'].str.startswith(DOMESTIC_FUND_PREFIXES).map({True: 'n', False: ''})

    return df[RAW_COLUMNS]


# COMMAND ----------

labels, econ1, econ2 = read_workbook_labels()
for year, read in sorted(READERS.items()):
    out = to_raw_layout(read(), year, labels, econ1, econ2)
    out.to_csv(f'{OUTPUT_DIR}/{year}.csv', index=False, encoding='utf-8')
    print(f'{year}: {len(out)} rows written to {OUTPUT_DIR}/{year}.csv')
