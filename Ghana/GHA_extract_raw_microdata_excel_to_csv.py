# Databricks notebook source
# MAGIC %pip install xlrd

# COMMAND ----------

# MAGIC %run ../utils

# COMMAND ----------

from glob import glob

import pandas as pd
from openpyxl import load_workbook

COUNTRY = 'Ghana'
YEAR = 2022
RAW_FILES = f'{RAW_INPUT_DIR}/{COUNTRY}/*{YEAR}*/*.xls'
WORKBOOK = input_excel_filename(COUNTRY)
OUTPUT = f'{prepare_raw_microdata_csv_dir(COUNTRY)}/{YEAR}.csv'

RAW_COLUMNS = ['YEAR', 'ADMIN1', 'ADMIN2', 'FUnc1', 'Func2', 'ECON1', 'ECON2', 'ECON3',
               'prog1', 'prog2', 'prog3', 'prog4', 'prog5', 'GEO', 'SOURCE_FIN1',
               'approved', 'EXECUTED', 'Foreign']

# Raw sheet column -> (code column, description column) of the 2022 extract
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

DOMESTIC_FUND_PREFIXES = ('11', '120', '121', '122', '123', '124', '125')

# COMMAND ----------

def read_extract():
    frames = []
    for path in sorted(glob(RAW_FILES)):
        for sheet in pd.read_excel(path, sheet_name=None, dtype=str).values():
            frames.append(sheet)
    df = pd.concat(frames, ignore_index=True)
    for amount in ['YTD_ORIG_BUDGET', 'ACTUAL']:
        df[amount] = pd.to_numeric(df[amount])
    return df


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


def construct():
    df = read_extract()
    labels, econ1, econ2 = read_workbook_labels()

    account = df['SEGMENT12']
    is_principal = account.str[:2] == '41'
    df = df[account.str[:1].isin(['2', '3']) | is_principal].copy()
    account = df['SEGMENT12']
    is_principal = account.str[:2] == '41'

    df['approved'] = df['YTD_ORIG_BUDGET'].where(~is_principal, -df['YTD_ORIG_BUDGET'])
    df['EXECUTED'] = df['ACTUAL'].where(~is_principal, 0.0)
    df = df[(df['approved'] != 0) | (df['EXECUTED'] != 0)].copy()

    df['YEAR'] = YEAR
    df['FUNC1_CODE'] = df['SEGMENT3'].str[:3]
    for column, (code, desc) in LABEL_SOURCES.items():
        description = df[desc].fillna('').str.replace(r'[\r\n]', '', regex=True)
        built = (df[code] + ' ' + description).str.rstrip()
        # a code already in the Raw sheet keeps the label it has there
        df[column] = df[code].map(labels[column]).fillna(built)

    df['ECON1'] = df['SEGMENT12'].str[:2].map(econ1).fillna('#N/A')
    df['ECON2'] = df['SEGMENT12'].str[:5].map(econ2).fillna('#N/A')
    df['Foreign'] = df['SEGMENT2'].str.startswith(DOMESTIC_FUND_PREFIXES).map({True: 'n', False: ''})

    return df[RAW_COLUMNS]


# COMMAND ----------

out = construct()
out.to_csv(OUTPUT, index=False, encoding='utf-8')
print(f'{len(out)} rows written to {OUTPUT}')
