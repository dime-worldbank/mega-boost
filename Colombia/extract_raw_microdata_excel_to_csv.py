# Databricks notebook source
# MAGIC %run ../utils

# COMMAND ----------

# MAGIC %pip install unidecode

# COMMAND ----------

import re
import pandas as pd
from unidecode import unidecode

COUNTRY = 'Colombia'
microdata_csv_dir = prepare_raw_microdata_csv_dir(COUNTRY)

def normalize(cell):
    if type(cell) != str:
        return cell
    # downcase, remove white space, newline, non-word, accent
    return re.sub(r'[\s\W]', '', unidecode(cell)).lower()

# COMMAND ----------

# Subnational data extraction

earlier_filenames = glob(f'{RAW_INPUT_DIR}/{COUNTRY}/subnational/gastos/*_FUT_*.xlsx')
# 2023 onward comes from the datos.gov.co snapshots (extract_expenditure_to_csv)
SUBNATIONAL_WORKBOOK_LAST_YEAR = 2022
recent_filenames = [f for f in glob(f'{RAW_INPUT_DIR}/{COUNTRY}/subnational/gastos/*_EJECUCION_*.xlsx')
                    if int(Path(f).stem.split('_')[0]) <= SUBNATIONAL_WORKBOOK_LAST_YEAR]

EJECUCION_REQUIRED_COLS = [
    'codigofut', 'nombreentidad', # geo/entity code & name
    'concepto_cod', 'nombreconcepto', # budget code
    'seccionpresupuestal', 'nombreseccion', # budget section
    'vigenciagasto', # validity? needed for partitioning/grouping before ordering by budget code
    'compromisos', 'obligaciones', 'pagos' # numbers
]

def read_subnat_excel_with_header_detection(file_path):
    df = pd.read_excel(file_path, sheet_name=0, header=None)
    
    header_row_index = None
    for i, row in df.iterrows():
        normalized_values = list(normalize(v) for v in row.values.tolist())
        if 'compromisos' in normalized_values and 'pagos' in normalized_values:
            header_row_index = i
            break
    
    if header_row_index is None:
        raise ValueError("The header 'compromisos' and 'pagos' were not found in the sheet.")
    
    return pd.read_excel(file_path, sheet_name=0, header=header_row_index)

for filename in earlier_filenames + recent_filenames:
    filename_stem = Path(filename).stem
    file_year = int(filename_stem.split('_')[0])
    outfile = f'{microdata_csv_dir}/subnational_gastos_{filename_stem}.csv'
    
    if dbfs_file_exists(outfile.replace('/dbfs', '')):
        print(f'{outfile} already exists, skipping extraction')
        continue

    df = read_subnat_excel_with_header_detection(filename)
    df.columns = df.columns.map(normalize)

    print(filename_stem, df.shape)
    min_num_rows_subnat_earlier = 200000
    min_num_rows_subnat_recent = 650000
    if 'GastosFuncionamiento' in filename:
        assert len(df.columns) == 17
        assert df.shape[0] >= min_num_rows_subnat_earlier, f'Expect to find at least {min_num_rows_subnat_earlier}, but found {df.shape[0]} row'
    elif 'GastosInversion' in filename:
        assert len(df.columns) == 15
        assert df.shape[0] >= min_num_rows_subnat_earlier, f'Expect to find at least {min_num_rows_subnat_earlier}, but found {df.shape[0]} row'
    elif 'EJECUCION' in filename:
        # Special handling for year 2024: needs to be before other renames
        if file_year == 2024:
            df = df.rename(columns={'seccionpresupuestal': 'nombreseccion'})
        df = df.rename(columns={
            'nombreseccionpresupuestal': 'nombreseccion',
            'codigoseccionpresupuestal': 'seccionpresupuestal',
            'codigoconcepto': 'concepto_cod',
            'concepto': 'nombreconcepto',
            'entidad': 'nombreentidad',
            'codigovigenciadelgasto': 'vigenciagasto',
        })
        for col_name in EJECUCION_REQUIRED_COLS:
            assert col_name in df.columns, f'Expect column named {col_name} to exist in {df.columns} in {filename_stem}'
        assert df.shape[0] >= min_num_rows_subnat_recent, f'Expect to find at least {min_num_rows_subnat_recent}, but found {df.shape[0]} row'
        df = df[EJECUCION_REQUIRED_COLS]
        # trim leading and trailing whitespaces from text columns
        df = df.apply(lambda x: x.str.strip() if x.dtype == 'object' else x)

    df.index.name = 'raw_row_id'
    df['year'] = file_year
    df.to_csv(outfile)

# COMMAND ----------

# Copy all auxiliary files into csv folder for DLT consumption
dbutils.fs.cp(f'{RAW_INPUT_DIR}/{COUNTRY}/auxiliary'.replace('/dbfs', ''),       
              microdata_csv_dir.replace('/dbfs', ''), recurse=True)

# COMMAND ----------

# MAGIC %run ./extract_expenditure_to_csv

# COMMAND ----------

# MAGIC %run ./extract_revenue_to_csv
