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
# CUIPO years (2021+) are read by extract_expenditure_to_csv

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

for filename in earlier_filenames:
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
    if 'GastosFuncionamiento' in filename:
        assert len(df.columns) == 17
        assert df.shape[0] >= min_num_rows_subnat_earlier, f'Expect to find at least {min_num_rows_subnat_earlier}, but found {df.shape[0]} row'
    elif 'GastosInversion' in filename:
        assert len(df.columns) == 15
        assert df.shape[0] >= min_num_rows_subnat_earlier, f'Expect to find at least {min_num_rows_subnat_earlier}, but found {df.shape[0]} row'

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
