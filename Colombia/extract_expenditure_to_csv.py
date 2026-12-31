# Databricks notebook source
# MAGIC %run ../utils

# COMMAND ----------

import os
import re
from glob import glob
from pathlib import Path

import pandas as pd

IS_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
COUNTRY = 'Colombia'

# Snapshots written by download_datos_gov_co.py
DATOS_DIR = 'datos_gov_co'

# PGN tipo de gasto → econ1, and (tipo, detalle) → econ2, in the Cuadro No. 7 wording that
# transform_load_raw_dlt.py's BOOST mapping matches on. Debt sat under Funcionamiento there.
ECON1_BY_TYPE = {'A': 'Funcionamiento', 'B': 'Funcionamiento', 'C': 'Inversion'}
ECON2_BY_TYPE_DETAIL = {
    ('A', '01'): 'Gastos de Personal',
    ('A', '02'): 'Adquisición de Bienes y Servicios',
    ('A', '03'): 'Transferencias',
    ('A', '04'): 'Transferencias',
    ('A', '05'): 'Gastos de Comercialización y Producción',
    ('A', '06'): 'Adquisición de Activos Financieros',
    ('A', '07'): 'Disminución de Pasivos',
    ('A', '08'): 'Gastos por Tributos, Multas, Sanciones e Intereses de Mora',
    ('B', '09'): 'Servicio de la Deuda Pública Externa',
    ('B', '10'): 'Servicio de la Deuda Pública Interna',
}
INVESTMENT_ECON2 = 'A-Inversión'
# The portal repeats the parent's name under this code when a budget line has no deeper level
NO_LEVEL = 'CD'
CENTRAL_COLUMNS = ['year', 'func1', 'admin1', 'econ1', 'econ2', 'econ3',
                   'ApropiacionDefinitiva', 'Compromiso', 'Obligacion', 'Pago']

# transform_load_raw_dlt.py reads subnational 2021+ in the CUIPO workbooks' column names
SUBNATIONAL_COLUMNS = {
    'codigo_entidad': 'codigofut', 'nombre_entidad': 'nombreentidad',
    'cuenta': 'concepto_cod', 'nombre_cuenta': 'nombreconcepto',
    'cod_seccion_presupuestal': 'seccionpresupuestal', 'nom_seccion_presupuestal': 'nombreseccion',
    'cod_vigencia_del_gasto': 'vigenciagasto',
    'compromisos': 'compromisos', 'obligaciones': 'obligaciones', 'pagos': 'pagos',
}


def budget_line(detail, level, fourth, fifth, names):
    """Cuadro No. 7's line label, e.g. '03-03-01-999- OTRAS TRANSFERENCIAS' or '03-10--- SENTENCIAS'."""
    codes = [c if c != NO_LEVEL else '' for c in (detail, level, fourth, fifth)]
    name = next(n for c, n in zip(reversed(codes), reversed(names)) if c)
    return f"{'-'.join(codes)}- {name}"


def read_pgn_expenditure(path):
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    year = int(raw.anio.iloc[0])
    assert ((raw.anio.astype(int) == year) & (raw.nombremes == 'Diciembre') & (raw.vigencia == 'VigenciaActual')).all(), \
        f'{path}: expected current-year December rows for a single year'
    unknown = {(t, d) for t, d in zip(raw.codigotipogasto, raw.codigodetallegasto)
               if t not in ECON1_BY_TYPE or (t != 'C' and (t, d) not in ECON2_BY_TYPE_DETAIL)}
    if unknown:
        raise ValueError(f'Unmapped central expense type/detail in {year}: {sorted(unknown)}')

    df = pd.DataFrame({
        'year': year,
        'func1': raw.sector,
        'admin1': raw.codigoentidad.str.replace('-', '') + ' ' + raw.nombreentidad.str.strip(),
        'econ1': raw.codigotipogasto.map(ECON1_BY_TYPE),
        'econ2': [ECON2_BY_TYPE_DETAIL.get((t, d), INVESTMENT_ECON2) for t, d in zip(raw.codigotipogasto, raw.codigodetallegasto)],
        'econ3': [budget_line(*codes, names) for codes, names in zip(
            zip(raw.codigodetallegasto, raw.codigonivelrubrogasto, raw.codigocuartonivel, raw.codigoquintonivel),
            zip(raw.nombredetallegasto, raw.nombrenivelrubrogasto, raw.nombrecuartonivel, raw.nombrequintonivel))],
        'ApropiacionDefinitiva': pd.to_numeric(raw.apropiacionvigente),
        'Compromiso': pd.to_numeric(raw.compromisos),
        'Obligacion': pd.to_numeric(raw.obligaciones),
        'Pago': pd.to_numeric(raw.pagos),
    })
    # Lines repeat per funding source, situación de fondos and recurso presupuestal
    out = df.groupby(CENTRAL_COLUMNS[:6], as_index=False)[CENTRAL_COLUMNS[6:]].sum()
    assert abs(out.Pago.sum() - df.Pago.sum()) < 1, f'{year}: lines do not sum to the source'
    return out


def read_cuipo_expenditure(path, year):
    df = pd.read_csv(path, dtype=str)[list(SUBNATIONAL_COLUMNS)].rename(columns=SUBNATIONAL_COLUMNS)
    df['seccionpresupuestal'] = pd.to_numeric(df.seccionpresupuestal).astype('Int64')
    df['vigenciagasto'] = pd.to_numeric(df.vigenciagasto).astype('Int64')
    for measure in ['compromisos', 'obligaciones', 'pagos']:
        df[measure] = pd.to_numeric(df[measure])
    df = df.apply(lambda x: x.str.strip() if x.dtype == 'object' else x)
    df.index.name = 'raw_row_id'
    df['year'] = year
    return df


def snapshot_years(datos_dir, prefix):
    return {int(re.search(r'(\d{4})\.csv$', p).group(1)): p for p in sorted(glob(f'{datos_dir}/{prefix}_*.csv'))}


if __name__ == '__main__':
    if IS_DATABRICKS:
        # RAW_INPUT_DIR and prepare_raw_microdata_csv_dir come from %run ../utils
        microdata_csv_dir = prepare_raw_microdata_csv_dir(COUNTRY)
    else:
        RAW_INPUT_DIR = os.environ.get('RAW_INPUT_DIR') or input('Enter the raw input directory: ').strip()
        microdata_csv_dir = os.environ.get('OUTPUT_DIR') or input('Enter the output directory: ').strip()
        Path(microdata_csv_dir).mkdir(parents=True, exist_ok=True)

    datos_dir = f'{RAW_INPUT_DIR}/{COUNTRY}/{DATOS_DIR}'
    for year, path in snapshot_years(datos_dir, 'pgn_gastos').items():
        df = read_pgn_expenditure(path)
        print(year, df.shape, path)
        df.to_csv(f'{microdata_csv_dir}/central_gastos_{year}.csv', index=False)

    for year, path in snapshot_years(datos_dir, 'cuipo_gastos_ejecucion').items():
        df = read_cuipo_expenditure(path, year)
        print(year, df.shape, path)
        # Same name as the workbook extract's output, so it replaces any earlier workbook-based file
        df.to_csv(f'{microdata_csv_dir}/subnational_gastos_{year}_EJECUCION_DE_GASTOS.csv')
