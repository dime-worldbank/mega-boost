# Databricks notebook source
# MAGIC %run ../utils

# COMMAND ----------

import os
import re
import unicodedata
from glob import glob
from pathlib import Path

import pandas as pd

IS_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
COUNTRY = 'Colombia'

# Snapshots written by download_datos_gov_co.py
DATOS_DIR = 'datos_gov_co'

# PGN tipo de gasto and, under Funcionamiento and debt, detalle codes
FUNCIONAMIENTO, DEBT, INVESTMENT = 'A', 'B', 'C'
PERSONNEL, GOODS_AND_SERVICES, CURRENT_TRANSFERS, CAPITAL_TRANSFERS = '01', '02', '03', '04'
COMMERCIALISATION, FINANCIAL_ASSETS = '05', '06'
KNOWN_DETAILS = {FUNCIONAMIENTO: {'01', '02', '03', '04', '05', '06', '07', '08'}, DEBT: {'09', '10'}}
# The portal repeats the parent's name under this code when a budget line has no deeper level
NO_LEVEL = 'CD'

# Lines left out of BOOST spending: SGP participations for education and health are counted in
# subnational spending, and buying financial assets isn't expenditure
SGP_LINES = {'A-03-03-05-001', 'A-03-03-05-002'}
SOCIAL_ASSISTANCE_LINE = 'A-03-03-04-052'
JUDICIARY_SECTORS = {'RAMA JUDICIAL', 'JUSTICIA Y DEL DERECHO'}
PUBLIC_SAFETY_ENTITIES = ('151100', '151201', '151600', '160101', '160102')
# Pension and social security funds; they sit in the health sector, so this goes before FUNC_BY_SECTOR's Health
SOCIAL_PROTECTION_ENTITIES = ('1912', '1913', '1914')
FUNC_BY_SECTOR = {
    'DEFENSA Y POLICIA': 'Defence',
    'AGRICULTURA Y DESARROLLO RURAL': 'Economic affairs',
    'TRANSPORTE': 'Economic affairs',
    'MINAS Y ENERGIA': 'Economic affairs',
    'TECNOLOGIAS DE LA INFORMACION Y LAS COMUNICACIONES': 'Economic affairs',
    'COMERCIO, INDUSTRIA Y TURISMO': 'Economic affairs',
    'EMPLEO PUBLICO': 'Economic affairs',
    'AMBIENTE Y DESARROLLO SOSTENIBLE': 'Environmental protection',
    'VIVIENDA, CIUDAD Y TERRITORIO': 'Housing and community amenities',
    'SALUD Y PROTECCION SOCIAL': 'Health',
    'CULTURA': 'Recreation, culture and religion',
    'DEPORTE Y RECREACION': 'Recreation, culture and religion',
    'EDUCACION': 'Education',
}
SECTOR_FUNCS_BEFORE_SOCIAL_PROTECTION = {'Defence', 'Economic affairs', 'Environmental protection',
                                         'Housing and community amenities'}
CENTRAL_COLUMNS = ['year', 'sector', 'admin2', 'concept_code', 'concept_name', 'func', 'func_sub', 'econ', 'econ_sub',
                   'approved', 'commitments', 'obligations', 'executed']

# transform_load_raw_dlt.py reads subnational 2021+ in the CUIPO workbooks' column names
SUBNATIONAL_COLUMNS = {
    'codigo_entidad': 'codigofut', 'nombre_entidad': 'nombreentidad',
    'cuenta': 'concepto_cod', 'nombre_cuenta': 'nombreconcepto',
    'cod_seccion_presupuestal': 'seccionpresupuestal', 'nom_seccion_presupuestal': 'nombreseccion',
    'cod_vigencia_del_gasto': 'vigenciagasto',
    'compromisos': 'compromisos', 'obligaciones': 'obligaciones', 'pagos': 'pagos',
}


def unaccent(s):
    return unicodedata.normalize('NFKD', s).encode('ascii', 'ignore').decode().upper().strip()


def central_func_sub(sector, entity_code):
    if sector in JUDICIARY_SECTORS:
        return 'Judiciary'
    if entity_code.startswith(PUBLIC_SAFETY_ENTITIES):
        return 'Public Safety'
    return None


def central_func(sector, entity_code, func_sub):
    if func_sub:
        return 'Public order and safety'
    func = FUNC_BY_SECTOR.get(sector)
    if func in SECTOR_FUNCS_BEFORE_SOCIAL_PROTECTION:
        return func
    if entity_code.startswith(SOCIAL_PROTECTION_ENTITIES):
        return 'Social protection'
    return func or 'General public services'


def central_econ(kind, detail, line, entity, line_name):
    """(econ, econ_sub) for a PGN line."""
    pension = 'PENSIONES' in unaccent(entity) or '(DE PENSIONES)' in unaccent(line_name)
    subsidy = 'SUBSIDIO' in unaccent(line_name)
    is_transfer = kind == FUNCIONAMIENTO and detail in (CURRENT_TRANSFERS, CAPITAL_TRANSFERS)
    econ_sub = ('Pensions' if pension and is_transfer
                else 'Social Assistance' if line.startswith(SOCIAL_ASSISTANCE_LINE) else None)
    if kind == INVESTMENT:
        return 'Capital expenditures', econ_sub
    if econ_sub:
        return 'Social benefits', econ_sub
    if kind == FUNCIONAMIENTO and detail == PERSONNEL:
        return 'Wage bill', None
    if kind == FUNCIONAMIENTO and detail in (GOODS_AND_SERVICES, COMMERCIALISATION) and not pension:
        return 'Goods and services', None
    if subsidy and not pension:
        return 'Subsidies', None
    if kind == DEBT:
        return 'Interest on debt', None
    # Colombia has no "Other grants and transfers"
    return 'Other expenses', None


def read_pgn_expenditure(path):
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    year = int(raw.anio.iloc[0])
    assert ((raw.anio.astype(int) == year) & (raw.nombremes == 'Diciembre') & (raw.vigencia == 'VigenciaActual')).all(), \
        f'{path}: expected current-year December rows for a single year'
    unknown = {(k, d) for k, d in zip(raw.codigotipogasto, raw.codigodetallegasto)
               if k != INVESTMENT and d not in KNOWN_DETAILS.get(k, set())}
    if unknown:
        raise ValueError(f'Unmapped central expense type/detail in {year}: {sorted(unknown)}')

    levels = list(zip(raw.codigodetallegasto, raw.codigonivelrubrogasto, raw.codigocuartonivel, raw.codigoquintonivel))
    names = list(zip(raw.nombredetallegasto, raw.nombrenivelrubrogasto, raw.nombrecuartonivel, raw.nombrequintonivel))
    df = pd.DataFrame({
        'year': year,
        'sector': raw.sector.map(unaccent),
        'entity_code': raw.codigoentidad.str.replace('-', ''),
        'entity': raw.nombreentidad.str.strip(),
        'kind': raw.codigotipogasto,
        'detail': raw.codigodetallegasto,
        'concept_code': ['-'.join([k] + [c for c in codes if c != NO_LEVEL]) for k, codes in zip(raw.codigotipogasto, levels)],
        'concept_name': [next(n for c, n in zip(reversed(codes), reversed(ns)) if c != NO_LEVEL).strip()
                         for codes, ns in zip(levels, names)],
        'approved': pd.to_numeric(raw.apropiacionvigente),
        'commitments': pd.to_numeric(raw.compromisos),
        'obligations': pd.to_numeric(raw.obligaciones),
        'executed': pd.to_numeric(raw.pagos),
    })
    df = df[~((df.kind == FUNCIONAMIENTO) & (df.detail == FINANCIAL_ASSETS)) & ~df.concept_code.isin(SGP_LINES)]
    df['admin2'] = df.entity_code + ' ' + df.entity
    df['func_sub'] = [central_func_sub(s, e) for s, e in zip(df.sector, df.entity_code)]
    df['func'] = [central_func(s, e, f) for s, e, f in zip(df.sector, df.entity_code, df.func_sub)]
    df[['econ', 'econ_sub']] = pd.DataFrame(
        [central_econ(k, d, c, e, n) for k, d, c, e, n in zip(df.kind, df.detail, df.concept_code, df.entity, df.concept_name)],
        index=df.index)
    # Lines repeat per funding source, situación de fondos and recurso presupuestal
    keys = CENTRAL_COLUMNS[:9]
    out = df.groupby(keys, as_index=False, dropna=False)[CENTRAL_COLUMNS[9:]].sum()
    assert abs(out.executed.sum() - df.executed.sum()) < 1, f'{year}: lines do not sum to the source'
    return out[CENTRAL_COLUMNS]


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
