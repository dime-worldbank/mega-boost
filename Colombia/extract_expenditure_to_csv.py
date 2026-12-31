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

# Subnational CUIPO years: workbooks for 2021-2022, datos.gov.co snapshots from 2023
CUIPO_FIRST_YEAR, SUBNATIONAL_DATOS_FIRST_YEAR = 2021, 2023
# Both sources are read into the workbook extract's column names
SUBNATIONAL_COLUMNS = {
    'codigo_entidad': 'codigofut', 'nombre_entidad': 'nombreentidad',
    'cuenta': 'concepto_cod', 'nombre_cuenta': 'nombreconcepto',
    'cod_seccion_presupuestal': 'seccionpresupuestal', 'nom_seccion_presupuestal': 'nombreseccion',
    'cod_vigencia_del_gasto': 'vigenciagasto',
    'compromisos': 'compromisos', 'obligaciones': 'obligaciones', 'pagos': 'pagos',
}
# Workbook headers (normalized) that differ between the 2021 and 2022 layouts
WORKBOOK_RENAMES = {
    'nombreseccionpresupuestal': 'nombreseccion', 'codigoseccionpresupuestal': 'seccionpresupuestal',
    'codigoconcepto': 'concepto_cod', 'concepto': 'nombreconcepto', 'entidad': 'nombreentidad',
    'codigovigenciadelgasto': 'vigenciagasto',
}
PARTITION = ['codigofut', 'seccionpresupuestal', 'vigenciagasto']
# econ1..econ5 are the names of a line's 3, 5, 8, 11 and 15-character code prefixes
ECON_LEVELS = [3, 5, 8, 11, 15]
CURRENT_YEAR_BUDGET = 1  # vigencia del gasto; 2 is reserves from earlier years
SUBNATIONAL_COLUMNS_OUT = ['year', 'codigofut', 'entity_name', 'concept_code', 'econ1', 'econ2', 'econ3', 'econ4', 'econ5',
                           'func1', 'func', 'econ', 'compromisos', 'obligaciones', 'pagos']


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


def typed_cuipo(df, year):
    df = df.copy()
    df['codigofut'] = pd.to_numeric(df.codigofut).astype('Int64').astype(str)
    df['seccionpresupuestal'] = pd.to_numeric(df.seccionpresupuestal).astype('Int64')
    df['vigenciagasto'] = pd.to_numeric(df.vigenciagasto).astype('Int64')
    for measure in ['compromisos', 'obligaciones', 'pagos']:
        df[measure] = pd.to_numeric(df[measure])
    for text in ['nombreentidad', 'concepto_cod', 'nombreconcepto', 'nombreseccion']:
        df[text] = df[text].astype('string').str.strip()
    df['year'] = year
    return df


def read_cuipo_snapshot(path, year):
    return typed_cuipo(pd.read_csv(path, dtype=str)[list(SUBNATIONAL_COLUMNS)].rename(columns=SUBNATIONAL_COLUMNS), year)


def header_key(cell):
    return re.sub(r'[\s\W]', '', unaccent(cell)).lower() if isinstance(cell, str) else cell


def read_cuipo_workbook(path, year):
    head = pd.read_excel(path, sheet_name=0, header=None, nrows=40)
    header_row = next((i for i, row in head.iterrows()
                       if {'compromisos', 'pagos'} <= {header_key(v) for v in row}), None)
    assert header_row is not None, f"{path}: no header row with 'compromisos' and 'pagos'"
    df = pd.read_excel(path, sheet_name=0, header=header_row, dtype=str)
    df.columns = [WORKBOOK_RENAMES.get(header_key(c), header_key(c)) for c in df.columns]
    missing = set(SUBNATIONAL_COLUMNS.values()) - set(df.columns)
    assert not missing, f'{path}: missing columns {sorted(missing)}'
    return typed_cuipo(df[list(SUBNATIONAL_COLUMNS.values())], year)


def is_line_item(code, next_code):
    """A row is a line item unless the next code in its partition is its child."""
    if len(code) < 4:
        return False
    n = next_code if isinstance(next_code, str) else ''
    if len(n) == 15 and n[:len(n) - 4] == code:
        return False
    return not (len(n) >= 3 and n[:len(n) - 3] == code)


def cuipo_entity_type(code, name):
    name = name.lower() if isinstance(name, str) else ''
    if 'hospital' in name:
        return 'Hospital'
    if 'universidad' in name:
        return 'Universidad'
    if 'departament' in name:
        return 'Departamento'
    if code.startswith('21') and 'corporaci' not in name:
        return 'Municipalidad'
    return None


def cuipo_func1(seccion, entity_type):
    section = f'{seccion:02d}' if pd.notna(seccion) else ''
    if section in ('02', '21') or entity_type == 'Hospital':
        return 'Health'
    if section == '24':
        return 'Pensions'
    if section == '22':
        return 'Education'
    return 'General public services'


def cuipo_econ(code):
    """BOOST econ from the CUIPO concept code: 2.1 funcionamiento, 2.2 deuda, 2.3 inversión and 2.4
    operación comercial (hospitals, 2021), then the object of expenditure. None for financial assets,
    which aren't spending."""
    if code.startswith('2.2.'):
        return 'Interest on debt'
    expense = code[4:5] if code[:4] in ('2.1.', '2.3.', '2.4.') else ''
    return {'1': 'Wage bill', '2': 'Goods and services', '4': 'Capital expenditures', '6': None}.get(expense, 'Other expenses')


def cuipo_line_items(raw, year):
    """BOOST line items from every concept row a CUIPO source lists for a year."""
    raw = raw[raw.concepto_cod.notna()]
    names = {length: raw[raw.concepto_cod.str.len() == length].drop_duplicates('concepto_cod')
                         .set_index('concepto_cod').nombreconcepto.to_dict()
             for length in ECON_LEVELS}
    df = raw.copy()
    df['entity_type'] = [cuipo_entity_type(c, n) for c, n in zip(df.codigofut, df.nombreentidad)]
    if year == 2021:
        # 2021 lists every public entity reporting to CUIPO
        df = df[df.entity_type.notna()]
    df = df.sort_values(PARTITION + ['concepto_cod'], kind='stable', na_position='first')
    df['next_code'] = df.groupby(PARTITION, dropna=False).concepto_cod.shift(-1)
    df = df[[is_line_item(c, n) for c, n in zip(df.concepto_cod, df.next_code)]]
    df = df[df.vigenciagasto == CURRENT_YEAR_BUDGET].copy()
    for i, length in enumerate(ECON_LEVELS, start=1):
        df[f'econ{i}'] = df.concepto_cod.str[:length].map(names[length])
    df = df.dropna(subset=['econ1', 'econ2', 'econ3'])
    df['econ'] = df.concepto_cod.map(cuipo_econ)
    df = df[df.econ.notna()]
    df['func1'] = [cuipo_func1(s, t if year == 2021 else None) for s, t in zip(df.seccionpresupuestal, df.entity_type)]
    df['func'] = df.func1.replace({'Pensions': 'Social protection'})
    df['pagos'] = df.pagos.where(~(df.obligaciones.notna() & df.pagos.isna()), df.obligaciones)
    df = df.rename(columns={'nombreentidad': 'entity_name', 'concepto_cod': 'concept_code'})
    return df[SUBNATIONAL_COLUMNS_OUT].reset_index(drop=True)


def cuipo_workbooks(gastos_dir):
    files = {int(Path(p).stem.split('_')[0]): p for p in sorted(glob(f'{gastos_dir}/*_EJECUCION_DE_GASTOS.xlsx'))}
    return {y: p for y, p in files.items() if CUIPO_FIRST_YEAR <= y < SUBNATIONAL_DATOS_FIRST_YEAR}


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

    sources = {year: (read_cuipo_workbook, path)
               for year, path in cuipo_workbooks(f'{RAW_INPUT_DIR}/{COUNTRY}/subnational/gastos').items()}
    sources.update({year: (read_cuipo_snapshot, path)
                    for year, path in snapshot_years(datos_dir, 'cuipo_gastos_ejecucion').items()
                    if year >= SUBNATIONAL_DATOS_FIRST_YEAR})
    for year, (reader, path) in sorted(sources.items()):
        df = cuipo_line_items(reader(path, year), year)
        print(year, df.shape, path)
        df.to_csv(f'{microdata_csv_dir}/subnational_gastos_cuipo_{year}.csv', index=False)
