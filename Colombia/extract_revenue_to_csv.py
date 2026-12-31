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

PREDIAL_CATEGORY = ('Income Tax', None)

# Snapshots written by download_datos_gov_co.py
DATOS_DIR = 'datos_gov_co'
# Subnational years from CUIPO on datos.gov.co; earlier years come from the FUT/CUIPO workbooks
SUBNATIONAL_DATOS_FIRST_YEAR = 2023
# PGN niveluno 1 is Ingresos Corrientes de la Nación; every one of its lines must be in the label map
PGN_CURRENT_REVENUE = '1'
CENTRAL_BORROWING = {'recursos de credito interno', 'recursos de credito externo'}
# The PGN books import VAT inside this line; customs_tariff_shares.csv splits it out
CUSTOMS_LINE = 'impuesto sobre aduanas y recargos'
IMPORT_VAT_SUFFIX = ': IVA EXTERNO (ESTIMADO)'

# Workbook author's label rules, for lines no code rule or label map categorises; first match wins.
# The workbook's pre-2019 Revenue rows apply the same rules as formulas, so keep the two in step.
EXCISE_BY_PRODUCT = 'excise by product'
FUELS = ('Excises', 'Excises (Fuels)')
KEYWORD_RULES = [
    ('impuesto al consumo', EXCISE_BY_PRODUCT), ('impuesto nacional al consumo', EXCISE_BY_PRODUCT),
    ('multa', ('Permits and Fees', None)), ('tasas y derechos', ('Permits and Fees', None)),
    ('impuesto al patrimonio', ('Property Taxes', None)), ('impuesto a la riqueza', ('Property Taxes', None)),
    ('impuesto sobre la riqueza', ('Property Taxes', None)),
    ('impuesto sobre aduanas', ('Customs', None)),
    ('carbono', FUELS), ('gasolina', FUELS), ('acpm', FUELS),
]
EXCISE_PRODUCTS = [('cerveza', 'Excises (Alcohol)'), ('licor', 'Excises (Alcohol)'), ('vino', 'Excises (Alcohol)'),
                   ('aperitivo', 'Excises (Alcohol)'), ('cigarrillo', 'Excises (Tobacco)'), ('tabaco', 'Excises (Tobacco)'),
                   ('gasolina', 'Excises (Fuels)'), ('acpm', 'Excises (Fuels)')]

CENTRAL_COLUMNS = ['year', 'econ1', 'econ2', 'econ3', 'econ4', 'concept_code', 'approved', 'executed',
                   'econ_rev', 'econ_rev_sub', 'exclude_from_total']


def normalize_label(s):
    s = re.sub(r'\s+\d+/$', '', str(s).strip())
    s = unicodedata.normalize('NFKD', s).encode('ascii', 'ignore').decode().lower()
    return ' '.join(re.sub(r'[^a-z0-9]+', ' ', s).split())


def load_line_map(path):
    return pd.read_csv(path, dtype=str).fillna('')


def load_tariff_shares(path):
    return pd.read_csv(path).set_index('year')


def keyword_category(labels):
    """Category from KEYWORD_RULES for the first label (econ3, then econ4) that matches; None if none do."""
    labels = [normalize_label(l) for l in labels if isinstance(l, str)]
    for label in labels:
        for keyword, category in KEYWORD_RULES:
            if re.search(rf'\b{keyword}', label):
                if category == EXCISE_BY_PRODUCT:
                    text = ' '.join(labels)
                    sub = next((s for product, s in EXCISE_PRODUCTS if re.search(rf'\b{product}', text)), None)
                    return 'Excises', sub
                return category
    return None


def central_category(line_map, niveluno, label, econ3):
    """Precedence: (niveluno, label), then ('*', label), then the keyword rules."""
    for key in (niveluno, '*'):
        hit = line_map[(line_map.niveluno == key) & (line_map.label == label)]
        if len(hit) and hit.iloc[0].econ_rev:
            return hit.iloc[0].econ_rev, hit.iloc[0].econ_rev_sub or None
    return keyword_category([econ3, label]) or (None, None)


def distinct_level(name, *others):
    return name if isinstance(name, str) and name not in others else None


def split_customs(row, shares):
    """The customs line as two rows: tariff revenue, and import VAT moved to VAT."""
    if row.year not in shares.index:
        raise ValueError(f'No customs tariff share for {row.year}; add it to auxiliary/customs_tariff_shares.csv')
    share = shares.loc[row.year]
    customs, vat = row.copy(), row.copy()
    customs['approved'] = row.approved * share.tariff_share_approved
    customs['executed'] = row.executed * share.tariff_share_executed
    vat['approved'] = row.approved - customs.approved
    vat['executed'] = row.executed - customs.executed
    vat['econ4'] = row.econ4 + IMPORT_VAT_SUFFIX
    customs['econ_rev'], customs['econ_rev_sub'] = 'Customs', None
    vat['econ_rev'], vat['econ_rev_sub'] = 'VAT', None
    return [customs, vat]


def read_pgn_revenue(path, line_map, shares):
    raw = pd.read_csv(path, dtype=str)
    year = int(raw.anio.iloc[0])
    assert (raw.anio.astype(int) == year).all() and (raw.nombremes == 'Diciembre').all(), \
        f'{path}: expected December rows for a single year'
    raw['approved'] = pd.to_numeric(raw.aforovigente)
    raw['executed'] = pd.to_numeric(raw.recaudoefectivoacumuladoneto)
    # Lines repeat per funding source and situación de fondos
    levels = ['niveluno', 'nombreniveluno', 'nombrenivelcinco', 'nombrenivelseis', 'nombrerubro']
    df = raw.groupby(['codigorubro'] + levels, as_index=False, dropna=False)[['approved', 'executed']].sum()
    df['year'] = year
    df['concept_code'] = df.codigorubro
    df['econ1'] = df.nombreniveluno
    df['econ4'] = df.nombrerubro
    df['econ2'] = [distinct_level(n, e1, e4) for n, e1, e4 in zip(df.nombrenivelcinco, df.econ1, df.econ4)]
    df['econ3'] = [distinct_level(n, e2, e4) for n, e2, e4 in zip(df.nombrenivelseis, df.econ2, df.econ4)]
    df['label'] = df.econ4.map(normalize_label)

    mapped = set(line_map[line_map.niveluno.isin([PGN_CURRENT_REVENUE, '*'])].label)
    unmapped = sorted(set(df[df.niveluno == PGN_CURRENT_REVENUE].label) - mapped)
    if unmapped:
        raise ValueError(f'Unmapped central revenue line in {year}: {", ".join(unmapped)}')

    df[['econ_rev', 'econ_rev_sub']] = pd.DataFrame(
        [central_category(line_map, n, l, e3) for n, l, e3 in zip(df.niveluno, df.label, df.econ3)], index=df.index)
    df['exclude_from_total'] = df.nombrenivelcinco.map(normalize_label).isin(CENTRAL_BORROWING)

    is_customs = (df.niveluno == PGN_CURRENT_REVENUE) & (df.label == CUSTOMS_LINE)
    split = [r for _, row in df[is_customs].iterrows() for r in split_customs(row, shares)]
    out = pd.concat([df[~is_customs], pd.DataFrame(split)], ignore_index=True).sort_values('concept_code', kind='stable')
    for measure in ['approved', 'executed']:
        assert abs(out[measure].sum() - raw[measure].sum()) < 1, f'{year} {measure}: lines do not sum to the source'
    return out[CENTRAL_COLUMNS].reset_index(drop=True)


SUBNATIONAL_COLUMNS = ['year', 'codigo_fut', 'entity_name', 'concept_code', 'econ1', 'econ2', 'econ3', 'econ4',
                       'approved', 'executed', 'econ_rev', 'econ_rev_sub', 'exclude_from_total']
SUBNATIONAL_ROOT_CODES = {'TI', '1'}
SUBNATIONAL_FIRST_YEAR = 2019
SUBNATIONAL_SHEETS = ['Raw', 'Ejecución de Ingresos', 'Programación de Ingresos']
SUBNATIONAL_RELATIVE_TOLERANCE = 1e-4
# Departments (11…) and municipalities (21…); 2021 files list every public entity
TERRITORIAL_FUT_PREFIXES = ('11', '21')
# Header names vary across the 2019-2022 layouts
CODE_HEADERS = {'codigoconcepto', 'conceptocod', 'codigoconceptocod'}
NAME_HEADERS = ['concepto', 'nombreconcepto']
ENTITY_HEADERS = ['codigofut', 'entidadterritorialid', 'nombreentidad']
# 2021's EntidadTerritorialID holds '110505000 Antioquia', the short name used in later years
ENTITY_NAME_HEADERS = ['entidad', 'nombreentidad', 'entidadterritorialid', 'nombrefut']
EXECUTED_HEADERS = ['totalrecaudo', 'totalingresos']  # FUT Total Ingresos includes sin situación de fondos
APPROVED_HEADERS = ['presupuestodefinitivo']
CONCEPT_CODE = r'^\d+(\.\d+)*$'


PREDIAL = 'predial'
EXCLUDED = 'excluded'
# CUIPO (2021+) and FUT (2019-2020) code prefixes; longest match wins
SUBNATIONAL_RULES = {
    '1.1.01.01.200': PREDIAL, 'TI.A.1.3': PREDIAL,
    '1.1.01.02.109': ('Excises', 'Excises (Fuels)'), 'TI.A.1.26': ('Excises', 'Excises (Fuels)'),
    '1.1.01.02.106': ('Excises', 'Excises (Tobacco)'), 'TI.A.1.18': ('Excises', 'Excises (Tobacco)'),
    **{c: ('Excises', 'Excises (Alcohol)') for c in
       ['1.1.01.02.103', '1.1.01.02.104', '1.1.01.02.105', 'TI.A.1.14', 'TI.A.1.15', 'TI.A.1.16', 'TI.A.1.17']},
    **{c: ('Permits and Fees', None) for c in
       ['1.1.01.01.100', '1.1.01.02.300', '1.1.02.02', '1.1.02.03', 'TI.A.1.2', 'TI.A.1.28', 'TI.A.2.1', 'TI.A.2.2']},
    # Transfers and financing: out of total revenue to avoid double counting
    **{c: EXCLUDED for c in
       ['1.1.02.06', '1.2.06', '1.2.07', '1.2.08', '1.2.10', '1.2.12', 'TI.A.2.6', 'TI.B.1', 'TI.B.4', 'TI.B.6', 'TI.B.10']},
    # Fondo de subsidio de la sobretasa a la gasolina; CUIPO books it under capital transfers (1.2.08.06.001)
    'TI.B.3': EXCLUDED,
}


def classify_subnational(code, labels=()):
    matches = [p for p in SUBNATIONAL_RULES if code == p or code.startswith(p + '.')]
    rule = SUBNATIONAL_RULES[max(matches, key=len)] if matches else keyword_category(labels)
    if rule == EXCLUDED:
        return None, None, True
    if rule == PREDIAL:
        return PREDIAL_CATEGORY[0], PREDIAL_CATEGORY[1], False
    if rule is None:
        return 'Subnational Own Revenues', None, False
    return rule[0], rule[1], False


def header_key(v):
    return normalize_label(v).replace(' ', '') if isinstance(v, str) else ''


def read_subnational_sheet(path):
    xl = pd.ExcelFile(path)
    sheet = next((s for s in SUBNATIONAL_SHEETS if s in xl.sheet_names), xl.sheet_names[0])
    head = pd.read_excel(path, sheet_name=sheet, header=None, nrows=40, dtype=str)
    header_row = next(i for i, row in head.iterrows() if any(header_key(v) in CODE_HEADERS for v in row))
    df = pd.read_excel(path, sheet_name=sheet, header=header_row, dtype=str)
    keys = [header_key(c.split('.')[0] if re.search(r'\.\d+$', c) else c) for c in df.columns]

    def col(candidates, after=None):
        for cand in candidates:
            if cand in keys:
                return df.iloc[:, keys.index(cand)]
        # 2021 names the concept column just 'Nombre', right after the code
        return df.iloc[:, after + 1] if after is not None else None

    code_idx = next(i for i, k in enumerate(keys) if k in CODE_HEADERS)
    code = df.iloc[:, code_idx].astype(str).str.strip()
    name = col(NAME_HEADERS, after=code_idx).astype(str).str.strip()
    name = pd.Series([n[len(c):].strip() if n.startswith(c + ' ') else n for c, n in zip(code, name)], index=df.index)
    entity_name = (col(ENTITY_NAME_HEADERS).astype(str).str.strip().str.replace(r'^\d{9}\s*', '', regex=True)
                   .replace('', None))
    executed, approved = col(EXECUTED_HEADERS), col(APPROVED_HEADERS)
    return pd.DataFrame({
        'codigo_fut': col(ENTITY_HEADERS).astype(str).str.extract(r'^\s*(\d+)', expand=False),
        'entity_name': entity_name, 'concept_code': code, 'concept_name': name,
        'executed': pd.to_numeric(executed, errors='coerce') if executed is not None else float('nan'),
        'approved': pd.to_numeric(approved, errors='coerce') if approved is not None else float('nan'),
    })


def read_cuipo_ejecucion(path):
    df = pd.read_csv(path, dtype=str)
    return pd.DataFrame({
        'codigo_fut': df.codigo_entidad, 'entity_name': df.nombre_entidad,
        'concept_code': df.cuenta.str.strip(), 'concept_name': df.nombre_cuenta.str.strip(),
        'executed': pd.to_numeric(df.total_recaudo), 'approved': float('nan'),
    })


def read_cuipo_programacion(path):
    df = pd.read_csv(path, dtype=str)
    # The portal's programación values sit one column off its header: the concept code is under
    # ambito_codigo and presupuesto_definitivo under nom_detalle_sectorial
    shifted = df.ambito_codigo.str.strip().str.match(CONCEPT_CODE).mean() > 0.5
    code, name, approved = (('ambito_codigo', 'ambito_nombre', 'nom_detalle_sectorial') if shifted
                            else ('cuenta', 'nombre_cuenta', 'presupuesto_definitivo'))
    assert df[code].str.strip().str.match(CONCEPT_CODE).all(), f'{path}: unrecognised column layout'
    return pd.DataFrame({
        'codigo_fut': df.codigo_entidad, 'entity_name': df.nombre_entidad,
        'concept_code': df[code].str.strip(), 'concept_name': df[name].str.strip(),
        'executed': float('nan'), 'approved': pd.to_numeric(df[approved]),
    })


def leaf_rows(df, measure):
    df = df[df[measure].notna() & (df.concept_code != 'VAL') & ~df.concept_code.isin(SUBNATIONAL_ROOT_CODES)]
    parents = set()
    for (year, entity), codes in df.groupby(['year', 'codigo_fut']).concept_code:
        for c in set(codes):
            parts = c.split('.')
            parents.update((year, entity, '.'.join(parts[:i])) for i in range(1, len(parts)))
    is_leaf = pd.Series([(y, e, c) not in parents for y, e, c in zip(df.year, df.codigo_fut, df.concept_code)],
                        index=df.index, dtype=bool)
    return df[is_leaf].groupby(['year', 'codigo_fut', 'concept_code'], as_index=False)[measure].sum()


def leaf_rows_both(df):
    # Leaves per measure: approved can be budgeted one level above where it's collected
    return leaf_rows(df, 'approved').merge(leaf_rows(df, 'executed'), on=['year', 'codigo_fut', 'concept_code'], how='outer')


def read_subnational(year, ejecucion_path, programacion_path):
    raw = read_subnational_sheet(ejecucion_path)
    if programacion_path is not None:
        raw = pd.concat([raw.drop(columns='approved'), read_subnational_sheet(programacion_path).drop(columns='executed')])
    # 2021's 8-digit '21…' codes are regional corporations, not municipalities
    raw = raw[(raw.codigo_fut.str.len() == 9) & raw.codigo_fut.str.startswith(TERRITORIAL_FUT_PREFIXES)]
    return subnational_line_items(year, raw)


def read_cuipo_snapshot(year, ejecucion_path, programacion_path):
    # download_datos_gov_co.py already kept departments and municipalities, by ámbito
    raw = pd.concat([read_cuipo_ejecucion(ejecucion_path), read_cuipo_programacion(programacion_path)])
    return subnational_line_items(year, raw)


def subnational_line_items(year, raw):
    raw = raw.copy()
    raw['year'] = year
    for measure in ['approved', 'executed']:
        # An unrecognised header leaves a measure all-NaN, which the root check can't see
        assert raw[measure].notna().any(), f'{year}: no numeric {measure} values; check the source headers'
    names = raw.drop_duplicates('concept_code').set_index('concept_code').concept_name.to_dict()
    entity_names = raw.dropna(subset=['entity_name']).groupby('codigo_fut').entity_name.first()
    root = (raw[raw.concept_code.isin(SUBNATIONAL_ROOT_CODES)]
            .groupby(['year', 'codigo_fut'], as_index=False)[['approved', 'executed']].sum(min_count=1))
    df = leaf_rows_both(raw)
    df['entity_name'] = df.codigo_fut.map(entity_names)

    def labelled(code, depth):
        parts = code.split('.')
        if len(parts) < depth:
            return None
        prefix = '.'.join(parts[:depth])
        return f'{prefix} {names.get(prefix, "")}'.strip()

    for i, depth in enumerate([2, 3, 4], start=1):
        df[f'econ{i}'] = df.concept_code.map(lambda c: labelled(c, depth) if len(c.split('.')) > depth else None)
    df['econ4'] = df.concept_code.map(lambda c: f'{c} {names.get(c, "")}'.strip())

    df[['econ_rev', 'econ_rev_sub', 'exclude_from_total']] = pd.DataFrame(
        [classify_subnational(c, (e3, e4)) for c, e3, e4 in zip(df.concept_code, df.econ3, df.econ4)], index=df.index)

    sums = df.groupby('codigo_fut')[['approved', 'executed']].sum(min_count=1)
    check = root.drop(columns='year').set_index('codigo_fut').join(sums, rsuffix='_leaves')
    for measure in ['approved', 'executed']:
        gap = check[measure].fillna(0) - check[f'{measure}_leaves'].fillna(0)
        mismatched = check[gap.abs() > 1e3]
        if not mismatched.empty:
            print(f'{year} {measure}: {len(mismatched)} entities whose leaf rows differ from their root row\n{mismatched}')
        assert abs(gap.sum()) <= SUBNATIONAL_RELATIVE_TOLERANCE * check[measure].sum(), \
            f'{year} {measure}: leaf rows do not add up to the root rows (gap {gap.sum()} of {check[measure].sum()})'
    return df[SUBNATIONAL_COLUMNS], root


def subnational_files(ingresos_dir):
    """{year: (ejecucion_path, programacion_path | None)} for the workbook years, before SUBNATIONAL_DATOS_FIRST_YEAR."""
    files = {}
    for path in sorted(glob(f'{ingresos_dir}/*.xlsx')):
        name = normalize_label(Path(path).stem)
        year = int(re.match(r'(\d{4})', name).group(1)) if re.match(r'\d{4}', name) else None
        if year is None or not SUBNATIONAL_FIRST_YEAR <= year < SUBNATIONAL_DATOS_FIRST_YEAR:
            continue
        ejec, prog = files.get(year, (None, None))
        if 'futingresos' in name.replace(' ', ''):
            ejec = path
        elif 'ejecucion' in name:
            ejec = path
        elif 'programacion' in name or 'approved' in name:
            prog = path
        files[year] = (ejec, prog)
    for year, (ejec, prog) in files.items():
        assert ejec is not None, f'No ejecución file found for subnational {year} in {ingresos_dir}'
        # FUT years carry both measures in one file; CUIPO years need the programación file too
        is_fut = 'futingresos' in normalize_label(Path(ejec).stem).replace(' ', '')
        assert is_fut or prog is not None, f'No programación file found for subnational {year} in {ingresos_dir}'
    return files


def cuipo_snapshots(datos_dir):
    """{year: (ejecucion_path, programacion_path)} for the CUIPO years on datos.gov.co."""
    files = {}
    for path in sorted(glob(f'{datos_dir}/cuipo_ingresos_ejecucion_*.csv')):
        year = int(re.search(r'(\d{4})\.csv$', path).group(1))
        programacion = path.replace('_ejecucion_', '_programacion_')
        assert os.path.exists(programacion), f'No CUIPO programación snapshot for {year} in {datos_dir}'
        files[year] = (path, programacion)
    return files


if __name__ == '__main__':
    if IS_DATABRICKS:
        # RAW_INPUT_DIR and prepare_raw_microdata_csv_dir come from %run ../utils
        microdata_csv_dir = prepare_raw_microdata_csv_dir(COUNTRY)
    else:
        RAW_INPUT_DIR = os.environ.get('RAW_INPUT_DIR') or input('Enter the raw input directory: ').strip()
        microdata_csv_dir = os.environ.get('OUTPUT_DIR') or input('Enter the output directory: ').strip()
        Path(microdata_csv_dir).mkdir(parents=True, exist_ok=True)

    auxiliary_dir = f'{RAW_INPUT_DIR}/{COUNTRY}/auxiliary'
    datos_dir = f'{RAW_INPUT_DIR}/{COUNTRY}/{DATOS_DIR}'
    line_map = load_line_map(f'{auxiliary_dir}/pgn_revenue_lines.csv')
    shares = load_tariff_shares(f'{auxiliary_dir}/customs_tariff_shares.csv')

    for path in sorted(glob(f'{datos_dir}/pgn_ingresos_*.csv')):
        df = read_pgn_revenue(path, line_map, shares)
        year = df.year.iloc[0]
        print(year, df.shape, path)
        df.to_csv(f'{microdata_csv_dir}/revenue_central_{year}.csv', index=False)

    subnational = {year: (read_subnational, paths)
                   for year, paths in subnational_files(f'{RAW_INPUT_DIR}/{COUNTRY}/subnational/ingresos').items()}
    subnational.update({year: (read_cuipo_snapshot, paths) for year, paths in cuipo_snapshots(datos_dir).items()})
    for year, (reader, (ejecucion_path, programacion_path)) in sorted(subnational.items()):
        df, root = reader(year, ejecucion_path, programacion_path)
        print(year, df.shape, ejecucion_path, programacion_path)
        df.to_csv(f'{microdata_csv_dir}/revenue_subnational_{year}.csv', index=False)
        root.to_csv(f'{microdata_csv_dir}/revenue_subnational_root_{year}.csv', index=False)
