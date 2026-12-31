"""Download Colombia revenue and expenditure data from datos.gov.co into the BOOSTProcessed input folder.

Databricks can't reach datos.gov.co, so run this wherever the site is reachable; the files sync
to the UC volume like the other raw inputs. Each run rewrites every complete year, which picks up
revisions to earlier years.

    RAW_INPUT_DIR=".../Documents - BOOSTProcessed/input/Data from authorities" python Colombia/download_datos_gov_co.py
"""
import json
import os
import urllib.parse
import urllib.request
from datetime import date
from pathlib import Path

DATOS_URL = 'https://www.datos.gov.co/resource'
PGN_INGRESOS = '22f3-gynv'
CUIPO_INGRESOS_EJECUCION = '9axr-9gnb'
CUIPO_INGRESOS_PROGRAMACION = '22ah-ddsj'
PGN_GASTOS = '5phs-yqfw'
CUIPO_GASTOS_EJECUCION = '4f7r-epif'
PGN_FIRST_YEAR = 2019
# CUIPO's datasets start with 2023 Q1; earlier subnational years come from the FUT/CUIPO workbooks
CUIPO_FIRST_YEAR = 2023
# Departamentos, Municipios, Bogotá, San Andrés. Filtering on ámbito rather than FUT code keeps
# municipalities created with non-standard codes (e.g. Coveñas 89970221, Tuchín 923271490).
TERRITORIAL_AMBITOS = ('A438', 'A439', 'A440', 'A441')
TIMEOUT = 1800


def get(dataset, fmt, params):
    query = urllib.parse.urlencode(params)
    request = urllib.request.Request(f'{DATOS_URL}/{dataset}.{fmt}?{query}', headers={'User-Agent': 'mega-boost'})
    with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
        return response.read()


def row_count(dataset, where):
    return int(json.loads(get(dataset, 'json', {'$select': 'count(*) AS n', '$where': where}))[0]['n'])


def download(dataset, where, path):
    path.write_bytes(get(dataset, 'csv', {'$where': where, '$limit': 10_000_000}))
    print(f'{path.name}: {row_count(dataset, where)} rows')


def snapshot_dir(raw_input_dir):
    out = Path(raw_input_dir) / 'Colombia' / 'datos_gov_co'
    out.mkdir(parents=True, exist_ok=True)
    return out


def download_pgn_revenue(out):
    for year in range(PGN_FIRST_YEAR, date.today().year + 1):
        where = f"anio='{year}' AND nombremes='Diciembre'"
        if row_count(PGN_INGRESOS, where):  # only complete years
            download(PGN_INGRESOS, where, out / f'pgn_ingresos_{year}.csv')


def download_cuipo_revenue(out):
    ambitos = ', '.join(f"'{a}'" for a in TERRITORIAL_AMBITOS)
    for year in range(CUIPO_FIRST_YEAR, date.today().year + 1):
        period = f"periodo='{year}1201'"
        if not row_count(CUIPO_INGRESOS_EJECUCION, period):  # December is the full year
            continue
        download(CUIPO_INGRESOS_EJECUCION, f'{period} AND ambito_codigo IN ({ambitos})',
                 out / f'cuipo_ingresos_ejecucion_{year}.csv')
        # Programación's values sit one column off its header (the ámbito code is under `cuenta`)
        download(CUIPO_INGRESOS_PROGRAMACION, f'{period} AND (ambito_codigo IN ({ambitos}) OR cuenta IN ({ambitos}))',
                 out / f'cuipo_ingresos_programacion_{year}.csv')


def download_pgn_expenditure(out):
    for year in range(PGN_FIRST_YEAR, date.today().year + 1):
        # Reservas and cuentas por pagar are prior years' commitments, already counted in their year
        where = f"anio='{year}' AND nombremes='Diciembre' AND vigencia='VigenciaActual'"
        if row_count(PGN_GASTOS, where):
            download(PGN_GASTOS, where, out / f'pgn_gastos_{year}.csv')


def download_cuipo_expenditure(out):
    ambitos = ', '.join(f"'{a}'" for a in TERRITORIAL_AMBITOS)
    # Summed over financing source, CPC, BPIN etc. on the server: the full rows run to millions a year
    keys = ['codigo_entidad', 'nombre_entidad', 'cuenta', 'nombre_cuenta', 'cod_seccion_presupuestal',
            'nom_seccion_presupuestal', 'cod_vigencia_del_gasto']
    select = ', '.join(keys + [f'sum({m}) AS {m}' for m in ('compromisos', 'obligaciones', 'pagos')])
    for year in range(CUIPO_FIRST_YEAR, date.today().year + 1):
        period = f"periodo='{year}1201'"
        if not row_count(CUIPO_GASTOS_EJECUCION, period):
            continue
        where = f'{period} AND ambito_codigo IN ({ambitos})'
        path = out / f'cuipo_gastos_ejecucion_{year}.csv'
        path.write_bytes(get(CUIPO_GASTOS_EJECUCION, 'csv',
                             {'$select': select, '$where': where, '$group': ', '.join(keys), '$limit': 10_000_000}))
        print(f'{path.name}: written')


if __name__ == '__main__':
    raw_input_dir = os.environ.get('RAW_INPUT_DIR') or input('Enter the raw input directory: ').strip()
    out = snapshot_dir(raw_input_dir)
    download_pgn_revenue(out)
    download_cuipo_revenue(out)
    download_pgn_expenditure(out)
    download_cuipo_expenditure(out)
