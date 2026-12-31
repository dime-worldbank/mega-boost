"""Integration tests for Colombia/extract_expenditure_to_csv: run the notebook end to end against
synthetic datos.gov.co snapshots and check the CSVs transform_load_raw_dlt.py reads."""
import os
import shutil
import unittest

import pandas as pd

from helpers import REPO_ROOT, run_script, write_workbook

NB = "Colombia/extract_expenditure_to_csv.py"
NB_DIR = os.path.join(REPO_ROOT, "Colombia")
TMP = os.path.join(REPO_ROOT, "tests", ".fixtures_tmp", "col_exp")
INPUT_ROOT = os.path.join(TMP, "input")
OUT_DIR = os.path.join(TMP, "out")
DATOS_DIR = os.path.join(INPUT_ROOT, "Colombia", "datos_gov_co")
GASTOS_DIR = os.path.join(INPUT_ROOT, "Colombia", "subnational", "gastos")

# One PGN line per BOOST mapping rule: (case, sector, entity code, entity, tipo de gasto,
# (detalle, nivel, cuarto, quinto), line name, expected (func, func_sub, econ, econ_sub)).
# Expected values come from the Cuadro No. 7-based DLT mapping this extract replaced, run on the same lines.
PGN_RULE_LINES = [
    ("judiciary", "RAMA JUDICIAL", "27-01-01", "RAMA JUDICIAL - TRIBUNALES", "A", ("01", "01", "01", "CD"), "SALARIO",
     ("Public order and safety", "Judiciary", "Wage bill", None)),
    ("public safety entity", "DEFENSA Y POLICIA", "15-11-00", "FONDO ROTATORIO DE LA POLICÍA", "A", ("02", "02", "CD", "CD"), "ADQUISICIONES",
     ("Public order and safety", "Public Safety", "Goods and services", None)),
    ("police", "DEFENSA Y POLICIA", "16-01-01", "POLICÍA NACIONAL - GESTIÓN GENERAL", "A", ("01", "01", "01", "CD"), "SALARIO",
     ("Public order and safety", "Public Safety", "Wage bill", None)),
    ("defence", "DEFENSA Y POLICIA", "15-01-01", "MINISTERIO DE DEFENSA NACIONAL", "A", ("01", "01", "01", "CD"), "SALARIO",
     ("Defence", None, "Wage bill", None)),
    ("economic affairs investment", "TRANSPORTE", "24-01-01", "MINISTERIO DE TRANSPORTE", "C", ("2401", "0600", "3", "1000G"), "4. CONVERGENCIA REGIONAL",
     ("Economic affairs", None, "Capital expenditures", None)),
    ("economic affairs commercialisation", "MINAS Y ENERGIA", "21-01-01", "MINISTERIO DE MINAS Y ENERGIA", "A", ("05", "01", "CD", "CD"), "ADQUISICIONES",
     ("Economic affairs", None, "Goods and services", None)),
    ("environment taxes", "AMBIENTE Y DESARROLLO SOSTENIBLE", "32-01-01", "MINISTERIO DE AMBIENTE", "A", ("08", "01", "CD", "CD"), "IMPUESTOS",
     ("Environmental protection", None, "Other expenses", None)),
    ("housing subsidy", "VIVIENDA, CIUDAD Y TERRITORIO", "40-01-01", "MINISTERIO DE VIVIENDA", "A", ("03", "03", "01", "040"), "SUBSIDIO FAMILIAR DE VIVIENDA",
     ("Housing and community amenities", None, "Subsidies", None)),
    ("social protection pension fund", "SALUD Y PROTECCION SOCIAL", "19-14-02", "FONDO PASIVO SOCIAL DE FERROCARRILES - PENSIONES", "A", ("03", "04", "02", "001"), "MESADAS PENSIONALES",
     ("Social protection", None, "Social benefits", "Pensions")),
    ("social protection non-pension", "SALUD Y PROTECCION SOCIAL", "19-12-00", "INVIMA", "A", ("02", "02", "CD", "CD"), "ADQUISICIONES",
     ("Social protection", None, "Goods and services", None)),
    ("health social assistance", "SALUD Y PROTECCION SOCIAL", "19-01-01", "MINISTERIO DE SALUD Y PROTECCION SOCIAL", "A", ("03", "03", "04", "052"), "PROGRAMA DE ALIMENTACIÓN",
     ("Health", None, "Social benefits", "Social Assistance")),
    ("recreation", "DEPORTE Y RECREACION", "43-01-01", "MINISTERIO DEL DEPORTE", "A", ("02", "02", "CD", "CD"), "ADQUISICIONES",
     ("Recreation, culture and religion", None, "Goods and services", None)),
    ("education", "EDUCACION", "22-01-01", "MINISTERIO DE EDUCACIÓN NACIONAL", "A", ("01", "01", "01", "CD"), "SALARIO",
     ("Education", None, "Wage bill", None)),
    ("pension entity goods", "HACIENDA", "13-01-05", "FONDO DE PENSIONES PÚBLICAS - PENSIONES", "A", ("02", "02", "CD", "CD"), "ADQUISICIONES",
     ("General public services", None, "Other expenses", None)),
    ("pension line name", "TRABAJO", "36-01-01", "MINISTERIO DEL TRABAJO", "A", ("03", "04", "02", "003"), "BONOS PENSIONALES (DE PENSIONES)",
     ("General public services", None, "Social benefits", "Pensions")),
    ("pension and subsidy", "TRABAJO", "36-01-02", "FONDO DE SOLIDARIDAD PENSIONAL - PENSIONES", "A", ("03", "03", "01", "070"), "SUBSIDIO APORTE A PENSIÓN",
     ("General public services", None, "Social benefits", "Pensions")),
    ("subsidy capital transfer", "TRABAJO", "36-01-01", "MINISTERIO DEL TRABAJO", "A", ("04", "01", "CD", "CD"), "SUBSIDIO A ENTIDADES",
     ("General public services", None, "Subsidies", None)),
    ("capital transfer", "TRABAJO", "36-01-01", "MINISTERIO DEL TRABAJO", "A", ("04", "02", "CD", "CD"), "A ENTIDADES",
     ("General public services", None, "Other expenses", None)),
    ("liabilities", "TRABAJO", "36-01-01", "MINISTERIO DEL TRABAJO", "A", ("07", "01", "CD", "CD"), "CESANTÍAS",
     ("General public services", None, "Other expenses", None)),
    ("national debt", "SERVICIO DE LA DEUDA PUBLICA NACIONAL", "14-01-00", "SERVICIO DE LA DEUDA PÚBLICA NACIONAL", "B", ("10", "01", "01", "CD"), "TÍTULOS DE DEUDA",
     ("General public services", None, "Interest on debt", None)),
    ("entity debt", "CONGRESO DE LA REPUBLICA", "01-01-01", "SENADO DE LA REPUBLICA", "B", ("09", "01", "03", "CD"), "OTRAS CUENTAS POR PAGAR",
     ("General public services", None, "Interest on debt", None)),
]
# Left out of BOOST spending: financial assets, and SGP participations counted in subnational spending
PGN_DROPPED_LINES = [
    ("financial assets", "HACIENDA", "13-01-01", "MINISTERIO DE HACIENDA", "A", ("06", "01", "CD", "CD"), "CONCESIÓN DE PRÉSTAMOS", None),
    ("SGP education", "HACIENDA", "13-01-01", "MINISTERIO DE HACIENDA", "A", ("03", "03", "05", "001"), "PARTICIPACIÓN PARA EDUCACIÓN", None),
    ("SGP health", "HACIENDA", "13-01-01", "MINISTERIO DE HACIENDA", "A", ("03", "03", "05", "002"), "PARTICIPACIÓN PARA SALUD", None),
]
PGN_LINES = PGN_RULE_LINES + PGN_DROPPED_LINES


def pgn_snapshot(year, lines=PGN_LINES):
    """pgn_gastos_{year}.csv. Line i has apropiación 1000+i and pagos 700+i, split across two funding
    sources as on the portal."""
    rows = []
    for i, (case, sector, code, entity, tipo, codes, line, expected) in enumerate(lines):
        for source, share in (("10 - RECURSOS CORRIENTES", 0.75), ("20 - INGRESOS CORRIENTES", 0.25)):
            rows.append({"anio": year, "nombremes": "Diciembre", "vigencia": "VigenciaActual", "sector": sector,
                         "recursospresupuestales": source, "codigoentidad": code, "nombreentidad": entity,
                         "codigotipogasto": tipo, "nombretipogasto": "X",
                         "codigodetallegasto": codes[0], "nombredetallegasto": line,
                         "codigonivelrubrogasto": codes[1], "nombrenivelrubrogasto": line,
                         "codigocuartonivel": codes[2], "nombrecuartonivel": line,
                         "codigoquintonivel": codes[3], "nombrequintonivel": line,
                         "apropiacionvigente": (1000 + i) * share, "compromisos": (900 + i) * share,
                         "obligaciones": (800 + i) * share, "pagos": (700 + i) * share})
    return pd.DataFrame(rows)


CUIPO_ROWS = [
    {"codigo_entidad": "110505000", "nombre_entidad": "Departamento de Antioquia", "cuenta": "2", "nombre_cuenta": "GASTOS",
     "cod_seccion_presupuestal": "16.0", "nom_seccion_presupuestal": "ADMINISTRACION CENTRAL", "cod_vigencia_del_gasto": "1",
     "compromisos": 100, "obligaciones": 90, "pagos": 80},
    {"codigo_entidad": "923271490", "nombre_entidad": "Tuchín", "cuenta": "2.1.1.01", "nombre_cuenta": " PLANTA DE PERSONAL ",
     "cod_seccion_presupuestal": "16.0", "nom_seccion_presupuestal": "ADMINISTRACION CENTRAL", "cod_vigencia_del_gasto": "1",
     "compromisos": 10, "obligaciones": 9, "pagos": None},
]

# CUIPO concept tree for the subnational tests
CUIPO_NAMES = {
    '2': 'GASTOS', '2.1': 'FUNCIONAMIENTO', '2.1.1': 'GASTOS DE PERSONAL', '2.1.1.01': 'PLANTA DE PERSONAL PERMANENTE',
    '2.1.1.01.01': 'FACTORES CONSTITUTIVOS DE SALARIO', '2.1.1.01.01.001': 'FACTORES SALARIALES COMUNES',
    '2.1.1.01.01.001.01': 'SUELDO BASICO',
    '2.1.2': 'ADQUISICION DE BIENES Y SERVICIOS', '2.1.2.02': 'ADQUISICIONES DIFERENTES DE ACTIVOS',
    '2.1.2.02.02': 'ADQUISICION DE SERVICIOS', '2.1.2.02.02.008': 'SERVICIOS PRESTADOS A LAS EMPRESAS Y SERVICIOS DE PRODUCCION',
    '2.1.3': 'TRANSFERENCIAS CORRIENTES', '2.1.3.07': 'PRESTACIONES PARA CUBRIR RIESGOS SOCIALES',
    '2.1.3.07.02': 'PRESTACIONES SOCIALES RELACIONADAS CON EL EMPLEO', '2.1.3.07.02.001': 'MESADAS PENSIONALES DE PENSIONES',
    '2.1.4': 'TRANSFERENCIAS DE CAPITAL', '2.1.4.02': 'TRANSFERENCIAS DE CAPITAL NO CONDICIONADAS',
    '2.1.4.02.05': 'A OTRAS ENTIDADES', '2.1.4.02.05.003': 'A EMPRESAS PUBLICAS',
    '2.1.6': 'ADQUISICION DE ACTIVOS FINANCIEROS', '2.1.6.02': 'ADQUISICION DE OTROS ACTIVOS FINANCIEROS',
    '2.1.6.02.03': 'APORTES DE CAPITAL',
    '2.1.7': 'DISMINUCION DE PASIVOS',
    '2.2': 'SERVICIO DE LA DEUDA PUBLICA', '2.2.2': 'SERVICIO DE LA DEUDA PUBLICA INTERNA', '2.2.2.01': 'PRINCIPAL',
    '2.2.2.01.02': 'PRESTAMOS', '2.2.2.01.02.002': 'ENTIDADES FINANCIERAS',
    '2.3': 'INVERSION', '2.3.1': 'GASTOS DE PERSONAL', '2.3.1.01': 'PLANTA DE PERSONAL PERMANENTE',
    '2.3.1.01.02': 'CONTRIBUCIONES INHERENTES A LA NOMINA', '2.3.1.01.02.003': 'APORTES DE CESANTIAS',
    '2.3.2': 'ADQUISICION DE BIENES Y SERVICIOS', '2.3.2.02': 'ADQUISICIONES DIFERENTES DE ACTIVOS',
    '2.3.2.02.02': 'ADQUISICION DE SERVICIOS', '2.3.2.02.02.008': 'SERVICIOS PRESTADOS A LAS EMPRESAS Y SERVICIOS DE PRODUCCION',
    '2.4': 'GASTOS DE OPERACION COMERCIAL', '2.4.1': 'GASTOS DE PERSONAL', '2.4.1.01': 'PLANTA DE PERSONAL PERMANENTE',
    '2.4.1.01.01': 'FACTORES CONSTITUTIVOS DE SALARIO', '2.4.1.01.01.001': 'FACTORES SALARIALES COMUNES',
}
FULL_TREE = [c for c in CUIPO_NAMES if not c.startswith('2.4')]
SALARY_BRANCH = ['2', '2.1', '2.1.1', '2.1.1.01', '2.1.1.01.01', '2.1.1.01.01.001', '2.1.1.01.01.001.01']
# 2.4 operación comercial, used by hospitals in 2021
COMMERCIAL_SALARY_BRANCH = ['2', '2.4', '2.4.1', '2.4.1.01', '2.4.1.01.01', '2.4.1.01.01.001']
# (year, codigofut, entity, sección presupuestal, concept codes); line i of entity e has compromisos 1000*(e+1)+i+0.5
CUIPO_ENTITIES = [
    (2024, '110505000', 'Departamento de Antioquia', 16, FULL_TREE),
    (2024, '211105001', 'Medellín', 22, SALARY_BRANCH),
    (2024, '212505001', 'Bello', 2, SALARY_BRANCH),
    (2024, '213705001', 'Envigado', 21, SALARY_BRANCH),
    (2024, '214105001', 'Itagüí', 24, SALARY_BRANCH),
    (2021, '110505000', 'Departamento de Antioquia', 16, SALARY_BRANCH),
    (2021, '216605266', 'MUNICIPIO DE ENVIGADO', 16, SALARY_BRANCH),
    (2021, '923271111', 'E.S.E. HOSPITAL SAN JUAN DE DIOS', 16, SALARY_BRANCH),
    (2021, '891180084', 'UNIVERSIDAD SURCOLOMBIANA', 16, SALARY_BRANCH),
    (2021, '217605000', 'CORPORACION AUTONOMA REGIONAL DEL VALLE', 16, SALARY_BRANCH),
    (2021, '899999115', 'EMPRESA DE ENERGIA', 16, SALARY_BRANCH),
    (2021, '923272222', 'E.S.E. HOSPITAL SAN SEBASTIAN', 16, COMMERCIAL_SALARY_BRANCH),
]

# Expected BOOST line items by compromisos - 0.5: (func1, func, econ). Taken from the previous DLT
# path run on the same rows, except that financial assets (2.1.6, line 1021) are now left out:
# the DLT only dropped them when the name carried an accent, which CUIPO's names don't.
CUIPO_EXPECTED = {
    1006: ("General public services", "General public services", "Wage bill"),
    1010: ("General public services", "General public services", "Goods and services"),
    1014: ("General public services", "General public services", "Other expenses"),
    1018: ("General public services", "General public services", "Capital expenditures"),
    1027: ("General public services", "General public services", "Interest on debt"),
    1032: ("General public services", "General public services", "Wage bill"),
    1036: ("General public services", "General public services", "Goods and services"),
    2006: ("Education", "Education", "Wage bill"),
    3006: ("Health", "Health", "Wage bill"),
    4006: ("Health", "Health", "Wage bill"),
    5006: ("Pensions", "Social protection", "Wage bill"),
    6006: ("General public services", "General public services", "Wage bill"),
    7006: ("General public services", "General public services", "Wage bill"),
    8006: ("Health", "Health", "Wage bill"),
    9006: ("General public services", "General public services", "Wage bill"),
    12005: ("Health", "Health", "Wage bill"),
}


def cuipo_rows(year):
    """CUIPO_ENTITIES' concept rows for one year, plus a reserves (vigencia 2) row for 2024."""
    rows = []
    for e, (y, code, entity, seccion, codes) in enumerate(CUIPO_ENTITIES):
        if y != year:
            continue
        for i, c in enumerate(codes):
            amount = 1000 * (e + 1) + i
            rows.append({"codigo": code, "entity": entity, "concept": c, "name": CUIPO_NAMES[c], "seccion": seccion,
                         "vigencia": 1, "compromisos": amount + 0.5, "obligaciones": amount + 0.25,
                         "pagos": None if c == "2.1.2.02.02.008" else amount})
    if year == 2024:
        rows.append({"codigo": "110505000", "entity": "Departamento de Antioquia", "concept": "2.1.1.01.01.001.01",
                     "name": CUIPO_NAMES["2.1.1.01.01.001.01"], "seccion": 16, "vigencia": 2,
                     "compromisos": 99999.5, "obligaciones": 99999.25, "pagos": 99999})
    return rows


def cuipo_snapshot(year):
    """cuipo_gastos_ejecucion_{year}.csv as download_datos_gov_co.py writes it."""
    return pd.DataFrame([{"codigo_entidad": r["codigo"], "nombre_entidad": r["entity"], "cuenta": r["concept"],
                          "nombre_cuenta": r["name"], "cod_seccion_presupuestal": f'{r["seccion"]}.0',
                          "nom_seccion_presupuestal": "SECCION", "cod_vigencia_del_gasto": str(r["vigencia"]),
                          "compromisos": r["compromisos"], "obligaciones": r["obligaciones"], "pagos": r["pagos"]}
                         for r in cuipo_rows(year)])


def cuipo_workbook(year):
    """{year}_EJECUCION_DE_GASTOS.xlsx in the 2021 layout: a title row above the header."""
    header = ["Codigo FUT", "Entidad", "Codigo Concepto", "Concepto", "Codigo Seccion Presupuestal",
              "Nombre Seccion Presupuestal", "Codigo Vigencia del Gasto", "Compromisos", "Obligaciones", "Pagos"]
    return {"Hoja1": [["EJECUCION DE GASTOS"], header, *[
        [r["codigo"], r["entity"], r["concept"], r["name"], r["seccion"], "SECCION", r["vigencia"],
         r["compromisos"], r["obligaciones"], r["pagos"]] for r in cuipo_rows(year)]]}


class ColombiaExpenditureExtractTest(unittest.TestCase):
    def setUp(self):
        shutil.rmtree(TMP, ignore_errors=True)
        os.makedirs(DATOS_DIR)
        os.makedirs(GASTOS_DIR)

    def run_nb(self):
        return run_script(NB, env={"RAW_INPUT_DIR": INPUT_ROOT, "OUTPUT_DIR": OUT_DIR}, cwd=NB_DIR)

    def write_pgn(self, year, lines=PGN_LINES):
        pgn_snapshot(year, lines).to_csv(os.path.join(DATOS_DIR, f"pgn_gastos_{year}.csv"), index=False)

    def central(self, year):
        return pd.read_csv(os.path.join(OUT_DIR, f"central_gastos_{year}.csv"))

    def test_central_boost_mapping(self):
        self.write_pgn(2024)
        self.run_nb()
        df = self.central(2024)
        self.assertEqual(len(df), len(PGN_RULE_LINES))  # funding sources summed, dropped lines left out
        df["case"] = [PGN_LINES[int(round(a)) - 1000][0] for a in df.approved]
        df = df.set_index("case")
        for i, (case, *_, expected) in enumerate(PGN_RULE_LINES):
            with self.subTest(case=case):
                row = df.loc[case]
                actual = tuple(None if pd.isna(v) else v for v in row[["func", "func_sub", "econ", "econ_sub"]])
                self.assertEqual(actual, expected)
                self.assertAlmostEqual(row.approved, 1000 + i)
                self.assertAlmostEqual(row.executed, 700 + i)

    def test_central_lines_keep_source_detail(self):
        self.write_pgn(2024)
        self.run_nb()
        df = self.central(2024)
        self.assertEqual(df.columns.tolist(), ["year", "sector", "admin2", "concept_code", "concept_name",
                                               "func", "func_sub", "econ", "econ_sub",
                                               "approved", "commitments", "obligations", "executed"])
        debt = df[df.sector == "SERVICIO DE LA DEUDA PUBLICA NACIONAL"].iloc[0]
        self.assertEqual(debt.admin2, "140100 SERVICIO DE LA DEUDA PÚBLICA NACIONAL")
        self.assertEqual((debt.concept_code, debt.concept_name), ("B-10-01-01", "TÍTULOS DE DEUDA"))
        self.assertEqual(df.year.unique().tolist(), [2024])

    def test_unmapped_expense_detail_fails(self):
        lines = PGN_LINES + [("new detail", "TRABAJO", "36-01-01", "MINISTERIO DEL TRABAJO", "A", ("99", "01", "CD", "CD"),
                              "NUEVO", None)]
        self.write_pgn(2024, lines)
        with self.assertRaises(AssertionError) as ctx:
            self.run_nb()
        self.assertIn("Unmapped central expense type/detail in 2024: [('A', '99')]", str(ctx.exception))

    def subnational(self, year):
        return pd.read_csv(os.path.join(OUT_DIR, f"subnational_gastos_cuipo_{year}.csv"),
                           dtype={"codigofut": str, "concept_code": str})

    def assert_boost_line_items(self, df, year):
        expected = {k: v for k, v in CUIPO_EXPECTED.items()
                    if CUIPO_ENTITIES[k // 1000 - 1][0] == year}
        self.assertEqual(sorted(int(c) for c in df.compromisos), sorted(expected))
        for _, row in df.iterrows():
            with self.subTest(line=int(row.compromisos)):
                self.assertEqual((row.func1, row.func, row.econ), expected[int(row.compromisos)])

    def test_cuipo_snapshot_boost_line_items(self):
        cuipo_snapshot(2024).to_csv(os.path.join(DATOS_DIR, "cuipo_gastos_ejecucion_2024.csv"), index=False)
        self.run_nb()
        self.assert_boost_line_items(self.subnational(2024), 2024)

    def test_cuipo_workbook_boost_line_items(self):
        write_workbook(os.path.join(GASTOS_DIR, "2021_EJECUCION_DE_GASTOS.xlsx"), cuipo_workbook(2021))
        self.run_nb()
        df = self.subnational(2021)
        self.assert_boost_line_items(df, 2021)  # corporations and companies left out in 2021
        self.assertNotIn("217605000", set(df.codigofut))

    def test_cuipo_line_item_detail(self):
        cuipo_snapshot(2024).to_csv(os.path.join(DATOS_DIR, "cuipo_gastos_ejecucion_2024.csv"), index=False)
        self.run_nb()
        df = self.subnational(2024)
        self.assertEqual(df.columns.tolist(), ["year", "codigofut", "entity_name", "concept_code",
                                               "econ1", "econ2", "econ3", "econ4", "econ5", "func1", "func", "econ",
                                               "compromisos", "obligaciones", "pagos"])
        df = df[df.codigofut == "110505000"].set_index("concept_code")
        salary = df.loc["2.1.1.01.01.001.01"]
        # Names stop at the 15-character level, as in the BOOST workbook's Sub_mega sheet
        self.assertEqual(salary[["econ1", "econ2", "econ3", "econ4", "econ5"]].tolist(),
                         ["FUNCIONAMIENTO", "GASTOS DE PERSONAL", "PLANTA DE PERSONAL PERMANENTE",
                          "FACTORES CONSTITUTIVOS DE SALARIO", "FACTORES SALARIALES COMUNES"])
        self.assertEqual(df.loc["2.1.2.02.02.008", "pagos"], 1010.25)  # missing pagos filled from obligaciones
        self.assertNotIn("2.1.7", df.index)  # no econ3 level
        self.assertNotIn(99999.5, set(df.compromisos))  # vigencia 2

    def test_workbooks_from_snapshot_years_ignored(self):
        write_workbook(os.path.join(GASTOS_DIR, "2023_EJECUCION_DE_GASTOS.xlsx"), cuipo_workbook(2021))
        self.run_nb()
        self.assertFalse(os.path.exists(os.path.join(OUT_DIR, "subnational_gastos_cuipo_2023.csv")))

if __name__ == "__main__":
    unittest.main()
