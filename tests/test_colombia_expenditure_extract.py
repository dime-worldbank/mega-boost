"""Integration tests for Colombia/extract_expenditure_to_csv: run the notebook end to end against
synthetic datos.gov.co snapshots and check the CSVs transform_load_raw_dlt.py reads."""
import os
import shutil
import unittest

import pandas as pd

from helpers import REPO_ROOT, run_script

NB = "Colombia/extract_expenditure_to_csv.py"
NB_DIR = os.path.join(REPO_ROOT, "Colombia")
TMP = os.path.join(REPO_ROOT, "tests", ".fixtures_tmp", "col_exp")
INPUT_ROOT = os.path.join(TMP, "input")
OUT_DIR = os.path.join(TMP, "out")
DATOS_DIR = os.path.join(INPUT_ROOT, "Colombia", "datos_gov_co")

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


class ColombiaExpenditureExtractTest(unittest.TestCase):
    def setUp(self):
        shutil.rmtree(TMP, ignore_errors=True)
        os.makedirs(DATOS_DIR)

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

    def test_cuipo_snapshot_in_workbook_columns(self):
        pd.DataFrame(CUIPO_ROWS).to_csv(os.path.join(DATOS_DIR, "cuipo_gastos_ejecucion_2024.csv"), index=False)
        self.run_nb()
        df = pd.read_csv(os.path.join(OUT_DIR, "subnational_gastos_2024_EJECUCION_DE_GASTOS.csv"),
                         dtype={"codigofut": str, "concepto_cod": str})
        self.assertEqual(df.columns.tolist(), ["raw_row_id", "codigofut", "nombreentidad", "concepto_cod", "nombreconcepto",
                                               "seccionpresupuestal", "nombreseccion", "vigenciagasto",
                                               "compromisos", "obligaciones", "pagos", "year"])
        self.assertEqual(df.seccionpresupuestal.tolist(), [16, 16])
        self.assertEqual(df.codigofut.tolist(), ["110505000", "923271490"])
        self.assertEqual(df.nombreconcepto.tolist(), ["GASTOS", "PLANTA DE PERSONAL"])
        self.assertTrue(pd.isna(df.pagos.iloc[1]))  # the DLT fills missing pagos from obligaciones
        self.assertEqual(df.year.unique().tolist(), [2024])


if __name__ == "__main__":
    unittest.main()
