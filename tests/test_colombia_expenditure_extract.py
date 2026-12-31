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

# (sector, entity code, entity, tipo, (detalle, nivel, cuarto, quinto), (names), apropiación, pagos)
PGN_LINES = [
    ("DEFENSA Y POLICIA", "15-01-01", "MINISTERIO DE DEFENSA NACIONAL - GESTIÓN GENERAL", "A", ("01", "01", "01", "CD"),
     ("GASTOS DE PERSONAL", "PLANTA DE PERSONAL PERMANENTE", "SALARIO", "SALARIO"), 100, 90),
    ("DEFENSA Y POLICIA", "15-01-01", "MINISTERIO DE DEFENSA NACIONAL - GESTIÓN GENERAL", "A", ("03", "10", "CD", "CD"),
     ("TRANSFERENCIAS CORRIENTES", "SENTENCIAS Y CONCILIACIONES", "SENTENCIAS Y CONCILIACIONES", "SENTENCIAS Y CONCILIACIONES"), 10, 8),
    ("TRABAJO", "36-01-01", "MINISTERIO DEL TRABAJO - GESTIÓN GENERAL", "A", ("03", "04", "02", "012"),
     ("TRANSFERENCIAS CORRIENTES", "PRESTACIONES PARA CUBRIR RIESGOS SOCIALES", "PRESTACIONES SOCIALES", "INCAPACIDADES (NO DE PENSIONES)"), 5, 5),
    ("TRABAJO", "36-01-01", "MINISTERIO DEL TRABAJO - GESTIÓN GENERAL", "A", ("04", "01", "CD", "CD"),
     ("TRANSFERENCIAS DE CAPITAL", "A ENTIDADES", "A ENTIDADES", "A ENTIDADES"), 3, 3),
    ("SERVICIO DE LA DEUDA PUBLICA NACIONAL", "14-01-00", "SERVICIO DE LA DEUDA PÚBLICA NACIONAL", "B", ("10", "01", "01", "CD"),
     ("SERVICIO DE LA DEUDA PÚBLICA INTERNA", "PRINCIPAL", "TÍTULOS DE DEUDA", "TÍTULOS DE DEUDA"), 50, 45),
    ("EDUCACION", "22-01-01", "MINISTERIO DE EDUCACIÓN NACIONAL - GESTIÓN GENERAL", "C", ("2201", "0700", "16", "201020"),
     ("CALIDAD EDUCATIVA", "INTERSUBSECTORIAL EDUCACIÓN", "PROYECTO", "2. SEGURIDAD HUMANA Y JUSTICIA SOCIAL"), 20, 12),
]


def pgn_snapshot(year, lines=PGN_LINES):
    """pgn_gastos_{year}.csv. Each line repeats with a second funding source, as on the portal."""
    rows = []
    for sector, code, entity, tipo, codes, names, aprop, pagos in lines:
        for source, share in (("10 - RECURSOS CORRIENTES", 0.75), ("20 - INGRESOS CORRIENTES", 0.25)):
            rows.append({"anio": year, "nombremes": "Diciembre", "vigencia": "VigenciaActual", "sector": sector,
                         "recursospresupuestales": source, "codigoentidad": code, "nombreentidad": entity,
                         "codigotipogasto": tipo, "nombretipogasto": "X",
                         "codigodetallegasto": codes[0], "nombredetallegasto": names[0],
                         "codigonivelrubrogasto": codes[1], "nombrenivelrubrogasto": names[1],
                         "codigocuartonivel": codes[2], "nombrecuartonivel": names[2],
                         "codigoquintonivel": codes[3], "nombrequintonivel": names[3],
                         "apropiacionvigente": aprop * share, "compromisos": aprop * share,
                         "obligaciones": pagos * share, "pagos": pagos * share})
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

    def test_central_in_cuadro_7_shape(self):
        self.write_pgn(2024)
        self.run_nb()
        df = self.central(2024)
        self.assertEqual(df.columns.tolist(), ["year", "func1", "admin1", "econ1", "econ2", "econ3",
                                               "ApropiacionDefinitiva", "Compromiso", "Obligacion", "Pago"])
        self.assertEqual(len(df), len(PGN_LINES))  # funding sources summed
        self.assertAlmostEqual(df.Pago.sum(), sum(l[-1] for l in PGN_LINES))
        salario = df[df.econ3.str.startswith("01-01-01")].iloc[0]
        self.assertEqual(salario.admin1, "150101 MINISTERIO DE DEFENSA NACIONAL - GESTIÓN GENERAL")
        self.assertEqual((salario.econ1, salario.econ2, salario.econ3), ("Funcionamiento", "Gastos de Personal", "01-01-01-- SALARIO"))
        self.assertEqual((salario.ApropiacionDefinitiva, salario.Pago), (100, 90))

    def test_central_budget_lines(self):
        self.write_pgn(2024)
        self.run_nb()
        econ3 = set(self.central(2024).econ3)
        self.assertIn("03-10--- SENTENCIAS Y CONCILIACIONES", econ3)
        self.assertIn("03-04-02-012- INCAPACIDADES (NO DE PENSIONES)", econ3)
        self.assertIn("2201-0700-16-201020- 2. SEGURIDAD HUMANA Y JUSTICIA SOCIAL", econ3)

    def test_central_econ_mapping(self):
        self.write_pgn(2024)
        self.run_nb()
        df = self.central(2024).set_index("econ3")
        self.assertEqual(df.loc["04-01--- A ENTIDADES", "econ2"], "Transferencias")
        debt = df.loc["10-01-01-- TÍTULOS DE DEUDA"]
        # National debt has its own entity, not the one listed above it in Cuadro No. 7
        self.assertEqual((debt.econ1, debt.econ2, debt.admin1),
                         ("Funcionamiento", "Servicio de la Deuda Pública Interna", "140100 SERVICIO DE LA DEUDA PÚBLICA NACIONAL"))
        self.assertEqual(df.loc["2201-0700-16-201020- 2. SEGURIDAD HUMANA Y JUSTICIA SOCIAL", ["econ1", "econ2"]].tolist(),
                         ["Inversion", "A-Inversión"])

    def test_unmapped_expense_detail_fails(self):
        lines = PGN_LINES + [("TRABAJO", "36-01-01", "MINISTERIO DEL TRABAJO", "A", ("99", "01", "CD", "CD"),
                              ("NUEVO", "NUEVO", "NUEVO", "NUEVO"), 1, 1)]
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
