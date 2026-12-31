"""Integration tests for Colombia/extract_revenue_to_csv: run the notebook end to end against
fixture inputs shaped like the real datos.gov.co snapshots and FUT / CUIPO workbooks, and compare
each produced CSV to a committed golden file. All fixture values are synthetic.

Set WRITE_GOLDEN=1 to (re)generate the golden CSVs after an intentional change.
"""
import importlib.util
import os
import shutil
import unittest
from unittest import mock

import pandas as pd

from helpers import REPO_ROOT, run_script, write_workbook

NB = "Colombia/extract_revenue_to_csv.py"
NB_DIR = os.path.join(REPO_ROOT, "Colombia")
FIXTURES = os.path.join(REPO_ROOT, "tests", "fixtures", "colombia")
TMP = os.path.join(REPO_ROOT, "tests", ".fixtures_tmp", "col")
INPUT_ROOT = os.path.join(TMP, "input")
OUT_DIR = os.path.join(TMP, "out")
AUX_DIR = os.path.join(INPUT_ROOT, "Colombia", "auxiliary")
DATOS_DIR = os.path.join(INPUT_ROOT, "Colombia", "datos_gov_co")
SUBNAT_DIR = os.path.join(INPUT_ROOT, "Colombia", "subnational", "ingresos")
WRITE_GOLDEN = os.environ.get("WRITE_GOLDEN") == "1"

CORRIENTES = ("1", "INGRESOS CORRIENTES DE LA NACIÓN")
CAPITAL = ("2", "RECURSOS DE CAPITAL DE LA NACIÓN")
EP = ("3", "RECURSOS PROPIOS DE ESTABLECIMIENTOS PÚBLICOS")
FONDOS = ("6", "FONDOS ESPECIALES DE LA NACIÓN")
# (block, codigorubro, nivel 5, nivel 6, rubro, aforo vigente, recaudo neto), in pesos
PGN_LINES = [
    (CORRIENTES, "1-0-00-1-01-1-01", "INGRESOS TRIBUTARIOS", "IMPUESTOS DIRECTOS", "IMPUESTO SOBRE LA RENTA Y COMPLEMENTARIOS", 100, 90),
    (CORRIENTES, "1-0-00-1-01-2-01", "INGRESOS TRIBUTARIOS", "IMPUESTOS INDIRECTOS", "IMPUESTO SOBRE ADUANAS Y RECARGOS", 40, 50),
    (CORRIENTES, "1-0-00-1-01-2-02", "INGRESOS TRIBUTARIOS", "IMPUESTOS INDIRECTOS", "IMPUESTO SOBRE LAS VENTAS", 60, 70),
    (CORRIENTES, "1-0-00-1-01-2-06", "INGRESOS TRIBUTARIOS", "IMPUESTOS INDIRECTOS", "GRAVAMEN A LOS MOVIMIENTOS FINANCIEROS", 10, 12),
    (CORRIENTES, "1-0-00-1-01-2-08", "INGRESOS TRIBUTARIOS", "IMPUESTOS INDIRECTOS", "IMPUESTO NACIONAL AL CONSUMO", 5, 6),
    (CAPITAL, "2-0-00-2-02", "EXCEDENTES FINANCIEROS", "EXCEDENTES FINANCIEROS", "EXCEDENTES FINANCIEROS", 3, 4),
    (CAPITAL, "2-0-00-2-06-2", "RECURSOS DE CRÉDITO EXTERNO", "INVERSIONISTAS", "INVERSIONISTAS", 20, 18),
    (CAPITAL, "2-0-00-2-07", "RECURSOS DE CRÉDITO INTERNO", "RECURSOS DE CRÉDITO INTERNO", "RECURSOS DE CRÉDITO INTERNO", 30, 25),
    (EP, "3-1-01-1-02-2", "INGRESOS NO TRIBUTARIOS", "TASAS Y DERECHOS ADMINISTRATIVOS", "TASAS Y DERECHOS ADMINISTRATIVOS", 8, 7),
    (EP, "3-1-01-2-07", "RECURSOS DE CRÉDITO INTERNO", "RECURSOS DE CRÉDITO INTERNO", "RECURSOS DE CRÉDITO INTERNO", 2, 1),
    (FONDOS, "6-0-21", "FONDO DE RECURSOS SOAT Y FONSAT", "FONDO DE RECURSOS SOAT Y FONSAT", "FONDO DE RECURSOS SOAT Y FONSAT", 4, 3),
    (FONDOS, "6-0-88", "FONDO SOBRETASA AL ACPM (LEY 488/98)", "FONDO SOBRETASA AL ACPM (LEY 488/98)", "FONDO SOBRETASA AL ACPM (LEY 488/98)", 2, 2),
]


def pgn_snapshot(year, lines=PGN_LINES):
    """pgn_ingresos_{year}.csv as download_datos_gov_co.py writes it. Each line repeats once more with
    zero amounts, as the portal splits lines by funding source and situación de fondos."""
    rows = []
    for (niveluno, nombreniveluno), code, nivel5, nivel6, rubro, aforo, recaudo in lines:
        for a, r in ((aforo, recaudo), (0, 0)):
            rows.append({"anio": year, "numeromes": 12, "nombremes": "Diciembre", "codigorubro": code, "nombrerubro": rubro,
                         "niveluno": niveluno, "nombreniveluno": nombreniveluno, "nombrenivelcinco": nivel5,
                         "nombrenivelseis": nivel6, "nombrefuente": "Nación", "nombresituacion": "CSF",
                         "aforoinicial": a, "aforovigente": a, "recaudoefectivoacumuladoneto": r})
    return pd.DataFrame(rows)


def cuipo_snapshots(year, ejec=None, prog=None, entity=("110505000", "Antioquia"), shifted=True):
    """cuipo_ingresos_{ejecucion,programacion}_{year}.csv. shifted=True reproduces the portal's
    programación layout, whose values sit one column off the header."""
    code, name = entity
    ejec_rows = [{"periodo": f"{year}1201", "codigo_entidad": code, "nombre_entidad": name, "cuenta": c,
                  "nombre_cuenta": n, "ambito_codigo": "A438", "ambito_nombre": "Departamentos", "total_recaudo": v}
                 for c, n, v in ejec or EJEC]
    if shifted:
        prog_rows = [{"periodo": f"{year}1201", "codigo_entidad": code, "nombre_entidad": name, "ambito_codigo": c,
                      "ambito_nombre": n, "cuenta": "A438", "nombre_cuenta": "Departamentos", "cod_detalle_sectorial": v,
                      "nom_detalle_sectorial": v, "presupuesto_inicial": 0, "presupuesto_definitivo": "NO APLICA"}
                     for c, n, v in prog or PROG]
    else:
        prog_rows = [{"periodo": f"{year}1201", "codigo_entidad": code, "nombre_entidad": name, "ambito_codigo": "A438",
                      "ambito_nombre": "Departamentos", "cuenta": c, "nombre_cuenta": n, "cod_detalle_sectorial": 0,
                      "nom_detalle_sectorial": "NO APLICA", "presupuesto_inicial": v, "presupuesto_definitivo": v}
                     for c, n, v in prog or PROG]
    return pd.DataFrame(ejec_rows), pd.DataFrame(prog_rows)


# One entity: 1.1.01.01.200 repeats (CUIPO splits by financing source); 1.1.02.03.001 is approved only.
EJEC = [("1", "INGRESOS", 180), ("1.1", "INGRESOS CORRIENTES", 180), ("1.1.01", "INGRESOS TRIBUTARIOS", 180),
        ("1.1.01.01.200", "IMPUESTO PREDIAL UNIFICADO", 100), ("1.1.01.01.200", "IMPUESTO PREDIAL UNIFICADO", 50),
        ("1.1.01.02.200", "IMPUESTO DE INDUSTRIA Y COMERCIO", 30)]
PROG = [("1", "INGRESOS", 170), ("1.1", "INGRESOS CORRIENTES", 170), ("1.1.01", "INGRESOS TRIBUTARIOS", 160),
        ("1.1.01.01.200", "IMPUESTO PREDIAL UNIFICADO", 120), ("1.1.01.02.200", "IMPUESTO DE INDUSTRIA Y COMERCIO", 40),
        ("1.1.02", "INGRESOS NO TRIBUTARIOS", 10), ("1.1.02.03.001", "MULTAS Y SANCIONES", 10)]
TITLE_BLOCK = [["Categoría", "CUIPO"], ["Formulario", "CUIPOB_EJECUCION_DE_INGRESOS"]] + [[None]] * 15


def cuipo_files(style, year, ejec=None, prog=None):
    """(filename, sheets) pairs for one year of CUIPO ingresos in the given year-style layout."""
    EJEC, PROG = ejec or globals()["EJEC"], prog or globals()["PROG"]
    if style == 2021:
        ejec = {"Reduced": [["x"]], "Raw": [
            ["EntidadTerritorialID", "EntidadTerritorialID", "NombreFUT", "CodigoConcepto", "Nombre", "CPC", "Nombre", "TotalRecaudo"],
            *[["110505000 Antioquia", "110505000", "DEPARTAMENTO DE ANTIOQUIA", c, n, "NULL", "NULL", v] for c, n, v in EJEC]]}
        prog = {"Hoja1": [["EntidadTerritorialID", "Nombrefut", "CodigoConcepto", "Nombre", "PresupuestoInicial", "PresupuestoDefinitivo"],
                          *[["110505000", "DEPARTAMENTO DE ANTIOQUIA", c, n, v, v] for c, n, v in PROG]]}
        return [(f"{year}_EJECUCION_DE_INGRESOS.xlsx", ejec), (f"{year}_PROGRAMACION_DE_INGRESOS.xlsx", prog)]
    if style == 2022:
        ejec = {"BOOST": [["x"]], "Ejecución de Ingresos": [
            ["nombreperiodoreporte", "codigodane", "nombreentidad", "concepto_cod", "nombreConcepto", "totalRecaudo"],
            *[["Anual", "05000", "110505000 Antioquia", c, f"{c} {n}", v] for c, n, v in EJEC]]}
        prog = {"Reduced": [["x"]], "Programación de Ingresos": [
            ["nombreperiodoreporte", "CodigoDane", "CodigoFut", "NombreEntidad", "codigoconcepto_cod", "nombreConcepto", "presupuestoInicial", "presupuestoDefinitivo"],
            *[["Anual", "05000", "110505000", "110505000 Antioquia", c, f"{c} {n}", v, v] for c, n, v in PROG]]}
        return [(f"{year}_Ejecucion_de_Ingresos (1).xlsx", ejec), (f"{year} approved.xlsx", prog)]
    ejec = {"Hoja1": TITLE_BLOCK + [
        ["Año Vigencia", "Periodo", "Código DANE", "Código FUT", "Entidad", "Código Concepto", "Concepto", "Total Recaudo"],
        *[[year, "Anual", "05000", "110505000", "Antioquia", c, n, v] for c, n, v in EJEC]]}
    prog = {"Hoja1": TITLE_BLOCK + [
        ["Año Vigencia", "Periodo", "Código DANE", "Código FUT", "Entidad", "Código Concepto", "Concepto", "Presupuesto Inicial", "Presupuesto Definitivo"],
        *[[year, "Anual", "05000", "110505000", "Antioquia", c, n, v, v] for c, n, v in PROG]]}
    return [(f"{year}_Ejecucion de Ingresos_AP_2.xlsx", ejec), (f"{year}_ProgramacionDeIngresos_AP_2.xlsx", prog)]


def fut_file(year):
    header = ["Código FUT", "Nombre Entidad", "Cód. DANE Departamento", "Nombre DANE Departamento", "Cód. DANE Municipio",
              "Nombre DANE Municipio", "Código Concepto", "Concepto", "Presupuesto Inicial", "Presupuesto Definitivo",
              "Recaudo", "Sin Situación Fondos", "Total Ingresos"]
    # (code, name, recaudo, total ingresos, presupuesto definitivo)
    rows = [("TI", "INGRESOS TOTALES", 90, 100, 110), ("TI.A", "INGRESOS CORRIENTES", 90, 100, 110),
            ("TI.A.1", "TRIBUTARIOS", 90, 100, 110), ("TI.A.1.3", "IMPUESTO PREDIAL UNIFICADO", 60, 70, 80),
            ("TI.A.1.5", "IMPUESTO DE INDUSTRIA Y COMERCIO", 30, 30, 30), ("VAL", "INGRESOS TOTALES", 90, 100, 110)]
    return f"{year}_FUTIngresos.xlsx", {"REPORTE_INFORMACION": [header, *[
        ["216605266", "ENVIGADO", "05", "ANTIOQUIA", "05266", "ENVIGADO", c, n, d, d, r, t - r, t] for c, n, r, t, d in rows]]}


class ColombiaRevenueExtractTest(unittest.TestCase):
    def setUp(self):
        shutil.rmtree(TMP, ignore_errors=True)
        for d in (AUX_DIR, DATOS_DIR, SUBNAT_DIR):
            os.makedirs(d)
        for name in ("pgn_revenue_lines.csv", "customs_tariff_shares.csv"):
            shutil.copy(os.path.join(FIXTURES, name), AUX_DIR)

    def write_subnat(self, files):
        for name, sheets in files:
            write_workbook(os.path.join(SUBNAT_DIR, name), sheets)

    def write_pgn(self, year, lines=PGN_LINES):
        pgn_snapshot(year, lines).to_csv(os.path.join(DATOS_DIR, f"pgn_ingresos_{year}.csv"), index=False)

    def write_cuipo(self, year, **kwargs):
        ejec, prog = cuipo_snapshots(year, **kwargs)
        ejec.to_csv(os.path.join(DATOS_DIR, f"cuipo_ingresos_ejecucion_{year}.csv"), index=False)
        prog.to_csv(os.path.join(DATOS_DIR, f"cuipo_ingresos_programacion_{year}.csv"), index=False)

    def run_nb(self, cwd=NB_DIR):
        return run_script(NB, env={"RAW_INPUT_DIR": INPUT_ROOT, "OUTPUT_DIR": OUT_DIR}, cwd=cwd)

    def out(self, name):
        return pd.read_csv(os.path.join(OUT_DIR, name), dtype={"codigo_fut": str})

    def assert_golden(self, name):
        produced = os.path.join(OUT_DIR, name)
        golden = os.path.join(FIXTURES, name)
        if WRITE_GOLDEN:
            shutil.copy(produced, golden)
        pd.testing.assert_frame_equal(pd.read_csv(produced), pd.read_csv(golden))

    def test_central_golden(self):
        self.write_pgn(2024)
        self.run_nb()
        self.assert_golden("revenue_central_2024.csv")
        df = self.out("revenue_central_2024.csv")
        self.assertAlmostEqual(df.executed.sum(), sum(l[-1] for l in PGN_LINES))  # zero-amount repeats summed away
        self.assertEqual(df.concept_code.value_counts()["1-0-00-1-01-2-01"], 2)  # customs and its import VAT

    def test_central_hierarchy(self):
        self.write_pgn(2024)
        self.run_nb()
        df = self.out("revenue_central_2024.csv").set_index("econ4")
        self.assertEqual(df.loc["IMPUESTO SOBRE LA RENTA Y COMPLEMENTARIOS", ["econ1", "econ2", "econ3"]].tolist(),
                         ["INGRESOS CORRIENTES DE LA NACIÓN", "INGRESOS TRIBUTARIOS", "IMPUESTOS DIRECTOS"])
        # Levels repeating the line or its parent are dropped
        self.assertTrue(df.loc["FONDO DE RECURSOS SOAT Y FONSAT", ["econ2", "econ3"]].isna().all())
        self.assertEqual(df.loc["INVERSIONISTAS", "econ2"], "RECURSOS DE CRÉDITO EXTERNO")
        self.assertTrue(pd.isna(df.loc["INVERSIONISTAS", "econ3"]))

    def test_customs_split_by_tariff_share(self):
        self.write_pgn(2024)
        self.run_nb()
        df = self.out("revenue_central_2024.csv").set_index("econ4")
        customs = df.loc["IMPUESTO SOBRE ADUANAS Y RECARGOS"]
        vat = df.loc["IMPUESTO SOBRE ADUANAS Y RECARGOS: IVA EXTERNO (ESTIMADO)"]
        self.assertAlmostEqual(customs.executed, 50 * 0.141187)
        self.assertAlmostEqual(customs.approved, 40 * 0.130526)
        self.assertAlmostEqual(customs.executed + vat.executed, 50)
        self.assertAlmostEqual(customs.approved + vat.approved, 40)
        self.assertEqual((customs.econ_rev, vat.econ_rev), ("Customs", "VAT"))

    def test_missing_tariff_share_fails(self):
        self.write_pgn(2018)
        with self.assertRaises(AssertionError) as ctx:
            self.run_nb()
        self.assertIn("No customs tariff share for 2018", str(ctx.exception))

    def test_central_borrowing_excluded(self):
        self.write_pgn(2020)
        self.run_nb()
        df = self.out("revenue_central_2020.csv")
        excluded = df[df.exclude_from_total]
        self.assertEqual(set(excluded.concept_code), {"2-0-00-2-06-2", "2-0-00-2-07", "3-1-01-2-07"})

    def test_central_categories(self):
        self.write_pgn(2024)
        self.run_nb()
        df = self.out("revenue_central_2024.csv").set_index("econ4")[["econ_rev", "econ_rev_sub"]].fillna("")
        self.assertEqual(df.loc["IMPUESTO SOBRE LA RENTA Y COMPLEMENTARIOS"].tolist(), ["Income Tax", ""])
        self.assertEqual(df.loc["IMPUESTO NACIONAL AL CONSUMO"].tolist(), ["Excises", ""])
        self.assertEqual(df.loc["GRAVAMEN A LOS MOVIMIENTOS FINANCIEROS"].tolist(), ["", ""])
        self.assertEqual(df.loc["TASAS Y DERECHOS ADMINISTRATIVOS"].tolist(), ["Permits and Fees", ""])
        self.assertEqual(df.loc["FONDO SOBRETASA AL ACPM (LEY 488/98)"].tolist(), ["Excises", "Excises (Fuels)"])
        self.assertEqual(df.loc["FONDO DE RECURSOS SOAT Y FONSAT"].tolist(), ["", ""])
        self.assertEqual(df.loc["EXCEDENTES FINANCIEROS"].tolist(), ["", ""])

    def test_unmapped_current_revenue_line_fails(self):
        self.write_pgn(2024, PGN_LINES + [(CORRIENTES, "1-0-00-1-01-2-99", "INGRESOS TRIBUTARIOS", "IMPUESTOS INDIRECTOS",
                                           "IMPUESTO NUEVO DE PRUEBA", 1, 1)])
        with self.assertRaises(AssertionError) as ctx:
            self.run_nb()
        self.assertIn("Unmapped central revenue line in 2024: impuesto nuevo de prueba", str(ctx.exception))

    def test_unmapped_line_outside_current_revenue_allowed(self):
        self.write_pgn(2024, PGN_LINES + [(FONDOS, "6-0-99", "FONDO NUEVO", "FONDO NUEVO", "FONDO NUEVO", 1, 1)])
        self.run_nb()
        row = self.out("revenue_central_2024.csv").set_index("econ4").loc["FONDO NUEVO"]
        self.assertTrue(pd.isna(row.econ_rev))

    def test_cuipo_snapshot_matches_workbook_reader(self):
        self.write_cuipo(2024)
        self.write_subnat(cuipo_files(2024, 2022))
        self.run_nb()
        snapshot = self.out("revenue_subnational_2024.csv").drop(columns="year")
        workbook = self.out("revenue_subnational_2022.csv").drop(columns="year")
        pd.testing.assert_frame_equal(snapshot, workbook)

    def test_cuipo_programacion_layouts(self):
        self.write_cuipo(2024, shifted=True)
        self.write_cuipo(2025, shifted=False)
        self.run_nb()
        pd.testing.assert_frame_equal(self.out("revenue_subnational_2024.csv").drop(columns="year"),
                                      self.out("revenue_subnational_2025.csv").drop(columns="year"))

    def test_cuipo_snapshot_keeps_nonstandard_codes(self):
        self.write_cuipo(2024, entity=("923271490", "Tuchín"))
        self.run_nb()
        self.assertEqual(self.out("revenue_subnational_2024.csv").codigo_fut.unique().tolist(), ["923271490"])

    def test_workbooks_from_snapshot_years_ignored(self):
        self.write_cuipo(2023)
        name, sheets = cuipo_files(2024, 2023)[0]
        self.write_subnat([(name, sheets)])  # no programación: would fail if it were read
        self.run_nb()
        self.assertEqual(self.out("revenue_subnational_2023.csv").codigo_fut.unique().tolist(), ["110505000"])

    def test_cuipo_snapshot_requires_programacion(self):
        self.write_cuipo(2024)
        os.remove(os.path.join(DATOS_DIR, "cuipo_ingresos_programacion_2024.csv"))
        with self.assertRaises(AssertionError) as ctx:
            self.run_nb()
        self.assertIn("No CUIPO programación snapshot for 2024", str(ctx.exception))

    def test_leaf_filter_and_repeat_sum(self):
        self.write_subnat(cuipo_files(2024, 2022))
        self.run_nb()
        df = self.out("revenue_subnational_2022.csv")
        executed = df.dropna(subset=["executed"]).set_index("concept_code").executed.to_dict()
        self.assertEqual(executed, {"1.1.01.01.200": 150, "1.1.01.02.200": 30})

    def test_one_sided_concepts_kept(self):
        self.write_subnat(cuipo_files(2024, 2022))
        self.run_nb()
        row = self.out("revenue_subnational_2022.csv").set_index("concept_code").loc["1.1.02.03.001"]
        self.assertEqual(row.approved, 10)
        self.assertTrue(pd.isna(row.executed))

    def test_cuipo_header_variants(self):
        for style, year in [(2021, 2021), (2022, 2022), (2024, 2020)]:
            self.write_subnat(cuipo_files(style, year))
        self.run_nb()
        frames = [self.out(f"revenue_subnational_{y}.csv").drop(columns="year") for y in (2021, 2022, 2020)]
        pd.testing.assert_frame_equal(frames[0], frames[1])
        pd.testing.assert_frame_equal(frames[0], frames[2])
        self.assertEqual(frames[0].codigo_fut.astype(str).unique().tolist(), ["110505000"])
        self.assertEqual(frames[0].entity_name.unique().tolist(), ["Antioquia"])

    def test_fut_measures(self):
        self.write_subnat([fut_file(2020)])
        self.run_nb()
        df = self.out("revenue_subnational_2020.csv").set_index("concept_code")
        self.assertEqual(df.loc["TI.A.1.3", ["approved", "executed"]].tolist(), [80, 70])  # Total Ingresos, not Recaudo (60)
        self.assertNotIn("VAL", df.index)
        self.assertNotIn("TI", df.index)
        root = self.out("revenue_subnational_root_2020.csv")
        self.assertEqual(root.executed.tolist(), [100])
        self.assertEqual(root.year.tolist(), [2020])

    def test_subnational_golden_2020_2024(self):
        # The 2024 goldens predate the snapshots: built from the 2024 workbooks with the same values
        self.write_subnat([fut_file(2020)])
        self.write_cuipo(2024)
        self.run_nb()
        for name in ["revenue_subnational_2020.csv", "revenue_subnational_2024.csv", "revenue_subnational_root_2024.csv"]:
            self.assert_golden(name)
        df = self.out("revenue_subnational_2024.csv").set_index("concept_code")
        predial = df.loc["1.1.01.01.200"]
        self.assertEqual((predial.econ_rev, predial.exclude_from_total), ("Income Tax", False))
        self.assertTrue(pd.isna(predial.econ_rev_sub))
        self.assertEqual(df.loc["1.1.01.02.200", "econ_rev"], "Subnational Own Revenues")

    def test_non_territorial_entities_dropped(self):
        name, sheets = cuipo_files(2021, 2021)[0]
        sheets["Raw"] += [["923272791 ADRES", "923272791", "ADRES", c, n, "NULL", "NULL", v * 1000] for c, n, v in EJEC]
        # 8-digit 21… codes are regional environmental corporations
        sheets["Raw"] += [["21017000 Corporación Autónoma Regional de Caldas", "21017000", "CORPOCALDAS", c, n, "NULL", "NULL", v]
                          for c, n, v in EJEC]
        self.write_subnat([(name, sheets), cuipo_files(2021, 2021)[1]])
        self.run_nb()
        df = self.out("revenue_subnational_2021.csv")
        self.assertEqual(df.codigo_fut.astype(str).unique().tolist(), ["110505000"])
        self.assertEqual(self.out("revenue_subnational_root_2021.csv").codigo_fut.astype(str).tolist(), ["110505000"])

    def test_root_gap_over_tolerance_fails(self):
        name, sheets = cuipo_files(2024, 2022)[0]
        sheets["Hoja1"] = [r if r[5:6] != ["1"] else r[:7] + [r[7] * 2] for r in sheets["Hoja1"]]  # root executed doubled
        self.write_subnat([(name, sheets), cuipo_files(2024, 2022)[1]])
        with self.assertRaises(AssertionError) as ctx:
            self.run_nb()
        self.assertIn("2022 executed: leaf rows do not add up to the root rows", str(ctx.exception))

    def test_approved_only_parent_kept_when_executed_has_children(self):
        ejec = [("1", "INGRESOS", 5), ("1.1", "INGRESOS CORRIENTES", 5), ("1.1.02", "INGRESOS NO TRIBUTARIOS", 5),
                ("1.1.02.03", "MULTAS", 5), ("1.1.02.03.001", "MULTAS Y SANCIONES", 5)]
        prog = [("1", "INGRESOS", 10), ("1.1", "INGRESOS CORRIENTES", 10), ("1.1.02", "INGRESOS NO TRIBUTARIOS", 10),
                ("1.1.02.03", "MULTAS", 10)]  # budgeted one level above where it was collected
        self.write_subnat(cuipo_files(2024, 2022, ejec=ejec, prog=prog))
        self.run_nb()
        df = self.out("revenue_subnational_2022.csv").set_index("concept_code")
        self.assertEqual(df.loc["1.1.02.03", "approved"], 10)
        self.assertEqual(df.loc["1.1.02.03.001", "executed"], 5)
        self.assertEqual(df.approved.sum(), 10)

    def test_root_gap_fails_when_entity_has_no_approved_leaves(self):
        prog = [("1", "INGRESOS", 170)]  # root only: every approved line item is missing
        self.write_subnat(cuipo_files(2024, 2022, prog=prog))
        with self.assertRaises(AssertionError) as ctx:
            self.run_nb()
        self.assertIn("2022 approved: leaf rows do not add up to the root rows", str(ctx.exception))

    def test_unrecognised_approved_header_fails(self):
        files = cuipo_files(2024, 2022)
        name, sheets = files[1]
        sheets["Hoja1"][17] = [h.replace("Presupuesto Definitivo", "Presupuesto Final") for h in sheets["Hoja1"][17]]
        self.write_subnat([files[0], (name, sheets)])
        with self.assertRaises(AssertionError) as ctx:
            self.run_nb()
        self.assertIn("2022: no numeric approved values", str(ctx.exception))

    def test_cuipo_year_requires_programacion(self):
        self.write_subnat(cuipo_files(2024, 2022)[:1])
        with self.assertRaises(AssertionError) as ctx:
            self.run_nb()
        self.assertIn("No programación file found for subnational 2022", str(ctx.exception))



def load_notebook_module():
    spec = importlib.util.spec_from_file_location("col_revenue_extract", os.path.join(REPO_ROOT, NB))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)  # the notebook's I/O runs only under __main__
    return module


class ClassifySubnationalTest(unittest.TestCase):
    PREDIAL = ("Income Tax", None, False)
    FUELS = ("Excises", "Excises (Fuels)", False)
    TOBACCO = ("Excises", "Excises (Tobacco)", False)
    ALCOHOL = ("Excises", "Excises (Alcohol)", False)
    FEES = ("Permits and Fees", None, False)
    OWN = ("Subnational Own Revenues", None, False)
    EXCLUDED = (None, None, True)
    CASES = [
        ("1.1.01.01.200", PREDIAL), ("1.1.01.01.200.01", PREDIAL), ("TI.A.1.3", PREDIAL), ("TI.A.1.3.1", PREDIAL),
        ("1.1.01.02.109", FUELS), ("TI.A.1.26", FUELS),
        ("1.1.01.02.106", TOBACCO), ("TI.A.1.18", TOBACCO),
        ("1.1.01.02.103", ALCOHOL), ("1.1.01.02.104", ALCOHOL), ("1.1.01.02.105", ALCOHOL),
        ("TI.A.1.14", ALCOHOL), ("TI.A.1.15", ALCOHOL), ("TI.A.1.16", ALCOHOL), ("TI.A.1.17", ALCOHOL),
        ("1.1.01.01.100", FEES), ("1.1.01.02.300", FEES), ("1.1.02.02.110", FEES), ("1.1.02.03.001", FEES),
        ("TI.A.1.2", FEES), ("TI.A.1.28", FEES), ("TI.A.2.1.5", FEES), ("TI.A.2.2", FEES),
        ("1.1.02.06.001", EXCLUDED), ("1.1.02.06.003.01", EXCLUDED), ("1.2.06", EXCLUDED), ("1.2.07.01", EXCLUDED),
        ("1.2.08.06.001", EXCLUDED), ("1.2.10", EXCLUDED), ("1.2.12", EXCLUDED),
        ("TI.A.2.6.1", EXCLUDED), ("TI.B.1.1", EXCLUDED), ("TI.B.4", EXCLUDED), ("TI.B.6", EXCLUDED), ("TI.B.10", EXCLUDED),
        ("TI.B.3", EXCLUDED),
        ("1.1.01.02.200", OWN), ("TI.A.1.5", OWN), ("1.2.05", OWN), ("TI.B.8", OWN),
        ("1.1.01.01.2001", OWN), ("TI.A.1.30", OWN), ("TI.A.1.2.1", FEES), ("TI.A.1.20", OWN), ("TI.B.11", OWN),
    ]

    def test_classify_subnational(self):
        m = load_notebook_module()
        for code, expected in self.CASES:
            with self.subTest(code=code):
                self.assertEqual(m.classify_subnational(code), expected)

    KEYWORD_CASES = [
        # (code, (econ3, econ4), expected)
        ("1.1.01.40.01", ("1.1.01.40 OTROS INGRESOS TRIBUTARIOS", "1.1.01.40.01 IMPUESTO AL CONSUMO DE CERVEZA"), ALCOHOL),
        ("1.1.01.40.02", ("1.1.01.40 IMPUESTO AL CONSUMO DE CIGARRILLOS Y TABACO", "1.1.01.40.02 CON DESTINO AL DEPORTE"), TOBACCO),
        ("1.1.01.40.03", ("1.1.01.40 OTROS", "1.1.01.40.03 IMPUESTO AL CONSUMO DE TELEFONIA"), ("Excises", None, False)),
        ("1.1.02.07.009", ("1.1.02.07 OTROS", "1.1.02.07.009 MULTAS DE GOBIERNO"), FEES),
        ("1.1.02.07.010", ("1.1.02.07 TASAS Y DERECHOS", "1.1.02.07.010 PEAJES"), FEES),
        ("1.1.02.07.011", ("1.1.02.07 OTROS", "1.1.02.07.011 IMPUESTO A LA RIQUEZA"), ("Property Taxes", None, False)),
        ("1.1.02.07.012", ("1.1.02.07 OTROS", "1.1.02.07.012 SOBRETASA AL ACPM"), FUELS),
        ("1.1.02.07.013", ("1.1.02.07 OTROS", "1.1.02.07.013 PARTICIPACION POR EL CONSUMO DE LICORES"), OWN),
        # Exclusions and code rules win over keywords
        ("1.1.02.06.003.01.10", ("1.1.02.06 TRANSFERENCIAS", "1.1.02.06.003.01.10 PARTICIPACION DE LA SOBRETASA AL ACPM"), EXCLUDED),
        ("1.1.01.02.105", ("1.1.01.02 IMPUESTOS INDIRECTOS", "1.1.01.02.105 IMPUESTO AL CONSUMO DE CERVEZAS"), ALCOHOL),
        ("1.1.01.02.200", ("1.1.01.02 IMPUESTOS INDIRECTOS", None), OWN),
    ]

    def test_keyword_fallback(self):
        m = load_notebook_module()
        for code, labels, expected in self.KEYWORD_CASES:
            with self.subTest(code=code):
                self.assertEqual(m.classify_subnational(code, labels), expected)

    def test_predial_switch(self):
        m = load_notebook_module()
        with mock.patch.object(m, "PREDIAL_CATEGORY", ("Property Taxes", "Property Taxes (Immovable)")):
            self.assertEqual(m.classify_subnational("1.1.01.01.200"), ("Property Taxes", "Property Taxes (Immovable)", False))
            self.assertEqual(m.classify_subnational("TI.A.1.3"), ("Property Taxes", "Property Taxes (Immovable)", False))



if __name__ == "__main__":
    unittest.main()
