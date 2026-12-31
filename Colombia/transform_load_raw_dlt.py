# Databricks notebook source
import dlt
from pyspark.sql.functions import col, lit, when, element_at,\
  split, expr, trim, concat_ws,\
  coalesce, size, count, sum, lower
from pyspark.sql.types import IntegerType

TOP_DIR = "/Volumes/prd_mega/sboost4/vboost4"
INPUT_DIR = f"{TOP_DIR}/Documents/input/Countries"
WORKSPACE_DIR = f"{TOP_DIR}/Workspace"
COUNTRY = 'Colombia'
COUNTRY_MICRODATA_DIR = f'{WORKSPACE_DIR}/raw_microdata_csv/{COUNTRY}'

CSV_READ_OPTIONS = {
    "header": "true",
    "multiline": "true",
    "quote": '"',
    "escape": '"',
}

def entity_overrides():
    return (spark.read
      .format("csv")
      .options(**CSV_READ_OPTIONS)
      .schema("override_codigo_fut STRING, override_adm1_name STRING, override_adm2_name STRING")
      .load(f'{COUNTRY_MICRODATA_DIR}/subnational_entity_overrides.csv'))

## Subnational: 2021 onwards ##

SUBNAT_CUIPO_SCHEMA = ("year INT, codigofut STRING, entity_name STRING, concept_code STRING, "
                       "econ1 STRING, econ2 STRING, econ3 STRING, econ4 STRING, econ5 STRING, "
                       "func1 STRING, func STRING, econ STRING, compromisos DOUBLE, obligaciones DOUBLE, pagos DOUBLE")

# extract_expenditure_to_csv picks the CUIPO line items and maps them to BOOST func/econ
@dlt.expect_or_drop("year_not_null", "year IS NOT NULL")
@dlt.table(name='col_subnat_recent_silver')
def col_subnat_recent_silver():
    adm_lookup = spark.table('indicator_intermediate.col_subnational_adm2_adm1_lookup')
    return (spark.read
      .format("csv")
      .options(**CSV_READ_OPTIONS)
      .schema(SUBNAT_CUIPO_SCHEMA)
      .load(f'{COUNTRY_MICRODATA_DIR}/subnational_gastos_cuipo_*.csv')
      .withColumn(
        "nso_code_padded", expr("substring(codigofut, length(codigofut)-4, 5)").cast('integer'))
      .withColumn(
        "nso_code",
        when(col("nso_code_padded")%1000 == 0, col("nso_code_padded")/1000)
        .otherwise(col("nso_code_padded"))
        .cast('integer'))
      .join(adm_lookup, on=["nso_code"], how="left")
      # Municipalities whose FUT code doesn't end in their DANE code (or that the lookup predates)
      .join(entity_overrides(), on=col("codigofut") == col("override_codigo_fut"), how="left")
      .withColumn("adm1_name", coalesce(col("override_adm1_name"), col("adm1_name")))
      .withColumn("adm2_name", coalesce(col("override_adm2_name"), col("adm2_name")))
      .drop("override_codigo_fut", "override_adm1_name", "override_adm2_name")
    )

# COMMAND ----------

## Subnational: 2020 and before ##

@dlt.expect_or_drop("year_not_null", "year IS NOT NULL")
@dlt.table(name=f'col_subnat_2020_and_prior_funcionamiento_bronze')
def col_subnat_2020_and_prior_funcionamiento_bronze():
    return (spark.read
      .format("csv")
      .options(**CSV_READ_OPTIONS)
      .option("inferSchema", "true")
      .load(f'{COUNTRY_MICRODATA_DIR}/subnational_gastos_*_FUT_GastosFuncionamiento.csv')
      .withColumn("econ1", lit("FUNCIONAMIENTO"))
    )

@dlt.expect_or_drop("year_not_null", "year IS NOT NULL")
@dlt.table(name=f'col_subnat_2020_and_prior_inversion_bronze')
def col_subnat_2020_and_prior_inversion_bronze():
    return (spark.read
      .format("csv")
      .options(**CSV_READ_OPTIONS)
      .option("inferSchema", "true")
      .load(f'{COUNTRY_MICRODATA_DIR}/subnational_gastos_*_FUT_GastosInversion.csv')
      .withColumn("econ1", lit("INVERSION"))
    )

@dlt.table(name='col_subnat_2020_and_prior_inversion_unidad_ejecutora_lookup')
def col_subnat_2020_and_prior_inversion_unidad_ejecutora_lookup():
    return (spark.read
      .format("csv")
      .options(**CSV_READ_OPTIONS)
      .option("inferSchema", "true")
      .load(f'{COUNTRY_MICRODATA_DIR}/subnational_2020_and_prior_inversion_unidad_ejecutora_lookup.csv')
    )

col_order = ['year', 'CodDANEDepartamento', 'CodDANEMunicipio',
             'econ1', 'UnidadEjecutora', 'CodigoConcepto', 'Concepto', 'CodigoFuenteFinanciacion',
             'PresupuestoInicial', 'PresupuestoDefinitivo', 'Compromisos', 'Obligaciones', 'Pagos']
@dlt.table(name=f'col_subnat_2020_and_prior_bronze')
def col_subnat_2020_and_prior_bronze():
    execution_entity_lookup = dlt.read("col_subnat_2020_and_prior_inversion_unidad_ejecutora_lookup")
    inversion = (dlt.read('col_subnat_2020_and_prior_inversion_bronze')
        .withColumn("CodigoFuenteFinanciacion", col("CodigoFuentesDeFinanciacion"))
        .withColumn("FuenteFinanciacion", col("FuentesdeFinanciacion"))
        .withColumn("CodigoConcepto_group2_int", element_at(split('CodigoConcepto', '\\.'), 2).cast(IntegerType()))
        .join(execution_entity_lookup, on=["CodigoConcepto_group2_int"], how="left")
        .select(col_order)
        .withColumn("CodigoConcepto", # special 1-dot cases without sub groups, align them with other econ2 patterns
          when(col("CodigoConcepto") == '1.8', '1.8.0')
          .when(col("CodigoConcepto") == '1.10', '1.10.0')
          .otherwise(col("CodigoConcepto"))
        )
    )
    return (dlt.read('col_subnat_2020_and_prior_funcionamiento_bronze')
        .select(col_order)
        .union(inversion)
        .filter(col('year') >= 2019) # No detailed central data available prior, so look no further back for subnational
        .filter(~(col("CodigoConcepto")=='VAL')) # exclude special budget code (summary?)
        .withColumn('CodigoConcepto_groups', split('CodigoConcepto', '\\.'))
    )

@dlt.table(name='col_subnat_econ2_2020_and_prior')
def col_subnat_econ2_2020_and_prior():
    return (dlt.read('col_subnat_2020_and_prior_bronze')
      .filter(size(col("CodigoConcepto_groups")) == 3) # CodigoConcepto that contains 2 dots
      .select(
        "year",
        col("CodigoConcepto").alias("CodigoConcepto_frist3_group"),
        col("Concepto").alias("econ2")
      )
      .distinct()
    )

@dlt.table(name='col_subnat_econ3_2020_and_prior')
def col_subnat_econ3_2020_and_prior():
    return (dlt.read('col_subnat_2020_and_prior_bronze')
      .filter(size(col("CodigoConcepto_groups")) == 4) # CodigoConcepto that contains 3 dots
      .select(
        "year",
        col("CodigoConcepto").alias("CodigoConcepto_frist4_group"),
        col("Concepto").alias("econ3")
      )
      .distinct()
    )

@dlt.table(name=f'col_subnat_2020_and_prior_silver')
def col_subnat_2020_and_prior_silver():
    # Add adm1 and adm2 name columns
    adm_lookup = spark.table('indicator_intermediate.col_subnational_adm2_adm1_lookup')
    with_geo = (dlt.read('col_subnat_2020_and_prior_bronze')
      .filter(col("CodigoFuenteFinanciacion").isNotNull()) # exclude unspecified source of funding
      .withColumn("nso_code", coalesce(col("CodDANEMunicipio"), col("CodDANEDepartamento")).cast('integer'))
      .join(adm_lookup, on=["nso_code"], how="left")
    )

    with_func = (with_geo
      .withColumn(
        'func1',
        when(col('UnidadEjecutora').isin(['Education', 'Health']), col('UnidadEjecutora')) # INVERSION
        .when(col('UnidadEjecutora').startswith('6'), "Education") # FUNCIONAMIENTO
        .when(col('UnidadEjecutora').startswith('7'), "Health") # FUNCIONAMIENTO
        .otherwise("General public services") # Catch all for both FUNCIONAMIENTO and INVERSION
      )
    )

    with_econ = (with_func
      .select('*',
        concat_ws('.',
          element_at(col("CodigoConcepto_groups"), 1),
          element_at(col("CodigoConcepto_groups"), 2), 
          element_at(col("CodigoConcepto_groups"), 3)).alias("CodigoConcepto_frist3_group"),
        concat_ws('.',
          col("CodigoConcepto_frist3_group"),
          element_at(col("CodigoConcepto_groups"), 4)).alias("CodigoConcepto_frist4_group"),
      )
      .join(dlt.read('col_subnat_econ2_2020_and_prior'), on=["year", "CodigoConcepto_frist3_group"], how="left")
      .join(dlt.read('col_subnat_econ3_2020_and_prior'), on=["year", "CodigoConcepto_frist4_group"], how="left")
      .withColumn(
        'econ4',
        when(size(col("CodigoConcepto_groups")) > 4, col('Concepto'))
      )
    )
    
    return with_econ

# COMMAND ----------

## Combine earlier and recent Subnational ##

@dlt.table(name='col_subnat_gold')
def col_subnat_gold():
  return (dlt.read('col_subnat_2020_and_prior_silver')
    .withColumn('econ5', lit(None))
    .withColumn("func",
        when(col("func1") == "Pensions", lit("Social protection"))
        .otherwise(col("func1"))
    )
    .withColumn("econ",
        when(
            (col("econ2") == 'GASTOS DE PERSONAL') | col('econ2').startswith('SERVICIOS PERSONALES'), 'Wage bill'
        ).when(
            col("econ2").isin('ADQUISICIÓN DE BIENES', 'ADQUISICIÓN DE SERVICIOS', 'ADQUISICION DE BIENES Y SERVICIOS'), 'Goods and services'
        ).when(
            col("econ2") == 'TRANSFERENCIAS DE CAPITAL', 'Capital expenditures'
        ).when(
            lower(col('econ2')).startswith("servicio de la deuda"), 'Interest on debt'
        ).otherwise(
            lit("Other expenses")
        )
    )
    .select("year",
            col("adm1_name").alias("admin1"),
            col("adm2_name").alias("admin2"),
            "func1", "func", "econ",
            "econ1", "econ2", "econ3", "econ4", "econ5",
            col("PresupuestoInicial").alias("compromisos"),
            col("PresupuestoDefinitivo").alias("obligaciones"),
            col("Pagos").alias("pagos"))
    .union(dlt.read('col_subnat_recent_silver')
        .select("year",
            col("adm1_name").alias("admin1"),
            col("adm2_name").alias("admin2"),
            "func1", "func", "econ",
            "econ1", "econ2", "econ3", "econ4", "econ5",
            "compromisos",
            "obligaciones",
            "pagos")
    )
  )

@dlt.expect_or_fail("row_count should match expected", "row_count = row_count_actual")
@dlt.expect_or_fail("approved_total should match expected", "approved_total = approved_total_actual")
@dlt.expect_or_fail("executed_total should match expected", "executed_total = executed_total_actual")
@dlt.table(name='col_subnat_quality')
def col_subnat_quality():
    expected_agg = (spark.read
      .format("csv")
      .options(**CSV_READ_OPTIONS)
      .option("inferSchema", "true")
      .load(f'{COUNTRY_MICRODATA_DIR}/expected_subnational_by_year.csv')
    )
    subnat_agg = (dlt.read('col_subnat_gold')
      .groupBy('year')
      .agg(count('*').alias('row_count_actual'),
           sum('compromisos').alias('approved_total_actual'),
           sum('pagos').alias('executed_total_actual'))
      .join(expected_agg, on=['year'], how='right')
    )

    return subnat_agg

# COMMAND ----------

## Central ##

CENTRAL_SCHEMA = ("year INT, sector STRING, admin2 STRING, concept_code STRING, concept_name STRING, "
                  "func STRING, func_sub STRING, econ STRING, econ_sub STRING, "
                  "approved DOUBLE, commitments DOUBLE, obligations DOUBLE, executed DOUBLE")

# extract_expenditure_to_csv maps the PGN lines to BOOST func/econ
@dlt.expect_or_drop("year_not_null", "year IS NOT NULL")
@dlt.expect_or_drop("admin2_not_null", "admin2 IS NOT NULL")
@dlt.expect_or_drop("func_not_null", "func IS NOT NULL")
@dlt.expect_or_drop("econ_not_null", "econ IS NOT NULL")
@dlt.table(name='col_central_gold')
def col_central_gold():
    return (spark.read
      .format("csv")
      .options(**CSV_READ_OPTIONS)
      .schema(CENTRAL_SCHEMA)
      .load(f'{COUNTRY_MICRODATA_DIR}/central_gastos_*.csv'))

# TODO: add central quality checks – idea: against official summary items

# COMMAND ----------

## Harmonize to BOOST – Regional ##

@dlt.table(name=f'col_subnat_boost_silver_from_raw')
def col_subnat_boost_silver_from_raw():
    # FUT years (2019-2020); the CUIPO extract already leaves financial assets out
    return (dlt.read('col_subnat_gold')
        .filter(~(lower(col('econ2')) == "adquisición de activos financieros"))
    )

# COMMAND ----------

## Combine BOOST Central & Regional ##

@dlt.table(name='col_boost_gold')
def col_boost_gold():
  return(dlt.read('col_central_gold')
    .withColumn('country_name', lit(COUNTRY))
    .withColumn('admin0', lit('Central'))
    .withColumn('admin1', lit('Central Scope'))
    .withColumn('geo1', lit('Central Scope')) # Col central spending is not geo tagged
    .select('country_name',
            'year',
            'admin0',
            'admin1',
            'admin2',
            'geo1',
            'func',
            'func_sub',
            'econ',
            'econ_sub',
            'approved',
            'executed')
    .union(dlt.read('col_subnat_boost_silver_from_raw')
      .withColumn('country_name', lit(COUNTRY))
      .withColumn('revised', lit(None))
      .withColumn('func_sub', lit(None))
      .withColumn('econ_sub', lit(None))
      .withColumn('admin0', lit("Regional"))
      .withColumn('geo1', col('admin1'))
      .select('country_name',
              'year',
              'admin0',
              'admin1',
              'admin2',
              'geo1',
              'func',
              'func_sub',
              'econ',
              'econ_sub',
              col('compromisos').alias('approved'),
              col('pagos').alias('executed'))
    )
  )
