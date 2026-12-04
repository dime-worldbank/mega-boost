# Databricks notebook source
import dlt
from pyspark.sql.functions import col, when, lit, coalesce, countDistinct, first
from pyspark.sql.types import DoubleType, IntegerType

TOP_DIR = "/Volumes/prd_mega/sboost4/vboost4"
WORKSPACE_DIR = f"{TOP_DIR}/Workspace"
COUNTRY = 'Yemen'
COUNTRY_MICRODATA_DIR = f'{WORKSPACE_DIR}/raw_microdata_csv/{COUNTRY}'

CSV_READ_OPTIONS = {
    "header": "true",
    "multiline": "true",
    "quote": '"',
    "escape": '"',
}

# COMMAND ----------

@dlt.expect_or_drop("year_not_null", "Year IS NOT NULL")
@dlt.table(name='yem_inferred_boost_bronze')
def boost_bronze():
    # One file per year (YYYY.csv) in the layout of the workbook's BOOST tab -- Year, Func, Admin1, Econ1,
    # econ2, Executed -- plus each label in Arabic (Func_ar, Admin1_ar, Econ1_ar, econ2_ar, one to one with the
    # English) and Approved, written by YEM_extract_raw_microdata_excel_to_csv.py from the Ministry of Finance's
    # yearly sector workbooks; a new year's file is picked up by the pattern. From 2025 the file carries the year's
    # appropriation of each spending unit as a line of its own: Approved set, Func, Econ1 and econ2 and their
    # Arabic labels empty (the budget has no sector and no chapter), and Executed 0. A year whose sector sheets are
    # of another year (2026) has its spending from the budget sheet by unit and chapter, with Func empty.
    return (spark.read
        .format("csv")
        .options(**CSV_READ_OPTIONS)
        .option("inferSchema", "true")
        .load(f'{COUNTRY_MICRODATA_DIR}/????.csv')
    )

# COMMAND ----------

@dlt.table(name='yem_inferred_boost_silver')
def boost_silver():
    bronze = dlt.read('yem_inferred_boost_bronze')
    # A spending unit's sector: the one Func under which it spends on the sector sheets in any year (Title I-IV
    # lines other than interest, which goes to General public services whatever the sector), matched on the unit's
    # English and Arabic names, else on its English name alone (a few units change Arabic spelling between years;
    # the two entities named "Yemen Studies and Research Center" differ only in Arabic). A unit with no such
    # spending, or with spending in several sectors, has none.
    spent = bronze.filter(col('Func').isNotNull() & ~col('Econ1').startswith('Assets')
                          & ~col('Econ1').startswith('Interest') & (col('Executed') != 0))
    by_unit = (spent.groupBy('Admin1', 'Admin1_ar')
        .agg(countDistinct('Func').alias('n'), first('Func').alias('unit_func'))
        .filter(col('n') == 1).drop('n'))
    by_name = (spent.groupBy('Admin1')
        .agg(countDistinct('Func').alias('n'), first('Func').alias('name_func'))
        .filter(col('n') == 1).drop('n'))
    return (bronze
        .join(by_unit, on=['Admin1', 'Admin1_ar'], how='left')
        .join(by_name, on=['Admin1'], how='left')
        # the line's sector: the sheet's where it has one (Func), the unit's where it has not (a budget line, the
        # spending of a year without sector sheets)
        .withColumn('func_sector', coalesce(col('Func'), col('unit_func'), col('name_func')))
        .drop('unit_func', 'name_func')
        # the raw unit and sector columns; Spark column names are case-insensitive, so admin1 and func below would
        # overwrite them
        .withColumnRenamed('Admin1', 'admin1_tmp')
        .withColumnRenamed('Func', 'func_tmp')
        .withColumn('year', col('Year').cast(IntegerType())
        # EXP_ECON_TOT_EXP_EXE  Econ1,"<>assets*": Title V (lending, loan repayments) is outside the total and
        # outside every function formula (each carries the same criterion), so the lines are dropped (D1);
        # a budget-only line has no Econ1 and stays
        ).filter(col('Econ1').isNull() | ~col('Econ1').startswith('Assets')
        # no subnational formula in the workbook: every line is spent by a central spending unit
        ).withColumn('admin0', lit('Central')
        ).withColumn('admin1', lit('Central Scope')
        # the spending unit: ministry, authority, university, fund ("Ministry of Education", "Sana`a University")
        ).withColumn('admin2', col('admin1_tmp')
        ).withColumn('geo1', lit('Central Scope')
        # EXP_ECON_TOT_EXP_FOR_EXE has no formula (every cell "..")
        ).withColumn('is_foreign', lit(None).cast('boolean')
        ).withColumn('func_sub',
            # a line whose unit has no sector: its func is the catch-all (below), so it takes no sub-function
            when(col('func_sector').isNull(), lit(None).cast('string'))
            # an interest line: its func is General public services (below), so it takes no sub-function of
            # another func
            .when(col('Econ1').startswith('Interest'), lit(None).cast('string'))
            # EXP_FUNC_AGR_EXE  Func,"economic*",Admin1,{"general*","Ministry of Agriculture and Irrigation *"}
            # (the unit's label carries a trailing space, which the criterion's wildcard absorbs)
            .when(col('func_sector').startswith('Economic') & (col('admin1_tmp').startswith('General') | col('admin1_tmp').startswith('Ministry of Agriculture and Irrigation ')), 'Agriculture')
            # EXP_FUNC_TRA_EXE  Admin1,"Ministry of Transportation"
            .when(col('admin1_tmp') == 'Ministry of Transportation', 'Transport')
            # EXP_FUNC_ROA_EXE  Admin1,"Ministry of Public Works and Highways" (the only unit under Func "Population and
            # Community Development", so Roads sits under Housing here, D3)
            .when(col('admin1_tmp') == 'Ministry of Public Works and Highways', 'Roads')
            # EXP_FUNC_ENE_EXE  Admin1,{"Ministry of Electricity and Energy","Ministry of Oil and Minerals"}; its two
            # leaves, Energy (power) row 143 and Energy (oil & gas) row 155, are not emitted (D4)
            .when(col('admin1_tmp').isin('Ministry of Electricity and Energy', 'Ministry of Oil and Minerals'), 'Energy')
            # EXP_FUNC_TEL_EXE  Admin1,"Ministry of Communications and Information Technology"
            .when(col('admin1_tmp') == 'Ministry of Communications and Information Technology', 'Telecom')
        ).withColumn('func',
            # EXP_FUNC_GEN_PUB_SER_EXE  Func,"general p*" + row 26 (EXP_ECON_INT_DEB_EXE  Econ1,"int*"); first, so that an
            # interest line goes nowhere else (the workbook would count it in its own function as well, Q1)
            when(col('func_sector').startswith('General P') | col('Econ1').startswith('Interest'), 'General public services')
            # EXP_FUNC_DEF_EXE  Func,"def*"
            .when(col('func_sector').startswith('Def'), 'Defence')
            # EXP_FUNC_PUB_ORD_SAF_EXE  Func,"public s*"
            .when(col('func_sector').startswith('Public S'), 'Public order and safety')
            # EXP_FUNC_ECO_REL_EXE  Func,"economic*"
            .when(col('func_sector').startswith('Economic'), 'Economic affairs')
            # EXP_FUNC_ENV_PRO_EXE  Func,"envi*"
            .when(col('func_sector').startswith('Envi'), 'Environmental protection')
            # EXP_FUNC_HOU_EXE  Func,"Population and Community Development"
            .when(col('func_sector') == 'Population and Community Development', 'Housing and community amenities')
            # EXP_FUNC_HEA_EXE  Func,"health*"
            .when(col('func_sector').startswith('Health'), 'Health')
            # EXP_FUNC_REV_CUS_EXC_EXE  Func,"culture*"
            .when(col('func_sector').startswith('Culture'), 'Recreation, culture and religion')
            # EXP_FUNC_EDU_EXE  Func,"ed*"
            .when(col('func_sector').startswith('Ed'), 'Education')
            # EXP_FUNC_SOC_PRO_EXE  Func,"social p*"
            .when(col('func_sector').startswith('Social P'), 'Social protection')
            # the workbook has no residual function; the remaining lines (a "Debt" line that is not interest, a line
            # whose unit has no sector) go to General public services, the catch-all of the other countries
            .otherwise('General public services')
        ).withColumn('econ_sub',
            # EXP_ECON_PEN_CON_EXE  econ2,"social c*"
            when(col('econ2').startswith('Social C'), 'Social Benefits (pension contributions)')
            # EXP_ECON_REC_MAI_EXE  Econ1,"<>assets*",econ2,"maint*"
            .when(col('econ2').startswith('Maint'), 'Recurrent Maintenance')
        ).withColumn('econ',
            # EXP_ECON_WAG_BIL_EXE  Econ1,"wage*"
            when(col('Econ1').startswith('Wage'), 'Wage bill')
            # EXP_ECON_CAP_EXP_EXE  Econ1,"acq*"
            .when(col('Econ1').startswith('Acq'), 'Capital expenditures')
            # EXP_ECON_USE_GOO_SER_EXE  Econ1,"use*"
            .when(col('Econ1').startswith('Use'), 'Goods and services')
            # EXP_ECON_SUB_EXE  econ2,"financial*"
            .when(col('econ2').startswith('Financial'), 'Subsidies')
            # EXP_ECON_SOC_BEN_EXE  econ2,"social b*"
            .when(col('econ2').startswith('Social B'), 'Social benefits')
            # EXP_ECON_OTH_GRA_EXE  Econ1,"grants*",econ2,"<>financial*",econ2,"<>social b*"
            .when(col('Econ1').startswith('Grants') & ~col('econ2').startswith('Financial') & ~col('econ2').startswith('Social B'), 'Other grants and transfers')
            # EXP_ECON_INT_DEB_EXE  Econ1,"int*"
            .when(col('Econ1').startswith('Interest'), 'Interest on debt')
            # Other expenses = Total - the seven categories (row 22; the sheet's cell is written as the total itself,
            # verification.md X1). The seven cover every Title I-IV line, so only a budget line (no chapter) reaches here.
            .otherwise('Other expenses')
        )
    )

# COMMAND ----------

@dlt.expect_or_drop("executed_or_approved_not_null", "executed IS NOT NULL OR approved IS NOT NULL")
@dlt.table(name='yem_inferred_boost_gold')
def boost_gold():
    # The BOOST tab carries executed amounts only and the Approved sheet has no formula (every cell ".."), so
    # revised is null (D5). Approved comes from the Ministry's budget sheet (2025 on): the year's appropriation
    # of each spending unit on its own line, executed 0; the budget has no chapter, so econ is Other expenses (the
    # catch-all) and econ_sub null. The budget lines and the 2026 spending (January-October), which have no sector,
    # take func and func_sub from the spending unit's sector; a unit without one gets General public services.
    return (dlt.read('yem_inferred_boost_silver')
        .withColumn('country_name', lit(COUNTRY))
        .select('country_name',
                'year',
                col('Approved').cast(DoubleType()).alias('approved'),
                lit(None).cast(DoubleType()).alias('revised'),
                col('Executed').cast(DoubleType()).alias('executed'),
                'admin0',
                'admin1',
                'admin2',
                'geo1',
                'is_foreign',
                'func',
                'func_sub',
                'econ',
                'econ_sub')
    )

# COMMAND ----------

@dlt.table(name='boost.yem_inferred_publish',
           comment="Yemen's central government expenditure from the Ministry of Finance's yearly sector workbooks, from 2023 on: executed amounts by spending unit, sector and economic chapter (Title V, lending and loan repayments, excluded), with the sector, unit, title and chapter labels in English and Arabic. From 2025 each spending unit's appropriation for the year is a line of its own with no sector or chapter. 2026 covers January to October and comes from the budget sheet, by spending unit and economic chapter with no sector. Where the source has no sector (the budget lines, 2026), the function is inferred from the spending unit's sector in the other years; Func keeps the source's value. Columns prefixed boost_ hold the harmonized BOOST classification.")
def yem_publish():
    # The silver lines with the raw columns under their source names and the harmonized columns prefixed boost_.
    df = dlt.read('yem_inferred_boost_silver')
    for column in ['func', 'func_sub', 'econ', 'econ_sub', 'admin0', 'admin1', 'admin2', 'geo1', 'is_foreign']:
        df = df.withColumnRenamed(column, f'boost_{column}')
    return (df
        .withColumnRenamed('func_tmp', 'Func')
        .withColumnRenamed('func_sector', 'Func_sector')
        .withColumnRenamed('admin1_tmp', 'Admin1')
        .select('year', 'Func', 'Func_ar', 'Admin1', 'Admin1_ar', 'Econ1', 'Econ1_ar', 'econ2', 'econ2_ar',
                'Func_sector', 'Executed', 'Approved',
                'boost_admin0', 'boost_admin1', 'boost_admin2', 'boost_geo1', 'boost_is_foreign',
                'boost_func', 'boost_func_sub', 'boost_econ', 'boost_econ_sub')
    )
