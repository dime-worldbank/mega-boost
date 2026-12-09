# Databricks notebook source
import dlt
from pyspark.sql.functions import col, when, lit, coalesce, collect_set, array_sort, array_join, sum as sum_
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
@dlt.table(name='yem_boost_bronze')
def boost_bronze():
    # One file per year (YYYY.csv) in the layout of the workbook's BOOST tab -- Year, Func, Admin1, Econ1,
    # econ2, Executed -- plus each label in Arabic (Func_ar, Admin1_ar, Econ1_ar, econ2_ar, one to one with the
    # English) and Approved, written by YEM_extract_raw_microdata_excel_to_csv.py from the Ministry of Finance's
    # yearly sector workbooks; a new year's file is picked up by the pattern. From 2025 the file carries the year's
    # budget as lines of their own (Approved set, Econ1 and econ2 empty, Executed 0): where the year has budget
    # details (2026), one per unit x sector with Func set, Titles I-IV and unclassified (Title V left out, as from
    # the spending); otherwise (2025) one per unit with Func empty, every title included. Unclassified spending
    # (recorded with no economic chapter) is a chapter of its own, Econ1 "Unclassified". A year with the budget
    # sheet (2025 on) has its spending from it, by unit and chapter, with Func empty.
    # Lines with no Func carry Func_mapped, their unit's sector where it has exactly one.
    return (spark.read
        .format("csv")
        .options(**CSV_READ_OPTIONS)
        .option("inferSchema", "true")
        .load(f'{COUNTRY_MICRODATA_DIR}/????.csv')
    )

# COMMAND ----------

@dlt.table(name='yem_boost_silver')
def boost_silver():
    return (dlt.read('yem_boost_bronze')
        # the line's sector: the source's where it has one (Func), else its unit's (Func_mapped: the sector the
        # budget details list the unit under, 2025 using the 2026 budget details; the extract's UNIT_FUNC table for a
        # unit they do not place under one sector)
        .withColumn('func_sector', coalesce(col('Func'), col('Func_mapped')))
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
            # verification.md X1). The seven cover every Title I-IV line, so only an unclassified line (Econ1 "Unclassified")
            # and a budget line (no chapter) reach here.
            .otherwise('Other expenses')
        ).withColumn('rigidity',
            # a budget line (no chapter): the appropriation has no rigidity
            when(col('Econ1').isNull(), lit(None).cast('string'))
            # EXP_ECON_HIG_RIG_EXE (row 295): with the sheet's other components ".." (and its subnational test "..">0
            # true), Wage bill + Social benefits (the MAX of rows 17-20) + Interest on debt
            .when(col('econ').isin('Wage bill', 'Social benefits', 'Interest on debt'), 'High')
            # EXP_ECON_MED_RIG_EXE (row 296): Subsidies (the MAX of rows 15-16)
            .when(col('econ') == 'Subsidies', 'Medium')
            # EXP_ECON_LOW_RIG_EXE (row 297): Total - High - Medium
            .otherwise('Low')
        )
    )

# COMMAND ----------

@dlt.expect_or_drop("executed_or_approved_not_null", "executed IS NOT NULL OR approved IS NOT NULL")
@dlt.table(name='yem_boost_gold')
def boost_gold():
    # Spending lines only: approved and revised are null. The budget has no economic chapter, so its lines stay in
    # silver and boost.yem_publish_budget. The spending from 2025 on, which has no sector, takes the unit's sector
    # in the 2026 budget details or the extract's UNIT_FUNC table (Func_mapped).
    return (dlt.read('yem_boost_silver')
        .filter(col('Approved').isNull())
        .withColumn('country_name', lit(COUNTRY))
        .select('country_name',
                'year',
                lit(None).cast(DoubleType()).alias('approved'),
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
                'econ_sub',
                'rigidity')
    )

# COMMAND ----------

def publish_lines(lines):
    """Silver lines with the raw columns under their source names and the harmonized columns prefixed boost_."""
    for column in ['func', 'func_sub', 'econ', 'econ_sub', 'rigidity', 'admin0', 'admin1', 'admin2', 'geo1', 'is_foreign']:
        lines = lines.withColumnRenamed(column, f'boost_{column}')
    return (lines
        .withColumnRenamed('func_tmp', 'Func')
        .withColumnRenamed('func_sector', 'Func_sector')
        .withColumnRenamed('admin1_tmp', 'Admin1')
        .withColumnRenamed('year', 'Year'))

@dlt.table(name='boost.yem_publish_expenditure',
           comment="Yemen's central government spending from the Ministry of Finance's yearly expenditure workbooks, from 2023 on: executed amounts by spending unit, sector and economic chapter, with the sector, unit, title and chapter labels in English and Arabic. Title V (lending and loan repayments) is excluded; unclassified spending (recorded with no economic chapter) is included under Econ1 Unclassified, as Other expenses. 2023 and 2024 come from the sector sheets; from 2025 the spending comes from the budget sheet, by spending unit and economic chapter with no sector, and 2026 covers January to October. Where the source has no sector (2025 on), the function follows the sector the 2026 budget details list the spending unit under, in 2025 as in 2026, or an explicit assignment for the units they do not place under one sector (the central appropriations and the Local Council under General public services); Func keeps the source's value and Func_sector is the sector used. Columns prefixed boost_ hold the harmonized BOOST classification.")
def yem_publish_expenditure():
    # The spending lines: the BOOST tab's columns in its order, then the columns it does not have, then the
    # harmonized columns prefixed boost_.
    return (publish_lines(dlt.read('yem_boost_silver').filter(col('Approved').isNull()))
        .select('Year', 'Func', 'Admin1', 'Econ1', 'econ2', 'Executed',
                'Func_ar', 'Admin1_ar', 'Econ1_ar', 'econ2_ar', 'Func_sector',
                'boost_admin0', 'boost_admin1', 'boost_admin2', 'boost_geo1', 'boost_is_foreign',
                'boost_func', 'boost_func_sub', 'boost_econ', 'boost_econ_sub', 'boost_rigidity')
    )

@dlt.table(name='boost.yem_publish_budget',
           comment="Yemen's central government budget (approved) from the Ministry of Finance: 2026 from the budget details, by spending unit and sector, Titles I-IV and unclassified amounts (central and local), matching the spending's coverage; 2025 from the budget sheet of the expenditure workbook, one figure per spending unit with no sector, which includes Title V amounts. The budget lines carry no economic breakdown. Where the source has no sector (2025), the function follows the sector the 2026 budget details list the spending unit under, or an explicit assignment for the units they do not place under one sector (the central appropriations under General public services, the Central Organization for Political Security under Public order and safety); Func keeps the source's value and Func_sector is the sector used. Columns prefixed boost_ hold the harmonized BOOST classification.")
def yem_publish_budget():
    # The budget lines: unit and sector (where the source has one) and the appropriation; they have no economic
    # chapter, so no econ, econ_sub or rigidity.
    return (publish_lines(dlt.read('yem_boost_silver').filter(col('Approved').isNotNull()))
        .select('Year', 'Func', 'Admin1', 'Approved',
                'Func_ar', 'Admin1_ar', 'Func_sector',
                'boost_admin0', 'boost_admin1', 'boost_admin2', 'boost_geo1', 'boost_is_foreign',
                'boost_func', 'boost_func_sub')
    )

@dlt.table(name='boost.yem_publish_budget_execution_by_admin2',
           comment="Yemen's central government budget and spending side by side, one row per year and admin2 (the spending unit: ministry, authority, university, fund): the approved budget, the executed amount and their ratio, with the unit's functions (all of them, separated by semicolons, where it has several). Spending is Titles I-IV and unclassified spending, excluding Title V (lending and loan repayments). The 2026 budget has the same coverage; 2026 spending covers January to October. The 2025 budget is one figure per unit that includes Title V amounts, so its execution rates are understated for the units that have them. No budget before 2025.")
def yem_publish_budget_execution_by_admin2():
    # Budget and spending reduced to admin2, with the gold table's column names: approved from the budget lines,
    # executed from the spending lines, execution_rate = executed / approved. func lists the functions of the unit's
    # lines with an amount; admin2_ar is the unit's Arabic name (both names where two units share the English one).
    return (dlt.read('yem_boost_silver')
        .groupBy('year', 'admin0', 'admin1', 'admin2')
        .agg(array_join(array_sort(collect_set(when(coalesce(col('Approved'), col('Executed')) != 0, col('func')))), '; ').alias('func'),
             array_join(array_sort(collect_set('Admin1_ar')), '; ').alias('admin2_ar'),
             sum_('Approved').alias('approved'),
             sum_(when(col('Approved').isNull(), col('Executed'))).alias('executed'))
        .withColumn('execution_rate', when(col('approved') > 0, col('executed') / col('approved')))
        .select('year', 'admin0', 'admin1', 'admin2', 'admin2_ar', 'func', 'approved', 'executed', 'execution_rate')
    )
