from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import *

# product_overview

@dp.materialized_view(name='sales_catalog.gold.product_overview')
def product_overview():
    prd_info = spark.table('sales_catalog.silver.sl_prd_info')
    px_cat = spark.table('sales_catalog.silver.sl_px_cat_g1v2')
    sl_sales = spark.table('sales_catalog.silver.sl_sales_deatils')

    prod_df = prd_info.join(px_cat, prd_info['cat_id'] == px_cat['ID'], how='left').where(col('prd_id').isNotNull())

    prod_versions = prod_df.select(
                   col('prd_id').alias('product_id'),
                   col('prd_key').alias('product_number'),
                   col('prd_nm').alias('product_name'),
                   col('cat_id').alias('category_id'),
                   col('cat').alias('category'),
                   col('subcat').alias('subcategory'),
                   col('maintenance'),
                   col('prd_cost').alias('cost'),
                   col('prd_line').alias('product_line'),
                   col('prd_start_dt').alias('start_date'),
                   date_sub(lead(col('prd_start_dt'), 1).over(
                       Window.partitionBy(col('prd_key')).orderBy(col('prd_start_dt'))), 1).alias('end_date'))

    prod_joined = sl_sales.join(prod_versions,
        (sl_sales['sls_prd_key'] == prod_versions['product_number']) &
        (sl_sales['sls_order_dt'] >= prod_versions['start_date']) &
        (sl_sales['sls_order_dt'] <= coalesce(prod_versions['end_date'], to_date(lit('9999-01-01')))),
        how='inner')
    
    prod_joined = prod_joined.withColumns({
        'month': month(col('sls_order_dt')), 
        'quarter': concat(lit('Q'),quarter(col('sls_order_dt')),year(col('sls_order_dt'))),
        'year': year(col('sls_order_dt'))
    })

    prod_ow = prod_joined.groupBy('month','quarter','year','product_id','product_number',
    'product_name','category_id','category','subcategory','maintenance','cost','product_line').\
        agg(sum('sls_quantity').alias('total_quantity'),
            sum('sls_sales').alias('total_sales'))

    return prod_ow


# product_category 

@dp.materialized_view(name='sales_catalog.gold.product_category')
def product_category():
    prod_ow = spark.table('sales_catalog.gold.product_overview')

    prod_cat = prod_ow.select(col('month'),
                            col('quarter'),
                            col('year'),
                            col('category_id'),
                              col('category'),
                              col('subcategory'),
                              col('product_line'),
                              col('cost'),
                              col('total_quantity'),
                              col('total_sales')
                              )

    prod_cat = prod_ow.groupBy('month','quarter','year','category_id','category','subcategory','product_line')\
        .agg(sum('total_quantity').alias('total_quantity'),
        sum('total_sales').alias('total_sales'),
        avg('cost').alias('avg_prd_cost'))

    return prod_cat






