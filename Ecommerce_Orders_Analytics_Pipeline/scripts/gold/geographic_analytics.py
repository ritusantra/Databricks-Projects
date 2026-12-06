from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import *

# country_overview

@dp.materialized_view(name='sales_catalog.gold.country_overview')
def country_overview():
    cust_info = spark.table('sales_catalog.silver.sl_cust_info')
    loc_a101 = spark.table('sales_catalog.silver.sl_loc_a101')
    sl_sales = spark.table('sales_catalog.silver.sl_sales_deatils')

    cust_loc = cust_info.join(loc_a101, cust_info['cst_key'] == loc_a101['cid'], how='left').join(sl_sales,cust_info['cst_id'] == sl_sales['sls_cust_id'] ,how='left')

    cust_loc = cust_loc.withColumns({
        'month': month(col('sls_order_dt')), 
        'quarter': concat(lit('Q'),quarter(col('sls_order_dt')),year(col('sls_order_dt'))),
        'year': year(col('sls_order_dt'))
    })

    country_ow = cust_loc.groupBy('month','quarter','year','cntry').\
        agg(sum('sls_sales').alias('total_sales'),
            sum('sls_quantity').alias('total_quantity'),
            avg('sls_price').alias('avg_price'),
            countDistinct('sls_cust_id').alias('total_customers'),
            countDistinct('sls_ord_num').alias('total_orders'))
                                 
    return country_ow










