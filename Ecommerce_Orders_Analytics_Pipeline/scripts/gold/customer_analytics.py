from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import *

# customer_overview

@dp.materialized_view(name='sales_catalog.gold.customer_overview')
def customer_overview():
    cust_info = spark.table('sales_catalog.silver.sl_cust_info')
    cust_az12 = spark.table('sales_catalog.silver.sl_cust_az12')
    loc_a101 = spark.table('sales_catalog.silver.sl_loc_a101')
    sl_sales = spark.table('sales_catalog.silver.sl_sales_deatils')

    df = cust_info.join(cust_az12, cust_info['cst_key'] == cust_az12['cid'], how='left')\
        .join(loc_a101, cust_info['cst_key'] == loc_a101['cid'], how='left')

    df = df.withColumn('latest_cust', row_number().over(Window.partitionBy(col('cst_id')).orderBy(col('cst_create_date').desc())))
    df = df.where((col('latest_cust')==1) & (col('cst_id').isNotNull()))

    df = df.withColumns({
        'gender': when(col('cst_gndr') != 'Unknown', col('cst_gndr')).otherwise(col('gen'))
    })

    cust_df = df.select(
                   col('cst_id').alias('customer_id'),
                   col('cst_key').alias('customer_number'),
                   col('cst_firstname').alias('first_name'),
                   col('cst_lastname').alias('last_name'),
                   col('cntry').alias('country'),
                   col('cst_marital_status').alias('marital_status'),
                   col('gender'),
                   col('BDATE').alias('birthdate'),
                   col('cst_create_date').alias('create_date'))
    

    df = sl_sales.join(cust_df, cust_df['customer_id'] == sl_sales['sls_cust_id'], how='left')

    df = df.withColumns({
        'month': month(col('sls_order_dt')), 
        'quarter': concat(lit('Q'),quarter(col('sls_order_dt')),year(col('sls_order_dt'))),
        'year': year(col('sls_order_dt'))
    })

    cust_ow = df.groupBy('month','quarter','year','customer_id', 'customer_number', 'first_name', 'last_name', 'country', 
                         'marital_status', 'gender', 'birthdate', 'create_date')\
        .agg(sum('sls_quantity').alias('total_quantity'),
             sum('sls_sales').alias('total_sales')
        )

    return cust_ow


# customer_demographic

@dp.materialized_view(name='sales_catalog.gold.customer_demographic')
def customer_demographic():
    customer_demo = spark.table('sales_catalog.gold.customer_overview')

    customer_demo = customer_demo.select(
        col('month'),
        col('quarter'),
        col('year'),
        col('customer_id'),
        col('customer_number'),
        col('country'),
        col('marital_status'),
        col('gender'),
        col('birthdate'),
        col('create_date'),
        col('total_quantity'),
        col('total_sales')
    )

    cust_dem = customer_demo.withColumns({
        'age': datediff(current_date(), col('birthdate'))/365,
        'age_group': when((col('age') >= 18) & (col('age') <= 24), '18-24')
            .when((col('age') >= 25) & (col('age') <= 34), '25-34')
            .when((col('age') >= 35) & (col('age') <= 44), '35-44')
            .when((col('age') >= 45) & (col('age') <= 54), '45-54')
            .when((col('age') >= 55) & (col('age') <= 64), '55-64')
            .when((col('age') >= 65), '65+')
            .otherwise('Unknown')
            })
    
    return cust_dem

# customer_segmentation

@dp.materialized_view(name='sales_catalog.gold.customer_segmentation')
def customer_segmentation():
    customer_overview = spark.table('sales_catalog.gold.customer_overview')

    customer_overview = customer_overview.select(
        col('month'),
        col('quarter'),
        col('year'),
        col('customer_id'),
        col('customer_number'),
        col('create_date'),
        col('total_quantity'),
        col('total_sales')
    )

    cust_seg = customer_overview.withColumns({
        'segment': when((col('total_sales') > 500) & (col('total_sales') <= 1000), 'Bronze')
            .when((col('total_sales') > 1000) & (col('total_sales') <= 2000), 'Silver')
            .when((col('total_sales') > 2000) & (col('total_sales') <= 3000), 'Gold')
            .when((col('total_sales') > 3000), 'Platinum')
            .otherwise('Copper'),
        
    })

    return cust_seg


   



