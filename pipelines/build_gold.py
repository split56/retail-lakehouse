from config.spark import get_spark

def build_gold(spark):

    # reusable trusted order-level dataset
    spark.sql("""
        create or replace temp view order_metrics as 
        with refund_totals as (
            select 
                order_id,
                sum(refund_amount) as refunds
            from lakehouse.silver.refunds
            group by order_id
        )
        select
            o.order_id,
            o.customer_id,
            o.product_id,
            o.order_date,
            o.quantity,
            
            o.quantity * o.unit_price as gross_sales,
            coalesce(r.refunds, 0) as refunds,
            o.quantity * o.unit_price - coalesce(r.refunds,0) as net_sales
        from lakehouse.silver.orders o
        
        left join refund_totals r 
        on o.order_id = r.order_id
        where o.status = 'completed'
    """)
    # daily sales
    spark.sql("""
        create or replace table lakehouse.gold.daily_sales using iceberg as 
        select
            order_date,
            count(*) as order_count,
            sum(gross_sales) as gross_sales,
            sum(refunds) as refunds,
            sum(net_sales) as net_sales,
            round(
                sum(refunds) / nullif(sum(gross_sales),0),4
            ) as refund_rate
        from order_metrics
        group by order_date
    """)

    #product performance
    spark.sql("""
        create or replace table 
        lakehouse.gold.product_performance
        using iceberg as 
        
        select 
            product_id,
            count(*) as order_count,
            sum(quantity) as units_sold,
            sum(gross_sales) as gross_sales,
            sum(refunds) as refunds,
            sum(net_sales) as net_sales
        from order_metrics
        group by product_id
    """)

    # customer analytics
    spark.sql("""
        create or replace table 
        lakehouse.gold.customer_lifetime_value
        using iceberg as 
        
        select 
            customer_id,
            count(*) as lifetime_orders,
            sum(net_sales) as lifetime_net_revenue
        
        from order_metrics
        group by customer_id
    """)

    print("Gold analytics published")

if __name__ == "__main__":
    spark = get_spark("GoldAnalytics")
    try:
        build_gold(spark)
        spark.table(
            "lakehouse.gold.daily_sales"
        ).orderBy("order_date").show()

    finally:
        spark.stop()
