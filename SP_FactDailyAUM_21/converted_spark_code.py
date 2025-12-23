from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("SP_FactDailyAUM_21") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

def sp_fact_daily_aum_21():
    """
    SP_FactDailyAUM_21 stored procedure converted to Spark
    Copies daily AUM data from FactDailyAUM to FactDailyAUM_20 for March 2021 period
    """
    
    # Set date range for March 2021
    from_date = datetime(2021, 3, 1)
    to_date = datetime(2021, 3, 31)
    
    print(f"Processing AUM data from {from_date.strftime('%Y-%m-%d')} to {to_date.strftime('%Y-%m-%d')}")
    
    # Process each day in the date range
    current_date = from_date
    while current_date <= to_date:
        date_str = current_date.strftime('%Y-%m-%d')
        
        # Process each channel (0 to 12)
        for channel_id in range(13):  # 0 to 12 inclusive
            spark.sql(f"""
                INSERT INTO FactDailyAUM_20
                SELECT *
                FROM FactDailyAUM
                WHERE DateSKID = (
                    SELECT DateSKID 
                    FROM DimDate 
                    WHERE SimpleDate = '{date_str}'
                )
                AND ChannelSKID = {channel_id}
            """)
        
        print(f"Processed AUM data for {date_str}")
        current_date += timedelta(days=1)
    
    print("SP_FactDailyAUM_21 processing completed")

if __name__ == "__main__":
    sp_fact_daily_aum_21()
    spark.stop()