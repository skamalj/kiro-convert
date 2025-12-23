from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("DW_DimSchemeMain") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

def dw_dim_scheme_main():
    """
    DW_DimSchemeMain stored procedure converted to Spark
    Creates and maintains the main scheme master dimension from active schemes
    """
    
    # Step 1: Create source data with default record and active schemes
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW source_data AS
        SELECT
            '000' AS SCHEME_CODE,
            'Not Assign' AS SCHEME_NAME,
            'NA' AS SHORTCODE,
            'NA' AS BENCHMARKID,
            'NA' AS FUND_TYPE,
            '1900-01-01' AS START_DATE,
            '1900-01-01' AS END_DATE
        
        UNION
        
        SELECT
            SCHEME_CODE,
            SCHEME_NAME,
            SHORTCODE,
            BENCHMARKID,
            FUND_TYPE,
            START_DATE,
            END_DATE
        FROM stg_mf_Activescheme
    """)
    
    # Step 2: Perform MERGE operation
    spark.sql("""
        MERGE INTO DimSchemeMain AS target
        USING source_data AS source
        ON target.MainSchemeCode = source.SCHEME_CODE
        WHEN MATCHED THEN
            UPDATE SET
                target.MainSchemeName = source.SCHEME_NAME,
                target.SHORTCODE = source.SHORTCODE,
                target.BENCHMARKID = source.BENCHMARKID,
                target.FUND_TYPE = source.FUND_TYPE,
                target.START_DATE = source.START_DATE,
                target.END_DATE = source.END_DATE
        WHEN NOT MATCHED THEN
            INSERT (
                MainSchemeCode, MainSchemeName, SHORTCODE, BENCHMARKID, 
                FUND_TYPE, START_DATE, END_DATE
            )
            VALUES (
                source.SCHEME_CODE, source.SCHEME_NAME, source.SHORTCODE, 
                source.BENCHMARKID, source.FUND_TYPE, source.START_DATE, source.END_DATE
            )
    """)
    
    # Step 3: Asset class update from DimScheme
    spark.sql("""
        WITH CTE AS (
            SELECT DISTINCT SCHEMECUSIPNo, ASSET_CLASS1
            FROM DimScheme
            WHERE TYPE = 'EQUITY' AND PLAN_TYPE = 'D'
        )
        UPDATE DimSchemeMain a
        SET a.ASSET_CLASS = b.ASSET_CLASS1
        FROM DimSchemeMain a
        INNER JOIN CTE b ON a.MainSchemeCode = b.SCHEMECUSIPNo
    """)
    
    # Step 4: Scheme type update for CBLO exposure report
    spark.sql("""
        WITH CTE AS (
            SELECT DISTINCT 
                SCHEMECUSIPNo AS MainSchemeCode,
                SCHEME_TYPE,
                SEBI_SCHEME_CLASS
            FROM DimScheme
            WHERE SCHEMECUSIPNo IS NOT NULL
        ),
        CTE_I AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY MainSchemeCode 
                    ORDER BY SCHEME_TYPE DESC, SEBI_SCHEME_CLASS DESC
                ) AS RN
            FROM CTE
        )
        UPDATE DimSchemeMain a
        SET 
            a.SCHEME_TYPE = b.SCHEME_TYPE,
            a.SEBI_SCHEME_CLASS = b.SEBI_SCHEME_CLASS
        FROM DimSchemeMain a
        INNER JOIN CTE_I b ON a.MainSchemeCode = b.MainSchemeCode
        WHERE b.RN = 1
    """)
    
    # Step 5: Update specific scheme for asset type holding report
    spark.sql("""
        UPDATE DimSchemeMain
        SET SCHEME_TYPE = 'Others', CATEGORY = 'Others'
        WHERE MainSchemeCode = '801'
    """)
    
    # Step 6: Update category from scheme flows AUM
    spark.sql("""
        UPDATE DimSchemeMain a
        SET a.CATEGORY = b.Category
        FROM DimSchemeMain a
        INNER JOIN stg_mf_SchemeFlowsAUM b ON a.MainSchemeCode = b.SchemeCode
    """)
    
    # Step 7: Update finance asset class for profitability report
    spark.sql("""
        UPDATE DimSchemeMain a
        SET a.FinanceAssetClass = b.`Scheme Type`
        FROM DimSchemeMain a
        INNER JOIN `UM_Finanace_TER&Brokerage` b ON a.MainSchemeCode = b.`Scheme Code`
        WHERE b.UploadedOn = (
            SELECT MAX(UploadedOn) 
            FROM `UM_Finanace_TER&Brokerage`
        )
    """)

if __name__ == "__main__":
    dw_dim_scheme_main()
    spark.stop()