from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("DW_DimTRXNType") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

def dw_dim_trxn_type():
    """
    DW_DimTRXNType stored procedure converted to Spark
    Merges transaction type data from staging into DimTRXNType dimension table
    """
    
    # Step 1: Create source data with Unknown record and staging data
    spark.sql("""
        CREATE OR REPLACE TEMPORARY VIEW source_data AS
        SELECT   
            'Unknown' AS TRXNTypeCode,
            'Unknown' AS TRXNTypeDesc,
            'NA' AS TRXNDBCR,
            'NA' AS FACE_VALUE_FLAG,
            0 AS COMMIT_SCN,
            'NA' AS DataFlag
        
        UNION
        
        SELECT 
            I.TRXNTYPCOD AS TRXNTypeCode,
            I.TRXNTYPDES AS TRXNTypeDesc,
            I.TRXNDBCR,
            I.FACE_VALUE_FLAG,
            I.COMMIT_SCN,
            CASE 
                WHEN I.TRXNDBCR IN ('P', 'SI', CASE WHEN I.TRXNTYPCOD = 'TIX' THEN 'TI' END) 
                     AND I.TRXNTYPCOD LIKE '%SIP%' THEN 'SIP'
                WHEN I.TRXNDBCR IN ('P', 'SI', CASE WHEN I.TRXNTYPCOD = 'TIX' THEN 'TI' END) 
                     AND I.TRXNTYPCOD NOT LIKE '%SIP%' THEN 'Lumpsum'
                WHEN I.TRXNDBCR IN ('R', 'SO', CASE WHEN I.TRXNTYPCOD = 'TOX' THEN 'TO' END) THEN 'Redemption'
                ELSE 'OTHER' 
            END AS DataFlag
        FROM stg_SPXTRANSACTION_TYPES I
    """)
    
    # Step 2: Perform MERGE operation using Spark SQL
    spark.sql("""
        MERGE INTO DimTRXNType AS target
        USING source_data AS source
        ON target.TRXNTypeCode = source.TRXNTypeCode
        WHEN MATCHED THEN
            UPDATE SET
                target.TRXNTypeDesc = source.TRXNTypeDesc,
                target.TRXNDBCR = source.TRXNDBCR,
                target.FACE_VALUE_FLAG = source.FACE_VALUE_FLAG,
                target.COMMIT_SCN = source.COMMIT_SCN,
                target.DataFlag = source.DataFlag
        WHEN NOT MATCHED THEN
            INSERT (
                TRXNTypeCode, TRXNTypeDesc, TRXNDBCR, FACE_VALUE_FLAG, COMMIT_SCN, DataFlag
            )
            VALUES (
                source.TRXNTypeCode, source.TRXNTypeDesc, source.TRXNDBCR, 
                source.FACE_VALUE_FLAG, source.COMMIT_SCN, source.DataFlag
            )
    """)

if __name__ == "__main__":
    dw_dim_trxn_type()
    spark.stop()