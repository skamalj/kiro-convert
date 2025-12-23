from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
import calendar

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("DW_FactProcessedTrxns") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

def dw_fact_processed_trxns():
    """
    DW_FactProcessedTrxns stored procedure converted to Spark
    Processes transaction data from staging tables into fact table with daily incremental loads
    """
    
    # Calculate date range (2 months back from current month end)
    current_date = datetime.now()
    # Get last day of current month
    last_day_current_month = calendar.monthrange(current_date.year, current_date.month)[1]
    end_of_current_month = datetime(current_date.year, current_date.month, last_day_current_month)
    
    # Go back 2 months and get first day
    from_date = (end_of_current_month.replace(day=1) - timedelta(days=62)).replace(day=1)
    to_date = current_date
    
    print(f"Processing transactions from {from_date.strftime('%Y-%m-%d')} to {to_date.strftime('%Y-%m-%d')}")
    
    # Step 1: Delete existing data for the date range
    current_process_date = from_date
    while current_process_date <= to_date:
        date_str = current_process_date.strftime('%Y-%m-%d')
        
        spark.sql(f"""
            DELETE FROM FactProcessedTrxns
            WHERE TRXN_DateSKID = (
                SELECT DateSKID 
                FROM DimDate 
                WHERE SimpleDate = '{date_str}'
            )
        """)
        
        current_process_date += timedelta(days=1)
    
    # Step 2: Process data day by day
    current_process_date = from_date
    while current_process_date <= to_date:
        date_str = current_process_date.strftime('%Y-%m-%d')
        
        # Create common transaction processing query
        common_select = """
            SELECT  
                A.PURCH_ID,
                A.APPL_NO,
                A.FOLIO_NO,
                COALESCE(q.EmployeeCode, 0) AS EmployeeCode,
                COALESCE(I.TRXNTypeSKID, 1528) AS TRXNTypeSKID,
                COALESCE(J.SourceSKID, 0) AS SourceSKID,
                COALESCE(K.SCHEMESKID, 0) AS SCHEMESKID,
                COALESCE(K1.SCHEMESKID, 0) AS OLD_SCHEMESKID,
                COALESCE(B.BROKER_SKID, 0) AS BROKER_SKID,
                COALESCE(g.ChannelSKID, 0) AS ChannelSKID,
                COALESCE(F.DateSKID, 0) AS PROCESS_DateSKID,
                COALESCE(E.DateSKID, 0) AS TRXN_DateSKID,
                q.PercentageShare AS PercentShare,
                (A.PLOT_AMOUNT * COALESCE(q.PercentageShare, 100)) / 100 AS PLOT_AMOUNT,
                CASE 
                    WHEN I.TRXNDBCR IN ('P', 'SI', CASE WHEN I.TRXNTypeCode = 'TIX' THEN 'TI' END) 
                    THEN (A.PLOT_AMOUNT * COALESCE(q.PercentageShare, 100)) / 100 
                    ELSE 0.00000000 
                END AS GROSS_SALES,
                CASE 
                    WHEN I.TRXNDBCR IN ('R', 'SO', CASE WHEN I.TRXNTypeCode = 'TOX' THEN 'TO' END) 
                    THEN (A.PLOT_AMOUNT * COALESCE(q.PercentageShare, 100)) / 100 
                    ELSE 0.00000000 
                END AS REDUMPTION,
                COALESCE(c.LocationSKID, 0) AS BranchSKID,
                A.TRXN_NO,
                CASE WHEN B.AMFI_REGN_NO = 'ARN-DIRECT' THEN 1 ELSE 2 END AS DChannelSKID,
                CASE 
                    WHEN (K.type IN ('Equity', 'Debt')
                        AND I.TRXNDBCR IN ('P', 'SI')
                        AND (A.SOURCE IN ('Distributor', 'ETRXN', 'Distributor-Edit-Edit', 'CAMSWEB-Edit', 'Distributor-Edit', 'STP', 'MFUTILITY', 'STP-Edit', 'SBIMFWEB-Edit-Edit', 'MFUTILITY-Edit', 'MFUTILITY-Edit-Edit', 'ETRXN-Edit', 'AMC-Others', 'STP-Edit-Edit', 'AMC-Others-Edit', 'CAMSWEB', 'CAMSWEB-Edit-Edit', 'SBIMFWEB', 'AMC-Others-Edit-Edit', 'CAMSWEB-Edit-Edit-Edit', 'SBIMFWEB-Edit', 'SBIMFWEB-Edit-Edit-Edit', 'ETRXN-Edit-Edit')
                            OR A.APPL_NO LIKE 'MYCAMS%'
                            OR UPPER(LTRIM(RTRIM(A.APPL_NO))) IN ('CORPONLINE', 'GOCORP')
                            OR A.remarks LIKE '%Transaction through myCAMS%'))
                    THEN (A.PLOT_AMOUNT * COALESCE(q.PercentageShare, 100)) / 100 
                    ELSE 0 
                END AS DGTL_PLOT_AMOUNT_I,
                CASE 
                    WHEN I.TRXNDBCR = 'P'
                        AND K.type IN ('Equity', 'Debt')
                        AND A.TRXN_TYPE_CODE LIKE '%sip%'
                        AND A.SOURCE IN ('investrak')
                    THEN (A.PLOT_AMOUNT * COALESCE(q.PercentageShare, 100)) / 100 
                    ELSE 0 
                END AS DGTL_PLOT_AMOUNT_II,
                CASE 
                    WHEN (K.type IN ('Equity', 'Debt')
                        AND I.TRXNDBCR IN ('P', 'SI')
                        AND (A.SOURCE IN ('Distributor', 'ETRXN', 'Distributor-Edit-Edit', 'CAMSWEB-Edit', 'Distributor-Edit', 'STP', 'MFUTILITY', 'STP-Edit', 'SBIMFWEB-Edit-Edit', 'MFUTILITY-Edit', 'MFUTILITY-Edit-Edit', 'ETRXN-Edit', 'AMC-Others', 'STP-Edit-Edit', 'AMC-Others-Edit', 'CAMSWEB', 'CAMSWEB-Edit-Edit', 'SBIMFWEB', 'AMC-Others-Edit-Edit', 'CAMSWEB-Edit-Edit-Edit', 'SBIMFWEB-Edit', 'SBIMFWEB-Edit-Edit-Edit', 'ETRXN-Edit-Edit')
                            OR A.APPL_NO LIKE 'MYCAMS%'
                            OR UPPER(LTRIM(RTRIM(A.APPL_NO))) IN ('CORPONLINE', 'GOCORP')
                            OR A.remarks LIKE '%Transaction through myCAMS%')
                        AND A.TRXN_TYPE_CODE NOT LIKE '%sip%')
                    THEN 1
                    WHEN (K.type IN ('Equity', 'Debt')
                        AND I.TRXNDBCR IN ('R', 'SO')
                        AND (A.SOURCE IN ('Distributor', 'ETRXN', 'Distributor-Edit-Edit', 'CAMSWEB-Edit', 'Distributor-Edit', 'STP', 'MFUTILITY', 'STP-Edit', 'SBIMFWEB-Edit-Edit', 'MFUTILITY-Edit', 'MFUTILITY-Edit-Edit', 'ETRXN-Edit', 'AMC-Others', 'STP-Edit-Edit', 'AMC-Others-Edit', 'CAMSWEB', 'CAMSWEB-Edit-Edit', 'SBIMFWEB', 'AMC-Others-Edit-Edit', 'CAMSWEB-Edit-Edit-Edit', 'SBIMFWEB-Edit', 'SBIMFWEB-Edit-Edit-Edit', 'ETRXN-Edit-Edit')
                            OR A.APPL_NO LIKE 'MYCAMS%'
                            OR UPPER(LTRIM(RTRIM(A.APPL_NO))) IN ('CORPONLINE', 'GOCORP')
                            OR A.remarks LIKE '%Transaction through myCAMS%')
                        AND A.TRXN_TYPE_CODE NOT LIKE '%sip%')
                    THEN 1
                    WHEN I.TRXNDBCR = 'P'
                        AND K.type IN ('Equity', 'Debt')
                        AND A.TRXN_TYPE_CODE LIKE '%sip%'
                        AND A.SOURCE IN ('investrak')
                    THEN 1
                    ELSE 2 
                END AS DataSourceSKID,
                CASE 
                    WHEN o.DIV_STATUS_FLAG = 'C' THEN 1 
                    WHEN o.DIV_STATUS_FLAG = 'R' THEN 2 
                    ELSE 0 
                END AS SegmentSKID,
                COALESCE(t.TopBottomSKID, 0) AS TopBottomSKID,
                CASE 
                    WHEN (A.SOURCE LIKE '%MFU%' OR A.remarks LIKE '%MFU%') THEN A.SOURCE
                    WHEN (A.broker_code LIKE 'INA%' OR A.remarks LIKE '%RIA%') THEN 'RIA'
                    WHEN (A.appl_no RLIKE '^[0-9]+$' OR A.appl_no IS NULL) THEN 'Others'
                    ELSE A.appl_no 
                END AS SOURCE,
                A.ARN_EMP_CODE,
                A.EISC_TRXN_NO AS ATRXN_NO,
                COALESCE(O2.TaxStsSKID, 0) AS TaxStsSKID,
                NULL AS SIPSTPFromDate,
                A.DigiNonDigi,
                CASE
                    WHEN A.broker_Code_OLD = 'SBIWealth' AND A.DigiNonDigi IN ('InstaInvest', 'InvestEasy', 'Mitra', 'YONO') THEN 'Online'
                    WHEN A.broker_Code_OLD = 'SBIWealth' AND A.DigiNonDigi NOT IN ('InstaInvest', 'InvestEasy', 'Mitra', 'YONO') THEN 'Physical'
                    ELSE NULL 
                END AS SBIWealth,
                COALESCE(p.ChannelSKID, 0) AS RIAChannelSKID,
                COALESCE(G1.ChannelSKID, 0) AS InstiChannelskid
        """
        
        # First query - with stg_RMSalesPartition data
        spark.sql(f"""
            INSERT INTO FactProcessedTrxns
            {common_select}
            FROM stg_SPXPROCESSED_TRXNS A
            LEFT JOIN DimChannelMrktg G ON (
                CASE 
                    WHEN A.InstiChannel = 'EPFO' THEN A.InstiChannel
                    WHEN A.InstiChannel = 'INSTITUTIONAL-PAN' THEN A.InstiChannel
                    WHEN A.InstiChannel = 'INSTITUTIONAL-CAG_MCG' THEN A.InstiChannel
                    ELSE A.Channel 
                END
            ) = G.ChannelCode
            LEFT JOIN DimChannelMrktg G1 ON A.Channel = G1.ChannelCode
            LEFT JOIN DimBroker B ON A.broker_code = B.broker_code
            LEFT JOIN stg_RMSalesPartition q ON A.PURCH_ID = q.PurchId
            LEFT JOIN DimLocationBranchMaster C ON q.branchname = C.Location
            LEFT JOIN DimDate E ON A.TRXN_DATE = E.SimpleDate
            LEFT JOIN DimDate F ON A.PROCESS_DATE = F.SimpleDate
            LEFT JOIN DimTRXNType I ON A.TRXN_TYPE_CODE = I.TRXNTypeCode
            LEFT JOIN DimSourceMrktg J ON A.SOURCE = J.SourceCode
            LEFT JOIN DimScheme K ON A.SCH_CODE = K.SCHEME_CODE
            LEFT JOIN DimScheme K1 ON A.OLD_SCHEME_CODE = K1.SCHEME_CODE
            LEFT JOIN stg_SPXCUSTOMER_MASTER l ON A.folio_no = l.folio_no
            LEFT JOIN stg_SPXTAX_STATUS o ON l.INV_TYPE = o.INVTYPCODE
            LEFT JOIN DimTaxStatus O2 ON l.INV_TYPE = O2.TaxStsCode
            LEFT JOIN DimTopBottom t ON A.TER_LOCATION = t.TopBottomCode1
            LEFT JOIN DimChannelMrktgRIA p ON A.RIA_Channel = p.ChannelName
            WHERE A.TRXN_DATE = '{date_str}'
            AND q.PurchId IS NOT NULL
        """)
        
        # Second query - without stg_RMSalesPartition data but with branch view
        spark.sql(f"""
            INSERT INTO FactProcessedTrxns
            {common_select}
            FROM stg_SPXPROCESSED_TRXNS A
            LEFT JOIN DimChannelMrktg G ON (
                CASE 
                    WHEN A.InstiChannel = 'EPFO' THEN A.InstiChannel
                    WHEN A.InstiChannel = 'INSTITUTIONAL-PAN' THEN A.InstiChannel
                    WHEN A.InstiChannel = 'INSTITUTIONAL-CAG_MCG' THEN A.InstiChannel
                    ELSE A.Channel 
                END
            ) = G.ChannelCode
            LEFT JOIN DimChannelMrktg G1 ON A.Channel = G1.ChannelCode
            LEFT JOIN DimBroker B ON A.broker_code = B.broker_code
            LEFT JOIN stg_RMSalesPartition q ON A.PURCH_ID = q.PurchId
            INNER JOIN stg_BranchView D ON A.branchcodecomputed = D.BRCHCODE
            LEFT JOIN DimLocationBranchMaster C ON D.city = C.Location
            LEFT JOIN DimDate E ON A.TRXN_DATE = E.SimpleDate
            LEFT JOIN DimDate F ON A.PROCESS_DATE = F.SimpleDate
            LEFT JOIN DimTRXNType I ON A.TRXN_TYPE_CODE = I.TRXNTypeCode
            LEFT JOIN DimSourceMrktg J ON A.SOURCE = J.SourceCode
            LEFT JOIN DimScheme K ON A.SCH_CODE = K.SCHEME_CODE
            LEFT JOIN DimScheme K1 ON A.OLD_SCHEME_CODE = K1.SCHEME_CODE
            LEFT JOIN stg_SPXCUSTOMER_MASTER l ON A.folio_no = l.folio_no
            LEFT JOIN stg_SPXTAX_STATUS o ON l.INV_TYPE = o.INVTYPCODE
            LEFT JOIN DimTaxStatus O2 ON l.INV_TYPE = O2.TaxStsCode
            LEFT JOIN DimTopBottom t ON A.TER_LOCATION = t.TopBottomCode1
            LEFT JOIN DimChannelMrktgRIA p ON A.RIA_Channel = p.ChannelName
            WHERE A.TRXN_DATE = '{date_str}'
            AND q.PurchId IS NULL
        """)
        
        current_process_date += timedelta(days=1)
        print(f"Processed transactions for {date_str}")

if __name__ == "__main__":
    dw_fact_processed_trxns()
    spark.stop()