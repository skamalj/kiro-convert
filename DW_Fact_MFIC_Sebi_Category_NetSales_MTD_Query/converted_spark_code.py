from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, date
import calendar

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()

def dw_fact_mfic_sebi_category_netsales_mtd_query():
    """
    DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query stored procedure converted to Spark
    Calculates MTD net sales, AUM, and mark-to-market data by SEBI category for MF IC reporting
    """
    
    # Step 1: Set date variables (equivalent to SQL variables)
    current_date = datetime.now().date()
    # Get end of previous month
    if current_date.month == 1:
        end_date = date(current_date.year - 1, 12, 31)
    else:
        end_date = date(current_date.year, current_date.month - 1, 
                       calendar.monthrange(current_date.year, current_date.month - 1)[1])
    
    start_date_mtd = date(end_date.year, end_date.month, 1)
    
    # Step 2: Create Redemptions MTD temp table
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW Redemptions_MTD AS
        SELECT 
            d.SimpleDate,
            b.Shortname as MainSchemeName,
            b.SCHEMECUSIPNo as MainSchemeCode,
            CASE 
                WHEN b.Sebi_Category LIKE 'Index Funds%' THEN 'Index Funds' 
                ELSE b.Sebi_Category 
            END as Sebi_Category,
            COALESCE(CAST(a.GROSS_SALES as double), 0) as GROSS_SALES,
            COALESCE(CAST(a.REDUMPTION as double), 0) as REDUMPTION
        FROM FactProcessedTrxns a
        LEFT JOIN DimScheme b ON a.SCHEMESKID = b.SCHEMESKID
        LEFT JOIN DimDate d ON a.TRXN_DateSKID = d.DateSKID
        LEFT JOIN DimTRXNType e ON a.TRXNTypeSKID = e.TRXNTypeSKID
            AND e.TRXNDBCR IN ('R', 'SO', 'TO')
        WHERE d.SimpleDate >= '{start_date_mtd}'
            AND d.SimpleDate <= '{end_date}'
            AND b.CLOSE_DT >= '{start_date_mtd}'
            AND b.Shortname IS NOT NULL
    """)
    
    # Step 3: Create Gross Sales MTD temp table
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW Gross_Sales_MTD AS
        SELECT 
            d.SimpleDate,
            b.Shortname as MainSchemeName,
            b.SCHEMECUSIPNo as MainSchemeCode,
            CASE 
                WHEN b.Sebi_Category LIKE 'Index Funds%' THEN 'Index Funds' 
                ELSE b.Sebi_Category 
            END as Sebi_Category,
            COALESCE(CAST(a.GROSS_SALES as double), 0) as GROSS_SALES,
            COALESCE(CAST(a.REDUMPTION as double), 0) as REDUMPTION
        FROM FactProcessedTrxns a
        LEFT JOIN DimScheme b ON a.SCHEMESKID = b.SCHEMESKID
        LEFT JOIN DimDate d ON a.TRXN_DateSKID = d.DateSKID
        LEFT JOIN DimTRXNType e ON a.TRXNTypeSKID = e.TRXNTypeSKID
            AND e.TRXNDBCR IN ('P', 'SI', 'TI')
        WHERE d.SimpleDate >= '{start_date_mtd}'
            AND d.SimpleDate <= '{end_date}'
            AND b.CLOSE_DT >= '{start_date_mtd}'
            AND b.Shortname IS NOT NULL
    """)
    
    # Step 4: Create NetSales MTD with CTEs and IC mapping
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW NetSales_MTD AS
        WITH CTE_RED AS (
            SELECT 
                LAST_DAY(SimpleDate) as SimpleDate,
                b.MainSchemeCode,
                b.MainSchemeName,
                a.Sebi_Category,
                COALESCE(SUM(REDUMPTION), 0) as REDEMPTION
            FROM Redemptions_MTD a
            LEFT JOIN DimSchemeMain b ON a.MainSchemeCode = b.MainSchemeCode
            GROUP BY LAST_DAY(SimpleDate), b.MainSchemeCode, b.MainSchemeName, a.Sebi_Category
        ),
        CTE_GROSS_SALES AS (
            SELECT 
                LAST_DAY(SimpleDate) as SimpleDate,
                b.MainSchemeCode,
                b.MainSchemeName,
                a.Sebi_Category,
                COALESCE(SUM(GROSS_SALES), 0) as GROSS_SALES
            FROM Gross_Sales_MTD a
            LEFT JOIN DimSchemeMain b ON a.MainSchemeCode = b.MainSchemeCode
            GROUP BY LAST_DAY(SimpleDate), b.MainSchemeCode, b.MainSchemeName, a.Sebi_Category
        )
        SELECT 
            '{end_date}' as SIMPLEDATE,
            CASE 
                WHEN a.Sebi_Category LIKE 'Index Funds%' THEN 'Index Funds' 
                ELSE a.Sebi_Category 
            END as Sebi_Category,
            CASE a.Sebi_Category
                WHEN 'Arbitrage Fund' THEN 'Arbitrage'
                WHEN 'Banking and PSU Fund' THEN 'Debt'
                WHEN 'Corporate Bond Fund' THEN 'Debt'
                WHEN 'Credit Risk Fund' THEN 'Debt'
                WHEN 'Dynamic Bond Fund' THEN 'Debt'
                WHEN 'Fixed Term Plan' THEN 'Debt'
                WHEN 'Floater Fund' THEN 'Debt'
                WHEN 'Gilt Fund' THEN 'Debt'
                WHEN 'Gilt Fund with 10 year constant duration' THEN 'Debt'
                WHEN 'Long Duration Fund' THEN 'Debt'
                WHEN 'Low Duration Fund' THEN 'Debt'
                WHEN 'Medium Duration Fund' THEN 'Debt'
                WHEN 'Medium to Long Duration Fund' THEN 'Debt'
                WHEN 'Money Market Fund' THEN 'Debt'
                WHEN 'Short Duration Fund' THEN 'Debt'
                WHEN 'Ultra Short Duration Fund' THEN 'Debt'
                WHEN 'Income/Debt Oriented Schemes' THEN 'Debt'
                WHEN 'Other Debt Scheme' THEN 'Debt'
                WHEN 'Capital Protection Oriented Schemes' THEN 'Dual Advantage/CPO'
                WHEN 'Dividend Yield Fund' THEN 'Equity'
                WHEN 'ELSS' THEN 'Equity'
                WHEN 'ELSS(C)' THEN 'Equity'
                WHEN 'Flexi Cap Fund' THEN 'Equity'
                WHEN 'Focused Fund' THEN 'Equity'
                WHEN 'Large & Mid Cap Fund' THEN 'Equity'
                WHEN 'Large Cap Fund' THEN 'Equity'
                WHEN 'Mid Cap Fund' THEN 'Equity'
                WHEN 'Multi Cap Fund' THEN 'Equity'
                WHEN 'Sectoral/Thematic Funds' THEN 'Equity'
                WHEN 'Small Cap Fund' THEN 'Equity'
                WHEN 'Value Fund/Contra Fund' THEN 'Equity'
                WHEN 'Other Equity Schemes' THEN 'Equity'
                WHEN 'Growth/Equity Oriented Schemes' THEN 'Equity'
                WHEN 'Index Funds' THEN 'ETF/Index'
                WHEN 'Other ETFs' THEN 'ETF/Index'
                WHEN 'Fund of funds investing overseas' THEN 'Fund of funds investing overseas'
                WHEN 'GOLD ETFs' THEN 'Gold'
                WHEN 'Balanced Hybrid Fund/Aggressive Hybrid Fund' THEN 'Hybrid'
                WHEN 'Conservative Hybrid Fund' THEN 'Hybrid'
                WHEN 'Dynamic Asset Allocation/Balanced Advantage' THEN 'Hybrid'
                WHEN 'Equity Savings Fund' THEN 'Hybrid'
                WHEN 'Multi Asset Allocation' THEN 'Hybrid'
                WHEN 'Liquid Fund' THEN 'Liquid'
                WHEN 'Overnight Fund' THEN 'Liquid'
                WHEN 'Childrens Fund' THEN 'Solution Oriented'
                WHEN 'Retirement Fund' THEN 'Solution Oriented'
            END as IC_Mapping,
            COALESCE(SUM(b.GROSS_SALES), 0) AS GROSS_SALES_AMOUNT,
            COALESCE(SUM(a.REDEMPTION), 0) AS REDEMPTION_AMOUNT,
            (COALESCE(SUM(b.GROSS_SALES), 0) - COALESCE(SUM(a.REDEMPTION), 0)) as NETSALES_AMOUNT
        FROM CTE_RED a
        JOIN CTE_GROSS_SALES b ON a.SimpleDate = b.SimpleDate AND a.MainSchemeCode = b.MainSchemeCode
        WHERE a.Sebi_Category <> 'Fund of Fund - Domestic'
        GROUP BY a.Sebi_Category
    """)
    
    # Step 5: Create Previous Month AUM temp table
    prev_month_end = date(end_date.year, end_date.month - 1 if end_date.month > 1 else 12, 
                         calendar.monthrange(end_date.year, end_date.month - 1 if end_date.month > 1 else 12)[1])
    if end_date.month == 1:
        prev_month_end = date(end_date.year - 1, 12, 31)
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW Prev_AUM_MTD AS
        SELECT 
            WEEKEND_DT,
            Sebi_Category,
            IC_Mapping,
            COALESCE(SUM(End_AUM), 0) as End_AUM
        FROM (
            SELECT 
                CAST(c.SimpleDate as date) as WEEKEND_DT,
                d.MainSchemeCode,
                d.MainSchemeName,
                SUM(CAST(a.AUM2 as double)) as End_AUM,
                CASE 
                    WHEN b.Sebi_Category LIKE 'Index Funds%' THEN 'Index Funds' 
                    ELSE b.Sebi_Category 
                END as Sebi_Category,
                CASE b.Sebi_Category
                    WHEN 'Arbitrage Fund' THEN 'Arbitrage'
                    WHEN 'Balanced Hybrid Fund/Aggressive Hybrid Fund' THEN 'Hybrid'
                    WHEN 'Banking and PSU Fund' THEN 'Debt'
                    WHEN 'Childrens Fund' THEN 'Solution Oriented'
                    WHEN 'Conservative Hybrid Fund' THEN 'Hybrid'
                    WHEN 'Corporate Bond Fund' THEN 'Debt'
                    WHEN 'Credit Risk Fund' THEN 'Debt'
                    WHEN 'Dividend Yield Fund' THEN 'Equity'
                    WHEN 'Dynamic Asset Allocation/Balanced Advantage' THEN 'Hybrid'
                    WHEN 'Dynamic Bond Fund' THEN 'Debt'
                    WHEN 'ELSS' THEN 'Equity'
                    WHEN 'ELSS(C)' THEN 'Equity'
                    WHEN 'Equity Savings Fund' THEN 'Hybrid'
                    WHEN 'Fixed Term Plan' THEN 'Debt'
                    WHEN 'Flexi Cap Fund' THEN 'Equity'
                    WHEN 'Floater Fund' THEN 'Debt'
                    WHEN 'Focused Fund' THEN 'Equity'
                    WHEN 'Fund of funds investing overseas' THEN 'Fund of funds investing overseas'
                    WHEN 'Gilt Fund' THEN 'Debt'
                    WHEN 'Gilt Fund with 10 year constant duration' THEN 'Debt'
                    WHEN 'GOLD ETFs' THEN 'Gold'
                    WHEN 'Index Funds - Debt' THEN 'ETF/Index'
                    WHEN 'Index Funds - Equity' THEN 'ETF/Index'
                    WHEN 'Large & Mid Cap Fund' THEN 'Equity'
                    WHEN 'Large Cap Fund' THEN 'Equity'
                    WHEN 'Liquid Fund' THEN 'Liquid'
                    WHEN 'Long Duration Fund' THEN 'Debt'
                    WHEN 'Low Duration Fund' THEN 'Debt'
                    WHEN 'Medium Duration Fund' THEN 'Debt'
                    WHEN 'Medium to Long Duration Fund' THEN 'Debt'
                    WHEN 'Mid Cap Fund' THEN 'Equity'
                    WHEN 'Money Market Fund' THEN 'Debt'
                    WHEN 'Multi Asset Allocation' THEN 'Hybrid'
                    WHEN 'Multi Cap Fund' THEN 'Equity'
                    WHEN 'Other ETFs' THEN 'ETF/Index'
                    WHEN 'Overnight Fund' THEN 'Liquid'
                    WHEN 'Retirement Fund' THEN 'Solution Oriented'
                    WHEN 'Sectoral/Thematic Funds' THEN 'Equity'
                    WHEN 'Short Duration Fund' THEN 'Debt'
                    WHEN 'Small Cap Fund' THEN 'Equity'
                    WHEN 'Ultra Short Duration Fund' THEN 'Debt'
                    WHEN 'Value Fund/Contra Fund' THEN 'Equity'
                    WHEN 'Income/Debt Oriented Schemes' THEN 'Debt'
                    WHEN 'Other Debt Scheme' THEN 'Debt'
                    WHEN 'Other Equity Schemes' THEN 'Equity'
                    WHEN 'Capital Protection Oriented Schemes' THEN 'Dual Advantage/CPO'
                    WHEN 'Growth/Equity Oriented Schemes' THEN 'Equity'
                END as IC_Mapping
            FROM FactDailyAUM_21 a
            JOIN DimScheme b ON a.SCHEMESKID = b.SCHEMESKID
            JOIN DimDate c ON a.DateSKID = c.DateSKID
            JOIN DimSchemeMain d ON b.MainSchemeSKID = d.MainSchemeSKID
            WHERE c.SimpleDate = '{prev_month_end}'
                AND b.Sebi_Category <> 'Fund of Fund - Domestic'
            GROUP BY CAST(c.SimpleDate as date), d.MainSchemeCode, d.MainSchemeName, b.Sebi_Category
            HAVING SUM(a.AUM2) > 0
        ) t1
        WHERE Sebi_Category IS NOT NULL
        GROUP BY WEEKEND_DT, Sebi_Category, IC_Mapping
    """)
    
    # Step 6: Create Current Month AUM temp table
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW AUM_Curr_Mth AS
        SELECT 
            WEEKEND_DT,
            Sebi_Category,
            IC_Mapping,
            COALESCE(SUM(End_AUM), 0) as NET_ASSETS
        FROM (
            SELECT 
                CAST(c.SimpleDate as date) as WEEKEND_DT,
                d.MainSchemeCode,
                d.MainSchemeName,
                SUM(CAST(a.AUM2 as double)) as End_AUM,
                CASE 
                    WHEN b.Sebi_Category LIKE 'Index Funds%' THEN 'Index Funds' 
                    ELSE b.Sebi_Category 
                END as Sebi_Category,
                CASE b.Sebi_Category
                    WHEN 'Arbitrage Fund' THEN 'Arbitrage'
                    WHEN 'Balanced Hybrid Fund/Aggressive Hybrid Fund' THEN 'Hybrid'
                    WHEN 'Banking and PSU Fund' THEN 'Debt'
                    WHEN 'Childrens Fund' THEN 'Solution Oriented'
                    WHEN 'Conservative Hybrid Fund' THEN 'Hybrid'
                    WHEN 'Corporate Bond Fund' THEN 'Debt'
                    WHEN 'Credit Risk Fund' THEN 'Debt'
                    WHEN 'Dividend Yield Fund' THEN 'Equity'
                    WHEN 'Dynamic Asset Allocation/Balanced Advantage' THEN 'Hybrid'
                    WHEN 'Dynamic Bond Fund' THEN 'Debt'
                    WHEN 'ELSS' THEN 'Equity'
                    WHEN 'ELSS(C)' THEN 'Equity'
                    WHEN 'Equity Savings Fund' THEN 'Hybrid'
                    WHEN 'Fixed Term Plan' THEN 'Debt'
                    WHEN 'Flexi Cap Fund' THEN 'Equity'
                    WHEN 'Floater Fund' THEN 'Debt'
                    WHEN 'Focused Fund' THEN 'Equity'
                    WHEN 'Fund of funds investing overseas' THEN 'Fund of funds investing overseas'
                    WHEN 'Gilt Fund' THEN 'Debt'
                    WHEN 'Gilt Fund with 10 year constant duration' THEN 'Debt'
                    WHEN 'GOLD ETFs' THEN 'Gold'
                    WHEN 'Index Funds - Debt' THEN 'ETF/Index'
                    WHEN 'Index Funds - Equity' THEN 'ETF/Index'
                    WHEN 'Large & Mid Cap Fund' THEN 'Equity'
                    WHEN 'Large Cap Fund' THEN 'Equity'
                    WHEN 'Liquid Fund' THEN 'Liquid'
                    WHEN 'Long Duration Fund' THEN 'Debt'
                    WHEN 'Low Duration Fund' THEN 'Debt'
                    WHEN 'Medium Duration Fund' THEN 'Debt'
                    WHEN 'Medium to Long Duration Fund' THEN 'Debt'
                    WHEN 'Mid Cap Fund' THEN 'Equity'
                    WHEN 'Money Market Fund' THEN 'Debt'
                    WHEN 'Multi Asset Allocation' THEN 'Hybrid'
                    WHEN 'Multi Cap Fund' THEN 'Equity'
                    WHEN 'Other ETFs' THEN 'ETF/Index'
                    WHEN 'Overnight Fund' THEN 'Liquid'
                    WHEN 'Retirement Fund' THEN 'Solution Oriented'
                    WHEN 'Sectoral/Thematic Funds' THEN 'Equity'
                    WHEN 'Short Duration Fund' THEN 'Debt'
                    WHEN 'Small Cap Fund' THEN 'Equity'
                    WHEN 'Ultra Short Duration Fund' THEN 'Debt'
                    WHEN 'Value Fund/Contra Fund' THEN 'Equity'
                    WHEN 'Income/Debt Oriented Schemes' THEN 'Debt'
                    WHEN 'Other Debt Scheme' THEN 'Debt'
                    WHEN 'Other Equity Schemes' THEN 'Equity'
                    WHEN 'Capital Protection Oriented Schemes' THEN 'Dual Advantage/CPO'
                    WHEN 'Growth/Equity Oriented Schemes' THEN 'Equity'
                END as IC_Mapping
            FROM FactDailyAUM_21 a
            JOIN DimScheme b ON a.SCHEMESKID = b.SCHEMESKID
            JOIN DimDate c ON a.DateSKID = c.DateSKID
            JOIN DimSchemeMain d ON b.MainSchemeSKID = d.MainSchemeSKID
            WHERE c.SimpleDate = '{end_date}'
                AND b.Sebi_Category <> 'Fund of Fund - Domestic'
            GROUP BY CAST(c.SimpleDate as date), d.MainSchemeCode, d.MainSchemeName, b.Sebi_Category
            HAVING SUM(a.AUM2) > 0
        ) t1
        WHERE Sebi_Category IS NOT NULL
        GROUP BY WEEKEND_DT, Sebi_Category, IC_Mapping
    """)
    
    # Step 7: Create Final MTD calculations
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW Final_MTD AS
        SELECT 
            '{end_date}' as SimpleDate,
            a.Sebi_Category,
            CASE  
                WHEN a.Sebi_Category = 'Index Funds' THEN 'ETF/Index'
                WHEN a.Sebi_Category = 'Other ETFs' THEN 'ETF/Index'
                WHEN a.Sebi_Category = 'ELSS(C)' THEN 'Equity'
                ELSE a.IC_Mapping
            END as IC_Mapping,
            COALESCE(c.End_AUM / 1e7, 0) as EndOfPrevMonth_AUM,
            COALESCE(a.NETSALES_AMOUNT / 1e7, 0) as NETSALES_AMOUNT,
            COALESCE(CAST(b.NET_ASSETS as double) / 1e7, 0) as EndOfMonth_AUM,
            (COALESCE(CAST(b.NET_ASSETS as double), 0) - COALESCE(a.NETSALES_AMOUNT, 0) - COALESCE(c.End_AUM, 0)) / 1e7 as Mark_to_Market
        FROM NetSales_MTD a
        LEFT JOIN AUM_Curr_Mth b ON a.Sebi_Category = b.Sebi_Category
        LEFT JOIN Prev_AUM_MTD c ON a.Sebi_Category = c.Sebi_Category
    """)
    
    # Step 8: Create Industry NetFlows temp table
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW Industry_NetFlows AS
        SELECT 
            [As on Date],
            IC_Mapping,
            CASE 
                WHEN IC_Mapping = 'Equity Closed' THEN 'Equity Closed' 
                ELSE [Scheme Name ] 
            END as [Scheme Name],
            CASE 
                WHEN CAST([Net Inflow (+ve)/Outflow (-ve)] as double) IS NULL THEN 0 
                ELSE CAST([Net Inflow (+ve)/Outflow (-ve)] as double) 
            END as Netflows,
            CASE 
                WHEN CAST([Net Assets Under Management] as double) IS NULL THEN 0 
                ELSE CAST([Net Assets Under Management] as double) 
            END as [Net Assets Under Management]
        FROM (
            SELECT
                CASE
                    WHEN [Scheme Name ] = 'Arbitrage Fund' THEN 'Arbitrage'
                    WHEN [Scheme Name ] = 'Banking and PSU Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Corporate Bond Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Credit Risk Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Dynamic Bond Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Fixed Term Plan' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Floater Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Gilt Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Gilt Fund with 10 year constant duration' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Long Duration Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Low Duration Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Medium Duration Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Medium to Long Duration Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Money Market Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Short Duration Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Ultra Short Duration Fund' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Income/Debt Oriented Schemes' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Other Debt Scheme' THEN 'Debt'
                    WHEN [Scheme Name ] = 'Capital Protection Oriented Schemes' THEN 'Dual Advantage/CPO'
                    WHEN [Scheme Name ] = 'Dividend Yield Fund' THEN 'Equity'
                    WHEN ([Scheme Name ] = 'ELSS' AND [Sr ] = 'i') THEN 'Equity Closed'
                    WHEN [Scheme Name ] = 'ELSS' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Flexi Cap Fund' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Focused Fund' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Large & Mid Cap Fund' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Large Cap Fund' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Mid Cap Fund' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Multi Cap Fund' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Sectoral/Thematic Funds' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Small Cap Fund' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Value Fund/Contra Fund' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Other Equity Schemes' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Growth/Equity Oriented Schemes' THEN 'Equity'
                    WHEN [Scheme Name ] = 'Other ETFs' THEN 'ETF/Index'
                    WHEN [Scheme Name ] = 'Index Funds' THEN 'ETF/Index'
                    WHEN [Scheme Name ] = 'Fund of funds investing overseas' THEN 'Fund of funds investing overseas'
                    WHEN [Scheme Name ] = 'GOLD ETF' THEN 'Gold'
                    WHEN [Scheme Name ] = 'Balanced Hybrid Fund/Aggressive Hybrid Fund' THEN 'Hybrid'
                    WHEN [Scheme Name ] = 'Conservative Hybrid Fund' THEN 'Hybrid'
                    WHEN [Scheme Name ] = 'Dynamic Asset Allocation/Balanced Advantage Fund' THEN 'Hybrid'
                    WHEN [Scheme Name ] = 'Equity Savings Fund' THEN 'Hybrid'
                    WHEN [Scheme Name ] = 'Multi Asset Allocation Fund' THEN 'Hybrid'
                    WHEN [Scheme Name ] = 'Liquid Fund' THEN 'Liquid'
                    WHEN [Scheme Name ] = 'Overnight Fund' THEN 'Liquid'
                    WHEN [Scheme Name ] = 'Childrens Fund' THEN 'Solution Oriented'
                    WHEN [Scheme Name ] = 'Retirement Fund' THEN 'Solution Oriented'
                END as IC_Mapping, *
            FROM UM_Investment_IndustryNetFlows_RawData_IndustryNetFlows
            WHERE [As on Date] = '{end_date}'
        ) t1
        WHERE IC_Mapping IS NOT NULL
    """)
    
    # Step 9: Delete existing MTD records for the end date
    spark.sql(f"""
        DELETE FROM Fact_MFIC_Sebi_Category_NetSales 
        WHERE Logic_Type = 'MTD' AND EndDate = '{end_date}'
    """)
    
    # Step 10: Insert final results into fact table
    spark.sql(f"""
        INSERT INTO Fact_MFIC_Sebi_Category_NetSales
        SELECT 
            '{start_date_mtd}' as StartDate,
            a.SimpleDate as EndDate,
            'MTD' as Logic_Type,
            a.Sebi_Category,
            a.IC_Mapping,
            NULL as EndOfPrev_Year_AUM,
            SUM(EndOfPrevMonth_AUM) as EndOfPrev_Month_AUM,
            SUM(NETSALES_AMOUNT) as NetSales_Amount,
            SUM(EndOfMonth_AUM) as EndOfMonth_AUM,
            SUM(Mark_to_Market) as Mark_to_Market,
            SUM(Mark_to_Market) / SUM(EndOfPrevMonth_AUM) as [MTM%],
            b.Netflows as [Industry NetFlows],
            b.[Net Assets Under Management] as [Industry AUM],
            NULL as [EndOf PrevYear Industry AUM]
        FROM Final_MTD a
        LEFT JOIN Industry_NetFlows b ON a.SimpleDate = b.[As on Date]
            AND CASE
                WHEN a.Sebi_Category = 'Dynamic Asset Allocation/Balanced Advantage' THEN 'Dynamic Asset Allocation/Balanced Advantage Fund'
                WHEN a.Sebi_Category = 'Multi Asset Allocation' THEN 'Multi Asset Allocation Fund'
                WHEN a.Sebi_Category = 'GOLD ETFs' THEN 'GOLD ETF'
                WHEN a.Sebi_Category = 'ELSS(C)' THEN 'Equity Closed'
                ELSE a.Sebi_Category 
            END = b.[Scheme Name]
        WHERE a.IC_Mapping IS NOT NULL
        GROUP BY SimpleDate, Sebi_Category, a.IC_Mapping, b.Netflows, b.[Net Assets Under Management]
    """)

if __name__ == "__main__":
    dw_fact_mfic_sebi_category_netsales_mtd_query()
    spark.stop()