# DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query

## Overview
Calculates month-to-date (MTD) net sales, AUM, and mark-to-market analytics by SEBI category for Mutual Fund Investment Committee (MF IC) reporting. The job processes transaction flows, AUM data, and industry benchmarks to produce comprehensive fund performance metrics.

## Processing Flow
1. Set date variables for MTD calculation (start of month to end of previous month)
2. Extract redemption transactions (TRXNDBCR: R, SO, TO) from processed transactions
3. Extract gross sales transactions (TRXNDBCR: P, SI, TI) from processed transactions
4. Aggregate redemptions and gross sales by SEBI category with IC mapping logic
5. Calculate net sales amounts (gross sales minus redemptions)
6. Retrieve previous month-end AUM data from daily AUM facts
7. Retrieve current month-end AUM data from daily AUM facts
8. Calculate mark-to-market adjustments (current AUM - net sales - previous AUM)
9. Map industry net flows data from external source with category alignment
10. Delete existing MTD records for the processing date
11. Insert final aggregated results with industry benchmarks into fact table

## Tables

### Input Tables
- **FactProcessedTrxns** - Fact table containing processed mutual fund transactions with gross sales and redemption amounts
- **DimScheme** - Dimension table providing scheme details, SEBI categories, and closure dates
- **DimDate** - Date dimension for transaction date lookups and filtering
- **DimTRXNType** - Transaction type dimension for filtering redemptions vs sales transactions
- **DimSchemeMain** - Main scheme dimension providing scheme code mappings and hierarchies
- **FactDailyAUM_21** - Daily AUM fact table containing end-of-day asset values by scheme
- **UM_Investment_IndustryNetFlows_RawData_IndustryNetFlows** - External industry benchmark data for net flows and AUM comparisons

### Output Tables
- **Fact_MFIC_Sebi_Category_NetSales** - **Modified** - Fact table storing MTD net sales analytics by SEBI category with industry benchmarks and mark-to-market calculations

## Notes
- Uses complex SEBI category to IC mapping logic for consistent reporting classifications
- Handles Index Funds consolidation (combines Index Funds - Debt and Index Funds - Equity into single Index Funds category)
- Excludes Fund of Fund - Domestic category from calculations
- Calculates mark-to-market as difference between current AUM, net sales, and previous month AUM
- Includes industry benchmark comparison with external net flows data
- Date logic defaults to previous month-end for MTD calculations
- Amounts are scaled to crores (divided by 1e7) for reporting purposes