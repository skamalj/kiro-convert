# DW_FactProcessedTrxns

## Overview
Processes mutual fund transaction data from staging tables into the fact table with comprehensive business logic for digital classification, sales/redemption categorization, and channel attribution. Performs daily incremental loads with a rolling 2-month window.

## Processing Flow
1. Calculate date range (2 months back from current month end to current date)
2. Delete existing fact data for the processing date range to ensure clean reload
3. Process transactions day by day with two parallel data streams:
   - Transactions with RM sales partition data (employee allocation)
   - Transactions without RM partition but with branch view mapping
4. Apply complex business rules for digital amount classification
5. Calculate gross sales and redemption amounts based on transaction types
6. Determine data source classification (online vs offline channels)
7. Apply segment, channel, and tax status mappings

## Tables

### Input Tables
- **stg_SPXPROCESSED_TRXNS** - Primary staging table containing processed transaction records
- **DimChannelMrktg** - Marketing channel dimension for channel classification
- **DimBroker** - Broker master dimension for broker and AMFI registration mapping
- **stg_RMSalesPartition** - RM sales partition data for employee allocation and percentage sharing
- **DimLocationBranchMaster** - Branch location master for geographic attribution
- **stg_BranchView** - Branch view staging data for city-based location mapping
- **DimDate** - Date dimension for transaction and process date keys
- **DimTRXNType** - Transaction type dimension for debit/credit classification
- **DimSourceMrktg** - Source marketing dimension for digital/non-digital business classification
- **DimScheme** - Scheme dimension for asset class and scheme type information
- **stg_SPXCUSTOMER_MASTER** - Customer master staging data for investor type mapping
- **stg_SPXTAX_STATUS** - Tax status staging data for segment classification
- **DimTaxStatus** - Tax status dimension for tax classification
- **DimTopBottom** - Top/bottom classification dimension for territorial mapping
- **DimChannelMrktgRIA** - RIA channel marketing dimension for RIA channel attribution

### Output Tables
- **FactProcessedTrxns** - **Modified** - Core transaction fact table containing processed mutual fund transactions with business metrics and dimensional keys

## Notes
- Uses complex CASE logic for digital amount classification based on source systems and application numbers
- Implements dual data streams to handle transactions with and without RM partition data
- Applies percentage sharing logic for employee allocation in sales scenarios
- Includes SBI Wealth channel classification based on digital/non-digital indicators
- Processes data incrementally with daily loops to manage large transaction volumes
- Handles both equity and debt fund types with specific digital classification rules