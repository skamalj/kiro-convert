# DW_DimTRXNType

## Overview
Maintains the DimTRXNType dimension table by merging transaction type master data from staging sources. The job creates a comprehensive transaction type dimension with debit/credit flags and data classification for mutual fund transactions.

## Processing Flow
1. Create source dataset combining default 'Unknown' record with staging transaction type data
2. Apply business logic to classify transaction types into SIP, Lumpsum, Redemption, or OTHER categories
3. Perform MERGE operation to update existing records and insert new transaction types

## Tables

### Input Tables
- **stg_SPXTRANSACTION_TYPES** - Staging table containing transaction type master data with codes, descriptions, debit/credit flags, and face value indicators

### Output Tables
- **DimTRXNType** - **Modified** - Transaction type dimension table containing transaction codes, descriptions, debit/credit classifications, and data flags for transaction categorization

## Notes
- Includes default 'Unknown' record to handle unclassified transaction types
- Uses complex CASE logic to classify transactions based on TRXNDBCR and transaction code patterns
- Special handling for TIX (mapped to TI) and TOX (mapped to TO) transaction codes
- SIP transactions identified by '%SIP%' pattern in transaction code
- DataFlag categorizes transactions as SIP, Lumpsum, Redemption, or OTHER for reporting purposes