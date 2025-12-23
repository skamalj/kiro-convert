# SP_FactDailyAUM_21

## Overview
Copies daily AUM (Assets Under Management) data from the main FactDailyAUM table to FactDailyAUM_20 archive table for the specific period of March 2021, processing data by date and channel combinations.

## Processing Flow
1. Set fixed date range for March 2021 (2021-03-01 to 2021-03-31)
2. Iterate through each day in the date range
3. For each date, process all channel SKIDs from 0 to 12
4. Copy all matching records from source to target table
5. Continue until all dates and channels are processed

## Tables

### Input Tables
- **FactDailyAUM** - Main daily AUM fact table containing current AUM data with date, channel, scheme, and amount information
- **DimDate** - Date dimension table used for date key lookup and filtering

### Output Tables
- **FactDailyAUM_20** - **Modified** - Archive AUM fact table receiving historical data for March 2021 period

## Notes
- Processes exactly 31 days (March 2021) with 13 channel combinations per day
- Uses nested loops to ensure complete coverage of date-channel combinations
- Performs direct INSERT operations without data transformation
- Designed for historical data archival and backup purposes
- Channel range is hardcoded from 0 to 12 based on business channel structure