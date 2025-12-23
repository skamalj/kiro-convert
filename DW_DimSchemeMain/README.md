# DW_DimSchemeMain

## Overview
Creates and maintains the main scheme master dimension table by merging active scheme data and enriching it with asset class, scheme type, and categorization information from related dimension tables.

## Processing Flow
1. Create source dataset combining default 'Not Assign' record with active scheme data
2. Perform MERGE operation to update existing records and insert new main schemes
3. Update asset class information from DimScheme for equity direct plans
4. Update scheme type and SEBI scheme class using ranked selection from DimScheme
5. Apply specific updates for scheme 801 (asset type holding report requirements)
6. Update category information from scheme flows AUM staging data
7. Update finance asset class from TER & Brokerage data for profitability reporting

## Tables

### Input Tables
- **stg_mf_Activescheme** - Staging table containing active scheme master data (codes, names, benchmarks, fund types, dates)
- **DimScheme** - Dimension table providing asset class, scheme type, and SEBI classification data
- **stg_mf_SchemeFlowsAUM** - Staging table containing scheme category information for flows and AUM reporting
- **UM_Finanace_TER&Brokerage** - Reference table containing finance asset class mappings for profitability analysis

### Output Tables
- **DimSchemeMain** - **Modified** - Main scheme dimension table containing consolidated scheme master information with enriched attributes

## Notes
- Uses CTE with ROW_NUMBER for scheme type selection when multiple types exist
- Includes hardcoded update for scheme 801 to handle specific reporting requirements
- Finance asset class update uses latest uploaded TER & Brokerage data based on UploadedOn timestamp
- Default 'Not Assign' record ensures dimension completeness for unmapped schemes