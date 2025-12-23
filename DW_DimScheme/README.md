# DW_DimScheme

## Overview
Maintains the DimScheme dimension table by merging scheme master data from multiple staging sources. The job creates a comprehensive scheme dimension with classification attributes, asset classes, and scheme types for mutual fund schemes.

## Processing Flow
1. Create source dataset combining default 'NA' record with staging scheme data
2. Join staging scheme setup with scheme main, scheme master, and SHA scheme setup tables
3. Apply business logic for asset class categorization and scheme type mapping
4. Perform MERGE operation to update existing records and insert new ones
5. Apply specific Type corrections for individual scheme SKIDs based on business rules
6. Update ShortName and SEBI categorization from unique scheme name reference

## Tables

### Input Tables
- **stg_SPXSCHEME_SETUP** - Staging table containing primary scheme setup data (scheme codes, names, asset classes, dates)
- **DimSchemeMain** - Dimension table providing main scheme SKID mappings
- **stg_SchemeMaster** - Staging table with scheme type classifications and mappings
- **stg_sha_SCHEME_SETUP** - Staging table containing SEBI scheme class information
- **DimUnique_schemecus_Name** - Reference table for scheme name standardization and SEBI categorization

### Output Tables
- **DimScheme** - **Modified** - Core scheme dimension table containing comprehensive scheme attributes including codes, names, asset classes, types, and classifications

## Notes
- Includes hardcoded Type corrections for specific scheme SKIDs to handle business exceptions
- Uses complex CASE logic for scheme type categorization (TYPE_SMS, TYPE_NEW, TYPE_SMS_Finance)
- Handles ETF and FOF scheme types with special classification rules
- Default 'NA' record ensures dimension completeness for unknown schemes