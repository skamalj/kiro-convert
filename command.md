# Marquez Lineage Commands

## Sending OpenLineage Data to Marquez

### PowerShell Command (Windows)
```powershell
$headers = @{"Content-Type" = "application/json"}; $body = Get-Content "DW_DimScheme/lineage.json" -Raw; Invoke-WebRequest -Uri "http://localhost:3000/api/v1/lineage" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### Explanation

**Purpose**: Send OpenLineage JSON data to Marquez for data lineage visualization

**Command Breakdown**:
- `$headers = @{"Content-Type" = "application/json"}` - Sets HTTP headers for JSON content
- `$body = Get-Content "DW_DimScheme/lineage.json" -Raw` - Reads the entire lineage JSON file as raw text
- `Invoke-WebRequest` - PowerShell's HTTP client command
- `-Uri "http://localhost:3000/api/v1/lineage"` - Marquez OpenLineage API endpoint
- `-Method POST` - HTTP POST method required by OpenLineage API
- `-Headers $headers` - Applies the JSON content type header
- `-Body $body` - Sends the lineage JSON as request body
- `-UseBasicParsing` - Avoids script execution warnings and improves performance

**Expected Response**: 
- Status Code: 201 Created (successful lineage ingestion)
- Empty response body

**Prerequisites**:
- Marquez running on localhost:3000
- Valid OpenLineage JSON file in the specified path
- PowerShell execution environment

### Alternative Commands

**For multiple files** (send all lineage data):
```powershell
# Send all lineage files in sequence
Get-ChildItem -Path . -Recurse -Name "lineage.json" | ForEach-Object {
    $headers = @{"Content-Type" = "application/json"}
    $body = Get-Content $_ -Raw
    Invoke-WebRequest -Uri "http://localhost:3000/api/v1/lineage" -Method POST -Headers $headers -Body $body -UseBasicParsing
    Write-Host "Sent lineage for: $_"
}
```

**Using curl** (if available):
```bash
curl -X POST http://localhost:3000/api/v1/lineage -H "Content-Type: application/json" --data-binary "@DW_DimScheme/lineage.json"
```

### Troubleshooting

**Common Issues**:
1. **Connection refused**: Ensure Marquez is running on port 3000
2. **Invalid JSON**: Validate lineage.json format
3. **Permission errors**: Run PowerShell as administrator if needed

**Verification**:
- Check Marquez UI at http://localhost:3000
- Look for jobs and datasets in the lineage graph
- Verify job runs and dataset schemas are populated

### Notes
- Each lineage.json file represents one job execution event
- Marquez automatically creates jobs, datasets, and relationships from the OpenLineage data
- The same command works for all converted stored procedures - just change the file path
- Lineage data includes input/output tables, schemas, and job metadata for complete data flow visualization

## Snowflake Stage Upload Commands

### Uploading Converted Spark Files to Snowflake Stage

**Prerequisites**:
- Activate snowflake conda environment: `conda activate snowflake`
- Snow CLI must be authenticated and configured

**Important Note**: Snow CLI `copy` command cannot rename files during upload. To upload with different names, you must first create local copies with the desired names.

**Correct Upload Process**:
```powershell
# Step 1: Create local copies with unique names
Copy-Item "DW_DimScheme\converted_spark_code.py" "DW_DimScheme_converted_spark_code.py"
Copy-Item "DW_DimSchemeMain\converted_spark_code.py" "DW_DimSchemeMain_converted_spark_code.py"
Copy-Item "DW_DimTRXNType\converted_spark_code.py" "DW_DimTRXNType_converted_spark_code.py"
Copy-Item "DW_FactProcessedTrxns\converted_spark_code.py" "DW_FactProcessedTrxns_converted_spark_code.py"
Copy-Item "DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query\converted_spark_code.py" "DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query_converted_spark_code.py"
Copy-Item "SP_FactDailyAUM_21\converted_spark_code.py" "SP_FactDailyAUM_21_converted_spark_code.py"

# Step 2: Upload the renamed files to stage
snow stage copy "DW_DimScheme_converted_spark_code.py" "@sparkstage/v1/"
snow stage copy "DW_DimSchemeMain_converted_spark_code.py" "@sparkstage/v1/"
snow stage copy "DW_DimTRXNType_converted_spark_code.py" "@sparkstage/v1/"
snow stage copy "DW_FactProcessedTrxns_converted_spark_code.py" "@sparkstage/v1/"
snow stage copy "DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query_converted_spark_code.py" "@sparkstage/v1/"
snow stage copy "SP_FactDailyAUM_21_converted_spark_code.py" "@sparkstage/v1/"

# Step 3: Clean up local temporary files
Remove-Item "DW_DimScheme_converted_spark_code.py", "DW_DimSchemeMain_converted_spark_code.py", "DW_DimTRXNType_converted_spark_code.py", "DW_FactProcessedTrxns_converted_spark_code.py", "DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query_converted_spark_code.py", "SP_FactDailyAUM_21_converted_spark_code.py"
```

**Verification Commands**:
```powershell
# List all files in the stage
snow stage list-files "@sparkstage/v1/"

# Check stage details
snow stage describe sparkstage
```

**Upload Results**:
- ✅ DW_DimScheme_converted_spark_code.py (13,072 bytes)
- ✅ DW_DimSchemeMain_converted_spark_code.py (4,528 bytes)  
- ✅ DW_DimTRXNType_converted_spark_code.py (2,688 bytes)
- ✅ DW_FactProcessedTrxns_converted_spark_code.py (12,240 bytes)
- ✅ DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query_converted_spark_code.py (24,512 bytes)
- ✅ SP_FactDailyAUM_21_converted_spark_code.py (1,728 bytes)

**Notes**:
- Files are uploaded to `@sparkstage/v1/` path in Snowflake
- Snow CLI cannot rename files during upload - must create local copies first
- Each file maintains its unique name based on the original procedure name
- All files show "UPLOADED" status indicating successful transfer
- Files are now available for Snowpark execution or further processing

**Common Mistake to Avoid**:
- ❌ `snow stage copy "file.py" "@stage/newname.py"` creates a directory named "newname.py" containing "file.py"
- ✅ Create local copy with desired name first, then upload to stage directory

### Cleaning Up Snowflake Stage

**Remove unnecessary files from stage**:
```powershell
# List files to identify what needs to be removed
snow stage list-files "@sparkstage/v1/"

# Remove incorrectly uploaded directory structures
snow stage remove "@sparkstage" "v1/DW_DimSchemeMain_converted_spark_code.py/converted_spark_code.py"
snow stage remove "@sparkstage" "v1/DW_DimScheme_converted_spark_code.py/converted_spark_code.py"
snow stage remove "@sparkstage" "v1/DW_DimTRXNType_converted_spark_code.py/converted_spark_code.py"
snow stage remove "@sparkstage" "v1/DW_FactProcessedTrxns_converted_spark_code.py/converted_spark_code.py"
snow stage remove "@sparkstage" "v1/DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query_converted_spark_code.py/converted_spark_code.py"
snow stage remove "@sparkstage" "v1/SP_FactDailyAUM_21_converted_spark_code.py/converted_spark_code.py"
snow stage remove "@sparkstage" "v1/converted_spark_code.py"

# Verify cleanup
snow stage list-files "@sparkstage/v1/"
```

**Final Clean Stage Contents**:
- ✅ `sparkstage/v1/DW_DimSchemeMain_converted_spark_code.py` (4,528 bytes)
- ✅ `sparkstage/v1/DW_DimScheme_converted_spark_code.py` (13,072 bytes)
- ✅ `sparkstage/v1/DW_DimTRXNType_converted_spark_code.py` (2,688 bytes)
- ✅ `sparkstage/v1/DW_FactProcessedTrxns_converted_spark_code.py` (12,240 bytes)
- ✅ `sparkstage/v1/DW_Fact_MFIC_Sebi_Category_NetSales_MTD_Query_converted_spark_code.py` (24,512 bytes)
- ✅ `sparkstage/v1/SP_FactDailyAUM_21_converted_spark_code.py` (1,728 bytes)

**Notes**:
- `snow stage remove` syntax: `snow stage remove "@stage_name" "path/to/file"`
- Always verify with `snow stage list-files` after cleanup
- Keep only the direct files, remove directory structures created by incorrect uploads