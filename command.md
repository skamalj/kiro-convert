# SQL to Spark Conversion - PowerShell Commands

This document provides the PowerShell commands for executing the 4-phase SQL to Spark conversion workflow.

## Phase 1: Artifact Generation
*Handled automatically by Kiro - generates converted_spark_code.py, lineage.json, and README.md*

## Phase 2: Lineage Integration

### Submit Lineage to Marquez
```powershell
$headers = @{"Content-Type" = "application/json"}
$body = Get-Content "converted/[procedure_name]/lineage.json" -Raw
Invoke-WebRequest -Uri "http://localhost:3000/api/v1/lineage" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

**Expected Response**: Status Code 201 Created

## Phase 3: Table Creation

### Create Schema
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "CREATE SCHEMA IF NOT EXISTS [NAMESPACE];"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### Create Tables
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "CREATE OR REPLACE TABLE [NAMESPACE].[TABLE_NAME] ([COLUMN_DEFINITIONS]);"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### Insert Sample Data
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "INSERT INTO [NAMESPACE].[TABLE_NAME] VALUES ([SAMPLE_DATA]);"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### Check DAG Status
```powershell
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns?limit=10&order_by=-start_date" -Method GET -Headers $headers -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
$json.dag_runs | Select-Object dag_run_id, state, start_date, end_date | Format-Table -AutoSize
```

## Phase 4: File Staging

### Prerequisites
```powershell
conda activate snowflake
```

### Upload Spark Files to Snowflake Stage
```powershell
# Step 1: Create local copy with unique name
Copy-Item "converted\[procedure_name]\converted_spark_code.py" "[procedure_name]_converted_spark_code.py"

# Step 2: Upload to stage
snow stage copy "[procedure_name]_converted_spark_code.py" "@sparkstage/v1/"

# Step 3: Clean up temporary file
Remove-Item "[procedure_name]_converted_spark_code.py" -Force
```

### Verify Upload
```powershell
snow stage list-files "@sparkstage/v1/"
```

### Clean Up Workspace
```powershell
# Remove any remaining temporary files
Remove-Item "*_converted_spark_code.py" -Force
```

## Prerequisites

- **Marquez**: Running on localhost:3000
- **Airflow**: Running on localhost:8080 with `AIRFLOW_TOKEN` environment variable set
- **Snow CLI**: Authenticated and configured
- **Snowflake**: Connection configured in Airflow with default warehouse

## Success Indicators

- **Phase 2**: HTTP 201 Created response from Marquez
- **Phase 3**: All DAG runs show "success" state
- **Phase 4**: Files visible in `snow stage list-files` output

## Troubleshooting

### Common Issues
- **Marquez 401**: Check if Marquez is running on port 3000
- **Airflow 401**: Verify `AIRFLOW_TOKEN` environment variable
- **Snow CLI not found**: Activate snowflake conda environment
- **DAG failures**: Check Airflow logs for SQL syntax errors

### Status Verification
```powershell
# Check specific DAG run
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$dagRunId = "[DAG_RUN_ID]"
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns/$dagRunId" -Method GET -Headers $headers -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
Write-Output "State: $($json.state)"
```