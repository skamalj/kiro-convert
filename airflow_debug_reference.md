# Airflow DAG Debug Reference

## Overview
This document contains PowerShell commands for debugging and verifying Airflow DAG executions, specifically for the `run_dynamic_sql_snowflake` DAG used in the stored procedure conversion process.

## Prerequisites
- Airflow running on localhost:8080
- `AIRFLOW_TOKEN` environment variable set with valid bearer token
- Snowflake connection configured in Airflow with default warehouse

## Common Debug Commands

### 1. Check Recent DAG Runs Status
```powershell
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns?limit=10&order_by=-start_date" -Method GET -Headers $headers -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
$json.dag_runs | Select-Object dag_run_id, state, start_date, end_date | Format-Table -AutoSize
```

### 2. Check DAG Runs from Specific Time
```powershell
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns?limit=20&order_by=-start_date" -Method GET -Headers $headers -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
$json.dag_runs | Where-Object {$_.start_date -gt "2026-01-03T10:00:00Z"} | Select-Object dag_run_id, state, start_date, end_date | Format-Table -AutoSize
```

### 3. Check Specific DAG Run Details
```powershell
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$dagRunId = "manual__2026-01-03T15:32:49+05:30"  # Replace with actual DAG run ID
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns/$dagRunId" -Method GET -Headers $headers -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
Write-Output "State: $($json.state)"
Write-Output "Start: $($json.start_date)"
Write-Output "End: $($json.end_date)"
```

### 4. Check Task Instances for Failed DAG Run
```powershell
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$dagRunId = "manual__2026-01-03T15:32:49+05:30"  # Replace with actual DAG run ID
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns/$dagRunId/taskInstances" -Method GET -Headers $headers -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
$json.task_instances | Select-Object task_id, state, start_date, end_date | Format-Table -AutoSize
```

### 5. Test Simple Query (Connection Test)
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "SELECT CURRENT_TIMESTAMP();"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
Write-Output "Testing simple query..."
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
Write-Output "DAG Run ID: $($json.dag_run_id)"
```

### 6. Check Test Query Status
```powershell
Start-Sleep -Seconds 10
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$dagRunId = "manual__2026-01-03T15:51:18+05:30"  # Replace with actual DAG run ID
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns/$dagRunId" -Method GET -Headers $headers -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
Write-Output "Test Query State: $($json.state)"
```

## Common Issues and Solutions

### Issue 1: Schema Does Not Exist
**Symptoms**: All table creation DAG runs fail
**Solution**: Create the schema first
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "CREATE SCHEMA IF NOT EXISTS [SCHEMANAME];"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
$json = $response.Content | ConvertFrom-Json
Write-Output "Schema Creation DAG Run ID: $($json.dag_run_id)"
```

### Issue 2: Authentication Errors
**Symptoms**: 401 Unauthorized responses
**Solution**: Verify AIRFLOW_TOKEN environment variable
```powershell
# Check if token is set
if ($env:AIRFLOW_TOKEN) {
    Write-Output "AIRFLOW_TOKEN is set"
} else {
    Write-Output "AIRFLOW_TOKEN is not set - please configure it"
}
```

### Issue 3: Connection Refused
**Symptoms**: Connection errors to localhost:8080
**Solution**: Verify Airflow is running
```powershell
# Test basic connectivity
try {
    $response = Invoke-WebRequest -Uri "http://localhost:8080/health" -Method GET -UseBasicParsing
    Write-Output "Airflow is running: $($response.StatusCode)"
} catch {
    Write-Output "Airflow is not accessible: $($_.Exception.Message)"
}
```

## Sample Table Creation Commands

### Create Schema
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "CREATE SCHEMA IF NOT EXISTS [SCHEMANAME];"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### Create Sample Table
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "CREATE OR REPLACE TABLE [SCHEMANAME].stg_mf_Activescheme (SCHEME_CODE STRING, SCHEME_NAME STRING, SHORTCODE STRING, BENCHMARKID STRING, FUND_TYPE STRING, START_DATE DATE, END_DATE DATE);"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### Insert Sample Data
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "INSERT INTO [SCHEMANAME].stg_mf_Activescheme VALUES ('001', '[COMPANY] Bluechip Fund', '[COMPANY]', 'NIFTY50', 'EQUITY', '2020-01-01', '2030-12-31'), ('002', '[COMPANY] Debt Fund', '[COMPANY]', 'CRISIL', 'DEBT', '2020-01-01', '2030-12-31');"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### Verify Data
```powershell
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "SELECT COUNT(*) as record_count FROM [SCHEMANAME].stg_mf_Activescheme;"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
$response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

## Batch Status Check
```powershell
# Check multiple DAG runs at once
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$runs = @("dag_run_id_1", "dag_run_id_2", "dag_run_id_3")  # Replace with actual IDs
foreach($run in $runs) {
    try {
        $response = Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns/$run" -Method GET -Headers $headers -UseBasicParsing
        $json = $response.Content | ConvertFrom-Json
        Write-Output "✅ $run : $($json.state)"
    } catch {
        Write-Output "❌ $run : Error checking status"
    }
}
```

## DAG Run States
- **queued**: DAG run is waiting to be executed
- **running**: DAG run is currently executing  
- **success**: DAG run completed successfully
- **failed**: DAG run failed during execution

## File Staging Cleanup

### Remove Temporary Files (CRITICAL)
After successful file staging, always clean up temporary files:
```powershell
# Remove all temporary renamed Spark files from root directory
Remove-Item "*_converted_spark_code.py" -Force

# Verify cleanup
dir *_converted_spark_code.py  # Should return no results
```

**Why This Matters**:
- Prevents workspace clutter
- Avoids confusion between original and temporary files
- Maintains clean project structure
- Prevents accidental commits of temporary files

## Notes
- DAG runs are asynchronous - use status commands to monitor execution
- Each DAG run gets a unique ID based on timestamp for tracking
- Failed runs can be investigated using the debug commands above
- Always verify schema exists before creating tables
- Use simple connection tests to verify Airflow and Snowflake connectivity