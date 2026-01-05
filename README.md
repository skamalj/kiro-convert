# SQL to Spark Conversion Framework

A comprehensive 4-phase workflow framework for converting SQL stored procedures to Spark code with complete data lineage tracking, Marquez visualization, and end-to-end automation.

## Overview

This repository provides a structured framework and methodology for converting SQL stored procedures into production-ready PySpark code while maintaining complete data lineage tracking through OpenLineage and Marquez integration. The framework ensures logical fidelity, provides comprehensive documentation, and sets up end-to-end testing infrastructure.

## Key Features

- **SparkSQL-First Approach**: Minimal PySpark DataFrame APIs, maximum SQL compatibility
- **Complete Data Lineage**: OpenLineage integration with Marquez visualization
- **Production Ready**: Error handling, logging, and Spark session management
- **End-to-End Automation**: From SQL analysis to Snowflake staging
- **Namespace Management**: Configurable database/schema targeting
- **Clean Workspace**: Automated cleanup and organization

## 4-Phase Workflow

### Phase 1: Artifact Generation
For each SQL stored procedure, generate 3 artifacts:
- `converted_spark_code.py` - Production-ready PySpark implementation
- `lineage.json` - OpenLineage data with complete table relationships
- `README.md` - Technical documentation and processing flow

### Phase 2: Lineage Integration
Submit lineage data to Marquez for visualization:
- HTTP POST to Marquez API (localhost:3000)
- Complete data flow visualization
- Job and dataset relationship tracking

### Phase 3: Table Creation
Create input tables in Snowflake using Airflow DAG:
- Schema creation with configurable namespace
- Table creation with proper schemas
- Sample data insertion for testing
- DAG execution monitoring and verification

### Phase 4: File Staging
Upload Spark files to Snowflake stage:
- Snow CLI file staging operations
- Verification of successful uploads
- Cleanup of temporary files

## Repository Structure

```
├── README.md                           # This file - main documentation
├── prompt.md                          # Detailed conversion instructions
├── command.md                         # PowerShell command reference
├── airflow_debug_reference.md         # Airflow troubleshooting guide
├── workflow_diagram.txt               # ASCII workflow diagram
└── converted/                         # Generated Spark artifacts
    └── [procedure_name]/              # Created during conversion process
        ├── converted_spark_code.py    # Production-ready PySpark code
        ├── lineage.json              # OpenLineage data
        └── README.md                 # Procedure documentation

Note: Original SQL files are provided by users and not included in repository
```

## Prerequisites

### Software Requirements
- **PySpark 3.5.0+** - For Spark code execution
- **Marquez** - Running on localhost:3000 for lineage visualization
- **Airflow** - Running on localhost:8080 for orchestration
- **Snowflake** - Data warehouse with configured connection
- **Snow CLI** - For file staging operations
- **PowerShell** - For automation commands

### Environment Setup
- `AIRFLOW_TOKEN` environment variable set with valid bearer token
- Snowflake connection configured in Airflow with default warehouse
- Snow CLI authenticated and configured
- Snowflake conda environment activated (for staging operations)

## Quick Start

### 1. Phase 1: Generate Artifacts
The conversion process creates 3 artifacts for each stored procedure in the `converted/[procedure_name]/` folder structure.

### 2. Phase 2: Submit Lineage to Marquez
```powershell
$headers = @{"Content-Type" = "application/json"}
$body = Get-Content "converted/[procedure_name]/lineage.json" -Raw
Invoke-WebRequest -Uri "http://localhost:3000/api/v1/lineage" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### 3. Phase 3: Create Tables in Snowflake
```powershell
# Create schema first
$NOW = Get-Date -Format "yyyy-MM-ddTHH:mm:sszzz"
$headers = @{"Authorization" = "Bearer $env:AIRFLOW_TOKEN"; "Content-Type" = "application/json"}
$sql = "CREATE SCHEMA IF NOT EXISTS [your_namespace];"
$body = @{logical_date = $NOW; conf = @{sql = $sql}} | ConvertTo-Json -Depth 3
Invoke-WebRequest -Uri "http://localhost:8080/api/v2/dags/run_dynamic_sql_snowflake/dagRuns" -Method POST -Headers $headers -Body $body -UseBasicParsing
```

### 4. Phase 4: Stage Files to Snowflake
```powershell
# Copy and upload files
Copy-Item "converted\[procedure_name]\converted_spark_code.py" "[procedure_name]_converted_spark_code.py"
snow stage copy "[procedure_name]_converted_spark_code.py" "@sparkstage/v1/"

# Clean up temporary files
Remove-Item "*_converted_spark_code.py" -Force
```

## Usage

To use this framework for converting your SQL stored procedures:

1. Place your SQL stored procedures in the `original/` folder
2. Ask Kiro to read the `prompt.md`, `command.md`, and `airflow_debug_reference.md` files
3. Ask Kiro to process the code in the `original/` folder

**That's it!** Kiro will handle the complete 4-phase conversion process and generate all necessary artifacts, lineage data, and staging operations automatically.