# SQL to Spark Conversion Workflow

## Goal
Convert SQL stored procedures into Spark code with complete 4-phase execution:

### Phase 1: Artifact Generation
Generate three artifacts in `converted/[procedure_name]/` folders:
1. **`converted_spark_code.py`** – SparkSQL-first implementation
2. **`lineage.json`** – OpenLineage format for Marquez
3. **`README.md`** – Functional description

### Phase 2: Lineage Integration  
Submit lineage to Marquez for visualization

### Phase 3: Table Creation
Create all input tables in Snowflake with sample data

### Phase 4: File Staging
Upload Spark files to Snowflake stage  

## Implementation Rules

### SparkSQL-First Approach
- Use `spark.sql()` for all transformations and data operations
- Convert SQL MERGE, UPDATE, INSERT statements directly to SparkSQL
- Use PySpark DataFrame APIs only when SparkSQL cannot express the logic

### Complete Code Conversion
- Convert ALL business logic from original SQL - no truncation
- Every UPDATE, INSERT, MERGE operation must have Spark equivalent
- Maintain exact functional equivalence with original procedure

## Lineage Rules

### Input Tables
- Appear in FROM/JOIN clauses
- Not created within the procedure

### Output Tables  
- **Created**: via CREATE TABLE, SELECT INTO
- **Modified**: via INSERT, UPDATE, MERGE

### Exclusions
- CTEs, variables, system tables excluded

## Artifact Requirements

### converted_spark_code.py
- SparkSession initialization
- SparkSQL using temp views, CTEs, MERGE operations
- Complete conversion of all original SQL operations
- Production-ready with clear comments

### lineage.json
- OpenLineage format for Marquez integration
- Table-level lineage with input/output relationships
- Schema definitions for all tables
- Use namespace: "SBIFMPBI_DW" (or user-specified)

### README.md
- Overview of job functionality
- Processing flow steps
- Input/Output table classifications
- Technical notes and assumptions

## Execution Workflow

1. **Analyze** SQL procedure for tables and transformations
2. **Convert** all operations to equivalent Spark code
3. **Generate** three artifacts in proper folder structure
4. **Submit** lineage to Marquez for visualization
5. **Create** all input tables in Snowflake with sample data
6. **Upload** Spark files to Snowflake stage
7. **Verify** end-to-end integration and cleanup

## Command Reference

**IMPORTANT**: Before troubleshooting any issues or asking for help with commands, always check `command.md` first. This file contains all the PowerShell commands organized by phase with templates, prerequisites, and troubleshooting guidance. Use `command.md` as your primary reference for:

- Phase 2: Lineage submission to Marquez
- Phase 3: Snowflake table creation via Airflow
- Phase 4: File staging with Snow CLI
- Status checking and verification commands
- Common troubleshooting solutions

Only escalate issues after consulting the command reference documentation.

## Success Criteria
- Complete artifact generation with no truncated logic
- Successful lineage submission to Marquez (201 response)
- All input tables created in Snowflake
- Spark files uploaded and verified in stage
- Data flow visible in Marquez UI
- Ready for Snowpark execution