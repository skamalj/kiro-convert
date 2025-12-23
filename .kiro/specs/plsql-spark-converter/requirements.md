# Requirements Document

## Introduction

The PL/SQL to Spark Code Converter is a Kiro extension that provides a context menu-driven interface for converting PL/SQL code to Spark with integrated Airflow DAG management. The system enables developers to right-click on SQL files and access six key operations: Convert, Metadata, Create/Compile (in target), Run (in target), Load Data, and Validate. The extension leverages Kiro's AI capabilities through intelligent prompts and utilizes MCP Airflow tools for pipeline orchestration and execution.

## Glossary

- **Kiro Extension**: The user interface component integrated into the Kiro IDE that provides context menu functionality for SQL file operations
- **Context Menu**: Right-click menu interface that appears when users interact with SQL files in the Kiro IDE, providing access to conversion and pipeline operations
- **Convert Action**: Context menu option that provides Kiro with a suitable prompt to convert PL/SQL code to Spark format and save to user-defined directory
- **Metadata Action**: Context menu option that provides Kiro with a suitable prompt to generate table schemas, dependencies, and data lineage information in user-defined directory
- **Create/Compile Action**: Context menu option that provides Kiro with a suitable prompt to utilize MCP Airflow tools for creating and compiling converted code in the target environment
- **Run Action**: Context menu option that provides Kiro with a suitable prompt to utilize MCP Airflow tools for executing Airflow DAGs in the target environment
- **Load Data Action**: Context menu option that provides Kiro with a suitable prompt to utilize MCP Airflow tools for triggering data loading based on metadata input/output table definitions
- **Validate Action**: Context menu option that provides Kiro with a suitable prompt to utilize MCP Airflow tools for performing data validation between source and target systems
- **Kiro Prompt**: Intelligent, structured prompt provided to Kiro for all operations - both AI-powered tasks (conversion, metadata) and MCP tool execution (pipeline operations)
- **MCP Airflow Tools**: Model Context Protocol tools that provide direct interface to Airflow DAGs for creation, compilation, execution, data loading, and validation operations
- **User-Defined Directory**: Directory path specified by the user where converted code and metadata will be stored, with intelligent defaults based on workspace structure
- **Target Environment**: The Airflow and Spark environment where DAGs will be deployed, compiled, and executed
- **Input/Output Tables**: Database tables identified from metadata analysis that define data flow and dependencies for pipeline operations
- **Meta Input/Output Tables**: Metadata-driven table definitions that inform data loading and validation processes

## Requirements

### Requirement 1

**User Story:** As a developer, I want to right-click on SQL files and access a context menu with six conversion and pipeline operations, so that I can easily initiate code conversion, metadata generation, and pipeline management workflows.

#### Acceptance Criteria

1. WHEN a user right-clicks on a SQL file in the Kiro IDE THEN the system SHALL display a context menu with Convert, Metadata, Create/Compile, Run, Load Data, and Validate options
2. WHEN the context menu is displayed THEN the system SHALL show clear labels and descriptions for each of the six operations
3. WHEN a context menu option is selected THEN the system SHALL initiate the corresponding workflow with appropriate user prompts for directory selection
4. WHEN multiple SQL files are selected THEN the system SHALL provide batch operation capabilities for all six menu options
5. WHERE the selected file is not a SQL file THEN the system SHALL not display the conversion and pipeline context menu options

### Requirement 2

**User Story:** As a developer, I want the Convert action to provide Kiro with a suitable prompt for code conversion, so that I can automatically convert PL/SQL code to Spark format and save it to my specified directory.

#### Acceptance Criteria

1. WHEN the Convert action is selected THEN the system SHALL prompt the user to specify a target directory for the converted code
2. WHEN the user specifies a target directory THEN the system SHALL generate an intelligent prompt for Kiro containing the source file path and target directory path
3. WHEN the conversion prompt is sent to Kiro THEN Kiro SHALL read the source file, perform PL/SQL to Spark conversion, and save the result to the specified directory
4. WHEN Kiro completes the conversion THEN the system SHALL display a success notification with the location of the converted file
5. WHERE conversion errors occur THEN the system SHALL display detailed error messages and allow the user to retry with different parameters

### Requirement 3

**User Story:** As a developer, I want the Metadata action to provide Kiro with a suitable prompt for metadata generation, so that I can extract table schemas, dependencies, and data lineage information to my specified directory.

#### Acceptance Criteria

1. WHEN the Metadata action is selected THEN the system SHALL prompt the user to specify a target directory for the metadata files
2. WHEN the user specifies a metadata directory THEN the system SHALL generate an intelligent prompt for Kiro containing the source file path and metadata directory path
3. WHEN the metadata prompt is sent to Kiro THEN Kiro SHALL analyze the SQL file and generate comprehensive metadata including table schemas, dependencies, and data lineage
4. WHEN Kiro completes metadata generation THEN the system SHALL save JSON files containing table definitions, relationships, and input/output table mappings to the specified directory
5. WHERE metadata extraction encounters complex dependencies THEN the system SHALL generate detailed dependency graphs and data flow documentation

### Requirement 4

**User Story:** As a data engineer, I want the Create/Compile action to provide Kiro with a suitable prompt to utilize MCP Airflow tools for code compilation in the target environment, so that I can deploy converted code and create executable DAGs.

#### Acceptance Criteria

1. WHEN the Create/Compile action is selected THEN the system SHALL generate an intelligent prompt for Kiro to utilize MCP Airflow tools for creating and compiling the converted code in the target environment
2. WHEN the prompt is sent to Kiro THEN Kiro SHALL use MCP Airflow tools to monitor the compilation progress and provide real-time status updates
3. WHEN compilation is successful THEN Kiro SHALL report successful deployment and provide details about the created DAG
4. WHEN compilation completes THEN Kiro SHALL display the DAG location and execution readiness status
5. WHERE compilation errors occur THEN Kiro SHALL capture detailed error logs and provide troubleshooting guidance

### Requirement 5

**User Story:** As a data engineer, I want the Run action to provide Kiro with a suitable prompt to utilize MCP Airflow tools for pipeline execution in the target environment, so that I can trigger data pipeline execution and monitor job progress.

#### Acceptance Criteria

1. WHEN the Run action is selected THEN the system SHALL generate an intelligent prompt for Kiro to utilize MCP Airflow tools for executing the corresponding Airflow DAG in the target environment
2. WHEN the prompt is sent to Kiro THEN Kiro SHALL use MCP Airflow tools to monitor job progress and provide real-time execution status updates
3. WHEN DAG execution is running THEN Kiro SHALL display task-level progress and execution logs
4. WHEN DAG execution completes THEN Kiro SHALL report success or failure status with comprehensive execution summaries
5. WHERE execution failures occur THEN Kiro SHALL capture detailed error logs and provide specific failure analysis and retry options

### Requirement 6

**User Story:** As a data engineer, I want the Load Data action to provide Kiro with a suitable prompt to utilize MCP Airflow tools for data loading based on metadata input/output tables, so that I can ensure source data is available in the target environment before pipeline execution.

#### Acceptance Criteria

1. WHEN the Load Data action is selected THEN the system SHALL generate an intelligent prompt for Kiro to utilize MCP Airflow tools for triggering data loading based on metadata-defined input/output tables
2. WHEN the prompt is sent to Kiro THEN Kiro SHALL use MCP Airflow tools to monitor the data transfer process and validate data integrity during loading
3. WHEN data loading is in progress THEN Kiro SHALL display transfer progress, row counts, and data validation status
4. WHEN data loading completes THEN Kiro SHALL report successful data availability with detailed transfer statistics
5. WHERE data loading fails THEN Kiro SHALL capture specific error details and provide data-level troubleshooting guidance

### Requirement 7

**User Story:** As a data quality analyst, I want the Validate action to provide Kiro with a suitable prompt to utilize MCP Airflow tools for data validation between source and target systems, so that I can ensure conversion accuracy and data consistency.

#### Acceptance Criteria

1. WHEN the Validate action is selected THEN the system SHALL generate an intelligent prompt for Kiro to utilize MCP Airflow tools for performing comprehensive data validation between source and target systems
2. WHEN the prompt is sent to Kiro THEN Kiro SHALL use MCP Airflow tools to monitor the validation process and capture detailed comparison results
3. WHEN validation is running THEN Kiro SHALL display progress for row count comparisons, data type validations, and content verification
4. WHEN validation completes THEN Kiro SHALL generate detailed reports highlighting any discrepancies or confirming data consistency
5. WHERE validation failures occur THEN Kiro SHALL provide specific details about data mismatches and suggest remediation steps

### Requirement 8

**User Story:** As a developer, I want the system to provide intelligent prompts to Kiro for all operations, so that I can leverage Kiro's capabilities for both AI-powered code transformation and MCP tool execution.

#### Acceptance Criteria

1. WHEN conversion prompts are generated THEN the system SHALL include the source file path, target directory path, and conversion guidelines for PL/SQL to Spark transformation
2. WHEN metadata prompts are created THEN the system SHALL provide Kiro with the source file path, metadata directory path, and analysis requirements for comprehensive metadata extraction
3. WHEN pipeline operation prompts are generated THEN the system SHALL include appropriate parameters for Kiro to utilize MCP Airflow tools for Create/Compile, Run, Load Data, and Validate operations
4. WHEN prompts are sent to Kiro THEN Kiro SHALL handle both AI processing (conversion, metadata) and MCP tool execution (pipeline operations) seamlessly
5. WHERE prompts require additional context THEN the system SHALL include target platform specifications, conversion best practices, metadata extraction guidelines, and MCP tool parameters

### Requirement 9

**User Story:** As a system administrator, I want all operations to be handled through Kiro with appropriate prompts, so that I can have a unified interface for both AI capabilities and MCP tool execution.

#### Acceptance Criteria

1. WHEN any operation is required THEN the system SHALL generate appropriate prompts for Kiro to handle the operation
2. WHEN Kiro receives prompts THEN Kiro SHALL determine whether to use AI capabilities or MCP Airflow tools based on the operation type
3. WHEN Kiro executes operations THEN Kiro SHALL provide comprehensive monitoring and logging for all activities
4. WHEN operations complete THEN Kiro SHALL provide unified status feedback regardless of whether AI or MCP tools were used
5. WHERE operations fail THEN Kiro SHALL provide detailed error analysis and troubleshooting guidance for both AI and MCP tool failures