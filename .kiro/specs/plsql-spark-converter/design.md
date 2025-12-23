# Design Document

## Overview

The PL/SQL to Spark Code Converter is a Kiro extension that provides a context menu-driven interface for converting PL/SQL code to Spark with integrated Airflow DAG management. The extension integrates seamlessly into the Kiro IDE, offering developers a right-click context menu with six key operations: Convert, Metadata, Create/Compile (in target), Run (in target), Load Data, and Validate.

The system employs a unified architecture where all operations send intelligent prompts to Kiro. Kiro handles both AI-powered processing (for Convert and Metadata operations) and MCP Airflow tool execution (for Create/Compile, Run, Load Data, and Validate operations). This design provides a single, consistent interface through Kiro for all functionality.

## Architecture

The system follows a simplified architecture with three primary layers:

### Extension Interface Layer
- **Context Menu Provider**: Registers right-click menu options for SQL files with six distinct operations
- **User Interface Components**: Provides directory selection dialogs, progress indicators, and status notifications
- **File System Integration**: Handles workspace file detection and user-defined directory management
- **Prompt Generator**: Creates intelligent prompts for all operations and sends them to Kiro

### Kiro Integration Layer
- **Unified Prompt Handler**: Processes all operation requests and generates appropriate prompts for Kiro
- **Response Handler**: Processes all responses from Kiro regardless of operation type
- **Progress Monitor**: Tracks and displays progress of all Kiro operations
- **File Operations Manager**: Handles saving results from both AI operations and MCP tool executions

### External Systems Integration
- **Kiro AI**: Handles all operations - both AI processing (conversion, metadata) and MCP tool execution (pipeline operations)
- **MCP Airflow Tools**: Accessed through Kiro for DAG creation, compilation, execution, data loading, and validation
- **Target Environment**: Airflow and Spark environment where DAGs are deployed and executed
- **File System**: Workspace files and user-defined target directories

## Components and Interfaces

### Context Menu Provider

**Purpose**: Registers and manages the right-click context menu options for SQL files in the Kiro IDE, providing six distinct operations that all send prompts to Kiro.

**Key Interface**:
```typescript
interface ContextMenuProvider {
  registerMenuItems(): void
  shouldShowMenu(file: WorkspaceFile): boolean
  handleMenuAction(action: MenuAction, file: WorkspaceFile): Promise<void>
  supportsBatchOperations(files: WorkspaceFile[]): boolean
}

interface MenuAction {
  id: 'convert' | 'metadata' | 'create-compile' | 'run' | 'load-data' | 'validate'
  label: string
  description: string
  icon?: string
  requiresDirectory: boolean
}

interface WorkspaceFile {
  path: string
  name: string
  extension: string
  isSQL: boolean
  relativePath: string
  sqlDialect?: 'plsql' | 'tsql' | 'mysql' | 'postgresql'
}
```

### Unified Prompt Generator

**Purpose**: Creates intelligent prompts for all operations and sends them to Kiro, handling both AI operations and MCP tool execution requests.

**Key Interface**:
```typescript
interface UnifiedPromptGenerator {
  generateConversionPrompt(file: WorkspaceFile, targetDirectory: string): KiroPrompt
  generateMetadataPrompt(file: WorkspaceFile, metadataDirectory: string): KiroPrompt
  generatePipelinePrompt(action: PipelineAction, file: WorkspaceFile, context: OperationContext): KiroPrompt
  enhancePromptWithContext(prompt: KiroPrompt, additionalContext: PromptContext): KiroPrompt
  sendPromptToKiro(prompt: KiroPrompt): Promise<KiroResponse>
}

interface KiroPrompt {
  id: string
  type: 'conversion' | 'metadata' | 'create-compile' | 'run' | 'load-data' | 'validate'
  sourceFilePath: string
  targetDirectory?: string
  operationParameters: Record<string, any>
  instructions: string
  mcpToolRequired?: boolean
}

interface PipelineAction {
  type: 'create-compile' | 'run' | 'load-data' | 'validate'
  dagName?: string
  parameters: Record<string, any>
}

interface OperationContext {
  sourceFile: WorkspaceFile
  metadataPath?: string
  convertedCodePath?: string
  targetEnvironment: string
}

interface PromptContext {
  targetPlatformSpecs: string[]
  conversionBestPractices: string[]
  metadataExtractionGuidelines: string[]
  mcpToolParameters?: Record<string, any>
}
```

### Unified Response Handler

**Purpose**: Processes all responses from Kiro regardless of operation type, handling both AI results and MCP tool execution results.

**Key Interface**:
```typescript
interface UnifiedResponseHandler {
  handleKiroResponse(response: KiroResponse): OperationResult
  processConversionResult(response: KiroResponse, targetDirectory: string): ConversionResult
  processMetadataResult(response: KiroResponse, metadataDirectory: string): MetadataResult
  processPipelineResult(response: KiroResponse): PipelineExecutionResult
  validateResponse(response: KiroResponse): ResponseValidation
  processError(error: KiroError): ErrorResult
}

interface KiroResponse {
  promptId: string
  success: boolean
  operationType: 'conversion' | 'metadata' | 'create-compile' | 'run' | 'load-data' | 'validate'
  data?: any
  message: string
  generatedFiles?: GeneratedFile[]
  executionId?: string
  logs?: string[]
  processingTime?: number
  mcpToolResult?: MCPExecutionResult
}

interface OperationResult {
  success: boolean
  operationType: string
  message: string
  outputFiles?: string[]
  executionId?: string
  errors?: string[]
  duration?: number
}

interface ConversionResult extends OperationResult {
  convertedFilePath?: string
  targetPlatform: string
  outputFormat: string
  warnings?: ConversionWarning[]
  metrics?: ConversionMetrics
}

interface MetadataResult extends OperationResult {
  metadataFiles: GeneratedFile[]
  dependencies: TableDependency[]
  schemas: TableSchema[]
  inputOutputTables: TableDefinition[]
  lineage?: DataLineage
}

interface PipelineExecutionResult extends OperationResult {
  dagName?: string
  status: 'submitted' | 'running' | 'completed' | 'failed'
  logs?: ExecutionLog[]
  artifacts?: ResultArtifact[]
}

interface MCPExecutionResult {
  success: boolean
  executionId: string
  dagName?: string
  status: 'submitted' | 'running' | 'completed' | 'failed'
  message: string
  logs?: ExecutionLog[]
  artifacts?: ResultArtifact[]
}
```

### Progress Monitor

**Purpose**: Tracks and displays progress of all Kiro operations with unified progress reporting for both AI and MCP tool operations.

**Key Interface**:
```typescript
interface ProgressMonitor {
  startOperation(operation: Operation): OperationHandle
  updateProgress(handle: OperationHandle, progress: ProgressUpdate): void
  completeOperation(handle: OperationHandle, result: OperationResult): void
  cancelOperation(handle: OperationHandle): void
  getActiveOperations(): OperationHandle[]
  subscribeToUpdates(callback: ProgressCallback): SubscriptionHandle
}

interface Operation {
  id: string
  type: 'conversion' | 'metadata' | 'create-compile' | 'run' | 'load-data' | 'validate'
  description: string
  estimatedDuration?: number
  cancellable: boolean
  sourceFile?: WorkspaceFile
  usesKiroAI: boolean
  usesMCPTools: boolean
}

interface OperationHandle {
  id: string
  operation: Operation
  startTime: Date
  status: 'running' | 'completed' | 'failed' | 'cancelled'
  progress: number
  currentStep?: string
}

interface ProgressUpdate {
  percentage: number
  currentStep: string
  message?: string
  logs?: string[]
  estimatedTimeRemaining?: number
}

interface ProgressCallback {
  (handle: OperationHandle, update: ProgressUpdate): void
}
```
  label: string
  description: string
  icon?: string
}

interface WorkspaceFile {
  path: string
  name: string
  extension: string
  isSQL: boolean
  relativePath: string
}
```

### Settings Manager

**Purpose**: Manages extension configuration including target directories, connection settings, and user preferences.

**Key Interface**:
```typescript
interface SettingsManager {
  getTargetDirectory(type: DirectoryType): string
  setTargetDirectory(type: DirectoryType, path: string): void
  getConnectionSettings(): ConnectionSettings
  updateConnectionSettings(settings: Partial<ConnectionSettings>): void
  getDefaultSettings(): ExtensionSettings
  validateSettings(): SettingsValidationResult
}

interface ExtensionSettings {
  convertedCodeDirectory: string
  metadataDirectory: string
  targetPlatform: 'spark' | 'snowflake' | 'redshift' | 'bigquery'
  airflowEndpoint: string
  defaultRetries: number
  timeoutMinutes: number
  preserveDirectoryStructure: boolean
}

interface ConnectionSettings {
  airflowUrl: string
  airflowAuth: AuthenticationConfig
  sourceDatabase: DatabaseConfig
  targetEnvironment: TargetEnvironmentConfig
}

interface DirectoryType {
  type: 'converted-code' | 'metadata' | 'logs' | 'temp'
}

interface SettingsValidationResult {
  isValid: boolean
  errors: ValidationError[]
  warnings: ValidationWarning[]
}
```

### Prompt Generator

**Purpose**: Creates intelligent prompts for Kiro based on user actions, file context, and extension settings.

**Key Interface**:
```typescript
interface PromptGenerator {
  generateConversionPrompt(file: WorkspaceFile, settings: ExtensionSettings): ConversionPrompt
  generateMetadataPrompt(file: WorkspaceFile, settings: ExtensionSettings): MetadataPrompt
  generateDAGExecutionPrompt(action: DAGAction, context: ExecutionContext): DAGPrompt
}

interface ConversionPrompt {
  type: 'conversion'
  sourceFile: string
  targetDirectory: string
  targetPlatform: string
  conversionGuidelines: string[]
  outputFormat: 'sparksql' | 'pyspark' | 'hybrid'
}

interface MetadataPrompt {
  type: 'metadata'
  sourceFile: string
  metadataDirectory: string
  analysisType: 'dependencies' | 'schema' | 'lineage'
  outputFormat: 'json' | 'yaml'
}

interface DAGPrompt {
  type: 'dag-execution'
  action: 'create-compile' | 'run' | 'load-data' | 'validate'
  dagName: string
  parameters: Record<string, any>
  airflowEndpoint: string
  monitoringRequired: boolean
}

interface DAGAction {
  type: 'create-compile' | 'run' | 'load-data' | 'validate'
  sourceFile?: string
  metadataFile?: string
  targetEnvironment: string
}

interface ExecutionContext {
  projectId: string
  sourceFile: WorkspaceFile
  metadataPath?: string
  convertedCodePath?: string
  settings: ExtensionSettings
}
```

### Response Handler

**Purpose**: Processes responses from Kiro and manages file operations, status updates, and error handling.

**Key Interface**:
```typescript
interface ResponseHandler {
  handleConversionResponse(response: KiroResponse): ConversionResult
  handleMetadataResponse(response: KiroResponse): MetadataResult
  handleDAGExecutionResponse(response: KiroResponse): DAGExecutionResult
  processError(error: KiroError): ErrorResult
}

interface KiroResponse {
  success: boolean
  data?: any
  message: string
  files?: GeneratedFile[]
  logs?: string[]
  executionId?: string
}

interface ConversionResult {
  success: boolean
  convertedFilePath?: string
  message: string
  warnings?: string[]
  errors?: string[]
}

interface MetadataResult {
  success: boolean
  metadataFiles: string[]
  dependencies: TableDependency[]
  schemas: TableSchema[]
  message: string
}

interface DAGExecutionResult {
  success: boolean
  executionId: string
  status: 'submitted' | 'running' | 'completed' | 'failed'
  message: string
  logs?: string[]
}

interface GeneratedFile {
  path: string
  content: string
  type: 'converted-code' | 'metadata' | 'schema' | 'dependency'
}
```

### Progress Monitor

**Purpose**: Tracks and displays progress of Kiro operations and Airflow DAG executions.

**Key Interface**:
```typescript
interface ProgressMonitor {
  startOperation(operation: Operation): OperationHandle
  updateProgress(handle: OperationHandle, progress: ProgressUpdate): void
  completeOperation(handle: OperationHandle, result: OperationResult): void
  cancelOperation(handle: OperationHandle): void
  getActiveOperations(): OperationHandle[]
}

interface Operation {
  id: string
  type: 'conversion' | 'metadata' | 'dag-execution'
  description: string
  estimatedDuration?: number
  cancellable: boolean
}

interface OperationHandle {
  id: string
  operation: Operation
  startTime: Date
  status: 'running' | 'completed' | 'failed' | 'cancelled'
}

interface ProgressUpdate {
  percentage: number
  currentStep: string
  message?: string
  logs?: string[]
}

interface OperationResult {
  success: boolean
  message: string
  outputFiles?: string[]
  errors?: string[]
  duration: number
}
```

## Data Models

### Core Extension Models

```typescript
// Extension Configuration Models
interface ExtensionConfiguration {
  version: string
  directories: DirectoryConfiguration
  connections: ConnectionConfiguration
  preferences: UserPreferences
  createdAt: Date
  updatedAt: Date
}

interface DirectoryConfiguration {
  convertedCode: string // relative to workspace root
  metadata: string // relative to workspace root
  logs: string // relative to workspace root
  temp: string // relative to workspace root
}

interface ConnectionConfiguration {
  airflow: AirflowConfiguration
  sourceDatabase?: DatabaseConfiguration
  targetEnvironment: TargetEnvironmentConfiguration
}

interface UserPreferences {
  targetPlatform: 'spark' | 'snowflake' | 'redshift' | 'bigquery'
  defaultOutputFormat: 'sparksql' | 'pyspark' | 'hybrid'
  preserveDirectoryStructure: boolean
  autoOpenResults: boolean
  showProgressNotifications: boolean
  defaultRetries: number
  timeoutMinutes: number
}

// File and Operation Models
interface FileOperation {
  id: string
  type: 'convert' | 'metadata' | 'create-compile' | 'run' | 'load-data' | 'validate'
  sourceFile: WorkspaceFile
  status: 'pending' | 'in-progress' | 'completed' | 'failed' | 'cancelled'
  startTime: Date
  endTime?: Date
  result?: OperationResult
  error?: OperationError
}

interface WorkspaceFile {
  absolutePath: string
  relativePath: string
  name: string
  extension: string
  size: number
  lastModified: Date
  isSQL: boolean
  sqlDialect?: 'plsql' | 'tsql' | 'mysql' | 'postgresql' | 'generic'
}

// Kiro Integration Models (All Operations)
interface KiroPrompt {
  id: string
  type: 'conversion' | 'metadata' | 'create-compile' | 'run' | 'load-data' | 'validate'
  content: string
  parameters: Record<string, any>
  sourceFilePath: string
  targetDirectory?: string
  mcpToolRequired: boolean
  createdAt: Date
  sentAt?: Date
  responseReceived?: Date
}
  parameters: Record<string, any>
  createdAt: Date
  sentAt?: Date
  responseReceived?: Date
}

interface KiroResponse {
  promptId: string
  success: boolean
  data?: any
  message: string
  files?: GeneratedFile[]
  logs?: string[]
  executionId?: string
  error?: KiroError
}

interface KiroError {
  code: string
  message: string
  details?: Record<string, any>
  stack?: string
}

// Metadata Models
interface TableDependency {
  name: string
  schema?: string
  database?: string
  type: 'input' | 'output'
  columns: ColumnDefinition[]
  estimatedRows?: number
  dataSize?: string
}

interface ColumnDefinition {
  name: string
  dataType: string
  nullable: boolean
  primaryKey: boolean
  foreignKey?: ForeignKeyReference
  description?: string
}

interface ForeignKeyReference {
  referencedTable: string
  referencedColumn: string
  constraintName?: string
}

interface TableSchema {
  tableName: string
  schemaName?: string
  databaseName?: string
  columns: ColumnDefinition[]
  indexes?: IndexDefinition[]
  constraints?: ConstraintDefinition[]
  createdAt?: Date
  updatedAt?: Date
}

interface IndexDefinition {
  name: string
  columns: string[]
  unique: boolean
  type: 'btree' | 'hash' | 'bitmap' | 'other'
}

interface ConstraintDefinition {
  name: string
  type: 'primary_key' | 'foreign_key' | 'unique' | 'check' | 'not_null'
  columns: string[]
  definition: string
}
```

### Configuration Models

```typescript
// Connection Configuration Models
interface AirflowConfiguration {
  url: string
  authentication: AuthenticationConfig
  dagFolder?: string
  defaultRetries: number
  defaultTimeout: number
  environment: 'development' | 'staging' | 'production'
}

interface DatabaseConfiguration {
  type: 'oracle' | 'postgresql' | 'sqlserver' | 'mysql'
  host: string
  port: number
  database: string
  schema?: string
  authentication: AuthenticationConfig
  connectionPool?: ConnectionPoolConfig
}

interface TargetEnvironmentConfiguration {
  type: 'spark' | 'snowflake' | 'redshift' | 'bigquery'
  endpoint: string
  authentication: AuthenticationConfig
  defaultConfiguration: Record<string, any>
  region?: string
}

interface AuthenticationConfig {
  type: 'basic' | 'token' | 'oauth' | 'service_account' | 'integrated'
  credentials: EncryptedCredentials
  tokenRefreshUrl?: string
  scopes?: string[]
}

interface EncryptedCredentials {
  encryptedData: string
  keyId: string
  algorithm: string
  createdAt: Date
}

interface ConnectionPoolConfig {
  minConnections: number
  maxConnections: number
  connectionTimeout: number
  idleTimeout: number
  maxLifetime: number
}

// DAG Execution Models
interface DAGExecution {
  id: string
  dagName: string
  action: 'create-compile' | 'run' | 'load-data' | 'validate'
  parameters: Record<string, any>
  status: 'submitted' | 'queued' | 'running' | 'completed' | 'failed' | 'cancelled'
  submittedAt: Date
  startedAt?: Date
  completedAt?: Date
  logs: ExecutionLog[]
  result?: ExecutionResult
  error?: ExecutionError
}

interface ExecutionLog {
  timestamp: Date
  level: 'debug' | 'info' | 'warning' | 'error'
  message: string
  source: 'airflow' | 'spark' | 'extension'
  taskId?: string
}

interface ExecutionResult {
  success: boolean
  message: string
  outputFiles?: string[]
  metrics?: ExecutionMetrics
  artifacts?: ResultArtifact[]
}

interface ExecutionMetrics {
  duration: number // milliseconds
  rowsProcessed?: number
  dataSize?: string
  memoryUsed?: string
  cpuTime?: number
}

interface ResultArtifact {
  name: string
  type: 'file' | 'url' | 'data'
  location: string
  description?: string
  metadata?: Record<string, any>
}

interface ExecutionError {
  code: string
  message: string
  taskId?: string
  timestamp: Date
  details?: Record<string, any>
  stackTrace?: string
  suggestions?: string[]
}
```

### Operation Result Models

```typescript
// Operation Results
interface ConversionResult {
  success: boolean
  convertedFilePath?: string
  targetPlatform: string
  outputFormat: 'sparksql' | 'pyspark' | 'hybrid'
  message: string
  warnings?: ConversionWarning[]
  errors?: ConversionError[]
  metrics?: ConversionMetrics
}

interface MetadataResult {
  success: boolean
  metadataFiles: GeneratedFile[]
  dependencies: TableDependency[]
  schemas: TableSchema[]
  lineage?: DataLineage
  message: string
  warnings?: string[]
}

interface DAGExecutionResult {
  success: boolean
  executionId: string
  dagName: string
  status: 'submitted' | 'running' | 'completed' | 'failed'
  message: string
  logs?: ExecutionLog[]
  result?: ExecutionResult
}

interface ConversionWarning {
  type: 'performance' | 'compatibility' | 'best_practice' | 'syntax'
  message: string
  line?: number
  column?: number
  suggestion?: string
  severity: 'low' | 'medium' | 'high'
}

interface ConversionError {
  type: 'syntax' | 'unsupported' | 'dependency' | 'platform_specific'
  message: string
  line?: number
  column?: number
  severity: 'error' | 'fatal'
  suggestion?: string
}

interface ConversionMetrics {
  originalLines: number
  convertedLines: number
  complexityScore: number
  conversionTime: number
  unsupportedConstructs: string[]
  optimizationApplied: string[]
}

interface DataLineage {
  sourceFiles: string[]
  inputTables: string[]
  outputTables: string[]
  transformations: TransformationStep[]
  dependencies: DependencyGraph
}

interface TransformationStep {
  id: string
  type: 'select' | 'join' | 'aggregate' | 'filter' | 'union' | 'insert' | 'update' | 'delete'
  description: string
  inputTables: string[]
  outputTables: string[]
  sqlFragment?: string
}

interface DependencyGraph {
  nodes: DependencyNode[]
  edges: DependencyEdge[]
}

interface DependencyNode {
  id: string
  name: string
  type: 'table' | 'view' | 'procedure' | 'function'
  metadata?: Record<string, any>
}

interface DependencyEdge {
  from: string
  to: string
  type: 'reads' | 'writes' | 'calls' | 'depends_on'
  metadata?: Record<string, any>
}

// Error Handling Models
interface OperationError {
  code: string
  message: string
  type: 'validation' | 'connection' | 'conversion' | 'execution' | 'file_system'
  severity: 'warning' | 'error' | 'fatal'
  timestamp: Date
  context?: Record<string, any>
  suggestions?: string[]
  retryable: boolean
}

interface ValidationError {
  field: string
  message: string
  value?: any
  constraint?: string
}

interface ValidationWarning {
  field: string
  message: string
  value?: any
  recommendation?: string
}
```

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system-essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

Based on the prework analysis, the following correctness properties ensure the extension operates reliably:

### Property 1: Context Menu Display for SQL Files
*For any* SQL file in the workspace, right-clicking should display a context menu containing Convert, Metadata, Create/Compile, Run, Load Data, and Validate options with clear labels and descriptions.
**Validates: Requirements 1.1, 1.2**

### Property 2: Context Menu Workflow Initiation with Directory Prompts
*For any* context menu option selected, the system should initiate the corresponding workflow with appropriate user prompts for directory selection where required.
**Validates: Requirements 1.3**

### Property 3: Batch Operations for Multiple Files
*For any* selection of multiple SQL files, the context menu should provide batch operation capabilities for all six menu options.
**Validates: Requirements 1.4**

### Property 4: Non-SQL File Exclusion
*For any* non-SQL file, right-clicking should not display the conversion and pipeline context menu options.
**Validates: Requirements 1.5**

### Property 5: Directory-Based Prompt Generation for Convert Operations
*For any* Convert action with user-specified target directory, the system should generate an intelligent prompt for Kiro containing the source file path, target directory path, and conversion guidelines.
**Validates: Requirements 2.1, 2.2**

### Property 6: Directory-Based Prompt Generation for Metadata Operations
*For any* Metadata action with user-specified metadata directory, the system should generate an intelligent prompt for Kiro containing the source file path, metadata directory path, and analysis requirements.
**Validates: Requirements 3.1, 3.2**

### Property 7: Success Notification Display
*For any* successful conversion or metadata operation, the system should display a success notification with the location of the generated files.
**Validates: Requirements 2.4, 3.4**

### Property 8: Error Handling and Recovery
*For any* conversion, metadata, or pipeline operation error, the system should display detailed error messages and provide retry options with different parameters.
**Validates: Requirements 2.5, 3.5, 4.5, 5.5, 6.5, 7.5**

### Property 9: Unified Kiro Integration for All Operations
*For any* operation (Convert, Metadata, Create/Compile, Run, Load Data, Validate), the system should generate appropriate prompts for Kiro to handle the operation using either AI capabilities or MCP tools as needed.
**Validates: Requirements 4.1, 5.1, 6.1, 7.1, 9.1**

### Property 10: Progress Monitoring Through Kiro
*For any* operation, Kiro should provide progress monitoring and real-time status updates regardless of whether AI processing or MCP tools are used.
**Validates: Requirements 4.2, 5.2, 6.2, 7.2**

### Property 11: Comprehensive Result Reporting Through Kiro
*For any* completed operation, Kiro should report success or failure status with comprehensive summaries and detailed information.
**Validates: Requirements 4.3, 4.4, 5.4, 6.4, 7.4**

### Property 12: Context-Aware Prompt Enhancement for All Operations
*For any* prompt requiring additional context, the system should include appropriate specifications for both AI operations and MCP tool parameters.
**Validates: Requirements 8.5**

### Property 13: Unified Error Handling Through Kiro
*For any* operation failure, Kiro should provide detailed error analysis and troubleshooting guidance for both AI processing and MCP tool execution.
**Validates: Requirements 9.5**

### Property 14: Seamless Operation Handling
*For any* operation type, Kiro should seamlessly determine whether to use AI capabilities or MCP tools and provide consistent user experience.
**Validates: Requirements 9.2, 9.4**

## Error Handling

The extension implements comprehensive error handling for user interactions, unified Kiro integration, and file system management:

### Context Menu and UI Errors
- **File Type Detection Failures**: Graceful handling when file type cannot be determined, with fallback to generic SQL handling
- **Menu Registration Failures**: Clear error messages when context menu items cannot be registered with the IDE
- **UI Component Failures**: Proper error handling for dialog boxes, progress indicators, and notification displays
- **Directory Selection Failures**: Robust handling when users cancel directory selection or provide invalid paths

### Unified Kiro Integration Errors
- **Prompt Generation Failures**: Fallback mechanisms when prompt templates cannot be generated for any operation type
- **Communication Failures**: Retry mechanisms with exponential backoff for Kiro communication
- **Response Parsing Errors**: Robust handling of malformed or unexpected responses from Kiro for all operation types
- **Timeout Handling**: Configurable timeouts with user notification and cancellation options
- **File Processing Errors**: Clear error messages when Kiro cannot read source files or write to target directories
- **MCP Tool Integration Errors**: Error handling when Kiro encounters issues with MCP Airflow tools
- **Operation Type Errors**: Proper handling when Kiro cannot determine appropriate processing method (AI vs MCP tools)

### Kiro-Mediated Pipeline Errors
- **MCP Tool Access Failures**: Clear error messages when Kiro cannot access MCP Airflow tools
- **Authentication Failures**: Secure error handling for Airflow authentication through Kiro without exposing sensitive credentials
- **DAG Execution Failures**: Detailed error reporting from failed DAG executions with specific task-level information via Kiro
- **Tool Availability Errors**: Graceful handling when required MCP tools are not available or misconfigured
- **Parameter Validation Errors**: Clear feedback when DAG parameters are invalid or incomplete

### File System Errors
- **Workspace Access Failures**: Clear error messages when workspace files cannot be accessed
- **Directory Creation Failures**: Automatic retry with alternative paths and user notification
- **File Permission Errors**: Detailed guidance for resolving file system permission issues
- **Disk Space Errors**: Early detection and user notification of insufficient disk space
- **Path Validation Errors**: Robust validation of user-specified directories with helpful correction suggestions

### Unified Operation Recovery and Resilience
- **Partial Operation Failures**: Ability to resume operations from the last successful step through Kiro
- **State Corruption Recovery**: Automatic detection and recovery from corrupted operation state
- **Rollback Mechanisms**: Safe rollback of partially completed operations when errors occur
- **User Intervention Points**: Clear points where users can intervene to resolve issues manually
- **Retry Logic**: Intelligent retry mechanisms for transient failures with exponential backoff
- **Cross-Operation Error Handling**: Consistent error handling patterns across all six operation types
- **Certificate Validation Errors**: Proper handling of SSL/TLS certificate issues with user guidance

### Operation Recovery
- **Partial Operation Failures**: Ability to resume operations from the last successful step
- **State Corruption Recovery**: Automatic detection and recovery from corrupted operation state
- **Rollback Mechanisms**: Safe rollback of partially completed operations when errors occur
- **User Intervention Points**: Clear points where users can intervene to resolve issues manually

## Testing Strategy

The extension employs a comprehensive testing approach emphasizing user interface reliability, unified Kiro integration for all operations, and robust error handling.

### Unit Testing Approach
Unit tests focus on:
- Context menu registration and display logic for all six operation types across various file types
- Unified prompt generation for all operations with appropriate parameters for both AI processing and MCP tool execution
- Directory selection dialog behavior and user input validation
- Response handling for all Kiro responses regardless of operation type (AI results or MCP execution results)
- File system operations including directory creation, permission handling, and file saving
- Progress monitoring for all operation types through Kiro
- Error handling scenarios across all operation types with various failure conditions
- UI component behavior including progress indicators, notifications, and status displays
- Prompt enhancement logic for different operation contexts and requirements

### Property-Based Testing Approach
The system uses **Jest** with **fast-check** (TypeScript/JavaScript) for property-based testing with a minimum of 100 iterations per property test. Each property-based test is tagged with comments explicitly referencing the correctness property from this design document.

Property-based tests verify:
- Context menu display consistency across randomly generated SQL file types and workspace configurations
- Unified prompt generation accuracy for all six operation types with various filename patterns and directory paths
- Kiro response processing accuracy for both AI operations and MCP tool execution results
- Error handling consistency across different failure scenarios for all operation types
- File system operation reliability with various directory structures and permission configurations
- Progress monitoring accuracy for operations of different durations and complexity
- Batch operation handling with various file selection patterns and mixed operation types
- User interface behavior under different system load conditions and concurrent operations
- Prompt context enhancement for different operation requirements and parameters

**Testing Configuration Requirements**:
- Each property-based test runs a minimum of 100 iterations
- Tests are tagged using format: '**Feature: plsql-spark-converter, Property {number}: {property_text}**'
- Custom generators create realistic file structures, directory paths, operation parameters, and user interaction scenarios
- Test data includes edge cases like large file selections, complex directory structures, various operation parameters, and mixed operation batches
- Performance benchmarks ensure acceptable response times for UI operations, prompt generation, and Kiro communication
- Mock Kiro responses for both AI operations and MCP tool executions for isolated testing of extension logic

### Integration Testing
- End-to-end workflow testing from context menu interaction through Kiro prompt generation and response handling
- Unified operation testing ensuring consistent behavior across all six operation types
- Extension lifecycle testing including installation, Kiro integration setup, and configuration
- Cross-platform compatibility testing across different operating systems and IDE versions
- User interaction testing with various file selection patterns, directory selections, and operation combinations
- Kiro integration testing with simulated responses for both AI processing and MCP tool execution scenarios
- Error recovery testing with simulated failures in Kiro communication for all operation types
- Performance testing under concurrent operations of mixed types (AI and MCP tool operations)