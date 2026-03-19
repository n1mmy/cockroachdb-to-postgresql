# CockroachDB to PostgreSQL Migration Tool

> **Note:** This tool is vibe coded. It works well enough for me in a couple of use cases, however it is only lightly tested. Use at your own risk.

A robust Python script to migrate all data and schema from CockroachDB to PostgreSQL with parallel processing, comprehensive error handling, and progress tracking.

## Features

- **Full Schema Migration**: Automatically extracts and recreates table structures, primary keys, and data types
- **Data Type Conversion**: Intelligent mapping between CockroachDB and PostgreSQL data types
- **Parallel Processing**: Migrate multiple tables simultaneously for faster performance
- **Batch Processing**: Configurable batch sizes to optimize memory usage and performance
- **Progress Tracking**: Real-time progress updates with colored console output
- **Comprehensive Logging**: Detailed logs saved to file with configurable log levels
- **Error Handling**: Robust error handling with detailed error reporting
- **Flexible Configuration**: YAML-based configuration with environment variable overrides
- **Table Filtering**: Include/exclude specific tables from migration

## Requirements

- Python 3.7+
- CockroachDB (source database)
- PostgreSQL (target database)
- Network access to both databases

## Installation

1. Clone or download the migration tool:
```bash
git clone <repository-url>
cd devops-tools
```

2. Install Python dependencies:
```bash
pip install -r requirements.txt
```

3. Configure database connections (see Configuration section below)

## Configuration

### Method 1: YAML Configuration File

Edit `config.yaml` with your database connection details:

```yaml
cockroachdb:
  uri: "postgresql://your-crdb-user:your-crdb-password@your-crdb-host:26257/your-crdb-database?sslmode=require"

postgresql:
  uri: "postgresql://your-pg-user:your-pg-password@your-pg-host:5432/your-pg-database?sslmode=require"

migration:
  batch_size: 1000          # Number of rows to process per batch
  parallel_tables: 4        # Number of tables to migrate in parallel
  create_schema: true       # Whether to create table schemas
  drop_existing: false      # Whether to drop existing tables before creating
  exclude_tables: []        # List of tables to exclude from migration
  include_tables: []        # List of tables to include (empty = all tables)
  log_level: "INFO"         # Logging level (DEBUG, INFO, WARNING, ERROR)
```

### Method 2: Environment Variables

You can override configuration values using environment variables:

```bash
export COCKROACHDB_URI="postgresql://your-crdb-user:your-crdb-password@your-crdb-host:26257/your-crdb-database?sslmode=require"
export POSTGRESQL_URI="postgresql://your-pg-user:your-pg-password@your-pg-host:5432/your-pg-database?sslmode=require"
```

### Method 3: .env File

Create a `.env` file in the project directory (see `.env.template` for reference):

```bash
COCKROACHDB_URI=postgresql://root:your-password@localhost:26257/defaultdb?sslmode=require
POSTGRESQL_URI=postgresql://postgres:your-password@localhost:5432/migrated_db?sslmode=require
```

## Usage

### Basic Migration

Run the migration with default settings:

```bash
python db_migrator.py
```

### Custom Configuration File

Use a custom configuration file:

```bash
python db_migrator.py --config my-config.yaml
```

## Data Type Mapping

The tool automatically converts CockroachDB data types to PostgreSQL equivalents:

| CockroachDB Type | PostgreSQL Type |
|------------------|-----------------|
| `BIGINT` | `BIGINT` |
| `BOOLEAN` | `BOOLEAN` |
| `CHARACTER VARYING(n)` | `VARCHAR(n)` |
| `TEXT` | `TEXT` |
| `INTEGER` | `INTEGER` |
| `SMALLINT` | `SMALLINT` |
| `REAL` | `REAL` |
| `DOUBLE PRECISION` | `DOUBLE PRECISION` |
| `NUMERIC(p,s)` | `NUMERIC(p,s)` |
| `TIMESTAMP` | `TIMESTAMP` |
| `TIMESTAMPTZ` | `TIMESTAMPTZ` |
| `DATE` | `DATE` |
| `UUID` | `UUID` |
| `JSONB` | `JSONB` |
| `JSON` | `JSON` |
| `BYTEA` | `BYTEA` |
| `INET` | `INET` |
| `INTERVAL` | `INTERVAL` |

## Migration Process

The migration tool follows these steps:

1. **Connection**: Establish connections to both CockroachDB and PostgreSQL
2. **Discovery**: Query CockroachDB for all tables and their schemas
3. **Filtering**: Apply include/exclude filters based on configuration
4. **Schema Creation**: Create table structures in PostgreSQL (if enabled)
5. **Data Migration**: Transfer data in configurable batches
6. **Progress Tracking**: Report progress for each table and overall migration
7. **Summary**: Provide detailed migration summary with statistics

## Performance Optimization

### Batch Size
- **Small batches (100-500)**: Lower memory usage, more frequent commits
- **Large batches (2000-5000)**: Higher throughput, more memory usage
- **Default (1000)**: Good balance for most use cases

### Parallel Processing
- **Low parallelism (1-2)**: Safer for resource-constrained systems
- **High parallelism (4-8)**: Faster migration on powerful systems
- **Consider**: Database connection limits and system resources

### Network Considerations
- Use fast, stable network connections between migration tool and databases
- Consider running the tool close to the source or target database
- Monitor network bandwidth usage during migration

## Troubleshooting

### Common Issues

**Connection Errors:**
```
psycopg2.OperationalError: could not connect to server
```
- Verify database host, port, and credentials
- Check network connectivity and firewall rules
- Ensure databases are running and accepting connections

**Permission Errors:**
```
psycopg2.ProgrammingError: permission denied for table
```
- Ensure database users have appropriate permissions
- CockroachDB user needs `SELECT` permissions on source tables
- PostgreSQL user needs `CREATE TABLE` and `INSERT` permissions

**Memory Issues:**
```
MemoryError: out of memory
```
- Reduce `batch_size` in configuration
- Reduce `parallel_tables` count
- Monitor system memory usage during migration

**Data Type Issues:**
```
psycopg2.ProgrammingError: invalid input syntax for type
```
- Check for unsupported data types
- Review data type mapping in the script
- Consider custom data transformations for specific cases

### Debugging

Enable debug logging for detailed information:

```yaml
migration:
  log_level: "DEBUG"
```

This will provide:
- Detailed SQL statements
- Connection information
- Batch processing details
- Error stack traces

### Logs

Migration logs are saved to `migration.log` in the project directory. The log contains:
- Timestamped events
- Progress information
- Error details
- Migration summary

## Safety Considerations

### Before Migration

1. **Backup**: Always backup your PostgreSQL database before migration
2. **Testing**: Test the migration on a small dataset first
3. **Permissions**: Ensure proper database permissions are configured
4. **Resources**: Verify sufficient disk space and memory

### During Migration

1. **Monitoring**: Monitor system resources (CPU, memory, disk, network)
2. **Logs**: Watch log output for errors or warnings
3. **Progress**: Track migration progress and estimated completion time

### After Migration

1. **Verification**: Compare row counts between source and target tables
2. **Data Integrity**: Spot-check migrated data for accuracy
3. **Indexes**: Consider recreating indexes and constraints if needed
4. **Statistics**: Update table statistics in PostgreSQL

## Examples

### Migrate Specific Tables Only

```yaml
migration:
  include_tables: ["users", "orders", "products"]
```

### Exclude System Tables

```yaml
migration:
  exclude_tables: ["_migrations", "_system_logs"]
```

### High-Performance Configuration

```yaml
migration:
  batch_size: 5000
  parallel_tables: 8
  log_level: "WARNING"
```

### Safe Configuration

```yaml
migration:
  batch_size: 500
  parallel_tables: 2
  drop_existing: false
  log_level: "DEBUG"
```

## Support

For issues, questions, or contributions:

1. Check the troubleshooting section above
2. Review the migration logs for detailed error information
3. Ensure all prerequisites and configurations are correct

## License

This migration tool is provided as-is for database migration purposes. Test thoroughly before using in production environments.
