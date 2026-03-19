#!/usr/bin/env python3
"""
CockroachDB to PostgreSQL Migration Script
"""
import os
import sys
import yaml
import json
import logging
import psycopg2
import psycopg2.extras
import argparse
from typing import Dict, List, Tuple, Any, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
from dotenv import load_dotenv
from colorama import init, Fore, Style
import time

# Initialize colorama for cross-platform colored output
init()

class DatabaseMigrator:
    """Main class for handling database migration from CockroachDB to PostgreSQL"""
    
    def __init__(self, config_path: str = "config.yaml"):
        """Initialize the migrator with configuration"""
        self.config = self._load_config(config_path)
        self._setup_logging()
        self.crdb_conn = None
        self.pg_conn = None
        self.dry_run_mode = False
        
    def _load_config(self, config_path: str) -> Dict:
        """Load configuration from YAML file"""
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            
            # Override with environment variables if present
            for db in ['cockroachdb', 'postgresql']:
                env_key = f"{db.upper()}_URI"
                if os.getenv(env_key):
                    config[db]['uri'] = os.getenv(env_key)
            
            # Override migration settings with MIGRATION_ environment variables
            migration_env_vars = {
                'MIGRATION_BATCH_SIZE': ('batch_size', int),
                'MIGRATION_PARALLEL_TABLES': ('parallel_tables', int),
                'MIGRATION_CREATE_SCHEMA': ('create_schema', lambda x: x.lower() in ('true', '1', 'yes')),
                'MIGRATION_DROP_EXISTING': ('drop_existing', lambda x: x.lower() in ('true', '1', 'yes')),
                'MIGRATION_LOG_LEVEL': ('log_level', str),
                'MIGRATION_EXCLUDE_TABLES': ('exclude_tables', lambda x: [t.strip() for t in x.split(',') if t.strip()]),
                'MIGRATION_INCLUDE_TABLES': ('include_tables', lambda x: [t.strip() for t in x.split(',') if t.strip()]),
                'MIGRATION_IGNORE_INDEXES': ('ignore_indexes', lambda x: x.lower() in ('true', '1', 'yes')),
                'MIGRATION_MIGRATE_DATA': ('migrate_data', lambda x: x.lower() in ('true', '1', 'yes'))
            }
            
            for env_var, (config_key, converter) in migration_env_vars.items():
                env_value = os.getenv(env_var)
                if env_value is not None:
                    try:
                        config['migration'][config_key] = converter(env_value)
                    except (ValueError, TypeError) as e:
                        print(f"{Fore.YELLOW}Warning: Invalid value for {env_var}: {env_value}. Using default. Error: {e}{Style.RESET_ALL}")
                        
            return config
        except FileNotFoundError:
            print(f"{Fore.RED}Error: Configuration file {config_path} not found{Style.RESET_ALL}")
            sys.exit(1)
        except yaml.YAMLError as e:
            print(f"{Fore.RED}Error parsing configuration file: {e}{Style.RESET_ALL}")
            sys.exit(1)
    
    def _setup_logging(self):
        """Setup logging configuration"""
        log_level = getattr(logging, self.config['migration']['log_level'].upper())
        logging.basicConfig(
            level=log_level,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler('migration.log'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)
    
    def connect_databases(self):
        """Establish connections to both databases"""
        try:
            # Connect to CockroachDB
            crdb_uri = self.config['cockroachdb']['uri']
            self.crdb_conn = psycopg2.connect(
                crdb_uri,
                application_name='db_migrator'
            )
            self.logger.info(f"{Fore.GREEN}✓ Connected to CockroachDB{Style.RESET_ALL}")
            
            # Connect to PostgreSQL
            pg_uri = self.config['postgresql']['uri']
            self.pg_conn = psycopg2.connect(
                pg_uri,
                application_name='db_migrator'
            )
            self.pg_conn.autocommit = True
            self.logger.info(f"{Fore.GREEN}✓ Connected to PostgreSQL{Style.RESET_ALL}")
            
        except psycopg2.Error as e:
            self.logger.error(f"{Fore.RED}Database connection error: {e}{Style.RESET_ALL}")
            sys.exit(1)
    
    def get_table_list(self) -> List[str]:
        """Get list of tables to migrate from CockroachDB"""
        with self.crdb_conn.cursor() as cursor:
            cursor.execute("""
                SELECT table_name 
                FROM information_schema.tables 
                WHERE table_schema = 'public' 
                AND table_type = 'BASE TABLE'
                ORDER BY table_name
            """)
            all_tables = [row[0] for row in cursor.fetchall()]
        
        # Filter tables based on configuration
        include_tables = self.config['migration'].get('include_tables', [])
        exclude_tables = self.config['migration'].get('exclude_tables', [])
        
        if include_tables:
            tables = [t for t in all_tables if t in include_tables]
        else:
            tables = [t for t in all_tables if t not in exclude_tables]
        
        self.logger.info(f"Found {len(tables)} tables to migrate: {', '.join(tables)}")
        return tables
    
    def get_table_schema(self, table_name: str) -> Dict[str, Any]:
        """Extract table schema from CockroachDB"""
        with self.crdb_conn.cursor() as cursor:
            # Get column information
            cursor.execute("""
                SELECT 
                    column_name,
                    data_type,
                    is_nullable,
                    column_default,
                    character_maximum_length,
                    numeric_precision,
                    numeric_scale
                FROM information_schema.columns 
                WHERE table_schema = 'public' 
                AND table_name = %s
                ORDER BY ordinal_position
            """, (table_name,))
            columns = cursor.fetchall()
            
            # Get primary key information
            cursor.execute("""
                SELECT kcu.column_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu 
                    ON tc.constraint_name = kcu.constraint_name
                    AND tc.table_schema = kcu.table_schema
                    AND tc.table_name = kcu.table_name
                WHERE tc.table_schema = 'public'
                AND tc.table_name = %s
                AND tc.constraint_type = 'PRIMARY KEY'
                ORDER BY kcu.ordinal_position
            """, (table_name,))
            pk_results = cursor.fetchall()
            # Deduplicate while preserving order
            primary_keys = []
            seen = set()
            for row in pk_results:
                col_name = row[0]
                if col_name not in seen:
                    primary_keys.append(col_name)
                    seen.add(col_name)
            
            # Get indexes
            cursor.execute("""
                SELECT 
                    i.relname as index_name,
                    a.attname as column_name,
                    ix.indisunique as is_unique
                FROM pg_class t
                JOIN pg_index ix ON t.oid = ix.indrelid
                JOIN pg_class i ON i.oid = ix.indexrelid
                JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(ix.indkey)
                WHERE t.relname = %s
                AND t.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = 'public')
                AND NOT ix.indisprimary
                ORDER BY i.relname, a.attname
            """, (table_name,))
            indexes = cursor.fetchall()
        
        return {
            'columns': columns,
            'primary_keys': primary_keys,
            'indexes': indexes
        }
    
    def convert_data_type(self, crdb_type: str, char_length: Optional[int] = None, 
                         precision: Optional[int] = None, scale: Optional[int] = None) -> str:
        """Convert CockroachDB data types to PostgreSQL equivalents"""
        type_mapping = {
            'bigint': 'BIGINT',
            'boolean': 'BOOLEAN',
            'character varying': f'VARCHAR({char_length})' if char_length else 'TEXT',
            'text': 'TEXT',
            'integer': 'INTEGER',
            'smallint': 'SMALLINT',
            'real': 'REAL',
            'double precision': 'DOUBLE PRECISION',
            'numeric': f'NUMERIC({precision},{scale})' if precision and scale else 'NUMERIC',
            'decimal': f'DECIMAL({precision},{scale})' if precision and scale else 'DECIMAL',
            'timestamp without time zone': 'TIMESTAMP',
            'timestamp with time zone': 'TIMESTAMPTZ',
            'date': 'DATE',
            'time without time zone': 'TIME',
            'time with time zone': 'TIMETZ',
            'uuid': 'UUID',
            'jsonb': 'JSONB',
            'json': 'JSON',
            'bytea': 'BYTEA',
            'inet': 'INET',
            'interval': 'INTERVAL'
        }
        
        return type_mapping.get(crdb_type.lower(), 'TEXT')
    
    def _serialize_row_data(self, row: Tuple) -> Tuple:
        """Serialize dictionary objects in row data to JSON strings"""
        processed_row = []
        for value in row:
            if isinstance(value, dict):
                # Serialize dictionary to JSON string
                processed_row.append(json.dumps(value))
            elif isinstance(value, list) and value and isinstance(value[0], dict):
                # Handle list of dictionaries
                processed_row.append(json.dumps(value))
            else:
                processed_row.append(value)
        return tuple(processed_row)
    
    def create_table_in_postgresql(self, table_name: str, schema: Dict[str, Any]):
        """Create table structure in PostgreSQL"""
        if self.config['migration']['drop_existing']:
            with self.pg_conn.cursor() as cursor:
                cursor.execute(f'DROP TABLE IF EXISTS "{table_name}" CASCADE')
                self.logger.info(f"Dropped existing table {table_name}")
        
        # Build CREATE TABLE statement
        columns_sql = []
        for col in schema['columns']:
            col_name, data_type, is_nullable, default, char_length, precision, scale = col
            pg_type = self.convert_data_type(data_type, char_length, precision, scale)
            
            col_sql = f'"{col_name}" {pg_type}'
            
            if is_nullable == 'NO':
                col_sql += ' NOT NULL'
            
            if default and not default.startswith('nextval('):
                # Handle default values, but skip sequences
                if default.lower() not in ['null', 'now()']:
                    col_sql += f' DEFAULT {default}'
                elif default.lower() == 'now()':
                    col_sql += ' DEFAULT CURRENT_TIMESTAMP'
            
            columns_sql.append(col_sql)
        
        # Add primary key constraint
        if schema['primary_keys']:
            pk_cols = ', '.join(f'"{col}"' for col in schema['primary_keys'])
            columns_sql.append(f'PRIMARY KEY ({pk_cols})')
        
        create_sql = f'''
            CREATE TABLE "{table_name}" (
                {',\n    '.join(columns_sql)}
            )
        '''
        
        with self.pg_conn.cursor() as cursor:
            cursor.execute(create_sql)
            self.logger.info(f"{Fore.GREEN}✓ Created table {table_name}{Style.RESET_ALL}")
    
    def create_indexes_in_postgresql(self, table_name: str, schema: Dict[str, Any]):
        """Create indexes in PostgreSQL"""
        if not schema['indexes']:
            return
        
        # Group indexes by index name
        indexes_dict = {}
        for index_name, column_name, is_unique in schema['indexes']:
            if index_name not in indexes_dict:
                indexes_dict[index_name] = {
                    'columns': [],
                    'is_unique': is_unique
                }
            indexes_dict[index_name]['columns'].append(column_name)
        
        with self.pg_conn.cursor() as cursor:
            for index_name, index_info in indexes_dict.items():
                columns_str = ', '.join(f'"{col}"' for col in index_info['columns'])
                unique_str = 'UNIQUE ' if index_info['is_unique'] else ''
                
                create_index_sql = f'''
                    CREATE {unique_str}INDEX "{index_name}" 
                    ON "{table_name}" ({columns_str})
                '''
                
                try:
                    cursor.execute(create_index_sql)
                    self.logger.info(f"✓ Created index {index_name} on {table_name}")
                except psycopg2.Error as e:
                    self.logger.warning(f"Failed to create index {index_name} on {table_name}: {e}")
    
    def migrate_table_data(self, table_name: str) -> int:
        """Migrate data for a single table"""
        batch_size = self.config['migration']['batch_size']
        total_rows = 0
        
        # Get total row count
        with self.crdb_conn.cursor() as cursor:
            cursor.execute(f'SELECT COUNT(*) FROM "{table_name}"')
            total_count = cursor.fetchone()[0]
        
        if total_count == 0:
            self.logger.info(f"Table {table_name} is empty, skipping data migration")
            return 0
        
        # Get column names
        with self.crdb_conn.cursor() as cursor:
            cursor.execute(f'SELECT * FROM "{table_name}" LIMIT 0')
            columns = [desc[0] for desc in cursor.description]
        
        column_list = ', '.join(f'"{col}"' for col in columns)
        placeholders = ', '.join(['%s'] * len(columns))
        
        # Migrate data in batches
        offset = 0
        cursor_name = f'migration_cursor_{table_name}_{int(time.time() * 1000000)}'
        with self.crdb_conn.cursor(name=cursor_name) as source_cursor:
            source_cursor.execute(f'SELECT {column_list} FROM "{table_name}"')
            
            while True:
                batch = source_cursor.fetchmany(batch_size)
                if not batch:
                    break
                
                with self.pg_conn.cursor() as target_cursor:
                    insert_sql = f'''
                        INSERT INTO "{table_name}" ({column_list})
                        VALUES ({placeholders})
                        ON CONFLICT DO NOTHING
                    '''
                    # Process batch data to serialize dictionaries to JSON
                    processed_batch = [self._serialize_row_data(row) for row in batch]
                    psycopg2.extras.execute_batch(target_cursor, insert_sql, processed_batch)
                
                total_rows += len(batch)
                self.logger.info(f"Migrated {total_rows}/{total_count} rows from {table_name}")
        
        return total_rows
    
    def migrate_single_table_schema(self, table_name: str) -> Tuple[str, bool]:
        """Create schema for a single table (tables and indexes)"""
        start_time = time.time()
        
        try:
            self.logger.info(f"{Fore.CYAN}Creating schema for table: {table_name}{Style.RESET_ALL}")
            
            # Get schema
            schema = self.get_table_schema(table_name)
            
            # Create table structure
            self.create_table_in_postgresql(table_name, schema)
            
            # Create indexes
            if not self.config['migration'].get('ignore_indexes', False):
                self.create_indexes_in_postgresql(table_name, schema)
            
            duration = time.time() - start_time
            self.logger.info(f"{Fore.GREEN}✓ Created schema for {table_name} in {duration:.2f}s{Style.RESET_ALL}")
            
            return table_name, True
            
        except Exception as e:
            self.logger.error(f"{Fore.RED}✗ Error creating schema for {table_name}: {e}{Style.RESET_ALL}")
            return table_name, False
    
    def migrate_single_table_data(self, table_name: str) -> Tuple[str, int]:
        """Migrate data for a single table"""
        start_time = time.time()
        
        try:
            self.logger.info(f"{Fore.CYAN}Migrating data for table: {table_name}{Style.RESET_ALL}")
            
            # Migrate data
            row_count = self.migrate_table_data(table_name)
            
            duration = time.time() - start_time
            self.logger.info(f"{Fore.GREEN}✓ Migrated {row_count} rows for {table_name} in {duration:.2f}s{Style.RESET_ALL}")
            
            return table_name, row_count
            
        except Exception as e:
            self.logger.error(f"{Fore.RED}✗ Error migrating data for {table_name}: {e}{Style.RESET_ALL}")
            return table_name, -1
    
    def migrate_single_table(self, table_name: str, mode: str = 'full') -> Tuple[str, int]:
        """Migrate a single table (schema and data)"""
        if mode == 'schema':
            table_name, success = self.migrate_single_table_schema(table_name)
            return table_name, 0 if success else -1
        elif mode == 'data':
            return self.migrate_single_table_data(table_name)
        else:
            # Original full migration mode
            start_time = time.time()
            
            try:
                self.logger.info(f"{Fore.CYAN}Starting migration of table: {table_name}{Style.RESET_ALL}")
                
                # Get schema
                schema = self.get_table_schema(table_name)
                
                # Create table structure
                if self.config['migration']['create_schema']:
                    self.create_table_in_postgresql(table_name, schema)
                
                # Migrate data
                row_count = self.migrate_table_data(table_name)
                
                # Create indexes (after data migration for better performance)
                if (self.config['migration']['create_schema'] and 
                    not self.config['migration'].get('ignore_indexes', False)):
                    self.create_indexes_in_postgresql(table_name, schema)
                
                duration = time.time() - start_time
                self.logger.info(f"{Fore.GREEN}✓ Completed {table_name}: {row_count} rows in {duration:.2f}s{Style.RESET_ALL}")
                
                return table_name, row_count
                
            except Exception as e:
                self.logger.error(f"{Fore.RED}✗ Error migrating {table_name}: {e}{Style.RESET_ALL}")
                return table_name, -1
    
    def migrate_all_tables(self):
        """Migrate all tables using two-phase approach: schema first, then data"""
        tables = self.get_table_list()
        if not tables:
            self.logger.warning("No tables found to migrate")
            return
        
        parallel_tables = self.config['migration']['parallel_tables']
        total_rows = 0
        successful_schema_tables = []
        failed_schema_tables = []
        successful_data_tables = []
        failed_data_tables = []
        
        start_time = time.time()
        
        # Check what operations to perform
        create_schema = self.config['migration'].get('create_schema', True)
        migrate_data = self.config['migration'].get('migrate_data', True)
        
        # Phase 1: Create all schemas first
        if create_schema:
            self.logger.info(f"\n{Fore.CYAN}=== Phase 1: Creating Schema for All Tables ==={Style.RESET_ALL}")
            schema_start_time = time.time()
            
            with ThreadPoolExecutor(max_workers=parallel_tables) as executor:
                # Submit all schema creation tasks
                future_to_table = {
                    executor.submit(self.migrate_single_table_schema, table): table 
                    for table in tables
                }
                
                # Process completed schema tasks
                for future in as_completed(future_to_table):
                    table_name, success = future.result()
                    if success:
                        successful_schema_tables.append(table_name)
                    else:
                        failed_schema_tables.append(table_name)
            
            schema_duration = time.time() - schema_start_time
            self.logger.info(f"{Fore.GREEN}Phase 1 completed in {schema_duration:.2f}s - {len(successful_schema_tables)}/{len(tables)} schemas created successfully{Style.RESET_ALL}")
            
            if failed_schema_tables:
                self.logger.error(f"{Fore.RED}Schema creation failed for: {', '.join(failed_schema_tables)}{Style.RESET_ALL}")
                # Only migrate data for tables with successful schema creation
                tables_for_data = successful_schema_tables
            else:
                tables_for_data = tables
        else:
            tables_for_data = tables
        
        # Phase 2: Migrate data for all tables
        if migrate_data and tables_for_data:
            self.logger.info(f"\n{Fore.CYAN}=== Phase 2: Migrating Data for All Tables ==={Style.RESET_ALL}")
            data_start_time = time.time()
            
            with ThreadPoolExecutor(max_workers=parallel_tables) as executor:
                # Submit all data migration tasks
                future_to_table = {
                    executor.submit(self.migrate_single_table_data, table): table 
                    for table in tables_for_data
                }
                
                # Process completed data migration tasks
                for future in as_completed(future_to_table):
                    table_name, row_count = future.result()
                    if row_count >= 0:
                        successful_data_tables.append(table_name)
                        total_rows += row_count
                    else:
                        failed_data_tables.append(table_name)
            
            data_duration = time.time() - data_start_time
            self.logger.info(f"{Fore.GREEN}Phase 2 completed in {data_duration:.2f}s - {len(successful_data_tables)}/{len(tables_for_data)} tables migrated successfully{Style.RESET_ALL}")
            
            if failed_data_tables:
                self.logger.error(f"{Fore.RED}Data migration failed for: {', '.join(failed_data_tables)}{Style.RESET_ALL}")
        
        # Final Summary
        duration = time.time() - start_time
        self.logger.info(f"\n{Fore.CYAN}=== Final Migration Summary ==={Style.RESET_ALL}")
        self.logger.info(f"Total duration: {duration:.2f}s")
        
        if create_schema:
            self.logger.info(f"Schema creation: {len(successful_schema_tables)} successful, {len(failed_schema_tables)} failed")
        
        if migrate_data:
            self.logger.info(f"Data migration: {len(successful_data_tables)} successful, {len(failed_data_tables)} failed")
            self.logger.info(f"Total rows migrated: {total_rows:,}")
        
        # Determine overall success
        all_failed_tables = set(failed_schema_tables + failed_data_tables)
        all_successful_tables = [t for t in tables if t not in all_failed_tables]
        
        if all_failed_tables:
            self.logger.error(f"{Fore.RED}Overall failed tables: {', '.join(sorted(all_failed_tables))}{Style.RESET_ALL}")
        
        if all_successful_tables:
            self.logger.info(f"{Fore.GREEN}Overall successful tables: {', '.join(sorted(all_successful_tables))}{Style.RESET_ALL}")
    
    def drop_all_postgresql(self):
        """Drop all objects from PostgreSQL database (DESTRUCTIVE OPERATION)"""
        self.logger.warning(f"{Fore.YELLOW}⚠️  DESTRUCTIVE OPERATION: Dropping all objects from PostgreSQL database{Style.RESET_ALL}")
        
        with self.pg_conn.cursor() as cursor:
            # Close all open cursors in the current session
            cursor.execute("SELECT name FROM pg_cursors")
            open_cursors = cursor.fetchall()
            
            for (cursor_name,) in open_cursors:
                try:
                    cursor.execute(f'CLOSE "{cursor_name}"')
                    self.logger.info(f"Closed cursor: {cursor_name}")
                except psycopg2.Error as e:
                    # Skip cursors that can't be closed (might be auto-managed)
                    self.logger.debug(f"Could not close cursor {cursor_name}: {e}")
            
            if open_cursors:
                self.logger.info(f"Processed {len(open_cursors)} open cursors")
            # Drop all tables (CASCADE will drop dependent objects)
            cursor.execute("""
                SELECT tablename FROM pg_tables 
                WHERE schemaname = 'public'
            """)
            tables = cursor.fetchall()
            
            for (table_name,) in tables:
                cursor.execute(f'DROP TABLE IF EXISTS "{table_name}" CASCADE')
                self.logger.info(f"Dropped table: {table_name}")
            
            # Drop all sequences
            cursor.execute("""
                SELECT sequencename FROM pg_sequences 
                WHERE schemaname = 'public'
            """)
            sequences = cursor.fetchall()
            
            for (seq_name,) in sequences:
                cursor.execute(f'DROP SEQUENCE IF EXISTS "{seq_name}" CASCADE')
                self.logger.info(f"Dropped sequence: {seq_name}")
            
            # Drop all views
            cursor.execute("""
                SELECT viewname FROM pg_views 
                WHERE schemaname = 'public'
            """)
            views = cursor.fetchall()
            
            for (view_name,) in views:
                cursor.execute(f'DROP VIEW IF EXISTS "{view_name}" CASCADE')
                self.logger.info(f"Dropped view: {view_name}")
            
            # Drop all functions
            cursor.execute("""
                SELECT p.proname, pg_catalog.pg_get_function_identity_arguments(p.oid) as args
                FROM pg_proc p
                JOIN pg_namespace n ON p.pronamespace = n.oid
                WHERE n.nspname = 'public'
            """)
            functions = cursor.fetchall()
            
            for (func_name, args) in functions:
                cursor.execute(f'DROP FUNCTION IF EXISTS "{func_name}"({args}) CASCADE')
                self.logger.info(f"Dropped function: {func_name}({args})")
            
            # Drop all types
            cursor.execute("""
                SELECT typname FROM pg_type t
                JOIN pg_namespace n ON t.typnamespace = n.oid
                WHERE n.nspname = 'public' AND t.typtype = 'c'
            """)
            types = cursor.fetchall()
            
            for (type_name,) in types:
                cursor.execute(f'DROP TYPE IF EXISTS "{type_name}" CASCADE')
                self.logger.info(f"Dropped type: {type_name}")
                
            # Drop all domains
            cursor.execute("""
                SELECT typname FROM pg_type t
                JOIN pg_namespace n ON t.typnamespace = n.oid
                WHERE n.nspname = 'public' AND t.typtype = 'd'
            """)
            domains = cursor.fetchall()
            
            for (domain_name,) in domains:
                cursor.execute(f'DROP DOMAIN IF EXISTS "{domain_name}" CASCADE')
                self.logger.info(f"Dropped domain: {domain_name}")
        
        self.logger.info(f"{Fore.GREEN}✓ All objects (including cursors) dropped from PostgreSQL database{Style.RESET_ALL}")
    
    def close_connections(self):
        """Close database connections"""
        if self.crdb_conn:
            self.crdb_conn.close()
        if self.pg_conn:
            self.pg_conn.close()
        self.logger.info("Database connections closed")
    
    def preview_migration(self):
        """Preview what would be migrated without executing"""
        tables = self.get_table_list()
        if not tables:
            self.logger.warning("No tables found to migrate")
            return
        
        print(f"\n{Fore.CYAN}=== Migration Preview ==={Style.RESET_ALL}")
        print(f"Configuration:")
        print(f"  - Source: {self.config['cockroachdb']['uri']}")
        print(f"  - Target: {self.config['postgresql']['uri']}")
        print(f"  - Batch size: {self.config['migration']['batch_size']:,}")
        print(f"  - Parallel tables: {self.config['migration']['parallel_tables']}")
        print(f"  - Create schema: {self.config['migration']['create_schema']}")
        print(f"  - Migrate data: {self.config['migration'].get('migrate_data', True)}")
        print(f"  - Create indexes: {not self.config['migration'].get('ignore_indexes', False)}")
        
        print(f"\nTables to migrate ({len(tables)}):")
        total_estimated_rows = 0
        total_indexes = 0
        
        for table_name in tables:
            with self.crdb_conn.cursor() as cursor:
                cursor.execute(f'SELECT COUNT(*) FROM "{table_name}"')
                row_count = cursor.fetchone()[0]
                total_estimated_rows += row_count
                
                schema = self.get_table_schema(table_name)
                column_count = len(schema['columns'])
                primary_keys = len(schema['primary_keys'])
                
                # Count unique indexes
                unique_indexes = set(idx[0] for idx in schema['indexes'])
                index_count = len(unique_indexes)
                total_indexes += index_count
                
                print(f"  - {Fore.GREEN}{table_name}{Style.RESET_ALL}: {row_count:,} rows, {column_count} columns, {primary_keys} PKs, {index_count} indexes")
        
        print(f"\n{Fore.CYAN}Estimated total rows to migrate: {total_estimated_rows:,}{Style.RESET_ALL}")
        if not self.config['migration'].get('ignore_indexes', False):
            print(f"{Fore.CYAN}Total indexes to create: {total_indexes}{Style.RESET_ALL}")
        else:
            print(f"{Fore.YELLOW}Indexes will be ignored (not created){Style.RESET_ALL}")
        print(f"{Fore.YELLOW}This is a preview only. Use without --dry-run to execute the migration.{Style.RESET_ALL}")


def parse_arguments():
    """Parse command line arguments"""
    parser = argparse.ArgumentParser(
        description="Migrate data from CockroachDB to PostgreSQL",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                           # Use default config.yaml
  %(prog)s --config my-config.yaml   # Use custom config file
  %(prog)s --tables users,orders     # Migrate only specific tables
  %(prog)s --exclude logs,temp       # Exclude specific tables
  %(prog)s --dry-run                 # Preview migration without executing
  %(prog)s --schema-only             # Migrate schema only (no data)
  %(prog)s --data-only               # Migrate data only (no schema creation)
  %(prog)s --ignore-indexes          # Skip creating indexes on target database
  %(prog)s --drop-all                # Drop all objects from PostgreSQL before migrating
        """
    )
    
    parser.add_argument(
        '--config', '-c',
        default='config.yaml',
        help='Path to configuration file (default: config.yaml)'
    )
    
    parser.add_argument(
        '--tables', '-t',
        help='Comma-separated list of tables to migrate (overrides config)'
    )
    
    parser.add_argument(
        '--exclude', '-e',
        help='Comma-separated list of tables to exclude (overrides config)'
    )
    
    parser.add_argument(
        '--dry-run', '-n',
        action='store_true',
        help='Show what would be migrated without executing'
    )
    
    parser.add_argument(
        '--schema-only', '-s',
        action='store_true',
        help='Migrate schema only (no data)'
    )
    
    parser.add_argument(
        '--data-only', '-d',
        action='store_true',
        help='Migrate data only (no schema creation)'
    )
    
    parser.add_argument(
        '--batch-size', '-b',
        type=int,
        help='Number of rows to process per batch (overrides config)'
    )
    
    parser.add_argument(
        '--parallel', '-p',
        type=int,
        help='Number of tables to migrate in parallel (overrides config)'
    )
    
    parser.add_argument(
        '--verbose', '-v',
        action='store_true',
        help='Enable verbose output (DEBUG logging)'
    )
    
    parser.add_argument(
        '--quiet', '-q',
        action='store_true',
        help='Minimal output (ERROR logging only)'
    )
    
    parser.add_argument(
        '--ignore-indexes', '-i',
        action='store_true',
        help='Skip creating indexes on target database'
    )
    
    parser.add_argument(
        '--drop-all',
        action='store_true',
        help='Drop all objects from PostgreSQL database before migration (DESTRUCTIVE)'
    )
    
    return parser.parse_args()


def main():
    """Main function"""
    load_dotenv()  # Load environment variables from .env file if present
    
    args = parse_arguments()
    
    print(f"{Fore.CYAN}CockroachDB to PostgreSQL Migration Tool{Style.RESET_ALL}")
    print("=" * 50)
    
    try:
        migrator = DatabaseMigrator(args.config)
        
        # Override configuration with command line arguments
        if args.tables:
            migrator.config['migration']['include_tables'] = [t.strip() for t in args.tables.split(',')]
            migrator.config['migration']['exclude_tables'] = []
        
        if args.exclude:
            migrator.config['migration']['exclude_tables'] = [t.strip() for t in args.exclude.split(',')]
        
        if args.batch_size:
            migrator.config['migration']['batch_size'] = args.batch_size
        
        if args.parallel:
            migrator.config['migration']['parallel_tables'] = args.parallel
        
        if args.verbose:
            migrator.config['migration']['log_level'] = 'DEBUG'
            migrator._setup_logging()
        elif args.quiet:
            migrator.config['migration']['log_level'] = 'ERROR'
            migrator._setup_logging()
        
        if args.schema_only:
            migrator.config['migration']['create_schema'] = True
            migrator.config['migration']['migrate_data'] = False
        elif args.data_only:
            migrator.config['migration']['create_schema'] = False
            migrator.config['migration']['migrate_data'] = True
        else:
            migrator.config['migration']['create_schema'] = True
            migrator.config['migration']['migrate_data'] = True
        
        if args.ignore_indexes:
            migrator.config['migration']['ignore_indexes'] = True
        
        if args.dry_run:
            print(f"{Fore.YELLOW}DRY RUN MODE - No changes will be made{Style.RESET_ALL}")
            migrator.dry_run_mode = True
        
        migrator.connect_databases()
        
        if args.dry_run:
            migrator.preview_migration()
        else:
            # Drop all objects from PostgreSQL if requested
            if args.drop_all:
                print(f"\n{Fore.RED}⚠️  WARNING: About to drop ALL objects from PostgreSQL database!{Style.RESET_ALL}")
                confirmation = input(f"{Fore.YELLOW}Type 'DROP ALL' to confirm this destructive operation: {Style.RESET_ALL}")
                if confirmation == 'DROP ALL':
                    migrator.drop_all_postgresql()
                else:
                    print(f"{Fore.RED}Operation cancelled. Exiting.{Style.RESET_ALL}")
                    sys.exit(0)
            
            migrator.migrate_all_tables()
            
    except FileNotFoundError:
        print(f"{Fore.RED}Error: Configuration file '{args.config}' not found{Style.RESET_ALL}")
        sys.exit(1)
    except KeyboardInterrupt:
        print(f"\n{Fore.YELLOW}Migration interrupted by user{Style.RESET_ALL}")
    except Exception as e:
        print(f"{Fore.RED}Migration failed: {e}{Style.RESET_ALL}")
        sys.exit(1)
    finally:
        if 'migrator' in locals():
            migrator.close_connections()


if __name__ == "__main__":
    main()
