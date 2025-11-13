"""
Coordinator controller for orchestrating DDL → INSERT → Constraints execution
with Kafka-based parallel insertion.
"""
from __future__ import annotations

import logging
import signal
import sys
import time
import threading
import queue
from pathlib import Path
from typing import Optional, Dict, List
from concurrent.futures import ThreadPoolExecutor, as_completed

from .db_executor import KWDBExecutor
from .kafka_producer import KafkaInsertProducer
from .kafka_consumer import KafkaInsertConsumer

logger = logging.getLogger(__name__)


class KafkaMigrationController:
    """Controller for orchestrating migration with Kafka-based parallel inserts."""
    
    def __init__(
        self,
        # Database connection
        db_connection_string: Optional[str] = None,
        db_host: Optional[str] = None,
        db_port: Optional[int] = None,
        db_user: Optional[str] = None,
        db_password: Optional[str] = None,
        db_database: Optional[str] = None,
        # Kafka connection
        kafka_servers: str | List[str] = "localhost:9092",
        kafka_topic_prefix: str = "sql_migration_insert",
        # Processing config
        max_message_size: int = 134217728,  # 128MB safer default; align with broker/topic message.max.bytes
        max_parallel_consumers: Optional[int] = None,
        max_retries: int = 3,
        # Database connection pool config
        db_min_connections: int = 2,
        db_max_connections: int = 20,  # Increased for better parallelism
        # Kafka topic config
        topic_partitions: int = 4,  # Number of partitions per topic
        consumers_per_table: int = 2,  # Number of consumer instances per table (for parallelism)
    ):
        """
        Initialize migration controller.
        
        Args:
            db_connection_string: PostgreSQL connection string (takes precedence over individual params)
                Format: postgresql://user:password@host:port/database?sslmode=disable
            db_host: KWDB host (ignored if db_connection_string provided)
            db_port: KWDB port (ignored if db_connection_string provided)
            db_user: KWDB user (ignored if db_connection_string provided)
            db_password: KWDB password (ignored if db_connection_string provided)
            db_database: KWDB database name (ignored if db_connection_string provided)
            kafka_servers: Kafka broker addresses
            kafka_topic_prefix: Prefix for Kafka topic names
            max_message_size: Maximum message size in bytes (default: 1GB, should match Kafka broker config)
            max_parallel_consumers: Maximum parallel consumers (None = auto)
            max_retries: Maximum retries for failed inserts
        """
        self.db_executor = KWDBExecutor(
            connection_string=db_connection_string,
            host=db_host,
            port=db_port,
            user=db_user,
            password=db_password,
            database=db_database,
            min_connections=db_min_connections,
            max_connections=db_max_connections,
        )
        
        self.producer = KafkaInsertProducer(
            bootstrap_servers=kafka_servers,
            topic_prefix=kafka_topic_prefix,
            max_message_size=max_message_size,
            topic_partitions=topic_partitions,
        )
        
        self.consumers_per_table = consumers_per_table
        
        # Generate unique consumer group ID suffix to avoid consuming old messages
        # This ensures each migration run uses a fresh consumer group
        import time
        unique_suffix = f"{int(time.time() * 1000)}"  # Timestamp in milliseconds
        
        self.consumer = KafkaInsertConsumer(
            bootstrap_servers=kafka_servers,
            topic_prefix=kafka_topic_prefix,
            unique_group_id_suffix=unique_suffix,
        )
        
        self.max_parallel_consumers = max_parallel_consumers
        self.max_retries = max_retries
        
        # Track if cleanup is needed
        self._cleanup_needed = False
        self._closed = False  # Track if already closed
        self._kafka_cleaned = False  # Track if Kafka resources have been cleaned
        self._setup_signal_handlers()
        self._tune_third_party_loggers()
        
        logger.info("Initialized KafkaMigrationController")
    
    def _setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown and cleanup."""
        def signal_handler(signum, frame):
            logger.warning(f"Received signal {signum}, initiating cleanup...")
            self._cleanup_resources()
            sys.exit(1)
        
        # Register handlers for common interrupt signals
        signal.signal(signal.SIGINT, signal_handler)  # Ctrl+C
        signal.signal(signal.SIGTERM, signal_handler)  # Termination signal
    
    def _create_checkpoint(self) -> Dict[str, set]:
        """
        Create a checkpoint of current database state.
        Records all existing database objects (tables, sequences, views, functions, types, etc.)
        
        Returns:
            Dictionary with sets of object names by type
        """
        checkpoint = {
            'tables': set(),
            'sequences': set(),
            'views': set(),
            'functions': set(),
            'types': set(),
            'schemas': set(),
        }
        
        conn = None
        try:
            conn = self.db_executor._get_valid_connection()
            with conn.cursor() as cursor:
                # Get current schema
                cursor.execute("SELECT current_schema()")
                current_schema = cursor.fetchone()[0]
                checkpoint['current_schema'] = current_schema
                
                # Get all tables
                cursor.execute("""
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = current_schema() 
                    AND table_type = 'BASE TABLE'
                """)
                checkpoint['tables'] = {row[0] for row in cursor.fetchall()}
                
                # Get all sequences
                cursor.execute("""
                    SELECT sequence_name
                    FROM information_schema.sequences
                    WHERE sequence_schema = current_schema()
                """)
                checkpoint['sequences'] = {row[0] for row in cursor.fetchall()}
                
                # Get all views
                cursor.execute("""
                    SELECT table_name
                    FROM information_schema.views
                    WHERE table_schema = current_schema()
                """)
                checkpoint['views'] = {row[0] for row in cursor.fetchall()}
                
                # Get all functions
                cursor.execute("""
                    SELECT routine_name
                    FROM information_schema.routines
                    WHERE routine_schema = current_schema()
                    AND routine_type = 'FUNCTION'
                """)
                checkpoint['functions'] = {row[0] for row in cursor.fetchall()}
                
                # Get all custom types
                cursor.execute("""
                    SELECT typname
                    FROM pg_type t
                    JOIN pg_namespace n ON n.oid = t.typnamespace
                    WHERE n.nspname = current_schema()
                    AND t.typtype = 'c'  -- composite types
                """)
                checkpoint['types'] = {row[0] for row in cursor.fetchall()}
                
                # Get all schemas (except system schemas)
                cursor.execute("""
                    SELECT schema_name
                    FROM information_schema.schemata
                    WHERE schema_name NOT IN ('information_schema', 'pg_catalog', 'pg_toast', 'pg_temp_1', 'pg_toast_temp_1')
                """)
                checkpoint['schemas'] = {row[0] for row in cursor.fetchall()}
                
                logger.info(f"✓ Checkpoint created: {len(checkpoint['tables'])} tables, "
                          f"{len(checkpoint['sequences'])} sequences, "
                          f"{len(checkpoint['views'])} views, "
                          f"{len(checkpoint['functions'])} functions, "
                          f"{len(checkpoint['types'])} types")
        except Exception as e:
            logger.warning(f"Failed to create checkpoint: {e}")
        finally:
            if conn:
                try:
                    self.db_executor.pool.putconn(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass
        
        return checkpoint
    
    def _rollback_to_checkpoint(self, checkpoint: Dict[str, set], ddl_sql: str = ""):
        """
        Rollback database to checkpoint state by dropping all objects created after checkpoint.
        
        Args:
            checkpoint: Checkpoint dictionary created by _create_checkpoint
            ddl_sql: Optional DDL SQL to extract object names (for fallback)
        """
        import re
        
        try:
            conn = self.db_executor._get_valid_connection()
            try:
                with conn.cursor() as cursor:
                    current_schema = checkpoint.get('current_schema', 'public')
                    
                    # Get current state
                    cursor.execute("SELECT current_schema()")
                    actual_schema = cursor.fetchone()[0]
                    
                    if actual_schema != current_schema:
                        logger.warning(f"Schema mismatch: checkpoint was in '{current_schema}', current is '{actual_schema}'")
                    
                    # Get current tables
                    cursor.execute("""
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = current_schema() 
                        AND table_type = 'BASE TABLE'
                    """)
                    current_tables = {row[0] for row in cursor.fetchall()}
                    
                    # Get current sequences
                    cursor.execute("""
                        SELECT sequence_name
                        FROM information_schema.sequences
                        WHERE sequence_schema = current_schema()
                    """)
                    current_sequences = {row[0] for row in cursor.fetchall()}
                    
                    # Get current views
                    cursor.execute("""
                        SELECT table_name
                        FROM information_schema.views
                        WHERE table_schema = current_schema()
                    """)
                    current_views = {row[0] for row in cursor.fetchall()}
                    
                    # Get current functions
                    cursor.execute("""
                        SELECT routine_name
                        FROM information_schema.routines
                        WHERE routine_schema = current_schema()
                        AND routine_type = 'FUNCTION'
                    """)
                    current_functions = {row[0] for row in cursor.fetchall()}
                    
                    # Get current types
                    cursor.execute("""
                        SELECT typname
                        FROM pg_type t
                        JOIN pg_namespace n ON n.oid = t.typnamespace
                        WHERE n.nspname = current_schema()
                        AND t.typtype = 'c'
                    """)
                    current_types = {row[0] for row in cursor.fetchall()}
                    
                    # Find objects to drop (objects that exist now but not in checkpoint)
                    tables_to_drop = current_tables - checkpoint.get('tables', set())
                    sequences_to_drop = current_sequences - checkpoint.get('sequences', set())
                    views_to_drop = current_views - checkpoint.get('views', set())
                    functions_to_drop = current_functions - checkpoint.get('functions', set())
                    types_to_drop = current_types - checkpoint.get('types', set())
                    
                    dropped_count = 0
                    
                    # Drop views first (they may depend on tables)
                    if views_to_drop:
                        logger.info(f"  Dropping {len(views_to_drop)} views...")
                        for view_name in views_to_drop:
                            try:
                                cursor.execute(f'DROP VIEW IF EXISTS "{view_name}" CASCADE')
                                logger.info(f"    Dropped view: {view_name}")
                                dropped_count += 1
                            except Exception as e:
                                logger.warning(f"    Failed to drop view {view_name}: {e}")
                    
                    # Drop tables (CASCADE will handle dependencies)
                    if tables_to_drop:
                        logger.info(f"  Dropping {len(tables_to_drop)} tables...")
                        # Drop in reverse order to handle foreign keys
                        for table_name in reversed(sorted(tables_to_drop)):
                            try:
                                cursor.execute(f'DROP TABLE IF EXISTS "{table_name}" CASCADE')
                                logger.info(f"    Dropped table: {table_name}")
                                dropped_count += 1
                            except Exception as e:
                                logger.warning(f"    Failed to drop table {table_name}: {e}")
                    
                    # Drop sequences
                    if sequences_to_drop:
                        logger.info(f"  Dropping {len(sequences_to_drop)} sequences...")
                        for seq_name in sequences_to_drop:
                            try:
                                cursor.execute(f'DROP SEQUENCE IF EXISTS "{seq_name}" CASCADE')
                                logger.info(f"    Dropped sequence: {seq_name}")
                                dropped_count += 1
                            except Exception as e:
                                logger.warning(f"    Failed to drop sequence {seq_name}: {e}")
                    
                    # Drop functions
                    if functions_to_drop:
                        logger.info(f"  Dropping {len(functions_to_drop)} functions...")
                        for func_name in functions_to_drop:
                            try:
                                # Functions need signature, but we'll try simple drop first
                                cursor.execute(f'DROP FUNCTION IF EXISTS "{func_name}" CASCADE')
                                logger.info(f"    Dropped function: {func_name}")
                                dropped_count += 1
                            except Exception as e:
                                logger.warning(f"    Failed to drop function {func_name}: {e}")
                    
                    # Drop types
                    if types_to_drop:
                        logger.info(f"  Dropping {len(types_to_drop)} types...")
                        for type_name in types_to_drop:
                            try:
                                cursor.execute(f'DROP TYPE IF EXISTS "{type_name}" CASCADE')
                                logger.info(f"    Dropped type: {type_name}")
                                dropped_count += 1
                            except Exception as e:
                                logger.warning(f"    Failed to drop type {type_name}: {e}")
                    
                    conn.commit()
                    
                    if dropped_count > 0:
                        logger.info(f"✓ Rollback completed: dropped {dropped_count} objects")
                    else:
                        logger.info("✓ Rollback completed: no objects to drop")
                    
                    # If database was created, drop it
                    if ddl_sql:
                        db_pattern = r'CREATE\s+DATABASE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:["`])?(\w+)(?:["`])?'
                        db_match = re.search(db_pattern, ddl_sql, re.IGNORECASE)
                        if db_match:
                            created_database = db_match.group(1)
                            logger.info(f"  Dropping database: {created_database}")
                            try:
                                from .db_executor import parse_connection_string
                                conn_params = parse_connection_string(self.db_executor.connection_string)
                                current_db = conn_params.get('database', 'defaultdb')
                                
                                if current_db == 'postgres':
                                    default_db = 'defaultdb'
                                elif current_db == 'defaultdb':
                                    default_db = 'postgres'
                                else:
                                    default_db = 'postgres'
                                
                                import psycopg2
                                temp_conn = psycopg2.connect(
                                    host=conn_params['host'],
                                    port=conn_params['port'],
                                    user=conn_params['user'],
                                    password=conn_params.get('password', ''),
                                    database=default_db,
                                    sslmode=conn_params.get('sslmode', 'disable')
                                )
                                try:
                                    temp_conn.autocommit = True
                                    with temp_conn.cursor() as temp_cursor:
                                        temp_cursor.execute(f'DROP DATABASE IF EXISTS "{created_database}"')
                                    logger.info(f"  ✓ Dropped database: {created_database}")
                                finally:
                                    temp_conn.close()
                            except Exception as db_drop_err:
                                logger.warning(f"  Failed to drop database {created_database}: {db_drop_err}")
            finally:
                try:
                    self.db_executor.pool.putconn(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass
        except Exception as e:
            logger.error(f"Error during rollback to checkpoint: {e}", exc_info=True)
    
    def _cleanup_kafka_resources(self):
        """Cleanup only Kafka resources (topics, producer, consumer) without closing DB connections."""
        if self._kafka_cleaned:
            return  # Already cleaned
        
        try:
            # Cleanup producer topics
            if self.producer:
                try:
                    self.producer.cleanup_topics()
                except Exception as e:
                    logger.debug(f"Error cleaning up topics: {e}")
            
            # Note: We don't close producer/consumer connections here explicitly
            # as they will be cleaned up by Python's garbage collector
            # The important part is cleaning up Kafka topics to free up broker resources
            self._kafka_cleaned = True
        except Exception as e:
            logger.warning(f"Error cleaning up Kafka resources: {e}")
    
    def _tune_third_party_loggers(self):
        """Reduce noisy logs from kafka-python; configurable via KWDB_KAFKA_LOG_LEVEL."""
        try:
            import os as _os
            import logging as _logging
            level_name = (_os.environ.get('KWDB_KAFKA_LOG_LEVEL') or 'WARNING').upper()
            level = getattr(_logging, level_name, _logging.WARNING)
            for name in (
                'kafka',
                'kafka.client',
                'kafka.conn',
                'kafka.producer',
                'kafka.consumer',
                'kafka.coordinator',
                'kafka.cluster',
                'kafka.protocol',
            ):
                _logging.getLogger(name).setLevel(level)
        except Exception:
            pass
    
    def _cleanup_resources(self):
        """Cleanup Kafka topics and connections."""
        if self._closed:
            return  # Already cleaned up
        
        try:
            logger.info("Cleaning up Kafka resources...")
            
            # Cleanup producer topics first (before closing connections)
            if self.producer:
                try:
                    self.producer.cleanup_topics()
                except Exception as e:
                    logger.warning(f"Error cleaning up topics: {e}")
            
            # Close connections
            self._close_internal()
            
            logger.info("Cleanup completed")
        except Exception as e:
            logger.warning(f"Error during cleanup: {e}", exc_info=True)
        finally:
            self._closed = True
    
    def execute_migration(
        self,
        ddl_file: Path | str,
        insert_file: Path | str,
        constraints_file: Path | str,
    ) -> Dict[str, any]:
        """
        Execute complete migration: DDL → INSERT (via Kafka) → Constraints.
        
        Args:
            ddl_file: Path to DDL SQL file
            insert_file: Path to INSERT SQL file
            constraints_file: Path to constraints/indexes SQL file
            
        Returns:
            Dictionary with execution results and statistics
        """
        ddl_path = Path(ddl_file)
        insert_path = Path(insert_file)
        constraints_path = Path(constraints_file)
        
        # Read SQL from files using streaming to avoid memory issues
        if not ddl_path.exists():
            raise FileNotFoundError(f"DDL file not found: {ddl_path}")
        if not insert_path.exists():
            raise FileNotFoundError(f"INSERT file not found: {insert_path}")
        if not constraints_path.exists():
            logger.warning(f"Constraints file not found: {constraints_path}, will skip")
            constraints_sql = ""
        else:
            # Read file using streaming to avoid loading entire file into memory
            chunks = []
            with open(constraints_path, 'r', encoding='utf-8') as f:
                chunk_size = 1024 * 1024  # 1MB chunks
                while True:
                    chunk = f.read(chunk_size)
                    if not chunk:
                        break
                    chunks.append(chunk)
            constraints_sql = ''.join(chunks)
        
        # Read DDL file using streaming to avoid loading entire file into memory
        chunks = []
        with open(ddl_path, 'r', encoding='utf-8') as f:
            chunk_size = 1024 * 1024  # 1MB chunks
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                chunks.append(chunk)
        ddl_sql = ''.join(chunks)
        
        # For INSERT file, pass file path for streaming processing instead of reading entire file
        # This avoids loading large files into memory
        return self.execute_migration_from_sql(
            ddl_sql=ddl_sql,
            insert_sql="",  # Empty string, will use insert_file_path instead
            constraints_sql=constraints_sql,
            insert_file_path=insert_path,  # Pass file path for streaming
        )
    
    def execute_migration_from_sql(
        self,
        ddl_sql: str,
        insert_sql: str = "",
        constraints_sql: str = "",
        use_transaction: bool = False,
        insert_statements: Optional[List[str]] = None,
        insert_file_path: Optional[Path] = None,
    ) -> Dict[str, any]:
        """
        Execute complete migration from SQL text: DDL → INSERT (via Kafka) → Constraints.
        
        Args:
            ddl_sql: DDL SQL text
            insert_sql: INSERT SQL text (used only if insert_statements and insert_file_path are None)
            constraints_sql: Constraints/indexes SQL text
            use_transaction: If True, use transaction mode (DDL + Constraints in transaction, INSERT with independent transactions)
            insert_statements: Optional list of INSERT statements (avoids string splitting for large files)
            insert_file_path: Optional path to INSERT SQL file for streaming processing (avoids loading entire file into memory)
            
        Returns:
            Dictionary with execution results and statistics
        """
        results: Dict[str, any] = {
            "ddl_executed": False,
            "ddl_time": 0.0,
            "inserts_sent": False,
            "inserts_completed": False,
            "insert_exec_time": 0.0,  # Total time from DDL end to constraints start
            "constraints_executed": False,
            "constraints_time": 0.0,
            "producer_stats": {},
            "consumer_stats": {},
            "errors": [],
        }
        
        # Track tables discovered during streaming (for topic creation)
        self._streaming_tables: Dict[str, int] = {}  # table_name -> message_count
        
        # Clear diagnostic errors from previous runs
        if hasattr(self.db_executor, '_diagnostic_errors'):
            self.db_executor._diagnostic_errors = []
        
        self._cleanup_needed = True
        
        import time
        
        # Transaction management for lightweight transaction mode
        main_conn = None
        transaction_active = False
        
        try:
            # Check if DDL contains CREATE DATABASE
            import re
            ddl_statements_preview = [s.strip() for s in ddl_sql.split(';') if s.strip()]
            db_pattern = r'CREATE\s+DATABASE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:["`])?(\w+)(?:["`])?'
            will_create_database = None
            for stmt in ddl_statements_preview:
                db_match = re.search(db_pattern, stmt, re.IGNORECASE)
                if db_match:
                    will_create_database = db_match.group(1)
                    break
            
            # Create checkpoint before migration starts (if using transaction mode)
            # If database will be created, create it first, then create checkpoint
            checkpoint = None
            if use_transaction:
                if will_create_database:
                    logger.info(f"Database '{will_create_database}' will be created - creating it first, then checkpoint...")
                    # Create database first
                    from .db_executor import parse_connection_string
                    conn_params = parse_connection_string(self.db_executor.connection_string)
                    current_db = conn_params.get('database', 'defaultdb')
                    
                    # Determine default database to connect to
                    if current_db == 'postgres':
                        default_db = 'defaultdb'
                    elif current_db == 'defaultdb':
                        default_db = 'postgres'
                    else:
                        default_db = 'postgres'
                    
                    # Create a temporary connection to default database
                    import psycopg2
                    temp_conn = psycopg2.connect(
                        host=conn_params['host'],
                        port=conn_params['port'],
                        user=conn_params['user'],
                        password=conn_params.get('password', ''),
                        database=default_db,
                        sslmode=conn_params.get('sslmode', 'disable')
                    )
                    try:
                        temp_conn.autocommit = True
                        with temp_conn.cursor() as temp_cursor:
                            # Find CREATE DATABASE statement
                            create_db_stmt = None
                            for stmt in ddl_statements_preview:
                                db_match = re.search(db_pattern, stmt, re.IGNORECASE)
                                if db_match:
                                    create_db_stmt = stmt
                                    break
                            
                            if create_db_stmt:
                                # Transform CREATE DATABASE to PostgreSQL syntax if needed
                                create_db_sql = create_db_stmt
                                if not create_db_sql.upper().startswith('CREATE DATABASE IF NOT EXISTS'):
                                    create_db_sql = re.sub(
                                        r'CREATE\s+DATABASE\s+',
                                        'CREATE DATABASE IF NOT EXISTS ',
                                        create_db_sql,
                                        flags=re.IGNORECASE,
                                        count=1
                                    )
                                # Quote database name
                                if '"' not in create_db_sql and '`' not in create_db_sql:
                                    create_db_sql = re.sub(
                                        r'CREATE\s+DATABASE\s+IF\s+NOT\s+EXISTS\s+(\w+)',
                                        r'CREATE DATABASE IF NOT EXISTS "\1"',
                                        create_db_sql,
                                        flags=re.IGNORECASE,
                                        count=1
                                    )
                                temp_cursor.execute(create_db_sql)
                                logger.info(f"✓ Created database: {will_create_database}")
                    finally:
                        temp_conn.close()
                    
                    # Now reconnect to the new database and create checkpoint
                    # Close all existing connections in the pool and reconnect
                    try:
                        # Close the pool and recreate it with new database
                        self.db_executor.pool.closeall()
                    except Exception:
                        pass
                    
                    # Update connection string to point to new database
                    new_conn_string = self.db_executor.connection_string.replace(
                        f"/{current_db}",
                        f"/{will_create_database}"
                    )
                    # Recreate pool with new database
                    from .db_executor import KWDBExecutor
                    self.db_executor = KWDBExecutor(
                        connection_string=new_conn_string,
                        min_connections=self.db_executor.min_connections,
                        max_connections=self.db_executor.max_connections
                    )
                    logger.info(f"✓ Reconnected to database: {will_create_database}")
                
                logger.info("Creating database checkpoint before migration...")
                checkpoint = self._create_checkpoint()
            
            # Stage 1: Execute DDL (table creation)
            logger.info("="*60)
            logger.info("Stage 1: Executing DDL (table creation)")
            if use_transaction:
                logger.info("Transaction mode: DDL + Constraints in transaction, INSERT with independent transactions")
            logger.info("="*60)
            
            ddl_start_time = time.time()
            if not ddl_sql.strip():
                logger.warning("No DDL SQL provided, skipping")
                results["ddl_executed"] = False
                results["ddl_time"] = 0.0
            else:
                if use_transaction:
                    # Execute DDL in transaction
                    # Get a connection and use explicit transaction management
                    # Avoid modifying autocommit attribute which can fail if connection is in transaction
                    main_conn = self.db_executor._get_valid_connection()
                    
                    # Use explicit transaction management with BEGIN/COMMIT/ROLLBACK
                    # First, ensure connection is not in a transaction by ending any existing one
                    try:
                        # Try to end any existing transaction
                        # If connection is in autocommit mode, these will be no-ops
                        # If connection is in transaction, these will end it
                        with main_conn.cursor() as cleanup_cursor:
                            try:
                                cleanup_cursor.execute("COMMIT")
                            except Exception:
                                try:
                                    cleanup_cursor.execute("ROLLBACK")
                                except Exception:
                                    # If both fail, connection might be in autocommit mode
                                    # or already clean - this is OK
                                    pass
                        
                        # Now start a new transaction
                        # Use a separate cursor to avoid issues with the cleanup cursor
                        with main_conn.cursor() as begin_cursor:
                            begin_cursor.execute("BEGIN")
                        
                        transaction_active = True
                    except Exception as e:
                        # If transaction setup fails, return connection and get a fresh one
                        logger.warning(f"Failed to start transaction: {e}, getting fresh connection")
                        try:
                            self.db_executor.pool.putconn(main_conn)
                        except Exception:
                            try:
                                main_conn.close()
                            except Exception:
                                pass
                        
                        # Get fresh connection and try again
                        main_conn = self.db_executor._get_valid_connection()
                        try:
                            with main_conn.cursor() as cleanup_cursor:
                                try:
                                    cleanup_cursor.execute("COMMIT")
                                except Exception:
                                    try:
                                        cleanup_cursor.execute("ROLLBACK")
                                    except Exception:
                                        pass
                            with main_conn.cursor() as begin_cursor:
                                begin_cursor.execute("BEGIN")
                            transaction_active = True
                        except Exception as cleanup_err:
                            logger.error(f"Failed to start transaction even on fresh connection: {cleanup_err}")
                            raise RuntimeError(f"Cannot start transaction: {cleanup_err}")
                    
                    # Transactions here ensure atomic commit and visibility ordering for DDL batch.
                    # Note: rollback is NOT handled by transactions anymore; rollback is unified via checkpoint.
                    
                    try:
                        with main_conn.cursor() as cursor:
                            ddl_statements = [s.strip() for s in ddl_sql.split(';') if s.strip()]
                            
                            # Execute DDL statements (skip CREATE DATABASE and USE as they're not supported in transaction)
                            executed_count = 0
                            for stmt in ddl_statements:
                                if stmt:
                                    stmt_upper = stmt.upper().strip()
                                    # Skip database-level statements that shouldn't be executed in transaction
                                    if (stmt_upper.startswith('DROP DATABASE') or 
                                        stmt_upper.startswith('CREATE DATABASE') or
                                        stmt_upper.startswith('USE ') or
                                        (stmt_upper.startswith('/*') and 'DATABASE' in stmt_upper)):
                                        logger.debug(f"Skipping database-level statement: {stmt[:100]}...")
                                        continue
                                    try:
                                        cursor.execute(stmt + ';')
                                        executed_count += 1
                                    except Exception as stmt_err:
                                        # Log which statement failed
                                        logger.error(f"Failed to execute DDL statement {executed_count + 1}/{len(ddl_statements)}: {stmt_err}")
                                        logger.error(f"Statement: {stmt[:200]}...")
                                        raise
                            
                            logger.info(f"✓ DDL executed in transaction: {executed_count} statements")
                        
                        # Commit DDL immediately so that Consumer connections can see the tables
                        # This is necessary because Consumers use different connections from the pool
                        main_conn.commit()
                        logger.info("✓ DDL committed - tables are now visible to Consumer connections")
                        # Note: We'll start a new transaction for Constraints later if needed
                        transaction_active = False  # DDL transaction is committed
                    except Exception as e:
                        if main_conn:
                            main_conn.rollback()
                            transaction_active = False
                        logger.error("✗ DDL stage failed - transaction rolled back")
                        # CRITICAL: Rollback to checkpoint if checkpoint exists
                        if checkpoint:
                            logger.error("✗ DDL stage failed - rolling back to checkpoint")
                            self._rollback_to_checkpoint(checkpoint, ddl_sql)
                        raise RuntimeError(f"DDL stage failed: {e}")
                else:
                    # Non-transactional mode (original behavior)
                    try:
                        self.db_executor.execute_ddl(ddl_sql)
                    except Exception as e:
                        logger.error("✗ DDL stage failed (non-transactional mode)")
                        # CRITICAL: Rollback to checkpoint if checkpoint exists
                        if checkpoint:
                            logger.error("✗ DDL stage failed - rolling back to checkpoint")
                            self._rollback_to_checkpoint(checkpoint, ddl_sql)
                        raise RuntimeError(f"DDL stage failed: {e}")
                
                results["ddl_executed"] = True
                results["ddl_time"] = time.time() - ddl_start_time
                logger.info(f"✓ DDL execution completed in {results['ddl_time']:.2f}s")
            
            # Record start time for INSERT stage (includes Kafka config, producer, consumer)
            insert_start_time = time.time()
            
            # Stage 2: Process and send INSERT statements to Kafka
            logger.info("\n" + "="*60)
            logger.info("Stage 2: Processing and sending INSERT statements to Kafka")
            logger.info("="*60)
            # Fast preflight: ensure Kafka broker is reachable to avoid wasted parsing time
            try:
                self._ensure_kafka_available()
            except Exception as e:
                logger.error(f"Kafka not available: {e}")
                raise
            
            # Use provided insert_statements list if available, otherwise split from string or file
            if insert_statements is None:
                # Priority: insert_file_path > insert_statements > insert_sql
                if insert_file_path and insert_file_path.exists():
                    # Stream processing from file to avoid loading entire file into memory
                    file_size = insert_file_path.stat().st_size
                    logger.info(f"Streaming INSERT statements from file: {insert_file_path} ({file_size / 1024 / 1024:.1f}MB)")
                    # Record start time for INSERT stage
                    insert_start_time = time.time()
                    results["insert_start_time"] = insert_start_time
                    # Use streaming producer that processes file in chunks
                    self._send_inserts_from_file_streaming(insert_file_path, results, use_transaction, checkpoint, ddl_sql)
                    # Note: inserts_sent and inserts_completed are set inside _send_inserts_from_file_streaming
                elif not insert_sql.strip():
                    logger.warning("No INSERT SQL provided, skipping")
                    results["inserts_sent"] = True
                    results["inserts_completed"] = True
                    insert_statements = []
                else:
                    # For large insert_sql strings, warn and suggest using insert_file_path instead
                    # Split by ');' to better align with multi-row INSERT endings
                    # Note: This still loads all statements into memory, so for very large files,
                    # it's better to use insert_file_path for true streaming
                    if len(insert_sql) > 100 * 1024 * 1024:  # 100MB
                        logger.warning(
                            f"insert_sql is large ({len(insert_sql) / 1024 / 1024:.1f}MB). "
                            "Consider using insert_file_path for better memory efficiency."
                        )
                    insert_statements = []
                    for part in insert_sql.split(');'):
                        stmt = part.strip()
                        if not stmt:
                            continue
                        s = stmt + ');'
                        if s.strip().upper().startswith('INSERT'):
                            insert_statements.append(s)
            
            # Process insert_statements if we have them (not streaming from file)
            if insert_statements is not None and len(insert_statements) == 0:
                logger.warning("No INSERT statements found")
                results["inserts_sent"] = True
                results["inserts_completed"] = True
            elif insert_statements is not None and len(insert_statements) > 0:
                    # Split by table
                    table_inserts = self.producer.split_inserts_by_table(insert_statements)
                    
                    # Note: We don't delete existing topics - Kafka handles this gracefully
                    # Instead, we use unique consumer group IDs for each run to avoid consuming old data
                    table_names_list = list(table_inserts.keys())
                    
                    # Create all topics upfront with intelligent partitions per table based on statement counts
                    # Limit maximum partitions to 6 to avoid memory issues
                    MAX_PARTITIONS = 6
                    table_to_partitions: Dict[str, int] = {}
                    for t in table_names_list:
                        msg_count = len(table_inserts.get(t, []))
                        desired_partitions = (msg_count + 49) // 50 if msg_count > 0 else 1
                        if desired_partitions < 1:
                            desired_partitions = 1
                        # Cap partitions at MAX_PARTITIONS to prevent excessive memory usage
                        desired_partitions = min(desired_partitions, MAX_PARTITIONS)
                        table_to_partitions[t] = desired_partitions
                        logger.info(f"Planned topic: {self.producer.topic_prefix}_{t} partitions={desired_partitions} (messages={msg_count})")
                    # Bulk create topics in one admin call
                    try:
                        self.producer.create_kafka_topics_bulk(table_to_partitions)
                    except Exception as e:
                        logger.warning(f"Bulk topic creation had issues: {e}")
                    # Single sleep to allow all topics to become available
                    import time as _t
                    _t.sleep(2)
                    # Expose mapping for per-table pipelines
                    try:
                        self._table_to_partitions = table_to_partitions
                    except Exception:
                        pass
                    
                    # Auto-scale DB connection pool to match total consumers across tables
                    try:
                        total_consumers_planned = sum(max(1, int(p or 1)) for p in table_to_partitions.values())
                        # Reserve a small headroom (20%) and at least +2 for misc operations
                        desired_max_pool = max(self.db_executor.max_connections, int(total_consumers_planned * 1.2) + 2)
                        desired_min_pool = max(self.db_executor.min_connections, min(2, desired_max_pool))
                        if desired_max_pool > self.db_executor.max_connections:
                            logger.info(
                                f"Scaling DB connection pool for INSERT stage: "
                                f"planned_consumers={total_consumers_planned}, "
                                f"old_pool={self.db_executor.min_connections}-{self.db_executor.max_connections} -> "
                                f"new_pool={desired_min_pool}-{desired_max_pool}"
                            )
                            # Recreate pool with larger max using existing connection parameters
                            if self.db_executor.pool:
                                self.db_executor.pool.closeall()
                            from psycopg2.pool import ThreadedConnectionPool
                            from .db_executor import parse_connection_string
                            conn_params = parse_connection_string(self.db_executor.connection_string)
                            self.db_executor.pool = ThreadedConnectionPool(
                                desired_min_pool,
                                desired_max_pool,
                                host=conn_params['host'],
                                port=conn_params['port'],
                                user=conn_params['user'],
                                password=conn_params['password'],
                                database=conn_params['database'],
                                sslmode=conn_params.get('sslmode', 'disable'),
                            )
                            self.db_executor.min_connections = desired_min_pool
                            self.db_executor.max_connections = desired_max_pool
                            logger.info("✓ Connection pool scaled up for INSERT stage")
                    except Exception as e:
                        logger.warning(f"Failed to auto-scale DB connection pool: {e}")
                    
                    # Stage 3: Parallel producer-consumer pipeline for each table
                    logger.info("\n" + "="*60)
                    logger.info("Stage 3: Streaming producer-consumer pipeline (parallel)")
                    logger.info("="*60)
                    logger.info("Starting streaming mode: producers send while consumers consume in parallel")
                    
                    # Execute SQL callback - attach db_executor for batch execution
                    def execute_insert_sql(sql: str):
                        self.db_executor.execute_sql(sql)
                    
                    # Attach db_executor to callback so consumer can use execute_sql_batch
                    execute_insert_sql.__self__ = type('obj', (object,), {'execute_sql_batch': self.db_executor.execute_sql_batch})()
                    # Alternative: attach directly
                    execute_insert_sql.db_executor = self.db_executor
                    
                    # Start streaming producer-consumer pipeline for all tables in parallel
                    # Use a shared error flag to detect errors immediately
                    import threading
                    error_detected = threading.Event()
                    error_lock = threading.Lock()
                    
                    def handle_insert_error():
                        """Handle INSERT error: immediately cleanup and rollback."""
                        if error_detected.is_set():
                            return  # Already handling error
                        
                        with error_lock:
                            if error_detected.is_set():
                                return
                            error_detected.set()
                        
                        logger.error("✗ INSERT error detected - immediately stopping and cleaning up...")
                        results["inserts_completed"] = False
                        
                        # Immediately cleanup Kafka resources
                        try:
                            logger.info("Cleaning up Kafka resources immediately...")
                            self._cleanup_kafka_resources()
                            logger.info("✓ Kafka resources cleaned up")
                        except Exception as kafka_err:
                            logger.warning(f"Error cleaning up Kafka: {kafka_err}")
                        
                        # CRITICAL: Rollback to checkpoint if checkpoint exists (regardless of transaction mode)
                        if checkpoint:
                            logger.error("✗ INSERT stage failed - rolling back to checkpoint")
                            self._rollback_to_checkpoint(checkpoint, ddl_sql)
                    
                    # Run pipeline with error detection
                    try:
                        producer_stats, consumer_stats = self._run_streaming_pipeline(
                            table_inserts=table_inserts,
                            execute_sql=execute_insert_sql,
                            error_event=error_detected,
                            on_error=handle_insert_error,
                        )
                    except Exception as pipeline_err:
                        # Pipeline error - trigger cleanup
                        handle_insert_error()
                        raise RuntimeError(f"INSERT pipeline failed: {pipeline_err}")
                    
                    results["producer_stats"] = producer_stats
                    results["consumer_stats"] = {
                        name: {
                            "batches_processed": stats.batches_processed,
                            "rows_inserted": stats.rows_inserted,
                            "errors": stats.errors,
                            "duration": stats.duration,
                        }
                        for name, stats in consumer_stats.items()
                    }
                    
                    # Check for errors after pipeline completes
                    if error_detected.is_set() or any(v.get("errors", 0) for v in results["consumer_stats"].values()):
                        # CRITICAL: Ensure rollback happens even if handle_insert_error wasn't called
                        if checkpoint:
                            logger.error("✗ INSERT stage failed - rolling back to checkpoint")
                            self._rollback_to_checkpoint(checkpoint, ddl_sql)
                        raise RuntimeError("Consumer errors detected, aborting before constraints")
                    
                    results["inserts_sent"] = True
                    results["inserts_completed"] = True
                    logger.info("✓ All INSERT statements executed")
            
            # Calculate total INSERT execution time (from DDL end to constraints start)
            insert_end_time = time.time()
            results["insert_exec_time"] = insert_end_time - insert_start_time
            
            # Skip post-insert count validations; proceed directly

            # Clean up Kafka resources immediately after INSERT stage completes
            # This frees up resources for the constraints/index creation stage
            # Only clean up if we actually used Kafka (created topics)
            producer_stats = results.get("producer_stats", {})
            if results.get("inserts_completed") and producer_stats:
                logger.info("\n" + "="*60)
                logger.info("Cleaning up Kafka resources (INSERT stage complete)")
                logger.info("="*60)
                try:
                    self._cleanup_kafka_resources()
                    logger.info("✓ Kafka resources cleaned up")
                    
                    # Force garbage collection to free up memory before constraints
                    import gc
                    collected = gc.collect()
                    logger.debug(f"Garbage collected {collected} objects to free memory")
                except Exception as e:
                    logger.warning(f"Error cleaning up Kafka resources: {e}")
            
            # Stage 4: Execute constraints and indexes
            # Reduce connection pool size before constraints to free up memory for index creation
            # Index creation is memory-intensive and needs more resources
            if results.get("inserts_completed"):
                logger.info("Reducing database connection pool to free memory for index creation...")
                original_min = self.db_executor.min_connections
                original_max = self.db_executor.max_connections
                # Reduce to minimal connections needed (index creation typically uses fewer connections)
                reduced_min = min(original_min, 2)
                reduced_max = min(original_max, 5)  # Much smaller pool for constraints
                
                # Close current pool and create new smaller one
                try:
                    if self.db_executor.pool:
                        self.db_executor.pool.closeall()
                    
                    # Recreate with smaller pool using existing connection parameters
                    from psycopg2.pool import ThreadedConnectionPool
                    from .db_executor import parse_connection_string
                    
                    # Parse connection string to get parameters
                    conn_params = parse_connection_string(self.db_executor.connection_string)
                    
                    self.db_executor.pool = ThreadedConnectionPool(
                        reduced_min,
                        reduced_max,
                        host=conn_params['host'],
                        port=conn_params['port'],
                        user=conn_params['user'],
                        password=conn_params['password'],
                        database=conn_params['database'],
                        sslmode=conn_params.get('sslmode', 'disable'),
                    )
                    self.db_executor.min_connections = reduced_min
                    self.db_executor.max_connections = reduced_max
                    logger.info(f"✓ Connection pool reduced from {original_min}-{original_max} to {reduced_min}-{reduced_max}")
                    
                    # Force garbage collection after pool reduction
                    import gc
                    collected = gc.collect()
                    logger.debug(f"Garbage collected {collected} objects after pool reduction")
                except Exception as e:
                    logger.warning(f"Could not reduce connection pool: {e}, continuing with existing pool")
            
            logger.info("\n" + "="*60)
            logger.info("Stage 4: Executing constraints and indexes")
            logger.info("="*60)
            
            constraints_start_time = time.time()
            if not constraints_sql.strip():
                logger.warning("No constraints SQL provided, skipping")
                results["constraints_executed"] = False
                results["constraints_time"] = 0.0
            else:
                # Pre-validate foreign key integrity before adding constraints
                logger.info("Pre-validating foreign key integrity...")
                try:
                    self._validate_foreign_key_integrity(constraints_sql)
                    logger.info("✓ Foreign key integrity validation passed")
                except Exception as e:
                    logger.error(f"✗ Foreign key integrity validation failed: {e}")
                    logger.error("This indicates missing or inconsistent data in the database.")
                    logger.error("Aborting constraints execution to prevent database corruption.")
                    results["constraints_executed"] = False
                    results["constraints_time"] = 0.0
                    # CRITICAL: Rollback to checkpoint if checkpoint exists
                    if checkpoint:
                        logger.error("✗ Constraints validation failed - rolling back to checkpoint")
                        self._rollback_to_checkpoint(checkpoint, ddl_sql)
                    # If using transaction mode, also rollback transaction
                    if use_transaction and transaction_active and main_conn:
                        try:
                            main_conn.rollback()
                            logger.error("✗ Constraints stage failed - transaction rolled back")
                            transaction_active = False
                        except Exception as rollback_err:
                            logger.warning(f"Error during rollback: {rollback_err}")
                    raise RuntimeError(f"Foreign key integrity validation failed: {e}")
                
                if use_transaction:
                    # Execute Constraints in two phases:
                    # Phase 1: Create all indexes and non-FK constraints, then commit
                    # Phase 2: Create all foreign keys, then commit
                    # This ensures indexes are committed and visible before FK creation
                    constraints_conn = self.db_executor._get_valid_connection()
                    
                    try:
                        # Ensure connection is clean before starting transaction
                        with constraints_conn.cursor() as cleanup_cursor:
                            try:
                                cleanup_cursor.execute("COMMIT")
                            except Exception:
                                try:
                                    cleanup_cursor.execute("ROLLBACK")
                                except Exception:
                                    pass
                        
                        import re
                        import time
                        
                        # Split constraints into indexes/other constraints and foreign keys
                        constraint_statements = [s.strip() for s in constraints_sql.split(';') if s.strip()]
                        index_and_other_statements = []
                        foreign_key_statements = []
                        
                        for stmt in constraint_statements:
                            if stmt:
                                # Check if it's a foreign key constraint
                                if re.search(r'ALTER\s+TABLE\s+.*\s+ADD\s+CONSTRAINT\s+.*\s+FOREIGN\s+KEY', stmt, re.IGNORECASE):
                                    foreign_key_statements.append(stmt)
                                else:
                                    # Index, CHECK, or other constraints
                                    index_and_other_statements.append(stmt)
                        
                        # Phase 1: Create indexes and other constraints
                        if index_and_other_statements:
                            logger.info(f"Phase 1: Creating {len(index_and_other_statements)} indexes and other constraints...")
                            
                            # Start transaction for indexes/other constraints
                            with constraints_conn.cursor() as begin_cursor:
                                begin_cursor.execute("BEGIN")
                            
                            try:
                                with constraints_conn.cursor() as cursor:
                                    for idx, stmt in enumerate(index_and_other_statements, 1):
                                        if stmt:
                                            cursor.execute(stmt + ';')
                                            logger.debug(f"Created constraint/index {idx}/{len(index_and_other_statements)}")
                                
                                # Commit indexes and other constraints
                                constraints_conn.commit()
                                logger.info(f"✓ Phase 1 completed: {len(index_and_other_statements)} indexes/constraints committed")
                                
                                # Small delay to ensure indexes are fully available
                                time.sleep(1.0)
                                
                            except Exception as e:
                                try:
                                    constraints_conn.rollback()
                                    logger.error("✗ Phase 1 failed - transaction rolled back")
                                except Exception:
                                    pass
                                # Generate diagnostic error message
                                try:
                                    from .diagnostics import diagnose_sql_error
                                    # Find the failing statement
                                    failing_stmt = ""
                                    error_str = str(e)
                                    # Try to find which statement failed
                                    for stmt in index_and_other_statements:
                                        if stmt and (stmt[:50] in error_str or any(word in error_str for word in stmt.split()[:3])):
                                            failing_stmt = stmt
                                            break
                                    if not failing_stmt and index_and_other_statements:
                                        failing_stmt = index_and_other_statements[-1]  # Use last statement as fallback
                                    diag = diagnose_sql_error(failing_stmt, error_str, phase='CONSTRAINTS')
                                    # Collect diagnostic error
                                    if not hasattr(self.db_executor, '_diagnostic_errors'):
                                        self.db_executor._diagnostic_errors = []
                                    self.db_executor._diagnostic_errors.append(diag)
                                    # Still log a brief error message
                                    logger.error(f"Phase 1 (indexes/constraints) execution failed: {e}")
                                except Exception as diag_err:
                                    # If diagnosis fails, just use original error
                                    logger.warning(f"Failed to generate diagnostic: {diag_err}")
                                
                                # CRITICAL: Rollback to checkpoint if checkpoint exists
                                if checkpoint:
                                    logger.error("✗ Constraints Phase 1 failed - rolling back to checkpoint")
                                    self._rollback_to_checkpoint(checkpoint, ddl_sql)
                                
                                raise RuntimeError(f"Phase 1 (indexes/constraints) failed: {e}")
                        
                        # Phase 2: Create foreign keys
                        if foreign_key_statements:
                            logger.info(f"Phase 2: Creating {len(foreign_key_statements)} foreign key constraints...")
                            
                            # Clean up connection state before starting new transaction
                            # Phase 1 committed, but connection might still be in transaction state
                            with constraints_conn.cursor() as cleanup_cursor:
                                try:
                                    cleanup_cursor.execute("COMMIT")
                                except Exception:
                                    try:
                                        cleanup_cursor.execute("ROLLBACK")
                                    except Exception:
                                        pass
                            
                            # Start a new transaction for foreign keys
                            with constraints_conn.cursor() as begin_cursor:
                                begin_cursor.execute("BEGIN")
                            
                            try:
                                with constraints_conn.cursor() as cursor:
                                    for idx, stmt in enumerate(foreign_key_statements, 1):
                                        if stmt:
                                            cursor.execute(stmt + ';')
                                            logger.debug(f"Created foreign key {idx}/{len(foreign_key_statements)}")
                                
                                # Commit foreign keys
                                constraints_conn.commit()
                                logger.info(f"✓ Phase 2 completed: {len(foreign_key_statements)} foreign keys committed")
                                
                            except Exception as e:
                                try:
                                    constraints_conn.rollback()
                                    logger.error("✗ Phase 2 failed - transaction rolled back (indexes/constraints remain)")
                                except Exception:
                                    pass
                                # Generate diagnostic error message
                                try:
                                    from .diagnostics import diagnose_sql_error
                                    # Find the failing statement
                                    failing_stmt = ""
                                    error_str = str(e)
                                    # Try to find which statement failed
                                    for stmt in foreign_key_statements:
                                        if stmt and (stmt[:50] in error_str or any(word in error_str for word in stmt.split()[:3])):
                                            failing_stmt = stmt
                                            break
                                    if not failing_stmt and foreign_key_statements:
                                        failing_stmt = foreign_key_statements[-1]  # Use last statement as fallback
                                    diag = diagnose_sql_error(failing_stmt, error_str, phase='CONSTRAINTS')
                                    # Collect diagnostic error
                                    if not hasattr(self.db_executor, '_diagnostic_errors'):
                                        self.db_executor._diagnostic_errors = []
                                    self.db_executor._diagnostic_errors.append(diag)
                                    # Still log a brief error message
                                    logger.error(f"Phase 2 (foreign keys) execution failed: {e}")
                                except Exception as diag_err:
                                    # If diagnosis fails, just use original error
                                    logger.warning(f"Failed to generate diagnostic: {diag_err}")
                                
                                # CRITICAL: Rollback to checkpoint if checkpoint exists
                                if checkpoint:
                                    logger.error("✗ Constraints Phase 2 failed - rolling back to checkpoint")
                                    self._rollback_to_checkpoint(checkpoint, ddl_sql)
                                
                                raise RuntimeError(f"Phase 2 (foreign keys) failed: {e}")
                        
                        logger.info("✓ All constraints executed and committed successfully")
                        
                    except Exception as setup_err:
                        logger.error(f"Failed to execute constraints: {setup_err}")
                        # CRITICAL: Rollback to checkpoint if checkpoint exists
                        if checkpoint:
                            logger.error("✗ Constraints stage failed - rolling back to checkpoint")
                            self._rollback_to_checkpoint(checkpoint, ddl_sql)
                        raise RuntimeError(f"Constraints stage failed: {setup_err}")
                    finally:
                        # Return the constraints connection to pool
                        try:
                            self.db_executor.pool.putconn(constraints_conn)
                        except Exception:
                            try:
                                constraints_conn.close()
                            except Exception:
                                pass
                else:
                    # Non-transactional mode (original behavior)
                    try:
                        self.db_executor.execute_constraints(constraints_sql)
                    except Exception as e:
                        logger.error("✗ Constraints stage failed (non-transactional mode)")
                        # CRITICAL: Rollback to checkpoint if checkpoint exists
                        if checkpoint:
                            logger.error("✗ Constraints stage failed - rolling back to checkpoint")
                            self._rollback_to_checkpoint(checkpoint, ddl_sql)
                        raise RuntimeError(f"Constraints stage failed: {e}")
                
                results["constraints_executed"] = True
                results["constraints_time"] = time.time() - constraints_start_time
                logger.info(f"✓ Constraints execution completed in {results['constraints_time']:.2f}s")
            # Stage 5: Extended validation based on CLI options (if available via env)
            try:
                # Pull options from environment set by CLI (if present)
                import os
                validate_opts = os.environ.get('KWDB_MIGRATE_VALIDATE')  # e.g., counts,structure
                report_flag = os.environ.get('KWDB_MIGRATE_REPORT')
                if validate_opts:
                    from .validation import (
                        validate_counts, validate_structure, render_report_text, ValidationReport,
                        parse_mysql_source, validate_structure_against_source, validate_counts_against_source,
                    )
                    # Try to load source metadata for source-vs-target validation
                    source_meta = None
                    try:
                        import os
                        src_path = os.environ.get('KWDB_MIGRATE_SOURCE_SQL_PATH')
                        if src_path and os.path.exists(src_path):
                            # Try to parse as MySQL file (using streaming to avoid loading entire file into memory)
                            chunks = []
                            with open(src_path, 'r', encoding='utf-8', errors='ignore') as f:
                                chunk_size = 1024 * 1024  # 1MB chunks
                                while True:
                                    chunk = f.read(chunk_size)
                                    if not chunk:
                                        break
                                    chunks.append(chunk)
                            source_sql_text = ''.join(chunks)
                            source_meta = parse_mysql_source(source_sql_text)
                        else:
                            # Try to parse from KWDB SQL files (if available via environment)
                            # These are set when using --ddl-file, --insert-file, --constraints-file
                            from .validation import parse_kwdb_source
                            ddl_path = os.environ.get('KWDB_MIGRATE_DDL_FILE')
                            insert_path = os.environ.get('KWDB_MIGRATE_INSERT_FILE')
                            constraints_path = os.environ.get('KWDB_MIGRATE_CONSTRAINTS_FILE')
                            if ddl_path and insert_path and os.path.exists(ddl_path) and os.path.exists(insert_path):
                                # Read files using streaming to avoid loading entire files into memory
                                def read_file_streaming(file_path: str, errors: str = 'strict') -> str:
                                    """Read file in chunks to avoid loading entire file into memory."""
                                    chunks = []
                                    with open(file_path, 'r', encoding='utf-8', errors=errors) as f:
                                        chunk_size = 1024 * 1024  # 1MB chunks
                                        while True:
                                            chunk = f.read(chunk_size)
                                            if not chunk:
                                                break
                                            chunks.append(chunk)
                                    return ''.join(chunks)
                                
                                ddl_sql = read_file_streaming(ddl_path, errors='ignore')
                                insert_sql = read_file_streaming(insert_path, errors='ignore')
                                constraints_sql = ""
                                if constraints_path and os.path.exists(constraints_path):
                                    constraints_sql = read_file_streaming(constraints_path, errors='ignore')
                                source_meta = parse_kwdb_source(ddl_sql, insert_sql, constraints_sql)
                    except Exception as e:
                        logger.debug(f"Failed to parse source metadata: {e}")
                        source_meta = None
                    reports = []
                    # Always run counts + structure when validation is enabled
                    expected = {}
                    if source_meta is not None:
                        reports.append(validate_counts_against_source(self.db_executor, source_meta))
                        reports.append(validate_structure_against_source(self.db_executor, source_meta))
                    else:
                        # Without source dump, counts cannot be computed; run basic structure only
                        reports.append(validate_structure(self.db_executor))
                    # Fail pipeline if any report failed
                    if any(not r.ok for r in reports):
                        results['errors'].append('Validation failed')
                        # Write TXT report if requested
                        try:
                            conv_env = os.environ.get('KWDB_MIGRATE_CONVERSION_TIME')
                            conversion_time = float(conv_env) if conv_env else None
                            total_time = (
                                (conversion_time or 0.0)
                                + float(results.get('ddl_time', 0.0) or 0.0)
                                + float(results.get('insert_exec_time', 0.0) or 0.0)
                                + float(results.get('constraints_time', 0.0) or 0.0)
                            )
                            timings = {
                                'ddl_time': results.get('ddl_time', 0.0),
                                'insert_exec_time': results.get('insert_exec_time', 0.0),
                                'constraints_time': results.get('constraints_time', 0.0),
                                'total_time': total_time,
                            }
                            if conversion_time is not None:
                                timings['conversion_time'] = conversion_time
                            txt = render_report_text(reports, timings)
                            if report_flag:
                                out_dir = os.path.join(os.getcwd(), 'Migration_Report')
                                os.makedirs(out_dir, exist_ok=True)
                                try:
                                    from .db_executor import parse_connection_string
                                    db_name = parse_connection_string(self.db_executor.connection_string).get('database', 'database')
                                except Exception:
                                    db_name = 'database'
                                import time as _t
                                ts = _t.strftime('%Y%m%d_%H%M%S', _t.localtime())
                                fname = f"{db_name}_{ts}.txt"
                                # Use streaming write (though report files are typically small, this ensures consistency)
                                with open(os.path.join(out_dir, fname), 'w', encoding='utf-8') as f:
                                    # For small files, write directly is fine, but we use chunked write for consistency
                                    chunk_size = 1024 * 1024  # 1MB chunks
                                    for i in range(0, len(txt), chunk_size):
                                        f.write(txt[i:i + chunk_size])
                        except Exception:
                            pass
                        raise RuntimeError('Validation failed; see logs/report')
                    # Write TXT report on success if requested
                    try:
                        conv_env = os.environ.get('KWDB_MIGRATE_CONVERSION_TIME')
                        conversion_time = float(conv_env) if conv_env else None
                        total_time = (
                            (conversion_time or 0.0)
                            + float(results.get('ddl_time', 0.0) or 0.0)
                            + float(results.get('insert_exec_time', 0.0) or 0.0)
                            + float(results.get('constraints_time', 0.0) or 0.0)
                        )
                        timings = {
                            'ddl_time': results.get('ddl_time', 0.0),
                            'insert_exec_time': results.get('insert_exec_time', 0.0),
                            'constraints_time': results.get('constraints_time', 0.0),
                            'total_time': total_time,
                        }
                        if conversion_time is not None:
                            timings['conversion_time'] = conversion_time
                        txt = render_report_text(reports, timings)
                        if report_flag:
                            out_dir = os.path.join(os.getcwd(), 'Migration_Report')
                            os.makedirs(out_dir, exist_ok=True)
                            try:
                                from .db_executor import parse_connection_string
                                db_name = parse_connection_string(self.db_executor.connection_string).get('database', 'database')
                            except Exception:
                                db_name = 'database'
                            import time as _t
                            ts = _t.strftime('%Y%m%d_%H%M%S', _t.localtime())
                            fname = f"{db_name}_{ts}.txt"
                            # Use streaming write (though report files are typically small, this ensures consistency)
                            with open(os.path.join(out_dir, fname), 'w', encoding='utf-8') as f:
                                # For small files, write directly is fine, but we use chunked write for consistency
                                chunk_size = 1024 * 1024  # 1MB chunks
                                for i in range(0, len(txt), chunk_size):
                                    f.write(txt[i:i + chunk_size])
                            logger.info(f"Validation TXT report written to {out_dir}/{fname}")
                    except Exception as we:
                        logger.warning(f"Could not write TXT report: {we}")
            except Exception as e:
                logger.warning(f"Validation stage error: {e}")
            
            logger.info("\n" + "="*60)
            logger.info("Migration completed successfully!")
            logger.info("="*60)
            
        except (KeyboardInterrupt, SystemExit):
            # Handle manual interruption
            logger.warning("Migration interrupted by user")
            results["errors"].append("Migration interrupted by user")
            # Rollback transaction if active
            if use_transaction and transaction_active and main_conn:
                try:
                    main_conn.rollback()
                    transaction_active = False
                except Exception:
                    pass
            raise
        except Exception as e:
            logger.error(f"Migration failed: {e}", exc_info=True)
            results["errors"].append(str(e))
            # Rollback transaction if active and not already handled
            if use_transaction and transaction_active and main_conn:
                try:
                    main_conn.rollback()
                    transaction_active = False
                except Exception:
                    pass
            # Output diagnostic errors before cleanup
            if hasattr(self.db_executor, '_diagnostic_errors') and self.db_executor._diagnostic_errors:
                logger.info("\n" + "="*60)
                logger.info("Diagnostic Errors Summary")
                logger.info("="*60)
                for idx, diag in enumerate(self.db_executor._diagnostic_errors, 1):
                    logger.error(f"\n[{idx}] {diag}")
                logger.info("="*60 + "\n")
                # Clear diagnostic errors after output
                self.db_executor._diagnostic_errors = []
            # Don't raise here - let cleanup happen in finally
        finally:
            # Ensure transaction connection is properly closed
            if main_conn and transaction_active:
                try:
                    main_conn.rollback()
                    logger.warning("Transaction was still active in finally block - rolled back")
                except Exception:
                    pass
            if main_conn:
                try:
                    # Connection was used with explicit BEGIN, so we don't need to reset autocommit
                    # Just return it to pool
                    self.db_executor.pool.putconn(main_conn)
                except Exception:
                    try:
                        main_conn.close()
                    except Exception:
                        pass
            # Only cleanup resources if not already done (Kafka resources cleaned after INSERT stage)
            # This ensures DB connection is closed even if there was an error
            if self._cleanup_needed:
                try:
                    # If Kafka already cleaned, just close DB connection
                    # Otherwise do full cleanup (including Kafka)
                    if self._kafka_cleaned:
                        # Kafka already cleaned, just close DB
                        self._close_internal()
                    else:
                        # Full cleanup (including Kafka)
                        self._cleanup_resources()
                except Exception as e:
                    logger.warning(f"Error during final cleanup: {e}")
                finally:
                    self._cleanup_needed = False
        
        # Output all diagnostic errors at the end
        if hasattr(self.db_executor, '_diagnostic_errors') and self.db_executor._diagnostic_errors:
            logger.info("\n" + "="*60)
            logger.info("Diagnostic Errors Summary")
            logger.info("="*60)
            for idx, diag in enumerate(self.db_executor._diagnostic_errors, 1):
                logger.error(f"\n[{idx}] {diag}")
            logger.info("="*60 + "\n")
            # Clear diagnostic errors after output
            self.db_executor._diagnostic_errors = []
        
        return results
    
    def _close_internal(self):
        """Internal method to close connections."""
        try:
            if self.db_executor:
                self.db_executor.close()
        except Exception as e:
            logger.warning(f"Error closing db_executor: {e}")
        
        try:
            if self.producer:
                self.producer.close()
        except Exception as e:
            logger.warning(f"Error closing producer: {e}")
        
        # Consumer doesn't need explicit close (handled per table)
    
    def close(self):
        """Close all connections."""
        if not self._closed:
            self._close_internal()
            self._closed = True
    
    def cleanup_topics(self):
        """Manually cleanup Kafka topics (can be called externally)."""
        if self.producer:
            self.producer.cleanup_topics()
    
    def _run_streaming_pipeline(
        self,
        table_inserts: Dict[str, List[str]],
        execute_sql,
        error_event=None,
        on_error=None,
    ) -> tuple[Dict[str, int], Dict[str, any]]:
        """
        Run streaming producer-consumer pipeline: each table has a producer thread
        that sends messages while a consumer thread consumes them in parallel.
        
        Args:
            table_inserts: Dictionary mapping table names to their INSERT statements
            execute_sql: Function to execute SQL statements
            
        Returns:
            Tuple of (producer_stats, consumer_stats)
        """
        table_names = list(table_inserts.keys())
        max_workers = self.max_parallel_consumers or min(len(table_names), 10)
        
        producer_stats: Dict[str, int] = {}
        consumer_stats: Dict[str, any] = {}
        
        # Function to run producer-consumer pipeline for a single table
        def run_table_pipeline(table_name: str, insert_statements: List[str]):
            """Run producer and multiple consumers for a single table in parallel threads."""
            import threading
            
            # Start consumers first (they will wait for messages)
            # Use multiple consumers per table for better parallelism
            consumer_threads = []
            consumer_results = []
            
            def run_consumer(consumer_id: int):
                """Consumer thread: consume and execute messages."""
                consumer_stats = None
                try:
                    # Check if error already detected before starting
                    if error_event and error_event.is_set():
                        logger.warning(f"Consumer {consumer_id} for table '{table_name}' cancelled due to error")
                        from .kafka_consumer import ConsumerStats
                        consumer_stats = ConsumerStats(
                            table_name=table_name,
                            errors=1,
                            end_time=time.time(),
                        )
                        consumer_results.append(consumer_stats)
                        return
                    
                    # Create a unique consumer group per consumer instance for this table
                    # This allows multiple consumers to consume from different partitions
                    stats = self.consumer.process_table_messages(
                        table_name=table_name,
                        execute_sql=execute_sql,
                        max_retries=self.max_retries,
                        batch_commit_size=10,
                        error_event=error_event,  # Pass error event to consumer
                    )
                    consumer_stats = stats
                    
                    # Check for errors after processing
                    if consumer_stats and consumer_stats.errors > 0:
                        logger.error(f"Consumer {consumer_id} for table '{table_name}' reported {consumer_stats.errors} errors")
                        if error_event and on_error:
                            on_error()  # Trigger immediate cleanup
                except Exception as e:
                    logger.error(f"Consumer {consumer_id} error for table '{table_name}': {e}")
                    from .kafka_consumer import ConsumerStats
                    consumer_stats = ConsumerStats(
                        table_name=table_name,
                        errors=1,
                        end_time=time.time(),
                    )
                    if error_event and on_error:
                        on_error()  # Trigger immediate cleanup
                finally:
                    consumer_results.append(consumer_stats)
            
            # Start multiple consumer threads if configured, based on precomputed partitions
            desired_partitions = 1
            # Read precomputed partitions mapping from controller if available
            try:
                mapping = getattr(self, "_table_to_partitions", None)
                if isinstance(mapping, dict):
                    desired_partitions = max(1, int(mapping.get(table_name, 1)))
                else:
                    desired_partitions = 1
            except Exception:
                desired_partitions = 1
            num_consumers = desired_partitions
            if num_consumers > 1:
                logger.info(f"Starting {num_consumers} consumers for table '{table_name}' (partitions: {desired_partitions})")
            else:
                logger.info(f"Starting 1 consumer for table '{table_name}' (partitions: {desired_partitions})")
            
            for i in range(num_consumers):
                consumer_thread = threading.Thread(
                    target=run_consumer,
                    args=(i,),
                    daemon=False,
                    name=f"Consumer-{table_name}-{i}"
                )
                consumer_thread.start()
                consumer_threads.append(consumer_thread)
            
            # Wait a bit for consumers to initialize
            time.sleep(0.5)
            
            # Run producer (main thread)
            try:
                sent_count = self.producer.send_table_messages_async(
                    table_name=table_name,
                    insert_statements=insert_statements,
                    wait_for_send=False,  # Async mode for better throughput
                    create_topic=False,  # Topics already created
                )
                logger.info(f"✓ Producer completed for table '{table_name}': {sent_count} batches sent")
            except Exception as e:
                logger.error(f"Producer error for table '{table_name}': {e}")
                sent_count = 0
            
            # Wait for all consumers to finish
            for consumer_thread in consumer_threads:
                consumer_thread.join(timeout=3600)  # 1 hour timeout
            
            # Aggregate consumer stats from all consumers
            if consumer_results:
                from .kafka_consumer import ConsumerStats
                # Combine stats from all consumers
                total_batches = sum(cs.batches_processed for cs in consumer_results if cs)
                total_rows = sum(cs.rows_inserted for cs in consumer_results if cs)
                total_errors = sum(cs.errors for cs in consumer_results if cs)
                # Use the longest duration
                durations = [cs.duration for cs in consumer_results if cs]
                max_duration = max(durations) if durations else 0.0
                
                aggregated_stats = ConsumerStats(
                    table_name=table_name,
                    batches_processed=total_batches,
                    rows_inserted=total_rows,
                    errors=total_errors,
                    start_time=min((cs.start_time for cs in consumer_results if cs and cs.start_time), default=None),
                    end_time=max((cs.end_time for cs in consumer_results if cs and cs.end_time), default=None),
                )
            else:
                logger.error(f"No consumers completed for table '{table_name}'")
                from .kafka_consumer import ConsumerStats
                aggregated_stats = ConsumerStats(
                    table_name=table_name,
                    errors=1,
                    end_time=time.time(),
                )
            
            return table_name, sent_count, aggregated_stats
        
        # Run all tables in parallel using ThreadPoolExecutor
        # Prioritize heavy tables first (more statements) so large topics start earlier
        logger.info(f"Starting streaming pipeline for {len(table_names)} tables with {max_workers} workers")
        
        # Sort tables by descending number of statements to prioritize heavy tables
        ordered_tables = sorted(
            table_inserts.items(),
            key=lambda kv: len(kv[1]),
            reverse=True,
        )
        logger.debug(
            "Producer start order (heavy first): " +
            ", ".join(f"{t}({len(stmts)})" for t, stmts in ordered_tables)
        )
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(run_table_pipeline, table_name, insert_statements): table_name
                for table_name, insert_statements in ordered_tables
            }
            
            for future in as_completed(futures):
                # Check if error detected, cancel remaining futures
                if error_event and error_event.is_set():
                    logger.warning("Error detected, cancelling remaining table pipelines...")
                    for remaining_future in futures:
                        if not remaining_future.done():
                            remaining_future.cancel()
                    break
                
                table_name = futures[future]
                try:
                    result_table_name, prod_count, cons_stats = future.result()
                    producer_stats[result_table_name] = prod_count
                    consumer_stats[result_table_name] = cons_stats
                    
                    # Check for errors in completed table
                    if cons_stats and cons_stats.errors > 0:
                        logger.error(f"Table '{result_table_name}' has {cons_stats.errors} errors")
                        if error_event and on_error:
                            on_error()  # Trigger immediate cleanup
                            break
                except Exception as e:
                    logger.error(f"Error in streaming pipeline for table '{table_name}': {e}")
                    producer_stats[table_name] = 0
                    from .kafka_consumer import ConsumerStats
                    consumer_stats[table_name] = ConsumerStats(
                        table_name=table_name,
                        errors=1,
                        end_time=time.time(),
                    )
                    if error_event and on_error:
                        on_error()  # Trigger immediate cleanup
                        break
        
        # Flush producer to ensure all messages are sent
        self.producer.flush_producer()
        
        return producer_stats, consumer_stats
    
    def _validate_foreign_key_integrity(self, constraints_sql: str) -> None:
        """
        Validate foreign key integrity before adding constraints.
        Checks if all foreign key references exist in the referenced tables.
        
        Args:
            constraints_sql: Constraints SQL statements
            
        Raises:
            RuntimeError: If foreign key violations are found
        """
        import re
        
        # Parse foreign key constraints from SQL
        fk_pattern = r'ALTER\s+TABLE\s+["\']?(\w+)["\']?\s+ADD\s+CONSTRAINT\s+\w+\s+FOREIGN\s+KEY\s+\(([^)]+)\)\s+REFERENCES\s+["\']?(\w+)["\']?\s+\(([^)]+)\)'
        
        violations = []
        
        for match in re.finditer(fk_pattern, constraints_sql, re.IGNORECASE):
            child_table = match.group(1)
            child_columns = [col.strip().strip('"\'') for col in match.group(2).split(',')]
            parent_table = match.group(3)
            parent_columns = [col.strip().strip('"\'') for col in match.group(4).split(',')]
            
            if len(child_columns) != len(parent_columns):
                logger.warning(f"Skipping FK validation for {child_table}->{parent_table}: column count mismatch")
                continue
            
            # Build validation query
            # Check for orphaned foreign keys (child references that don't exist in parent)
            child_cols_quoted = ', '.join(f'"{col}"' for col in child_columns)
            parent_cols_quoted = ', '.join(f'"{col}"' for col in parent_columns)
            
            # For multi-column foreign keys, we need to check all combinations
            join_conditions = ' AND '.join(
                f'child."{child_columns[i]}" = parent."{parent_columns[i]}"'
                for i in range(len(child_columns))
            )
            
            # For single column FK, use the column directly; for multi-column, use concatenation
            if len(child_columns) == 1:
                value_expr = f'child."{child_columns[0]}"::text'
            else:
                value_expr = "CONCAT_WS('|', " + ', '.join(f'child."{col}"::text' for col in child_columns) + ")"
            
            validation_query = f'''
                SELECT COUNT(*) as orphan_count
                FROM "{child_table}" child
                WHERE NOT EXISTS (
                    SELECT 1 FROM "{parent_table}" parent
                    WHERE {join_conditions}
                )
            '''
            
            try:
                conn = self.db_executor.pool.getconn()
                try:
                    with conn.cursor() as cur:
                        cur.execute(validation_query)
                        result = cur.fetchone()
                        orphan_count = result[0] if result else 0
                        
                        if orphan_count > 0:
                            violations.append(
                                f'Table "{child_table}" has {orphan_count} orphaned foreign key(s) '
                                f'referencing "{parent_table}".'
                            )
                finally:
                    self.db_executor.pool.putconn(conn)
            except Exception as e:
                logger.warning(f"Error validating FK {child_table}->{parent_table}: {e}")
                # Don't fail on validation errors, just log them
        
        if violations:
            error_msg = "\n".join(f"  - {v}" for v in violations)
            raise RuntimeError(f"Foreign key integrity violations found:\n{error_msg}")

    def _ensure_kafka_available(self, retries: int = 3, delay_sec: float = 1.0) -> None:
        """
        Best-effort check that Kafka is reachable before heavy processing.
        Raises RuntimeError if brokers are not available.
        """
        last_err = None
        for _ in range(max(1, retries)):
            try:
                # Use admin client to list topics as a lightweight health check
                if self.producer and getattr(self.producer, 'admin_client', None):
                    # kafka-python AdminClient may raise if no brokers available
                    # list_topics() in kafka-python doesn't accept a timeout kwarg
                    _ = self.producer.admin_client.list_topics()
                    return
            except Exception as e:
                last_err = e
                import time as _t
                _t.sleep(max(0.1, delay_sec))
        raise RuntimeError(
            "No Kafka brokers available at configured servers. "
            "Please ensure the broker is running and advertised.listeners points to this host:port."
            + (f" Last error: {last_err}" if last_err else "")
        )
    
    def _send_inserts_from_file_streaming(
        self, 
        insert_file_path: Path, 
        results: Dict[str, any],
        use_transaction: bool = False,
        checkpoint: Optional[Dict[str, set]] = None,
        ddl_sql: str = ""
    ) -> None:
        """
        Stream INSERT statements from file and send to Kafka without loading entire file into memory.
        
        Args:
            insert_file_path: Path to INSERT SQL file
            results: Results dictionary to update
            use_transaction: Whether using transaction mode
            checkpoint: Checkpoint dictionary for rollback (if using transaction mode)
            ddl_sql: DDL SQL for rollback (if using transaction mode)
        """
        from collections import defaultdict
        
        # First pass: stream through file to count statements per table and create topics
        logger.info("First pass: Counting INSERT statements per table...")
        table_counts: Dict[str, int] = defaultdict(int)
        canon_map: Dict[str, str] = {}  # lowercase -> canonical case
        
        chunk_size = 1024 * 1024  # 1MB chunks
        buffer = ""
        
        with open(insert_file_path, 'r', encoding='utf-8') as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                
                buffer += chunk
                
                # Process complete statements from buffer
                while True:
                    end_pos = buffer.find(');')
                    if end_pos == -1:
                        # No complete statement, break to read more
                        if len(buffer) > 10 * 1024 * 1024:  # 10MB buffer limit
                            # Find last safe split
                            last_split = buffer.rfind(');')
                            if last_split > 0:
                                buffer = buffer[last_split + 2:]
                            else:
                                buffer = ""  # Clear buffer if too large
                        break
                    
                    # Found end of statement
                    stmt = buffer[:end_pos + 2].strip()
                    buffer = buffer[end_pos + 2:]
                    
                    if stmt and stmt.upper().startswith('INSERT'):
                        # Extract table name
                        table_name = self.producer._parse_table_name(stmt)
                        if table_name:
                            key = table_name.lower()
                            if key not in canon_map:
                                canon_map[key] = table_name
                            table_counts[canon_map[key]] += 1
        
        # Process remaining buffer
        if buffer.strip():
            stmt = buffer.strip()
            if stmt.upper().startswith('INSERT'):
                if not stmt.endswith(');'):
                    stmt += ');'
                table_name = self.producer._parse_table_name(stmt)
                if table_name:
                    key = table_name.lower()
                    if key not in canon_map:
                        canon_map[key] = table_name
                    table_counts[canon_map[key]] += 1
        
        if not table_counts:
            logger.warning("No INSERT statements found in file")
            results["inserts_sent"] = True
            results["inserts_completed"] = True
            return
        
        logger.info(f"Found {sum(table_counts.values())} INSERT statements in {len(table_counts)} tables")
        for table, count in table_counts.items():
            logger.info(f"  Table '{table}': {count} statements")
        
        # Create topics based on counts
        MAX_PARTITIONS = 6
        table_to_partitions: Dict[str, int] = {}
        for table, count in table_counts.items():
            desired_partitions = (count + 49) // 50 if count > 0 else 1
            desired_partitions = min(max(desired_partitions, 1), MAX_PARTITIONS)
            table_to_partitions[table] = desired_partitions
            logger.info(f"Planned topic: {self.producer.topic_prefix}_{table} partitions={desired_partitions} (messages={count})")
        
        # Bulk create topics
        try:
            self.producer.create_kafka_topics_bulk(table_to_partitions)
        except Exception as e:
            logger.warning(f"Bulk topic creation had issues: {e}")
        import time as _t
        _t.sleep(2)
        
        # Auto-scale DB connection pool
        try:
            total_consumers_planned = sum(max(1, int(p or 1)) for p in table_to_partitions.values())
            desired_max_pool = max(self.db_executor.max_connections, int(total_consumers_planned * 1.2) + 2)
            desired_min_pool = max(self.db_executor.min_connections, min(2, desired_max_pool))
            if desired_max_pool > self.db_executor.max_connections:
                logger.info(
                    f"Scaling DB connection pool for INSERT stage: "
                    f"planned_consumers={total_consumers_planned}, "
                    f"old_pool={self.db_executor.min_connections}-{self.db_executor.max_connections} -> "
                    f"new_pool={desired_min_pool}-{desired_max_pool}"
                )
                if self.db_executor.pool:
                    self.db_executor.pool.closeall()
                from psycopg2.pool import ThreadedConnectionPool
                from .db_executor import parse_connection_string
                conn_params = parse_connection_string(self.db_executor.connection_string)
                self.db_executor.pool = ThreadedConnectionPool(
                    desired_min_pool,
                    desired_max_pool,
                    host=conn_params['host'],
                    port=conn_params['port'],
                    user=conn_params['user'],
                    password=conn_params['password'],
                    database=conn_params['database'],
                    sslmode=conn_params.get('sslmode', 'disable'),
                )
                self.db_executor.min_connections = desired_min_pool
                self.db_executor.max_connections = desired_max_pool
                logger.info("✓ Connection pool scaled up for INSERT stage")
        except Exception as e:
            logger.warning(f"Failed to auto-scale DB connection pool: {e}")
        
        # Store partition mapping for consumer threads
        self._table_to_partitions = table_to_partitions
        
        # Stage 3: Parallel producer-consumer pipeline for each table (same structure as memory mode)
        logger.info("\n" + "="*60)
        logger.info("Stage 3: Streaming producer-consumer pipeline (parallel)")
        logger.info("="*60)
        logger.info("Starting streaming mode: producers send while consumers consume in parallel")
        
        # Execute SQL callback - attach db_executor for batch execution
        def execute_insert_sql(sql: str):
            self.db_executor.execute_sql(sql)
        
        # Attach db_executor to callback so consumer can use execute_sql_batch
        execute_insert_sql.__self__ = type('obj', (object,), {'execute_sql_batch': self.db_executor.execute_sql_batch})()
        # Alternative: attach directly
        execute_insert_sql.db_executor = self.db_executor
        
        # Start streaming producer-consumer pipeline for all tables in parallel
        # Use a shared error flag to detect errors immediately
        import threading
        error_detected = threading.Event()
        error_lock = threading.Lock()
        
        def handle_insert_error():
            """Handle INSERT error: immediately cleanup and rollback."""
            if error_detected.is_set():
                return  # Already handling error
            
            with error_lock:
                if error_detected.is_set():
                    return
                error_detected.set()
            
            logger.error("✗ INSERT error detected - immediately stopping and cleaning up...")
            results["inserts_completed"] = False
            
            # Immediately cleanup Kafka resources
            try:
                logger.info("Cleaning up Kafka resources immediately...")
                self._cleanup_kafka_resources()
                logger.info("✓ Kafka resources cleaned up")
            except Exception as kafka_err:
                logger.warning(f"Error cleaning up Kafka: {kafka_err}")
            
            # CRITICAL: Rollback to checkpoint if checkpoint exists
            if checkpoint:
                logger.error("✗ INSERT stage failed - rolling back to checkpoint")
                try:
                    self._rollback_to_checkpoint(checkpoint, ddl_sql)
                except Exception as rollback_err:
                    logger.error(f"Error during rollback: {rollback_err}", exc_info=True)
        
        # Run streaming pipeline with file-based producer (same structure as _run_streaming_pipeline)
        try:
            producer_stats, consumer_stats = self._run_streaming_pipeline_from_file(
                insert_file_path=insert_file_path,
                table_counts=table_counts,
                canon_map=canon_map,
                table_to_partitions=table_to_partitions,
                execute_sql=execute_insert_sql,
                error_event=error_detected,
                on_error=handle_insert_error,
            )
        except Exception as pipeline_err:
            # Pipeline error - trigger cleanup and rollback
            logger.error(f"INSERT pipeline failed: {pipeline_err}")
            handle_insert_error()
            # CRITICAL: Ensure rollback happens even if handle_insert_error didn't (e.g., if error_detected was already set)
            if checkpoint:
                logger.error("✗ INSERT pipeline failed - rolling back to checkpoint")
                try:
                    self._rollback_to_checkpoint(checkpoint, ddl_sql)
                except Exception as rollback_err:
                    logger.error(f"Error during rollback: {rollback_err}", exc_info=True)
            raise RuntimeError(f"INSERT pipeline failed: {pipeline_err}")
        
        results["producer_stats"] = producer_stats
        results["consumer_stats"] = {
            name: {
                "batches_processed": stats.batches_processed,
                "rows_inserted": stats.rows_inserted,
                "errors": stats.errors,
                "duration": stats.duration,
            }
            for name, stats in consumer_stats.items()
        }
        
        # Check for errors after pipeline completes
        if error_detected.is_set() or any(v.get("errors", 0) for v in results["consumer_stats"].values()):
            # Ensure cleanup happens
            if not error_detected.is_set():
                handle_insert_error()
            # CRITICAL: Ensure rollback happens if checkpoint exists
            if checkpoint:
                logger.error("✗ INSERT stage failed - rolling back to checkpoint")
                try:
                    self._rollback_to_checkpoint(checkpoint, ddl_sql)
                except Exception as rollback_err:
                    logger.error(f"Error during rollback: {rollback_err}", exc_info=True)
            raise RuntimeError("Consumer errors detected, aborting before constraints")
        
        results["inserts_sent"] = True
        results["inserts_completed"] = True
        logger.info("✓ All INSERT statements executed")
    
    def _run_streaming_pipeline_from_file(
        self,
        insert_file_path: Path,
        table_counts: Dict[str, int],
        canon_map: Dict[str, str],
        table_to_partitions: Dict[str, int],
        execute_sql,
        error_event=None,
        on_error=None,
    ) -> tuple[Dict[str, int], Dict[str, any]]:
        """
        Run streaming producer-consumer pipeline from file (same structure as _run_streaming_pipeline).
        Streams INSERT statements from file and sends to Kafka without loading entire file into memory.
        
        Args:
            insert_file_path: Path to INSERT SQL file
            table_counts: Dictionary mapping table names to their statement counts
            canon_map: Dictionary mapping lowercase table names to canonical case
            table_to_partitions: Dictionary mapping table names to partition counts
            execute_sql: Function to execute SQL statements
            error_event: Optional threading.Event to signal errors
            on_error: Optional callback function for error handling
            
        Returns:
            Tuple of (producer_stats, consumer_stats)
        """
        from collections import defaultdict
        
        table_names = list(table_counts.keys())
        max_workers = self.max_parallel_consumers or min(len(table_names), 10)
        
        producer_stats: Dict[str, int] = {}
        consumer_stats: Dict[str, any] = {}
        
        # Create producer_done_event for each table to signal when producer has finished sending all data
        # This must be created before consumers start so they can access it
        producer_done_events: Dict[str, threading.Event] = {}
        for table_name in table_names:
            producer_done_events[table_name] = threading.Event()
        
        # Function to run producer-consumer pipeline for a single table (from file)
        # Same structure as _run_streaming_pipeline, but consumers are started separately
        def run_table_pipeline_from_file(table_name: str):
            """Run producer and multiple consumers for a single table in parallel threads (same structure as _run_streaming_pipeline)."""
            import threading
            
            # Start consumers first (they will wait for messages)
            # Use multiple consumers per table for better parallelism
            consumer_threads = []
            consumer_results = []
            
            def run_consumer(consumer_id: int):
                """Consumer thread: consume and execute messages."""
                consumer_stats = None
                try:
                    # Check if error already detected before starting
                    if error_event and error_event.is_set():
                        logger.warning(f"Consumer {consumer_id} for table '{table_name}' cancelled due to error")
                        from .kafka_consumer import ConsumerStats
                        consumer_stats = ConsumerStats(
                            table_name=table_name,
                            errors=1,
                            end_time=time.time(),
                        )
                        consumer_results.append(consumer_stats)
                        return
                    
                    # Create a unique consumer group per consumer instance for this table
                    # This allows multiple consumers to consume from different partitions
                    # Get producer_done_event for this table (will be created before consumers start)
                    producer_done_event = producer_done_events.get(table_name)
                    stats = self.consumer.process_table_messages(
                        table_name=table_name,
                        execute_sql=execute_sql,
                        max_retries=self.max_retries,
                        batch_commit_size=10,
                        producer_done_event=producer_done_event,  # Pass producer_done_event to consumer
                        error_event=error_event,  # Pass error event to consumer
                    )
                    consumer_stats = stats
                    
                    # Check for errors after processing
                    if consumer_stats and consumer_stats.errors > 0:
                        logger.error(f"Consumer {consumer_id} for table '{table_name}' reported {consumer_stats.errors} errors")
                        if error_event and on_error:
                            on_error()  # Trigger immediate cleanup
                except Exception as e:
                    logger.error(f"Consumer {consumer_id} error for table '{table_name}': {e}")
                    from .kafka_consumer import ConsumerStats
                    consumer_stats = ConsumerStats(
                        table_name=table_name,
                        errors=1,
                        end_time=time.time(),
                    )
                    if error_event and on_error:
                        on_error()  # Trigger immediate cleanup
                finally:
                    consumer_results.append(consumer_stats)
            
            # Start multiple consumer threads if configured, based on precomputed partitions
            desired_partitions = table_to_partitions.get(table_name, 1)
            num_consumers = desired_partitions
            if num_consumers > 1:
                logger.info(f"Starting {num_consumers} consumers for table '{table_name}' (partitions: {desired_partitions})")
            else:
                logger.info(f"Starting 1 consumer for table '{table_name}' (partitions: {desired_partitions})")
            
            for i in range(num_consumers):
                consumer_thread = threading.Thread(
                    target=run_consumer,
                    args=(i,),
                    daemon=False,
                    name=f"Consumer-{table_name}-{i}"
                )
                consumer_thread.start()
                consumer_threads.append(consumer_thread)
            
            # Return consumer threads and results for later aggregation
            # Producer will be handled separately - all tables share one file stream
            return consumer_threads, consumer_results
        
        # Start all consumers first (same structure as _run_streaming_pipeline)
        # Store consumer threads and results for each table
        table_consumer_data = {}
        
        for table_name in table_names:
            if error_event and error_event.is_set():
                break
            consumer_threads, consumer_results = run_table_pipeline_from_file(table_name)
            table_consumer_data[table_name] = {
                'threads': consumer_threads,
                'results': consumer_results,
            }
        
        # Wait a bit for all consumers to initialize (same as _run_streaming_pipeline)
        time.sleep(0.5)
        
        # Multi-threaded producer architecture:
        # - Main thread: reads file and parses statements, puts them into per-table queues
        # - Producer worker threads: each thread handles one or more tables, sends messages to Kafka
        chunk_size = 1024 * 1024  # 1MB chunks
        batch_size = 50  # Send in batches of 50 statements per table
        
        # Create thread-safe queues for each table
        # Use fixed queue size of 1000 statements for all tables to prevent blocking
        table_queues: Dict[str, queue.Queue] = {}
        queue_max_sizes: Dict[str, int] = {}  # Track max size for each queue for monitoring
        max_queue_size = 20 * batch_size  # 1000 statements (20 * 50)
        for table_name in table_names:
            table_queues[table_name] = queue.Queue(maxsize=max_queue_size)
            queue_max_sizes[table_name] = max_queue_size
            logger.info(f"Created queue for table '{table_name}' with maxsize={max_queue_size}")
        
        # Track producer worker threads and their completion
        producer_threads = []
        producer_thread_stats = {}  # Dict[table_name, Dict[str, int]]
        producer_thread_lock = threading.Lock()
        file_reading_done = threading.Event()
        # producer_done_events already created above before consumers start
        
        def producer_worker(table_name: str):
            """Producer worker thread: consumes statements from queue and sends to Kafka."""
            table_queue = table_queues[table_name]
            local_buffer = []
            local_stats = 0
            empty_polls = 0
            all_data_read = False  # Flag to track if all data for this table has been read (FLUSH_NOW received)
            
            logger.info(f"Producer worker thread started for table '{table_name}'")
            
            def send_buffer_immediately(buffer_to_send: List[str], reason: str = ""):
                """Helper function to send buffer immediately, regardless of size."""
                if not buffer_to_send:
                    return
                try:
                    send_start = time.time()
                    logger.info(f"Producer worker for table '{table_name}' sending {len(buffer_to_send)} statements immediately (reason: {reason})...")
                    sent_batches = self.producer.send_table_messages_async(
                        table_name,
                        buffer_to_send,
                        wait_for_send=False,
                        create_topic=False,
                        flush_immediately=False,
                    )
                    send_duration = time.time() - send_start
                    with producer_thread_lock:
                        producer_stats[table_name] = producer_stats.get(table_name, 0) + len(buffer_to_send)
                    logger.info(
                        f"Producer worker for table '{table_name}' sent {len(buffer_to_send)} statements immediately "
                        f"(reason: {reason}, batches: {sent_batches}, total processed: {local_stats}, send duration: {send_duration:.3f}s)"
                    )
                except Exception as e:
                    logger.error(f"Error sending buffer for table '{table_name}': {e}", exc_info=True)
                    if error_event:
                        error_event.set()
                    raise
            
            try:
                while True:
                    try:
                        # Get statement from queue with timeout
                        # This allows checking if file reading is done
                        try:
                            stmt = table_queue.get(timeout=1.0)
                            empty_polls = 0  # Reset counter when we get a statement
                        except queue.Empty:
                            empty_polls += 1
                            # If all data is read and queue is empty, send remaining buffer and exit
                            # CRITICAL: Only exit when both conditions are met:
                            # 1. All data has been read (all_data_read = True OR sentinel received)
                            # 2. Queue is completely empty (no more data to process)
                            if all_data_read and table_queue.empty():
                                if local_buffer:
                                    send_buffer_immediately(local_buffer, "all data read and queue empty")
                                    local_buffer = []
                                
                                # CRITICAL: Flush producer to ensure all messages are sent before signaling done
                                try:
                                    logger.info(f"Producer worker for table '{table_name}' flushing producer before exit...")
                                    self.producer.flush_producer()
                                    logger.info(f"Producer worker for table '{table_name}' producer flushed successfully")
                                except Exception as flush_err:
                                    logger.error(f"Error flushing producer for table '{table_name}': {flush_err}", exc_info=True)
                                
                                logger.info(f"Producer worker for table '{table_name}' finished: all data read and queue empty (processed {local_stats} statements)")
                                # Signal that producer has finished sending all data for THIS SPECIFIC TABLE
                                # This will only affect consumers for this table, not other tables
                                producer_done_events[table_name].set()
                                logger.info(f"Producer worker for table '{table_name}' set producer_done_event (all data read, queue empty, producer flushed)")
                                break
                            # Check if file reading is done and queue is empty
                            # This is a fallback for cases where sentinel wasn't received but file reading is done
                            if file_reading_done.is_set() and table_queue.empty() and not all_data_read:
                                if local_buffer:
                                    send_buffer_immediately(local_buffer, "file reading done and queue empty")
                                    local_buffer = []
                                
                                # CRITICAL: Flush producer to ensure all messages are sent before signaling done
                                try:
                                    logger.info(f"Producer worker for table '{table_name}' flushing producer before exit...")
                                    self.producer.flush_producer()
                                    logger.info(f"Producer worker for table '{table_name}' producer flushed successfully")
                                except Exception as flush_err:
                                    logger.error(f"Error flushing producer for table '{table_name}': {flush_err}", exc_info=True)
                                
                                logger.info(f"Producer worker for table '{table_name}' finished: file reading done and queue empty (processed {local_stats} statements)")
                                # Signal that producer has finished sending all data for THIS SPECIFIC TABLE
                                producer_done_events[table_name].set()
                                logger.info(f"Producer worker for table '{table_name}' set producer_done_event (file reading done, queue empty, producer flushed)")
                                break
                            # Log if we've been waiting a long time (every 60 seconds)
                            if empty_polls % 60 == 0 and empty_polls > 0:
                                queue_size = table_queue.qsize()
                                queue_max_size = queue_max_sizes.get(table_name, 10 * batch_size)
                                queue_usage_rate = queue_size / queue_max_size if queue_max_size > 0 else 0
                                logger.warning(
                                    f"Producer worker for table '{table_name}' waiting for data "
                                    f"(empty polls: {empty_polls}, queue size: {queue_size}/{queue_max_size}, "
                                    f"usage: {queue_usage_rate*100:.1f}%)"
                                )
                            continue
                        
                        # Check for sentinel value (None) indicating end of data
                        if stmt is None:
                            # Sentinel received - all data has been queued
                            # But we need to continue processing remaining items in queue before exiting
                            all_data_read = True
                            queue_size_at_sentinel = table_queue.qsize()
                            logger.info(
                                f"Producer worker for table '{table_name}' received sentinel "
                                f"(local_buffer size: {len(local_buffer)}, queue size: {queue_size_at_sentinel}, total processed: {local_stats})"
                            )
                            
                            # Send current buffer immediately if it has any data
                            if local_buffer:
                                send_buffer_immediately(local_buffer, "received sentinel")
                                local_buffer = []
                            
                            table_queue.task_done()
                            
                            # IMPORTANT: Continue processing remaining items in queue
                            # Don't break immediately - process all queued data first
                            # Only set producer_done_event when queue is completely empty
                            if queue_size_at_sentinel == 0:
                                # Queue is empty, all data has been processed
                                # CRITICAL: Flush producer to ensure all messages are sent before signaling done
                                try:
                                    logger.info(f"Producer worker for table '{table_name}' flushing producer after sentinel...")
                                    self.producer.flush_producer()
                                    logger.info(f"Producer worker for table '{table_name}' producer flushed successfully")
                                except Exception as flush_err:
                                    logger.error(f"Error flushing producer for table '{table_name}': {flush_err}", exc_info=True)
                                
                                # Signal that producer has finished sending all data for this table
                                producer_done_events[table_name].set()
                                logger.info(f"Producer worker for table '{table_name}' set producer_done_event (sentinel received, queue empty, producer flushed)")
                                break
                            else:
                                logger.info(
                                    f"Producer worker for table '{table_name}' will continue processing {queue_size_at_sentinel} remaining items in queue after sentinel"
                                )
                            continue
                        
                        # Check for flush signal (string "FLUSH_NOW") indicating all data for this table is read
                        if stmt == "FLUSH_NOW":
                            # All data for this table has been read
                            all_data_read = True
                            queue_size_at_flush = table_queue.qsize()
                            logger.info(
                                f"Producer worker for table '{table_name}' received FLUSH_NOW signal "
                                f"(local_buffer size: {len(local_buffer)}, queue size: {queue_size_at_flush}, total processed: {local_stats})"
                            )
                            
                            # Send current buffer immediately if it has any data (even if < 50)
                            if local_buffer:
                                send_buffer_immediately(local_buffer, "FLUSH_NOW received")
                                local_buffer = []
                            
                            table_queue.task_done()
                            # Continue processing remaining items in queue (if any)
                            # After FLUSH_NOW, we'll send immediately when queue becomes empty
                            continue
                        
                        local_buffer.append(stmt)
                        local_stats += 1
                        
                        # Monitor queue size after consuming
                        queue_size_after = table_queue.qsize()
                        queue_max_size = queue_max_sizes.get(table_name, 10 * batch_size)
                        queue_usage_rate = queue_size_after / queue_max_size if queue_max_size > 0 else 0
                        
                        # Log first few statements received by producer worker
                        if local_stats <= 3:
                            logger.debug(f"Producer worker for table '{table_name}' received statement {local_stats} (queue size: {queue_size_after}/{queue_max_size}, usage: {queue_usage_rate*100:.1f}%)")
                        
                        # Send batch when:
                        # 1. Buffer reaches batch_size (50 statements), OR
                        # 2. All data is read (FLUSH_NOW received) and queue is empty (send immediately even if < 50)
                        should_flush = len(local_buffer) >= batch_size
                        # Check if all data is read and queue is now empty (after consuming this statement)
                        should_flush_immediately = all_data_read and table_queue.empty() and len(local_buffer) > 0
                        
                        if should_flush or should_flush_immediately:
                            # Log if sending immediately due to all data read
                            if should_flush_immediately and not should_flush:
                                logger.info(
                                    f"Producer worker for table '{table_name}' sending {len(local_buffer)} statements immediately "
                                    f"(all data read, queue empty, batch < {batch_size})"
                                )
                            send_start_time = time.time()
                            try:
                                # CRITICAL: True streaming - async send without any flush during streaming
                                # All tables share the same producer instance, so producer.send() may have internal lock
                                # We avoid flush during streaming to prevent blocking other tables
                                # Flush only happens at the end when producer is done
                                
                                # Log before sending to verify producer is actually sending
                                logger.debug(f"Producer worker for table '{table_name}' sending {len(local_buffer)} statements to Kafka...")
                                
                                sent_batches = self.producer.send_table_messages_async(
                                    table_name,
                                    local_buffer,
                                    wait_for_send=False,  # Don't wait for send completion
                                    create_topic=False,
                                    flush_immediately=False,  # NO FLUSH during streaming - prevents blocking
                                )
                                
                                send_duration = time.time() - send_start_time
                                with producer_thread_lock:
                                    producer_stats[table_name] = producer_stats.get(table_name, 0) + len(local_buffer)
                                
                                # Log every send to verify messages are actually being sent
                                logger.info(
                                    f"Producer worker for table '{table_name}' sent {len(local_buffer)} statements "
                                    f"(batches: {sent_batches}, duration: {send_duration:.3f}s, "
                                    f"total processed: {local_stats}, queue: {queue_size_after}/{queue_max_size})"
                                )
                                
                                # Log slow sends for monitoring (but DO NOT flush - that would block all tables)
                                if send_duration > 0.5:
                                    logger.warning(
                                        f"Producer worker for table '{table_name}' slow async send: "
                                        f"{len(local_buffer)} statements in {send_duration:.2f}s "
                                        f"(queue: {queue_size_after}/{queue_max_size})"
                                    )
                            except Exception as send_error:
                                send_duration = time.time() - send_start_time
                                logger.error(
                                    f"Producer worker for table '{table_name}' send failed after {send_duration:.2f}s: {send_error} "
                                    f"(queue size: {queue_size_after}/{queue_max_size}, usage: {queue_usage_rate*100:.1f}%)",
                                    exc_info=True
                                )
                                # Don't flush on error - that would block all other tables
                                raise
                            
                            local_buffer = []
                            
                            # Log progress every 10 batches
                            if local_stats % (batch_size * 10) == 0:
                                logger.info(f"Producer worker for table '{table_name}' sent {local_stats} statements so far (queue usage: {queue_usage_rate*100:.1f}%)")
                        
                        table_queue.task_done()
                    except Exception as e:
                        logger.error(f"Error in producer worker for table '{table_name}': {e}", exc_info=True)
                        if error_event:
                            error_event.set()
                        break
                
                # Send remaining statements in buffer
                if local_buffer:
                    try:
                        logger.info(f"Producer worker for table '{table_name}' sending remaining {len(local_buffer)} statements in buffer...")
                        sent_batches = self.producer.send_table_messages_async(
                            table_name,
                            local_buffer,
                            wait_for_send=False,
                            create_topic=False,
                            flush_immediately=False,
                        )
                        with producer_thread_lock:
                            producer_stats[table_name] = producer_stats.get(table_name, 0) + len(local_buffer)
                        logger.info(f"Producer worker for table '{table_name}' sent remaining {len(local_buffer)} statements in buffer (batches: {sent_batches})")
                    except Exception as e:
                        logger.error(f"Error sending remaining batch for table '{table_name}': {e}", exc_info=True)
                        if error_event:
                            error_event.set()
                
                # CRITICAL: Flush producer to ensure all messages are sent to Kafka before signaling done
                # This ensures consumers can receive all messages
                try:
                    logger.info(f"Producer worker for table '{table_name}' flushing producer to ensure all messages are sent...")
                    self.producer.flush_producer()
                    logger.info(f"Producer worker for table '{table_name}' producer flushed successfully")
                except Exception as flush_err:
                    logger.error(f"Error flushing producer for table '{table_name}': {flush_err}", exc_info=True)
                
                # Record final stats
                with producer_thread_lock:
                    producer_thread_stats[table_name] = local_stats
                
                # CRITICAL: Only signal producer_done_event if we haven't already set it
                # This ensures we only set it once, when all data is truly finished
                # Check if event is already set (it might have been set earlier when queue became empty)
                if not producer_done_events[table_name].is_set():
                    # Signal that producer has finished sending all data for THIS SPECIFIC TABLE
                    # This will only affect consumers for this table, not other tables
                    producer_done_events[table_name].set()
                    logger.info(f"Producer worker for table '{table_name}' set producer_done_event (thread finished, processed {local_stats} statements, producer flushed)")
                else:
                    logger.debug(f"Producer worker for table '{table_name}' producer_done_event already set (processed {local_stats} statements)")
                
            except Exception as e:
                logger.error(f"Fatal error in producer worker for table '{table_name}': {e}", exc_info=True)
                if error_event:
                    error_event.set()
                # Signal producer done even on error (so consumer can exit)
                # This ensures consumers for this table can exit even if producer crashed
                # CRITICAL: Only set event for THIS SPECIFIC TABLE, not all tables
                if not producer_done_events[table_name].is_set():
                    producer_done_events[table_name].set()
                    logger.info(f"Producer worker for table '{table_name}' set producer_done_event (error occurred, processed {local_stats} statements)")
                else:
                    logger.debug(f"Producer worker for table '{table_name}' producer_done_event already set (error occurred)")
        
        # Start producer worker threads (one per table for maximum parallelism)
        logger.info(f"Starting {len(table_names)} producer worker threads for parallel sending...")
        for table_name in table_names:
            if error_event and error_event.is_set():
                break
            producer_thread = threading.Thread(
                target=producer_worker,
                args=(table_name,),
                daemon=False,
                name=f"Producer-{table_name}"
            )
            producer_thread.start()
            producer_threads.append(producer_thread)
        
        # Main thread: read file and distribute statements to queues
        logger.info("Streaming INSERT statements from file and distributing to producer threads...")
        buffer = ""
        statements_parsed = 0
        statements_distributed = {table: 0 for table in table_names}
        # Track which tables have completed reading all their data
        tables_completed = set()
        
        def check_and_flush_table(canonical_table: str):
            """Check if table has read all its data and send flush signal if so."""
            if canonical_table in tables_completed:
                return  # Already flushed
            
            # Check if we've read all statements for this table
            expected_count = table_counts.get(canonical_table, 0)
            actual_count = statements_distributed.get(canonical_table, 0)
            
            if expected_count > 0 and actual_count >= expected_count:
                # All data for this table has been read, send flush signal
                if canonical_table in table_queues:
                    queue_size = table_queues[canonical_table].qsize()
                    queue_max_size = queue_max_sizes.get(canonical_table, 10 * batch_size)
                    queue_usage_rate = queue_size / queue_max_size if queue_max_size > 0 else 0
                    try:
                        table_queues[canonical_table].put("FLUSH_NOW", timeout=10)
                        tables_completed.add(canonical_table)
                        logger.info(
                            f"Sent flush signal to table '{canonical_table}' "
                            f"(read {actual_count}/{expected_count} statements, "
                            f"queue size: {queue_size}/{queue_max_size}, usage: {queue_usage_rate*100:.1f}%)"
                        )
                    except queue.Full:
                        logger.warning(
                            f"Could not send flush signal to table '{canonical_table}' "
                            f"(queue FULL, size: {queue_size}/{queue_max_size}, usage: {queue_usage_rate*100:.1f}%)"
                        )
                    except Exception as e:
                        logger.warning(f"Error sending flush signal to table '{canonical_table}': {e}")
                else:
                    logger.warning(f"Table '{canonical_table}' not found in table_queues when trying to send flush signal")
        
        try:
            with open(insert_file_path, 'r', encoding='utf-8') as f:
                while True:
                    if error_event and error_event.is_set():
                        logger.warning("File reading stopped due to error event")
                        break
                    
                    chunk = f.read(chunk_size)
                    if not chunk:
                        logger.info(f"Finished reading file. Total statements parsed: {statements_parsed}")
                        break
                    
                    buffer += chunk
                    
                    # Process complete statements
                    while True:
                        if error_event and error_event.is_set():
                            logger.warning("Statement processing stopped due to error event")
                            break
                        
                        end_pos = buffer.find(');')
                        if end_pos == -1:
                            if len(buffer) > 10 * 1024 * 1024:  # 10MB buffer limit
                                last_split = buffer.rfind(');')
                                if last_split > 0:
                                    buffer = buffer[last_split + 2:]
                                else:
                                    buffer = ""
                            break
                        
                        stmt = buffer[:end_pos + 2].strip()
                        buffer = buffer[end_pos + 2:]
                        statements_parsed += 1
                        
                        # Parse table name directly (insert file contains only INSERT statements)
                        parsed_table = self.producer._parse_table_name(stmt)
                        if parsed_table:
                            parsed_key = parsed_table.lower()
                            canonical_table = canon_map.get(parsed_key, parsed_table)
                            
                            # Put statement into the appropriate table's queue
                            # Handle case where table might not be in pre-scanned list (shouldn't happen, but be safe)
                            if canonical_table not in table_queues:
                                logger.warning(f"Table '{canonical_table}' not found in pre-scanned tables, creating queue on-the-fly")
                                # Create queue and producer thread for this table
                                # Use fixed queue size of 1000 statements
                                max_queue_size = 20 * batch_size  # 1000 statements (20 * 50)
                                table_queues[canonical_table] = queue.Queue(maxsize=max_queue_size)
                                queue_max_sizes[canonical_table] = max_queue_size
                                logger.info(f"Created queue for table '{canonical_table}' on-the-fly with maxsize={max_queue_size}")
                                producer_thread = threading.Thread(
                                    target=producer_worker,
                                    args=(canonical_table,),
                                    daemon=False,
                                    name=f"Producer-{canonical_table}"
                                )
                                producer_thread.start()
                                producer_threads.append(producer_thread)
                                statements_distributed[canonical_table] = 0
                            
                            try:
                                # Monitor queue state before put operation
                                queue_size_before = table_queues[canonical_table].qsize()
                                queue_max_size = queue_max_sizes.get(canonical_table, 10 * batch_size)
                                queue_usage_rate = queue_size_before / queue_max_size if queue_max_size > 0 else 0
                                
                                # Warn if queue is getting full
                                if queue_usage_rate >= 0.8:
                                    logger.warning(
                                        f"Queue for table '{canonical_table}' is {queue_usage_rate*100:.1f}% full "
                                        f"({queue_size_before}/{queue_max_size}) before put operation"
                                    )
                                
                                # Put with timeout to avoid blocking indefinitely
                                put_start_time = time.time()
                                table_queues[canonical_table].put(stmt, timeout=60)
                                put_duration = time.time() - put_start_time
                                
                                # Log if put operation took significant time (potential blocking)
                                if put_duration > 0.1:  # More than 100ms indicates potential blocking
                                    queue_size_after = table_queues[canonical_table].qsize()
                                    logger.warning(
                                        f"Slow put operation for table '{canonical_table}': "
                                        f"put took {put_duration:.3f}s "
                                        f"(queue size: {queue_size_before} -> {queue_size_after}/{queue_max_size}, "
                                        f"usage: {queue_usage_rate*100:.1f}%)"
                                    )
                                
                                statements_distributed[canonical_table] = statements_distributed.get(canonical_table, 0) + 1
                                
                                # Log first few statements for each table to verify data is being distributed
                                if statements_distributed[canonical_table] <= 3:
                                    queue_size_after = table_queues[canonical_table].qsize()
                                    logger.debug(
                                        f"Distributed statement {statements_distributed[canonical_table]} to table '{canonical_table}' "
                                        f"(queue size: {queue_size_after}/{queue_max_size}, usage: {queue_size_after/queue_max_size*100:.1f}%)"
                                    )
                                
                                # Check if this table has read all its data and send flush signal
                                check_and_flush_table(canonical_table)
                                
                                # Log progress every 1000 statements per table with queue status
                                if statements_distributed[canonical_table] % 1000 == 0:
                                    queue_size_current = table_queues[canonical_table].qsize()
                                    queue_usage_current = queue_size_current / queue_max_size if queue_max_size > 0 else 0
                                    logger.info(
                                        f"Distributed {statements_distributed[canonical_table]} statements to table '{canonical_table}' "
                                        f"(queue usage: {queue_usage_current*100:.1f}%)"
                                    )
                            except queue.Full:
                                queue_size = table_queues[canonical_table].qsize()
                                queue_max_size = queue_max_sizes.get(canonical_table, 10 * batch_size)
                                logger.error(
                                    f"Queue FULL for table '{canonical_table}' (size: {queue_size}/{queue_max_size}, "
                                    f"usage: {queue_size/queue_max_size*100:.1f}%), retrying..."
                                )
                                # Retry once
                                try:
                                    put_start_time = time.time()
                                    table_queues[canonical_table].put(stmt, timeout=60)
                                    put_duration = time.time() - put_start_time
                                    logger.warning(
                                        f"Retry put succeeded for table '{canonical_table}' after {put_duration:.3f}s"
                                    )
                                    statements_distributed[canonical_table] = statements_distributed.get(canonical_table, 0) + 1
                                    check_and_flush_table(canonical_table)
                                except queue.Full:
                                    queue_size_retry = table_queues[canonical_table].qsize()
                                    logger.error(
                                        f"Queue persistently FULL for table '{canonical_table}' "
                                        f"(size: {queue_size_retry}/{queue_max_size}, usage: {queue_size_retry/queue_max_size*100:.1f}%), "
                                        f"aborting. Producer thread may be blocked or too slow."
                                    )
                                    if error_event:
                                        error_event.set()
                                    # Don't break here - continue processing other tables
                                    continue
                            except Exception as e:
                                logger.error(f"Error putting statement into queue for table '{canonical_table}': {e}", exc_info=True)
                                if error_event:
                                    error_event.set()
                        else:
                            # Log warning if table name cannot be parsed
                            if statements_parsed % 10000 == 0:
                                logger.debug(f"Could not parse table name from statement (parsed {statements_parsed} statements so far)")
                            else:
                                logger.warning(f"Could not parse table name from statement (first 100 chars): {stmt[:100]}")
            
            # Log final distribution statistics
            logger.info(f"File reading completed. Statements distributed by table:")
            for table_name, count in statements_distributed.items():
                logger.info(f"  Table '{table_name}': {count} statements")
            
            # Send flush signals to any tables that haven't been flushed yet
            for table_name in table_names:
                if table_name not in tables_completed and table_name in table_queues:
                    try:
                        table_queues[table_name].put("FLUSH_NOW", timeout=10)
                        tables_completed.add(table_name)
                        logger.info(f"Sent final flush signal to table '{table_name}' (file reading complete)")
                    except Exception as e:
                        logger.warning(f"Error sending final flush signal to table '{table_name}': {e}")
        except Exception as e:
            logger.error(f"Error reading file: {e}", exc_info=True)
            if error_event:
                error_event.set()
        finally:
            # Signal that file reading is done
            file_reading_done.set()
            
            # Send sentinel values (None) to all queues to signal end of data
            # This includes both pre-scanned tables and dynamically created ones
            for table_name, table_queue in table_queues.items():
                try:
                    table_queue.put(None, timeout=10)
                except queue.Full:
                    logger.warning(f"Could not send sentinel to queue for table '{table_name}'")
                except Exception as e:
                    logger.warning(f"Error sending sentinel to queue for table '{table_name}': {e}")
        
        # Wait for all producer threads to finish
        logger.info("Waiting for producer worker threads to finish...")
        for producer_thread in producer_threads:
            producer_thread.join(timeout=3600)  # 1 hour timeout
            if producer_thread.is_alive():
                logger.warning(f"Producer thread {producer_thread.name} did not finish within timeout")
        
        # Wait for all consumers to finish (same as _run_streaming_pipeline)
        for table_name, data in table_consumer_data.items():
            for consumer_thread in data['threads']:
                consumer_thread.join(timeout=3600)  # 1 hour timeout
            
            # Aggregate consumer stats from all consumers (same structure as _run_streaming_pipeline)
            consumer_results = data['results']
            if consumer_results:
                from .kafka_consumer import ConsumerStats
                # Combine stats from all consumers
                total_batches = sum(cs.batches_processed for cs in consumer_results if cs)
                total_rows = sum(cs.rows_inserted for cs in consumer_results if cs)
                total_errors = sum(cs.errors for cs in consumer_results if cs)
                
                aggregated_stats = ConsumerStats(
                    table_name=table_name,
                    batches_processed=total_batches,
                    rows_inserted=total_rows,
                    errors=total_errors,
                    start_time=min((cs.start_time for cs in consumer_results if cs and cs.start_time), default=None),
                    end_time=max((cs.end_time for cs in consumer_results if cs and cs.end_time), default=None),
                )
            else:
                logger.error(f"No consumers completed for table '{table_name}'")
                from .kafka_consumer import ConsumerStats
                aggregated_stats = ConsumerStats(
                    table_name=table_name,
                    errors=1,
                    end_time=time.time(),
                )
            
            consumer_stats[table_name] = aggregated_stats
        
        # Flush producer to ensure all messages are sent
        self.producer.flush_producer()
        
        # Validate that all data was sent and consumed
        logger.info("="*60)
        logger.info("Validating data integrity: producer and consumer statistics...")
        logger.info("="*60)
        validation_errors = []
        
        for table_name in table_names:
            expected_count = table_counts.get(table_name, 0)
            # producer_stats counts statements sent to Kafka
            actual_sent = producer_stats.get(table_name, 0)
            actual_processed = producer_thread_stats.get(table_name, 0)
            statements_distributed_count = statements_distributed.get(table_name, 0)
            
            # Get consumer stats
            consumer_stat = consumer_stats.get(table_name)
            actual_consumed_batches = consumer_stat.batches_processed if consumer_stat else 0
            actual_consumed_rows = consumer_stat.rows_inserted if consumer_stat else 0
            
            logger.info(
                f"Table '{table_name}': "
                f"expected={expected_count}, "
                f"distributed={statements_distributed_count}, "
                f"producer_processed={actual_processed}, "
                f"producer_sent={actual_sent}, "
                f"consumer_batches={actual_consumed_batches}, "
                f"consumer_rows={actual_consumed_rows}"
            )
            
            # Check if all data was distributed to queue
            if expected_count > 0 and statements_distributed_count != expected_count:
                error_msg = (
                    f"Table '{table_name}': Data loss in distribution - "
                    f"expected {expected_count} statements, but only {statements_distributed_count} were distributed to queue. "
                    f"Missing {expected_count - statements_distributed_count} statements."
                )
                logger.error(error_msg)
                validation_errors.append(error_msg)
            
            # Check if all distributed data was processed by producer
            if statements_distributed_count > 0 and actual_processed != statements_distributed_count:
                error_msg = (
                    f"Table '{table_name}': Data loss in producer processing - "
                    f"{statements_distributed_count} statements were distributed, but only {actual_processed} were processed by producer worker. "
                    f"Missing {statements_distributed_count - actual_processed} statements."
                )
                logger.error(error_msg)
                validation_errors.append(error_msg)
            
            # Check if all processed data was sent to Kafka
            if actual_processed > 0 and actual_sent != actual_processed:
                error_msg = (
                    f"Table '{table_name}': Data loss in sending - "
                    f"{actual_processed} statements were processed, but only {actual_sent} were sent to Kafka. "
                    f"Missing {actual_processed - actual_sent} statements."
                )
                logger.error(error_msg)
                validation_errors.append(error_msg)
            
            # Check if all sent data was consumed (batches should match)
            # Note: Each statement becomes one batch in streaming mode
            if actual_sent > 0 and actual_consumed_batches != actual_sent:
                error_msg = (
                    f"Table '{table_name}': Data loss in consumption - "
                    f"{actual_sent} batches were sent to Kafka, but only {actual_consumed_batches} were consumed. "
                    f"Missing {actual_sent - actual_consumed_batches} batches."
                )
                logger.error(error_msg)
                validation_errors.append(error_msg)
            
            # Success case
            if expected_count > 0 and statements_distributed_count == expected_count and \
               actual_processed == statements_distributed_count and \
               actual_sent == actual_processed and \
               actual_consumed_batches == actual_sent:
                logger.info(f"✓ Table '{table_name}': All data validated successfully")
        
        logger.info("="*60)
        if validation_errors:
            error_summary = "\n".join(f"  - {err}" for err in validation_errors)
            # CRITICAL: Before raising error, check if we need to rollback to checkpoint
            # Note: checkpoint and ddl_sql need to be passed to this function or accessed from context
            # For now, we'll raise the error and let the caller handle rollback
            error_msg = (
                f"Data integrity validation failed:\n{error_summary}\n"
                f"This indicates data loss during migration. Please check the logs above for details."
            )
            raise RuntimeError(error_msg)
        else:
            logger.info("✓ All tables validated successfully - no data loss detected")
        logger.info("="*60)
        
        return producer_stats, consumer_stats



