import yaml
import sqlalchemy
from sqlalchemy import text
import psycopg2
from pathlib import Path
import logging
import random

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PinterestDBConnector:
    """
    Database connector for Pinterest data engineering project.
    Handles secure connection to PostgreSQL database using credentials from YAML file.
    Works with the actual Pinterest dataset schema (idx column, 44,616+ rows).
    """
    
    def __init__(self, config_path: str = "config/db_creds.yaml"):
        """
        Initialize database connector with configuration file.
        
        Args:
            config_path (str): Path to YAML configuration file
        """
        self.config_path = Path(config_path)
        self.engine = None
        self._load_credentials()
        
    def _load_credentials(self):
        """Load database credentials from YAML file."""
        try:
            with open(self.config_path, 'r') as file:
                config = yaml.safe_load(file)
                db_config = config['database']
                
            self.host = db_config['host']
            self.user = db_config['user']
            self.password = db_config['password']
            self.database = db_config['database']
            self.port = db_config['port']
            
            logger.info(f"Database credentials loaded successfully for {self.database}")
            
        except FileNotFoundError:
            logger.error(f"Configuration file not found: {self.config_path}")
            raise
        except KeyError as e:
            logger.error(f"Missing configuration key: {e}")
            raise
        except yaml.YAMLError as e:
            logger.error(f"Error parsing YAML file: {e}")
            raise
    
    def create_db_connector(self):
        """
        Create and return SQLAlchemy engine for database connection.
        
        Returns:
            sqlalchemy.engine.Engine: Database engine instance
        """
        try:
            # Handle empty password (common on macOS PostgreSQL)
            if not self.password:
                connection_string = f"postgresql+psycopg2://{self.user}@{self.host}:{self.port}/{self.database}"
            else:
                connection_string = f"postgresql+psycopg2://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"
            
            self.engine = sqlalchemy.create_engine(
                connection_string,
                pool_size=10,
                max_overflow=20,
                pool_pre_ping=True,  # Verify connections before use
                echo=False  # Set to True for SQL query debugging
            )
            
            # Test connection
            with self.engine.connect() as conn:
                result = conn.execute(text("SELECT 1"))
                logger.info("Database connection successful!")
                
            return self.engine
            
        except Exception as e:
            logger.error(f"Failed to create database connection: {e}")
            raise
    
    def test_connection(self):
        """Test database connection and return basic info."""
        try:
            engine = self.create_db_connector()
            with engine.connect() as connection:
                # Test basic connection
                version_result = connection.execute(text("SELECT version()"))
                version = version_result.fetchone()[0]
                
                # Get table information
                tables_result = connection.execute(text("""
                    SELECT table_name 
                    FROM information_schema.tables 
                    WHERE table_schema = 'public'
                """))
                tables = [row[0] for row in tables_result.fetchall()]
                
                # Get row counts for each table
                table_counts = {}
                for table in tables:
                    count_result = connection.execute(text(f"SELECT COUNT(*) FROM {table}"))
                    table_counts[table] = count_result.fetchone()[0]
                
                return {
                    "status": "success",
                    "version": version,
                    "tables": tables,
                    "table_counts": table_counts
                }
                
        except Exception as e:
            logger.error(f"Connection test failed: {e}")
            return {
                "status": "failed",
                "error": str(e)
            }
    
    def get_sample_data(self, table_name: str, limit: int = 5):
        """
        Retrieve sample data from specified table.
        
        Args:
            table_name (str): Name of the table to sample
            limit (int): Number of rows to retrieve
            
        Returns:
            list: List of dictionaries containing sample data
        """
        try:
            engine = self.create_db_connector()
            with engine.connect() as connection:
                query = text(f"SELECT * FROM {table_name} LIMIT {limit}")
                result = connection.execute(query)
                
                # Convert to list of dictionaries
                columns = result.keys()
                rows = result.fetchall()
                
                sample_data = []
                for row in rows:
                    sample_data.append(dict(zip(columns, row)))
                
                return sample_data
                
        except Exception as e:
            logger.error(f"Failed to get sample data from {table_name}: {e}")
            return []
    
    def get_random_data_sample(self, random_row=None):
        """
        Retrieve a random sample of data from all three tables.
        Uses OFFSET to get data from the same relative position in each table.
        
        Args:
            random_row (int, optional): Specific row offset. If None, generates random.
        
        Returns:
            tuple: (pin_result, geo_result, user_result) dictionaries
        """
        if random_row is None:
            # Generate random row based on actual data size (44,616 rows)
            random_row = random.randint(0, 44000)
        
        try:
            engine = self.create_db_connector()
            with engine.connect() as connection:
                # Fetch Pinterest data using OFFSET
                pin_query = text(f"SELECT * FROM pinterest_data OFFSET {random_row} LIMIT 1")
                pin_result = connection.execute(pin_query)
                
                pin_data = None
                for row in pin_result:
                    pin_data = dict(row._mapping)
                
                # Fetch geolocation data
                geo_query = text(f"SELECT * FROM geolocation_data OFFSET {random_row} LIMIT 1")
                geo_result = connection.execute(geo_query)
                
                geo_data = None
                for row in geo_result:
                    geo_data = dict(row._mapping)
                
                # Fetch user data
                user_query = text(f"SELECT * FROM user_data OFFSET {random_row} LIMIT 1")
                user_result = connection.execute(user_query)
                
                user_data = None
                for row in user_result:
                    user_data = dict(row._mapping)
                
                return pin_data, geo_data, user_data
                
        except Exception as e:
            logger.error(f"Error retrieving random data sample: {e}")
            return None, None, None
    
    def close_connection(self):
        """Close database connection."""
        if self.engine:
            self.engine.dispose()
            logger.info("Database connection closed")