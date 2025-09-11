"""
Pinterest Data Engineering Project
Database Connection Utilities

Professional database connection management with error handling and logging.
"""

import yaml
import logging
from pathlib import Path
from typing import Optional, Dict, Any
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
import pandas as pd

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DatabaseManager:
    """Professional database connection manager for Pinterest data."""
    
    def __init__(self, config_path: str = "config/database.yaml"):
        """Initialize database manager with configuration."""
        self.config_path = config_path
        self.config = self._load_config()
        self.engine: Optional[Engine] = None
        
    def _load_config(self) -> Dict[str, Any]:
        """Load database configuration from YAML file."""
        try:
            config_file = Path(self.config_path)
            if not config_file.exists():
                raise FileNotFoundError(f"Configuration file not found: {self.config_path}")
                
            with open(config_file, 'r') as file:
                config = yaml.safe_load(file)
                logger.info(f"Configuration loaded from {self.config_path}")
                return config
                
        except Exception as e:
            logger.error(f"Failed to load configuration: {e}")
            raise
    
    def create_engine(self) -> Engine:
        """Create SQLAlchemy engine with connection pooling."""
        if self.engine is None:
            try:
                db_config = self.config['database']
                conn_config = self.config.get('connection', {})
                
                connection_string = (
                    f"postgresql://{db_config['username']}:"
                    f"{db_config['password']}@{db_config['host']}:"
                    f"{db_config['port']}/{db_config['database']}"
                )
                
                self.engine = create_engine(
                    connection_string,
                    pool_size=conn_config.get('pool_size', 5),
                    max_overflow=conn_config.get('max_overflow', 10),
                    pool_timeout=conn_config.get('pool_timeout', 30),
                    pool_recycle=conn_config.get('pool_recycle', 3600),
                    echo=False
                )
                
                logger.info("Database engine created successfully")
                
            except Exception as e:
                logger.error(f"Failed to create database engine: {e}")
                raise
                
        return self.engine
    
    def test_connection(self) -> bool:
        """Test database connectivity."""
        try:
            engine = self.create_engine()
            with engine.connect() as connection:
                result = connection.execute(text("SELECT version();"))
                version = result.fetchone()[0]
                logger.info(f"Database connection successful: {version}")
                return True
                
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            return False
    
    def execute_query(self, query: str) -> pd.DataFrame:
        """Execute SQL query and return pandas DataFrame."""
        try:
            engine = self.create_engine()
            df = pd.read_sql(query, engine)
            logger.info(f"Query executed successfully, returned {len(df)} rows")
            return df
            
        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            raise
    
    def get_table_info(self, table_name: str) -> pd.DataFrame:
        """Get table structure information."""
        query = f"""
        SELECT 
            column_name, 
            data_type, 
            is_nullable,
            column_default
        FROM information_schema.columns 
        WHERE table_name = '{table_name}'
        ORDER BY ordinal_position;
        """
        return self.execute_query(query)
    
    def close_connections(self):
        """Close all database connections."""
        if self.engine:
            self.engine.dispose()
            logger.info("Database connections closed")

def get_database_manager() -> DatabaseManager:
    """Get configured database manager instance."""
    return DatabaseManager()

if __name__ == "__main__":
    # Test database connection
    db_manager = DatabaseManager()
    if db_manager.test_connection():
        print("✅ Database connection successful!")
    else:
        print("❌ Database connection failed!")
