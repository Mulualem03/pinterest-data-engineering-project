#!/usr/bin/env python3
import sys
from pathlib import Path

# Add project root to Python path
project_root = Path(__file__).parent.parent.parent
sys.path.append(str(project_root))

from src.database.db_connector import PinterestDBConnector

def main():
    print("Testing Pinterest Database Connection...")
    
    try:
        # Test connection
        db_connector = PinterestDBConnector()
        connection_info = db_connector.test_connection()
        
        if connection_info["status"] == "success":
            print("✅ Database connection successful!")
            print(f"Tables: {', '.join(connection_info['tables'])}")
            
            for table, count in connection_info['table_counts'].items():
                print(f"  • {table}: {count:,} rows")
        else:
            print("❌ Connection failed:", connection_info["error"])
            
    except Exception as e:
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    main()
