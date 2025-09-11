#!/usr/bin/env python3
import sys
from pathlib import Path
project_root = Path(__file__).parent.parent.parent
sys.path.append(str(project_root))

from src.database.db_connector import PinterestDBConnector

def main():
    print("Testing Random Data Sampling...")
    
    db_connector = PinterestDBConnector()
    
    # Test 3 random samples
    for i in range(3):
        pin_data, geo_data, user_data = db_connector.get_random_data_sample()
        
        if pin_data and geo_data and user_data:
            print(f"\nSample {i+1}:")
            print(f"  Pinterest: idx={pin_data.get('idx')}, category='{pin_data.get('category')}', followers={pin_data.get('follower_count')}")
            print(f"  Geo: country='{geo_data.get('country')}', coords=({geo_data.get('latitude'):.2f}, {geo_data.get('longitude'):.2f})")
            print(f"  User: {user_data.get('first_name')} {user_data.get('last_name')}, age={user_data.get('age')}")
        else:
            print(f"Failed to get sample {i+1}")
    
    db_connector.close_connection()

if __name__ == "__main__":
    main()
