"""
Pinterest Data Emulation System

Professional data emulation mimicking Pinterest's live data stream.
Implements proper randomization, error handling, and logging.
"""

import random
import time
import logging
import json
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass
from src.database.connection import DatabaseManager

logger = logging.getLogger(__name__)

@dataclass
class PinterestPost:
    """Data class for Pinterest post information."""
    idx: int
    unique_id: str
    title: str
    description: str
    poster_name: str
    follower_count: str
    tag_list: str
    is_image_or_video: str
    image_src: str
    downloaded: int
    save_location: str
    category: str

@dataclass
class GeolocationData:
    """Data class for geolocation information."""
    idx: int
    timestamp: str
    latitude: float
    longitude: float
    country: str

@dataclass
class UserData:
    """Data class for user information."""
    idx: int
    first_name: str
    last_name: str
    age: int
    date_joined: str

class PinterestDataEmulator:
    """Professional Pinterest data emulation system."""
    
    def __init__(self, seed: int = 100):
        """
        Initialize the emulator.
        
        Args:
            seed (int): Random seed for reproducible results
        """
        self.db_manager = DatabaseManager()
        self.max_rows = None
        self._setup_random_seed(seed)
        self._get_dataset_size()
        
    def _setup_random_seed(self, seed: int):
        """Set up random seed for reproducible emulation."""
        random.seed(seed)
        logger.info(f"Random seed set to: {seed}")
    
    def _get_dataset_size(self):
        """Get the maximum number of rows available."""
        try:
            query = "SELECT COUNT(*) as count FROM pinterest_data;"
            result = self.db_manager.execute_query(query)
            self.max_rows = int(result.iloc[0]['count'])
            logger.info(f"Dataset contains {self.max_rows:,} rows")
            
        except Exception as e:
            logger.error(f"Failed to get dataset size: {e}")
            self.max_rows = 11000  # Fallback
    
    def get_random_data(self) -> Tuple[Optional[PinterestPost], Optional[GeolocationData], Optional[UserData]]:
        """
        Get random data from all three tables with matching indices.
        
        Returns:
            Tuple of (PinterestPost, GeolocationData, UserData) or None if error
        """
        try:
            # Generate random row index
            random_row = random.randint(0, self.max_rows - 1)
            
            # Get data from all three tables
            pin_data = self._get_pinterest_data(random_row)
            geo_data = self._get_geolocation_data(random_row)
            user_data = self._get_user_data(random_row)
            
            return pin_data, geo_data, user_data
            
        except Exception as e:
            logger.error(f"Failed to get random data: {e}")
            return None, None, None
    
    def _get_pinterest_data(self, offset: int) -> Optional[PinterestPost]:
        """Get Pinterest post data at specific offset."""
        try:
            query = f"SELECT * FROM pinterest_data OFFSET {offset} LIMIT 1;"
            result = self.db_manager.execute_query(query)
            
            if len(result) > 0:
                row = result.iloc[0]
                return PinterestPost(**row.to_dict())
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to get Pinterest data: {e}")
            return None
    
    def _get_geolocation_data(self, offset: int) -> Optional[GeolocationData]:
        """Get geolocation data at specific offset."""
        try:
            query = f"SELECT * FROM geolocation_data OFFSET {offset} LIMIT 1;"
            result = self.db_manager.execute_query(query)
            
            if len(result) > 0:
                row = result.iloc[0]
                return GeolocationData(**row.to_dict())
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to get geolocation data: {e}")
            return None
    
    def _get_user_data(self, offset: int) -> Optional[UserData]:
        """Get user data at specific offset."""
        try:
            query = f"SELECT * FROM user_data OFFSET {offset} LIMIT 1;"
            result = self.db_manager.execute_query(query)
            
            if len(result) > 0:
                row = result.iloc[0]
                return UserData(**row.to_dict())
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to get user data: {e}")
            return None
    
    def run_emulation(self, duration_seconds: int = 60, delay_range: Tuple[int, int] = (1, 3)):
        """
        Run continuous data emulation.
        
        Args:
            duration_seconds (int): How long to run emulation
            delay_range (Tuple[int, int]): Min and max delay between iterations
        """
        logger.info(f"Starting emulation for {duration_seconds} seconds")
        
        start_time = time.time()
        iteration = 0
        
        try:
            while time.time() - start_time < duration_seconds:
                iteration += 1
                
                # Get random data
                pin_data, geo_data, user_data = self.get_random_data()
                
                if pin_data and geo_data and user_data:
                    self._display_iteration(iteration, pin_data, geo_data, user_data)
                else:
                    logger.warning(f"Failed to get data for iteration {iteration}")
                
                # Random delay
                delay = random.randint(*delay_range)
                time.sleep(delay)
                
        except KeyboardInterrupt:
            logger.info("Emulation stopped by user")
        except Exception as e:
            logger.error(f"Emulation error: {e}")
        
        logger.info(f"Emulation completed. Total iterations: {iteration}")
    
    def _display_iteration(self, iteration: int, pin_data: PinterestPost, 
                          geo_data: GeolocationData, user_data: UserData):
        """Display emulation iteration results."""
        print(f"\n{'='*60}")
        print(f"ITERATION {iteration} - Row Index: {pin_data.idx}")
        print(f"{'='*60}")
        
        print(f"\n📌 PINTEREST POST:")
        print(f"   Title: {pin_data.title[:60]}...")
        print(f"   Category: {pin_data.category}")
        print(f"   Poster: {pin_data.poster_name}")
        print(f"   Followers: {pin_data.follower_count}")
        
        print(f"\n🌍 GEOLOCATION:")
        print(f"   Country: {geo_data.country}")
        print(f"   Coordinates: ({geo_data.latitude:.4f}, {geo_data.longitude:.4f})")
        print(f"   Timestamp: {geo_data.timestamp}")
        
        print(f"\n👤 USER:")
        print(f"   Name: {user_data.first_name} {user_data.last_name}")
        print(f"   Age: {user_data.age}")
        print(f"   Joined: {user_data.date_joined}")
        
    def get_sample_json(self) -> Dict:
        """Get sample data in JSON format for API testing."""
        pin_data, geo_data, user_data = self.get_random_data()
        
        if pin_data and geo_data and user_data:
            return {
                'pin_data': pin_data.__dict__,
                'geo_data': geo_data.__dict__,
                'user_data': user_data.__dict__,
                'timestamp': time.time()
            }
        
        return {}

def main():
    """Run Pinterest data emulation demo."""
    print("Pinterest Data Emulation System")
    print("=" * 40)
    
    emulator = PinterestDataEmulator()
    
    # Quick test
    print("\nTesting data retrieval...")
    pin_data, geo_data, user_data = emulator.get_random_data()
    
    if pin_data and geo_data and user_data:
        print("✓ Data retrieval successful")
        emulator._display_iteration(1, pin_data, geo_data, user_data)
        
        print(f"\nRunning 30-second emulation demo...")
        print("Press Ctrl+C to stop early")
        emulator.run_emulation(duration_seconds=30)
    else:
        print("✗ Data retrieval failed")

if __name__ == "__main__":
    main()
