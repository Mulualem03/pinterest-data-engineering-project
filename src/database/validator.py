"""
Pinterest Data Validation Module

Professional data validation with comprehensive checks and reporting.
"""

import logging
from typing import Dict, List, Tuple
import pandas as pd
from src.database.connection import DatabaseManager

logger = logging.getLogger(__name__)

class DataValidator:
    """Professional data validation for Pinterest dataset."""
    
    def __init__(self):
        self.db_manager = DatabaseManager()
        self.expected_tables = ['pinterest_data', 'geolocation_data', 'user_data']
        
    def validate_dataset(self) -> Dict[str, any]:
        """
        Perform comprehensive dataset validation.
        
        Returns:
            Dict containing validation results
        """
        validation_results = {
            'tables_exist': False,
            'row_counts': {},
            'data_quality': {},
            'schema_validation': {},
            'summary': {}
        }
        
        try:
            # Check table existence
            validation_results['tables_exist'] = self._check_tables_exist()
            
            if validation_results['tables_exist']:
                # Get row counts
                validation_results['row_counts'] = self._get_row_counts()
                
                # Validate data quality
                validation_results['data_quality'] = self._validate_data_quality()
                
                # Validate schema
                validation_results['schema_validation'] = self._validate_schema()
                
                # Generate summary
                validation_results['summary'] = self._generate_summary(validation_results)
                
        except Exception as e:
            logger.error(f"Validation failed: {e}")
            validation_results['error'] = str(e)
            
        return validation_results
    
    def _check_tables_exist(self) -> bool:
        """Check if all expected tables exist."""
        try:
            query = """
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'public' 
            AND table_name IN ('pinterest_data', 'geolocation_data', 'user_data')
            ORDER BY table_name;
            """
            
            tables_df = self.db_manager.execute_query(query)
            existing_tables = tables_df['table_name'].tolist()
            
            missing_tables = set(self.expected_tables) - set(existing_tables)
            
            if missing_tables:
                logger.warning(f"Missing tables: {missing_tables}")
                return False
            
            logger.info(f"All expected tables found: {existing_tables}")
            return True
            
        except Exception as e:
            logger.error(f"Table existence check failed: {e}")
            return False
    
    def _get_row_counts(self) -> Dict[str, int]:
        """Get row counts for all tables."""
        row_counts = {}
        
        for table in self.expected_tables:
            try:
                query = f"SELECT COUNT(*) as count FROM {table};"
                result_df = self.db_manager.execute_query(query)
                row_counts[table] = int(result_df.iloc[0]['count'])
                
            except Exception as e:
                logger.error(f"Row count failed for {table}: {e}")
                row_counts[table] = -1
                
        return row_counts
    
    def _validate_data_quality(self) -> Dict[str, Dict]:
        """Validate data quality across tables."""
        quality_results = {}
        
        # Pinterest data validation
        quality_results['pinterest_data'] = self._validate_pinterest_table()
        
        # Geolocation data validation
        quality_results['geolocation_data'] = self._validate_geolocation_table()
        
        # User data validation
        quality_results['user_data'] = self._validate_user_table()
        
        return quality_results
    
    def _validate_pinterest_table(self) -> Dict:
        """Validate pinterest_data table."""
        try:
            query = """
            SELECT 
                COUNT(*) as total_rows,
                COUNT(DISTINCT unique_id) as unique_posts,
                COUNT(*) FILTER (WHERE title IS NOT NULL AND title != '') as valid_titles,
                COUNT(*) FILTER (WHERE category IS NOT NULL AND category != '') as valid_categories,
                COUNT(DISTINCT category) as unique_categories
            FROM pinterest_data;
            """
            
            result_df = self.db_manager.execute_query(query)
            
            return {
                'total_rows': int(result_df.iloc[0]['total_rows']),
                'unique_posts': int(result_df.iloc[0]['unique_posts']),
                'valid_titles': int(result_df.iloc[0]['valid_titles']),
                'valid_categories': int(result_df.iloc[0]['valid_categories']),
                'unique_categories': int(result_df.iloc[0]['unique_categories'])
            }
            
        except Exception as e:
            logger.error(f"Pinterest table validation failed: {e}")
            return {'error': str(e)}
    
    def _validate_geolocation_table(self) -> Dict:
        """Validate geolocation_data table."""
        try:
            query = """
            SELECT 
                COUNT(*) as total_rows,
                COUNT(*) FILTER (WHERE latitude BETWEEN -90 AND 90) as valid_latitudes,
                COUNT(*) FILTER (WHERE longitude BETWEEN -180 AND 180) as valid_longitudes,
                COUNT(DISTINCT country) as unique_countries,
                COUNT(*) FILTER (WHERE timestamp IS NOT NULL) as valid_timestamps
            FROM geolocation_data;
            """
            
            result_df = self.db_manager.execute_query(query)
            
            return {
                'total_rows': int(result_df.iloc[0]['total_rows']),
                'valid_latitudes': int(result_df.iloc[0]['valid_latitudes']),
                'valid_longitudes': int(result_df.iloc[0]['valid_longitudes']),
                'unique_countries': int(result_df.iloc[0]['unique_countries']),
                'valid_timestamps': int(result_df.iloc[0]['valid_timestamps'])
            }
            
        except Exception as e:
            logger.error(f"Geolocation table validation failed: {e}")
            return {'error': str(e)}
    
    def _validate_user_table(self) -> Dict:
        """Validate user_data table."""
        try:
            query = """
            SELECT 
                COUNT(*) as total_rows,
                COUNT(*) FILTER (WHERE first_name IS NOT NULL AND first_name != '') as valid_first_names,
                COUNT(*) FILTER (WHERE last_name IS NOT NULL AND last_name != '') as valid_last_names,
                COUNT(*) FILTER (WHERE age BETWEEN 13 AND 120) as valid_ages,
                COUNT(*) FILTER (WHERE date_joined IS NOT NULL) as valid_join_dates,
                AVG(age) as average_age
            FROM user_data;
            """
            
            result_df = self.db_manager.execute_query(query)
            
            return {
                'total_rows': int(result_df.iloc[0]['total_rows']),
                'valid_first_names': int(result_df.iloc[0]['valid_first_names']),
                'valid_last_names': int(result_df.iloc[0]['valid_last_names']),
                'valid_ages': int(result_df.iloc[0]['valid_ages']),
                'valid_join_dates': int(result_df.iloc[0]['valid_join_dates']),
                'average_age': float(result_df.iloc[0]['average_age'])
            }
            
        except Exception as e:
            logger.error(f"User table validation failed: {e}")
            return {'error': str(e)}
    
    def _validate_schema(self) -> Dict[str, List]:
        """Validate table schemas."""
        schema_results = {}
        
        for table in self.expected_tables:
            try:
                schema_df = self.db_manager.get_table_info(table)
                schema_results[table] = schema_df.to_dict('records')
                
            except Exception as e:
                logger.error(f"Schema validation failed for {table}: {e}")
                schema_results[table] = {'error': str(e)}
                
        return schema_results
    
    def _generate_summary(self, validation_results: Dict) -> Dict:
        """Generate validation summary."""
        row_counts = validation_results.get('row_counts', {})
        data_quality = validation_results.get('data_quality', {})
        
        total_rows = sum(count for count in row_counts.values() if count > 0)
        
        summary = {
            'validation_status': 'PASSED' if validation_results['tables_exist'] else 'FAILED',
            'total_records': total_rows,
            'tables_validated': len(self.expected_tables),
            'data_quality_score': self._calculate_quality_score(data_quality)
        }
        
        return summary
    
    def _calculate_quality_score(self, data_quality: Dict) -> float:
        """Calculate overall data quality score."""
        try:
            scores = []
            
            # Pinterest data quality score
            if 'pinterest_data' in data_quality and 'total_rows' in data_quality['pinterest_data']:
                pinterest_data = data_quality['pinterest_data']
                if pinterest_data['total_rows'] > 0:
                    score = (
                        (pinterest_data['valid_titles'] / pinterest_data['total_rows']) * 0.3 +
                        (pinterest_data['valid_categories'] / pinterest_data['total_rows']) * 0.7
                    )
                    scores.append(score)
            
            # Geolocation data quality score
            if 'geolocation_data' in data_quality and 'total_rows' in data_quality['geolocation_data']:
                geo_data = data_quality['geolocation_data']
                if geo_data['total_rows'] > 0:
                    score = (
                        (geo_data['valid_latitudes'] / geo_data['total_rows']) * 0.4 +
                        (geo_data['valid_longitudes'] / geo_data['total_rows']) * 0.4 +
                        (geo_data['valid_timestamps'] / geo_data['total_rows']) * 0.2
                    )
                    scores.append(score)
            
            # User data quality score
            if 'user_data' in data_quality and 'total_rows' in data_quality['user_data']:
                user_data = data_quality['user_data']
                if user_data['total_rows'] > 0:
                    score = (
                        (user_data['valid_first_names'] / user_data['total_rows']) * 0.3 +
                        (user_data['valid_last_names'] / user_data['total_rows']) * 0.3 +
                        (user_data['valid_ages'] / user_data['total_rows']) * 0.4
                    )
                    scores.append(score)
            
            return sum(scores) / len(scores) if scores else 0.0
            
        except Exception as e:
            logger.error(f"Quality score calculation failed: {e}")
            return 0.0

def main():
    """Run comprehensive data validation."""
    print("Running Pinterest Dataset Validation...")
    print("=" * 50)
    
    validator = DataValidator()
    results = validator.validate_dataset()
    
    # Print results
    if results.get('error'):
        print(f"Validation Error: {results['error']}")
        return
    
    print(f"Tables Exist: {'✓' if results['tables_exist'] else '✗'}")
    
    if results['tables_exist']:
        print("\nRow Counts:")
        for table, count in results['row_counts'].items():
            print(f"  {table}: {count:,} rows")
        
        print(f"\nValidation Status: {results['summary']['validation_status']}")
        print(f"Total Records: {results['summary']['total_records']:,}")
        print(f"Data Quality Score: {results['summary']['data_quality_score']:.2%}")
        
        # Detailed quality metrics
        print("\nData Quality Details:")
        for table, quality in results['data_quality'].items():
            if 'error' not in quality:
                print(f"\n{table.upper()}:")
                for metric, value in quality.items():
                    if isinstance(value, float):
                        print(f"  {metric}: {value:.2f}")
                    else:
                        print(f"  {metric}: {value:,}")

if __name__ == "__main__":
    main()
