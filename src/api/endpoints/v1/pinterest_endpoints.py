"""
Pinterest API Endpoints - Version 1
FastAPI endpoints that simulate Pinterest's data ingestion and retrieval APIs.
"""
from fastapi import APIRouter, HTTPException, BackgroundTasks, Depends
from fastapi.responses import JSONResponse
import sys
from pathlib import Path
import logging
from typing import Dict, Any, List

# Add project root to Python path
project_root = Path(__file__).parent.parent.parent.parent.parent
sys.path.append(str(project_root))

from src.api.models.pinterest_models import (
    PinterestDataRequest, 
    APIResponse,
    PinterestPostModel,
    GeolocationModel, 
    UserDataModel
)
from src.api.utils.kafka_service import PinterestKafkaService
from src.database.db_connector import PinterestDBConnector

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Create router
router = APIRouter(prefix="/v1/pinterest", tags=["Pinterest API v1"])

# Initialize services
kafka_service = PinterestKafkaService()
db_connector = PinterestDBConnector()

@router.post("/send_data", response_model=APIResponse)
async def send_pinterest_data(
    request: PinterestDataRequest,
    background_tasks: BackgroundTasks
) -> APIResponse:
    """
    Send Pinterest data to Kafka topics.
    Simulates Pinterest's POST API for uploading pins, user data, and location.
    
    This endpoint:
    1. Validates incoming data
    2. Sends to appropriate Kafka topics
    3. Returns immediate response
    4. Processes data in background
    """
    try:
        # Convert Pydantic models to dictionaries
        pin_data = request.pin_data.dict()
        geo_data = request.geo_data.dict()
        user_data = request.user_data.dict()
        
        # Send to Kafka asynchronously
        kafka_result = await kafka_service.send_pinterest_data(
            pin_data=pin_data,
            geo_data=geo_data,
            user_data=user_data
        )
        
        if kafka_result["status"] == "success":
            return APIResponse(
                status="success",
                message="Pinterest data sent to processing pipeline successfully",
                data={
                    "topics_processed": kafka_result["topics_count"],
                    "results": kafka_result["results"],
                    "pin_title": pin_data.get("title"),
                    "user_name": f"{user_data.get('first_name')} {user_data.get('last_name')}",
                    "location": geo_data.get("country")
                }
            )
        else:
            raise HTTPException(
                status_code=500,
                detail=f"Failed to send data to Kafka: {kafka_result.get('error')}"
            )
    
    except Exception as e:
        logger.error(f"Error in send_pinterest_data: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@router.get("/get_data", response_model=APIResponse)
async def get_pinterest_data(
    topic: str = "pin",
    count: int = 10
) -> APIResponse:
    """
    Get recent Pinterest data from Kafka topics.
    Simulates Pinterest's GET API for retrieving recent pins.
    
    Args:
        topic: Type of data to retrieve (pin, geo, user)
        count: Number of recent items to retrieve (max 50)
    """
    try:
        # Validate parameters
        if topic not in ["pin", "geo", "user"]:
            raise HTTPException(
                status_code=400,
                detail="Invalid topic. Must be 'pin', 'geo', or 'user'"
            )
        
        if count > 50:
            count = 50
            
        # Get data from Kafka
        result = await kafka_service.get_recent_data(topic_type=topic, count=count)
        
        if result["status"] == "success":
            return APIResponse(
                status="success",
                message=f"Retrieved {result['count']} recent {topic} records",
                data={
                    "topic": result["topic"],
                    "count": result["count"],
                    "records": result["data"]
                }
            )
        else:
            return APIResponse(
                status="partial_success",
                message=f"Could not retrieve data from {topic} topic",
                data={
                    "topic": topic,
                    "count": 0,
                    "records": [],
                    "error": result.get("error")
                }
            )
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_pinterest_data: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@router.get("/random_data", response_model=APIResponse)
async def get_random_pinterest_data() -> APIResponse:
    """
    Get random Pinterest data from database.
    Simulates Pinterest's discovery API for random content exploration.
    """
    try:
        # Get random data from database
        pin_data, geo_data, user_data = db_connector.get_random_data_sample()
        
        if pin_data and geo_data and user_data:
            return APIResponse(
                status="success",
                message="Random Pinterest data retrieved successfully",
                data={
                    "pin_data": pin_data,
                    "geo_data": geo_data,
                    "user_data": user_data,
                    "source": "database"
                }
            )
        else:
            raise HTTPException(
                status_code=500,
                detail="Failed to retrieve random data from database"
            )
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error in get_random_pinterest_data: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )

@router.get("/health", response_model=APIResponse)
async def health_check() -> APIResponse:
    """
    Check the health of Pinterest API services.
    Returns status of Kafka, database, and overall system health.
    """
    try:
        # Check Kafka health
        kafka_health = kafka_service.health_check()
        
        # Check database health
        db_health = db_connector.test_connection()
        
        # Overall system health
        overall_status = "healthy" if (
            kafka_health["status"] == "healthy" and 
            db_health["status"] == "success"
        ) else "degraded"
        
        return APIResponse(
            status=overall_status,
            message=f"Pinterest API system status: {overall_status}",
            data={
                "kafka": {
                    "status": kafka_health["status"],
                    "available_topics": kafka_health.get("available_topics", []),
                    "topics_count": kafka_health.get("topics_count", 0)
                },
                "database": {
                    "status": db_health["status"],
                    "tables": db_health.get("tables", []),
                    "table_counts": db_health.get("table_counts", {})
                },
                "overall": overall_status
            }
        )
    
    except Exception as e:
        logger.error(f"Error in health_check: {e}")
        return APIResponse(
            status="unhealthy",
            message="Health check failed",
            data={
                "error": str(e),
                "kafka": {"status": "unknown"},
                "database": {"status": "unknown"},
                "overall": "unhealthy"
            }
        )

# Additional utility endpoints

@router.get("/stats", response_model=APIResponse)
async def get_api_stats() -> APIResponse:
    """Get Pinterest API usage statistics and metrics."""
    try:
        # Get database statistics
        db_health = db_connector.test_connection()
        
        stats = {
            "database": {
                "status": db_health.get("status", "unknown"),
                "total_records": sum(db_health.get("table_counts", {}).values()),
                "tables": db_health.get("table_counts", {})
            },
            "kafka": kafka_service.health_check(),
            "api_version": "1.0.0",
            "features": [
                "data_ingestion",
                "real_time_processing", 
                "random_content_discovery",
                "health_monitoring"
            ]
        }
        
        return APIResponse(
            status="success",
            message="API statistics retrieved successfully",
            data=stats
        )
        
    except Exception as e:
        logger.error(f"Error in get_api_stats: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Failed to retrieve API statistics: {str(e)}"
        )
