"""
Pinterest Data Models for FastAPI
Defines the structure of Pinterest post data, user data, and geolocation data.
"""
from pydantic import BaseModel, Field, validator
from typing import Optional, Union
from datetime import datetime
import uuid

class PinterestPostModel(BaseModel):
    """Model for Pinterest post data validation and serialization."""
    
    idx: Optional[int] = Field(None, description="Database index")
    unique_id: Optional[str] = Field(default_factory=lambda: str(uuid.uuid4()), description="Unique post identifier")
    title: str = Field(..., min_length=1, max_length=500, description="Post title")
    description: Optional[str] = Field(None, max_length=2000, description="Post description")
    poster_name: str = Field(..., min_length=1, max_length=100, description="Name of user who posted")
    follower_count: Union[str, int] = Field(..., description="Follower count (can be string like '2M' or integer)")
    tag_list: Optional[str] = Field(None, description="Comma-separated list of tags")
    is_image_or_video: str = Field("image", pattern="^(image|video)$", description="Content type")
    image_src: Optional[str] = Field(None, description="URL to image/video source")
    save_location: Optional[str] = Field(None, description="File save location")
    category: str = Field(..., min_length=1, max_length=50, description="Post category")
    downloaded: Optional[int] = Field(0, description="Download count")

    @validator('follower_count')
    def validate_follower_count(cls, v):
        """Validate follower count format."""
        if isinstance(v, str):
            # Allow formats like '2M', '500K', '1.5M'
            if not v[-1].upper() in ['K', 'M'] and not v.isdigit():
                raise ValueError('Invalid follower count format')
        return v

    class Config:
        schema_extra = {
            "example": {
                "title": "Beautiful Sunset Photography",
                "description": "Captured this amazing sunset at the beach",
                "poster_name": "photography_lover",
                "follower_count": "15K",
                "tag_list": "sunset,photography,beach,nature",
                "is_image_or_video": "image",
                "category": "photography",
                "image_src": "https://example.com/sunset.jpg"
            }
        }

class GeolocationModel(BaseModel):
    """Model for geolocation data validation and serialization."""
    
    idx: Optional[int] = Field(None, description="Database index")
    timestamp: Optional[datetime] = Field(default_factory=datetime.now, description="Post timestamp")
    latitude: float = Field(..., ge=-90, le=90, description="Latitude coordinate")
    longitude: float = Field(..., ge=-180, le=180, description="Longitude coordinate")
    country: str = Field(..., min_length=1, max_length=100, description="Country name")

    class Config:
        schema_extra = {
            "example": {
                "latitude": 37.7749,
                "longitude": -122.4194,
                "country": "United States"
            }
        }

class UserDataModel(BaseModel):
    """Model for user data validation and serialization."""
    
    idx: Optional[int] = Field(None, description="Database index")
    first_name: str = Field(..., min_length=1, max_length=50, description="User first name")
    last_name: str = Field(..., min_length=1, max_length=50, description="User last name")
    age: int = Field(..., ge=13, le=120, description="User age")
    date_joined: Optional[datetime] = Field(default_factory=datetime.now, description="Account creation date")

    class Config:
        schema_extra = {
            "example": {
                "first_name": "Sarah",
                "last_name": "Johnson",
                "age": 28
            }
        }

class PinterestDataRequest(BaseModel):
    """Complete Pinterest data request combining all models."""
    
    pin_data: PinterestPostModel
    geo_data: GeolocationModel
    user_data: UserDataModel

class APIResponse(BaseModel):
    """Standard API response model."""
    
    status: str = Field(..., description="Response status")
    message: str = Field(..., description="Response message")
    data: Optional[dict] = Field(None, description="Response data")
    timestamp: datetime = Field(default_factory=datetime.now, description="Response timestamp")
