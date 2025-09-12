# Pinterest Data Engineering Project

A production-grade data engineering project that replicates Pinterest's data processing infrastructure using modern data engineering tools and best practices.

## Project Status

- **Current Milestone**: 1 - Environment Setup
- **Overall Progress**: 5% Complete
- **Last Updated**: $(date +"%Y-%m-%d")

## Architecture Overview

This project implements a complete data engineering pipeline:
PostgreSQL → FastAPI → Apache Kafka → Databricks → Spark Analytics
## Technology Stack

### Core Infrastructure
- **Database**: PostgreSQL 15+
- **Programming**: Python 3.11+
- **Streaming**: Apache Kafka 
- **API Framework**: FastAPI
- **Cloud Processing**: Databricks Community Edition
- **Analytics Engine**: Apache Spark

### Development Tools
- **Version Control**: Git/GitHub
- **Environment Management**: Python venv
- **Package Management**: pip
- **Configuration**: YAML
- **Testing**: pytest

## Project Structure
pinterest-data-engineering-project/
├── src/                    # Source code
│   ├── api/               # FastAPI application
│   ├── database/          # Database utilities
│   ├── kafka/             # Kafka producers/consumers
│   └── utils/             # Shared utilities
├── config/                # Configuration files
├── data/                  # Data files (gitignored)
│   ├── raw/              # Raw data files
│   ├── processed/        # Processed data files
│   └── external/         # External data sources
├── docs/                  # Documentation
│   ├── milestones/       # Milestone documentation
│   └── images/           # Project images
├── scripts/              # Utility scripts
├── tests/                # Test files
├── requirements.txt      # Python dependencies
└── README.md            # This file
## Milestones

### Completed
- [ ] **Milestone 1**: Environment Setup and GitHub Configuration

### Planned
- [ ] **Milestone 2**: PostgreSQL Database Setup and Data Loading
- [ ] **Milestone 3**: Apache Kafka Configuration and Topics
- [ ] **Milestone 4**: FastAPI Development and Integration
- [ ] **Milestone 5**: Databricks Setup and Data Upload
- [ ] **Milestone 6**: Spark Data Processing and Analytics

## Quick Start

[To be added as project progresses]

## Installation

[To be added as project progresses]

## Usage

[To be added as project progresses]

## Contributing

This is a learning project. Documentation and code improvements are welcome.

## License

This project is for educational purposes.

## Author

Mulualem Kahssay (@Mulualem03)
- Email: mulualemkahssay@gmail.com
- GitHub: [Mulualem03](https://github.com/Mulualem03)

## Acknowledgments

This project is part of a data engineering specialization course.

## Milestone 2 Completed ✅ - Database Infrastructure

### Database Setup
- **PostgreSQL 15**: Successfully installed and configured
- **Dataset**: 44,616 Pinterest records across three related tables
- **Tables**: pinterest_data, geolocation_data, user_data
- **Security**: Credential management with YAML configuration

### Technical Implementation
- **Database Connector**: Secure connection management with SQLAlchemy
- **Data Sampling**: Random data retrieval for pipeline simulation
- **Error Handling**: Comprehensive logging and exception management
- **Connection Pooling**: Production-ready database performance

### Data Insights
- **Rich Dataset**: Multiple countries, age demographics, Pinterest categories
- **Data Quality**: follower_count requires cleaning (M, K suffixes)
- **Relationships**: All tables linked via 'idx' column
- **Volume**: 44,616+ records ready for streaming pipeline

### Files Created
- `config/db_creds.yaml`: Database credentials (gitignored)
- `src/database/db_connector.py`: Database connection manager
- `src/database/simple_test.py`: Connection verification
- `src/database/test_sampling.py`: Data sampling tests

### Next: Milestone 3 - Kafka Setup
Ready to implement Apache Kafka for real-time data streaming.

Repository includes all configuration files and management tools.

## Milestone 4 Complete - FastAPI Integration

### Pinterest API Features
- **Data Ingestion**: POST /v1/pinterest/send_data - Send Pinterest data to Kafka topics
- **Content Discovery**: GET /v1/pinterest/random_data - Retrieve random Pinterest content
- **Real-time Data**: GET /v1/pinterest/get_data - Access recent Kafka messages
- **System Health**: GET /v1/pinterest/health - Monitor infrastructure status
- **API Statistics**: GET /v1/pinterest/stats - View system metrics

### Technical Implementation
- **FastAPI Framework**: Production-grade async API with automatic documentation
- **Pydantic Models**: Data validation and serialization
- **Kafka Integration**: Async message publishing to multiple topics
- **Database Connectivity**: PostgreSQL integration for content discovery
- **Error Handling**: Comprehensive exception management and logging
- **Auto-reload**: Development-friendly hot reloading

### API Documentation
- **Swagger UI**: http://localhost:8000/docs
- **ReDoc**: http://localhost:8000/redoc
- **Health Check**: http://localhost:8000/health

### Complete Data Pipeline
Database (PostgreSQL) ←→ FastAPI ←→ Kafka Topics ←→ Real-time Processing

Ready for production deployment and scaling.

