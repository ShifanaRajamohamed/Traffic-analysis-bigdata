"""
================================================================================
Configuration File for Traffic Accident Analysis Project
================================================================================
Module: config.py
Purpose: Centralized configuration management
Author: Data Analytics Team
================================================================================
"""

import os
from datetime import datetime


class ApplicationConfig:
    """Main application configuration"""
    
    # Project Information
    PROJECT_NAME = "Traffic Accident Analysis"
    PROJECT_VERSION = "1.0"
    PROJECT_AUTHOR = "Data Analytics Team"
    PROJECT_DATE = datetime.now().strftime("%Y-%m-%d")
    
    # Paths
    PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
    DATA_PATH = os.path.join(PROJECT_ROOT, 'traffic_accidents_50000.csv')
    OUTPUT_DIR = os.path.join(PROJECT_ROOT, 'output_graphs')
    LOGS_DIR = os.path.join(PROJECT_ROOT, 'logs')
    
    # Ensure directories exist
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    os.makedirs(LOGS_DIR, exist_ok=True)


class SparkConfig:
    """Spark configuration settings"""
    
    APP_NAME = "TrafficAccidentAnalysis"
    
    # Memory Settings
    DRIVER_MEMORY = "4g"
    EXECUTOR_MEMORY = "4g"
    
    # Parallelism
    SQL_SHUFFLE_PARTITIONS = 200
    DEFAULT_PARALLELISM = 200
    
    # Optimization
    ENABLE_ADAPTIVE_EXECUTION = True
    ENABLE_DYNAMIC_PARTITION_PRUNING = True
    ENABLE_COST_BASED_OPTIMIZATION = True
    
    # Logging
    LOG_LEVEL = "WARN"  # INFO, WARN, ERROR, FATAL


class DataConfig:
    """Data processing configuration"""
    
    # CSV Loading
    CSV_HEADER = True
    CSV_INFER_SCHEMA = True
    CSV_MODE = "PERMISSIVE"
    
    # Data Cleaning
    FILL_MISSING_VALUES = True
    REMOVE_DUPLICATES = True
    NORMALIZE_STRINGS = True
    
    # Missing Value Defaults
    MISSING_VALUE_DEFAULTS = {
        'casualties': 0,
        'vehicles_involved': 1,
        'visibility': 'Unknown',
        'weather': 'Clear',
        'road_type': 'Unknown',
        'latitude': 0.0,
        'longitude': 0.0
    }
    
    # Required Columns
    REQUIRED_COLUMNS = [
        'id', 'date', 'time', 'city', 'weather', 'visibility',
        'road_type', 'vehicles_involved', 'casualties', 'severity',
        'latitude', 'longitude'
    ]


class VisualizationConfig:
    """Visualization configuration"""
    
    # Plot Styles
    PLOT_STYLE = 'seaborn-v0_8-darkgrid'
    COLOR_PALETTE = 'husl'
    
    # Figure Sizes
    FIG_SIZE_LARGE = (14, 8)
    FIG_SIZE_MEDIUM = (12, 6)
    FIG_SIZE_SMALL = (10, 6)
    
    # Saving
    DPI = 300
    FORMAT = 'png'
    
    # Colors
    COLORS = {
        'primary': '#1f77b4',
        'secondary': '#ff7f0e',
        'success': '#2ca02c',
        'danger': '#d62728',
        'warning': '#ff9999',
        'info': '#99ccff'
    }


class StreamlitConfig:
    """Streamlit application configuration"""
    
    # Page Configuration
    PAGE_TITLE = "Traffic Accident Analysis Dashboard"
    PAGE_ICON = "🚗"
    LAYOUT = "wide"
    INITIAL_SIDEBAR_STATE = "expanded"
    
    # Caching
    CACHE_TTL = 3600  # 1 hour
    USE_CACHE = True
    
    # Theme
    PRIMARY_COLOR = "#1f77b4"
    SECONDARY_COLOR = "#ff7f0e"
    BACKGROUND_COLOR = "#f0f2f6"
    TEXT_COLOR = "#262730"


class AnalysisConfig:
    """Analysis configuration"""
    
    # Top N Results
    TOP_CITIES = 15
    TOP_LOCATIONS = 10
    TOP_WEATHER = 10
    TOP_HOURS = 24
    
    # Sampling
    SAMPLE_FOR_VISUALIZATION = 5000  # Limit for scatter plots
    
    # Aggregation
    DEFAULT_GROUPBY_LIMIT = 100


class PerformanceConfig:
    """Performance and optimization settings"""
    
    # Caching Strategy
    USE_SPARK_CACHE = True
    USE_PANDAS_CACHE = True
    
    # Partitioning
    OPTIMAL_PARTITION_SIZE_MB = 128
    
    # Timeout Settings (seconds)
    QUERY_TIMEOUT = 300
    LOAD_TIMEOUT = 120


class LoggingConfig:
    """Logging configuration"""
    
    # Log Format
    LOG_FORMAT = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    LOG_LEVEL = 'INFO'
    
    # Log Files
    LOG_FILE = os.path.join(ApplicationConfig.LOGS_DIR, 'app.log')
    ERROR_LOG_FILE = os.path.join(ApplicationConfig.LOGS_DIR, 'error.log')


# ================================================================================
# EXPORT ALL CONFIGURATIONS
# ================================================================================

__all__ = [
    'ApplicationConfig',
    'SparkConfig',
    'DataConfig',
    'VisualizationConfig',
    'StreamlitConfig',
    'AnalysisConfig',
    'PerformanceConfig',
    'LoggingConfig'
]
