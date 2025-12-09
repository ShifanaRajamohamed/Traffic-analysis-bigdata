"""
================================================================================
Traffic Accident Analysis in Major Indian Cities - Big Data Project
================================================================================
Project: Traffic Accident Big Data Analysis using PySpark
Tech Stack: Python 3, PySpark, Pandas, Matplotlib, Seaborn
Dataset: 1,000,000+ rows with accident details
Author: Big Data Analytics Team
Date: 2025
================================================================================
"""

import os
import sys
from datetime import datetime
import warnings
warnings.filterwarnings('ignore')

# Import PySpark libraries
try:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import (
        col, to_date, hour, dayofweek, month, year, 
        count, max as spark_max, min as spark_min, 
        round as spark_round, when, coalesce, upper, trim,
        to_timestamp
    )
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
except ImportError as e:
    print(f"Error: PySpark not installed. Install with: pip install pyspark")
    sys.exit(1)

# Import data manipulation and visualization libraries
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from matplotlib.dates import DateFormatter
import matplotlib.dates as mdates

# Configure plotting
plt.style.use('seaborn-v0_8-darkgrid')
sns.set_palette("husl")


# ================================================================================
# PART 1: CONFIGURATION AND SETUP
# ================================================================================

class Config:
    """Configuration class for the project"""
    
    # Paths
    PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
    DATA_PATH = os.path.join(PROJECT_ROOT, 'traffic_accidents_50000.csv')
    OUTPUT_DIR = os.path.join(PROJECT_ROOT, 'output_graphs')
    
    # Create output directory if it doesn't exist
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    # Spark Configuration
    SPARK_MEMORY = "4g"
    SPARK_CORES = "4"
    
    # Visualization Configuration
    FIG_SIZE_LARGE = (14, 8)
    FIG_SIZE_MEDIUM = (12, 6)
    FIG_SIZE_SMALL = (10, 6)
    DPI = 300
    
    # Data Validation
    REQUIRED_COLUMNS = [
        'id', 'date', 'time', 'city', 'weather', 'visibility', 
        'road_type', 'vehicles_involved', 'casualties', 'severity', 
        'latitude', 'longitude'
    ]


# ================================================================================
# PART 2: SPARK SESSION INITIALIZATION
# ================================================================================

def initialize_spark():
    """
    Initialize and configure Spark Session with optimizations for Big Data
    
    Returns:
        SparkSession: Configured Spark session
    """
    try:
        spark = SparkSession.builder \
            .appName("TrafficAccidentAnalysis") \
            .config("spark.driver.memory", Config.SPARK_MEMORY) \
            .config("spark.executor.memory", Config.SPARK_MEMORY) \
            .config("spark.sql.shuffle.partitions", "200") \
            .config("spark.default.parallelism", "200") \
            .getOrCreate()
        
        # Set log level to reduce verbose output
        spark.sparkContext.setLogLevel("WARN")
        
        print("✓ Spark Session initialized successfully")
        print(f"  Spark Version: {spark.version}")
        print(f"  App Name: {spark.appName}")
        
        return spark
    
    except Exception as e:
        print(f"✗ Error initializing Spark: {str(e)}")
        sys.exit(1)


# ================================================================================
# PART 3: DATA LOADING
# ================================================================================

def load_data(spark, csv_path):
    """
    Load large CSV dataset into Spark DataFrame with error handling
    
    Args:
        spark (SparkSession): Spark session object
        csv_path (str): Path to CSV file
    
    Returns:
        DataFrame: Spark DataFrame with raw data
    """
    try:
        print("\n" + "="*80)
        print("STEP 1: LOADING DATA")
        print("="*80)
        
        if not os.path.exists(csv_path):
            raise FileNotFoundError(f"CSV file not found: {csv_path}")
        
        print(f"Loading data from: {csv_path}")
        
        # Load CSV with automatic schema inference
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("mode", "PERMISSIVE") \
            .csv(csv_path)
        
        # Cache the dataframe for repeated operations
        df.cache()
        
        row_count = df.count()
        col_count = len(df.columns)
        
        print(f"✓ Data loaded successfully")
        print(f"  Rows: {row_count:,}")
        print(f"  Columns: {col_count}")
        print(f"\nDataFrame Schema:")
        df.printSchema()
        
        print(f"\nFirst 5 rows:")
        df.show(5)
        
        return df
    
    except FileNotFoundError as e:
        print(f"✗ File Error: {str(e)}")
        sys.exit(1)
    except Exception as e:
        print(f"✗ Error loading data: {str(e)}")
        sys.exit(1)


# ================================================================================
# PART 4: DATA CLEANING
# ================================================================================

def clean_data(df):
    """
    Clean and preprocess data: handle missing values, format conversions,
    remove duplicates, normalize city names
    
    Args:
        df (DataFrame): Raw Spark DataFrame
    
    Returns:
        DataFrame: Cleaned Spark DataFrame
    """
    try:
        print("\n" + "="*80)
        print("STEP 2: DATA CLEANING")
        print("="*80)
        
        # Step 2.1: Check for missing values
        print("\n→ Checking missing values...")
        missing_stats = df.select([
            (count(when(col(c).isNull(), c)) / count(col('*'))).alias(c)
            for c in df.columns
        ])
        missing_df = missing_stats.collect()[0].asDict()
        
        for col_name, missing_pct in missing_df.items():
            if missing_pct > 0:
                print(f"  {col_name}: {missing_pct*100:.2f}% missing")
        
        # Step 2.2: Handle missing values
        print("\n→ Handling missing values...")
        df = df.fillna({
            'casualties': 0,
            'vehicles_involved': 1,
            'visibility': 'Unknown',
            'weather': 'Clear',
            'road_type': 'Unknown',
            'latitude': 0.0,
            'longitude': 0.0
        })
        
        # Step 2.3: Normalize city names (remove extra spaces, convert to uppercase then proper case)
        print("→ Normalizing city names...")
        df = df.withColumn('city', upper(trim(col('city'))))
        
        # Step 2.4: Convert date and time to proper formats
        print("→ Converting date and time formats...")
        df = df.withColumn('date', to_date(col('date'), 'yyyy-MM-dd')) \
                .withColumn('hour', hour(to_timestamp(col('time'), 'HH:mm:ss')))
        
        # Extract year and month for trend analysis
        df = df.withColumn('year', year(col('date'))) \
                .withColumn('month', month(col('date')))
        
        # Step 2.5: Remove duplicates
        print("→ Removing duplicate records...")
        initial_rows = df.count()
        df = df.dropDuplicates(subset=['id'])
        final_rows = df.count()
        duplicates_removed = initial_rows - final_rows
        
        print(f"✓ Data cleaning completed")
        print(f"  Duplicates removed: {duplicates_removed:,}")
        print(f"  Rows remaining: {final_rows:,}")
        
        # Cache cleaned data
        df.cache()
        
        print(f"\nCleaned data sample:")
        df.show(5)
        
        return df
    
    except Exception as e:
        print(f"✗ Error during data cleaning: {str(e)}")
        sys.exit(1)


# ================================================================================
# PART 5: BIG DATA ANALYSIS
# ================================================================================

def analyze_data(df):
    """
    Perform comprehensive Big Data analysis on cleaned dataset
    
    Args:
        df (DataFrame): Cleaned Spark DataFrame
    
    Returns:
        dict: Dictionary containing analysis results
    """
    try:
        print("\n" + "="*80)
        print("STEP 3: BIG DATA ANALYSIS")
        print("="*80)
        
        analysis_results = {}
        
        # Analysis 1: Accidents per city
        print("\n→ Analyzing accidents per city...")
        accidents_per_city = df.groupBy('city') \
                              .agg(count('*').alias('accident_count')) \
                              .orderBy(col('accident_count').desc()) \
                              .limit(15)
        analysis_results['accidents_per_city'] = accidents_per_city
        
        # Analysis 2: Accidents by hour of day
        print("→ Analyzing accidents by hour...")
        accidents_by_hour = df.groupBy('hour') \
                             .agg(count('*').alias('accident_count')) \
                             .orderBy('hour')
        analysis_results['accidents_by_hour'] = accidents_by_hour
        
        # Analysis 3: Accidents by weather condition
        print("→ Analyzing accidents by weather...")
        accidents_by_weather = df.groupBy('weather') \
                                .agg(count('*').alias('accident_count')) \
                                .orderBy(col('accident_count').desc())
        analysis_results['accidents_by_weather'] = accidents_by_weather
        
        # Analysis 4: Severity distribution
        print("→ Analyzing severity distribution...")
        severity_dist = df.groupBy('severity') \
                         .agg(count('*').alias('count')) \
                         .orderBy(col('count').desc())
        analysis_results['severity_distribution'] = severity_dist
        
        # Analysis 5: Monthly and yearly trends
        print("→ Analyzing monthly and yearly trends...")
        monthly_trends = df.groupBy('year', 'month') \
                          .agg(count('*').alias('accident_count')) \
                          .orderBy('year', 'month')
        analysis_results['monthly_trends'] = monthly_trends
        
        # Analysis 6: Top 10 accident-prone locations (lat/long clusters)
        print("→ Analyzing top accident-prone locations...")
        top_locations = df.groupBy('latitude', 'longitude') \
                         .agg(count('*').alias('accident_count')) \
                         .orderBy(col('accident_count').desc()) \
                         .limit(10)
        analysis_results['top_locations'] = top_locations
        
        # Additional Analysis: Vehicles and casualties statistics
        print("→ Analyzing vehicles and casualties...")
        statistics = df.agg({
            'vehicles_involved': 'avg',
            'casualties': 'avg'
        }).collect()[0].asDict()
        analysis_results['statistics'] = statistics
        
        print(f"✓ Analysis completed successfully")
        
        return analysis_results
    
    except Exception as e:
        print(f"✗ Error during analysis: {str(e)}")
        sys.exit(1)


# ================================================================================
# PART 6: DATA CONVERSION FOR VISUALIZATION
# ================================================================================

def convert_to_pandas(spark_df):
    """
    Convert Spark DataFrame to Pandas for visualization
    
    Args:
        spark_df (DataFrame): Spark DataFrame
    
    Returns:
        DataFrame: Pandas DataFrame
    """
    try:
        pandas_df = spark_df.toPandas()
        return pandas_df
    except Exception as e:
        print(f"✗ Error converting to Pandas: {str(e)}")
        return None


# ================================================================================
# PART 7: VISUALIZATION AND GRAPH SAVING
# ================================================================================

def save_graph(filename, figsize=Config.FIG_SIZE_MEDIUM):
    """
    Decorator function to save matplotlib figure as PNG
    
    Args:
        filename (str): Name of output file (without extension)
        figsize (tuple): Figure size
    """
    filepath = os.path.join(Config.OUTPUT_DIR, f"{filename}.png")
    plt.tight_layout()
    plt.savefig(filepath, dpi=Config.DPI, bbox_inches='tight')
    print(f"  ✓ Graph saved: {filepath}")


def visualize_data(df, analysis_results):
    """
    Create comprehensive visualizations for all analyses
    
    Args:
        df (DataFrame): Original Spark DataFrame
        analysis_results (dict): Analysis results dictionary
    """
    try:
        print("\n" + "="*80)
        print("STEP 4: DATA VISUALIZATION")
        print("="*80)
        
        # Visualization 1: Bar chart - Accidents per city
        print("\n→ Creating bar chart: Accidents per city")
        city_data = convert_to_pandas(analysis_results['accidents_per_city'])
        
        plt.figure(figsize=Config.FIG_SIZE_LARGE)
        plt.bar(city_data['city'], city_data['accident_count'], color='steelblue', edgecolor='black')
        plt.xlabel('City', fontsize=12, fontweight='bold')
        plt.ylabel('Number of Accidents', fontsize=12, fontweight='bold')
        plt.title('Traffic Accidents per City (Top 15)', fontsize=14, fontweight='bold')
        plt.xticks(rotation=45, ha='right')
        plt.grid(axis='y', alpha=0.3)
        
        # Print insight
        top_city = city_data.iloc[0]['city']
        top_count = city_data.iloc[0]['accident_count']
        print(f"  INSIGHT: {top_city} has the highest accidents ({top_count:,.0f})")
        
        save_graph('01_accidents_per_city', Config.FIG_SIZE_LARGE)
        plt.close()
        
        # Visualization 2: Line graph - Accident trends by month and year
        print("\n→ Creating line graph: Monthly and yearly accident trends")
        trend_data = convert_to_pandas(analysis_results['monthly_trends'])
        trend_data['year_month'] = trend_data['year'].astype(str) + '-' + trend_data['month'].astype(str).str.zfill(2)
        
        plt.figure(figsize=Config.FIG_SIZE_LARGE)
        plt.plot(range(len(trend_data)), trend_data['accident_count'], marker='o', 
                linewidth=2, markersize=6, color='darkred')
        plt.xlabel('Month', fontsize=12, fontweight='bold')
        plt.ylabel('Number of Accidents', fontsize=12, fontweight='bold')
        plt.title('Traffic Accident Trends Over Time', fontsize=14, fontweight='bold')
        plt.grid(True, alpha=0.3)
        plt.tight_layout()
        
        # Print insight
        peak_month = trend_data.loc[trend_data['accident_count'].idxmax()]
        print(f"  INSIGHT: Peak accidents in {int(peak_month['year'])}-{int(peak_month['month']):02d} "
              f"({peak_month['accident_count']:,.0f} accidents)")
        
        save_graph('02_accident_trends', Config.FIG_SIZE_LARGE)
        plt.close()
        
        # Visualization 3: Heatmap - Accidents by hour vs day of week
        print("\n→ Creating heatmap: Accidents by hour vs day of week")
        
        # Create hour vs day of week heatmap
        hour_day_data = df.withColumn('day_of_week', dayofweek(col('date'))) \
                         .groupBy('day_of_week', 'hour') \
                         .agg(count('*').alias('accident_count')) \
                         .orderBy('day_of_week', 'hour')
        
        heatmap_data = convert_to_pandas(hour_day_data)
        heatmap_pivot = heatmap_data.pivot(index='day_of_week', columns='hour', values='accident_count').fillna(0)
        
        days = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']
        
        plt.figure(figsize=(16, 6))
        sns.heatmap(heatmap_pivot, cmap='YlOrRd', cbar_kws={'label': 'Accident Count'}, 
                   linewidths=0.5, linecolor='gray')
        plt.xlabel('Hour of Day', fontsize=12, fontweight='bold')
        plt.ylabel('Day of Week', fontsize=12, fontweight='bold')
        plt.title('Heatmap: Accidents by Hour and Day of Week', fontsize=14, fontweight='bold')
        plt.yticks(range(len(days)), days, rotation=0)
        
        save_graph('03_heatmap_hour_vs_day', (16, 6))
        plt.close()
        
        # Visualization 4: Pie chart - Accident severity
        print("\n→ Creating pie chart: Accident severity distribution")
        severity_data = convert_to_pandas(analysis_results['severity_distribution'])
        
        plt.figure(figsize=Config.FIG_SIZE_MEDIUM)
        colors = ['#ff9999', '#ffcc99', '#99ccff', '#99ff99', '#ff99cc']
        plt.pie(severity_data['count'], labels=severity_data['severity'], autopct='%1.1f%%',
               colors=colors, startangle=140, textprops={'fontsize': 11, 'fontweight': 'bold'})
        plt.title('Distribution of Accident Severity', fontsize=14, fontweight='bold')
        
        # Print insight
        worst_severity = severity_data.iloc[0]['severity']
        worst_count = severity_data.iloc[0]['count']
        print(f"  INSIGHT: '{worst_severity}' is the most common severity ({worst_count:,.0f} accidents)")
        
        save_graph('04_severity_distribution', Config.FIG_SIZE_MEDIUM)
        plt.close()
        
        # Visualization 5: Scatter plot - Latitude vs Longitude (accident clusters)
        print("\n→ Creating scatter plot: Accident location clusters")
        location_data = df.select('latitude', 'longitude') \
                         .filter((col('latitude') != 0) & (col('longitude') != 0)) \
                         .limit(5000)  # Limit for visualization clarity
        
        location_pandas = convert_to_pandas(location_data)
        
        plt.figure(figsize=Config.FIG_SIZE_LARGE)
        plt.scatter(location_pandas['longitude'], location_pandas['latitude'], 
                   alpha=0.5, s=30, c='darkblue', edgecolors='navy', linewidth=0.5)
        plt.xlabel('Longitude', fontsize=12, fontweight='bold')
        plt.ylabel('Latitude', fontsize=12, fontweight='bold')
        plt.title('Geographic Distribution of Traffic Accidents', fontsize=14, fontweight='bold')
        plt.grid(True, alpha=0.3)
        
        # Print insight
        top_locs = convert_to_pandas(analysis_results['top_locations'])
        print(f"  INSIGHT: Highest accident cluster at coordinates "
              f"({top_locs.iloc[0]['latitude']:.4f}, {top_locs.iloc[0]['longitude']:.4f}) "
              f"with {top_locs.iloc[0]['accident_count']:,.0f} accidents")
        
        save_graph('05_accident_clusters', Config.FIG_SIZE_LARGE)
        plt.close()
        
        # Visualization 6: Bar chart - Weather-wise accidents
        print("\n→ Creating bar chart: Weather-wise accident distribution")
        weather_data = convert_to_pandas(analysis_results['accidents_by_weather'])
        
        plt.figure(figsize=Config.FIG_SIZE_MEDIUM)
        bars = plt.bar(weather_data['weather'], weather_data['accident_count'], 
                      color='coral', edgecolor='darkred', linewidth=1.5)
        plt.xlabel('Weather Condition', fontsize=12, fontweight='bold')
        plt.ylabel('Number of Accidents', fontsize=12, fontweight='bold')
        plt.title('Traffic Accidents by Weather Condition', fontsize=14, fontweight='bold')
        plt.xticks(rotation=45, ha='right')
        plt.grid(axis='y', alpha=0.3)
        
        # Print insight
        worst_weather = weather_data.iloc[0]['weather']
        worst_weather_count = weather_data.iloc[0]['accident_count']
        print(f"  INSIGHT: Most accidents occur during '{worst_weather}' weather "
              f"({worst_weather_count:,.0f} accidents)")
        
        save_graph('06_weather_accidents', Config.FIG_SIZE_MEDIUM)
        plt.close()
        
        # Visualization 7: Line graph - Accidents by hour of day
        print("\n→ Creating line graph: Accidents by hour of day")
        hour_data = convert_to_pandas(analysis_results['accidents_by_hour']).sort_values('hour')
        
        plt.figure(figsize=Config.FIG_SIZE_LARGE)
        plt.plot(hour_data['hour'], hour_data['accident_count'], marker='o', 
                linewidth=2.5, markersize=8, color='darkgreen')
        plt.fill_between(hour_data['hour'], hour_data['accident_count'], alpha=0.3, color='lightgreen')
        plt.xlabel('Hour of Day', fontsize=12, fontweight='bold')
        plt.ylabel('Number of Accidents', fontsize=12, fontweight='bold')
        plt.title('Traffic Accidents Throughout the Day', fontsize=14, fontweight='bold')
        plt.xticks(range(0, 24))
        plt.grid(True, alpha=0.3)
        
        # Print insight
        peak_hour = hour_data.loc[hour_data['accident_count'].idxmax()]
        print(f"  INSIGHT: Peak accidents occur at {int(peak_hour['hour'])}:00 hours "
              f"({peak_hour['accident_count']:,.0f} accidents)")
        
        save_graph('07_accidents_by_hour', Config.FIG_SIZE_LARGE)
        plt.close()
        
        print("\n✓ All visualizations completed successfully")
        print(f"  Graphs saved to: {Config.OUTPUT_DIR}")
    
    except Exception as e:
        print(f"✗ Error during visualization: {str(e)}")


# ================================================================================
# PART 8: SUMMARY REPORT GENERATION
# ================================================================================

def generate_summary_report(df, analysis_results):
    """
    Generate and print comprehensive summary report
    
    Args:
        df (DataFrame): Original Spark DataFrame
        analysis_results (dict): Analysis results dictionary
    """
    try:
        print("\n" + "="*80)
        print("STEP 5: GENERATING SUMMARY REPORT")
        print("="*80)
        
        report_path = os.path.join(Config.OUTPUT_DIR, 'summary_report.txt')
        
        with open(report_path, 'w') as report_file:
            report = []
            
            # Header
            report.append("="*80)
            report.append("TRAFFIC ACCIDENT ANALYSIS - EXECUTIVE SUMMARY REPORT")
            report.append("="*80)
            report.append(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
            
            # Dataset Overview
            report.append("\n1. DATASET OVERVIEW")
            report.append("-" * 80)
            total_accidents = df.count()
            report.append(f"Total Accidents Analyzed: {total_accidents:,}")
            report.append(f"Total Columns: {len(df.columns)}")
            report.append(f"Analysis Period: All available data\n")
            
            # Top Cities
            report.append("\n2. TOP 5 CITIES WITH HIGHEST ACCIDENTS")
            report.append("-" * 80)
            city_data = convert_to_pandas(analysis_results['accidents_per_city']).head(5)
            for idx, row in city_data.iterrows():
                report.append(f"  {idx+1}. {row['city']:20s} - {row['accident_count']:>8,.0f} accidents")
            
            # Weather Analysis
            report.append("\n3. WEATHER-WISE ACCIDENT DISTRIBUTION")
            report.append("-" * 80)
            weather_data = convert_to_pandas(analysis_results['accidents_by_weather'])
            for idx, row in weather_data.iterrows():
                percentage = (row['accident_count'] / total_accidents) * 100
                report.append(f"  {row['weather']:15s} - {row['accident_count']:>8,.0f} "
                            f"({percentage:>5.1f}%)")
            
            # Severity Analysis
            report.append("\n4. SEVERITY DISTRIBUTION")
            report.append("-" * 80)
            severity_data = convert_to_pandas(analysis_results['severity_distribution'])
            for idx, row in severity_data.iterrows():
                percentage = (row['count'] / total_accidents) * 100
                report.append(f"  {row['severity']:15s} - {row['count']:>8,.0f} "
                            f"({percentage:>5.1f}%)")
            
            # Peak Hour Analysis
            report.append("\n5. PEAK ACCIDENT HOURS")
            report.append("-" * 80)
            hour_data = convert_to_pandas(analysis_results['accidents_by_hour']).sort_values(
                'accident_count', ascending=False).head(5)
            for idx, row in hour_data.iterrows():
                report.append(f"  {int(row['hour']):02d}:00 - {row['accident_count']:>8,.0f} accidents")
            
            # Statistics
            report.append("\n6. STATISTICAL SUMMARY")
            report.append("-" * 80)
            stats = analysis_results['statistics']
            report.append(f"Average Vehicles Involved per Accident: {stats['avg(vehicles_involved)']:>8.2f}")
            report.append(f"Average Casualties per Accident:       {stats['avg(casualties)']:>8.2f}")
            
            # Top Locations
            report.append("\n7. TOP 5 ACCIDENT-PRONE LOCATIONS")
            report.append("-" * 80)
            top_locs = convert_to_pandas(analysis_results['top_locations']).head(5)
            for idx, row in top_locs.iterrows():
                report.append(f"  {idx+1}. Lat: {row['latitude']:>9.4f}, Lon: {row['longitude']:>9.4f} "
                            f"- {row['accident_count']:>6,.0f} accidents")
            
            # Key Insights
            report.append("\n8. KEY INSIGHTS & RECOMMENDATIONS")
            report.append("-" * 80)
            
            top_city = city_data.iloc[0]['city']
            top_city_count = city_data.iloc[0]['accident_count']
            report.append(f"• Highest accident concentration in {top_city} ({top_city_count:,.0f} accidents)")
            
            worst_weather = weather_data.iloc[0]['weather']
            worst_weather_pct = (weather_data.iloc[0]['accident_count'] / total_accidents) * 100
            report.append(f"• {worst_weather} conditions account for {worst_weather_pct:.1f}% of all accidents")
            
            peak_hour = hour_data.iloc[0]
            report.append(f"• Peak accident hour is {int(peak_hour['hour']):02d}:00 - "
                        f"increase vigilance during this period")
            
            report.append(f"• Average {stats['avg(casualties)']:.1f} casualties per accident indicates "
                        "need for improved safety measures")
            
            # Footer
            report.append("\n" + "="*80)
            report.append("END OF REPORT")
            report.append("="*80)
            
            # Write to file and print
            report_text = "\n".join(report)
            report_file.write(report_text)
            print(report_text)
            
            print(f"\n✓ Summary report saved: {report_path}")
    
    except Exception as e:
        print(f"✗ Error generating summary report: {str(e)}")


# ================================================================================
# PART 9: MAIN EXECUTION
# ================================================================================

def main():
    """
    Main execution function - orchestrates entire pipeline
    """
    print("\n")
    print("╔" + "="*78 + "╗")
    print("║" + " "*78 + "║")
    print("║" + "TRAFFIC ACCIDENT ANALYSIS - BIG DATA PROJECT".center(78) + "║")
    print("║" + "Using PySpark & Python".center(78) + "║")
    print("║" + " "*78 + "║")
    print("╚" + "="*78 + "╝")
    
    start_time = datetime.now()
    
    try:
        # Initialize Spark
        spark = initialize_spark()
        
        # Load data
        df = load_data(spark, Config.DATA_PATH)
        
        # Clean data
        df_clean = clean_data(df)
        
        # Analyze data
        analysis_results = analyze_data(df_clean)
        
        # Visualize data
        visualize_data(df_clean, analysis_results)
        
        # Generate report
        generate_summary_report(df_clean, analysis_results)
        
        # Calculate execution time
        end_time = datetime.now()
        execution_time = (end_time - start_time).total_seconds()
        
        # Final summary
        print("\n" + "="*80)
        print("PROJECT EXECUTION COMPLETED SUCCESSFULLY")
        print("="*80)
        print(f"Execution Time: {execution_time:.2f} seconds")
        print(f"Output Directory: {Config.OUTPUT_DIR}")
        print(f"Graphs Generated: 7 PNG files")
        print(f"Summary Report: summary_report.txt")
        print("="*80)
        
        # Stop Spark
        spark.stop()
        print("\n✓ Spark session stopped")
    
    except Exception as e:
        print(f"\n✗ Fatal Error: {str(e)}")
        sys.exit(1)


# ================================================================================
# ENTRY POINT
# ================================================================================

if __name__ == "__main__":
    main()
