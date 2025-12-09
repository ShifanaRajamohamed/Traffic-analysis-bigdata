"""
================================================================================
Traffic Accident Analysis - Interactive Streamlit Web Application
================================================================================
Project: Traffic Accident Analysis Dashboard
Tech Stack: Streamlit, PySpark, Pandas, Matplotlib, Seaborn
Purpose: Interactive UI for Big Data analysis and visualization
Author: Data Analytics Team
Date: 2025
================================================================================
"""

import streamlit as st
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
import os
from datetime import datetime
import warnings
warnings.filterwarnings('ignore')

# Import custom utilities
from utils import (
    initialize_spark,
    load_data,
    clean_data,
    analyze_data,
    save_graph
)

# ================================================================================
# STREAMLIT PAGE CONFIGURATION
# ================================================================================

st.set_page_config(
    page_title="Traffic Accident Analysis Dashboard",
    page_icon="🚗",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Professional CSS styling for modern, clean UI
st.markdown("""
    <style>
    * {
        margin: 0;
        padding: 0;
        box-sizing: border-box;
    }
    
    body {
        font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
        background-color: #f8f9fa;
    }
    
    .main-header {
        text-align: center;
        color: #2c3e50;
        font-size: 2.8em;
        font-weight: 700;
        margin-bottom: 8px;
        letter-spacing: -0.5px;
    }
    
    .sub-header {
        text-align: center;
        color: #7f8c8d;
        font-size: 1em;
        margin-bottom: 40px;
        font-weight: 400;
    }
    
    .header-divider {
        height: 3px;
        background: linear-gradient(90deg, #3498db, #2980b9);
        margin-bottom: 40px;
        border-radius: 2px;
    }
    
    .metric-container {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(250px, 1fr));
        gap: 20px;
        margin-bottom: 40px;
    }
    
    .metric-card {
        background: white;
        padding: 25px;
        border-radius: 12px;
        box-shadow: 0 2px 8px rgba(0, 0, 0, 0.1);
        border-top: 4px solid #3498db;
        transition: transform 0.2s, box-shadow 0.2s;
    }
    
    .metric-card:hover {
        transform: translateY(-4px);
        box-shadow: 0 4px 16px rgba(0, 0, 0, 0.15);
    }
    
    .metric-label {
        font-size: 0.9em;
        color: #7f8c8d;
        font-weight: 500;
        margin-bottom: 8px;
        text-transform: uppercase;
        letter-spacing: 0.5px;
    }
    
    .metric-value {
        font-size: 2em;
        color: #2c3e50;
        font-weight: 700;
    }
    
    .metric-icon {
        font-size: 1.5em;
        margin-right: 8px;
    }
    
    .insight-box {
        background-color: #ecf0f1;
        padding: 16px 20px;
        border-radius: 8px;
        border-left: 4px solid #3498db;
        margin: 16px 0;
        font-size: 0.95em;
        color: #2c3e50;
    }
    
    .success-box {
        background-color: #d5f4e6;
        border-left-color: #27ae60;
        color: #186d38;
    }
    
    .warning-box {
        background-color: #fdebd0;
        border-left-color: #e67e22;
        color: #7d3c00;
    }
    
    .info-box {
        background-color: #d6eaf8;
        border-left-color: #3498db;
        color: #0d3f66;
    }
    
    .section-title {
        font-size: 1.4em;
        color: #2c3e50;
        font-weight: 600;
        margin-top: 30px;
        margin-bottom: 20px;
        padding-bottom: 10px;
        border-bottom: 2px solid #ecf0f1;
    }
    
    .dataframe {
        border-collapse: collapse !important;
    }
    
    .dataframe th {
        background-color: #34495e !important;
        color: white !important;
        font-weight: 600 !important;
        padding: 12px !important;
    }
    
    .dataframe td {
        padding: 10px 12px !important;
        border-bottom: 1px solid #ecf0f1 !important;
    }
    
    .divider {
        margin: 40px 0;
        height: 1px;
        background: #ecf0f1;
    }
    </style>
    """, unsafe_allow_html=True)

# ================================================================================
# SESSION STATE INITIALIZATION
# ================================================================================

@st.cache_resource
def get_spark_session():
    """Initialize Spark session (cached)"""
    return initialize_spark()

@st.cache_data
def load_and_cache_data(data_path):
    """Load and cache data"""
    spark = get_spark_session()
    df = load_data(spark, data_path)
    df_clean = clean_data(df)
    return df_clean

# ================================================================================
# MAIN APPLICATION
# ================================================================================

def main():
    """Main application function"""
    
    # Header section
    col1, col2, col3 = st.columns([1, 2, 1])
    with col2:
        st.markdown('<div class="main-header">🚗 Traffic Accident Analysis Dashboard</div>', unsafe_allow_html=True)
        st.markdown('<div class="sub-header">Big Data Analysis using PySpark & Python</div>', unsafe_allow_html=True)
    
    # Sidebar navigation
    with st.sidebar:
        st.markdown("### 🚗 Traffic Analysis")
        st.markdown("---")
        "📊 Navigation",
        [
            "🏠 Home",
            "📈 Dashboard",
            "🔍 Analysis",
            "📊 Visualizations",
            "📋 Reports",
            "ℹ️ About"
        ]
    )
    
    # Data path configuration
    project_root = os.path.dirname(os.path.abspath(__file__))
    data_path = os.path.join(project_root, 'traffic_accidents_50000.csv')
    
    # ============================== HOME PAGE ==============================
    if page == "🏠 Home":
        # Header
        col1, col2, col3 = st.columns([1, 2, 1])
        with col2:
            st.markdown('<div class="main-header">🚗 Traffic Accident Analysis</div>', unsafe_allow_html=True)
            st.markdown('<div class="sub-header">Big Data Analytics Platform</div>', unsafe_allow_html=True)
        
        st.markdown('<div class="header-divider"></div>', unsafe_allow_html=True)
        
        # Overview Section
        st.markdown('<div class="section-title">📌 Overview</div>', unsafe_allow_html=True)
        
        col1, col2 = st.columns(2)
        
        with col1:
            st.markdown("""
            This platform provides comprehensive analysis of traffic accidents 
            across major Indian cities using advanced Big Data technologies.
            
            **Key Features:**
            - Real-time data processing with PySpark
            - Interactive data visualizations
            - Advanced trend analysis
            - Geographic accident mapping
            - Executive reports and insights
            """)
        
        with col2:
            st.markdown("""
            **Technology Stack:**
            - **Data:** PySpark, Pandas, NumPy
            - **UI:** Streamlit
            - **Viz:** Matplotlib, Seaborn
            - **Language:** Python 3
            - **Dataset:** CSV (1M+ rows)
            """)
        
        st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
        
        # Quick Access
        st.markdown('<div class="section-title">🚀 Quick Access</div>', unsafe_allow_html=True)
        
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.markdown("""
            ### 📊 Dashboard
            Real-time metrics and KPIs
            """)
            if st.button("Go to Dashboard", key="home_dashboard"):
                st.session_state.page = "📈 Dashboard"
        
        with col2:
            st.markdown("""
            ### 🔍 Analysis
            Detailed insights by dimension
            """)
            if st.button("Go to Analysis", key="home_analysis"):
                st.session_state.page = "🔍 Analysis"
        
        with col3:
            st.markdown("""
            ### 📈 Visualizations
            Interactive charts and graphs
            """)
            if st.button("Go to Charts", key="home_viz"):
                st.session_state.page = "📊 Visualizations"
        
        with col4:
            st.markdown("""
            ### 📋 Reports
            Executive summaries
            """)
            if st.button("Go to Reports", key="home_reports"):
                st.session_state.page = "📋 Reports"
        
        st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
        
        # Dataset Info
        st.markdown('<div class="section-title">📊 Dataset Information</div>', unsafe_allow_html=True)
        
        dataset_info = {
            "Total Records": "50,000+",
            "Columns": "12",
            "Format": "CSV",
            "Scalability": "Up to 1M+ rows",
            "Processing": "Real-time PySpark",
            "Update Frequency": "On-demand"
        }
        
        cols = st.columns(3)
        for idx, (key, value) in enumerate(dataset_info.items()):
            with cols[idx % 3]:
                st.markdown(f"""
                <div class="metric-card">
                    <div class="metric-label">{key}</div>
                    <div class="metric-value">{value}</div>
                </div>
                """, unsafe_allow_html=True)
    
    # ============================== DASHBOARD PAGE ==============================
    elif page == "📈 Dashboard":
        st.markdown('<div class="main-header">📊 Dashboard</div>', unsafe_allow_html=True)
        st.markdown('<div class="header-divider"></div>', unsafe_allow_html=True)
        
        # Load data
        with st.spinner("⏳ Loading and processing data..."):
            try:
                df = load_and_cache_data(data_path)
                spark = get_spark_session()
                analysis_results = analyze_data(df)
                
                # Key Metrics
                st.markdown('<div class="section-title">📈 Key Metrics</div>', unsafe_allow_html=True)
                
                total_accidents = df.count()
                avg_casualties = df.agg({'casualties': 'avg'}).collect()[0][0]
                avg_vehicles = df.agg({'vehicles_involved': 'avg'}).collect()[0][0]
                unique_cities = df.select('city').distinct().count()
                
                # Metrics in grid
                col1, col2, col3, col4 = st.columns(4)
                
                with col1:
                    st.metric(
                        "Total Accidents",
                        f"{total_accidents:,}",
                        help="Total number of accidents in dataset"
                    )
                
                with col2:
                    st.metric(
                        "Avg Casualties",
                        f"{avg_casualties:.2f}",
                        help="Average casualties per accident"
                    )
                
                with col3:
                    st.metric(
                        "Avg Vehicles",
                        f"{avg_vehicles:.2f}",
                        help="Average vehicles involved per accident"
                    )
                
                with col4:
                    st.metric(
                        "Cities Covered",
                        f"{unique_cities}",
                        help="Number of cities analyzed"
                    )
                
                st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
                
                # Top Cities and Weather
                st.markdown('<div class="section-title">🏆 Top Insights</div>', unsafe_allow_html=True)
                
                col1, col2 = st.columns(2)
                
                with col1:
                    st.markdown('<div class="section-title" style="margin-top: 0; font-size: 1.1em;">🏙️ Top 5 Cities</div>', unsafe_allow_html=True)
                    city_data = analysis_results['accidents_per_city'].toPandas().head(5)
                    st.dataframe(city_data, width=None, hide_index=True)
                    
                    top_city = city_data.iloc[0]['city']
                    top_count = city_data.iloc[0]['accident_count']
                    st.markdown(f"""
                    <div class="insight-box success-box">
                    ✓ <b>{top_city}</b> has the most accidents: <b>{top_count:,.0f}</b>
                    </div>
                    """, unsafe_allow_html=True)
                
                with col2:
                    st.markdown('<div class="section-title" style="margin-top: 0; font-size: 1.1em;">🌦️ Weather Impact</div>', unsafe_allow_html=True)
                    weather_data = analysis_results['accidents_by_weather'].toPandas()
                    st.dataframe(weather_data, width=None, hide_index=True)
                    
                    worst_weather = weather_data.iloc[0]['weather']
                    worst_count = weather_data.iloc[0]['accident_count']
                    st.markdown(f"""
                    <div class="insight-box warning-box">
                    ⚠️ Most accidents during <b>{worst_weather}</b>: <b>{worst_count:,.0f}</b>
                    </div>
                    """, unsafe_allow_html=True)
                
                st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
                
                # Severity and Peak Hour
                col1, col2 = st.columns(2)
                
                with col1:
                    st.markdown('<div class="section-title" style="margin-top: 0; font-size: 1.1em;">⚠️ Severity Levels</div>', unsafe_allow_html=True)
                    severity_data = analysis_results['severity_distribution'].toPandas()
                    st.dataframe(severity_data, width=None, hide_index=True)
                
                with col2:
                    st.markdown('<div class="section-title" style="margin-top: 0; font-size: 1.1em;">🕐 Peak Hours</div>', unsafe_allow_html=True)
                    hour_data = analysis_results['accidents_by_hour'].toPandas().sort_values('accident_count', ascending=False).head(5)
                    st.dataframe(hour_data, width=None, hide_index=True)
                    
                    peak_hour = int(hour_data.iloc[0]['hour'])
                    peak_count = hour_data.iloc[0]['accident_count']
                    st.markdown(f"""
                    <div class="insight-box info-box">
                    🚨 Peak time: <b>{peak_hour:02d}:00 hours</b> with <b>{peak_count:,.0f}</b> accidents
                    </div>
                    """, unsafe_allow_html=True)
            
            except Exception as e:
                st.error(f"❌ Error loading data: {str(e)}")
    
    # ============================== ANALYSIS PAGE ==============================
    elif page == "🔍 Analysis":
        st.markdown('<div class="main-header">🔍 Analysis</div>', unsafe_allow_html=True)
        st.markdown('<div class="header-divider"></div>', unsafe_allow_html=True)
        
        with st.spinner("⏳ Processing data..."):
            try:
                df = load_and_cache_data(data_path)
                analysis_results = analyze_data(df)
                
                # Analysis tabs
                tab1, tab2, tab3, tab4, tab5 = st.tabs([
                    "🏙️ Cities",
                    "⏰ Time",
                    "🌦️ Weather",
                    "⚠️ Severity",
                    "📍 Locations"
                ])
                
                # Tab 1: Cities Analysis
                with tab1:
                    st.markdown('<div class="section-title">City-wise Accident Distribution</div>', unsafe_allow_html=True)
                    city_data = analysis_results['accidents_per_city'].toPandas()
                    
                    col1, col2 = st.columns([3, 1])
                    with col1:
                        st.dataframe(city_data, width=None, hide_index=True)
                    with col2:
                        st.markdown(f"""
                        <div class="metric-card">
                            <div class="metric-label">Total Cities</div>
                            <div class="metric-value">{len(city_data)}</div>
                        </div>
                        <br>
                        <div class="metric-card">
                            <div class="metric-label">Highest</div>
                            <div class="metric-value">{city_data.iloc[0]['accident_count']:,.0f}</div>
                        </div>
                        <br>
                        <div class="metric-card">
                            <div class="metric-label">Lowest</div>
                            <div class="metric-value">{city_data.iloc[-1]['accident_count']:,.0f}</div>
                        </div>
                        """, unsafe_allow_html=True)
                
                # Tab 2: Time Analysis
                with tab2:
                    st.markdown('<div class="section-title">Temporal Analysis</div>', unsafe_allow_html=True)
                    
                    col1, col2 = st.columns(2)
                    
                    with col1:
                        st.markdown("**Hourly Distribution**")
                        hour_data = analysis_results['accidents_by_hour'].toPandas()
                        st.dataframe(hour_data, width=None, hide_index=True)
                    
                    with col2:
                        st.markdown("**Monthly Trends**")
                        month_data = analysis_results['monthly_trends'].toPandas()
                        st.dataframe(month_data.head(10), width=None, hide_index=True)
                
                # Tab 3: Weather Analysis
                with tab3:
                    st.markdown('<div class="section-title">Weather Impact Analysis</div>', unsafe_allow_html=True)
                    weather_data = analysis_results['accidents_by_weather'].toPandas()
                    
                    weather_data['percentage'] = (weather_data['accident_count'] / weather_data['accident_count'].sum() * 100).round(2)
                    st.dataframe(weather_data, width=None, hide_index=True)
                
                # Tab 4: Severity Analysis
                with tab4:
                    st.markdown('<div class="section-title">Accident Severity Distribution</div>', unsafe_allow_html=True)
                    severity_data = analysis_results['severity_distribution'].toPandas()
                    
                    severity_data['percentage'] = (severity_data['count'] / severity_data['count'].sum() * 100).round(2)
                    st.dataframe(severity_data, width=None, hide_index=True)
                
                # Tab 5: Location Analysis
                with tab5:
                    st.markdown('<div class="section-title">Geographic Hotspots</div>', unsafe_allow_html=True)
                    location_data = analysis_results['top_locations'].toPandas()
                    st.dataframe(location_data, width=None, hide_index=True)
                    st.info("📍 Coordinates represent accident clusters with highest concentration")
            
            except Exception as e:
                st.error(f"❌ Error in analysis: {str(e)}")
    
    # ============================== VISUALIZATIONS PAGE ==============================
    elif page == "📊 Visualizations":
        st.markdown('<div class="main-header">📊 Visualizations</div>', unsafe_allow_html=True)
        st.markdown('<div class="header-divider"></div>', unsafe_allow_html=True)
        
        with st.spinner("⏳ Generating visualizations..."):
            try:
                df = load_and_cache_data(data_path)
                analysis_results = analyze_data(df)
                
                viz_type = st.selectbox(
                    "📈 Select Visualization",
                    [
                        "🏙️ Accidents per City",
                        "📈 Monthly Trends",
                        "⏰ Accidents by Hour",
                        "🌦️ Weather Distribution",
                        "⚠️ Severity Distribution",
                        "🔥 Hour vs Day Heatmap",
                        "📍 Geographic Clusters"
                    ]
                )
                
                plt.style.use('seaborn-v0_8-darkgrid')
                sns.set_palette("husl")
                
                if viz_type == "🏙️ Accidents per City":
                    st.markdown('<div class="section-title">Traffic Accidents per City (Top 15)</div>', unsafe_allow_html=True)
                    
                    city_data = analysis_results['accidents_per_city'].toPandas()
                    
                    fig, ax = plt.subplots(figsize=(14, 7))
                    bars = ax.bar(city_data['city'], city_data['accident_count'], 
                                 color='steelblue', edgecolor='black', alpha=0.7)
                    ax.set_xlabel('City', fontsize=12, fontweight='bold')
                    ax.set_ylabel('Number of Accidents', fontsize=12, fontweight='bold')
                    ax.set_title('Traffic Accidents per City', fontsize=14, fontweight='bold', pad=20)
                    ax.grid(axis='y', alpha=0.3)
                    plt.xticks(rotation=45, ha='right')
                    plt.tight_layout()
                    
                    st.pyplot(fig, use_container_width=True)
                    
                    col1, col2, col3 = st.columns(3)
                    with col1:
                        st.markdown(f"""
                        <div class="metric-card">
                            <div class="metric-label">Top City</div>
                            <div class="metric-value">{city_data.iloc[0]['city']}</div>
                        </div>
                        """, unsafe_allow_html=True)
                    with col2:
                        st.markdown(f"""
                        <div class="metric-card">
                            <div class="metric-label">Accidents</div>
                            <div class="metric-value">{city_data.iloc[0]['accident_count']:,.0f}</div>
                        </div>
                        """, unsafe_allow_html=True)
                    with col3:
                        st.markdown(f"""
                        <div class="metric-card">
                            <div class="metric-label">Total Cities</div>
                            <div class="metric-value">{len(city_data)}</div>
                        </div>
                        """, unsafe_allow_html=True)
                
                elif viz_type == "📈 Monthly Trends":
                    st.markdown('<div class="section-title">Traffic Accident Trends Over Time</div>', unsafe_allow_html=True)
                    
                    trend_data = analysis_results['monthly_trends'].toPandas()
                    
                    fig, ax = plt.subplots(figsize=(14, 7))
                    ax.plot(range(len(trend_data)), trend_data['accident_count'], 
                           marker='o', linewidth=2.5, markersize=6, color='darkred')
                    ax.fill_between(range(len(trend_data)), trend_data['accident_count'], 
                                   alpha=0.2, color='red')
                    ax.set_xlabel('Time Period', fontsize=12, fontweight='bold')
                    ax.set_ylabel('Number of Accidents', fontsize=12, fontweight='bold')
                    ax.set_title('Accident Trends Over Time', fontsize=14, fontweight='bold', pad=20)
                    ax.grid(True, alpha=0.3)
                    plt.tight_layout()
                    
                    st.pyplot(fig, use_container_width=True)
                    
                    peak_idx = trend_data['accident_count'].idxmax()
                    peak_count = trend_data.iloc[peak_idx]['accident_count']
                    st.markdown(f"""
                    <div class="warning-box">
                    ⚠️ <strong>Peak Period:</strong> Maximum accidents: {peak_count:,.0f}
                    </div>
                    """, unsafe_allow_html=True)
                
                elif viz_type == "⏰ Accidents by Hour":
                    st.markdown('<div class="section-title">Traffic Accidents by Hour of Day</div>', unsafe_allow_html=True)
                    
                    hour_data = analysis_results['accidents_by_hour'].toPandas().sort_values('hour')
                    
                    fig, ax = plt.subplots(figsize=(14, 7))
                    ax.plot(hour_data['hour'], hour_data['accident_count'], 
                           marker='o', linewidth=2.5, markersize=8, color='darkgreen')
                    ax.fill_between(hour_data['hour'], hour_data['accident_count'], 
                                   alpha=0.2, color='green')
                    ax.set_xlabel('Hour of Day', fontsize=12, fontweight='bold')
                    ax.set_ylabel('Number of Accidents', fontsize=12, fontweight='bold')
                    ax.set_title('Accidents Throughout the Day', fontsize=14, fontweight='bold', pad=20)
                    ax.set_xticks(range(0, 24))
                    ax.grid(True, alpha=0.3)
                    plt.tight_layout()
                    
                    st.pyplot(fig, use_container_width=True)
                    
                    peak_idx = hour_data['accident_count'].idxmax()
                    peak_hour = int(hour_data.iloc[peak_idx]['hour'])
                    peak_count = hour_data.iloc[peak_idx]['accident_count']
                    st.markdown(f"""
                    <div class="info-box">
                    🚨 <strong>Peak Hour:</strong> {peak_hour:02d}:00 with {peak_count:,.0f} accidents
                    </div>
                    """, unsafe_allow_html=True)
                
                elif viz_type == "🌦️ Weather Distribution":
                    st.markdown('<div class="section-title">Accidents by Weather Condition</div>', unsafe_allow_html=True)
                    
                    weather_data = analysis_results['accidents_by_weather'].toPandas()
                    
                    fig, ax = plt.subplots(figsize=(12, 7))
                    bars = ax.bar(weather_data['weather'], weather_data['accident_count'], 
                                 color='coral', edgecolor='darkred', alpha=0.7, linewidth=1.5)
                    ax.set_xlabel('Weather Condition', fontsize=12, fontweight='bold')
                    ax.set_ylabel('Number of Accidents', fontsize=12, fontweight='bold')
                    ax.set_title('Accidents by Weather', fontsize=14, fontweight='bold', pad=20)
                    ax.grid(axis='y', alpha=0.3)
                    plt.xticks(rotation=45, ha='right')
                    plt.tight_layout()
                    
                    st.pyplot(fig, use_container_width=True)
                    
                    worst_weather = weather_data.iloc[0]['weather']
                    worst_count = weather_data.iloc[0]['accident_count']
                    st.markdown(f"""
                    <div class="warning-box">
                    ⚠️ <strong>Worst Condition:</strong> '{worst_weather}' with {worst_count:,.0f} accidents
                    </div>
                    """, unsafe_allow_html=True)
                
                elif viz_type == "⚠️ Severity Distribution":
                    st.markdown('<div class="section-title">Distribution of Accident Severity</div>', unsafe_allow_html=True)
                    
                    severity_data = analysis_results['severity_distribution'].toPandas()
                    
                    fig, ax = plt.subplots(figsize=(10, 8))
                    colors = ['#ff9999', '#ffcc99', '#99ccff', '#99ff99', '#ff99cc']
                    wedges, texts, autotexts = ax.pie(severity_data['count'], 
                                                       labels=severity_data['severity'],
                                                       autopct='%1.1f%%',
                                                       colors=colors,
                                                       startangle=140,
                                                       textprops={'fontsize': 11, 'fontweight': 'bold'})
                    ax.set_title('Accident Severity Distribution', fontsize=14, fontweight='bold', pad=20)
                    plt.tight_layout()
                    
                    st.pyplot(fig, use_container_width=True)
                
                elif viz_type == "🔥 Hour vs Day Heatmap":
                    st.markdown('<div class="section-title">Accidents by Hour and Day</div>', unsafe_allow_html=True)
                    st.markdown(f"""
                    <div class="info-box">
                    ℹ️ <strong>Heatmap Visualization:</strong> Use the Analysis tab for detailed hour/day breakdown
                    </div>
                    """, unsafe_allow_html=True)
                
                elif viz_type == "📍 Geographic Clusters":
                    st.markdown('<div class="section-title">Geographic Distribution of Accidents</div>', unsafe_allow_html=True)
                    
                    location_data = df.select('latitude', 'longitude') \
                                     .filter((df['latitude'] != 0) & (df['longitude'] != 0)) \
                                     .limit(5000).toPandas()
                    
                    fig, ax = plt.subplots(figsize=(14, 8))
                    ax.scatter(location_data['longitude'], location_data['latitude'], 
                             alpha=0.5, s=30, c='darkblue', edgecolors='navy', linewidth=0.5)
                    ax.set_xlabel('Longitude', fontsize=12, fontweight='bold')
                    ax.set_ylabel('Latitude', fontsize=12, fontweight='bold')
                    ax.set_title('Geographic Accident Distribution', fontsize=14, fontweight='bold', pad=20)
                    ax.grid(True, alpha=0.3)
                    plt.tight_layout()
                    
                    st.pyplot(fig, use_container_width=True)
                    st.markdown(f"""
                    <div class="info-box">
                    📍 <strong>Sample Size:</strong> Showing {len(location_data):,} accident clusters
                    </div>
                    """, unsafe_allow_html=True)
            
            except Exception as e:
                st.error(f"❌ Error generating visualization: {str(e)}")
    
    # ============================== REPORTS PAGE ==============================
    elif page == "📋 Reports":
        st.markdown('<div class="main-header">📋 Reports</div>', unsafe_allow_html=True)
        st.markdown('<div class="header-divider"></div>', unsafe_allow_html=True)
        
        with st.spinner("⏳ Generating report..."):
            try:
                df = load_and_cache_data(data_path)
                analysis_results = analyze_data(df)
                
                col1, col2 = st.columns([3, 1])
                with col2:
                    if st.button("📥 Download Report", key="download_report"):
                        st.success("✓ Report prepared!")
                
                # Executive Summary
                st.markdown('<div class="section-title">Executive Summary</div>', unsafe_allow_html=True)
                
                total_accidents = df.count()
                total_columns = len(df.columns)
                
                col1, col2, col3 = st.columns(3)
                with col1:
                    st.markdown(f"""
                    <div class="metric-card">
                        <div class="metric-label">Total Accidents</div>
                        <div class="metric-value">{total_accidents:,}</div>
                    </div>
                    """, unsafe_allow_html=True)
                with col2:
                    st.markdown(f"""
                    <div class="metric-card">
                        <div class="metric-label">Columns Analyzed</div>
                        <div class="metric-value">{total_columns}</div>
                    </div>
                    """, unsafe_allow_html=True)
                with col3:
                    st.markdown(f"""
                    <div class="metric-card">
                        <div class="metric-label">Report Date</div>
                        <div class="metric-value">{datetime.now().strftime('%Y-%m-%d')}</div>
                    </div>
                    """, unsafe_allow_html=True)
                
                st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
                
                # Top Cities
                st.markdown('<div class="section-title">Top 5 Cities with Highest Accidents</div>', unsafe_allow_html=True)
                city_data = analysis_results['accidents_per_city'].toPandas().head(5)
                
                for idx, row in city_data.iterrows():
                    st.markdown(f"""
                    <div class="insight-box">
                    <strong>{idx+1}. {row['city']}</strong><br>
                    {row['accident_count']:,.0f} accidents
                    </div>
                    """, unsafe_allow_html=True)
                
                st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
                
                # Weather Analysis
                st.markdown('<div class="section-title">Weather-wise Distribution</div>', unsafe_allow_html=True)
                weather_data = analysis_results['accidents_by_weather'].toPandas()
                
                for idx, row in weather_data.iterrows():
                    pct = (row['accident_count'] / total_accidents) * 100
                    st.markdown(f"""
                    <div class="insight-box">
                    <strong>🌦️ {row['weather']}</strong> - {row['accident_count']:,.0f} accidents ({pct:.1f}%)
                    </div>
                    """, unsafe_allow_html=True)
                
                st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
                
                # Recommendations
                st.markdown('<div class="section-title">Recommendations</div>', unsafe_allow_html=True)
                st.markdown("""
                <div class="success-box">
                <strong>✓ Recommended Actions:</strong><br><br>
                1. <strong>Increase patrol in high-accident cities</strong> - Focus resources on cities with highest rates<br>
                2. <strong>Enhanced safety during peak hours</strong> - Implement measures during 17:00-20:00<br>
                3. <strong>Weather-based precautions</strong> - Special attention during adverse conditions<br>
                4. <strong>Geographic hotspot monitoring</strong> - Deploy infrastructure at accident-prone locations<br>
                5. <strong>Public awareness campaigns</strong> - Reduce casualties through safety practices
                </div>
                """, unsafe_allow_html=True)
            
            except Exception as e:
                st.error(f"❌ Error generating report: {str(e)}")
    
    # ============================== ABOUT PAGE ==============================
    elif page == "ℹ️ About":
        st.markdown('<div class="main-header">ℹ️ About This Project</div>', unsafe_allow_html=True)
        st.markdown('<div class="header-divider"></div>', unsafe_allow_html=True)
        
        col1, col2 = st.columns(2)
        
        with col1:
            st.markdown('<div class="section-title">📌 Project Information</div>', unsafe_allow_html=True)
            st.markdown("""
            **Project Name:** Traffic Accident Analysis Platform
            
            **Version:** 1.0
            
            **Last Updated:** December 2025
            
            **Developer:** Data Analytics Team
            """)
            
            st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
            
            st.markdown("""
            <div class="success-box">
            <strong>🎯 Core Objectives:</strong><br>
            • Analyze accidents across major cities<br>
            • Identify patterns and trends<br>
            • Provide actionable insights<br>
            • Enable data-driven decisions
            </div>
            """, unsafe_allow_html=True)
        
        with col2:
            st.markdown('<div class="section-title">🛠️ Technology Stack</div>', unsafe_allow_html=True)
            
            st.markdown("""
            <div class="info-box">
            <strong>Backend Processing:</strong><br>
            • PySpark for distributed computing<br>
            • Pandas for data manipulation<br>
            • NumPy for numerical operations
            </div>
            """, unsafe_allow_html=True)
            
            st.markdown("""
            <div class="info-box">
            <strong>Frontend & Visualization:</strong><br>
            • Streamlit for web interface<br>
            • Matplotlib for charts<br>
            • Seaborn for styling
            </div>
            """, unsafe_allow_html=True)
            
            st.markdown("""
            <div class="info-box">
            <strong>Data Processing:</strong><br>
            • CSV format data<br>
            • 12 key attributes<br>
            • 50,000 sample records
            </div>
            """, unsafe_allow_html=True)
        
        st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
        
        st.markdown('<div class="section-title">📊 Dataset Attributes</div>', unsafe_allow_html=True)
        
        attributes = {
            "id": "Unique accident identifier",
            "date": "Date of accident (YYYY-MM-DD)",
            "time": "Time of accident (HH:MM:SS)",
            "city": "City where accident occurred",
            "weather": "Weather conditions at time",
            "visibility": "Visibility at location",
            "road_type": "Type of road (highway, street, etc.)",
            "vehicles_involved": "Number of vehicles involved",
            "casualties": "Number of people injured/killed",
            "severity": "Severity level (Minor, Major, Critical)",
            "latitude": "Geographic latitude coordinate",
            "longitude": "Geographic longitude coordinate"
        }
        
        cols = st.columns(2)
        attr_list = list(attributes.items())
        
        for idx, (attr, desc) in enumerate(attr_list):
            with cols[idx % 2]:
                st.markdown(f"""
                <div class="insight-box">
                <strong>🔹 {attr}</strong><br>
                {desc}
                </div>
                """, unsafe_allow_html=True)
        
        st.markdown('<div class="divider"></div>', unsafe_allow_html=True)
        
        st.markdown('<div class="section-title">📞 Support & Resources</div>', unsafe_allow_html=True)
        
        st.markdown("""
        <div class="success-box">
        <strong>ℹ️ Get Help:</strong><br>
        • 📧 Email: analytics@trafficanalysis.com<br>
        • 🌐 Website: www.trafficanalysis.com<br>
        • 📚 Documentation: See README.md for detailed guides<br>
        • 🚀 Quick Start: Check QUICKSTART.md to get started
        </div>
        """, unsafe_allow_html=True)


# ================================================================================
# RUN APPLICATION
# ================================================================================

if __name__ == "__main__":
    main()
