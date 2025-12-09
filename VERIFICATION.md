# 🔍 INSTALLATION VERIFICATION GUIDE

## Verify Your Project Installation

After setup, use this checklist to verify everything is working correctly.

---

## ✅ Step-by-Step Verification

### Step 1: Check Python Installation
```bash
python --version
```
✓ **Expected:** Python 3.8 or higher

### Step 2: Check Project Files
Verify all files exist in project directory:
```bash
ls -la  # On Linux/Mac
dir     # On Windows
```

✓ **Files should include:**
- app.py
- utils.py
- config.py
- traffic_accident_bigdata.py
- traffic_accidents_50000.csv
- requirements.txt
- README.md
- QUICKSTART.md

### Step 3: Verify Package Installation
```bash
python -c "import pyspark; import streamlit; import pandas; print('✓ All packages OK')"
```

✓ **Expected:** No errors, prints "✓ All packages OK"

### Step 4: Check PySpark
```bash
python -c "from pyspark.sql import SparkSession; print('✓ PySpark OK')"
```

✓ **Expected:** No errors, prints "✓ PySpark OK"

### Step 5: Check Streamlit
```bash
streamlit --version
```

✓ **Expected:** Streamlit version number

### Step 6: Verify CSV Dataset
```bash
python -c "import pandas as pd; df = pd.read_csv('traffic_accidents_50000.csv'); print(f'✓ CSV OK: {len(df)} rows')"
```

✓ **Expected:** CSV loads successfully with row count

---

## 🧪 Run Tests

### Test 1: Import All Modules
```bash
python -c "
import app
import utils
import config
print('✓ All modules import successfully')
"
```

### Test 2: Run Utilities Test
```bash
python -c "
from utils import initialize_spark, load_data, clean_data
spark = initialize_spark()
print('✓ Spark initialization successful')
spark.stop()
"
```

### Test 3: Load Sample Data
```bash
python -c "
from utils import initialize_spark, load_data, clean_data
spark = initialize_spark()
df = load_data(spark, 'traffic_accidents_50000.csv')
print(f'✓ Data loaded: {df.count()} rows')
spark.stop()
"
```

---

## 🚀 Test Application Launch

### Test Streamlit App
```bash
streamlit run app.py
```

✓ **Expected:**
- Browser opens automatically
- Dashboard visible at http://localhost:8501
- All 6 navigation tabs visible
- No errors in console

### Quick Streamlit Test
Press `Ctrl+C` after 5 seconds to stop.

---

## 📊 Test Full Analysis Pipeline

### Run Complete Pipeline
```bash
python traffic_accident_bigdata.py
```

✓ **Expected:**
- Data loading begins
- Data cleaning executes
- Analysis runs
- Visualizations generate
- Report saves to output_graphs/
- Complete in ~15-30 seconds

### Verify Output Files
Check that these files were created:
```bash
ls output_graphs/
```

✓ **Should include:**
- 01_accidents_per_city.png
- 02_accident_trends.png
- 03_heatmap_hour_vs_day.png
- 04_severity_distribution.png
- 05_accident_clusters.png
- 06_weather_accidents.png
- 07_accidents_by_hour.png
- summary_report.txt

---

## 🔧 Docker Verification (Optional)

### Check Docker Installation
```bash
docker --version
docker-compose --version
```

### Build Docker Image
```bash
docker build -t traffic-analysis .
```

✓ **Expected:** Image builds successfully

### Run Docker Container
```bash
docker-compose up
```

✓ **Expected:**
- Container starts
- App available at http://localhost:8501
- Health check passes

---

## 🐛 Common Issues & Solutions

### Issue: "Python not found"
**Solution:**
```bash
# Make sure Python 3.8+ is installed from python.org
# Ensure "Add Python to PATH" was checked during installation
```

### Issue: "Module not found"
**Solution:**
```bash
pip install -r requirements.txt
```

### Issue: "CSV file not found"
**Solution:**
```bash
# Verify traffic_accidents_50000.csv is in project root
ls traffic_accidents_50000.csv
```

### Issue: "Streamlit command not found"
**Solution:**
```bash
pip install streamlit
```

### Issue: "Out of memory"
**Solution:**
Edit `config.py`:
```python
class SparkConfig:
    DRIVER_MEMORY = "2g"  # Reduce from 4g
```

### Issue: "Port 8501 already in use"
**Solution:**
```bash
streamlit run app.py --server.port 8502
```

---

## ✨ Performance Verification

### Check Processing Speed
Run this command and note the time:
```bash
time python traffic_accident_bigdata.py
```

✓ **Expected:** 15-30 seconds for 50K rows

### Monitor Memory Usage
Watch memory while running:
```bash
# On Linux/Mac
top -l 1 | grep "Mem:"

# On Windows
wmic OS get TotalVisibleMemorySize,FreePhysicalMemory
```

✓ **Expected:** Memory usage under 4GB

---

## 📋 Final Checklist

Before considering installation complete, verify:

- [x] Python 3.8+ installed
- [x] All project files present
- [x] requirements.txt installed
- [x] PySpark working
- [x] Streamlit working
- [x] CSV dataset loads
- [x] Streamlit app launches
- [x] Full pipeline runs successfully
- [x] Output files generated
- [x] No errors in console

---

## 🎉 Installation Complete!

If all checks pass, your installation is **complete and ready to use!**

### Quick Command Reference

**Start Web Dashboard:**
```bash
streamlit run app.py
```

**Run Batch Analysis:**
```bash
python traffic_accident_bigdata.py
```

**Run with Docker:**
```bash
docker-compose up
```

---

## 📞 Troubleshooting Help

If you encounter issues:

1. **Check:** README.md → Troubleshooting section
2. **Read:** DEVELOPMENT.md → Debugging section
3. **Verify:** All installation steps above
4. **Test:** Individual components with commands above

---

## 🌟 You're All Set!

Your Traffic Accident Analysis project is ready to use.

**Next Step:** Open your browser and go to:
```
http://localhost:8501
```

**Happy analyzing! 🚗📊**

---

**Installation Verified:** ✅
**Status:** Ready for Production
**Date:** December 2025
