# 🚀 QUICK START GUIDE - Traffic Accident Analysis

## ⚡ 30-Second Setup

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Run the web app
streamlit run app.py

# 3. Open browser
# Dashboard opens at http://localhost:8501
```

---

## 📋 What You Get

✅ **Interactive Dashboard** - Real-time metrics and insights
✅ **7 Professional Charts** - Publication-quality visualizations
✅ **Detailed Analysis** - City, weather, time, severity insights
✅ **Executive Reports** - Automated summaries and recommendations
✅ **Big Data Processing** - Handles 1M+ row datasets efficiently

---

## 🎯 Three Ways to Use

### Option 1: Web Dashboard (Easiest)
```bash
streamlit run app.py
```
**Best for:** Interactive exploration, business stakeholders

### Option 2: Standalone Script
```bash
python traffic_accident_bigdata.py
```
**Best for:** Batch processing, automated reports

### Option 3: Custom Analysis
```python
from utils import load_data, clean_data, analyze_data, initialize_spark

spark = initialize_spark()
df = load_data(spark, 'traffic_accidents_50000.csv')
df_clean = clean_data(df)
results = analyze_data(df_clean)
```
**Best for:** Developers, custom workflows

---

## 📊 Dashboard Features

| Feature | Purpose |
|---------|---------|
| 🏠 Home | Project overview |
| 📈 Dashboard | Key metrics & overview |
| 🔍 Analysis | Detailed insights by dimension |
| 📊 Visualizations | Interactive charts |
| 📋 Reports | Summary reports & recommendations |
| ℹ️ About | Project information |

---

## 🔑 Key Insights You'll Get

1. **Which city has the most accidents?** → Dashboard shows top cities
2. **What time are accidents most common?** → Analysis by hour graph
3. **How does weather affect accidents?** → Weather-wise distribution
4. **Where are accident hotspots?** → Geographic scatter plot
5. **What's the severity distribution?** → Pie chart breakdown
6. **Any trends over time?** → Monthly trend analysis
7. **What actions to take?** → Recommendations in reports

---

## 🛠️ System Requirements

| Requirement | Minimum | Recommended |
|-------------|---------|-------------|
| RAM | 2GB | 8GB |
| CPU | Dual-core | Quad-core |
| Disk | 500MB | 2GB |
| Python | 3.8 | 3.10+ |

---

## 🐛 Quick Troubleshooting

**Problem:** Streamlit not found
```bash
pip install streamlit
```

**Problem:** CSV file not found
```
✓ Ensure traffic_accidents_50000.csv is in project folder
```

**Problem:** Out of memory
```python
# In config.py, reduce memory:
DRIVER_MEMORY = "1g"
```

**Problem:** Slow performance
```python
# In config.py, increase cores:
DEFAULT_PARALLELISM = 400
```

---

## 📁 Project Files

```
traffic-analysis-harshi/
├── app.py                          ⭐ Run this for web UI
├── traffic_accident_bigdata.py      For standalone execution
├── utils.py                         Helper functions
├── config.py                        Configuration settings
├── traffic_accidents_50000.csv      Your data
├── requirements.txt                 Dependencies
├── README.md                        Full documentation
└── QUICKSTART.md                    This file
```

---

## 🎓 Learning Path

1. **Start:** Run `streamlit run app.py`
2. **Explore:** Check out the Dashboard
3. **Learn:** Review Analysis tab for insights
4. **Visualize:** Look at charts in Visualizations tab
5. **Understand:** Read the full README.md
6. **Customize:** Modify utils.py for your needs

---

## 💡 Pro Tips

### Tip 1: Cache Data for Speed
```python
# Streamlit automatically caches loaded data
# First run takes longer, subsequent runs are instant
```

### Tip 2: Analyze Your Own Data
```bash
# Replace traffic_accidents_50000.csv with your data
# Ensure columns match required structure (see README)
```

### Tip 3: Customize Colors
```python
# In config.py, modify COLORS dictionary
# Then restart Streamlit app
```

### Tip 4: Export Reports
```bash
# Reports are auto-saved in output_graphs/
# Use for presentations or further analysis
```

---

## 🚀 Next Steps

1. ✅ Install dependencies
2. ✅ Run Streamlit app
3. ✅ Explore all tabs
4. ✅ Check generated reports
5. ✅ Customize with your data
6. ✅ Share insights with team

---

## 📞 Common Questions

**Q: Can I use my own dataset?**
A: Yes! Replace traffic_accidents_50000.csv with your CSV (with same columns)

**Q: How long does analysis take?**
A: ~15 seconds for 50K rows, ~60 seconds for 1M rows

**Q: Can I run without Streamlit?**
A: Yes, use `python traffic_accident_bigdata.py` for standalone mode

**Q: How do I modify the analysis?**
A: Edit utils.py analyze_data() function for custom analysis

**Q: Can this handle bigger datasets?**
A: Yes! Works with 1M+ rows, just adjust memory in config.py

---

## 🎉 You're All Set!

Run this command now:
```bash
streamlit run app.py
```

Your dashboard will open at `http://localhost:8501` 🎊

**Enjoy analyzing traffic accidents! 🚗📊**

---

**For detailed documentation, see README.md**
