#!/bin/bash
# ============================================================================
# Traffic Accident Analysis - Automatic Setup Script (Linux/Mac)
# ============================================================================
# This script sets up the complete project environment

echo ""
echo "============================================================================"
echo "  Traffic Accident Analysis - Project Setup"
echo "============================================================================"
echo ""

# Check if Python is installed
if ! command -v python3 &> /dev/null; then
    echo "[ERROR] Python 3 is not installed"
    echo ""
    echo "Please install Python 3.8+ from https://www.python.org/downloads/"
    exit 1
fi

python3 --version
echo "[✓] Python is installed"

# Create virtual environment
echo ""
echo "[*] Creating virtual environment..."
python3 -m venv venv

# Activate virtual environment
echo "[✓] Virtual environment created"

# Upgrade pip
echo ""
echo "[*] Upgrading pip..."
source venv/bin/activate
python -m pip install --upgrade pip -q

echo "[✓] pip upgraded"

# Install requirements
echo ""
echo "[*] Installing project dependencies..."
echo "    This may take 2-3 minutes..."
pip install -r requirements.txt -q

if [ $? -ne 0 ]; then
    echo "[ERROR] Failed to install dependencies"
    exit 1
fi

echo "[✓] All dependencies installed successfully"

# Verify installation
echo ""
echo "[*] Verifying installation..."
python -c "import pyspark; import streamlit; import pandas; import matplotlib" 2>/dev/null

if [ $? -ne 0 ]; then
    echo "[WARNING] Some dependencies may not be properly installed"
else
    echo "[✓] All packages verified"
fi

# Create necessary directories
echo ""
echo "[*] Creating project directories..."
mkdir -p output_graphs logs

echo "[✓] Directories created"

# Summary
echo ""
echo "============================================================================"
echo "   Setup Complete!"
echo "============================================================================"
echo ""
echo "Next steps:"
echo ""
echo "1. Activate the virtual environment:"
echo "   source venv/bin/activate"
echo ""
echo "2. Run the web dashboard:"
echo "   streamlit run app.py"
echo ""
echo "3. Or run the standalone script:"
echo "   python traffic_accident_bigdata.py"
echo ""
echo "4. The dashboard will open at: http://localhost:8501"
echo ""
echo "For more information, see QUICKSTART.md"
echo ""
echo "============================================================================"
echo ""
