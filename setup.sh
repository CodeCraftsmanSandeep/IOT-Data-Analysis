#!/bin/bash

# Exit on error
set -e

echo "🔹 Creating virtual environment..."
python3 -m venv venv

echo "🔹 Activating virtual environment..."
# Mac / Linux
source venv/bin/activate

echo "🔹 Upgrading pip..."
pip install --upgrade pip

echo "🔹 Installing dependencies from requirements.txt..."
pip install -r requirements.txt

echo "✅ Setup complete!"
echo "To activate the environment later, run:"
echo "source venv/bin/activate"
