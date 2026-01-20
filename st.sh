#!/bin/bash

echo "=============================="
echo " Updating system"
echo "=============================="

echo "=============================="
echo " Installing system packages"
echo "=============================="
apt add python3 python3-pip python3-venv screen git

echo "=============================="
echo " Creating virtual environment"
echo "=============================="
python3 -m venv venv
source venv/bin/activate

echo "=============================="
echo " Upgrading pip"
echo "=============================="
pip install --upgrade pip

echo "=============================="
echo " Installing Python libraries"
echo "=============================="
pip install python-telegram-bot aiohttp aiofiles

echo "=============================="
echo " Starting bot"
echo "=============================="
python3 b.py
