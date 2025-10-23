import sys
from pathlib import Path

# Tambahkan root project ke sys.path agar src/* bisa diimport di semua test
sys.path.insert(0, str(Path(__file__).parent))
