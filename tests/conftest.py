"""Test setup: import the shared module and the course helpers without writing anything into the course package."""
import os
import sys

sys.dont_write_bytecode = True  # course-assets-v1 is read-only: no __pycache__ next to the helpers

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "course-assets-v1", "seismohelpers", "python"))
sys.path.insert(0, os.path.join(ROOT, "src"))
