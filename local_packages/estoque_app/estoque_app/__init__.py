import sys
from importlib.metadata import version

__version__ = "0.1.0"


def run():
    print(f"Python executable: {sys.executable}")
    print(f"Python version: {sys.version}")
    print(f"estoque_app version: {__version__}")
    print(f"rich version: {version('rich')}")
    print("Atualizando estoque...")
