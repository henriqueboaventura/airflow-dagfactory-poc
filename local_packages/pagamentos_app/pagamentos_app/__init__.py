import sys

__version__ = "0.1.0"


def run():
    import requests

    print(f"Python executable: {sys.executable}")
    print(f"Python version: {sys.version}")
    print(f"pagamentos_app version: {__version__}")
    print(f"requests version: {requests.__version__}")
    print("Processando pagamentos...")
