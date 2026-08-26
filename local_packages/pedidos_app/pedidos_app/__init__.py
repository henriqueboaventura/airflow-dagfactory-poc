import sys

__version__ = "0.1.0"


def run():
    import emoji

    print(f"Python executable: {sys.executable}")
    print(f"Python version: {sys.version}")
    print(f"pedidos_app version: {__version__}")
    print(emoji.emojize("Processando pedidos... :package:"))
