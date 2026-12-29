import os

DATA_DIR = os.path.dirname(os.path.abspath(__file__))

def get_data_path(filename: str) -> str:
    """ Returns the full path to a dataset file. """
    return os.path.join(DATA_DIR, filename)