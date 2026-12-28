"""Trade Replicator Hub.

Loads .env BEFORE any submodule is imported.

This ordering is load-bearing. Modules such as ``alerting`` read
``os.getenv()`` into module-level constants at import time, so calling
``load_dotenv()`` anywhere later: including at the top of ``main.py``,
which imports ``alerting`` on its own first line: would silently have no
effect. Package ``__init__`` runs before any submodule, so it is the only
correct place for this.
"""

from pathlib import Path

import os

ENV_PATH = Path(os.getenv("ENV_FILE")
                or Path(__file__).resolve().parent.parent / ".env")

try:
    from dotenv import load_dotenv
except ImportError:  # python-dotenv not installed
    ENV_LOADED = False
    ENV_ERROR = "python-dotenv is not installed (pip install -r requirements.txt)"
else:
    ENV_ERROR = ""
    if ENV_PATH.exists():
        ENV_LOADED = load_dotenv(ENV_PATH)
    else:
        ENV_LOADED = False
        ENV_ERROR = f"no .env file at {ENV_PATH}"
