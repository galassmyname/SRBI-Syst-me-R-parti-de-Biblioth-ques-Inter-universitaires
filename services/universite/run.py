"""Lance le service d'une université.

Utilisation :
    python run.py ugb     -> http://localhost:8001
    python run.py ucad    -> http://localhost:8002
    python run.py uadb    -> http://localhost:8003
"""
import os
import sys

import uvicorn

code = (sys.argv[1] if len(sys.argv) > 1 else "ugb").upper()
os.environ["UNIVERSITY_CODE"] = code

from app.config import PORT  # noqa: E402  (importé après avoir posé la variable)

if __name__ == "__main__":
    uvicorn.run("app.main:app", host="127.0.0.1", port=PORT, reload=False)
