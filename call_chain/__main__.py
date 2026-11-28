import json
from pathlib import Path
import sqlite3
import sys

from .dispatch import initialize, invoke

source = json.loads(Path(sys.argv[1]).read_text(encoding='utf8'))
with sqlite3.connect(sys.argv[2] if len(sys.argv) > 2 else ':memory:') as db:
    initialize(db)
    print(json.dumps([invoke(db, source['handlers'], **row) for row in source['calls']], sort_keys=True))
