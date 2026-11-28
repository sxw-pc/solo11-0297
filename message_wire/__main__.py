import json
from pathlib import Path
import sys

from .subscriber import exercise

print(json.dumps(exercise(json.loads(Path(sys.argv[1]).read_text(encoding='utf8'))), sort_keys=True))
