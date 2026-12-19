"""One-command bootstrap. Install only into the dedicated web environment."""
import hashlib
from pathlib import Path
import subprocess
import sys
import venv

root = Path(__file__).resolve().parents[1]
env = root / ".venv-web"
python = env / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
lock = root / "requirements-web.txt"
stamp = env / "web-lock.sha256"
digest = hashlib.sha256(lock.read_bytes()).hexdigest()
if not python.exists():
    venv.create(env, with_pip=True)
if not stamp.exists() or stamp.read_text() != digest:
    subprocess.run([python, "-m", "pip", "install", "--only-binary=:all:", "-r", lock], check=True, cwd=root)
    subprocess.run([python, "-m", "pip", "check"],check=True,cwd=root)
    stamp.write_text(digest)
try:
    sys.exit(subprocess.call([python, "-m", "finsight.web.demo", *sys.argv[1:]],cwd=root))
except KeyboardInterrupt:
    pass
