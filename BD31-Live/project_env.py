"""Select the existing project interpreter before importing the benchmark."""
import os
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
root = Path(os.environ.get("BD31_ROOT", HERE.parent)).resolve()
if (HERE.parent / 'src/bd31').is_dir():
    root = HERE.parent

def launch(script):
    env = root / '.venv'
    python = env / 'Scripts/python.exe'
    if not python.is_file():
        raise SystemExit(f'BD-31 Python not found at {python}. Set BD31_ROOT to the project folder.')
    if Path(sys.prefix).resolve() != env.resolve():
        if os.environ.get('BD31_RELAUNCHED') == '1':
            raise SystemExit('Could not activate the BD-31 project environment.')
        print('Switching to BD-31 Python:', python, flush=True)
        result = subprocess.run([str(python), '-B', '-u', str(Path(script).resolve()), *sys.argv[1:]],
                                cwd=HERE, env=dict(os.environ, BD31_RELAUNCHED='1'))
        raise SystemExit(result.returncode)
    print('BD-31 Python:', sys.executable, flush=True)
