"""One configuration and dotenv loader for Python and Windows launchers."""
import os
from pathlib import Path
import yaml

PROJECT = Path(__file__).resolve().parents[2]

def load(path=None):
    config_path = Path(path).resolve() if path else PROJECT / 'config/pipeline.yaml'
    cfg = yaml.safe_load(config_path.read_text(encoding='utf-8'))
    # All configured filesystem paths are project-relative, independent of cwd.
    cfg.setdefault('structured_output', 'data/structured')
    for key in ('database', 'output', 'state', 'structured_output'):
        cfg[key] = (PROJECT / cfg[key]).resolve()
    env = {}
    file = PROJECT / '.env'
    if file.is_file():
        for line in file.read_text(encoding='utf-8-sig').splitlines():
            if not line.strip() or line.lstrip().startswith('#') or '=' not in line: continue
            key, value = line.split('=', 1)
            env[key.strip()] = value.strip().strip('\"').strip("'")
    env.update(os.environ)
    cfg['credentials'] = env
    return cfg
