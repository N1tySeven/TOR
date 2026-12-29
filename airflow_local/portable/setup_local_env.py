"""Generate test-only login defaults and fresh internal secrets; never overwrite."""
import argparse
from base64 import urlsafe_b64encode
from pathlib import Path
import os
import secrets

root = Path(__file__).resolve().parent.parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--random-passwords", action="store_true",
                    help="Use fresh random UI/MinIO passwords instead of convenience test defaults.")
parser.add_argument("--enable-silo", action="store_true",
                    help="Allow manual live runs with the repository .env; do not enable schedules.")
args = parser.parse_args()
if args.enable_silo and not (root.parent / ".env").is_file():
    raise SystemExit("Missing repository .env; cannot enable SILO.")
configs = {
    ".env": {
        "AIRFLOW_UID": os.getuid() if hasattr(os, "getuid") else 50000,
        "AIRFLOW_DB_PASSWORD": secrets.token_hex(24),
        "_AIRFLOW_WWW_USER_USERNAME": "admin",
        "_AIRFLOW_WWW_USER_PASSWORD": secrets.token_hex(18) if args.random_passwords else "1234",
        "AIRFLOW__API_AUTH__JWT_SECRET": secrets.token_hex(32),
        "FERNET_KEY": urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii"),
        "AIRFLOW_UI_PORT": 38080,
        "MINIO_API_PORT": 39000,
        "MINIO_CONSOLE_PORT": 39001,
        "SPLIT_ENABLE_SCHEDULES": "false",
        "SPLIT_ALLOW_LIVE": "true" if args.enable_silo else "false",
    },
    "minio.env": {
        "MINIO_ROOT_USER": "admin",
        "MINIO_ROOT_PASSWORD": secrets.token_hex(24) if args.random_passwords else "12345678",
    },
}
configs["minio.env"]["MINIO_ACCESS_KEY"] = configs["minio.env"]["MINIO_ROOT_USER"]
configs["minio.env"]["MINIO_SECRET_KEY"] = configs["minio.env"]["MINIO_ROOT_PASSWORD"]
if any((root / name).exists() for name in configs):
    raise SystemExit("Existing .env or minio.env found; refusing to overwrite.")
for name, values in configs.items():
    fd = os.open(root / name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
        stream.writelines(f"{key}={value}\n" for key, value in values.items())
for name in ("runtime", "inputs", "logs", "config", "plugins"):
    (root / name).mkdir(exist_ok=True)
print("Created local configuration and fresh internal secrets. Test-only login defaults are documented in README_TH.md.")
