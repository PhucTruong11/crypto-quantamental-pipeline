import os
import sys

from dotenv import load_dotenv

# Airflow mounts project settings only into the workload. Compose uses env_file.
load_dotenv("/run/crypto/settings.env", override=False)
os.execvp(sys.argv[1], sys.argv[1:])
