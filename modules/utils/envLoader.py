import configparser
import os
from pathlib import Path


def load_env_to_os(env_path: str):
    """
    Load env-style config file into OS environment variables.
    Supports multiple DB configs.
    """

    config = configparser.ConfigParser()
    env_file = Path(env_path)

    if not env_file.exists():
        raise FileNotFoundError(f"Env file not found: {env_path}")

    config.read(env_file)

    if "client" not in config:
        raise ValueError("Missing [client] section in env file")

    os.environ["MYSQL_USER"] = config.get("client", "user")
    os.environ["MYSQL_PASSWORD"] = config.get("client", "password")
    os.environ["MYSQL_HOST"] = config.get("client", "host")
    os.environ["MYSQL_PORT"] = config.get("client", "port")