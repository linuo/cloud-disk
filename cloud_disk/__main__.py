from __future__ import annotations

import argparse

from .auth import authorize
from .config import load_config
from .dashboard import run_dashboard
from .watcher import run


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload a local inbox to Baidu Netdisk.")
    parser.add_argument("command", choices=("auth", "run", "web"))
    parser.add_argument("--config", default="config.toml", help="path to TOML config")
    args = parser.parse_args()

    config = load_config(args.config)
    if args.command == "auth":
        authorize(config)
    elif args.command == "run":
        run(config)
    else:
        run_dashboard(config)


if __name__ == "__main__":
    main()
