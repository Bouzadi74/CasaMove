from __future__ import annotations

import argparse
import json
from pathlib import Path

from casamove.config import load_config
from casamove.data_validation import inspect_sources


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="CasaMove pipeline commands")
    subparsers = parser.add_subparsers(dest="command", required=True)
    show_config = subparsers.add_parser("show-config", help="load and print resolved settings")
    show_config.add_argument("--config", default=None, help="path to a YAML configuration file")
    inspect_data = subparsers.add_parser(
        "inspect-data", help="contrôler les sources de données de la semaine 1"
    )
    inspect_data.add_argument("--max-rows", type=int, default=None)
    inspect_data.add_argument(
        "--output", type=Path, default=Path("output/reports/week1_data_inventory.json")
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    if args.command == "show-config":
        print(json.dumps(load_config(args.config), indent=2, ensure_ascii=False))
    elif args.command == "inspect-data":
        config = load_config()
        report = inspect_sources(
            porto=Path(config["sources"]["porto_trips"]),
            attributes=Path(config["sources"]["arrondissement_attributes"]),
            boundaries=Path(config["sources"]["arrondissement_boundaries"]),
            max_rows=args.max_rows,
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()

