#!/usr/bin/env python3
"""Root compatibility entry point for ``python run_validator.py ...``."""

from db_failover_validator.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
