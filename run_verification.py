#!/usr/bin/env python3
"""One-command entry point for the stripe migration verification campaign.

Usage:
    python3 run_verification.py            # run the full 18-case crash matrix
    python3 run_verification.py matrix --only dualwrite-halfcopy
    python3 run_verification.py --help     # all CLI options

The package itself is importable as ``stripe_migration``; see README.md for the
design and for how to drive individual phases.
"""

import sys

from stripe_migration.cli import main

if __name__ == "__main__":
    argv = sys.argv[1:] or ["matrix"]
    raise SystemExit(main(argv))
