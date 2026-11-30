#!/usr/bin/env python3
"""Render a secret-free check of both encrypted cleanup lease assets."""

import argparse
import os
import sys

from azure_sibling_cleanup_readback import render_lease_probe
from watchdog_schedule import read_registration, valid_lease


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registration_directory")
    parser.add_argument("run_id")
    args = parser.parse_args()
    try:
        lease = os.environ.get("ROCKSTREAM_G02_SIBLING_LEASE_ID")
        if not valid_lease(lease):
            raise ValueError("invalid sibling lease")
        source = render_lease_probe(read_registration(args.registration_directory, args.run_id), lease)
    except Exception:
        print("cleanup lease probe render refused", file=sys.stderr)
        return 2
    print(source, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
