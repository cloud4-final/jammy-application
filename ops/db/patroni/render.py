#!/usr/bin/env python3
"""Render a {{ name }} template from HADR_<NAME> environment variables (stdlib only, Python >= 3.9).

Usage: HADR_MEMBER=db_main ... python3 ops/db/patroni/render.py TEMPLATE > OUTPUT
Every placeholder must have a variable; values are inserted verbatim. Secrets come only from the
environment so they never appear in argv. Exit 2 on a missing variable or a leftover brace pair.
"""

import os
import re
import sys

PLACEHOLDER = re.compile(r"\{\{\s*([a-z0-9_]+)\s*\}\}")


class RenderError(Exception):
    pass


def render(text, env):
    def value(match):
        key = "HADR_" + match.group(1).upper()
        if key not in env:
            raise RenderError("missing variable " + key)
        return env[key]

    out = PLACEHOLDER.sub(value, text)
    if "{{" in out or "}}" in out:
        raise RenderError("unrendered braces left")
    return out


def main(argv):
    if len(argv) != 2:
        print("usage: render.py TEMPLATE", file=sys.stderr)
        return 2
    with open(argv[1], encoding="utf-8") as f:
        text = f.read()
    try:
        sys.stdout.write(render(text, os.environ))
    except RenderError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
