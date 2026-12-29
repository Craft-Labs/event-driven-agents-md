"""Write a release into the GitOps manifests (run by the release workflow).

    python deploy/release.py --sha <commit> --chaos <none|runtime-bug|crashloop> --image <ref> --run-url <url>

Only lines marked `# release: <field>` are rewritten, so diffs stay one-line-per-field.
"""
from __future__ import annotations

import argparse
import re
from pathlib import Path

MANIFEST = Path(__file__).parent / "apps" / "orders-service" / "orders-service.yaml"
CHAOS = ("none", "runtime-bug", "crashloop")


def label(sha: str, chaos: str) -> str:
    return sha[:7] if chaos == "none" else f"{sha[:7]}+{chaos}"


def render(text: str, sha: str, chaos: str, image: str, run_url: str) -> str:
    values = {
        "label": f'"{label(sha, chaos)}"',
        "sha": f'"{sha}"',
        "chaos": f'"{chaos}"',
        "run-url": f'"{run_url}"',
        "image": image,
        "env-release": f'{{name: RELEASE, value: "{label(sha, chaos)}"}}',
        "env-chaos": f'{{name: CHAOS, value: "{chaos}"}}',
    }

    def replace(match: re.Match[str]) -> str:
        indent, key, sep, field = match["indent"], match["key"], match["sep"], match["field"]
        return f"{indent}{key}{sep}{values[field]} # release: {field}"

    pattern = r"^(?P<indent>[ \t]*(?:- )?)(?P<key>[\w/.-]+)(?P<sep>:[ \t]*)(?:.*?) # release: (?P<field>[\w-]+)$"
    out = re.sub(pattern, replace, text, flags=re.MULTILINE)
    # env entries are list items without a key ("- {name: ...} # release: env-x")
    return re.sub(r"^(?P<indent>[ \t]*- )\{.*\} # release: (?P<field>env-[\w-]+)$",
                  lambda m: f"{m['indent']}{values[m['field']]} # release: {m['field']}", out, flags=re.MULTILINE)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sha", required=True)
    ap.add_argument("--chaos", default="none", choices=CHAOS)
    ap.add_argument("--image", required=True)
    ap.add_argument("--run-url", default="")
    args = ap.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.sha):
        raise SystemExit("--sha must be a full commit hash")
    MANIFEST.write_text(render(MANIFEST.read_text(encoding="utf-8"), args.sha, args.chaos, args.image, args.run_url),
                        encoding="utf-8")
    print(f"release {label(args.sha, args.chaos)} -> {MANIFEST}")


if __name__ == "__main__":
    main()
