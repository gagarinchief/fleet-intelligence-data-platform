"""Fail CI for broken repository links, missing deliverables or unmatched code fences."""

import re
from pathlib import Path

expected = "architecture aws-pipeline analytics-recovery distributed-spark data-flow data-model data-quality reliability observability testing-strategy performance deployment platform-extensions demo-guide engineering-decisions troubleshooting career-portfolio".split()
for page in expected:
    assert Path("docs", page + ".md").is_file(), page
for path in [
    Path("README.md"),
    Path("IMPLEMENTATION_STATUS.md"),
    Path("DELIVERY_REPORT.md"),
    *Path("docs").rglob("*.md"),
]:
    text = path.read_text(encoding="utf-8")
    assert len(text.split()) > 50, path
    assert text.count("```") % 2 == 0, path
    for target in re.findall(r"\]\(([^ )]+)\)", text):
        if not target.startswith(("http:", "https:", "#")):
            assert (path.parent / target.split("#")[0]).exists(), (path, target)
assert (
    len(
        re.findall(
            r"^\d+\. \*\*", Path("docs/career-portfolio.md").read_text(encoding="utf-8"), re.M
        )
    )
    >= 40
)
print("Documentation inventory, interview bank, code fences and local links passed")
