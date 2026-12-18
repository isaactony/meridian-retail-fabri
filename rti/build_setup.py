"""Builds rti/setup_rti.py (one paste-able cell) from setup_template.py, fleet.kql and simulator.py."""
from pathlib import Path

here = Path(__file__).parent
src = (here / "setup_template.py").read_text()
src = src.replace("__KQL__", repr((here / "fleet.kql").read_text()))
src = src.replace("__SIM__", repr((here / "simulator.py").read_text()))
(here / "setup_rti.py").write_text(src)
print("wrote", here / "setup_rti.py")
