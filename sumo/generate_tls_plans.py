import os
import sys
import xml.etree.ElementTree as ET
from pathlib import Path


ADAPTIVE_PLANS = {
    "plan_low": (22, 22),
    "plan_medium": (36, 36),
    "plan_high_dir1": (52, 18),
    "plan_high_dir2": (18, 52),
    "fixed_default": (30, 30),
}


def load_env(env_path: str = ".env") -> None:
    path = Path(env_path)
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def classify_phases(tl_element: ET.Element) -> list[dict]:
    classified = []
    for idx, phase in enumerate(tl_element.findall("phase")):
        duration = int(float(phase.attrib["duration"]))
        state = phase.attrib["state"]
        state_lower = state.lower()

        if "y" in state_lower or "g" not in state_lower:
            role = "TRANSITION"
        elif duration < 15:
            role = "SHORT_GREEN"
        else:
            role = "MAJOR_GREEN"

        classified.append({
            "index": idx,
            "duration": duration,
            "state": state,
            "role": role,
        })

    return classified


def build_tl_element(
    tl_id: str,
    phases: list[dict],
    program_id: str,
    green_durations: tuple[int, int] | None = None,
) -> ET.Element:
    tl_elem = ET.Element(
        "tlLogic",
        {
            "id": tl_id,
            "type": "static",
            "programID": program_id,
            "offset": "0",
        },
    )

    major_slot = 0
    for p in phases:
        if p["role"] == "MAJOR_GREEN" and green_durations is not None:
            duration = green_durations[major_slot]
            major_slot += 1
        else:
            duration = p["duration"]

        ET.SubElement(
            tl_elem,
            "phase",
            {"duration": str(duration), "state": p["state"]},
        )

    return tl_elem


def main():
    load_env()

    NET_DIR = os.getenv("SUMO_NETWORK_DIR", "sumo/network")
    NET_FILE = os.getenv("SUMO_NETWORK_FILE", "network.net.xml")
    TLS_DIR = os.getenv("SUMO_TLS_DIR", "sumo/tls")

    NET_PATH = Path(NET_DIR) / NET_FILE
    NET_NAME = NET_FILE.removesuffix(".net.xml").removesuffix(".xml")
    OUTPUT_PATH = Path(TLS_DIR) / f"{NET_NAME}_tls_plans.add.xml"

    if not NET_PATH.exists():
        print(f"[ERROR] Network file not found: {NET_PATH}")
        sys.exit(1)

    tree = ET.parse(NET_PATH)
    root = tree.getroot()

    tl_list = root.findall("tlLogic")
    print(f"[INFO] Loaded network: {NET_PATH}")
    print(f"[INFO] Total traffic lights found: {len(tl_list)}\n")

    additional_root = ET.Element("additional")
    adaptive_count = 0
    fixed_count = 0

    for tl in tl_list:
        tl_id = tl.attrib["id"]
        phases = classify_phases(tl)
        major_greens = [p for p in phases if p["role"] == "MAJOR_GREEN"]

        if len(major_greens) == 2:
            status = "ADAPTIVE-READY"
            adaptive_count += 1
            for plan_name, durations in ADAPTIVE_PLANS.items():
                additional_root.append(
                    build_tl_element(tl_id, phases, plan_name, durations)
                )
        else:
            status = "FIXED-ONLY"
            fixed_count += 1
            additional_root.append(
                build_tl_element(tl_id, phases, "fixed_default")
            )

        print(f"- {tl_id} [{status}] (Major greens: {len(major_greens)})")

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    ET.indent(additional_root, space="    ")
    ET.ElementTree(additional_root).write(
        OUTPUT_PATH, encoding="utf-8", xml_declaration=True
    )

    print(f"\n[INFO] Adaptive-ready: {adaptive_count} | Fixed-only: {fixed_count}")
    print(f"[INFO] Generated TLS plans file: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()