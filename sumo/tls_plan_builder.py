from pathlib import Path
import xml.etree.ElementTree as ET
import yaml

from network_inspector import load_network_root

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT_DIR = SCRIPT_DIR.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "junctions.yaml"


def load_junction_config(config_path: Path = DEFAULT_CONFIG_PATH) -> dict:
    if not config_path.exists():
        raise FileNotFoundError(f"Junction config not found: {config_path}")

    with open(config_path, "r", encoding="utf-8") as file_handle:
        return yaml.safe_load(file_handle)


def read_base_tls_logics(net_path: Path) -> dict[str, ET.Element]:
    root = load_network_root(net_path)
    tls_map = {}
    for tl in root.findall("tlLogic"):
        tls_map[tl.attrib["id"]] = tl
    return tls_map


def build_static_tl_element(
    base_tl: ET.Element,
    program_id: str,
    main_indices: list[int],
    side_indices: list[int],
    main_green: int,
    side_green: int,
) -> ET.Element:
    tl_el = ET.Element(
        "tlLogic",
        {
            "id": base_tl.attrib["id"],
            "type": "static",
            "programID": program_id,
            "offset": base_tl.attrib.get("offset", "0"),
        },
    )

    for index, base_phase in enumerate(base_tl.findall("phase")):
        duration = base_phase.attrib["duration"]
        if index in main_indices:
            duration = str(main_green)
        elif index in side_indices:
            duration = str(side_green)

        ET.SubElement(
            tl_el,
            "phase",
            {
                "duration": duration,
                "state": base_phase.attrib["state"],
            },
        )

    return tl_el


def build_background_static_tl(base_tl: ET.Element, program_id: str) -> ET.Element:
    tl_el = ET.Element(
        "tlLogic",
        {
            "id": base_tl.attrib["id"],
            "type": "static",
            "programID": program_id,
            "offset": base_tl.attrib.get("offset", "0"),
        },
    )

    for base_phase in base_tl.findall("phase"):
        ET.SubElement(
            tl_el,
            "phase",
            {
                "duration": base_phase.attrib["duration"],
                "state": base_phase.attrib["state"],
            },
        )

    return tl_el


def generate_tls_plans_file(config_path: Path = DEFAULT_CONFIG_PATH) -> Path:
    config = load_junction_config(config_path)
    net_path = PROJECT_ROOT_DIR / config["network"]["net_path"]
    output_path = PROJECT_ROOT_DIR / config["network"]["tls_plans_path"]

    base_tls_map = read_base_tls_logics(net_path)
    plan_durations = config["plan_durations"]
    fixed_plan_id = config["plans"]["fixed"]

    # Keep fixed_default last so SUMO activates it by default on startup
    plan_order = [
        config["plans"]["low"],
        config["plans"]["medium"],
        config["plans"]["high_main"],
        config["plans"]["high_side"],
        fixed_plan_id,
    ]

    additional_root = ET.Element("additional")
    controlled_ids = set()

    for junction in config["junctions"]:
        tl_id = junction["tl_id"]
        if tl_id not in base_tls_map:
            raise ValueError(f"Traffic light ID not found in network: {tl_id}")

        controlled_ids.add(tl_id)
        base_tl = base_tls_map[tl_id]

        for plan_id in plan_order:
            durations = plan_durations[plan_id]
            tl_el = build_static_tl_element(
                base_tl=base_tl,
                program_id=plan_id,
                main_indices=junction["main_phase_indices"],
                side_indices=junction["side_phase_indices"],
                main_green=durations["main_green"],
                side_green=durations["side_green"],
            )
            additional_root.append(tl_el)

    # Convert remaining background traffic lights to static for fair experiments
    for tl_id, base_tl in base_tls_map.items():
        if tl_id in controlled_ids:
            continue
        additional_root.append(build_background_static_tl(base_tl, fixed_plan_id))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    ET.indent(additional_root, space="    ")
    tree = ET.ElementTree(additional_root)
    tree.write(output_path, encoding="utf-8", xml_declaration=True)
    return output_path


def main() -> None:
    output_path = generate_tls_plans_file()
    print(f"Generated static TLS plans file: {output_path}")


if __name__ == "__main__":
    main()
