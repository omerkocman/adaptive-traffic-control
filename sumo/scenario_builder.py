import os
from pathlib import Path
import xml.etree.ElementTree as ET
import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT_DIR = SCRIPT_DIR.parent
SCENARIOS_DIR = SCRIPT_DIR / "scenarios"
DEFAULT_SCENARIOS_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "scenarios.yaml"
DEFAULT_JUNCTIONS_CONFIG_PATH = PROJECT_ROOT_DIR / "config" / "junctions.yaml"


def load_yaml_file(config_path: Path) -> dict:
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(config_path, "r", encoding="utf-8") as file_handle:
        return yaml.safe_load(file_handle)


def write_route_file(
    output_path: Path,
    vehicle_type: dict,
    routes: dict[str, str],
    flows: list[dict],
) -> None:
    root = ET.Element("routes")

    vtype_attrs = {}
    for key, value in vehicle_type.items():
        vtype_attrs[key] = str(value)
    ET.SubElement(root, "vType", vtype_attrs)

    for route_id, edge_list in routes.items():
        ET.SubElement(root, "route", {"id": route_id, "edges": edge_list})

    sorted_flows = sorted(flows, key=lambda item: (item["begin"], item["id"]))
    vtype_id = str(vehicle_type["id"])

    for flow in sorted_flows:
        route_id = flow["route"]
        if route_id not in routes:
            raise ValueError(f"Unknown route ID in flow '{flow['id']}': {route_id}")

        ET.SubElement(
            root,
            "flow",
            {
                "id": str(flow["id"]),
                "type": vtype_id,
                "route": route_id,
                "begin": str(flow["begin"]),
                "end": str(flow["end"]),
                "probability": f"{float(flow['probability']):.3f}",
                "departLane": "best",
                "departSpeed": "max",
            },
        )

    ET.indent(root, space="    ")
    tree = ET.ElementTree(root)
    tree.write(output_path, encoding="utf-8", xml_declaration=True)


def write_bottleneck_additional(output_path: Path, lane_closures: list[dict]) -> None:
    root = ET.Element("additional")

    for closure in lane_closures:
        rerouter = ET.SubElement(
            root,
            "rerouter",
            {
                "id": str(closure["id"]),
                "edges": str(closure["edge"]),
            },
        )
        interval = ET.SubElement(
            rerouter,
            "interval",
            {
                "begin": str(closure["begin"]),
                "end": str(closure["end"]),
            },
        )
        ET.SubElement(
            interval,
            "closingLaneReroute",
            {
                "id": str(closure["lane"]),
                "disallow": "all",
            },
        )

    ET.indent(root, space="    ")
    tree = ET.ElementTree(root)
    tree.write(output_path, encoding="utf-8", xml_declaration=True)


def write_sumocfg_file(
    scenario_dir: Path,
    net_path: Path,
    tls_plans_path: Path,
    sim_settings: dict,
    has_bottleneck_add: bool,
) -> Path:
    root = ET.Element("configuration")

    rel_net = os.path.relpath(net_path, scenario_dir).replace("\\", "/")
    rel_tls = os.path.relpath(tls_plans_path, scenario_dir).replace("\\", "/")

    additional_files = [rel_tls]
    if has_bottleneck_add:
        additional_files.append("bottleneck.add.xml")

    input_el = ET.SubElement(root, "input")
    ET.SubElement(input_el, "net-file", {"value": rel_net})
    ET.SubElement(input_el, "route-files", {"value": "routes.rou.xml"})
    ET.SubElement(input_el, "additional-files", {"value": ",".join(additional_files)})

    time_el = ET.SubElement(root, "time")
    ET.SubElement(time_el, "begin", {"value": str(sim_settings["begin_seconds"])})
    ET.SubElement(time_el, "end", {"value": str(sim_settings["end_seconds"])})
    ET.SubElement(time_el, "step-length", {"value": str(sim_settings["step_length"])})

    processing_el = ET.SubElement(root, "processing")
    ET.SubElement(
        processing_el,
        "time-to-teleport",
        {"value": str(sim_settings["time_to_teleport"])},
    )

    report_el = ET.SubElement(root, "report")
    ET.SubElement(report_el, "no-step-log", {"value": "true"})

    config_path = scenario_dir / "simulation.sumocfg"
    ET.indent(root, space="    ")
    tree = ET.ElementTree(root)
    tree.write(config_path, encoding="utf-8", xml_declaration=True)
    return config_path


def build_all_scenarios(
    scenarios_config_path: Path = DEFAULT_SCENARIOS_CONFIG_PATH,
    junctions_config_path: Path = DEFAULT_JUNCTIONS_CONFIG_PATH,
) -> list[Path]:
    scenarios_config = load_yaml_file(scenarios_config_path)
    junctions_config = load_yaml_file(junctions_config_path)

    net_path = PROJECT_ROOT_DIR / junctions_config["network"]["net_path"]
    tls_plans_path = PROJECT_ROOT_DIR / junctions_config["network"]["tls_plans_path"]

    sim_settings = scenarios_config["simulation"]
    vehicle_type = scenarios_config["vehicle_type"]
    routes = scenarios_config["routes"]
    background_flows = scenarios_config.get("background_flows", [])

    created_configs = []
    for scenario_name, definition in scenarios_config["scenarios"].items():
        scenario_dir = SCENARIOS_DIR / scenario_name
        scenario_dir.mkdir(parents=True, exist_ok=True)

        all_flows = list(definition["flows"]) + list(background_flows)
        route_path = scenario_dir / "routes.rou.xml"
        write_route_file(route_path, vehicle_type, routes, all_flows)

        lane_closures = definition.get("lane_closures", [])
        has_bottleneck = len(lane_closures) > 0
        if has_bottleneck:
            bottleneck_path = scenario_dir / "bottleneck.add.xml"
            write_bottleneck_additional(bottleneck_path, lane_closures)

        config_path = write_sumocfg_file(
            scenario_dir=scenario_dir,
            net_path=net_path,
            tls_plans_path=tls_plans_path,
            sim_settings=sim_settings,
            has_bottleneck_add=has_bottleneck,
        )
        created_configs.append(config_path)

    return created_configs


def main() -> None:
    configs = build_all_scenarios()
    for config_path in configs:
        print(f"Generated scenario config: {config_path}")


if __name__ == "__main__":
    main()
