import os
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict, deque
from pathlib import Path


NORMAL_RATE = 450.0
SURGE_RATE = 1200.0
BACKGROUND_RATE = 300.0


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


def allows_passenger(edge_element: ET.Element) -> bool:
    for lane in edge_element.findall("lane"):
        allow = lane.attrib.get("allow", "")
        disallow = lane.attrib.get("disallow", "")

        if allow:
            if "passenger" in allow.split():
                return True
        elif disallow:
            disallowed = disallow.split()
            if "passenger" not in disallowed and "all" not in disallowed:
                return True
        else:
            return True

    return False


def find_boundary_edges(
    root: ET.Element,
) -> tuple[list[dict], list[dict], dict[str, str]]:
    dead_ends = {
        j.attrib["id"]
        for j in root.findall("junction")
        if j.attrib.get("type") == "dead_end"
    }

    entries = []
    exits = []
    valid_edges: dict[str, str] = {}

    for edge in root.findall("edge"):
        if edge.attrib.get("function") == "internal":
            continue
        if not allows_passenger(edge):
            continue

        edge_id = edge.attrib["id"]
        edge_name = edge.attrib.get("name", "Unnamed")
        valid_edges[edge_id] = edge_name

        from_dead = edge.attrib.get("from") in dead_ends
        to_dead = edge.attrib.get("to") in dead_ends

        if from_dead and to_dead:
            continue

        info = {
            "id": edge_id,
            "name": edge_name,
            "lanes": len(edge.findall("lane")),
        }

        if from_dead:
            entries.append(info)
        if to_dead:
            exits.append(info)

    return entries, exits, valid_edges


def build_graph(
    root: ET.Element, valid_edges: dict[str, str]
) -> tuple[dict[str, set[str]], dict[tuple[str, str], str]]:
    graph: dict[str, set[str]] = defaultdict(set)
    conn_tls: dict[tuple[str, str], str] = {}

    for conn in root.findall("connection"):
        src = conn.attrib.get("from", "")
        dst = conn.attrib.get("to", "")
        if src in valid_edges and dst in valid_edges and src != dst:
            graph[src].add(dst)
            if "tl" in conn.attrib:
                conn_tls[(src, dst)] = conn.attrib["tl"]

    return graph, conn_tls


def find_shortest_path(
    graph: dict[str, set[str]], start: str, goal: str
) -> list[str] | None:
    if start == goal:
        return None

    queue = deque([[start]])
    visited = {start}

    while queue:
        path = queue.popleft()
        current = path[-1]
        if current == goal:
            return path

        for neighbor in sorted(graph.get(current, ())):
            if neighbor not in visited:
                visited.add(neighbor)
                queue.append(path + [neighbor])

    return None


def get_route_tls(
    path: list[str], conn_tls: dict[tuple[str, str], str]
) -> list[str]:
    tls_seen = []
    for i in range(len(path) - 1):
        tl_id = conn_tls.get((path[i], path[i + 1]))
        if tl_id and tl_id not in tls_seen:
            tls_seen.append(tl_id)
    return tls_seen


def write_scenario_file(
    output_path: Path,
    routes: list[dict],
    entry_groups: dict[str, list[dict]],
    windows: list[tuple[int, int, dict[str, float]]],
) -> None:
    routes_root = ET.Element("routes")

    ET.SubElement(
        routes_root,
        "vType",
        {
            "id": "car",
            "vClass": "passenger",
            "accel": "2.6",
            "decel": "4.5",
            "length": "4.5",
            "maxSpeed": "13.9",
            "sigma": "0.5",
        },
    )

    for r in routes:
        ET.SubElement(
            routes_root,
            "route",
            {"id": r["id"], "edges": " ".join(r["edges"])},
        )

    # Flows must stay ordered by begin time for SUMO
    for w_idx, (begin, end, entry_rates) in enumerate(windows):
        for entry_id, group_routes in entry_groups.items():
            total_rate = entry_rates[entry_id]
            per_route_rate = round(total_rate / len(group_routes), 2)
            for r in group_routes:
                ET.SubElement(
                    routes_root,
                    "flow",
                    {
                        "id": f"f_w{w_idx}_{r['id']}",
                        "type": "car",
                        "route": r["id"],
                        "begin": str(begin),
                        "end": str(end),
                        "vehsPerHour": str(per_route_rate),
                        "departLane": "best",
                        "departSpeed": "max",
                    },
                )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    ET.indent(routes_root, space="    ")
    ET.ElementTree(routes_root).write(
        output_path, encoding="utf-8", xml_declaration=True
    )


def main() -> None:
    load_env()

    NET_DIR = os.getenv("SUMO_NETWORK_DIR", "sumo/network")
    NET_FILE = os.getenv("SUMO_NETWORK_FILE", "network.net.xml")
    ROUTES_DIR = os.getenv("SUMO_ROUTES_DIR", "sumo/routes")
    SIM_DURATION = int(os.getenv("SUMO_SIM_DURATION", "1200"))

    NET_PATH = Path(NET_DIR) / NET_FILE
    NET_NAME = NET_FILE.removesuffix(".net.xml").removesuffix(".xml")
    OUT_DIR = Path(ROUTES_DIR)

    if not NET_PATH.exists():
        print(f"[ERROR] Network file not found: {NET_PATH}")
        sys.exit(1)

    tree = ET.parse(NET_PATH)
    root = tree.getroot()

    entries, exits, valid_edges = find_boundary_edges(root)
    graph, conn_tls = build_graph(root, valid_edges)

    routes = []
    for entry in entries:
        for exit_edge in exits:
            if entry["name"] != "Unnamed" and entry["name"] == exit_edge["name"]:
                continue

            path = find_shortest_path(graph, entry["id"], exit_edge["id"])
            if not path or len(path) < 3:
                continue

            tls_list = get_route_tls(path, conn_tls)
            if not tls_list:
                continue

            routes.append({
                "id": f"r{len(routes):02d}",
                "entry_id": entry["id"],
                "entry_name": entry["name"],
                "exit_id": exit_edge["id"],
                "exit_name": exit_edge["name"],
                "edges": path,
                "tls": tls_list,
            })

    if not routes:
        print("[ERROR] No signalized routes found in network.")
        sys.exit(1)

    raw_groups: dict[str, list[dict]] = defaultdict(list)
    for r in routes:
        raw_groups[r["entry_id"]].append(r)

    # Sort entries deterministically (most routes first)
    sorted_entry_ids = sorted(
        raw_groups.keys(), key=lambda eid: (-len(raw_groups[eid]), eid)
    )
    entry_groups = {eid: raw_groups[eid] for eid in sorted_entry_ids}

    print(f"[INFO] Loaded network: {NET_PATH}")
    print(f"[INFO] Selected signalized routes: {len(routes)}")
    for idx, eid in enumerate(sorted_entry_ids):
        name = entry_groups[eid][0]["entry_name"]
        print(f"  [Group {idx}] {eid:<14} ({name}) -> {len(entry_groups[eid])} routes")

    t1 = int(SIM_DURATION * 0.25)
    t2 = int(SIM_DURATION * 0.75)

    normal_rates = {eid: NORMAL_RATE for eid in sorted_entry_ids}

    surge1_target = sorted_entry_ids[0]
    surge2_target = sorted_entry_ids[1 % len(sorted_entry_ids)]

    surge1_rates = {
        eid: (SURGE_RATE if eid == surge1_target else BACKGROUND_RATE)
        for eid in sorted_entry_ids
    }
    surge2_rates = {
        eid: (SURGE_RATE if eid == surge2_target else BACKGROUND_RATE)
        for eid in sorted_entry_ids
    }

    scenarios = {
        "normal": [
            (0, SIM_DURATION, normal_rates),
        ],
        "surge_1": [
            (0, t1, normal_rates),
            (t1, t2, surge1_rates),
            (t2, SIM_DURATION, normal_rates),
        ],
        "surge_2": [
            (0, t1, normal_rates),
            (t1, t2, surge2_rates),
            (t2, SIM_DURATION, normal_rates),
        ],
    }

    print()
    for name, windows in scenarios.items():
        out_path = OUT_DIR / f"{NET_NAME}_{name}.rou.xml"
        write_scenario_file(out_path, routes, entry_groups, windows)
        print(f"[INFO] Generated scenario: {out_path}")


if __name__ == "__main__":
    main()