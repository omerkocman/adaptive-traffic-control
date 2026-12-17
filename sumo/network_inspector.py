from collections import deque
import gzip
from pathlib import Path
import xml.etree.ElementTree as ET

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT_DIR = SCRIPT_DIR.parent
DEFAULT_NET_PATH = PROJECT_ROOT_DIR / "sumo" / "network" / "osm.net.xml.gz"


def load_network_root(net_path: Path = DEFAULT_NET_PATH) -> ET.Element:
    if not net_path.exists():
        raise FileNotFoundError(f"SUMO network file not found: {net_path}")

    if net_path.suffix == ".gz":
        with gzip.open(net_path, "rb") as file_handle:
            return ET.parse(file_handle).getroot()

    return ET.parse(net_path).getroot()


def build_edge_lookup(root: ET.Element) -> dict[str, dict]:
    edges = {}
    for edge in root.findall("edge"):
        if edge.attrib.get("function") == "internal":
            continue

        edge_id = edge.attrib["id"]
        lanes = edge.findall("lane")
        length = 0.0
        if lanes:
            length = float(lanes[0].attrib.get("length", "0"))

        edges[edge_id] = {
            "from": edge.attrib.get("from", ""),
            "to": edge.attrib.get("to", ""),
            "name": edge.attrib.get("name", ""),
            "lane_count": len(lanes),
            "length": length,
        }
    return edges


def map_tls_to_junctions(root: ET.Element, edges: dict[str, dict]) -> dict[str, set[str]]:
    tls_junctions = {}
    for conn in root.findall("connection"):
        tl_id = conn.attrib.get("tl", "")
        from_edge_id = conn.attrib.get("from", "")
        if not tl_id or from_edge_id not in edges:
            continue

        junction_id = edges[from_edge_id]["to"]
        if tl_id not in tls_junctions:
            tls_junctions[tl_id] = set()
        tls_junctions[tl_id].add(junction_id)
    return tls_junctions


def get_signalized_junctions(root: ET.Element, edges: dict[str, dict]) -> list[dict]:
    junction_coords = {}
    for junction in root.findall("junction"):
        jid = junction.attrib["id"]
        junction_coords[jid] = (
            float(junction.attrib.get("x", "0")),
            float(junction.attrib.get("y", "0")),
        )

    tls_junctions = map_tls_to_junctions(root, edges)

    incoming_edges_by_tl = {}
    for conn in root.findall("connection"):
        tl_id = conn.attrib.get("tl", "")
        from_edge_id = conn.attrib.get("from", "")
        if not tl_id or from_edge_id not in edges:
            continue
        if tl_id not in incoming_edges_by_tl:
            incoming_edges_by_tl[tl_id] = set()
        incoming_edges_by_tl[tl_id].add(from_edge_id)

    results = []
    for tl in root.findall("tlLogic"):
        tl_id = tl.attrib["id"]
        phases = tl.findall("phase")
        cycle_seconds = 0.0
        for phase in phases:
            cycle_seconds += float(phase.attrib.get("duration", "0"))

        controlled_junctions = sorted(tls_junctions.get(tl_id, set()))
        incoming_edges = sorted(incoming_edges_by_tl.get(tl_id, set()))

        street_names = set()
        total_incoming_lanes = 0
        for edge_id in incoming_edges:
            edge_info = edges[edge_id]
            total_incoming_lanes += edge_info["lane_count"]
            if edge_info["name"]:
                street_names.add(edge_info["name"])

        avg_x = 0.0
        avg_y = 0.0
        if controlled_junctions:
            sum_x = 0.0
            sum_y = 0.0
            for jid in controlled_junctions:
                x, y = junction_coords.get(jid, (0.0, 0.0))
                sum_x += x
                sum_y += y
            avg_x = round(sum_x / len(controlled_junctions), 1)
            avg_y = round(sum_y / len(controlled_junctions), 1)

        results.append({
            "tl_id": tl_id,
            "type": tl.attrib.get("type", ""),
            "program_id": tl.attrib.get("programID", ""),
            "phase_count": len(phases),
            "cycle_seconds": cycle_seconds,
            "junction_ids": controlled_junctions,
            "incoming_edges": incoming_edges,
            "incoming_lane_count": total_incoming_lanes,
            "streets": sorted(street_names),
            "x": avg_x,
            "y": avg_y,
        })

    return results


def find_connected_tls(
    edges: dict[str, dict],
    signalized_list: list[dict],
) -> dict[str, list[tuple[str, float]]]:
    adjacency = {}
    for edge_info in edges.values():
        src = edge_info["from"]
        dst = edge_info["to"]
        if not src or not dst:
            continue
        if src not in adjacency:
            adjacency[src] = []
        adjacency[src].append((dst, edge_info["length"]))

    junction_to_tl = {}
    for item in signalized_list:
        for jid in item["junction_ids"]:
            junction_to_tl[jid] = item["tl_id"]

    connections = {}
    for item in signalized_list:
        start_tl = item["tl_id"]
        visited = {}
        queue = deque()

        for start_jid in item["junction_ids"]:
            visited[start_jid] = 0.0
            queue.append(start_jid)

        found_neighbors = {}
        while queue:
            current_jid = queue.popleft()
            current_dist = visited[current_jid]

            current_tl = junction_to_tl.get(current_jid, "")
            if current_tl and current_tl != start_tl:
                if current_tl not in found_neighbors or current_dist < found_neighbors[current_tl]:
                    found_neighbors[current_tl] = round(current_dist, 1)
                continue

            for next_jid, edge_length in adjacency.get(current_jid, []):
                new_dist = current_dist + edge_length
                if next_jid not in visited or new_dist < visited[next_jid]:
                    visited[next_jid] = new_dist
                    queue.append(next_jid)

        connections[start_tl] = sorted(found_neighbors.items())

    return connections


def print_network_summary(net_path: Path = DEFAULT_NET_PATH) -> None:
    root = load_network_root(net_path)
    edges = build_edge_lookup(root)
    signalized_list = get_signalized_junctions(root, edges)
    connections = find_connected_tls(edges, signalized_list)

    print(f"Network file : {net_path}")
    print(f"Normal edges : {len(edges)}")
    print(f"Traffic lights: {len(signalized_list)}")
    print("-" * 72)

    for index, item in enumerate(signalized_list, start=1):
        streets_text = ", ".join(item["streets"]) if item["streets"] else "Unnamed"
        print(f"[{index}] {item['tl_id']}")
        print(
            f"    type={item['type']} | phases={item['phase_count']} "
            f"| cycle={item['cycle_seconds']:.0f}s | pos=({item['x']}, {item['y']})"
        )
        print(
            f"    incoming_edges={len(item['incoming_edges'])} "
            f"| incoming_lanes={item['incoming_lane_count']} | streets={streets_text}"
        )

        neighbors = connections.get(item["tl_id"], [])
        if neighbors:
            neighbor_parts = []
            for neighbor_tl, dist in neighbors:
                neighbor_parts.append(f"{neighbor_tl} ({dist}m)")
            print(f"    connects_to -> {', '.join(neighbor_parts)}")
        else:
            print("    connects_to -> None")


def main() -> None:
    print_network_summary()


if __name__ == "__main__":
    main()
