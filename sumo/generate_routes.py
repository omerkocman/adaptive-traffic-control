import os
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict, deque
from pathlib import Path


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

        # Skip isolated road pieces disconnected from the rest of the network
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


def main() -> None:
    load_env()

    NET_DIR = os.getenv("SUMO_NETWORK_DIR", "sumo/network")
    NET_FILE = os.getenv("SUMO_NETWORK_FILE", "network.net.xml")
    NET_PATH = Path(NET_DIR) / NET_FILE

    if not NET_PATH.exists():
        print(f"[ERROR] Network file not found: {NET_PATH}")
        sys.exit(1)

    tree = ET.parse(NET_PATH)
    root = tree.getroot()

    entries, exits, valid_edges = find_boundary_edges(root)
    graph, conn_tls = build_graph(root, valid_edges)

    print(f"[INFO] Loaded network: {NET_PATH}")
    print(f"[INFO] Entries: {len(entries)} | Exits: {len(exits)}\n")

    routes = []
    for entry in entries:
        for exit_edge in exits:
            path = find_shortest_path(graph, entry["id"], exit_edge["id"])
            if not path or len(path) < 3:
                continue

            tls_list = get_route_tls(path, conn_tls)
            routes.append({
                "entry_id": entry["id"],
                "entry_name": entry["name"],
                "exit_id": exit_edge["id"],
                "exit_name": exit_edge["name"],
                "edges": path,
                "tls": tls_list,
            })

    print(f"[INFO] Valid routes found: {len(routes)}\n")
    for idx, r in enumerate(routes):
        print(
            f"  [R{idx:02d}] {r['entry_name']} -> {r['exit_name']} "
            f"| edges={len(r['edges']):>2} | tls={len(r['tls'])}"
        )


if __name__ == "__main__":
    main()