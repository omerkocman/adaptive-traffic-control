import sys 
from pathlib import Path
import sumolib

def analyze_network(network_file_path: str) -> list[dict]:

    path = Path(network_file_path)
    if not path.exists():
        raise FileNotFoundError(f"Network file not found: {network_file_path}")

    network = sumolib.net.readNet(str(path))
    traffic_lights = network.getTrafficLights()

    junctions = []

    for tl in traffic_lights:
        tl_id = tl.getID()

        connections = tl.getConnections()

        incoming_lanes = sorted({conn[0].getID() for conn in connections})

        try:
            x, y = network.getNode(tl_id).getCoord()
        except KeyError:
            x, y = connections[0][0].getEdge().getToNode().getCoord() if connections else (0.0, 0.0)

        junctions.append({
            "id" : tl_id,
            "x" : x,
            "y" : y,
            "incoming_lanes" : incoming_lanes
        })

    return junctions

def main():

    default_path = Path(__file__).parent / "network" / "osm.net.xml.gz"

    network_file_path = sys.argv[1] if len(sys.argv) > 1 else str(default_path)

    junctions = analyze_network(network_file_path)
    count = len(junctions)

    print(f"\nMap File: {network_file_path}")
    print(f"Number of junctions with traffic lights: {count}")
    print("Project Rule: ", "SUITABLE" if count >= 3 else "NOT SUITABLE")
    print("-" * 40)

    for idx, j in enumerate(junctions, start=1):
        print(f"{idx}. Junction ID: {j['id']}")
        print(f"   Coordinates (X,Y): ({j['x']}, {j['y']})")
        print(f"   Incoming Lanes:\nCount: {len(j['incoming_lanes'])}\nLanes: {j['incoming_lanes']}")

if __name__ == "__main__":
    main()

