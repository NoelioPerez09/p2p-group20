import sys

#Names of keys as constant list for ease of use
COMMON_INT_KEYS = ["NumberOfPreferredNeighbors", "UnchokingInterval",
                   "OptimisticUnchokingInterval", "FileSize", "PieceSize"]
COMMON_KEYS = COMMON_INT_KEYS + ["FileName"]

def parse_common(path : str ="Common.cfg") -> dict:
    # Reads Common.cfg and returns it as a dict
    config = dict()
    with open(path, "r") as file:
        for line in file:
            parts = line.strip().split()
            if not parts:
                continue
            key, value = parts
            #Checks if the keys that are supposed to be numers are indeed numbers
            config[key] = int(value) if key in COMMON_INT_KEYS else value

    #exists out if every required key is not be present
    for key in COMMON_KEYS:
        if key not in config:
            sys.exit(f"{path} is missing {key}")

    if config["NumberOfPreferredNeighbors"] < 0:
        sys.exit("NumberOfPreferredNeighbors must be nonnegative")

    for key in ["UnchokingInterval", "OptimisticUnchokingInterval", "FileSize", "PieceSize"]:
        if config[key] <= 0:
            sys.exit(f"{key} must be greater than 0")

    config["NumberOfPieces"] = (config["FileSize"] + config["PieceSize"] - 1) // config["PieceSize"]
    return config

def parse_peer_info(path : str ="PeerInfo.cfg") -> list[dict]:
    # Read PeerInfo.cfg and returns it as a list of dicts
    peers = []
    seen_ids = set()
    with open(path, "r") as file:
        for line in file:
            parts = line.strip().split()

            if not parts:
                continue
            peer_id, host, port, has_file = parts
            peer_id = int(peer_id)
            port = int(port)
            has_file = int(has_file)
            if peer_id in seen_ids:
                sys.exit(f"Duplicate peer ID in {path}: {peer_id}")
            if not 1 <= port <= 65535:
                sys.exit(f"Invalid port for peer {peer_id}: {port}")
            if has_file not in (0, 1):
                sys.exit(f"has_file must be 0 or 1 for peer {peer_id}")
            seen_ids.add(peer_id)
            peer = dict()
            peer["peer_id"] = peer_id
            peer["host"] = host
            peer["port"] = port
            peer["has_file"] = bool(has_file)
            peers.append(peer)
    return peers

def print_config(config: dict, all_peers: list[dict]):
    # Prints the parsed configuration
    print("Common config:")
    for key, value in config.items():
        print(f"  {key}: {value}")
    print("Peers (in file order):")
    for p in all_peers:
        print(f"  {p['peer_id']} {p['host']}:{p['port']} has_file={p['has_file']}")

if __name__ == "__main__":
    print_config(parse_common(), parse_peer_info())
