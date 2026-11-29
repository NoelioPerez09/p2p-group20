import sys

#Names of keys as constant list for ease of use
COMMON_INT_KEYS = ["NumberOfPreferredNeighbors", "UnchokingInterval",
                   "OptimisticUnchokingInterval", "FileSize", "PieceSize"]
COMMON_KEYS = COMMON_INT_KEYS + ["FileName"]

def parse_common_config(path : str ="Common.cfg") -> dict:
    '''
    Reads Common.cfg and returns it as a dict.
    '''
    config_dict = dict()
    with open(path, "r") as file:
        for line in file:
            curr_line = line.strip().split()
            if not curr_line:
                continue
            key, value = curr_line
            #Checks if the keys that are supposed to be numers are indeed numbers
            config_dict[key] = int(value) if key in COMMON_INT_KEYS else value

    #exists out if every required key is not be present
    for key in COMMON_KEYS:
        if key not in config_dict:
            sys.exit(f"{path} is missing {key}")

    if config_dict["NumberOfPreferredNeighbors"] < 0:
        sys.exit("NumberOfPreferredNeighbors must be nonnegative")

    for key in ["UnchokingInterval", "OptimisticUnchokingInterval", "FileSize", "PieceSize"]:
        if config_dict[key] <= 0:
            sys.exit(f"{key} must be greater than 0")

    config_dict["NumberOfPieces"] = (config_dict["FileSize"] + config_dict["PieceSize"] - 1) // config_dict["PieceSize"]
    return config_dict

def parse_peer_info(path : str ="PeerInfo.cfg") -> list[dict]:
    '''
    Read PeerInfo.cfg and returns it as a list of dicts.
    '''
    config_list = []
    seen_ids = set()
    with open(path, "r") as file:
        for line in file:
            curr_line = line.strip().split()

            if not curr_line:
                continue
            peer_id, host, port, has_file = curr_line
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
            curr_dict = dict()
            curr_dict["peer_id"] = peer_id
            curr_dict["host"] = host
            curr_dict["port"] = port
            curr_dict["has_file"] = bool(has_file)
            config_list.append(curr_dict)
    return config_list

def print_config(common_config: dict, all_peers: list[dict]):
    '''
    Prints the parsed configuration
    '''
    print("Common config:")
    for key, value in common_config.items():
        print(f"  {key}: {value}")
    print("Peers (in file order):")
    for p in all_peers:
        print(f"  {p['peer_id']} {p['host']}:{p['port']} has_file={p['has_file']}")

if __name__ == "__main__":
    print_config(parse_common_config(), parse_peer_info())
