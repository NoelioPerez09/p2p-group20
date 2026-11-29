import socket
import sys
import threading
import time
from config import parse_common_config, parse_peer_info
from event_logger import EventLogger
from handshake import perform_handshake, perform_incoming_handshake
from tcp import ConnectionManager
from peer_state import create_initial_bitfield, num_owned_pieces
from protocol_codec import encode_bitfield_message, message_type
from completion import all_complete_file, local_completion, shutdown_peer
from peer_connection import peer_reader, send_to_peer
from unchoking_timers import preferred_unchoke, optimistic_unchoke


def connect_to_earlier_peers(manager: ConnectionManager, logger: EventLogger) -> dict:
    '''
    Opens a connection to every peer listed before this peerg, then handshakes
    with each pear, and lastly logs the connection.
    Returns a dic of [peer_id, connected socket].
    '''
    outgoing = manager.connect_to_previous()

    for expected_id, connection in outgoing.items():
        connection.settimeout(manager.timeout)
        recieved_id = perform_handshake(connection, manager.peer_id, expected_id)
        connection.settimeout(None)

        logger.log_connection_made(recieved_id)

    return outgoing


def accept_later_peers(manager: ConnectionManager, logger: EventLogger, connected: dict):
    '''
    Accepts a connection from every peer listed after this peer.
    Reads it first and then check the ID.
    Adds each accepted peer to connected dict
    '''
    allowed = {peer["peer_id"] for peer in manager.later_peers}

    manager.listener.settimeout(None)
    for i in allowed:
        connection = manager.accept_next()

        connection.settimeout(manager.timeout)
        other_id = perform_incoming_handshake(connection, manager.peer_id, allowed - set(connected))
        connection.settimeout(None)

        connected[other_id] = connection
        logger.log_connection_received(other_id)


def active_peer_session(peer_id: int, common_config: dict, all_peers: list[dict],
                        connected: dict, local_bitfield: bytearray,
                        neigh_bitfields: dict, interested_in_us: set, we_are_interested_in: set,
                        logger: EventLogger, msg_types: dict) -> None:
    # Starts reader and unchoke timer threads, then waits until all peers finish, and lastly shuts down
    ids = [pid["peer_id"] for pid in all_peers]
    num_pieces = common_config["NumberOfPieces"]
    has_full_initial = num_owned_pieces(local_bitfield, num_pieces) == num_pieces
    state = {
        "lock": threading.Lock(),
        "stop": False,
        "peer_id": peer_id,
        "file_name": common_config["FileName"],
        "file_size": common_config["FileSize"],
        "piece_size": common_config["PieceSize"],
        "num_pieces": num_pieces,
        "num_preferred": common_config["NumberOfPreferredNeighbors"],
        "local_bitfield": local_bitfield,
        "neigh_bitfields": neigh_bitfields,
        "interested_in_us": interested_in_us,
        "we_are_interested_in": we_are_interested_in,
        "unchoked_by": set(),
        "unchoked_by_us": set(),
        "preferred_neighbors": [],
        "optimistic_neighbor": None,
        "pending_requests": {},
        "interval_bytes": {pid: 0 for pid in connected.keys()},
        "logged_complete": has_full_initial,
    }

    send_locks = {pid: threading.Lock() for pid in connected.keys()}
    threads = []

    for neigh_id, sock in connected.items():
        reader_thread = threading.Thread(target=peer_reader,
                                    args=(neigh_id, sock, state, send_locks, connected, logger, msg_types),
                                    daemon=True)
        reader_thread.start()
        threads.append(reader_thread)

    if num_owned_pieces(local_bitfield, num_pieces) > 0:
        bf_msg = encode_bitfield_message(bytes(local_bitfield))
        for neigh_id in list(connected.keys()):
            send_to_peer(send_locks, connected, neigh_id, bf_msg)

    preferred_thread = threading.Thread(target=preferred_unchoke, args=(float(common_config["UnchokingInterval"]),
                                                                        state, send_locks,
                                                                        connected, logger, msg_types), daemon=True)
    optimistic_thread = threading.Thread(target=optimistic_unchoke, args=(float(common_config["OptimisticUnchokingInterval"]),
                                                                            state, send_locks, connected, logger, msg_types), daemon=True)

    preferred_thread.start()
    optimistic_thread.start()
    threads.extend([preferred_thread, optimistic_thread])

    try:
        while True:
            local_completion(state, logger)
            if all_complete_file(state, ids):
                break
            time.sleep(0.5)
    finally:
        shutdown_peer(state, connected, threads)


def main():
    '''
    Entry point for one peer.
    Usage: python3 peer_process.py <peer_id> [peer_info_path]
    '''
    if len(sys.argv) not in (2, 3):
        sys.exit("Usage: python3 peer_process.py <peer_id> [peer_info_path]]")

    peer_id = int(sys.argv[1])

    #optional second argument for testing locally
    peer_info_path = sys.argv[2] if len(sys.argv) == 3 else "PeerInfo.cfg"

    common_config = parse_common_config()
    all_peers = parse_peer_info(peer_info_path)
    print(f"Peer {peer_id} loaded config: {common_config}")

    manager = ConnectionManager(peer_id, all_peers)

    logger = EventLogger(peer_id)

    try:
        manager.start_listening()

        connected = connect_to_earlier_peers(manager, logger)
        accept_later_peers(manager, logger, connected)

        print(f"Peer {peer_id} connected to peers {sorted(connected)}")

        self_entry = manager.self_info
        num_pieces = common_config["NumberOfPieces"]
        local_bitfield = create_initial_bitfield(num_pieces, self_entry["has_file"])

        active_peer_session(peer_id=peer_id, common_config=common_config, all_peers=all_peers,
                            connected=connected, local_bitfield=local_bitfield,
                            neigh_bitfields={pid: create_initial_bitfield(num_pieces, False) for pid in connected},
                            interested_in_us=set(),
                            we_are_interested_in=set(), logger=logger, msg_types=message_type)

    except (OSError, EOFError, ValueError) as error:
        print(f"Peer {peer_id} failed: {error}", file=sys.stderr)
        sys.exit(1)
    finally:
        manager.close()


if __name__ == "__main__":
    main()