import socket
import sys
import threading
import time
from functools import partial
from config import parse_common_config, parse_peer_info
from event_logger import EventLogger
from handshake import handshake, incoming_handshake
from tcp import ConnectionManager
from peer_state import create_bitfield, count_pieces
from protocol_codec import encode_bitfield_message, message_type
from file_storage import complete_file, local_completion, shutdown
from peer_connection import peer_reader
from chocking import preferred_unchoke, optimistic_unchoke


def connect_earlier(manager: ConnectionManager, logger: EventLogger, add_peer: partial) -> dict:
    '''
    Opens a connection to every peer listed before this peerg, then handshakes
    with each pear, and lastly logs the connection.
    Returns a dic of [peer_id, connected socket].
    '''
    return manager.connect_previous(partial(on_connect, manager=manager, logger=logger, add_peer=add_peer))


def on_connect(expected_id: int, connection: socket.socket, manager: ConnectionManager,
               logger: EventLogger, add_peer: partial) -> None:
    # Handshakes with the newly connected peer and starts its reader
    connection.settimeout(manager.timeout)
    recieved_id = handshake(connection, manager.peer_id, expected_id)
    connection.settimeout(None)

    logger.log_connection_made(recieved_id)
    add_peer(recieved_id, connection)


def accept_later(manager: ConnectionManager, logger: EventLogger, connected: dict,
                 add_peer: partial, state: dict):
    '''
    Accepts a connection from every peer listed after this peer.
    Reads it first and then check the ID.
    Adds each accepted peer to connected dict
    '''
    allowed = {peer["peer_id"] for peer in manager.later_peers}

    try:
        manager.listener.settimeout(0.5)
        while allowed and not state["stop_event"].is_set():
            try:
                connection = manager.accept_next()
            except socket.timeout:
                continue

            connection.settimeout(manager.timeout)
            other_id = incoming_handshake(connection, manager.peer_id, allowed)
            allowed.remove(other_id)
            connection.settimeout(None)

            logger.log_connection_received(other_id)
            add_peer(other_id, connection)
    except (OSError, EOFError, ValueError) as error:
        with state["lock"]:
            state["connection_error"] = error


def add_peer(neigh_id: int, sock: socket.socket, state: dict, send_locks: dict,
             connected: dict, logger: EventLogger, msg_types: dict, threads: list) -> None:
    # Sends the initial bitfield and starts the reader for this peer
    with state["publish_lock"]:
        with state["lock"]:
            if state["stop"]:
                sock.close()
                return
            bitfield = bytes(state["local_bitfield"])

        if count_pieces(bitfield, state["num_pieces"]) > 0:
            sock.sendall(encode_bitfield_message(bitfield))

        with state["lock"]:
            if state["stop"]:
                sock.close()
                return
            state["neigh_bitfields"][neigh_id] = create_bitfield(state["num_pieces"], False)
            send_locks[neigh_id] = threading.Lock()
            state["interval_bytes"][neigh_id] = 0
            connected[neigh_id] = sock

            reader_thread = threading.Thread(target=peer_reader,
                                        args=(neigh_id, sock, state, send_locks, connected, logger, msg_types),
                                        daemon=True)
            threads.append(reader_thread)
            reader_thread.start()


def run_peer(peer_id: int, common_config: dict, all_peers: list[dict],
                        connected: dict, local_bitfield: bytearray,
                        neigh_bitfields: dict, interested_in_us: set, we_are_interested_in: set,
                        logger: EventLogger, msg_types: dict, manager: ConnectionManager) -> None:
    # Starts reader and unchoke timer threads, then waits until all peers finish, and lastly shuts down
    ids = [pid["peer_id"] for pid in all_peers]
    num_pieces = common_config["NumberOfPieces"]
    state = {
        "lock": threading.Lock(),
        "publish_lock": threading.Lock(),
        "choke_lock": threading.Lock(),
        "connection_error": None,
        "stop": False,
        "stop_event": threading.Event(),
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
        "logged_complete": count_pieces(local_bitfield, num_pieces) == num_pieces,
    }

    send_locks = {pid: threading.Lock() for pid in connected.keys()}
    threads = []

    register_peer = partial(add_peer, state=state, send_locks=send_locks, connected=connected,
                            logger=logger, msg_types=msg_types, threads=threads)

    preferred_thread = threading.Thread(target=preferred_unchoke, args=(float(common_config["UnchokingInterval"]),
                                                                        state, send_locks,
                                                                        connected, logger, msg_types), daemon=True)
    optimistic_thread = threading.Thread(target=optimistic_unchoke, args=(float(common_config["OptimisticUnchokingInterval"]),
                                                                            state, send_locks, connected, logger, msg_types), daemon=True)

    preferred_thread.start()
    optimistic_thread.start()
    threads.extend([preferred_thread, optimistic_thread])

    accept_thread = threading.Thread(target=accept_later, args=(manager, logger, connected, register_peer, state), daemon=True)
    threads.append(accept_thread)
    accept_thread.start()

    try:
        connect_earlier(manager, logger, register_peer)
        while True:
            with state["lock"]:
                if state["connection_error"] is not None:
                    raise state["connection_error"]
            local_completion(state, logger)
            if complete_file(state, ids):
                break
            time.sleep(0.5)
    finally:
        shutdown(state, connected, threads)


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

        connected = {}

        num_pieces = common_config["NumberOfPieces"]
        local_bitfield = create_bitfield(num_pieces, manager.self_info["has_file"])

        run_peer(peer_id=peer_id, common_config=common_config, all_peers=all_peers,
                            connected=connected, local_bitfield=local_bitfield,
                            neigh_bitfields={pid: create_bitfield(num_pieces, False) for pid in connected},
                            interested_in_us=set(),
                            we_are_interested_in=set(), logger=logger, msg_types=message_type, manager=manager)

    except (OSError, EOFError, ValueError) as error:
        print(f"Peer {peer_id} failed: {error}", file=sys.stderr)
        sys.exit(1)
    finally:
        manager.close()


if __name__ == "__main__":
    main()