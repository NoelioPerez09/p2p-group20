import socket
import sys
import threading
import time
from functools import partial
from config import parse_common, parse_peer_info
from event_logger import EventLogger
from handshake import handshake, incoming_handshake
from connection_manager import ConnectionManager
from peer_state import create_bitfield, count_pieces
from protocol_codec import encode_bitfield, message_type
from file_storage import all_done, check_local, shutdown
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

    logger.log_connected(recieved_id)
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

            logger.log_received(other_id)
            add_peer(other_id, connection)
    except (OSError, EOFError, ValueError) as error:
        with state["lock"]:
            state["error"] = error


def add_peer(neighbor: int, sock: socket.socket, state: dict, send_locks: dict,
             connected: dict, logger: EventLogger, types: dict, threads: list) -> None:
    # Sends the initial bitfield and starts the reader for this peer
    with state["publish_lock"]:
        with state["lock"]:
            if state["stop"]:
                sock.close()
                return
            bitfield = bytes(state["local"])

        if count_pieces(bitfield, state["num_pieces"]) > 0:
            sock.sendall(encode_bitfield(bitfield))

        with state["lock"]:
            if state["stop"]:
                sock.close()
                return
            state["remote_bits"][neighbor] = create_bitfield(state["num_pieces"], False)
            send_locks[neighbor] = threading.Lock()
            state["rates"][neighbor] = 0
            connected[neighbor] = sock

            reader = threading.Thread(target=peer_reader,
                                        args=(neighbor, sock, state, send_locks, connected, logger, types),
                                        daemon=True)
            threads.append(reader)
            reader.start()


def run_peer(peer_id: int, config: dict, all_peers: list[dict],
                        connected: dict, local: bytearray,
                        remote_bits: dict, interested: set, our_interest: set,
                        logger: EventLogger, types: dict, manager: ConnectionManager) -> None:
    # Starts reader and unchoke timer threads, then waits until all peers finish, and lastly shuts down
    ids = [pid["peer_id"] for pid in all_peers]
    num_pieces = config["NumberOfPieces"]
    state = {
        "lock": threading.Lock(),
        "publish_lock": threading.Lock(),
        "choke_lock": threading.Lock(),
        "error": None,
        "stop": False,
        "stop_event": threading.Event(),
        "peer_id": peer_id,
        "file_name": config["FileName"],
        "file_size": config["FileSize"],
        "piece_size": config["PieceSize"],
        "num_pieces": num_pieces,
        "k": config["NumberOfPreferredNeighbors"],
        "local": local,
        "remote_bits": remote_bits,
        "interested": interested,
        "our_interest": our_interest,
        "allowed_download": set(),
        "allowed_upload": set(),
        "preferred": [],
        "optimistic": None,
        "pending": {},
        "rates": {pid: 0 for pid in connected.keys()},
        "finished": count_pieces(local, num_pieces) == num_pieces,
    }

    send_locks = {pid: threading.Lock() for pid in connected.keys()}
    threads = []

    register = partial(add_peer, state=state, send_locks=send_locks, connected=connected,
                            logger=logger, types=types, threads=threads)

    pref_thread = threading.Thread(target=preferred_unchoke, args=(float(config["UnchokingInterval"]),
                                                                        state, send_locks,
                                                                        connected, logger, types), daemon=True)
    opt_thread = threading.Thread(target=optimistic_unchoke, args=(float(config["OptimisticUnchokingInterval"]),
                                                                            state, send_locks, connected, logger, types), daemon=True)

    pref_thread.start()
    opt_thread.start()
    threads.extend([pref_thread, opt_thread])

    acceptor = threading.Thread(target=accept_later, args=(manager, logger, connected, register, state), daemon=True)
    threads.append(acceptor)
    acceptor.start()

    try:
        connect_earlier(manager, logger, register)
        while True:
            with state["lock"]:
                if state["error"] is not None:
                    raise state["error"]
            check_local(state, logger)
            if all_done(state, ids):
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

    config = parse_common()
    all_peers = parse_peer_info(peer_info_path)
    print(f"Peer {peer_id} loaded config: {config}")

    manager = ConnectionManager(peer_id, all_peers)

    logger = EventLogger(peer_id)

    try:
        manager.start_listening()

        connected = {}

        num_pieces = config["NumberOfPieces"]
        local = create_bitfield(num_pieces, manager.self_info["has_file"])

        run_peer(peer_id=peer_id, config=config, all_peers=all_peers,
                            connected=connected, local=local,
                            remote_bits={pid: create_bitfield(num_pieces, False) for pid in connected},
                            interested=set(),
                            our_interest=set(), logger=logger, types=message_type, manager=manager)

    except (OSError, EOFError, ValueError) as error:
        print(f"Peer {peer_id} failed: {error}", file=sys.stderr)
        sys.exit(1)
    finally:
        manager.close()


if __name__ == "__main__":
    main()
