import socket
import struct
import threading
import random
from event_logger import EventLogger
from peer_state import has_piece, is_interested_in, num_owned_pieces, set_piece, store_neigh_bitfield
from protocol_codec import encode_havereq_message, encode_message, encode_piece_message, recv_framed_message
from file_storage import read_piece, write_piece


def pick_missing_piece(local_bitfield: bytearray, neigh_bitfield: bytearray,
                       pending_requests: dict, num_pieces: int) -> int | None:
    '''
    Selects a piece hat the neighbor has that we don't at random and returns its index
    '''
    candidates = []
    for i in range(num_pieces):
        if i in pending_requests or has_piece(local_bitfield, i):
            continue
        if has_piece(neigh_bitfield, i):
            candidates.append(i)

    if not candidates:
        return None

    return random.choice(candidates)


def send_to_peer(send_locks: dict, connected: dict,
                 neigh_id: int, msg: bytes) -> None:
    # Sends message to peer using locking mechanism
    sock = connected[neigh_id]
    lock = send_locks[neigh_id]
    with lock:
        sock.sendall(msg)


def request_next_piece(state: dict, send_locks: dict,
                       connected: dict, neigh_id: int, msg_types: dict) -> None:
    # Requests one missing piece from neigh_id
    piece_to_request = None
    with state["lock"]:
        if state["stop"] or neigh_id not in state["unchoked_by"] or neigh_id in state["pending_requests"].values():
            return

        neigh_bitfield = state["neigh_bitfields"][neigh_id]
        piece_to_request = pick_missing_piece(state["local_bitfield"], neigh_bitfield,
                                            state["pending_requests"], state["num_pieces"])
        if piece_to_request is not None:
            state["pending_requests"][piece_to_request] = neigh_id

    if piece_to_request is not None:
        request = encode_havereq_message(msg_types["request"], piece_to_request)
        send_to_peer(send_locks, connected, neigh_id, request)


def incoming_message_handler(msg_type: int, payload: bytes, neigh_id: int,
                             state: dict, send_locks: dict, connected: dict,
                             logger: EventLogger, msg_types: dict) -> None:
    # Message handler for each message type
    if msg_type in (msg_types["have"], msg_types["request"], msg_types["piece"]):
        if msg_type == msg_types["piece"]:
            if len(payload) < 4:
                raise ValueError("Missing piece index")
        elif len(payload) != 4:
            raise ValueError("Invalid piece index payload length")
        piece_index = struct.unpack(">I", payload[:4])[0]
        if not 0 <= piece_index < state["num_pieces"]:
            raise ValueError("Invalid piece index")

    if msg_type == msg_types["choke"]:
        stale_pieces = []
        with state["lock"]:
            state["unchoked_by"].discard(neigh_id)
            for peer_index, owner_id in list(state["pending_requests"].items()):
                if owner_id == neigh_id:
                    del state["pending_requests"][peer_index]
                    stale_pieces.append(peer_index)

        logger.log_choked(neigh_id)
        for i in stale_pieces:
            for id in list(connected.keys()):
                if id != neigh_id:
                    request_next_piece(state, send_locks, connected, id, msg_types)

    elif msg_type == msg_types["unchoke"]:
        with state["lock"]:
            state["unchoked_by"].add(neigh_id)
        logger.log_unchoked(neigh_id)
        request_next_piece(state, send_locks, connected, neigh_id, msg_types)

    elif msg_type == msg_types["interested"]:
        with state["lock"]:
            state["interested_in_us"].add(neigh_id)
        logger.log_interested(neigh_id)

    elif msg_type == msg_types["not_interested"]:
        with state["lock"]:
            state["interested_in_us"].discard(neigh_id)
        logger.log_not_interested(neigh_id)

    elif msg_type == msg_types["have"]:
        send_interested = False

        with state["lock"]:
            bitfield = state["neigh_bitfields"][neigh_id]

            set_piece(bitfield, piece_index)

            if not has_piece(state["local_bitfield"], piece_index):
                if neigh_id not in state["we_are_interested_in"]:
                    state["we_are_interested_in"].add(neigh_id)
                    send_interested = True

        logger.log_have(neigh_id, piece_index)

        if send_interested:
            send_to_peer(send_locks, connected, neigh_id, encode_message(msg_types["interested"]))

        request_next_piece(state, send_locks, connected, neigh_id, msg_types)

    elif msg_type == msg_types["bitfield"]:
        send_interest_request = None

        with state["lock"]:
            store_neigh_bitfield(state["neigh_bitfields"], neigh_id, payload, state["num_pieces"])
            interested = is_interested_in(state["local_bitfield"], state["neigh_bitfields"][neigh_id], state["num_pieces"])
            was_interested = neigh_id in state["we_are_interested_in"]

            if interested and not was_interested:
                state["we_are_interested_in"].add(neigh_id)
                send_interest_request = encode_message(msg_types["interested"])

            elif not interested and was_interested:
                state["we_are_interested_in"].discard(neigh_id)
                send_interest_request = encode_message(msg_types["not_interested"])

        if send_interest_request is not None:
            send_to_peer(send_locks, connected, neigh_id, send_interest_request)

        request_next_piece(state, send_locks, connected, neigh_id, msg_types)

    elif msg_type == msg_types["request"]:
        with state["lock"]:
            allowed = neigh_id in state["unchoked_by_us"]
            local_bitfield = bytearray(state["local_bitfield"])
            peer_id = state["peer_id"]
            file_name = state["file_name"]
            file_size = state["file_size"]
            piece_size = state["piece_size"]

        if not allowed:
            return

        if not has_piece(local_bitfield, piece_index):
            return

        data = read_piece(peer_id, file_name, piece_index, file_size, piece_size)
        piece_request = encode_piece_message(piece_index, data)
        send_to_peer(send_locks, connected, neigh_id, piece_request)

    elif msg_type == msg_types["piece"]:
        piece_data = payload[4:]

        with state["lock"]:
            if state["pending_requests"].get(piece_index) == neigh_id:
                del state["pending_requests"][piece_index]

            have_piece = has_piece(state["local_bitfield"], piece_index)
            peer_id = state["peer_id"]
            file_name = state["file_name"]
            file_size = state["file_size"]
            piece_size = state["piece_size"]
            num_pieces = state["num_pieces"]
            state["interval_bytes"][neigh_id] += len(piece_data)

        if have_piece:
            request_next_piece(state, send_locks, connected, neigh_id, msg_types)
            return

        write_piece(peer_id, file_name, piece_index, piece_data, file_size, piece_size)
        not_interested_peers = []

        with state["lock"]:
            set_piece(state["local_bitfield"], piece_index)
            owned_count = num_owned_pieces(state["local_bitfield"], num_pieces)

            for id, bitfield in state["neigh_bitfields"].items():
                if id in state["we_are_interested_in"]:
                    if not is_interested_in(state["local_bitfield"], bitfield, num_pieces):
                        state["we_are_interested_in"].discard(id)
                        not_interested_peers.append(id)

        logger.log_piece_downloaded(neigh_id, piece_index, owned_count)

        have_response = encode_havereq_message(msg_types["have"], piece_index)
        for id in list(connected.keys()):
            send_to_peer(send_locks, connected, id, have_response)

        not_interested_response = encode_message(msg_types["not_interested"])
        for id in not_interested_peers:
            send_to_peer(send_locks, connected, id, not_interested_response)

        request_next_piece(state, send_locks, connected, neigh_id, msg_types)


def peer_reader(neigh_id: int, sock: socket.socket, state: dict,
                send_locks: dict, connected: dict,
                logger: EventLogger, msg_types: dict) -> None:
    # Reads messages from neigh_id until finished or disconnected
    try:
        while True:
            with state["lock"]:
                if state["stop"]:
                    break
            msg_type, payload = recv_framed_message(sock)
            incoming_message_handler(msg_type, payload, neigh_id, state, send_locks, connected, logger, msg_types)

    except (OSError, EOFError, ValueError):
        pass

    finally:
        with state["lock"]:
            for peer_id, owner_id in list(state["pending_requests"].items()):
                if owner_id == neigh_id:
                    del state["pending_requests"][peer_id]
            state["unchoked_by"].discard(neigh_id)
            state["interested_in_us"].discard(neigh_id)