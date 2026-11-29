import struct
import socket
from connection_manager import recv_exact

# Constants
HANDSHAKE_HEADER = b"P2PFILESHARINGPROJ"
ZERO_BITS = b"\x00" * 10
message_type = {
    "choke": 0,
    "unchoke": 1,
    "interested": 2,
    "not_interested": 3,
    "have": 4,
    "bitfield": 5,
    "request": 6,
    "piece": 7
}

def encode_handshake(peer_id : int) -> bytes:
    '''
    Returns the encoded 32-Byte Handshake as
    'P2PFILESHARINGPROJ' (18 bytes) +
    '0000000000' (10 bytes) +
    peer_id (4 bytes)
    '''
    return struct.pack(">18s10sI", HANDSHAKE_HEADER, ZERO_BITS, peer_id)

def decode_handshake(data : bytes) -> int:
    '''
    Decodes a given encoded handshake,
    raises ValueError if
    len(encoded_handshake) != 32 or
    first 18 bytes are not
    'P2PFILESHARINGPROJ'. Returns
    peer_id from encoded handshake
    '''
    if len(data) != 32:
        raise ValueError("Handshake must be exactly 32 bytes")

    parts = struct.unpack(">18s10sI", data)
    if parts[0] != HANDSHAKE_HEADER:
        raise ValueError("Wrong handshake header")

    if parts[1] != ZERO_BITS:
        raise ValueError("Invalid handshake zero bits")

    return parts[2]

def encode_message(kind: int, payload: bytes = b"") -> bytes:
    # Encodes a message into bytes for transmission
    return struct.pack(">IB", 1 + len(payload), kind) + payload

def decode_message(body: bytes) -> tuple[int, bytes]:
    # Decodes the body of a message (after reading the length)
    kind = body[0]

    if not (0 <= kind <= 7):
        raise ValueError(f"Invalid message type: {kind}")

    return kind, body[1:]

def encode_index(kind: int, index: int) -> bytes:
    # Encodes either have messages (type 4) or request messages (type 6)
    return encode_message(kind, struct.pack(">I", index))

def encode_bitfield(data: bytes) -> bytes:
    # Encodes bitfield messages (type 5)
    return encode_message(message_type['bitfield'], data)

def encode_piece(index: int, piece_data: bytes) -> bytes:
    # Encodes piece messages (type 7)
    return encode_message(message_type['piece'], struct.pack(">I", index) + piece_data)

def recv_message(sock: socket.socket, max_length: int | None = None) -> tuple[int, bytes]:
    # Reads one message from stream and returns (msg_type, payload)
    length = struct.unpack(">I", recv_exact(sock, 4))[0]

    if length < 1 or (max_length is not None and length > max_length):
        raise ValueError("Invalid message length")

    return decode_message(recv_exact(sock, length))
