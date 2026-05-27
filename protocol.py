"""
Protocol JSON peste TCP cu length-prefix.

Fiecare mesaj are formatul:
    [4 bytes big-endian = lungimea payload-ului][payload JSON UTF-8]
"""

import json
import socket
import struct

HEADER_SIZE = 4


def send_msg(sock, msg):
    # serializam in JSON si trimitem cu header de lungime
    data = json.dumps(msg, ensure_ascii=False).encode("utf-8")
    header = struct.pack(">I", len(data))
    sock.sendall(header + data)


def recv_msg(sock):
    """Citeste un mesaj complet. Returneaza None daca s-a inchis conexiunea."""
    raw_header = _recv_n(sock, HEADER_SIZE)
    if raw_header is None:
        return None

    length = struct.unpack(">I", raw_header)[0]
    if length == 0:
        return {}

    raw_data = _recv_n(sock, length)
    if raw_data is None:
        return None

    return json.loads(raw_data.decode("utf-8"))


def _recv_n(sock, n):
    # citeste exact n octeti (recv poate intoarce mai putin)
    buf = bytearray()
    while len(buf) < n:
        try:
            chunk = sock.recv(n - len(buf))
        except OSError:
            return None
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


# --- helperi pentru construit mesaje ---

# client -> server
def mk_list():
    return {"type": "LIST"}

def mk_publish(key, value):
    return {"type": "PUBLISH", "key": key, "value": value}

def mk_fetch(key):
    return {"type": "FETCH", "key": key}

def mk_delete(key):
    return {"type": "DELETE", "key": key}

def mk_provide(key, value, req_id):
    return {"type": "PROVIDE", "key": key, "value": value, "req_id": req_id}


# server -> client
def mk_keys(keys):
    return {"type": "KEYS", "keys": keys}

def mk_ok(message="OK"):
    return {"type": "OK", "message": message}

def mk_error(message):
    return {"type": "ERROR", "message": message}

def mk_new_key(key):
    return {"type": "NEW_KEY", "key": key}

def mk_deleted_key(key):
    return {"type": "DELETED_KEY", "key": key}

def mk_object(key, value):
    return {"type": "OBJECT", "key": key, "value": value}

def mk_request_obj(key, req_id):
    return {"type": "REQUEST_OBJ", "key": key, "req_id": req_id}
