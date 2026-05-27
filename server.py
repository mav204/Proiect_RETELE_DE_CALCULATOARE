"""
Server pentru partajarea de obiecte in memorie.

Arhitectura: TCP + un thread per client. Serverul tine doar maparea
cheie -> socket detinator, NU si valorile (raman la clientii detinatori).
"""

import socket
import threading
import uuid
import sys

import protocol as P

# dezactivam buffering-ul stdout (altfel log-urile apar abia la final in Docker)
sys.stdout.reconfigure(line_buffering=True)



HOST = "0.0.0.0"
PORT = 8415
BACKLOG = 50
FETCH_TIMEOUT = 10   # cat asteptam dupa PROVIDE de la detinator


# starea globala
all_clients = []                  # toate socket-urile conectate
clients_lock = threading.Lock()

key_owner = {}                    # cheie -> socket detinator
keys_lock = threading.Lock()

# pentru fetch: req_id -> {"event": ..., "value": ..., "key": ...}
pending = {}
pending_lock = threading.Lock()


def safe_send(sock, msg):
    """Send wrapper care nu pica daca socket-ul e mort."""
    try:
        P.send_msg(sock, msg)
        return True
    except (BrokenPipeError, ConnectionResetError, OSError):
        return False


def broadcast(msg, skip=None):
    # trimit la toti clientii, optional excluzand unul
    with clients_lock:
        targets = [c for c in all_clients if c is not skip]
    for c in targets:
        safe_send(c, msg)


# ---------------- handlere pentru fiecare tip de mesaj ----------------

def do_list(client_sock):
    with keys_lock:
        keys = list(key_owner.keys())
    safe_send(client_sock, P.mk_keys(keys))


def do_publish(client_sock, msg):
    key = msg.get("key")
    if not key:
        safe_send(client_sock, P.mk_error("Lipseste campul 'key'"))
        return

    with keys_lock:
        if key in key_owner:
            safe_send(client_sock, P.mk_error(f"Cheia '{key}' exista deja"))
            return
        key_owner[key] = client_sock

    print(f"[PUBLISH] Cheie noua: '{key}'")
    safe_send(client_sock, P.mk_ok(f"Cheia '{key}' publicata"))
    broadcast(P.mk_new_key(key), skip=client_sock)


def do_fetch(client_sock, msg):
    """
    Flow: FETCH -> serverul cere de la detinator (REQUEST_OBJ) ->
    detinatorul raspunde cu PROVIDE -> serverul trimite OBJECT solicitantului.
    Sincronizarea se face cu un threading.Event.
    """
    key = msg.get("key")
    if not key:
        safe_send(client_sock, P.mk_error("Lipseste campul 'key'"))
        return

    with keys_lock:
        owner = key_owner.get(key)

    if owner is None:
        safe_send(client_sock, P.mk_error(f"Cheia '{key}' nu exista"))
        return

    if owner is client_sock:
        safe_send(client_sock, P.mk_error("Esti tu insuti detinatorul cheii"))
        return

    # slot de asteptare pentru raspunsul detinatorului
    req_id = str(uuid.uuid4())
    ev = threading.Event()
    with pending_lock:
        pending[req_id] = {"event": ev, "value": None, "key": key}

    # cerem obiectul de la detinator
    sent_ok = safe_send(owner, P.mk_request_obj(key, req_id))
    if not sent_ok:
        with pending_lock:
            pending.pop(req_id, None)
        safe_send(client_sock, P.mk_error("Detinatorul nu mai este accesibil"))
        return

    print(f"[FETCH] Astept obiectul '{key}' (req={req_id[:8]})")

    # asteapta event.set() din do_provide
    if ev.wait(timeout=FETCH_TIMEOUT):
        with pending_lock:
            slot = pending.pop(req_id, {})
        value = slot.get("value")
        print(f"[FETCH] Livrez obiectul '{key}' catre solicitant")
        safe_send(client_sock, P.mk_object(key, value))
    else:
        with pending_lock:
            pending.pop(req_id, None)
        safe_send(client_sock, P.mk_error(f"Timeout: detinatorul cheii '{key}' nu a raspuns"))


def do_provide(client_sock, msg):
    # detinatorul ne raspunde cu obiectul; doar declansam event-ul
    req_id = msg.get("req_id")
    key = msg.get("key")
    value = msg.get("value")

    with pending_lock:
        slot = pending.get(req_id)

    if slot is None or slot["key"] != key:
        return   # request expirat sau invalid

    slot["value"] = value
    slot["event"].set()
    print(f"[PROVIDE] Primit pentru '{key}' (req={req_id[:8]})")


def do_delete(client_sock, msg):
    key = msg.get("key")
    if not key:
        safe_send(client_sock, P.mk_error("Lipseste campul 'key'"))
        return

    with keys_lock:
        owner = key_owner.get(key)
        if owner is None:
            safe_send(client_sock, P.mk_error(f"Cheia '{key}' nu exista"))
            return
        if owner is not client_sock:
            safe_send(client_sock, P.mk_error(f"Nu esti detinatorul cheii '{key}'"))
            return
        del key_owner[key]

    print(f"[DELETE] Cheie stearsa: '{key}'")
    safe_send(client_sock, P.mk_ok(f"Cheia '{key}' a fost stearsa"))
    broadcast(P.mk_deleted_key(key))


# dispatcher
HANDLERS = {
    "LIST":    do_list,
    "PUBLISH": do_publish,
    "FETCH":   do_fetch,
    "DELETE":  do_delete,
    "PROVIDE": do_provide,
}


def dispatch(client_sock, msg):
    mtype = msg.get("type")
    handler = HANDLERS.get(mtype)

    if handler is None:
        safe_send(client_sock, P.mk_error(f"Tip mesaj necunoscut: {mtype}"))
        return

    if mtype == "LIST":
        handler(client_sock)
    else:
        handler(client_sock, msg)


# ---------------- thread per client ----------------

def client_thread(client_sock, addr):
    ip, port = addr
    print(f"[THREAD START] Client {ip}:{port} conectat")

    with clients_lock:
        all_clients.append(client_sock)
        print(f"[INFO] Clienti conectati momentan: {len(all_clients)}")

    # la conectare trimitem lista de chei
    with keys_lock:
        keys = list(key_owner.keys())
    safe_send(client_sock, P.mk_keys(keys))

    try:
        while True:
            msg = P.recv_msg(client_sock)
            if msg is None:
                print(f"[DISCONNECT] Client {ip}:{port} a inchis conexiunea")
                break

            mtype = msg.get("type", "?")
            print(f"[RECV] {ip}:{port} -> {mtype}")
            dispatch(client_sock, msg)

    except Exception as e:
        print(f"[ERROR] Client {ip}:{port}: {e}")
    finally:
        cleanup(client_sock, addr)


def cleanup(client_sock, addr):
    """La deconectare: scoate clientul si sterge cheile pe care le detinea."""
    ip, port = addr

    with clients_lock:
        if client_sock in all_clients:
            all_clients.remove(client_sock)

    # gasim cheile orfane
    with keys_lock:
        orphans = [k for k, owner in key_owner.items() if owner is client_sock]
        for k in orphans:
            del key_owner[k]

    # notificam ceilalti
    for k in orphans:
        print(f"[CLEANUP] Cheie eliminata automat (deconectare {ip}:{port}): '{k}'")
        broadcast(P.mk_deleted_key(k))

    try:
        client_sock.close()
    except Exception:
        pass

    print(f"[THREAD END] Client {ip}:{port} (chei eliminate: {len(orphans)})\n")


# ---------------- main loop ----------------

def main():
    global HOST, PORT
    if len(sys.argv) > 1:
        HOST = sys.argv[1]
    if len(sys.argv) > 2:
        PORT = int(sys.argv[2])

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        srv.bind((HOST, PORT))
        srv.listen(BACKLOG)
        print(f"[START] Server pornit pe {HOST}:{PORT}")
        print(f"[INFO] Server gata, ascult pe {HOST}:{PORT}")

        # accept loop
        while True:
            cli_sock, addr = srv.accept()
            print(f"[CONNECT] Client nou: {addr[0]}:{addr[1]}")
            t = threading.Thread(target=client_thread, args=(cli_sock, addr), daemon=True)
            t.start()

    except KeyboardInterrupt:
        print("\n[INFO] Inchid serverul (Ctrl+C)...")
    except Exception as e:
        print(f"[ERROR] {e}")
    finally:
        srv.close()
        print("[STOP] Server inchis")


if __name__ == "__main__":
    main()
