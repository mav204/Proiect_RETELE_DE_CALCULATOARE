"""
Client interactiv pentru partajarea de obiecte in memorie.

Are doua thread-uri:
  - main: citeste comenzi de la utilizator si trimite mesaje
  - receiver: primeste in fundal notificari si cereri de la server
"""

import socket
import threading
import json
import sys

import protocol as P


HOST = "127.0.0.1"
PORT = 8415


# obiectele detinute local; serverul ni le poate cere oricand
local_objs = {}
local_lock = threading.Lock()

# publish-uri trimise care asteapta confirmare (OK / ERROR);
# punem in local_objs DOAR dupa OK, ca sa nu suprascriem la duplicat
pending_pub = {}   # cheie -> [valoare1, valoare2, ...]
pending_lock = threading.Lock()

known_keys = []     # ce chei stim ca exista pe server
is_running = True


def show_help():
    print("""
Comenzi disponibile:

  list                       Afiseaza cheile publicate pe server.
  publish <cheie> <valoare>  Publica un obiect pe server. <valoare> poate fi
                             text simplu sau JSON valid (ex: '{"a":1}').
  fetch <cheie>              Cere un obiect de la server (server-ul intermediaza
                             transferul cu detinatorul cheii).
  delete <cheie>             Sterge o cheie publicata de noi.
  store <cheie> <valoare>    Salveaza un obiect numai local (fara publicare).
  show <cheie>               Afiseaza un obiect din stocarea locala.
  objects                    Listeaza cheile obiectelor locale.
  help                       Afiseaza acest mesaj.
  quit / exit                Inchide clientul.
""")


def parse_value(raw):
    # incearca JSON, daca nu merge il lasa ca string simplu
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def extract_key(message, expected_word):
    """
    Scoate cheia dintr-un mesaj de tipul "Cheia 'student1' publicata"
    sau "Cheia 'student1' exista deja". Returneaza None daca mesajul
    nu contine expected_word.
    """
    if expected_word not in message:
        return None
    a = message.find("'")
    if a == -1:
        return None
    b = message.find("'", a + 1)
    if b == -1:
        return None
    return message[a + 1:b]


# ---------------- thread receptor ----------------

def receiver_loop(sock):
    """Citeste continuu mesaje de la server si reactioneaza."""
    global is_running, known_keys

    while is_running:
        msg = P.recv_msg(sock)
        if msg is None:
            if is_running:
                print("\n[CLIENT] Conexiunea cu serverul s-a inchis.")
            is_running = False
            break

        mtype = msg.get("type")

        if mtype == "KEYS":
            known_keys = msg.get("keys", [])
            if known_keys:
                print(f"[SERVER] Chei disponibile: {known_keys}")
            else:
                print("[SERVER] Nu exista chei publicate.")

        elif mtype == "OK":
            message = msg.get("message", "")
            print(f"[SERVER] OK: {message}")

            # daca e OK la publish, mutam valoarea din pending in local_objs
            confirmed = extract_key(message, "publicata")
            if confirmed is not None:
                with pending_lock:
                    q = pending_pub.get(confirmed)
                    val = q.pop(0) if q else None
                    if q is not None and not q:
                        del pending_pub[confirmed]
                if val is not None:
                    with local_lock:
                        local_objs[confirmed] = val

        elif mtype == "ERROR":
            message = msg.get("message", "")
            print(f"[SERVER] EROARE: {message}")

            # daca e ERROR la publish (cheie duplicata), scoatem din pending
            # fara sa salvam in local_objs
            failed = extract_key(message, "exista deja")
            if failed is not None:
                with pending_lock:
                    q = pending_pub.get(failed)
                    if q:
                        q.pop(0)
                        if not q:
                            del pending_pub[failed]

        elif mtype == "NEW_KEY":
            key = msg.get("key")
            if key not in known_keys:
                known_keys.append(key)
            print(f"[NOTIF] Cheie noua publicata de alt client: '{key}'")

        elif mtype == "DELETED_KEY":
            key = msg.get("key")
            if key in known_keys:
                known_keys.remove(key)
            print(f"[NOTIF] Cheie stearsa: '{key}'")

        elif mtype == "OBJECT":
            key = msg.get("key")
            value = msg.get("value")
            print(f"\n[OBIECT PRIMIT] cheia '{key}':")
            print(json.dumps(value, ensure_ascii=False, indent=2))
            print()

        elif mtype == "REQUEST_OBJ":
            # serverul ne cere un obiect pe care l-am publicat
            key = msg.get("key")
            req_id = msg.get("req_id")
            with local_lock:
                value = local_objs.get(key)

            if value is not None:
                print(f"[CLIENT] Server cere obiectul '{key}' – il trimit")
                P.send_msg(sock, P.mk_provide(key, value, req_id))
            else:
                print(f"[WARN] Serverul a cerut '{key}', dar nu este in stocarea locala")

        else:
            print(f"[CLIENT] Mesaj necunoscut: {msg}")


# ---------------- procesare comenzi ----------------

def do_command(sock, line):
    """Returneaza False daca utilizatorul vrea sa iasa, True altfel."""
    parts = line.strip().split(maxsplit=2)
    if not parts:
        return True

    cmd = parts[0].lower()

    if cmd in ("quit", "exit", "q"):
        return False

    if cmd == "help":
        show_help()
        return True

    if cmd == "list":
        P.send_msg(sock, P.mk_list())
        return True

    if cmd == "publish":
        if len(parts) < 3:
            print("[CLIENT] Utilizare: publish <cheie> <valoare>")
            return True
        key = parts[1]
        value = parse_value(parts[2])
        # asteptam confirmarea OK inainte sa scriem in local_objs
        with pending_lock:
            pending_pub.setdefault(key, []).append(value)
        P.send_msg(sock, P.mk_publish(key, value))
        return True

    if cmd == "fetch":
        if len(parts) < 2:
            print("[CLIENT] Utilizare: fetch <cheie>")
            return True
        P.send_msg(sock, P.mk_fetch(parts[1]))
        return True

    if cmd == "delete":
        if len(parts) < 2:
            print("[CLIENT] Utilizare: delete <cheie>")
            return True
        key = parts[1]
        P.send_msg(sock, P.mk_delete(key))
        with local_lock:
            local_objs.pop(key, None)
        return True

    if cmd == "store":
        if len(parts) < 3:
            print("[CLIENT] Utilizare: store <cheie> <valoare>")
            return True
        key = parts[1]
        value = parse_value(parts[2])
        with local_lock:
            local_objs[key] = value
        print(f"[CLIENT] Obiect '{key}' salvat local (nepublicat)")
        return True

    if cmd == "show":
        if len(parts) < 2:
            print("[CLIENT] Utilizare: show <cheie>")
            return True
        key = parts[1]
        with local_lock:
            value = local_objs.get(key)
        if value is None:
            print(f"[CLIENT] Obiectul '{key}' nu exista local")
        else:
            print(f"[LOCAL] '{key}':")
            print(json.dumps(value, ensure_ascii=False, indent=2))
        return True

    if cmd == "objects":
        with local_lock:
            keys = list(local_objs.keys())
        if keys:
            print(f"[CLIENT] Obiecte locale: {keys}")
        else:
            print("[CLIENT] Nu exista obiecte locale.")
        return True

    print(f"[CLIENT] Comanda necunoscuta: '{cmd}'. Scrie 'help' pentru lista.")
    return True


# ---------------- main ----------------

def main():
    global HOST, PORT, is_running

    if len(sys.argv) > 1:
        HOST = sys.argv[1]
    if len(sys.argv) > 2:
        PORT = int(sys.argv[2])

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        print(f"[INFO] Ma conectez la {HOST}:{PORT} ...")
        sock.connect((HOST, PORT))
    except ConnectionRefusedError:
        print(f"[EROARE] Nu m-am putut conecta la {HOST}:{PORT}. Serverul ruleaza?")
        sys.exit(1)

    print(f"[INFO] Conectat la {HOST}:{PORT}")
    show_help()

    # thread care primeste mesaje de la server in fundal
    t = threading.Thread(target=receiver_loop, args=(sock,), daemon=True)
    t.start()

    try:
        while is_running:
            try:
                line = input("> ")
            except EOFError:
                break

            if not is_running:
                break

            if not do_command(sock, line):
                break

    except KeyboardInterrupt:
        print("\n[CLIENT] Intrerupt de la tastatura.")
    finally:
        is_running = False
        try:
            sock.close()
        except Exception:
            pass
        print("[CLIENT] Deconectat.")


if __name__ == "__main__":
    main()
