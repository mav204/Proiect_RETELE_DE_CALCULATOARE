# Proiect 03 – Partajare de obiecte in memorie

Aplicatie distribuita client-server pentru partajarea de obiecte tinute
in memorie la clienti. Server-ul actioneaza ca **registru** (index de
chei) si **intermediar de transfer**: cand un client cere un obiect dupa
cheie, server-ul cere obiectul de la clientul detinator si il livreaza
solicitantului.

---

## 1. Continutul proiectului

```
proiect/
├── protocol.py         Definitia protocolului de comunicare (modul comun)
├── server.py           Serverul TCP concurent (threading, 1 thread/client)
├── client.py           Clientul interactiv CLI
├── Dockerfile          Imagine pentru serverul rulat in container
├── docker-compose.yml  Server + 2 containere de client pentru demo
└── README.md           Acest document
```

---

## 2. Pornire

### 2.1 Cu Docker (mod recomandat pentru demo)

```bash
docker compose up -d --build
```

Asta porneste 3 containere pe reteaua `objnet`:

- `proiect_server`  – serverul (port 8765 expus si pe host)
- `proiect_client1` – container gol (Python 3.12) in care intri tu
- `proiect_client2` – la fel

Pentru a porni un client interactiv intr-un container:

```bash
docker exec -it proiect_client1 sh
# in container:
python client.py server 8765
```

(`server` este numele DNS al containerului in reteaua Docker `objnet`.)

In paralel, intr-un alt terminal:

```bash
docker exec -it proiect_client2 sh
python client.py server 8765
```

Optional, poti porni clienti si direct pe host (portul 8765 este expus):

```bash
python client.py 127.0.0.1 8765
```

Pentru oprire:

```bash
docker compose down
```

### 2.2 Fara Docker (pentru dezvoltare locala)

Intr-un terminal:

```bash
python server.py 0.0.0.0 8765
```

In alte terminale (cate clienti vrei):

```bash
python client.py 127.0.0.1 8765
```

Nu sunt dependinte externe – doar biblioteca standard Python 3.10+.

---

## 3. Comenzile clientului

Dupa conectare, in client se introduc comenzi text:

| Comanda                     | Efect                                                                                  |
| --------------------------- | -------------------------------------------------------------------------------------- |
| `list`                      | Cere serverului lista de chei publicate                                                |
| `publish <cheie> <valoare>` | Publica un obiect pe server. `<valoare>` poate fi text simplu sau JSON valid           |
| `fetch <cheie>`             | Cere un obiect; serverul intermediaza transferul cu detinatorul                        |
| `delete <cheie>`            | Sterge o cheie publicata de noi                                                        |
| `store <cheie> <valoare>`   | Salveaza un obiect doar local (fara publicare) – util pentru testare                   |
| `show <cheie>`              | Afiseaza un obiect din stocarea locala                                                 |
| `objects`                   | Listeaza obiectele detinute local                                                      |
| `help`                      | Afiseaza lista de comenzi                                                              |
| `quit` / `exit`             | Inchide clientul                                                                       |

Exemplu de sesiune cu doi clienti:

```
# Client 1
> publish student1 {"nume": "Ion", "nota": 9}
[SERVER] OK: Cheia 'student1' publicata
> publish config dark
[SERVER] OK: Cheia 'config' publicata

# Client 2 (in paralel)
> list
[SERVER] Chei disponibile: ['student1', 'config']
> fetch student1
[OBIECT PRIMIT] cheia 'student1':
{
  "nume": "Ion",
  "nota": 9
}

# Client 1 sterge o cheie
> delete config
[SERVER] OK: Cheia 'config' a fost stearsa

# Client 2 primeste notificare automata
[NOTIF] Cheie stearsa: 'config'
```

---

## 4. Protocolul de comunicare

Comunicarea se face prin **TCP** (`AF_INET` / `SOCK_STREAM`), folosind
direct API-ul `socket` din Python (acelasi pe care l-am folosit la
seminarele 2 si 3).

### 4.1 Framing

TCP este un protocol **stream**: o operatie `sendall()` pe partea
emitatorului poate sa fie spartura in mai multe `recv()`-uri pe partea
receptorului (sau invers, mai multe `sendall()` sa fie citite intr-un
singur `recv()`). Trebuie sa stim unde se termina un mesaj.

Solutia: **length-prefix framing**. Fiecare mesaj este trimis astfel:

```
+--------+---------------+-------------------------+
| 4 bytes (big-endian)   | payload JSON (UTF-8)    |
| lungimea payload-ului  |                         |
+------------------------+-------------------------+
```

Functia `_recv_exact(sock, n)` din `protocol.py` apeleaza `recv()` in
bucla pana cand obtine fix `n` octeti. Asta rezolva problema
fragmentarii pentru obiecte mai mari (in cerinta se cere explicit
"serializare corecta, inclusiv pentru obiecte mai mari").

### 4.2 Formatul mesajelor

Toate mesajele sunt obiecte **JSON** cu campul obligatoriu `type`.
Am ales JSON pentru ca:

- e text => debug usor (poti urmari traficul cu Wireshark / tcpdump si
  vezi clar continutul)
- e auto-descriptiv (campurile au nume)
- valorile pot fi orice obiect serializabil JSON (siruri, numere,
  liste, dictionare imbricate)
- corespunde abordarii JSON-RPC de la seminarul 5

Alternativa ar fi fost un protocol binar (vezi protobuf de la seminarul 5),
care ar fi mai compact, dar mai greu de inteles si depanat pentru un
proiect didactic.

### 4.3 Tipuri de mesaje

#### Client -> Server

| `type`    | Payload                       | Semantica                                        |
| --------- | ----------------------------- | ------------------------------------------------ |
| `LIST`    | –                             | Cere lista de chei                               |
| `PUBLISH` | `{key, value}`                | Publica un obiect                                |
| `FETCH`   | `{key}`                       | Cere un obiect dupa cheie                        |
| `DELETE`  | `{key}`                       | Sterge o cheie proprie                           |
| `PROVIDE` | `{key, value, req_id}`        | Raspuns intern la `REQUEST_OBJ` (owner -> server) |

#### Server -> Client

| `type`         | Payload              | Semantica                                            |
| -------------- | -------------------- | ---------------------------------------------------- |
| `KEYS`         | `{keys: [...]}`      | Lista de chei (la conectare sau la `LIST`)           |
| `OK`           | `{message}`          | Confirmare operatie reusita                          |
| `ERROR`        | `{message}`          | Eroare (cheie inexistenta, duplicat, drept refuzat) |
| `NEW_KEY`      | `{key}`              | Notificare: o cheie noua a fost publicata            |
| `DELETED_KEY`  | `{key}`              | Notificare: o cheie a fost stearsa                   |
| `OBJECT`       | `{key, value}`       | Obiectul cerut prin `FETCH` a sosit                  |
| `REQUEST_OBJ`  | `{key, req_id}`      | Server cere obiectul de la detinator (intern)        |

### 4.4 Fluxul `FETCH` (cel mai interesant)

```
Client A (solicitant)       Server                    Client B (detinator)
       |                       |                              |
       |---- FETCH key ------->|                              |
       |                       |--- REQUEST_OBJ {key, id} --->|
       |                       |                              | (cauta in
       |                       |                              |  local_objects)
       |                       |<-- PROVIDE {key, val, id} ---|
       |<--- OBJECT {key,val}--|                              |
       |                       |                              |
```

Server-ul foloseste un `threading.Event` per cerere pendinta, astfel
incat thread-ul care a primit `FETCH` se blocheaza pana cand thread-ul
detinatorului primeste `PROVIDE` si apeleaza `event.set()`. Daca
detinatorul nu raspunde in `FETCH_TIMEOUT` secunde (implicit 10),
se trimite `ERROR` solicitantului.

Important: server-ul **nu stocheaza** obiectele propriu-zise – pastreaza
doar mapping-ul `cheie -> socket detinator`. Obiectele raman in memoria
clientului care le-a publicat. Asta corespunde direct precizarii din
cerinta: *"server-ul poate alege sa nu pastreze efectiv continutul
obiectului, ci doar asocierea cheie -> client".*

---

## 5. Arhitectura serverului

### 5.1 Concurenta: 1 thread per client

Acelasi model ca la seminarul 3 (`1_tcp-multiclient-server_example.py`):

```
main thread
   |
   +-- accept_loop (bucla accept())
         |
         +-- thread per client (handle_client)
         +-- thread per client (handle_client)
         +-- ...
```

Pentru fiecare conexiune acceptata, se porneste un thread `daemon=True`
care ruleaza `handle_client(client_socket, addr)`. Thread-ul citeste
mesaje pana la deconectare si apeleaza dispatcher-ul `process_message`.

### 5.2 Stare globala protejata cu lock-uri

Doua dictionare globale + o lista + lock-urile aferente:

```python
clients = []              # toti socketii activi (pentru broadcast)
clients_lock

key_owner = {}            # cheie -> socket detinator
keys_lock

pending_requests = {}     # req_id -> {event, value, key}  (pentru FETCH)
pending_lock
```

Lock-urile sunt obligatorii deoarece sectiunile critice sunt accesate
din thread-uri diferite (fiecare thread per client poate modifica
`key_owner` cand clientul lui face `PUBLISH` sau `DELETE`).

### 5.3 Curatare la deconectare

Functia `cleanup_client()` ruleaza in blocul `finally` al
`handle_client()`. Se executa atat la deconectare normala (recv intoarce
`None`), cat si la **deconectare brusca** (Ctrl+C in client, kill
container, prabusire retea) – pentru ca `recv()` arunca `OSError` /
`ConnectionResetError` care se prind in `try/except`.

`cleanup_client()` face:

1. scoate socket-ul din lista `clients`
2. identifica toate cheile detinute de el (`key_owner[k] is sock`)
3. le sterge din `key_owner`
4. trimite `DELETED_KEY` catre toti ceilalti clienti pentru fiecare cheie
5. inchide socket-ul

Astfel, scenariul 7 din cerinta ("Deconectarea fortata a unui client si
eliminarea automata a cheilor sale din lista") functioneaza automat
pentru orice motiv de deconectare.

---

## 6. Arhitectura clientului

Clientul are **doua thread-uri**:

- **Thread principal**: citeste comenzi de la utilizator (`input()`) si
  trimite mesaje catre server.
- **Thread receptor** (`receiver_loop`): citeste continuu mesaje de la
  server si le afiseaza. Tot el raspunde automat la `REQUEST_OBJ` cu
  `PROVIDE`, citind obiectul din `local_objects` (dictionarul local al
  clientului).

E nevoie de un thread separat pentru ca un client poate primi
notificari (`NEW_KEY`, `DELETED_KEY`) sau cereri de la server
(`REQUEST_OBJ`) in **orice** moment, nu doar ca raspuns la o comanda.

`local_objects` este protejat cu `local_lock` deoarece e accesat din
ambele thread-uri.

---

## 7. Scenariile din cerinta – cum sunt acoperite

| # | Scenariu cerinta                                                | Acoperit                                                    |
| - | --------------------------------------------------------------- | ----------------------------------------------------------- |
| 1 | Pornire server in Docker                                        | `docker compose up -d --build` porneste `proiect_server`    |
| 2 | Conectare a doi clienti                                         | `proiect_client1` + `proiect_client2`                       |
| 3 | Publicare a doua obiecte cu chei diferite                       | `publish ... ...` x 2 in client1; raspuns `OK`              |
| 4 | Notificare automata catre celalalt client                       | Mesaj `NEW_KEY` ajunge in client2; afisat `[NOTIF] ...`     |
| 5 | Regasire obiect prin server                                     | `fetch <cheie>` in client2; flux `FETCH -> REQUEST_OBJ -> PROVIDE -> OBJECT` |
| 6 | Stergere cheie + notificare ceilalti                            | `delete <cheie>` in client1; client2 primeste `DELETED_KEY` |
| 7 | Deconectare brusca + cleanup automat                            | Ctrl+C in client1 / `docker stop proiect_client1` -> server detecteaza, sterge cheile, trimite `DELETED_KEY` |

---

## 8. Limitari cunoscute

- **Nu exista autentificare** – orice client se conecteaza si poate
  publica. Pentru o varianta extinsa s-ar putea adauga un mesaj
  `HELLO {username, token}` la conectare.
- **Format JSON => obiectele trebuie serializabile** ca tipuri JSON
  (string, numar, lista, dict). Pentru obiecte binare arbitrare (fisiere,
  imagini), s-ar putea codifica in base64 sau s-ar comuta la protobuf /
  protocol binar pe stilul seminarului 5.
- **Fara persistenta** – cand serverul cade, lista de chei se pierde.
  Asta este in concordanta cu cerinta ("Server-ul nu este obligat sa
  persiste obiectele").
- **Timeout fix pentru FETCH** (10 sec). Daca clientul detinator e
  ocupat sau slow, s-ar primi `ERROR`. In practica se poate face
  configurabil.

---

## 9. Bibliografie

### Materiale de seminar (cele mai folosite)

- **Seminar 2** – Socket API, TCP/UDP, exemple cu `socket.socket()`,
  `bind()`, `listen()`, `accept()`, `recv()`, `sendall()`. Stilul de cod
  (constante `HOST`/`PORT`, mesaje `[INFO]`/`[CONNECT]`/`[RECV]`) este
  preluat din `1_tcp-server_example.py` si `4_tcp-client_example.py`.
- **Seminar 3** – TCP multi-client cu threading: `1_tcp-multiclient-server_example.py`
  contine fix modelul "un thread per client" folosit aici.
- **Seminar 5** – JSON-RPC, protobuf, gRPC: am folosit ideea de
  **mesaje serializate JSON cu un camp `type`** (similar cu `method` la
  JSON-RPC) si ideea de **req_id** pentru a corela cererea cu raspunsul
  (vezi `id` din JSON-RPC).
- **Seminar 7** – FTP custom (pseudo-FTP): pentru protocolul de comanda
  text peste TCP si pentru setup-ul Docker cu mai multe containere
  (`3_multi-client-containers/docker-compose.yml` a fost baza pentru
  fisierul nostru).

### Documentatie oficiala

- **Python Socket Programming HOWTO** – Gordon McMillan.
  https://docs.python.org/3/howto/sockets.html
  Discuta diferentele intre `recv()` care poate intoarce mai putini
  octeti decat ceruti si necesitatea unui loop de citire (asta a motivat
  `_recv_exact`).
- **Python `socket` module documentation** – API-ul de baza.
  https://docs.python.org/3/library/socket.html
- **Python `threading` module** – `Thread`, `Lock`, `Event`.
  https://docs.python.org/3/library/threading.html
  `Event` este folosit aici pentru sincronizarea intre thread-ul care
  asteapta `FETCH` si thread-ul care primeste `PROVIDE`.
- **Python `json` module** – serializarea mesajelor.
  https://docs.python.org/3/library/json.html
- **Python `struct` module** – impachetarea header-ului de 4 octeti
  (`struct.pack(">I", n)`).
  https://docs.python.org/3/library/struct.html

### Articole / referinte conceptuale

- **RFC 793 – Transmission Control Protocol** – pentru intelegerea
  semanticii TCP (stream-based, fara delimitari de mesaj, livrare
  ordonata). https://www.rfc-editor.org/rfc/rfc793
- **Beej's Guide to Network Programming** – Brian Hall.
  Capitolul 7 "Slightly Advanced Techniques", sectiunea "Handling
  Partial send()s", explica exact problema rezolvata aici prin
  length-prefix.  https://beej.us/guide/bgnet/
- **JSON-RPC 2.0 Specification** – pentru forma `{method, params, id}`
  si pattern-ul de raspuns. https://www.jsonrpc.org/specification
- **Docker docs** – `docker compose`, `services`, `networks`, `volumes`.
  https://docs.docker.com/compose/

---

## 10. Note finale

Codul este intentionat pastrat in stilul seminarelor (functii globale,
comentarii in romana fara diacritice, prefixe `[SERVER]`/`[CLIENT]` la
log-uri, fara framework-uri externe) ca sa fie usor de citit si de
explicat la prezentare. Nicio dependinta externa: doar `python:3.12`
standard library.
