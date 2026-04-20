import argparse
import json
import logging
import queue
import socket
import threading
import time

HOST = "127.0.0.1"
PORTS = {
    1: 5001,
    2: 5002,
    3: 5003,
    4: 5004,
}


def setup_logger(node_id: int) -> logging.Logger:
    logger = logging.getLogger(f"ATM{node_id}")
# Evita di aggiungere handler duplicati se il logger esiste già.
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    logger.propagate = False

    formatter = logging.Formatter(
        fmt=f"%(asctime)s | ATM{node_id} | %(message)s",
        datefmt="%H:%M:%S"
    )

    stream_handler = logging.StreamHandler()
    file_handler = logging.FileHandler(f"atm{node_id}.log", mode="w", encoding="utf-8")

    stream_handler.setFormatter(formatter)
    file_handler.setFormatter(formatter)

    logger.addHandler(stream_handler)
    logger.addHandler(file_handler)

    return logger


class ATMNode:
    """
    Rappresenta un nodo dell'anello logico Token Ring.

    Ogni nodo:
    - è un processo separato
    - ha memoria privata
    - conosce solo il proprio successore
    - comunica esclusivamente tramite messaggi TCP

    Il saldo condiviso NON è una variabile globale comune:
    il valore del saldo viaggia all'interno del token.
    """

    def __init__(self, node_id: int, create_token: bool = False, initial_balance: int = 1000):
        self.node_id = node_id
        self.port = PORTS[node_id]

        # Definizione del successore nell'anello logico:
        # ATM1 -> ATM2 -> ATM3 -> ATM4 -> ATM1
        self.next_id = 1 if node_id == 4 else node_id + 1
        self.next_port = PORTS[self.next_id]

        self.create_token = create_token
        self.initial_balance = initial_balance

        # Coda locale delle richieste di transazione inserite dall'utente.
        # Ogni richiesta verrà eseguita solo quando questo nodo riceverà il token
        self.pending_transactions = queue.Queue()

        # Evento usato per terminare il processo in modo pulito.
        self.stop_event = threading.Event()
        
        # Lock usato per proteggere la gestione del token all'interno del processo.
        # Anche se il progetto è distribuito, questo lock evita che il nodo gestisca
        # contemporaneamente due token o due eventi interni.
        self.token_lock = threading.Lock()

        # Ultimo saldo osservato localmente da questo nodo quando ha ricevuto il token
        # Non è il "saldo globale in memoria condivisa", ma solo l'ultima copia vista.
        self.last_seen_balance = None
        self.tx_counter = 0
        self.logger = setup_logger(node_id)

    def start(self):
        """
        Avvia il nodo:
        1. thread server per ricevere messaggi/token
        2. eventuale creazione del token iniziale
        3. ciclo comandi da terminale
        """

        server_thread = threading.Thread(target=self.server_loop, daemon=True)
        server_thread.start()

        if self.create_token:
            init_thread = threading.Thread(target=self.inject_initial_token, daemon=True)
            init_thread.start()

        self.command_loop()

    def server_loop(self):
        """
        Thread server del nodo.
        Questo thread:
        - apre una socket TCP sulla porta del nodo
        - accetta connessioni in ingresso
        - legge i messaggi ricevuti
        - se il messaggio è un token, lo consegna a handle_token()
        Tutto lo scambio di messaggi avviene su localhost.
        """

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind((HOST, self.port))
            server.listen()
            server.settimeout(1.0)

            self.logger.info(
                f"In ascolto su {HOST}:{self.port} | Successore: ATM{self.next_id} ({HOST}:{self.next_port})"
            )

            while not self.stop_event.is_set():
                try:
                    conn, _ = server.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break

                with conn:
                    try:
                        with conn.makefile("r", encoding="utf-8") as f:
                            line = f.readline()

                        if not line:
                            continue

                        message = json.loads(line)

                        if message.get("type") == "TOKEN":
                            self.handle_token(message)
                        else:
                            self.logger.warning(f"Messaggio sconosciuto ricevuto: {message}")

                    except Exception as e:
                        self.logger.error(f"Errore nella ricezione del messaggio: {e}")

    def inject_initial_token(self):
        """
        Crea il token iniziale.
        Questo metodo va usato solo su ATM1 con il flag --init.
        Il token contiene:
        - type: tipo di messaggio
        - token_id: identificatore del token unico
        - balance: saldo corrente del conto condiviso
        - hops: numero di passaggi del token nell'anello

        In questo progetto esiste esattamente un solo token.
        """

        # Piccola attesa per permettere agli altri nodi di partire
        time.sleep(2)

        token = {
            "type": "TOKEN",
            "token_id": "TOKEN-UNICO",
            "balance": self.initial_balance,
            "hops": 0
        }

        self.logger.info(
            f"Creo il token iniziale | saldo iniziale={self.initial_balance}"
        )

        # ATM1 possiede inizialmente il token
        self.handle_token(token)

    def handle_token(self, token: dict):
        """
        Gestione del token.
        Questa è la parte centrale dell'algoritmo Token Ring.
        Solo il nodo che possiede il token può:
        - entrare nella sezione critica
        - leggere il saldo corrente
        - validare l'operazione
        - aggiornare il saldo
        - registrare il log della transazione
        Se il nodo non ha richieste pendenti, inoltra subito il token.
        """

        with self.token_lock:
            token["hops"] = int(token.get("hops", 0)) + 1
            current_balance = int(token["balance"])
            self.last_seen_balance = current_balance

            self.logger.info(
                f"Ricezione del token | hop={token['hops']} | saldo corrente={current_balance}"
            )

            tx = None
            try:
                tx = self.pending_transactions.get_nowait()
            except queue.Empty:
                pass

            if tx is None:
                self.logger.info("Nessuna transazione pendente")
            else:
                tx_id, operation, amount = tx
                self.logger.info(
                    f"Inizio della transazione {tx_id} | operazione={operation} | importo={amount}"
                )

                # 1) Lettura saldo
                self.logger.info(f"Lettura del saldo corrente: {current_balance}")

                # 2) Validazione + 3) Aggiornamento + 4) Scrittura nuovo valore
                if operation == "deposito":
                    self.logger.info("Validazione operazione: OK")
                    new_balance = current_balance + amount
                    token["balance"] = new_balance
                    self.logger.info(f"Scrittura del nuovo saldo: {new_balance}")
                    self.logger.info(
                        f"Fine della transazione {tx_id} | COMPLETATA | saldo aggiornato={new_balance}"
                    )

                elif operation == "prelievo":
                    if current_balance >= amount:
                        self.logger.info("Validazione operazione: OK")
                        new_balance = current_balance - amount
                        token["balance"] = new_balance
                        self.logger.info(f"Scrittura del nuovo saldo: {new_balance}")
                        self.logger.info(
                            f"Fine della transazione {tx_id} | COMPLETATA | saldo aggiornato={new_balance}"
                        )
                    else:
                        # Se i fondi non sono sufficienti, la transazione viene rifiutata.
                        # Il saldo rimane invariato.
                        self.logger.info("Validazione operazione: FALLITA (fondi insufficienti)")
                        self.logger.info(
                            f"Fine della transazione {tx_id} | RIFIUTATA | saldo aggiornato={current_balance}"
                        )

                else:
                    self.logger.warning(f"Operazione sconosciuta: {operation}")
            
            # Aggiorna l'ultimo saldo osservato localmente
            self.last_seen_balance = int(token["balance"])

        # Piccola pausa solo per rendere i log più leggibili nella demo
        time.sleep(7.0)

        self.logger.info(
            f"Inoltro del token ad ATM{self.next_id} | saldo={token['balance']}"
        )
        self.send_to_successor(token)

    def send_to_successor(self, token: dict):
        """
        Invia il token al successore nell'anello.

        Il token viene serializzato in JSON e spedito via socket TCP.
        Ogni nodo conosce solo il proprio successore, come previsto dal modello        Token Ring.
        """

        payload = (json.dumps(token) + "\n").encode("utf-8")

        while not self.stop_event.is_set():
            try:
                with socket.create_connection((HOST, self.next_port), timeout=2) as s:
                    s.sendall(payload)
                return
            except OSError:
                self.logger.warning(
                    f"ATM{self.next_id} non raggiungibile, nuovo tentativo tra 1 secondo..."
                )
                time.sleep(1)

    def command_loop(self):
        """
        Gestisce i comandi digitati manualmente nel terminale del nodo.

        Comandi disponibili:
        - deposito <importo>
        - prelievo <importo>
        - stato
        - exit

        Le operazioni richieste NON vengono eseguite subito:
        vengono accodate e saranno eseguite solo quando il nodo riceverà il token.
        """

        self.logger.info("Comandi disponibili: deposito <importo> | prelievo <importo> | stato | exit")

        while not self.stop_event.is_set():
            try:
                command = input().strip()
            except (EOFError, KeyboardInterrupt):
                print()
                self.stop_event.set()
                break

            if not command:
                continue

            parts = command.split()
            action = parts[0].lower()

            if action in ("deposito", "prelievo"):
                if len(parts) != 2:
                    self.logger.info("Uso corretto: deposito <importo> oppure prelievo <importo>")
                    continue

                try:
                    amount = int(parts[1])
                    if amount <= 0:
                        raise ValueError
                except ValueError:
                    self.logger.info("L'importo deve essere un intero positivo")
                    continue

                self.tx_counter += 1
                tx_id = f"ATM{self.node_id}-TX{self.tx_counter}"
                self.pending_transactions.put((tx_id, action, amount))

                self.logger.info(
                    f"Richiesta accodata | id={tx_id} | operazione={action} | importo={amount} | pendenti={self.pending_transactions.qsize()}"
                )

            elif action == "stato":
                balance_text = (
                    str(self.last_seen_balance)
                    if self.last_seen_balance is not None
                    else "non ancora osservato"
                )
                self.logger.info(
                    f"Stato locale | ultimo saldo osservato={balance_text} | transazioni pendenti={self.pending_transactions.qsize()}"
                )

            elif action == "exit":
                self.stop_event.set()
                break

            else:
                self.logger.info("Comandi disponibili: deposito <importo> | prelievo <importo> | stato | exit")

        self.logger.info("Chiusura nodo")


def main():
    parser = argparse.ArgumentParser(description="ATM distribuito con mutua esclusione Token Ring")
    parser.add_argument("--id", type=int, required=True, choices=[1, 2, 3, 4], help="ID del nodo ATM (1..4)")
    parser.add_argument("--init", action="store_true", help="Crea il token iniziale (usare solo su ATM1)")
    parser.add_argument("--initial-balance", type=int, default=1000, help="Saldo iniziale del conto")

    args = parser.parse_args()

    if args.init and args.id != 1:
        parser.error("--init può essere usato solo con --id 1")

    node = ATMNode(
        node_id=args.id,
        create_token=args.init,
        initial_balance=args.initial_balance
    )
    node.start()


if __name__ == "__main__":
    main()
