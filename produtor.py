import sys
import time
from proton import Message
from proton.handlers import MessagingHandler
from proton.reactor import Container

URL = "amqp://admin:admin@localhost:5672"


class Produtor(MessagingHandler):
    def __init__(self, destino, qtd=5, intervalo=60, persistente=True, ttl=0, prioridade=4, tipo="normal"):
        super().__init__()
        self.destino = destino
        self.qtd = qtd
        self.intervalo = intervalo
        self.persistente = persistente
        self.ttl = ttl
        self.prioridade = prioridade
        self.tipo = tipo
        self.enviadas = 0
        self.confirmadas = 0
        self.sender = None
        self.container = None

    def on_start(self, event):
        self.container = event.container
        conn = self.container.connect(URL)
        self.sender = self.container.create_sender(conn, self.destino)
        print(f"Conectado em {self.destino} (persistente={self.persistente})")

    def on_sendable(self, event):
        if self.enviadas == 0 and event.sender.credit:
            self.mandar()

    def on_timer_task(self, event):
        self.mandar()

    def mandar(self):
        self.enviadas += 1
        hora = time.strftime("%H:%M:%S")
        texto = f"Mensagem {self.enviadas} de {self.qtd}"

        msg = Message(
            body=texto,
            durable=self.persistente,
            priority=self.prioridade,
            properties={"numero": self.enviadas, "tipo": self.tipo},
        )
        if self.ttl > 0:
            msg.ttl = self.ttl / 1000.0

        self.sender.send(msg)
        print(f"[{hora}] Enviou #{self.enviadas}: {texto}", flush=True)

        if self.enviadas < self.qtd:
            print(f"[{hora}] Esperando {self.intervalo}s para a proxima...", flush=True)
            self.container.schedule(self.intervalo, self)

    def on_accepted(self, event):
        self.confirmadas += 1
        if self.confirmadas == self.qtd:
            print("Todas confirmadas pelo broker, fechando.")
            event.connection.close()

    def on_transport_error(self, event):
        print("Erro de conexao:", event.transport.condition)


def pegar_arg(nome, padrao):
    if nome in sys.argv:
        i = sys.argv.index(nome)
        if i + 1 < len(sys.argv):
            return sys.argv[i + 1]
    return padrao


if __name__ == "__main__":
    destino = pegar_arg("--destino", "queue://trabalho.fila")
    qtd = int(pegar_arg("--quantidade", 5))
    intervalo = float(pegar_arg("--intervalo", 60))
    persistente = "--nao-persistente" not in sys.argv
    ttl = int(pegar_arg("--ttl", 0))
    prioridade = int(pegar_arg("--prioridade", 4))
    tipo = pegar_arg("--tipo", "normal")

    Container(
        Produtor(destino, qtd, intervalo, persistente, ttl, prioridade, tipo)
    ).run()
