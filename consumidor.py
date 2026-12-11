import sys
import time
from proton.handlers import MessagingHandler
from proton.reactor import Container, DurableSubscription, Selector

URL = "amqp://admin:admin@localhost:5672"


class Consumidor(MessagingHandler):
    def __init__(self, nome, destino, qtd=1, duravel=False, seletor=None, timeout=0):
        # prefetch=0 para nao puxar varias mensagens de uma vez
        super().__init__(prefetch=0, auto_accept=False)
        self.nome = nome
        self.destino = destino
        self.qtd = qtd
        self.duravel = duravel
        self.seletor = seletor
        self.timeout = timeout
        self.lidas = 0
        self.receiver = None

    def on_start(self, event):
        conn = event.container.connect(URL)
        opcoes = []
        if self.seletor:
            opcoes.append(Selector(self.seletor))
        if self.duravel:
            opcoes.append(DurableSubscription())

        sub = f"sub-{self.nome}" if self.duravel else None
        self.receiver = event.container.create_receiver(
            conn, self.destino, name=sub, options=opcoes or None
        )
        self.receiver.flow(self.qtd)
        print(f"[{time.strftime('%H:%M:%S')}] {self.nome} aguardando em {self.destino}...", flush=True)

        if self.timeout > 0:
            event.container.schedule(self.timeout, self)

    def on_message(self, event):
        msg = event.message
        self.lidas += 1
        hora = time.strftime("%H:%M:%S")
        print(f"[{hora}] {self.nome} leu: {msg.body} (durable={msg.durable}, prio={msg.priority})", flush=True)
        self.accept(event.delivery)

        if self.lidas >= self.qtd:
            event.connection.close()

    def on_timer_task(self, event):
        if self.lidas < self.qtd:
            print(f"[{time.strftime('%H:%M:%S')}] {self.nome} deu timeout, saindo.", flush=True)
            self.receiver.connection.close()

    def on_transport_error(self, event):
        print(f"{self.nome} erro:", event.transport.condition)


def pegar_arg(nome, padrao):
    if nome in sys.argv:
        i = sys.argv.index(nome)
        if i + 1 < len(sys.argv):
            return sys.argv[i + 1]
    return padrao


if __name__ == "__main__":
    nome = pegar_arg("--id", "C1")
    destino = pegar_arg("--destino", "queue://trabalho.fila")
    qtd = int(pegar_arg("--quantidade", 1))
    duravel = "--duravel" in sys.argv
    seletor = pegar_arg("--seletor", None)
    timeout = float(pegar_arg("--timeout", 0))

    Container(
        Consumidor(nome, destino, qtd, duravel, seletor, timeout),
        container_id=f"cliente-{nome}",
    ).run()
