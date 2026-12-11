# Laboratório ActiveMQ + AMQP 1.0 (Docker)

Trabalho final da disciplina **DWEB2 (BCC)**.

## Arquivos
- `docker-compose.yml`: sobe o ActiveMQ Classic 6.1.4 (porta `5672` para AMQP e `8161` para o painel web).
- `produtor.py`: publica mensagens no ActiveMQ (padrão: 5 mensagens com 60 s de intervalo).
- `consumidor.py`: lê 1 mensagem por instância (`prefetch=0` e `flow(1)`), confirma e encerra.
- `executar_cenario_principal.ps1`: sobe 5 instâncias do consumidor e roda o produtor.
- `explorar_opcoes.ps1`: testa fan-out em tópico, persistência após restart, assinatura durável, seletor e TTL.

## Como rodar
```powershell
docker compose up -d
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt
.\executar_cenario_principal.ps1
.\explorar_opcoes.ps1
```
