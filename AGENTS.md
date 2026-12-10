# Orientações para trabalhar neste repositório

## Projeto e estrutura

`is-wire-sea` é a distribuição Python; os imports públicos continuam sendo
`is_wire`. É um middleware síncrono AMQP para a arquitetura IS, derivado de
`labviros/is-wire-py`. O suporte declarado está em `pyproject.toml`: Python
3.10–3.14, py-amqp 5.x e Protobuf 5–7.

- `src/is_wire/core/channel.py`: conexão, publicação, consumo e reconexão.
- `src/is_wire/core/subscription.py`: filas, bindings e streaming por grupo.
- `src/is_wire/core/synchronized.py`: lotes sincronizados pelo timestamp das mensagens.
- `src/is_wire/core/message.py` e `core/wire/`: serialização e formato wire.
- `src/is_wire/core/tracing/`: propagação B3, OpenTelemetry e Zipkin.
- `src/is_wire/core/tracing/commtrace.py`: cliente opcional JSON/UDP para horários
  de comunicação; pode ser ativado com `Channel(commtrace=...)`.
- `src/is_wire/rpc/`: handlers RPC e interceptors.
- `tests/unit/`: testes sem broker e testes legados marcados como integração.
- `tests/integration/`: recuperação e comportamento com RabbitMQ real.
- `tests/fixtures/`: fixtures de compatibilidade wire com is-wire 1.2.1.
- `scripts/`: codegen e benchmarks; não são módulos da biblioteca.

Leia `README.md`, `COMPATIBILITY.md` e `MIGRATION.md` antes de mudar a API ou as
garantias de entrega. Preserve alterações locais preexistentes; consulte
`git status` e `git diff` antes de editar.

## Ambiente e verificações

Use um ambiente virtual. Instalação para desenvolvimento e tracing:

```sh
python -m pip install -e '.[dev,tracing,zipkin]'
pytest -m "not integration"
ruff check src tests scripts
```

Para integração, inicie um RabbitMQ usando a imagem fixada no `README.md`.
`WIRE_RABBITMQ_URI` substitui o endereço padrão
`amqp://guest:guest@localhost:5672`. Execute `pytest -m integration` para os
testes com broker ou `pytest` para toda a suíte. Os testes criam filas e bindings:
use um broker/vhost de desenvolvimento. Testes pulados por ausência do SDK ou
de `is_msgs` não validam essas integrações; informe essa limitação.
`pytest tests/integration/test_commtrace_udp.py` verifica um coletor UDP local,
sem depender de RabbitMQ; precisa de permissão para abrir sockets de loopback.

Adicione regressões para falhas de entrega, reconexão, contratos de filas e
propagação de contexto. Use mocks para injetar falhas determinísticas e um
broker real para verificar routing, prefetch e recuperação. Não afirme que a
integração passou quando só foram executados testes sem broker.

## Invariantes da implementação

- Cada `Channel` tem um único dono de I/O. `stop()` pode vir de outra thread;
  publish, consume, ack, reject e close pertencem ao dono da conexão.
- Nunca repita automaticamente uma publicação ambígua após uma falha.
  `basic_publish()` retornar não equivale a publisher confirms ou roteamento.
- Preserve o deadline de consumo entre mensagens inválidas, retries e backoff.
  Falhas permanentes de autenticação e certificado devem ser propagadas.
- `Subscription` usa auto-ack por padrão; RPC usa ack manual após publicar a
  resposta. Handlers RPC precisam ser idempotentes.
- Envelopes wire inválidos são ignorados; em ack manual, rejeite a entrega sem
  requeue usando seu canal original. Uma falha de rejeição exige cleanup da
  conexão. Não registre corpos, cabeçalhos ou o texto da exceção de conversão.
- Filas anônimas são exclusivas e ganham outro nome após reconexão. Filas
  nomeadas são compartilhadas e mantêm nome e bindings ao fechar um consumidor.
- `unsubscribe()` em fila nomeada exige `shared_queue=True`, pois remove um
  binding de todas as réplicas. A operação exige coordenação entre processos;
  `close()` é a operação para encerrar apenas o consumidor local.
- Stream usa canal AMQP dedicado, ack manual, prefetch 1, TTL de dois segundos
  e um frame pendente por grupo. Não transfira delivery tags para outro canal.
- `SyncedSubscription` usa uma fila privada com auto-ack em um `Channel`
  dedicado. Separe a janela monotônica de coleta, a diferença entre timestamps
  de origem e o filtro opcional de idade, que exige relógio local sincronizado.
- O callback de stream pode continuar vivo depois do período de encerramento.
  Polling durante callback exige que seu I/O use outra conexão.
- Preserve os fixtures wire, os códigos de status e o suporte a B3 de 64/128 bits,
  inclusive `sampled=false`. Spans aninhados devem herdar o contexto ativo e
  restaurar o contexto anterior ao terminar, também sem o SDK opcional.
- Commtrace é adicional e desativado por padrão. Preserve as chaves do protocolo
  JSON/UDP e os timestamps em microssegundos representados como strings. Reuse
  o socket, não repita datagramas e não interrompa o AMQP por falhas UDP/DNS.
  O cliente pertence ao chamador e não deve ser fechado por `Channel.close()`.

## Geração e publicação

`wire_pb2.py` é gerado: altere `wire.proto` e execute
`python scripts/generate_wire.py` com o extra `codegen`. Não edite o módulo
gerado manualmente. Evite reformatar arquivos fora do escopo da tarefa.

Atualize `CHANGELOG.md` em `Unreleased` e a documentação quando mudar comportamento.
`AsyncTransport` e OpenCensus foram removidos na 2.0; use `ZipkinTracing`, cujo
provider compartilhado usa `BatchSpanProcessor`. Não reintroduza dependências
legadas para emular esse símbolo.

Artefatos em `dist/` são gerados e podem estar desatualizados; valide o código em
`src/`. Para conferir empacotamento, gere em diretório temporário com
`python -m build --outdir /tmp/is-wire-sea-dist` e rode
`twine check --strict /tmp/is-wire-sea-dist/*`. Confira também instalação do
wheel fora do checkout. A CI testa Python, Protobuf, brokers, schemas e codegen.
`MANIFEST.in` inclui testes, fixtures, scripts e documentação no sdist;
confira esses arquivos ao mudar o empacotamento.

Publicação segue `PUBLISHING.md`: a versão e a tag devem coincidir. Uma tag
`v*.*.*` enviada ao remoto aciona publicação no PyPI. Não reutilize uma versão
já publicada; mudanças locais ou um wheel existente não comprovam publicação.
