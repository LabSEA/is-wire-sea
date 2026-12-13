# Registro de alterações

## Unreleased

## 3.2.0 — 2026-12-13

- Permite configurar schemas Protobuf por tópico no `SyncedSubscription` e
  sincronizar tipos diferentes por `header.stamp`.
- Aceita por padrão timestamps válidos de qualquer fonte em `Image`.
  Use `require_camera_timestamp=True` para exigir timestamps de captura,
  como fazia o leitor padrão da 3.1.
- Adiciona `consume_batch()` com mensagens e timestamps por tópico, tópicos
  ausentes e desvio do lote. `consume()` e `consume_batch()` aceitam
  `require_all=True` para exigir um lote completo.
- Adiciona `SyncedBatch.to_images()` para montar `Images` preservando os
  metadados individuais. O extra `sync` passa a exigir `is-msgs-sea>=1.4.0`.

## 3.1.0 — 2026-12-10

- Adiciona `SyncedSubscription` para reunir os frames mais recentes de tópicos
  exatos em lotes por timestamp, com entregas parciais e filtro opcional de idade.
  `low_latency=True` devolve o primeiro lote completo dentro da tolerância.
  O extra `sync` habilita o leitor padrão de `Image.header.stamp`.
- Libera buffers de subscriptions junto com conexões descartadas, impedindo que
  um stream entregue frames e delivery tags do transporte anterior.
- Coleta o transporte após falhas ambíguas de publicação, propagando o erro sem
  repetir a mensagem; novas publicações falham até a recuperação pelo consumo.
- Reutiliza um provider por TracingInterceptor, adiciona shutdown idempotente
  para recursos próprios e restaura o contexto mesmo se a injeção B3 falhar.
- Revalida deadlines RPC após interceptors e rejeita timestamps AMQP recebidos
  fora do range uint64, incluindo valores não finitos.
- Testa o exportador Zipkin real com coletor HTTP local e instala o extra zipkin
  na matriz principal da CI.

## 3.0.0 — 2026-10-28

- **Mudança incompatível de API:** `unsubscribe()` em filas nomeadas exige
  `shared_queue=True`; chamadas sem essa opção lançam `RuntimeError` antes de
  remover o binding compartilhado. Use `close()` para encerrar só uma réplica.
- Adiciona `CommTraceClient` opcional para relatórios JSON/UDP compatíveis com o
  is-person-detector, com timestamps em microssegundos e contexto B3 preservado.
  Oferece envio manual e registro automático com `Channel(commtrace=...)`, sem
  alterar o tracing padrão; falhas UDP/DNS não interrompem o consumo AMQP.
- Rejeita envelopes AMQP inválidos sem requeue e continua o consumo de RPC,
  pub/sub e stream, preservando o deadline e evitando conteúdo sensível nos logs.
- Sincroniza os tópicos das assinaturas da mesma conexão após remover um binding
  compartilhado; documenta a coordenação entre réplicas de outros processos.
- Preserva o contexto ativo de spans aninhados e manuais, com e sem o SDK,
  restaurando o contexto anterior após encerramento ou exceção.
- Adiciona orientações em AGENTS.md e detalha a migração do AsyncTransport,
  das métricas e das demais APIs do upstream.
- Corrige budgets de reconexão, jitter, heartbeats durante consumo, cleanup após
  falha parcial e encerramento com timeout; não repete publicações ambíguas.
- Adiciona close/context manager para subscriptions e impede callbacks abandonados
  de se acumularem em chamadas repetidas a StreamSubscription.run.
- Adiciona polling opcional durante callbacks, validação de ranges wire, UTF-8
  para JSON e erros de schema específicos, preservando os fixtures existentes.
- Valida contexto B3, preserva sampling sem SDK e obtém a versão de instrumentation
  dos metadados do pacote. Adiciona typing público inicial e py.typed.
- Amplia testes de falha e smoke tests de wheels; corrige geração de wire.proto.
- Inclui testes, fixtures, scripts e documentação de migração no pacote-fonte.

## 2.0.2

- Recria filas anônimas exclusivas com um nome novo após perda de conexão, evitando
  `RESOURCE_LOCKED` enquanto o RabbitMQ ainda libera a conexão anterior.
- Preserva o identificador lógico da subscription e mantém estáveis os nomes das filas
  explícitas e de streaming durante a reconexão.

## 2.0.1

- Preserva a decisão B3 `sampled=false` ao propagar spans OpenTelemetry, impedindo que serviços
  filhos exportem traces órfãos que o serviço pai decidiu não amostrar.

## 2.0.0

- Adiciona um provider compartilhado e agrupado OpenTelemetry-to-Zipkin JSON v2, com amostragem
  baseada no contexto pai e atributos de recurso do serviço.
- Permite que interceptors de tracing RPC e facades leves de tracer compartilhem um provider.
- Remove o adaptador de exportação OpenCensus, o extra `legacy-tracing` e `AsyncTransport`.

## 1.3.1

- Atualiza o repositório do projeto e os metadados de contato do LabSEA.
- Registra a assistência do OpenAI Codex na modernização, revisão de compatibilidade, testes e
  empacotamento no PyPI.

## 1.3.0

- Publica a distribuição como `is-wire-sea`, preservando os imports `is_wire`.
- Oferece suporte a Python 3.10 a 3.14 e às versões atuais do Protobuf.
- Oferece suporte à semântica de filas do RabbitMQ 4.3.
- Adiciona assinaturas agrupadas do quadro mais recente e publicação transitória.
- Adiciona TLS, heartbeats, prefetch limitado, reconexão e encerramento limpo.
- Substitui os componentes internos OpenCensus por OpenTelemetry e preserva a propagação B3.
- Corrige confirmações RPC, métricas e estado de interceptors por chamada.

## 1.2.1

- Última versão upstream de `is-wire` usada como baseline de compatibilidade.
