# Migração do is-wire-sea

## Atualizando da versão 3.1 para a 3.2

`SyncedSubscription` aceita `Image.header.stamp` válido de qualquer fonte por
padrão, incluindo o timestamp de recebimento no gateway. Aplicações que exigem
o timestamp de captura da câmera devem passar `require_camera_timestamp=True`
ao criar a assinatura. O extra `sync` instala `is-msgs-sea>=1.4.0`.

## Atualizando da série 2.x para a 3.0

A versão 3.0 torna explícita a remoção de bindings de filas compartilhadas.
Substitua `subscription.unsubscribe(topic)` por
`subscription.unsubscribe(topic, shared_queue=True)` somente quando todas as
réplicas devem deixar de receber o tópico e houver coordenação entre processos.
Para encerrar apenas o consumidor local, use `subscription.close()`. Filas
anônimas continuam aceitando `unsubscribe(topic)` sem opções adicionais.

O formato wire, os imports `is_wire`, os schemas e os nomes das métricas
permanecem compatíveis com a série 2.x. `CommTraceClient` é adicional e
desativado por padrão; consulte o README para ativar seu envio JSON/UDP.
Envelopes AMQP inválidos passam a ser rejeitados sem requeue em entregas
manuais, e o consumo continua até receber uma mensagem válida ou expirar o prazo.

As seções abaixo também documentam as mudanças históricas necessárias para
aplicações que ainda usam o `is-wire` original ou a série 1.x.

## Pacote Python

Substitua `is-wire` por `is-wire-sea` nos manifestos de dependências. Não altere os imports da
aplicação: o pacote continua sendo importado como `is_wire`. Atualize o runtime para Python 3.10
ou superior.

A compatibilidade com OpenCensus e `AsyncTransport` foi removida na 2.0. As aplicações devem usar
OpenTelemetry por meio de `is-wire-sea[tracing]` ou a integração Zipkin agrupada por meio de
`is-wire-sea[zipkin]`.

## AsyncTransport e tracing

No [upstream consultado](https://github.com/labviros/is-wire-py/tree/d83d8d7cb3904eaa2de240c47d5eaca467c81845),
`AsyncTransport` era apenas uma
[reexportação do OpenCensus](https://github.com/labviros/is-wire-py/blob/d83d8d7cb3904eaa2de240c47d5eaca467c81845/src/is_wire/core/__init__.py).
Ele enviava spans do exportador Zipkin em segundo plano. A remoção foi registrada
na versão 2.0, junto com o adaptador OpenCensus e o extra `legacy-tracing`.

Na implementação atual, `ZipkinTracing` cria um provider OpenTelemetry
compartilhado com `BatchSpanProcessor`, que agrupa e exporta spans em segundo
plano. Crie uma instância por processo e compartilhe-a entre os tracers e o
interceptor. O construtor genérico `Tracer(exporter=...)` usa
`SimpleSpanProcessor`; para exportação agrupada ao Zipkin, use a integração
abaixo.

O modo `TracingInterceptor(exporter=...)` mantém um provider próprio durante
a vida do interceptor. Encerre-o com `interceptor.shutdown()` após parar as
chamadas. O modo `tracing=...` usa o provider compartilhado do chamador e não
assume seu encerramento.

```python
from is_wire.core import ZipkinTracing
from is_wire.rpc import TracingInterceptor

with ZipkinTracing(
    service_name="camera-gateway",
    endpoint="http://zipkin:9411/api/v2/spans",
    sample_ratio=0.1,
) as tracing:
    tracer = tracing.tracer()
    provider.add_interceptor(TracingInterceptor(tracing=tracing))
    # Execute o serviço aqui, durante a vida do provider de tracing.
    provider.run()
```

Instale o extra `zipkin` antes de executar esse exemplo. `provider` representa o
`ServiceProvider` configurado pela aplicação. O encerramento do context manager
libera o provider de tracing. Exportadores e objetos `SpanContext` do OpenCensus
precisam ser substituídos; receber um trace B3 antigo continua suportado.

## Outras diferenças em relação ao upstream

Esta comparação usa o commit `d83d8d7` do upstream; os fixtures wire deste
repositório têm como baseline a versão `is-wire` 1.2.1.

| Componente anterior | Situação em is-wire-sea |
| --- | --- |
| Distribuição `is-wire` | Substituída por `is-wire-sea`; imports `is_wire` preservados. |
| Python 2.7/3.5 na matriz de testes | Runtime mínimo Python 3.10; matriz atual 3.10–3.14. |
| `six` e `enum34` | Código de compatibilidade antigo removido; uso da biblioteca padrão. |
| AMQP 2.4.2 e Protobuf 3.6.0 fixados | py-amqp 5.x e Protobuf 5–7, conforme `pyproject.toml`. |
| OpenCensus e seu `ZipkinExporter` | Substituídos por OpenTelemetry e extras `tracing`/`zipkin`. |
| Monkey patches para gerar traces de 64 bits | Removidos; novos traces de 128 bits e leitura de B3 de 64/128 bits. |
| Objetos internos OpenCensus em `Tracer.tracer` e spans | Fachada de compatibilidade; APIs específicas do OpenCensus exigem adaptação. |
| `rpc_duration_total` | Substituída pelo histograma `is_wire_rpc_duration_seconds`. |
| `rpc_count_total` | Substituída por `is_wire_rpc_requests_total`; atualize dashboards e alertas. |
| Filas transitórias não exclusivas para todas as assinaturas | Anônimas exclusivas; nomeadas duráveis compartilhadas com expiração. |
| RPC com auto-ack | Ack manual e prefetch limitado; possibilidade de reentrega. |
| Buffer interno `Channel.amqp_message` | Substituído por buffers por assinatura; use `consume()`. |
| `setup.py`, Travis CI, AppVeyor e Flake8 | Configuração em `pyproject.toml`, GitHub Actions e Ruff. |

As APIs centrais de pub/sub, mensagens, request/reply, status, JSON/Protobuf e
interceptors continuam disponíveis. O formato binário e as propriedades AMQP
existentes são cobertos por fixtures. `Channel` continua síncrono; a exportação
de traces em segundo plano não implica uma API AMQP baseada em `asyncio`.

## Filas

Assinaturas anônimas agora declaram filas transitórias exclusivas. Assinaturas nomeadas e
serviços RPC declaram filas duráveis compartilhadas, com expiração após cinco minutos sem uso.
Se ainda existir uma fila nomeada com as propriedades não duráveis antigas, pare seus
consumidores e exclua essa fila antes de iniciar a 2.0; o RabbitMQ rejeita a redeclaração com
propriedades diferentes.

Mantenha `Subscription` para configurações/eventos em que todo assinante precisa de uma cópia.
Altere consumidores de imagens em tempo real para `StreamSubscription` e atribua um grupo
estável por etapa de processamento. Todas as réplicas de uma etapa devem usar exatamente o
mesmo grupo.

Bindings pertencem à fila, portanto `unsubscribe(topic)` em fila nomeada agora
exige `shared_queue=True`. Essa opção declara a intenção de remover o binding
de todas as réplicas e atualiza os registros das assinaturas na mesma conexão.
Processos em outras conexões precisam coordenar também sua configuração e
restauração após reconexão. Para parar apenas uma réplica, use `close()`; para
uma etapa com outro conjunto de tópicos, use outro grupo/fila.

## Broker

Valide primeiro a 2.0 contra a implantação existente do RabbitMQ. Um diretório de dados do
RabbitMQ 3.7.6 não pode ser atualizado diretamente para a 4.3. Crie um cluster 4.3 novo e
fixado, reproduza usuários/vhosts, permissões, políticas e exchanges, e migre as aplicações
gradualmente. Não habilite `transient_nonexcl_queues` como configuração permanente.

## Verificações operacionais

- Use canais/conexões separados para tráfego de imagens em alto volume e RPC.
- Confirme que publicadores de imagens enviam bytes JPEG, WebP ou PNG, e não arrays brutos ou
  base64.
- Verifique se cada etapa replicada compartilha um grupo de streaming.
- Monitore bytes publicados/recebidos, idade dos quadros, erros de callback, status RPC e
  reconexões.
- Trate handlers RPC como idempotentes, pois requisições não confirmadas podem ser reentregues.
