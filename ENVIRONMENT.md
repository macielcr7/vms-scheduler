# Environment: `vms-scheduler`

Este documento descreve as variáveis de ambiente do `vms-scheduler` com base no loader real em `internal/config/config.go`, na descoberta Kubernetes e no coordinator de leases.

## Configuração no Compose

Copie `.env.example` para `.env` e informe os endereços gRPC e `RABBITMQ_URL`. O Compose lê esse arquivo e publica o HTTP apenas em loopback. `MEDIA_HOST_PATH` define o diretório compartilhado com o Engine e o Convert; dentro do container o caminho é fixado em `/data/media`. Para execução direta, exporte as variáveis no ambiente.

## Regras rápidas

- `RABBITMQ_URL` é obrigatória; o processo encerra se estiver vazia. Os endereços gRPC e o backend de mídia também precisam apontar para dependências alcançáveis e configuradas para o mesmo ambiente.
- `KUBECONFIG` só é necessário fora do cluster quando o roteamento `kubernetes` ou a coordenação por lease estiverem ativos.
- Quando `OTEL_ENABLED=true`, a SDK Go também passa a respeitar `OTEL_EXPORTER_OTLP_*`.

## Core Runtime

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `PORT` | Opcional | `8091` | Porta HTTP de `healthz`, `readyz` e `metrics`. |
| `LOG_LEVEL` | Opcional | `info` | Nível de log do scheduler. |
| `OTEL_ENABLED` | Opcional | `false` | Liga tracing OpenTelemetry. |
| `POD_NAME` | Opcional | vazio | Identidade preferencial da réplica para coordenação Kubernetes. |
| `POD_NAMESPACE` | Opcional | `default` | Namespace atual do pod/réplica. |
| `DATABASE_GRPC_ADDR` | Obrigatória lógica | `vms-database:50051` | Endereço gRPC do `vms-database`. |
| `DATABASE_GRPC_DIAL_TIMEOUT` | Opcional | `5s` | Timeout de conexão com o banco via gRPC. |
| `ENGINE_GRPC_ADDR` | Obrigatória lógica | `vms-engine:50052` | Endereço base do `vms-engine` no modo `single`. |
| `ENGINE_GRPC_DIAL_TIMEOUT` | Opcional | `5s` | Timeout de conexão com o engine. |
| `ENGINE_GRPC_IDLE_TTL` | Opcional | `2m` | Inatividade após a última RPC. O pool preserva conexões em uso ou com leases válidos no Database. |

## Engine Routing

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `ENGINE_ROUTING_MODE` | Opcional | `single` | Modo de roteamento: `single` ou `kubernetes`. |
| `ENGINE_ROUTING_HASH_VERSION` | Opcional | `fnv1a-v1` | Hash de seleção do candidato inicial. Use a mesma versão (`fnv1a-v1` ou `sha256-v2`) no Gateway e no Scheduler. |
| `ENGINE_DRAINING_ENGINE_IDS` | Opcional | vazio | Lista CSV de engines drenadas para novas gravações. |
| `ENGINE_DRAINING_POD_NAMES` | Opcional | vazio | Lista CSV de pods drenados para novas gravações. |
| `ENGINE_DRAINING_CONFIG_CACHE_SECONDS` | Opcional | `30s` | TTL do cache do overlay dinâmico de drain. |
| `ENGINE_HEADLESS_SERVICE` | Opcional | `vms-engine-headless` | Service headless usado na descoberta Kubernetes. |
| `ENGINE_NAMESPACE` | Opcional | `POD_NAMESPACE` ou `default` | Namespace das réplicas do engine. |
| `ENGINE_DISCOVERY_RESYNC_SECONDS` | Opcional | `1800s` | Frequência de resync da descoberta Kubernetes. |
| `ENGINE_ROUTING_RETRY_MAX` | Opcional | `1` | Quantidade máxima de tentativas após conflito de ownership. |

## Coordination And Jobs

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `SCHEDULER_COORDINATION_MODE` | Opcional | `standalone` | Modo de coordenação: `standalone`, `kubernetes-lease` ou `kubernetes-job-leases`. |
| `SCHEDULER_LEASE_NAME` | Opcional | `vms-scheduler-jobs` | Nome base do Lease Kubernetes usado na eleição. |
| `SCHEDULER_LEASE_DURATION` | Opcional | `15s` | Duração do lease. |
| `SCHEDULER_LEASE_RENEW_DEADLINE` | Opcional | `10s` | Prazo máximo para renew do lease. |
| `SCHEDULER_LEASE_RETRY_PERIOD` | Opcional | `2s` | Intervalo entre novas tentativas de renew/aquisição. |
| `DEPS_TIMEOUT` | Opcional | `250ms` | Timeout das checagens de dependência para `readyz`. |
| `SHUTDOWN_TIMEOUT` | Opcional | `10s` | Janela de shutdown gracioso. |
| `JOB_TIMEOUT` | Opcional | `30s` | Prazo total de cada execução cron. |
| `SCHEDULER_JOB_ITEM_TIMEOUT` | Opcional | `10s` | Prazo de cada item de agenda, pedido por período, conversão ou retenção, limitado pelo prazo do job. |
| `SCHEDULER_DUE_SCAN_SCHEDULE` | Opcional | `@every 30s` | Cron/intervalo do job de schedules devidos. |
| `SCHEDULER_DEVICE_HEALTH_SNAPSHOT_SCHEDULE` | Opcional | `@every 5m` | Cron/intervalo da captura periódica de snapshots técnicos de DVRs e câmeras. |
| `SCHEDULER_RECONCILE_SCHEDULE` | Opcional | `@every 5m` | Cron/intervalo do job de reconcile de conversão. |
| `SCHEDULER_PERIOD_RECORDING_ENABLED` | Opcional | `true` | Habilita publicação, consumo de release e recuperação de pedidos por período. |
| `SCHEDULER_PERIOD_RECORDING_SCHEDULE` | Opcional | `@every 30s` | Intervalo dos jobs independentes de publicação e recuperação. |
| `SCHEDULER_CLEANUP_SCHEDULE` | Opcional | `0 0 2 * * *` | Cron do cleanup/retention. |
| `SCHEDULER_REBALANCE_ANALYSIS_SCHEDULE` | Opcional | `@every 2m` | Cron/intervalo da análise de skew entre engines. |
| `SCHEDULER_JOB_BATCH_LIMIT` | Opcional | `100` | Limite de itens por página, com teto de 1.000. Conversão e retenção limitam cada página a 500 itens. |
| `SCHEDULER_REBALANCE_MIN_ACTIVE_LEASES` | Opcional | `8` | Mínimo de leases ativos para sugerir rebalance. |
| `SCHEDULER_REBALANCE_MIN_SKEW` | Opcional | `3` | Diferença mínima entre engines para gerar recomendação. |

O Database controla a posse de ocorrências agendadas em 45 segundos. Para pedidos por período, a posse padrão é de 120 segundos e pode ser estendida para cobrir o prazo de execução e a margem de finalização.

## Messaging And Storage

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `RABBITMQ_URL` | Obrigatória | sem default | URL do broker para jobs de conversão e gravação por período. |
| `RABBITMQ_RECONNECT_DELAY` | Opcional | `2s` | Backoff entre tentativas de reconectar ao RabbitMQ. |
| `RABBITMQ_DIAL_TIMEOUT` | Opcional | `5s` | Prazo de conexão e handshake AMQP. |
| `RABBITMQ_WRITE_TIMEOUT` | Opcional | `5s` | Limite de escrita no transporte AMQP. |
| `RABBITMQ_PUBLISH_TIMEOUT` | Opcional | `5s` | Prazo total da publicação, incluindo espera e confirmação. |
| `RABBITMQ_HEARTBEAT` | Opcional | `10s` | Intervalo de heartbeat, entre 1 e 60 segundos. |
| `RABBITMQ_DELIVERY_TIMEOUT` | Opcional | `30s` | Orçamento de entrega e confirmação para pedidos por período. |
| `RABBITMQ_RETRY_DELAY` | Opcional | `1s` | Espera inicial entre tentativas de uma entrega. |
| `RABBITMQ_MAX_DELIVERY_ATTEMPTS` | Opcional | `3` | Tentativas de processamento por entrega, com teto de 10. |
| `MEDIA_STORAGE_DRIVER` | Opcional | `local` | Backend de mídia: `local` ou `s3`. |
| `MEDIA_BASE_PATH` | Obrigatória lógica | `/data/media` | Raiz local usada no cleanup quando o backend é `local`. |
| `MEDIA_BUCKET` | Condicional | vazio | Bucket remoto usado quando `MEDIA_STORAGE_DRIVER=s3`. |
| `MEDIA_PREFIX` | Opcional | vazio | Prefixo lógico dentro do bucket remoto. |
| `AWS_REGION` | Opcional | vazio | Região usada pelo cliente AWS/object storage. |
| `AWS_DEFAULT_REGION` | Opcional | vazio | Região fallback para libs/ferramentas AWS. |
| `AWS_S3_ENDPOINT` | Opcional | vazio | Endpoint de S3 compatível. |
| `AWS_S3_FORCE_PATH_STYLE` | Opcional | `false` | Força path-style para S3 compatível/MinIO. |
| `AWS_ACCESS_KEY_ID` | Opcional | vazio | Access key do storage remoto. |
| `AWS_SECRET_ACCESS_KEY` | Opcional | vazio | Secret key do storage remoto. |
| `AWS_SESSION_TOKEN` | Opcional | vazio | Token temporário de sessão. |
| `SCHEDULER_OBJECT_STORAGE_CLEANUP_ENABLED` | Opcional | `false` | Liga hard delete remoto quando o backend de mídia é `s3`. |

## Kubernetes-Only Overrides

| Variável | Status | Default | Descrição |
| --- | --- | --- | --- |
| `KUBECONFIG` | Condicional | vazio | Kubeconfig usado fora do cluster para discovery e leases. |
| `CLUSTER_DOMAIN` | Opcional | `cluster.local` | Sufixo DNS do cluster para compor endereços de pod/service. |

## Notas operacionais

- No Compose, `SCHEDULER_HTTP_HOST_PORT` controla a porta publicada em `127.0.0.1`, e `MEDIA_HOST_PATH` controla o diretório montado no container. Mantenha `PORT=8091` para corresponder ao mapeamento publicado.
- Se você mudar para `MEDIA_STORAGE_DRIVER=s3`, ajuste também `vms-engine` e `vms-convert`.
- `ENGINE_ROUTING_MODE`, listas de drain e parâmetros de rebalance precisam refletir a mesma estratégia operacional usada no `vms-gateway`.

## Cobertura de gravações

No Compose, defina estas opções no arquivo local `.env`. A recuperação automática vem desativada. Ao atualizar, disponibilize primeiro o Database com o novo contrato.

| Variável | Uso | Padrão | Descrição |
| --- | --- | --- | --- |
| `SCHEDULER_RECORDING_COVERAGE_ENABLED` | Opcional | `true` | Registra o job de verificação de cobertura. Desabilite durante a atualização se o Database ainda não oferecer o RPC `ReconcileRecordingCoverage`. |
| `SCHEDULER_RECORDING_COVERAGE_SCHEDULE` | Opcional | `@every 1m` | Frequência da verificação, com uma chamada ao Database por execução e sem sobreposição. |
| `SCHEDULER_RECORDING_COVERAGE_GRACE_SECONDS` | Opcional | `120` | Carência em segundos após o fim previsto da gravação. O valor é limitado ao intervalo de 30 a 3.600 segundos. |
| `SCHEDULER_RECORDING_AUTO_RECOVERY_LIMIT` | Opcional | `0` | Teto global de recuperações automáticas simultâneas entre réplicas (1 a 16, no máximo uma por DVR). Inclui pedidos na fila, download e conversão. Com `0` o monitor não abre novos pedidos automáticos. Requer cobertura, gravação por período e conversão automática habilitadas. |
| `SCHEDULER_RECORDING_AUTO_RECOVERY_MAX_SECONDS` | Opcional | `900` | Duração máxima, em segundos, da lacuna elegível para recuperação automática. Com o limite maior que zero, configure um valor de 1 a 3.600. Janelas maiores ficam para avaliação manual. |
| `SCHEDULER_RECORDING_AUTO_RECOVERY_CAMERA_IDS` | Opcional | vazio | Lista CSV de IDs positivos de câmeras. Vazio permite todas as câmeras elegíveis. Informe até 256 IDs distintos para restringir a recuperação. |
