# vms-scheduler

O Scheduler executa jobs periódicos do VMS para gravação, conversão, retenção e saúde dos dispositivos. Também analisa a distribuição de leases dos Engines. Os contratos gRPC são publicados em [vms-proto-go v0.3.0](https://github.com/macielcr7/vms-proto-go/tree/v0.3.0).

## Dependências

- [vms-database v0.3.0](https://github.com/macielcr7/vms-database/tree/v0.3.0), com MySQL e migrations aplicadas.
- Um Engine que verifica o estado persistido antes de iniciar a mídia e respeita o fim absoluto da janela agendada.
- RabbitMQ acessível pelo Scheduler e pelo consumidor de conversão, como [vms-convert](https://github.com/macielcr7/vms-convert).
- O mesmo armazenamento de mídia usado pelo Engine e pelo Convert, localmente compartilhado ou em object storage compatível com S3.

Os endereços gRPC e do broker devem ser alcançáveis **de dentro do container**. `localhost` no container aponta para ele próprio. Use DNS ou IP de rede apropriado; no Docker Desktop, `host.docker.internal` pode ser usado para serviços publicados em uma interface alcançável do host. O Compose deste repositório inicia apenas o Scheduler; as demais dependências devem existir antes da execução.

## Execução com Docker Compose

Requer Docker com Compose. Copie `.env.example` para `.env` e informe `DATABASE_GRPC_ADDR`, `ENGINE_GRPC_ADDR` e `RABBITMQ_URL`; a URL do broker deve conter as credenciais provisionadas para o seu ambiente. Ajuste `MEDIA_HOST_PATH` para o mesmo diretório compartilhado com os serviços de mídia. A imagem executa como usuário não privilegiado, UID/GID `65532`; esse usuário precisa conseguir ler e apagar os arquivos e escrever no diretório de mídia.

```sh
cp .env.example .env
# Edite .env e prepare o diretório compartilhado de mídia.
docker compose up --build -d
curl --fail http://127.0.0.1:8091/readyz
```

`/healthz` indica que o processo está ativo. `/readyz` verifica disponibilidade das dependências configuradas e do diretório local; `/metrics` expõe métricas Prometheus. O HTTP é publicado em loopback, na porta escolhida por `SCHEDULER_HTTP_HOST_PORT`. Consulte [ENVIRONMENT.md](ENVIRONMENT.md) para as variáveis, inclusive opções de S3, coordenação e tracing.

Para compilar diretamente, use Go 1.25 ou superior e exporte as variáveis necessárias no ambiente:

```sh
go build -o vms-scheduler ./cmd/vms-scheduler
./vms-scheduler
```

`RABBITMQ_URL` é obrigatória e o processo não inicia se ela estiver vazia. Ajuste `MEDIA_BASE_PATH` para o diretório compartilhado ao executar fora do container.

## Funcionamento dos jobs

- **Gravação agendada**. O Database mantém a posse da ocorrência e associa o ID da gravação antes de `StartRecord`. O Engine recebe o tempo restante e o fim absoluto da janela. O Database conclui a ocorrência e avança o cursor na mesma transação.
- **Gravação por período**. A topologia RabbitMQ usa `vms.jobs.delay` e `vms.jobs.release`. O job de recuperação retoma pedidos vencidos ou com posse expirada pelo ID, mesmo quando a notificação de liberação se perde.
- **Reconciliação de conversão**. O job verifica o storage, atualiza o estado no Database e publica no exchange `vms.convert`. Pode reencaminhar conversões cuja posse expirou, invalidando a geração anterior.
- **Retenção**. Com `recording.auto_cleanup` habilitado, o Scheduler reserva o item, remove seus objetos e então o elimina do Database. A política padrão usa `recording.retention_days`, salvo retenção específica. O cleanup em S3 também exige `SCHEDULER_OBJECT_STORAGE_CLEANUP_ENABLED=true`.

Os intervalos têm defaults configuráveis, como `SCHEDULER_DUE_SCAN_SCHEDULE=@every 30s` e `SCHEDULER_RECONCILE_SCHEDULE=@every 5m`. O cron de retenção usa seis campos, incluindo segundos. Em `SCHEDULER_COORDINATION_MODE=standalone`, execute uma única réplica. Os modos Kubernetes coordenam múltiplas réplicas por lease e exigem as permissões de cluster correspondentes.

## Atualização

1. Drene as instâncias antigas do Scheduler e preserve as mensagens pendentes no RabbitMQ.
2. Aplique as migrations do Database até `000075` e inicie o Database e o Engine compatíveis.
3. Inicie o Scheduler atualizado. Em rollback, reconcilie ocorrências, pedidos por período e reservas de retenção pendentes antes de voltar ao binário antigo.

## Verificação

```sh
go test ./...
go test -race ./...
go vet ./...
bash scripts/smoke.sh
```

O smoke requer Bash, Docker Compose e acesso às imagens e ao repositório público do Database. Ele cria uma stack isolada com MySQL, migrations e Database `v0.3.0`, RabbitMQ e um Engine gRPC simulado. Confere a criação da gravação e a chamada ao Engine, a mensagem de reconciliação no broker e o estado no banco, além da remoção de um registro e seus arquivos expirados. Use `VMS_DATABASE_BUILD_CONTEXT` para testar um checkout do Database antes da publicação.
