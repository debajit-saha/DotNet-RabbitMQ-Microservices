# .NET RabbitMQ Microservices

A hands-on .NET 10 solution demonstrating asynchronous communication between microservices using RabbitMQ. The repository includes an order publisher, inventory and notification consumers, shared RabbitMQ connection infrastructure, a Docker-based three-node RabbitMQ cluster, and Prometheus/Grafana monitoring configuration.

> **Learning project:** This repository is intended for experimentation and learning. Review security, persistence, retry, observability, and deployment settings before using any part of it in production.

## Solution structure

```text
RabbitMQ.ECommerce.slnx
├── OrderService.API/                 # Order API and RabbitMQ publisher
├── InventoryService.API/             # Inventory consumers and SQL Server idempotency demo
├── NotificationService.API/          # Notification consumers
├── RabbitMQ.Infrastructure/           # Shared RabbitMQ connection/configuration
└── RabbitMQ.Cluster/
    ├── docker-compose.yml             # Three-node RabbitMQ cluster
    ├── docker-compose.monitoring.yml  # Prometheus and Grafana
    └── monitoring/prometheus/
        └── prometheus.yml             # Prometheus scrape targets
```

## Technology stack

- .NET 10 / ASP.NET Core Web API
- C# and RabbitMQ.Client 7.x
- RabbitMQ 4 with Management UI
- Docker Compose
- SQL Server with Entity Framework Core (idempotency demonstration)
- Prometheus and Grafana

## Messaging concepts demonstrated

- Direct, fanout, and topic exchanges
- Durable queues and persistent messages
- Message identifiers and correlation identifiers
- Publisher confirms and serialized publishing through a channel
- Manual consumer acknowledgements and prefetch/QoS
- Retry queues with TTL and dead-letter exchanges/queues
- Idempotent message processing with SQL Server
- Quorum queues and a three-node RabbitMQ cluster
- Cluster node failure, leader election, and quorum recovery
- Prometheus metrics collection and Grafana dashboards

Some concepts are implemented as separate demonstrations. Check the relevant consumer/publisher code before assuming every exchange or queue participates in one end-to-end workflow.

## Prerequisites

- Windows, macOS, or Linux
- .NET 10 SDK
- Docker Desktop with Docker Compose (or Docker Engine and Compose)
- Visual Studio 2022 with .NET 10 support, VS Code, or another .NET-compatible editor

Verify the installations:

```bash
dotnet --info
docker --version
docker compose version
```

## 1. Start the RabbitMQ cluster

From the repository root, run:

```bash
docker compose --env-file .env -f RabbitMQ.Cluster/docker-compose.yml up -d
```

The cluster Compose file defines three RabbitMQ nodes with persistent Docker volumes. Copy `.env.example` to `.env` in the repository root and set your local RabbitMQ username, password, and shared Erlang cookie before starting the cluster. Docker Compose reads these values from `.env`; `.env` is excluded from Git.

### RabbitMQ endpoints

| Node | AMQP | Management UI |
|---|---:|---:|
| rabbit1 | `localhost:5672` | http://localhost:15672 |
| rabbit2 | `localhost:5673` | http://localhost:15673 |
| rabbit3 | `localhost:5674` | http://localhost:15674 |

Do not publish real credentials or Erlang cookies to source control. The .NET services automatically load `.env` from the repository root on startup (when those variables are not already set in the process environment), and you can still override them with `.NET` User Secrets or shell environment variables.

Check the cluster:

```bash
docker exec rabbit1 rabbitmqctl cluster_status
```

Enable Prometheus metrics on each node:

```bash
docker exec rabbit1 rabbitmq-plugins enable rabbitmq_prometheus
docker exec rabbit2 rabbitmq-plugins enable rabbitmq_prometheus
docker exec rabbit3 rabbitmq-plugins enable rabbitmq_prometheus
```

The metrics endpoint is available inside the Docker network at port `15692` on each node.

## 2. Start Prometheus and Grafana

Start the monitoring stack:

```bash
docker compose -f RabbitMQ.Cluster/docker-compose.monitoring.yml up -d
```

Open:

- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000

In Grafana, add a Prometheus data source with this server URL:

```text
http://prometheus:9090
```

This hostname works because Grafana and Prometheus share the Docker network. Prometheus scrapes the three RabbitMQ metrics endpoints defined in `RabbitMQ.Cluster/monitoring/prometheus/prometheus.yml`.

## 3. Configure the .NET services

The shared connection provider and `InventoryService.API` read these configuration keys (loaded automatically from `.env` at the repository root on startup, or overridden via User Secrets / shell environment variables):

```text
RabbitMQ:HostName
RabbitMQ:Port
RabbitMQ:UserName
RabbitMQ:Password
RabbitMQ:VirtualHost
ConnectionStrings:InventoryDb
```

Ensure a SQL Server instance matching `ConnectionStrings__InventoryDb` in `.env` is running before starting `InventoryService.API` (for example, a local SQL Server / LocalDB instance or a SQL Server Docker container). On startup, `InventoryService.API` automatically creates the `InventoryIdempotencyDb` database and `ProcessedMessages` table if they do not exist.

You can also override any key per terminal session with PowerShell environment variables:

```powershell
$env:RabbitMQ__HostName = "localhost"
$env:RabbitMQ__Port = "5672"
$env:RabbitMQ__UserName = "<your-user>"
$env:RabbitMQ__Password = "<your-password>"
$env:RabbitMQ__VirtualHost = "/"
$env:ConnectionStrings__InventoryDb = "Server=localhost,1434;Database=InventoryIdempotencyDb;User Id=sa;Password=<your-password>;Encrypt=True;TrustServerCertificate=True;"
```

Use the appropriate host port if connecting to `rabbit2` or `rabbit3`.

## 4. Build and run the services

From the repository root:

```bash
dotnet restore RabbitMQ.ECommerce.slnx
dotnet build RabbitMQ.ECommerce.slnx
```

Run each API in a separate terminal:

```bash
dotnet run --project OrderService.API
```

```bash
dotnet run --project InventoryService.API
```

```bash
dotnet run --project NotificationService.API
```

The Inventory and Notification services register their RabbitMQ consumers as hosted background services. Start the consumers before publishing test orders if you want to observe messages being processed immediately.

## 5. Try the order endpoints

The Order API exposes these routes:

| Method | Route | Exchange pattern |
|---|---|---|
| POST | `/api/orders/direct` | Direct |
| POST | `/api/orders/fanout` | Fanout |
| POST | `/api/orders/topic` | Topic |

Example request body:

```json
{
  "customerName": "Alex",
  "productName": "Keyboard",
  "quantity": 2,
  "totalAmount": 150.00
}
```

Use the Order API's Swagger UI in the Development environment, or send a POST request to the route. The exact local HTTPS/HTTP URL depends on the launch profile selected by your environment.

## 6. Stop the containers

Stop the monitoring stack:

```bash
docker compose -f RabbitMQ.Cluster/docker-compose.monitoring.yml down
```

Stop the RabbitMQ cluster:

```bash
docker compose -f RabbitMQ.Cluster/docker-compose.yml down
```

These commands retain named volumes. To remove persistent RabbitMQ, Prometheus, and Grafana data as well, use `down -v` only when you intentionally want to delete that data.

## Important repository hygiene

Before pushing this project to a public repository:

1. Add a root `.gitignore` covering `.vs/`, `bin/`, `obj/`, `*.user`, local database files, and environment files.
2. Remove generated build output and IDE state from Git tracking.
3. Replace development passwords, the Erlang cookie, and any other secrets with environment variables or local-only configuration.
4. Do not commit `.env`, Prometheus data, or Grafana data.
5. Verify that no real credentials or personal machine paths remain in tracked files.

## License

No license is currently specified. Add a `LICENSE` file if you intend to define reuse and distribution permissions.
