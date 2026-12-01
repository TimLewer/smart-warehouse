# Smart Warehouse

Основание — постановка ДЗ №6 и восемь сценариев проверки из запроса. Python 3.11, Kafka KRaft, Confluent Schema Registry, Cassandra с RF=3, Prometheus и Grafana.

## Контракты

- Один склад и одна входная партиция Kafka. Потребитель использует ручной синхронный commit и проверяет топологию. Ключ Kafka для событий — `warehouse`.
- Cassandra хранит журнал прогресса для партиции. LWT сохраняет план абсолютных изменений и защищает от конкурирующих потребителей при ребалансе. QUORUM logged batch применяет план и записывает маркер события. Повтор плана использует тот же CQL timestamp. Offset коммитится после записи или подтверждения DLQ.
- Остатки одной пары SKU и зоны имеют время последнего изменения. Создание и завершение заказа проверяют все затронутые позиции и состояние заказа. Временная невозможность доступа к инфраструктуре приводит к повтору, ошибки формата и правил склада — в DLQ.
- Версии Avro `WarehouseEvent` различаются ID схемы из Registry. V2 добавляет nullable `supplier_id` с default null. История сохраняет версию и поставщика.
- Внутренние сервисы доступны по именам Compose. Порты хоста — 8080 (consumer), 8081 (Registry), 9090 (Prometheus), 3000 (Grafana), 29092 (Kafka) на loopback. Экспортёр lag работает независимо от consumer.

## Срезы и зависимости

| Срез | Точные файлы | Зависит от | Проверка |
| --- | --- | --- | --- |
| Модель | `warehouse/domain.py`, `tests/test_domain.py` | постановка | `python3 -m unittest discover -s tests -p test_domain.py` |
| Avro | `warehouse/wire.py`, `schemas/warehouse-v1.avsc`, `schemas/warehouse-v2.avsc` | контракт | `python3 -m unittest discover -s tests -p test_wire.py` |
| Версии и ошибки транспорта | `tests/test_wire.py`, `.tasks/fixtures/warehouse_sample.json`, `warehouse/wms.py` | модель, Avro | `docker compose run --rm wms send --version 1 --file .tasks/fixtures/warehouse_sample.json` |
| Миграции и состояние | `warehouse/store.py`, `migrations/001_initial.cql`, `migrations/002_supplier.cql` | модель | `docker compose logs migrate` |
| Откат | `migrations/001_initial.down.cql`, `migrations/002_supplier.down.cql` | состояние | `docker compose logs migrate` |
| Прогресс | `warehouse/processing.py`, `tests/test_processing.py` | состояние | `python3 -m unittest discover -s tests -p test_processing.py` |
| Kafka и HTTP | `warehouse/consumer.py`, `warehouse/monitoring.py`, `requirements.txt` | Avro, состояние | `curl -fsS localhost:8080/health` |
| Подтверждение Kafka | `tests/test_consumer.py` | Kafka и HTTP | `python3 -m unittest discover -s tests -p test_consumer.py` |
| Контейнеры | `Dockerfile`, `docker-compose.yml`, `.dockerignore` | Kafka и HTTP, мониторинг | `docker compose config -q` и `docker compose up -d --build` |
| Локальные файлы | `.gitignore` | контейнеры | `git status --short` |
| Prometheus | `monitoring/prometheus.yml`, `monitoring/alerts.yml`, `monitoring/grafana/dashboard.json` | контракты метрик | `docker compose exec -T prometheus promtool check config /etc/prometheus/prometheus.yml` |
| Grafana | `monitoring/grafana/datasource.yml`, `monitoring/grafana/dashboards.yml` | Prometheus | `curl -fsS http://localhost:3000/api/health` |
| Защита | `scripts/e2e.py`, `README.md`, `.orca/PROJECT_DNA.md` | все срезы | `python3 scripts/e2e.py --all` |

Критерии приемки — все восемь сценариев из постановки, включая сквозную проверку restart/replay, подтверждённую доставку DLQ, остановку ноды Cassandra, lag при остановленном consumer и чтение записей с обеими версиями Avro. Для оценки изменений используется отдельная сессия ревью.
