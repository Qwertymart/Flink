
# Потоковый ETL-пайплайн с использованием Apache Flink и Kafka

Пайплайн автоматизирует процесс сбора данных из CSV-файлов, их трансляцию в очередь сообщений и потоковую трансформацию в аналитическую модель «Звезда».

## Цель проекта
Демонстрация навыков построения масштабируемых систем обработки данных (Stream Processing). Проект реализует сквозной путь данных: от генерации событий (Producer) до построения нормализованной структуры в реляционной БД для последующей аналитики.

## Архитектура решения

Решение развернуто в Docker-контейнерах и включает следующие компоненты:

1.  **Producer (Go)**:
    *   Считывает сырые данные из CSV-файлов в папке `/data`.
    *   Преобразует строки в JSON-формат.
    *   Отправляет сообщения в Apache Kafka (топик `raw_data`) с использованием асинхронной пакетной отправки для высокой производительности.
2.  **Broker (Apache Kafka)**:
    *   Выступает в роли отказоустойчивого буфера между источником и обработчиком.
3.  **ETL Engine (Apache Flink)**:
    *   **Flink JobManager & TaskManager**: Вычислительное ядро кластера.
    *   **Flink SQL Runner**: Автоматизированный модуль, который скачивает необходимые JDBC/Kafka коннекторы и деплоит SQL-задачу в кластер.
    *   **Трансформация**: Данные из Kafka «на лету» распределяются по схеме «Звезда» (1 таблица фактов и 5 таблиц измерений).
4.  **Storage (PostgreSQL)**:
    *   Целевая база данных `pet_analytics`, хранящая нормализованные данные.

---

## Требования к окружению
*   **Docker** и **Docker Compose**
*   **DBeaver** или любой SQL-клиент (для проверки Postgres)
*   Браузер (для доступа к Web UI Flink)

---

## Структура репозитория
```text
.
├── docker-compose.yml       # Описание всей инфраструктуры и очередей запуска
├── producer/
│   ├── main.go              # Логика чтения CSV и отправки в Kafka (Go)
│   └── Dockerfile           # Сборка Go-приложения
├── flink/
│   └── job.sql              # SQL-скрипт (DDL и DML) для Flink (модель "Звезда")
├── scripts/
│   └── 01_init.sql          # Инициализация таблиц в PostgreSQL
├── data/                    # Исходные CSV файлы (MOCK_DATA.csv)
└── README.md                # Данный файл
```

---

## Пошаговая инструкция по запуску

### 1. Подготовка
Убедитесь, что порты **5432** (Postgres), **9092** (Kafka) и **8081** (Flink UI) свободны.

### 2. Запуск кластера
Выполните сборку и запуск всех сервисов одной командой:
```bash
docker-compose up -d --build
```

### 3. Мониторинг процесса
Проект настроен на строгую последовательность запуска через `healthchecks`. Вы можете наблюдать за этапами:

*   **Запуск Flink и скачивание драйверов:**
    ```bash
    docker logs -f flink-sql-runner
    ```
    *Ожидайте сообщения: `JobManager is UP! Submitting SQL Job...`*

*   **Работа Go-продюсера:**
    ```bash
    docker logs -f producer_go
    ```
    *Вы увидите лог отправки строк: `... sent 1000 rows`*

*   **Визуальный контроль:**
    Откройте в браузере [http://localhost:8081](http://localhost:8081). Вы должны увидеть запущенную задачу (Job), которая обрабатывает потоки данных в реальном времени.

---

## Проверка результатов

Подключитесь к PostgreSQL через DBeaver:
*   **Хост:** `localhost`
*   **Порт:** `5432`
*   **База данных:** `pet_analytics`
*   **Пользователь/Пароль:** `postgres` / `password`

Для проверки наполнения таблиц выполните SQL-запрос:
```sql
SELECT 'fact_sales' as tbl, count(*) FROM fact_sales
UNION ALL SELECT 'dim_customers', count(*) FROM dim_customers
UNION ALL SELECT 'dim_sellers', count(*) FROM dim_sellers  
UNION ALL SELECT 'dim_products', count(*) FROM dim_products
UNION ALL SELECT 'dim_stores', count(*) FROM dim_stores
UNION ALL SELECT 'dim_suppliers', count(*) FROM dim_suppliers
ORDER BY 1;
```

Или введите в терминал
```bash
docker exec -it postgres psql -U postgres -d pet_analytics -c "
                                   SELECT 'fact_sales' as tbl, count(*) FROM fact_sales
                                   UNION ALL SELECT 'dim_customers', count(*) FROM dim_customers
                                   UNION ALL SELECT 'dim_sellers', count(*) FROM dim_sellers  
                                   UNION ALL SELECT 'dim_products', count(*) FROM dim_products
                                   UNION ALL SELECT 'dim_stores', count(*) FROM dim_stores
                                   UNION ALL SELECT 'dim_suppliers', count(*) FROM dim_suppliers
                                   ORDER BY 1;
                                   "

```

---

## Остановка и очистка
Для полной остановки и удаления всех данных (включая топики Kafka и таблицы Postgres):
```bash
docker-compose down -v
```

---

## Распределение по партициям без ключа(балансировщик LeastBytes)

![alt text](image.png)

> балансировщик LeastBytes выравнивает объем переданных __байт__, но не сообщений
## Распределение по партициям c ключом (балансировщик Hash)

![alt text](image-1.png)

> id инкрементируется, поэтому получаем равномерное распределение, если бы там был, например, uuid, то цифры не были бы такими ровными. Но при стремлении кол-ва сообщений к бесконечности распределение будет стремиться к равномерному
