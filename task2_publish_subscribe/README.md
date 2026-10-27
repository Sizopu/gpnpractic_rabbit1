
# Задание 2 — Publish-Subscribe

## Цель

Организовать передачу информации об изменении цены нефти
в несколько независимых подразделений предприятия.

## Принцип работы

Отдел трейдинга публикует события в обменник
`market_price_events` типа `fanout`.

Каждый подписчик имеет собственную очередь:

- `market_accounting` — бухгалтерия;
- `market_oil_base` — нефтебаза;
- `market_analytics` — аналитический отдел.

Каждое опубликованное событие получает все три отдела.

## Дополнительные шаблоны

- Message Event — событие об изменении стоимости нефти.
- Datatype Channel — отдельный обменник для событий цены.
- Guaranteed Delivery — постоянные очереди и сообщения,
  подтверждение публикации.
- Invalid Message Channel — очередь `market_price_invalid`
  для сообщений с некорректными данными.

## Запуск

```bash
docker compose up --build -d accounting oil-base analytics
docker compose --profile tools run --rm trader
docker compose logs -f accounting oil-base analytics
```

Панель RabbitMQ: http://localhost:15673

Логин: `market_admin`

Пароль: `MarketLab_26!Rx9`

## Остановка

```bash
docker compose down
```
