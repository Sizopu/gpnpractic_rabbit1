
# Задание 1 — Point-to-Point

## Цель

Реализовать распределение заявок на ремонт скважин
между несколькими ремонтными бригадами.

## Принцип работы

Диспетчер публикует заявки в очередь `well_repair_requests`.
Три бригады подключаются к этой очереди как конкурирующие
потребители.

Каждое сообщение при обычной доставке получает один
потребитель. Для подтверждения успешной обработки
используется ручной ACK.

## Дополнительные шаблоны

- Message Endpoint — приложения работают с RabbitMQ
  через отдельные точки взаимодействия.
- Guaranteed Delivery — постоянная очередь, постоянные
  сообщения и подтверждения публикации.
- Invalid Message Channel — очередь `well_repair_invalid`
  для некорректных заявок.

## Запуск

```bash
docker compose up --build -d brigade-1 brigade-2 brigade-3
docker compose --profile tools run --rm dispatcher
docker compose logs -f brigade-1 brigade-2 brigade-3
```

Панель RabbitMQ: http://localhost:15672

Логин: `dispatch_admin`

Пароль: `DispatchLab_26!Qx7`

## Остановка

```bash
docker compose down
```
