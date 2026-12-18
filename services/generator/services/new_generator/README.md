# Генератор нагрузки TEVI

Требуется Python 3.11 или новее. Команды ниже выполняются из корня репозитория.

```bash
python -m pip install -r services/generator/services/new_generator/requirements.txt
```

## CLI

```bash
python -m services.generator.services.new_generator http://localhost:8080/v1/check \
  --interval 0.1 --users 1 2 3

python -m services.generator.services.new_generator http://localhost:8080/v1/check \
  --interval 0.1 --users 1 2 3 --errors-only > generator.log
```

- `url` — полный URL распределителя с путём `/v1/check`. Генератор отправляет запросы методом `POST`.
- `--interval` — положительный интервал между отправками для каждого пользователя, в секундах. По умолчанию `1.0`.
- `--users` — один или несколько идентификаторов через пробел. Допустимы печатные ASCII-символы без пробелов по краям идентификатора.
- `--errors-only` — выводить все результаты, кроме HTTP `200` и `429`.

Первый запрос каждого пользователя отправляется сразу. Следующие отправки продолжаются независимо от ответов на предыдущие запросы. `Ctrl+C` прекращает отправку новых запросов и дожидается результатов уже запущенных.

В `stdout` выводится одна строка на результат. В начале строки указано локальное время получения результата с точностью до миллисекунд. Поле `status` содержит HTTP-код, `TIMEOUT` при превышении таймаута запроса в 5 секунд или имя сетевой ошибки, например `ConnectError`.

```text
15:32:01.123 user=1 request=101 status=200
15:32:01.134 user=2 request=102 status=429
15:32:01.145 user=3 request=103 status=503
15:32:01.156 user=1 request=104 status=TIMEOUT
```

## Использование из Python

Вызывайте методы генератора в одном цикле `asyncio`. Метод `start(user_id)` синхронный и сразу возвращает управление. `await stop(user_id)` дожидается результатов только этого пользователя. `await stop_all()` прекращает отправку для всех текущих пользователей перед ожиданием их результатов. После остановки пользователя можно запустить снова. `X-Request-Id` остаётся уникальным для экземпляра `Generator` при таких перезапусках.

```python
import asyncio

from services.generator.services.new_generator import Generator, RequestResult


def on_result(result: RequestResult) -> None:
    print(result.received_at, result.user_id, result.request_id, result.status)


async def main() -> None:
    generator = Generator("http://localhost:8080/v1/check", 0.1, on_result)
    try:
        generator.start("1")
        generator.start("2")
        await asyncio.sleep(1)
        await generator.stop("1")
        await asyncio.sleep(1)
    finally:
        await generator.close()


asyncio.run(main())
```

Callback вызывается один раз для каждого завершившегося запроса в цикле `asyncio`. Он должен быстро возвращать управление. `await close()` дожидается результатов всех пользователей и закрывает HTTP-клиент.

## Испытания TEVI

[Все команды запуска](../../../../README.md) · [Т02](T02.md) · [Т03 и Т04](T03-T04.md) · [Т05 и Т06](T05-T06.md)

[Руководство по тестовому фреймворку](framework/README.md) описывает подключение генератора к сценарию, сбор событий Docker Compose и проверку результатов испытания.
