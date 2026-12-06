# Лимитер узла

Модуль узла для демо с фиксированным составом кластера. Лимитер считает
квоту `L // n0` для каждого пользователя на одном узле и хранит метки
допущенных запросов в скользящем окне. Метка на левой границе окна
ещё учитывается. Для лимитера достаточно стандартной библиотеки Python.

## Пример из каталога `services/node`

```python
from collections import defaultdict, deque

from app.services.rate_limiter.quota_calculator import QuotaCalculator
from app.services.rate_limiter.rate_limiter import RateLimiter
from app.services.rate_limiter.window_store import WindowStore

window_ns = 10_000_000_000
store = WindowStore(window_ns, window_ns, defaultdict(deque))
limiter = RateLimiter(store, QuotaCalculator(limit=100, n_0=4))
decision = limiter.allow("demo-user")
assert (decision.allowed, decision.n, decision.q) == (True, 4, 25)
```

Для стенда возьми `L`, `n0` и `T` из `services/config/cluster.json`.
В конфиге `T` задан в секундах, а `WindowStore` принимает наносекунды.
TTL должен быть не меньше длины окна.

При подключении HTTP-обработчика используй один экземпляр лимитера на узел.
После проверки готовности узла передай текстовый `X-User-Id` в
`limiter.allow(user_id)`. При допуске обработчик может переслать запрос
в целевой сервис, при исчерпании квоты возвращает `429`.
Периодически вызывай `store.evict_idle(now_ns)` в том же цикле событий,
используя тот же источник монотонного времени, что и лимитер.
Динамический расчёт квоты по таблице участников относится к следующему этапу.

## Тесты

Из каталога `services/node` в Python-окружении с установленным `pytest`:

```sh
python -m pytest -q tests
```

# Node: таблицы узлов, gossip, SWIM, восстановление

Кластерная часть узла: локальная таблица узлов (`membership_table`), обмен таблицами
(`gossip`), обнаружение отказов и опровержение (`detector`). Карантин `T_start` и
детект паузы уже были в демо и не менялись. Re-probe и политика выдержки `T_hold`
в этой задаче не реализуются (дескоплено); `T_hold` применяется на стороне квот (Егор).

## Сборка (из `services/node/`)

```python
from app.services.membership.membership_table import MembershipTable
from app.services.membership.gossip import GossipService
from app.services.membership.detector import FailureDetector

table = MembershipTable(self_id=cfg.self_id, nodes=cfg.nodes,
                        clock_ns=clock_ns, wall_ms=wall_ms,
                        t_start_s=cfg.t_start_s, pause_gap_s=cfg.pause_gap_s)
table.init_from_config()
gossip = GossipService(table, transport, self_id=cfg.self_id, nodes=cfg.nodes,
                       distributor_addr=cfg.distributor_addr, g_s=cfg.g_s, f=cfg.f)
detector = FailureDetector(table, transport, gossip, self_id=cfg.self_id,
                           nodes=cfg.nodes, p_s=cfg.p_s, t_ping_s=cfg.t_ping_s,
                           k=cfg.k, T_susp_s=cfg.T_susp_s, clock_ns=clock_ns)
table.on_self_suspect = detector.refute
table.on_pause = detector.reset_after_pause
transport.register("/internal/ping", detector.on_ping)
transport.register("/internal/ping-req", detector.on_ping_req)
```

Фоновые циклы: `gossip.run()`, `detector.run()`, `detector.watch()`, тикер `table.sweep()`.

## Конфиг

Из общего `config/cluster.json`: `nodes`, `g`, `f`, `gossip_timeout`, `p`, `t_ping`,
`k`, `T_susp`, `T`, `T_grace`, `sweep_interval`, `pause_gap`. `T_reprobe` читается,
но цикл re-probe не запускается.

## Эффективное число узлов (контракт Егора)

```python
table.read_membership()          # list[NodeEntry]: node_id, status, dead_since_ns, ...
table.effective_count(hold_ns)   # n = не Dead, либо Dead не дольше hold_ns
```

`hold_ns` передаёт Егор (политика выдержки — его); `0` = мгновенное исключение Dead.
Узлы в карантине учитываются в `n`.

## Wire gossip (контракт Тимура)

`POST /internal/gossip`: `{sender, table:[{node_id, addr, status, incarnation, ready}]}` —
**полный** состав из конфига, включая sender; статусы `alive|suspect|dead`.
Ответ: `{table, is_in_active, continuously_live}`. Локальные `dead_since_ns` /
`quarantine_until_ns` в wire не передаются.

## Восстановление

- **Рестарт:** инкарнация = время старта (мс), перебивает старые записи; карантин `T_start`.
- **Пауза:** скачок монотонных часов → карантин + `detector.reset_after_pause()`
  (сброс suspect-дедлайнов, чтобы не обвинить здоровых соседей после resume).
- **Слух о себе** (Suspect/Dead в чужой таблице) → `refute`: инкарнация +1, Alive,
  `gossip.push_self()` полным снимком.

## Тесты

```sh
cd services/node
python -m pytest -q tests
```
