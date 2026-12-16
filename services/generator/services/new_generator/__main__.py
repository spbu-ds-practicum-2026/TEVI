import argparse
import asyncio

from .generator import Generator, RequestResult


async def _run(args: argparse.Namespace) -> None:
    def on_result(result: RequestResult) -> None:
        if args.errors_only and result.status in (200, 429):
            return
        received_at = result.received_at.time().isoformat(timespec="milliseconds")
        print(
            f"{received_at} user={result.user_id} request={result.request_id} "
            f"status={result.status}",
            flush=True)

    generator = Generator(args.url, args.interval, on_result)
    try:
        for user_id in args.users:
            generator.start(user_id)
        await asyncio.Event().wait()
    finally:
        await generator.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Генератор непрерывной нагрузки TEVI")
    parser.add_argument("url", help="Полный URL распределителя, включая путь")
    parser.add_argument("--interval", type=float, default=1.0, help="Интервал отправки на пользователя в секундах (по умолчанию 1)",)
    parser.add_argument("--users", nargs="+", required=True, help="Идентификаторы пользователей")
    parser.add_argument("--errors-only", action="store_true", help="Скрыть ответы HTTP 200 и 429")
    args = parser.parse_args()

    try:
        asyncio.run(_run(args))
    except ValueError as error:
        parser.error(str(error))
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
