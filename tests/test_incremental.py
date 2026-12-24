import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from alpaca_adapter.history import daily_history


class Incremental(IsolatedAsyncioTestCase):
    async def test_extend_slice_repair(self):
        dates = [f"2026-10-0{i}" for i in range(5, 9)]
        rows = [
            dict(t=d + "T04:00:00Z", v=30, **dict.fromkeys("ohlc", 100 + i))
            for i, d in enumerate(dates)
        ]
        with (
            TemporaryDirectory() as directory,
            patch("alpaca_adapter.transport.Transport") as api,
        ):
            root = Path(directory)
            (root / f"{dates[0]}_{dates[-1]}_calendar.json").write_text(
                json.dumps([{"date": d, "close": "16:00"} for d in dates])
            )
            (root / f"{dates[0]}_{dates[2]}_MU.json").write_text(json.dumps(rows[:3]))
            request = api.return_value.request = AsyncMock(
                return_value={"bars": rows[2:]}
            )
            result = await daily_history(["MU"], dates[0], dates[-1], root)
            self.assertEqual(request.await_args.kwargs["start"], dates[2])
            subset = await daily_history(["MU"], dates[1], dates[2], root, offline=True)
            self.assertEqual(subset["MU"], result["MU"][1:3])
            request.assert_awaited_once()
            (root / f"{dates[0]}_{dates[-1]}_AMD.json").write_text(
                json.dumps(rows[:1] + rows[2:])
            )
            request.return_value = {"bars": rows[:3]}
            repaired = await daily_history(["AMD"], dates[0], dates[-1], root)
            self.assertEqual(len(repaired["AMD"]), 4)
            self.assertEqual(request.await_count, 2)
