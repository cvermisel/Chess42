import asyncio
import json
import logging
import os
import random
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

from aiogram import Bot, Dispatcher
from aiogram.filters import Command
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message, WebAppInfo
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
import psycopg2

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
WEBAPP_URL = os.getenv("WEBAPP_URL", "https://pre-guidance-affair-care.trycloudflare.com")
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")

BASE_DIR = Path(__file__).resolve().parent
DATA_FILE = BASE_DIR / "data.json"
state_logger = logging.getLogger(__name__)
BOT_ID = 999999
BOT_NAME = "Тестовый Братуха"
STARTING_FEN = "rnbqkbnr/pppppppp/8/8/8/8/PPPPPPPP/RNBQKBNR w KQkq - 0 1"
tournament: dict[str, Any] = {
    "status": "registration",
    "players": {},
    "matches": [],
    "champion": None,
    "next_match_id": 1,
}
duels: dict[str, Any] = {
    "players": {},
    "challenges": [],
    "matches": [],
    "next_challenge_id": 1,
    "next_match_id": 1,
}
clans: dict[str, dict[str, Any]] = {}
payout_claimed: set[int] = set()
pair_wins: dict[tuple[int, int], list[float]] = {}
state_lock = asyncio.Lock()
TROPHY_MIN_MOVES = 10
TROPHY_PAIR_WIN_LIMIT = 2
TROPHY_PAIR_WINDOW_SECONDS = 3600
SHORT_MATCH_TROPHY_NOTE = "⚠️ Партия слишком короткая (< 10 ходов) — кубки не начислены"
PAIR_COOLDOWN_TROPHY_NOTE = (
    "⚠️ Лимит побед над этим соперником (макс. 2 в час) — играй с другими!"
)


def _state_payload() -> dict[str, Any]:
    return {
        "players": {
            str(int(player_id)): player
            for player_id, player in duels["players"].items()
        },
        "clans": clans,
        "payout_claimed": sorted(payout_claimed),
    }


def _save_local_state(data: dict[str, Any]) -> None:
    temporary_path = DATA_FILE.with_suffix(".json.tmp")
    with temporary_path.open("w", encoding="utf-8") as state_file:
        json.dump(data, state_file, ensure_ascii=False, indent=2)
    os.replace(temporary_path, DATA_FILE)


def _load_local_state() -> dict[str, Any] | None:
    if not DATA_FILE.is_file():
        return None
    with DATA_FILE.open("r", encoding="utf-8") as state_file:
        return json.load(state_file)


def _postgres_url() -> str:
    if DATABASE_URL.startswith("postgres://"):
        return "postgresql://" + DATABASE_URL[len("postgres://"):]
    return DATABASE_URL


def _load_postgres_state() -> dict[str, Any] | None:
    connection = psycopg2.connect(_postgres_url())
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "CREATE TABLE IF NOT EXISTS app_state (id INT PRIMARY KEY, data TEXT)"
                )
                cursor.execute("SELECT data FROM app_state WHERE id = %s", (1,))
                row = cursor.fetchone()
        return json.loads(row[0]) if row is not None else None
    finally:
        connection.close()


def _save_postgres_state(encoded_data: str) -> None:
    connection = psycopg2.connect(_postgres_url())
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "CREATE TABLE IF NOT EXISTS app_state (id INT PRIMARY KEY, data TEXT)"
                )
                cursor.execute(
                    """
                    INSERT INTO app_state (id, data) VALUES (%s, %s)
                    ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data
                    """,
                    (1, encoded_data),
                )
    finally:
        connection.close()


def save_state() -> None:
    data = _state_payload()
    if not DATABASE_URL:
        _save_local_state(data)
        return
    try:
        _save_postgres_state(json.dumps(data, ensure_ascii=False))
    except Exception as error:
        state_logger.error(
            "PostgreSQL state save failed (%s); attempting local fallback",
            type(error).__name__,
        )
        try:
            _save_local_state(data)
        except Exception as fallback_error:
            state_logger.error(
                "Local state fallback save failed (%s)",
                type(fallback_error).__name__,
            )


def _restore_state(data: Any) -> None:
    if not isinstance(data, dict):
        raise ValueError("Сохранённое состояние должно быть объектом")

    saved_players = data.get("players", {})
    if not isinstance(saved_players, dict):
        raise ValueError("Поле players в сохранённом состоянии должно быть объектом")
    players: dict[int, dict[str, Any]] = {}
    for raw_id, raw_player in saved_players.items():
        player_id = int(raw_id)
        if not isinstance(raw_player, dict):
            raise ValueError(f"Данные игрока {player_id} должны быть объектом")
        player = dict(raw_player)
        player["id"] = player_id
        player.setdefault("name", f"Игрок {player_id}")
        player.setdefault("wins", 0)
        player.setdefault("losses", 0)
        player.setdefault("tornado", 0)
        player.setdefault("last_seen", 0)
        player.setdefault("clan_id", None)
        players[player_id] = player

    saved_clans = data.get("clans", {})
    if not isinstance(saved_clans, dict):
        raise ValueError("Поле clans в сохранённом состоянии должно быть объектом")
    loaded_clans = {}
    for clan_id, raw_clan in saved_clans.items():
        if not isinstance(raw_clan, dict):
            raise ValueError(f"Данные клана {clan_id} должны быть объектом")
        clan = dict(raw_clan)
        clan["id"] = str(clan_id)
        if clan.get("creator_id") is not None:
            clan["creator_id"] = int(clan["creator_id"])
        loaded_clans[str(clan_id)] = clan

    saved_payouts = data.get("payout_claimed", [])
    if not isinstance(saved_payouts, list):
        raise ValueError("Поле payout_claimed в сохранённом состоянии должно быть списком")
    duels["players"] = players
    clans.clear()
    clans.update(loaded_clans)
    payout_claimed.clear()
    payout_claimed.update(int(player_id) for player_id in saved_payouts)


def load_state() -> None:
    if not DATABASE_URL:
        data = _load_local_state()
        if data is not None:
            _restore_state(data)
        return

    try:
        data = _load_postgres_state()
    except Exception as error:
        state_logger.error(
            "PostgreSQL state load failed (%s); attempting local fallback",
            type(error).__name__,
        )
        try:
            data = _load_local_state()
        except Exception as fallback_error:
            state_logger.error(
                "Local state fallback load failed (%s)",
                type(fallback_error).__name__,
            )
            return
        if data is not None:
            _restore_state(data)
        return

    if data is None:
        data = _load_local_state()
        if data is None:
            return
        _restore_state(data)
        save_state()
        return
    _restore_state(data)


class PlayerRequest(BaseModel):
    player_id: int = Field(gt=0)
    name: str = Field(min_length=1, max_length=80)


class ChallengeRequest(BaseModel):
    from_id: int = Field(gt=0)
    to_id: int = Field(gt=0)


class ChallengeRespondRequest(BaseModel):
    challenge_id: int = Field(gt=0)
    player_id: int = Field(gt=0)
    accept: bool


class BotDuelRequest(BaseModel):
    player_id: int = Field(gt=0)


class ClanCreateRequest(BaseModel):
    user_id: int = Field(gt=0)
    tag: str = Field(min_length=1, max_length=80)
    name: str = Field(min_length=1, max_length=80)


class ClanJoinRequest(BaseModel):
    user_id: int = Field(gt=0)
    clan_id: str | None


class MoveRequest(BaseModel):
    mode: Literal["tournament", "duels"]
    match_id: int = Field(gt=0)
    player_id: int = Field(gt=0)
    fen: str = Field(min_length=1, max_length=128)
    is_game_over: bool
    winner_id: int | None = None
    is_draw: bool = False


class WinRequest(BaseModel):
    mode: Literal["tournament", "duels"]
    match_id: int = Field(gt=0)
    player_id: int = Field(gt=0)
    claim_afk: bool = False


def _snapshot(player: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": int(player["id"]),
        "name": player["name"],
        "wins": player.get("wins", 0),
        "losses": player.get("losses", 0),
        "tornado": player.get("tornado", 0),
        "clan_id": player.get("clan_id"),
    }


def _ensure_duel_player(player_id: int, name: str) -> dict[str, Any]:
    player_id = int(player_id)
    player = duels["players"].get(player_id)
    if player is None:
        player = {
            "id": player_id,
            "name": name,
            "wins": 0,
            "losses": 0,
            "tornado": 0,
            "last_seen": time.time(),
            "clan_id": None,
        }
        duels["players"][player_id] = player
        save_state()
    else:
        name_changed = player["name"] != name
        player["name"] = name
        player["last_seen"] = time.time()
        player.setdefault("wins", 0)
        player.setdefault("losses", 0)
        player.setdefault("tornado", 0)
        player.setdefault("clan_id", None)
        if name_changed:
            save_state()
    return player


def _tournament_snapshot(player: dict[str, Any]) -> dict[str, Any]:
    return _snapshot(duels["players"].get(player["id"], player))


def _duel_snapshot(player: dict[str, Any]) -> dict[str, Any]:
    current = duels["players"].get(player["id"])
    return _snapshot(current if current is not None else player)


def _new_tournament_match(p1: dict[str, Any], p2: dict[str, Any] | None) -> dict[str, Any]:
    match = {
        "id": tournament["next_match_id"],
        "p1": _snapshot(p1),
        "p2": _snapshot(p2) if p2 is not None else None,
        "fen": STARTING_FEN,
        "winner": _snapshot(p1) if p2 is None else None,
        "moves_count": 0,
        "last_move_at": time.time(),
        "finished": p2 is None,
    }
    tournament["next_match_id"] += 1
    return match


def _new_tournament_round(players: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        _new_tournament_match(players[index], players[index + 1] if index + 1 < len(players) else None)
        for index in range(0, len(players), 2)
    ]


def _advance_tournament() -> None:
    while tournament["matches"]:
        current_round = tournament["matches"][-1]
        if any(not match["finished"] for match in current_round):
            return
        winners = [
            match["winner"] for match in current_round
            if match["winner"] is not None and int(match["winner"].get("id", 0)) != 0
        ]
        if len(winners) <= 1:
            tournament["champion"] = winners[0] if winners else None
            tournament["status"] = "finished"
            return
        tournament["matches"].append(_new_tournament_round(winners))


def _new_duel_match(p1: dict[str, Any], p2: dict[str, Any]) -> dict[str, Any]:
    match = {
        "id": duels["next_match_id"],
        "p1": _snapshot(p1),
        "p2": _snapshot(p2),
        "fen": STARTING_FEN,
        "winner": None,
        "moves_count": 0,
        "last_move_at": time.time(),
        "finished": False,
    }
    duels["next_match_id"] += 1
    duels["matches"].append(match)
    return match


def _public_tournament_match(match: dict[str, Any]) -> dict[str, Any]:
    return {
        **match,
        "p1": _tournament_snapshot(tournament["players"].get(match["p1"]["id"], match["p1"])),
        "p2": (
            _tournament_snapshot(tournament["players"].get(match["p2"]["id"], match["p2"]))
            if match["p2"] is not None else None
        ),
        "winner": (
            _tournament_snapshot(tournament["players"].get(match["winner"]["id"], match["winner"]))
            if match["winner"] is not None else None
        ),
    }


def _public_duel_match(match: dict[str, Any]) -> dict[str, Any]:
    winner = match["winner"]
    return {
        **match,
        "p1": _duel_snapshot(match["p1"]),
        "p2": _duel_snapshot(match["p2"]),
        "winner": _duel_snapshot(winner) if winner is not None else None,
    }


def _public_tournament() -> dict[str, Any]:
    return {
        "status": tournament["status"],
        "players": sorted(
            (_tournament_snapshot(player) for player in tournament["players"].values()),
            key=lambda player: player["name"].casefold(),
        ),
        "matches": [
            {"number": index + 1, "matches": [_public_tournament_match(match) for match in round_matches]}
            for index, round_matches in enumerate(tournament["matches"])
        ],
        "champion": (
            _tournament_snapshot(tournament["champion"])
            if tournament["champion"] is not None else None
        ),
    }


def _public_duels() -> dict[str, Any]:
    players = sorted(
        ({**dict(player), "id": int(player["id"])} for player in duels["players"].values()),
        key=lambda player: (
            -player.get("tornado", 0),
            -player.get("wins", 0),
            player["name"].casefold(),
        ),
    )
    active_matches = [match for match in duels["matches"] if not match["finished"]]
    recent_finished = [match for match in duels["matches"] if match["finished"]][-20:]
    matches = sorted(active_matches + recent_finished, key=lambda match: match["id"], reverse=True)
    return {
        "players": players,
        "challenges": [
            {
                **dict(challenge),
                "from_id": int(challenge["from_id"]),
                "to_id": int(challenge["to_id"]),
            }
            for challenge in duels["challenges"]
        ],
        "matches": [_public_duel_match(match) for match in matches],
    }


def _public_state() -> dict[str, Any]:
    return {
        "tournament": _public_tournament(),
        "duels": _public_duels(),
        "clans": {clan_id: dict(clan) for clan_id, clan in clans.items()},
    }


def _find_tournament_match(match_id: int) -> dict[str, Any] | None:
    return next(
        (
            match
            for round_matches in tournament["matches"]
            for match in round_matches
            if match["id"] == match_id
        ),
        None,
    )


def _find_duel_match(match_id: int) -> dict[str, Any] | None:
    return next((match for match in duels["matches"] if match["id"] == match_id), None)


def _find_match(mode: str, match_id: int) -> dict[str, Any] | None:
    return _find_tournament_match(match_id) if mode == "tournament" else _find_duel_match(match_id)


def _award_tornado(winner_id: int, loser_id: int) -> None:
    winner_id = int(winner_id)
    loser_id = int(loser_id)
    winner = duels["players"].get(winner_id)
    loser = duels["players"].get(loser_id)
    changed = False
    if winner is not None:
        winner["tornado"] = winner.get("tornado", 0) + 30
        changed = True
    if loser is not None:
        loser["tornado"] = max(0, loser.get("tornado", 0) - 20)
        changed = True
    if changed:
        save_state()


def _award_match_trophies(match: dict[str, Any], winner_id: int, loser_id: int) -> bool:
    winner_id = int(winner_id)
    loser_id = int(loser_id)
    match.pop("trophy_note", None)
    if match["moves_count"] < TROPHY_MIN_MOVES:
        match["trophy_note"] = SHORT_MATCH_TROPHY_NOTE
        return False

    now = time.time()
    cutoff = now - TROPHY_PAIR_WINDOW_SECONDS
    for pair, timestamps in list(pair_wins.items()):
        recent_wins = [timestamp for timestamp in timestamps if timestamp > cutoff]
        if recent_wins:
            pair_wins[pair] = recent_wins
        else:
            del pair_wins[pair]

    pair = (winner_id, loser_id)
    recent_wins = pair_wins.get(pair, [])
    if len(recent_wins) >= TROPHY_PAIR_WIN_LIMIT:
        match["trophy_note"] = PAIR_COOLDOWN_TROPHY_NOTE
        return False

    pair_wins.setdefault(pair, []).append(now)
    _award_tornado(winner_id, loser_id)
    return True


def _is_practice_match(match: dict[str, Any]) -> bool:
    return any(
        player is not None
        and (int(player.get("id", 0)) == BOT_ID or player.get("name") == BOT_NAME)
        for player in (match["p1"], match["p2"])
    )


def _finish_match(match: dict[str, Any], winner_id: int | None, mode: str) -> None:
    if winner_id is not None:
        winner_id = int(winner_id)
    winner = next(
        (
            player for player in (match["p1"], match["p2"])
            if player is not None and int(player["id"]) == winner_id
        ),
        None,
    ) if winner_id is not None else None
    if winner_id is not None and winner is None:
        raise HTTPException(status_code=400, detail="Победитель не участвует в этой партии")
    is_practice_match = _is_practice_match(match)

    if mode == "tournament":
        if winner is None:
            match.update(
                fen=STARTING_FEN,
                winner=None,
                moves_count=0,
                finished=False,
            )
            return
        match["winner"] = _snapshot(winner)
        match["finished"] = True
        loser = match["p2"] if int(match["p1"]["id"]) == winner_id else match["p1"]
        if not is_practice_match:
            _award_match_trophies(match, winner_id, loser["id"])
        _advance_tournament()
        return

    if match["finished"]:
        return
    match["finished"] = True
    if winner is None:
        if not is_practice_match and match["moves_count"] < TROPHY_MIN_MOVES:
            match["trophy_note"] = SHORT_MATCH_TROPHY_NOTE
        match["winner"] = None
        return
    if is_practice_match:
        match["winner"] = _duel_snapshot(winner)
        return
    loser = match["p2"] if int(match["p1"]["id"]) == winner_id else match["p1"]
    winner_record = duels["players"].get(winner_id)
    loser_record = duels["players"].get(loser["id"])
    if winner_record is not None:
        winner_record["wins"] += 1
    if loser_record is not None:
        loser_record["losses"] += 1
    trophies_awarded = _award_match_trophies(match, winner_id, loser["id"])
    if not trophies_awarded:
        save_state()
    match["winner"] = _duel_snapshot(winner)


@asynccontextmanager
async def lifespan(_: FastAPI):
    load_state()
    bot = None
    polling_task = None
    if BOT_TOKEN:
        polling_logger = logging.getLogger("aiogram.dispatcher")
        polling_logger.setLevel(logging.INFO)
        if not polling_logger.handlers:
            polling_logger.addHandler(logging.StreamHandler())
        polling_logger.propagate = False
        bot = Bot(token=BOT_TOKEN)
        dp = Dispatcher()

        @dp.message(Command("start"))
        async def start_command(message: Message) -> None:
            keyboard = InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(
                    text="♟ Открыть Шахматы 42",
                    web_app=WebAppInfo(url=WEBAPP_URL),
                )
            ]])
            await message.answer(
                "42 братуха! ♟ Добро пожаловать в закрытый шахматный клуб.\n\n"
                "Как тут всё устроено:\n"
                "• ⚔️ Дуэли 1 на 1 — вызывай любого игрока онлайн или разминайся с ботом.\n"
                "• 🏆 Турнир — общая сетка на выбывание для всей компании.\n"
                "• ⚡️ Банки Tornado — местные кубки (победа +30 ⚡️, поражение -20 ⚡️). "
                "Набирай банки и расти от Желторотика через Фугабота до Барина.\n"
                "• 🛡 Кланы — создавай свой тег и тащи командный рейтинг.\n\n"
                "Жми кнопку ниже, чтобы залететь в лобби 👇",
                reply_markup=keyboard,
            )

        def report_polling_exit(task: asyncio.Task[None]) -> None:
            if task.cancelled():
                return
            error = task.exception()
            if error is not None:
                polling_logger.error("Telegram polling failed: %s", error)
            else:
                polling_logger.warning("Telegram polling exited unexpectedly")

        polling_task = asyncio.create_task(
            dp.start_polling(bot, handle_signals=False)
        )
        polling_task.add_done_callback(report_polling_exit)
    else:
        logging.getLogger("aiogram.dispatcher").error(
            "BOT_TOKEN is not configured; Telegram polling is disabled"
        )
    try:
        yield
    finally:
        if polling_task is not None:
            polling_task.cancel()
            try:
                await polling_task
            except asyncio.CancelledError:
                pass
        if bot is not None:
            await bot.session.close()


app = FastAPI(title="АлкоШахматы 42", lifespan=lifespan)


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(
        BASE_DIR / "index.html",
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
            "Pragma": "no-cache",
            "Expires": "0",
        },
    )


@app.get("/chess.min.js")
async def chess_library() -> FileResponse:
    return FileResponse(BASE_DIR / "chess.min.js", media_type="application/javascript")


@app.get("/api/state")
async def get_state() -> dict[str, Any]:
    async with state_lock:
        return _public_state()


@app.post("/api/heartbeat")
async def heartbeat(request: PlayerRequest) -> dict[str, Any]:
    name = request.name.strip()
    if not name:
        raise HTTPException(status_code=422, detail="Имя не может быть пустым")
    player_id = int(request.player_id)
    if player_id == BOT_ID:
        raise HTTPException(status_code=400, detail="Этот ID зарезервирован для тренировочного бота")
    async with state_lock:
        now = time.time()
        duels["challenges"] = [
            challenge for challenge in duels["challenges"]
            if now - 120 <= float(challenge.get("created_at", 0)) <= now
        ]
        _ensure_duel_player(player_id, name)
        state = _public_state()
        state["is_admin"] = bool(ADMIN_CHAT_ID) and str(player_id) == str(ADMIN_CHAT_ID)
        return state


@app.post("/api/clans/create")
async def create_clan(request: ClanCreateRequest) -> dict[str, Any]:
    user_id = int(request.user_id)
    tag = request.tag.strip().upper()[:5]
    name = request.name.strip()[:20]
    if not tag or len(tag) > 5:
        raise HTTPException(status_code=422, detail="Тег клана должен содержать от 1 до 5 символов")
    if not name:
        raise HTTPException(status_code=422, detail="Название клана не может быть пустым")
    async with state_lock:
        player = duels["players"].get(user_id)
        if player is None:
            player = _ensure_duel_player(user_id, f"Игрок {user_id}")
        if player.get("clan_id") is not None:
            raise HTTPException(status_code=409, detail="Сначала покиньте текущий клан")
        clan_id = uuid.uuid4().hex
        clans[clan_id] = {
            "id": clan_id,
            "tag": tag,
            "name": name,
            "creator_id": user_id,
        }
        player["clan_id"] = clan_id
        save_state()
        return _public_state()


@app.post("/api/clans/join")
async def join_clan(request: ClanJoinRequest) -> dict[str, Any]:
    user_id = int(request.user_id)
    async with state_lock:
        player = duels["players"].get(user_id)
        if player is None:
            player = _ensure_duel_player(user_id, f"Игрок {user_id}")
        if request.clan_id is not None and request.clan_id not in clans:
            raise HTTPException(status_code=404, detail="Клан не найден")
        previous_clan_id = player.get("clan_id")
        player["clan_id"] = request.clan_id
        if previous_clan_id is not None and previous_clan_id != request.clan_id:
            has_members = any(
                int(member_id) != user_id
                and member.get("clan_id") == previous_clan_id
                for member_id, member in duels["players"].items()
            )
            if not has_members:
                clans.pop(previous_clan_id, None)
        save_state()
        return _public_state()


@app.post("/api/tournament/join")
async def tournament_join(request: PlayerRequest) -> dict[str, Any]:
    player_id = int(request.player_id)
    name = request.name.strip()
    if not name:
        raise HTTPException(status_code=422, detail="Имя не может быть пустым")
    async with state_lock:
        if tournament["status"] != "registration":
            raise HTTPException(status_code=409, detail="Регистрация в турнир закрыта")
        _ensure_duel_player(player_id, name)
        tournament["players"].setdefault(
            player_id,
            {"id": player_id, "name": name},
        )
        return _public_state()


@app.post("/api/tournament/start")
async def tournament_start() -> dict[str, Any]:
    async with state_lock:
        if tournament["status"] != "registration":
            raise HTTPException(status_code=409, detail="Турнир уже запущен")
        player_ids = list(tournament["players"])
        if len(player_ids) < 2:
            raise HTTPException(status_code=400, detail="Нужно минимум два участника")
        random.shuffle(player_ids)
        tournament["status"] = "active"
        tournament["matches"] = [
            _new_tournament_round([tournament["players"][player_id] for player_id in player_ids])
        ]
        _advance_tournament()
        return _public_state()


@app.post("/api/tournament/reset")
async def tournament_reset() -> dict[str, Any]:
    async with state_lock:
        tournament.update(
            status="registration",
            players={},
            matches=[],
            champion=None,
            next_match_id=1,
        )
        return _public_state()


@app.post("/api/duels/challenge")
@app.post("/api/challenge", include_in_schema=False)
async def create_challenge(request: ChallengeRequest) -> dict[str, Any]:
    from_id = int(request.from_id)
    to_id = int(request.to_id)
    if from_id == to_id:
        raise HTTPException(status_code=400, detail="Нельзя вызвать на дуэль самого себя")
    async with state_lock:
        challenger = duels["players"].get(from_id)
        challenged = duels["players"].get(to_id)
        if challenger is None or challenged is None:
            raise HTTPException(status_code=404, detail="Игрок не найден в лобби")
        duplicate = any(
            {int(challenge["from_id"]), int(challenge["to_id"])} == {from_id, to_id}
            for challenge in duels["challenges"]
        )
        if duplicate:
            raise HTTPException(status_code=409, detail="Вызов между этими игроками уже ожидает ответа")
        duels["challenges"].append({
            "id": duels["next_challenge_id"],
            "from_id": challenger["id"],
            "from_name": challenger["name"],
            "to_id": challenged["id"],
            "to_name": challenged["name"],
            "created_at": time.time(),
        })
        duels["next_challenge_id"] += 1
        return _public_state()


@app.post("/api/duels/respond")
@app.post("/api/challenge/respond", include_in_schema=False)
async def respond_to_challenge(request: ChallengeRespondRequest) -> dict[str, Any]:
    challenge_id = int(request.challenge_id)
    player_id = int(request.player_id)
    async with state_lock:
        challenge = next(
            (item for item in duels["challenges"] if int(item["id"]) == challenge_id),
            None,
        )
        if challenge is None:
            raise HTTPException(status_code=404, detail="Вызов уже недоступен")
        if int(challenge["to_id"]) != player_id:
            raise HTTPException(status_code=403, detail="Этот вызов адресован другому игроку")
        challenger = duels["players"].get(challenge["from_id"])
        challenged = duels["players"].get(challenge["to_id"])
        if request.accept and (challenger is None or challenged is None):
            raise HTTPException(status_code=409, detail="Один из игроков покинул лобби")
        duels["challenges"].remove(challenge)
        if request.accept:
            _new_duel_match(challenger, challenged)
        return _public_state()


@app.post("/api/duels/bot")
@app.post("/api/bot_duel", include_in_schema=False)
async def create_bot_duel(request: BotDuelRequest) -> dict[str, Any]:
    player_id = int(request.player_id)
    async with state_lock:
        player = duels["players"].get(player_id)
        if player is None:
            raise HTTPException(status_code=404, detail="Сначала войдите в лобби")
        if int(player["id"]) == BOT_ID:
            raise HTTPException(status_code=400, detail="Нельзя начать тренировку от имени бота")
        bot = {"id": BOT_ID, "name": BOT_NAME, "wins": 0, "losses": 0, "tornado": 0}
        _new_duel_match(player, bot)
        return _public_state()


@app.post("/api/duels/reset")
@app.post("/api/reset", include_in_schema=False)
async def duels_reset() -> dict[str, Any]:
    async with state_lock:
        for player in duels["players"].values():
            player["wins"] = 0
            player["losses"] = 0
            player["tornado"] = 0
        save_state()
        duels["challenges"].clear()
        duels["matches"].clear()
        duels["next_challenge_id"] = 1
        duels["next_match_id"] = 1
        return _public_state()


@app.post("/api/move")
async def record_move(request: MoveRequest) -> dict[str, Any]:
    match_id = int(request.match_id)
    player_id = int(request.player_id)
    winner_id = int(request.winner_id) if request.winner_id is not None else None
    async with state_lock:
        match = _find_match(request.mode, match_id)
        if match is None:
            raise HTTPException(status_code=404, detail="Партия не найдена")
        if match["finished"]:
            return _public_state()
        p1, p2 = match["p1"], match["p2"]
        if p2 is None or player_id not in (int(p1["id"]), int(p2["id"])):
            raise HTTPException(status_code=403, detail="Вы не участвуете в этой партии")
        fen_parts = request.fen.split()
        current_fen_parts = match["fen"].split()
        if len(fen_parts) != 6 or fen_parts[1] not in ("w", "b"):
            raise HTTPException(status_code=422, detail="Некорректная позиция партии")
        if len(current_fen_parts) != 6 or current_fen_parts[1] not in ("w", "b"):
            raise HTTPException(status_code=409, detail="Позиция партии повреждена")
        expected_player = int(p1["id"]) if current_fen_parts[1] == "w" else int(p2["id"])
        if player_id != expected_player:
            raise HTTPException(status_code=409, detail="Сейчас ход соперника")
        if winner_id is not None and winner_id not in (int(p1["id"]), int(p2["id"])):
            raise HTTPException(status_code=400, detail="Победитель не участвует в этой партии")
        if winner_id is not None and (
            not request.is_game_over or winner_id != player_id
        ):
            raise HTTPException(status_code=400, detail="Некорректный результат партии")
        if request.is_draw and (not request.is_game_over or winner_id is not None):
            raise HTTPException(status_code=400, detail="Некорректный результат ничьей")
        match["last_move_at"] = time.time()
        match["fen"] = request.fen
        match["moves_count"] += 1
        if request.is_game_over:
            if request.is_draw:
                match["winner"] = {"id": 0, "name": "Ничья"}
                match["finished"] = True
                if request.mode == "tournament":
                    _advance_tournament()
            else:
                _finish_match(match, winner_id, request.mode)
        return _public_state()


@app.post("/api/win")
async def record_win(request: WinRequest) -> dict[str, Any]:
    match_id = int(request.match_id)
    player_id = int(request.player_id)
    async with state_lock:
        match = _find_match(request.mode, match_id)
        if match is None:
            raise HTTPException(status_code=404, detail="Партия не найдена")
        if match["finished"]:
            return _public_state()
        if match["p2"] is None or player_id not in (
            int(match["p1"]["id"]), int(match["p2"]["id"])
        ):
            raise HTTPException(status_code=400, detail="Игрок не участвует в этой партии")
        if request.claim_afk:
            if _is_practice_match(match):
                raise HTTPException(status_code=400, detail="В тренировочной партии нельзя заявить АФК")
            last_move_at = match.get("last_move_at")
            if last_move_at is None or time.time() - float(last_move_at) <= 120:
                raise HTTPException(status_code=409, detail="Соперник ещё не считается АФК")
            fen_parts = match["fen"].split()
            if len(fen_parts) != 6 or fen_parts[1] not in ("w", "b"):
                raise HTTPException(status_code=409, detail="Позиция партии повреждена")
            afk_player_id = int(match["p1"]["id"]) if fen_parts[1] == "w" else int(match["p2"]["id"])
            if afk_player_id == player_id:
                raise HTTPException(status_code=409, detail="Сейчас ваш ход — техническая победа недоступна")
        _finish_match(match, player_id, request.mode)
        return _public_state()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
