import os
import time
import asyncio
import calendar
import traceback
import random
import csv
import shlex
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from typing import Optional, List, Tuple, Dict

import psycopg
import discord
from discord.ext import commands
from aiohttp import web

print("Booting RP Tracker...", flush=True)

# =========================
# CONFIG
# =========================
TOKEN = os.getenv("DISCORD_TOKEN")

if not TOKEN:
    raise RuntimeError(
        "DISCORD_TOKEN is not set. Add it in Railway → Variables."
    )

DOUBLE_RP_EVENT_ACTIVE = False
DOUBLE_QUEST_EVENT_ACTIVE = False

SPECIALIST_RP_COINS_PER_HOUR = 2
SPECIALIST_RP_GP_PER_HOUR = 200

SPECIALIST_QUEST_COINS_MIN = 4
SPECIALIST_QUEST_COINS_MAX = 8
SPECIALIST_QUEST_GP_MIN = 1000
SPECIALIST_QUEST_GP_MAX = 2000

# Nightmare Before Critmas — November 1-30, 2026 (Central Time)
NIGHTMARE_EVENT_TIMEZONE = ZoneInfo("America/Chicago")
NIGHTMARE_EVENT_START = datetime(2026, 11, 1, 0, 0, tzinfo=NIGHTMARE_EVENT_TIMEZONE)
NIGHTMARE_EVENT_END = datetime(2026, 12, 1, 0, 0, tzinfo=NIGHTMARE_EVENT_TIMEZONE)
NIGHTMARE_QUEST_TREES = 5
NIGHTMARE_RP_PUMPKINS_PER_HOUR = 1
NIGHTMARE_RP_PUMPKIN_DAILY_CAP = 5

# Event closeout: no more automatic RP or quest tokens.
# Existing balances remain available for spending through December 7.
NIGHTMARE_AUTOMATIC_REWARDS_ENABLED = False
NIGHTMARE_GRACE_END = datetime(2026, 12, 8, 0, 0, tzinfo=NIGHTMARE_EVENT_TIMEZONE)


def nightmare_event_active() -> bool:
    now = datetime.now(NIGHTMARE_EVENT_TIMEZONE)
    return (
        NIGHTMARE_AUTOMATIC_REWARDS_ENABLED
        and NIGHTMARE_EVENT_START <= now < NIGHTMARE_EVENT_END
    )


def nightmare_event_date_for_timestamp(ts: float):
    if not NIGHTMARE_AUTOMATIC_REWARDS_ENABLED:
        return None
    dt = datetime.fromtimestamp(float(ts), NIGHTMARE_EVENT_TIMEZONE)
    if NIGHTMARE_EVENT_START <= dt < NIGHTMARE_EVENT_END:
        return dt.date()
    return None


def db():
    database_url = os.getenv("DATABASE_URL")

    if not database_url:
        raise RuntimeError(
            "DATABASE_URL is not set. In Railway, add a Variable Reference "
            "from the Postgres service into the RP-Tracker-Bot service."
        )

    return psycopg.connect(database_url)


# =========================
# LOOT LOADING
# =========================
RARITY_ORDER = [
    "Common",
    "Uncommon",
    "Rare",
    "Very Rare",
    "Legendary",
    "Artifact",
]


def _repo_path(filename: str) -> str:
    base = os.getenv(
        "RAILWAY_WORKDIR",
        "/app",
    )

    return os.path.join(
        base,
        filename,
    )


def load_loot_csv(
    path: str,
) -> List[Tuple[str, str]]:

    items: List[Tuple[str, str]] = []

    if not os.path.exists(path):
        return items

    with open(
        path,
        "r",
        encoding="utf-8",
        errors="ignore",
        newline="",
    ) as f:

        reader = csv.reader(f)

        for row in reader:
            if not row:
                continue

            name = (
                row[0]
                or ""
            ).strip()

            if not name:
                continue

            low = name.lower()

            if low in (
                "item",
                "items",
                "name",
            ):
                continue

            if low.startswith("name"):
                continue

            if "minimum trade value" in low:
                continue

            shop_price = ""

            if len(row) > 1:
                shop_price = (
                    row[1]
                    or ""
                ).strip()

            if not shop_price:
                shop_price = "—"

            items.append(
                (
                    name,
                    shop_price,
                )
            )

    seen = set()

    out: List[
        Tuple[str, str]
    ] = []

    for (
        name,
        price,
    ) in items:

        key = name.lower()

        if key not in seen:
            seen.add(key)

            out.append(
                (
                    name,
                    price,
                )
            )

    return out


# =========================
# DETAILED LOOT LOOKUP
# =========================
def _normalize_header(
    value: str,
) -> str:

    return "".join(
        ch
        for ch in str(
            value
        ).strip().lower()
        if ch.isalnum()
    )


def _csv_value(
    row: dict,
    *possible_headers: str,
) -> str:

    normalized_row = {}

    for (
        key,
        value,
    ) in row.items():

        if key is None:
            continue

        normalized_row[
            _normalize_header(
                key
            )
        ] = (
            str(
                value
            ).strip()
            if value is not None
            else ""
        )

    for header in possible_headers:
        value = normalized_row.get(
            _normalize_header(
                header
            )
        )

        if value:
            return value

    return ""


def load_loot_details_csv(
    path: str,
    rarity: str,
) -> List[Dict[str, str]]:

    items: List[
        Dict[str, str]
    ] = []

    if not os.path.exists(path):
        return items

    with open(
        path,
        "r",
        encoding="utf-8-sig",
        errors="ignore",
        newline="",
    ) as f:

        reader = csv.DictReader(f)

        for row in reader:
            name = _csv_value(
                row,
                "Name",
                "Item",
                "Items",
                "Item Name",
            )

            if not name:
                continue

            shop_value = _csv_value(
                row,
                "Shop Price",
                "Shop Value",
                "Shop",
                "Price",
            )

            min_trade = _csv_value(
                row,
                "Minimum Trade Value",
                "Min Trade Value",
                "Minimum Trade",
                "Min Trade",
                "Trade Value",
            )

            items.append({
                "name": name,
                "rarity": rarity,
                "shop_value": (
                    shop_value
                    or "—"
                ),
                "min_trade": (
                    min_trade
                    or "—"
                ),
            })

    return items


LOOT_TABLE: Dict[
    str,
    List[
        Tuple[str, str]
    ]
] = {}


for rarity in RARITY_ORDER:
    fn = (
        f"Guild Loot List - "
        f"{rarity}.csv"
    )

    LOOT_TABLE[
        rarity
    ] = load_loot_csv(
        _repo_path(
            fn
        )
    )


print(
    "Loot loaded:",
    {
        k: len(v)
        for k, v
        in LOOT_TABLE.items()
    },
    flush=True,
)


LOOT_DETAILS: List[
    Dict[str, str]
] = []


for rarity in RARITY_ORDER:
    fn = (
        f"Guild Loot List - "
        f"{rarity}.csv"
    )

    LOOT_DETAILS.extend(
        load_loot_details_csv(
            _repo_path(
                fn
            ),
            rarity,
        )
    )


print(
    f"Loot details loaded: "
    f"{len(LOOT_DETAILS)} items",
    flush=True,
)


def rarity_for_level(
    level: int,
) -> str:

    if 2 <= level <= 4:
        return "Common"

    if 5 <= level <= 8:
        return "Uncommon"

    if 9 <= level <= 12:
        return "Rare"

    if 13 <= level <= 16:
        return "Very Rare"

    return "Legendary"


def rarity_shift(
    base: str,
    roll: int,
    level: int,
) -> str:

    # Grandmaster quest rolls can NEVER
    # automatically produce Artifact loot.
    # Legendary is the maximum.
    idx = RARITY_ORDER.index(
        base
    )

    if roll == 1:
        idx = max(
            0,
            idx - 1,
        )

    elif roll == 100:
        idx = min(
            RARITY_ORDER.index(
                "Legendary"
            ),
            idx + 1,
        )

    return RARITY_ORDER[
        idx
    ]


def random_loot(
    rarity: str,
) -> Optional[Tuple[str, str]]:

    pool = (
        LOOT_TABLE.get(
            rarity
        )
        or []
    )

    if not pool:
        return None

    return random.choice(
        pool
    )


# =========================
# ELIXIR HALL POTION CATALOG
# Kept entirely separate from the regular loot registry.
# CSV columns: Name, Rarity, Shop Price
# =========================
POTION_RARITIES = (
    "Common",
    "Uncommon",
    "Rare",
    "Very Rare",
    "Legendary",
)

POTION_STOCK_COUNTS = {
    "Common": 5,
    "Uncommon": 4,
    "Rare": 3,
    "Very Rare": 2,
    "Legendary": 1,
}

POTION_CSV_FILENAME = "Guild Potion List.csv"


def load_potion_catalog(path: str) -> Dict[str, List[Tuple[str, str]]]:
    catalog: Dict[str, List[Tuple[str, str]]] = {
        rarity: [] for rarity in POTION_RARITIES
    }

    if not os.path.exists(path):
        print(
            f"Elixir Hall catalog not found: {path}; no potions loaded.",
            flush=True,
        )
        return catalog

    rarity_lookup = {
        "".join(ch for ch in rarity.lower() if ch.isalnum()): rarity
        for rarity in POTION_RARITIES
    }
    seen = {rarity: set() for rarity in POTION_RARITIES}

    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)

        for line_number, row in enumerate(reader, start=2):
            normalized = {
                _normalize_header(key): str(value or "").strip()
                for key, value in row.items()
                if key is not None
            }
            name = (
                normalized.get("name")
                or normalized.get("itemname")
                or normalized.get("potion")
                or ""
            )
            rarity_raw = normalized.get("rarity", "")
            price = (
                normalized.get("shopprice")
                or normalized.get("shopvalue")
                or normalized.get("price")
                or ""
            )
            rarity_key = "".join(
                ch for ch in rarity_raw.lower() if ch.isalnum()
            )
            rarity = rarity_lookup.get(rarity_key)

            if not name and not rarity_raw and not price:
                continue

            if not name or not rarity or not price:
                print(
                    f"Skipping incomplete/invalid potion on CSV line {line_number}.",
                    flush=True,
                )
                continue

            # Ignore repeated copies of the same potion within a rarity.
            key = " ".join(name.casefold().split())
            if key in seen[rarity]:
                continue
            seen[rarity].add(key)
            catalog[rarity].append((name, price))

    return catalog


POTION_TABLE = load_potion_catalog(
    _repo_path(POTION_CSV_FILENAME)
)

print(
    "Elixir Hall potions loaded:",
    {rarity: len(POTION_TABLE[rarity]) for rarity in POTION_RARITIES},
    flush=True,
)


# =========================
# DATABASE + SCHEMA
# =========================
def ensure_schema():
    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                CREATE TABLE IF NOT EXISTS sessions (
                    message_id BIGINT PRIMARY KEY,
                    state INT,
                    started_at DOUBLE PRECISION,
                    run_seconds DOUBLE PRECISION,
                    ended_at DOUBLE PRECISION,
                    channel_id BIGINT,
                    guild_id BIGINT
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS participants (
                    message_id BIGINT,
                    user_id BIGINT,
                    character TEXT,
                    level INT,
                    seconds DOUBLE PRECISION,
                    last_tick DOUBLE PRECISION,
                    capped INT DEFAULT 0,
                    xp_dip INT DEFAULT 0,
                    gp_dip INT DEFAULT 0,
                    specialist INT DEFAULT 0,
                    present INT DEFAULT 1,
                    PRIMARY KEY (
                        message_id,
                        user_id
                    )
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS keys (
                    guild_id BIGINT,
                    user_id BIGINT,
                    current INT DEFAULT 0,
                    lifetime INT DEFAULT 0,
                    PRIMARY KEY (
                        guild_id,
                        user_id
                    )
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS specialist_coins (
                    guild_id BIGINT,
                    user_id BIGINT,
                    current INT DEFAULT 0,
                    lifetime INT DEFAULT 0,
                    PRIMARY KEY (
                        guild_id,
                        user_id
                    )
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS session_events (
                    id BIGSERIAL PRIMARY KEY,
                    session_message_id BIGINT,
                    event_type TEXT,
                    event_message_id BIGINT,
                    channel_id BIGINT,
                    guild_id BIGINT,
                    created_at DOUBLE PRECISION
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS critmas_currency (
                    guild_id BIGINT,
                    user_id BIGINT,
                    pumpkins_current INT DEFAULT 0,
                    pumpkins_lifetime INT DEFAULT 0,
                    trees_current INT DEFAULT 0,
                    trees_lifetime INT DEFAULT 0,
                    PRIMARY KEY (guild_id, user_id)
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS critmas_rp_daily (
                    guild_id BIGINT,
                    user_id BIGINT,
                    event_date DATE,
                    pumpkins_awarded INT DEFAULT 0,
                    PRIMARY KEY (guild_id, user_id, event_date)
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS critmas_rp_session_daily (
                    guild_id BIGINT,
                    message_id BIGINT,
                    user_id BIGINT,
                    event_date DATE,
                    pumpkins_earned INT DEFAULT 0,
                    PRIMARY KEY (message_id, user_id, event_date)
                )
            """)

            cur.execute(
                "ALTER TABLE sessions "
                "ADD COLUMN IF NOT EXISTS guild_id BIGINT"
            )

            cur.execute(
                "ALTER TABLE sessions "
                "ADD COLUMN IF NOT EXISTS run_seconds DOUBLE PRECISION"
            )

            cur.execute(
                "ALTER TABLE sessions "
                "ADD COLUMN IF NOT EXISTS ended_at DOUBLE PRECISION"
            )

            cur.execute(
                "ALTER TABLE participants "
                "ADD COLUMN IF NOT EXISTS capped INT DEFAULT 0"
            )

            cur.execute(
                "ALTER TABLE participants "
                "ADD COLUMN IF NOT EXISTS last_tick DOUBLE PRECISION"
            )

            cur.execute(
                "ALTER TABLE participants "
                "ADD COLUMN IF NOT EXISTS xp_dip INT DEFAULT 0"
            )

            cur.execute(
                "ALTER TABLE participants "
                "ADD COLUMN IF NOT EXISTS gp_dip INT DEFAULT 0"
            )

            cur.execute(
                "ALTER TABLE participants "
                "ADD COLUMN IF NOT EXISTS specialist INT DEFAULT 0"
            )

            cur.execute(
                "ALTER TABLE participants "
                "ADD COLUMN IF NOT EXISTS present INT DEFAULT 1"
            )

            cur.execute("""
                UPDATE sessions
                SET run_seconds = COALESCE(
                    run_seconds,
                    0
                )
                WHERE run_seconds IS NULL
            """)

            cur.execute("""
                UPDATE participants
                SET seconds = COALESCE(
                    seconds,
                    0
                )
                WHERE seconds IS NULL
            """)

            cur.execute("""
                UPDATE participants
                SET capped = COALESCE(
                    capped,
                    0
                )
                WHERE capped IS NULL
            """)

            cur.execute("""
                UPDATE participants
                SET xp_dip = COALESCE(
                    xp_dip,
                    0
                )
                WHERE xp_dip IS NULL
            """)

            cur.execute("""
                UPDATE participants
                SET gp_dip = COALESCE(
                    gp_dip,
                    0
                )
                WHERE gp_dip IS NULL
            """)

            cur.execute("""
                UPDATE participants
                SET specialist = COALESCE(
                    specialist,
                    0
                )
                WHERE specialist IS NULL
            """)

            cur.execute("""
                UPDATE participants
                SET present = COALESCE(
                    present,
                    1
                )
                WHERE present IS NULL
            """)

            cur.execute("""
                UPDATE sessions AS s
                SET ended_at = e.ended_at
                FROM (
                    SELECT
                        session_message_id,
                        MAX(created_at) AS ended_at
                    FROM session_events
                    WHERE event_type='end'
                    GROUP BY session_message_id
                ) AS e
                WHERE
                    s.message_id = e.session_message_id
                    AND s.ended_at IS NULL
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS
                    idx_sessions_guild_ended
                ON sessions (
                    guild_id,
                    ended_at
                )
            """)

            cur.execute("""
                CREATE INDEX IF NOT EXISTS
                    idx_participants_user_message
                ON participants (
                    user_id,
                    message_id
                )
            """)

            # Knight retrain tokens are independent of Keys and Critmas currency.
            # Enrollment tokens are granted only once per user per guild;
            # six-month awards require an active, uninterrupted Knight tenure.
            cur.execute("""
                CREATE TABLE IF NOT EXISTS knight_token_accounts (
                    guild_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    current_tokens INT NOT NULL DEFAULT 0,
                    lifetime_tokens INT NOT NULL DEFAULT 0,
                    signup_awarded BOOLEAN NOT NULL DEFAULT FALSE,
                    role_active BOOLEAN NOT NULL DEFAULT FALSE,
                    role_since TIMESTAMPTZ,
                    awarded_cycles INT NOT NULL DEFAULT 0,
                    PRIMARY KEY (guild_id, user_id)
                )
            """)



ensure_schema()


# =========================
# KNIGHT — 200 KEY RETRAIN TOKEN
# Stored independently of standard Keys and Critmas currency.
# =========================
KNIGHT_ROLE_NAME = "Knight"
KNIGHT_TOKEN_EMOJI = "<:100tier:1530042149108977765>"
KNIGHT_AWARD_MONTHS = 6


def knight_has_role(member: discord.Member) -> bool:
    return any(role.name == KNIGHT_ROLE_NAME for role in member.roles)


def knight_add_months(date: datetime, months: int) -> datetime:
    """Add calendar months, clamping end-of-month dates safely."""
    month_index = date.year * 12 + date.month - 1 + months
    year, month_zero = divmod(month_index, 12)
    month = month_zero + 1
    day = min(date.day, calendar.monthrange(year, month)[1])
    return date.replace(year=year, month=month, day=day)


def knight_reconcile_role(guild_id: int, user_id: int, has_knight_role: bool) -> int:
    """Record role changes and award due tokens, without double-awarding.

    First time Knight is observed: one sign-up token.
    Each completed, continuous six-calendar-month period: one extra token.
    Rejoining Knight resets the tenure clock but does NOT give a new sign-up gift.
    Tokens remain in the wallet if the role is removed.
    """
    now = datetime.now(timezone.utc)
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO knight_token_accounts (guild_id, user_id)
                VALUES (%s, %s)
                ON CONFLICT (guild_id, user_id) DO NOTHING
            """, (guild_id, user_id))
            cur.execute("""
                SELECT signup_awarded, role_active, role_since, awarded_cycles
                FROM knight_token_accounts
                WHERE guild_id=%s AND user_id=%s
                FOR UPDATE
            """, (guild_id, user_id))
            signup_awarded, role_active, role_since, cycles = cur.fetchone()
            cycles = int(cycles or 0)

            if not has_knight_role:
                if role_active:
                    cur.execute("""
                        UPDATE knight_token_accounts
                        SET role_active=FALSE, role_since=NULL, awarded_cycles=0
                        WHERE guild_id=%s AND user_id=%s
                    """, (guild_id, user_id))
                return 0

            tokens_to_award = 0
            if not role_active:
                role_since = now
                cycles = 0
                if not signup_awarded:
                    tokens_to_award = 1
                    signup_awarded = True
            elif role_since is None:
                # Defensive repair for an incomplete role record.
                role_since = now
                cycles = 0

            # Calendar-month milestones are based on the start of THIS tenure,
            # not on the previous reward date (avoids month-end date drift).
            while knight_add_months(
                role_since, KNIGHT_AWARD_MONTHS * (cycles + 1)
            ) <= now:
                cycles += 1
                tokens_to_award += 1

            cur.execute("""
                UPDATE knight_token_accounts SET
                    current_tokens=current_tokens+%s,
                    lifetime_tokens=lifetime_tokens+%s,
                    signup_awarded=%s,
                    role_active=TRUE,
                    role_since=%s,
                    awarded_cycles=%s
                WHERE guild_id=%s AND user_id=%s
            """, (
                tokens_to_award, tokens_to_award, signup_awarded,
                role_since, cycles, guild_id, user_id,
            ))

    if tokens_to_award:
        print(
            f"Knight token auto-award: guild={guild_id}, "
            f"user={user_id}, tokens={tokens_to_award}",
            flush=True,
        )
    return tokens_to_award


def knight_get_tokens(guild_id: int, user_id: int):
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT current_tokens, lifetime_tokens,
                       role_active, role_since, awarded_cycles
                FROM knight_token_accounts
                WHERE guild_id=%s AND user_id=%s
            """, (guild_id, user_id))
            row = cur.fetchone()
    if row is None:
        return (0, 0, False, None, 0)
    return (int(row[0]), int(row[1]), bool(row[2]), row[3], int(row[4] or 0))


def knight_adjust_tokens(guild_id: int, user_id: int, delta: int) -> bool:
    """Manual awards add to lifetime; deductions never make balance negative."""
    if delta == 0:
        return False
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO knight_token_accounts (guild_id, user_id)
                VALUES (%s, %s)
                ON CONFLICT (guild_id, user_id) DO NOTHING
            """, (guild_id, user_id))
            if delta > 0:
                cur.execute("""
                    UPDATE knight_token_accounts
                    SET current_tokens=current_tokens+%s,
                        lifetime_tokens=lifetime_tokens+%s
                    WHERE guild_id=%s AND user_id=%s
                """, (delta, delta, guild_id, user_id))
            else:
                cur.execute("""
                    UPDATE knight_token_accounts
                    SET current_tokens=current_tokens-%s
                    WHERE guild_id=%s AND user_id=%s
                      AND current_tokens >= %s
                """, (-delta, guild_id, user_id, -delta))
            return cur.rowcount == 1


def knight_owners(guild_id: int) -> List[Tuple[int, int]]:
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT user_id, current_tokens
                FROM knight_token_accounts
                WHERE guild_id=%s AND current_tokens > 0
                ORDER BY current_tokens DESC, user_id ASC
            """, (guild_id,))
            return [(int(uid), int(amount)) for uid, amount in cur.fetchall()]


async def knight_sync_guild(guild: discord.Guild):
    """Reconcile ALL guild members; works across bot restarts and missed events."""
    actual_knights = set()
    async for member in guild.fetch_members(limit=None):
        if member.bot:
            continue
        if knight_has_role(member):
            actual_knights.add(member.id)
            knight_reconcile_role(guild.id, member.id, True)

    # Only deactivate old role tenures AFTER a successful complete member scan.
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT user_id FROM knight_token_accounts
                WHERE guild_id=%s AND role_active=TRUE
            """, (guild.id,))
            recorded_knights = [int(row[0]) for row in cur.fetchall()]

    for uid in recorded_knights:
        if uid not in actual_knights:
            knight_reconcile_role(guild.id, uid, False)


async def knight_award_loop():
    """Scan once on startup, then hourly for new roles and due milestones."""
    await bot.wait_until_ready()
    while not bot.is_closed():
        for guild in bot.guilds:
            try:
                await knight_sync_guild(guild)
            except Exception:
                print(
                    f"Knight token sync failed for guild={guild.id}",
                    flush=True,
                )
                traceback.print_exc()
        await asyncio.sleep(3600)


@bot.event
async def on_member_update(before: discord.Member, after: discord.Member):
    """Grant Knight enrollment immediately when the role is assigned."""
    before_knight = knight_has_role(before)
    after_knight = knight_has_role(after)
    if before_knight != after_knight and not after.bot:
        knight_reconcile_role(after.guild.id, after.id, after_knight)


@bot.event
async def on_member_remove(member: discord.Member):
    """Stop the six-month timer when someone leaves; keep their tokens."""
    knight_reconcile_role(member.guild.id, member.id, False)


# =========================
# RP REWARD RULES
# =========================
def reward_hours(
    seconds: float,
) -> int:

    return int(
        (
            max(
                0.0,
                seconds,
            )
            + 900
        )
        // 3600
    )


def xp_per_hour_for_level(
    level: int,
) -> int:

    if 2 <= level <= 4:
        return 300

    if 5 <= level <= 8:
        return 600

    if 9 <= level <= 12:
        return 800

    if 13 <= level <= 16:
        return 1000

    if 17 <= level <= 20:
        return 1200

    return 0


def gp_per_hour_for_level(
    level: int,
) -> int:

    return max(
        0,
        int(
            level
        ),
    ) * 10


# =========================
# QUEST REWARD TABLE
# =========================
QUEST_XP: Dict[
    int,
    Tuple[int, int]
] = {
    2: (600, 1200),
    3: (600, 1200),
    4: (600, 1200),

    5: (1200, 2400),
    6: (1200, 2400),
    7: (1200, 2400),
    8: (1200, 2400),

    9: (1600, 3200),
    10: (1600, 3200),
    11: (1600, 3200),
    12: (1600, 3200),

    13: (2000, 4000),
    14: (2000, 4000),
    15: (2000, 4000),
    16: (2000, 4000),

    17: (2400, 4800),
    18: (2400, 4800),
    19: (2400, 4800),
}


QUEST_GP: Dict[
    int,
    Tuple[int, int]
] = {
    2: (100, 200),
    3: (150, 300),
    4: (200, 400),

    5: (250, 500),
    6: (300, 600),
    7: (350, 700),
    8: (400, 800),

    9: (450, 900),
    10: (500, 1000),
    11: (550, 1100),
    12: (600, 1200),

    13: (650, 1300),
    14: (700, 1400),
    15: (750, 1500),
    16: (800, 1600),

    17: (850, 1700),
    18: (900, 1800),
    19: (950, 1900),

    20: (1000, 2000),
}


# =========================
# THEME
# =========================
def theme_color() -> discord.Color:

    raw = os.getenv(
        "THEME_COLOR",
        "#C9A227",
    ).lstrip("#")

    try:
        return discord.Color(
            int(
                raw,
                16,
            )
        )

    except Exception:
        return discord.Color.gold()


def apply_theme(
    embed: discord.Embed,
    *,
    footer_text_override: Optional[str] = None,
) -> discord.Embed:

    embed.color = theme_color()

    thumb = os.getenv(
        "THEME_THUMBNAIL_URL"
    )

    if thumb:
        embed.set_thumbnail(
            url=thumb
        )

    banner = os.getenv(
        "THEME_BANNER_URL"
    )

    if banner:
        embed.set_image(
            url=banner
        )

    guild_name = os.getenv(
        "THEME_NAME",
        "Adventurer’s Guild Ledger",
    )

    embed.set_author(
        name=guild_name
    )

    footer_text = (
        footer_text_override
        if footer_text_override is not None
        else os.getenv(
            "THEME_FOOTER_TEXT",
            "Stamped & filed by the Guild Registrar • Rewards granted on 45-minute marks",
        )
    )

    footer_icon = os.getenv(
        "THEME_FOOTER_ICON_URL"
    )

    if footer_icon:
        embed.set_footer(
            text=footer_text,
            icon_url=footer_icon,
        )

    else:
        embed.set_footer(
            text=footer_text
        )

    return embed


# =========================
# BOT SETUP
# =========================
intents = discord.Intents.default()
intents.guilds = True
intents.members = True
intents.message_content = True

bot = commands.Bot(
    command_prefix="!",
    intents=intents,
)
from grandmaster_marketplace import setup_marketplace

setup_marketplace(
    bot,
    db,
    apply_theme,
    RARITY_ORDER,
)


# =========================
# KEEPALIVE WEB SERVER
# =========================
async def handle_root(
    _: web.Request,
) -> web.Response:

    return web.Response(
        text="RP Tracker is running."
    )


async def handle_health(
    _: web.Request,
) -> web.Response:

    return web.Response(
        text="ok"
    )


async def start_web_server():
    port = int(
        os.getenv(
            "PORT",
            "8080",
        )
    )

    app = web.Application()

    app.router.add_get(
        "/",
        handle_root,
    )

    app.router.add_get(
        "/health",
        handle_health,
    )

    runner = web.AppRunner(
        app
    )

    await runner.setup()

    site = web.TCPSite(
        runner,
        "0.0.0.0",
        port,
    )

    await site.start()

    print(
        f"Web server listening on "
        f"0.0.0.0:{port}",
        flush=True,
    )


# =========================
# KEY HELPERS
# =========================
def keys_get(
    guild_id: int,
    user_id: int,
) -> Tuple[int, int]:

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT
                    current,
                    lifetime
                FROM keys
                WHERE
                    guild_id=%s
                    AND user_id=%s
            """, (
                guild_id,
                user_id,
            ))

            row = cur.fetchone()

    if not row:
        return 0, 0

    return (
        int(
            row[0]
            or 0
        ),
        int(
            row[1]
            or 0
        ),
    )


def keys_add(
    guild_id: int,
    user_id: int,
    amount: int,
):
    amount = int(
        amount
    )

    if amount <= 0:
        return

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO keys (
                    guild_id,
                    user_id,
                    current,
                    lifetime
                )
                VALUES (
                    %s,
                    %s,
                    %s,
                    %s
                )
                ON CONFLICT (
                    guild_id,
                    user_id
                )
                DO UPDATE SET
                    current =
                        keys.current
                        + EXCLUDED.current,
                    lifetime =
                        keys.lifetime
                        + EXCLUDED.lifetime
            """, (
                guild_id,
                user_id,
                amount,
                amount,
            ))


def keys_sub(
    guild_id: int,
    user_id: int,
    amount: int,
):
    amount = int(
        amount
    )

    if amount <= 0:
        return

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO keys (
                    guild_id,
                    user_id,
                    current,
                    lifetime
                )
                VALUES (
                    %s,
                    %s,
                    0,
                    0
                )
                ON CONFLICT (
                    guild_id,
                    user_id
                )
                DO NOTHING
            """, (
                guild_id,
                user_id,
            ))

            cur.execute("""
                UPDATE keys
                SET current = GREATEST(
                    current - %s,
                    0
                )
                WHERE
                    guild_id=%s
                    AND user_id=%s
            """, (
                amount,
                guild_id,
                user_id,
            ))


def build_key_embed(
    member: discord.Member,
    current: int,
    lifetime: int,
) -> discord.Embed:

    embed = discord.Embed(
        title=(
            f"🗝️ "
            f"{member.display_name}'s Keyring"
        ),
        description="",
        color=theme_color(),
    )

    embed.add_field(
        name="Current Keys",
        value=str(
            current
        ),
        inline=False,
    )

    embed.add_field(
        name="Lifetime Keys",
        value=str(
            lifetime
        ),
        inline=False,
    )

    key_thumb = (
        os.getenv(
            "KEY_THUMBNAIL_URL"
        )
        or os.getenv(
            "THEME_THUMBNAIL_URL"
        )
    )

    if key_thumb:
        embed.set_thumbnail(
            url=key_thumb
        )

    return apply_theme(
        embed,
        footer_text_override=(
            "Stamped & filed by "
            "the Guild Registrar"
        ),
    )


# =========================
# SPECIALIST COIN HELPERS
# =========================
def special_get(
    guild_id: int,
    user_id: int,
) -> Tuple[int, int]:

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT
                    current,
                    lifetime
                FROM specialist_coins
                WHERE
                    guild_id=%s
                    AND user_id=%s
            """, (
                guild_id,
                user_id,
            ))

            row = cur.fetchone()

    if not row:
        return 0, 0

    return (
        int(
            row[0]
            or 0
        ),
        int(
            row[1]
            or 0
        ),
    )


def special_add(
    guild_id: int,
    user_id: int,
    amount: int,
):
    amount = int(
        amount
    )

    if amount <= 0:
        return

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO specialist_coins (
                    guild_id,
                    user_id,
                    current,
                    lifetime
                )
                VALUES (
                    %s,
                    %s,
                    %s,
                    %s
                )
                ON CONFLICT (
                    guild_id,
                    user_id
                )
                DO UPDATE SET
                    current =
                        specialist_coins.current
                        + EXCLUDED.current,
                    lifetime =
                        specialist_coins.lifetime
                        + EXCLUDED.lifetime
            """, (
                guild_id,
                user_id,
                amount,
                amount,
            ))


def special_sub(
    guild_id: int,
    user_id: int,
    amount: int,
):
    amount = int(
        amount
    )

    if amount <= 0:
        return

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO specialist_coins (
                    guild_id,
                    user_id,
                    current,
                    lifetime
                )
                VALUES (
                    %s,
                    %s,
                    0,
                    0
                )
                ON CONFLICT (
                    guild_id,
                    user_id
                )
                DO NOTHING
            """, (
                guild_id,
                user_id,
            ))

            cur.execute("""
                UPDATE specialist_coins
                SET current = GREATEST(
                    current - %s,
                    0
                )
                WHERE
                    guild_id=%s
                    AND user_id=%s
            """, (
                amount,
                guild_id,
                user_id,
            ))


def build_special_embed(
    member: discord.Member,
    current: int,
    lifetime: int,
) -> discord.Embed:

    embed = discord.Embed(
        title=(
            f"🪙 "
            f"{member.display_name}'s "
            f"Specialist Purse"
        ),
        description="",
        color=theme_color(),
    )

    embed.add_field(
        name="Current Coins",
        value=str(
            current
        ),
        inline=False,
    )

    embed.add_field(
        name="Lifetime Coins",
        value=str(
            lifetime
        ),
        inline=False,
    )

    special_thumb = (
        os.getenv(
            "SPECIAL_THUMBNAIL_URL"
        )
        or os.getenv(
            "THEME_THUMBNAIL_URL"
        )
    )

    if special_thumb:
        embed.set_thumbnail(
            url=special_thumb
        )

    return apply_theme(
        embed,
        footer_text_override=(
            "Stamped & filed in "
            "the Specialist Ledger"
        ),
    )


# =========================
# NIGHTMARE BEFORE CRITMAS HELPERS
# =========================
CRITMAS_EXPIRATION_APPLIED = False


def critmas_grace_open() -> bool:
    """Existing tokens may be spent until December 8, 2026, 12:00 AM Central."""
    return datetime.now(NIGHTMARE_EVENT_TIMEZONE) < NIGHTMARE_GRACE_END


def critmas_expire_unspent_if_due():
    """Clear CURRENT tokens once the grace period ends; preserve lifetime totals.

    This is safe across restarts. It makes no changes before the deadline.
    """
    global CRITMAS_EXPIRATION_APPLIED
    if CRITMAS_EXPIRATION_APPLIED or critmas_grace_open():
        return

    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE critmas_currency
                SET pumpkins_current=0, trees_current=0
                WHERE pumpkins_current <> 0 OR trees_current <> 0
            """)
            accounts_expired = cur.rowcount

    CRITMAS_EXPIRATION_APPLIED = True
    print(
        f"Critmas grace period ended; cleared current tokens for "
        f"{accounts_expired} account(s), lifetime totals preserved.",
        flush=True,
    )


def critmas_get(guild_id: int, user_id: int) -> Tuple[int, int, int, int]:
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT pumpkins_current, pumpkins_lifetime,
                       trees_current, trees_lifetime
                FROM critmas_currency
                WHERE guild_id=%s AND user_id=%s
            """, (guild_id, user_id))
            row = cur.fetchone()
    if not row:
        return 0, 0, 0, 0
    return tuple(int(v or 0) for v in row)


def critmas_add_currency(guild_id: int, user_id: int, currency: str, amount: int):
    amount = int(amount)
    if amount <= 0:
        return
    pumpkin = amount if currency == "pumpkin" else 0
    tree = amount if currency == "tree" else 0
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO critmas_currency
                    (guild_id, user_id, pumpkins_current, pumpkins_lifetime,
                     trees_current, trees_lifetime)
                VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT (guild_id,user_id) DO UPDATE SET
                    pumpkins_current=critmas_currency.pumpkins_current+EXCLUDED.pumpkins_current,
                    pumpkins_lifetime=critmas_currency.pumpkins_lifetime+EXCLUDED.pumpkins_lifetime,
                    trees_current=critmas_currency.trees_current+EXCLUDED.trees_current,
                    trees_lifetime=critmas_currency.trees_lifetime+EXCLUDED.trees_lifetime
            """, (guild_id,user_id,pumpkin,pumpkin,tree,tree))


def critmas_spend_currency(guild_id: int, user_id: int, currency: str, amount: int) -> bool:
    amount = abs(int(amount))
    column = "pumpkins_current" if currency == "pumpkin" else "trees_current"
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO critmas_currency
                    (guild_id,user_id,pumpkins_current,pumpkins_lifetime,trees_current,trees_lifetime)
                VALUES (%s,%s,0,0,0,0)
                ON CONFLICT (guild_id,user_id) DO NOTHING
            """, (guild_id,user_id))
            cur.execute(
                f"UPDATE critmas_currency SET {column}={column}-%s "
                f"WHERE guild_id=%s AND user_id=%s AND {column}>=%s",
                (amount,guild_id,user_id,amount),
            )
            return cur.rowcount == 1


def record_critmas_threshold_crossings(cur, guild_id: int, message_id: int,
                                        user_id: int, old_seconds: float,
                                        interval_start: float, interval_end: float):
    if not NIGHTMARE_AUTOMATIC_REWARDS_ENABLED:
        return
    if interval_end <= interval_start:
        return
    new_seconds = old_seconds + (interval_end - interval_start)
    before = reward_hours(old_seconds)
    after = reward_hours(new_seconds)
    for reward_number in range(before + 1, after + 1):
        threshold = 2700.0 + ((reward_number - 1) * 3600.0)
        crossing_ts = interval_start + max(0.0, threshold - old_seconds)
        event_date = nightmare_event_date_for_timestamp(crossing_ts)
        if event_date is None:
            continue
        cur.execute("""
            INSERT INTO critmas_rp_session_daily
                (guild_id,message_id,user_id,event_date,pumpkins_earned)
            VALUES (%s,%s,%s,%s,%s)
            ON CONFLICT (message_id,user_id,event_date) DO UPDATE SET
                pumpkins_earned=critmas_rp_session_daily.pumpkins_earned+EXCLUDED.pumpkins_earned
        """, (guild_id,message_id,user_id,event_date,NIGHTMARE_RP_PUMPKINS_PER_HOUR))


def critmas_finalize_rp_pumpkins(guild_id: int, message_id: int, user_id: int) -> Tuple[int, int]:
    awarded = 0
    blocked = 0
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT event_date,pumpkins_earned
                FROM critmas_rp_session_daily
                WHERE guild_id=%s AND message_id=%s AND user_id=%s
                ORDER BY event_date
            """, (guild_id,message_id,user_id))
            buckets = cur.fetchall()
            for event_date, earned in buckets:
                earned = int(earned or 0)
                cur.execute("""
                    INSERT INTO critmas_rp_daily (guild_id,user_id,event_date,pumpkins_awarded)
                    VALUES (%s,%s,%s,0)
                    ON CONFLICT (guild_id,user_id,event_date) DO NOTHING
                """, (guild_id,user_id,event_date))
                cur.execute("""
                    SELECT pumpkins_awarded FROM critmas_rp_daily
                    WHERE guild_id=%s AND user_id=%s AND event_date=%s
                    FOR UPDATE
                """, (guild_id,user_id,event_date))
                used = int(cur.fetchone()[0] or 0)
                actual = min(earned, max(0, NIGHTMARE_RP_PUMPKIN_DAILY_CAP-used))
                blocked += earned-actual
                if actual:
                    cur.execute("""
                        UPDATE critmas_rp_daily SET pumpkins_awarded=pumpkins_awarded+%s
                        WHERE guild_id=%s AND user_id=%s AND event_date=%s
                    """, (actual,guild_id,user_id,event_date))
                    awarded += actual
            if awarded:
                cur.execute("""
                    INSERT INTO critmas_currency
                        (guild_id,user_id,pumpkins_current,pumpkins_lifetime,trees_current,trees_lifetime)
                    VALUES (%s,%s,%s,%s,0,0)
                    ON CONFLICT (guild_id,user_id) DO UPDATE SET
                        pumpkins_current=critmas_currency.pumpkins_current+EXCLUDED.pumpkins_current,
                        pumpkins_lifetime=critmas_currency.pumpkins_lifetime+EXCLUDED.pumpkins_lifetime
                """, (guild_id,user_id,awarded,awarded))
            cur.execute("""
                DELETE FROM critmas_rp_session_daily
                WHERE guild_id=%s AND message_id=%s AND user_id=%s
            """, (guild_id,message_id,user_id))
    return awarded, blocked


def build_critmas_embed(member: discord.Member) -> discord.Embed:
    pc, pl, tc, tl = critmas_get(member.guild.id, member.id)
    embed = discord.Embed(title=f"🎃🎄 {member.display_name}'s Critmas Ledger", color=theme_color())
    embed.add_field(name="Current", value=f"🎃 **{pc}**\n🎄 **{tc}**\nCombined: **{pc+tc}/100**", inline=False)
    embed.add_field(name="Lifetime Earned", value=f"🎃 **{pl}**\n🎄 **{tl}**", inline=False)
    footer = (
        "Critmas ended • Spend remaining tokens by Dec 7, 11:59 PM Central"
        if critmas_grace_open()
        else "Critmas closed • Unspent tokens expired • Lifetime totals retained"
    )
    return apply_theme(embed, footer_text_override=footer)


# =========================
# SESSION EVENT HELPERS
# =========================
def log_session_event(
    session_message_id: int,
    event_type: str,
    event_message_id: int,
    channel_id: int,
    guild_id: int,
):
    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO session_events (
                    session_message_id,
                    event_type,
                    event_message_id,
                    channel_id,
                    guild_id,
                    created_at
                )
                VALUES (
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s
                )
            """, (
                session_message_id,
                event_type,
                event_message_id,
                channel_id,
                guild_id,
                time.time(),
            ))


def get_session_events(
    session_message_id: int,
) -> List[
    Tuple[
        str,
        int,
        int,
        int,
    ]
]:

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT
                    event_type,
                    event_message_id,
                    channel_id,
                    guild_id
                FROM session_events
                WHERE session_message_id=%s
                ORDER BY
                    created_at ASC,
                    id ASC
            """, (
                session_message_id,
            ))

            rows = cur.fetchall()

    return [
        (
            str(
                event_type
            ),
            int(
                event_message_id
            ),
            int(
                channel_id
            ),
            int(
                guild_id
            ),
        )
        for (
            event_type,
            event_message_id,
            channel_id,
            guild_id,
        ) in rows
    ]


def build_jump_link(
    guild_id: int,
    channel_id: int,
    message_id: int,
) -> str:

    return (
        f"https://discord.com/channels/"
        f"{guild_id}/"
        f"{channel_id}/"
        f"{message_id}"
    )


def split_discord_lines(
    header: str,
    lines: List[str],
    limit: int = 1900,
) -> List[str]:

    chunks: List[str] = []
    current = header

    for line in lines:
        addition = (
            "\n" + line
            if current
            else line
        )

        if (
            len(
                current
            )
            + len(
                addition
            )
            > limit
        ):
            if current:
                chunks.append(
                    current
                )

            current = line

        else:
            current += addition

    if current:
        chunks.append(
            current
        )

    return chunks


# =========================
# SESSION HELPERS
# =========================
def get_session(
    message_id: int,
) -> Tuple[
    int,
    Optional[float],
    float,
    Optional[int],
    Optional[int],
]:

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT
                    state,
                    started_at,
                    COALESCE(
                        run_seconds,
                        0
                    ),
                    channel_id,
                    guild_id
                FROM sessions
                WHERE message_id=%s
            """, (
                message_id,
            ))

            row = cur.fetchone()

    if not row:
        return (
            0,
            None,
            0.0,
            None,
            None,
        )

    state = int(
        row[0]
        or 0
    )

    started_at = (
        float(
            row[1]
        )
        if row[1] is not None
        else None
    )

    run_seconds = float(
        row[2]
        or 0.0
    )

    channel_id = (
        int(
            row[3]
        )
        if row[3] is not None
        else None
    )

    guild_id = (
        int(
            row[4]
        )
        if row[4] is not None
        else None
    )

    return (
        state,
        started_at,
        run_seconds,
        channel_id,
        guild_id,
    )


def list_participants(
    message_id: int,
) -> List[
    Tuple[
        int,
        str,
        int,
        float,
        int,
        int,
        int,
        int,
    ]
]:

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT
                    user_id,
                    character,
                    level,
                    COALESCE(
                        seconds,
                        0
                    ),
                    COALESCE(
                        capped,
                        0
                    ),
                    COALESCE(
                        xp_dip,
                        0
                    ),
                    COALESCE(
                        gp_dip,
                        0
                    ),
                    COALESCE(
                        specialist,
                        0
                    )
                FROM participants
                WHERE message_id=%s
                ORDER BY user_id
            """, (
                message_id,
            ))

            rows = cur.fetchall()

    return [
        (
            int(
                uid
            ),
            str(
                ch
            ),
            int(
                lvl
            ),
            float(
                secs
            ),
            int(
                cap
            ),
            int(
                xd
            ),
            int(
                gd
            ),
            int(
                spec
            ),
        )
        for (
            uid,
            ch,
            lvl,
            secs,
            cap,
            xd,
            gd,
            spec,
        ) in rows
    ]


def session_elapsed_seconds(
    message_id: int,
) -> float:

    (
        state,
        started_at,
        run_seconds,
        _,
        _,
    ) = get_session(
        message_id
    )

    if (
        state == 1
        and started_at is not None
    ):
        return (
            run_seconds
            + max(
                0.0,
                time.time()
                - started_at,
            )
        )

    return run_seconds


def fmt_hm(
    seconds: float,
) -> str:

    seconds = max(
        0.0,
        seconds,
    )

    h = int(
        seconds
        // 3600
    )

    m = int(
        (
            seconds
            % 3600
        )
        // 60
    )

    return (
        f"{h}h "
        f"{m}m"
    )


def state_label(
    state: int,
) -> str:

    if state == 1:
        return "🟢 Active"

    if state == 2:
        return "🟡 Paused"

    return "⚪ Not Started"


def tracker_url(
    guild_id: int,
    channel_id: int,
    message_id: int,
) -> str:

    return (
        f"https://discord.com/channels/"
        f"{guild_id}/"
        f"{channel_id}/"
        f"{message_id}"
    )


def build_embed(
    message_id: int,
) -> discord.Embed:

    (
        state,
        _,
        _,
        _,
        _,
    ) = get_session(
        message_id
    )

    elapsed = session_elapsed_seconds(
        message_id
    )

    parts = list_participants(
        message_id
    )

    embed = discord.Embed(
        title=(
            "📜 The Grandmaster's Guild "
            "— RP Session Log"
        ),
        description=(
            "The registrar’s record of "
            "attendance and session time."
        ),
    )

    embed.add_field(
        name="Status",
        value=state_label(
            state
        ),
        inline=True,
    )

    embed.add_field(
        name="Session Time",
        value=(
            f"⏳ **"
            f"{fmt_hm(elapsed)}"
            f"**"
        ),
        inline=True,
    )

    if parts:
        roster_lines = []

        for (
            uid,
            char,
            lvl,
            _secs,
            cap,
            reward_dip,
            gp_dip,
            specialist,
        ) in parts:

            tags = []

            if specialist:
                tags.append(
                    "Specialist"
                )

                if reward_dip == 1:
                    tags.append(
                        "🪙 DIP"
                    )

                elif reward_dip == 2:
                    tags.append(
                        "🪙 DOUBLE DIP"
                    )

                level_text = (
                    "Specialist"
                )

            else:
                if cap:
                    tags.append(
                        "Capped"
                    )

                if (
                    not DOUBLE_RP_EVENT_ACTIVE
                    and reward_dip
                ):
                    tags.append(
                        "XP DIP"
                    )

                level_text = (
                    f"lvl {lvl}"
                )

            if (
                not DOUBLE_RP_EVENT_ACTIVE
                and gp_dip
            ):
                tags.append(
                    "GP DIP"
                )

            suffix = (
                f" *("
                f"{', '.join(tags)}"
                f")*"
                if tags
                else ""
            )

            roster_lines.append(
                f"<@{uid}> — "
                f"**{char}** "
                f"({level_text})"
                f"{suffix}"
            )

        roster = "\n".join(
            roster_lines
        )

    else:
        roster = (
            "*No adventurers "
            "signed in yet.*"
        )

    embed.add_field(
        name="Roster",
        value=roster[:1024],
        inline=False,
    )

    reward_rule = (
        "Earn **1 hour** at **00:45**, "
        "**2 hours** at **01:45**, etc.\n"
        "**Standard:** XP/hr by level • "
        "GP/hr: level × 10\n"
        "**Capped / Level 20:** 🗝️/hr\n"
        "**Specialist:** 2🪙 + 200 gp/hr • "
        "DIP: 4🪙/hr • "
        "Double DIP: 6🪙/hr"
    )

    if nightmare_event_active():
        reward_rule += (
            "\n\n🎃 **Nightmare Before Critmas:** "
            "Earn **1 🎃 per rewarded RP hour**, up to **5 🎃 per Central day**."
        )

    if DOUBLE_RP_EVENT_ACTIVE:
        reward_rule += (
            "\n\n🎉 **Vamp's B'Day Bash Active:** "
            "RP **XP and GP are automatically doubled**. "
            "Reward and GP dips are disabled."
        )

    embed.add_field(
        name="Reward Rule",
        value=reward_rule,
        inline=False,
    )

    return apply_theme(
        embed
    )


def build_rp_status_announcement(
    action: str,
    actor: discord.abc.User,
    message_id: int,
) -> discord.Embed:

    (
        state,
        _,
        _,
        _,
        _,
    ) = get_session(
        message_id
    )

    elapsed = session_elapsed_seconds(
        message_id
    )

    titles = {
        "start": "▶️ RP Session Started",
        "pause": "⏸ RP Session Paused",
        "resume": "⏵ RP Session Resumed",
        "end": "🏁 RP Session Ended",
    }

    descriptions = {
        "start": (
            "The Grandmaster has marked "
            "this RP as officially underway."
        ),
        "pause": (
            "The Grandmaster has temporarily "
            "halted this RP."
        ),
        "resume": (
            "The Grandmaster has declared "
            "this RP active once more."
        ),
        "end": (
            "The Grandmaster has formally "
            "closed this RP session."
        ),
    }

    embed = discord.Embed(
        title=titles.get(
            action,
            "📜 RP Session Update",
        ),
        description=descriptions.get(
            action,
            "The status of this RP has changed.",
        ),
        color=theme_color(),
    )

    embed.add_field(
        name="Status",
        value=state_label(
            state
        ),
        inline=True,
    )

    embed.add_field(
        name="Session Time",
        value=(
            f"⏳ **"
            f"{fmt_hm(elapsed)}"
            f"**"
        ),
        inline=True,
    )

    embed.add_field(
        name="Filed By",
        value=actor.mention,
        inline=False,
    )

    return apply_theme(
        embed,
        footer_text_override=(
            "Filed in the Guild Ledger"
        ),
    )


async def post_rp_status_announcement(
    channel: discord.abc.Messageable,
    action: str,
    actor: discord.abc.User,
    session_message_id: int,
):
    try:
        embed = build_rp_status_announcement(
            action,
            actor,
            session_message_id,
        )

        msg = await channel.send(
            embed=embed
        )

        guild = getattr(
            channel,
            "guild",
            None,
        )

        channel_id = getattr(
            channel,
            "id",
            None,
        )

        guild_id = getattr(
            guild,
            "id",
            None,
        )

        if (
            channel_id is not None
            and guild_id is not None
        ):
            log_session_event(
                session_message_id=(
                    session_message_id
                ),
                event_type=action,
                event_message_id=msg.id,
                channel_id=channel_id,
                guild_id=guild_id,
            )

        return msg

    except Exception:
        print(
            "Failed to post RP status announcement",
            flush=True,
        )

        traceback.print_exc()

        return None


async def update_tracker_message(
    message_id: int,
):
    (
        _,
        _,
        _,
        channel_id,
        _,
    ) = get_session(
        message_id
    )

    if not channel_id:
        return

    channel = bot.get_channel(
        channel_id
    )

    if channel is None:
        try:
            channel = await bot.fetch_channel(
                channel_id
            )

        except Exception:
            return

    if (
        isinstance(
            channel,
            discord.Thread,
        )
        and channel.archived
    ):
        return

    try:
        msg = await channel.fetch_message(
            message_id
        )

    except Exception:
        return

    view = RPView(
        message_id
    )

    try:
        await msg.edit(
            embed=build_embed(
                message_id
            ),
            view=view,
        )

        bot.add_view(
            view
        )

    except discord.HTTPException as e:
        if getattr(
            e,
            "code",
            None,
        ) == 50083:
            return

        if getattr(
            e,
            "status",
            None,
        ) in (
            502,
            503,
            504,
        ):
            print(
                (
                    "Skipping temporary Discord API "
                    f"error while updating tracker "
                    f"{message_id}: {e}"
                ),
                flush=True,
            )
            return

        raise

    except discord.DiscordServerError as e:
        print(
            (
                "Skipping temporary Discord "
                f"server error while updating "
                f"tracker {message_id}: {e}"
            ),
            flush=True,
        )
        return

    except Exception as e:
        err_text = str(
            e
        ).lower()

        transient_markers = (
            "connection reset by peer",
            "service unavailable",
            "upstream connect error",
            "disconnect/reset before headers",
            "remote connection failure",
            "overflow",
        )

        if any(
            marker in err_text
            for marker in transient_markers
        ):
            print(
                (
                    "Skipping temporary network "
                    f"error while updating tracker "
                    f"{message_id}: {e}"
                ),
                flush=True,
            )
            return

        raise


# =========================
# TIME TICKER
# =========================
def tick_running_sessions():
    now = time.time()

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT message_id
                FROM sessions
                WHERE state=1
            """)

            running_ids = [
                int(
                    r[0]
                )
                for r in cur.fetchall()
            ]

            for mid in running_ids:

                cur.execute("""
                    SELECT
                        user_id,
                        last_tick,
                        seconds
                    FROM participants
                    WHERE
                        message_id=%s
                        AND present=1
                        AND last_tick IS NOT NULL
                        AND last_tick >= 0
                """, (
                    mid,
                ))

                rows = cur.fetchall()

                for (
                    uid,
                    last_tick,
                    secs,
                ) in rows:

                    delta = max(
                        0.0,
                        now
                        - float(
                            last_tick
                        ),
                    )

                    old_secs = float(
                        secs
                        or 0
                    )

                    # Record each newly crossed RP reward threshold against
                    # the Central calendar date on which it was crossed.
                    cur.execute(
                        "SELECT guild_id FROM sessions WHERE message_id=%s",
                        (mid,),
                    )
                    guild_row = cur.fetchone()
                    if guild_row and guild_row[0] is not None:
                        record_critmas_threshold_crossings(
                            cur,
                            int(guild_row[0]),
                            mid,
                            int(uid),
                            old_secs,
                            float(last_tick),
                            now,
                        )

                    new_secs = old_secs + delta

                    cur.execute("""
                        UPDATE participants
                        SET
                            seconds=%s,
                            last_tick=%s
                        WHERE
                            message_id=%s
                            AND user_id=%s
                            AND present=1
                    """, (
                        new_secs,
                        now,
                        mid,
                        int(
                            uid
                        ),
                    ))


async def ticker_loop():
    while True:
        try:
            # Automatically expire unused event currency at the grace deadline.
            critmas_expire_unspent_if_due()
            tick_running_sessions()

            with db() as conn:
                with conn.cursor() as cur:

                    cur.execute("""
                        SELECT message_id
                        FROM sessions
                        WHERE state=1
                    """)

                    mids = [
                        int(
                            r[0]
                        )
                        for r in cur.fetchall()
                    ]

            for mid in mids:
                try:
                    await update_tracker_message(
                        mid
                    )

                except Exception:
                    print(
                        (
                            "Ticker update failed "
                            f"for message_id={mid}"
                        ),
                        flush=True,
                    )

                    traceback.print_exc()

        except Exception:
            print(
                "Ticker loop error:",
                flush=True,
            )

            traceback.print_exc()

        await asyncio.sleep(
            15
        )


# =========================
# JOIN MODAL
# =========================
class JoinModal(
    discord.ui.Modal,
    title="Adventurer Sign-In",
):
    name = discord.ui.TextInput(
        label="Character Name",
        max_length=64,
    )

    level = discord.ui.TextInput(
        label="Level (1-21)",
        max_length=2,
        placeholder="21 = Specialist",
    )

    capped = discord.ui.TextInput(
        label="Capped? (yes/no)",
        required=False,
        max_length=5,
        placeholder="no",
    )

    xp_dip = discord.ui.TextInput(
        label=(
            "Reward DIP? "
            "(no/dip/double dip)"
        ),
        required=False,
        max_length=10,
        placeholder="no",
    )

    gp_dip = discord.ui.TextInput(
        label="GP DIP? (yes/no)",
        required=False,
        max_length=5,
        placeholder="no",
    )

    def __init__(
        self,
        message_id: int,
    ):
        super().__init__()

        self.message_id = (
            message_id
        )

    @staticmethod
    def _is_yes(
        val: Optional[str],
    ) -> int:

        raw = (
            str(
                val
            ).strip().lower()
            if val
            else "no"
        )

        return (
            1
            if raw in (
                "y",
                "yes",
                "true",
                "1",
                "dip",
            )
            else 0
        )

    @staticmethod
    def _parse_reward_dip(
        val: Optional[str],
    ) -> Optional[int]:

        raw = (
            str(
                val
            ).strip().lower()
            if val
            else "no"
        )

        if raw in (
            "",
            "n",
            "no",
            "none",
            "false",
            "0",
        ):
            return 0

        if raw in (
            "y",
            "yes",
            "dip",
            "single dip",
            "1",
        ):
            return 1

        if raw in (
            "double",
            "double dip",
            "doubledip",
            "dd",
            "2",
        ):
            return 2

        return None

    async def on_submit(
        self,
        interaction: discord.Interaction,
    ):
        try:
            lvl = int(
                str(
                    self.level.value
                ).strip()
            )

            if not 1 <= lvl <= 21:
                raise ValueError

        except ValueError:
            await interaction.response.send_message(
                (
                    "❌ Level must be a number "
                    "from `1` to `21`.\n"
                    "`21` represents a Specialist character."
                ),
                ephemeral=True,
            )
            return

        is_specialist = (
            1
            if lvl == 21
            else 0
        )

        cname = str(
            self.name.value
        ).strip()

        if not cname:
            await interaction.response.send_message(
                "❌ Character name can’t be empty.",
                ephemeral=True,
            )
            return

        is_capped = self._is_yes(
            self.capped.value
        )

        reward_dip = self._parse_reward_dip(
            self.xp_dip.value
        )

        if reward_dip is None:
            await interaction.response.send_message(
                (
                    "❌ Reward DIP must be "
                    "`no`, `dip`, or `double dip`."
                ),
                ephemeral=True,
            )
            return

        if (
            not is_specialist
            and reward_dip == 2
        ):
            await interaction.response.send_message(
                (
                    "❌ Double DIP is only "
                    "available to Specialist characters."
                ),
                ephemeral=True,
            )
            return

        if is_specialist:
            is_capped = 0

        if is_capped:
            reward_dip = 0

        if DOUBLE_RP_EVENT_ACTIVE:
            has_reward_dip = 0
            has_gp_dip = 0

        else:
            has_reward_dip = (
                reward_dip
            )

            has_gp_dip = self._is_yes(
                self.gp_dip.value
            )

        now = time.time()

        (
            state,
            _,
            _,
            _,
            _,
        ) = get_session(
            self.message_id
        )

        with db() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    SELECT
                        COALESCE(
                            seconds,
                            0
                        )
                    FROM participants
                    WHERE
                        message_id=%s
                        AND user_id=%s
                """, (
                    self.message_id,
                    interaction.user.id,
                ))

                row = cur.fetchone()

                prev_secs = (
                    float(
                        row[0]
                    )
                    if row
                    else 0.0
                )

                cur.execute("""
                    INSERT INTO participants (
                        message_id,
                        user_id,
                        character,
                        level,
                        seconds,
                        last_tick,
                        capped,
                        xp_dip,
                        gp_dip,
                        specialist,
                        present
                    )
                    VALUES (
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        %s,
                        1
                    )
                    ON CONFLICT (
                        message_id,
                        user_id
                    )
                    DO UPDATE SET
                        character =
                            EXCLUDED.character,
                        level =
                            EXCLUDED.level,
                        seconds =
                            EXCLUDED.seconds,
                        last_tick =
                            EXCLUDED.last_tick,
                        capped =
                            EXCLUDED.capped,
                        xp_dip =
                            EXCLUDED.xp_dip,
                        gp_dip =
                            EXCLUDED.gp_dip,
                        specialist =
                            EXCLUDED.specialist,
                        present = 1
                """, (
                    self.message_id,
                    interaction.user.id,
                    cname,
                    lvl,
                    prev_secs,
                    (
                        now
                        if state == 1
                        else None
                    ),
                    is_capped,
                    has_reward_dip,
                    has_gp_dip,
                    is_specialist,
                ))

        tags = []

        if is_specialist:
            tags.append(
                "Specialist"
            )

            if has_reward_dip == 1:
                tags.append(
                    "🪙 DIP"
                )

            elif has_reward_dip == 2:
                tags.append(
                    "🪙 DOUBLE DIP"
                )

        elif is_capped:
            tags.append(
                "Capped: 🗝️/hr"
            )

        elif has_reward_dip:
            tags.append(
                "XP DIP"
            )

        if has_gp_dip:
            tags.append(
                "GP DIP"
            )

        tag_txt = (
            f" *("
            f"{', '.join(tags)}"
            f")*"
            if tags
            else ""
        )

        display_level = (
            "Specialist"
            if is_specialist
            else f"lvl {lvl}"
        )

        if DOUBLE_RP_EVENT_ACTIVE:
            await interaction.response.send_message(
                (
                    f"✅ Signed in: **{cname}** "
                    f"({display_level}){tag_txt}\n\n"
                    "🎉 **Vamp's B'Day Bash Active:** "
                    "RP **XP and GP are automatically doubled**.\n"
                    "Reward and GP dips are disabled "
                    "during the event."
                ),
                ephemeral=True,
            )

        else:
            await interaction.response.send_message(
                (
                    f"✅ Signed in: **{cname}** "
                    f"({display_level}){tag_txt}"
                ),
                ephemeral=True,
            )

        await update_tracker_message(
            self.message_id
        )


# =========================
# VIEW
# =========================
class EndConfirmModal(
    discord.ui.Modal,
    title="Confirm RP End",
):
    confirm = discord.ui.TextInput(
        label=(
            'Type "yes" to end '
            "the RP for EVERYONE"
        ),
        placeholder="yes",
        max_length=10,
    )

    def __init__(
        self,
        message_id: int,
    ):
        super().__init__()

        self.message_id = (
            message_id
        )

    async def on_submit(
        self,
        interaction: discord.Interaction,
    ):
        if (
            str(
                self.confirm.value
            ).strip().lower()
            != "yes"
        ):
            await interaction.response.send_message(
                (
                    "❌ RP end cancelled. "
                    "You must type `yes` exactly."
                ),
                ephemeral=True,
            )
            return

        await end_session_and_post_rewards(
            interaction,
            self.message_id,
        )


class EndConfirmView(
    discord.ui.View,
):
    def __init__(
        self,
        message_id: int,
    ):
        super().__init__(
            timeout=60
        )

        self.message_id = (
            message_id
        )

    @discord.ui.button(
        label="Confirm End RP",
        style=discord.ButtonStyle.danger,
    )
    async def confirm_end(
        self,
        interaction: discord.Interaction,
        button: discord.ui.Button,
    ):
        await interaction.response.send_modal(
            EndConfirmModal(
                self.message_id
            )
        )


class RPView(
    discord.ui.View,
):
    def __init__(
        self,
        message_id: int,
    ):
        super().__init__(
            timeout=None
        )

        self.message_id = (
            message_id
        )

        self.join_btn = discord.ui.Button(
            label="✅ Join",
            style=discord.ButtonStyle.success,
            custom_id=(
                f"rp_join:{message_id}"
            ),
            row=0,
        )

        self.leave_btn = discord.ui.Button(
            label="⏹ Leave",
            style=discord.ButtonStyle.secondary,
            custom_id=(
                f"rp_leave:{message_id}"
            ),
            row=0,
        )

        self.rejoin_btn = discord.ui.Button(
            label="🔁 Rejoin",
            style=discord.ButtonStyle.secondary,
            custom_id=(
                f"rp_rejoin:{message_id}"
            ),
            row=0,
        )

        self.start_btn = discord.ui.Button(
            label="▶️ Start",
            style=discord.ButtonStyle.primary,
            custom_id=(
                f"rp_start:{message_id}"
            ),
            row=1,
        )

        self.pause_btn = discord.ui.Button(
            label="⏸ Pause",
            style=discord.ButtonStyle.secondary,
            custom_id=(
                f"rp_pause:{message_id}"
            ),
            row=1,
        )

        self.resume_btn = discord.ui.Button(
            label="⏵ Resume",
            style=discord.ButtonStyle.success,
            custom_id=(
                f"rp_resume:{message_id}"
            ),
            row=1,
        )

        self.end_btn = discord.ui.Button(
            label="🏁 End",
            style=discord.ButtonStyle.danger,
            custom_id=(
                f"rp_end:{message_id}"
            ),
            row=2,
        )

        self.join_btn.callback = (
            self.join_cb
        )

        self.leave_btn.callback = (
            self.leave_cb
        )

        self.rejoin_btn.callback = (
            self.rejoin_cb
        )

        self.start_btn.callback = (
            self.start_cb
        )

        self.pause_btn.callback = (
            self.pause_cb
        )

        self.resume_btn.callback = (
            self.resume_cb
        )

        self.end_btn.callback = (
            self.end_cb
        )

        for button in (
            self.join_btn,
            self.leave_btn,
            self.rejoin_btn,
            self.start_btn,
            self.pause_btn,
            self.resume_btn,
            self.end_btn,
        ):
            self.add_item(
                button
            )

    async def join_cb(
        self,
        interaction: discord.Interaction,
    ):
        await interaction.response.send_modal(
            JoinModal(
                self.message_id
            )
        )

    async def leave_cb(
        self,
        interaction: discord.Interaction,
    ):
        now = time.time()

        with db() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    SELECT
                        last_tick,
                        seconds
                    FROM participants
                    WHERE
                        message_id=%s
                        AND user_id=%s
                """, (
                    self.message_id,
                    interaction.user.id,
                ))

                row = cur.fetchone()

                if not row:
                    await interaction.response.send_message(
                        "You haven’t joined this RP yet.",
                        ephemeral=True,
                    )
                    return

                last_tick = (
                    row[0]
                )

                secs = float(
                    row[1]
                    or 0.0
                )

                if (
                    last_tick is not None
                    and float(
                        last_tick
                    ) >= 0
                ):
                    old_secs = secs
                    cur.execute(
                        "SELECT guild_id FROM sessions WHERE message_id=%s",
                        (self.message_id,),
                    )
                    guild_row = cur.fetchone()
                    if guild_row and guild_row[0] is not None:
                        record_critmas_threshold_crossings(
                            cur, int(guild_row[0]), self.message_id,
                            interaction.user.id, old_secs,
                            float(last_tick), now,
                        )
                    secs += max(0.0, now - float(last_tick))

                cur.execute("""
                    UPDATE participants
                    SET
                        seconds=%s,
                        last_tick=NULL,
                        present=0
                    WHERE
                        message_id=%s
                        AND user_id=%s
                """, (
                    secs,
                    self.message_id,
                    interaction.user.id,
                ))

        await interaction.response.send_message(
            (
                "⏹ You’ve left. "
                "Your personal RP timer is stopped."
            ),
            ephemeral=True,
        )

        await update_tracker_message(
            self.message_id
        )

    async def rejoin_cb(
        self,
        interaction: discord.Interaction,
    ):
        (
            state,
            _,
            _,
            _,
            _,
        ) = get_session(
            self.message_id
        )

        with db() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    SELECT 1
                    FROM participants
                    WHERE
                        message_id=%s
                        AND user_id=%s
                """, (
                    self.message_id,
                    interaction.user.id,
                ))

                exists = (
                    cur.fetchone()
                    is not None
                )

                if not exists:
                    await interaction.response.send_message(
                        (
                            "You haven’t joined yet. "
                            "Click **✅ Join** first."
                        ),
                        ephemeral=True,
                    )
                    return

                if state != 1:
                    cur.execute("""
                        UPDATE participants
                        SET
                            last_tick=NULL,
                            present=1
                        WHERE
                            message_id=%s
                            AND user_id=%s
                    """, (
                        self.message_id,
                        interaction.user.id,
                    ))

                    await interaction.response.send_message(
                        (
                            "You’re marked present, "
                            "but the session isn’t running."
                        ),
                        ephemeral=True,
                    )

                    await update_tracker_message(
                        self.message_id
                    )

                    return

                now = time.time()

                cur.execute("""
                    UPDATE participants
                    SET
                        last_tick=%s,
                        present=1
                    WHERE
                        message_id=%s
                        AND user_id=%s
                """, (
                    now,
                    self.message_id,
                    interaction.user.id,
                ))

        await interaction.response.send_message(
            (
                "🔁 You’re back in. "
                "Your timer is running again."
            ),
            ephemeral=True,
        )

        await update_tracker_message(
            self.message_id
        )

    async def start_cb(
        self,
        interaction: discord.Interaction,
    ):
        (
            state,
            _,
            run_seconds,
            _,
            _,
        ) = get_session(
            self.message_id
        )

        if state == 1:
            await interaction.response.send_message(
                "Already running.",
                ephemeral=True,
            )
            return

        now = time.time()

        with db() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    INSERT INTO sessions (
                        message_id,
                        state,
                        started_at,
                        run_seconds,
                        channel_id,
                        guild_id
                    )
                    VALUES (
                        %s,
                        0,
                        NULL,
                        0,
                        %s,
                        %s
                    )
                    ON CONFLICT (
                        message_id
                    )
                    DO NOTHING
                """, (
                    self.message_id,
                    interaction.channel_id,
                    interaction.guild_id,
                ))

                cur.execute("""
                    UPDATE sessions
                    SET
                        state=1,
                        started_at=%s,
                        channel_id=%s,
                        guild_id=%s,
                        run_seconds=%s,
                        ended_at=NULL
                    WHERE message_id=%s
                """, (
                    now,
                    interaction.channel_id,
                    interaction.guild_id,
                    float(
                        run_seconds
                        or 0.0
                    ),
                    self.message_id,
                ))

                cur.execute("""
                    UPDATE participants
                    SET last_tick=%s
                    WHERE
                        message_id=%s
                        AND present=1
                """, (
                    now,
                    self.message_id,
                ))

        await interaction.response.send_message(
            (
                "▶️ Session started. "
                "The guild clock is running."
            ),
            ephemeral=True,
        )

        if interaction.channel is not None:
            await post_rp_status_announcement(
                interaction.channel,
                "start",
                interaction.user,
                self.message_id,
            )

        await update_tracker_message(
            self.message_id
        )

    async def pause_cb(
        self,
        interaction: discord.Interaction,
    ):
        (
            state,
            started_at,
            run_seconds,
            _,
            _,
        ) = get_session(
            self.message_id
        )

        if (
            state != 1
            or started_at is None
        ):
            await interaction.response.send_message(
                "Not currently running.",
                ephemeral=True,
            )
            return

        tick_running_sessions()

        now = time.time()

        new_run = (
            float(
                run_seconds
                or 0.0
            )
            + max(
                0.0,
                now
                - started_at,
            )
        )

        with db() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    UPDATE sessions
                    SET
                        state=2,
                        started_at=NULL,
                        run_seconds=%s
                    WHERE message_id=%s
                """, (
                    new_run,
                    self.message_id,
                ))

                cur.execute("""
                    UPDATE participants
                    SET last_tick=-1
                    WHERE
                        message_id=%s
                        AND present=1
                        AND last_tick IS NOT NULL
                """, (
                    self.message_id,
                ))

        await interaction.response.send_message(
            "⏸ Session paused. Quills down.",
            ephemeral=True,
        )

        if interaction.channel is not None:
            await post_rp_status_announcement(
                interaction.channel,
                "pause",
                interaction.user,
                self.message_id,
            )

        await update_tracker_message(
            self.message_id
        )

    async def resume_cb(
        self,
        interaction: discord.Interaction,
    ):
        (
            state,
            _,
            run_seconds,
            _,
            _,
        ) = get_session(
            self.message_id
        )

        if state != 2:
            await interaction.response.send_message(
                "Not currently paused.",
                ephemeral=True,
            )
            return

        now = time.time()

        with db() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    UPDATE sessions
                    SET
                        state=1,
                        started_at=%s,
                        run_seconds=%s
                    WHERE message_id=%s
                """, (
                    now,
                    float(
                        run_seconds
                        or 0.0
                    ),
                    self.message_id,
                ))

                cur.execute("""
                    UPDATE participants
                    SET last_tick=%s
                    WHERE
                        message_id=%s
                        AND present=1
                        AND last_tick=-1
                """, (
                    now,
                    self.message_id,
                ))

        await interaction.response.send_message(
            (
                "⏵ Session resumed. "
                "The guild clock continues."
            ),
            ephemeral=True,
        )

        if interaction.channel is not None:
            await post_rp_status_announcement(
                interaction.channel,
                "resume",
                interaction.user,
                self.message_id,
            )

        await update_tracker_message(
            self.message_id
        )

    async def end_cb(
        self,
        interaction: discord.Interaction,
    ):
        embed = discord.Embed(
            title="⚠️ End RP Confirmation",
            description=(
                "**Are you sure you want to end "
                "the RP for EVERYONE?**\n\n"
                "This will close the ledger "
                "and generate rewards.\n"
                "Click the button below, then "
                "type `yes` to confirm."
            ),
            color=discord.Color.red(),
        )

        await interaction.response.send_message(
            embed=embed,
            view=EndConfirmView(
                self.message_id
            ),
            ephemeral=True,
        )


# =========================
# END SESSION CORE
# =========================
async def end_session_and_post_rewards(
    interaction: discord.Interaction,
    message_id: int,
):
    if not interaction.response.is_done():
        await interaction.response.defer(
            thinking=False
        )

    (
        state,
        started_at,
        run_seconds,
        channel_id,
        guild_id,
    ) = get_session(
        message_id
    )

    if (
        not channel_id
        or not guild_id
    ):
        try:
            await interaction.followup.send(
                (
                    "❌ Could not locate this "
                    "session in the ledger."
                ),
                ephemeral=True,
            )

        except Exception:
            pass

        return

    if (
        state == 1
        and started_at is not None
    ):
        tick_running_sessions()

        now = time.time()

        run_seconds = (
            float(
                run_seconds
                or 0.0
            )
            + max(
                0.0,
                now
                - started_at,
            )
        )

    ended_at = time.time()

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                UPDATE sessions
                SET
                    state=0,
                    started_at=NULL,
                    run_seconds=%s,
                    ended_at=%s
                WHERE message_id=%s
            """, (
                float(
                    run_seconds
                    or 0.0
                ),
                ended_at,
                message_id,
            ))

            cur.execute("""
                UPDATE participants
                SET last_tick=NULL
                WHERE message_id=%s
            """, (
                message_id,
            ))

    if interaction.channel is not None:
        await post_rp_status_announcement(
            interaction.channel,
            "end",
            interaction.user,
            message_id,
        )

    parts = list_participants(
        message_id
    )

    lines = []

    for (
        uid,
        char,
        lvl,
        secs,
        cap,
        reward_dip,
        gp_dip,
        specialist,
    ) in parts:

        hrs = reward_hours(
            secs
        )

        # The event has ended. Do not award tokens from newly ended RPs,
        # including thresholds recorded before the cutoff but not paid out.
        if NIGHTMARE_AUTOMATIC_REWARDS_ENABLED:
            awarded_pumpkins, blocked_pumpkins = critmas_finalize_rp_pumpkins(
                guild_id, message_id, uid
            )
        else:
            awarded_pumpkins, blocked_pumpkins = 0, 0
        pumpkin_suffix = ""
        if awarded_pumpkins > 0:
            pumpkin_suffix += f", **{awarded_pumpkins}** 🎃"
        if blocked_pumpkins > 0:
            pumpkin_suffix += f" *(+{blocked_pumpkins} 🎃 blocked by 5/day cap)*"

        if specialist:

            coin_rate = {
                0: 2,
                1: 4,
                2: 6,
            }.get(
                reward_dip,
                SPECIALIST_RP_COINS_PER_HOUR,
            )

            coins = (
                coin_rate
                * hrs
            )

            gp = (
                SPECIALIST_RP_GP_PER_HOUR
                * hrs
            )

            if DOUBLE_RP_EVENT_ACTIVE:
                gp *= 2

            elif gp_dip:
                gp *= 2

            special_add(
                guild_id,
                uid,
                coins,
            )

            specialist_tags = []

            if reward_dip == 1:
                specialist_tags.append(
                    "🪙 DIP"
                )

            elif reward_dip == 2:
                specialist_tags.append(
                    "🪙 DOUBLE DIP"
                )

            if (
                not DOUBLE_RP_EVENT_ACTIVE
                and gp_dip
            ):
                specialist_tags.append(
                    "GP×2"
                )

            specialist_tag_text = (
                f" *("
                f"{', '.join(specialist_tags)}"
                f")*"
                if specialist_tags
                else ""
            )

            lines.append(
                f"<@{uid}> — "
                f"**{char}** "
                f"(Specialist) — "
                f"**{hrs}h** — "
                f"**{coins}** 🪙, "
                f"**{gp}** gp"
                f"{pumpkin_suffix}"
                f"{specialist_tag_text}"
            )

        else:
            gp = (
                gp_per_hour_for_level(
                    lvl
                )
                * hrs
            )

            if DOUBLE_RP_EVENT_ACTIVE:
                gp *= 2

            elif gp_dip:
                gp *= 2

            dip_tags = []

            if not DOUBLE_RP_EVENT_ACTIVE:
                if reward_dip:
                    dip_tags.append(
                        "XP×2"
                    )

                if gp_dip:
                    dip_tags.append(
                        "GP×2"
                    )

            dip_txt = (
                f" *("
                f"{', '.join(dip_tags)}"
                f")*"
                if dip_tags
                else ""
            )

            if (
                lvl >= 20
                or cap
            ):
                keys = hrs

                keys_add(
                    guild_id,
                    uid,
                    keys,
                )

                lines.append(
                    f"<@{uid}> — "
                    f"**{char}** "
                    f"(lvl {lvl}) — "
                    f"**{hrs}h** — "
                    f"**{keys}** 🗝️, "
                    f"**{gp}** gp"
                    f"{pumpkin_suffix}"
                    f"{dip_txt}"
                )

            else:
                xp = (
                    xp_per_hour_for_level(
                        lvl
                    )
                    * hrs
                )

                if DOUBLE_RP_EVENT_ACTIVE:
                    xp *= 2

                elif reward_dip:
                    xp *= 2

                lines.append(
                    f"<@{uid}> — "
                    f"**{char}** "
                    f"(lvl {lvl}) — "
                    f"**{hrs}h** — "
                    f"**{xp}** xp, "
                    f"**{gp}** gp"
                    f"{pumpkin_suffix}"
                    f"{dip_txt}"
                )

        if hrs > 0:
            try:
                guild = (
                    interaction.guild
                )

                if guild is not None:
                    member = guild.get_member(
                        uid
                    )

                    if member is None:
                        member = await guild.fetch_member(
                            uid
                        )

                    fresh_role = discord.utils.get(
                        guild.roles,
                        name=FRESH_ADVENTURER_ROLE_NAME,
                    )

                    if (
                        member is not None
                        and fresh_role is not None
                        and fresh_role in member.roles
                    ):
                        await member.remove_roles(
                            fresh_role,
                            reason=(
                                "Completed first RP session"
                            ),
                        )

            except Exception:
                traceback.print_exc()

    if not lines:
        lines = [
            "*(no participants)*"
        ]

    start_link = tracker_url(
        guild_id,
        channel_id,
        message_id,
    )

    end_link = None

    mid_links: List[
        str
    ] = []

    try:
        events = get_session_events(
            message_id
        )

        for (
            event_type,
            event_message_id,
            ev_channel_id,
            ev_guild_id,
        ) in events:

            jump = build_jump_link(
                ev_guild_id,
                ev_channel_id,
                event_message_id,
            )

            if event_type == "start":
                start_link = jump

            elif event_type == "pause":
                mid_links.append(
                    f"Pause: {jump}"
                )

            elif event_type == "resume":
                mid_links.append(
                    f"Resume: {jump}"
                )

            elif event_type == "end":
                end_link = jump

    except Exception:
        traceback.print_exc()

    if end_link is None:
        end_link = tracker_url(
            guild_id,
            channel_id,
            message_id,
        )

    link_lines = [
        f"Start: {start_link}"
    ]

    link_lines.extend(
        mid_links
    )

    link_lines.append(
        f"End: {end_link}"
    )

    record_links = (
        "\n\n"
        + "\n".join(
            link_lines
        )
    )

    first_header = (
        "🏁 **Guild Ledger Closed — Rewards Issued**\n"
        "The registrar tallies the earnings "
        "and stamps the record.\n"
    )

    continuation_header = (
        "🏁 **Guild Ledger Closed — Rewards Continued**\n"
    )

    reward_chunks: List[
        str
    ] = []

    current = first_header

    for line in lines:
        addition = (
            "\n"
            + line
        )

        if (
            len(
                current
            )
            + len(
                addition
            )
            + len(
                record_links
            )
            > 1900
        ):
            reward_chunks.append(
                current
                + record_links
            )

            current = (
                continuation_header
                + "\n"
                + line
            )

        else:
            current += addition

    if current:
        reward_chunks.append(
            current
            + record_links
        )

    for chunk in reward_chunks:
        await interaction.followup.send(
            chunk,
            wait=True,
        )

    await update_tracker_message(
        message_id
    )


# =========================
# SLASH COMMANDS
# =========================
@bot.tree.command(
    name="rpbegin",
    description=(
        "Post and pin the "
        "Adventurer’s Guild RP tracker."
    ),
)
async def rpbegin(
    interaction: discord.Interaction,
):
    await interaction.response.defer(
        thinking=False
    )

    temp = apply_theme(
        discord.Embed(
            title=(
                "📜 Opening a new "
                "Guild Ledger…"
            ),
            description=(
                "Preparing the session log."
            ),
        )
    )

    msg = await interaction.followup.send(
        embed=temp,
        wait=True,
    )

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO sessions (
                    message_id,
                    state,
                    started_at,
                    run_seconds,
                    channel_id,
                    guild_id
                )
                VALUES (
                    %s,
                    0,
                    NULL,
                    0,
                    %s,
                    %s
                )
                ON CONFLICT (
                    message_id
                )
                DO NOTHING
            """, (
                msg.id,
                msg.channel.id,
                interaction.guild_id,
            ))

            cur.execute("""
                UPDATE sessions
                SET
                    channel_id=%s,
                    guild_id=%s
                WHERE message_id=%s
            """, (
                msg.channel.id,
                interaction.guild_id,
                msg.id,
            ))

    view = RPView(
        msg.id
    )

    await msg.edit(
        embed=build_embed(
            msg.id
        ),
        view=view,
    )

    bot.add_view(
        view
    )

    try:
        await msg.pin(
            reason=(
                "Adventurer’s Guild "
                "RP Tracker"
            )
        )

    except Exception:
        pass


@bot.tree.command(
    name="rpend",
    description=(
        "End the active RP session "
        "in this channel/thread."
    ),
)
async def rpend(
    interaction: discord.Interaction,
):
    await interaction.response.defer(
        thinking=False
    )

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT message_id
                FROM sessions
                WHERE
                    channel_id=%s
                    AND guild_id=%s
                    AND state IN (
                        1,
                        2
                    )
                ORDER BY message_id DESC
                LIMIT 1
            """, (
                interaction.channel_id,
                interaction.guild_id,
            ))

            row = cur.fetchone()

    if not row:
        await interaction.followup.send(
            (
                "❌ No active tracker found "
                "in this channel."
            ),
            ephemeral=True,
        )
        return

    await end_session_and_post_rewards(
        interaction,
        int(
            row[0]
        ),
    )


# =========================
# PREFIX COMMAND: !key
# =========================
@bot.command(
    name="key"
)
async def key_cmd(
    ctx: commands.Context,
    amount: Optional[str] = None,
    *,
    reason: Optional[str] = None,
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    if amount is None:
        (
            current,
            lifetime,
        ) = keys_get(
            ctx.guild.id,
            ctx.author.id,
        )

        await ctx.send(
            embed=build_key_embed(
                ctx.author,
                current,
                lifetime,
            )
        )
        return

    try:
        delta = int(
            amount.strip()
        )

    except Exception:
        await ctx.send(
            'Usage: `!key` or `!key +3 "Reason"` or `!key -2 "Reason"`'
        )
        return

    if delta == 0:
        await ctx.send(
            "That would change nothing. 🙂"
        )
        return

    if delta > 0:
        keys_add(
            ctx.guild.id,
            ctx.author.id,
            delta,
        )

    else:
        keys_sub(
            ctx.guild.id,
            ctx.author.id,
            abs(
                delta
            ),
        )

    (
        current,
        lifetime,
    ) = keys_get(
        ctx.guild.id,
        ctx.author.id,
    )

    reason_text = (
        reason
        if reason
        else "*No reason provided.*"
    )

    ledger_text = (
        f"Name: {ctx.author.mention}\n"
        f"Keys Earned: {delta:+d} 🗝️\n"
        f"For: {reason_text}"
    )

    await ctx.send(
        ledger_text
    )

    await ctx.send(
        embed=build_key_embed(
            ctx.author,
            current,
            lifetime,
        )
    )


# =========================
# PREFIX COMMAND: !special
# =========================
@bot.command(
    name="special"
)
async def special_cmd(
    ctx: commands.Context,
    amount: Optional[str] = None,
    *,
    reason: Optional[str] = None,
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    if amount is None:
        (
            current,
            lifetime,
        ) = special_get(
            ctx.guild.id,
            ctx.author.id,
        )

        await ctx.send(
            embed=build_special_embed(
                ctx.author,
                current,
                lifetime,
            )
        )
        return

    try:
        delta = int(
            amount.strip()
        )

    except Exception:
        await ctx.send(
            'Usage: `!special` or `!special +3 "Reason"` or `!special -2 "Reason"`'
        )
        return

    if delta == 0:
        await ctx.send(
            "That would change nothing. 🙂"
        )
        return

    if delta > 0:
        special_add(
            ctx.guild.id,
            ctx.author.id,
            delta,
        )

    else:
        special_sub(
            ctx.guild.id,
            ctx.author.id,
            abs(
                delta
            ),
        )

    (
        current,
        lifetime,
    ) = special_get(
        ctx.guild.id,
        ctx.author.id,
    )

    reason_text = (
        reason
        if reason
        else "*No reason provided.*"
    )

    ledger_text = (
        f"Name: {ctx.author.mention}\n"
        f"Specialist Coins: "
        f"{delta:+d} 🪙\n"
        f"For: {reason_text}"
    )

    await ctx.send(
        ledger_text
    )

    await ctx.send(
        embed=build_special_embed(
            ctx.author,
            current,
            lifetime,
        )
    )


# =========================
# PREFIX COMMAND: !loot
# =========================
@bot.command(
    name="loot"
)
async def loot_cmd(
    ctx: commands.Context,
    *,
    item_name: Optional[str] = None,
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    if not item_name:
        await ctx.send(
            "❌ Usage: `!loot Item Name`\n"
            "Example: `!loot Flame Tongue`"
        )
        return

    query = " ".join(
        item_name
        .strip()
        .lower()
        .split()
    )

    exact_matches = [
        item
        for item in LOOT_DETAILS
        if " ".join(
            item["name"]
            .lower()
            .split()
        ) == query
    ]

    if len(
        exact_matches
    ) == 1:

        item = (
            exact_matches[0]
        )

    elif len(
        exact_matches
    ) > 1:

        matches = (
            exact_matches
        )

        lines = [
            (
                f"• **{entry['name']}** "
                f"— {entry['rarity']}"
            )
            for entry
            in matches[:15]
        ]

        await ctx.send(
            (
                "🔎 **Multiple exact loot "
                "entries were found:**\n\n"
                + "\n".join(
                    lines
                )
            )
        )
        return

    else:
        matches = [
            item
            for item
            in LOOT_DETAILS
            if query
            in item["name"].lower()
        ]

        if not matches:
            await ctx.send(
                f"❌ No loot item found matching `{item_name}`."
            )
            return

        if len(
            matches
        ) > 1:

            shown = (
                matches[:15]
            )

            lines = [
                (
                    f"• **{entry['name']}** "
                    f"— {entry['rarity']}"
                )
                for entry
                in shown
            ]

            extra = ""

            if len(
                matches
            ) > 15:
                extra = (
                    f"\n\n*And "
                    f"{len(matches) - 15} more. "
                    "Use a more specific search.*"
                )

            await ctx.send(
                (
                    "🔎 **Multiple loot items "
                    f"match `{item_name}`:**\n\n"
                    + "\n".join(
                        lines
                    )
                    + extra
                )
            )
            return

        item = (
            matches[0]
        )

    embed = discord.Embed(
        title=(
            f"📦 {item['name']}"
        ),
        color=theme_color(),
    )

    embed.add_field(
        name="Rarity",
        value=item["rarity"],
        inline=False,
    )

    embed.add_field(
        name="Shop Value",
        value=item["shop_value"],
        inline=True,
    )

    embed.add_field(
        name="Minimum Trade Value",
        value=item["min_trade"],
        inline=True,
    )

    embed = apply_theme(
        embed,
        footer_text_override=(
            "Guild Loot Registry"
        ),
    )

    await ctx.send(
        embed=embed
    )


# =========================
# RANDOM LOOT: !newloot
# =========================
@bot.command(
    name="newloot"
)
async def newloot_cmd(
    ctx: commands.Context,
    *,
    rarity: Optional[str] = None,
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    if not rarity:
        await ctx.send(
            "❌ Usage: `!newloot rare`"
        )
        return

    rarity_lookup = {
        "common": "Common",
        "uncommon": "Uncommon",
        "rare": "Rare",
        "very rare": "Very Rare",
        "veryrare": "Very Rare",
        "legendary": "Legendary",
        "artifact": "Artifact",
    }

    rarity_key = (
        rarity
        .strip()
        .lower()
    )

    actual_rarity = rarity_lookup.get(
        rarity_key
    )

    if actual_rarity is None:
        await ctx.send(
            "❌ Invalid rarity. Use: "
            "`common`, `uncommon`, `rare`, "
            "`very rare`, `legendary`, or `artifact`."
        )
        return

    item = random_loot(
        actual_rarity
    )

    if item is None:
        await ctx.send(
            f"❌ No items are loaded for **{actual_rarity}**."
        )
        return

    (
        item_name,
        _shop_price,
    ) = item

    await ctx.send(
        f"🎲 **{actual_rarity} Loot:** {item_name}"
    )


# =========================
# STAFF PERMISSIONS
# =========================
PAYDAY_ALLOWED_ROLES = {
    "The Hearth"
}

PAYDAY_STAFF_ROLES = {
    "Guild Ambassador": 5,
    "Stewards": 5,
    "The Hearth": 5,
    "Lorekeeper": 5,
    "Recordkeeper": 5,
}


# =========================
# RELOAD LOOT: !reloadloot
# =========================
@bot.command(
    name="reloadloot"
)
async def reloadloot_cmd(
    ctx: commands.Context,
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    author_roles = {
        role.name
        for role
        in ctx.author.roles
    }

    if not (
        author_roles
        & PAYDAY_ALLOWED_ROLES
    ):
        await ctx.send(
            "❌ Only The Hearth may reload the loot registry."
        )
        return

    global LOOT_TABLE
    global LOOT_DETAILS

    new_table: Dict[
        str,
        List[
            Tuple[str, str]
        ]
    ] = {}

    new_details: List[
        Dict[str, str]
    ] = []

    for rarity in RARITY_ORDER:
        fn = (
            f"Guild Loot List - "
            f"{rarity}.csv"
        )

        path = _repo_path(
            fn
        )

        new_table[
            rarity
        ] = load_loot_csv(
            path
        )

        new_details.extend(
            load_loot_details_csv(
                path,
                rarity,
            )
        )

    LOOT_TABLE = (
        new_table
    )

    LOOT_DETAILS = (
        new_details
    )

    await ctx.send(
        (
            "✅ Loot registry reloaded.\n"
            f"**{len(LOOT_DETAILS)}** "
            "detailed items loaded."
        )
    )


# =========================
# STAFF PAYDAY: !payday
# =========================
@bot.command(
    name="payday"
)
async def payday_cmd(
    ctx: commands.Context,
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    author_roles = {
        role.name
        for role
        in ctx.author.roles
    }

    if not (
        author_roles
        & PAYDAY_ALLOWED_ROLES
    ):
        await ctx.send(
            "❌ Only The Hearth may run staff payday."
        )
        return

    paid_users = {}

    async for member in (
        ctx.guild.fetch_members(
            limit=None
        )
    ):
        if member.bot:
            continue

        member_role_names = {
            role.name
            for role
            in member.roles
        }

        amount = 0
        matched_roles = []

        for (
            role_name,
            role_amount,
        ) in PAYDAY_STAFF_ROLES.items():

            if (
                role_name
                in member_role_names
            ):
                amount += (
                    role_amount
                )

                matched_roles.append(
                    role_name
                )

        if amount > 0:
            paid_users[
                member.id
            ] = {
                "member": member,
                "amount": amount,
                "roles": matched_roles,
            }

    if not paid_users:
        await ctx.send(
            (
                "❌ No eligible staff found. "
                "Make sure the bot has "
                "**Server Members Intent** enabled "
                "in the Discord Developer Portal."
            )
        )
        return

    for data in paid_users.values():
        keys_add(
            ctx.guild.id,
            data["member"].id,
            data["amount"],
        )

    lines = [
        (
            f"{data['member'].mention} — "
            f"**+{data['amount']}** 🗝️ "
            f"*({', '.join(data['roles'])})*"
        )
        for data
        in paid_users.values()
    ]

    out = (
        "🗝️ **Staff Payday Issued**\n"
        "The Guild Registrar has paid "
        "eligible staff.\n\n"
        + "\n".join(
            lines
        )
    )

    if len(
        out
    ) > 1900:
        await ctx.send(
            (
                "🗝️ **Staff Payday Issued**\n"
                f"Paid **{len(paid_users)}** "
                "eligible staff, but the list "
                "was too long to display."
            )
        )
        return

    await ctx.send(
        out
    )


# =========================
# USER ID PARSER
# =========================
def parse_user_id(
    token: str,
) -> Optional[int]:

    t = token.strip()

    if (
        t.startswith("<@")
        and t.endswith(">")
    ):
        t = t[2:-1]

        if t.startswith("!"):
            t = t[1:]

    if t.isdigit():
        return int(
            t
        )

    return None


# =========================
# KNIGHT RETRAIN TOKENS: !knight
# Everyone can view their own owned tokens, including non-Knight traders.
# Hearth / Steward Supreme: !knight token +1 @user, -1 @user, !knight track
# =========================
@bot.command(name="knight")
async def knight_cmd(ctx: commands.Context, *, args: str = ""):
    if ctx.guild is None:
        await ctx.send("❌ This command can only be used in a server.")
        return

    author_roles = {role.name for role in ctx.author.roles}
    is_staff = bool(author_roles & {"The Hearth", "Steward Supreme"})

    try:
        parts = shlex.split(
            args.replace("“", '"').replace("”", '"').replace("’", "'")
        )
    except ValueError:
        await ctx.send("❌ Could not parse your command. Check your quotes.")
        return

    # Personal wallet, open to Knights AND players who purchased tokens.
    if not parts:
        knight_reconcile_role(
            ctx.guild.id, ctx.author.id, knight_has_role(ctx.author)
        )
        current, lifetime, role_active, role_since, cycles = knight_get_tokens(
            ctx.guild.id, ctx.author.id
        )
        embed = discord.Embed(
            title="Knight — 200 Key Retrain Tokens",
            description=(
                f"{ctx.author.display_name}\n"
                "Each token permits a **200 Key Retrain**.\n"
                "**Minimum trade value:** 100 🗝️ or 100,000 gp.\n"
                "Tokens may be traded to other players."
            ),
            color=theme_color(),
        )
        embed.add_field(
            name="Tokens Owned",
            value=f"{KNIGHT_TOKEN_EMOJI} **{current}**",
            inline=True,
        )
        embed.add_field(name="Lifetime Received", value=str(lifetime), inline=True)
        if role_active and role_since is not None:
            next_award = knight_add_months(
                role_since, KNIGHT_AWARD_MONTHS * (cycles + 1)
            )
            embed.add_field(
                name="Next Knight Award",
                value=f"{discord.utils.format_dt(next_award, style='D')} — +1 {KNIGHT_TOKEN_EMOJI}",
                inline=False,
            )
        else:
            embed.add_field(
                name="Knight Tenure",
                value="No active Knight role. Owned or traded tokens remain yours.",
                inline=False,
            )
        await ctx.send(embed=apply_theme(embed), allowed_mentions=discord.AllowedMentions.none())
        return

    if parts[0].lower() == "track":
        if not is_staff:
            await ctx.send("❌ Only **The Hearth** or **Steward Supreme** may use `!knight track`.")
            return
        if len(parts) != 1:
            await ctx.send("❌ Usage: `!knight track`")
            return
        # Reconcile new Knight roles and overdue milestones before reporting.
        try:
            await knight_sync_guild(ctx.guild)
        except Exception:
            print("Knight tracking sync unavailable; showing recorded ledger.", flush=True)
            traceback.print_exc()
        owners = knight_owners(ctx.guild.id)
        if not owners:
            await ctx.send("📜 No players currently own Knight retrain tokens.")
            return
        lines = []
        for uid, count in owners:
            member = ctx.guild.get_member(uid)
            if member is None:
                try:
                    member = await ctx.guild.fetch_member(uid)
                except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                    member = None
            if member is None:
                display = f"Former member (ID: {uid})"
            else:
                safe_name = discord.utils.escape_markdown(
                    discord.utils.escape_mentions(member.display_name)
                )
                display = f"{safe_name} (ID: {uid})"
            lines.append(f"{display} — **{count}** {KNIGHT_TOKEN_EMOJI}")
        header = (
            f"📜 **Knight Retrain Token Owners** — "
            f"{len(owners)} holders / {sum(c for _, c in owners)} tokens"
        )
        for chunk in split_discord_lines(header, lines, limit=1800):
            await ctx.send(chunk, allowed_mentions=discord.AllowedMentions.none())
        return

    if parts[0].lower() == "token":
        if not is_staff:
            await ctx.send("❌ Only **The Hearth** or **Steward Supreme** may adjust Knight tokens.")
            return
        if len(parts) != 3:
            await ctx.send(
                "❌ Usage: `!knight token +1 @player` or `!knight token -1 @player`"
            )
            return
        # Accept both 'token +1 @user' and 'token @user +1'.
        try:
            delta = int(parts[1])
            target_id = parse_user_id(parts[2])
        except ValueError:
            delta = 0
            target_id = None
        if target_id is None:
            try:
                delta = int(parts[2])
                target_id = parse_user_id(parts[1])
            except ValueError:
                delta = 0
                target_id = None
        if delta == 0 or target_id is None:
            await ctx.send(
                "❌ Provide a nonzero signed number and a member mention/ID. "
                "Example: `!knight token +1 @player`"
            )
            return

        target = ctx.guild.get_member(target_id)
        if target is None:
            try:
                target = await ctx.guild.fetch_member(target_id)
            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                target = None
        if target is None or target.bot:
            await ctx.send("❌ Could not find that player in this server.")
            return
        knight_reconcile_role(ctx.guild.id, target.id, knight_has_role(target))
        success = knight_adjust_tokens(ctx.guild.id, target.id, delta)
        if not success:
            await ctx.send(
                "❌ That player does not have enough Knight tokens to deduct "
                "the requested amount. No tokens were changed."
            )
            return
        current, _, _, _, _ = knight_get_tokens(ctx.guild.id, target.id)
        print(
            f"Knight manual adjustment: staff={ctx.author.id} "
            f"target={target.id} guild={ctx.guild.id} delta={delta:+d}",
            flush=True,
        )
        await ctx.send(
            f"✅ Knight token adjustment: **{delta:+d}** {KNIGHT_TOKEN_EMOJI} "
            f"for **{discord.utils.escape_markdown(target.display_name)}**. "
            f"New balance: **{current}**.",
            allowed_mentions=discord.AllowedMentions.none(),
        )
        return

    await ctx.send(
        "❌ Usage: `!knight` (wallet), `!knight track` (staff), "
        "or `!knight token +1 @player` / `!knight token -1 @player` (staff)."
    )


# =========================
# CRITMAS LEDGER: !critmas
# =========================
@bot.command(name="critmas")
async def critmas_cmd(ctx: commands.Context, *, args: str = ""):
    if ctx.guild is None:
        await ctx.send("❌ This command can only be used in a server.")
        return

    # Keep balances during the grace period; expire them only afterward.
    critmas_expire_unspent_if_due()

    try:
        parts = shlex.split(args.replace("“", '"').replace("”", '"').replace("’", "'"))
    except Exception:
        await ctx.send("❌ Could not parse the command. Check your quotes.")
        return

    is_hearth = any(role.name in PAYDAY_ALLOWED_ROLES for role in getattr(ctx.author, "roles", []))
    is_steward_supreme = any(role.name == "Steward Supreme" for role in getattr(ctx.author, "roles", []))
    can_manually_award = is_hearth or is_steward_supreme
    target = ctx.author
    idx = 0
    if parts:
        maybe_uid = parse_user_id(parts[0])
        if maybe_uid is not None:
            if maybe_uid != ctx.author.id and not can_manually_award:
                await ctx.send("❌ Only **The Hearth** or **Steward Supreme** may adjust another player's Critmas ledger.")
                return
            target = ctx.guild.get_member(maybe_uid)
            if target is None:
                try:
                    target = await ctx.guild.fetch_member(maybe_uid)
                except Exception:
                    target = None
            if target is None:
                await ctx.send("❌ Could not find that member.")
                return
            idx = 1

    if len(parts) == idx:
        if target.id != ctx.author.id and not is_hearth:
            await ctx.send("❌ Only **The Hearth** may view another player's Critmas ledger.")
            return
        await ctx.send(embed=build_critmas_embed(target))
        return

    if len(parts) < idx + 3:
        await ctx.send('❌ Usage: `!critmas pumpkin -5 "reason"` or `!critmas @user tree +5 "reason"`')
        return

    currency = parts[idx].lower()
    if currency in ("pumpkins", "🎃"):
        currency = "pumpkin"
    elif currency in ("trees", "🎄"):
        currency = "tree"
    if currency not in ("pumpkin", "tree"):
        await ctx.send("❌ Currency must be `pumpkin` or `tree`.")
        return
    try:
        amount = int(parts[idx + 1])
    except Exception:
        await ctx.send("❌ Amount must be a signed whole number, such as `-5` or `+5`.")
        return
    reason = " ".join(parts[idx + 2:]).strip()
    if not reason:
        await ctx.send("❌ A reason is required.")
        return
    if amount == 0:
        await ctx.send("❌ Amount cannot be 0.")
        return
    if not critmas_grace_open():
        await ctx.send(
            "❌ The Critmas spending period ended on December 7 at "
            "11:59 PM Central. Unspent 🎃 and 🎄 have expired. "
            "You may still use `!critmas` to view your lifetime totals."
        )
        return
    if amount > 0:
        if not can_manually_award:
            await ctx.send("❌ Only **The Hearth** or **Steward Supreme** may manually add Critmas currency.")
            return
        critmas_add_currency(ctx.guild.id, target.id, currency, amount)
        await ctx.send(f"✅ Added **{amount}** {'🎃' if currency == 'pumpkin' else '🎄'} to {target.mention}. Reason: **{reason}**")
    else:
        if target.id != ctx.author.id and not is_hearth:
            await ctx.send("❌ Only **The Hearth** may spend another player's Critmas currency.")
            return
        spent = critmas_spend_currency(ctx.guild.id, target.id, currency, abs(amount))
        if not spent:
            await ctx.send(f"❌ {target.mention} does not have enough {'🎃' if currency == 'pumpkin' else '🎄'}.")
            return
        await ctx.send(f"✅ Spent **{abs(amount)}** {'🎃' if currency == 'pumpkin' else '🎄'} from {target.mention}. Reason: **{reason}**")


# =========================
# RP ACTIVITY TRACKING
# !track
# =========================
TRACK_TIMEZONE = ZoneInfo(
    os.getenv(
        "TRACK_TIMEZONE",
        "America/Chicago",
    )
)


TRACK_DATE_RANGE_RE = re.compile(
    r"(\d{1,2}/\d{1,2}/\d{2,4})"
    r"\s*-\s*"
    r"(\d{1,2}/\d{1,2}/\d{2,4})"
    r"\s*$"
)


def parse_track_date(
    value: str,
):
    value = (
        value.strip()
    )

    for fmt in (
        "%m/%d/%y",
        "%m/%d/%Y",
    ):
        try:
            return datetime.strptime(
                value,
                fmt,
            ).date()

        except ValueError:
            continue

    raise ValueError(
        f"Invalid date: {value}"
    )


def get_track_date_range(
    start_text: str,
    end_text: str,
):
    start_date = parse_track_date(
        start_text
    )

    end_date = parse_track_date(
        end_text
    )

    if end_date < start_date:
        raise ValueError(
            "End date cannot be before start date."
        )

    start_dt = datetime(
        start_date.year,
        start_date.month,
        start_date.day,
        tzinfo=TRACK_TIMEZONE,
    )

    next_day = (
        end_date
        + timedelta(
            days=1
        )
    )

    end_dt = datetime(
        next_day.year,
        next_day.month,
        next_day.day,
        tzinfo=TRACK_TIMEZONE,
    )

    return (
        start_date,
        end_date,
        start_dt.timestamp(),
        end_dt.timestamp(),
    )
# =========================
# TRACK MEMBER RESOLVER
# =========================
async def resolve_track_member(
    guild: discord.Guild,
    value: str
) -> Optional[discord.Member]:

    value = value.strip()

    uid = parse_user_id(
        value
    )

    if uid is not None:
        member = guild.get_member(
            uid
        )

        if member is None:
            try:
                member = await guild.fetch_member(
                    uid
                )

            except Exception:
                return None

        return member

    search = (
        value
        .lstrip("@")
        .lower()
    )

    def matches_member(
        member: discord.Member
    ) -> bool:

        names = {
            member.name.lower(),
            member.display_name.lower(),
            str(member).lower(),
        }

        global_name = getattr(
            member,
            "global_name",
            None
        )

        if global_name:
            names.add(
                global_name.lower()
            )

        return search in names

    matches = [
        member
        for member in guild.members
        if matches_member(
            member
        )
    ]

    if len(matches) == 1:
        return matches[0]

    if not matches:
        try:
            fetched_matches = []

            async for member in guild.fetch_members(
                limit=None
            ):
                if matches_member(
                    member
                ):
                    fetched_matches.append(
                        member
                    )

            if len(fetched_matches) == 1:
                return fetched_matches[0]

        except Exception:
            pass

    return None


# =========================
# RP ACTIVITY TRACKING
# !track
# =========================
@bot.command(
    name="track"
)
async def track_cmd(
    ctx: commands.Context,
    *,
    args: Optional[str] = None
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    author_roles = {
        role.name
        for role in ctx.author.roles
    }

    if not (
        author_roles
        & PAYDAY_ALLOWED_ROLES
    ):
        await ctx.send(
            "❌ Only The Hearth may use the RP tracking command."
        )
        return

    if not args:
        await ctx.send(
            (
                "❌ Usage:\n"
                "`!track rphours @user 10/1/26-10/19/26`\n"
                "`!track rpsessions @user 10/1/26-10/19/26`\n"
                "`!track rptop 5 10/1/26-10/19/26`"
            )
        )
        return

    args = args.strip()

    first_split = args.split(
        maxsplit=1
    )

    mode = first_split[0].lower()

    remainder = (
        first_split[1].strip()
        if len(first_split) > 1
        else ""
    )

    if mode not in (
        "rphours",
        "rpsessions",
        "rptop"
    ):
        await ctx.send(
            (
                "❌ Tracking type must be "
                "`rphours`, `rpsessions`, "
                "or `rptop`."
            )
        )
        return

    date_match = TRACK_DATE_RANGE_RE.search(
        remainder
    )

    if not date_match:
        await ctx.send(
            (
                "❌ I couldn't read the date range.\n"
                "Use something like: "
                "`10/1/26-10/19/26`"
            )
        )
        return

    start_text = date_match.group(
        1
    )

    end_text = date_match.group(
        2
    )

    try:
        (
            start_date,
            end_date,
            start_ts,
            end_ts
        ) = get_track_date_range(
            start_text,
            end_text
        )

    except ValueError as e:
        await ctx.send(
            f"❌ {e}"
        )
        return

    display_range = (
        f"{start_date.strftime('%m/%d/%Y')}"
        " through "
        f"{end_date.strftime('%m/%d/%Y')}"
    )

    # =========================
    # TOP RP
    # =========================
    if mode == "rptop":

        amount_text = remainder[
            :date_match.start()
        ].strip()

        try:
            amount = int(
                amount_text
            )

        except Exception:
            await ctx.send(
                (
                    "❌ Usage: "
                    "`!track rptop 5 "
                    "10/1/26-10/19/26`"
                )
            )
            return

        if amount < 1:
            await ctx.send(
                (
                    "❌ Leaderboard size "
                    "must be at least 1."
                )
            )
            return

        if amount > 25:
            await ctx.send(
                (
                    "❌ `rptop` can show "
                    "a maximum of 25 users."
                )
            )
            return

        with db() as conn:
            with conn.cursor() as cur:

                cur.execute("""
                    WITH rp_entries AS (
                        SELECT
                            p.user_id,
                            p.message_id,
                            FLOOR(
                                (
                                    GREATEST(
                                        COALESCE(
                                            p.seconds,
                                            0
                                        ),
                                        0
                                    )
                                    + 900
                                )
                                / 3600.0
                            )::INT
                            AS rewarded_hours
                        FROM participants AS p
                        INNER JOIN sessions AS s
                            ON s.message_id =
                               p.message_id
                        WHERE
                            s.guild_id=%s
                            AND s.ended_at
                                IS NOT NULL
                            AND s.ended_at >= %s
                            AND s.ended_at < %s
                    )
                    SELECT
                        user_id,
                        COALESCE(
                            SUM(
                                rewarded_hours
                            ),
                            0
                        ) AS total_hours,
                        COUNT(*) FILTER (
                            WHERE
                                rewarded_hours >= 1
                        ) AS rp_sessions
                    FROM rp_entries
                    GROUP BY user_id
                    HAVING
                        SUM(
                            rewarded_hours
                        ) > 0
                    ORDER BY
                        total_hours DESC,
                        rp_sessions DESC,
                        user_id ASC
                    LIMIT %s
                """, (
                    ctx.guild.id,
                    start_ts,
                    end_ts,
                    amount
                ))

                rows = cur.fetchall()

        if not rows:
            await ctx.send(
                (
                    "📊 No rewarded RP activity "
                    f"was found for **{display_range}**."
                )
            )
            return

        lines = []

        for (
            position,
            (
                user_id,
                total_hours,
                rp_sessions
            )
        ) in enumerate(
            rows,
            start=1
        ):

            user_id = int(
                user_id
            )

            total_hours = int(
                total_hours
                or 0
            )

            rp_sessions = int(
                rp_sessions
                or 0
            )

            lines.append(
                (
                    f"**{position}.** "
                    f"<@{user_id}> — "
                    f"**{total_hours}h** — "
                    f"**{rp_sessions} RP sessions**"
                )
            )

        embed = discord.Embed(
            title="🏆 RP Activity Leaderboard",
            description=(
                f"**{display_range}**\n\n"
                + "\n".join(
                    lines
                )
            ),
            color=theme_color()
        )

        embed = apply_theme(
            embed,
            footer_text_override=(
                "Hours are calculated using "
                "rewarded RP hours."
            )
        )

        await ctx.send(
            embed=embed
        )
        return

    # =========================
    # USER RP
    # =========================
    target_text = remainder[
        :date_match.start()
    ].strip()

    if not target_text:
        await ctx.send(
            (
                f"❌ Usage: "
                f"`!track {mode} @user "
                "10/1/26-10/19/26`"
            )
        )
        return

    member = await resolve_track_member(
        ctx.guild,
        target_text
    )

    if member is None:
        await ctx.send(
            (
                "❌ I couldn't uniquely "
                "identify that user.\n"
                "Use their Discord mention, "
                "user ID, username, "
                "or display name."
            )
        )
        return

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                WITH rp_entries AS (
                    SELECT
                        p.message_id,
                        FLOOR(
                            (
                                GREATEST(
                                    COALESCE(
                                        p.seconds,
                                        0
                                    ),
                                    0
                                )
                                + 900
                            )
                            / 3600.0
                        )::INT
                        AS rewarded_hours
                    FROM participants AS p
                    INNER JOIN sessions AS s
                        ON s.message_id =
                           p.message_id
                    WHERE
                        s.guild_id=%s
                        AND p.user_id=%s
                        AND s.ended_at
                            IS NOT NULL
                        AND s.ended_at >= %s
                        AND s.ended_at < %s
                )
                SELECT
                    COALESCE(
                        SUM(
                            rewarded_hours
                        ),
                        0
                    ) AS total_hours,
                    COUNT(*) FILTER (
                        WHERE
                            rewarded_hours >= 1
                    ) AS rp_sessions
                FROM rp_entries
            """, (
                ctx.guild.id,
                member.id,
                start_ts,
                end_ts
            ))

            row = cur.fetchone()

    total_hours = int(
        row[0]
        or 0
    )

    rp_sessions = int(
        row[1]
        or 0
    )

    if mode == "rphours":
        embed = discord.Embed(
            title="📊 RP Hours",
            description=(
                f"{member.mention}\n"
                f"**{display_range}**\n\n"
                f"Rewarded RP Hours: "
                f"**{total_hours}h**\n"
                f"Qualifying RP Sessions: "
                f"**{rp_sessions}**"
            ),
            color=theme_color()
        )

    else:
        embed = discord.Embed(
            title="📊 RP Sessions",
            description=(
                f"{member.mention}\n"
                f"**{display_range}**\n\n"
                f"Qualifying RP Sessions: "
                f"**{rp_sessions}**\n"
                f"Rewarded RP Hours: "
                f"**{total_hours}h**"
            ),
            color=theme_color()
        )

    embed = apply_theme(
        embed,
        footer_text_override=(
            "A qualifying session is one "
            "that earned at least "
            "1 RP reward hour."
        )
    )

    await ctx.send(
        embed=embed
    )


# =========================
# QUEST RECORDS: !qrecords
# =========================
@bot.command(
    name="qrecords"
)
async def qrecords_cmd(
    ctx: commands.Context,
    *,
    args: str
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    try:
        args = (
            args
            .replace(
                "“",
                '"'
            )
            .replace(
                "”",
                '"'
            )
            .replace(
                "’",
                "'"
            )
        )

        parts = shlex.split(
            args
        )

    except Exception:
        await ctx.send(
            (
                "❌ Could not parse. "
                "Make sure your quotes "
                "are closed properly."
            )
        )
        return

    if len(parts) < 6:
        await ctx.send(
            (
                '❌ Usage: !qrecords '
                '"Name" "Desc" "Difficulty" '
                '"xp-min/xp-max" '
                '"gp-min/gp-max" '
                '"loot/none" '
                '@p char level ...\n'
                'Use level `21` for a '
                'Specialist character.'
            )
        )
        return

    (
        qname,
        qdesc,
        diff,
        xp_mode_raw,
        gp_mode_raw,
        loot_raw
    ) = parts[:6]

    rest = parts[6:]

    xp_mode = (
        "max"
        if "max" in xp_mode_raw.lower()
        else "min"
    )

    gp_mode = (
        "max"
        if "max" in gp_mode_raw.lower()
        else "min"
    )

    do_loot = (
        loot_raw
        .strip()
        .lower()
        in (
            "loot",
            "yes",
            "true",
            "1"
        )
    )

    if len(rest) % 3 != 0:
        await ctx.send(
            (
                "❌ Player list must be "
                "groups of 3: "
                "@player CharacterName Level"
            )
        )
        return

    lines: List[str] = []

    pending_specialist_coins: Dict[
        int,
        int
    ] = {}

    # Level 20 quest keys waiting
    # to be applied after validation.
    pending_player_keys: Dict[
        int,
        int
    ] = {}

    pending_event_tree_users = set()

    for i in range(
        0,
        len(rest),
        3
    ):
        (
            user_tok,
            char,
            lvl_tok
        ) = rest[
            i:i + 3
        ]

        uid = parse_user_id(
            user_tok
        )

        if uid is None:
            await ctx.send(
                (
                    "❌ Couldn't read player "
                    f"mention/id: `{user_tok}`"
                )
            )
            return

        member = ctx.guild.get_member(
            uid
        )

        if member is None:
            try:
                member = await ctx.guild.fetch_member(
                    uid
                )

            except Exception:
                member = None

        if member is None:
            await ctx.send(
                (
                    "❌ Couldn't find that "
                    "member in this server: "
                    f"`{user_tok}`"
                )
            )
            return

        if nightmare_event_active():
            pending_event_tree_users.add(uid)

        try:
            lvl = int(
                lvl_tok
            )

            if not 1 <= lvl <= 21:
                raise ValueError

        except Exception:
            await ctx.send(
                (
                    "❌ Bad level for "
                    f"{member.mention}: "
                    f"`{lvl_tok}`. "
                    "Use levels `1-20`, "
                    "or `21` for Specialist."
                )
            )
            return

        specialist_coins = None

        # =========================
        # SPECIALIST
        # =========================
        if lvl == 21:
            specialist_coins = (
                SPECIALIST_QUEST_COINS_MAX
                if xp_mode == "max"
                else SPECIALIST_QUEST_COINS_MIN
            )

            gp = (
                SPECIALIST_QUEST_GP_MAX
                if gp_mode == "max"
                else SPECIALIST_QUEST_GP_MIN
            )

            if DOUBLE_QUEST_EVENT_ACTIVE:
                gp *= 2

            xp = None
            xp_keys = None

            pending_specialist_coins[
                uid
            ] = (
                pending_specialist_coins.get(
                    uid,
                    0
                )
                + specialist_coins
            )

        # =========================
        # LEVEL 20
        # =========================
        elif lvl == 20:
            (
                gp_min,
                gp_max
            ) = QUEST_GP.get(
                20,
                (
                    1000,
                    2000
                )
            )

            gp = (
                gp_max
                if gp_mode == "max"
                else gp_min
            )

            if DOUBLE_QUEST_EVENT_ACTIVE:
                gp *= 2

            xp = None
            xp_keys = 4

            # FIX:
            # Actually award the Level 20
            # quest keys to their keyring.
            pending_player_keys[
                uid
            ] = (
                pending_player_keys.get(
                    uid,
                    0
                )
                + xp_keys
            )

        # =========================
        # LEVELS 1-19
        # =========================
        else:
            (
                xp_min,
                xp_max
            ) = QUEST_XP.get(
                lvl,
                (
                    0,
                    0
                )
            )

            (
                gp_min,
                gp_max
            ) = QUEST_GP.get(
                lvl,
                (
                    0,
                    0
                )
            )

            xp = (
                xp_max
                if xp_mode == "max"
                else xp_min
            )

            gp = (
                gp_max
                if gp_mode == "max"
                else gp_min
            )

            if DOUBLE_QUEST_EVENT_ACTIVE:
                xp *= 2
                gp *= 2

            xp_keys = None

        # =========================
        # LOOT ROLL
        # =========================
        loot_txt = "none"
        gm_roll = None

        if do_loot:
            gm_roll = random.randint(
                1,
                100
            )

            base = rarity_for_level(
                lvl
            )

            final_rarity = rarity_shift(
                base,
                gm_roll,
                lvl
            )

            item = random_loot(
                final_rarity
            )

            if item:
                (
                    loot_name,
                    _
                ) = item

                loot_txt = loot_name

            else:
                loot_txt = (
                    "(No items loaded for "
                    f"{final_rarity})"
                )

        # =========================
        # REWARD TEXT
        # =========================
        if lvl == 21:
            reward_str = (
                f"{specialist_coins} 🪙, "
                f"{gp} gp"
            )

        elif lvl == 20:
            reward_str = (
                f"{xp_keys} 🗝️, "
                f"{gp} gp"
            )

        else:
            reward_str = (
                f"{xp} xp, "
                f"{gp} gp"
            )

        reward_bits = reward_str

        if nightmare_event_active():
            reward_bits += f", {NIGHTMARE_QUEST_TREES} 🎄"

        if do_loot:
            reward_bits += (
                f", {loot_txt}, "
                "(Grandmaster rolled: "
                f"{gm_roll})"
            )

        else:
            reward_bits += (
                ", none"
            )

        tier_display = (
            "Specialist"
            if lvl == 21
            else str(lvl)
        )

        lines.append(
            (
                f"{member.mention} - "
                f"{char} "
                f"{tier_display} - "
                f"||{reward_bits}||"
            )
        )

    DM_KEYS = 10

    if DOUBLE_QUEST_EVENT_ACTIVE:
        DM_KEYS *= 2

    out = (
        f"Quest Name: {qname}\n"
        f"Quest Description: {qdesc}\n"
        f"Quest Difficulty: {diff}\n"
        + "\n".join(
            lines
        )
        + (
            f"\nDM ||{DM_KEYS} 🗝️, {NIGHTMARE_QUEST_TREES} 🎄||"
            if nightmare_event_active()
            else f"\nDM ||{DM_KEYS} 🗝️||"
        )
    )

    if len(out) > 1900:
        await ctx.send(
            (
                "❌ Output too long for one message. "
                "Run with fewer players "
                "or shorter text."
            )
        )
        return

    # Specialist coins
    for (
        specialist_user_id,
        coin_amount
    ) in pending_specialist_coins.items():

        special_add(
            ctx.guild.id,
            specialist_user_id,
            coin_amount
        )

    # Level 20 quest keys
    for (
        player_user_id,
        key_amount
    ) in pending_player_keys.items():

        keys_add(
            ctx.guild.id,
            player_user_id,
            key_amount
        )

    # Nightmare Before Critmas quest currency
    if nightmare_event_active():
        for event_user_id in pending_event_tree_users:
            critmas_add_currency(
                ctx.guild.id, event_user_id, "tree", NIGHTMARE_QUEST_TREES
            )
        critmas_add_currency(
            ctx.guild.id, ctx.author.id, "tree", NIGHTMARE_QUEST_TREES
        )

    # DM keys
    keys_add(
        ctx.guild.id,
        ctx.author.id,
        DM_KEYS
    )

    await ctx.send(
        out
    )


# =========================
# ARCANE EXCHANGE
# =========================
@bot.command(
    name="arcaneexchange"
)
async def arcaneexchange_cmd(
    ctx: commands.Context
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    author_roles = {
        role.name
        for role in ctx.author.roles
    }

    if not (
        author_roles
        & PAYDAY_ALLOWED_ROLES
    ):
        await ctx.send(
            (
                "❌ Only The Hearth may "
                "use the Arcane Exchange."
            )
        )
        return

    rarity_counts = {
        "Legendary": 4,
        "Very Rare": 6,
        "Rare": 6,
        "Uncommon": 6,
        "Common": 6,
    }

    output_lines = []

    for rarity in [
        "Legendary",
        "Very Rare",
        "Rare",
        "Uncommon",
        "Common"
    ]:

        pool = LOOT_TABLE.get(
            rarity,
            []
        )

        if not pool:
            section = [
                f"**__{rarity}__**",
                "(No items loaded)"
            ]

            output_lines.append(
                "\n".join(
                    section
                )
            )

            continue

        count = min(
            rarity_counts[
                rarity
            ],
            len(pool)
        )

        items = random.sample(
            pool,
            count
        )

        item_width = max(
            len(name)
            for (
                name,
                _price
            ) in items
        )

        price_width = max(
            len(price)
            for (
                _name,
                price
            ) in items
        )

        section = [
            f"**__{rarity}__**",
            "```"
        ]

        for (
            name,
            price
        ) in items:

            section.append(
                (
                    f"{name:<{item_width}}  "
                    f"{price:>{price_width}}"
                )
            )

        section.append(
            "```"
        )

        output_lines.append(
            "\n".join(
                section
            )
        )

    final_output = (
        "\n\n".join(
            output_lines
        )
    )

    if len(final_output) > 1900:
        await ctx.send(
            "❌ Output too long."
        )
        return

    await ctx.send(
        final_output
    )


# =========================
# ELIXIR HALL: !elixirhall
# Separate random potion menu; does not affect general loot.
# =========================
@bot.command(
    name="elixirhall"
)
async def elixirhall_cmd(
    ctx: commands.Context
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    author_roles = {
        role.name
        for role in ctx.author.roles
    }

    # Match the existing Arcane Exchange's staff permission.
    if not (author_roles & PAYDAY_ALLOWED_ROLES):
        await ctx.send(
            "❌ Only The Hearth may stock the Elixir Hall."
        )
        return

    sections = []
    for rarity in POTION_RARITIES:
        pool = POTION_TABLE.get(rarity, [])
        desired = POTION_STOCK_COUNTS[rarity]
        count = min(desired, len(pool))

        if count == 0:
            sections.append(
                f"**__{rarity}__**\n(No potions loaded)"
            )
            continue

        # Unique picks within each rarity, freshly rolled per command.
        items = random.sample(pool, count)
        item_width = max(len("Potion"), *(len(name) for name, _ in items))
        price_width = max(len("Shop Price"), *(len(price) for _, price in items))

        section_lines = [
            f"**__{rarity}__**",
            "```",
            f"{'Potion':<{item_width}}  {'Shop Price':>{price_width}}",
            f"{'-' * item_width}  {'-' * price_width}",
        ]
        for name, price in items:
            section_lines.append(
                f"{name:<{item_width}}  {price:>{price_width}}"
            )
        section_lines.append("```")

        if count < desired:
            section_lines.append(
                f"*Only {count}/{desired} potions available in this rarity.*"
            )

        sections.append("\n".join(section_lines))

    # Do not fail if the complete menu exceeds Discord's 2,000 chars.
    header = "🧪 **The Elixir Hall — Today's Potion Stock**"
    continuation = "🧪 **The Elixir Hall — Continued**"
    message = header

    for section in sections:
        addition = "\n\n" + section
        if len(message) + len(addition) > 1900:
            await ctx.send(message)
            message = continuation + addition
        else:
            message += addition

    if message:
        await ctx.send(message)


# =========================
# RELOAD POTIONS: !reloadpotions
# =========================
@bot.command(
    name="reloadpotions"
)
async def reloadpotions_cmd(
    ctx: commands.Context
):
    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    author_roles = {
        role.name
        for role in ctx.author.roles
    }
    if not (author_roles & PAYDAY_ALLOWED_ROLES):
        await ctx.send(
            "❌ Only The Hearth may reload the potion catalog."
        )
        return

    global POTION_TABLE
    POTION_TABLE = load_potion_catalog(
        _repo_path(POTION_CSV_FILENAME)
    )
    counts = ", ".join(
        f"{rarity}: {len(POTION_TABLE[rarity])}"
        for rarity in POTION_RARITIES
    )
    await ctx.send(
        f"✅ Elixir Hall potion catalog reloaded.\n{counts}"
    )


# =========================
# APPROVE COMMAND: !approve
# =========================
ALLOWED_APPROVE_ROLES = {
    "Stewards",
    "The Hearth",
    "Scribe"
}

APPROVE_REMOVE_ROLES = {
    "Applicant"
}

APPROVE_ADD_ROLES = {
    "Guild Initiate",
    "Apprentice (2-4)",
    "Fresh Adventurer"
}

GUILD_AMBASSADOR_ROLE_NAME = (
    "Guild Ambassador"
)

FRESH_ADVENTURER_ROLE_NAME = (
    "Fresh Adventurer"
)


@bot.command(
    name="approve"
)
async def approve_cmd(
    ctx: commands.Context,
    member: Optional[
        discord.Member
    ] = None
):
    print(
        (
            f"!approve called by "
            f"{ctx.author} "
            f"with member={member}"
        ),
        flush=True
    )

    if ctx.guild is None:
        await ctx.send(
            "❌ This command can only be used in a server."
        )
        return

    if member is None:
        await ctx.send(
            "❌ Usage: `!approve @player`"
        )
        return

    author_role_names = {
        role.name
        for role in ctx.author.roles
    }

    if not (
        author_role_names
        & ALLOWED_APPROVE_ROLES
    ):
        await ctx.send(
            (
                "❌ Only members with the "
                "Stewards, The Hearth, "
                "or DM role may use this command."
            )
        )
        return

    guild = ctx.guild

    roles_to_remove = []

    for name in APPROVE_REMOVE_ROLES:

        role = discord.utils.get(
            guild.roles,
            name=name
        )

        if role is None:
            await ctx.send(
                (
                    "❌ Could not find "
                    f"the role: `{name}`"
                )
            )
            return

        roles_to_remove.append(
            role
        )

    roles_to_add = []

    for name in APPROVE_ADD_ROLES:

        role = discord.utils.get(
            guild.roles,
            name=name
        )

        if role is None:
            await ctx.send(
                (
                    "❌ Could not find "
                    f"the role: `{name}`"
                )
            )
            return

        roles_to_add.append(
            role
        )

    ambassador_role = discord.utils.get(
        guild.roles,
        name=(
            GUILD_AMBASSADOR_ROLE_NAME
        )
    )

    if ambassador_role is None:
        await ctx.send(
            (
                "❌ Could not find the role: "
                f"`{GUILD_AMBASSADOR_ROLE_NAME}`"
            )
        )
        return

    me = (
        guild.me
        or guild.get_member(
            bot.user.id
        )
    )

    if me is None:
        await ctx.send(
            "❌ I couldn't verify my server permissions."
        )
        return

    if not me.guild_permissions.manage_roles:
        await ctx.send(
            (
                "❌ I need the **Manage Roles** "
                "permission to do that."
            )
        )
        return

    for role in (
        roles_to_remove
        + roles_to_add
    ):
        if me.top_role <= role:
            await ctx.send(
                (
                    "❌ My bot role must be higher "
                    f"than `{role.name}` "
                    "to manage it."
                )
            )
            return

    if me.top_role <= member.top_role:
        await ctx.send(
            (
                "❌ My bot role must be higher "
                "than that member’s top role "
                "to edit their roles."
            )
        )
        return

    try:
        if roles_to_remove:
            await member.remove_roles(
                *roles_to_remove,
                reason=(
                    f"Approved by "
                    f"{ctx.author}"
                )
            )

        if roles_to_add:
            await member.add_roles(
                *roles_to_add,
                reason=(
                    f"Approved by "
                    f"{ctx.author}"
                )
            )

    except discord.Forbidden:
        await ctx.send(
            (
                "❌ Discord denied the role update. "
                "Check role hierarchy "
                "and permissions."
            )
        )
        return

    except discord.HTTPException as e:
        await ctx.send(
            (
                "❌ Failed to update roles: "
                f"{e}"
            )
        )
        return

    embed = discord.Embed(
        title="Welcome to the Guild! ✅",
        description=(
            f"{member.mention} you're approved!\n\n"

            "First, check out "
            "https://discord.com/channels/1464479110666649790/1464503181873647616 "
            "to select your preferred roles.\n\n"

            "**Our Guild Rules:**\n"
            "https://discord.com/channels/1464479110666649790/1557762596004827166\n\n"

            "**Want to chat with your fellow Guild Members?**\n"
            "https://discord.com/channels/1464479110666649790/1464523819309076532\n\n"

            "**Rules for RP?**\n"
            "https://discord.com/channels/1464479110666649790/1469524380408217833\n\n"

            "**Want to join an RP?**\n"
            "https://discord.com/channels/1464479110666649790/1464489594627162348\n\n"

            "Any further questions, do not hesitate to ping "
            f"{ambassador_role.mention} "
            "in "
            "https://discord.com/channels/1464479110666649790/1480193099195089056 "
            "for a guided tour of the server "
            "and how things work! 😁"
        ),
        color=theme_color()
    )

    embed = apply_theme(
        embed
    )

    await ctx.send(
        embed=embed
    )


# =========================
# ERROR HANDLER
# =========================
@bot.tree.error
async def on_app_command_error(
    interaction: discord.Interaction,
    error: Exception
):
    original = getattr(
        error,
        "original",
        None
    )

    shown = (
        original
        if original
        else error
    )

    print(
        "Slash command error:",
        repr(shown),
        flush=True
    )

    traceback.print_exception(
        type(shown),
        shown,
        shown.__traceback__
    )

    msg = (
        f"❌ Error: "
        f"`{type(shown).__name__}` — "
        f"{shown}"
    )

    try:
        if interaction.response.is_done():

            await interaction.followup.send(
                msg[:1900],
                ephemeral=True
            )

        else:
            await interaction.response.send_message(
                msg[:1900],
                ephemeral=True
            )

    except Exception:
        pass


# =========================
# PREFIX ERROR HANDLER
# =========================
@bot.event
async def on_command_error(
    ctx: commands.Context,
    error: Exception
):
    if isinstance(
        error,
        commands.MemberNotFound
    ):
        await ctx.send(
            (
                "❌ I couldn't find that member. "
                "Try `!approve @player`."
            )
        )
        return

    if isinstance(
        error,
        commands.MissingRequiredArgument
    ):
        command_name = (
            ctx.command.qualified_name
            if ctx.command
            else ""
        )

        if command_name == "approve":
            await ctx.send(
                "❌ Usage: `!approve @player`"
            )

        elif command_name == "qrecords":
            await ctx.send(
                (
                    '❌ Usage: !qrecords '
                    '"Name" "Desc" "Difficulty" '
                    '"xp-min/xp-max" '
                    '"gp-min/gp-max" '
                    '"loot/none" '
                    '@p char level ...'
                )
            )

        else:
            await ctx.send(
                (
                    "❌ That command is missing "
                    "a required argument."
                )
            )

        return

    if isinstance(
        error,
        commands.CommandNotFound
    ):
        return

    print(
        "Prefix command error:",
        repr(error),
        flush=True
    )

    traceback.print_exception(
        type(error),
        error,
        error.__traceback__
    )

    await ctx.send(
        (
            "❌ Command error: "
            f"`{type(error).__name__}` — "
            f"{error}"
        )
    )


# =========================
# READY
# =========================
@bot.event
async def on_ready():
    critmas_expire_unspent_if_due()
    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                SELECT message_id
                FROM sessions
            """)

            msg_ids = [
                int(r[0])
                for r in cur.fetchall()
            ]

    for mid in msg_ids:
        bot.add_view(
            RPView(
                mid
            )
        )

    try:
        await bot.tree.sync()

        print(
            "Slash commands synced.",
            flush=True
        )

    except Exception as e:
        print(
            "Command sync failed:",
            repr(e),
            flush=True
        )

        traceback.print_exc()

    # This lets Railway prove
    # which prefix commands loaded.
    print(
        "Prefix commands registered:",
        sorted(
            command.name
            for command in bot.commands
        ),
        flush=True
    )

    print(
        (
            f"Logged in as {bot.user} "
            f"(guilds={len(bot.guilds)})"
        ),
        flush=True
    )


# =========================
# MAIN
# =========================
async def main():
    await start_web_server()

    asyncio.create_task(
        ticker_loop()
    )

    asyncio.create_task(
        knight_award_loop()
    )

    await bot.start(
        TOKEN
    )


if __name__ == "__main__":
    asyncio.run(
        main()
    )
