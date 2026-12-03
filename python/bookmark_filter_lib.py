#!/usr/bin/python
# -*- coding: utf-8 -*-
"""
UI-level filter for accidental demo bookmarks.

JKDemoMetadata extracts any `print "unknown cmd <X>\\n"` server message as a
bookmark so players can type `/ns`, `/bm`, `/niceshot`, etc. mid-game to mark
highlights. In practice, ~97%+ of stored `unknown cmd` entries are noise:
  - empty `""` entries from older DemoBot `\\n` gamestate acks
  - client/server mod commands sent on servers without that mod (`sm_timer`,
    `sm_whisp`, `nm_vchat`, `amhug`, `grapple`, `force_push`, `delay`, ...)
  - console typos of common JKA commands (`vot`, `vpte`, `tema`, `whos`,
    `whoius`, `rocn`, `reayd`, `ctfstas`, `vid_er`, ...)
  - accidental console key-mashes (`qw`, `aq`, `das`, `r`, `k`, `` ``` ``)
  - broken keybinds firing repeatedly within a single game

Filtering happens at read/render time (leaving raw `.dm_meta` and MongoDB
records untouched). Filename-extracted bookmarks (`src == 'filename'`) are
always preserved.
"""

import re
from collections import Counter

try:
    text_type = unicode
except NameError:
    text_type = str


# Marks that are unambiguously intentional highlight bookmarks (always kept,
# and also exempt from the per-game broken-bind repetition cap when in
# SPAM_EXEMPT_MARKS).
INTENTIONAL_ALLOW = frozenset([
    'ns', '/ns', 'niceshot', 'nice', 'bm', 'bookmark', 'clip', 'frag', 'shot',
    'wtf', 'wow', 'sick', 'lol', 'lmao', 'omg', 'cap', 'flag', 'return', 'ret',
    'boost', 'juke', 'clutch', 'midair', 'air', 'save', 'stash', 'mark', 'pog',
    'nutty', 'dirty', 'filthy', 'nasty', 'clean', 'epic', 'insane', 'crazy',
    'gg', 'rip', 'rekt', 'boom', 'savedemo', 'highlight', 'vid', 'movie',
    'op', 'ez',
])

SPAM_EXEMPT_MARKS = frozenset([
    'ns', '/ns', 'niceshot', 'bm', 'bookmark', 'clip', 'frag', 'highlight',
    'mark',
])

# Known JKA / base_enhanced / JA+ / jaPRO / SMod / NewMod commands, cvars,
# passwords, and chat-in-console words that are never intentional bookmarks.
EXACT_NOISE = frozenset((
    'delay grapple saber stats stat login logout register players player '
    'playerlist spec specs spectator afk pause unpause ready notready kill '
    'selfkill suicide class force npc tier rank ratings flipkick interact '
    'hide hideingame tele sit eat emoji emoten datapad jetpack gslay gunslay '
    'gunslap protect avoid killtracker refreshservertime time timenudge '
    'missing test aimtest neg pack base pay call who whom whois ctfpug '
    'pureping pass set seta sets setu vstr exec exc write bind binds unbind '
    'sens sensitivity sense fov fps name nam nan rename top rtop toplist '
    'topspeed team teams red blue say tell follow nextmap map mappool mapool '
    'maplist maps restart quit exit disconnect disco dis reconnect quitgame '
    'status scores score kot pies piesek join gamma default translate whisper '
    'models model nodel show shownet all pickable volume vol rae aim '
    'crosshair myratio extracting unrar edit ctf bar bam get training '
    'duodebug varmath admin nmvchat elo elos reroll cvar cvarlist start end '
    'brb disable enable autospeed rps cointoss newmod poshelp giveall use '
    'log draw med self what new yes wjpos wgius djlawbdjkas savedmeo '
    'savedemio savedewmo savedmo savedeni info list sm am'
).split())

# Engine cvar / client-mod / server-mod command prefixes.
PREFIX_NOISE = (
    'sm_', 'sm-', 'nm_', 'nm-', 'cg_', 'cl_', 'sv_', 'r_', 's_', 'm_', 'in_',
    'ui_', 'com_', 'net_', 'g_', 'bot_', 'mme_', 'jp_', 'japro_', 'ja_',
    'vid_', 'vid-', 'vid:', 'am', 'esm', 'ems', 'admcmd', 'force_', 'forc_',
    'force', 'engage_', 'dual_', 'callvote', 'calvote', 'vote', 'say_team',
    'team_say', 'http:', 'https:', 'www.', 'centerview', 'whois', 'toptime',
    'toptiem', 'savepos', 'loadpos', 'saveconfig', 'rcon', 'password',
    'pasword', 'passsword', 'weapon', 'client', 'server', 'race', 'siege',
    'ctfstat', 'pugstat', 'strafe', 'unlag',
)

# Common commands frequently typo'd in console (matched via Damerau-Levenshtein
# distance, catching single-char transpositions like tema/rocn/voet/reayd).
TYPO_TARGETS = (
    'whois', 'vote', 'callvote', 'team', 'ready', 'rcon', 'password', 'stats',
    'ctfstats', 'toptime', 'toptimes', 'scores', 'players', 'spec', 'specs',
    'pause', 'unpause', 'name', 'bind', 'ban', 'kick', 'quit', 'disconnect',
    'reconnect', 'status', 'serverstatus', 'maplist', 'mappool', 'login',
    'register', 'follow', 'kill', 'vid_restart', 'record', 'stoprecord',
    'say_team', 'team_say', 'nextmap', 'amstatus', 'amlogin', 'amtele',
    'amsurrender', 'amhug', 'amflip', 'exec', 'rate', 'snaps', 'sensitivity',
    'gamma', 'whisper', 'sm_timer', 'sm_whisp', 'grapple', 'saber', 'unlagged',
    'strafe', 'weapon', 'cointoss', 'clientlist', 'pugstats', 'model',
)

_NON_LETTER_RE = re.compile(r'[a-z]')
_DIGITS_ONLY_RE = re.compile(r'^[0-9]+$')
_BAD_CHAR_RE = re.compile(r"[\\^`#\[\]\(\)|_'\x22,:;?!+.]")
_FILE_EXT_RE = re.compile(r'\.(?:cfg|wav|mp3|dll|exe|pk3|bsp|txt|log|dm_2[56])$')
_WASD_CHARS = frozenset('qwasdfzxcert')
_VALID_SHORT_WORDS = frozenset((
    'ret cap air wtf sad mad rad ace red fed dad cat rat fat car war far ear '
    'art eat'
).split())

MAX_PER_GAME_REPEAT = 5


def _damerau_levenshtein(a, b):
    if abs(len(a) - len(b)) > 2:
        return 3
    la, lb = len(a), len(b)
    d = [[0] * (lb + 1) for _ in range(la + 1)]
    for i in range(la + 1):
        d[i][0] = i
    for j in range(lb + 1):
        d[0][j] = j
    for i in range(1, la + 1):
        ai = a[i - 1]
        for j in range(1, lb + 1):
            cost = 0 if ai == b[j - 1] else 1
            best = d[i - 1][j] + 1
            ins = d[i][j - 1] + 1
            if ins < best:
                best = ins
            sub = d[i - 1][j - 1] + cost
            if sub < best:
                best = sub
            if i > 1 and j > 1 and ai == b[j - 2] and a[i - 2] == b[j - 1]:
                trans = d[i - 2][j - 2] + 1
                if trans < best:
                    best = trans
            d[i][j] = best
    return d[la][lb]


def _normalize_mark(raw):
    if raw is None:
        return ''
    if not isinstance(raw, text_type):
        try:
            raw = raw.decode('utf-8', 'ignore')
        except Exception:
            raw = str(raw)
    return raw.strip().lower()


def is_accidental_mark(raw_mark):
    """Return True if a raw `unknown cmd` mark looks like accidental noise."""
    s = _normalize_mark(raw_mark)
    if not s:
        return True
    if s in INTENTIONAL_ALLOW:
        return False
    # 1-2 char console slips (all intentional 2-char marks are in INTENTIONAL_ALLOW)
    if len(s) <= 2 or len(s) > 20:
        return True
    if _DIGITS_ONLY_RE.match(s) or not _NON_LETTER_RE.search(s):
        return True
    if _BAD_CHAR_RE.search(s) or s.startswith('-'):
        return True
    if '/' in s and s != '/ns':
        return True
    if _FILE_EXT_RE.search(s):
        return True
    if s.startswith('y?'):
        return True
    # 3-char accidental WASD / console-toggle key mashes (das, fsd, etc.)
    if len(s) == 3 and all(ch in _WASD_CHARS for ch in s) and s not in _VALID_SHORT_WORDS:
        return True
    if s in EXACT_NOISE:
        return True
    for p in PREFIX_NOISE:
        if s.startswith(p):
            return True
    for target in TYPO_TARGETS:
        max_d = 2 if (len(target) >= 6 or target == 'whois') else 1
        if _damerau_levenshtein(s, target) <= max_d:
            return True
    return False


def filter_bookmarks(bookmarks, mark_key='mark', src_key='src', max_per_game=MAX_PER_GAME_REPEAT):
    """
    Filter a list of bookmark dicts from a single game/map/demo.

    Preserves all filename-extracted bookmarks (`src == 'filename'`) untouched,
    drops accidental/typo/client-mod marks, and drops any non-exempt mark that
    fires more than `max_per_game` times in the same game (broken keybind).
    """
    if not bookmarks:
        return []

    cmd_counts = Counter()
    for bm in bookmarks:
        if not isinstance(bm, dict):
            continue
        if bm.get(src_key) == 'filename':
            continue
        raw = bm.get(mark_key)
        if raw is None and mark_key == 'mark':
            raw = bm.get('m')
        k = _normalize_mark(raw)
        if k:
            cmd_counts[k] += 1

    out = []
    for bm in bookmarks:
        if not isinstance(bm, dict):
            continue
        if bm.get(src_key) == 'filename':
            out.append(bm)
            continue
        raw = bm.get(mark_key)
        if raw is None and mark_key == 'mark':
            raw = bm.get('m')
        k = _normalize_mark(raw)
        if is_accidental_mark(k):
            continue
        if max_per_game and k not in SPAM_EXEMPT_MARKS and cmd_counts[k] > max_per_game:
            continue
        out.append(bm)
    return out
