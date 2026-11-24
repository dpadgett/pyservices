#!/usr/bin/python
# -*- coding: utf-8 -*-
"""
Position- and Ping-Adjusted TrueSkill Rating Engine (pos_ping_rating).

Maintains a separate side-by-side rating alongside Classic TrueSkill (`rating`):
  - Latent Global Baseline Skill: G_p ~ N(g_mu, g_sigma^2)
  - Zero-Sum Orthogonal Per-Position Skill Contrasts: R_{p, k} ~ N(r_mu, r_sigma^2)
    for k in ('offense', 'chase', 'base', 'mid'), projected onto sum_k pi_{p,k} R_{p,k} = 0
    so career skill changes update G_p cleanly without inflating all roles simultaneously.
  - Empirical 4v4 CTF Role Leverage around the match lobby mean (1*1.20 + 2*1.00 + 1*0.80 = 4.00):
      chase:   1.20x deviation from lobby mean
      offense: 1.00x deviation from lobby mean
      mid:     1.00x deviation from lobby mean
      base:    0.80x deviation from lobby mean
  - Archive-calibrated Role-Specific Ping Handicap (centered at 55ms archive median):
      base:    -0.68 mu (-68 Elo / +100ms)
      offense: -1.15 mu (-115 Elo / +100ms)
      mid/unk: -1.25 mu (-125 Elo / +100ms)
      chase:   -1.95 mu (-195 Elo / +100ms)
  - Pace-Normalized Margin of Victory (`mov_mult`):
      Projects capture differential onto a 20-minute post-map_restart pace, giving full
      blowout credit to early capturelimit / 7-cap mercy finishes and early `/callvote endmatch`
      concessions while damping 1-cap early-disconnect aborts and sudden-death overtime.
  - Calendar-Time Inactivity Sigma Expansion:
      Keeps steady-state `g_sigma` aligned with Classic Elo during active weekly play while
      widening uncertainty `g_sigma` across extended layoffs (>7 days, up to 730 days) with
      zero `g_mu` handicap loophole.
  - Shared Team/Map Variance Tail Calibration (`PRED_BETA_SCALE = 1.22`) &
    Odds-Only Pairwise Teammate Synergy (`synergy`):
      Calibrates pre-match win probabilities (`pred_red_prob`) without penalizing solo Elo gains.

Uses exact closed-form 2-team Gaussian expectation propagation (~300x faster than
mpmath factor graphs and zero RAM bloat).
"""
from __future__ import division

import collections
from datetime import datetime
import math
import re

import ctf_position_lib

ROLES = ('offense', 'chase', 'base', 'mid')

MU_OLD = 25.0
MU_NEW = 15.0
RESET_CUTOFF = datetime(2021, 4, 10)

SIGMA_INIT = 25.0 / 3.0
BETA = 25.0 / 6.0
PRED_BETA_SCALE = 1.22
TAU_GLOBAL = 25.0 / 300.0
IDLE_GRACE_DAYS = 7.0
TAU_IDLE_PER_DAY = 0.035
MAX_IDLE_DAYS = 730.0

DRAW_PROB = 0.10
# Inverse normal CDF((0.10 + 1)/2) * BETA = 0.12566134685507416 * (25/6)
# Matches trueskill.calc_draw_margin(0.10, size) == DRAW_MARGIN_UNIT * sqrt(size) to 1e-16
DRAW_MARGIN_UNIT = 0.12566134685507416 * BETA

ROLE_WEIGHT = 0.40
ROLE_PRIOR_SIGMA = 1.60
TAU_ROLE = 0.060

ROLE_LEVERAGE_BY_POS = {
    'chase': 1.20,
    'offense': 1.00,
    'mid': 1.00,
    'base': 0.80,
    'unknown': 1.00,
}

PING_MIN_MS = 15.0
PING_BASELINE_MS = 55.0
PING_CAP_MS = 195.0
PING_DEFAULT_MS = 55.0
PING_CLAMP_WINDOW_MS = 35.0

PING_BETA_BY_POS = {
    'base': 0.68,
    'offense': 1.15,
    'mid': 1.25,
    'chase': 1.95,
    'unknown': 1.25,
}

SYNERGY_DECAY = 0.96
SYNERGY_LR = 0.090
SYNERGY_CLAMP = 1.00
SYNERGY_MIN_ABS = 0.005
SYNERGY_MAX_PEERS = 60


def _norm_pdf(x):
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def _norm_cdf(x):
    return 0.5 * math.erfc(-x / math.sqrt(2.0))


def _v_win(t, eps_c):
    x = t - eps_c
    if x < -10.0:
        inv = 1.0 / x
        return -x - inv + 2.0 * (inv ** 3)
    denom = _norm_cdf(x)
    if denom < 1e-300:
        return -x
    return _norm_pdf(x) / denom


def _w_win(t, eps_c):
    x = t - eps_c
    if x < -10.0:
        inv2 = 1.0 / (x * x)
        return 1.0 - inv2 + 6.0 * inv2 * inv2
    vw = _v_win(t, eps_c)
    return vw * (vw + x)


def _v_draw(t, eps_c):
    a = -eps_c - t
    b = eps_c - t
    denom = _norm_cdf(b) - _norm_cdf(a)
    if denom < 1e-15:
        return -a if t > 0 else -b
    return (_norm_pdf(a) - _norm_pdf(b)) / denom


def _w_draw(t, eps_c):
    a = -eps_c - t
    b = eps_c - t
    denom = _norm_cdf(b) - _norm_cdf(a)
    if denom < 1e-15:
        return 1.0
    vd = _v_draw(t, eps_c)
    return vd * vd + (b * _norm_pdf(b) - a * _norm_pdf(a)) / denom


def normalize_server_key(sv_hostname):
    s = ctf_position_lib.strip_q3_colors(sv_hostname or '').lower()
    s = re.sub(r'[^a-z0-9]+', '', s)
    return s[:24] or 'default'


def _median(vals):
    if not vals:
        return None
    arr = sorted(vals)
    n = len(arr)
    mid = n // 2
    if n % 2 == 1:
        return float(arr[mid])
    return 0.5 * float(arr[mid - 1] + arr[mid])


def _percentile(vals, pct):
    if not vals:
        return None
    arr = sorted(vals)
    idx = max(0, min(len(arr) - 1, int(round((len(arr) - 1) * pct))))
    return float(arr[idx])


def new_player_state(g_mu, g_sigma, num_games=0, post_reset_games=0, last_played=None):
    return {
        'g_mu': float(g_mu),
        'g_sigma': float(g_sigma),
        'games': int(num_games),
        'post_reset_games': int(post_reset_games),
        'last_played': last_played,
        'roles': {
            r: {'mu': 0.0, 'sigma': ROLE_PRIOR_SIGMA, 'games': 0.0}
            for r in ROLES
        },
        'recent_pings': [],
        'server_pings': {},
        'synergy': {},
    }


def _role_shares(st):
    active_roles = (
        ('offense', 'chase', 'base', 'mid')
        if st['roles']['mid']['games'] > 0.5
        else ('offense', 'chase', 'base')
    )
    tot = sum(st['roles'][r]['games'] + 1.5 for r in active_roles)
    out = {r: 0.0 for r in ROLES}
    for r in active_roles:
        out[r] = (st['roles'][r]['games'] + 1.5) / tot
    return out


def recenter_roles_zero_sum(st):
    """
    Projects role offsets R_{p,r} onto the zero-mean subspace sum_r (games_r / tot) * r_mu == 0
    without leaking role offset drift into g_mu.
    """
    tot_g = sum(st['roles'][r]['games'] for r in ROLES)
    if tot_g <= 1e-6:
        return
    mean_r_mu = sum((st['roles'][r]['games'] / tot_g) * st['roles'][r]['mu'] for r in ROLES)
    for r in ROLES:
        if st['roles'][r]['games'] > 0:
            st['roles'][r]['mu'] -= mean_r_mu
        else:
            st['roles'][r]['mu'] = 0.0


def _compact_synergy(syn_dict):
    if not syn_dict:
        return {}
    items = [
        (str(k), round(float(v), 4))
        for k, v in syn_dict.items()
        if abs(float(v)) >= SYNERGY_MIN_ABS
    ]
    if len(items) > SYNERGY_MAX_PEERS:
        items.sort(key=lambda kv: abs(kv[1]), reverse=True)
        items = items[:SYNERGY_MAX_PEERS]
    return dict(items)


def state_from_saved_doc(ppr_doc, fallback_num_games=0):
    """
    Reconstructs in-memory player state from a stored pos_ping_rating dict
    (from playerGameRatings.pos_ping_rating or sessionPlayers.pos_ping_rating).
    """
    if not isinstance(ppr_doc, dict):
        return None
    upd = ppr_doc.get('updated') if 'updated' in ppr_doc else ppr_doc
    if not isinstance(upd, dict) or 'raw' not in upd:
        return None
    g_raw = ppr_doc.get('global_raw') or upd.get('raw')
    g_mu = float(g_raw.get('mu', MU_NEW))
    g_sigma = float(g_raw.get('sigma', SIGMA_INIT))
    st = new_player_state(
        g_mu,
        g_sigma,
        int(ppr_doc.get('num_games', fallback_num_games) or 0),
        int(ppr_doc.get('post_reset_games', 0) or 0),
        ppr_doc.get('last_played'),
    )

    saved_roles = ppr_doc.get('roles') or {}
    for r in ROLES:
        sr = saved_roles.get(r)
        if isinstance(sr, dict):
            st['roles'][r] = {
                'mu': float(sr.get('raw_offset_mu', sr.get('mu', 0.0))),
                'sigma': min(ROLE_PRIOR_SIGMA, float(sr.get('raw_offset_sigma', sr.get('sigma', ROLE_PRIOR_SIGMA)))),
                'games': float(sr.get('games', 0.0)),
            }
    recenter_roles_zero_sum(st)

    pstats = ppr_doc.get('ping_stats') or {}
    if isinstance(pstats.get('recent'), list):
        st['recent_pings'] = [float(x) for x in pstats['recent'][-40:]]
    if isinstance(pstats.get('by_server'), dict):
        st['server_pings'] = {
            str(k): [float(x) for x in (v or [])[-12:]]
            for k, v in pstats['by_server'].items()
        }
    saved_syn = ppr_doc.get('synergy')
    if isinstance(saved_syn, dict):
        st['synergy'] = {
            str(k): float(v)
            for k, v in saved_syn.items()
            if isinstance(v, (int, float))
        }
    return st


def compute_summary_from_state(st):
    """
    Builds the compact player-level pos_ping_rating object stored on sessionPlayers
    (and mirrored on playerGameRatings.pos_ping_rating).
    """
    g_mu = float(st['g_mu'])
    g_sigma = float(st['g_sigma'])
    headline_friendly = g_mu - 3.0 * g_sigma

    roles_out = {}
    primary_pos = None
    best_games = 0.0
    for r in ROLES:
        rinfo = st['roles'][r]
        rg = float(rinfo['games'])
        rmu = float(rinfo['mu'])
        rsig = float(rinfo['sigma'])
        shrink = rg / (rg + 15.0) if rg > 0 else 0.0
        eff_shift = shrink * ROLE_WEIGHT * rmu
        extra_role_var = ((1.0 - shrink) * 0.35) ** 2 + (shrink * ROLE_WEIGHT * max(0.0, rsig - 0.95)) ** 2
        eff_sig = math.sqrt(g_sigma * g_sigma + extra_role_var)
        r_friendly = (g_mu + eff_shift) - 3.0 * eff_sig
        roles_out[r] = {
            'friendly': round(r_friendly, 5),
            'offset_elo': int(round(eff_shift * 100.0)),
            'games': round(rg, 2),
            'raw_offset_mu': round(rmu, 5),
            'raw_offset_sigma': round(rsig, 5),
        }
        if rg > best_games:
            best_games = rg
            primary_pos = r

    rec = st.get('recent_pings') or []
    med_ping = int(round(_median(rec))) if rec else None
    home_ping = int(round(_percentile(rec, 0.20))) if rec else None
    srv_compact = {
        k: [int(round(x)) for x in vals[-8:]]
        for k, vals in (st.get('server_pings') or {}).items()
        if vals
    }

    out = {
        'raw': {'mu': round(g_mu, 6), 'sigma': round(g_sigma, 6)},
        'global_raw': {'mu': round(g_mu, 6), 'sigma': round(g_sigma, 6)},
        'friendly': round(headline_friendly, 6),
        'primary_pos': primary_pos,
        'roles': roles_out,
        'ping_stats': {
            'median_ping': med_ping,
            'home_ping': home_ping,
            'recent': [int(round(x)) for x in rec[-30:]],
            'by_server': srv_compact,
        },
        'synergy': _compact_synergy(st.get('synergy')),
        'num_games': int(st.get('games', 0)),
        'post_reset_games': int(st.get('post_reset_games', 0)),
    }
    if st.get('last_played') is not None:
        out['last_played'] = st['last_played']
    return out


def extract_client_median_pings(inflated_match):
    c_pings = collections.defaultdict(list)
    for sc in (inflated_match.get('scores') or []):
        for fk in ('redplayers', 'blueplayers'):
            for pl in (sc.get(fk) or []):
                if not isinstance(pl, dict) or pl.get('client') is None:
                    continue
                pv = pl.get('ping')
                if isinstance(pv, (int, float)) and 5 <= pv <= 300:
                    c_pings[int(pl['client'])].append(float(pv))
    return {cid: _median(vals) for cid, vals in c_pings.items()}


def extract_played_minutes(inflated_match, fs, pid_cid_durations):
    """
    Extracts true post-map_restart match clock in minutes, preferring scoreboard
    `ctfstats['time in ms']` and `player['time']` over raw demo/server span so pre-restart
    warmup minutes never hide early capturelimit/mercy finishes or `endmatch` surrenders.
    """
    max_cs_ms = 0.0
    max_pl_t_mins = 0.0
    if isinstance(fs, dict):
        for tk in ('redplayers', 'blueplayers'):
            for pl in (fs.get(tk) or []):
                if not isinstance(pl, dict):
                    continue
                cms = (pl.get('ctfstats') or {}).get('time in ms')
                if isinstance(cms, (int, float)) and cms > max_cs_ms:
                    max_cs_ms = float(cms)
                pt = pl.get('time')
                if isinstance(pt, (int, float)) and 0 < pt <= 60 and pt > max_pl_t_mins:
                    max_pl_t_mins = float(pt)
    if max_cs_ms > 0.0:
        return max(1.0, max_cs_ms / 60000.0)
    if max_pl_t_mins > 0.0:
        return max(1.0, max_pl_t_mins)
    raw_dur_ms = float((inflated_match.get('map_end_time') or 0) - (inflated_match.get('map_start_time') or 0))
    max_cid_ms = 0.0
    for cids in (pid_cid_durations or {}).values():
        for _, dur in (cids or []):
            if dur > max_cid_ms:
                max_cid_ms = float(dur)
    if max_cid_ms > 0.0 and raw_dur_ms > max_cid_ms * 2.0:
        raw_dur_ms = max_cid_ms
    return max(1.0, raw_dur_ms / 60000.0)


def compute_pace_mov_multiplier(red_score, blue_score, played_mins):
    """
    Pace-normalized Margin of Victory multiplier:
      - Early finishes (< 18.2m) with cap_diff >= 3, <=12m 2-0 shutouts, or max_score >= 7
        (capturelimit / 7-cap mercy / early `/callvote endmatch` blowout surrender) project
        cap_diff onto a 20-minute pace (with +0.75 eff_diff concession credit on <16m endmatch).
      - Early 1-cap finishes (< 18.2m) damp eff_diff proportionally (disconnect/abort remake).
      - Sudden-death overtime (> 20.8m, cap_diff == 1) scales eff_diff slightly below 1.0.
      - Regulation finishes normalize around 20m (`4-2` -> ~1.00x, `3-2` -> ~0.87x, blowouts up to ~1.43x).
    """
    if red_score is None or blue_score is None or red_score == blue_score:
        return 1.0
    cap_diff = float(abs(red_score - blue_score))
    max_sc = max(red_score, blue_score)
    min_sc = min(red_score, blue_score)
    if played_mins < 18.2:
        if cap_diff >= 3.0 or (cap_diff == 2.0 and min_sc == 0 and played_mins <= 12.0) or max_sc >= 7:
            pace_diff = cap_diff * (20.0 / max(5.5, played_mins))
            concede_bonus = 0.75 if (played_mins < 16.0 and max_sc < 7 and cap_diff >= 3.0) else 0.0
            eff_diff = min(12.0, pace_diff + concede_bonus)
        else:
            eff_diff = cap_diff * (played_mins / 20.0)
    elif played_mins > 20.8 and cap_diff == 1.0:
        eff_diff = 20.0 / min(35.0, played_mins)
    else:
        eff_diff = min(10.0, cap_diff * (20.0 / max(18.5, min(22.0, played_mins))))
    return 0.66 + 0.30 * math.log(1.0 + eff_diff)


def compute_player_tau_sq(st, match_dt):
    """
    Computes dynamic variance growth tau^2 before a match:
      - Active play (<= 7 days idle): exact Classic `TAU_GLOBAL^2` so steady-state `g_sigma`
        matches Classic Elo scale with zero friendly-Elo offset.
      - Extended layoffs (> 7 days idle, capped at 730 days): expands `g_sigma^2` by
        `(days_idle - 7) * TAU_IDLE_PER_DAY^2` with zero `g_mu` rust handicap loophole.
    """
    base_tau_sq = TAU_GLOBAL ** 2
    prev_lp = st.get('last_played')
    if isinstance(match_dt, datetime) and isinstance(prev_lp, datetime) and match_dt > prev_lp:
        days_idle = (match_dt - prev_lp).total_seconds() / 86400.0
        if days_idle > IDLE_GRACE_DAYS:
            excess_days = min(MAX_IDLE_DAYS, days_idle) - IDLE_GRACE_DAYS
            return base_tau_sq + excess_days * (TAU_IDLE_PER_DAY ** 2)
    return base_tau_sq


def resolve_player_match_ping_and_roles(st, srv_key, cid_durations, client_pings, pos_map):
    """
    Determines a player's cleaned match ping (with server-history fallback and
    anti-spike clamping) and playtime-weighted role distribution {role: frac}.
    """
    tot_w = 0.0
    weighted_p = 0.0
    for cid, dur in cid_durations:
        if cid in client_pings and client_pings[cid] is not None:
            w = max(1.0, float(dur))
            weighted_p += w * client_pings[cid]
            tot_w += w
    obs_ping = (weighted_p / tot_w) if tot_w > 0 else None

    srv_hist = (st.get('server_pings') or {}).get(srv_key) or []
    all_hist = st.get('recent_pings') or []

    if obs_ping is None:
        if srv_hist:
            clean_ping = _median(srv_hist)
        elif all_hist:
            clean_ping = _median(all_hist)
        else:
            clean_ping = PING_DEFAULT_MS
    else:
        if len(srv_hist) >= 3:
            srv_med = _median(srv_hist)
            clean_ping = max(srv_med - PING_CLAMP_WINDOW_MS, min(srv_med + PING_CLAMP_WINDOW_MS, obs_ping))
        else:
            clean_ping = obs_ping

    role_acc = collections.Counter()
    role_tot = 0.0
    for cid, dur in cid_durations:
        pinfo = (pos_map or {}).get(str(cid))
        if not isinstance(pinfo, dict):
            continue
        prim = pinfo.get('pos')
        if prim not in ROLES:
            continue
        w = max(1.0, float(dur))
        swaps = [s for s in (pinfo.get('swaps') or []) if s in ROLES and s != prim]
        if swaps:
            role_acc[prim] += w * 0.65
            share = 0.35 / len(swaps)
            for sw in swaps:
                role_acc[sw] += w * share
        else:
            role_acc[prim] += w
        role_tot += w

    if role_tot > 0:
        role_dist = {r: role_acc[r] / role_tot for r in role_acc if role_acc[r] > 0}
        primary_pos = max(role_dist.items(), key=lambda kv: kv[1])[0]
    else:
        role_dist = {}
        primary_pos = None

    return (clean_ping, obs_ping, role_dist, primary_pos)


def compute_ping_handicap_mu(clean_ping, role_dist):
    clamped = max(PING_MIN_MS, min(float(clean_ping), PING_CAP_MS))
    delta_100 = (clamped - PING_BASELINE_MS) / 100.0
    if abs(delta_100) < 1e-9:
        return 0.0
    if role_dist:
        slope = sum(frac * PING_BETA_BY_POS.get(r, PING_BETA_BY_POS['unknown']) for r, frac in role_dist.items())
    else:
        slope = PING_BETA_BY_POS['unknown']
    return slope * delta_100


def compute_role_leverage(role_dist):
    if not role_dist:
        return 1.0
    return sum(frac * ROLE_LEVERAGE_BY_POS.get(r, 1.0) for r, frac in role_dist.items())


def rate_match_pos_ping(
    player_states,
    team_playtimes,
    pid_cid_durations,
    inflated_match,
    pos_map,
):
    """
    Runs a single 2-team Position + Ping TrueSkill update in-place on `player_states`
    for the players in `team_playtimes = {'RED': {pid: wt}, 'BLUE': {pid: wt}}`
    (where `wt = playtime / maptime`, matching `calculate_ranks_v4.py`).

    Returns `(per_player_match_records, match_pred_prob_red)`:
      per_player_match_records[pid] = dict to store at `playerGameRatings.pos_ping_rating`
    """
    fs = None
    for sc in (inflated_match.get('scores') or []):
        if sc.get('is_final'):
            fs = sc
            break
    if fs is None:
        return ({}, None)

    red_score = fs.get('red_score', 0)
    blue_score = fs.get('blue_score', 0)
    if red_score == blue_score:
        sgn_red, sgn_blue, is_draw = 1.0, -1.0, True
    elif red_score > blue_score:
        sgn_red, sgn_blue, is_draw = 1.0, -1.0, False
    else:
        sgn_red, sgn_blue, is_draw = -1.0, 1.0, False

    match_dt = inflated_match.get('time_created')
    srv_key = normalize_server_key(inflated_match.get('sv_hostname', ''))
    client_pings = extract_client_median_pings(inflated_match)
    played_mins = extract_played_minutes(inflated_match, fs, pid_cid_durations)
    mov_mult = compute_pace_mov_multiplier(red_score, blue_score, played_mins)

    tot_lobby_w = 0.0
    tot_lobby_mu = 0.0
    for tk in ('RED', 'BLUE'):
        for pid, wt in team_playtimes[tk].items():
            tot_lobby_w += wt
            tot_lobby_mu += wt * player_states[pid]['g_mu']
    lobby_mu = (tot_lobby_mu / tot_lobby_w) if tot_lobby_w > 0 else 20.0

    # Pairwise teammate chemistry (strictly for pre-match odds `prob_red`, never in solo Elo `d_mu`)
    syn_rmb_mu = 0.0
    eligible_by_team = {'RED': [], 'BLUE': []}
    for tk, sgn_rb in (('RED', 1.0), ('BLUE', -1.0)):
        elig = sorted([pid for pid, wt in team_playtimes[tk].items() if wt >= 0.5], key=str)
        eligible_by_team[tk] = elig
        for i in range(len(elig)):
            pa = elig[i]
            sa_map = player_states[pa].get('synergy') or {}
            for j in range(i + 1, len(elig)):
                pb = elig[j]
                sb_map = player_states[pb].get('synergy') or {}
                pair_val = 0.5 * (sa_map.get(str(pb), 0.0) + sb_map.get(str(pa), 0.0))
                syn_rmb_mu += sgn_rb * pair_val

    pre_snaps = {}
    latent_nodes = []  # (pid, kind, role_or_none, mu_prior, s2_prior, signed_w, abs_w)
    perf_noise_sq = 0.0
    const_shift_winner_minus_loser = 0.0
    pred_red_minus_blue_mu = syn_rmb_mu
    pred_var_sum = 0.0

    for team_name, sgn_win in (('RED', sgn_red), ('BLUE', sgn_blue)):
        sgn_rb = 1.0 if team_name == 'RED' else -1.0
        for pid, wt in team_playtimes[team_name].items():
            st = player_states[pid]
            before_summary = compute_summary_from_state(st)
            cid_durs = pid_cid_durations.get(pid) or []
            clean_ping, obs_ping, role_dist, prim_pos = resolve_player_match_ping_and_roles(
                st, srv_key, cid_durs, client_pings, pos_map
            )
            h_mu = compute_ping_handicap_mu(clean_ping, role_dist)
            lev = compute_role_leverage(role_dist)
            eff_w = wt * lev
            const_term = wt * (1.0 - lev) * lobby_mu - wt * h_mu

            tau_sq = compute_player_tau_sq(st, match_dt)
            g_s2 = min(SIGMA_INIT ** 2, (st['g_sigma'] ** 2) + tau_sq)
            latent_nodes.append((pid, 'g', None, st['g_mu'], g_s2, sgn_win * eff_w, eff_w))

            role_mu_sum_start = 0.0
            role_var_sum_start = 0.0
            if role_dist:
                pi_map = _role_shares(st)
                for r_name in ROLES:
                    contrast = role_dist.get(r_name, 0.0) - pi_map.get(r_name, 0.0)
                    if abs(contrast) < 1e-6:
                        continue
                    r_obj = st['roles'][r_name]
                    r_s2 = min(ROLE_PRIOR_SIGMA ** 2, (r_obj['sigma'] ** 2) + (TAU_ROLE ** 2))
                    rw = eff_w * ROLE_WEIGHT * contrast
                    latent_nodes.append((pid, 'r', r_name, r_obj['mu'], r_s2, sgn_win * rw, abs(rw)))
                    role_mu_sum_start += ROLE_WEIGHT * contrast * r_obj['mu']
                    role_var_sum_start += ((ROLE_WEIGHT * contrast) ** 2) * r_s2

            perf_noise_sq += (wt * BETA) ** 2
            const_shift_winner_minus_loser += sgn_win * const_term

            eff_start_mu = st['g_mu'] + role_mu_sum_start - h_mu
            eff_start_sig = math.sqrt(max(1e-6, g_s2 + role_var_sum_start))
            pred_red_minus_blue_mu += sgn_rb * (eff_w * (st['g_mu'] + role_mu_sum_start) + const_term)
            pred_var_sum += (eff_w ** 2) * (g_s2 + role_var_sum_start) + ((wt * BETA * PRED_BETA_SCALE) ** 2)

            pre_snaps[pid] = {
                'team': team_name,
                'wt': wt,
                'srv_key': srv_key,
                'clean_ping': clean_ping,
                'obs_ping': obs_ping,
                'role_dist': role_dist,
                'prim_pos': prim_pos,
                'h_mu': h_mu,
                'before_summary': before_summary,
                'role_mu_sum_start': role_mu_sum_start,
                'eff_start_mu': eff_start_mu,
                'eff_start_sig': eff_start_sig,
            }

    n_players = len(pre_snaps)
    if n_players == 0:
        return ({}, None)

    pred_denom = math.sqrt(max(1e-6, pred_var_sum))
    prob_red = min(1.0 - 1e-6, max(1e-6, _norm_cdf(pred_red_minus_blue_mu / pred_denom)))

    c_sq = perf_noise_sq + sum((abs_w ** 2) * s2 for _, _, _, _, s2, _, abs_w in latent_nodes)
    c = math.sqrt(max(1e-9, c_sq))
    d_mu = sum(sw * mu for _, _, _, mu, _, sw, _ in latent_nodes) + const_shift_winner_minus_loser
    eps_eff = DRAW_MARGIN_UNIT * math.sqrt(float(n_players))
    t_val = d_mu / c
    eps_c = eps_eff / c

    if is_draw:
        V = _v_draw(t_val, eps_c)
        W = _w_draw(t_val, eps_c)
    else:
        V = _v_win(t_val, eps_c)
        W = _w_win(t_val, eps_c)

    for pid, kind, r_name, mu, s2, sw, abs_w in latent_nodes:
        new_mu = mu + mov_mult * (sw * s2 / c) * V
        new_s2 = s2 * (1.0 - ((abs_w ** 2) * s2 / c_sq) * W)
        new_sig = math.sqrt(max(1e-6, new_s2))
        if kind == 'g':
            player_states[pid]['g_mu'] = new_mu
            player_states[pid]['g_sigma'] = new_sig
        else:
            player_states[pid]['roles'][r_name]['mu'] = new_mu
            player_states[pid]['roles'][r_name]['sigma'] = new_sig

    if not is_draw:
        surprise_red = (1.0 if red_score > blue_score else 0.0) - prob_red
        for tk, sgn_rb in (('RED', 1.0), ('BLUE', -1.0)):
            elig = eligible_by_team[tk]
            for i in range(len(elig)):
                pa = elig[i]
                sa_map = player_states[pa].setdefault('synergy', {})
                pa_str = str(pa)
                for j in range(i + 1, len(elig)):
                    pb = elig[j]
                    sb_map = player_states[pb].setdefault('synergy', {})
                    pb_str = str(pb)
                    old_val = 0.5 * (sa_map.get(pb_str, 0.0) + sb_map.get(pa_str, 0.0))
                    upd_val = max(-SYNERGY_CLAMP, min(SYNERGY_CLAMP, SYNERGY_DECAY * old_val + SYNERGY_LR * sgn_rb * surprise_red))
                    sa_map[pb_str] = upd_val
                    sb_map[pa_str] = upd_val

    out_records = {}
    is_post_reset = bool(isinstance(match_dt, datetime) and match_dt >= RESET_CUTOFF)
    for pid, snap in pre_snaps.items():
        st = player_states[pid]
        st['games'] += 1
        if is_post_reset:
            st['post_reset_games'] = int(st.get('post_reset_games', 0)) + 1
        if isinstance(match_dt, datetime):
            prev_lp = st.get('last_played')
            if prev_lp is None or match_dt > prev_lp:
                st['last_played'] = match_dt
        if len(st.get('synergy') or {}) > (SYNERGY_MAX_PEERS + 16):
            st['synergy'] = _compact_synergy(st['synergy'])
        for r_name, r_frac in snap['role_dist'].items():
            st['roles'][r_name]['games'] += snap['wt'] * r_frac
        recenter_roles_zero_sum(st)
        if snap['obs_ping'] is not None:
            st['recent_pings'].append(float(snap['obs_ping']))
            if len(st['recent_pings']) > 50:
                st['recent_pings'] = st['recent_pings'][-50:]
            s_arr = st['server_pings'].setdefault(snap['srv_key'], [])
            s_arr.append(float(snap['obs_ping']))
            if len(s_arr) > 15:
                st['server_pings'][snap['srv_key']] = s_arr[-15:]

        after_summary = compute_summary_from_state(st)
        before_summary = snap['before_summary']

        role_mu_sum_upd = sum(
            ROLE_WEIGHT * r_frac * st['roles'][r_name]['mu']
            for r_name, r_frac in snap['role_dist'].items()
        )
        role_var_sum_upd = sum(
            ((ROLE_WEIGHT * r_frac) ** 2) * (st['roles'][r_name]['sigma'] ** 2)
            for r_name, r_frac in snap['role_dist'].items()
        )
        eff_upd_mu = st['g_mu'] + role_mu_sum_upd - snap['h_mu']
        eff_upd_sig = math.sqrt(max(1e-6, (st['g_sigma'] ** 2) + role_var_sum_upd))

        base_start_f = before_summary['global_raw']['mu'] - 3.0 * before_summary['global_raw']['sigma']
        base_upd_f = after_summary['global_raw']['mu'] - 3.0 * after_summary['global_raw']['sigma']

        rec_out = {
            'start': {
                'raw': before_summary['raw'],
                'friendly': before_summary['friendly'],
            },
            'updated': {
                'raw': after_summary['raw'],
                'friendly': after_summary['friendly'],
            },
            'global_raw': after_summary['global_raw'],
            'effective_start': {
                'raw': {'mu': round(snap['eff_start_mu'], 5), 'sigma': round(snap['eff_start_sig'], 5)},
                'friendly': round(base_start_f + snap['role_mu_sum_start'] - snap['h_mu'], 5),
            },
            'effective_updated': {
                'raw': {'mu': round(eff_upd_mu, 5), 'sigma': round(eff_upd_sig, 5)},
                'friendly': round(base_upd_f + role_mu_sum_upd - snap['h_mu'], 5),
            },
            'pos': snap['prim_pos'],
            'ping': int(round(snap['clean_ping'])),
            'ping_handicap_elo': -int(round(snap['h_mu'] * 100.0)),
            'role_offset_elo': int(round(role_mu_sum_upd * 100.0)),
            'pred_red_prob': round(prob_red, 5),
            'mov_mult': round(mov_mult, 3),
            'roles': after_summary['roles'],
            'ping_stats': after_summary['ping_stats'],
            'synergy': after_summary['synergy'],
            'num_games': after_summary['num_games'],
            'post_reset_games': after_summary['post_reset_games'],
        }
        if 'last_played' in after_summary:
            rec_out['last_played'] = after_summary['last_played']
        out_records[pid] = rec_out

    return (out_records, prob_red)
