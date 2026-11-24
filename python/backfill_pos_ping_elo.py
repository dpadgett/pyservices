#!/usr/bin/python -u
# -*- coding: utf-8 -*-
"""
Memory-safe chronological backfill of Position + Ping Elo (`pos_ping_rating`)
across all rated matches in `db.playerGameRatings`, keeping Classic Elo (`rating`)
100% untouched for side-by-side comparison.
"""
from __future__ import division

import argparse
import collections
import copy
from datetime import datetime
import gc
import json
import math
import time

from bson.objectid import ObjectId
from pymongo import MongoClient

import ctf_position_lib
import pos_ping_elo_lib
import shrinker


def _norm_cdf(x):
    return 0.5 * math.erfc(-x / math.sqrt(2.0))


def extract_match_team_playtimes(raw_match, sgs, sess_to_pid):
    """
    Mirrors calculate_ranks_v4.updaterank() playtime extraction and balance gates.
    Returns (inflated_match, team_playtimes, pid_cid_durations) or (None, None, None) if skipped.
    """
    # Group sessiongames by playerid (merging reconnects on different IPs in same match)
    by_pid = collections.defaultdict(list)
    for sg in sgs:
        sk = json.dumps(sg['_id']['session'], sort_keys=True)
        pid = sess_to_pid.get(sk)
        if pid is None:
            return (None, None, None)
        for g in (sg.get('games') or []):
            by_pid[pid].append(copy.deepcopy(g))

    for pid, games in by_pid.items():
        games.sort(key=lambda g: g.get('start', 0))
        allteams = [tm for g in games for tm in (g.get('teams') or []) if tm.get('team') in ('RED', 'BLUE')]
        for idx, tm in enumerate(allteams):
            for t2 in allteams[idx + 1:]:
                if t2['start'] < tm['end'] and tm['start'] <= t2['end']:
                    if (tm['end'] - t2['start']) < 60 * 1000 and len(games) > 1:
                        continue
                    if str(pid) == '58665935cb15c72b1c0acf25':
                        return (None, None, None)
                    return (None, None, None)

    inf = shrinker.inflate_match(copy.deepcopy(raw_match))
    fs = None
    for sc in (inf.get('scores') or []):
        if sc.get('is_final'):
            fs = sc
            break
    if fs is None:
        return (None, None, None)

    maptime = float((inf.get('map_end_time') or 0) - (inf.get('map_start_time') or 0))
    if maptime <= 0:
        return (None, None, None)

    teamtime = {'RED': {}, 'BLUE': {}}
    pid_cid_durations = {}

    for pid, games in by_pid.items():
        for g in games:
            t_list = g.get('teams') or []
            for idx in range(1, max(1, len(t_list) - 1)):
                if idx >= len(t_list) - 1:
                    break
                prevt, currt, nextt = t_list[idx - 1], t_list[idx], t_list[idx + 1]
                if (
                    prevt.get('team') == 'SPECTATOR'
                    and currt.get('team') in ('RED', 'BLUE')
                    and nextt.get('team') in ('RED', 'BLUE')
                    and (currt.get('end', 0) - currt.get('start', 0)) < 30 * 1000
                ):
                    del t_list[idx]
                    break

        active_by_team = {'RED': 0.0, 'BLUE': 0.0}
        for g in games:
            for tm in (g.get('teams') or []):
                tname = tm.get('team')
                if tname in active_by_team:
                    raw_dur = max(0.0, float(tm.get('end', 0) - tm.get('start', 0)))
                    if raw_dur < 180 * 1000 and 'gamestart' in tm and 'gameend' in tm:
                        active_by_team[tname] += max(0.0, float(tm['gameend'] - tm['gamestart']))
                    else:
                        active_by_team[tname] += raw_dur

        if (active_by_team['RED'] + active_by_team['BLUE']) < 30 * 1000:
            continue
        teams_played = [tm for tm in ('RED', 'BLUE') if active_by_team[tm] >= 30 * 1000]
        if len(teams_played) != 1:
            return (None, None, None)

        pteam = teams_played[0]
        playtime = 0.0
        cids = []
        for g in games:
            cid = g.get('clientid')
            g_dur = 0.0
            for tm in (g.get('teams') or []):
                if tm.get('team') == pteam:
                    d = max(0.0, float(tm.get('end', 0) - tm.get('start', 0)))
                    playtime += d
                    g_dur += d
            if cid is not None and g_dur > 0:
                cids.append((int(cid), g_dur))
        teamtime[pteam][pid] = playtime
        pid_cid_durations[pid] = cids

    all_times = [tv for players in teamtime.values() for tv in players.values()]
    if not all_times:
        return (None, None, None)

    maxtime = max(all_times)
    if maxtime > 0 and maptime > maxtime * 2.0:
        maptime = maxtime
    if maxtime > maptime:
        scale = maptime / maxtime
        for players in teamtime.values():
            for pid in list(players.keys()):
                players[pid] = players[pid] * scale

    foursred = sum(tt / maptime for tt in teamtime['RED'].values())
    foursblue = sum(tt / maptime for tt in teamtime['BLUE'].values())
    if abs(foursred - foursblue) > 0.5:
        return (None, None, None)
    if foursred < 2.5 or foursblue < 2.5:
        return (None, None, None)
    if foursred > 5.5 or foursblue > 5.5:
        return (None, None, None)

    team_playtimes = {
        'RED': {pid: tt / maptime for pid, tt in teamtime['RED'].items()},
        'BLUE': {pid: tt / maptime for pid, tt in teamtime['BLUE'].items()},
    }
    return (inf, team_playtimes, pid_cid_durations)


def main():
    parser = argparse.ArgumentParser(description='Backfill side-by-side Position + Ping Elo.')
    parser.add_argument('--batch-size', type=int, default=50, help='Matches per batch')
    parser.add_argument('--sleep-ms', type=float, default=15.0, help='Inter-batch sleep ms')
    parser.add_argument('--limit', type=int, default=0, help='Limit matches (0 = all)')
    parser.add_argument('--dry-run', action='store_true', help='Benchmark without writing to MongoDB')
    args = parser.parse_args()

    db = MongoClient('mongodb').demos

    print('Fetching distinct rated match IDs...')
    rated_mids = set(db.playerGameRatings.distinct('_id.match'))
    ordered_mids = [
        d['_id']
        for d in db.minmatches.find({'ma': True}, {'_id': 1}).sort('t', 1)
        if d['_id'] in rated_mids
    ]
    if args.limit > 0:
        ordered_mids = ordered_mids[:args.limit]
    total = len(ordered_mids)
    print('Replaying %d rated matches chronologically (batch_size=%d, sleep_ms=%.1f, dry_run=%s)...' % (
        total, args.batch_size, args.sleep_ms, args.dry_run
    ))

    sess_to_pid = {}
    for s in db.sessions.find({'playerid': {'$exists': True}}, {'_id': 1, 'playerid': 1}).batch_size(500):
        sess_to_pid[json.dumps(s['_id'], sort_keys=True)] = s['playerid']

    player_states = {}  # ObjectId -> state dict
    classic_latest = {}

    bsize = max(1, int(args.batch_size))
    sleep_s = max(0.0, float(args.sleep_ms) / 1000.0)

    classic_ll = 0.0
    posping_ll = 0.0
    classic_brier = 0.0
    posping_brier = 0.0
    classic_acc = 0
    posping_acc = 0
    n_decisive = 0
    processed = 0
    updated_docs = 0
    t_start = time.time()

    for offset in range(0, total, bsize):
        chunk_ids = ordered_mids[offset:offset + bsize]
        pgr_by_m = collections.defaultdict(dict)
        for r in db.playerGameRatings.find({'_id.match': {'$in': chunk_ids}}):
            pgr_by_m[r['_id']['match']][r['_id']['player']] = r
        pos_by_m = {}
        for pdoc in db.matchPositions.find({'_id': {'$in': chunk_ids}}, {'players': 1}):
            pos_by_m[pdoc['_id']] = pdoc.get('players') or {}
        sg_by_m = collections.defaultdict(list)
        for sg in db.sessionGames.find({'_id.match': {'$in': chunk_ids}, 'is_match': True}):
            sg_by_m[sg['_id']['match']].append(sg)
        mm_proj = {
            '_id': 1, 's': 1, 'e': 1, 'n': 1, 'h': 1, 't': 1, 'ma': 1,
            'sc.fi': 1, 'sc.rs': 1, 'sc.bs': 1,
            'sc.r.c': 1, 'sc.r.p': 1, 'sc.r.t': 1, 'sc.r.cs.time in ms': 1,
            'sc.b.c': 1, 'sc.b.p': 1, 'sc.b.t': 1, 'sc.b.cs.time in ms': 1,
        }
        mm_by_m = {}
        for m in db.minmatches.find({'_id': {'$in': chunk_ids}}, mm_proj):
            m.setdefault('d', [])
            mm_by_m[m['_id']] = m

        bulk_pgr = None if args.dry_run else db.playerGameRatings.initialize_unordered_bulk_op()
        bulk_n = 0

        for mid in chunk_ids:
            processed += 1
            raw_m = mm_by_m.get(mid)
            pgr_map = pgr_by_m.get(mid)
            if not raw_m or not pgr_map:
                continue

            inf, team_playtimes, pid_cid_durations = extract_match_team_playtimes(
                raw_m, sg_by_m.get(mid, []), sess_to_pid
            )
            if inf is None:
                continue

            # Initialize any unseen player from their exact Classic Elo seed on their first rated match
            match_dt = inf.get('time_created') or datetime(2020, 1, 1)
            for tm_key in ('RED', 'BLUE'):
                for pid in team_playtimes[tm_key]:
                    if pid not in player_states:
                        pgr_doc = pgr_map.get(pid)
                        if pgr_doc and 'rating' in pgr_doc and 'start' in pgr_doc['rating']:
                            sraw = pgr_doc['rating']['start']['raw']
                            prev_g = max(0, int(pgr_doc.get('num_games', 1)) - 1)
                            player_states[pid] = pos_ping_elo_lib.new_player_state(
                                sraw['mu'], sraw['sigma'], prev_g
                            )
                        else:
                            init_mu = pos_ping_elo_lib.MU_NEW if match_dt > pos_ping_elo_lib.RESET_CUTOFF else pos_ping_elo_lib.MU_OLD
                            player_states[pid] = pos_ping_elo_lib.new_player_state(
                                init_mu, pos_ping_elo_lib.SIGMA_INIT, 0
                            )
                    pgr_doc = pgr_map.get(pid)
                    if pgr_doc and 'rating' in pgr_doc and 'updated' in pgr_doc['rating']:
                        classic_latest[pid] = pgr_doc['rating']['updated']

            pos_map = pos_by_m.get(mid)
            if not pos_map:
                full_m = db.minmatches.find_one({'_id': mid})
                if full_m:
                    pos_map = ctf_position_lib.resolve_match_positions(shrinker.inflate_match(full_m))

            # Evaluate Classic pre-match win probability for benchmark comparison
            c_dmu = 0.0
            c_var = 0.0
            c_ok = True
            for tm_key, sgn in (('RED', 1.0), ('BLUE', -1.0)):
                for pid, wt in team_playtimes[tm_key].items():
                    pgr_doc = pgr_map.get(pid)
                    if not pgr_doc or 'rating' not in pgr_doc:
                        c_ok = False
                        break
                    sraw = pgr_doc['rating']['start']['raw']
                    c_dmu += sgn * wt * sraw['mu']
                    c_var += (wt ** 2) * ((sraw['sigma'] ** 2) + (pos_ping_elo_lib.BETA ** 2))

            records, pp_prob_red = pos_ping_elo_lib.rate_match_pos_ping(
                player_states,
                team_playtimes,
                pid_cid_durations,
                inf,
                pos_map,
            )

            fs = None
            for sc in (inf.get('scores') or []):
                if sc.get('is_final'):
                    fs = sc
                    break
            if c_ok and fs and fs.get('red_score') != fs.get('blue_score') and pp_prob_red is not None:
                red_won = 1.0 if fs['red_score'] > fs['blue_score'] else 0.0
                c_prob_red = min(1.0 - 1e-6, max(1e-6, _norm_cdf(c_dmu / math.sqrt(max(1e-6, c_var)))))
                classic_ll += -(red_won * math.log(c_prob_red) + (1.0 - red_won) * math.log(1.0 - c_prob_red))
                posping_ll += -(red_won * math.log(pp_prob_red) + (1.0 - red_won) * math.log(1.0 - pp_prob_red))
                classic_brier += (red_won - c_prob_red) ** 2
                posping_brier += (red_won - pp_prob_red) ** 2
                if (c_prob_red >= 0.5) == (red_won == 1.0):
                    classic_acc += 1
                if (pp_prob_red >= 0.5) == (red_won == 1.0):
                    posping_acc += 1
                n_decisive += 1

            if bulk_pgr is not None and records:
                for pid, rec in records.items():
                    bulk_pgr.find({'_id': {'player': pid, 'match': mid}}).update_one({
                        '$set': {'pos_ping_rating': rec}
                    })
                    bulk_n += 1
                    updated_docs += 1

        if bulk_pgr is not None and bulk_n > 0:
            bulk_pgr.execute()

        del mm_by_m, sg_by_m, pos_by_m, pgr_by_m
        gc.collect()

        if processed % 1000 < bsize or offset + bsize >= total:
            el = max(0.001, time.time() - t_start)
            print('[%d/%d] %.1f matches/s | elapsed=%.1fs | classic_LL=%.5f vs pos_ping_LL=%.5f' % (
                processed,
                total,
                processed / el,
                el,
                classic_ll / max(1, n_decisive),
                posping_ll / max(1, n_decisive),
            ))
        if sleep_s > 0 and offset + bsize < total:
            time.sleep(sleep_s)

    if not args.dry_run and player_states:
        print('Writing latest pos_ping_rating summaries to sessionPlayers (%d players)...' % len(player_states))
        pids = list(player_states.keys())
        for s_idx in range(0, len(pids), 200):
            pbulk = db.sessionPlayers.initialize_unordered_bulk_op()
            for pid in pids[s_idx:s_idx + 200]:
                summary = pos_ping_elo_lib.compute_summary_from_state(player_states[pid])
                pbulk.find({'_id': pid}).update_one({'$set': {'pos_ping_rating': summary}})
            pbulk.execute()

    print('\n=== Benchmark Summary (%d decisive matches) ===' % n_decisive)
    print('Classic Elo   : LogLoss=%.5f | Brier=%.5f | Accuracy=%.2f%%' % (
        classic_ll / max(1, n_decisive),
        classic_brier / max(1, n_decisive),
        100.0 * classic_acc / max(1, n_decisive),
    ))
    print('Pos+Ping Elo  : LogLoss=%.5f | Brier=%.5f | Accuracy=%.2f%%' % (
        posping_ll / max(1, n_decisive),
        posping_brier / max(1, n_decisive),
        100.0 * posping_acc / max(1, n_decisive),
    ))
    print('Updated playerGameRatings docs: %d (dry_run=%s)' % (updated_docs, args.dry_run))

    # Print sample top 20 active players (>46 games) comparing Classic vs Pos+Ping
    qualified = [(pid, st) for pid, st in player_states.items() if st['games'] > 46]
    qualified.sort(key=lambda kv: pos_ping_elo_lib.compute_summary_from_state(kv[1])['friendly'], reverse=True)
    top_pids = [kv[0] for kv in qualified[:25]]
    p_names = {}
    if top_pids:
        for doc in db.sessionPlayers.find({'_id': {'$in': top_pids}}, {'name': 1, 'last_name': 1, 'rating': 1}):
            nm = ctf_position_lib.strip_q3_colors(doc.get('name') or doc.get('last_name') or '')
            cl_f = doc.get('rating', {}).get('friendly')
            p_names[doc['_id']] = (nm, cl_f)

    print('\nTop 25 Players (Pos+Ping vs Classic):')
    for rank_i, (pid, st) in enumerate(qualified[:25], 1):
        summ = pos_ping_elo_lib.compute_summary_from_state(st)
        nm, cl_f = p_names.get(pid, (str(pid), None))
        nm_utf8 = nm[:18].encode('utf-8', 'replace') if not isinstance(nm, str) else nm[:18]
        pp_elo = int(math.floor(summ['friendly'] * 100))
        cl_elo = int(math.floor(cl_f * 100)) if cl_f is not None else 0
        med_p = summ['ping_stats'].get('median_ping')
        role_str = ' '.join(
            '%s:%d(%dg)' % (r[:3], int(math.floor(summ['roles'][r]['friendly'] * 100)), int(round(summ['roles'][r]['games'])))
            for r in ('offense', 'chase', 'base')
            if summ['roles'][r]['games'] >= 3
        )
        print('%2d. %-18s | Pos+Ping: %4d | Classic: %4d (%+4d) | MedPing: %3sms | %s' % (
            rank_i, nm_utf8, pp_elo, cl_elo, pp_elo - cl_elo, str(med_p), role_str
        ))


if __name__ == '__main__':
    main()
