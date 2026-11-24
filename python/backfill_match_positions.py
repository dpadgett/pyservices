#!/usr/bin/python -u
# -*- coding: utf-8 -*-
"""
Memory-safe, throttled backfill of db.matchPositions (and db.enhancedPugPositions)
across all competitive matches (ma: True) in db.minmatches.

Designed for 256 MB WiredTiger environments:
  - Queries only 16-char _id strings up front (<2 MB).
  - Processes 25 matches per batch, freeing documents + gc.collect() + short sleep.
"""
from __future__ import division

import argparse
import collections
import copy
import datetime
import gc
import json
import subprocess
import sys
import time

from pymongo import MongoClient

import ctf_position_lib
import shrinker


def sync_enhanced_pug_positions(db, dry_run=False):
    t0 = time.time()
    out = subprocess.check_output([
        '/usr/bin/python3',
        '/home/pyservices/extract_enhanced_local.py',
        '--pug-positions-only',
    ])
    payload = json.loads(out.decode('utf-8'))
    items = payload.get('pug_positions') or []
    if not dry_run and items:
        now = datetime.datetime.utcnow()
        for start in range(0, len(items), 200):
            bulk = db.enhancedPugPositions.initialize_unordered_bulk_op()
            for item in items[start:start + 200]:
                mh = item.get('match_hash')
                if not mh:
                    continue
                bulk.find({'_id': mh}).upsert().replace_one({
                    '_id': mh,
                    'players': item.get('players') or [],
                    'updated_at': now,
                })
            bulk.execute()
    print('Synced %d enhanced.db PUG position records in %.2fs' % (len(items), time.time() - t0))
    return len(items)


def main():
    parser = argparse.ArgumentParser(description='Backfill db.matchPositions safely.')
    parser.add_argument('--limit', type=int, default=0, help='Max matches to process (0 = all)')
    parser.add_argument('--batch-size', type=int, default=25, help='Matches per batch')
    parser.add_argument('--sleep-ms', type=float, default=15.0, help='Sleep ms between batches')
    parser.add_argument('--skip-existing', action='store_true', help='Skip matches already at current schema version')
    parser.add_argument('--dm-ctf-only', action='store_true', help='Fast v1->v2 upgrade: populate dm_ctf for pre-ctfstats matches without recomputing existing positions')
    parser.add_argument('--no-enhanced-sync', action='store_true', help='Skip enhanced.db sync step')
    parser.add_argument('--dry-run', action='store_true', help='Compute without writing to MongoDB')
    args = parser.parse_args()

    db = MongoClient('mongodb').demos

    if not args.no_enhanced_sync and not args.dm_ctf_only:
        sync_enhanced_pug_positions(db, dry_run=args.dry_run)

    if args.dm_ctf_only:
        print('Scanning matchPositions for v1 -> v2 dm_ctf upgrade...')
        bump_only_ids = []
        need_dm_ids = []
        cur = db.matchPositions.find({'v': {'$lt': ctf_position_lib.SCHEMA_VERSION}}, {'players': 1, 'v': 1}).batch_size(250)
        for doc in cur:
            mid = doc['_id']
            pl = doc.get('players') or {}
            srcs = set(v.get('src') for v in pl.values())
            if 'server' in srcs or 'ctfstats' in srcs:
                bump_only_ids.append(mid)
            else:
                need_dm_ids.append(mid)

        print('v1->v2 split: %d server/ctfstats (schema bump only), %d events/other (.dm_meta scan)' % (
            len(bump_only_ids), len(need_dm_ids)
        ))
        if bump_only_ids and not args.dry_run:
            now = datetime.datetime.utcnow()
            for s_idx in range(0, len(bump_only_ids), 250):
                b_ids = bump_only_ids[s_idx:s_idx + 250]
                db.matchPositions.update_many(
                    {'_id': {'$in': b_ids}},
                    {'$set': {'v': ctf_position_lib.SCHEMA_VERSION, 'updated_at': now}},
                )
            print('Bumped schema version on %d server/ctfstats docs.' % len(bump_only_ids))
        del bump_only_ids
        gc.collect()

        if args.limit > 0:
            need_dm_ids = need_dm_ids[:args.limit]

        total = len(need_dm_ids)
        bsize = max(1, int(args.batch_size))
        sleep_s = max(0.0, float(args.sleep_ms) / 1000.0)
        stats = collections.Counter()
        processed = 0
        t_start = time.time()

        for offset in range(0, total, bsize):
            chunk_ids = need_dm_ids[offset:offset + bsize]
            raw_docs = {
                d['_id']: d
                for d in db.minmatches.find({'_id': {'$in': chunk_ids}})
            }
            now = datetime.datetime.utcnow()
            bulk = None if args.dry_run else db.matchPositions.initialize_unordered_bulk_op()
            bulk_n = 0

            for mid in chunk_ids:
                raw_m = raw_docs.get(mid)
                if raw_m is None:
                    continue
                try:
                    inf = shrinker.inflate_match(copy.deepcopy(raw_m))
                    dm_ctf = ctf_position_lib.extract_dm_meta_caps_rets(inf)
                except Exception as exc:
                    print('WARN match %s dm_ctf error: %s' % (mid, exc))
                    stats['errors'] += 1
                    processed += 1
                    continue

                processed += 1
                if dm_ctf is None:
                    stats['no_dm_ctf'] += 1
                elif dm_ctf.get('partial'):
                    stats['dm_ctf_partial'] += 1
                else:
                    stats['dm_ctf_exact'] += 1

                if bulk is not None:
                    upd = {'v': ctf_position_lib.SCHEMA_VERSION, 'updated_at': now}
                    if dm_ctf is not None:
                        upd['dm_ctf'] = dm_ctf
                    bulk.find({'_id': mid}).update_one({'$set': upd})
                    bulk_n += 1

            if bulk is not None and bulk_n > 0:
                bulk.execute()

            del raw_docs
            gc.collect()

            if processed % 500 < bsize or offset + bsize >= total:
                elapsed = max(0.001, time.time() - t_start)
                print('[%d/%d] %.1f matches/s | elapsed=%.1fs | stats=%s' % (
                    processed, total, processed / elapsed, elapsed, dict(stats)
                ))
            if sleep_s > 0 and offset + bsize < total:
                time.sleep(sleep_s)

        print('dm_ctf upgrade complete in %.1fs! Summary: %s' % (time.time() - t_start, dict(stats)))
        return

    print('Fetching competitive match IDs (ma: True)...')
    all_mids = [
        doc['_id']
        for doc in db.minmatches.find({'ma': True}, {'_id': 1}).sort('t', -1)
    ]

    if args.skip_existing:
        existing = set(
            doc['_id']
            for doc in db.matchPositions.find({'v': ctf_position_lib.SCHEMA_VERSION}, {'_id': 1})
        )
        before_n = len(all_mids)
        all_mids = [m for m in all_mids if m not in existing]
        print('Filtered %d -> %d uncached matches' % (before_n, len(all_mids)))

    if args.limit > 0:
        all_mids = all_mids[:args.limit]

    total = len(all_mids)
    print('Starting backfill over %d matches (batch_size=%d, sleep_ms=%.1f, dry_run=%s)...' % (
        total, args.batch_size, args.sleep_ms, args.dry_run
    ))

    tier_counts = collections.Counter()
    mid_role_matches = 0
    processed = 0
    t_start = time.time()

    bsize = max(1, int(args.batch_size))
    sleep_s = max(0.0, float(args.sleep_ms) / 1000.0)

    for offset in range(0, total, bsize):
        chunk_ids = all_mids[offset:offset + bsize]
        enh_map = {
            d['_id']: d.get('players') or []
            for d in db.enhancedPugPositions.find({'_id': {'$in': chunk_ids}})
        }
        raw_docs = {
            d['_id']: d
            for d in db.minmatches.find({'_id': {'$in': chunk_ids}})
        }

        now = datetime.datetime.utcnow()
        bulk = None if args.dry_run else db.matchPositions.initialize_unordered_bulk_op()
        bulk_n = 0

        for mid in chunk_ids:
            raw_m = raw_docs.get(mid)
            if raw_m is None:
                continue
            try:
                inf = shrinker.inflate_match(copy.deepcopy(raw_m))
                players_pos, dm_ctf = ctf_position_lib.resolve_match_positions_and_ctf(
                    inf,
                    enh_pug_players=enh_map.get(mid),
                )
            except Exception as exc:
                print('WARN match %s error: %s' % (mid, exc))
                tier_counts['errors'] += 1
                processed += 1
                continue
            processed += 1
            if not players_pos:
                tier_counts['empty_or_non_ctf'] += 1
            else:
                srcs = set(v.get('src') for v in players_pos.values())
                if 'server' in srcs:
                    tier_counts['server'] += 1
                elif 'ctfstats' in srcs:
                    tier_counts['ctfstats'] += 1
                else:
                    tier_counts['events'] += 1
                if any(v.get('pos') == 'mid' for v in players_pos.values()):
                    mid_role_matches += 1

            if bulk is not None:
                doc = {
                    '_id': mid,
                    'v': ctf_position_lib.SCHEMA_VERSION,
                    'n_demos': len(inf.get('demos') or []),
                    'players': players_pos,
                    'updated_at': now,
                }
                if dm_ctf is not None:
                    doc['dm_ctf'] = dm_ctf
                bulk.find({'_id': mid}).upsert().replace_one(doc)
                bulk_n += 1

        if bulk is not None and bulk_n > 0:
            bulk.execute()

        del raw_docs
        del enh_map
        gc.collect()

        if processed % 500 < bsize or offset + bsize >= total:
            elapsed = max(0.001, time.time() - t_start)
            rate = processed / elapsed
            print('[%d/%d] %.1f matches/s | elapsed=%.1fs | tiers=%s | 5v5_mid=%d' % (
                processed, total, rate, elapsed, dict(tier_counts), mid_role_matches
            ))

        if sleep_s > 0 and offset + bsize < total:
            time.sleep(sleep_s)

    print('Backfill complete in %.1fs! Summary: %s (5v5+ mid matches: %d)' % (
        time.time() - t_start, dict(tier_counts), mid_role_matches
    ))


if __name__ == '__main__':
    main()
