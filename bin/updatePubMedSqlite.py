#!/usr/bin/env python3
"""Patch an existing PubMed.db with the sections extracted since it was built.

The nightly delta is one update file: roughly 23k citations against 41M, or
0.05% of the database. Rebuilding all ~580M rows to absorb that took 4.5-7.5
hours; applying it in place takes minutes.

Correctness argument
--------------------
The pipeline's revision rule has always been: for each PMID the highest
numbered section containing it wins, rows from lower sections are discarded,
and PMIDs listed in NCBI's cumulative deleted.pmids.gz are dropped entirely.
Since every new section is numbered above every already-applied section, the
following reproduces a full rebuild exactly:

  touched = {pmids in the new sections} | {pmids newly listed as deleted}
  delete every row for touched pmids from all five tables
  re-insert the new sections' rows, keeping only each pmid's winning section
  and skipping pmids in the deleted list

A pmid not mentioned in any new section cannot have changed its winner, so
untouched rows are provably still correct.

Everything happens in one transaction against a staging copy of the database.
A crash rolls the staging copy back; the deployed database is never opened for
writing.

Exit codes: 0 applied (or nothing to do), 3 "cannot be done incrementally,
rebuild instead", 1 error.
"""

import argparse
import glob
import json
import os
import re
import sqlite3
import sys
import time
from itertools import islice

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pubmed_tables as pt

NEEDS_REBUILD = 3
INSERT_BATCH = 20000
DELETE_BATCH = 5000

# A jump this large means deleted.pmids.prev.gz was lost or the rotation broke,
# not that NCBI deleted a million citations overnight.
MAX_NEWLY_DELETED = 100000

_started = time.time()


def log(*args):
	print('[%s +%5.1fs]' % (time.strftime('%H:%M:%S'), time.time() - _started),
	      *args, file=sys.stderr, flush=True)


def die(message, code=1):
	log('ERROR: %s' % message)
	sys.exit(code)


def batched(iterable, size):
	iterator = iter(iterable)
	while True:
		chunk = list(islice(iterator, size))
		if not chunk:
			return
		yield chunk


def source_inventory(source_glob):
	"""(baseline_year, highest section number) across the downloaded XML files."""
	years, sections = set(), []
	for path in glob.glob(source_glob):
		m = re.search(r'pubmed(\d+)n(\d+)\.xml', os.path.basename(path))
		if m:
			years.add(m.group(1))
			sections.append(m.group(2))
	return years, (max(sections) if sections else None)


def check_preconditions(conn, args, applied):
	"""Refuse anything the incremental path cannot represent faithfully."""
	complete, incomplete = pt.list_sections(args.sections, require_complete=True)
	on_disk = set(complete) | set(incomplete)

	vanished = applied - on_disk
	if vanished:
		die('%d applied sections are missing from %s (e.g. %s); the section tree and '
		    'the database disagree' % (len(vanished), args.sections, sorted(vanished)[:5]),
		    NEEDS_REBUILD)

	pending_incomplete = sorted(set(incomplete) - applied)
	if pending_incomplete:
		die('sections %s have no %s marker -- a previous extraction was interrupted. '
		    'Delete those directories and re-run the extractor.'
		    % (pending_incomplete, pt.COMPLETE_MARKER), NEEDS_REBUILD)

	new = sorted(set(complete) - applied)

	# "Highest section wins" only holds while section numbers keep increasing.
	# They restart at 0001 when NCBI publishes a new annual baseline.
	if new and applied and min(new) <= max(applied):
		die('new section %s is not above the highest applied section %s -- this looks '
		    'like an annual baseline turnover. Wipe sections/ and run a full rebuild.'
		    % (min(new), max(applied)), NEEDS_REBUILD)

	# Catch the silent-stall modes: a baseline year change, or files downloaded
	# but never extracted.
	years, newest_source = source_inventory(args.source_glob)
	recorded_year = pt.get_state(conn, 'baseline_year')
	if len(years) > 1:
		die('update files span multiple baseline years %s; expected one' % sorted(years),
		    NEEDS_REBUILD)
	year = years.pop() if years else None
	if year and recorded_year and year != recorded_year:
		die('update files are from baseline year %s but the database was built from %s. '
		    'Wipe sections/ and run a full rebuild.' % (year, recorded_year), NEEDS_REBUILD)
	if newest_source and newest_source not in on_disk:
		die('%s has been downloaded but never extracted into %s/%s'
		    % (newest_source, args.sections, newest_source), NEEDS_REBUILD)

	return new, year


def existing_versions(applied, candidates, sections_dir):
	"""{pmid: highest PubMed article Version already in the database}, for `candidates` only.

	The database does not store versions; they live in each applied section's pub-ver.txt.gz, which the
	extractor writes for every record. Reading all of them (small files) and keeping only the candidates
	is cheaper than a schema change and stays correct because sections/ is the source of truth."""
	best = {}
	for section in sorted(applied):
		for pmid, version in pt.read_section_versions(section, sections_dir).items():
			if pmid in candidates and version >= best.get(pmid, 0):
				best[pmid] = version
	return best


def collect_winners(new_sections, sections_dir, deleted, applied):
	"""(sectionmap, pmcidmap, touched, kept): winners among the new sections, and the pmids touched.

	Winner rule (PUBMED-QUIRKS.md section 1): the record with the highest PubMed article Version wins, wherever
	it is; on equal versions the later section wins. A new record that carries a LOWER version than the one
	already in the database changes nothing: that pmid is not touched and is counted in `kept`."""
	new_ids = set()
	for section in new_sections:
		for pmid, _ in pt.read_section_ids(section, sections_dir):
			new_ids.add(pmid)
	have = existing_versions(applied, new_ids, sections_dir)
	log('%d pmids in the new sections; %d already in the database' % (len(new_ids), len(have)))

	sectionmap, pmcidmap, bestver, kept = {}, {}, dict(have), set()
	for section in new_sections:                         # ascending: on equal versions the later section wins
		versions = pt.read_section_versions(section, sections_dir)
		n = 0
		for pmid, pmcid in pt.read_section_ids(section, sections_dir):
			n += 1
			v = versions.get(pmid, 1)
			if v < bestver.get(pmid, 0):
				if pmid in have and bestver[pmid] == have[pmid]:
					kept.add(pmid)                   # the stored record outranks this one
				continue
			bestver[pmid] = v
			kept.discard(pmid)
			sectionmap[pmid] = section
			if pmcid:
				pmcidmap[pmid] = pmcid
			else:
				pmcidmap.pop(pmid, None)
		log('section %s: %d ids' % (section, n))
	touched = set(sectionmap)
	for pmid in deleted:
		sectionmap.pop(pmid, None)
		pmcidmap.pop(pmid, None)
	return sectionmap, pmcidmap, touched, kept


def apply_delta(conn, args, new_sections, sectionmap, pmcidmap, touched):
	deleted_rows = {}
	inserted_rows = {}
	pmids = []
	for pmid in touched:
		try:
			pmids.append(int(pmid))
		except ValueError:
			log('skipping non-numeric pmid %r' % pmid)

	conn.execute('BEGIN IMMEDIATE')

	# Per-pmid deletes rather than `WHERE pmid IN (SELECT ...)`: with 23k pmids
	# against a 404M-row table the planner must use idx_<t>_pmid, and an equality
	# lookup guarantees it.
	for table in pt.TABLE_ORDER:
		removed = 0
		cur = conn.cursor()
		for chunk in batched(pmids, DELETE_BATCH):
			cur.executemany('DELETE FROM [%s] WHERE pmid = ?' % table,
			                [(p,) for p in chunk])
			removed += cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
		deleted_rows[table] = removed
		log('%s: deleted %d rows' % (table, removed))

	for table in pt.TABLE_ORDER:
		cols = pt.columns(table)
		sql = 'INSERT INTO [%s] (%s) VALUES (%s)' % (
			table, ', '.join('[%s]' % c for c in cols), ', '.join('?' * len(cols)))
		added = 0
		cur = conn.cursor()
		for section in new_sections:
			rows = pt.iter_rows(table, section, args.sections, sectionmap, pmcidmap)
			for chunk in batched(rows, INSERT_BATCH):
				cur.executemany(sql, chunk)
				added += len(chunk)
		inserted_rows[table] = added
		log('%s: inserted %d rows' % (table, added))

	return deleted_rows, inserted_rows


def seed(conn, args):
	"""One-off: record which sections a pre-existing database already contains.

	Lets an incremental run start against today's deployed database instead of
	waiting for the next full rebuild. Verified before it is trusted: the
	newest sections' records must actually be in `info` under their own section
	number, which is only true if that section was part of the build.
	"""
	sections = pt.list_sections(args.sections)
	if not sections:
		die('no sections found in %s' % args.sections)

	for section in sections[-args.seed_verify_sections:]:
		sample = []
		for pmid, _ in pt.read_section_ids(section, args.sections):
			sample.append(int(pmid))
			if len(sample) >= 200:
				break
		if not sample:
			continue
		placeholders = ','.join('?' * len(sample))
		found = conn.execute(
			'SELECT count(DISTINCT pmid) FROM info WHERE pmid IN (%s) AND section = ?'
			% placeholders, sample + [int(section)]).fetchone()[0]
		# Only the newest section approaches 100%: in older ones many pmids have
		# since been revised into a later section, or deleted. The check is here
		# to catch a database that does not contain the section at all, which
		# scores 0, so the bar is deliberately low.
		if found < len(sample) * 0.3:
			die('section %s: only %d of %d sampled pmids are in the database under that '
			    'section -- it does not look like this database contains that section'
			    % (section, found, len(sample)))
		log('section %s verified (%d/%d sampled pmids present)' % (section, found, len(sample)))

	pt.ensure_state_tables(conn)
	conn.execute('DELETE FROM applied_sections')
	pt.record_sections(conn, sections, 'seed')
	pt.set_state(conn, 'schema_version', str(pt.SCHEMA_VERSION))
	pt.set_state(conn, 'mode', 'seed')
	pt.set_state(conn, 'max_section', sections[-1])
	years, _ = source_inventory(args.source_glob)
	if len(years) == 1:
		pt.set_state(conn, 'baseline_year', years.pop())
	if args.seed_count_rows:
		log('counting rows (slow)')
		pt.set_row_counts(conn, pt.true_row_counts(conn))
	pt.set_state(conn, 'seeded_at', time.strftime('%Y-%m-%dT%H:%M:%S'))
	conn.commit()
	log('seeded %d sections into %s' % (len(sections), args.db))


def main():
	parser = argparse.ArgumentParser(description=__doc__,
	                                 formatter_class=argparse.RawDescriptionHelpFormatter)
	parser.add_argument('--db', required=True, help='staging copy of the database to patch')
	parser.add_argument('--sections', default='sections')
	parser.add_argument('--deleted', default='deleted.pmids.gz')
	parser.add_argument('--prev-deleted', default='deleted.pmids.prev.gz')
	parser.add_argument('--source-glob', default='updatefiles/pubmed*.xml.gz')
	parser.add_argument('--json', help='write the run summary here as well as to stdout')
	parser.add_argument('--dry-run', action='store_true',
	                    help='report what would be applied, then roll back')
	parser.add_argument('--force-deletions', action='store_true',
	                    help='apply an unexpectedly large deletion batch anyway')
	parser.add_argument('--seed', action='store_true',
	                    help='record the on-disk sections as already applied (one-off migration)')
	parser.add_argument('--seed-verify-sections', type=int, default=3)
	parser.add_argument('--seed-count-rows', action='store_true',
	                    help='with --seed, also record true row counts (slow full scan)')
	args = parser.parse_args()

	if not os.path.exists(args.db):
		die('%s does not exist' % args.db)

	conn = sqlite3.connect(args.db)
	conn.isolation_level = None
	pt.tune(conn, synchronous='OFF')

	if args.seed:
		seed(conn, args)
		conn.close()
		return

	applied = pt.get_applied_sections(conn)
	if not applied:
		die('%s has no applied_sections state; it predates incremental updates and '
		    'must be rebuilt (or seeded with --seed)' % args.db, NEEDS_REBUILD)

	new_sections, year = check_preconditions(conn, args, applied)

	deleted = pt.read_pmid_set(args.deleted)
	prev_deleted = pt.read_pmid_set(args.prev_deleted)
	if not deleted:
		die('%s is missing or empty' % args.deleted)
	newly_deleted = deleted - prev_deleted
	log('%d sections to apply; %d deleted pmids total, %d newly deleted'
	    % (len(new_sections), len(deleted), len(newly_deleted)))
	if len(newly_deleted) > MAX_NEWLY_DELETED and not args.force_deletions:
		die('%d newly deleted pmids exceeds the sanity limit of %d -- '
		    '%s is probably stale or missing. Re-run with --force-deletions if this '
		    'is genuine.' % (len(newly_deleted), MAX_NEWLY_DELETED, args.prev_deleted))

	if not new_sections and not newly_deleted:
		log('nothing to do')
		summary = {'mode': 'incremental', 'noop': True, 'new_sections': [],
		           'newly_deleted_count': 0, 'newly_deleted_sample': [], 'touched': 0,
		           'deleted_rows': {}, 'inserted_rows': {},
		           'row_counts_before': pt.get_row_counts(conn) or {},
		           'row_counts': pt.get_row_counts(conn) or {}}
		emit(summary, args)
		conn.close()
		return

	sectionmap, pmcidmap, touched, kept = collect_winners(new_sections, args.sections, deleted, applied)
	touched |= newly_deleted
	log('%d pmids touched (%d will be re-inserted); %d new records left out because the database holds a '
	    'higher version' % (len(touched), len(sectionmap), len(kept)))

	deleted_rows, inserted_rows = apply_delta(
		conn, args, new_sections, sectionmap, pmcidmap, touched)

	counts = pt.get_row_counts(conn) or {}
	new_counts = {}
	for table in pt.TABLE_ORDER:
		if table in counts:
			new_counts[table] = counts[table] - deleted_rows[table] + inserted_rows[table]

	if args.dry_run:
		conn.execute('ROLLBACK')
		log('dry run -- rolled back')
	else:
		pt.record_sections(conn, new_sections, 'incremental')
		if new_counts:
			pt.set_row_counts(conn, new_counts)
		pt.set_state(conn, 'mode', 'incremental')
		pt.set_state(conn, 'built_at', time.strftime('%Y-%m-%dT%H:%M:%S'))
		if new_sections:
			pt.set_state(conn, 'max_section', max(new_sections))
		if year:
			pt.set_state(conn, 'baseline_year', year)
		conn.execute('COMMIT')
		log('committed')

	summary = {
		'mode': 'incremental',
		'noop': False,
		'dry_run': args.dry_run,
		'new_sections': new_sections,
		'newly_deleted_count': len(newly_deleted),
		# Sampled rather than dumped in full: the gate only needs enough to prove
		# deletions landed, and a bad rotation can make this list a million long.
		'newly_deleted_sample': sorted(newly_deleted)[:5000],
		'touched': len(touched),
		'reinserted_pmids': len(sectionmap),
		'kept_higher_version': len(kept),
		'deleted_rows': deleted_rows,
		'inserted_rows': inserted_rows,
		'row_counts_before': counts,
		'row_counts': new_counts,
		'freelist_count': conn.execute('PRAGMA freelist_count').fetchone()[0],
		'seconds': round(time.time() - _started, 1),
	}
	emit(summary, args)
	conn.close()


def emit(summary, args):
	text = json.dumps(summary)
	if args.json:
		with open(args.json, 'w') as fh:
			fh.write(text + '\n')
	print(text, flush=True)


if __name__ == '__main__':
	main()
