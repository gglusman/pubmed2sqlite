#!/usr/bin/env python3
"""Decide whether a freshly built or freshly patched PubMed.db may be deployed.

This replaces the old gate, which compared file sizes and deployed if the ratio
fell between 0.9 and 1.1. That test says nothing useful about an incrementally
updated database: patching 0.05% of the rows moves the file size by far less
than the noise floor, so the ratio is ~1.000 whether the update worked or wrote
nothing at all.

What is checked instead:
  * the schema is intact -- all eight tables and their indexes, and info.pmid is the primary key
  * row-count arithmetic closes exactly (before - deleted + inserted == after)
  * records from the newly applied sections really are in the database, with
    their source titles, under their own section number and no older one
  * pmids newly listed as deleted really are gone
  * representative lookups on every table still answer, and answer quickly

Everything here is index-driven and finishes in seconds. A full
PRAGMA integrity_check reads all ~95GB and is deliberately not run nightly;
pass --integrity-check on rebuild nights if you want it.

Exit codes: 0 deploy, 2 do not deploy, 1 error.
"""

import argparse
import gzip
import json
import os
import sqlite3
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pubmed_tables as pt

REJECT = 2
SMOKE_BUDGET_SECONDS = 60

_failures = []
_notes = []


def ok(message):
	print('  ok      %s' % message, flush=True)


def note(message):
	_notes.append(message)
	print('  note    %s' % message, flush=True)


def fail(message):
	_failures.append(message)
	print('  FAIL    %s' % message, flush=True)


def check_schema(conn):
	have_tables = set(row[0] for row in conn.execute(
		"SELECT name FROM sqlite_master WHERE type='table'"))
	have_indexes = set(row[0] for row in conn.execute(
		"SELECT name FROM sqlite_master WHERE type='index'"))
	for table in pt.TABLE_ORDER:
		if table not in have_tables:
			fail('table %s is missing' % table)
			continue
		for field in pt.index_columns(table):
			name = 'idx_%s_%s' % (table, field)
			if name not in have_indexes:
				fail('index %s is missing' % name)
		cols = [row[1] for row in conn.execute('PRAGMA table_info([%s])' % table)]
		if cols != pt.columns(table):
			fail('table %s has columns %s, expected %s' % (table, cols, pt.columns(table)))
	if not _failures:
		pk = [row[1] for row in conn.execute('PRAGMA table_info([info])') if row[5]]
		if pk != ['pmid']:
			fail('info primary key is %r, expected [pmid]' % pk)
		else:
			ok('schema: %d tables, %d indexes, columns as expected, info.pmid is the primary key'
			   % (len(pt.TABLE_ORDER), sum(len(pt.index_columns(t)) for t in pt.TABLE_ORDER)))


def check_state(conn, mode):
	applied = pt.get_applied_sections(conn)
	if not applied:
		fail('applied_sections is missing or empty')
		return
	version = pt.get_state(conn, 'schema_version')
	if version != str(pt.SCHEMA_VERSION):
		fail('schema_version is %r, expected %r' % (version, str(pt.SCHEMA_VERSION)))
	recorded_mode = pt.get_state(conn, 'mode')
	if recorded_mode not in ('full', 'full-v2', 'incremental', 'seed'):
		fail('build_state mode is %r' % recorded_mode)
	ok('state: %d applied sections, mode=%s, max_section=%s'
	   % (len(applied), recorded_mode, pt.get_state(conn, 'max_section')))


def check_row_arithmetic(conn, summary):
	before = summary.get('row_counts_before') or {}
	after = pt.get_row_counts(conn) or {}
	deleted = summary.get('deleted_rows') or {}
	inserted = summary.get('inserted_rows') or {}
	if not before:
		note('no prior row counts recorded; skipping arithmetic (expected on the first '
		     'incremental run after a rebuild that predates row-count tracking)')
		return
	bad = False
	for table in pt.TABLE_ORDER:
		if table not in before or table not in after:
			fail('row counts for %s are missing' % table)
			bad = True
			continue
		expected = before[table] - deleted.get(table, 0) + inserted.get(table, 0)
		if after[table] != expected:
			fail('%s: recorded count %d, but %d - %d + %d = %d'
			     % (table, after[table], before[table], deleted.get(table, 0),
			        inserted.get(table, 0), expected))
			bad = True
		elif after[table] <= 0:
			fail('%s: ended up with %d rows' % (table, after[table]))
			bad = True
	if not bad:
		ok('row arithmetic closes for all eight tables: %s'
		   % ', '.join('%s=%d' % (t, after[t]) for t in pt.TABLE_ORDER if t in after))


def sample_section_info(section, sections_dir, limit):
	"""(pmid, year, title) for up to `limit` records of a section, evenly spread."""
	path = os.path.join(sections_dir, section, 'pub-info.txt.gz')
	rows = []
	with gzip.open(path, 'rt') as fh:
		for line in fh:
			values = line.strip().split('\t')
			if not values or not values[0]:
				continue
			rows.append((values[0],
			             values[3] if len(values) > 3 else None,
			             values[5] if len(values) > 5 else None))
	if len(rows) <= limit:
		return rows
	step = len(rows) // limit
	return rows[::step][:limit]


def check_new_sections(conn, summary, sections_dir, deleted_pmids, sample_size):
	sections = summary.get('new_sections') or []
	if not sections:
		note('no new sections in this run; skipping section spot check')
		return
	# A pmid can appear in several of the sections applied in one run (a citation
	# revised twice in a week), and only the highest one wins. Resolve that here
	# so the spot check expects the right section for each sampled pmid.
	winner, winner_ver = {}, {}
	for section in sections:
		versions = pt.read_section_versions(section, sections_dir)
		for pmid, _ in pt.read_section_ids(section, sections_dir):
			v = versions.get(pmid, 1)
			if v >= winner_ver.get(pmid, 0):
				winner[pmid], winner_ver[pmid] = section, v
	# New records that lost to a higher version already in the database legitimately sit under an older
	# section; the updater reports how many, and that is the most the spot check may find.
	allowed_kept = summary.get('kept_higher_version', 0)
	kept_seen = 0
	for section in sections:
		sample = sample_section_info(section, sections_dir, sample_size)
		if not sample:
			fail('section %s: no records in pub-info.txt.gz' % section)
			continue
		missing, wrong_section, wrong_title, stale, superseded = 0, 0, 0, 0, 0
		for pmid, year, title in sample:
			rows = conn.execute(
				'SELECT section, year, title FROM info WHERE pmid = ?', (int(pmid),)).fetchall()
			if pmid in deleted_pmids:
				if rows:
					fail('section %s: deleted pmid %s is still present' % (section, pmid))
				continue
			expected_section = winner.get(pmid, section)
			if expected_section != section:
				superseded += 1
			if not rows:
				missing += 1
				continue
			want = str(int(expected_section))
			found = set(str(row[0]) for row in rows)
			if want not in found:
				if kept_seen < allowed_kept:
					kept_seen += 1              # outranked by a higher version already stored
				else:
					wrong_section += 1
				continue
			if found - {want}:
				stale += 1
			# Only this section's own file can be checked against the stored
			# title; for a superseded pmid the database rightly holds the later
			# section's text.
			if (expected_section == section and title is not None
					and not any(row[2] == title for row in rows)):
				wrong_title += 1
		problems = []
		if missing:
			problems.append('%d missing' % missing)
		if wrong_section:
			problems.append('%d not under their winning section' % wrong_section)
		if wrong_title:
			problems.append('%d with a different title' % wrong_title)
		if stale:
			problems.append('%d still carrying a superseded section' % stale)
		if problems:
			fail('section %s spot check (%d sampled): %s'
			     % (section, len(sample), ', '.join(problems)))
		else:
			ok('section %s: all %d sampled records present, current, and matching%s'
			   % (section, len(sample),
			      ' (%d superseded by a later section in this batch)' % superseded
			      if superseded else ''))


def check_deletions(conn, summary):
	sample = summary.get('newly_deleted_sample') or []
	total = summary.get('newly_deleted_count', 0)
	if not sample:
		note('no newly deleted pmids in this run')
		return
	survivors = []
	for pmid in sample:
		for table in ('info', 'mesh', 'type'):
			row = conn.execute(
				'SELECT 1 FROM [%s] WHERE pmid = ? LIMIT 1' % table, (int(pmid),)).fetchone()
			if row:
				survivors.append('%s in %s' % (pmid, table))
				break
	if survivors:
		fail('%d of %d checked newly-deleted pmids still have rows (e.g. %s)'
		     % (len(survivors), len(sample), survivors[:5]))
	else:
		ok('all %d checked newly-deleted pmids are gone (%d newly deleted in total)'
		   % (len(sample), total))


def probe_values(section, sections_dir):
	"""One representative lookup key per table, taken from a real section file."""
	probes = {}
	files = {'mesh': ('pmid-mesh.txt.gz', 1, 'mesh'),
	         'ids': ('pub-ids.txt.gz', 2, 'alt'),
	         'type': ('pub-type.txt.gz', 1, 'type'),
	         'acc': ('pub-acc.txt.gz', 2, 'acc')}
	for table, (fname, column, dbcol) in files.items():
		path = os.path.join(sections_dir, section, fname)
		if not os.path.exists(path):
			continue
		with gzip.open(path, 'rt') as fh:
			for line in fh:
				values = line.strip().split('\t')
				if len(values) > column and values[column]:
					probes[table] = (dbcol, values[column])
					break
	return probes


def check_smoke(conn, summary, sections_dir, max_section):
	section = (summary.get('new_sections') or [max_section])[-1]
	if not section:
		note('no section available for smoke probes')
		return
	probes = probe_values(section, sections_dir)
	started = time.time()
	for table, (column, value) in sorted(probes.items()):
		t0 = time.time()
		rows = conn.execute('SELECT pmid FROM [%s] WHERE [%s] = ? LIMIT 5'
		                    % (table, column), (value,)).fetchall()
		dt = time.time() - t0
		if not rows:
			fail('smoke: %s.%s = %r returned nothing' % (table, column, value))
		else:
			ok('smoke: %s.%s = %r -> %d rows in %.2fs' % (table, column, value, len(rows), dt))
	elapsed = time.time() - started
	if elapsed > SMOKE_BUDGET_SECONDS:
		fail('smoke queries took %.1fs, over the %ds budget -- indexes may be missing '
		     'or the file may be badly fragmented' % (elapsed, SMOKE_BUDGET_SECONDS))


def check_size(new_path, deployed_path, mode):
	if not deployed_path or not os.path.exists(deployed_path):
		note('no deployed database to compare sizes against')
		return
	new_size = os.path.getsize(new_path)
	old_size = os.path.getsize(deployed_path)
	ratio = new_size / old_size
	if mode != 'incremental':
		if 0.9 < ratio < 1.1:
			ok('size ratio %.4f within 0.90-1.10 (%d bytes)' % (ratio, new_size))
		else:
			fail('size ratio %.4f outside 0.90-1.10' % ratio)
		return
	# An incremental run cannot shrink the file: with auto_vacuum off, deleted
	# pages go on the freelist and get reused, they are never given back. And it
	# should barely grow -- one update file's worth of rows. The absolute floor
	# keeps the bound meaningful for small databases, where a few pages of slack
	# is a large fraction of the file.
	slack = max(old_size * 0.02, 64 << 20)
	growth = new_size - old_size
	if growth < 0:
		fail('the patched database is %d bytes smaller than the deployed one; '
		     'an incremental update should never shrink the file' % -growth)
	elif growth > slack:
		fail('grew by %d bytes (ratio %.4f), more than the %d allowed for one '
		     'update file' % (growth, ratio, int(slack)))
	else:
		ok('size %d bytes, +%d over the deployed database (ratio %.4f)'
		   % (new_size, growth, ratio))


def main():
	parser = argparse.ArgumentParser(description=__doc__,
	                                 formatter_class=argparse.RawDescriptionHelpFormatter)
	parser.add_argument('--db', required=True, help='candidate database to validate')
	parser.add_argument('--deployed', help='currently deployed database, for size comparison')
	parser.add_argument('--summary', help='JSON summary from the build/update step')
	parser.add_argument('--mode', choices=['incremental', 'full'], default='incremental')
	parser.add_argument('--sections', default='sections')
	parser.add_argument('--deleted', default='deleted.pmids.gz')
	parser.add_argument('--sample-size', type=int, default=200)
	parser.add_argument('--integrity-check', action='store_true',
	                    help='also run PRAGMA quick_check (reads the whole file)')
	args = parser.parse_args()

	summary = {}
	if args.summary and os.path.exists(args.summary):
		with open(args.summary) as fh:
			summary = json.load(fh)

	conn = sqlite3.connect('file:%s?mode=ro' % os.path.abspath(args.db), uri=True)

	print('validating %s (mode=%s)' % (args.db, args.mode), flush=True)
	check_schema(conn)
	check_state(conn, summary.get('mode', args.mode))
	if args.mode == 'incremental':
		check_row_arithmetic(conn, summary)
		deleted_pmids = pt.read_pmid_set(args.deleted)
		check_new_sections(conn, summary, args.sections, deleted_pmids, args.sample_size)
		check_deletions(conn, summary)
	else:
		counts = pt.get_row_counts(conn) or {}
		ok('row counts: %s' % ', '.join('%s=%d' % (t, counts[t])
		                                for t in pt.TABLE_ORDER if t in counts))
	check_smoke(conn, summary, args.sections, pt.get_state(conn, 'max_section'))
	check_size(args.db, args.deployed, args.mode)

	free = conn.execute('PRAGMA freelist_count').fetchone()[0]
	pages = conn.execute('PRAGMA page_count').fetchone()[0]
	note('freelist %d of %d pages (%.2f%%)' % (free, pages, 100.0 * free / pages if pages else 0))

	if args.integrity_check:
		t0 = time.time()
		result = conn.execute('PRAGMA quick_check(1)').fetchone()[0]
		if result == 'ok':
			ok('quick_check passed in %.0fs' % (time.time() - t0))
		else:
			fail('quick_check: %s' % result)

	conn.close()

	if _failures:
		print('REJECT: %d check(s) failed' % len(_failures), flush=True)
		for message in _failures:
			print('  - %s' % message, flush=True)
		sys.exit(REJECT)
	print('PASS: all checks succeeded', flush=True)


if __name__ == '__main__':
	main()
