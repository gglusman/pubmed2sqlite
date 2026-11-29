#!/usr/bin/env python3
"""Build the complete-record PubMed database (info, acc, mesh, ids, type + author, extra, ref) from sections/.

SELF-CONTAINED: imports only the standard library and pubmed_tables. At cutover it replaces buildPubMedSqlite.py by
renaming (and `import pubmed_tables_v2 as pt` -> `import pubmed_tables as pt`).

SIDE-BY-SIDE until then: the destination defaults to /ssd2/gglusman/pubmed-dev/PubMedFull.db and anything under
/ssd2/sqlite or /var/www is refused. The database is assembled at <db>.building and renamed into place only when
complete, so <db> never exists half-built.

  buildPubMedSqlite.py [--sections sections] [--db /ssd2/gglusman/PubMed.db]
                         [--deleted deleted.pmids.gz] [--tables info,mesh,...]
Set SQLITE_TMPDIR to a large volume: the info rewrite sorts ~50 GB.
"""

import argparse
import json
import os
import sqlite3
import sys
import time
from itertools import islice

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pubmed_tables as pt

BATCH = 50000
_started = time.time()


def log(*args):
	print('[%s +%6.1fm]' % (time.strftime('%H:%M:%S'), (time.time() - _started) / 60), *args, flush=True)


def batched(iterable, size):
	iterator = iter(iterable)
	while True:
		chunk = list(islice(iterator, size))
		if not chunk:
			return
		yield chunk


def build_table(conn, table, sections, sections_dir, sectionmap, pmcidmap):
	cols = pt.columns(table)
	# A keyed table (info) is loaded unkeyed into <table>_load, then rewritten in key order.
	keyed = any('PRIMARY KEY' in t for _, t in pt.TABLES[table][1])
	target = table + '_load' if keyed else table
	sql = 'INSERT INTO [%s] (%s) VALUES (%s)' % (target, ', '.join('[%s]' % c for c in cols), ', '.join('?' * len(cols)))
	for name in (table, target):
		if pt.table_exists(conn, name):
			log('%s: dropping partial table from an interrupted run' % name)
			conn.execute('DROP TABLE [%s]' % name)
	pt.create_table(conn, table, name=target, keyed=False)
	total = 0
	conn.execute('BEGIN')
	for section in sections:
		n = 0
		for chunk in batched(pt.iter_rows(table, section, sections_dir, sectionmap, pmcidmap), BATCH):
			conn.executemany(sql, chunk)
			n += len(chunk)
		total += n
		print('%s\t%s\t%d' % (table, section, n), flush=True)
	conn.commit()
	log('%s: %d rows loaded' % (target, total))
	if keyed:
		total = pt.load_keyed_table(conn, table, log=log)
		log('%s: %d rows, primary key on %s' % (table, total, cols[0]))
	pt.create_indexes(conn, table, log=log)
	conn.commit()
	log('%s: done' % table)
	return total


def main():
	ap = argparse.ArgumentParser(description=__doc__)
	ap.add_argument('--sections', default='sections')
	ap.add_argument('--db', default='/ssd2/gglusman/PubMed.db')
	ap.add_argument('--deleted', default='deleted.pmids.gz')
	ap.add_argument('--tables', help='comma-separated subset, default all')
	args = ap.parse_args()
	if os.path.realpath(args.db).startswith(('/ssd2/sqlite', '/var/www')):
		sys.exit('refusing to build into ' + args.db)
	os.makedirs(os.path.dirname(os.path.abspath(args.db)), exist_ok=True)
	building = args.db + '.building'
	for stale in (building, building + '-wal', building + '-shm'):   # a killed build leaves its WAL/SHM behind
		if os.path.exists(stale):
			log('removing stale %s' % stale)
			os.unlink(stale)

	complete, incomplete = pt.list_sections(args.sections, require_complete=True)
	if incomplete:
		sys.exit('incomplete sections (no .complete marker): %s' % incomplete[:10])
	log('%d complete sections' % len(complete))
	sectionmap, pmcidmap = pt.make_id_map(args.sections, complete, args.deleted, log=log)
	log('%d live pmids, %d with pmcids' % (len(sectionmap), len(pmcidmap)))

	tables = args.tables.split(',') if args.tables else pt.TABLE_ORDER
	conn = sqlite3.connect(building)
	conn.isolation_level = None
	pt.tune(conn, journal='WAL', synchronous='OFF')
	pt.ensure_state_tables(conn)
	counts = {}
	for table in tables:
		counts[table] = build_table(conn, table, sorted(complete, reverse=True), args.sections, sectionmap, pmcidmap)
		pt.set_row_counts(conn, counts)
	conn.execute('DELETE FROM applied_sections')
	pt.record_sections(conn, sorted(complete), 'full')
	pt.set_state(conn, 'schema_version', str(pt.SCHEMA_VERSION))
	pt.set_state(conn, 'mode', 'full-v2')
	pt.set_state(conn, 'built_at', time.strftime('%Y-%m-%dT%H:%M:%S'))
	pt.set_state(conn, 'max_section', complete[-1] if complete else '')
	yearfile = os.path.join(args.sections, 'BASELINE_YEAR')   # written by updateAll.pl; the incremental updater checks it
	if os.path.exists(yearfile):
		pt.set_state(conn, 'baseline_year', open(yearfile).read().strip())
	pt.set_row_counts(conn, counts)
	log('checkpointing')
	pt.finalize_journal(conn)
	conn.close()
	os.replace(building, args.db)
	log('built %s (%d bytes)' % (args.db, os.path.getsize(args.db)))
	print(json.dumps({'mode': 'full-v2', 'sections': len(complete), 'row_counts': counts}), flush=True)


if __name__ == '__main__':
	main()
