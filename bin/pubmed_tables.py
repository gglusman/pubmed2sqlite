#!/usr/bin/env python3
"""Table definitions, row parsing and winner rules for the complete-record PubMed database (v2).

SELF-CONTAINED: this module imports only the standard library. It does not import, patch or edit any v1 file
(pubmed_tables.py, buildPubMedSqlite.py, ...). At cutover it replaces pubmed_tables.py by renaming alone:
    pubmed_tables_v2.py -> pubmed_tables.py, and `import pubmed_tables_v2 as pt` -> `import pubmed_tables as pt`
in the files that use it (the names below are the v1 names, plus the additions).

Differences from v1 (see PMC/doc/PUBMED-QUIRKS.md section 1):
  * tables author, extra, ref are added;
  * info.pmid is INTEGER PRIMARY KEY (the rowid; no separate index), so a duplicate PMID fails the build;
  * the winner of a PMID is its highest PubMed article Version across all sections (make_id_map), ties to the later
    section; each section holds a PMID at most once (the v2 extractor drops lower versions within a file) and has a
    pub-ver.txt.gz;
  * the row parsing below is otherwise v1's, unchanged, so the original five tables come out the same.

Row parsing keeps v1's quirks: `line.strip().split('\\t')` drops trailing empty fields (a record with no abstract
yields a 6-field row, so the abstract is NULL, not ''); extra fields are ignored.
"""

import gzip
import json
import os
import time

SCHEMA_VERSION = 1
COMPLETE_MARKER = '.complete'

# name -> (source file within a section dir, [(column, sql type), ...], [indexed columns])
TABLES = {
	'info': (
		'pub-info.txt.gz',
		[('pmid', 'INTEGER PRIMARY KEY'), ('section', 'INTEGER'), ('firstauthor', 'TEXT'),
		 ('year', 'INTEGER'), ('journal', 'TEXT'), ('title', 'TEXT'), ('abstract', 'TEXT')],
		[],                                             # pmid is the primary key
	),
	'acc': (
		'pub-acc.txt.gz',
		[('pmid', 'INTEGER'), ('bank', 'TEXT'), ('acc', 'TEXT')],
		['pmid', 'bank', 'acc'],
	),
	'mesh': (
		'pmid-mesh.txt.gz',
		[('pmid', 'INTEGER'), ('pmcid', 'INTEGER'), ('mesh', 'TEXT'),
		 ('mesh_major', 'TEXT'), ('qual', 'TEXT'), ('qual_major', 'TEXT')],
		['pmid', 'pmcid', 'mesh', 'qual'],
	),
	'ids': (
		'pub-ids.txt.gz',
		[('pmid', 'INTEGER'), ('alt', 'TEXT')],
		['pmid', 'alt'],
	),
	'type': (
		'pub-type.txt.gz',
		[('pmid', 'INTEGER'), ('type', 'TEXT')],
		['pmid'],
	),
	'author': (
		'authors.txt.gz',
		[('pmid', 'INTEGER'), ('pos', 'INTEGER'), ('last', 'TEXT'), ('fore', 'TEXT'), ('initials', 'TEXT'),
		 ('suffix', 'TEXT'), ('orcid', 'TEXT'), ('collective', 'TEXT'), ('valid', 'TEXT'), ('affil', 'TEXT')],
		['pmid', 'last', 'orcid'],
	),
	'extra': (
		'extra.txt.gz',
		[('pmid', 'INTEGER'), ('kind', 'TEXT'), ('a', 'TEXT'), ('b', 'TEXT'), ('c', 'TEXT')],
		['pmid', 'kind', 'a'],
	),
	'ref': (
		'refs.txt.gz',
		[('pmid', 'INTEGER'), ('idx', 'INTEGER'), ('ref_pmid', 'INTEGER'), ('ref_doi', 'TEXT'),
		 ('ref_pmcid', 'TEXT'), ('citation', 'TEXT')],
		['pmid', 'ref_pmid', 'ref_doi'],
	),
}

TABLE_ORDER = ['info', 'acc', 'mesh', 'ids', 'type', 'author', 'extra', 'ref']


def columns(table):
	return [name for name, _ in TABLES[table][1]]


def source_file(table):
	return TABLES[table][0]


def index_columns(table):
	return TABLES[table][2]


### Schema

def create_table(conn, table, name=None, keyed=True):
	"""CREATE TABLE. keyed=False drops PRIMARY KEY from the types, for a staging copy that is loaded unordered."""
	cols = ',\n'.join('   [%s] %s' % (c, t if keyed else t.replace(' PRIMARY KEY', ''))
	                  for c, t in TABLES[table][1])
	conn.execute('CREATE TABLE [%s] (\n%s\n)' % (name or table, cols))


def create_indexes(conn, table, log=None):
	for field in index_columns(table):
		if log:
			log('indexing %s by %s' % (table, field))
		conn.execute('CREATE INDEX [idx_%s_%s]\n    ON [%s] ([%s])' % (table, field, table, field))


def table_exists(conn, table):
	return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def load_keyed_table(conn, table, log=print):
	"""Rewrite staging table `<table>_load` (no key, loaded in section order) into `<table>` in key order.

	Inserting straight into a keyed table in section order would be random access over 41M wide rows. The sort
	spills to files in SQLITE_TMPDIR (temp_store is switched to FILE for it). A duplicate key raises
	sqlite3.IntegrityError, which is the point."""
	staging = table + '_load'
	cols = ', '.join('[%s]' % c for c in columns(table))
	create_table(conn, table)
	conn.execute('PRAGMA temp_store=FILE')
	log('%s: rewriting in key order' % table)
	conn.execute('BEGIN')
	conn.execute('INSERT INTO [%s] (%s) SELECT %s FROM [%s] ORDER BY +pmid' % (table, cols, cols, staging))
	n_new = conn.execute('SELECT count(*) FROM [%s]' % table).fetchone()[0]
	n_old = conn.execute('SELECT count(*) FROM [%s]' % staging).fetchone()[0]
	if n_new != n_old:
		raise RuntimeError('%s rewrite lost rows: %d -> %d' % (table, n_old, n_new))
	conn.execute('DROP TABLE [%s]' % staging)
	conn.commit()
	conn.execute('PRAGMA temp_store=MEMORY')
	return n_new


### Row parsing

def iter_rows(table, section, sections_dir, sectionmap, pmcidmap):
	"""Yield value tuples for one table from one section directory.

	Only rows whose PMID's winning section is `section` are emitted, which is both the deleted-PMID filter
	(deleted PMIDs are absent from sectionmap) and the superseded-record filter."""
	ncols = len(columns(table))
	path = os.path.join(sections_dir, section, source_file(table))
	with gzip.open(path, 'rt') as source:
		for line in source:
			values = line.strip().split('\t')
			pmid = values[0]
			if not pmid:
				continue
			if sectionmap.get(pmid) != section:
				continue
			if table == 'ids':
				seen = set()
				for alt in values[1:]:
					if not alt or alt in seen:
						continue
					seen.add(alt)
					yield (pmid, alt)
			else:
				if table == 'mesh':
					values.insert(1, pmcidmap.get(pmid, ''))
				values = values[:ncols]
				if len(values) < ncols:
					values = values + [None] * (ncols - len(values))
				yield tuple(values)


def pmcid_digits(pmc_field):
	"""'PMC11077098' -> '11077098'; anything else -> None."""
	if not pmc_field or not pmc_field.startswith('PMC'):
		return None
	digits = ''
	for ch in pmc_field[3:]:
		if not ch.isdigit():
			break
		digits += ch
	return digits or None


def read_section_ids(section, sections_dir):
	"""Yield (pmid, pmcid_digits_or_None) from a section's pub-ids.txt.gz."""
	path = os.path.join(sections_dir, section, 'pub-ids.txt.gz')
	with gzip.open(path, 'rt') as ids:
		for line in ids:
			fields = line.rstrip('\n').split('\t')
			pmid = fields[0]
			if not pmid:
				continue
			yield pmid, pmcid_digits(fields[1] if len(fields) > 1 else '')


def read_pmid_set(path):
	"""Load a gzipped one-PMID-per-line file (deleted.pmids.gz) into a set."""
	pmids = set()
	if not path or not os.path.exists(path):
		return pmids
	with gzip.open(path, 'rt') as fh:
		for line in fh:
			pmid = line.strip()
			if pmid:
				pmids.add(pmid)
	return pmids


def list_sections(sections_dir, require_complete=False):
	"""Section names present on disk, sorted ascending; with require_complete, (complete, incomplete)."""
	names = sorted(n for n in os.listdir(sections_dir)
	               if not n.startswith('.') and os.path.isdir(os.path.join(sections_dir, n)))
	if not require_complete:
		return names
	complete, incomplete = [], []
	for name in names:
		(complete if os.path.exists(os.path.join(sections_dir, name, COMPLETE_MARKER)) else incomplete).append(name)
	return complete, incomplete


### Winner rule

def read_section_versions(section, sections_dir):
	"""{pmid: version} from a section's pub-ver.txt.gz. Required: a section without it predates the
	version-aware extractor and must be re-extracted."""
	path = os.path.join(sections_dir, section, 'pub-ver.txt.gz')
	if not os.path.exists(path):
		raise SystemExit('section %s has no pub-ver.txt.gz: re-extract it with the current extract_incremental_xml.py' % section)
	out = {}
	with gzip.open(path, 'rt') as fh:
		for line in fh:
			pmid, ver = line.rstrip('\n').split('\t')[:2]
			out[pmid] = int(ver)
	return out


def make_id_map(sections_dir, sections, deleted_path=None, log=print):
	"""(sectionmap, pmcidmap): the winning section and pmcid per PMID.

	The winner is the record with the highest PubMed article Version (<PMID Version="n">); on equal versions the
	higher-numbered section wins (a re-issue supersedes). Each section holds a PMID at most once, so the winning
	section holds exactly the winning version. PMIDs in deleted.pmids.gz are dropped (all versions)."""
	sectionmap, pmcidmap, bestver = {}, {}, {}
	nlower = 0
	for section in sorted(sections):                    # ascending: on equal versions the later section wins
		versions = read_section_versions(section, sections_dir)
		for pmid, pmc in read_section_ids(section, sections_dir):
			v = versions.get(pmid, 1)
			if v < bestver.get(pmid, 0):
				nlower += 1                             # a later section carries only a lower version: keep the old
				continue
			bestver[pmid] = v
			sectionmap[pmid] = section
			if pmc:
				pmcidmap[pmid] = pmc
			else:
				pmcidmap.pop(pmid, None)                # the winning record decides
	log('%d pmids across %d sections; %d later-section records lost to a higher version'
	    % (len(sectionmap), len(sections), nlower))
	n = 0
	for pmid in read_pmid_set(deleted_path):
		if sectionmap.pop(pmid, None) is not None:
			pmcidmap.pop(pmid, None)
			n += 1
	log('%d deleted pmids removed' % n)
	return sectionmap, pmcidmap


### State tables (they travel inside the database file)

def ensure_state_tables(conn):
	conn.execute('CREATE TABLE IF NOT EXISTS applied_sections ('
	             'section TEXT PRIMARY KEY, applied_at TEXT, mode TEXT)')
	conn.execute('CREATE TABLE IF NOT EXISTS build_state ('
	             'key TEXT PRIMARY KEY, value TEXT)')


def get_applied_sections(conn):
	if not table_exists(conn, 'applied_sections'):
		return None
	return set(row[0] for row in conn.execute('SELECT section FROM applied_sections'))


def get_state(conn, key, default=None):
	if not table_exists(conn, 'build_state'):
		return default
	row = conn.execute('SELECT value FROM build_state WHERE key=?', (key,)).fetchone()
	return row[0] if row else default


def get_row_counts(conn):
	"""Row counts as recorded in build_state, or None if absent (maintained arithmetically by the incremental path)."""
	raw = get_state(conn, 'row_counts')
	return json.loads(raw) if raw else None


def true_row_counts(conn, tables=None):
	"""Actual count(*) per table. Slow -- rebuild nights and audits only."""
	return {table: conn.execute('SELECT count(*) FROM [%s]' % table).fetchone()[0]
	        for table in (tables or TABLE_ORDER)}


def record_sections(conn, sections, mode, when=None):
	when = when or time.strftime('%Y-%m-%dT%H:%M:%S')
	conn.executemany('INSERT OR REPLACE INTO applied_sections VALUES (?, ?, ?)',
	                 [(section, when, mode) for section in sections])


def set_state(conn, key, value):
	if not isinstance(value, str):
		value = json.dumps(value)
	conn.execute('INSERT OR REPLACE INTO build_state VALUES (?, ?)', (key, value))


def set_row_counts(conn, counts):
	set_state(conn, 'row_counts', {k: int(v) for k, v in counts.items()})


### Connection tuning

def tune(conn, journal=None, synchronous='OFF', cache_mb=2048):
	if journal:
		conn.execute('PRAGMA journal_mode=%s' % journal)
	conn.execute('PRAGMA synchronous=%s' % synchronous)
	conn.execute('PRAGMA cache_size=-%d' % (cache_mb * 1024))
	conn.execute('PRAGMA temp_store=MEMORY')


def finalize_journal(conn):
	"""Leave the file self-contained: no -wal/-shm sidecar."""
	if conn.execute('PRAGMA journal_mode').fetchone()[0].lower() == 'wal':
		conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
	conn.execute('PRAGMA journal_mode=DELETE')
