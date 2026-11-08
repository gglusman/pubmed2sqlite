#!/usr/bin/env python3
# PubMed XML -> sections/: the complete intermediate (cut over from sections_v2 on 2026-11-08; the previous extractor is extract_incremental_xml-v1.py).
#
# SIDE-BY-SIDE until then: it does not read or write sections/, PubMed.db or anything the nightly pipeline
# owns. One directory per source XML file under --outdir (default sections/), named by section number:
#
#   pub-info.txt.gz   pmid section firstauthor year journal title abstract        } byte-identical to
#   pmid-mesh.txt.gz  pmid descriptor major qualifier qual_major                  } extract_incremental_xml.py
#   pub-type.txt.gz   pmid publication-type UI                                    } (checked by diff)
#   pub-ids.txt.gz    pubmed pmc doi pii mid pmcid medline pmpid
#   pub-acc.txt.gz    pmid bank accession
#   authors.txt.gz    pmid pos last fore initials suffix orcid collective valid affiliations(' || ')
#                     EVERY author, with or without affiliation. Supersedes author-info.txt.gz, which only
#                     the extractors ever wrote (nothing reads it) and which lost unaffiliated authors.
#   extra.txt.gz      pmid kind a b c    (kinds below)
#   refs.txt.gz       pmid idx ref_pmid ref_doi ref_pmcid citation
#   pub-ver.txt.gz    pmid version   the record's <PMID Version="n"> (missing = 1); one line per record written
#
# VERSIONS: PubMed keeps several versions of some articles under one PMID, each its own <PubmedArticle>, sometimes both in
# the same file. Per PMID, only the highest-Version record of a file is written (ties: the last in the file), so each
# section holds a PMID at most once; pubmed_tables_v2.make_id_map then picks the winner ACROSS sections by
# (version, section). See PMC/doc/PUBMED-QUIRKS.md section 1.
#
# extra kinds (a / b / c):
#   kw     owner+major  keyword text             -
#   chem   UI           substance name           registry number
#   suppl  UI           supplementary concept    type (Disease/Protocol/Organism...)
#   grant  grant id     agency                   acronym/country
#   oabs   type         text (label-prefixed)    language
#   vern   -            vernacular title         -
#   coi    -            conflict statement       -
#   lang   -            language code            -
#   inv    -            investigator name        affiliation
#   cc     reftype      cited PMID               source text
#   gene   -            gene symbol              -
#   pns    -            personal-name subject    -
#   jrnl   NlmUniqueID  MedlineTA                ISSN-linking/country
#
# Winner-section and deletion rules are NOT applied here (a section is parsed once, as in the original);
# pubmed_tables_v2.py derives them from the sections and the loader applies them.

import gzip
import os
import re
import shutil
import sys

from lxml import etree

COMPLETE_MARKER = ".complete"
FILES = {
	"info": "pub-info.txt.gz", "mesh": "pmid-mesh.txt.gz", "type": "pub-type.txt.gz",
	"ids": "pub-ids.txt.gz", "acc": "pub-acc.txt.gz",
	"authors": "authors.txt.gz", "extra": "extra.txt.gz", "refs": "refs.txt.gz", "ver": "pub-ver.txt.gz",
}
ID_TYPES = ["pubmed", "pmc", "doi", "pii", "mid", "pmcid", "medline", "pmpid"]
NCT_RE = re.compile(r"NCT\d+")
CITATION_PMID_RE = re.compile(rb'<MedlineCitation[^>]*>\s*<PMID(?: Version="(\d+)")?>(\d+)</PMID>')
WS_RE = re.compile(r"\s+")


def clean_text(elem):
	if elem is None:
		return ""
	return WS_RE.sub(" ", "".join(elem.itertext())).strip()


def ftext(elem, path):
	f = elem.find(path)
	return clean_text(f) if f is not None else ""


def extract_year(article, pubmed_data):
	# copied verbatim from extract_incremental_xml.py
	year = ftext(article, "Journal/JournalIssue/PubDate/Year")
	if year:
		return year
	m = re.search(r"\d{4}", ftext(article, "Journal/JournalIssue/PubDate/MedlineDate"))
	if m:
		return m.group(0)
	for pubdate in pubmed_data.findall("History/PubMedPubDate"):
		y = ftext(pubdate, "Year")
		if y:
			return y
	return ""


def extract_accessions(article):
	# copied verbatim from extract_incremental_xml.py
	accs = []
	seen_elems = []

	def add(bank, acc_elem):
		seen_elems.append(acc_elem)
		text = clean_text(acc_elem)
		if not text:
			return
		ncts = NCT_RE.findall(text)
		if ncts:
			accs.extend((bank, nct) for nct in ncts)
		else:
			accs.append((bank, text))

	for data_bank in article.findall("DataBankList/DataBank"):
		bank = ftext(data_bank, "DataBankName")
		for acc_elem in data_bank.findall("AccessionNumberList/AccessionNumber"):
			add(bank, acc_elem)
	for acc_elem in article.findall(".//AccessionNumber"):
		if not any(acc_elem is seen for seen in seen_elems):
			add("", acc_elem)
	return accs


def row(fields):
	return "\t".join(WS_RE.sub(" ", str(x)) if x else "" for x in fields) + "\n"


def process_article(pa, pmid, section, w, version=1):
	mc = pa.find("MedlineCitation")
	pd = pa.find("PubmedData")
	art = mc.find("Article") if mc is not None else None
	if art is None:
		return
	ex = w["extra"]

	# ---- the original five tables, same rules as extract_incremental_xml.py (diffed against it)
	journal = ftext(art, "Journal/Title")
	title = clean_text(art.find("ArticleTitle"))
	if not title:
		title = ftext(art, "VernacularTitle")
	abstract_parts = []
	for at in art.findall("Abstract/AbstractText"):
		text = clean_text(at)
		if text:
			label = at.get("Label")
			abstract_parts.append(f"{label}: {text}" if label else text)
	abstract = " ".join(abstract_parts)
	year = extract_year(art, pd) if pd is not None else ""
	first_author_last = ""
	for au in art.findall("AuthorList/Author"):
		last = ftext(au, "LastName")
		if last:
			first_author_last = last
			break
	for pub_type in art.findall("PublicationTypeList/PublicationType"):
		ui = pub_type.get("UI", "")
		if ui:
			w["type"].write("\t".join([pmid, ui]) + "\n")
	for mh in mc.findall("MeshHeadingList/MeshHeading"):
		desc = mh.find("DescriptorName")
		if desc is None:
			continue
		mesh_ui, mesh_major = desc.get("UI", ""), desc.get("MajorTopicYN", "")
		quals = mh.findall("QualifierName")
		if quals:
			for q in quals:
				w["mesh"].write("\t".join([pmid, mesh_ui, mesh_major, q.get("UI", ""), q.get("MajorTopicYN", "")]) + "\n")
		else:
			w["mesh"].write("\t".join([pmid, mesh_ui, mesh_major, "", ""]) + "\n")
	for bank, accession in extract_accessions(art):
		w["acc"].write("\t".join([pmid, bank, accession]) + "\n")
	idmap = {"pubmed": pmid}
	if pd is not None:
		for aid in pd.findall("ArticleIdList/ArticleId"):
			t = aid.get("IdType", "")
			if t and t != "pubmed":
				idmap[t] = clean_text(aid)
	w["ids"].write("\t".join(idmap.get(t, "") for t in ID_TYPES) + "\n")
	w["info"].write("\t".join([pmid, section, first_author_last, year, journal, title, abstract]) + "\n")
	w["ver"].write(f"{pmid}\t{version}\n")

	# ---- authors: all of them
	for pos, au in enumerate(art.findall("AuthorList/Author"), 1):
		orcid = ""
		for ident in au.findall("Identifier"):
			if (ident.get("Source") or "").upper() == "ORCID":
				orcid = clean_text(ident)
				break
		affs = " || ".join(a for a in (clean_text(x) for x in au.findall("AffiliationInfo/Affiliation")) if a)
		w["authors"].write(row([pmid, pos, ftext(au, "LastName"), ftext(au, "ForeName"), ftext(au, "Initials"),
		                        ftext(au, "Suffix"), orcid, ftext(au, "CollectiveName"), au.get("ValidYN", ""), affs]))

	# ---- keywords, chemicals, supplementary concepts
	for kl in mc.findall("KeywordList"):
		owner = kl.get("Owner", "")
		for k in kl.findall("Keyword"):
			t = clean_text(k)
			if t:
				ex.write(row([pmid, "kw", owner + k.get("MajorTopicYN", ""), t, ""]))
	for ch in mc.findall("ChemicalList/Chemical"):
		nm = ch.find("NameOfSubstance")
		ex.write(row([pmid, "chem", nm.get("UI", "") if nm is not None else "", clean_text(nm), ftext(ch, "RegistryNumber")]))
	for sm in mc.findall("SupplMeshList/SupplMeshName"):
		ex.write(row([pmid, "suppl", sm.get("UI", ""), clean_text(sm), sm.get("Type", "")]))

	# ---- grants
	for g in art.findall("GrantList/Grant"):
		ex.write(row([pmid, "grant", ftext(g, "GrantID"), ftext(g, "Agency"), ftext(g, "Acronym") + "/" + ftext(g, "Country")]))

	# ---- other abstracts (plain-language summaries, translations), vernacular title, COI, language
	for oa in mc.findall("OtherAbstract"):
		parts = []
		for at in oa.findall("AbstractText"):
			t = clean_text(at)
			if t:
				lab = at.get("Label")
				parts.append(f"{lab}: {t}" if lab else t)
		if parts:
			ex.write(row([pmid, "oabs", oa.get("Type", ""), " ".join(parts), oa.get("Language", "")]))
	vt = ftext(art, "VernacularTitle")
	if vt:
		ex.write(row([pmid, "vern", "", vt, ""]))
	coi = ftext(mc, "CoiStatement")
	if coi:
		ex.write(row([pmid, "coi", "", coi, ""]))
	for lg in art.findall("Language"):
		ex.write(row([pmid, "lang", "", clean_text(lg), ""]))

	# ---- investigators (group members), subjects, gene symbols, comments/corrections, journal ids
	for iv in mc.findall("InvestigatorList/Investigator"):
		nm = (ftext(iv, "ForeName") + " " + ftext(iv, "LastName")).strip()
		ex.write(row([pmid, "inv", "", nm, " || ".join(a for a in (clean_text(x) for x in iv.findall("AffiliationInfo/Affiliation")) if a)]))
	for pn in mc.findall("PersonalNameSubjectList/PersonalNameSubject"):
		nm = (ftext(pn, "ForeName") + " " + ftext(pn, "LastName")).strip()
		ex.write(row([pmid, "pns", "", nm, ""]))
	for gs in mc.findall("GeneSymbolList/GeneSymbol"):
		ex.write(row([pmid, "gene", "", clean_text(gs), ""]))
	for cc in mc.findall("CommentsCorrectionsList/CommentsCorrections"):
		ex.write(row([pmid, "cc", cc.get("RefType", ""), ftext(cc, "PMID"), ftext(cc, "RefSource")]))
	mj = mc.find("MedlineJournalInfo")
	if mj is not None:
		ex.write(row([pmid, "jrnl", ftext(mj, "NlmUniqueID"), ftext(mj, "MedlineTA"), ftext(mj, "ISSNLinking") + "/" + ftext(mj, "Country")]))

	# ---- references, in order, with whatever ids the record gives
	if pd is not None:
		for idx, r in enumerate(pd.findall("ReferenceList//Reference"), 1):
			ids = {}
			for x in r.findall("ArticleIdList/ArticleId"):
				ids.setdefault(x.get("IdType", ""), clean_text(x))
			w["refs"].write(row([pmid, idx, ids.get("pubmed", ""), ids.get("doi", ""), ids.get("pmc", "") or ids.get("pmcid", ""),
			                     ftext(r, "Citation")]))


def prescan_versions(path):
	"""({pmid: highest Version in this file}, {pmid: how many records carry it}). A byte-level scan of the
	MedlineCitation/PMID of every record (not the PMIDs inside CommentsCorrections or references)."""
	best, count = {}, {}
	with gzip.open(path, "rb") as fh:
		data = fh.read()
	for m in CITATION_PMID_RE.finditer(data):
		v = int(m.group(1) or 1)
		pm = m.group(2).decode()
		b = best.get(pm, 0)
		if v > b:
			best[pm], count[pm] = v, 1
		elif v == b:
			count[pm] += 1
	return best, count


def extract_file(path, out_dir):
	m = re.search(r"n(\d+)\.xml", path)
	if not m:
		print(f"skip (no section number): {path}", file=sys.stderr)
		return
	section = m.group(1)
	section_dir = out_dir / section
	if section_dir.exists():
		return
	staging = out_dir / f".tmp-{section}-{os.getpid()}"
	if staging.exists():
		shutil.rmtree(staging)
	staging.mkdir(parents=True)
	writers = {k: gzip.open(staging / v, "wt") for k, v in FILES.items()}
	best, count = prescan_versions(path)
	dropped = 0
	try:
		with gzip.open(path, "rb") as fh:
			for _, pa in etree.iterparse(fh, events=("end",), tag="PubmedArticle"):
				pmid = clean_text(pa.find("MedlineCitation/PMID"))
				if pmid:
					pm_el = pa.find("MedlineCitation/PMID")
					version = int(pm_el.get("Version") or 1)
					if version < best.get(pmid, 0):
						dropped += 1                    # a lower version of a PMID that has a higher one in this file
					elif version == best.get(pmid, 0):
						count[pmid] -= 1
						if count[pmid] == 0:            # the last record carrying the highest version
							process_article(pa, pmid, section, writers, version)
						else:
							dropped += 1
					else:
						raise RuntimeError(f"{path}: PMID {pmid} version {version} unseen by the prescan")
				pa.clear()
				while pa.getprevious() is not None:
					del pa.getparent()[0]
	except BaseException:
		for wr in writers.values():
			wr.close()
		shutil.rmtree(staging, ignore_errors=True)
		raise
	for wr in writers.values():
		wr.close()
	if dropped:
		(staging / "versions-dropped.txt").write_text(f"{dropped}\n")
	(staging / COMPLETE_MARKER).touch()
	try:
		staging.rename(section_dir)
	except OSError:
		shutil.rmtree(staging, ignore_errors=True)


def _one(args):
	path, out_dir = args
	try:
		extract_file(path, out_dir)
	except Exception as e:
		raise RuntimeError(f"{path}: {type(e).__name__}: {e}") from None


def main():
	from concurrent.futures import ProcessPoolExecutor
	from pathlib import Path

	args = sys.argv[1:]
	out_dir = Path("/15TB_1/users/gglusman/PubMed/sections")
	workers = 12
	while args and args[0].startswith("--"):
		if args[0].startswith("--outdir="):
			out_dir = Path(args[0].split("=", 1)[1])
		elif args[0].startswith("--workers="):
			workers = int(args[0].split("=", 1)[1])
		args = args[1:]
	if not args:
		print(f"usage: {sys.argv[0]} [--outdir=DIR] [--workers=N] <file.xml.gz> ...", file=sys.stderr)
		sys.exit(1)
	out_dir.mkdir(exist_ok=True, parents=True)
	for stale in out_dir.glob(".tmp-*"):
		shutil.rmtree(stale, ignore_errors=True)
	done = 0
	with ProcessPoolExecutor(max_workers=workers) as pool:
		for _ in pool.map(_one, [(p, out_dir) for p in args]):
			done += 1
			if done % 50 == 0:
				print(f"{done}/{len(args)} files", flush=True)
	print(f"finished {done}/{len(args)}", flush=True)


if __name__ == "__main__":
	main()
