#!/bin/env perl

# Nightly PubMed pipeline: download, extract, update the sqlite database, deploy.
#
# Two modes:
#
#   --incremental (default, Sun-Fri)
#       Reflink-copy the deployed database into the staging area, apply just the
#       sections extracted since it was built, validate, and swap it back. The
#       daily delta is one update file -- ~23k citations against 41M -- so this
#       runs in minutes.
#
#   --full (Saturdays)
#       Rebuild everything from the section files, as the pipeline always did.
#       Slower, but it is the ground truth: it re-derives id.list.gz, re-applies
#       the whole deleted-pmid list, and defragments the file.
#
# Both modes first check the annual baseline (checkBaseline, doc/BASELINE.md) and change
# nothing while NCBI serves a different baseline year from the installed one, or while the
# local files do not all belong to one complete baseline. --check-baseline runs only that check.
#
# The reflink copy is what makes the incremental mode cheap. /ssd2 is XFS with
# reflink=1, and staging and deployment live on the same filesystem, so copying
# the 95GB database is a copy-on-write clone: metadata only, about a second, and
# no extra space until pages actually diverge. The deploy stays an atomic
# rename(2), exactly as before -- readers never observe a partial database.

use strict;
use warnings;
$|=1;

my $stagedir     = "/ssd2/gglusman";
my $deployedfile = "/ssd2/sqlite/PubMed.db";
my $builtfile    = "$stagedir/PubMed.db";       # what a full rebuild produces
my $candidate    = "$stagedir/PubMed.db.new";   # what an incremental run patches
my $summaryfile  = "$stagedir/PubMed.update.json";
my $rollbackdir  = "$stagedir/PubMed.rollback";
my $rollbackkeep = 3;                           # rollback snapshots kept; older ones go after a deploy

my $deleted      = "deleted.pmids.gz";          # latest downloaded from NCBI
my $applied      = "deleted.pmids.applied.gz";  # the copy the deployed db reflects
my $ncbiurl      = $ENV{PUBMED_BASE_URL} // 'https://ftp.ncbi.nlm.nih.gov/pubmed';   # override for testing
my $deletedurl   = "$ncbiurl/deleted.pmids.gz";
my $yearfile     = "sections/BASELINE_YEAR";    # which baseline year sections/ was extracted from, e.g. 26
my $mailer       = $ENV{PUBMED_MAILER} // '/ssd2/system/bin/email_notify';           # override for testing

my $mode = 'incremental';
my $verifiedfile = "downloads.verified";        # md5-checked downloads, keyed by size+mtime

my($nodeploy, $skipdownload, $refreshidlist, $integritycheck) = (0, 0, 0, 0);
my $verifyall = 0;
my $checkonly = 0;
my $paused;     # set to a mail subject when the baseline check refuses the run
my $notify = $ENV{PUBMED_NOTIFY} // 'configured';   # '' disables; an address overrides; otherwise the recipient configured for /ssd2/system/bin/email_notify
my @recentlog;
foreach my $arg (@ARGV) {
	if    ($arg eq '--full')            { $mode = 'full' }
	elsif ($arg eq '--incremental')     { $mode = 'incremental' }
	elsif ($arg eq '--no-deploy')       { $nodeploy = 1 }
	elsif ($arg eq '--skip-download')   { $skipdownload = 1 }
	elsif ($arg eq '--refresh-idlist')  { $refreshidlist = 1 }
	elsif ($arg eq '--integrity-check') { $integritycheck = 1 }
	elsif ($arg eq '--verify-downloads'){ $verifyall = 1 }
	elsif ($arg eq '--check-baseline')  { $checkonly = 1 }
	else { die "usage: $0 [--full|--incremental] [--no-deploy] [--skip-download] [--refresh-idlist] [--integrity-check] [--verify-downloads] [--check-baseline]\n" }
}

# Set when a candidate database is worth keeping for inspection rather than
# being cleaned up by the error handler.
my $keepcandidate = 0;

if ($checkonly) {      # reports only: changes nothing, mails nothing
	my $ok = eval { checkBaseline(); 1 };
	print $ok ? "baseline check passed\n" : "baseline check REFUSES updates: $@";
	exit($ok ? 0 : 1);
}

my $rc = eval { main(); 1 };
unless ($rc) {
	my $error = $@ || 'unknown error';
	chomp $error;
	doLog("FAILED: $error");
	notifyFailure($error);
	unlink $candidate if $mode eq 'incremental' and !$keepcandidate and !$paused;
	exit 1;
}
exit 0;


###
sub main {
	doLog("Initiating update (mode: $mode)");
	checkBaseline();    # before anything is downloaded or changed
	unless ($skipdownload) {
		# -N, not -nc: no-clobber keeps whatever is on disk forever, so a file
		# that arrived corrupt was never refetched and every later run failed on
		# it identically. Timestamping also picks up files NCBI revises in place.
		run("wget -q -r -np -l1 -N -e robots=off '$ncbiurl/updatefiles/'", allow_failure => 1);
		verifyDownloads('updatefiles', 'baseline');
		refreshDeletedList();
		checkBaseline();    # again: NCBI may have switched baselines while we were downloading
	}

	doLog("Extracting new content");
	run("python3 bin/extract_incremental_xml.py --outdir=sections --workers=4 baseline/*.gz updatefiles/*.gz >> logs/extract-incremental.log");

	# v2: id.list.gz is no longer an input. The builder and the updater derive the winner section and pmcid per
	# pmid from the sections themselves (highest PubMed article Version, then section; see doc/PUBMED-QUIRKS.md).
	doLog("--refresh-idlist is a no-op in v2") if $refreshidlist;

	$mode eq 'full' ? runFull() : runIncremental();
}

sub runFull {
	doLog("Rebuilding db from scratch");
	unlink $builtfile;
	# The info rewrite in key order sorts ~50 GB; keep that off the default temp dir.
	my $tmpdir = "$stagedir/sqlite-tmp";
	mkdir $tmpdir unless -d $tmpdir;
	run("SQLITE_TMPDIR=$tmpdir python3 bin/buildPubMedSqlite.py --sections sections --db $builtfile > logs/pybuildSqlite.log");
	-s $builtfile or die "buildPubMedSqlite.py did not produce $builtfile";

	doLog("Validating");
	validate($builtfile, 'full', undef) or do {
		doLog("validation failed; not deploying. Candidate left at $builtfile");
		die "validation failed";
	};
	deploy($builtfile);
}

sub runIncremental {
	-e $deployedfile or die "no deployed database at $deployedfile; run with --full first";

	doLog("Staging a copy-on-write clone of $deployedfile");
	unlink $candidate;
	unless (reflink($deployedfile, $candidate)) {
		die "cp --reflink=always failed. Without reflink support this would be a 95GB "
		  . "byte copy every night; run with --full instead, or check that $stagedir and "
		  . "$deployedfile are on the same reflink-capable filesystem";
	}
	doLog(sprintf("Staged %s (%.1f GB)", $candidate, (-s $candidate)/1e9));

	doLog("Applying new sections");
	unlink $summaryfile;
	my $status = run("python3 bin/updatePubMedSqlite.py --db $candidate"
	               . " --deleted $deleted --prev-deleted $applied"
	               . " --json $summaryfile > /dev/null", allow_failure => 1);
	if ($status == 3) {
		die "the database cannot be updated incrementally (see the error above); "
		  . "re-run with --full";
	} elsif ($status != 0) {
		die "updatePubMedSqlite.py exited $status";
	}

	if (noop($summaryfile)) {
		doLog("No new sections and no new deletions; nothing to deploy");
		unlink $candidate;
		return;
	}

	doLog("Validating");
	validate($candidate, 'incremental', $summaryfile) or do {
		$keepcandidate = 1;
		doLog("validation failed; not deploying. Candidate left at $candidate for inspection");
		die "validation failed";
	};
	deploy($candidate);
}

sub validate {
	my($file, $vmode, $summary) = @_;
	my $cmd = "python3 bin/checkPubMedSqlite.py --db $file --deployed $deployedfile"
	        . " --mode $vmode --deleted $deleted";
	$cmd .= " --summary $summary" if $summary;
	$cmd .= " --integrity-check"  if $integritycheck;
	return run($cmd, allow_failure => 1) == 0;
}

sub deploy {
	my($file) = @_;
	if ($nodeploy) {
		doLog("--no-deploy: validated candidate left at $file");
		return;
	}
	snapshot();
	doLog("deploying $file to $deployedfile");
	rename $file, $deployedfile or die "rename $file -> $deployedfile: $!";
	run("chgrp www-data $deployedfile", allow_failure => 1);
	run("chmod g+w $deployedfile", allow_failure => 1);

	# Left behind by readers that once opened the previous file in WAL mode.
	# They describe a database that is no longer at this path.
	foreach my $sidecar ("$deployedfile-shm", "$deployedfile-wal") {
		next unless -e $sidecar;
		doLog("removing stale $sidecar");
		unlink $sidecar;
	}

	# Record which deleted-pmid list the deployed database now reflects. Only
	# updated on success, so a failed run re-applies the same delta next time
	# instead of losing it.
	run("cp $deleted $applied");

	pruneSnapshots();

	# Hand the freshly deployed PubMed.db to the MedCPT encoders.
	#
	# The redirect is load-bearing, and this line ran without it until 2026-09-21. A
	# backtick reads the child's stdout until EOF, and a backgrounded child inherits the
	# write end of that pipe -- so `cmd &` in backticks blocks for the child's *full*
	# duration and the trailing & buys nothing. Measured: 8 s of sleep, 8 s of blocking;
	# with the redirect, 0 s. Every run of this script has been waiting out the whole
	# papers encode before reaching doLog("done"), so the deploy's recorded runtime has
	# been including it.
	#
	# To a log rather than /dev/null because run_update.sh is silent on success and prints
	# only failures. A bare backtick in void context captures those and discards them,
	# which is the worse half of the bug: a failing nightly encode produced no signal
	# anywhere. See trials-papers/doc/pmc.md, "The redirect is load-bearing".
	`cd /15TB_2/gglusman/datasets/trials-papers && ./bin/run_update.sh pubmed >>logs/hook-pubmed.log 2>&1 &`;
	doLog("done");
}

sub snapshot {
	# Reflink clone of the outgoing database: near-instant, and it costs only the
	# blocks that later diverge. Restore with:
	#   mv /ssd2/gglusman/PubMed.rollback/PubMed.db.<stamp> /ssd2/sqlite/PubMed.db
	return unless -e $deployedfile;
	mkdir $rollbackdir unless -d $rollbackdir;
	my @t = localtime;
	my $stamp = sprintf("%04d%02d%02d-%02d%02d", $t[5]+1900, $t[4]+1, $t[3], $t[2], $t[1]);
	my $snap = "$rollbackdir/PubMed.db.$stamp";
	my $existed = -e $snap;
	if (reflink($deployedfile, $snap)) {
		doLog("rollback snapshot: $snap");
	} else {
		unlink $snap unless $existed;   # an empty leftover would count as one of the snapshots kept
		doLog("WARNING: could not snapshot $deployedfile; deploying without a rollback copy");
	}
}

sub pruneSnapshots {
	# Called only once the new database is in place, so a run that does not deploy removes nothing. Keeps the
	# newest $rollbackkeep by the stamp in the name; a copy renamed by hand (any suffix) is left alone.
	my @snaps = sort grep { m{/PubMed\.db\.\d{8}-\d{4}$} } glob "$rollbackdir/PubMed.db.*";
	while (@snaps > $rollbackkeep) {
		my $old = shift @snaps;
		doLog("pruning old snapshot $old");
		unlink $old or doLog("WARNING: could not remove $old: $!");
	}
}

sub reflink {
	my($src, $dst) = @_;
	return system("cp", "--reflink=always", $src, $dst) == 0;
}

sub noop {
	my($file) = @_;
	open my $fh, '<', $file or return 0;
	local $/;
	my $json = <$fh>;
	close $fh;
	return $json =~ /"noop":\s*true/ ? 1 : 0;
}

sub checkBaseline {
	# NCBI replaces the whole baseline once a year: file names move to a new year prefix and
	# numbering restarts at 0001. Sections are named by that number alone and an existing one is
	# never re-extracted, so new-year files would be silently skipped or mixed with old content.
	# Refuse to update unless NCBI's baseline is the installed one: every local file and
	# sections/ from the same year, and the local baseline complete. Installing: doc/BASELINE.md.
	my %local = map { $_ => [ grep { /^pubmed\d+n\d+\.xml\.gz$/ } fulldirlist($_) ] } qw(baseline updatefiles);
	my %installed = baselineYears(@{ $local{baseline} });
	keys %installed == 1
		or refuse("baseline/ holds files of " . scalar(keys %installed) . " baseline years; expected exactly one");
	my($year) = keys %installed;

	my %remote = map { $_ => [ remoteFiles($_) ] } qw(baseline updatefiles);
	my %offered = baselineYears(@{ $remote{baseline} }, @{ $remote{updatefiles} });
	my @other = sort grep { $_ ne $year } keys %offered;
	refuse("NCBI is serving the 20$other[-1] baseline; the installed one is 20$year", 'new annual baseline') if @other;

	my %have = map { $_ => 1 } @{ $local{baseline} };
	my @missing = grep { !$have{$_} } @{ $remote{baseline} };
	refuse(sprintf("the 20%s baseline is incomplete here: %d of NCBI's %d files are missing from baseline/",
		$year, scalar @missing, scalar @{ $remote{baseline} })) if @missing;

	my @stray = grep { !/^pubmed\Q$year\En/ } @{ $local{updatefiles} };
	refuse(scalar(@stray) . " files in updatefiles/ are not from the installed 20$year baseline (e.g. $stray[0])") if @stray;

	my @sections = grep { !/^\./ and -d "sections/$_" } fulldirlist('sections');
	if (@sections) {
		my $of = '';
		if (open my $fh, '<', $yearfile) { $of = <$fh> // ''; close $fh; $of =~ s/\s+//g; }
		refuse("$yearfile is " . ($of eq '' ? "missing or empty" : "'$of'") . " but the installed baseline is '$year': "
			. "sections/ must be extracted afresh from the installed baseline") unless $of eq $year;
	} elsif (!$checkonly) {
		# an empty sections/ is about to be filled from these files: record which they are
		-d 'sections' or mkdir 'sections' or die "mkdir sections: $!";
		open my $fh, '>', $yearfile or die "write $yearfile: $!";
		print $fh "$year\n";
		close $fh or die "write $yearfile: $!";
	}
}

sub refuse {
	my($why, $what) = @_;
	$paused = "PubMed updates PAUSED: " . ($what // 'baseline check');
	die "$why. Nothing in PubMed will be updated until this is resolved (doc/BASELINE.md).\n";
}

sub baselineYears {
	my %years;
	/^pubmed(\d+)n\d+\.xml\.gz$/ and $years{$1}++ foreach @_;
	return %years;
}

sub remoteFiles {
	# The archive names in one of NCBI's directory listings. Not knowing is treated as a refusal:
	# updating without the check is what it exists to prevent.
	my($dir) = @_;
	my $url = "$ncbiurl/$dir/";
	my $html = `wget -q -O - --tries=3 --timeout=60 '$url'`;
	die "could not read NCBI's listing $url, so a new baseline cannot be ruled out; nothing updated\n" if $?;
	my %names;
	$names{$1} = 1 while $html =~ /\b(pubmed\d+n\d+\.xml\.gz)(?![.\w])/g;
	keys %names or die "NCBI's listing $url names no pubmed*.xml.gz files (format changed?); nothing updated\n";
	return sort keys %names;
}

sub verifyDownloads {
	# NCBI ships an .md5 sidecar next to every archive; nothing used to read
	# them. On 2026-09-07 and 09-08 two update files arrived corrupt -- same
	# byte count as the originals, scrambled content partway in -- so neither a
	# size check nor wget's timestamping would ever have noticed, and the
	# extractor died on malformed XML for two nights running.
	#
	# Hashing every archive nightly would mean ~80GB of md5 per run, so results
	# are cached: a file is re-hashed only when its size or mtime differs from
	# the recorded pass. Steady state is one new file per night.
	my(@dirs) = @_;
	my $verified = readVerified();
	my($checked, $repaired, $cached) = (0, 0, 0);

	foreach my $dir (@dirs) {
		foreach my $name (sort grep { /\.xml\.gz$/ } fulldirlist($dir)) {
			my $path = "$dir/$name";
			my $stamp = fileStamp($path) or next;
			if (!$verifyall and ($verified->{$path} // '') eq $stamp) { $cached++; next }

			$checked++;
			next if checkAndRecord($dir, $name, $verified);

			# Bad copy. wget -N compares size and mtime, and a same-size
			# corruption matches both, so the local file has to go first.
			doLog("WARNING: $path failed its md5 check; refetching");
			unlink $path;
			run("wget -q -O $path '$ncbiurl/$dir/$name'", allow_failure => 1);
			checkAndRecord($dir, $name, $verified)
				or die "$path is still corrupt after refetching; NCBI may be serving a bad copy";
			$repaired++;
		}
	}

	writeVerified($verified);
	doLog("Verified downloads: $checked hashed ($repaired repaired), $cached cached");
}

sub checkAndRecord {
	# Compare one archive against its sidecar, recording a pass in $verified.
	my($dir, $name, $verified) = @_;
	my $path = "$dir/$name";
	-s $path or return 0;

	my $expected = readMd5Sidecar("$path.md5");
	unless ($expected) {
		# No sidecar to check against: fall back to gzip's own CRC, which at
		# least catches the corruption seen here, and do not cache the result.
		return run("gzip -t $path", allow_failure => 1) == 0;
	}

	my $got = `md5sum $path`;
	$got = ($got =~ /^([0-9a-f]{32})/) ? $1 : '';
	return 0 unless $got and lc($got) eq lc($expected);

	$verified->{$path} = fileStamp($path);
	return 1;
}

sub readMd5Sidecar {
	# NCBI's format is: MD5(pubmed26n1614.xml.gz)= 6773dec8...
	my($file) = @_;
	open my $fh, '<', $file or return undef;
	my $line = <$fh>;
	close $fh;
	return ($line and $line =~ /([0-9a-fA-F]{32})/) ? lc($1) : undef;
}

sub fileStamp {
	my($path) = @_;
	my($size, $mtime) = (stat $path)[7, 9];
	return defined($size) ? "$size:$mtime" : undef;
}

sub readVerified {
	my %verified;
	open my $fh, '<', $verifiedfile or return \%verified;
	while (<$fh>) {
		chomp;
		my($path, $stamp) = split /\t/;
		$verified{$path} = $stamp if defined $stamp;
	}
	close $fh;
	return \%verified;
}

sub writeVerified {
	my($verified) = @_;
	open my $fh, '>', "$verifiedfile.tmp" or die "write $verifiedfile.tmp: $!";
	print $fh join("\t", $_, $verified->{$_}), "\n" foreach sort keys %$verified;
	close $fh;
	rename "$verifiedfile.tmp", $verifiedfile or die "rename $verifiedfile.tmp: $!";
}

sub refreshDeletedList {
	# NCBI publishes one cumulative list of deleted PMIDs, refreshed every few
	# days. Download to a scratch name first: the previous code renamed the live
	# file out of the way before fetching, so a failed download left the pipeline
	# with no list at all and every deleted PMID silently reinstated.
	my $tmp = "$deleted.download";
	unlink $tmp;
	run("wget -q -O $tmp '$deletedurl'", allow_failure => 1);
	unless (-s $tmp and run("gzip -t $tmp", allow_failure => 1) == 0) {
		unlink $tmp;
		-s $deleted or die "could not download $deletedurl and no usable $deleted on disk";
		doLog("WARNING: could not refresh $deleted; keeping the existing copy");
		return;
	}
	if (-e $deleted and run("cmp -s $tmp $deleted", allow_failure => 1) == 0) {
		unlink $tmp;
		doLog("$deleted unchanged");
		return;
	}
	rename $tmp, $deleted or die "rename $tmp -> $deleted: $!";
	doLog("$deleted refreshed");
}

sub enumerateIds {
	# Rebuild id.list.gz: pmid -> winning section -> pmcid, excluding deleted
	# pmids. Input to the full rebuild only; the incremental path derives the
	# same mapping for just the new sections, so between weekly rebuilds this
	# file lags by up to six days. Force it with --refresh-idlist.
	my $dir = "sections";
	my @sections = reverse(sort(fulldirlist($dir)));

	my %del;
	open DEL, "gunzip -c $deleted |" or die "cannot read $deleted: $!";
	while (<DEL>) {
		chomp;
		$del{$_}++;
	}
	close DEL;
	keys %del or die "$deleted yielded no pmids";

	my %pmc;
	my %section;
	foreach my $section (@sections) {
		open IDS, "gunzip -c $dir/$section/pub-ids.txt.gz |" or die "cannot read $dir/$section: $!";
		while (<IDS>) {
			chomp;
			my($id, $pmcid) = split /\t/, $_, 3;
			next if $del{$id};
			next if $section{$id};
			$section{$id} = $section;
			next unless $pmcid;
			($pmcid) = $pmcid =~ /^PMC(\d+)/;
			$pmc{$id} = $pmcid;
		}
		close IDS;
	}
	open TODO, "| gzip -c >id.list.gz.new" or die "cannot write id.list.gz.new: $!";
	while (my($id, $section) = each %section) {
		print TODO join("\t", $id, $section, $pmc{$id} // ""), "\n";
	}
	close TODO or die "failed writing id.list.gz.new";
	rename "id.list.gz.new", "id.list.gz" or die "rename id.list.gz.new: $!";
	doLog(sprintf("id.list.gz: %d live pmids across %d sections", scalar keys %section, scalar @sections));
}

sub run {
	my($cmd, %opt) = @_;
	my $status = system($cmd);
	if ($status == -1) {
		die "failed to run: $cmd";
	}
	my $exit = $status >> 8;
	if ($exit and !$opt{allow_failure}) {
		die "command exited $exit: $cmd";
	}
	return $exit;
}

sub doLog {
	my $now = `date`;
	chomp $now;
	my $line = join("\t", $now, @_);
	print "$line\n";
	push @recentlog, $line;
	shift @recentlog if @recentlog > 40;
}

sub notifyFailure {
	# Email the failure so a broken night is noticed that night, not days later.
	# The cron output goes to a multi-GB logs/build.log, so include the recent doLog
	# lines here. A mail failure must never mask the original error.
	my($error) = @_;
	return unless $notify;
	my $host = `hostname -s`;
	chomp $host;
	my $subject = $paused // "PubMed update FAILED ($mode) on $host";
	my $what = $paused ? "was not run on $host (the deployed database is unchanged)" : "failed on $host";
	my $body = "PubMed nightly update ($mode) $what.\n\n" . ($paused ? "Reason" : "Error") . ": $error\n\n"
	         . "Recent log lines:\n" . join("\n", @recentlog) . "\n\n"
	         . "Full log: " . ($ENV{PWD} // '.') . "/logs/build.log\n";
	eval {
		open my $mail, '|-', $mailer, '-s', $subject,
			($notify eq 'configured' ? () : ('-t', $notify))
			or die "cannot run email_notify: $!";
		print $mail $body;
		close $mail or die "mail exited nonzero";
		1;
	} or doLog("WARNING: could not send failure email: $@");
}

sub fulldirlist {
	my($dir) = @_;
	opendir (DIR, $dir);
	my @files = grep /^[^.]/, readdir DIR;
	closedir DIR;
	return @files;
}
