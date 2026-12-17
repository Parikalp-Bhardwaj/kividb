#!/usr/bin/perl
# watchdog.pl SECS CMD...: runs CMD in its own process group and kills the
# whole group (cargo and the test binary it spawned) if it outlives SECS.
my $secs = shift;
my $pid = fork();
if ($pid == 0) { setpgrp(0, 0); exec @ARGV or exit 127; }
local $SIG{ALRM} = sub { kill 'KILL', -$pid; print "WATCHDOG TIMEOUT after ${secs}s\n"; exit 142; };
alarm $secs;
waitpid($pid, 0);
exit($? >> 8);
