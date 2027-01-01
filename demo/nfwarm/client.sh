# Sends this `nextflow run`, or one of a few read-only commands, to the warm
# JVM (see nfwarm/Server.java) when it is up, idle and started in this
# directory. Sourced by `nextflow`; returns to it, for a normal start, when
# the warm JVM can't take the command.
W=/tmp/nfwarm
case "$1" in run|info|-version|-v|help|config|log|list|use-plugin) nfwarm_command=true ;; esac
# the plugin is changing to another version (use-plugin): a moment, and it is warm again
i=0
while [ -n "$nfwarm_command" ] && [ -z "$NFWARM_CHANGING" ] && [ -e $W/changing ] && [ $i -lt 150 ]; do sleep .2; i=$((i + 1)); done
if [ -n "$nfwarm_command" ] && [ "${NXF_WARM:-true}" = true ] && [ -p $W/req ] \
   && [ "$PWD" = "$(cat $W/cwd 2>/dev/null)" ] \
   && kill -0 "$(cat $W/pid 2>/dev/null)" 2>/dev/null && mkdir $W/lock 2>/dev/null; then
  D=$(mktemp -d /tmp/nfwarm-run.XXXXXX) || { rmdir $W/lock; exit 1; }
  mkfifo $D/out $D/err $D/ctl
  printf '%s\0' "$@" > $D/args
  # the warm JVM has no terminal, so say what a terminal would have told it
  if [ -t 1 ]; then
    [ -n "$NXF_ANSI_LOG" ] || export NXF_ANSI_LOG=true
    [ -n "$COLUMNS" ] || export COLUMNS=$(stty size 2>/dev/null | cut -d" " -f2)
    [ -n "$TERMINAL_WIDTH" ] || export TERMINAL_WIDTH=$COLUMNS
  else
    [ -n "$NXF_ANSI_LOG" ] || export NXF_ANSI_LOG=false
  fi
  env -0 > $D/env
  cat $D/out & o=$!
  cat $D/err >&2 & e=$!
  # Ctrl-C asks the warm JVM to stop the run, as Nextflow would on its own
  trap 'timeout 2 sh -c "echo int > $D/ctl" 2>/dev/null' INT TERM
  echo "$D" > $W/req
  while kill -0 $o 2>/dev/null || kill -0 $e 2>/dev/null; do wait; done
  rc=$(cat $D/rc 2>/dev/null || echo 1)
  rm -rf "${D:?}"
  exit $rc
fi
