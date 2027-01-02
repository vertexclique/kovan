#!/usr/bin/env bash
# run.sh <configuration> [workers] [seconds] [more TLC arguments]: one configuration under
# TLC, its log kept in $OUT (default ./out) as $NAME.log (default the configuration).
#
#   TLA2TOOLS   a tla2tools.jar (required)
#   COMMUNITY   a CommunityModules-deps.jar (Trace.tla reads JSON with it)
#   MODULE      the module to check (default MC)
#   TRACE       a trace of ../traces, for Trace.tla
#   GOAL        for Trace.tla: stop when this many events are matched
#   SET         "NAME = value": a constant of the configuration given another value
#   TLC_IMAGE   a container image with Java, used when the machine has none
set -u
here=$(cd "$(dirname "$0")" && pwd)
cfg=${1:?configuration, for example MC_hunt_firstuse}; cfg=${cfg%.cfg}
workers=${2:-4}; cap=${3:-3000}; shift $(( $# < 3 ? $# : 3 ))
out=${OUT:-$here/out}; name=${NAME:-$cfg}; mod=${MODULE:-MC}
jar=${TLA2TOOLS:?the path of a tla2tools.jar}
work=$out/$name.work; rm -rf "$work"; mkdir -p "$work/tools"
cp "$here"/*.tla "$here/$cfg.cfg" "$work/" && cp "$jar" "$work/tools/tla2tools.jar"
if [ -n "${SET:-}" ]; then sed -i "s/^    ${SET%% *} = .*/    $SET/" "$work/$cfg.cfg"; fi
cp=tools/tla2tools.jar
if [ -n "${COMMUNITY:-}" ]; then cp "$COMMUNITY" "$work/tools/community.jar"; cp=$cp:tools/community.jar; fi
envs=
if [ -n "${TRACE:-}" ]; then cp "$TRACE" "$work/trace.json"; envs="JSON=trace.json"; fi
if [ -n "${GOAL:-}" ]; then envs="$envs GOAL=$GOAL"; fi
cmd="env $envs timeout --signal=KILL $cap java -XX:+UseParallelGC -Xmx${XMX:-12g} -cp $cp tlc2.TLC -workers $workers -metadir states -config $cfg.cfg $* $mod.tla"
if command -v java >/dev/null 2>&1 && [ -z "${TLC_IMAGE:-}" ]; then
  (cd "$work" && eval "$cmd") > "$out/$name.log" 2>&1 < /dev/null; rc=$?
else
  docker run --rm --network host --user "$(id -u):$(id -g)" -v "$work":/w -w /w \
    "${TLC_IMAGE:-eclipse-temurin:21-jre}" bash -c "$cmd" > "$out/$name.log" 2>&1 < /dev/null; rc=$?
fi
rm -rf "$work"
echo "rc=$rc" >> "$out/$name.log"
grep -E '^Error: |is violated|states generated|No error|Finished in|^rc=' "$out/$name.log" | grep -v 'behavior up to' | tail -6
