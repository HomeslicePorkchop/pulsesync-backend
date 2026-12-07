# Sourced by node.sh and sentinel.sh, after their only(), so not run itself.
#
# Every Redis server and Sentinel listens on a port of its own (#176), the
# same inside its container and where the data VM publishes it, so a name
# and port Sentinel hands out (the primary's, the other Sentinels') work both
# on the compose network and from an app VM, which maps the names to the data
# VM. REDIS_PORTS lists them all, as name:port,name:port, and REDIS_PORT is
# the container's own, which its healthcheck uses too.
: "${REDIS_PORTS:?}" "${REDIS_PORT:?}"
only A-Za-z0-9.:,- "$REDIS_PORTS" REDIS_PORTS 'letters, digits, dots, hyphens, colons and commas'

# port_of NAME prints the port REDIS_PORTS gives NAME.
port_of() {
	p=$(printf '%s\n' "$REDIS_PORTS" | tr ',' '\n' | awk -F: -v h="$1" '$1 == h { print $2 }')
	case $p in
	"" | *[!0-9]*) echo "$0: REDIS_PORTS must give $1 one port" >&2 && exit 1 ;;
	esac
	printf '%s' "$p"
}

# own_port NAME prints the container's port, which REDIS_PORTS must give NAME.
own_port() {
	p=$(port_of "$1")
	[ "$p" = "$REDIS_PORT" ] ||
		{ echo "$0: REDIS_PORT is $REDIS_PORT, but REDIS_PORTS gives $1 $p" >&2 && exit 1; }
	printf '%s' "$p"
}

# fix_ports FILE sets the port of every name REDIS_PORTS lists wherever FILE
# saved one: in replicaof, and in Sentinel's monitor, known-replica and
# known-sentinel lines. Sentinel and CONFIG REWRITE save the addresses they
# learn, so a volume from before the ports were set apart (when both servers
# were on 6379 and every Sentinel on 26379) would keep pointing at the old
# ones.
fix_ports() {
	for pair in $(printf '%s' "$REDIS_PORTS" | tr ',' ' '); do
		h=${pair%:*}
		p=$(port_of "$h")
		e=$(printf '%s' "$h" | sed 's/[.]/\\./g')
		sed -i -E "/^(replicaof|sentinel (monitor|known-replica|known-sentinel)) /s/ $e [0-9]+( |\$)/ $h $p\\1/" "$1"
	done
}
