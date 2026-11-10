#!/bin/sh
# Signs in to Firebase Auth with email and password and writes the user's ID
# token (valid for an hour) to a file, for trying the API with curl:
#
#   scripts/firebase-token.sh user@example.com ~/.cache/pulsesync/token
#   curl -H "Authorization: Bearer $(cat ~/.cache/pulsesync/token)" localhost:8000/v1/me
#
# It prompts for the password without echoing it, and never prints the token.
# It prints the user's Firebase UID, which `make seed-staff` needs.
# FIREBASE_WEB_API_KEY is the web app's apiKey (Firebase console: Project
# settings → General → Your apps); it's prompted for if unset. It identifies
# the app and isn't a secret.
set -eu
email=${1:?usage: scripts/firebase-token.sh EMAIL [TOKEN_FILE]}
out=${2:-${XDG_CACHE_HOME:-$HOME/.cache}/pulsesync/firebase-token}
key=${FIREBASE_WEB_API_KEY:-}
if [ -z "$key" ]; then
	printf 'Firebase web API key: ' >&2
	read -r key
fi
printf 'Password for %s: ' "$email" >&2
stty -echo
trap 'stty echo' EXIT INT TERM
read -r password
stty echo
trap - EXIT INT TERM
echo >&2

mkdir -p "$(dirname "$out")"
umask 077
# The password goes to Python through its environment, not its arguments,
# which other users can see in ps.
EMAIL=$email PASSWORD=$password API_KEY=$key OUT=$out python3 -I - <<'EOF'
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

url = "https://identitytoolkit.googleapis.com/v1/accounts:signInWithPassword?" + urllib.parse.urlencode({"key": os.environ["API_KEY"]})
body = json.dumps({"email": os.environ["EMAIL"], "password": os.environ["PASSWORD"], "returnSecureToken": True}).encode()
req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
try:
    with urllib.request.urlopen(req, timeout=10) as resp:
        reply = json.load(resp)
except urllib.error.HTTPError as e:
    try:
        message = json.load(e)["error"]["message"]
    except Exception:
        message = str(e)
    sys.exit("sign-in failed: " + message)
# Mode 600 even if the file already existed with a wider one, and never
# through a symlink planted at the path.
fd = os.open(os.environ["OUT"], os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
os.fchmod(fd, 0o600)
with os.fdopen(fd, "w") as f:
    f.write(reply["idToken"])
print("Signed in as Firebase UID " + reply["localId"] + "; ID token (valid " + reply["expiresIn"] + " s) written to " + os.environ["OUT"])
EOF
