#!/bin/sh
# Issues dev certificates: a CA, a server certificate for the vault and one
# client certificate per service allowed to call it. Each service gets its own
# directory, and the CA key is thrown away, so nobody can mint another identity.
set -eu
OUT=${1:-/certs}
SERVICES="tokenization-vault gateway issuer-connector"

current=yes
for s in $SERVICES; do
  openssl x509 -checkend 604800 -noout -in "$OUT/$s/tls.crt" >/dev/null 2>&1 || current=no
done
if [ "$current" = yes ]; then echo "certificates are current"; exit 0; fi

CA=$(mktemp -d)
trap 'rm -rf "$CA"' EXIT
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 \
  -subj "/CN=cardswitch-dev-ca" -keyout "$CA/ca.key" -out "$CA/ca.crt" 2>/dev/null

for s in $SERVICES; do
  mkdir -p "$OUT/$s"
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -subj "/CN=$s" -keyout "$OUT/$s/tls.key" -out "$CA/$s.csr" 2>/dev/null
  if [ "$s" = tokenization-vault ]; then usage=serverAuth; else usage=clientAuth; fi
  printf 'subjectAltName=DNS:%s,DNS:localhost\nextendedKeyUsage=%s\n' "$s" "$usage" > "$CA/ext"
  openssl x509 -req -in "$CA/$s.csr" -CA "$CA/ca.crt" -CAkey "$CA/ca.key" -CAcreateserial \
    -days 365 -extfile "$CA/ext" -out "$OUT/$s/tls.crt" 2>/dev/null
  cp "$CA/ca.crt" "$OUT/$s/ca.crt"
  chmod 644 "$OUT/$s"/* # services run as different non-root users
done
echo "issued certificates for: $SERVICES"
