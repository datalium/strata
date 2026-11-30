#!/usr/bin/env bash
# Throwaway certificates for the TLS store tests (design/34-Storage-Hardening.md, "TLS"): a test CA, a server
# certificate for localhost and 127.0.0.1, a client certificate, and an untrusted CA with a client certificate
# of its own, to prove that a certificate the trusted CA didn't sign is refused. docker-compose.yml's
# postgres-tls and redis-tls services read them.
#
#   .github/scripts/tls-certs.sh [dir]     # default: .tls at the repository's root (git-ignored)
#
# Nothing here is a secret: the keys exist for one test run and are readable by everyone, so the containers can
# copy them. Never use them for anything else. Running it again makes new ones.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
dir=${1:-$root/.tls}
mkdir -p "$dir"
cd "$dir"

# Subjects go in config files, not -subj: Git Bash on Windows rewrites an argument that starts with "/".
conf() { # name common_name extensions...
    local name=$1 cn=$2
    shift 2
    {
        echo '[req]'
        echo 'prompt = no'
        echo 'distinguished_name = dn'
        echo '[dn]'
        echo "CN = $cn"
        echo '[ext]'
        printf '%s\n' "$@"
    } > "$name.cnf"
}

ca() { # name common_name
    conf "$1" "$2" 'basicConstraints = critical, CA:TRUE' 'keyUsage = critical, keyCertSign, cRLSign' \
        'subjectKeyIdentifier = hash'
    openssl req -x509 -new -newkey rsa:2048 -nodes -sha256 -days 30 -keyout "$1.key" -out "$1.crt" \
        -config "$1.cnf" -extensions ext 2> /dev/null
}

leaf() { # name common_name issuer extensions...
    local name=$1 cn=$2 issuer=$3
    shift 3
    conf "$name" "$cn" 'basicConstraints = critical, CA:FALSE' 'keyUsage = critical, digitalSignature, keyEncipherment' \
        'authorityKeyIdentifier = keyid' "$@"
    openssl req -new -newkey rsa:2048 -nodes -sha256 -keyout "$name.key" -out "$name.csr" -config "$name.cnf" 2> /dev/null
    openssl x509 -req -in "$name.csr" -CA "$issuer.crt" -CAkey "$issuer.key" -CAcreateserial -sha256 -days 30 \
        -extfile "$name.cnf" -extensions ext -out "$name.crt" 2> /dev/null
    rm -f "$name.csr"
}

ca ca 'Strata Test CA'
ca other-ca 'Strata Untrusted Test CA'
leaf server localhost ca 'extendedKeyUsage = serverAuth' 'subjectAltName = DNS:localhost, IP:127.0.0.1'
# Postgres's `cert` authentication logs in as the certificate's common name.
leaf client strata_cert ca 'extendedKeyUsage = clientAuth'
leaf other-client strata_cert other-ca 'extendedKeyUsage = clientAuth'

rm -f ./*.cnf ./*.srl
chmod 644 ./*.key ./*.crt
echo "TLS test certificates written to $dir"
