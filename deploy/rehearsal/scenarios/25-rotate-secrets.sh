#!/usr/bin/env bash
# A changed secret becomes a new version, and only the services that use it are
# replaced. A Customer who signed in under the old signing key stays signed in.
# shellcheck source=../lib.sh
. "$(dirname "$0")/../lib.sh"

others() { for service in "${DEPENDENCIES[@]}" catalog inventory checkout notification; do containers "$service"; done; }
gateway_secrets() { docker service inspect -f '{{range .Spec.TaskTemplate.ContainerSpec.Secrets}}{{.SecretName}} {{end}}' blinkut_gateway; }

sign_in
old=$TOKEN
buy "$old"
before=$(others)
old_gateways=$(containers gateway)
assert "the first version is in use" grep -q 'blinkut_jwt_signing_key_v1 ' <<<"$(gateway_secrets)"

key=$SECRETS_DIR/jwt_signing_key
openssl pkey -in "$key" -pubout -out "$WORK/old-key.pem"
openssl genpkey -quiet -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$key"
cat >>"$DEPLOY_ENV_FILE" <<SETTINGS
JWT_SIGNING_KEY_ID=blinkut-key-02
JWT_PREVIOUS_KEY_ID=blinkut-key-01
JWT_PREVIOUS_PUBLIC_KEY_FILE=$WORK/old-key.pem
SETTINGS
operator bootstrap

assert "the second version is in use" grep -q 'blinkut_jwt_signing_key_v2 ' <<<"$(gateway_secrets)"
assert "the other secrets kept theirs" equal "$(docker secret ls --format '{{.Name}}' | grep -c '_v2$')" 1
assert "every Gateway replica was replaced" replaced gateway "$old_gateways"
assert "no other service was" equal "$(others)" "$before"
assert "the old session goes on" answers 200 GET "/api/orders/$ORDER" "$old"
sign_in
buy "$TOKEN"
assert_healthy
