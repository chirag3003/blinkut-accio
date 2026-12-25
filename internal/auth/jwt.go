package auth

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	Issuer           = "blinkut"
	Audience         = "blinkut-api"
	RoleCustomer     = "customer"
	DefaultAccessTTL = 15 * time.Minute
	DefaultClockSkew = 30 * time.Second
)

var (
	ErrInvalidToken = errors.New("invalid token")
	ErrUnknownKey   = errors.New("unknown signing key")
	ErrNoKeys       = errors.New("no usable signing keys")
)

type Header struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
	Kid string `json:"kid"`
}

type Claims struct {
	Sub  string `json:"sub"`
	Sid  string `json:"sid"`
	Jti  string `json:"jti"`
	Iss  string `json:"iss"`
	Aud  string `json:"aud"`
	Role string `json:"role"`
	Iat  int64  `json:"iat"`
	Exp  int64  `json:"exp"`
}

type JWK struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
}

type JWKS struct {
	Keys []JWK `json:"keys"`
}

type Signer struct {
	activeKID string
	private   *rsa.PrivateKey
	public    map[string]*rsa.PublicKey
	jwks      JWKS
}

func GenerateRSAKey() (*rsa.PrivateKey, error) {
	return rsa.GenerateKey(rand.Reader, 2048)
}

func ParseRSAPrivateKeyPEM(data []byte) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, errors.New("invalid PEM block")
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse RSA private key: %w", err)
	}
	key, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, errors.New("key is not RSA")
	}
	return key, nil
}

func ParseRSAPublicKeyPEM(data []byte) (*rsa.PublicKey, error) {
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, errors.New("invalid PEM block")
	}
	if pub, err := x509.ParsePKIXPublicKey(block.Bytes); err == nil {
		if rsaPub, ok := pub.(*rsa.PublicKey); ok {
			return rsaPub, nil
		}
		return nil, errors.New("public key is not RSA")
	}
	if pub, err := x509.ParsePKCS1PublicKey(block.Bytes); err == nil {
		return pub, nil
	}
	if priv, err := ParseRSAPrivateKeyPEM(data); err == nil {
		return &priv.PublicKey, nil
	}
	return nil, errors.New("unsupported RSA public key PEM")
}

func NewSigner(activeKID string, private *rsa.PrivateKey, extraPublic map[string]*rsa.PublicKey) (*Signer, error) {
	if activeKID == "" {
		return nil, errors.New("active signing key ID is required")
	}
	if private == nil || private.N.BitLen() < 2048 {
		return nil, errors.New("RSA private key must be at least 2048 bits")
	}
	pub := make(map[string]*rsa.PublicKey, len(extraPublic)+1)
	for kid, key := range extraPublic {
		if kid == "" || key == nil {
			return nil, errors.New("extra public key requires non-empty kid and key")
		}
		pub[kid] = key
	}
	pub[activeKID] = &private.PublicKey

	kids := slices.Sorted(maps.Keys(pub))
	keys := make([]JWK, 0, len(kids))
	for _, kid := range kids {
		keys = append(keys, rsaPublicKeyToJWK(kid, pub[kid]))
	}
	return &Signer{
		activeKID: activeKID,
		private:   private,
		public:    pub,
		jwks:      JWKS{Keys: keys},
	}, nil
}

func (s *Signer) Sign(userID, sessionID uuid.UUID, now, expiresAt time.Time) (string, uuid.UUID, error) {
	jti := uuid.New()
	hdrBytes, err := json.Marshal(Header{Alg: "RS256", Typ: "JWT", Kid: s.activeKID})
	if err != nil {
		return "", uuid.Nil, err
	}
	claimsBytes, err := json.Marshal(Claims{
		Sub:  userID.String(),
		Sid:  sessionID.String(),
		Jti:  jti.String(),
		Iss:  Issuer,
		Aud:  Audience,
		Role: RoleCustomer,
		Iat:  now.UTC().Unix(),
		Exp:  expiresAt.UTC().Unix(),
	})
	if err != nil {
		return "", uuid.Nil, err
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(claimsBytes)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, s.private, crypto.SHA256, digest[:])
	if err != nil {
		return "", uuid.Nil, err
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), jti, nil
}

func (s *Signer) JWKS() JWKS {
	out := make([]JWK, len(s.jwks.Keys))
	copy(out, s.jwks.Keys)
	return JWKS{Keys: out}
}

func (s *Signer) PublicKeys() map[string]*rsa.PublicKey {
	out := make(map[string]*rsa.PublicKey, len(s.public))
	maps.Copy(out, s.public)
	return out
}

func rsaPublicKeyToJWK(kid string, pub *rsa.PublicKey) JWK {
	return JWK{
		Kty: "RSA",
		Kid: kid,
		Use: "sig",
		Alg: "RS256",
		N:   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		E:   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes()),
	}
}

func parseJWKS(data []byte) (map[string]*rsa.PublicKey, error) {
	var doc JWKS
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	keys := make(map[string]*rsa.PublicKey, len(doc.Keys))
	for _, k := range doc.Keys {
		if k.Kty != "RSA" || k.Kid == "" || (k.Use != "" && k.Use != "sig") || (k.Alg != "" && k.Alg != "RS256") {
			continue
		}
		nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil || len(nBytes) == 0 {
			continue
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil || len(eBytes) == 0 || len(eBytes) > 8 {
			continue
		}
		n := new(big.Int).SetBytes(nBytes)
		e := new(big.Int).SetBytes(eBytes)
		if !e.IsInt64() || e.Int64() < 3 || n.BitLen() < 2048 {
			continue
		}
		keys[k.Kid] = &rsa.PublicKey{N: n, E: int(e.Int64())}
	}
	if len(keys) == 0 {
		return nil, ErrNoKeys
	}
	return keys, nil
}

// parseTokenHeader validates the JWT structure and header before key lookup.
// It never inspects or fetches URLs such as jku or x5u from the header.
func parseTokenHeader(token string) (Header, []string, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Header{}, nil, ErrInvalidToken
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Header{}, nil, ErrInvalidToken
	}
	var hdr Header
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		return Header{}, nil, ErrInvalidToken
	}
	if hdr.Alg != "RS256" || hdr.Typ != "JWT" || hdr.Kid == "" {
		return Header{}, nil, ErrInvalidToken
	}
	return hdr, parts, nil
}

func verifyWithKey(parts []string, pub *rsa.PublicKey, now time.Time, clockSkew time.Duration) (Claims, error) {
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig); err != nil {
		return Claims{}, ErrInvalidToken
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, ErrInvalidToken
	}
	var raw struct {
		Sub  string `json:"sub"`
		Sid  string `json:"sid"`
		Jti  string `json:"jti"`
		Iss  string `json:"iss"`
		Aud  string `json:"aud"`
		Role string `json:"role"`
		Iat  *int64 `json:"iat"`
		Exp  *int64 `json:"exp"`
		Nbf  *int64 `json:"nbf"`
	}
	if err := json.Unmarshal(payloadBytes, &raw); err != nil {
		return Claims{}, ErrInvalidToken
	}
	if raw.Iss != Issuer || raw.Aud != Audience || raw.Role != RoleCustomer {
		return Claims{}, ErrInvalidToken
	}
	if raw.Iat == nil || raw.Exp == nil || *raw.Iat <= 0 || *raw.Exp <= 0 {
		return Claims{}, ErrInvalidToken
	}
	if _, err := uuid.Parse(raw.Sub); err != nil {
		return Claims{}, ErrInvalidToken
	}
	if _, err := uuid.Parse(raw.Sid); err != nil {
		return Claims{}, ErrInvalidToken
	}
	if _, err := uuid.Parse(raw.Jti); err != nil {
		return Claims{}, ErrInvalidToken
	}
	if now.After(time.Unix(*raw.Exp, 0).Add(clockSkew)) {
		return Claims{}, ErrInvalidToken
	}
	if time.Unix(*raw.Iat, 0).After(now.Add(clockSkew)) {
		return Claims{}, ErrInvalidToken
	}
	if raw.Nbf != nil && time.Unix(*raw.Nbf, 0).After(now.Add(clockSkew)) {
		return Claims{}, ErrInvalidToken
	}
	return Claims{
		Sub:  raw.Sub,
		Sid:  raw.Sid,
		Jti:  raw.Jti,
		Iss:  raw.Iss,
		Aud:  raw.Aud,
		Role: raw.Role,
		Iat:  *raw.Iat,
		Exp:  *raw.Exp,
	}, nil
}
