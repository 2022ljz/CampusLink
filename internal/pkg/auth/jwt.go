package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
)

type Manager struct {
	secret []byte
}

type Claims struct {
	UserID int64  `json:"user_id"`
	Role   string `json:"role"`
	Type   string `json:"typ"`
	Exp    int64  `json:"exp"`
	Nonce  string `json:"nonce"`
}

func NewManager(secret string) *Manager {
	return &Manager{secret: []byte(secret)}
}

func (m *Manager) Issue(userID int64, tokenType string, ttl time.Duration) (string, error) {
	return m.IssueWithRole(userID, "user", tokenType, ttl)
}

func (m *Manager) IssueWithRole(userID int64, role, tokenType string, ttl time.Duration) (string, error) {
	if role == "" {
		role = "user"
	}
	claims := Claims{
		UserID: userID,
		Role:   role,
		Type:   tokenType,
		Exp:    time.Now().Add(ttl).Unix(),
		Nonce:  newNonce(),
	}
	header := map[string]string{"alg": "HS256", "typ": "JWT"}
	headerBytes, err := json.Marshal(header)
	if err != nil {
		return "", err
	}
	payloadBytes, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	unsigned := b64(headerBytes) + "." + b64(payloadBytes)
	signature := m.sign(unsigned)
	return unsigned + "." + signature, nil
}

func (m *Manager) Parse(token string) (Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Claims{}, errors.New("invalid token format")
	}
	unsigned := parts[0] + "." + parts[1]
	if !hmac.Equal([]byte(m.sign(unsigned)), []byte(parts[2])) {
		return Claims{}, errors.New("invalid token signature")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, err
	}
	var claims Claims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return Claims{}, err
	}
	if claims.Exp < time.Now().Unix() {
		return Claims{}, errors.New("token expired")
	}
	return claims, nil
}

func (m *Manager) sign(unsigned string) string {
	mac := hmac.New(sha256.New, m.secret)
	mac.Write([]byte(unsigned))
	return b64(mac.Sum(nil))
}

func b64(src []byte) string {
	return base64.RawURLEncoding.EncodeToString(src)
}

func newNonce() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(buf[:])
}
