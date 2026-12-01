package test

import (
	"backend/auth/internal/dto"
	"backend/auth/internal/service"
	"backend/common"
	"backend/common/mocks"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"testing"
	"time"

	"github.com/IBM/sarama"
	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// generated once, RSA key generation is slow
var (
	keyAT    = mustKey()
	keyRT    = mustKey()
	keyApple = mustKey()
	keyOther = mustKey()
)

func mustKey() *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return k
}

type deps struct {
	repo   *MockRepository
	sms    *MockSMSClient
	google *MockGoogleAuthClient
	mailer *MockSMTPClient
	// publishes the mails to the consumer
	producer *mocks.MockSyncProducer
}

// bannedEmail is the one email the repository reports as banned, every other one signs up as before
const bannedEmail = "banned@example.com"

func newService(t *testing.T) (service.Service, deps) {
	t.Setenv("BUNDLE_IDENTIFIER", "com.example.app")
	t.Setenv("PROFILE", "test")
	d := deps{NewMockRepository(t), NewMockSMSClient(t), NewMockGoogleAuthClient(t), NewMockSMTPClient(t),
		mocks.NewMockSyncProducer(t)}
	d.repo.EXPECT().WasEmailBanned(mock.Anything, mock.MatchedBy(func(e string) bool { return e != bannedEmail })).
		Return(false, nil).Maybe()
	d.repo.EXPECT().WasEmailBanned(mock.Anything, bannedEmail).Return(true, nil).Maybe()
	appleKeyFunc := func(*jwt.Token) (any, error) { return &keyApple.PublicKey, nil }
	keys := service.Keys{PrivateKeyAT: keyAT, PrivateKeyRT: keyRT, PublicKeyRT: &keyRT.PublicKey}
	return service.NewService(d.repo, keys, d.sms, d.google, appleKeyFunc, d.mailer, d.producer), d
}

func sign(t *testing.T, key *rsa.PrivateKey, claims jwt.MapClaims) string {
	token, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(key)
	require.NoError(t, err)
	return token
}

// refreshToken signs a refresh token like the service does
func refreshToken(t *testing.T, key *rsa.PrivateKey, id, jti uuid.UUID, exp time.Time) string {
	return sign(t, key, jwt.MapClaims{
		"sub": id.String(), "jti": jti.String(), "role": "user", "iat": time.Now().Unix(), "exp": exp.Unix(),
	})
}

// claims parses a token issued by the service with the matching public key
func claims(t *testing.T, token string, key *rsa.PrivateKey) jwt.MapClaims {
	parsed, err := jwt.Parse(token, func(*jwt.Token) (any, error) { return &key.PublicKey, nil })
	require.NoError(t, err)
	return parsed.Claims.(jwt.MapClaims)
}

// expectEmail catches the send-email AuthEvent of taskType published to this auth's topic for to, read once the call
// returns
func expectEmail(t *testing.T, p *mocks.MockSyncProducer, to, taskType string) *dto.SendEmailEvent {
	var e dto.SendEmailEvent
	p.EXPECT().Commit("test.auth", []byte(to), mock.Anything, mock.MatchedBy(func(headers []sarama.RecordHeader) bool {
		return len(headers) == 1 && string(headers[0].Key) == common.TaskTypeHeader && string(headers[0].Value) == taskType
	})).
		Run(func(_ string, _, value []byte, _ []sarama.RecordHeader) {
			require.NoError(t, json.Unmarshal(value, &e))
		}).
		Return(nil)
	return &e
}

func gid(id uuid.UUID) gocql.UUID {
	return gocql.UUID(id)
}
