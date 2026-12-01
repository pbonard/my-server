package test

import (
	"backend/auth/internal/constant"
	"backend/auth/internal/repository"
	"backend/auth/internal/service"
	"context"
	"errors"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

const email = "alice@example.com"

func hash(t *testing.T, password string) string {
	h, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	require.NoError(t, err)
	return string(h)
}

func TestCreateMemberByEmail_rejectsBadInput(t *testing.T) {
	for name, in := range map[string][2]string{
		"invalid email":  {"not-an-email", "password123"},
		"short password": {email, "short"},
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := newService(t)

			_, err := s.CreateMemberByEmail(context.Background(), in[0], in[1])

			assert.ErrorIs(t, err, service.ErrSignUpWithEmail)
		})
	}
}

func TestCreateMemberByEmail_existingEmailIsRejected(t *testing.T) {
	s, d := newService(t)
	d.repo.EXPECT().VerifiedEmailExists(mock.Anything, email).Return(true, nil)

	_, err := s.CreateMemberByEmail(context.Background(), email, "password123")

	assert.ErrorIs(t, err, service.ErrSignUpWithEmail)
}

func TestCreateMemberByEmail_concurrentlyVerifiedEmailIsRejected(t *testing.T) {
	s, d := newService(t)
	d.repo.EXPECT().VerifiedEmailExists(mock.Anything, email).Return(false, nil)
	d.repo.EXPECT().SaveEmailLoginInfo(mock.Anything, email, mock.Anything).Return(repository.ErrAlreadyExists)

	_, err := s.CreateMemberByEmail(context.Background(), email, "password123")

	assert.ErrorIs(t, err, service.ErrSignUpWithEmail)
}

// the code isn't stored by the request, the consumer of the published mail stores it
func TestCreateMemberByEmail_savesHashedPasswordAndPublishesOTP(t *testing.T) {
	s, d := newService(t)
	d.repo.EXPECT().VerifiedEmailExists(mock.Anything, email).Return(false, nil)
	var memberId gocql.UUID
	d.repo.EXPECT().SaveEmailLoginInfo(mock.Anything, email, mock.MatchedBy(func(hashed string) bool {
		return bcrypt.CompareHashAndPassword([]byte(hashed), []byte("password123")) == nil
	})).Run(func(id gocql.UUID, _ string, _ string) { memberId = id }).Return(nil)
	d.repo.EXPECT().ClaimEmailOTPCooldown(mock.Anything, email).Return(nil)
	published := expectEmail(t, d.producer, email)

	resp, err := s.CreateMemberByEmail(context.Background(), email, "password123")

	require.NoError(t, err)
	assert.Equal(t, constant.EmailPurposeVerify, published.Purpose)
	assert.Equal(t, uuid.UUID(memberId), published.MemberId)
	assert.Equal(t, published.VerificationId, resp["verificationId"])
}

func TestCreateMemberByEmail_failedPublishIsAnInternalError(t *testing.T) {
	s, d := newService(t)
	d.repo.EXPECT().VerifiedEmailExists(mock.Anything, email).Return(false, nil)
	d.repo.EXPECT().SaveEmailLoginInfo(mock.Anything, email, mock.Anything).Return(nil)
	d.repo.EXPECT().ClaimEmailOTPCooldown(mock.Anything, email).Return(nil)
	d.producer.EXPECT().Commit(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("kafka down"))

	_, err := s.CreateMemberByEmail(context.Background(), email, "password123")

	assert.ErrorIs(t, err, service.ErrInternalServer)
}

func TestLoginWithEmail(t *testing.T) {
	id := uuid.New()
	t.Run("unknown account", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindLoginInfoByEmail(email).Return(false, false, gocql.UUID{}, "", "", gocql.ErrNotFound)

		_, _, err := s.LoginWithEmail(context.Background(), email, "password123")

		assert.EqualError(t, err, "this account does not exist")
	})
	t.Run("wrong password", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindLoginInfoByEmail(email).Return(true, true, gid(id), hash(t, "password123"), "user", nil)

		_, _, err := s.LoginWithEmail(context.Background(), email, "wrong-password")

		assert.ErrorIs(t, err, service.ErrLoginWithEmail)
	})
	t.Run("unverified email gets a new OTP", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindLoginInfoByEmail(email).Return(false, false, gid(id), hash(t, "password123"), "user", nil)
		d.repo.EXPECT().ClaimEmailOTPCooldown(mock.Anything, email).Return(nil)
		published := expectEmail(t, d.producer, email)

		resp, rt, err := s.LoginWithEmail(context.Background(), email, "password123")

		require.NoError(t, err)
		assert.NotEqual(t, uuid.Nil, resp.VerificationId)
		assert.Equal(t, resp.VerificationId, published.VerificationId)
		assert.Equal(t, id, published.MemberId)
		assert.Empty(t, resp.AccessToken)
		assert.Empty(t, rt)
	})
	t.Run("unverified phone gets a session to link it", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindLoginInfoByEmail(email).Return(true, false, gid(id), hash(t, "password123"), "user", nil)
		d.repo.EXPECT().SaveEmailBySessionId(mock.Anything, email).Return(nil)

		resp, rt, err := s.LoginWithEmail(context.Background(), email, "password123")

		require.NoError(t, err)
		assert.NotEqual(t, uuid.Nil, resp.SessionId)
		assert.Empty(t, rt)
	})
	t.Run("member without a phone number gets a profile and tokens when it is not required", func(t *testing.T) {
		t.Setenv("PHONE_VERIFICATION_REQUIRED", "false")
		s, d := newService(t)
		d.repo.EXPECT().FindLoginInfoByEmail(email).Return(true, false, gid(id), hash(t, "password123"), "user", nil)
		d.repo.EXPECT().SaveProfileId(gid(id)).Return(nil)
		d.repo.EXPECT().SaveRefreshTokenJTIById(gid(id), mock.Anything).Return(nil)

		resp, rt, err := s.LoginWithEmail(context.Background(), email, "password123")

		require.NoError(t, err)
		assert.Equal(t, uuid.Nil, resp.SessionId)
		assert.Equal(t, id.String(), claims(t, resp.AccessToken, keyAT)["sub"])
		assert.NotEmpty(t, rt)
	})
	t.Run("verified account gets tokens", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindLoginInfoByEmail(email).Return(true, true, gid(id), hash(t, "password123"), "user", nil)
		var savedJTI gocql.UUID
		d.repo.EXPECT().SaveRefreshTokenJTIById(gid(id), mock.Anything).
			Run(func(_ gocql.UUID, jti gocql.UUID) { savedJTI = jti }).Return(nil)

		resp, rt, err := s.LoginWithEmail(context.Background(), email, "password123")

		require.NoError(t, err)
		at := claims(t, resp.AccessToken, keyAT)
		assert.Equal(t, id.String(), at["sub"])
		assert.Equal(t, "user", at["role"])
		assert.Equal(t, savedJTI.String(), claims(t, rt, keyRT)["jti"])
	})
}

func TestVerifyEmailOTP(t *testing.T) {
	vid := uuid.New()
	id := uuid.New()
	const code = "123456"
	ctx := context.Background()
	t.Run("unknown or expired code", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindEmailOTP(mock.Anything, gid(vid)).Return(gocql.UUID{}, "", "", "", 0, gocql.ErrNotFound)

		_, err := s.VerifyEmailOTP(ctx, code, vid)

		assert.ErrorIs(t, err, service.ErrVerifyEmailOTP)
	})
	t.Run("wrong code is counted", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindEmailOTP(mock.Anything, gid(vid)).Return(gid(id), email, code, constant.EmailPurposeVerify, 2, nil)
		d.repo.EXPECT().AddEmailOTPAttempt(mock.Anything, gid(vid), 2).Return(nil)

		_, err := s.VerifyEmailOTP(ctx, "654321", vid)

		assert.ErrorIs(t, err, service.ErrVerifyEmailOTP)
	})
	t.Run("the right code stops working after too many attempts", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindEmailOTP(mock.Anything, gid(vid)).
			Return(gid(id), email, code, constant.EmailPurposeVerify, constant.EmailOTPMaxAttempts, nil)

		_, err := s.VerifyEmailOTP(ctx, code, vid)

		assert.ErrorIs(t, err, service.ErrVerifyEmailOTP)
	})
	t.Run("the id of an SMS code, which has no code, never matches an empty one", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindEmailOTP(mock.Anything, gid(vid)).Return(gocql.UUID{}, "", "", "", 0, nil)

		_, err := s.VerifyEmailOTP(ctx, "", vid)

		assert.ErrorIs(t, err, service.ErrVerifyEmailOTP)
	})
	t.Run("a code of the no password flow doesn't work here", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindEmailOTP(mock.Anything, gid(vid)).
			Return(gocql.UUID{}, email, code, constant.EmailPurposeSignup, 0, nil)

		_, err := s.VerifyEmailOTP(ctx, code, vid)

		assert.ErrorIs(t, err, service.ErrVerifyEmailOTP)
	})
	t.Run("correct code is used up, verifies the email and opens a session", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindEmailOTP(mock.Anything, gid(vid)).Return(gid(id), email, code, constant.EmailPurposeVerify, 0, nil)
		d.repo.EXPECT().AddEmailOTPAttempt(mock.Anything, gid(vid), 0).Return(nil)
		d.repo.EXPECT().RemoveEmailOTP(mock.Anything, gid(vid)).Return(nil)
		d.repo.EXPECT().MarkEmailVerified(gid(id), email).Return(nil)
		var sessionId gocql.UUID
		d.repo.EXPECT().SaveEmailBySessionId(mock.Anything, email).
			Run(func(sid gocql.UUID, _ string) { sessionId = sid }).Return(nil)

		resp, err := s.VerifyEmailOTP(ctx, code, vid)

		require.NoError(t, err)
		assert.Equal(t, uuid.UUID(sessionId), resp.SessionId)
	})
	t.Run("email signed up again after the code was sent", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().FindEmailOTP(mock.Anything, gid(vid)).Return(gid(id), email, code, constant.EmailPurposeVerify, 0, nil)
		d.repo.EXPECT().AddEmailOTPAttempt(mock.Anything, gid(vid), 0).Return(nil)
		d.repo.EXPECT().RemoveEmailOTP(mock.Anything, gid(vid)).Return(nil)
		d.repo.EXPECT().MarkEmailVerified(gid(id), email).Return(repository.ErrNotOwner)

		_, err := s.VerifyEmailOTP(ctx, code, vid)

		assert.ErrorIs(t, err, service.ErrEmailSignedUpAgain)
	})
}

func TestForgetPassword_bindsOTPToTheMember(t *testing.T) {
	s, d := newService(t)
	id := uuid.New()
	d.repo.EXPECT().FindLoginInfoByEmail(email).Return(true, true, gid(id), "", "user", nil)
	d.repo.EXPECT().ClaimEmailOTPCooldown(mock.Anything, email).Return(nil)
	published := expectEmail(t, d.producer, email)

	resp, err := s.ForgetPassword(context.Background(), email)

	require.NoError(t, err)
	assert.NotEqual(t, uuid.Nil, resp["verificationId"])
	assert.Equal(t, resp["verificationId"], published.VerificationId)
	assert.Equal(t, id, published.MemberId)
}

func TestForgetPassword_secondRequestInsideTheCooldownMailsNothing(t *testing.T) {
	s, d := newService(t)
	d.repo.EXPECT().FindLoginInfoByEmail(email).Return(true, true, gid(uuid.New()), "", "user", nil)
	d.repo.EXPECT().ClaimEmailOTPCooldown(mock.Anything, email).Return(repository.ErrAlreadyExists)

	_, err := s.ForgetPassword(context.Background(), email)

	assert.ErrorIs(t, err, service.ErrEmailOTPTooSoon)
}

func TestSetNewPassword_expiredSessionIsRejected(t *testing.T) {
	s, d := newService(t)
	sid := uuid.New()
	d.repo.EXPECT().FindEmailBySessionId(gid(sid)).Return("", gocql.ErrNotFound)

	assert.ErrorIs(t, s.SetNewPassword(context.Background(), "new-password", sid), service.ErrSessionExpired)
}

func TestSetNewPassword_storesAHash(t *testing.T) {
	s, d := newService(t)
	sid := uuid.New()
	d.repo.EXPECT().FindEmailBySessionId(gid(sid)).Return(email, nil)
	d.repo.EXPECT().UpdatePasswordByEmail(mock.Anything, mock.MatchedBy(func(hashed string) bool {
		return bcrypt.CompareHashAndPassword([]byte(hashed), []byte("new-password")) == nil
	}), email).Return(nil)

	assert.NoError(t, s.SetNewPassword(context.Background(), "new-password", sid))
}
