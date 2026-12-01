package service

import (
	"backend/auth/internal/constant"
	"backend/auth/internal/dto"
	"context"
	"errors"
	"regexp"
	"testing"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

// the consumer's half of a mail: a code is made and stored, then the stored one is mailed
func TestSendEmail(t *testing.T) {
	errDown := errors.New("down")
	vid, id := uuid.New(), uuid.New()
	ctx := context.Background()
	sixDigits := mock.MatchedBy(func(otp string) bool { return regexp.MustCompile(`^\d{6}$`).MatchString(otp) })
	// stores and returns whatever code it was given, the way a first delivery does
	storeNew := func(_ context.Context, _, _ gocql.UUID, _, otp, _ string) (string, error) { return otp, nil }

	t.Run("a password code is made and stored with its member, then mailed", func(t *testing.T) {
		s, d := newService(t)
		var made string
		saved := d.repo.EXPECT().SaveEmailOTP(mock.Anything, gid(vid), gid(id), email, sixDigits, constant.EmailPurposeVerify).
			Run(func(_ context.Context, _, _ gocql.UUID, _, otp, _ string) { made = otp }).RunAndReturn(storeNew).Call
		d.mailer.EXPECT().SendOTP(email, mock.Anything).
			Run(func(_, otp string) { assert.Equal(t, made, otp) }).Return(nil).NotBefore(saved)

		err := s.SendEmail(ctx, dto.SendEmailEvent{Purpose: constant.EmailPurposeVerify, Email: email, MemberId: id, VerificationId: vid})

		assert.NoError(t, err)
	})
	t.Run("a no password code is stored with what it's for, without a member, then mailed", func(t *testing.T) {
		s, d := newService(t)
		saved := d.repo.EXPECT().SaveEmailOTP(mock.Anything, gid(vid), gocql.UUID{}, email, sixDigits, constant.EmailPurposeReset).
			RunAndReturn(storeNew).Call
		d.mailer.EXPECT().SendOTP(email, sixDigits).NotBefore(saved).Return(nil)

		err := s.SendEmail(ctx, dto.SendEmailEvent{Purpose: constant.EmailPurposeReset, Email: email, VerificationId: vid})

		assert.NoError(t, err)
	})
	t.Run("a mail delivered again while its code waits mails the code already stored", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().SaveEmailOTP(mock.Anything, gid(vid), gocql.UUID{}, email, sixDigits, constant.EmailPurposeSignup).
			Return("654321", nil)
		d.mailer.EXPECT().SendOTP(email, "654321").Return(nil)

		err := s.SendEmail(ctx, dto.SendEmailEvent{Purpose: constant.EmailPurposeSignup, Email: email, VerificationId: vid})

		assert.NoError(t, err)
	})
	t.Run("a mail delivered again after its code was used isn't mailed or retried", func(t *testing.T) {
		s, d := newService(t)
		// the row is still there, without its code
		d.repo.EXPECT().SaveEmailOTP(mock.Anything, gid(vid), gocql.UUID{}, email, sixDigits, constant.EmailPurposeSignup).
			Return("", nil)

		err := s.SendEmail(ctx, dto.SendEmailEvent{Purpose: constant.EmailPurposeSignup, Email: email, VerificationId: vid})

		assert.NoError(t, err)
	})
	t.Run("a code that can't be stored isn't mailed, and is retried", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().SaveEmailOTP(mock.Anything, gid(vid), gocql.UUID{}, email, sixDigits, constant.EmailPurposeSignup).
			Return("", errDown)

		err := s.SendEmail(ctx, dto.SendEmailEvent{Purpose: constant.EmailPurposeSignup, Email: email, VerificationId: vid})

		assert.ErrorIs(t, err, errDown)
	})
	t.Run("a failed mail is retried", func(t *testing.T) {
		s, d := newService(t)
		d.repo.EXPECT().SaveEmailOTP(mock.Anything, gid(vid), gid(id), email, sixDigits, constant.EmailPurposeVerify).
			RunAndReturn(storeNew)
		d.mailer.EXPECT().SendOTP(email, sixDigits).Return(errDown)

		err := s.SendEmail(ctx, dto.SendEmailEvent{Purpose: constant.EmailPurposeVerify, Email: email, MemberId: id, VerificationId: vid})

		assert.ErrorIs(t, err, errDown)
	})
	t.Run("an authenticator change stores nothing", func(t *testing.T) {
		s, d := newService(t)
		d.mailer.EXPECT().SendAuthenticatorChanged(email).Return(nil)

		err := s.SendEmail(ctx, dto.SendEmailEvent{Purpose: constant.EmailPurposeAuthenticatorChanged, Email: email})

		assert.NoError(t, err)
	})
	t.Run("an unknown purpose is skipped, not retried", func(t *testing.T) {
		s, _ := newService(t)

		assert.NoError(t, s.SendEmail(ctx, dto.SendEmailEvent{Purpose: "newer", Email: email}))
	})
}
