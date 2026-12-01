package service

import (
	"backend/auth/internal/constant"
	"backend/auth/internal/dto"
	"backend/auth/internal/repository"
	"backend/common"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"regexp"

	"github.com/IBM/sarama"
	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	_ "github.com/joho/godotenv/autoload"
	"golang.org/x/crypto/bcrypt"
)

func (s *service) CreateMemberByEmail(ctx context.Context, email, password string) (map[string]uuid.UUID, error) {
	if !isValidEmail(email) {
		return nil, ErrSignUpWithEmail
	}

	if len(password) < 8 {
		slog.Info("not valid password",
			"email", email,
		)
		return nil, ErrSignUpWithEmail
	}
	if err := s.checkEmailNotBanned(ctx, email); err != nil {
		return nil, err
	}

	exist, err := s.repository.VerifiedEmailExists(ctx, email)
	if err != nil {
		return nil, ErrSignUpWithEmail
	}
	if exist {
		slog.Info("this email already exist",
			"email", email,
		)
		return nil, ErrSignUpWithEmail
	}

	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		slog.Error("fail to hash password",
			"err", err,
		)
		return nil, ErrSignUpWithEmail
	}

	password = string(hashedPassword)
	idv7, err := uuid.NewV7()
	if err != nil {
		slog.Error("fail to create uuid v7 for email password sign in user")
		return nil, ErrInternalServer
	}
	id := gocql.UUID(idv7)
	err = s.repository.SaveEmailLoginInfo(id, email, password)
	if errors.Is(err, repository.ErrAlreadyExists) {
		return nil, ErrSignUpWithEmail
	}
	if err != nil {
		return nil, ErrInternalServer
	}

	vid, err := s.requestEmailOTP(ctx, id, email, constant.EmailPurposeVerify)
	if err != nil {
		return nil, err
	}

	return map[string]uuid.UUID{"verificationId": vid}, nil
}

func (s *service) LoginWithEmail(ctx context.Context, email, password string) (*dto.LoginWithEmailResponse, string /*refreshToken*/, error) {
	var resp dto.LoginWithEmailResponse

	emailVerified, phoneNumberVerified, id, dbPassword, role, err :=
		s.repository.FindLoginInfoByEmail(email)
	if err != nil {
		return nil, "", errors.New("this account does not exist")
	}

	err = bcrypt.CompareHashAndPassword([]byte(dbPassword), []byte(password))
	if err != nil {
		slog.Info("invalid password",
			"err", err,
		)
		return nil, "", ErrLoginWithEmail
	}

	if !emailVerified {
		resp.VerificationId, err = s.requestEmailOTP(ctx, id, email, constant.EmailPurposeVerify)
		if err != nil {
			return nil, "", err
		}
		return &resp, "", nil
	}

	if !phoneNumberVerified && s.phoneVerificationRequired {
		sid := uuid.New()
		err = s.repository.SaveEmailBySessionId(gocql.UUID(sid), email)
		if err != nil {
			return nil, "", ErrInternalServer
		}
		resp.SessionId = sid
		return &resp, "", nil
	}
	if !phoneNumberVerified {
		err = s.repository.SaveProfileId(id)
		if err != nil {
			return nil, "", ErrInternalServer
		}
	}

	jti, err := gocql.RandomUUID()
	if err != nil {
		slog.Error("fail to create random uuid for jti")
		return nil, "", ErrInternalServer
	}
	at, rt, err := s.createLoginTokens(id.String(), jti.String(), role)
	if err != nil {
		return nil, "", ErrInternalServer
	}
	err = s.repository.SaveRefreshTokenJTIById(id, jti)
	if err != nil {
		return nil, "", ErrInternalServer
	}
	resp.AccessToken = at
	return &resp, rt, nil
}

// requestEmailOTP asks the consumer for a code of purpose (constant.EmailPurposeVerify, Signup or Reset) for email, once
// per cooldown, and returns the verification id the consumer stores it under. memberId is the member a code of the
// password flow verifies, zero for the no password flow
func (s *service) requestEmailOTP(ctx context.Context, memberId gocql.UUID, email, purpose string) (uuid.UUID, error) {
	// before anything is published, so a second request inside the cooldown mails nothing
	err := s.repository.ClaimEmailOTPCooldown(ctx, email)
	if errors.Is(err, repository.ErrAlreadyExists) {
		return uuid.UUID{}, ErrEmailOTPTooSoon
	}
	if err != nil {
		return uuid.UUID{}, ErrInternalServer
	}
	vid, err := uuid.NewRandom()
	if err != nil {
		slog.Error("fail to make random uuid for verification id", "err", err)
		return uuid.UUID{}, ErrInternalServer
	}
	// the consumer makes the code and stores it under vid before mailing it. keyed by the email, so the mails to one
	// address go out in the order they were asked for
	err = s.producer.Commit(s.authTopic, []byte(email), common.Marshal(dto.SendEmailEvent{
		Purpose:        purpose,
		Email:          email,
		MemberId:       uuid.UUID(memberId),
		VerificationId: vid,
	}), []sarama.RecordHeader{{Key: []byte(common.TaskTypeHeader), Value: []byte(common.AuthTaskSendEmail)}})
	if err != nil {
		return uuid.UUID{}, ErrInternalServer
	}
	return vid, nil
}

func (s *service) VerifyEmailOTP(ctx context.Context, otp string, verificationId uuid.UUID) (*dto.VerifyEmailOTPResponse, error) {
	vid := gocql.UUID(verificationId)
	id, email, dbOTP, purpose, attempts, err := s.repository.FindEmailOTP(ctx, vid)
	if err != nil {
		return nil, ErrVerifyEmailOTP
	}
	// an expired code can leave the attempts behind, or the id is of an SMS code: neither has a code to match. a code
	// of the other email flow never works here
	if dbOTP == "" || purpose != constant.EmailPurposeVerify || attempts >= constant.EmailOTPMaxAttempts {
		return nil, ErrVerifyEmailOTP
	}
	// counted before comparing, so every guess is paid for even when requests arrive together
	err = s.repository.AddEmailOTPAttempt(ctx, vid, attempts)
	if err != nil {
		return nil, ErrVerifyEmailOTP
	}
	if subtle.ConstantTimeCompare([]byte(otp), []byte(dbOTP)) != 1 {
		return nil, ErrVerifyEmailOTP
	}
	// a matched code works once
	err = s.repository.RemoveEmailOTP(ctx, vid)
	if err != nil {
		return nil, ErrInternalServer
	}
	err = s.repository.MarkEmailVerified(id, email)
	if errors.Is(err, repository.ErrNotOwner) {
		return nil, ErrEmailSignedUpAgain
	}
	if err != nil {
		return nil, ErrInternalServer
	}

	sid, err := gocql.RandomUUID()
	if err != nil {
		slog.Error("fail to make random uuid for session id")
		return nil, ErrInternalServer
	}
	err = s.repository.SaveEmailBySessionId(sid, email)
	if err != nil {
		return nil, ErrInternalServer
	}

	resp := dto.VerifyEmailOTPResponse{
		SessionId: uuid.UUID(sid),
	}
	return &resp, nil
}

func (s *service) ForgetPassword(ctx context.Context, email string) (map[string]uuid.UUID, error) {
	emailVerified, _, id, _, _, err := s.repository.FindLoginInfoByEmail(email)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !emailVerified {
		return nil, nil
	}
	vid, err := s.requestEmailOTP(ctx, id, email, constant.EmailPurposeVerify)
	if err != nil {
		return nil, err
	}
	return map[string]uuid.UUID{"verificationId": vid}, nil
}

func (s *service) SetNewPassword(ctx context.Context, password string, sessionId uuid.UUID) error {
	email, err := s.repository.FindEmailBySessionId(gocql.UUID(sessionId))
	if err != nil {
		return ErrSessionExpired
	}
	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		slog.Error("fail to hash password",
			"err", err,
		)
		return err
	}
	password = string(hashedPassword)
	err = s.repository.UpdatePasswordByEmail(ctx, password, email)
	if err != nil {
		return err
	}
	return nil
}

// SendEmail makes and stores what a mail needs and sends it, from a send-email AuthEvent. the code is stored before
// it's mailed, so a mailed code always works. a mail delivered again (a retry, or a redelivery) finds its row: the code
// an earlier delivery stored is mailed again while it waits, so every mail of one request carries the same code, and
// a used code isn't stored or mailed again
func (s *service) SendEmail(ctx context.Context, e dto.SendEmailEvent) error {
	switch e.Purpose {
	case constant.EmailPurposeVerify, constant.EmailPurposeSignup, constant.EmailPurposeReset:
		n, err := rand.Int(rand.Reader, big.NewInt(1000000))
		if err != nil {
			return err
		}
		stored, err := s.repository.SaveEmailOTP(ctx, gocql.UUID(e.VerificationId), gocql.UUID(e.MemberId), e.Email,
			fmt.Sprintf("%06d", n.Int64()), e.Purpose)
		if err != nil {
			return err
		}
		if stored == "" {
			slog.Info("email otp already used or expired, not mailed again", "purpose", e.Purpose)
			return nil
		}
		return s.smtpClient.SendOTP(e.Email, stored)
	case constant.EmailPurposeAuthenticatorChanged:
		return s.smtpClient.SendAuthenticatorChanged(e.Email)
	default:
		// from a newer publisher than this auth: skipped rather than retried forever
		slog.Warn("unknown email purpose", "purpose", e.Purpose)
		return nil
	}
}

var emailRegex = regexp.MustCompile(`^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$`)

func isValidEmail(email string) bool {
	return emailRegex.MatchString(email)
}
