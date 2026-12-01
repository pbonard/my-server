package repository

import (
	"backend/auth/internal/constant"
	"context"
	"errors"
	"log/slog"

	"github.com/apache/cassandra-gocql-driver/v2"
)

func (r *repository) SaveEmailLoginInfo(id gocql.UUID, email, password string) error {
	applied, err := r.session.Query(
		`INSERT INTO member_by_email (
                             email_verified, phone_number_verified, id, email, password, role
                             ) VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS`,
		false, false, id, email, password, constant.RoleUser).MapScanCAS(map[string]any{})
	if err == nil && !applied {
		applied, err = r.session.Query(
			`UPDATE member_by_email SET phone_number_verified = ?, id = ?, password = ?, role = ?
                             WHERE email = ? IF email_verified = ?`,
			false, id, password, constant.RoleUser, email, false).MapScanCAS(map[string]any{})
	}
	if err == nil && !applied {
		slog.Info("email is already verified by another member", "id", id.String())
		return ErrAlreadyExists
	}
	if err == nil {
		err = r.session.Query(
			`INSERT INTO member_by_id (
                          email_verified, phone_number_verified, id, email, role
                          ) VALUES (?, ?, ?, ?, ?)`,
			false, false, id, email, constant.RoleUser).Exec()
	}
	if err != nil {
		slog.Error("fail to save member",
			"err", err,
			"id", id.String(),
		)
		return err
	}
	return nil
}

func (r *repository) VerifiedEmailExists(ctx context.Context, email string) (bool, error) {
	var emailVerified bool
	err := r.session.Query(
		`SELECT email_verified FROM member_by_email WHERE email = ?`,
		email,
	).ScanContext(ctx, &emailVerified)
	if errors.Is(gocql.ErrNotFound, err) {
		return false, nil
	}
	if err != nil {
		slog.Error("fail to check email existence",
			"err", err,
			"email", email,
		)
		return true, err
	}
	return emailVerified, nil
}

func (r *repository) FindLoginInfoByEmail(email string) (emailVerified, phoneNumberVerified bool, id gocql.UUID, password, role string, err error) {
	err = r.session.Query(
		`SELECT email_verified, phone_number_verified, id, password, role FROM member_by_email WHERE email = ?`,
		email,
	).Scan(&emailVerified, &phoneNumberVerified, &id, &password, &role)
	if err != nil {
		slog.Info("fail to find by email",
			"err", err,
			"email", email,
		)
		return false, false, gocql.UUID{}, "", "", err
	}
	return emailVerified, phoneNumberVerified, id, password, role, nil
}

// ClaimEmailOTPCooldown returns ErrAlreadyExists when a code was already requested for the email within the cooldown
func (r *repository) ClaimEmailOTPCooldown(ctx context.Context, email string) error {
	applied, err := r.session.Query(
		`INSERT INTO email_otp_cooldown (email) VALUES (?) IF NOT EXISTS USING TTL ?`,
		email, constant.EmailOTPCooldownTTL,
	).MapScanCASContext(ctx, map[string]any{})
	if err != nil {
		slog.Error("fail to claim email otp cooldown", "err", err)
		return err
	}
	if !applied {
		return ErrAlreadyExists
	}
	return nil
}

// SaveEmailOTP stores the code mailed for an email in member_by_verification_id, beside the codes of SMS, with what
// it's for. id is the member a code of the password flow verifies, zero for the no password flow.
// it never overwrites: stored is the code the row holds, otp when it's saved now, the one an earlier delivery of the
// same mail saved, or "" when that code was used up (or expired leaving only its attempts)
func (r *repository) SaveEmailOTP(ctx context.Context, verificationId, id gocql.UUID, email, otp, purpose string) (stored string, err error) {
	// a zero id is stored as null, not as the zero uuid
	var memberId any
	if id != (gocql.UUID{}) {
		memberId = id
	}
	existing := map[string]any{}
	applied, err := r.session.Query(
		`INSERT INTO member_by_verification_id (verification_id, id, email, otp, purpose, attempts)
			VALUES (?, ?, ?, ?, ?, 0) IF NOT EXISTS USING TTL ?`,
		verificationId, memberId, email, otp, purpose, constant.OtpTTL,
	).MapScanCASContext(ctx, existing)
	if err != nil {
		slog.Error("fail to save email otp", "err", err)
		return "", err
	}
	if applied {
		return otp, nil
	}
	// a null otp, used up or expired, comes back as no string
	stored, _ = existing["otp"].(string)
	return stored, nil
}

// FindEmailOTP returns a zero id for a code of the no password flow
func (r *repository) FindEmailOTP(ctx context.Context, verificationId gocql.UUID) (id gocql.UUID, email, otp, purpose string, attempts int, err error) {
	err = r.session.Query(
		`SELECT id, email, otp, purpose, attempts FROM member_by_verification_id WHERE verification_id = ?`,
		verificationId,
	).ScanContext(ctx, &id, &email, &otp, &purpose, &attempts)
	if err != nil {
		slog.Info("fail to find email otp, might be expired", "err", err)
		return gocql.UUID{}, "", "", "", 0, err
	}
	return id, email, otp, purpose, attempts, nil
}

// AddEmailOTPAttempt counts a guess from the attempts just read, a guess that lost the race returns ErrAlreadyExists,
// so concurrent guesses can't share one attempt
func (r *repository) AddEmailOTPAttempt(ctx context.Context, verificationId gocql.UUID, attempts int) error {
	applied, err := r.session.Query(
		`UPDATE member_by_verification_id USING TTL ? SET attempts = ? WHERE verification_id = ? IF attempts = ?`,
		constant.OtpTTL, attempts+1, verificationId, attempts,
	).MapScanCASContext(ctx, map[string]any{})
	if err != nil {
		slog.Error("fail to add email otp attempt", "err", err)
		return err
	}
	if !applied {
		return ErrAlreadyExists
	}
	return nil
}

// RemoveEmailOTP makes a matched code work once. only the code is deleted, the row stays until its TTL, so a mail
// delivered again finds it in SaveEmailOTP and can't store the code again
func (r *repository) RemoveEmailOTP(ctx context.Context, verificationId gocql.UUID) error {
	err := r.session.Query(
		`DELETE otp FROM member_by_verification_id WHERE verification_id = ?`, verificationId,
	).ExecContext(ctx)
	if err != nil {
		slog.Error("fail to remove email otp", "err", err)
		return err
	}
	return nil
}

func (r *repository) MarkEmailVerified(id gocql.UUID, email string) error {
	applied, err := r.session.Query(
		"UPDATE member_by_email SET email_verified = ? WHERE email = ? IF id = ?",
		true, email, id,
	).MapScanCAS(map[string]any{})
	if err != nil {
		slog.Error("fail to update email_verified at member_by_email",
			"err", err,
			"id", id.String(),
			"email", email,
		)
		return err
	}
	if !applied {
		slog.Info("email is signed up again by another member after its otp was sent",
			"id", id.String(),
			"email", email,
		)
		return ErrNotOwner
	}
	err = r.session.Query(
		"UPDATE member_by_id SET email_verified = ? WHERE id = ?",
		true, id,
	).Exec()
	if err != nil {
		slog.Error("fail to update email_verified at member_by_id",
			"err", err,
			"id", id.String(),
			"email", email,
		)
		return err
	}
	return nil
}

func (r *repository) SaveEmailBySessionId(sessionId gocql.UUID, email string) error {
	err := r.session.Query(
		"INSERT INTO member_by_session_id (session_id, email) VALUES (?, ?) USING TTL ?",
		sessionId, email, constant.AuthIdTTL,
	).Exec()
	if err != nil {
		msg := "fail to insert email by session_id at email_by_session_id"
		slog.Error(msg,
			"err", err,
			"sessionId", sessionId.String(),
			"email", email,
		)
		return err
	}
	return nil
}

func (r *repository) FindEmailBySessionId(sessionId gocql.UUID) (email string, err error) {
	err = r.session.Query(
		"SELECT email FROM member_by_session_id WHERE session_id = ?",
		sessionId,
	).Scan(&email)
	if err != nil {
		slog.Info("fail to find email by sessionId, might be expired sessionId",
			"err", err,
			"sessionId", sessionId,
		)
		return "", err
	}
	return email, nil
}

func (r *repository) UpdatePasswordByEmail(ctx context.Context, password string, email string) error {
	err := r.session.Query(`UPDATE member_by_email SET password = ? WHERE email = ?`, password, email).ExecContext(ctx)
	if err != nil {
		slog.Error("fail to update password by email",
			"err", err,
			"email", email)
		return err
	}
	return nil
}

// BanEmail keeps an email from signing up again, lowercased
func (r *repository) BanEmail(ctx context.Context, email string) error {
	err := r.session.Query(`INSERT INTO banned_email (email) VALUES (?)`, email).ExecContext(ctx)
	if err != nil {
		slog.Error("fail to ban email", "err", err)
		return err
	}
	return nil
}

// WasEmailBanned is whether the email, lowercased, was banned
func (r *repository) WasEmailBanned(ctx context.Context, email string) (bool, error) {
	var e string
	err := r.session.Query(`SELECT email FROM banned_email WHERE email = ?`, email).ScanContext(ctx, &e)
	if errors.Is(err, gocql.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		slog.Error("fail to check whether email was banned", "err", err)
		return false, err
	}
	return true, nil
}
