package protocol

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strconv"
)

// StepID: lowercase hex of the first 16 bytes of SHA-256(name + "\x00" + decimal occurrence),
// occurrence counting from 0.
func StepID(name string, occurrence int) string {
	sum := sha256.Sum256([]byte(name + "\x00" + strconv.Itoa(occurrence)))
	return hex.EncodeToString(sum[:16])
}

var (
	stepIDRe       = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	workflowNameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	appSlugRe      = regexp.MustCompile(`^wfa_[a-z0-9]{12}$`) // an app's prefixed ID
	uuidRe         = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	invocationIDRe = regexp.MustCompile(`^inv_[a-z2-7]{26}$`)
	payloadIDRe    = regexp.MustCompile(`^pay_[a-z2-7]{26}$`)
	queueRe        = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	workerIDRe     = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	errorCodeRe    = regexp.MustCompile(`^(user|workflows\.[a-z_]+)$`)
	messageKeyRe   = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,256}$`)
	labelKeyRe     = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
	inboxNameRe    = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
	patchIDRe      = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)
)

// ValidQueueID: a message wait's queue is the queue's ID, a lowercase UUID (1.2).
func ValidQueueID(s string) bool { return uuidRe.MatchString(s) }

// ValidMessageKey: a message wait's key matches ^[A-Za-z0-9_.:-]{1,256}$ (1.2).
func ValidMessageKey(s string) bool { return messageKeyRe.MatchString(s) }

// ValidStepIDOverride: an explicit step ID matches ^[A-Za-z0-9._:-]{1,128}$.
func ValidStepIDOverride(s string) bool { return stepIDRe.MatchString(s) }

// ValidLabelKey: a run label's key matches ^[A-Za-z0-9_.-]{1,64}$.
func ValidLabelKey(s string) bool { return labelKeyRe.MatchString(s) }

// ValidInboxName: a run message's name matches ^[A-Za-z0-9_.-]{1,64}$.
func ValidInboxName(s string) bool { return inboxNameRe.MatchString(s) }

// ValidPatchID: a patch's id matches ^[A-Za-z0-9._-]{1,100}$.
func ValidPatchID(s string) bool { return patchIDRe.MatchString(s) }

// ValidWorkflowName: ^[A-Za-z0-9_-]{1,64}$.
func ValidWorkflowName(s string) bool { return workflowNameRe.MatchString(s) }

// ValidQueue: a pull queue name, ^[a-z0-9][a-z0-9-]{0,62}$.
func ValidQueue(s string) bool { return queueRe.MatchString(s) }

// ValidWorkerID: ^[A-Za-z0-9._:-]{1,128}$.
func ValidWorkerID(s string) bool { return workerIDRe.MatchString(s) }
