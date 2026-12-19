package workflows

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"
)

// LakeInput is the application input for a Lake pipeline step. Exactly one of
// Review, Assignment or Delivery is set. None of these values is a credential.
type LakeInput struct {
	Mode           string          `json:"mode"`
	OrganizationID string          `json:"organizationId"`
	ProjectID      string          `json:"projectId"`
	PipelineID     string          `json:"pipelineId"`
	RunID          string          `json:"runId"`
	NodeID         string          `json:"nodeId"`
	DispatchID     string          `json:"dispatchId"`
	Epoch          int64           `json:"epoch"`
	Deadline       string          `json:"deadline"`
	Review         *LakeReview     `json:"review"`
	Assignment     *LakeAssignment `json:"assignment"`
	Delivery       *LakeDelivery   `json:"delivery"`
}

// LakeReview identifies the exact frozen candidate or scalar gate context.
type LakeReview struct {
	ReviewID string `json:"reviewId"`
	Digest   string `json:"digest"`
}

// LakeAssignment names a transform's inputs and single expected output.
type LakeAssignment struct {
	AssignmentID  string       `json:"assignmentId"`
	WorkloadBotID string       `json:"workloadBotId"`
	Inputs        []string     `json:"inputs"`
	Schema        []LakeColumn `json:"schema"`
	MaxBytes      string       `json:"maxBytes"`
}

// LakeDelivery names a publication. Deduplicate the external effect by
// DeliveryID, including across new workflow runs for the same publication.
type LakeDelivery struct {
	DeliveryID string         `json:"deliveryId"`
	Snapshots  []LakeSnapshot `json:"snapshots"`
}

type LakeSnapshot struct {
	TableID    string `json:"tableId"`
	SnapshotID string `json:"snapshotId"`
}

type LakeDecision struct {
	Decision string `json:"decision"`
	ReviewID string `json:"reviewId"`
	Digest   string `json:"digest"`
}

type LakeAcknowledgement struct {
	DeliveryID string `json:"deliveryId"`
}

// LakeSealed is the only output of a successful transform.
type LakeSealed struct {
	ArtifactID string `json:"artifactId"`
	Digest     string `json:"digest"`
}

// LakeColumn and LakePart list fields in canonical JSON key order. Their
// string values are restricted to ASCII. FieldID is zero when unassigned.
type LakeColumn struct {
	FieldID  int    `json:"fieldId"`
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Type     string `json:"type"`
}

type LakePart struct {
	Bytes   string `json:"bytes"`
	Digest  string `json:"digest"`
	Ordinal int    `json:"ordinal"`
	Rows    string `json:"rows"`
}

const (
	LakeMaxPartBytes = 8 << 20
	LakeMaxParts     = 8192
	lakeMaxMetadata  = 2 << 20
)

var (
	errLakeInput    = errors.New("workflows: invalid Lake assignment or input")
	errLakeData     = errors.New("workflows: invalid Lake part or response")
	errLakeConflict = errors.New("workflows: Lake output differs from the acknowledged result")
	lakeUUID        = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)
	lakeOpaque      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	lakeName        = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)
	lakeSlug        = regexp.MustCompile(`^[a-z0-9]{12}$`)
	lakeDigest      = regexp.MustCompile(`^[a-f0-9]{64}$`)
	lakeDecimal     = regexp.MustCompile(`^decimal\(([1-9][0-9]?),([0-9]|[1-9][0-9])\)$`)
)

func lakeID(id, prefix string) bool {
	return len(id) == len(prefix)+12 && id[:len(prefix)] == prefix && lakeSlug.MatchString(id[len(prefix):])
}

func lakeCount(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil && n >= 0 && strconv.FormatInt(n, 10) == s
}

func lakeType(s string) bool {
	switch s {
	case "string", "boolean", "int", "long", "double", "date", "timestamptz":
		return true
	}
	m := lakeDecimal.FindStringSubmatch(s)
	if m == nil {
		return false
	}
	p, _ := strconv.Atoi(m[1])
	scale, _ := strconv.Atoi(m[2])
	return p <= 38 && scale <= p
}

func lakeSchema(schema []LakeColumn) bool {
	if len(schema) < 1 || len(schema) > 128 {
		return false
	}
	names, fields := map[string]bool{}, map[int]bool{}
	for _, c := range schema {
		if !lakeName.MatchString(c.Name) || names[c.Name] || !lakeType(c.Type) || c.FieldID < 0 || c.FieldID > math.MaxInt32 || c.FieldID != 0 && fields[c.FieldID] {
			return false
		}
		names[c.Name], fields[c.FieldID] = true, true
	}
	return true
}

func (in LakeInput) valid() bool {
	const layout = "2006-01-02T15:04:05.000Z"
	deadline, err := time.Parse(layout, in.Deadline)
	if err != nil || deadline.Format(layout) != in.Deadline || !lakeUUID.MatchString(in.OrganizationID) || !lakeUUID.MatchString(in.ProjectID) || !lakeID(in.PipelineID, "lpl_") || !lakeID(in.RunID, "lpr_") || !lakeName.MatchString(in.NodeID) || !lakeUUID.MatchString(in.DispatchID) || in.Epoch < 1 || in.Epoch > 9007199254740991 {
		return false
	}
	a, r, d := in.Assignment, in.Review, in.Delivery
	switch in.Mode {
	case "gate":
		return a == nil && d == nil && r != nil && lakeOpaque.MatchString(r.ReviewID) && lakeDigest.MatchString(r.Digest)
	case "transform":
		if r != nil || d != nil || a == nil || !lakeOpaque.MatchString(a.AssignmentID) || !lakeID(a.WorkloadBotID, "bot_") || len(a.Inputs) < 1 || len(a.Inputs) > 32 || !lakeSchema(a.Schema) {
			return false
		}
		seen := map[string]bool{}
		for _, v := range a.Inputs {
			if !lakeName.MatchString(v) || seen[v] {
				return false
			}
			seen[v] = true
		}
		max, ok := lakeCount(a.MaxBytes)
		return ok && max > 0 && len(a.MaxBytes) <= 11
	case "afterPublish":
		if a != nil || r != nil || d == nil || !lakeOpaque.MatchString(d.DeliveryID) || len(d.Snapshots) < 1 || len(d.Snapshots) > 4 {
			return false
		}
		seen := map[string]bool{}
		for _, s := range d.Snapshots {
			n, ok := lakeCount(s.SnapshotID)
			if !lakeID(s.TableID, "ltb_") || seen[s.TableID] || !ok || n == 0 {
				return false
			}
			seen[s.TableID] = true
		}
		return true
	}
	return false
}

// Decode only the exact wire shape. A missing field, explicit null for a
// scalar, duplicate name, or a case-folded alias must not become a Go zero.
func lakeDecode(b []byte, dst any) error {
	if len(b) > lakeMaxMetadata || !utf8.Valid(b) || json.Unmarshal(b, dst) != nil {
		return errLakeData
	}
	encoded, err := json.Marshal(dst)
	if err != nil {
		return errLakeData
	}
	var a, z any
	read := func(data []byte, v *any) error {
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		return d.Decode(v)
	}
	if read(b, &a) != nil || read(encoded, &z) != nil || !reflect.DeepEqual(a, z) {
		return errLakeData
	}
	// Unmarshalling collapses duplicate keys. They add tokens compared with
	// the otherwise identical, typed document, regardless of field order.
	tokens := func(data []byte) int {
		d := json.NewDecoder(bytes.NewReader(data))
		for i := 0; ; i++ {
			if _, err := d.Token(); err != nil {
				return i
			}
		}
	}
	if tokens(b) != tokens(encoded) {
		return errLakeData
	}
	return nil
}

func (in *LakeInput) UnmarshalJSON(b []byte) error {
	type wire LakeInput
	var v wire
	if len(b) > 256<<10 || lakeDecode(b, &v) != nil || !LakeInput(v).valid() {
		return errLakeInput
	}
	*in = LakeInput(v)
	return nil
}

// Decide binds an explicit "approve" or "reject" to this gate's review.
// The application must enforce its own approver policy first.
func (in LakeInput) Decide(decision string) (LakeDecision, error) {
	if !in.valid() || in.Mode != "gate" || decision != "approve" && decision != "reject" {
		return LakeDecision{}, errLakeInput
	}
	return LakeDecision{Decision: decision, ReviewID: in.Review.ReviewID, Digest: in.Review.Digest}, nil
}

// Acknowledge returns this delivery's receipt after its external action succeeds.
func (in LakeInput) Acknowledge() (LakeAcknowledgement, error) {
	if !in.valid() || in.Mode != "afterPublish" {
		return LakeAcknowledgement{}, errLakeInput
	}
	return LakeAcknowledgement{DeliveryID: in.Delivery.DeliveryID}, nil
}

func lakeSHA(b []byte) string {
	d := sha256.Sum256(b)
	return hex.EncodeToString(d[:])
}

func (p LakePart) counts(i int) (int64, int64, bool) {
	n, nok := lakeCount(p.Bytes)
	r, rok := lakeCount(p.Rows)
	return n, r, nok && rok && n > 0 && n <= LakeMaxPartBytes && r > 0 && r <= n*8 && i >= 0 && i < LakeMaxParts && p.Ordinal == i && lakeDigest.MatchString(p.Digest)
}

// LakeManifestDigest verifies the ordered metadata and hashes its canonical
// JSON. A nil slice of parts represents an explicitly empty result.
func LakeManifestDigest(schema []LakeColumn, parts []LakePart) (string, error) {
	if !lakeSchema(schema) || len(parts) > LakeMaxParts {
		return "", errLakeData
	}
	var rows int64
	for i, p := range parts {
		_, n, ok := p.counts(i)
		if !ok || n > math.MaxInt64-rows {
			return "", errLakeData
		}
		rows += n
	}
	if parts == nil {
		parts = []LakePart{}
	}
	b, err := json.Marshal(struct {
		Parts  []LakePart   `json:"parts"`
		Schema []LakeColumn `json:"schema"`
	}{parts, schema})
	if err != nil {
		return "", errLakeData
	}
	return lakeSHA(b), nil
}

// MatchesRun checks this input against the Workflows run ID derived from its
// project and dispatch. Check it before a gate or delivery uses application
// privileges. Lake still authenticates and authorizes each assignment call.
func (in LakeInput) MatchesRun(runID string) bool {
	if !in.valid() {
		return false
	}
	sum := sha256.Sum256([]byte("workflows.lake.pipeline.v1\x00" + in.ProjectID + "\x00" + in.DispatchID))
	sum[6], sum[7], sum[8] = 0x80|sum[16]&3, sum[17], 0x80|sum[8]&0x3f
	h := hex.EncodeToString(sum[:16])
	return runID == h[:8]+"-"+h[8:12]+"-"+h[12:16]+"-"+h[16:20]+"-"+h[20:]
}
