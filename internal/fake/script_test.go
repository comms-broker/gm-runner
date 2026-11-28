package fake_test

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/comms-broker/gm-runner/internal/fake"
)

const conv1 = `{"conversation": {"id": "1", "participants": [{"address": "+15550100021"}]}}`

func script(steps ...string) string {
	return `{"steps": [` + strings.Join(steps, ",") + `]}`
}

func TestParseScriptAccepts(t *testing.T) {
	tests := []string{
		`{"steps": []}`,
		`{"account": "+15550100099", "numbers_unknown": true, "paired": true, "interval_ms": 1, "pair": {"outcome": "timeout", "delay_ms": 5}, "qr_refreshes": 2, "connect_failures": 3, "send": {"outcome": "rejected", "code": "failure_4", "delay_ms": 10}, "steps": []}`,
		script(conv1, `{"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "hi"}}`, `{"edit": {"chat": "1", "id": "a", "text": "hey"}}`, `{"revoke": {"chat": "1", "id": "a"}}`),
		script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "send_id": "snd_0123456789abcdef", "text": "hi"}}`, `{"message": {"chat": "1", "id": "b", "from": "+1 555 010 0021", "reply_to": "a", "attachment": {"mime_type": "image/png", "data_base64": "AQID"}}}`),
		`{"pair": {"outcome": "success"}, "steps": []}`,
		script(`{"disconnect": {}}`, `{"stop": "replaced"}`, `{"stop": "logged_out"}`, `{"stop": "connect_failure"}`, `{"stop": "outdated"}`, `{"phone": "unreachable"}`, `{"phone": "reachable"}`, `{"wait_ms": 5}`),
		script(`{"conversation": {"id": "2", "group": true, "name": "G", "rcs": true, "participants": [{"address": "+15550100021"}, {"address": "SHORTCODE", "name": "S"}]}}`),
		`{"newer_version": true, "steps": []}`,
		`{"pong": true, "steps": []}`,
		script(conv1, `{"message": {"chat": "1", "id": "a", "from": "+15550100021", "text": "hi", "ts": "2026-11-02T09:00:01Z"}}`, `{"edit": {"chat": "1", "id": "a", "text": "hey", "ts": "2026-11-02T09:00:02Z"}}`, `{"revoke": {"chat": "1", "id": "a", "ts": "2026-11-02T09:00:03Z"}}`, `{"redeliver": {"chat": "1", "id": "a"}}`),
		script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "attachment": {"mime_type": "image/png", "data_base64": "AQID", "fetch": "corrupt"}}}`, `{"message": {"chat": "1", "id": "b", "from_me": true, "attachment": {"mime_type": "image/png", "data_base64": "AQID", "fetch": "gone"}}}`, `{"message": {"chat": "1", "id": "c", "from_me": true, "attachment": {"mime_type": "image/png", "data_base64": "AQID", "fetch": "unavailable"}}}`),
	}
	for _, src := range tests {
		if _, err := fake.ParseScript([]byte(src)); err != nil {
			t.Fatalf("ParseScript(%s) = %v", src, err)
		}
	}
	s, _ := fake.ParseScript([]byte(`{"steps": []}`))
	if s.Interval() != fake.DefaultIntervalMS || s.PairDelay() != fake.DefaultPairDelayMS || s.PairOutcome() != fake.PairSuccess {
		t.Fatalf("defaults = %d, %d, %q", s.Interval(), s.PairDelay(), s.PairOutcome())
	}
}

func TestParseScriptRejects(t *testing.T) {
	tests := map[string]string{
		"not json":                  `{`,
		"trailing data":             `{"steps": []} {}`,
		"unknown top-level field":   `{"steps": [], "colour": "red"}`,
		"unknown step field":        script(`{"pause": 1}`),
		"unknown nested field":      script(`{"conversation": {"id": "1", "participants": [{"address": "+15550100021", "age": 3}]}}`),
		"missing steps":             `{}`,
		"null steps":                `{"steps": null}`,
		"non-canonical account":     `{"account": "+1 555 010 0099", "steps": []}`,
		"national account":          `{"account": "5550100099", "steps": []}`,
		"zero interval":             `{"interval_ms": 0, "steps": []}`,
		"huge interval":             `{"interval_ms": 999999, "steps": []}`,
		"zero pair delay":           `{"pair": {"outcome": "success", "delay_ms": 0}, "steps": []}`,
		"bad pair outcome":          `{"pair": {"outcome": "declined"}, "steps": []}`,
		"pair without outcome":      `{"pair": {"delay_ms": 5}, "steps": []}`,
		"retired pair_delay_ms":     `{"pair_delay_ms": 5, "steps": []}`,
		"send_id on an incoming":    script(conv1, `{"message": {"chat": "1", "id": "a", "from": "+15550100021", "send_id": "snd_1", "text": "x"}}`),
		"send_id with a space":      script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "send_id": "snd 1", "text": "x"}}`),
		"negative refreshes":        `{"qr_refreshes": -1, "steps": []}`,
		"too many refreshes":        `{"qr_refreshes": 101, "steps": []}`,
		"negative failures":         `{"connect_failures": -1, "steps": []}`,
		"bad outcome":               `{"send": {"outcome": "lost"}, "steps": []}`,
		"rejected without code":     `{"send": {"outcome": "rejected"}, "steps": []}`,
		"code without rejection":    `{"send": {"outcome": "sent", "code": "x"}, "steps": []}`,
		"negative send delay":       `{"send": {"outcome": "sent", "delay_ms": -1}, "steps": []}`,
		"empty step":                script(`{}`),
		"two kinds in a step":       script(`{"disconnect": {}, "wait_ms": 1}`),
		"null disconnect":           script(`{"disconnect": null}`),
		"empty stop":                script(`{"stop": ""}`),
		"bad stop":                  script(`{"stop": "banned"}`),
		"bad phone":                 script(`{"phone": "dead"}`),
		"zero wait":                 script(`{"wait_ms": 0}`),
		"bad conversation id":       script(`{"conversation": {"id": "a b", "participants": [{"address": "+15550100021"}]}}`),
		"direct with two":           script(`{"conversation": {"id": "1", "participants": [{"address": "+15550100021"}, {"address": "+15550100022"}]}}`),
		"group with one":            script(`{"conversation": {"id": "1", "group": true, "participants": [{"address": "+15550100021"}]}}`),
		"duplicate participant":     script(`{"conversation": {"id": "1", "group": true, "participants": [{"address": "+15550100021"}, {"address": "+1 555 010 0021"}]}}`),
		"bad participant":           script(`{"conversation": {"id": "1", "participants": [{"address": "+0123"}]}}`),
		"group flips":               script(conv1, `{"conversation": {"id": "1", "group": true, "participants": [{"address": "+15550100021"}, {"address": "+15550100022"}]}}`),
		"message in unknown chat":   script(`{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x"}}`),
		"message without id":        script(conv1, `{"message": {"chat": "1", "from_me": true, "text": "x"}}`),
		"duplicate message id":      script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x"}}`, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "y"}}`),
		"from and from_me":          script(conv1, `{"message": {"chat": "1", "id": "a", "from": "+15550100021", "from_me": true, "text": "x"}}`),
		"no sender":                 script(conv1, `{"message": {"chat": "1", "id": "a", "text": "x"}}`),
		"sender not in chat":        script(conv1, `{"message": {"chat": "1", "id": "a", "from": "+15550100022", "text": "x"}}`),
		"empty message":             script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true}}`),
		"reply to unknown":          script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x", "reply_to": "zz"}}`),
		"bad mime":                  script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "attachment": {"mime_type": "png", "data_base64": "AQID"}}}`),
		"bad base64":                script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "attachment": {"mime_type": "image/png", "data_base64": "***"}}}`),
		"empty attachment":          script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "attachment": {"mime_type": "image/png", "data_base64": ""}}}`),
		"edit unknown message":      script(conv1, `{"edit": {"chat": "1", "id": "a", "text": "x"}}`),
		"edit in another chat":      script(conv1, `{"conversation": {"id": "2", "participants": [{"address": "+15550100022"}]}}`, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x"}}`, `{"edit": {"chat": "2", "id": "a", "text": "y"}}`),
		"edit without text":         script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x"}}`, `{"edit": {"chat": "1", "id": "a", "text": " "}}`),
		"revoke unknown":            script(conv1, `{"revoke": {"chat": "1", "id": "a"}}`),
		"revoke before declaration": script(`{"revoke": {"chat": "1", "id": "a"}}`),
		"redeliver unknown":         script(conv1, `{"redeliver": {"chat": "1", "id": "a"}}`),
		"redeliver in another chat": script(conv1, `{"conversation": {"id": "2", "participants": [{"address": "+15550100022"}]}}`, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x"}}`, `{"redeliver": {"chat": "2", "id": "a"}}`),
		"bad fetch":                 script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "attachment": {"mime_type": "image/png", "data_base64": "AQID", "fetch": "slow"}}}`),
		"ts not a time":             script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x", "ts": "yesterday"}}`),
		"zero ts":                   script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x", "ts": "0001-01-01T00:00:00Z"}}`),
		"edit ts before 1970":       script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x"}}`, `{"edit": {"chat": "1", "id": "a", "text": "y", "ts": "1969-12-31T23:59:59Z"}}`),
		"zero revoke ts":            script(conv1, `{"message": {"chat": "1", "id": "a", "from_me": true, "text": "x"}}`, `{"revoke": {"chat": "1", "id": "a", "ts": "0001-01-01T00:00:00Z"}}`),
	}
	for name, src := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := fake.ParseScript([]byte(src)); !errors.Is(err, fake.ErrInvalidScript) {
				t.Fatalf("ParseScript = %v, want ErrInvalidScript", err)
			}
		})
	}
	if _, err := fake.ParseScript([]byte(strings.Repeat(" ", 5<<20))); !errors.Is(err, fake.ErrInvalidScript) {
		t.Fatalf("oversized script = %v", err)
	}
}

func TestLoadScript(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "script.json")
	if err := os.WriteFile(path, []byte(script(conv1)), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := fake.LoadScript(path)
	if err != nil || len(s.Steps) != 1 {
		t.Fatalf("LoadScript = %v, %v", s, err)
	}
	if _, err := fake.LoadScript(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("a missing script loaded")
	}
}

var fictional = regexp.MustCompile(`^\+155501000\d\d$`)

func TestDefaultScript(t *testing.T) {
	s := fake.DefaultScript()
	if s.Account != "" || s.Paired {
		t.Fatal("the default script must take the expected number and start unpaired")
	}
	var conversations, messages, edits, revokes, media, group, rcs, outgoing, nonPhone int
	numbers := map[string][]string{}
	for _, step := range s.Steps {
		switch {
		case step.Conversation != nil:
			conversations++
			if step.Conversation.Group {
				group++
			}
			if step.Conversation.RCS {
				rcs++
			}
			for _, p := range step.Conversation.Participants {
				if strings.HasPrefix(p.Address, "+") {
					if !fictional.MatchString(p.Address) {
						t.Fatalf("%s is not in the fictional 555-01xx range", p.Address)
					}
					numbers[p.Address] = append(numbers[p.Address], step.Conversation.ID)
				} else {
					nonPhone++
				}
			}
		case step.Message != nil:
			messages++
			if step.Message.Attachment != nil {
				media++
			}
			if step.Message.FromMe {
				outgoing++
			}
		case step.Edit != nil:
			edits++
		case step.Revoke != nil:
			revokes++
		}
	}
	if conversations < 3 || group == 0 || rcs == 0 || rcs == conversations || messages < 4 || edits == 0 || revokes == 0 || media == 0 || outgoing == 0 || nonPhone == 0 {
		t.Fatalf("default script lacks coverage: conv=%d group=%d rcs=%d msg=%d edit=%d revoke=%d media=%d out=%d nonphone=%d", conversations, group, rcs, messages, edits, revokes, media, outgoing, nonPhone)
	}
	fallback := false
	for _, chats := range numbers {
		seen := map[string]bool{}
		for _, c := range chats {
			seen[c] = true
		}
		direct := 0
		for c := range seen {
			for _, step := range s.Steps {
				if step.Conversation != nil && step.Conversation.ID == c && !step.Conversation.Group {
					direct++
					break
				}
			}
		}
		fallback = fallback || direct >= 2
	}
	if !fallback {
		t.Fatal("the default script lacks a contact under two direct conversation ids")
	}
	if !s.Pong {
		t.Fatal("the default script must answer a ping")
	}
	direct := map[string]bool{}
	for _, step := range s.Steps {
		if step.Conversation != nil {
			direct[step.Conversation.ID] = !step.Conversation.Group
		}
	}
	for _, word := range []string{"headlamp", "lighthouse", "glacier"} {
		found := false
		for _, step := range s.Steps {
			m := step.Message
			found = found || m != nil && direct[m.Chat] && m.TS == nil && regexp.MustCompile(`\b`+word+`\b`).MatchString(m.Text)
		}
		if !found {
			t.Fatalf("the default script has no live text in a direct chat with %q", word)
		}
	}
}
