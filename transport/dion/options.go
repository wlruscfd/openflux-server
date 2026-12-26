package dion

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	MaxGuests = 4
)

type HostOverride struct {
	Gateway string
	Socket  string
	Chats   string
	Envs    string
}

type Options struct {
	Guests int
	Lane   int
	Hosts  *HostOverride
}

type LaneStat struct {
	Lane          int
	Connected     bool
	BytesSent     uint64
	BytesReceived uint64
	PacketsSent   uint64
	PacketsRecv   uint64
	Reconnects    uint64
	LocalType     string
	RemoteType    string
}

func (o Options) normalized() Options {
	if o.Guests == 0 {
		o.Guests = 1
	}
	if o.Lane == 0 {
		o.Lane = 1
	}
	return o
}

func (o Options) validate(isExit bool) error {
	o = o.normalized()
	if o.Guests < 1 || o.Guests > MaxGuests {
		return fmt.Errorf("dion: guests must be 1..%d, got %d", MaxGuests, o.Guests)
	}
	if o.Lane < 1 || o.Lane > o.Guests {
		return fmt.Errorf("dion: lane must be 1..%d, got %d", o.Guests, o.Lane)
	}
	return nil
}

func paramString(params map[string]interface{}, key string) string {
	v, ok := params[key]
	if !ok || v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case bool:
		return strconv.FormatBool(x)
	case float64:
		if x == float64(int64(x)) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	}
	return ""
}

func OptionsFromParams(params map[string]interface{}) (Options, error) {
	var o Options
	if params == nil {
		return o.normalized(), nil
	}
	if mode := strings.ToLower(paramString(params, "mode")); mode != "" && mode != "guest" {
		return o, fmt.Errorf("dion: mode %q is not available in the guest-only release", mode)
	}
	if paramString(params, "turn_source") != "" || paramString(params, "control_url") != "" || paramString(params, "key_token") != "" {
		return o, fmt.Errorf("dion: turn parameters are not available in the guest-only release")
	}
	if g := paramString(params, "guests"); g != "" {
		n, err := strconv.Atoi(g)
		if err != nil {
			return o, fmt.Errorf("dion: invalid guests %q", g)
		}
		o.Guests = n
	}
	if l := paramString(params, "lane"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil {
			return o, fmt.Errorf("dion: invalid lane %q", l)
		}
		o.Lane = n
	}
	o = o.normalized()
	if err := o.validate(false); err != nil {
		return o, err
	}
	return o, nil
}
